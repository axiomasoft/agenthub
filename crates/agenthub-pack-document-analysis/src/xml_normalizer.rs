//! Bounded XML parsing with XXE/DTD/depth/node limits and Windows-1251 normalization.

use std::{borrow::Cow, collections::BTreeMap, fs, io::BufRead};

use agenthub_ingest::{
    DetectedFormat, NormalizeCtx, NormalizedArtifact, Normalizer, worker::ArtifactKind,
};
use encoding_rs::WINDOWS_1251;
use quick_xml::{
    Reader, XmlVersion,
    events::{BytesRef, BytesStart, Event},
};
use rust_decimal::Decimal;
use serde::Serialize;

use crate::{IngestError, IngestLimits, Result, limits::bound};

pub struct XmlNormalizer;

impl Normalizer for XmlNormalizer {
    fn id(&self) -> &'static str {
        "xml"
    }

    fn formats(&self) -> &'static [DetectedFormat] {
        &[DetectedFormat::Xml]
    }

    fn normalize(&self, ctx: &NormalizeCtx<'_>) -> Result<Vec<NormalizedArtifact>> {
        let bytes = fs::read(ctx.raw_path)?;
        let doc = normalize_xml(&bytes, ctx.limits)?;
        Ok(vec![ctx.write_json(
            ArtifactKind::XmlTree,
            "xml_tree.json",
            &doc.tree,
            None,
        )?])
    }
}

pub(crate) fn attributes(element: &BytesStart<'_>) -> Result<BTreeMap<String, String>> {
    element
        .attributes()
        .map(|attr| {
            let attr = attr.map_err(|_| IngestError::invalid("invalid XML attribute"))?;
            Ok((
                attr.key.as_ref().to_owned(),
                attr.normalized_value(XmlVersion::Implicit1_0)
                    .map_err(|e| IngestError::invalid(e.to_string()))?
                    .into_owned(),
            ))
        })
        .collect()
}

/// Resolves a `&name;` or `&#N;` reference. Since quick-xml 0.38 they arrive
/// as separate `GeneralRef` events instead of being unescaped inside `Text`.
/// DOCTYPE is rejected, so only the five predefined entities can resolve.
pub(crate) fn general_ref(reference: &BytesRef<'_>) -> Result<char> {
    let resolved = match &**reference {
        "amp" => Some('&'),
        "lt" => Some('<'),
        "gt" => Some('>'),
        "quot" => Some('"'),
        "apos" => Some('\''),
        _ => reference
            .resolve_char_ref()
            .map_err(|_| IngestError::invalid("invalid XML character reference"))?,
    };
    resolved
        .filter(|&ch| is_valid_xml_char(ch))
        .ok_or_else(|| IngestError::invalid("unsupported XML entity reference"))
}

const EXCEL_X15AC_NS: &str = "http://schemas.microsoft.com/office/spreadsheetml/2010/11/ac";

/// Keep the policy in front of consumers, including calamine's eager readers.
pub(crate) fn scan_xml(
    input: impl BufRead,
    limits: &IngestLimits,
    mut visit: impl FnMut(Event<'_>) -> Result<()>,
) -> Result<()> {
    let mut reader = Reader::from_reader(input);
    let mut buffer = Vec::new();
    let mut depth = 0_u64;
    let mut roots = 0;
    let mut nodes = 0_u64;
    let mut text_bytes = 0_u64;
    let mut ns_bindings: Vec<(u64, String, String)> = Vec::new();
    loop {
        buffer.clear();
        let event = reader
            .read_event_into(&mut buffer)
            .map_err(|e| IngestError::invalid(format!("invalid XML document: {e}")))?;
        match &event {
            Event::DocType(_) => {
                return Err(IngestError::invalid(
                    "DOCTYPE and entity declarations are forbidden",
                ));
            }
            Event::PI(pi) => {
                validate_pi(pi)?;
                text_bytes = text_bytes.saturating_add(pi.len() as u64);
            }
            Event::Start(start) | Event::Empty(start) => {
                if depth == 0 {
                    roots += 1;
                    if roots > 1 {
                        return Err(IngestError::invalid("multiple XML root elements"));
                    }
                }
                nodes += 1;
                bound(nodes, limits.max_xml_nodes, "max_xml_nodes")?;
                bound(depth + 1, limits.max_xml_depth, "max_xml_depth")?;
                let elem_depth = depth + 1;
                let is_abs_path = start.local_name().as_ref() == "absPath";
                let elem_name = is_abs_path.then(|| start.name().as_ref().to_owned());
                let mut non_ns_attrs: Vec<(String, String)> = Vec::new();
                for (i, attr) in start.attributes().enumerate() {
                    bound(
                        i as u64 + 1,
                        limits.max_xml_attrs_per_node,
                        "max_xml_attrs_per_node",
                    )?;
                    let attr = attr.map_err(|_| IngestError::invalid("invalid XML attribute"))?;
                    let key = attr.key.as_ref();
                    let value = attr
                        .normalized_value(XmlVersion::Implicit1_0)
                        .map_err(|e| IngestError::invalid(e.to_string()))?;
                    text_bytes = text_bytes.saturating_add(value.len() as u64);
                    if let Some(prefix) = namespace_prefix(key) {
                        reject_external_reference(key, &value, false)?;
                        ns_bindings.push((elem_depth, prefix.to_owned(), value.trim().to_owned()));
                    } else if is_abs_path {
                        non_ns_attrs.push((key.to_owned(), value.into_owned()));
                    } else {
                        reject_external_reference(key, &value, false)?;
                    }
                }
                if let Some(elem_name) = elem_name {
                    let allow_abs_path_url = is_excel_x15ac_abs_path(&elem_name, &ns_bindings);
                    for (key, value) in &non_ns_attrs {
                        reject_external_reference(key, value, allow_abs_path_url)?;
                    }
                }
                if matches!(event, Event::Start(_)) {
                    depth += 1;
                } else {
                    while ns_bindings.last().is_some_and(|(d, _, _)| *d > depth) {
                        ns_bindings.pop();
                    }
                }
            }
            Event::End(_) => {
                depth = depth
                    .checked_sub(1)
                    .ok_or_else(|| IngestError::invalid("unexpected XML closing tag"))?;
                while ns_bindings.last().is_some_and(|(d, _, _)| *d > depth) {
                    ns_bindings.pop();
                }
            }
            Event::Text(text) => {
                if depth == 0 && !text.trim().is_empty() {
                    return Err(IngestError::invalid("text outside XML root element"));
                }
                text_bytes = text_bytes.saturating_add(text.len() as u64);
            }
            Event::GeneralRef(reference) => {
                let ch = general_ref(reference)?;
                if depth == 0 {
                    return Err(IngestError::invalid("text outside XML root element"));
                }
                text_bytes = text_bytes.saturating_add(ch.len_utf8() as u64);
            }
            Event::CData(text) => {
                if depth == 0 {
                    return Err(IngestError::invalid("CDATA outside XML root element"));
                }
                text_bytes = text_bytes.saturating_add(text.len() as u64);
            }
            Event::Eof => {
                if depth != 0 || roots != 1 {
                    return Err(IngestError::invalid("incomplete XML document"));
                }
                return Ok(());
            }
            _ => {}
        }
        bound(text_bytes, limits.max_xml_text_bytes, "max_xml_text_bytes")?;
        visit(event)?;
    }
}

#[derive(Debug, Serialize)]
pub struct XmlNode {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub xml_path: Option<String>,
    pub attributes: BTreeMap<String, String>,
    pub text: String,
    pub children: Vec<XmlNode>,
}

pub struct XmlDocument {
    pub tree: XmlNode,
}

fn namespace_prefix(key: &str) -> Option<&str> {
    if key == "xmlns" {
        Some("")
    } else {
        key.strip_prefix("xmlns:")
    }
}

fn is_excel_x15ac_abs_path(element_name: &str, ns_bindings: &[(u64, String, String)]) -> bool {
    if element_name == "x15ac:absPath" {
        return true;
    }
    let (prefix, local) = element_name.split_once(':').unwrap_or(("", element_name));
    if local != "absPath" {
        return false;
    }
    ns_bindings
        .iter()
        .rev()
        .find(|(_, bound_prefix, _)| bound_prefix == prefix)
        .is_some_and(|(_, _, uri)| uri == EXCEL_X15AC_NS)
}

fn reject_external_reference(key: &str, value: &str, allow_excel_abs_path_url: bool) -> Result<()> {
    let name = key.rsplit(':').next().unwrap_or(key);
    let namespace = key == "xmlns" || key.starts_with("xmlns:");
    if allow_excel_abs_path_url && !namespace && key == "url" {
        return Ok(());
    }
    let value = value.trim();
    if (namespace && value.eq_ignore_ascii_case("http://www.w3.org/2001/xinclude"))
        || (!namespace
            && (matches!(name, "schemaLocation" | "noNamespaceSchemaLocation")
                || (matches!(name, "href" | "src" | "url" | "system" | "base")
                    && !value.starts_with('#'))))
    {
        return Err(IngestError::invalid("external XML reference"));
    }
    Ok(())
}

fn node(start: &BytesStart<'_>) -> Result<XmlNode> {
    Ok(XmlNode {
        name: start.name().as_ref().to_owned(),
        xml_path: None,
        attributes: attributes(start)?,
        text: String::new(),
        children: Vec::new(),
    })
}

fn is_valid_xml_char(ch: char) -> bool {
    matches!(
        ch,
        '\t' | '\n' | '\r' | '\u{20}'..='\u{D7FF}' | '\u{E000}'..='\u{FFFD}' | '\u{10000}'..='\u{10FFFF}'
    )
}

fn decode_pi_pseudo_attr(raw: &str) -> Result<String> {
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        let after_amp = &rest[amp + 1..];
        let Some(semi) = after_amp.find(';') else {
            return Err(IngestError::invalid(
                "malformed XML entity reference in processing instruction",
            ));
        };
        let entity = &after_amp[..semi];
        let ch = match entity {
            "amp" => '&',
            "lt" => '<',
            "gt" => '>',
            "quot" => '"',
            "apos" => '\'',
            _ if entity.starts_with("#x") || entity.starts_with("#X") => {
                let hex = &entity[2..];
                if hex.is_empty() || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return Err(IngestError::invalid(
                        "malformed hexadecimal XML character reference",
                    ));
                }
                let code = u32::from_str_radix(hex, 16)
                    .map_err(|_| IngestError::invalid("out-of-range XML character reference"))?;
                char::from_u32(code)
                    .filter(|&c| is_valid_xml_char(c))
                    .ok_or_else(|| IngestError::invalid("invalid XML character reference"))?
            }
            _ if entity.starts_with('#') => {
                let dec = &entity[1..];
                if dec.is_empty() || !dec.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(IngestError::invalid(
                        "malformed decimal XML character reference",
                    ));
                }
                let code = dec
                    .parse::<u32>()
                    .map_err(|_| IngestError::invalid("out-of-range XML character reference"))?;
                char::from_u32(code)
                    .filter(|&c| is_valid_xml_char(c))
                    .ok_or_else(|| IngestError::invalid("invalid XML character reference"))?
            }
            _ => {
                return Err(IngestError::invalid(
                    "unsupported XML entity reference in processing instruction",
                ));
            }
        };
        out.push(ch);
        rest = &after_amp[semi + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

fn validate_pi(text: &str) -> Result<()> {
    let (target, rest) = match text.find(char::is_whitespace) {
        Some(idx) => (&text[..idx], text[idx..].trim()),
        None => (text, ""),
    };
    if target != "xml-stylesheet" {
        return Err(IngestError::invalid(
            "XML processing instructions are forbidden",
        ));
    }
    let mut cursor = rest;
    while !cursor.is_empty() {
        let Some(eq) = cursor.find('=') else {
            return Err(IngestError::invalid(
                "XML processing instructions are forbidden",
            ));
        };
        let key = cursor[..eq].trim();
        if key.is_empty()
            || !key
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b':'))
        {
            return Err(IngestError::invalid(
                "XML processing instructions are forbidden",
            ));
        }
        let after_eq = cursor[eq + 1..].trim_start();
        let Some(quote) = after_eq.chars().next().filter(|&c| c == '"' || c == '\'') else {
            return Err(IngestError::invalid(
                "XML processing instructions are forbidden",
            ));
        };
        let after_quote = &after_eq[quote.len_utf8()..];
        let Some(end_quote) = after_quote.find(quote) else {
            return Err(IngestError::invalid(
                "XML processing instructions are forbidden",
            ));
        };
        let decoded = decode_pi_pseudo_attr(&after_quote[..end_quote])?;
        let value = decoded.trim();
        if value.chars().any(char::is_control) {
            return Err(IngestError::invalid("external XML reference"));
        }
        let lower = value.to_ascii_lowercase();
        if lower.contains("://")
            || lower.contains("file:")
            || lower.contains("http:")
            || lower.contains("https:")
            || lower.contains("ftp:")
            || lower.contains("data:")
            || lower.contains("javascript:")
            || lower.contains('\\')
            || lower.contains("..")
        {
            return Err(IngestError::invalid("external XML reference"));
        }
        if matches!(
            key.to_ascii_lowercase().as_str(),
            "href" | "src" | "url" | "base" | "system"
        ) && !value.starts_with('#')
            && (value.is_empty()
                || value.starts_with(['/', '\\'])
                || value.contains("//")
                || value.contains(':'))
        {
            return Err(IngestError::invalid("external XML reference"));
        }
        let remainder = &after_quote[end_quote + quote.len_utf8()..];
        if !remainder.is_empty() && !remainder.starts_with(char::is_whitespace) {
            return Err(IngestError::invalid(
                "XML processing instructions are forbidden",
            ));
        }
        cursor = remainder.trim_start();
    }
    Ok(())
}

fn find_xml_encoding_span(stripped: &[u8]) -> Option<(usize, usize)> {
    let leading_ws = stripped
        .iter()
        .take_while(|b| b.is_ascii_whitespace())
        .count();
    let after_ws = &stripped[leading_ws..];
    if !after_ws.starts_with(b"<?xml")
        || !after_ws
            .get(5)
            .is_some_and(|b| b.is_ascii_whitespace() || *b == b'?')
    {
        return None;
    }
    let search_limit = after_ws.len().min(512);
    let decl_end = after_ws[..search_limit]
        .windows(2)
        .position(|w| w == b"?>")?;
    let decl = &after_ws[5..decl_end];
    if !decl.is_ascii() {
        return None;
    }
    let mut pos = 0;
    while pos < decl.len() {
        while pos < decl.len() && decl[pos].is_ascii_whitespace() {
            pos += 1;
        }
        let key_start = pos;
        while pos < decl.len() && !decl[pos].is_ascii_whitespace() && decl[pos] != b'=' {
            pos += 1;
        }
        let key = &decl[key_start..pos];
        while pos < decl.len() && decl[pos].is_ascii_whitespace() {
            pos += 1;
        }
        if decl.get(pos) != Some(&b'=') {
            break;
        }
        pos += 1;
        while pos < decl.len() && decl[pos].is_ascii_whitespace() {
            pos += 1;
        }
        let Some(&quote) = decl.get(pos).filter(|&&q| q == b'"' || q == b'\'') else {
            break;
        };
        pos += 1;
        let val_start = pos;
        let Some(rel_end) = decl[val_start..].iter().position(|&b| b == quote) else {
            break;
        };
        let val_end = val_start + rel_end;
        if key.eq_ignore_ascii_case(b"encoding") {
            let offset = leading_ws + 5;
            return Some((offset + val_start, offset + val_end));
        }
        pos = val_end + 1;
    }
    None
}

fn decode_xml_bytes(bytes: &[u8]) -> Result<Cow<'_, [u8]>> {
    let stripped = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    if let Some((start, end)) = find_xml_encoding_span(stripped) {
        let enc = std::str::from_utf8(&stripped[start..end])
            .map_err(|_| IngestError::invalid("invalid XML encoding declaration"))?;
        if enc.eq_ignore_ascii_case("windows-1251") || enc.eq_ignore_ascii_case("cp1251") {
            let decoded = WINDOWS_1251
                .decode_without_bom_handling_and_without_replacement(stripped)
                .ok_or_else(|| IngestError::invalid("invalid windows-1251 XML content"))?;
            if decoded
                .chars()
                .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
            {
                return Err(IngestError::invalid("control characters in XML"));
            }
            let mut normalized = decoded.into_owned();
            normalized.replace_range(start..end, "UTF-8");
            return Ok(Cow::Owned(normalized.into_bytes()));
        }
        if enc.eq_ignore_ascii_case("utf-8") || enc.eq_ignore_ascii_case("utf8") {
            std::str::from_utf8(stripped).map_err(|_| IngestError::invalid("invalid UTF-8 XML"))?;
            return Ok(Cow::Borrowed(stripped));
        }
        if std::str::from_utf8(stripped).is_ok() {
            return Ok(Cow::Borrowed(stripped));
        }
        return Err(IngestError::invalid("unsupported XML encoding"));
    }

    if std::str::from_utf8(stripped).is_ok() {
        return Ok(Cow::Borrowed(stripped));
    }
    let decoded = WINDOWS_1251
        .decode_without_bom_handling_and_without_replacement(stripped)
        .ok_or_else(|| IngestError::invalid("invalid XML encoding"))?;
    if decoded
        .chars()
        .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
        || !decoded
            .chars()
            .any(|c| ('\u{0400}'..='\u{04FF}').contains(&c))
    {
        return Err(IngestError::invalid("expected UTF-8 or windows-1251 XML"));
    }
    Ok(Cow::Owned(decoded.into_owned().into_bytes()))
}

fn assign_paths(node: &mut XmlNode, xml_path: &str) {
    node.xml_path = Some(xml_path.to_owned());
    let mut sibling_counts = BTreeMap::new();
    for child in &mut node.children {
        let n = sibling_counts.entry(child.name.clone()).or_insert(0_u64);
        *n += 1;
        let path = format!("{xml_path}/{}[{n}]", child.name);
        assign_paths(child, &path);
    }
}

pub fn normalize_xml(bytes: &[u8], limits: &IngestLimits) -> Result<XmlDocument> {
    bound(bytes.len() as u64, limits.max_part_bytes, "max_part_bytes")?;
    let decoded = decode_xml_bytes(bytes)?;
    let mut stack = Vec::<XmlNode>::new();
    let mut root = None;
    scan_xml(decoded.as_ref(), limits, |event| {
        let completed = match event {
            Event::Start(start) => {
                stack.push(node(&start)?);
                None
            }
            Event::Empty(start) => Some(node(&start)?),
            Event::End(_) => stack.pop(),
            Event::Text(text) => {
                if let Some(node) = stack.last_mut() {
                    node.text.push_str(&text.xml10_content());
                }
                None
            }
            Event::GeneralRef(reference) => {
                if let Some(node) = stack.last_mut() {
                    node.text.push(general_ref(&reference)?);
                }
                None
            }
            Event::CData(text) => {
                if let Some(node) = stack.last_mut() {
                    node.text.push_str(&text.xml10_content());
                }
                None
            }
            _ => None,
        };
        if let Some(node) = completed {
            if let Some(parent) = stack.last_mut() {
                parent.children.push(node);
            } else {
                root = Some(node);
            }
        }
        Ok(())
    })?;
    let mut tree = root.ok_or_else(|| IngestError::invalid("missing XML root element"))?;
    let root_path = format!("/{}[1]", tree.name);
    assign_paths(&mut tree, &root_path);
    Ok(XmlDocument { tree })
}

pub(crate) fn decimal(value: &str) -> Result<Decimal> {
    let parsed = if value.contains(['e', 'E']) {
        let (mantissa, exponent) = value
            .split_once(['e', 'E'])
            .ok_or_else(|| IngestError::invalid("invalid decimal exponent"))?;
        let exp: i32 = exponent
            .parse()
            .map_err(|_| IngestError::invalid("invalid decimal exponent"))?;
        let unsigned = mantissa.strip_prefix(['-', '+']).unwrap_or(mantissa);
        let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
        if whole.len() + fraction.len() > 128
            || whole.is_empty() && fraction.is_empty()
            || !whole
                .bytes()
                .chain(fraction.bytes())
                .all(|byte| byte.is_ascii_digit())
            || !(-128..=128).contains(&exp)
        {
            return Err(IngestError::invalid("invalid decimal mantissa or exponent"));
        }
        let digits = format!("{whole}{fraction}");
        let point = whole.len() as i32 + exp;
        let sign = if mantissa.starts_with('-') { "-" } else { "" };
        let expanded = if point <= 0 {
            format!("{sign}0.{}{digits}", "0".repeat((-point) as usize))
        } else if point as usize >= digits.len() {
            format!(
                "{sign}{digits}{}",
                "0".repeat(point as usize - digits.len())
            )
        } else {
            let (whole, fraction) = digits.split_at(point as usize);
            format!("{sign}{whole}.{fraction}")
        };
        Decimal::from_str_exact(&expanded)
    } else {
        Decimal::from_str_exact(value)
    };
    parsed.map_err(|_| IngestError::invalid("invalid decimal or unsupported precision"))
}
