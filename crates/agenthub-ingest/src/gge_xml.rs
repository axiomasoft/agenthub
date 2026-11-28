//! Bounded XML parsing and GGE source coordinates.

use std::{collections::BTreeMap, io::BufRead};

use quick_xml::{
    Reader,
    events::{BytesStart, Event},
};
use rust_decimal::Decimal;
use serde::Serialize;

use crate::{
    EstimateSourceIndex, IngestError, IngestLimits, Result, SourceLineExpectation,
    SourceSectionExpectation, limits::bound,
};

pub(crate) fn attributes(element: &BytesStart<'_>) -> Result<BTreeMap<String, String>> {
    element
        .attributes()
        .map(|attr| {
            let attr = attr.map_err(|_| IngestError::invalid("invalid XML attribute"))?;
            Ok((
                xml_name(attr.key.as_ref())?,
                attr.unescape_value()?.into_owned(),
            ))
        })
        .collect()
}

fn xml_name(name: &[u8]) -> Result<String> {
    std::str::from_utf8(name)
        .map(str::to_owned)
        .map_err(|_| IngestError::invalid("expected UTF-8 XML name"))
}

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
    loop {
        buffer.clear();
        let event = reader.read_event_into(&mut buffer)?;
        match &event {
            Event::DocType(_) => {
                return Err(IngestError::invalid(
                    "DOCTYPE and entity declarations are forbidden",
                ));
            }
            Event::PI(_) => {
                return Err(IngestError::invalid(
                    "XML processing instructions are forbidden",
                ));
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
                for (i, attr) in start.attributes().enumerate() {
                    bound(
                        i as u64 + 1,
                        limits.max_xml_attrs_per_node,
                        "max_xml_attrs_per_node",
                    )?;
                    let attr = attr.map_err(|_| IngestError::invalid("invalid XML attribute"))?;
                    let value = attr.unescape_value()?;
                    reject_external_reference(attr.key.as_ref(), &value)?;
                    text_bytes = text_bytes.saturating_add(value.len() as u64);
                }
                if matches!(event, Event::Start(_)) {
                    depth += 1;
                }
            }
            Event::End(_) => {
                depth = depth
                    .checked_sub(1)
                    .ok_or_else(|| IngestError::invalid("unexpected XML closing tag"))?;
            }
            Event::Text(text) => {
                let text = text.unescape()?;
                if depth == 0 && !text.trim().is_empty() {
                    return Err(IngestError::invalid("text outside XML root element"));
                }
                text_bytes = text_bytes.saturating_add(text.len() as u64);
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
pub struct GgeNode {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub xml_path: Option<String>,
    pub attributes: BTreeMap<String, String>,
    pub text: String,
    pub children: Vec<GgeNode>,
}

pub struct GgeDocument {
    pub tree: GgeNode,
    pub source_index: EstimateSourceIndex,
}

fn reject_external_reference(key: &[u8], value: &str) -> Result<()> {
    let name = key.rsplit(|&b| b == b':').next().unwrap_or(key);
    let namespace = key == b"xmlns" || key.starts_with(b"xmlns:");
    let value = value.trim();
    if (namespace && value.eq_ignore_ascii_case("http://www.w3.org/2001/xinclude"))
        || (!namespace
            && (matches!(name, b"schemaLocation" | b"noNamespaceSchemaLocation")
                || (matches!(name, b"href" | b"src" | b"url" | b"system" | b"base")
                    && !value.starts_with('#'))))
    {
        return Err(IngestError::invalid("external XML reference"));
    }
    Ok(())
}

fn node(start: &BytesStart<'_>) -> Result<GgeNode> {
    Ok(GgeNode {
        name: xml_name(start.name().as_ref())?,
        xml_path: None,
        attributes: attributes(start)?,
        text: String::new(),
        children: Vec::new(),
    })
}

fn local_name(name: &str) -> &str {
    name.rsplit(':').next().unwrap_or(name)
}

pub fn normalize_gge(bytes: &[u8], limits: &IngestLimits) -> Result<GgeDocument> {
    bound(bytes.len() as u64, limits.max_part_bytes, "max_part_bytes")?;
    let mut stack = Vec::<GgeNode>::new();
    let mut root = None;
    scan_xml(bytes, limits, |event| {
        let completed = match event {
            Event::Start(start) => {
                stack.push(node(&start)?);
                None
            }
            Event::Empty(start) => Some(node(&start)?),
            Event::End(_) => stack.pop(),
            Event::Text(text) => {
                if let Some(node) = stack.last_mut() {
                    node.text.push_str(&text.unescape()?);
                }
                None
            }
            Event::CData(text) => {
                let text = text
                    .decode()
                    .map_err(|error| IngestError::invalid(error.to_string()))?;
                if let Some(node) = stack.last_mut() {
                    node.text.push_str(&text);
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
    let mut tree = root.ok_or_else(|| IngestError::invalid("missing GGE root"))?;
    let mut source_index = EstimateSourceIndex::default();
    let root_path = format!("/{}[1]", tree.name);
    index_node(&mut tree, &root_path, None, &mut source_index)?;
    Ok(GgeDocument { tree, source_index })
}

fn field<'a>(node: &'a GgeNode, aliases: &[&str]) -> Option<&'a str> {
    aliases
        .iter()
        .find_map(|alias| {
            node.attributes
                .iter()
                .find(|(name, _)| local_name(name).eq_ignore_ascii_case(alias))
                .map(|(_, value)| value.as_str())
                .or_else(|| {
                    node.children
                        .iter()
                        .find(|child| local_name(&child.name).eq_ignore_ascii_case(alias))
                        .map(|child| child.text.trim())
                })
        })
        .filter(|value| !value.is_empty())
}

pub(crate) fn decimal(value: &str) -> Result<Decimal> {
    let parsed = if value.contains(['e', 'E']) {
        // from_scientific permits scale adjustment, so verify by expanding and
        // using the exact parser used for plain decimals.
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

fn index_node(
    node: &mut GgeNode,
    xml_path: &str,
    parent_section: Option<&str>,
    index: &mut EstimateSourceIndex,
) -> Result<()> {
    let tag = local_name(&node.name).to_ascii_lowercase();
    let is_line =
        matches!(tag.as_str(), "line" | "position") || tag == "item" && parent_section.is_some();
    let number = |names: &[&str]| {
        field(node, names)
            .map(|value| {
                decimal(value.trim()).map_err(|_| {
                    IngestError::invalid(format!(
                        "invalid estimate number for {} at {xml_path}",
                        names.join("/")
                    ))
                })
            })
            .transpose()
    };
    let mut section = parent_section.map(str::to_owned);
    if tag == "section" {
        let id = field(node, &["section_id", "SectionId", "Number", "Id"]).ok_or_else(|| {
            IngestError::invalid(format!("missing GGE section identifier at {xml_path}"))
        })?;
        let total = number(&["document_reported_section_total", "SectionTotal", "Total"])?
            .ok_or_else(|| {
                IngestError::invalid(format!("missing GGE section total at {xml_path}"))
            })?;
        index.expected_sections.insert(
            xml_path.to_owned(),
            SourceSectionExpectation {
                section_id: id.to_owned(),
                limited_charges_total: number(&["limited_charges_total", "LimitedChargesTotal"])?
                    .unwrap_or(Decimal::ZERO),
                document_reported_section_total: total,
            },
        );
        section = Some(id.to_owned());
    }
    if is_line {
        let required = |names: &[&str]| {
            number(names)?.ok_or_else(|| {
                IngestError::invalid(format!("missing {} at {xml_path}", names.join("/")))
            })
        };
        let section_id = section.as_deref().ok_or_else(|| {
            IngestError::invalid(format!("GGE position outside section at {xml_path}"))
        })?;
        let position =
            field(node, &["position_no", "PositionNo", "Number", "Id"]).ok_or_else(|| {
                IngestError::invalid(format!("missing GGE position number at {xml_path}"))
            })?;
        index.expected_lines.insert(
            xml_path.to_owned(),
            SourceLineExpectation {
                section_id: section_id.to_owned(),
                position_no: position.to_owned(),
                qty: required(&["qty", "Quantity"])?,
                unit_price: required(&["unit_price", "UnitPrice"])?,
                combined_coeff: number(&["combined_coeff", "CombinedCoeff", "Coefficient"])?
                    .unwrap_or(Decimal::ONE),
                price_index: number(&["price_index", "PriceIndex", "Index"])?
                    .unwrap_or(Decimal::ONE),
                document_reported_total: required(&[
                    "document_reported_total",
                    "LineTotal",
                    "Total",
                ])?,
            },
        );
    }
    if matches!(
        tag.as_str(),
        "construction" | "object" | "localestimate" | "estimate"
    ) && let Some(total) = number(&["document_reported_grand_total", "GrandTotal"])?
        && index.expected_document_grand_total.replace(total).is_some()
    {
        return Err(IngestError::invalid("multiple GGE document totals"));
    }
    if tag == "section" || is_line {
        node.xml_path = Some(xml_path.to_owned());
    }
    let mut sibling_counts = BTreeMap::new();
    for child in &mut node.children {
        let n = sibling_counts.entry(child.name.clone()).or_insert(0_u64);
        *n += 1;
        let path = format!("{xml_path}/{}[{n}]", child.name);
        index_node(child, &path, section.as_deref(), index)?;
    }
    Ok(())
}
