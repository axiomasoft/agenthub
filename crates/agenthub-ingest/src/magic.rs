//! Content detection and streaming ZIP verification.

use std::{
    borrow::Cow,
    collections::HashSet,
    io::{self, Cursor, Read},
};

use encoding_rs::WINDOWS_1251;
use serde::{Deserialize, Serialize};
use zip::ZipArchive;

use crate::{IngestError, IngestLimits, Result, limits::bound};

const OLE: &[u8] = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DetectedFormat {
    Xlsx,
    Xlsb,
    Xls,
    XmlGge,
    Pdf,
    Csv,
    Txt,
}

impl DetectedFormat {
    pub fn extension(self) -> &'static str {
        match self {
            Self::Xlsx => "xlsx",
            Self::Xlsb => "xlsb",
            Self::Xls => "xls",
            Self::XmlGge => "xml",
            Self::Pdf => "pdf",
            Self::Csv => "csv",
            Self::Txt => "txt",
        }
    }
}

pub fn detect_format(bytes: &[u8], limits: &IngestLimits) -> Result<DetectedFormat> {
    use DetectedFormat::*;
    bound(bytes.len() as u64, limits.max_part_bytes, "max_part_bytes")?;
    if bytes.starts_with(b"PK\x03\x04") {
        return verify_zip_bounds(bytes, limits);
    }
    if bytes.starts_with(OLE) {
        return Ok(Xls);
    }
    if bytes.starts_with(b"%PDF-") {
        return Ok(Pdf);
    }
    let text = decode_text(bytes)?;
    let start = text.trim_start();
    if start
        .strip_prefix('<')
        .and_then(|tail| tail.chars().next())
        .is_some_and(|first| first.is_alphabetic() || matches!(first, '?' | '!' | '_' | ':'))
    {
        return Ok(XmlGge);
    }
    Ok(
        if start
            .lines()
            .next()
            .is_some_and(|line| line.contains([';', ',']))
        {
            Csv
        } else {
            Txt
        },
    )
}

pub(crate) fn decode_text(bytes: &[u8]) -> Result<Cow<'_, str>> {
    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    let text = match std::str::from_utf8(bytes) {
        Ok(text) => Cow::Borrowed(text),
        Err(_) => WINDOWS_1251
            .decode_without_bom_handling_and_without_replacement(bytes)
            .ok_or_else(|| IngestError::invalid("unknown file format"))?,
    };
    if text
        .chars()
        .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
    {
        return Err(IngestError::invalid("unknown binary format"));
    }
    Ok(text)
}

fn nested_archive(name: &str, prefix: &[u8]) -> bool {
    let extension = name
        .rsplit_once('.')
        .map(|(_, suffix)| suffix.to_ascii_lowercase());
    matches!(
        extension.as_deref(),
        Some(
            "zip"
                | "xlsx"
                | "xlsb"
                | "xlsm"
                | "xls"
                | "ods"
                | "docx"
                | "pptx"
                | "jar"
                | "7z"
                | "rar"
                | "tar"
                | "gz"
                | "bz2"
                | "xz"
                | "zst"
        )
    ) || [
        b"PK\x03\x04".as_slice(),
        b"PK\x05\x06",
        b"PK\x07\x08",
        OLE,
        b"7z\xbc\xaf\x27\x1c",
        b"Rar!",
        b"\x1f\x8b",
        b"BZh",
        b"\xfd7zXZ\x00",
        b"\x28\xb5\x2f\xfd",
    ]
    .iter()
    .any(|magic| prefix.starts_with(magic))
        || prefix.get(257..262) == Some(b"ustar")
}

pub(crate) fn safe_zip_name(name: &str) -> bool {
    !name.contains(['\\', ':', '\0'])
        && name
            .trim_end_matches('/')
            .split('/')
            .all(|part| !matches!(part, "" | "." | ".."))
}

fn zip_field<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N]> {
    bytes
        .get(offset..offset + N)
        .and_then(|value| value.try_into().ok())
        .ok_or_else(|| IngestError::invalid("truncated ZIP directory"))
}

fn directory_bounds(bytes: &[u8], max_entries: u64) -> Result<(u64, u64)> {
    let invalid = || IngestError::invalid("invalid ZIP directory");
    let is_footer = |offset: usize, block: &[u8]| {
        block.starts_with(b"PK\x05\x06")
            && usize::from(u16::from_le_bytes([block[20], block[21]]))
                <= bytes.len() - offset - block.len()
    };
    let end = bytes
        .windows(22)
        .enumerate()
        .rev()
        .find_map(|(offset, block)| is_footer(offset, block).then_some(offset))
        .ok_or_else(invalid)?;
    let footer = &bytes[end..];
    let disk_count = u16::from_le_bytes(zip_field(footer, 8)?);
    let count = u16::from_le_bytes(zip_field(footer, 10)?);
    let size = u32::from_le_bytes(zip_field(footer, 12)?);
    let start = u32::from_le_bytes(zip_field(footer, 16)?);
    if zip_field::<4>(footer, 4)? != [0; 4] || disk_count != count {
        return Err(invalid());
    }
    let locator = end
        .checked_sub(20)
        .filter(|&offset| bytes[offset..].starts_with(b"PK\x06\x07"));
    let (start, size, count, end) = if let Some(locator) = locator {
        let record = usize::try_from(u64::from_le_bytes(zip_field(&bytes[locator..], 8)?))
            .map_err(|_| invalid())?;
        let data = bytes
            .get(record..locator)
            .filter(|data| data.len() >= 56 && data.starts_with(b"PK\x06\x06"))
            .ok_or_else(invalid)?;
        if u64::from_le_bytes(zip_field(data, 4)?) != (data.len() - 12) as u64
            || zip_field::<8>(data, 16)? != [0; 8]
            || zip_field::<4>(&bytes[locator..], 4)? != [0; 4]
            || u32::from_le_bytes(zip_field(&bytes[locator..], 16)?) != 1
            || zip_field::<8>(data, 24)? != zip_field::<8>(data, 32)?
        {
            return Err(invalid());
        }
        let zip64_start = u64::from_le_bytes(zip_field(data, 48)?);
        let zip64_size = u64::from_le_bytes(zip_field(data, 40)?);
        let zip64_count = u64::from_le_bytes(zip_field(data, 32)?);
        if (start != u32::MAX && u64::from(start) != zip64_start)
            || (size != u32::MAX && u64::from(size) != zip64_size)
            || (count != u16::MAX && u64::from(count) != zip64_count)
        {
            return Err(invalid());
        }
        (zip64_start, zip64_size, zip64_count, record)
    } else {
        (u64::from(start), u64::from(size), u64::from(count), end)
    };
    bound(count, max_entries, "max_zip_entries")?;
    if start.checked_add(size) != Some(end as u64) {
        return Err(invalid());
    }
    let mut rest = &bytes[start as usize..end];
    let mut entries = 0_u64;
    while !rest.is_empty() {
        if !rest.starts_with(b"PK\x01\x02") {
            return Err(invalid());
        }
        entries += 1;
        bound(entries, max_entries, "max_zip_entries")?;
        let length = |offset| zip_field(rest, offset).map(|n| usize::from(u16::from_le_bytes(n)));
        let end = 46 + length(28)? + length(30)? + length(32)?;
        rest = rest.get(end..).ok_or_else(invalid)?;
    }
    if entries != count {
        return Err(invalid());
    }
    // The ZIP reader can fall back to earlier end records if metadata parsing
    // fails. Require an unambiguous footer before letting it allocate an index.
    if bytes
        .windows(22)
        .take(end)
        .enumerate()
        .any(|(offset, block)| is_footer(offset, block))
    {
        return Err(IngestError::invalid("ambiguous ZIP footer"));
    }
    Ok((start, entries))
}

pub fn verify_zip_bounds(bytes: &[u8], limits: &IngestLimits) -> Result<DetectedFormat> {
    bound(bytes.len() as u64, limits.max_part_bytes, "max_part_bytes")?;
    let (start, entries) = directory_bounds(bytes, limits.max_zip_entries)?;
    let mut archive = ZipArchive::new(Cursor::new(bytes))?;
    // zip indexes entries by name, so an exact duplicate would be hidden.
    if archive.central_directory_start() != start || archive.len() as u64 != entries {
        return Err(IngestError::invalid("ambiguous ZIP directory"));
    }
    let mut seen = HashSet::new();
    let mut total = 0_u64;
    let mut xlsx = false;
    let mut xlsb = false;
    for index in 0..archive.len() {
        let mut entry = archive.by_index(index)?;
        let name = entry.name();
        if !safe_zip_name(name)
            || !seen.insert(name.trim_end_matches('/').to_ascii_lowercase())
            || entry
                .unix_mode()
                .is_some_and(|mode| !matches!(mode & 0o170000, 0 | 0o040000 | 0o100000))
        {
            return Err(IngestError::invalid("unsafe or duplicate ZIP entry"));
        }
        xlsx |= name == "xl/workbook.xml" && !entry.is_dir();
        xlsb |= name == "xl/workbook.bin" && !entry.is_dir();

        let allowed = limits
            .max_zip_entry_uncompressed_bytes
            .min(
                limits
                    .max_zip_total_uncompressed_bytes
                    .saturating_sub(total),
            )
            .min(
                entry
                    .compressed_size()
                    .saturating_mul(limits.max_zip_compression_ratio),
            );
        if entry.size() > allowed {
            return Err(IngestError::Limit(
                "ZIP entry size, total size or compression ratio",
            ));
        }
        let name = name.to_owned();
        let mut reader = (&mut entry).take(allowed.saturating_add(1));
        let mut prefix = Vec::new();
        (&mut reader).take(512).read_to_end(&mut prefix)?;
        if nested_archive(&name, &prefix) {
            return Err(IngestError::invalid("nested archive in workbook"));
        }
        let actual = prefix.len() as u64 + io::copy(&mut reader, &mut io::sink())?;
        bound(
            actual,
            allowed,
            "ZIP entry size, total size or compression ratio",
        )?;
        if actual != entry.size() {
            return Err(IngestError::invalid("ZIP entry size mismatch"));
        }
        total += actual;
    }
    match (xlsx, xlsb) {
        (true, false) => Ok(DetectedFormat::Xlsx),
        (false, true) => Ok(DetectedFormat::Xlsb),
        _ => Err(IngestError::invalid("unknown or ambiguous workbook ZIP")),
    }
}
