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
const OLE_END: u32 = 0xffff_fffe;
const OLE_FREE: u32 = 0xffff_ffff;
const MAX_OLE_DIR_ENTRIES: usize = 16_384;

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
    Md,
    Json,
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
            Self::Md => "md",
            Self::Json => "json",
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
        return detect_ole_format(bytes, limits);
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

fn ole_u16(bytes: &[u8], offset: usize) -> Result<u16> {
    bytes
        .get(offset..offset + 2)
        .and_then(|slice| slice.try_into().ok())
        .map(u16::from_le_bytes)
        .ok_or_else(|| IngestError::invalid("truncated OLE2 compound file"))
}

fn ole_u32(bytes: &[u8], offset: usize) -> Result<u32> {
    bytes
        .get(offset..offset + 4)
        .and_then(|slice| slice.try_into().ok())
        .map(u32::from_le_bytes)
        .ok_or_else(|| IngestError::invalid("truncated OLE2 compound file"))
}

fn ole_sector(sectors: &[u8], sector_size: usize, id: u32) -> Result<&[u8]> {
    let start = (id as usize)
        .checked_mul(sector_size)
        .ok_or_else(|| IngestError::invalid("OLE2 sector offset overflow"))?;
    let end = start
        .checked_add(sector_size)
        .ok_or_else(|| IngestError::invalid("OLE2 sector end overflow"))?;
    sectors
        .get(start..end)
        .ok_or_else(|| IngestError::invalid("truncated or out-of-range OLE2 sector"))
}

fn ole_fat_next(difat: &[u32], sectors: &[u8], sector_size: usize, sector_id: u32) -> Result<u32> {
    let entries_per_sector = sector_size / 4;
    let fat_index = (sector_id as usize) / entries_per_sector;
    let entry_index = (sector_id as usize) % entries_per_sector;
    let fat_sector_id = *difat
        .get(fat_index)
        .ok_or_else(|| IngestError::invalid("OLE2 FAT index out of bounds"))?;
    let fat_sector = ole_sector(sectors, sector_size, fat_sector_id)?;
    ole_u32(fat_sector, entry_index * 4)
}

fn detect_ole_format(bytes: &[u8], limits: &IngestLimits) -> Result<DetectedFormat> {
    bound(
        bytes.len() as u64,
        limits.max_ole_file_bytes,
        "max_ole_file_bytes",
    )?;
    if bytes.len() < 512 {
        return Err(IngestError::invalid("truncated OLE2 compound file header"));
    }
    if ole_u16(bytes, 28)? != 0xfffe {
        return Err(IngestError::invalid("invalid OLE2 byte order"));
    }
    let sector_shift = ole_u16(bytes, 30)?;
    if !matches!(sector_shift, 9 | 12) {
        return Err(IngestError::invalid("unsupported OLE2 sector shift"));
    }
    let sector_size = 1usize << sector_shift;
    let sectors = bytes
        .get(sector_size..)
        .filter(|tail| tail.len() >= sector_size)
        .ok_or_else(|| IngestError::invalid("truncated OLE2 compound file sectors"))?;
    let total_sectors = sectors.len() / sector_size;
    let num_fat_sectors = ole_u32(bytes, 44)? as usize;
    let first_dir_sector = ole_u32(bytes, 48)?;
    let first_difat_sector = ole_u32(bytes, 68)?;
    let num_difat_sectors = ole_u32(bytes, 72)? as usize;
    if num_fat_sectors == 0 || num_fat_sectors > total_sectors || num_difat_sectors > total_sectors
    {
        return Err(IngestError::invalid("malformed OLE2 FAT geometry"));
    }

    let mut difat = Vec::with_capacity(num_fat_sectors.min(109));
    for chunk in bytes[76..512].as_chunks::<4>().0 {
        if difat.len() == num_fat_sectors {
            break;
        }
        let id = u32::from_le_bytes(*chunk);
        if id != OLE_FREE {
            if id as usize >= total_sectors {
                return Err(IngestError::invalid("invalid OLE2 DIFAT sector reference"));
            }
            difat.push(id);
        }
    }

    let mut next_difat = first_difat_sector;
    let mut seen_difat = HashSet::new();
    while next_difat != OLE_END && next_difat != OLE_FREE {
        if !seen_difat.insert(next_difat) || seen_difat.len() > num_difat_sectors {
            return Err(IngestError::invalid("corrupt OLE2 DIFAT chain"));
        }
        let sector = ole_sector(sectors, sector_size, next_difat)?;
        for chunk in sector[..sector_size - 4].as_chunks::<4>().0 {
            if difat.len() == num_fat_sectors {
                break;
            }
            let id = u32::from_le_bytes(*chunk);
            if id != OLE_FREE {
                if id as usize >= total_sectors {
                    return Err(IngestError::invalid("invalid OLE2 DIFAT sector reference"));
                }
                difat.push(id);
            }
        }
        next_difat = ole_u32(sector, sector_size - 4)?;
    }
    if difat.len() != num_fat_sectors {
        return Err(IngestError::invalid("incomplete OLE2 FAT sector table"));
    }

    let mut dir_entries = Vec::new();
    let mut dir_sector = first_dir_sector;
    let mut seen_dir = HashSet::new();
    while dir_sector != OLE_END {
        if dir_sector == OLE_FREE || !seen_dir.insert(dir_sector) || seen_dir.len() > total_sectors
        {
            return Err(IngestError::invalid("corrupt OLE2 directory chain"));
        }
        let sector = ole_sector(sectors, sector_size, dir_sector)?;
        for entry in sector.as_chunks::<128>().0 {
            if dir_entries.len() >= MAX_OLE_DIR_ENTRIES {
                return Err(IngestError::Limit("max_ole_streams"));
            }
            dir_entries.push(entry);
        }
        dir_sector = ole_fat_next(&difat, sectors, sector_size, dir_sector)?;
    }

    let root = dir_entries
        .first()
        .copied()
        .filter(|entry| entry[66] == 5)
        .ok_or_else(|| IngestError::invalid("missing OLE2 root storage entry"))?;
    let root_child = ole_u32(root, 76)?;

    let mut has_workbook = false;
    let mut has_conflicting_marker = false;
    let mut visited = HashSet::new();
    let mut stack = Vec::new();
    if root_child != OLE_FREE {
        stack.push(root_child);
    }
    while let Some(id) = stack.pop() {
        if !visited.insert(id) {
            return Err(IngestError::invalid("cyclic OLE2 root directory tree"));
        }
        let entry = dir_entries
            .get(id as usize)
            .copied()
            .ok_or_else(|| IngestError::invalid("out-of-bounds OLE2 directory entry"))?;
        if entry[66] == 0 {
            return Err(IngestError::invalid("unallocated OLE2 directory entry"));
        }
        // Walk ONLY root storage's sibling red-black tree (left/right links);
        // never descend into child_id of nested sub-storages.
        let left_id = ole_u32(entry, 68)?;
        let right_id = ole_u32(entry, 72)?;
        if left_id != OLE_FREE {
            stack.push(left_id);
        }
        if right_id != OLE_FREE {
            stack.push(right_id);
        }
        if entry[66] != 2 {
            continue;
        }
        let name_bytes = usize::from(u16::from_le_bytes([entry[64], entry[65]]));
        if !(2..=64).contains(&name_bytes) || !name_bytes.is_multiple_of(2) {
            continue;
        }
        let raw_name = &entry[..name_bytes - 2];
        let (name, _) = encoding_rs::UTF_16LE.decode_without_bom_handling(raw_name);
        if name.eq_ignore_ascii_case("Workbook") || name.eq_ignore_ascii_case("Book") {
            has_workbook = true;
        } else if name.eq_ignore_ascii_case("WordDocument")
            || name.eq_ignore_ascii_case("PowerPoint Document")
        {
            has_conflicting_marker = true;
        }
    }

    if has_conflicting_marker {
        Err(IngestError::unsupported(
            "unsupported OLE2 document (non-Excel top-level stream)",
        ))
    } else if has_workbook {
        Ok(DetectedFormat::Xls)
    } else {
        Err(IngestError::unsupported(
            "unsupported OLE2 compound document",
        ))
    }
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

pub(crate) fn is_xl_embeddings_entry(name: &str, is_dir: bool) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.starts_with("xl/embeddings/")
        || (is_dir && lower == "xl/embeddings")
        || lower.starts_with("xl/printersettings/")
        || (is_dir && lower == "xl/printersettings")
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
    let mut xlsx = false;
    let mut xlsb = false;
    let mut gsfx = false;
    let mut docx = false;
    let mut odf_content = false;
    let mut odf_mimetype = false;
    for index in 0..archive.len() {
        let entry = archive.by_index(index)?;
        let name = entry.name();
        if !safe_zip_name(name)
            || !seen.insert(name.trim_end_matches('/').to_ascii_lowercase())
            || entry
                .unix_mode()
                .is_some_and(|mode| !matches!(mode & 0o170000, 0 | 0o040000 | 0o100000))
        {
            return Err(IngestError::invalid("unsafe or duplicate ZIP entry"));
        }
        let lower = name.to_ascii_lowercase();
        xlsx |= lower == "xl/workbook.xml" && !entry.is_dir();
        xlsb |= lower == "xl/workbook.bin" && !entry.is_dir();
        gsfx |= lower == "data.xml" && !entry.is_dir();
        docx |= lower == "word/document.xml" && !entry.is_dir();
        odf_content |= lower == "content.xml" && !entry.is_dir();
        odf_mimetype |= lower == "mimetype" && !entry.is_dir();
    }
    let odf = odf_content && odf_mimetype;
    let format = match (xlsx, xlsb, gsfx, docx, odf) {
        (true, false, _, false, false) => DetectedFormat::Xlsx,
        (false, true, _, false, false) => DetectedFormat::Xlsb,
        (false, false, true, false, false) => DetectedFormat::Txt,
        (false, false, false, true, false) => DetectedFormat::Txt,
        (false, false, false, false, true) => DetectedFormat::Txt,
        _ => return Err(IngestError::invalid("unknown or ambiguous workbook ZIP")),
    };
    let max_ratio = if format == DetectedFormat::Xlsx {
        limits.max_xlsx_compression_ratio
    } else {
        limits.max_zip_compression_ratio
    };

    let mut total = 0_u64;
    for index in 0..archive.len() {
        let mut entry = archive.by_index(index)?;
        let name = entry.name().to_owned();
        let skip_embedded_attachment = (format == DetectedFormat::Xlsx
            && is_xl_embeddings_entry(&name, entry.is_dir()))
            || (gsfx && !entry.is_dir() && name.to_ascii_lowercase().starts_with("attachments/"));
        if skip_embedded_attachment {
            // Count skipped xl/embeddings/ and GSFX Attachments/ entries' declared uncompressed
            // sizes against the total archive byte budget without extracting them.
            let next_total = total.checked_add(entry.size()).ok_or(IngestError::Limit(
                "ZIP entry size, total size or compression ratio",
            ))?;
            bound(
                next_total,
                limits.max_zip_total_uncompressed_bytes,
                "ZIP entry size, total size or compression ratio",
            )?;
            total = next_total;
            continue;
        }
        let allowed = limits
            .max_zip_entry_uncompressed_bytes
            .min(
                limits
                    .max_zip_total_uncompressed_bytes
                    .saturating_sub(total),
            )
            .min(entry.compressed_size().saturating_mul(max_ratio));
        if entry.size() > allowed {
            return Err(IngestError::Limit(
                "ZIP entry size, total size or compression ratio",
            ));
        }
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
        total = total.checked_add(actual).ok_or(IngestError::Limit(
            "ZIP entry size, total size or compression ratio",
        ))?;
    }
    Ok(format)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use zip::write::SimpleFileOptions;

    fn make_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut buf = Cursor::new(Vec::new());
        {
            let mut writer = zip::ZipWriter::new(&mut buf);
            let opts = SimpleFileOptions::default();
            for (name, data) in entries {
                writer.start_file(*name, opts).expect("start_file");
                writer.write_all(data).expect("write_all");
            }
            writer.finish().expect("finish");
        }
        buf.into_inner()
    }

    #[test]
    fn verify_zip_bounds_accepts_ooxml_docx() {
        let docx = make_zip(&[
            ("[Content_Types].xml", b"<Types/>"),
            ("word/document.xml", b"<w:document/>"),
        ]);
        let fmt = verify_zip_bounds(&docx, &IngestLimits::default()).expect("docx accepted");
        assert_eq!(fmt, DetectedFormat::Txt);
    }

    #[test]
    fn verify_zip_bounds_accepts_gsfx_with_nested_xlsx_attachments() {
        let nested_xlsx = make_zip(&[("xl/workbook.xml", b"<workbook/>")]);
        let gsfx = make_zip(&[
            ("Properties.txt", b"GrandSmeta"),
            ("Data.xml", b"<Document/>"),
            ("Attachments/ABC123/price.xlsx", &nested_xlsx),
        ]);
        let fmt = verify_zip_bounds(&gsfx, &IngestLimits::default()).expect("gsfx accepted");
        assert_eq!(fmt, DetectedFormat::Txt);
    }

    #[test]
    fn verify_zip_bounds_accepts_opendocument_ods() {
        let ods = make_zip(&[
            ("mimetype", b"application/vnd.oasis.opendocument.spreadsheet"),
            ("content.xml", b"<office:document-content/>"),
            ("META-INF/manifest.xml", b"<manifest:manifest/>"),
        ]);
        let fmt = verify_zip_bounds(&ods, &IngestLimits::default()).expect("ods accepted");
        assert_eq!(fmt, DetectedFormat::Txt);
    }
}
