//! Content detection and OLE2/text/ZIP magic classification.

use std::{borrow::Cow, collections::HashSet};

use encoding_rs::WINDOWS_1251;
use serde::{Deserialize, Serialize};

use crate::{
    IngestError, IngestLimits, Result,
    limits::bound,
    zip_profiles::{Detection, ZipProfileSet, verify_zip},
};

pub(crate) const OLE: &[u8] = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1";
const OLE_END: u32 = 0xffff_fffe;
const OLE_FREE: u32 = 0xffff_ffff;
const MAX_OLE_DIR_ENTRIES: usize = 16_384;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DetectedFormat {
    Xlsx,
    Xlsb,
    Xls,
    Docx,
    Ods,
    #[serde(alias = "xml_gge")] // domain-leak-allow: legacy alias, remove in v1.2
    Xml,
    Pdf,
    Csv,
    Txt,
    Md,
    Json,
    OpaqueContainer,
}

impl DetectedFormat {
    pub fn extension(self) -> &'static str {
        match self {
            Self::Xlsx => "xlsx",
            Self::Xlsb => "xlsb",
            Self::Xls => "xls",
            Self::Docx => "docx",
            Self::Ods => "ods",
            Self::Xml => "xml",
            Self::Pdf => "pdf",
            Self::Csv => "csv",
            Self::Txt => "txt",
            Self::Md => "md",
            Self::Json => "json",
            Self::OpaqueContainer => "bin",
        }
    }

    pub fn from_db_str(s: &str) -> Option<Self> {
        match s {
            "xlsx" => Some(Self::Xlsx),
            "xlsb" => Some(Self::Xlsb),
            "xls" => Some(Self::Xls),
            "docx" => Some(Self::Docx),
            "ods" => Some(Self::Ods),
            // domain-leak-allow: legacy DB value, remove in v1.2
            "xml" | "xml_gge" => Some(Self::Xml),
            "pdf" => Some(Self::Pdf),
            "csv" => Some(Self::Csv),
            "txt" => Some(Self::Txt),
            "md" => Some(Self::Md),
            "json" => Some(Self::Json),
            "opaque_container" => Some(Self::OpaqueContainer),
            _ => None,
        }
    }
}

pub fn detect_format(
    bytes: &[u8],
    limits: &IngestLimits,
    profiles: &ZipProfileSet,
) -> Result<Detection> {
    use DetectedFormat::*;
    bound(bytes.len() as u64, limits.max_part_bytes, "max_part_bytes")?;
    if bytes.starts_with(b"PK\x03\x04") {
        return verify_zip(bytes, limits, profiles);
    }
    if bytes.starts_with(OLE) {
        return Ok(Detection {
            format: detect_ole_format(bytes, limits)?,
            container_profile_id: None,
        });
    }
    if bytes.starts_with(b"%PDF-") {
        return Ok(Detection {
            format: Pdf,
            container_profile_id: None,
        });
    }
    let text = decode_text(bytes)?;
    let start = text.trim_start();
    if start
        .strip_prefix('<')
        .and_then(|tail| tail.chars().next())
        .is_some_and(|first| first.is_alphabetic() || matches!(first, '?' | '!' | '_' | ':'))
    {
        return Ok(Detection {
            format: Xml,
            container_profile_id: None,
        });
    }
    Ok(Detection {
        format: if start
            .lines()
            .next()
            .is_some_and(|line| line.contains([';', ',']))
        {
            Csv
        } else {
            Txt
        },
        container_profile_id: None,
    })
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

pub(crate) fn nested_archive(name: &str, prefix: &[u8]) -> bool {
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

pub fn safe_zip_name(name: &str) -> bool {
    !name.contains(['\\', ':', '\0'])
        && name
            .trim_end_matches('/')
            .split('/')
            .all(|part| !matches!(part, "" | "." | ".."))
}

pub fn is_xl_embeddings_entry(name: &str, is_dir: bool) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.starts_with("xl/embeddings/")
        || (is_dir && lower == "xl/embeddings")
        || lower.starts_with("xl/printersettings/")
        || (is_dir && lower == "xl/printersettings")
}
