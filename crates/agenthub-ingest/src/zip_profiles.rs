//! Declarative ZIP container profiles and strict ZIP bomb/traversal verification.

use std::{
    collections::{BTreeSet, HashSet},
    io::{self, Cursor, Read},
};

use agenthub_core::{
    config::{ZipContainerProfile, ZipHandling, ZipProfileFormat},
    ids::is_id,
};
use zip::ZipArchive;

use crate::{
    DetectedFormat, IngestError, IngestLimits, Result,
    limits::bound,
    magic::{is_xl_embeddings_entry, nested_archive, safe_zip_name},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Detection {
    pub format: DetectedFormat,
    pub container_profile_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ZipProfileSet(Vec<ZipContainerProfile>);

impl ZipProfileSet {
    pub fn builtin() -> Self {
        Self(vec![
            ZipContainerProfile {
                id: "ooxml_xlsx".into(),
                format: ZipProfileFormat::Xlsx,
                required_entries: vec!["xl/workbook.xml".into()],
                skip_prefixes: vec!["xl/embeddings/".into(), "xl/printersettings/".into()],
                max_compression_ratio: 500,
                allow_nested_archives_in_skipped: true,
                handling: ZipHandling::PassThrough,
            },
            ZipContainerProfile {
                id: "ooxml_docx".into(),
                format: ZipProfileFormat::Docx,
                required_entries: vec!["word/document.xml".into()],
                skip_prefixes: vec![],
                max_compression_ratio: 100,
                allow_nested_archives_in_skipped: false,
                handling: ZipHandling::PassThrough,
            },
            ZipContainerProfile {
                id: "odf_ods".into(),
                format: ZipProfileFormat::Ods,
                required_entries: vec!["content.xml".into(), "mimetype".into()],
                skip_prefixes: vec![],
                max_compression_ratio: 100,
                allow_nested_archives_in_skipped: false,
                handling: ZipHandling::PassThrough,
            },
        ])
    }

    pub fn with_host(host: &[ZipContainerProfile], limits: &IngestLimits) -> Result<Self> {
        let mut set = Self::builtin();
        let mut seen_ids: HashSet<&str> = set.0.iter().map(|p| p.id.as_str()).collect();
        let mut seen_entries: Vec<BTreeSet<&str>> = Vec::new();
        for profile in host {
            if !is_id(&profile.id) || !seen_ids.insert(profile.id.as_str()) {
                return Err(IngestError::invalid(format!(
                    "invalid or duplicate zip profile id '{}'",
                    profile.id
                )));
            }
            if profile.format != ZipProfileFormat::OpaqueContainer {
                return Err(IngestError::invalid(format!(
                    "host zip profile '{}' must use format 'opaque_container'",
                    profile.id
                )));
            }
            if profile.required_entries.is_empty() || profile.required_entries.len() > 16 {
                return Err(IngestError::invalid(format!(
                    "zip profile '{}' required_entries must have 1..=16 entries",
                    profile.id
                )));
            }
            if u64::from(profile.max_compression_ratio) > limits.max_zip_compression_ratio {
                return Err(IngestError::invalid(format!(
                    "zip profile '{}' max_compression_ratio exceeds ingest limit",
                    profile.id
                )));
            }
            for prefix in &profile.skip_prefixes {
                if prefix == "/"
                    || !prefix.ends_with('/')
                    || prefix.contains("..")
                    || prefix.contains(['\\', ':', '\0'])
                {
                    return Err(IngestError::invalid(format!(
                        "zip profile '{}' has invalid skip_prefix '{prefix}'",
                        profile.id
                    )));
                }
            }
            let entry_set: BTreeSet<&str> = profile
                .required_entries
                .iter()
                .map(String::as_str)
                .collect();
            if entry_set.len() != profile.required_entries.len()
                || entry_set
                    .iter()
                    .any(|e| !safe_zip_name(e) || e.ends_with('/'))
            {
                return Err(IngestError::invalid(format!(
                    "zip profile '{}' has invalid required_entries",
                    profile.id
                )));
            }
            if seen_entries.contains(&entry_set) {
                return Err(IngestError::invalid(format!(
                    "zip profile '{}' duplicates required_entries of another profile",
                    profile.id
                )));
            }
            seen_entries.push(entry_set);
        }
        set.0.extend(host.iter().cloned());
        Ok(set)
    }

    pub fn profiles(&self) -> &[ZipContainerProfile] {
        &self.0
    }

    pub fn contains_host_profile(&self, id: &str) -> bool {
        self.0
            .iter()
            .any(|p| p.format == ZipProfileFormat::OpaqueContainer && p.id == id)
    }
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

pub fn verify_zip(
    bytes: &[u8],
    limits: &IngestLimits,
    profiles: &ZipProfileSet,
) -> Result<Detection> {
    bound(bytes.len() as u64, limits.max_part_bytes, "max_part_bytes")?;
    let (start, entries) = directory_bounds(bytes, limits.max_zip_entries)?;
    let mut archive = ZipArchive::new(Cursor::new(bytes))?;
    if archive.central_directory_start() != start || archive.len() as u64 != entries {
        return Err(IngestError::invalid("ambiguous ZIP directory"));
    }
    let mut seen = HashSet::new();
    let mut file_names = HashSet::new();
    let mut file_names_lower = HashSet::new();

    for index in 0..archive.len() {
        let entry = archive.by_index(index)?;
        if entry.encrypted() {
            return Err(IngestError::invalid("encrypted ZIP entry"));
        }
        let name = entry.name()?.into_owned();
        if !safe_zip_name(&name)
            || !seen.insert(name.trim_end_matches('/').to_ascii_lowercase())
            || entry
                .unix_mode()
                .is_some_and(|mode| !matches!(mode & 0o170000, 0 | 0o040000 | 0o100000))
        {
            return Err(IngestError::invalid("unsafe or duplicate ZIP entry"));
        }
        let hs = entry.header_start() as usize;
        let lfh = bytes
            .get(hs..hs + 30)
            .filter(|h| h.starts_with(b"PK\x03\x04"))
            .ok_or_else(|| IngestError::invalid("invalid ZIP local header"))?;
        let lfh_name_len = usize::from(u16::from_le_bytes([lfh[26], lfh[27]]));
        let lfh_name = bytes
            .get(hs + 30..hs + 30 + lfh_name_len)
            .ok_or_else(|| IngestError::invalid("truncated ZIP local header name"))?;
        if lfh_name != entry.name_raw() {
            return Err(IngestError::invalid("ZIP local header name mismatch"));
        }
        if !entry.is_dir() {
            file_names_lower.insert(name.to_ascii_lowercase());
            file_names.insert(name);
        }
    }

    let has_xlsb = file_names_lower.contains("xl/workbook.bin");
    let matched_builtins: Vec<&ZipContainerProfile> = profiles
        .profiles()
        .iter()
        .filter(|p| p.format != ZipProfileFormat::OpaqueContainer)
        .filter(|p| {
            p.required_entries
                .iter()
                .all(|req| file_names_lower.contains(&req.to_ascii_lowercase()))
        })
        .collect();

    let (detection, matched_profile): (Detection, Option<&ZipContainerProfile>) =
        if has_xlsb && !matched_builtins.is_empty() || matched_builtins.len() > 1 {
            return Err(IngestError::invalid("unknown or ambiguous workbook ZIP"));
        } else if let Some(&builtin) = matched_builtins.first() {
            let format = match builtin.format {
                ZipProfileFormat::Xlsx => DetectedFormat::Xlsx,
                ZipProfileFormat::Docx => DetectedFormat::Docx,
                ZipProfileFormat::Ods => DetectedFormat::Ods,
                ZipProfileFormat::OpaqueContainer => DetectedFormat::OpaqueContainer,
            };
            (
                Detection {
                    format,
                    container_profile_id: None,
                },
                Some(builtin),
            )
        } else if has_xlsb {
            (
                Detection {
                    format: DetectedFormat::Xlsb,
                    container_profile_id: None,
                },
                None,
            )
        } else if let Some(host_profile) = profiles
            .profiles()
            .iter()
            .filter(|p| p.format == ZipProfileFormat::OpaqueContainer)
            .find(|p| {
                p.required_entries
                    .iter()
                    .all(|req| file_names.contains(req))
            })
        {
            (
                Detection {
                    format: DetectedFormat::OpaqueContainer,
                    container_profile_id: Some(host_profile.id.clone()),
                },
                Some(host_profile),
            )
        } else {
            return Err(IngestError::invalid("unknown or ambiguous workbook ZIP"));
        };

    let max_ratio = match (detection.format, matched_profile) {
        (DetectedFormat::Xlsx, _) => limits.max_xlsx_compression_ratio,
        (_, Some(p)) => u64::from(p.max_compression_ratio).min(limits.max_zip_compression_ratio),
        (_, None) => limits.max_zip_compression_ratio,
    };

    let mut total = 0_u64;
    for index in 0..archive.len() {
        let mut entry = archive.by_index(index)?;
        let name = entry.name()?.into_owned();
        let is_xlsx_embedding = detection.format == DetectedFormat::Xlsx
            && is_xl_embeddings_entry(&name, entry.is_dir());
        let in_skip_prefix = matched_profile.is_some_and(|p| {
            !entry.is_dir()
                && p.skip_prefixes
                    .iter()
                    .any(|prefix| name.starts_with(prefix))
        });

        if is_xlsx_embedding {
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
        let allow_nested =
            in_skip_prefix && matched_profile.is_some_and(|p| p.allow_nested_archives_in_skipped);
        if !allow_nested && nested_archive(&name, &prefix) {
            return Err(IngestError::invalid("nested archive in ZIP container"));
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

    Ok(detection)
}
