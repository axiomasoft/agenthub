use std::{
    fs::File,
    io::{BufReader, Read},
    path::Path,
};

use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::{
    DocKitError, Result,
    excel::{self, SheetSummary},
    pdf::{self, PdfSummary},
};

#[derive(Debug, Clone, Serialize)]
pub struct InspectReport {
    pub schema_version: u32,
    pub filename: String,
    pub format: String,
    pub size_bytes: u64,
    pub sha256: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sheets: Option<Vec<SheetSummary>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pdf: Option<PdfSummary>,
    pub sample_lines: Vec<String>,
}

pub fn inspect_file(path: &Path, exclude_sheets: &[String]) -> Result<InspectReport> {
    inspect_range(path, exclude_sheets, None)
}

pub(crate) fn inspect_range(
    path: &Path,
    exclude_sheets: &[String],
    pages: Option<(usize, usize)>,
) -> Result<InspectReport> {
    inspect_with_budget(path, exclude_sheets, pages, &pdf::PdfBudget::default())
}

pub(crate) fn inspect_with_budget(
    path: &Path,
    exclude_sheets: &[String],
    pages: Option<(usize, usize)>,
    budget: &pdf::PdfBudget<'_>,
) -> Result<InspectReport> {
    let meta = std::fs::metadata(path)
        .map_err(|e| DocKitError::Internal(format!("failed to stat {}: {e}", path.display())))?;
    let sha256 = sha256_file(path)?;
    let filename = path
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default();
    let ext = path
        .extension()
        .map(|s| s.to_string_lossy().to_ascii_lowercase())
        .unwrap_or_default();

    let format = match ext.as_str() {
        "xlsx" | "xlsm" => "xlsx",
        "xls" => "xls",
        "xlsb" => "xlsb",
        "ods" => "ods",
        "pdf" => "pdf",
        "xml" => "xml",
        "docx" => "docx",
        "csv" => "csv",
        "txt" => "txt",
        "md" => "md",
        "json" => "json",
        _ => "unknown",
    }
    .to_string();

    let mut sheets = None;
    let mut pdf_info = None;
    let mut sample_lines = Vec::new();

    match format.as_str() {
        "xlsx" | "xls" | "xlsb" | "ods" => {
            let (s, sample) = excel::summarize_workbook(path, exclude_sheets)?;
            sheets = Some(s);
            sample_lines = sample;
        }
        "pdf" => {
            let summary = pdf::summarize_range(path, pages, budget)?;
            sample_lines = summary.sample_lines.clone();
            pdf_info = Some(summary);
        }
        _ => {}
    }

    Ok(InspectReport {
        schema_version: 1,
        filename,
        format,
        size_bytes: meta.len(),
        sha256,
        sheets,
        pdf: pdf_info,
        sample_lines,
    })
}

pub fn sha256_file(path: &Path) -> Result<String> {
    let file = File::open(path)
        .map_err(|e| DocKitError::Internal(format!("failed to open {}: {e}", path.display())))?;
    let mut reader = BufReader::new(file);
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 65_536];
    loop {
        let n = reader.read(&mut buf).map_err(|e| {
            DocKitError::Internal(format!("failed to read {}: {e}", path.display()))
        })?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}
