use std::{io::ErrorKind, path::Path, process::Command};

use serde::Serialize;

use crate::{DocKitError, OutputFormat, Result};

#[derive(Debug, Clone, Serialize)]
pub struct PdfSummary {
    pub page_count: usize,
    pub total_text_chars: usize,
    pub chars_per_page: f64,
    pub is_likely_scan: bool,
    pub sample_lines: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct PdfPageDump {
    pub page: usize,
    pub lines: Vec<PdfLineDump>,
}

#[derive(Debug, Serialize)]
pub struct PdfLineDump {
    pub line: usize,
    pub loc: String,
    pub text: String,
}

pub fn parse_page_range(raw: Option<&str>) -> Result<Option<(usize, usize)>> {
    let Some(spec) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    if let Some((a, b)) = spec.split_once("..").or_else(|| spec.split_once('-')) {
        let start: usize = a
            .trim()
            .parse()
            .map_err(|_| DocKitError::Usage(format!("invalid start page in '{spec}'")))?;
        let end: usize = b
            .trim()
            .parse()
            .map_err(|_| DocKitError::Usage(format!("invalid end page in '{spec}'")))?;
        if start == 0 || end < start {
            return Err(DocKitError::Usage(format!("invalid page range: {spec}")));
        }
        return Ok(Some((start, end)));
    }
    let single: usize = spec
        .parse()
        .map_err(|_| DocKitError::Usage(format!("invalid page number '{spec}'")))?;
    if single == 0 {
        return Err(DocKitError::Usage("page number must be >= 1".into()));
    }
    Ok(Some((single, single)))
}

pub fn summarize_pdf(path: &Path) -> Result<PdfSummary> {
    summarize_range(path, None)
}

pub(crate) fn summarize_range(path: &Path, range: Option<(usize, usize)>) -> Result<PdfSummary> {
    let page_count = detect_pdf_page_count(path).unwrap_or(0);
    if let Some((start, end)) = range
        && (start == 0 || start > end || (page_count > 0 && end > page_count))
    {
        return Err(DocKitError::Usage("page range outside document".into()));
    }
    let raw_text = run_pdftotext(path, range.or(Some((1, page_count.clamp(1, 10)))))?;
    let pages: Vec<&str> = raw_text.split_terminator('\u{000c}').collect();
    let inspected_pages = pages.len().max(1);
    let mut total_chars = 0usize;
    let mut sample_lines = Vec::new();

    for page_text in &pages {
        for line in page_text.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            total_chars += trimmed.chars().count();
            if sample_lines.len() < 120 {
                sample_lines.push(trimmed.to_string());
            }
        }
    }

    let chars_per_page = total_chars as f64 / inspected_pages as f64;
    Ok(PdfSummary {
        page_count: if page_count > 0 {
            page_count
        } else {
            inspected_pages
        },
        total_text_chars: total_chars,
        chars_per_page: (chars_per_page * 10.0).round() / 10.0,
        is_likely_scan: chars_per_page < 80.0,
        sample_lines,
    })
}

pub fn extract_pdf(
    path: &Path,
    range: Option<(usize, usize)>,
    format: OutputFormat,
) -> Result<String> {
    let raw = run_pdftotext(path, range)?;
    let start_page = range.map(|(s, _)| s).unwrap_or(1);
    let mut tsv_out = String::new();
    let mut pages_json = Vec::new();

    let raw_pages: Vec<&str> = raw.split_terminator('\u{000c}').collect();
    for (idx, page_str) in raw_pages.iter().enumerate() {
        let page_num = start_page + idx;
        let mut lines_json = Vec::new();
        if format == OutputFormat::Tsv {
            tsv_out.push_str(&format!("# PAGE {page_num}\n"));
        }
        let mut line_num = 0usize;
        for line in page_str.lines() {
            let trimmed = line.trim_end();
            if trimmed.trim().is_empty() {
                continue;
            }
            line_num += 1;
            let loc = format!("page:{page_num}:line:{line_num}");
            match format {
                OutputFormat::Tsv => {
                    tsv_out.push_str(&loc);
                    tsv_out.push('\t');
                    tsv_out.push_str(&trimmed.replace('\t', " "));
                    tsv_out.push('\n');
                }
                OutputFormat::Json => {
                    lines_json.push(PdfLineDump {
                        line: line_num,
                        loc,
                        text: trimmed.to_string(),
                    });
                }
            }
        }
        if format == OutputFormat::Json {
            pages_json.push(PdfPageDump {
                page: page_num,
                lines: lines_json,
            });
        }
    }

    match format {
        OutputFormat::Tsv => Ok(tsv_out),
        OutputFormat::Json => serde_json::to_string_pretty(&pages_json)
            .map_err(|e| DocKitError::Internal(format!("json encode failed: {e}"))),
    }
}

fn detect_pdf_page_count(path: &Path) -> Result<usize> {
    let output = Command::new("pdfinfo").arg(path).output().map_err(|e| {
        if e.kind() == ErrorKind::NotFound {
            DocKitError::UnsupportedOrMissingTool("poppler-utils not installed".into())
        } else {
            DocKitError::Internal(format!("failed to execute pdfinfo: {e}"))
        }
    })?;
    if !output.status.success() {
        return Err(DocKitError::Internal("pdfinfo failed".into()));
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    for line in stdout.lines() {
        if let Some(rest) = line.strip_prefix("Pages:")
            && let Ok(count) = rest.trim().parse::<usize>()
        {
            return Ok(count);
        }
    }
    Err(DocKitError::Internal(
        "pdfinfo Pages header not found".into(),
    ))
}

fn run_pdftotext(path: &Path, range: Option<(usize, usize)>) -> Result<String> {
    let mut cmd = Command::new("pdftotext");
    cmd.arg("-layout").arg("-enc").arg("UTF-8");
    if let Some((start, end)) = range {
        cmd.arg("-f")
            .arg(start.to_string())
            .arg("-l")
            .arg(end.to_string());
    }
    cmd.arg(path).arg("-");
    let output = cmd.output().map_err(|e| {
        if e.kind() == ErrorKind::NotFound {
            DocKitError::UnsupportedOrMissingTool("poppler-utils not installed".into())
        } else {
            DocKitError::Internal(format!("failed to execute pdftotext: {e}"))
        }
    })?;
    if !output.status.success() {
        let err = String::from_utf8_lossy(&output.stderr);
        return Err(DocKitError::Internal(format!(
            "pdftotext failed: {}",
            err.trim()
        )));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}
