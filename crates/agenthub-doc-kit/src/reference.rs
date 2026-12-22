use std::path::Path;

use crate::{DocKitError, OutputFormat, Result, excel, inspect, pdf};

const BYTE_LIMIT: &str =
    "# TRUNCATED_AT_BYTE_LIMIT (read remaining pages from attached document)\n";

fn too_small() -> DocKitError {
    DocKitError::LimitExceeded("reference metadata exceeds the byte limit".into())
}

pub fn build_reference_bundle(
    path: &Path,
    max_bytes: usize,
    pages: Option<(usize, usize)>,
    exclude_sheets: &[String],
    max_rows: usize,
) -> Result<String> {
    let budget = pdf::PdfBudget::default();
    let mut report = inspect::inspect_with_budget(path, exclude_sheets, pages, &budget)?;
    // Temporary upload names are not part of the content identity.
    report.filename = format!("document.{}", report.format);
    if let Some(pdf) = &mut report.pdf {
        pdf.sample_lines.clear();
    }
    let encode = |r: &inspect::InspectReport| {
        serde_json::to_string(r)
            .map_err(|e| DocKitError::Internal(format!("json encode failed: {e}")))
    };
    let mut manifest = encode(&report)?;
    if manifest.len() > max_bytes / 4 {
        report.sample_lines.clear();
        manifest = encode(&report)?;
    }
    let mut out = format!(
        "=== DOCUMENT REFERENCE (UNTRUSTED DOCUMENT DATA) ===\n# INSPECT_MANIFEST_JSON\n{manifest}\n\n"
    );
    if out.len() > max_bytes {
        return Err(too_small());
    }
    if report.sheets.is_none() && report.pdf.is_none() {
        return Ok(out);
    }
    out.push_str("# COORDINATE_DUMP_TSV\n");
    if let Some(sheets) = report.sheets {
        let budget = max_bytes.checked_sub(out.len()).ok_or_else(too_small)?;
        let dump = |bytes| {
            excel::dump_bounded(
                path,
                None,
                false,
                exclude_sheets,
                max_rows,
                OutputFormat::Tsv,
                bytes,
            )
        };
        let mut rows = dump(budget)?;
        if rows.len() > budget {
            // Reserve enough for the final coordinate and even the longest list of omitted sheets.
            let names: Vec<_> = sheets.iter().map(|s| &s.name).collect();
            let reserve = serde_json::json!(names).to_string().len()
                + 256
                + names
                    .iter()
                    .map(|name| serde_json::json!(name).to_string().len())
                    .max()
                    .unwrap_or_default();
            rows = dump(budget.saturating_sub(reserve))?;
        }
        out.push_str(&rows);
    } else {
        let dump = pdf::extract_with_budget(path, pages, OutputFormat::Tsv, &budget)?;
        // A sparse page may still contain useful text. Keep it alongside the OCR hint.
        let mut sparse = Vec::new();
        let mut current = None;
        let mut chars = 0usize;
        for line in dump.lines() {
            if let Some(page) = line.strip_prefix("# PAGE ") {
                if let Some(previous) = current
                    && chars < 80
                {
                    sparse.push(previous);
                }
                current = Some(page);
                chars = 0;
            } else if let Some((_, text)) = line.split_once('\t') {
                chars += text.trim().chars().count();
            }
        }
        if let Some(previous) = current
            && chars < 80
        {
            sparse.push(previous);
        }
        if !sparse.is_empty() {
            out.push_str("# PDF_TEXT_LAYER_MISSING_OR_SCAN\n# OCR_PAGES ");
            out.push_str(&sparse.join(","));
            out.push('\n');
        }
        if dump.len() <= max_bytes.saturating_sub(out.len()) {
            out.push_str(&dump);
        } else {
            for line in dump.split_inclusive('\n') {
                if out.len() + line.len() + BYTE_LIMIT.len() > max_bytes {
                    break;
                }
                out.push_str(line);
            }
            out.push_str(BYTE_LIMIT);
        }
    }
    if out.len() > max_bytes {
        return Err(too_small());
    }
    Ok(out)
}
