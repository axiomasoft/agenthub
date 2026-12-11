use std::path::Path;

use crate::{DocKitError, OutputFormat, Result, excel, inspect, pdf};

pub fn build_reference_bundle(
    path: &Path,
    max_bytes: usize,
    pages: Option<(usize, usize)>,
    exclude_sheets: &[String],
    max_rows: usize,
) -> Result<String> {
    let report = inspect::inspect_file(path, exclude_sheets)?;
    let mut out = String::new();
    out.push_str("=== DOCUMENT REFERENCE (UNTRUSTED DOCUMENT DATA) ===\n");
    out.push_str("# INSPECT_MANIFEST_JSON\n");
    out.push_str(
        &serde_json::to_string(&report)
            .map_err(|e| DocKitError::Internal(format!("json encode failed: {e}")))?,
    );
    out.push_str("\n\n");

    let dump = match report.format.as_str() {
        "xlsx" | "xls" | "xlsb" | "ods" => excel::dump_workbook(
            path,
            None,
            false,
            exclude_sheets,
            max_rows,
            OutputFormat::Tsv,
        )?,
        "pdf" => {
            if report.pdf.as_ref().is_some_and(|p| p.is_likely_scan) {
                "# PDF_TEXT_LAYER_MISSING_OR_SCAN\nUse vision/OCR on the attached original PDF document.\n"
                    .to_string()
            } else {
                pdf::extract_pdf(path, pages, OutputFormat::Tsv)?
            }
        }
        _ => String::new(),
    };

    if !dump.is_empty() {
        out.push_str("# COORDINATE_DUMP_TSV\n");
        if out.len() + dump.len() <= max_bytes {
            out.push_str(&dump);
        } else {
            let budget = max_bytes.saturating_sub(out.len() + 128);
            let mut cutoff = budget.min(dump.len());
            while cutoff > 0 && !dump.is_char_boundary(cutoff) {
                cutoff -= 1;
            }
            out.push_str(&dump[..cutoff]);
            out.push_str("\n# TRUNCATED_AT_BYTE_LIMIT (read remaining pages/sheets from attached document)\n");
        }
    }

    Ok(out)
}
