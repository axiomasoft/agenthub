use std::path::Path;

use calamine::{Data, Reader, SheetVisible, open_workbook_auto};
use serde::Serialize;

use crate::{DocKitError, OutputFormat, Result};

#[derive(Debug, Clone, Serialize)]
pub struct SheetSummary {
    pub name: String,
    pub visible: String,
    pub is_excluded: bool,
    pub rows: usize,
    pub cols: usize,
    pub non_empty_rows: usize,
}

#[derive(Debug, Serialize)]
pub struct SheetDumpJson {
    pub sheet: String,
    pub rows: Vec<RowDumpJson>,
}

#[derive(Debug, Serialize)]
pub struct RowDumpJson {
    pub row: usize,
    pub loc: String,
    pub cells: Vec<String>,
}

pub fn summarize_workbook(
    path: &Path,
    exclude_sheets: &[String],
) -> Result<(Vec<SheetSummary>, Vec<String>)> {
    let mut wb = open_workbook_auto(path).map_err(|e| {
        DocKitError::Internal(format!(
            "failed to open spreadsheet {}: {e}",
            path.display()
        ))
    })?;
    let meta = wb.sheets_metadata().to_vec();
    let mut summaries = Vec::with_capacity(meta.len());
    let mut sample_text = Vec::new();

    for sheet in meta {
        let vis = match sheet.visible {
            SheetVisible::Visible => "visible",
            SheetVisible::Hidden => "hidden",
            SheetVisible::VeryHidden => "very_hidden",
        };
        let lower = sheet.name.trim().to_lowercase();
        let is_excluded = exclude_sheets
            .iter()
            .any(|s| s.trim().to_lowercase() == lower);
        let (rows, cols, non_empty) = match wb.worksheet_range(&sheet.name) {
            Ok(range) => {
                let (r, c) = range.get_size();
                let mut ne = 0usize;
                for (idx, row) in range.rows().enumerate() {
                    let has_data = row.iter().any(|cell| !is_empty_cell(cell));
                    if has_data {
                        ne += 1;
                        if !is_excluded
                            && sheet.visible == SheetVisible::Visible
                            && idx < 45
                            && sample_text.len() < 120
                        {
                            let line = row
                                .iter()
                                .filter(|cell| !is_empty_cell(cell))
                                .map(format_cell)
                                .collect::<Vec<_>>()
                                .join(" | ");
                            if !line.is_empty() {
                                sample_text.push(line);
                            }
                        }
                    }
                }
                (r, c, ne)
            }
            Err(_) => (0, 0, 0),
        };
        summaries.push(SheetSummary {
            name: sheet.name,
            visible: vis.to_string(),
            is_excluded,
            rows,
            cols,
            non_empty_rows: non_empty,
        });
    }

    Ok((summaries, sample_text))
}

pub fn dump_workbook(
    path: &Path,
    only_sheet: Option<&str>,
    include_hidden: bool,
    exclude_sheets: &[String],
    max_rows: usize,
    format: OutputFormat,
) -> Result<String> {
    dump_bounded(
        path,
        only_sheet,
        include_hidden,
        exclude_sheets,
        max_rows,
        format,
        usize::MAX,
    )
}

pub(crate) fn dump_bounded(
    path: &Path,
    only_sheet: Option<&str>,
    include_hidden: bool,
    exclude_sheets: &[String],
    max_rows: usize,
    format: OutputFormat,
    max_bytes: usize,
) -> Result<String> {
    let mut wb = open_workbook_auto(path).map_err(|e| {
        DocKitError::Internal(format!(
            "failed to open spreadsheet {}: {e}",
            path.display()
        ))
    })?;
    let meta = wb.sheets_metadata().to_vec();
    let mut tsv_out = String::new();
    let mut json_sheets = Vec::new();
    let mut emitted_rows = 0usize;
    let mut last = String::new();
    let mut reason = None;
    let mut skipped = Vec::new();

    for sheet in meta {
        if let Some(target) = only_sheet
            && sheet.name != target
        {
            continue;
        }
        if !include_hidden && sheet.visible != SheetVisible::Visible {
            continue;
        }
        let lower = sheet.name.trim().to_lowercase();
        if !include_hidden
            && exclude_sheets
                .iter()
                .any(|s| s.trim().to_lowercase() == lower)
        {
            continue;
        }

        let range = wb
            .worksheet_range(&sheet.name)
            .map_err(|e| DocKitError::Internal(format!("failed to read worksheet: {e}")))?;

        let (_, total_cols) = range.get_size();
        let mut col_used = vec![false; total_cols];
        for row in range.rows() {
            for (ci, cell) in row.iter().enumerate() {
                if ci < total_cols && !is_empty_cell(cell) {
                    col_used[ci] = true;
                }
            }
        }
        let active_cols: Vec<usize> = col_used
            .iter()
            .enumerate()
            .filter_map(|(i, used)| used.then_some(i))
            .collect();
        if active_cols.is_empty() {
            continue;
        }

        let (start_row, start_col) = range.start().unwrap_or_default();
        let columns = active_cols
            .iter()
            .map(|&i| (start_col as usize + i + 1).to_string())
            .collect::<Vec<_>>()
            .join(",");
        let mut header = format!(
            "# SHEET: {} (cols={}, column_numbers={columns})\n",
            sanitize_tsv(&sheet.name),
            active_cols.len()
        );
        let mut sheet_rows_json = Vec::new();

        for (offset, row) in range.rows().enumerate() {
            let cells: Vec<String> = active_cols
                .iter()
                .map(|&ci| row.get(ci).map(format_cell).unwrap_or_default())
                .collect();
            if cells.iter().all(|c| c.is_empty()) {
                continue;
            }
            if emitted_rows >= max_rows || reason.is_some() {
                reason.get_or_insert("ROW");
                skipped.push(sheet.name.clone());
                break;
            }
            let one_based_row = start_row as usize + offset + 1;
            let loc = format!("sheet:{}:row:{}", sanitize_tsv(&sheet.name), one_based_row);
            match format {
                OutputFormat::Tsv => {
                    let mut line = std::mem::take(&mut header);
                    line.push_str(&loc);
                    for cell in &cells {
                        line.push('\t');
                        line.push_str(&sanitize_tsv(cell));
                    }
                    line.push('\n');
                    if line.len() > max_bytes.saturating_sub(tsv_out.len()) {
                        reason = Some("BYTE");
                        skipped.push(sheet.name.clone());
                        break;
                    }
                    tsv_out.push_str(&line);
                    last = loc;
                }
                OutputFormat::Json => {
                    sheet_rows_json.push(RowDumpJson {
                        row: one_based_row,
                        loc,
                        cells,
                    });
                }
            }
            emitted_rows += 1;
        }

        if format == OutputFormat::Json {
            json_sheets.push(SheetDumpJson {
                sheet: sheet.name,
                rows: sheet_rows_json,
            });
        }
    }

    if let Some(reason) = reason {
        if format == OutputFormat::Json {
            return Err(DocKitError::LimitExceeded(
                "worksheet row limit exceeded".into(),
            ));
        }
        let details = serde_json::json!({"last": last, "omitted_rows_in_sheets": skipped});
        tsv_out.push_str(&format!("# TRUNCATED_AT_{reason}_LIMIT {details}\n"));
    }

    match format {
        OutputFormat::Tsv => Ok(tsv_out),
        OutputFormat::Json => serde_json::to_string_pretty(&json_sheets)
            .map_err(|e| DocKitError::Internal(format!("json encode failed: {e}"))),
    }
}

fn is_empty_cell(cell: &Data) -> bool {
    match cell {
        Data::Empty => true,
        Data::String(s) => s.trim().is_empty(),
        _ => false,
    }
}

fn format_cell(cell: &Data) -> String {
    match cell {
        Data::Empty => String::new(),
        Data::String(s) => normalize_ws(s),
        Data::Int(v) => v.to_string(),
        Data::Float(v) => v.to_string(),
        Data::Bool(b) => b.to_string(),
        Data::Error(e) => format!("#ERR:{e:?}"),
        Data::DateTime(dt) => dt.to_string(),
        Data::DateTimeIso(s) | Data::DurationIso(s) => s.trim().to_string(),
    }
}

fn normalize_ws(input: &str) -> String {
    input.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn sanitize_tsv(input: &str) -> String {
    input.replace(['\t', '\r', '\n'], " ")
}
