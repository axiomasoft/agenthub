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
            .any(|s| s.trim().eq_ignore_ascii_case(&lower));
        let (rows, cols, non_empty) = match wb.worksheet_range(&sheet.name) {
            Ok(range) => {
                let (r, c) = range.get_size();
                let mut ne = 0usize;
                for (idx, row) in range.rows().enumerate() {
                    let has_data = row.iter().any(|cell| !is_empty_cell(cell));
                    if has_data {
                        ne += 1;
                        if idx < 45 && sample_text.len() < 120 {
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
                .any(|s| s.trim().eq_ignore_ascii_case(&lower))
        {
            continue;
        }

        let Ok(range) = wb.worksheet_range(&sheet.name) else {
            continue;
        };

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

        let start_row = range.start().map(|(r, _)| r as usize).unwrap_or(0);
        let mut sheet_rows_json = Vec::new();
        if format == OutputFormat::Tsv {
            tsv_out.push_str(&format!(
                "# SHEET: {} (cols={})\n",
                sheet.name,
                active_cols.len()
            ));
        }

        for (offset, row) in range.rows().enumerate() {
            if emitted_rows >= max_rows {
                break;
            }
            let cells: Vec<String> = active_cols
                .iter()
                .map(|&ci| row.get(ci).map(format_cell).unwrap_or_default())
                .collect();
            if cells.iter().all(|c| c.is_empty()) {
                continue;
            }
            let one_based_row = start_row + offset + 1;
            let loc = format!("sheet:{}:row:{}", sheet.name, one_based_row);
            emitted_rows += 1;
            match format {
                OutputFormat::Tsv => {
                    tsv_out.push_str(&loc);
                    for cell in &cells {
                        tsv_out.push('\t');
                        tsv_out.push_str(&sanitize_tsv(cell));
                    }
                    tsv_out.push('\n');
                }
                OutputFormat::Json => {
                    sheet_rows_json.push(RowDumpJson {
                        row: one_based_row,
                        loc,
                        cells,
                    });
                }
            }
        }

        if format == OutputFormat::Json {
            json_sheets.push(SheetDumpJson {
                sheet: sheet.name,
                rows: sheet_rows_json,
            });
        }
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
        Data::Float(v) => {
            if v.fract().abs() < 1e-9 && v.abs() < 1e15 {
                format!("{:.0}", v)
            } else {
                let s = format!("{:.6}", v);
                s.trim_end_matches('0').trim_end_matches('.').to_string()
            }
        }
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
