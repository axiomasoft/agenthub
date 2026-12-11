//! Excel preflight, exact numeric caches, formula audit, and CWE-1236 injection checks.

mod binary;
mod formula;
mod ooxml;

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Cursor,
};

use agenthub_ingest::{
    DetectedFormat, NormalizeCtx, NormalizedArtifact, Normalizer, ZipProfileSet,
    magic::detect_format, worker::ArtifactKind,
};
use calamine::{Data, Dimensions, Reader, Xls, Xlsb, Xlsx};
use rust_decimal::Decimal;
use serde::Serialize;
use zip::ZipArchive;

use crate::{IngestError, IngestLimits, Result, limits::bound, xml_normalizer::decimal};

type Coord = (u32, u32);
type RawNumbers = BTreeMap<Coord, String>;
type Formulas = BTreeMap<Coord, String>;
type WorkbookZip<'a> = ZipArchive<Cursor<&'a [u8]>>;

pub struct WorkbookNormalizer;

impl Normalizer for WorkbookNormalizer {
    fn id(&self) -> &'static str {
        "workbook"
    }

    fn formats(&self) -> &'static [DetectedFormat] {
        &[
            DetectedFormat::Xlsx,
            DetectedFormat::Xlsb,
            DetectedFormat::Xls,
        ]
    }

    fn normalize(&self, ctx: &NormalizeCtx<'_>) -> Result<Vec<NormalizedArtifact>> {
        let bytes = fs::read(ctx.raw_path)?;
        let result = normalize_verified_workbook(&bytes, ctx.file.detected_format, ctx.limits)?;
        let mut out = Vec::with_capacity(2 + result.sheets.len());
        out.push(ctx.write_json(
            ArtifactKind::WorkbookSummary,
            "workbook_summary.json",
            &result.workbook_summary,
            None,
        )?);
        out.push(ctx.write_json(
            ArtifactKind::FormulaAudit,
            "formula_audit.json",
            &result.formula_audit,
            None,
        )?);
        for (i, sheet) in result.sheets.iter().enumerate() {
            out.push(ctx.write_json(
                ArtifactKind::SheetTable,
                &format!("sheet_{:02}.json", i + 1),
                sheet,
                Some(sheet.rows.len()),
            )?);
        }
        Ok(out)
    }
}

#[derive(Debug, Serialize)]
pub struct WorkbookSummary {
    pub binary_float_source: bool,
    pub sheets: Vec<SheetSummary>,
}

#[derive(Debug, Serialize)]
pub struct SheetSummary {
    pub sheet: String,
    pub headers: Vec<String>,
    pub row_count: usize,
}

#[derive(Debug, Serialize)]
pub struct CellValue {
    pub cell: String,
    pub source_ref: String,
    pub value: String,
}

#[derive(Debug, Serialize)]
pub struct SheetTable {
    pub sheet: String,
    pub headers: Vec<String>,
    pub rows: Vec<Vec<CellValue>>,
}

#[derive(Debug, Serialize)]
pub struct FormulaAudit {
    pub sheet: String,
    pub cell: String,
    pub source_ref: String,
    pub formula: Option<String>,
    pub cached_value: Option<String>,
    pub cached_value_may_be_stale: bool,
    pub issue: Option<&'static str>,
}

pub struct WorkbookArtifacts {
    pub workbook_summary: WorkbookSummary,
    pub formula_audit: Vec<FormulaAudit>,
    pub sheets: Vec<SheetTable>,
}

pub fn normalize_workbook(bytes: &[u8], limits: &IngestLimits) -> Result<WorkbookArtifacts> {
    let detection = detect_format(bytes, limits, &ZipProfileSet::builtin())?;
    normalize_verified_workbook(bytes, detection.format, limits)
}

pub fn normalize_verified_workbook(
    bytes: &[u8],
    format: DetectedFormat,
    limits: &IngestLimits,
) -> Result<WorkbookArtifacts> {
    let mut output = WorkbookArtifacts {
        workbook_summary: WorkbookSummary {
            binary_float_source: format != DetectedFormat::Xlsx,
            sheets: Vec::new(),
        },
        formula_audit: Vec::new(),
        sheets: Vec::new(),
    };
    match format {
        DetectedFormat::Xlsx => {
            let mut raw = ooxml::preflight_xlsx(ZipArchive::new(Cursor::new(bytes))?, limits)?;
            let mut book = Xlsx::new(Cursor::new(bytes)).map_err(excel_error)?;
            book.load_merged_regions().map_err(excel_error)?;
            for sheet in worksheet_names(&book) {
                let merges = book
                    .merged_regions_by_sheet(&sheet)
                    .into_iter()
                    .map(|(_, _, dims)| *dims)
                    .collect();
                let cells = raw
                    .remove(&sheet)
                    .ok_or_else(|| IngestError::invalid("worksheet absent from preflight"))?;
                output.add_sheet(&sheet, read_sheet(&mut book, &sheet, merges, Some(cells))?)?;
            }
        }
        DetectedFormat::Xlsb => {
            let mut merges = binary::preflight_xlsb(ZipArchive::new(Cursor::new(bytes))?, limits)?;
            let mut book = Xlsb::new(Cursor::new(bytes)).map_err(excel_error)?;
            for sheet in worksheet_names(&book) {
                let regions = merges
                    .remove(&sheet)
                    .ok_or_else(|| IngestError::invalid("worksheet absent from preflight"))?;
                output.add_sheet(&sheet, read_sheet(&mut book, &sheet, regions, None)?)?;
            }
        }
        DetectedFormat::Xls => {
            binary::preflight_xls(bytes, limits)?;
            let mut book = Xls::new(Cursor::new(bytes)).map_err(excel_error)?;
            for sheet in worksheet_names(&book) {
                let merges = book.worksheet_merge_cells(&sheet).unwrap_or_default();
                output.add_sheet(&sheet, read_sheet(&mut book, &sheet, merges, None)?)?;
            }
        }
        _ => return Err(IngestError::invalid("expected Excel workbook")),
    }
    Ok(output)
}

fn worksheet_names<'a>(book: &impl Reader<Cursor<&'a [u8]>>) -> Vec<String> {
    book.sheets_metadata()
        .iter()
        .filter(|sheet| sheet.typ == calamine::SheetType::WorkSheet)
        .map(|sheet| sheet.name.clone())
        .collect()
}

fn excel_error(_: impl std::fmt::Display) -> IngestError {
    IngestError::invalid("invalid Excel workbook data")
}

#[derive(Default)]
struct SheetData {
    values: BTreeMap<Coord, String>,
    numbers: RawNumbers,
    formulas: Formulas,
    merges: Vec<Dimensions>,
}

fn read_sheet<'a, R: Reader<Cursor<&'a [u8]>>>(
    book: &mut R,
    sheet: &str,
    merges: Vec<Dimensions>,
    raw: Option<ooxml::WorksheetCells>,
) -> Result<SheetData>
where
    R::Error: std::fmt::Display,
{
    let range = book.worksheet_range(sheet).map_err(excel_error)?;
    let mut output = SheetData {
        merges,
        ..Default::default()
    };
    if let Some((row, col)) = range.start() {
        for (r, c, value) in range.used_cells() {
            let coord = (row + r as u32, col + c as u32);
            let number = if let Some(raw) = &raw {
                raw.numbers.get(&coord).cloned()
            } else {
                match value {
                    Data::Int(integer) => Some(integer.to_string()),
                    Data::Float(float) => Some(
                        Decimal::from_f64_retain(*float)
                            .ok_or_else(|| {
                                IngestError::invalid("binary float outside Decimal range")
                            })?
                            .round_dp(6)
                            .to_string(),
                    ),
                    _ => None,
                }
            };
            if let Some(number) = number {
                output.values.insert(coord, number.clone());
                output.numbers.insert(coord, number);
            } else {
                output.values.insert(coord, value.to_string());
            }
        }
    }
    if let Some(raw) = raw {
        for (coord, value) in raw.numbers {
            output.values.entry(coord).or_insert_with(|| value.clone());
            output.numbers.entry(coord).or_insert(value);
        }
        output.formulas = raw.formulas;
        if raw.has_shared_formulas || output.formulas.is_empty() {
            return Ok(output);
        }
    }
    let formulas = book.worksheet_formula(sheet).map_err(excel_error)?;
    if let Some((row, col)) = formulas.start() {
        for (r, c, formula) in formulas.used_cells() {
            let formula = if formula.starts_with('=') {
                formula.clone()
            } else {
                format!("={formula}")
            };
            output
                .formulas
                .insert((row + r as u32, col + c as u32), formula);
        }
    }
    Ok(output)
}

impl SheetData {
    fn header_value(&self, coord: Coord) -> Option<&str> {
        self.values
            .get(&coord)
            .or_else(|| {
                let merge = self.merges.iter().find(|m| {
                    (m.start.0..=m.end.0).contains(&coord.0)
                        && (m.start.1..=m.end.1).contains(&coord.1)
                })?;
                self.values.get(&merge.start)
            })
            .map(String::as_str)
    }

    fn headers(&self, rows: &[u32]) -> (Vec<String>, Option<u32>) {
        let Some(&first_row) = rows.first() else {
            return (Vec::new(), None);
        };
        let width = self
            .values
            .keys()
            .map(|&(_, col)| col + 1)
            .chain(self.merges.iter().map(|merge| merge.end.1 + 1))
            .max()
            .unwrap_or(0);
        let spans_second = self
            .merges
            .iter()
            .any(|merge| merge.start.0 == first_row && merge.end.0 > first_row);
        let end_row = if spans_second {
            first_row + 1
        } else {
            first_row
        };
        let headers = (0..width)
            .map(|col| {
                let top = self.header_value((first_row, col)).unwrap_or_default();
                let bottom = self.header_value((end_row, col)).unwrap_or_default();
                match (top, bottom) {
                    ("", child) => child.to_owned(),
                    (parent, "") => parent.to_owned(),
                    (parent, child) if parent == child => parent.to_owned(),
                    (parent, child) => format!("{parent} / {child}"),
                }
            })
            .collect();
        (headers, Some(end_row))
    }

    fn audit(&self, sheet: &str, heading_end: Option<u32>) -> Vec<FormulaAudit> {
        let calculated: BTreeSet<_> = self.formulas.keys().map(|&(_, col)| col).collect();
        let mut entries = Vec::new();
        for (&(row, col), formula) in &self.formulas {
            let cached_value = self
                .values
                .get(&(row, col))
                .filter(|value| !value.is_empty())
                .cloned();
            entries.push(audit_entry(
                sheet,
                (row, col),
                Some(formula.clone()),
                cached_value,
            ));
        }
        for (&(row, col), value) in &self.values {
            if calculated.contains(&col)
                && !self.formulas.contains_key(&(row, col))
                && heading_end.is_none_or(|end| row > end)
                && (self.numbers.contains_key(&(row, col)) || decimal(value.trim()).is_ok())
            {
                entries.push(audit_entry(sheet, (row, col), None, Some(value.clone())));
            }
        }
        entries.sort_by(|a, b| a.source_ref.cmp(&b.source_ref));
        entries
    }
}

fn audit_entry(
    sheet: &str,
    coord: Coord,
    formula: Option<String>,
    cached_value: Option<String>,
) -> FormulaAudit {
    let cell = cell_address(coord);
    let issue = if formula.is_none() {
        Some("hardcoded_override_in_formula_column")
    } else if cached_value.is_none() {
        Some("missing_cached_value")
    } else {
        None
    };
    FormulaAudit {
        sheet: sheet.into(),
        source_ref: format!("{sheet}!{cell}"),
        cell,
        cached_value_may_be_stale: formula.is_some() && cached_value.is_some(),
        formula,
        cached_value,
        issue,
    }
}

impl WorkbookArtifacts {
    fn add_sheet(&mut self, sheet: &str, data: SheetData) -> Result<()> {
        scan_sheet_formula_injection(sheet, &data)?;
        let rows: Vec<_> = data
            .values
            .keys()
            .map(|&(row, _)| row)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let (headers, heading_end) = data.headers(&rows);
        self.formula_audit.extend(data.audit(sheet, heading_end));
        self.workbook_summary.sheets.push(SheetSummary {
            sheet: sheet.into(),
            headers: headers.clone(),
            row_count: rows.len(),
        });
        let mut table_rows = Vec::with_capacity(rows.len());
        for row in rows {
            let cells: Vec<_> = data
                .values
                .range((row, 0)..=(row, u32::MAX))
                .map(|(&coord, value)| {
                    let cell = cell_address(coord);
                    CellValue {
                        source_ref: format!("{sheet}!{cell}"),
                        cell,
                        value: value.clone(),
                    }
                })
                .collect();
            table_rows.push(cells);
        }
        self.sheets.push(SheetTable {
            sheet: sheet.into(),
            headers,
            rows: table_rows,
        });
        Ok(())
    }
}

fn cell_address((row, mut col): Coord) -> String {
    let mut letters = Vec::new();
    loop {
        letters.push(char::from(b'A' + (col % 26) as u8));
        if col < 26 {
            break;
        }
        col = col / 26 - 1;
    }
    format!(
        "{}{}",
        letters.into_iter().rev().collect::<String>(),
        row + 1
    )
}

fn coordinate((row, col): Coord, limits: &IngestLimits) -> Result<()> {
    bound(
        u64::from(row) + 1,
        limits.max_rows_per_sheet,
        "max_rows_per_sheet",
    )?;
    bound(
        u64::from(col) + 1,
        limits.max_cols_per_sheet,
        "max_cols_per_sheet",
    )
}

#[derive(Default)]
struct SheetBounds(Option<(Coord, Coord)>);

impl SheetBounds {
    fn add(&mut self, point: Coord, limits: &IngestLimits) -> Result<()> {
        coordinate(point, limits)?;
        let ((r1, c1), (r2, c2)) = self.0.get_or_insert((point, point));
        *r1 = (*r1).min(point.0);
        *c1 = (*c1).min(point.1);
        *r2 = (*r2).max(point.0);
        *c2 = (*c2).max(point.1);
        Ok(())
    }

    fn area(&self) -> u64 {
        self.0.map_or(0, |((r1, c1), (r2, c2))| {
            (u64::from(r2 - r1) + 1).saturating_mul(u64::from(c2 - c1) + 1)
        })
    }
}

/// CWE-1236 scanner rejecting spreadsheet formula-injection text cells and DDE/external-exec formulas.
fn scan_sheet_formula_injection(sheet: &str, data: &SheetData) -> Result<()> {
    for (&coord, value) in &data.values {
        if !data.numbers.contains_key(&coord) && is_cwe1236_text_payload(value) {
            return Err(IngestError::invalid(format!(
                "CWE-1236 formula injection payload detected at {sheet}!{}",
                cell_address(coord)
            )));
        }
    }
    for (&coord, formula) in &data.formulas {
        if is_dangerous_formula_payload(formula) {
            return Err(IngestError::invalid(format!(
                "CWE-1236 dangerous formula function detected at {sheet}!{}",
                cell_address(coord)
            )));
        }
    }
    Ok(())
}

fn is_cwe1236_text_payload(value: &str) -> bool {
    if value.is_empty() {
        return false;
    }
    if value.starts_with(['\t', '\r']) {
        return true;
    }
    let trimmed = value.trim_start();
    let Some(first) = trimmed.chars().next() else {
        return false;
    };
    if !matches!(first, '=' | '+' | '-' | '@') {
        return false;
    }
    if matches!(first, '+' | '-')
        && (trimmed == "-"
            || trimmed
                .strip_prefix(['+', '-'])
                .is_some_and(|rest| !rest.is_empty() && decimal(rest).is_ok()))
    {
        return false;
    }
    true
}

fn is_dangerous_formula_payload(formula: &str) -> bool {
    let lower = formula.to_ascii_lowercase();
    [
        "cmd|",
        "powershell",
        "|'!",
        "hyperlink(",
        "webservice(",
        "filterxml(",
        "register.id(",
        "call(",
        "exec(",
        "system(",
        "\\\\",
    ]
    .iter()
    .any(|pattern| lower.contains(pattern))
}

#[cfg(test)]
mod cwe1236_tests {
    use super::*;

    #[test]
    fn rejects_cwe1236_cell_and_dde_formula_vectors_while_allowing_signed_numbers() {
        for dangerous_text in [
            "=cmd|'/C calc'!A0",
            " =HYPERLINK(\"https://evil.example\")",
            "+cmd|'/C calc'!A0",
            "-cmd|'/C calc'!A0",
            "@SUM(1+1)*cmd|'/C calc'!A0",
            "\t=1+1",
            "\r+1+1",
        ] {
            let mut data = SheetData::default();
            data.values.insert((0, 0), dangerous_text.into());
            assert!(
                scan_sheet_formula_injection("Sheet1", &data).is_err(),
                "must reject CWE-1236 payload {dangerous_text:?}"
            );
        }

        for benign in ["Normal Text", "-42.50", "+12.1234567", "-", "Item #42"] {
            let mut data = SheetData::default();
            data.values.insert((0, 0), benign.into());
            assert!(
                scan_sheet_formula_injection("Sheet1", &data).is_ok(),
                "must allow benign cell {benign:?}"
            );
        }

        let mut dde = SheetData::default();
        dde.formulas
            .insert((1, 2), "=WEBSERVICE(\"https://exfil.invalid\")".into());
        assert!(scan_sheet_formula_injection("Sheet1", &dde).is_err());

        let mut arith = SheetData::default();
        arith.formulas.insert((1, 2), "=B2*C2".into());
        assert!(scan_sheet_formula_injection("Sheet1", &arith).is_ok());
    }
}
