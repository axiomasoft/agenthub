//! Excel preflight, exact numeric caches, and estimate artifacts.

mod binary;
mod formula;
mod ooxml;

use std::{
    collections::{BTreeMap, BTreeSet},
    io::Cursor,
};

use calamine::{Data, Dimensions, Reader, Xls, Xlsb, Xlsx};
use rust_decimal::Decimal;
use serde::Serialize;
use zip::ZipArchive;

use crate::{
    DetectedFormat, EstimateSourceIndex, IngestError, IngestLimits, Result, SourceLineExpectation,
    SourceSectionExpectation, gge_xml::decimal, limits::bound, magic::detect_format,
};

type Coord = (u32, u32);
type RawNumbers = BTreeMap<Coord, String>;
type Formulas = BTreeMap<Coord, String>;
type WorkbookZip<'a> = ZipArchive<Cursor<&'a [u8]>>;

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
pub struct EstimateSection {
    pub sheet: String,
    pub source_ref: String,
    pub section_id: String,
    pub title: String,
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
    pub sections: Vec<EstimateSection>,
    pub source_index: EstimateSourceIndex,
}

pub fn normalize_workbook(bytes: &[u8], limits: &IngestLimits) -> Result<WorkbookArtifacts> {
    normalize_verified_workbook(bytes, detect_format(bytes, limits)?, limits)
}

pub(crate) fn normalize_verified_workbook(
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
        sections: Vec::new(),
        source_index: EstimateSourceIndex::default(),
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
    // A numeric XML cache can exist even when the cell's Excel style is a date.
    if let Some(raw) = raw {
        for (coord, value) in raw.numbers {
            output.values.entry(coord).or_insert_with(|| value.clone());
            output.numbers.entry(coord).or_insert(value);
        }
        output.formulas = raw.formulas;
        // Calamine 0.26.1 expands shared ranges along only one axis.
        // Keep the preflight expansion for sheets containing shared formulas.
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

    fn headers(&self, rows: &[u32]) -> (Vec<String>, Columns, Option<u32>) {
        let width = self
            .values
            .keys()
            .map(|&(_, col)| col + 1)
            .chain(self.merges.iter().map(|merge| merge.end.1 + 1))
            .max()
            .unwrap_or(0);
        let mut best = (Vec::new(), Columns::default(), None);
        let mut best_score = 0;
        // Prefer the first complete heading. A two-row heading is useful
        // when its parent cells distinguish otherwise identical labels.
        let mut candidates: BTreeSet<_> = self
            .values
            .iter()
            .filter(|(_, value)| column_field(value).is_some())
            .map(|(&(row, _), _)| row)
            .collect();
        let parents: Vec<_> = self
            .merges
            .iter()
            .map(|merge| merge.start.0)
            .filter(|row| candidates.contains(&(row + 1)))
            .collect();
        candidates.extend(parents);
        if candidates.is_empty() {
            candidates.extend(rows.first().copied());
        }
        for row in candidates {
            for end in [row, row + 1] {
                let headers: Vec<_> = (0..width)
                    .map(|col| {
                        let top = self.header_value((row, col)).unwrap_or_default();
                        let bottom = self.header_value((end, col)).unwrap_or_default();
                        match (top, bottom) {
                            ("", child) => child.to_owned(),
                            (parent, "") => parent.to_owned(),
                            (parent, child) if parent == child => parent.to_owned(),
                            (parent, child) => format!("{parent} / {child}"),
                        }
                    })
                    .collect();
                let columns = Columns::from_headers(&headers);
                let score = columns.0.len();
                if score > best_score || best.0.is_empty() {
                    best = (headers, columns, Some(end));
                    best_score = score;
                } else if score == best_score
                    && columns.complete()
                    && best.2 == Some(row)
                    && end != row
                    && (self
                        .merges
                        .iter()
                        .any(|merge| merge.start.0 == row && merge.end.0 >= end)
                        || (0..width).any(|col| {
                            column_field(self.header_value((end, col)).unwrap_or_default())
                                .is_some()
                        }))
                {
                    best = (headers, columns, Some(end));
                }
            }
            if best.1.complete() {
                break;
            }
        }
        best
    }

    fn amount(&self, row: u32, col: u32) -> Result<Option<Decimal>> {
        let coord = (row, col);
        let invalid = || {
            IngestError::invalid(format!(
                "invalid estimate number at {}",
                cell_address(coord)
            ))
        };
        match self.numbers.get(&coord).or_else(|| self.values.get(&coord)) {
            Some(value) => decimal(value.trim()).map(Some).map_err(|_| invalid()),
            None if self.formulas.contains_key(&coord) => Err(invalid()),
            None => Ok(None),
        }
    }

    fn required_amount(&self, row: u32, col: u32) -> Result<Decimal> {
        self.amount(row, col)?.ok_or_else(|| {
            IngestError::invalid(format!(
                "missing numeric estimate field at {}",
                cell_address((row, col))
            ))
        })
    }

    fn position(&self, row: u32, columns: &Columns) -> Option<&str> {
        let col = columns.0.get(&Field::Position)?;
        let value = self.values.get(&(row, *col))?.trim();
        if value.is_empty() {
            return None;
        }
        // Position numbers are identifiers; a costed line can also use a text code.
        let numbered = value.starts_with(|c: char| c.is_ascii_digit())
            && value
                .chars()
                .all(|c| c.is_alphanumeric() || matches!(c, '.' | '-' | '/' | '_'));
        let has_amount = |field| {
            columns.0.get(&field).is_some_and(|&col| {
                let coord = (row, col);
                self.numbers.contains_key(&coord)
                    || self.formulas.contains_key(&coord)
                    || self
                        .values
                        .get(&coord)
                        .is_some_and(|text| decimal(text.trim()).is_ok())
            })
        };
        (numbered || has_amount(Field::Qty) || has_amount(Field::Price)).then_some(value)
    }

    fn audit(&self, sheet: &str, columns: &Columns, heading: Option<u32>) -> Vec<FormulaAudit> {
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
                && heading.is_none_or(|end| row > end)
                && (!columns.0.contains_key(&Field::Position)
                    || self.position(row, columns).is_some())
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

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Field {
    Position,
    Qty,
    Price,
    Coeff,
    Index,
    Total,
}

fn column_field(label: &str) -> Option<Field> {
    let key = label.trim().to_lowercase().replace('ё', "е");
    match key.as_str() {
        "position_no" | "position" | "№" | "№ п/п" | "номер позиции" | "номер по порядку" => {
            Some(Field::Position)
        }
        "qty" | "quantity" | "количество" | "кол-во" => Some(Field::Qty),
        "unit_price" | "unit price" | "цена" | "цена за единицу" | "стоимость единицы" => {
            Some(Field::Price)
        }
        "combined_coeff" | "coefficient" | "коэффициент" | "коэффициенты" => {
            Some(Field::Coeff)
        }
        "price_index" | "index" | "индекс" | "индексы" => Some(Field::Index),
        "document_reported_total" | "total" | "итого" | "всего" | "общая стоимость" => {
            Some(Field::Total)
        }
        _ => None,
    }
}

#[derive(Default)]
struct Columns(BTreeMap<Field, u32>);

impl Columns {
    fn from_headers(headers: &[String]) -> Self {
        let mut columns = BTreeMap::new();
        for (col, label) in headers.iter().enumerate() {
            let field = if let Some((top, bottom)) = label.split_once(" / ") {
                let parent = column_field(top);
                match (parent, column_field(bottom)) {
                    (Some(Field::Price | Field::Total), Some(Field::Total) | None) => parent,
                    (parent, child) => child.or(parent),
                }
            } else {
                column_field(label)
            };
            if let Some(field) = field {
                columns.entry(field).or_insert(col as u32);
            }
        }
        Self(columns)
    }

    fn complete(&self) -> bool {
        [Field::Position, Field::Qty, Field::Price, Field::Total]
            .iter()
            .all(|field| self.0.contains_key(field))
    }
}

#[derive(Default)]
struct SectionTotals {
    limited_charges: Decimal,
    reported: Option<Decimal>,
    lines: usize,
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
        let (headers, columns, heading) = data.headers(&rows);
        self.formula_audit
            .extend(data.audit(sheet, &columns, heading));
        self.workbook_summary.sheets.push(SheetSummary {
            sheet: sheet.into(),
            headers,
            row_count: rows.len(),
        });
        let mut section = None;
        let mut totals = SectionTotals::default();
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
            let Some(first) = cells.first() else { continue };
            let label = first.value.trim();
            let marker = label.to_lowercase();
            let section_label = marker.starts_with("раздел ")
                || (marker.starts_with("section ") && marker != "section total");
            if section_label && let Some(previous) = section.take() {
                self.finish_section(previous, std::mem::take(&mut totals))?;
            }
            let current = section.get_or_insert_with(|| {
                let section_id = if section_label {
                    label
                        .split_whitespace()
                        .nth(1)
                        .unwrap_or(sheet)
                        .trim_end_matches(['.', ':'])
                        .to_owned()
                } else {
                    sheet.to_owned()
                };
                EstimateSection {
                    sheet: sheet.into(),
                    source_ref: first.source_ref.clone(),
                    section_id,
                    title: if section_label {
                        label.into()
                    } else {
                        sheet.into()
                    },
                    rows: Vec::new(),
                }
            });
            if columns.complete() && heading.is_some_and(|end| row > end) {
                let total_column = columns.0[&Field::Total];
                if matches!(
                    marker.as_str(),
                    "grand total"
                        | "document_reported_grand_total"
                        | "всего по смете"
                        | "итого по смете"
                        | "всего с ндс"
                ) {
                    let amount = data.required_amount(row, total_column)?;
                    if self
                        .source_index
                        .expected_document_grand_total
                        .replace(amount)
                        .is_some()
                    {
                        return Err(IngestError::invalid("multiple workbook document totals"));
                    }
                } else if marker.starts_with("итого по разделу")
                    || matches!(
                        marker.as_str(),
                        "section total" | "document_reported_section_total"
                    )
                {
                    let amount = data.required_amount(row, total_column)?;
                    if totals.reported.replace(amount).is_some() {
                        return Err(IngestError::invalid("multiple workbook section totals"));
                    }
                } else if matches!(
                    marker.as_str(),
                    "limited charges" | "limited_charges_total" | "лимитированные затраты"
                ) {
                    let amount = data.required_amount(row, total_column)?;
                    totals.limited_charges = totals
                        .limited_charges
                        .checked_add(amount)
                        .ok_or_else(|| IngestError::invalid("limited charges overflow"))?;
                } else if !section_label && let Some(position) = data.position(row, &columns) {
                    let source_ref = format!("{sheet}!{}", cell_address((row, total_column)));
                    let required = |field| data.required_amount(row, columns.0[&field]);
                    let factor = |field| {
                        columns
                            .0
                            .get(&field)
                            .map_or(Ok(None), |&col| data.amount(row, col))
                            .map(|value| value.unwrap_or(Decimal::ONE))
                    };
                    self.source_index.expected_lines.insert(
                        source_ref.clone(),
                        SourceLineExpectation {
                            section_id: current.section_id.clone(),
                            position_no: position.into(),
                            qty: required(Field::Qty)?,
                            unit_price: required(Field::Price)?,
                            combined_coeff: factor(Field::Coeff)?,
                            price_index: factor(Field::Index)?,
                            document_reported_total: required(Field::Total)?,
                        },
                    );
                    totals.lines += 1;
                }
            }
            current.rows.push(cells);
        }
        if let Some(last) = section {
            self.finish_section(last, totals)?;
        }
        Ok(())
    }

    fn finish_section(&mut self, section: EstimateSection, totals: SectionTotals) -> Result<()> {
        if totals.lines != 0 {
            let reported = totals
                .reported
                .ok_or_else(|| IngestError::invalid("missing source section total"))?;
            self.source_index.expected_sections.insert(
                section.source_ref.clone(),
                SourceSectionExpectation {
                    section_id: section.section_id.clone(),
                    limited_charges_total: totals.limited_charges,
                    document_reported_section_total: reported,
                },
            );
        }
        self.sections.push(section);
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
    // Control-char prefix obfuscation (\t / \r / \n before =, +, -, @) or direct prefix.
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
    // Plain signed decimals (e.g. "-42.50", "+12.5") are valid numbers, not formula injections,
    // unless followed by spreadsheet DDE/operator syntax (`=`, `|`, `'!`, `(`, cmd).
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
