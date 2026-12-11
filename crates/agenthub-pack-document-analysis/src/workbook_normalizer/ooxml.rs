//! Preflight the same OOXML parts that calamine will read.

use std::{
    collections::{BTreeMap, BTreeSet},
    io::BufReader,
};

use quick_xml::events::{BytesStart, Event};

use super::{Coord, Formulas, RawNumbers, SheetBounds, WorkbookZip, coordinate, formula};
use crate::{
    IngestError, IngestLimits, Result,
    limits::bound,
    xml_normalizer::{attributes, scan_xml},
};
use agenthub_ingest::magic::{is_xl_embeddings_entry, safe_zip_name};

pub(super) fn relationships(
    archive: &mut WorkbookZip<'_>,
    part: &str,
    binary: bool,
    limits: &IngestLimits,
) -> Result<BTreeMap<String, String>> {
    let mut relationships = BTreeMap::new();
    scan_xml(BufReader::new(archive.by_name(part)?), limits, |event| {
        if let Event::Start(start) | Event::Empty(start) = event
            && start.local_name().as_ref() == b"Relationship"
        {
            let id = raw_attribute(&start, "Id")?
                .ok_or_else(|| IngestError::invalid("missing relationship Id"))?;
            let target = raw_attribute(&start, "Target")?
                .ok_or_else(|| IngestError::invalid("missing relationship target"))?;
            let target = if binary {
                format!("xl/{target}")
            } else if let Some(path) = target.strip_prefix("/xl/") {
                format!("xl/{path}")
            } else if target.starts_with("xl/") {
                target
            } else {
                format!("xl/{target}")
            };
            if !safe_zip_name(&target)
                || (!binary && is_xl_embeddings_entry(&target, false))
                || relationships.insert(id, target).is_some()
            {
                return Err(IngestError::invalid(
                    "unsafe or duplicate workbook relationship",
                ));
            }
        }
        Ok(())
    })?;
    Ok(relationships)
}

pub(super) fn scan_package_xml(
    archive: &mut WorkbookZip<'_>,
    limits: &IngestLimits,
    skip_embeddings: bool,
    handled: impl Fn(&str) -> bool,
) -> Result<()> {
    for index in 0..archive.len() {
        let entry = archive.by_index(index)?;
        if entry.is_dir() || (skip_embeddings && is_xl_embeddings_entry(entry.name(), false)) {
            continue;
        }
        let name = entry.name().to_ascii_lowercase();
        let relationships = name.ends_with(".rels");
        if relationships
            || (!handled(entry.name()) && (name.ends_with(".xml") || name.ends_with(".vml")))
        {
            scan_xml(BufReader::new(entry), limits, |event| {
                if relationships
                    && let Event::Start(start) | Event::Empty(start) = event
                    && start.local_name().as_ref() == b"Relationship"
                {
                    let attrs = attributes(&start)?;
                    if attrs
                        .get("TargetMode")
                        .is_some_and(|mode| mode != "Internal")
                        || attrs.get("Target").is_some_and(|target| {
                            target.contains([':', '\\']) || target.starts_with("//")
                        })
                    {
                        return Err(IngestError::invalid(
                            "external or invalid workbook relationship",
                        ));
                    }
                }
                Ok(())
            })?;
        }
    }
    Ok(())
}

pub(super) fn preflight_xlsx(
    mut zip: WorkbookZip<'_>,
    limits: &IngestLimits,
) -> Result<BTreeMap<String, WorksheetCells>> {
    let mut package_paths = BTreeMap::new();
    for index in 0..zip.len() {
        let entry = zip.by_index(index)?;
        let path = entry.name();
        if !is_xl_embeddings_entry(path, entry.is_dir()) {
            package_paths.insert(path.to_ascii_lowercase(), path.to_owned());
        }
    }
    let rels_path = package_paths
        .get("xl/_rels/workbook.xml.rels")
        .ok_or_else(|| IngestError::invalid("missing workbook relationships"))?;
    let rels = relationships(&mut zip, rels_path, false, limits)?;
    let mut sheets = BTreeMap::new();
    scan_xml(
        BufReader::new(zip.by_name("xl/workbook.xml")?),
        limits,
        |event| {
            if let Event::Start(start) | Event::Empty(start) = event
                && start.local_name().as_ref() == b"sheet"
            {
                let mut attrs = attributes(&start)?;
                let name = required(&mut attrs, "name")?;
                let id = raw_attribute(&start, "r:id")?
                    .or(raw_attribute(&start, "relationships:id")?)
                    .ok_or_else(|| IngestError::invalid("missing worksheet relationship"))?;
                let target = rels
                    .get(&id)
                    .ok_or_else(|| IngestError::invalid("unknown worksheet relationship"))?;
                let path = package_paths
                    .get(&target.to_ascii_lowercase())
                    .ok_or_else(|| IngestError::invalid("missing related workbook part"))?;
                let worksheet = target.starts_with("xl/worksheets/");
                if sheets.insert(name, (path.clone(), worksheet)).is_some() {
                    return Err(IngestError::invalid("duplicate worksheet name"));
                }
                bound(sheets.len() as u64, limits.max_sheets, "max_sheets")?;
            }
            Ok(())
        },
    )?;
    let mut worksheets: BTreeSet<_> = package_paths
        .iter()
        .filter(|(name, _)| name.starts_with("xl/worksheets/") && name.ends_with(".xml"))
        .map(|(_, path)| path.clone())
        .collect();
    worksheets.extend(
        sheets
            .values()
            .filter(|(_, worksheet)| *worksheet)
            .map(|(path, _)| path.clone()),
    );
    bound(worksheets.len() as u64, limits.max_sheets, "max_sheets")?;
    let mut shared_strings = 0_u64;
    if let Some(path) = package_paths.get("xl/sharedstrings.xml") {
        let entry = zip.by_name(path)?;
        bound(
            entry.size(),
            limits.max_shared_strings_bytes,
            "max_shared_strings_bytes",
        )?;
        shared_strings = count_shared_strings(BufReader::new(entry), limits)?;
    }
    scan_package_xml(&mut zip, limits, true, |path| {
        path == "xl/workbook.xml"
            || package_paths
                .get("xl/sharedstrings.xml")
                .is_some_and(|name| name == path)
            || worksheets.contains(path)
    })?;
    let mut raw = BTreeMap::new();
    let mut budget = WorkbookCells::default();
    let mut formula_bytes = 0;
    for path in worksheets {
        let names: Vec<_> = sheets
            .iter()
            .filter(|(_, (p, worksheet))| *worksheet && *p == path)
            .map(|(n, _)| n.clone())
            .collect();
        if names.len() > 1 {
            return Err(IngestError::invalid("worksheet referenced more than once"));
        }
        let mut scanner = WorksheetScan {
            shared_strings,
            ..Default::default()
        };
        scan_xml(BufReader::new(zip.by_name(&path)?), limits, |event| {
            scanner.scan(event, limits)
        })?;
        budget.add(
            scanner.cells,
            scanner.actual.area().max(scanner.declared_area),
            limits,
        )?;
        let cells = scanner.finish(limits, &mut formula_bytes)?;
        if let Some(name) = names.into_iter().next() {
            raw.insert(name, cells);
        }
    }
    Ok(raw)
}

fn count_shared_strings(input: impl std::io::BufRead, limits: &IngestLimits) -> Result<u64> {
    let mut count = 0_u64;
    let mut has_content = None;
    let mut phonetic = false;
    scan_xml(input, limits, |event| {
        match event {
            Event::Empty(start) if start.local_name().as_ref() == b"si" => {
                return Err(IngestError::invalid("empty shared string record"));
            }
            Event::Empty(start) if start.local_name().as_ref() == b"rPh" => {}
            Event::Start(start) | Event::Empty(start) => match start.local_name().as_ref() {
                b"si" if has_content.replace(false).is_some() => {
                    return Err(IngestError::invalid("nested shared string record"));
                }
                b"r" | b"t" if !phonetic && has_content.is_some() => has_content = Some(true),
                b"rPh" => phonetic = true,
                _ => {}
            },
            Event::End(end) => match end.local_name().as_ref() {
                b"rPh" => phonetic = false,
                b"si" => {
                    if has_content.take() != Some(true) {
                        return Err(IngestError::invalid("empty shared string record"));
                    }
                    count += 1;
                }
                _ => {}
            },
            _ => {}
        }
        Ok(())
    })?;
    if has_content.is_some() {
        return Err(IngestError::invalid("incomplete shared string record"));
    }
    Ok(count)
}

fn raw_attribute(start: &BytesStart<'_>, key: &str) -> Result<Option<String>> {
    let attr = start
        .try_get_attribute(key)
        .map_err(|_| IngestError::invalid("invalid OOXML attribute"))?;
    attr.map(|attr| {
        String::from_utf8(attr.value.into_owned())
            .map_err(|_| IngestError::invalid("invalid OOXML attribute encoding"))
    })
    .transpose()
}

fn required(attrs: &mut BTreeMap<String, String>, name: &str) -> Result<String> {
    attrs
        .remove(name)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| IngestError::invalid(format!("missing XML attribute {name}")))
}

#[derive(Default)]
pub(super) struct WorkbookCells {
    actual: u64,
    dense: u64,
}
impl WorkbookCells {
    pub(super) fn add(&mut self, actual: u64, dense: u64, limits: &IngestLimits) -> Result<()> {
        self.actual = self.actual.saturating_add(actual);
        self.dense = self.dense.saturating_add(dense);
        bound(
            self.actual.max(self.dense),
            limits.max_cells_per_workbook,
            "max_cells_per_workbook",
        )
    }
}

#[derive(Clone, Copy)]
enum CellKind {
    Numeric,
    SharedString,
    Other,
}

pub(super) struct WorksheetCells {
    pub(super) numbers: RawNumbers,
    pub(super) formulas: Formulas,
    pub(super) has_shared_formulas: bool,
}

enum FormulaKind {
    Ordinary,
    Shared(u64, Option<(Coord, Coord)>),
}

#[derive(Default)]
struct WorksheetScan {
    row: u32,
    column: u32,
    cell: Option<(Coord, CellKind)>,
    last_cell: Option<Coord>,
    shared_strings: u64,
    reading_value: bool,
    value_seen: bool,
    numeric_value: String,
    cells: u64,
    actual: SheetBounds,
    declared_area: u64,
    shared_formula_cells: u64,
    row_count: u64,
    numbers: RawNumbers,
    formula: Option<(FormulaKind, String)>,
    formula_seen: bool,
    formulas: Formulas,
    shared_anchors: BTreeMap<u64, (Coord, (Coord, Coord))>,
    shared_members: Vec<(Coord, u64)>,
}

impl WorksheetScan {
    fn scan(&mut self, event: Event<'_>, limits: &IngestLimits) -> Result<()> {
        match event {
            Event::Start(start) => self.start(&start, limits)?,
            Event::Empty(start) => {
                self.start(&start, limits)?;
                self.end(start.local_name().as_ref())?;
            }
            Event::End(end) => self.end(end.local_name().as_ref())?,
            Event::Text(text) if self.reading_value => self.numeric_value.push_str(
                &text
                    .unescape()
                    .map_err(|_| IngestError::invalid("invalid worksheet text"))?,
            ),
            Event::Text(text) => {
                if let Some((_, formula)) = &mut self.formula {
                    formula.push_str(
                        &text
                            .unescape()
                            .map_err(|_| IngestError::invalid("invalid worksheet formula text"))?,
                    );
                }
            }
            Event::CData(text) if self.reading_value => {
                self.numeric_value.push_str(
                    &text
                        .decode()
                        .map_err(|_| IngestError::invalid("invalid worksheet CDATA"))?,
                );
            }
            Event::CData(text) => {
                if let Some((_, formula)) = &mut self.formula {
                    formula.push_str(
                        &text
                            .decode()
                            .map_err(|_| IngestError::invalid("invalid worksheet CDATA"))?,
                    );
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn start(&mut self, start: &BytesStart<'_>, limits: &IngestLimits) -> Result<()> {
        match start.local_name().as_ref() {
            b"dimension" | b"mergeCell" => {
                let reference = raw_attribute(start, "ref")?
                    .ok_or_else(|| IngestError::invalid("missing worksheet range"))?;
                let (first, last) = sheet_range(&reference, limits)?;
                let area = range_area(first, last);
                bound(
                    area,
                    limits.max_cells_per_workbook,
                    "max_cells_per_workbook",
                )?;
                if start.local_name().as_ref() == b"dimension" {
                    self.declared_area = self.declared_area.max(area);
                }
            }
            b"row" => {
                if let Some(row) = raw_attribute(start, "r")? {
                    self.row = row_number(&row)?;
                }
                self.column = 0;
                self.row_count += 1;
                bound(
                    self.row_count,
                    limits.max_rows_per_sheet,
                    "max_rows_per_sheet",
                )?;
                coordinate((self.row, 0), limits)?;
            }
            b"c" => {
                if self.cell.is_some() {
                    return Err(IngestError::invalid("nested worksheet cell"));
                }
                let coord = raw_attribute(start, "r")?
                    .map_or(Ok((self.row, self.column)), |value| cell_coord(&value))?;
                self.actual.add(coord, limits)?;
                if self.last_cell.is_some_and(|last| coord <= last) {
                    return Err(IngestError::invalid(
                        "out-of-order or duplicate worksheet coordinate",
                    ));
                }
                self.last_cell = Some(coord);
                self.cells += 1;
                bound(
                    self.cells,
                    limits.max_cells_per_workbook,
                    "max_cells_per_workbook",
                )?;
                bound(
                    self.actual.area(),
                    limits.max_cells_per_workbook,
                    "max_cells_per_workbook",
                )?;
                self.column = coord.1 + 1;
                let kind = match raw_attribute(start, "t")?.as_deref() {
                    None | Some("n") => CellKind::Numeric,
                    Some("s") => CellKind::SharedString,
                    _ => CellKind::Other,
                };
                self.cell = Some((coord, kind));
                self.numeric_value.clear();
                self.value_seen = false;
                self.formula_seen = false;
            }
            b"v" => {
                if self.value_seen {
                    return Err(IngestError::invalid("duplicate worksheet cell value"));
                }
                self.value_seen = true;
                self.reading_value = self
                    .cell
                    .is_some_and(|(_, kind)| !matches!(kind, CellKind::Other))
            }
            b"f" if self.cell.is_some() => {
                if self.formula_seen || self.reading_value {
                    return Err(IngestError::invalid("unexpected worksheet formula"));
                }
                self.formula_seen = true;
                let reference = raw_attribute(start, "ref")?
                    .map(|reference| sheet_range(&reference, limits))
                    .transpose()?;
                if let Some((first, last)) = reference {
                    self.shared_formula_cells = self
                        .shared_formula_cells
                        .saturating_add(range_area(first, last));
                    bound(
                        self.shared_formula_cells,
                        limits.max_cells_per_workbook,
                        "formula range size",
                    )?;
                }
                let kind = if raw_attribute(start, "t")?.as_deref() == Some("shared") {
                    let index = raw_attribute(start, "si")?
                        .and_then(|index| index.parse::<u64>().ok())
                        .ok_or_else(|| IngestError::invalid("invalid shared formula index"))?;
                    FormulaKind::Shared(index, reference)
                } else {
                    FormulaKind::Ordinary
                };
                self.formula = Some((kind, String::new()));
            }
            _ => {}
        }
        Ok(())
    }

    fn end(&mut self, tag: &[u8]) -> Result<()> {
        match tag {
            b"row" => {
                self.row += 1;
                self.column = 0;
            }
            b"v" => self.reading_value = false,
            b"f" if self.formula.is_some() => self.end_formula()?,
            b"c" => {
                let value = self.numeric_value.trim();
                match self.cell.take() {
                    Some((coord, CellKind::Numeric)) if !value.is_empty() => {
                        self.numbers.insert(coord, value.to_owned());
                    }
                    Some((_, CellKind::SharedString))
                        if self.value_seen
                            && value
                                .parse::<u64>()
                                .ok()
                                .is_none_or(|index| index >= self.shared_strings) =>
                    {
                        return Err(IngestError::invalid("invalid shared string reference"));
                    }
                    _ => {}
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn end_formula(&mut self) -> Result<()> {
        let (Some((coord, _)), Some((kind, text))) = (self.cell, self.formula.take()) else {
            return Err(IngestError::invalid("unexpected worksheet formula end"));
        };
        let text = text.trim();
        match kind {
            FormulaKind::Ordinary => {}
            FormulaKind::Shared(id, Some(range)) => {
                if text.is_empty()
                    || !in_range(coord, range)
                    || self.shared_anchors.insert(id, (coord, range)).is_some()
                {
                    return Err(IngestError::invalid("invalid shared formula anchor"));
                }
            }
            FormulaKind::Shared(id, None) => {
                if !text.is_empty() {
                    return Err(IngestError::invalid("invalid shared formula member"));
                }
                self.shared_members.push((coord, id));
            }
        }
        if !text.is_empty() {
            let text = if text.starts_with('=') {
                text.to_owned()
            } else {
                format!("={text}")
            };
            self.formulas.insert(coord, text);
        }
        Ok(())
    }

    fn finish(mut self, limits: &IngestLimits, formula_bytes: &mut u64) -> Result<WorksheetCells> {
        for text in self.formulas.values() {
            add_formula_bytes(formula_bytes, text.len(), limits)?;
        }
        for (cell, id) in self.shared_members {
            let (anchor, _) = self
                .shared_anchors
                .get(&id)
                .filter(|(_, range)| in_range(cell, *range))
                .ok_or_else(|| IngestError::invalid("shared formula member has no valid anchor"))?;
            let text = self
                .formulas
                .get(anchor)
                .ok_or_else(|| IngestError::invalid("missing shared formula text"))?;
            add_formula_bytes(formula_bytes, text.len(), limits)?;
            let expanded = formula::translate(text, *anchor, cell);
            add_formula_bytes(
                formula_bytes,
                expanded.len().saturating_sub(text.len()),
                limits,
            )?;
            self.formulas.insert(cell, expanded);
        }
        Ok(WorksheetCells {
            numbers: self.numbers,
            formulas: self.formulas,
            has_shared_formulas: !self.shared_anchors.is_empty(),
        })
    }
}

fn add_formula_bytes(total: &mut u64, bytes: usize, limits: &IngestLimits) -> Result<()> {
    *total = total.saturating_add(bytes as u64);
    bound(
        *total,
        limits.max_xml_text_bytes,
        "expanded workbook formula text",
    )
}

fn in_range((row, col): Coord, (first, last): (Coord, Coord)) -> bool {
    (first.0..=last.0).contains(&row) && (first.1..=last.1).contains(&col)
}

fn range_area(first: Coord, last: Coord) -> u64 {
    (u64::from(last.0 - first.0) + 1).saturating_mul(u64::from(last.1 - first.1) + 1)
}

fn sheet_range(reference: &str, limits: &IngestLimits) -> Result<(Coord, Coord)> {
    let (first, last) = reference.split_once(':').unwrap_or((reference, reference));
    let first = cell_coord(first)?;
    let last = cell_coord(last)?;
    if last.0 < first.0 || last.1 < first.1 {
        return Err(IngestError::invalid("reversed worksheet range"));
    }
    coordinate(last, limits)?;
    Ok((first, last))
}

fn row_number(value: &str) -> Result<u32> {
    if value.len() > 7 || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(IngestError::invalid("invalid worksheet row"));
    }
    value
        .parse::<u32>()
        .ok()
        .and_then(|row| row.checked_sub(1))
        .ok_or_else(|| IngestError::invalid("invalid worksheet row"))
}

fn cell_coord(value: &str) -> Result<Coord> {
    let sep = value
        .find(|c: char| !c.is_ascii_alphabetic())
        .ok_or_else(|| IngestError::invalid("invalid Excel cell coordinate"))?;
    if !(1..=3).contains(&sep) {
        return Err(IngestError::invalid("invalid Excel column"));
    }
    let (letters, row) = value.split_at(sep);
    let col = letters.bytes().fold(0_u32, |acc, byte| {
        acc * 26 + u32::from(byte.to_ascii_uppercase() - b'A' + 1)
    });
    Ok((row_number(row)?, col - 1))
}
