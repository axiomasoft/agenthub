//! Bounds for XLSB records and the OLE/BIFF structures consumed by calamine.

use calamine::Dimensions;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{BufReader, Read},
};

use super::{
    SheetBounds, WorkbookZip, coordinate,
    ooxml::{WorkbookCells, relationships, scan_package_xml},
};
use crate::{IngestError, IngestLimits, Result, limits::bound};

fn malformed() -> IngestError {
    IngestError::invalid("malformed binary workbook")
}

fn le<const N: usize>(data: &[u8], offset: usize) -> Result<[u8; N]> {
    data.get(offset..offset + N)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(malformed)
}
fn word(data: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from(u16::from_le_bytes(le(data, offset)?)))
}
fn dword(data: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(le(data, offset)?))
}

fn varint(input: &mut impl Read, first: u8, width: u32) -> Result<u32> {
    let mut byte = [first];
    let mut result = u32::from(first & 0x7f);
    for shift in 1..width {
        if byte[0] & 0x80 == 0 {
            return Ok(result);
        }
        input.read_exact(&mut byte)?;
        result |= u32::from(byte[0] & 0x7f) << (7 * shift);
    }
    if byte[0] & 0x80 != 0 {
        return Err(malformed());
    }
    Ok(result)
}

fn xlsb_records(
    zip: &mut WorkbookZip<'_>,
    path: &str,
    limits: &IngestLimits,
    mut record: impl FnMut(u32, &[u8]) -> Result<()>,
) -> Result<()> {
    let entry = zip.by_name(path)?;
    let mut remaining = entry.size();
    let mut reader = BufReader::new(entry);
    let mut data = Vec::new();
    let mut count = 0_u64;
    while remaining != 0 {
        let mut input = (&mut reader).take(remaining);
        let mut byte = [0];
        input.read_exact(&mut byte)?;
        let kind = varint(&mut input, byte[0], 2)?;
        input.read_exact(&mut byte)?;
        let bytes = u64::from(varint(&mut input, byte[0], 4)?);
        if bytes > input.limit() {
            return Err(malformed());
        }
        count += 1;
        bound(
            count,
            limits
                .max_xml_nodes
                .saturating_add(limits.max_rows_per_sheet),
            "XLSB records per part",
        )?;
        data.resize(bytes as usize, 0);
        input.read_exact(&mut data)?;
        remaining = input.limit();
        record(kind, &data)?;
    }
    Ok(())
}

fn wide(data: &[u8], length_at: usize) -> Result<(&[u8], usize)> {
    let len = usize::try_from(dword(data, length_at)?).map_err(|_| malformed())?;
    let end = (length_at + 4)
        .checked_add(len.checked_mul(2).ok_or_else(malformed)?)
        .ok_or_else(malformed)?;
    let bytes = data.get(length_at + 4..end).ok_or_else(malformed)?;
    Ok((bytes, end))
}

pub(super) fn preflight_xlsb(
    mut zip: WorkbookZip<'_>,
    limits: &IngestLimits,
) -> Result<BTreeMap<String, Vec<Dimensions>>> {
    scan_package_xml(&mut zip, limits, false, |_| false)?;
    let mut shared_count = 0_u64;
    if let Some(index) = zip.index_for_name("xl/sharedStrings.bin") {
        bound(
            zip.by_index(index)?.size(),
            limits.max_shared_strings_bytes,
            "max_shared_strings_bytes",
        )?;
        let mut declared = None;
        xlsb_records(&mut zip, "xl/sharedStrings.bin", limits, |kind, data| {
            match kind {
                0x9f => {
                    if declared.replace(u64::from(dword(data, 4)?)).is_some() {
                        return Err(malformed());
                    }
                }
                0x13 => {
                    wide(data, 1)?;
                    shared_count += 1;
                }
                _ => {}
            }
            Ok(())
        })?;
        if declared != Some(shared_count) {
            return Err(malformed());
        }
    }
    let rels = if zip.index_for_name("xl/_rels/workbook.bin.rels").is_some() {
        relationships(&mut zip, "xl/_rels/workbook.bin.rels", true, limits)?
    } else {
        BTreeMap::new()
    };
    let mut sheet_names = BTreeMap::new();
    let mut names = BTreeSet::new();
    xlsb_records(&mut zip, "xl/workbook.bin", limits, |kind, data| {
        match kind {
            0x9c if dword(data, 8)? != u32::MAX => {
                let (id, end) = wide(data, 8)?;
                let (name, _) = wide(data, end)?;
                let id = encoding_rs::UTF_16LE.decode(id).0;
                let name = encoding_rs::UTF_16LE.decode(name).0.into_owned();
                let target = rels.get(id.as_ref()).ok_or_else(malformed)?;
                if !names.insert(name.clone()) || sheet_names.insert(target.clone(), name).is_some()
                {
                    return Err(malformed());
                }
                bound(sheet_names.len() as u64, limits.max_sheets, "max_sheets")?;
            }
            0x99 if data.is_empty() => {
                return Err(malformed());
            }
            0x16a => {
                let count = u64::from(dword(data, 0)?);
                if count * 12 != (data.len() - 4) as u64 {
                    return Err(malformed());
                }
            }
            0x27 => {
                let (_, end) = wide(data, 9)?;
                formula_slice(data, end)?;
            }
            _ => {}
        }
        Ok(())
    })?;
    if zip.index_for_name("xl/styles.bin").is_some() {
        xlsb_records(&mut zip, "xl/styles.bin", limits, |kind, data| {
            match kind {
                0x267 | 0x269 => {
                    dword(data, 0)?;
                }
                0x2c => {
                    wide(data, 2)?;
                }
                0x2f => {
                    word(data, 2)?;
                }
                _ => {}
            }
            Ok(())
        })?;
    }
    let mut sheets: BTreeSet<_> = sheet_names
        .keys()
        .filter(|path| path.starts_with("xl/worksheets/"))
        .cloned()
        .collect();
    for name in zip.file_names() {
        let name = name?;
        if name.starts_with("xl/worksheets/") && name.ends_with(".bin") {
            sheets.insert(name.into_owned());
        }
    }
    bound(sheets.len() as u64, limits.max_sheets, "max_sheets")?;
    let mut budget = WorkbookCells::default();
    let mut merges = BTreeMap::new();
    for sheet in sheets {
        let mut scan = BinarySheet::default();
        xlsb_records(&mut zip, &sheet, limits, |kind, data| {
            scan.record(kind, data, shared_count, limits)
        })?;
        budget.add(
            scan.cells.len() as u64,
            scan.bounds.area().max(scan.declared_area),
            limits,
        )?;
        if let Some(name) = sheet_names.remove(&sheet) {
            merges.insert(name, scan.merges);
        }
    }
    Ok(merges)
}

#[derive(Default)]
struct BinarySheet {
    row: Option<u32>,
    rows: u64,
    previous_cell_row: Option<u32>,
    cells: BTreeSet<(u32, u32)>,
    bounds: SheetBounds,
    declared_area: u64,
    merges: Vec<Dimensions>,
}

impl BinarySheet {
    fn cell(&mut self, row: u32, col: u32, limits: &IngestLimits) -> Result<()> {
        self.bounds.add((row, col), limits)?;
        if self
            .previous_cell_row
            .is_some_and(|previous| previous > row)
            || !self.cells.insert((row, col))
        {
            return Err(malformed());
        }
        self.previous_cell_row = Some(row);
        bound(
            (self.cells.len() as u64).max(self.bounds.area()),
            limits.max_cells_per_workbook,
            "max_cells_per_workbook",
        )
    }

    fn record(
        &mut self,
        kind: u32,
        data: &[u8],
        shared_count: u64,
        limits: &IngestLimits,
    ) -> Result<()> {
        match kind {
            0x94 | 0xb0 => {
                let start = (dword(data, 0)?, dword(data, 8)?);
                let end = (dword(data, 4)?, dword(data, 12)?);
                dimension(start, end, limits)?;
                let range = Dimensions { start, end };
                if kind == 0xb0 {
                    // BrtMergeCell
                    self.merges.push(range);
                } else {
                    self.declared_area = self.declared_area.max(range.len());
                }
            }
            0x00 => {
                let row = dword(data, 0)?;
                coordinate((row, 0), limits)?;
                self.rows += 1;
                bound(self.rows, limits.max_rows_per_sheet, "max_rows_per_sheet")?;
                self.row = Some(row);
            }
            0x01..=0x0b => {
                let minimum = [0, 8, 12, 9, 9, 16, 12, 12, 14, 18, 11, 11][kind as usize];
                if data.len() < minimum {
                    return Err(malformed());
                }
                self.cell(self.row.ok_or_else(malformed)?, dword(data, 0)?, limits)?;
                match kind {
                    0x06 => {
                        wide(data, 8)?;
                    }
                    0x07 if u64::from(dword(data, 8)?) >= shared_count => return Err(malformed()),
                    0x08 => {
                        formula_slice(data, wide(data, 8)?.1 + 2)?;
                    }
                    0x09 => formula_slice(data, 18)?,
                    0x0a | 0x0b => formula_slice(data, 11)?,
                    _ => {}
                }
            }
            _ => {}
        }
        Ok(())
    }
}

fn formula_slice(data: &[u8], pos: usize) -> Result<()> {
    let length = dword(data, pos)? as usize;
    if length > data.len() - pos - 4 {
        return Err(malformed());
    }
    Ok(())
}

fn dimension(start: (u32, u32), end: (u32, u32), limits: &IngestLimits) -> Result<()> {
    if start.0 > end.0 || start.1 > end.1 {
        return Err(malformed());
    }
    let mut bounds = SheetBounds::default();
    bounds.add(start, limits)?;
    bounds.add(end, limits)?;
    bound(
        bounds.area(),
        limits.max_cells_per_workbook,
        "max_cells_per_workbook",
    )
}

const END: u32 = 0xffff_fffe;
const FREE: u32 = 0xffff_ffff;

struct CompoundFile<'a> {
    sectors: &'a [u8],
    size: usize,
    fat: Vec<u32>,
}

impl CompoundFile<'_> {
    fn sector(&self, id: u32) -> Result<&[u8]> {
        let start = id as usize * self.size;
        self.sectors
            .get(start..start + self.size)
            .ok_or_else(malformed)
    }

    fn chain(&self, start: u32) -> Result<Vec<u8>> {
        read_chain(start, &self.fat, self.sectors, self.size)
    }
}

fn read_chain(mut id: u32, fat: &[u32], sectors: &[u8], size: usize) -> Result<Vec<u8>> {
    let mut data = Vec::new();
    let mut seen = BTreeSet::new();
    while id != END {
        if !seen.insert(id) {
            return Err(malformed());
        }
        let start = id as usize * size;
        data.extend_from_slice(sectors.get(start..start + size).ok_or_else(malformed)?);
        id = *fat.get(id as usize).ok_or_else(malformed)?;
    }
    Ok(data)
}

fn words(data: &[u8]) -> impl Iterator<Item = u32> + '_ {
    data.as_chunks::<4>()
        .0
        .iter()
        .copied()
        .map(u32::from_le_bytes)
}

pub(super) fn preflight_xls(bytes: &[u8], limits: &IngestLimits) -> Result<()> {
    bound(
        bytes.len() as u64,
        limits.max_ole_file_bytes,
        "max_ole_file_bytes",
    )?;
    let size = match (word(bytes, 26)?, word(bytes, 30)?, word(bytes, 32)?) {
        (3, 9, 6) => 512,
        (4, 12, 6) => 4096,
        _ => return Err(malformed()),
    };
    let sectors = bytes
        .get(size..)
        .filter(|data| data.len().is_multiple_of(size))
        .ok_or_else(malformed)?;
    let mut file = CompoundFile {
        sectors,
        size,
        fat: Vec::new(),
    };
    let sectors_len = sectors.len() / size;
    for offset in [40, 44, 64, 72] {
        if dword(bytes, offset)? as usize > sectors_len {
            return Err(malformed());
        }
    }
    let mut difat: Vec<_> = words(&bytes[76..512]).filter(|&id| id != FREE).collect();
    let mut next = dword(bytes, 68)?;
    let mut seen = BTreeSet::new();
    while next != END {
        if !seen.insert(next) {
            return Err(malformed());
        }
        let sector = file.sector(next)?;
        difat.extend(words(&sector[..size - 4]).filter(|&id| id != FREE));
        next = dword(sector, size - 4)?;
    }
    if difat.len() != dword(bytes, 44)? as usize || seen.len() != dword(bytes, 72)? as usize {
        return Err(malformed());
    }
    let mut fat_seen = BTreeSet::new();
    for id in difat {
        if !fat_seen.insert(id) {
            return Err(malformed());
        }
        let mut words: Vec<_> = words(file.sector(id)?).collect();
        file.fat.append(&mut words);
    }
    let directory = file.chain(dword(bytes, 48)?)?;
    let mut entries = directory.as_chunks::<128>().0.iter();
    let root = entries
        .next()
        .filter(|entry| entry[66] == 5)
        .ok_or_else(malformed)?;
    let mut streams = 0_u64;
    let mut workbook = None;
    for entry in entries {
        if entry[66] != 0
            && entry[..64].starts_with(b"_\0V\0B\0A\0_\0P\0R\0O\0J\0E\0C\0T\0_\0C\0U\0R\0\0\0")
        {
            return Err(IngestError::invalid("embedded VBA project in XLS"));
        }
        match entry[66] {
            0 | 1 => continue,
            2 => {}
            _ => return Err(malformed()),
        }
        streams += 1;
        bound(streams, limits.max_ole_streams, "max_ole_streams")?;
        let name_bytes = word(entry, 64)? as usize;
        if !(2..=64).contains(&name_bytes) || !name_bytes.is_multiple_of(2) {
            return Err(malformed());
        }
        let name = encoding_rs::UTF_16LE.decode(&entry[..name_bytes - 2]).0;
        if matches!(name.as_ref(), "Workbook" | "Book") && workbook.replace(entry).is_some() {
            return Err(malformed());
        }
    }
    let entry = workbook.ok_or_else(malformed)?;
    let length = stream_length(entry, size, bytes.len())?;
    let start = dword(entry, 116)?;
    let mini_count = dword(bytes, 64)?;
    let mini = if mini_count > 0 {
        let mut mini_stream = file.chain(dword(root, 116)?)?;
        trim_stream(&mut mini_stream, stream_length(root, size, bytes.len())?)?;
        let mini_fat = file.chain(dword(bytes, 60)?)?;
        if mini_fat.len() != mini_count as usize * size {
            return Err(malformed());
        }
        Some((mini_stream, words(&mini_fat).collect::<Vec<_>>()))
    } else {
        None
    };
    let mut stream = if length < 4096 {
        let (sectors, fat) = mini.as_ref().ok_or_else(malformed)?;
        read_chain(start, fat, sectors, 64)?
    } else {
        file.chain(start)?
    };
    trim_stream(&mut stream, length)?;
    preflight_biff(&stream, limits)
}

fn stream_length(entry: &[u8], sector_size: usize, file_length: usize) -> Result<usize> {
    let length = if sector_size == 512 {
        u64::from(dword(entry, 120)?)
    } else {
        u64::from_le_bytes(le(entry, 120)?)
    };
    usize::try_from(length)
        .ok()
        .filter(|&len| len <= file_length)
        .ok_or_else(malformed)
}

fn trim_stream(stream: &mut Vec<u8>, length: usize) -> Result<()> {
    if length > stream.len() {
        return Err(malformed());
    }
    stream.truncate(length);
    Ok(())
}

fn biff_records(mut data: &[u8], mut visit: impl FnMut(u32, &[u8]) -> Result<()>) -> Result<()> {
    loop {
        let kind = word(data, 0)?;
        let end = word(data, 2)? as usize + 4;
        visit(kind, data.get(4..end).ok_or_else(malformed)?)?;
        if kind == 0x0a {
            return Ok(());
        }
        data = data.get(end..).ok_or_else(malformed)?;
    }
}

fn preflight_biff(stream: &[u8], limits: &IngestLimits) -> Result<()> {
    let mut offsets = BTreeSet::new();
    let mut shared_strings = 0_u64;
    let mut shared_bytes = 0_u64;
    let mut in_sst = false;
    biff_records(stream, |kind, data| {
        match kind {
            0x85 => {
                if !offsets.insert(dword(data, 0)? as usize) {
                    return Err(malformed());
                }
                bound(offsets.len() as u64, limits.max_sheets, "max_sheets")?;
            }
            0xfc => {
                shared_strings = u64::from(dword(data, 4)?);
                bound(
                    shared_strings,
                    limits.max_cells_per_workbook,
                    "BIFF shared string count",
                )?;
                shared_bytes = data.len() as u64;
            }
            0x3c if in_sst => shared_bytes += data.len() as u64,
            _ => {}
        }
        in_sst = kind == 0xfc || kind == 0x3c && in_sst;
        bound(
            shared_bytes,
            limits.max_shared_strings_bytes,
            "max_shared_strings_bytes",
        )
    })?;
    let mut budget = WorkbookCells::default();
    for offset in offsets {
        let mut scan = BinarySheet::default();
        biff_records(stream.get(offset..).ok_or_else(malformed)?, |kind, data| {
            match kind {
                0x200 => {
                    let (row, end, col_offset) = if data.len() == 10 {
                        (word(data, 0)?, word(data, 2)?, 4)
                    } else {
                        (dword(data, 0)?, dword(data, 4)?, 8)
                    };
                    let col = word(data, col_offset)?;
                    let col_end = word(data, col_offset + 2)?;
                    let end = if end == 0 || col_end == 0 {
                        (row, col)
                    } else {
                        (end - 1, col_end - 1)
                    };
                    dimension((row, col), end, limits)?;
                }
                0x208 => {
                    scan.rows += 1;
                    bound(scan.rows, limits.max_rows_per_sheet, "max_rows_per_sheet")?;
                    coordinate((word(data, 0)?, 0), limits)?;
                }
                0x201..=0x205 | 0x27e | 0xfd | 0x06 => {
                    scan.cell(word(data, 0)?, word(data, 2)?, limits)?;
                    if kind == 0xfd && u64::from(dword(data, 6)?) >= shared_strings {
                        return Err(malformed());
                    }
                }
                0xbd | 0xbe => {
                    if data.len() < 6 {
                        return Err(malformed());
                    }
                    let first = word(data, 2)?;
                    let last = word(data, data.len() - 2)?;
                    if last < first
                        || data.len()
                            != 6 + (last - first + 1) as usize * if kind == 0xbd { 6 } else { 2 }
                    {
                        return Err(malformed());
                    }
                    for col in first..=last {
                        scan.cell(word(data, 0)?, col, limits)?;
                    }
                }
                0xe5 => {
                    let count = word(data, 0)? as usize;
                    if data.len() < 2 + 8 * count {
                        return Err(malformed());
                    }
                    for range in data[2..2 + 8 * count].as_chunks::<8>().0 {
                        dimension(
                            (word(range, 0)?, word(range, 4)?),
                            (word(range, 2)?, word(range, 6)?),
                            limits,
                        )?;
                    }
                }
                _ => {}
            }
            Ok(())
        })?;
        budget.add(scan.cells.len() as u64, scan.bounds.area(), limits)?;
    }
    Ok(())
}
