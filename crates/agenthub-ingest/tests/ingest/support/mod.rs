use std::io::{Cursor, Write};

use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

pub type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub fn archive(files: &[(&str, &[u8])], compression: CompressionMethod) -> TestResult<Vec<u8>> {
    let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
    for (name, data) in files {
        zip.start_file(
            *name,
            SimpleFileOptions::default().compression_method(compression),
        )?;
        zip.write_all(data)?;
    }
    Ok(zip.finish()?.into_inner())
}

pub fn xlsx(sheet: &str) -> TestResult<Vec<u8>> {
    xlsx_with_parts(sheet, &[])
}

pub fn xlsx_with_parts(sheet: &str, parts: &[(&str, &[u8])]) -> TestResult<Vec<u8>> {
    let mut files: Vec<(&str, &[u8])> = vec![
        (
            "xl/workbook.xml",
            br#"<workbook xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="Sheet1" sheetId="1" r:id="rId1"/></sheets></workbook>"#,
        ),
        (
            "xl/_rels/workbook.xml.rels",
            br#"<Relationships><Relationship Id="rId1" Target="worksheets/sheet1.xml"/></Relationships>"#,
        ),
        ("xl/worksheets/sheet1.xml", sheet.as_bytes()),
    ];
    files.extend_from_slice(parts);
    archive(&files, CompressionMethod::Stored)
}

pub const WORKSHEET: &str = r#"<worksheet><dimension ref="A1:D4"/><sheetData>
<row r="1"><c r="A1" t="inlineStr"><is><t>Item</t></is></c><c r="B1" t="inlineStr"><is><t>Qty</t></is></c><c r="C1" t="inlineStr"><is><t>Price</t></is></c><c r="D1" t="inlineStr"><is><t>Total</t></is></c></row>
<row r="2"><c r="A2"><v>1</v></c><c r="B2"><v>10</v></c><c r="C2"><v>1200.00</v></c><c r="D2"><f>B2*C2</f><v>12000.00</v></c></row>
</sheetData></worksheet>"#;
