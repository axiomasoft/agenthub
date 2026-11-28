use std::{
    io::{Cursor, Write},
    sync::Arc,
};

use agenthub_ingest::{EstimateSourceIndex, MethodologyConfig, SmetaValidator};
use rust_decimal::Decimal;
use serde_json::{Value, json};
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
        ("xl/workbook.xml", br#"<workbook xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="Estimate" sheetId="1" r:id="rId1"/></sheets></workbook>"#),
        ("xl/_rels/workbook.xml.rels", br#"<Relationships><Relationship Id="rId1" Target="worksheets/estimate.xml"/></Relationships>"#),
        ("xl/worksheets/estimate.xml", sheet.as_bytes()),
    ];
    files.extend_from_slice(parts);
    archive(&files, CompressionMethod::Stored)
}

pub const WORKSHEET: &str = r#"<worksheet><dimension ref="A1:L8"/><sheetData>
<row r="1"><c r="A1" t="inlineStr"><is><t>№ п/п</t></is></c><c r="B1" t="inlineStr"><is><t>Код</t></is></c><c r="C1" t="inlineStr"><is><t>Наименование</t></is></c><c r="D1" t="inlineStr"><is><t>Ед. изм.</t></is></c><c r="E1" t="inlineStr"><is><t>Операция</t></is></c><c r="F1" t="inlineStr"><is><t>Расчёт</t></is></c><c r="H1" t="inlineStr"><is><t>Итого</t></is></c><c r="I1" t="inlineStr"><is><t>Коэффициент</t></is></c><c r="J1" t="inlineStr"><is><t>Индекс</t></is></c><c r="K1" t="inlineStr"><is><t>Материалы</t></is></c><c r="L1" t="inlineStr"><is><t>Примечание</t></is></c></row>
<row r="2"><c r="F2" t="inlineStr"><is><t>Количество</t></is></c><c r="G2" t="inlineStr"><is><t>Цена за единицу</t></is></c><c r="H2" t="inlineStr"><is><t>Текущая стоимость</t></is></c></row>
<row r="3"><c r="A3" t="inlineStr"><is><t>Раздел 1. Земляные работы</t></is></c></row>
<row r="4"><c r="A4"><v>1</v></c><c r="F4"><v>10</v></c><c r="G4"><v>1200.00</v></c><c r="H4"><f>F2*G2</f><v>12000.00</v></c></row>
<row r="5"><c r="A5"><v>2</v></c><c r="F5"><v>1</v></c><c r="G5"><v>123456789012345.123456</v></c><c r="H5"><v>123456789012346.12</v></c></row>
<row r="6"><c r="H6"><f>F6*G6</f></c></row>
<row r="7"><c r="A7" t="inlineStr"><is><t>Итого по разделу 1</t></is></c><c r="H7"><v>123456789024346.12</v></c></row>
<row r="8"><c r="A8" t="inlineStr"><is><t>Всего по смете</t></is></c><c r="H8"><v>148148146829215.34</v></c></row>
</sheetData><mergeCells count="2"><mergeCell ref="A1:A2"/><mergeCell ref="F1:G1"/></mergeCells></worksheet>"#;

pub const GGE: &str = r#"<?xml version="1.0"?>
<Construction><Object><LocalEstimate GrandTotal="14400.00">
  <Section Number="1" LimitedChargesTotal="0.00">
    <SectionTotal>12000.00</SectionTotal>
    <Position Number="1" Quantity="10" UnitPrice="1200.00" Coefficient="1" Index="1" Total="12000.00"/>
  </Section>
</LocalEstimate></Object></Construction>"#;

pub const SECTION_REF: &str = "/Construction[1]/Object[1]/LocalEstimate[1]/Section[1]";
pub const LINE_REF: &str = "/Construction[1]/Object[1]/LocalEstimate[1]/Section[1]/Position[1]";

pub fn methodology() -> MethodologyConfig {
    MethodologyConfig {
        version: "421pr-2024".into(),
        rounding_scale: 2,
        line_tolerance: Decimal::new(1, 2),
        section_tolerance: Decimal::new(1, 2),
        vat_rate: Decimal::new(20, 2),
    }
}

pub fn output() -> Value {
    json!({
        "methodology_version": "421pr-2024",
        "sections": [{
            "section_id":"1", "title":"Earthworks", "source_ref":SECTION_REF,
            "limited_charges_total":"0.00", "document_reported_section_total":"12000.00",
            "recalculated_section_total":"12000.00", "source_discrepancy":false,
            "lines":[{
                "position_no":"1", "code":"01", "name":"Excavation", "unit":"m³", "source_ref":LINE_REF,
                "qty":"10", "unit_price":"1200.00", "combined_coeff":"1", "price_index":"1",
                "document_reported_total":"12000.00", "recalculated_total":"12000.00",
                "source_discrepancy":false, "discrepancy_delta":"0.00"
            }]
        }],
        "summary":{
            "recalculated_subtotal":"12000.00", "recalculated_vat":"2400.00",
            "recalculated_grand_total":"14400.00", "document_reported_grand_total":"14400.00",
            "source_discrepancy":false
        },
        "findings":[]
    })
}

pub fn validator(source: EstimateSourceIndex) -> TestResult<Arc<SmetaValidator>> {
    Ok(Arc::new(SmetaValidator::new(source, methodology())?))
}
