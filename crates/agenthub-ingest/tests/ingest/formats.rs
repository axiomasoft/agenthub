use std::io::Cursor;

use agenthub_ingest::{
    DetectedFormat, IngestError, IngestLimits,
    gge_xml::normalize_gge,
    limits::parse_json_schema,
    magic::{detect_format, verify_zip_bounds},
    xlsx_normalizer::normalize_workbook,
};
use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

use super::support::{
    GGE, LINE_REF, SECTION_REF, TestResult, WORKSHEET, archive, xlsx, xlsx_with_parts,
};

#[test]
fn magic_uses_contents() -> TestResult {
    let limits = IngestLimits::default();
    let valid_xls = ole_with_stream("Workbook", b"")?;
    for (bytes, expected) in [
        (b"%PDF-1.4".as_slice(), DetectedFormat::Pdf),
        (valid_xls.as_slice(), DetectedFormat::Xls),
        (
            b"\xef\xbb\xbf \n<Object/>".as_slice(),
            DetectedFormat::XmlGge,
        ),
        (
            b"\xc8\xec\xff;\xd7\xe5\xeb\xee\xe2\xe5\xea",
            DetectedFormat::Csv,
        ),
        (b"hello world", DetectedFormat::Txt),
    ] {
        assert_eq!(detect_format(bytes, &limits)?, expected);
    }
    assert!(detect_format(b"\x00\x01\x02", &limits).is_err());
    assert!(detect_format(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1", &limits).is_err());
    let binary = archive(
        &[("xl/workbook.bin", b"records")],
        CompressionMethod::Stored,
    )?;
    assert_eq!(detect_format(&binary, &limits)?, DetectedFormat::Xlsb);
    let other = archive(&[("README.txt", b"hi")], CompressionMethod::Stored)?;
    assert!(detect_format(&other, &limits).is_err());
    Ok(())
}

fn ole_with_stream(stream_name: &str, _extra: &[u8]) -> TestResult<Vec<u8>> {
    let end = 0xffff_fffe_u32;
    let mut header = vec![0_u8; 512];
    header[..8].copy_from_slice(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1");
    header[24..34].copy_from_slice(&[0x3e, 0, 3, 0, 0xfe, 0xff, 9, 0, 6, 0]);
    header[44..48].copy_from_slice(&1_u32.to_le_bytes());
    header[48..52].copy_from_slice(&1_u32.to_le_bytes());
    header[56..60].copy_from_slice(&4096_u32.to_le_bytes());
    header[60..64].copy_from_slice(&end.to_le_bytes());
    header[68..72].copy_from_slice(&end.to_le_bytes());
    header[80..].fill(0xff);

    let mut fat = vec![0xff; 512];
    fat[..4].copy_from_slice(&0xffff_fffd_u32.to_le_bytes());
    fat[4..8].copy_from_slice(&end.to_le_bytes());

    let mut directory = vec![0_u8; 512];
    ole_entry(&mut directory[..128], "Root Entry", 5, end, 0)?;
    directory[76..80].copy_from_slice(&1_u32.to_le_bytes());
    ole_entry(&mut directory[128..256], stream_name, 2, end, 0)?;

    header.extend(fat);
    header.extend(directory);
    Ok(header)
}

fn ole_with_tree(entries: &[(&str, u8, u32, u32, u32)]) -> TestResult<Vec<u8>> {
    let end = 0xffff_fffe_u32;
    let mut header = vec![0_u8; 512];
    header[..8].copy_from_slice(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1");
    header[24..34].copy_from_slice(&[0x3e, 0, 3, 0, 0xfe, 0xff, 9, 0, 6, 0]);
    header[44..48].copy_from_slice(&1_u32.to_le_bytes());
    header[48..52].copy_from_slice(&1_u32.to_le_bytes());
    header[56..60].copy_from_slice(&4096_u32.to_le_bytes());
    header[60..64].copy_from_slice(&end.to_le_bytes());
    header[68..72].copy_from_slice(&end.to_le_bytes());
    header[80..].fill(0xff);

    let dir_sectors = entries.len().div_ceil(4).max(1);
    let mut fat = vec![0xff; 512];
    fat[..4].copy_from_slice(&0xffff_fffd_u32.to_le_bytes());
    for i in 0..dir_sectors {
        let sector = (i + 1) as u32;
        let next = if i + 1 < dir_sectors { sector + 1 } else { end };
        let off = sector as usize * 4;
        fat[off..off + 4].copy_from_slice(&next.to_le_bytes());
    }

    let mut directory = vec![0_u8; dir_sectors * 512];
    for (idx, &(name, kind, left, right, child)) in entries.iter().enumerate() {
        let slot = &mut directory[idx * 128..(idx + 1) * 128];
        ole_entry(slot, name, kind, end, 0)?;
        slot[68..72].copy_from_slice(&left.to_le_bytes());
        slot[72..76].copy_from_slice(&right.to_le_bytes());
        slot[76..80].copy_from_slice(&child.to_le_bytes());
    }

    header.extend(fat);
    header.extend(directory);
    Ok(header)
}

#[test]
fn ole2_stream_detection_distinguishes_xls_from_doc_and_corrupt() -> TestResult {
    let limits = IngestLimits::default();
    let free = 0xffff_ffff_u32;
    for name in ["Workbook", "Book", "wOrKbOoK", "bOoK"] {
        let bytes = ole_with_stream(name, b"")?;
        assert_eq!(
            detect_format(&bytes, &limits)?,
            DetectedFormat::Xls,
            "{name}"
        );
    }
    for unsupported in ["WordDocument", "PowerPoint Document", "SummaryInformation"] {
        let bytes = ole_with_stream(unsupported, b"")?;
        assert!(detect_format(&bytes, &limits).is_err(), "{unsupported}");
    }

    // Root storage has WordDocument while nested sub-storage has Workbook -> MUST be rejected
    let nested_workbook = ole_with_tree(&[
        ("Root Entry", 5, free, free, 1),
        ("WordDocument", 2, free, 2, free),
        ("ObjectPool", 1, free, free, 3),
        ("Workbook", 2, free, free, free),
    ])?;
    assert!(detect_format(&nested_workbook, &limits).is_err());

    // Even without WordDocument, Workbook only inside a nested sub-storage MUST NOT classify as Xls
    let only_nested_workbook = ole_with_tree(&[
        ("Root Entry", 5, free, free, 1),
        ("ObjectPool", 1, free, free, 2),
        ("Workbook", 2, free, free, free),
    ])?;
    assert!(detect_format(&only_nested_workbook, &limits).is_err());

    // Conflicting top-level markers (WordDocument + Workbook both in root storage) -> rejected
    let conflicting_root = ole_with_tree(&[
        ("Root Entry", 5, free, free, 1),
        ("Workbook", 2, free, 2, free),
        ("WordDocument", 2, free, free, free),
    ])?;
    assert!(detect_format(&conflicting_root, &limits).is_err());

    // Cyclic sibling tree in root directory must fail cleanly without looping
    let cyclic_tree = ole_with_tree(&[
        ("Root Entry", 5, free, free, 1),
        ("Workbook", 2, 2, free, free),
        ("SummaryInformation", 2, 1, free, free),
    ])?;
    assert!(detect_format(&cyclic_tree, &limits).is_err());

    // Truncated header / missing sectors
    assert!(detect_format(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1", &limits).is_err());
    let short_header = vec![0_u8; 512];
    let mut truncated = short_header;
    truncated[..8].copy_from_slice(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1");
    assert!(detect_format(&truncated, &limits).is_err());

    // Cyclic directory chain must return error without infinite loop or panic
    let mut cyclic = ole_with_stream("Workbook", b"")?;
    cyclic[512 + 4..512 + 8].copy_from_slice(&1_u32.to_le_bytes());
    assert!(detect_format(&cyclic, &limits).is_err());

    // Out-of-bounds first_dir_sector must return error cleanly
    let mut oob = ole_with_stream("Workbook", b"")?;
    oob[48..52].copy_from_slice(&99_u32.to_le_bytes());
    assert!(detect_format(&oob, &limits).is_err());
    Ok(())
}

#[test]
fn xlsx_allows_500_compression_ratio_and_ignores_xl_embeddings() -> TestResult {
    let limits = IngestLimits::default();

    // Craft payload whose deflate ratio is ~250:1 (between 100 and 500):
    // repeating 4-byte period compresses slightly less densely than single-byte fill,
    // or embed pseudo-random prefix + repeated tail so ratio sits cleanly in 180..400.
    let mut ratio_250 = Vec::with_capacity(64 << 10);
    for i in 0..190_u16 {
        ratio_250.extend_from_slice(&i.to_le_bytes());
    }
    ratio_250.resize(64 << 10, b'x');
    let xlsx_250 = archive(
        &[
            ("xl/workbook.xml", b"<workbook/>"),
            ("xl/worksheets/sheet1.xml", &ratio_250),
        ],
        CompressionMethod::Deflated,
    )?;
    assert_eq!(verify_zip_bounds(&xlsx_250, &limits)?, DetectedFormat::Xlsx);

    // Same ~250:1 payload inside .xlsb must still be rejected by default ratio 100
    let xlsb_250 = archive(
        &[
            ("xl/workbook.bin", b"records"),
            ("xl/worksheets/sheet1.bin", &ratio_250),
        ],
        CompressionMethod::Deflated,
    )?;
    assert!(matches!(
        verify_zip_bounds(&xlsb_250, &limits),
        Err(IngestError::Limit(_))
    ));

    // >600:1 inside .xlsx must be rejected
    let ratio_600 = vec![b'a'; 64 << 10];
    let xlsx_600 = archive(
        &[
            ("xl/workbook.xml", b"<workbook/>"),
            ("xl/worksheets/sheet1.xml", &ratio_600),
        ],
        CompressionMethod::Deflated,
    )?;
    assert!(matches!(
        verify_zip_bounds(&xlsx_600, &limits),
        Err(IngestError::Limit(_))
    ));

    // xl/embeddings/ entries with OLE or ZIP magic bytes are ignored safely
    let mut ole_payload = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1".to_vec();
    ole_payload.extend_from_slice(b"embedded-ole-object");
    let with_embeddings = archive(
        &[
            ("xl/workbook.xml", b"<workbook/>"),
            ("xl/embeddings/oleObject1.bin", &ole_payload),
            ("XL/Embeddings/nested.xlsx", b"PK\x03\x04fake-zip"),
        ],
        CompressionMethod::Stored,
    )?;
    assert_eq!(
        verify_zip_bounds(&with_embeddings, &limits)?,
        DetectedFormat::Xlsx
    );

    // Real nested archives outside xl/embeddings/ are still rejected
    let outside_embeddings = archive(
        &[
            ("xl/workbook.xml", b"<workbook/>"),
            ("xl/media/oleObject1.bin", &ole_payload),
        ],
        CompressionMethod::Stored,
    )?;
    assert!(verify_zip_bounds(&outside_embeddings, &limits).is_err());

    // A regular file named literally "xl/embeddings" (without trailing slash) MUST NOT be skipped
    let regular_file_named_embeddings = archive(
        &[
            ("xl/workbook.xml", b"<workbook/>"),
            ("xl/embeddings", &ole_payload),
        ],
        CompressionMethod::Stored,
    )?;
    assert!(verify_zip_bounds(&regular_file_named_embeddings, &limits).is_err());

    // Explicit directory entry "xl/embeddings/" is allowed
    let mut dir_writer = ZipWriter::new(Cursor::new(Vec::new()));
    dir_writer.add_directory("xl/embeddings/", SimpleFileOptions::default())?;
    dir_writer.start_file("xl/workbook.xml", SimpleFileOptions::default())?;
    std::io::Write::write_all(&mut dir_writer, b"<workbook/>")?;
    dir_writer.start_file("xl/embeddings/oleObject1.bin", SimpleFileOptions::default())?;
    std::io::Write::write_all(&mut dir_writer, &ole_payload)?;
    assert_eq!(
        verify_zip_bounds(&dir_writer.finish()?.into_inner(), &limits)?,
        DetectedFormat::Xlsx
    );

    // Custom max_xlsx_compression_ratio=50 applies directly to .xlsx while .xlsb keeps max_zip_compression_ratio=100
    let mut ratio_75 = Vec::with_capacity(64 << 10);
    let mut rng = 0x1234_5678_u32;
    for _ in 0..850 {
        rng = rng.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        ratio_75.push((rng >> 24) as u8);
    }
    ratio_75.resize(64 << 10, b'x');
    let xlsx_75 = archive(
        &[
            ("xl/workbook.xml", b"<workbook/>"),
            ("xl/worksheets/sheet1.xml", &ratio_75),
        ],
        CompressionMethod::Deflated,
    )?;
    let xlsb_75 = archive(
        &[
            ("xl/workbook.bin", b"records"),
            ("xl/worksheets/sheet1.bin", &ratio_75),
        ],
        CompressionMethod::Deflated,
    )?;
    let xlsx_50_limits = IngestLimits {
        max_xlsx_compression_ratio: 50,
        ..limits.clone()
    };
    assert!(matches!(
        verify_zip_bounds(&xlsx_75, &xlsx_50_limits),
        Err(IngestError::Limit(_))
    ));
    assert_eq!(
        verify_zip_bounds(&xlsb_75, &xlsx_50_limits)?,
        DetectedFormat::Xlsb
    );
    Ok(())
}

#[test]
fn xlsx_embeddings_count_against_total_budget_and_skip_downstream_xml_scans() -> TestResult {
    // 1) Embedded XML/rels/VML inside xl/embeddings/ are never decompressed or parsed by scan_package_xml
    let embedded_bad_xml = br#"<!DOCTYPE evil><evil attr="https://evil.example"/>"#;
    let embedded_bad_rels =
        br#"<Relationships><Relationship Id="r1" Target="https://evil.example/x" TargetMode="External"/></Relationships>"#;
    let embedded_bad_vml = br#"<!DOCTYPE vml><vml>not-scanned</vml>"#;
    let valid_with_embeddings = xlsx_with_parts(
        WORKSHEET,
        &[
            ("xl/embeddings/item1.xml", embedded_bad_xml),
            ("xl/embeddings/item1.rels", embedded_bad_rels),
            ("xl/embeddings/drawing1.vml", embedded_bad_vml),
        ],
    )?;
    let artifacts = normalize_workbook(&valid_with_embeddings, &IngestLimits::default())?;
    assert_eq!(artifacts.workbook_summary.sheets.len(), 1);

    // 2) Skipped xl/embeddings/ entries count against max_zip_total_uncompressed_bytes via normalize_workbook
    let big_embedding = vec![0x41_u8; 4096];
    let over_budget_xlsx =
        xlsx_with_parts(WORKSHEET, &[("xl/embeddings/huge.bin", &big_embedding)])?;
    let tight_budget = IngestLimits {
        max_zip_total_uncompressed_bytes: 3000,
        ..IngestLimits::default()
    };
    assert!(matches!(
        normalize_workbook(&over_budget_xlsx, &tight_budget),
        Err(IngestError::Limit(_))
    ));

    // 3) Workbook relationships MUST NOT select any XML part inside xl/embeddings/
    let rel_to_embeddings = archive(
        &[
            ("xl/workbook.xml", br#"<workbook xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="Estimate" sheetId="1" r:id="rId1"/></sheets></workbook>"#),
            ("xl/_rels/workbook.xml.rels", br#"<Relationships><Relationship Id="rId1" Target="embeddings/sheet1.xml"/></Relationships>"#),
            ("xl/embeddings/sheet1.xml", WORKSHEET.as_bytes()),
        ],
        CompressionMethod::Stored,
    )?;
    assert!(normalize_workbook(&rel_to_embeddings, &IngestLimits::default()).is_err());
    Ok(())
}

#[test]
fn zip_limits_and_unsafe_entries_are_rejected() -> TestResult {
    let defaults = IngestLimits::default();
    let large = vec![b'a'; 64 << 10];
    let bomb = archive(
        &[("xl/workbook.xml", b"<workbook/>"), ("xl/padding", &large)],
        CompressionMethod::Deflated,
    )?;
    assert!(matches!(
        verify_zip_bounds(&bomb, &defaults),
        Err(IngestError::Limit(_))
    ));
    for (entry, data) in [
        ("../../AGENTS.md", b"bad".as_slice()),
        ("/absolute", b"bad"),
        ("xl\\unsafe", b"bad"),
        ("xl/hidden.bin", b"PK\x03\x04"),
        ("xl/embedded.zip", b"zip"),
        ("XL/WORKBOOK.XML", b"duplicate"),
        ("xl/workbook.bin", b"ambiguous"),
    ] {
        let bytes = archive(
            &[("xl/workbook.xml", b"<workbook/>"), (entry, data)],
            CompressionMethod::Stored,
        )?;
        assert!(verify_zip_bounds(&bytes, &defaults).is_err(), "{entry}");
    }
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    writer.add_symlink("xl/link", "workbook.xml", SimpleFileOptions::default())?;
    assert!(verify_zip_bounds(&writer.finish()?.into_inner(), &defaults).is_err());
    let workbook = xlsx(WORKSHEET)?;
    for limits in [
        IngestLimits {
            max_zip_entries: 2,
            ..defaults.clone()
        },
        IngestLimits {
            max_zip_entry_uncompressed_bytes: 16,
            ..defaults.clone()
        },
        IngestLimits {
            max_zip_total_uncompressed_bytes: 32,
            ..defaults.clone()
        },
        IngestLimits {
            max_part_bytes: 1,
            ..defaults.clone()
        },
    ] {
        assert!(matches!(
            verify_zip_bounds(&workbook, &limits),
            Err(IngestError::Limit(_))
        ));
    }
    Ok(())
}

#[test]
fn zip_entry_limit_covers_declared_and_physical_counts_before_indexing() -> TestResult {
    let workbook = xlsx(WORKSHEET)?;
    let end = workbook.len() - 22;
    assert_eq!(&workbook[end..end + 4], b"PK\x05\x06");
    let constrained = IngestLimits {
        max_zip_entries: 2,
        ..Default::default()
    };
    let mut corrupted_directory = workbook.clone();
    let start = u32::from_le_bytes(workbook[end + 16..end + 20].try_into()?) as usize;
    corrupted_directory[start] = 0;
    let mut underreported = workbook;
    underreported[end + 8..end + 12].copy_from_slice(&[1, 0, 1, 0]);
    for bytes in [&corrupted_directory, &underreported] {
        assert!(matches!(
            verify_zip_bounds(bytes, &constrained),
            Err(IngestError::Limit("max_zip_entries"))
        ));
    }
    assert!(verify_zip_bounds(&underreported, &IngestLimits::default()).is_err());
    Ok(())
}

#[test]
fn bounded_zip64_workbook_supports_both_legacy_and_zip64_counts() -> TestResult {
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    writer.start_file("xl/workbook.xml", SimpleFileOptions::default())?;
    std::io::Write::write_all(&mut writer, b"<workbook/>")?;
    writer.set_zip64_comment(Some("zip64"));
    let mut bytes = writer.finish()?.into_inner();
    let limits = IngestLimits {
        max_zip_entries: 1,
        ..Default::default()
    };
    assert_eq!(verify_zip_bounds(&bytes, &limits)?, DetectedFormat::Xlsx);
    let end = bytes.len() - 22;
    bytes[end + 8..end + 12].fill(0xff);
    assert_eq!(verify_zip_bounds(&bytes, &limits)?, DetectedFormat::Xlsx);
    let record = end - 20 - 56 - "zip64".len();
    bytes[record + 24..record + 32].copy_from_slice(&2_u64.to_le_bytes());
    bytes[record + 32..record + 40].copy_from_slice(&2_u64.to_le_bytes());
    assert!(matches!(
        verify_zip_bounds(&bytes, &limits),
        Err(IngestError::Limit("max_zip_entries"))
    ));
    Ok(())
}

#[test]
fn xlsx_preserves_source_numbers_headers_and_formula_caches() -> TestResult {
    let artifacts = normalize_workbook(&xlsx(WORKSHEET)?, &IngestLimits::default())?;
    assert!(!artifacts.workbook_summary.binary_float_source);
    let headers = &artifacts.workbook_summary.sheets[0].headers;
    assert_eq!(headers.len(), 12);
    assert_eq!(&headers[0], "№ п/п");
    assert_eq!(&headers[5], "Расчёт / Количество");
    assert_eq!(&headers[6], "Расчёт / Цена за единицу");

    let audit = &artifacts.formula_audit;
    assert_eq!(audit.len(), 3);
    assert_eq!(audit[0].source_ref, "Estimate!H4");
    assert_eq!(audit[0].formula.as_deref(), Some("=F2*G2"));
    assert_eq!(audit[0].cached_value.as_deref(), Some("12000.00"));
    assert!(audit[0].cached_value_may_be_stale);
    assert_eq!(audit[1].source_ref, "Estimate!H5");
    assert_eq!(audit[1].issue, Some("hardcoded_override_in_formula_column"));
    assert_eq!(audit[2].issue, Some("missing_cached_value"));

    let index = serde_json::to_value(&artifacts.source_index)?;
    assert_eq!(
        index["expected_sections"]["Estimate!A3"]["document_reported_section_total"],
        "123456789024346.12"
    );
    assert_eq!(
        index["expected_lines"]["Estimate!H5"]["unit_price"],
        "123456789012345.123456"
    );
    assert_eq!(
        index["expected_lines"]["Estimate!H5"]["document_reported_total"],
        "123456789012346.12"
    );
    assert_eq!(index["expected_document_grand_total"], "148148146829215.34");
    let row = artifacts
        .sections
        .iter()
        .find(|section| section.section_id == "1")
        .ok_or("missing section")?;
    assert_eq!(row.rows[2][2].value, "123456789012345.123456");
    Ok(())
}

#[test]
fn xlsx_indexes_text_positions_after_a_long_preamble() -> TestResult {
    use std::fmt::Write as _;
    let mut sheet = String::from("<worksheet><sheetData>");
    for row in 1..=65 {
        write!(
            sheet,
            r#"<row r="{row}"><c t="inlineStr"><is><t>Project notes</t></is></c></row>"#
        )?;
    }
    sheet.push_str(r#"<row r="66"><c t="inlineStr"><is><t>Position</t></is></c><c t="inlineStr"><is><t>Qty</t></is></c><c t="inlineStr"><is><t>Unit price</t></is></c><c t="inlineStr"><is><t>Total</t></is></c></row>
        <row r="67"><c t="inlineStr"><is><t>Section 1</t></is></c></row>
        <row r="68"><c t="inlineStr"><is><t>2-а</t></is></c><c><v>3</v></c><c><v>4.00</v></c><c><v>12.00</v></c></row>
        <row r="69"><c t="inlineStr"><is><t>Section total</t></is></c><c r="D69"><v>12.00</v></c></row>
        <row r="70"><c t="inlineStr"><is><t>Grand total</t></is></c><c r="D70"><v>14.40</v></c></row></sheetData></worksheet>"#);
    let workbook = normalize_workbook(&xlsx(&sheet)?, &IngestLimits::default())?;
    assert_eq!(
        workbook.workbook_summary.sheets[0].headers,
        ["Position", "Qty", "Unit price", "Total"]
    );
    let source = workbook.source_index;
    assert_eq!(source.expected_lines["Estimate!D68"].position_no, "2-а");
    assert_eq!(
        source.expected_sections["Estimate!A67"]
            .document_reported_section_total
            .to_string(),
        "12.00"
    );
    assert_eq!(
        source
            .expected_document_grand_total
            .map(|total| total.to_string())
            .as_deref(),
        Some("14.40")
    );
    Ok(())
}

#[test]
fn xlsx_source_index_uses_exact_text_numbers_and_defaults_only_absent_factors() -> TestResult {
    let document = WORKSHEET.replace(
        "</f><v>12000.00</v></c>",
        r#"</f><v>12000.00</v></c><c r="I4" t="inlineStr"><is><t>1.25</t></is></c><c r="J4" t="s"><v>0</v></c>"#,
    ).replace(
        r#"<row r="6"><c r="H6"><f>F6*G6</f></c></row>"#,
        r#"<row r="6"><c r="A6" t="inlineStr"><is><t>Лимитированные затраты</t></is></c><c r="H6" t="inlineStr"><is><t>0.0000000000000000000000000001</t></is></c></row>"#,
    );
    let parts = [(
        "xl/sharedStrings.xml",
        br#"<sst><si><t>2.125</t></si></sst>"#.as_slice(),
    )];
    let workbook = |doc: &str| xlsx_with_parts(doc, &parts);
    let limits = IngestLimits::default();
    let artifacts = normalize_workbook(&workbook(&document)?, &limits)?;
    let index = serde_json::to_value(artifacts.source_index)?;
    let lines = &index["expected_lines"];
    assert_eq!(lines["Estimate!H4"]["combined_coeff"], "1.25");
    assert_eq!(lines["Estimate!H4"]["price_index"], "2.125");
    assert_eq!(lines["Estimate!H5"]["combined_coeff"], "1");
    assert_eq!(lines["Estimate!H5"]["price_index"], "1");
    assert_eq!(
        index["expected_sections"]["Estimate!A3"]["limited_charges_total"],
        "0.0000000000000000000000000001"
    );
    for (input, coordinate) in [
        (document.replace("1.25", "private cell text"), "I4"),
        (
            document.replace(
                r#"<c r="J4" t="s"><v>0</v></c>"#,
                r#"<c r="J4"><f>B1</f></c>"#,
            ),
            "J4",
        ),
        (
            document.replace("0.0000000000000000000000000001", "private cell text"),
            "H6",
        ),
    ] {
        assert!(matches!(
            normalize_workbook(&workbook(&input)?, &limits),
            Err(IngestError::Invalid(message))
                if message.ends_with(coordinate) && !message.contains("private cell text")
        ));
    }
    Ok(())
}

#[test]
fn xlsx_preflight_counts_actual_coordinates_and_shared_formulas() -> TestResult {
    let limits = IngestLimits::default();
    for coord in ["A50001", "IW1"] {
        let document = format!(
            r#"<worksheet><dimension ref="A1"/><sheetData><row><c r="{coord}"><v>1</v></c></row></sheetData></worksheet>"#
        );
        assert!(matches!(
            normalize_workbook(&xlsx(&document)?, &limits),
            Err(IngestError::Limit(_))
        ));
    }
    let shared = r#"<worksheet><sheetData><row r="1"><c r="H1"><f t="shared" si="0" ref="H1:H2">F1*G1</f><v>1.0</v></c></row><row r="2"><c r="H2"><f t="shared" si="0"/><v>2.0</v></c></row></sheetData></worksheet>"#;
    let artifacts = normalize_workbook(&xlsx(shared)?, &limits)?;
    assert_eq!(
        artifacts.formula_audit[1].formula.as_deref(),
        Some("=F2*G2")
    );
    let smaller = IngestLimits {
        max_cells_per_workbook: 1,
        ..limits.clone()
    };
    let declared = r#"<worksheet><dimension ref="A1:B1"/><sheetData><row><c r="A1"><v>1</v></c></row></sheetData></worksheet>"#;
    assert!(matches!(
        normalize_workbook(&xlsx(declared)?, &smaller),
        Err(IngestError::Limit("max_cells_per_workbook"))
    ));
    assert!(matches!(
        normalize_workbook(&xlsx(shared)?, &smaller),
        Err(IngestError::Limit(_))
    ));
    let sst = archive(
        &[
            ("xl/workbook.xml", b"<workbook/>"),
            ("xl/_rels/workbook.xml.rels", b"<Relationships/>"),
            ("xl/sharedStrings.xml", b"<sst><si><t>shared</t></si></sst>"),
        ],
        CompressionMethod::Stored,
    )?;
    assert!(matches!(
        normalize_workbook(
            &sst,
            &IngestLimits {
                max_shared_strings_bytes: 1,
                ..limits
            }
        ),
        Err(IngestError::Limit("max_shared_strings_bytes"))
    ));
    Ok(())
}

#[test]
fn xlsx_audit_distinguishes_empty_cache_and_numeric_text_override() -> TestResult {
    let document = WORKSHEET
        .replace("<f>F6*G6</f>", "<f>F6*G6</f><v/>")
        .replace(
            r#"<c r="H5"><v>123456789012346.12</v>"#,
            r#"<c r="H5" t="inlineStr"><is><t>123456789012346.12</t></is>"#,
        );
    let audit = normalize_workbook(&xlsx(&document)?, &Default::default())?.formula_audit;
    assert!(
        audit
            .iter()
            .any(|e| e.cell == "H5" && e.issue == Some("hardcoded_override_in_formula_column"))
    );
    let missing = audit
        .iter()
        .find(|e| e.cell == "H6")
        .ok_or("missing formula")?;
    assert_eq!(missing.issue, Some("missing_cached_value"));
    assert_eq!(missing.cached_value, None);
    assert!(!missing.cached_value_may_be_stale);
    Ok(())
}

#[test]
fn xlsx_shared_formula_rectangle_keeps_all_explicit_members_and_references() -> TestResult {
    let document = r#"<worksheet><sheetData>
<row r="1">
  <c r="H1"><f t="shared" si="4" ref="H1:J2">SUM(F1:G1,$F1,F$1,$F$1,'A1 sheet'!A1,ABC1!F1,LOG10(A1),Table1[A1],A:B,$1:2)&amp;"F1 G1"</f><v>1.00</v></c>
  <c r="I1"><f t="shared" si="4"/><v>2.00</v></c>
  <c r="J1"><f t="shared" si="4"/><v>3.00</v></c>
</row>
<row r="2">
  <c r="H2"><f t="shared" si="4"/><v>4.00</v></c>
  <c r="I2"><f t="shared" si="4"/><v>5.00</v></c>
  <c r="J2"><v>6.00</v></c>
</row></sheetData></worksheet>"#;
    let limits = IngestLimits::default();
    let audit = normalize_workbook(&xlsx(document)?, &limits)?.formula_audit;
    assert_eq!(audit.len(), 6);
    let entry = audit
        .iter()
        .find(|item| item.cell == "I2")
        .ok_or("missing I2")?;
    assert_eq!(
        entry.formula.as_deref(),
        Some(
            r#"=SUM(G2:H2,$F2,G$1,$F$1,'A1 sheet'!B2,ABC1!G2,LOG10(B2),Table1[A1],B:C,$1:3)&"F1 G1""#
        )
    );
    assert_eq!(entry.cached_value.as_deref(), Some("5.00"));
    assert_eq!(entry.issue, None);
    let hardcoded = audit
        .iter()
        .find(|item| item.cell == "J2")
        .ok_or("missing J2")?;
    assert_eq!(
        hardcoded.issue,
        Some("hardcoded_override_in_formula_column")
    );
    assert!(matches!(
        normalize_workbook(&xlsx(&document.replace(r#"si="4"/><v>5.00"#, r#"si="5"/><v>5.00"#))?, &limits),
        Err(IngestError::Invalid(message)) if message.contains("no valid anchor")
    ));
    Ok(())
}

fn record(out: &mut Vec<u8>, kind: u16, data: &[u8]) -> TestResult {
    if kind > 127 {
        out.extend([(kind as u8 & 127) | 128, (kind >> 7) as u8]);
    } else {
        out.push(kind as u8);
    }
    out.push(u8::try_from(data.len())?);
    out.extend_from_slice(data);
    Ok(())
}

fn wide(out: &mut Vec<u8>, value: &str) -> TestResult {
    out.extend(u32::try_from(value.encode_utf16().count())?.to_le_bytes());
    for ch in value.encode_utf16() {
        out.extend(ch.to_le_bytes());
    }
    Ok(())
}

fn xlsb(row: u32, col: u32, entries: &[(&str, &[u8])]) -> TestResult<Vec<u8>> {
    xlsb_with_merge(row, col, entries, None)
}

fn xlsb_with_merge(
    row: u32,
    col: u32,
    entries: &[(&str, &[u8])],
    merge: Option<[u32; 4]>,
) -> TestResult<Vec<u8>> {
    let mut workbook = Vec::new();
    let mut sheet_ref = vec![0; 8];
    wide(&mut sheet_ref, "rId1")?;
    wide(&mut sheet_ref, "Binary")?;
    record(&mut workbook, 0x9c, &sheet_ref)?;
    record(&mut workbook, 0x90, &[])?;
    record(&mut workbook, 0x84, &[])?;

    let mut sheet = Vec::new();
    record(&mut sheet, 0x94, &[0; 16])?;
    record(&mut sheet, 0x91, &[])?;
    record(&mut sheet, 0, &row.to_le_bytes())?;
    let mut cell = Vec::new();
    cell.extend(col.to_le_bytes());
    cell.extend([0; 4]);
    cell.extend(0.1_f64.to_le_bytes());
    record(&mut sheet, 5, &cell)?;
    record(&mut sheet, 0x92, &[])?;
    if let Some(range) = merge {
        record(&mut sheet, 0xb1, &1_u32.to_le_bytes())?;
        record(
            &mut sheet,
            0xb0,
            &range
                .into_iter()
                .flat_map(u32::to_le_bytes)
                .collect::<Vec<_>>(),
        )?;
        record(&mut sheet, 0xb2, &[])?;
    }
    let mut files: Vec<(&str, &[u8])> = vec![
        ("xl/workbook.bin", &workbook),
        ("xl/_rels/workbook.bin.rels", br#"<Relationships><Relationship Id="rId1" Target="worksheets/sheet1.bin"/></Relationships>"#),
        ("xl/worksheets/sheet1.bin", &sheet),
    ];
    files.extend_from_slice(entries);
    archive(&files, CompressionMethod::Stored)
}

#[test]
fn xlsb_records_are_bounded_before_calamine() -> TestResult {
    let limits = IngestLimits::default();
    let bytes = xlsb(0, 0, &[])?;
    assert_eq!(detect_format(&bytes, &limits)?, DetectedFormat::Xlsb);
    let output = normalize_workbook(&bytes, &limits)?;
    assert!(output.workbook_summary.binary_float_source);
    assert_eq!(output.sections[0].rows[0][0].value, "0.100000");
    let merged = normalize_workbook(&xlsb_with_merge(0, 0, &[], Some([0, 0, 0, 1]))?, &limits)?;
    assert_eq!(
        merged.workbook_summary.sheets[0].headers,
        ["0.100000", "0.100000"]
    );
    assert!(matches!(
        normalize_workbook(&xlsb_with_merge(0, 0, &[], Some([0, 0, 0, 256]))?, &limits),
        Err(IngestError::Limit("max_cols_per_sheet"))
    ));
    for (row, col) in [(50_000, 0), (0, 256)] {
        assert!(matches!(
            normalize_workbook(&xlsb(row, col, &[])?, &limits),
            Err(IngestError::Limit(_))
        ));
    }
    let invalid_record = xlsb(0, 0, &[("xl/sharedStrings.bin", b"\x9f\x01\x7f")])?;
    assert!(normalize_workbook(&invalid_record, &limits).is_err());
    Ok(())
}

#[test]
fn excel_enforces_xml_policy_on_sheet_relationships_in_both_formats() -> TestResult {
    let limits = IngestLimits::default();
    let build = |rels: &[u8]| -> TestResult<_> {
        Ok([
            xlsx_with_parts(
                WORKSHEET,
                &[("xl/worksheets/_rels/estimate.xml.rels", rels)],
            )?,
            xlsb(0, 0, &[("xl/worksheets/_rels/sheet1.bin.rels", rels)])?,
        ])
    };
    for bytes in build(br#"<Relationships><Relationship Id="rId1" TargetMode="Internal" Target="../drawings/drawing1.xml"/></Relationships>"#)? {
        normalize_workbook(&bytes, &limits)?;
    }
    for rels in [
        br#"<Relationships><Relationship Id="rId1" TargetMode="Ext&#101;rnal" Target="https://example.invalid"/></Relationships>"#.as_slice(),
        br#"<Relationships><Relationship Id="rId1" Target="https://example.invalid"/></Relationships>"#,
        br#"<!DOCTYPE Relationships><Relationships/>"#,
        br#"<?xml-stylesheet href="file:///private"?><Relationships/>"#,
        br#"<Relationships><Relationship Target="&unknown;"/></Relationships>"#,
    ] {
        for bytes in build(rels)? {
            assert!(normalize_workbook(&bytes, &limits).is_err());
        }
    }
    for bytes in build(br#"<Relationships><a><b><c><d><e/></d></c></b></a></Relationships>"#)? {
        assert!(matches!(
            normalize_workbook(
                &bytes,
                &IngestLimits {
                    max_xml_depth: 5,
                    ..limits.clone()
                }
            ),
            Err(IngestError::Limit("max_xml_depth"))
        ));
    }
    Ok(())
}

#[test]
fn gge_indexes_source_and_rejects_xml_external_inputs_and_limits() -> TestResult {
    let limits = IngestLimits::default();
    let doc = normalize_gge(GGE.as_bytes(), &limits)?;
    let source = serde_json::to_value(doc.source_index)?;
    assert_eq!(source["expected_lines"][LINE_REF]["unit_price"], "1200.00");
    assert_eq!(
        source["expected_sections"][SECTION_REF]["document_reported_section_total"],
        "12000.00"
    );
    assert_eq!(source["expected_document_grand_total"], "14640.00");
    let malformed = GGE.replace("1200.00", "private document text");
    assert!(matches!(
        normalize_gge(malformed.as_bytes(), &limits),
        Err(IngestError::Invalid(message)) if message.contains(LINE_REF)
            && message.contains("unit_price") && !message.contains("private document text")
    ));
    for xml in [
        "<!DOCTYPE Object><Object/>",
        r#"<!DOCTYPE Object [<!ENTITY external SYSTEM "file:///private">]><Object>&external;</Object>"#,
        "<Object>&undeclared;</Object>",
        r#"<Object><include href="https://invalid.example/data"/></Object>"#,
        r#"<?xml-stylesheet href="file:///private"?><Object/>"#,
        r#"<?xml-stylesheet type="text/xsl" href="https://evil.example/a.xsl"?><Object/>"#,
        r#"<?xml-stylesheet href="http&#x3a;//evil.example/a.xsl"?><Object/>"#,
        r#"<?xml-stylesheet href="&#x68;&#x74;&#x74;&#x70;://evil.example/a.xsl"?><Object/>"#,
        r#"<?xml-stylesheet href="&#46;&#46;/secret.xsl"?><Object/>"#,
        r#"<?xml-stylesheet href="&#x2f;etc/passwd"?><Object/>"#,
        r#"<?xml-stylesheet href="&#x2f;&#x2f;evil.example/a.xsl"?><Object/>"#,
        r#"<?xml-stylesheet href="&#x5c;share\a.xsl"?><Object/>"#,
        r#"<?xml-stylesheet href="http&#x09;://evil.example/a.xsl"?><Object/>"#,
        r#"<?xml-stylesheet href="style&unknown;.xsl"?><Object/>"#,
        r#"<?xml-stylesheet href="&#xZZ;.xsl"?><Object/>"#,
        r#"<?xml-stylesheet href="&#0;style.xsl"?><Object/>"#,
        r#"<?evil-pi foo="bar"?><Object/>"#,
        "<Object/><Object/>",
        "<Object><open></Object>",
    ] {
        assert!(normalize_gge(xml.as_bytes(), &limits).is_err(), "{xml}");
    }
    for limits in [
        IngestLimits {
            max_xml_depth: 3,
            ..limits.clone()
        },
        IngestLimits {
            max_xml_nodes: 2,
            ..limits.clone()
        },
        IngestLimits {
            max_xml_attrs_per_node: 1,
            ..limits.clone()
        },
        IngestLimits {
            max_xml_text_bytes: 16,
            ..limits.clone()
        },
    ] {
        assert!(matches!(
            normalize_gge(GGE.as_bytes(), &limits),
            Err(IngestError::Limit(_))
        ));
    }
    Ok(())
}

#[test]
fn gge_accepts_stylesheet_pi_and_windows_1251_cyrillic() -> TestResult {
    let limits = IngestLimits::default();
    let with_stylesheet = r#"<?xml version="1.0" encoding="windows-1251"?>
<?xml-stylesheet type="text/xsl" href="style.xsl"?>
<Construction><Object><LocalEstimate GrandTotal="14640.00">
  <Section Number="1" Title="Земляные работы" LimitedChargesTotal="0.00">
    <SectionTotal>12000.00</SectionTotal>
    <Position Number="1" Name="Разработка грунта" Quantity="10" UnitPrice="1200.00" Coefficient="1" Index="1" Total="12000.00"/>
  </Section>
</LocalEstimate></Object></Construction>"#;
    let (cp1251_bytes, _, had_unmappable) = encoding_rs::WINDOWS_1251.encode(with_stylesheet);
    assert!(!had_unmappable);
    assert_eq!(
        detect_format(&cp1251_bytes, &limits)?,
        DetectedFormat::XmlGge
    );
    let doc = normalize_gge(&cp1251_bytes, &limits)?;
    let tree_json = serde_json::to_value(&doc.tree)?;
    let section_title =
        &tree_json["children"][0]["children"][0]["children"][0]["attributes"]["Title"];
    assert_eq!(section_title, "Земляные работы");
    assert_eq!(
        doc.source_index.expected_lines[LINE_REF]
            .unit_price
            .to_string(),
        "1200.00"
    );

    // Case-insensitive CP1251 declaration
    let cp1251_decl = with_stylesheet.replace("windows-1251", "CP1251");
    let (cp1251_decl_bytes, _, _) = encoding_rs::WINDOWS_1251.encode(&cp1251_decl);
    assert!(normalize_gge(&cp1251_decl_bytes, &limits).is_ok());

    // Non-UTF-8 Cyrillic bytes without explicit encoding= attribute
    let no_enc = r#"<?xml version="1.0"?>
<Construction><Object><LocalEstimate GrandTotal="14640.00">
  <Section Number="1" Title="Бетонные работы" LimitedChargesTotal="0.00">
    <SectionTotal>12000.00</SectionTotal>
    <Position Number="1" Quantity="10" UnitPrice="1200.00" Coefficient="1" Index="1" Total="12000.00"/>
  </Section>
</LocalEstimate></Object></Construction>"#;
    let (no_enc_bytes, _, _) = encoding_rs::WINDOWS_1251.encode(no_enc);
    let doc_no_enc = normalize_gge(&no_enc_bytes, &limits)?;
    let tree_no_enc = serde_json::to_value(&doc_no_enc.tree)?;
    assert_eq!(
        tree_no_enc["children"][0]["children"][0]["children"][0]["attributes"]["Title"],
        "Бетонные работы"
    );
    Ok(())
}

#[test]
fn json_schema_is_bounded_and_offline() -> TestResult {
    let defaults = IngestLimits::default();
    assert_eq!(defaults.max_parts, 48);
    assert_eq!(defaults.max_files, 32);
    let schema = br##"{"type":"object","$defs":{"decimal":{"type":"string"}},"properties":{"p":{"$ref":"#/$defs/decimal"}}}"##;
    assert!(parse_json_schema(schema, &defaults).is_ok());
    for reference in [
        "http://localhost/test",
        "https://invalid.example",
        "file:///tmp/schema",
        "../schema",
    ] {
        let schema = serde_json::json!({"type":"object","properties":{"p":{"$ref":reference}}});
        assert!(parse_json_schema(&serde_json::to_vec(&schema)?, &defaults).is_err());
    }
    assert!(parse_json_schema(br#"{"type":"array"}"#, &defaults).is_err());
    assert!(parse_json_schema(br#"{"type":"object","properties":[]}"#, &defaults).is_err());
    assert!(matches!(
        parse_json_schema(
            schema,
            &IngestLimits {
                max_schema_bytes: 12,
                ..defaults
            }
        ),
        Err(IngestError::Limit("max_schema_bytes"))
    ));
    Ok(())
}

fn biff_record(out: &mut Vec<u8>, typ: u16, data: &[u8]) -> TestResult {
    out.extend(typ.to_le_bytes());
    out.extend(u16::try_from(data.len())?.to_le_bytes());
    out.extend_from_slice(data);
    Ok(())
}

fn xls(row: u16) -> TestResult<Vec<u8>> {
    let mut book = Vec::new();
    biff_record(&mut book, 0x0809, &[0, 6, 5, 0])?;
    let mut metadata = vec![0; 8];
    metadata[6] = 3;
    metadata.extend(b"XLS");
    let offset = u32::try_from(book.len() + 4 + metadata.len() + 4)?;
    metadata[..4].copy_from_slice(&offset.to_le_bytes());
    biff_record(&mut book, 0x0085, &metadata)?;
    biff_record(&mut book, 0x000a, &[])?;
    biff_record(&mut book, 0x0809, &[0, 6, 0x10, 0])?;
    let mut data = row.to_le_bytes().to_vec();
    data.extend([0; 4]);
    data.extend(0.10000001_f64.to_le_bytes());
    biff_record(&mut book, 0x0203, &data)?;
    biff_record(&mut book, 0x000a, &[])?;
    book.resize(4096, 0);

    let end = 0xffff_fffe_u32;
    let mut header = vec![0; 512];
    header[..8].copy_from_slice(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1");
    header[24..34].copy_from_slice(&[0x3e, 0, 3, 0, 0xfe, 0xff, 9, 0, 6, 0]);
    header[44..48].copy_from_slice(&1_u32.to_le_bytes());
    header[48..52].copy_from_slice(&1_u32.to_le_bytes());
    header[56..60].copy_from_slice(&4096_u32.to_le_bytes());
    header[60..64].copy_from_slice(&end.to_le_bytes());
    header[68..72].copy_from_slice(&end.to_le_bytes());
    header[80..].fill(0xff);

    let mut fat = vec![0xff; 512];
    fat[..4].copy_from_slice(&0xffff_fffd_u32.to_le_bytes());
    fat[4..8].copy_from_slice(&end.to_le_bytes());
    for i in 2..9_u32 {
        let offset = i as usize * 4;
        fat[offset..offset + 4].copy_from_slice(&(i + 1).to_le_bytes());
    }
    fat[36..40].copy_from_slice(&end.to_le_bytes());

    let mut directory = vec![0; 512];
    ole_entry(&mut directory[..128], "Root Entry", 5, end, 0)?;
    directory[76..80].copy_from_slice(&1_u32.to_le_bytes());
    ole_entry(&mut directory[128..256], "Workbook", 2, 2, 4096)?;
    header.extend(fat);
    header.extend(directory);
    header.extend(book);
    Ok(header)
}

fn ole_entry(entry: &mut [u8], name: &str, kind: u8, start: u32, length: u32) -> TestResult {
    let bytes: Vec<_> = name.encode_utf16().flat_map(u16::to_le_bytes).collect();
    entry[..bytes.len()].copy_from_slice(&bytes);
    entry[64..66].copy_from_slice(&u16::try_from(bytes.len() + 2)?.to_le_bytes());
    entry[66] = kind;
    entry[68..80].fill(0xff);
    entry[116..120].copy_from_slice(&start.to_le_bytes());
    entry[120..124].copy_from_slice(&length.to_le_bytes());
    Ok(())
}

#[test]
fn xls_preflight_checks_ole_streams_biff_coordinates_and_binary_precision() -> TestResult {
    let defaults = IngestLimits::default();
    let bytes = xls(0)?;
    let parsed = normalize_workbook(&bytes, &defaults)?;
    assert!(parsed.workbook_summary.binary_float_source);
    assert_eq!(parsed.sections[0].rows[0][0].value, "0.100000");
    let smaller = IngestLimits {
        max_ole_streams: 0,
        ..defaults.clone()
    };
    assert!(matches!(
        normalize_workbook(&bytes, &smaller),
        Err(IngestError::Limit("max_ole_streams"))
    ));
    let smaller = IngestLimits {
        max_ole_file_bytes: 512,
        ..defaults.clone()
    };
    assert!(matches!(
        normalize_workbook(&bytes, &smaller),
        Err(IngestError::Limit("max_ole_file_bytes"))
    ));
    assert!(matches!(
        normalize_workbook(&xls(50_000)?, &defaults),
        Err(IngestError::Limit("max_rows_per_sheet"))
    ));
    Ok(())
}
