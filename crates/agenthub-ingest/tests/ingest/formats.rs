use std::io::Cursor;

use agenthub_core::config::{ZipContainerProfile, ZipHandling, ZipProfileFormat};
use agenthub_ingest::{
    DetectedFormat, IngestError, IngestLimits, ZipProfileSet, limits::parse_json_schema,
    magic::detect_format, zip_profiles::verify_zip,
};
use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

use super::support::{TestResult, WORKSHEET, archive, xlsx};

#[test]
fn magic_uses_contents() -> TestResult {
    let limits = IngestLimits::default();
    let profiles = ZipProfileSet::builtin();
    let valid_xls = ole_with_stream("Workbook", b"")?;
    for (bytes, expected) in [
        (b"%PDF-1.4".as_slice(), DetectedFormat::Pdf),
        (valid_xls.as_slice(), DetectedFormat::Xls),
        (b"\xef\xbb\xbf \n<Object/>".as_slice(), DetectedFormat::Xml),
        (
            b"\xc8\xec\xff;\xd7\xe5\xeb\xee\xe2\xe5\xea",
            DetectedFormat::Csv,
        ),
        (b"hello world", DetectedFormat::Txt),
    ] {
        assert_eq!(detect_format(bytes, &limits, &profiles)?.format, expected);
    }
    assert!(detect_format(b"\x00\x01\x02", &limits, &profiles).is_err());
    assert!(detect_format(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1", &limits, &profiles).is_err());
    let binary = archive(
        &[("xl/workbook.bin", b"records")],
        CompressionMethod::Stored,
    )?;
    assert_eq!(
        detect_format(&binary, &limits, &profiles)?.format,
        DetectedFormat::Xlsb
    );
    let docx = archive(
        &[("word/document.xml", b"<w:document/>")],
        CompressionMethod::Stored,
    )?;
    assert_eq!(
        detect_format(&docx, &limits, &profiles)?.format,
        DetectedFormat::Docx
    );
    let ods = archive(
        &[
            (
                "mimetype",
                b"application/vnd.oasis.opendocument.spreadsheet",
            ),
            ("content.xml", b"<office:document-content/>"),
        ],
        CompressionMethod::Stored,
    )?;
    assert_eq!(
        detect_format(&ods, &limits, &profiles)?.format,
        DetectedFormat::Ods
    );
    let other = archive(&[("README.txt", b"hi")], CompressionMethod::Stored)?;
    assert!(detect_format(&other, &limits, &profiles).is_err());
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
fn ole2_stream_detection_distinguishes_xls_from_doc_and_corrupt() -> TestResult {
    let limits = IngestLimits::default();
    let profiles = ZipProfileSet::builtin();
    let free = 0xffff_ffff_u32;
    for name in ["Workbook", "Book", "wOrKbOoK", "bOoK"] {
        let bytes = ole_with_stream(name, b"")?;
        assert_eq!(
            detect_format(&bytes, &limits, &profiles)?.format,
            DetectedFormat::Xls,
            "{name}"
        );
    }
    for unsupported in ["WordDocument", "PowerPoint Document", "SummaryInformation"] {
        let bytes = ole_with_stream(unsupported, b"")?;
        assert!(
            detect_format(&bytes, &limits, &profiles).is_err(),
            "{unsupported}"
        );
    }

    let nested_workbook = ole_with_tree(&[
        ("Root Entry", 5, free, free, 1),
        ("WordDocument", 2, free, 2, free),
        ("ObjectPool", 1, free, free, 3),
        ("Workbook", 2, free, free, free),
    ])?;
    assert!(detect_format(&nested_workbook, &limits, &profiles).is_err());

    let only_nested_workbook = ole_with_tree(&[
        ("Root Entry", 5, free, free, 1),
        ("ObjectPool", 1, free, free, 2),
        ("Workbook", 2, free, free, free),
    ])?;
    assert!(detect_format(&only_nested_workbook, &limits, &profiles).is_err());

    let conflicting_root = ole_with_tree(&[
        ("Root Entry", 5, free, free, 1),
        ("Workbook", 2, free, 2, free),
        ("WordDocument", 2, free, free, free),
    ])?;
    assert!(detect_format(&conflicting_root, &limits, &profiles).is_err());

    let cyclic_tree = ole_with_tree(&[
        ("Root Entry", 5, free, free, 1),
        ("Workbook", 2, 2, free, free),
        ("SummaryInformation", 2, 1, free, free),
    ])?;
    assert!(detect_format(&cyclic_tree, &limits, &profiles).is_err());

    assert!(detect_format(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1", &limits, &profiles).is_err());
    let mut truncated = vec![0_u8; 512];
    truncated[..8].copy_from_slice(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1");
    assert!(detect_format(&truncated, &limits, &profiles).is_err());

    let mut cyclic = ole_with_stream("Workbook", b"")?;
    cyclic[512 + 4..512 + 8].copy_from_slice(&1_u32.to_le_bytes());
    assert!(detect_format(&cyclic, &limits, &profiles).is_err());

    let mut oob = ole_with_stream("Workbook", b"")?;
    oob[48..52].copy_from_slice(&99_u32.to_le_bytes());
    assert!(detect_format(&oob, &limits, &profiles).is_err());
    Ok(())
}

#[test]
fn xlsx_allows_500_compression_ratio_and_ignores_xl_embeddings() -> TestResult {
    let limits = IngestLimits::default();
    let profiles = ZipProfileSet::builtin();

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
    assert_eq!(
        verify_zip(&xlsx_250, &limits, &profiles)?.format,
        DetectedFormat::Xlsx
    );

    let xlsb_250 = archive(
        &[
            ("xl/workbook.bin", b"records"),
            ("xl/worksheets/sheet1.bin", &ratio_250),
        ],
        CompressionMethod::Deflated,
    )?;
    assert!(matches!(
        verify_zip(&xlsb_250, &limits, &profiles),
        Err(IngestError::Limit(_))
    ));

    let ratio_600 = vec![b'a'; 64 << 10];
    let xlsx_600 = archive(
        &[
            ("xl/workbook.xml", b"<workbook/>"),
            ("xl/worksheets/sheet1.xml", &ratio_600),
        ],
        CompressionMethod::Deflated,
    )?;
    assert!(matches!(
        verify_zip(&xlsx_600, &limits, &profiles),
        Err(IngestError::Limit(_))
    ));

    let mut ole_payload = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1".to_vec();
    ole_payload.extend_from_slice(b"embedded-ole-object");
    let with_embeddings = archive(
        &[
            ("xl/workbook.xml", b"<workbook/>"),
            ("xl/embeddings/oleObject1.bin", &ole_payload),
            ("XL/Embeddings/nested.xlsx", b"PK\x03\x04fake-zip"),
            (
                "xl/printerSettings/printerSettings1.bin",
                b"PK\x03\x04printer",
            ),
        ],
        CompressionMethod::Stored,
    )?;
    assert_eq!(
        verify_zip(&with_embeddings, &limits, &profiles)?.format,
        DetectedFormat::Xlsx
    );

    let outside_embeddings = archive(
        &[
            ("xl/workbook.xml", b"<workbook/>"),
            ("xl/media/oleObject1.bin", &ole_payload),
        ],
        CompressionMethod::Stored,
    )?;
    assert!(verify_zip(&outside_embeddings, &limits, &profiles).is_err());

    let regular_file_named_embeddings = archive(
        &[
            ("xl/workbook.xml", b"<workbook/>"),
            ("xl/embeddings", &ole_payload),
        ],
        CompressionMethod::Stored,
    )?;
    assert!(verify_zip(&regular_file_named_embeddings, &limits, &profiles).is_err());

    let xlsx_50_limits = IngestLimits {
        max_xlsx_compression_ratio: 50,
        ..limits.clone()
    };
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
    assert!(matches!(
        verify_zip(&xlsx_75, &xlsx_50_limits, &profiles),
        Err(IngestError::Limit(_))
    ));
    Ok(())
}

#[test]
fn opaque_profile_allows_nested_archive_only_under_skip_prefix() -> TestResult {
    let limits = IngestLimits::default();
    let acme_profile = ZipContainerProfile {
        id: "acme_container".into(),
        format: ZipProfileFormat::OpaqueContainer,
        required_entries: vec!["payload.xml".into()],
        skip_prefixes: vec!["attachments/".into()],
        max_compression_ratio: 100,
        allow_nested_archives_in_skipped: true,
        handling: ZipHandling::PassThrough,
    };
    let profiles = ZipProfileSet::with_host(std::slice::from_ref(&acme_profile), &limits)?;
    let nested_xlsx = archive(
        &[("xl/workbook.xml", b"<workbook/>")],
        CompressionMethod::Stored,
    )?;

    let valid_acme = archive(
        &[
            ("payload.xml", b"<Document/>"),
            ("attachments/nested.xlsx", &nested_xlsx),
        ],
        CompressionMethod::Deflated,
    )?;
    let det = verify_zip(&valid_acme, &limits, &profiles)?;
    assert_eq!(det.format, DetectedFormat::OpaqueContainer);
    assert_eq!(det.container_profile_id.as_deref(), Some("acme_container"));

    let bad_nested = archive(
        &[
            ("payload.xml", b"<Document/>"),
            ("other/nested.xlsx", &nested_xlsx),
        ],
        CompressionMethod::Deflated,
    )?;
    assert!(verify_zip(&bad_nested, &limits, &profiles).is_err());

    let huge = vec![b'z'; 64 << 10];
    let bomb_in_skip = archive(
        &[
            ("payload.xml", b"<Document/>"),
            ("attachments/bomb.bin", &huge),
        ],
        CompressionMethod::Deflated,
    )?;
    assert!(matches!(
        verify_zip(&bomb_in_skip, &limits, &profiles),
        Err(IngestError::Limit(_))
    ));

    let mut bad_host = acme_profile;
    bad_host.format = ZipProfileFormat::Xlsx;
    assert!(ZipProfileSet::with_host(&[bad_host], &limits).is_err());
    Ok(())
}

#[test]
fn zip_limits_and_unsafe_entries_are_rejected() -> TestResult {
    let defaults = IngestLimits::default();
    let profiles = ZipProfileSet::builtin();
    let large = vec![b'a'; 64 << 10];
    let bomb = archive(
        &[("xl/workbook.xml", b"<workbook/>"), ("xl/padding", &large)],
        CompressionMethod::Deflated,
    )?;
    assert!(matches!(
        verify_zip(&bomb, &defaults, &profiles),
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
        assert!(verify_zip(&bytes, &defaults, &profiles).is_err(), "{entry}");
    }
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    writer.add_symlink("xl/link", "workbook.xml", SimpleFileOptions::default())?;
    assert!(verify_zip(&writer.finish()?.into_inner(), &defaults, &profiles).is_err());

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
            verify_zip(&workbook, &limits, &profiles),
            Err(IngestError::Limit(_))
        ));
    }
    Ok(())
}

#[test]
fn zip_entry_limit_covers_declared_and_physical_counts_before_indexing() -> TestResult {
    let workbook = xlsx(WORKSHEET)?;
    let profiles = ZipProfileSet::builtin();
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
            verify_zip(bytes, &constrained, &profiles),
            Err(IngestError::Limit("max_zip_entries"))
        ));
    }
    assert!(verify_zip(&underreported, &IngestLimits::default(), &profiles).is_err());
    Ok(())
}

#[test]
fn bounded_zip64_workbook_supports_both_legacy_and_zip64_counts() -> TestResult {
    let profiles = ZipProfileSet::builtin();
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    writer.start_file("xl/workbook.xml", SimpleFileOptions::default())?;
    std::io::Write::write_all(&mut writer, b"<workbook/>")?;
    // zip 9 replaced the ZIP64 comment setter with the raw extensible data sector;
    // it still forces a ZIP64 end record followed by these 5 bytes.
    writer.set_raw_zip64_extensible_data_sector(Box::from(&b"zip64"[..]));
    let mut bytes = writer.finish()?.into_inner();
    let limits = IngestLimits {
        max_zip_entries: 1,
        ..Default::default()
    };
    assert_eq!(
        verify_zip(&bytes, &limits, &profiles)?.format,
        DetectedFormat::Xlsx
    );
    let end = bytes.len() - 22;
    bytes[end + 8..end + 12].fill(0xff);
    assert_eq!(
        verify_zip(&bytes, &limits, &profiles)?.format,
        DetectedFormat::Xlsx
    );
    let record = end - 20 - 56 - "zip64".len();
    bytes[record + 24..record + 32].copy_from_slice(&2_u64.to_le_bytes());
    bytes[record + 32..record + 40].copy_from_slice(&2_u64.to_le_bytes());
    assert!(matches!(
        verify_zip(&bytes, &limits, &profiles),
        Err(IngestError::Limit("max_zip_entries"))
    ));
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
