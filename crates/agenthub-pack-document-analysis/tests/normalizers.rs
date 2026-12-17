use std::{
    fs,
    io::{Cursor, Write},
    time::Duration,
};

use agenthub_core::config::{DoclingOcrConfig, IngestLimits};
use agenthub_ingest::{
    NormalizerRegistry,
    worker::{ArtifactKind, IngestFile, IngestSpec, run_worker},
};
use agenthub_pack_document_analysis::{
    pdf_sidecar::{DoclingHook, PdfSidecar, split_pdf},
    register_normalizers,
    workbook_normalizer::normalize_workbook,
    xml_normalizer::normalize_xml,
};
use chrono::Utc;
use encoding_rs::WINDOWS_1251;
use serde_json::Value;
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use uuid::Uuid;
use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn archive(files: &[(&str, &[u8])], compression: CompressionMethod) -> TestResult<Vec<u8>> {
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

fn xlsx_with_parts(sheet: &str, parts: &[(&str, &[u8])]) -> TestResult<Vec<u8>> {
    let mut files: Vec<(&str, &[u8])> = vec![
        (
            "xl/workbook.xml",
            br#"<workbook xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="Sheet1" sheetId="1" r:id="rId1"/></sheets></workbook>"#,
        ),
        (
            "xl/_rels/workbook.xml.rels",
            br#"<Relationships><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/></Relationships>"#,
        ),
        (
            "_rels/.rels",
            br#"<Relationships><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>"#,
        ),
        ("xl/worksheets/sheet1.xml", sheet.as_bytes()),
    ];
    files.extend_from_slice(parts);
    archive(&files, CompressionMethod::Stored)
}

const WORKSHEET_WITH_FORMULA_AND_OVERRIDE: &str = r#"<worksheet><dimension ref="A1:D4"/>
<mergeCells count="1"><mergeCell ref="A1:B1"/></mergeCells>
<sheetData>
<row r="1"><c r="A1" t="inlineStr"><is><t>Item</t></is></c><c r="C1" t="inlineStr"><is><t>Price</t></is></c><c r="D1" t="inlineStr"><is><t>Total</t></is></c></row>
<row r="2"><c r="A2" t="inlineStr"><is><t>Steel</t></is></c><c r="B2"><v>2</v></c><c r="C2"><v>1200.00</v></c><c r="D2"><f>B2*C2</f><v>2400.00</v></c></row>
<row r="3"><c r="A3" t="inlineStr"><is><t>Concrete</t></is></c><c r="B3"><v>3</v></c><c r="C3"><v>500.00</v></c><c r="D3"><v>1500.00</v></c></row>
</sheetData></worksheet>"#;

#[test]
fn workbook_normalizer_preserves_exact_numbers_and_flags_formula_override() -> TestResult {
    let bytes = xlsx_with_parts(WORKSHEET_WITH_FORMULA_AND_OVERRIDE, &[])?;
    let artifacts = normalize_workbook(&bytes, &IngestLimits::default())?;
    assert!(!artifacts.workbook_summary.binary_float_source);
    assert_eq!(artifacts.sheets.len(), 1);
    assert_eq!(artifacts.sheets[0].headers[0], "Item");
    assert_eq!(artifacts.sheets[0].headers[1], "Item");
    assert_eq!(artifacts.sheets[0].rows[1][3].cell, "D2");
    assert_eq!(artifacts.sheets[0].rows[1][3].value, "2400.00");
    assert!(
        artifacts
            .formula_audit
            .iter()
            .any(|entry| entry.cell == "D3"
                && entry.issue == Some("hardcoded_override_in_formula_column"))
    );
    Ok(())
}

#[test]
fn workbook_normalizer_rejects_dtd_in_xlsx_sheet() -> TestResult {
    let dtd_sheet =
        r#"<!DOCTYPE worksheet [<!ENTITY xxe "bad">]><worksheet><sheetData/></worksheet>"#;
    let bytes = xlsx_with_parts(dtd_sheet, &[])?;
    let err = match normalize_workbook(&bytes, &IngestLimits::default()) {
        Ok(_) => return Err("DTD inside XLSX worksheet must fail".into()),
        Err(err) => err,
    };
    assert!(err.to_string().contains("DOCTYPE"));
    Ok(())
}

#[test]
fn xml_normalizer_decodes_windows_1251_and_enforces_limits() -> TestResult {
    let xml_utf8 = "<?xml version=\"1.0\" encoding=\"windows-1251\"?><сметы><позиция ид=\"1\">Кирпич 12.500</позиция></сметы>";
    let (encoded, _, had_errors) = WINDOWS_1251.encode(xml_utf8);
    assert!(!had_errors);

    let doc = normalize_xml(&encoded, &IngestLimits::default())?;
    assert_eq!(doc.tree.name, "сметы");
    assert_eq!(doc.tree.children[0].text, "Кирпич 12.500");

    let strict = IngestLimits {
        max_xml_depth: 1,
        ..IngestLimits::default()
    };
    let err = normalize_xml(b"<a><b/></a>", &strict)
        .err()
        .ok_or("expected depth limit error")?;
    assert!(err.to_string().contains("max_xml_depth"));

    let dtd_err = normalize_xml(
        b"<!DOCTYPE root [<!ENTITY e \"x\">]><root/>",
        &IngestLimits::default(),
    )
    .err()
    .ok_or("expected DOCTYPE rejection")?;
    assert!(dtd_err.to_string().contains("DOCTYPE"));
    Ok(())
}

#[test]
fn xml_normalizer_resolves_only_predefined_and_character_references() -> TestResult {
    let limits = IngestLimits::default();
    let doc = normalize_xml(
        b"<r a=\"x &amp; y\">A &amp; B &lt;&#x41;&#66;&gt;<![CDATA[&raw]]>\r\nend</r>",
        &limits,
    )?;
    assert_eq!(
        doc.tree.text,
        "A & B <AB>&raw
end"
    );
    assert_eq!(
        doc.tree.attributes.get("a").map(String::as_str),
        Some("x & y")
    );

    for (input, reason) in [
        (&b"<r>&nbsp;</r>"[..], "unsupported XML entity reference"),
        (&b"<r>&#0;</r>"[..], "invalid XML character reference"),
        (&b"<r>&#xFFFE;</r>"[..], "unsupported XML entity reference"),
        (&b"&amp;<r/>"[..], "outside XML root"),
    ] {
        let err = normalize_xml(input, &limits)
            .err()
            .ok_or("expected XML reference rejection")?;
        assert!(err.to_string().contains(reason), "{input:?}: {err}");
    }
    Ok(())
}

#[test]
fn workbook_preflight_resolves_formula_references_and_rejects_unknown_entities() -> TestResult {
    let escaped =
        WORKSHEET_WITH_FORMULA_AND_OVERRIDE.replace("<f>B2*C2</f>", "<f>IF(B2&gt;1,B2*C2,0)</f>");
    let artifacts = normalize_workbook(&xlsx_with_parts(&escaped, &[])?, &IngestLimits::default())?;
    assert_eq!(artifacts.sheets[0].rows[1][3].value, "2400.00");

    let unknown = WORKSHEET_WITH_FORMULA_AND_OVERRIDE.replace("<f>B2*C2</f>", "<f>B2&bogus;C2</f>");
    let err = match normalize_workbook(&xlsx_with_parts(&unknown, &[])?, &IngestLimits::default()) {
        Ok(_) => return Err("unknown entity inside XLSX worksheet must fail".into()),
        Err(err) => err,
    };
    assert!(err.to_string().contains("entity"), "{err}");
    Ok(())
}

#[tokio::test]
async fn worker_uses_pack_normalizers_for_xlsx_and_xml() -> TestResult {
    let dir = TempDir::new()?;
    let input = dir.path().join("input");
    let staging = dir.path().join("staging");
    fs::create_dir_all(&input)?;
    fs::create_dir_all(&staging)?;

    let xlsx_id = Uuid::new_v4();
    let xml_id = Uuid::new_v4();

    let xlsx_bytes = xlsx_with_parts(WORKSHEET_WITH_FORMULA_AND_OVERRIDE, &[])?;
    fs::write(input.join(format!("{xlsx_id}.bin")), &xlsx_bytes)?;

    let xml_bytes = br#"<?xml version="1.0" encoding="utf-8"?><root><row id="1">ok</row></root>"#;
    fs::write(input.join(format!("{xml_id}.bin")), xml_bytes)?;

    let mut reg = NormalizerRegistry::default();
    register_normalizers(&mut reg)?;

    let spec = IngestSpec {
        job_id: Uuid::new_v4(),
        created_at: Utc::now(),
        limits: IngestLimits::default(),
        pass_through: false,
        zip_profiles: Vec::new(),
        enabled_packs: vec!["document-analysis".into()],
        files: vec![
            IngestFile {
                file_id: xlsx_id,
                original_filename: "estimate.xlsx".into(),
                container_profile_id: None,
            },
            IngestFile {
                file_id: xml_id,
                original_filename: "data.xml".into(),
                container_profile_id: None,
            },
        ],
    };
    let spec_path = input.join("ingest_spec.json");
    fs::write(&spec_path, serde_json::to_vec(&spec)?)?;

    let manifest = run_worker(&spec_path, &staging, &reg).await?;
    assert_eq!(manifest.files.len(), 2);
    assert!(
        manifest
            .normalized_artifacts
            .iter()
            .any(|a| a.kind == ArtifactKind::WorkbookSummary)
    );
    assert!(
        manifest
            .normalized_artifacts
            .iter()
            .any(|a| a.kind == ArtifactKind::FormulaAudit)
    );
    assert!(
        manifest
            .normalized_artifacts
            .iter()
            .any(|a| a.kind == ArtifactKind::SheetTable)
    );
    assert!(
        manifest
            .normalized_artifacts
            .iter()
            .any(|a| a.kind == ArtifactKind::XmlTree)
    );

    let summary_rel = manifest
        .normalized_artifacts
        .iter()
        .find(|a| a.kind == ArtifactKind::WorkbookSummary)
        .ok_or("missing workbook summary")?
        .path
        .trim_start_matches("/workspace/");
    let summary_path = staging.join(summary_rel);
    let summary: Value = serde_json::from_slice(&fs::read(summary_path)?)?;
    assert_eq!(summary["sheets"][0]["sheet"], "Sheet1");
    Ok(())
}

#[test]
fn workbook_allows_excel_x15ac_abs_path_while_rejecting_real_external_refs() -> TestResult {
    let workbook_with_x15ac = br#"<workbook xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships" xmlns:mc="http://schemas.openxmlformats.org/markup-compatibility/2006" xmlns:x15ac="http://schemas.microsoft.com/office/spreadsheetml/2010/11/ac"><mc:AlternateContent><mc:Choice Requires="x15"><x15ac:absPath url="C:\Users\estimator\Documents\"/></mc:Choice></mc:AlternateContent><sheets><sheet name="Sheet1" sheetId="1" r:id="rId1"/></sheets></workbook>"#;
    let bytes = archive(
        &[
            ("xl/workbook.xml", workbook_with_x15ac),
            (
                "xl/_rels/workbook.xml.rels",
                br#"<Relationships><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/></Relationships>"#,
            ),
            (
                "_rels/.rels",
                br#"<Relationships><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>"#,
            ),
            ("xl/worksheets/sheet1.xml", WORKSHEET_WITH_FORMULA_AND_OVERRIDE.as_bytes()),
        ],
        CompressionMethod::Stored,
    )?;
    let artifacts = normalize_workbook(&bytes, &IngestLimits::default())?;
    assert_eq!(artifacts.sheets.len(), 1);

    let prefixed_abs_path = br#"<workbook xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><ac:absPath url="https://sharepoint.example/docs" xmlns:ac="http://schemas.microsoft.com/office/spreadsheetml/2010/11/ac"/><sheets><sheet name="Sheet1" sheetId="1" r:id="rId1"/></sheets></workbook>"#;
    let prefixed_bytes = archive(
        &[
            ("xl/workbook.xml", prefixed_abs_path),
            (
                "xl/_rels/workbook.xml.rels",
                br#"<Relationships><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/></Relationships>"#,
            ),
            (
                "_rels/.rels",
                br#"<Relationships><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>"#,
            ),
            ("xl/worksheets/sheet1.xml", WORKSHEET_WITH_FORMULA_AND_OVERRIDE.as_bytes()),
        ],
        CompressionMethod::Stored,
    )?;
    assert_eq!(
        normalize_workbook(&prefixed_bytes, &IngestLimits::default())?
            .sheets
            .len(),
        1
    );

    for bad_xml in [
        br#"<workbook><x15ac:absPath href="https://evil.example/x"/></workbook>"#.as_slice(),
        br#"<workbook><other url="C:\evil"/></workbook>"#.as_slice(),
        br#"<workbook><externalLink url="https://evil.example/book.xlsx"/></workbook>"#.as_slice(),
    ] {
        let bad = archive(
            &[
                ("xl/workbook.xml", bad_xml),
                (
                    "xl/_rels/workbook.xml.rels",
                    br#"<Relationships><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/></Relationships>"#,
                ),
                (
                    "_rels/.rels",
                    br#"<Relationships><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>"#,
                ),
                ("xl/worksheets/sheet1.xml", WORKSHEET_WITH_FORMULA_AND_OVERRIDE.as_bytes()),
            ],
            CompressionMethod::Stored,
        )?;
        assert!(normalize_workbook(&bad, &IngestLimits::default()).is_err());
    }

    let external_rel = archive(
        &[
            (
                "xl/workbook.xml",
                br#"<workbook xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="Sheet1" sheetId="1" r:id="rId1"/></sheets></workbook>"#,
            ),
            (
                "xl/_rels/workbook.xml.rels",
                br#"<Relationships><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/><Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/externalLinkPath" Target="https://evil.example/ext.xlsx" TargetMode="External"/></Relationships>"#,
            ),
            (
                "_rels/.rels",
                br#"<Relationships><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>"#,
            ),
            ("xl/worksheets/sheet1.xml", WORKSHEET_WITH_FORMULA_AND_OVERRIDE.as_bytes()),
        ],
        CompressionMethod::Stored,
    )?;
    assert!(normalize_workbook(&external_rel, &IngestLimits::default()).is_err());
    Ok(())
}

#[test]
fn workbook_validates_actual_rows_and_cells_instead_of_empty_dimension_tail() -> TestResult {
    let mut rows_xml = String::from(r#"<worksheet><dimension ref="A1:L1048576"/><sheetData>"#);
    for row in 1..=82 {
        rows_xml.push_str(&format!(
            r#"<row r="{row}"><c r="A{row}" t="inlineStr"><is><t>Row {row}</t></is></c><c r="L{row}"><v>{row}</v></c></row>"#
        ));
    }
    rows_xml.push_str("</sheetData></worksheet>");

    let bytes = xlsx_with_parts(&rows_xml, &[])?;
    let artifacts = normalize_workbook(&bytes, &IngestLimits::default())?;
    assert_eq!(artifacts.sheets[0].rows.len(), 82);

    let wide_sheet = r#"<worksheet><dimension ref="A1:JR2"/><sheetData>
<row r="1"><c r="A1" t="inlineStr"><is><t>Col1</t></is></c><c r="JR1" t="inlineStr"><is><t>Col278</t></is></c></row>
<row r="2"><c r="A2"><v>1</v></c><c r="JR2"><v>278</v></c></row>
</sheetData></worksheet>"#;
    let wide_bytes = xlsx_with_parts(wide_sheet, &[])?;
    assert!(matches!(
        normalize_workbook(&wide_bytes, &IngestLimits::default()),
        Err(agenthub_pack_document_analysis::IngestError::Limit(
            "max_cols_per_sheet"
        ))
    ));
    let wide_limits = IngestLimits {
        max_cols_per_sheet: 1024,
        ..IngestLimits::default()
    };
    assert_eq!(
        normalize_workbook(&wide_bytes, &wide_limits)?.sheets[0]
            .rows
            .len(),
        2
    );

    let strict_rows = IngestLimits {
        max_rows_per_sheet: 10,
        ..IngestLimits::default()
    };
    assert!(matches!(
        normalize_workbook(&bytes, &strict_rows),
        Err(agenthub_pack_document_analysis::IngestError::Limit(
            "max_rows_per_sheet"
        ))
    ));

    let strict_cells = IngestLimits {
        max_cells_per_workbook: 100,
        ..IngestLimits::default()
    };
    assert!(matches!(
        normalize_workbook(&bytes, &strict_cells),
        Err(agenthub_pack_document_analysis::IngestError::Limit(
            "max_cells_per_workbook"
        ))
    ));
    Ok(())
}

#[test]
fn pdf_sidecar_url_validation_rejects_unsafe_urls() {
    let invalid = [
        "ftp://docling:8080",
        "http://user@docling:8080",
        "http://docling:8080?x=1",
        "http://docling:8080#frag",
    ];
    for url in invalid {
        let cfg = DoclingOcrConfig {
            enabled: true,
            base_url: url.into(),
            timeout_secs: 5,
        };
        assert!(
            PdfSidecar::new(&cfg, IngestLimits::default()).is_err(),
            "must reject {url}"
        );
    }
}

#[tokio::test]
async fn ocr_uses_multipart_checks_counts_and_sanitizes_html() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        let mut req = Vec::new();
        let mut buf = [0_u8; 4096];
        loop {
            let n = socket.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            req.extend_from_slice(&buf[..n]);
            if req.windows(4).any(|w| w == b"\r\n\r\n")
                && req.windows(2).any(|w| w == b"--")
                && String::from_utf8_lossy(&req).contains("%PDF-1.4")
            {
                break;
            }
        }
        let body = serde_json::json!({
            "page_count": 1,
            "table_count": 1,
            "tables_html": [
                "<table><tr><td colspan=\"2\" onclick=\"alert(1)\">ok<script>evil()</script></td></tr></table>"
            ]
        })
        .to_string();
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        socket.write_all(resp.as_bytes()).await?;
        TestResult::Ok(())
    });

    let cfg = DoclingOcrConfig {
        enabled: true,
        base_url: format!("http://{addr}"),
        timeout_secs: 5,
    };
    let sidecar = PdfSidecar::new(&cfg, IngestLimits::default())?;
    let html = sidecar
        .extract_tables(b"%PDF-1.4\n%%EOF".to_vec(), 1)
        .await?;
    assert!(html.contains("<td colspan=\"2\">"));
    assert!(!html.contains("onclick"));
    assert!(!html.contains("<script>"));
    server.await??;
    Ok(())
}

#[tokio::test]
async fn ocr_timeout_includes_waiting_for_response() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;

    let _server = tokio::spawn(async move {
        if let Ok((_socket, _)) = listener.accept().await {
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    });

    let cfg = DoclingOcrConfig {
        enabled: true,
        base_url: format!("http://{addr}"),
        timeout_secs: 1,
    };
    let sidecar = PdfSidecar::new(&cfg, IngestLimits::default())?;
    let err = sidecar
        .extract_tables(b"%PDF-1.4\n%%EOF".to_vec(), 1)
        .await
        .err()
        .ok_or("expected OCR timeout error")?;
    assert!(!err.to_string().is_empty());
    Ok(())
}

#[test]
fn docling_hook_id_is_stable() {
    let hook = DoclingHook::new(
        DoclingOcrConfig {
            enabled: true,
            base_url: "http://127.0.0.1:8080".into(),
            timeout_secs: 5,
        },
        IngestLimits::default(),
    );
    assert_eq!(agenthub_ingest::PostIngestHook::id(&hook), "docling_ocr");

    let dir = TempDir::new().ok();
    if let Some(dir) = dir {
        let missing = dir.path().join("missing.pdf");
        let out = dir.path().join("pages");
        assert!(split_pdf(&missing, &out, &IngestLimits::default()).is_err());
    }
}
