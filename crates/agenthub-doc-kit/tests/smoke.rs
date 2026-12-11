use agenthub_doc_kit::{DocKitError, inspect, pdf};

#[test]
fn page_range_and_exit_codes_follow_contract() {
    assert_eq!(pdf::parse_page_range(Some("1..5")).ok(), Some(Some((1, 5))));
    assert_eq!(pdf::parse_page_range(Some("3")).ok(), Some(Some((3, 3))));
    assert!(pdf::parse_page_range(Some("5..1")).is_err());

    assert_eq!(DocKitError::Internal("x".into()).exit_code(), 1);
    assert_eq!(DocKitError::Usage("x".into()).exit_code(), 2);
    assert_eq!(
        DocKitError::UnsupportedOrMissingTool("x".into()).exit_code(),
        3
    );
    assert_eq!(DocKitError::LimitExceeded("x".into()).exit_code(), 4);
}

#[test]
fn inspect_file_reports_schema_version_and_sha256() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("sample.txt");
    std::fs::write(&path, b"hello document")?;

    let report = inspect::inspect_file(&path, &[])?;
    assert_eq!(report.schema_version, 1);
    assert_eq!(report.format, "txt");
    assert_eq!(report.size_bytes, 14);
    assert_eq!(report.sha256.len(), 64);
    Ok(())
}
