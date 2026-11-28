use super::{IngestError, IngestLimits, Result, append_chunk, decode_response, inspect_pdf_info};

#[test]
fn pdf_limits_use_popplers_page_count_after_document_metadata() -> Result<()> {
    let info = "Title: Project\nPages: 1\nPages: 2\nPage 1 MediaBox: 0 0 200 300\nPage 2 MediaBox: 0 0 200 300\n";
    assert_eq!(inspect_pdf_info(info, &IngestLimits::default())?, 2);
    let one_page = IngestLimits {
        max_pdf_pages: 1,
        ..Default::default()
    };
    assert!(matches!(
        inspect_pdf_info(info, &one_page),
        Err(IngestError::Limit("max_pdf_pages"))
    ));
    Ok(())
}

#[test]
fn ocr_response_limits_are_checked_for_each_chunk() -> Result<()> {
    let mut bytes = Vec::new();
    append_chunk(&mut bytes, b"ab", 4)?;
    append_chunk(&mut bytes, b"cd", 4)?;
    assert!(matches!(
        append_chunk(&mut bytes, b"e", 4),
        Err(IngestError::Limit("max_ocr_output_bytes"))
    ));
    assert_eq!(bytes, b"abcd");
    Ok(())
}

#[test]
fn ocr_output_has_only_table_markup_and_remains_bounded() -> Result<()> {
    let input = br#"{"page_count":2,"table_count":1,"tables_html":["<table onclick='hook()'><tr><td colspan='2'>1200 &amp; safe<img src='https://example.invalid/'><script>alert(1)</script></td></tr></table>"]}"#;
    let html = decode_response(input, 2, 1024)?;
    assert!(html.contains("<td colspan=\"2\">1200 &amp; safe"));
    for forbidden in ["<script", "onclick=", "<img", "src="] {
        assert!(!html.contains(forbidden));
    }
    assert!(decode_response(input, 1, 1024).is_err());
    assert!(
        decode_response(
            br#"{"page_count":2,"table_count":1,"tables_html":[]}"#,
            2,
            1024
        )
        .is_err()
    );
    assert!(matches!(
        decode_response(input, 2, 16),
        Err(IngestError::Limit("max_ocr_output_bytes"))
    ));
    Ok(())
}
