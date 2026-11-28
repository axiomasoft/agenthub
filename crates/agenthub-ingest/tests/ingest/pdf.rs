use std::{fmt::Write, fs};

use agenthub_core::config::DoclingOcrConfig;
use agenthub_ingest::{
    IngestError, IngestLimits,
    pdf_sidecar::PdfSidecar,
    worker::{ArtifactKind, run_worker},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

use super::{support::TestResult, workspace::setup};

fn pdf(width: u32) -> TestResult<Vec<u8>> {
    let objects = [
        "<</Type /Catalog /Pages 2 0 R>>".to_owned(),
        "<</Type /Pages /Count 2 /Kids [3 0 R 4 0 R]>>".into(),
        format!("<</Type /Page /Parent 2 0 R /MediaBox [0 0 {width} 792] /Resources <<>>>>"),
        "<</Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources <<>>>>".into(),
    ];
    let mut pdf = "%PDF-1.4\n".to_owned();
    let mut offsets = String::new();
    for (i, object) in objects.iter().enumerate() {
        writeln!(offsets, "{:010} 00000 n ", pdf.len())?;
        writeln!(pdf, "{} 0 obj\n{object}\nendobj", i + 1)?;
    }
    let start = pdf.len();
    write!(
        pdf,
        "xref\n0 5\n0000000000 65535 f \n{offsets}trailer\n<</Size 5 /Root 1 0 R>>\nstartxref\n{start}\n%%EOF\n"
    )?;
    Ok(pdf.into_bytes())
}

#[tokio::test]
async fn pdf_worker_splits_pages_and_applies_page_and_pixel_limits() -> TestResult {
    for (width, limits, expected_error) in [
        (612, IngestLimits::default(), None),
        (
            612,
            IngestLimits {
                max_pdf_pages: 1,
                ..Default::default()
            },
            Some("max_pdf_pages"),
        ),
        (
            10_000,
            IngestLimits::default(),
            Some("max_ocr_pixels_per_page"),
        ),
    ] {
        let temp = tempfile::tempdir()?;
        let root = temp.path();
        let pdf = pdf(width)?;
        setup(root, &[("example.pdf", &pdf)], limits)?;
        let staging = root.join("staging");
        let result = run_worker(&root.join("uploads/ingest_spec.json"), &staging).await;
        if let Some(error) = expected_error {
            assert!(matches!(result, Err(IngestError::Limit(name)) if name == error));
        } else {
            let manifest = result?;
            assert_eq!(manifest.normalized_artifacts.len(), 2);
            for (i, artifact) in manifest.normalized_artifacts.iter().enumerate() {
                assert_eq!(artifact.kind, ArtifactKind::PdfPageRef);
                assert!(artifact.path.ends_with(&format!("/page_{:03}.pdf", i + 1)));
                assert!(
                    fs::read(
                        staging.join(
                            artifact
                                .path
                                .strip_prefix("/workspace/")
                                .ok_or("invalid path")?
                        )
                    )?
                    .starts_with(b"%PDF-")
                );
            }
        }
    }
    Ok(())
}

async fn sidecar(
    response: &'static str,
    chunked: bool,
    max_output: u64,
    timeout_secs: u64,
) -> TestResult<Option<(PdfSidecar, tokio::task::JoinHandle<TestResult>)>> {
    let Some(listener) = loopback().await? else {
        return Ok(None);
    };
    let config = DoclingOcrConfig {
        enabled: true,
        base_url: format!("http://{}", listener.local_addr()?),
        timeout_secs,
    };
    let handle = tokio::spawn(async move {
        let (mut connection, _) = listener.accept().await?;
        let mut data = Vec::new();
        let mut chunk = [0; 512];
        let (head_len, body_len) = loop {
            let count = connection.read(&mut chunk).await?;
            if count == 0 {
                return Err("missing HTTP request".into());
            }
            data.extend_from_slice(&chunk[..count]);
            if let Some(i) = data.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                let headers = std::str::from_utf8(&data[..i])?;
                assert!(headers.starts_with("POST /extract-tables HTTP/1.1"));
                let len = headers
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length: "))
                    .ok_or("missing multipart size")?
                    .parse::<usize>()?;
                break (i + 4, len);
            }
        };
        while data.len() < head_len + body_len {
            let count = connection.read(&mut chunk).await?;
            if count == 0 {
                return Err("missing multipart PDF".into());
            }
            data.extend_from_slice(&chunk[..count]);
        }
        assert!(data.windows(5).any(|window| window == b"%PDF-"));
        let reply = if chunked {
            format!(
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{:X}\r\n{response}\r\n0\r\n\r\n",
                response.len()
            )
        } else {
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{response}",
                response.len()
            )
        };
        connection.write_all(reply.as_bytes()).await?;
        Ok(())
    });
    Ok(Some((
        PdfSidecar::new(
            &config,
            IngestLimits {
                max_ocr_output_bytes: max_output,
                ..Default::default()
            },
        )?,
        handle,
    )))
}

#[tokio::test]
async fn ocr_uses_multipart_checks_counts_and_sanitizes_html() -> TestResult {
    let payload = r#"{"page_count":2,"table_count":1,"tables_html":["<table onclick='hook()'><tr><td colspan='2'>1200 &amp; safe<img src='https://example.invalid/'><script>alert(1)</script></td></tr></table>"]}"#;
    let Some((client, task)) = sidecar(payload, false, 2048, 2).await? else {
        return Ok(());
    };
    let result = client.extract_tables(pdf(612)?, 2).await?;
    task.await??;
    assert!(result.contains("<td colspan=\"2\">1200 &amp; safe"));
    for forbidden in ["<script", "onclick=", "<img", "src="] {
        assert!(!result.contains(forbidden));
    }
    let Some((client, task)) = sidecar(payload, true, 35, 2).await? else {
        return Ok(());
    };
    let result = client.extract_tables(pdf(612)?, 2).await;
    task.await??;
    assert!(matches!(
        result,
        Err(IngestError::Limit("max_ocr_output_bytes"))
    ));

    let Some((client, task)) = sidecar(payload, false, 2048, 2).await? else {
        return Ok(());
    };
    assert!(client.extract_tables(pdf(612)?, 1).await.is_err());
    task.await??;
    Ok(())
}

#[tokio::test]
async fn ocr_timeout_includes_waiting_for_response() -> TestResult {
    let Some(listener) = loopback().await? else {
        return Ok(());
    };
    let timeout = PdfSidecar::new(
        &DoclingOcrConfig {
            enabled: true,
            base_url: format!("http://{}", listener.local_addr()?),
            timeout_secs: 1,
        },
        IngestLimits::default(),
    )?;
    let task = tokio::spawn(async move {
        let _connection = listener.accept().await?;
        std::future::pending::<()>().await;
        Ok::<(), std::io::Error>(())
    });
    let result = timeout.extract_tables(pdf(612)?, 2).await;
    task.abort();
    assert!(matches!(result, Err(IngestError::Http(error)) if error.is_timeout()));
    Ok(())
}

async fn loopback() -> TestResult<Option<TcpListener>> {
    match TcpListener::bind("127.0.0.1:0").await {
        Ok(listener) => Ok(Some(listener)),
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
            eprintln!("HTTP wire test skipped: this sandbox blocks loopback sockets");
            Ok(None)
        }
        Err(error) => Err(error.into()),
    }
}
