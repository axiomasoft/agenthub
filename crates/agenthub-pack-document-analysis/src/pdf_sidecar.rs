//! PDF page extraction inside the worker and OCR hook over the supervisor's internal network.

use std::{
    fs::{self, File},
    future::Future,
    io::{Read, Write},
    path::{Path, PathBuf},
    pin::Pin,
    process::{Command, Stdio},
    time::Duration,
};

use agenthub_core::config::DoclingOcrConfig;
use agenthub_ingest::{
    DetectedFormat, NormalizeCtx, NormalizedArtifact, Normalizer, PostIngestHook,
    worker::{Artifact, ArtifactKind, Manifest, digest, relative},
};
use serde::Deserialize;
use tokio::task::spawn_blocking;
use tokio_util::sync::CancellationToken;

use crate::{IngestError, IngestLimits, Result, limits::bound};

const DPI: f64 = 200.0;

pub struct PdfSplitNormalizer;

impl Normalizer for PdfSplitNormalizer {
    fn id(&self) -> &'static str {
        "pdf_split"
    }

    fn formats(&self) -> &'static [DetectedFormat] {
        &[DetectedFormat::Pdf]
    }

    fn normalize(&self, ctx: &NormalizeCtx<'_>) -> Result<Vec<NormalizedArtifact>> {
        let pages = split_pdf(ctx.raw_path, &ctx.pdf_pages_dir(), ctx.limits)?;
        pages
            .into_iter()
            .map(|page| ctx.register_file(ArtifactKind::PdfPageRef, &page, None))
            .collect()
    }
}

pub struct DoclingHook {
    config: DoclingOcrConfig,
    limits: IngestLimits,
}

impl DoclingHook {
    pub fn new(config: DoclingOcrConfig, limits: IngestLimits) -> Self {
        Self { config, limits }
    }
}

impl PostIngestHook for DoclingHook {
    fn id(&self) -> &'static str {
        "docling_ocr"
    }

    fn run<'a>(
        &'a self,
        manifest: &'a mut Manifest,
        staging: &'a Path,
        cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            let pdf_files: Vec<(uuid::Uuid, String)> = manifest
                .files
                .iter()
                .filter(|f| f.detected_format == DetectedFormat::Pdf && !f.pass_through)
                .map(|f| (f.file_id, f.raw_path.clone()))
                .collect();
            if pdf_files.is_empty() {
                return Ok(());
            }
            if !fs::symlink_metadata(staging.join("normalized"))?.is_dir() {
                return Err(IngestError::invalid("unsafe OCR output directory"));
            }
            let ocr = PdfSidecar::new(&self.config, self.limits.clone())?;
            let multi_file = manifest.files.len() > 1;
            for (id, raw_path) in pdf_files {
                if cancel.is_cancelled() {
                    return Err(std::io::Error::from(std::io::ErrorKind::Interrupted).into());
                }
                let root = staging.to_owned();
                let rel = relative(&raw_path)?.to_owned();
                let max_bytes = self.limits.max_part_bytes;
                let pdf = spawn_blocking(move || -> Result<Vec<u8>> {
                    let mut buf = Vec::new();
                    File::open(root.join(&rel))?
                        .take(max_bytes.saturating_add(1))
                        .read_to_end(&mut buf)?;
                    bound(buf.len() as u64, max_bytes, "max_part_bytes")?;
                    Ok(buf)
                })
                .await??;
                let pages = manifest
                    .normalized_artifacts
                    .iter()
                    .filter(|artifact| {
                        artifact.kind == ArtifactKind::PdfPageRef && artifact.source_file_id == id
                    })
                    .count();
                let html = tokio::select! {
                    biased;
                    () = cancel.cancelled() => {
                        return Err(std::io::Error::from(std::io::ErrorKind::Interrupted).into());
                    }
                    res = ocr.extract_tables(pdf, pages as u64) => res?,
                };
                let name = if multi_file {
                    format!("{id}-pdf_tables.html")
                } else {
                    "pdf_tables.html".into()
                };
                let root = staging.to_owned();
                let path = format!("normalized/{name}");
                let artifact = spawn_blocking(move || -> Result<Artifact> {
                    let bytes = html.as_bytes();
                    File::create_new(root.join(&path))?.write_all(bytes)?;
                    Ok(Artifact {
                        kind: ArtifactKind::PdfTablesHtml,
                        source_file_id: id,
                        path: format!("/workspace/{path}"),
                        sha256: digest(bytes),
                        row_count: None,
                    })
                })
                .await??;
                manifest.normalized_artifacts.push(artifact);
            }
            Ok(())
        })
    }
}

pub fn split_pdf(path: &Path, out: &Path, limits: &IngestLimits) -> Result<Vec<PathBuf>> {
    let mut info = poppler("/usr/bin/pdfinfo");
    info.args(["-box", "-f", "1", "-l", &limits.max_pdf_pages.to_string()])
        .arg(path);
    let output_res = info.output()?;
    if !output_res.status.success() {
        return Err(IngestError::invalid("pdfinfo failed"));
    }
    bound(output_res.stdout.len() as u64, 1 << 20, "pdfinfo output")?;
    let output = std::str::from_utf8(&output_res.stdout)
        .map_err(|_| IngestError::invalid("invalid pdfinfo output"))?;
    let count = inspect_pdf_info(output, limits)?;
    let mut total = 0_u64;
    let mut paths = Vec::new();
    fs::create_dir_all(out)?;
    for page in 1..=count {
        let output = out.join(format!("page_{page:03}.pdf"));
        let selector = page.to_string();
        let status = poppler("/usr/bin/pdfseparate")
            .args(["-f", &selector, "-l", &selector])
            .arg(path)
            .arg(&output)
            .status()?;
        if !status.success() {
            return Err(IngestError::invalid(format!(
                "cannot extract PDF page {page}"
            )));
        }
        let size = fs::metadata(&output)?.len();
        bound(size, limits.max_part_bytes, "PDF slice size")?;
        total = total.saturating_add(size);
        bound(total, limits.max_total_upload_bytes, "total PDF slice size")?;
        paths.push(output);
    }
    Ok(paths)
}

fn poppler(program: &str) -> Command {
    let mut cmd = Command::new(program);
    cmd.env_clear()
        .env("LC_ALL", "C")
        .stdin(Stdio::null())
        .stderr(Stdio::null());
    cmd
}

pub(crate) fn inspect_pdf_info(info: &str, limits: &IngestLimits) -> Result<u64> {
    let (pages, geometry) = info
        .rsplit_once("\nPages:")
        .map(|(_, tail)| tail)
        .or_else(|| info.strip_prefix("Pages:"))
        .and_then(|tail| tail.split_once('\n'))
        .ok_or_else(|| IngestError::invalid("missing PDF page count"))?;
    let count = pages
        .trim()
        .parse::<u64>()
        .ok()
        .filter(|&count| count != 0)
        .ok_or_else(|| IngestError::invalid("missing PDF page count"))?;
    bound(count, limits.max_pdf_pages, "max_pdf_pages")?;
    let mut seen = 0;
    for line in geometry.lines() {
        let Some((page, bounds)) = line.split_once("MediaBox:") else {
            continue;
        };
        if page
            .strip_prefix("Page")
            .and_then(|n| n.trim().parse::<u64>().ok())
            != Some(seen + 1)
        {
            return Err(IngestError::invalid("unexpected PDF page number"));
        }
        let coordinates: Vec<_> = bounds
            .split_ascii_whitespace()
            .map(str::parse::<f64>)
            .collect::<std::result::Result<_, _>>()
            .map_err(|_| IngestError::invalid("invalid PDF MediaBox"))?;
        let [x0, y0, x1, y1] = coordinates[..] else {
            return Err(IngestError::invalid("invalid PDF MediaBox"));
        };
        let width = ((x1 - x0).abs() * DPI / 72.0).ceil();
        let height = ((y1 - y0).abs() * DPI / 72.0).ceil();
        let pixels = width * height;
        if !pixels.is_finite() || pixels <= 0.0 {
            return Err(IngestError::invalid("invalid PDF page dimensions"));
        }
        if pixels > limits.max_ocr_pixels_per_page as f64 {
            return Err(IngestError::Limit("max_ocr_pixels_per_page"));
        }
        seen += 1;
    }
    if seen != count {
        return Err(IngestError::invalid("incomplete PDF page dimensions"));
    }
    Ok(count)
}

pub struct PdfSidecar {
    client: reqwest::Client,
    endpoint: reqwest::Url,
    limits: IngestLimits,
}

#[derive(Deserialize)]
struct OcrResponse {
    page_count: u64,
    table_count: usize,
    tables_html: Vec<String>,
}

impl PdfSidecar {
    pub fn new(config: &DoclingOcrConfig, limits: IngestLimits) -> Result<Self> {
        let mut endpoint = reqwest::Url::parse(&config.base_url)
            .map_err(|error| IngestError::invalid(error.to_string()))?;
        if !matches!(endpoint.scheme(), "http" | "https")
            || endpoint.host().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(IngestError::invalid("invalid OCR sidecar URL"));
        }
        endpoint.set_path("/extract-tables");
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(config.timeout_secs))
            .build()
            .map_err(|e| IngestError::invalid(e.to_string()))?;
        Ok(Self {
            client,
            endpoint,
            limits,
        })
    }

    pub async fn extract_tables(&self, pdf: Vec<u8>, expected_pages: u64) -> Result<String> {
        bound(
            pdf.len() as u64,
            self.limits.max_part_bytes,
            "max_part_bytes",
        )?;
        bound(expected_pages, self.limits.max_pdf_pages, "max_pdf_pages")?;
        if expected_pages == 0 || !pdf.starts_with(b"%PDF-") {
            return Err(IngestError::invalid("invalid OCR PDF"));
        }
        let part = reqwest::multipart::Part::bytes(pdf)
            .file_name("document.pdf")
            .mime_str("application/pdf")
            .map_err(|e| IngestError::invalid(e.to_string()))?;
        let response = self
            .client
            .post(self.endpoint.clone())
            .multipart(reqwest::multipart::Form::new().part("file", part))
            .send()
            .await
            .map_err(|e| IngestError::invalid(e.to_string()))?
            .error_for_status()
            .map_err(|e| IngestError::invalid(e.to_string()))?;
        if !response.status().is_success() {
            return Err(IngestError::invalid("unexpected OCR response status"));
        }
        let limit = self.limits.max_ocr_output_bytes;
        if let Some(length) = response.content_length() {
            bound(length, limit, "max_ocr_output_bytes")?;
        }
        let mut response = response;
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| IngestError::invalid(e.to_string()))?
        {
            append_chunk(&mut bytes, &chunk, limit)?;
        }
        decode_response(&bytes, expected_pages, limit)
    }
}

pub(crate) fn append_chunk(bytes: &mut Vec<u8>, chunk: &[u8], limit: u64) -> Result<()> {
    bound(
        (bytes.len() as u64).saturating_add(chunk.len() as u64),
        limit,
        "max_ocr_output_bytes",
    )?;
    bytes.extend_from_slice(chunk);
    Ok(())
}

pub(crate) fn decode_response(bytes: &[u8], expected_pages: u64, limit: u64) -> Result<String> {
    let payload: OcrResponse = serde_json::from_slice(bytes)?;
    if payload.page_count != expected_pages || payload.table_count != payload.tables_html.len() {
        return Err(IngestError::invalid("unexpected OCR page or table count"));
    }
    let mut html = String::new();
    for table in payload.tables_html {
        sanitize_table(&table, &mut html, limit)?;
    }
    Ok(html)
}

fn sanitize_table(mut source: &str, output: &mut String, limit: u64) -> Result<()> {
    while let Some((text, rest)) = source.split_once('<') {
        escape_text(text, output, limit)?;
        let Some((tag, rest)) = rest.split_once('>') else {
            escape_text(&source[text.len()..], output, limit)?;
            source = "";
            break;
        };
        let mut words = tag.split_ascii_whitespace();
        let name = words.next().unwrap_or_default().to_ascii_lowercase();
        let element = name.strip_prefix('/').unwrap_or(&name);
        if matches!(
            element,
            "table" | "thead" | "tbody" | "tfoot" | "tr" | "th" | "td" | "caption"
        ) {
            output.push('<');
            output.push_str(&name);
            if matches!(name.as_str(), "td" | "th") {
                for attr in words {
                    if let Some((key, value)) = attr.split_once('=')
                        && matches!(key, "rowspan" | "colspan")
                        && let Ok(value) = value.trim_matches(['"', '\'']).parse::<u16>()
                        && value > 0
                    {
                        output.push_str(&format!(" {key}=\"{value}\""));
                    }
                }
            }
            output.push('>');
        } else if name == "br" || name == "br/" {
            output.push_str("<br>");
        }
        source = rest;
        bound(output.len() as u64, limit, "max_ocr_output_bytes")?;
    }
    escape_text(source, output, limit)
}

fn escape_text(text: &str, output: &mut String, limit: u64) -> Result<()> {
    let extra = text.bytes().filter(|b| matches!(b, b'<' | b'>')).count() as u64 * 3;
    bound(
        output.len() as u64 + text.len() as u64 + extra,
        limit,
        "max_ocr_output_bytes",
    )?;
    for c in text.chars() {
        match c {
            '<' => output.push_str("&lt;"),
            '>' => output.push_str("&gt;"),
            c => output.push(c),
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "pdf_sidecar_tests.rs"]
mod tests;
