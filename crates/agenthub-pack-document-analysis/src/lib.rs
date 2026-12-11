//! Official `document-analysis` capability pack: workbook, XML, and PDF normalizers + Docling hook.

pub mod pdf_sidecar;
pub mod workbook_normalizer;
pub mod xml_normalizer;

use std::sync::Arc;

use agenthub_core::config::{DoclingOcrConfig, IngestConfig, IngestLimits};
use agenthub_ingest::{NormalizerRegistry, PostIngestHook};

pub use agenthub_ingest::{IngestError, Result, limits};

pub const PACK_ID: &str = "document-analysis";

pub fn register_normalizers(reg: &mut NormalizerRegistry) -> Result<()> {
    reg.register(Arc::new(workbook_normalizer::WorkbookNormalizer))?;
    reg.register(Arc::new(xml_normalizer::XmlNormalizer))?;
    reg.register(Arc::new(pdf_sidecar::PdfSplitNormalizer))?;
    Ok(())
}

pub fn post_ingest_hooks(ingest: &IngestConfig) -> Vec<Arc<dyn PostIngestHook>> {
    let Some(url) = ingest.docling_url.as_ref().filter(|u| !u.trim().is_empty()) else {
        return Vec::new();
    };
    let ocr = DoclingOcrConfig {
        enabled: true,
        base_url: url.clone(),
        timeout_secs: limits::DEFAULT_OCR_TIMEOUT_SECS,
    };
    vec![Arc::new(pdf_sidecar::DoclingHook::new(
        ocr,
        IngestLimits::default(),
    ))]
}

pub fn post_ingest_hooks_with_ocr(
    docling: &DoclingOcrConfig,
    ingest: &IngestConfig,
    ingest_limits: &IngestLimits,
) -> Vec<Arc<dyn PostIngestHook>> {
    if let Some(url) = ingest.docling_url.as_ref().filter(|u| !u.trim().is_empty()) {
        let ocr = DoclingOcrConfig {
            enabled: true,
            base_url: url.clone(),
            timeout_secs: docling.timeout_secs,
        };
        return vec![Arc::new(pdf_sidecar::DoclingHook::new(
            ocr,
            ingest_limits.clone(),
        ))];
    }
    if docling.enabled {
        return vec![Arc::new(pdf_sidecar::DoclingHook::new(
            docling.clone(),
            ingest_limits.clone(),
        ))];
    }
    Vec::new()
}
