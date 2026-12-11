use std::sync::Arc;

use agenthub_core::config::AgentHubConfig;
use agenthub_ingest::{IngestError, NormalizerRegistry, PostIngestHook};

pub fn compiled_packs() -> &'static [&'static str] {
    #[cfg(feature = "pack-document-analysis")]
    {
        &[agenthub_pack_document_analysis::PACK_ID]
    }
    #[cfg(not(feature = "pack-document-analysis"))]
    {
        &[]
    }
}

pub fn enabled_ingest_packs(cfg: &AgentHubConfig) -> Vec<String> {
    cfg.capability_packs
        .iter()
        .filter(|(_, pack)| pack.enabled)
        .map(|(id, _)| id.clone())
        .collect()
}

pub fn normalizer_registry(enabled_packs: &[String]) -> Result<NormalizerRegistry, IngestError> {
    #[cfg(feature = "pack-document-analysis")]
    {
        let mut reg = NormalizerRegistry::default();
        if enabled_packs
            .iter()
            .any(|p| p == agenthub_pack_document_analysis::PACK_ID)
        {
            agenthub_pack_document_analysis::register_normalizers(&mut reg)?;
        }
        return Ok(reg);
    }
    #[cfg(not(feature = "pack-document-analysis"))]
    {
        let _ = enabled_packs;
        Ok(NormalizerRegistry::default())
    }
}

pub fn post_ingest_hooks(cfg: &AgentHubConfig) -> Vec<Arc<dyn PostIngestHook>> {
    #[cfg(feature = "pack-document-analysis")]
    {
        let enabled = enabled_ingest_packs(cfg);
        if enabled
            .iter()
            .any(|p| p == agenthub_pack_document_analysis::PACK_ID)
        {
            return agenthub_pack_document_analysis::post_ingest_hooks_with_ocr(
                &cfg.docling_ocr,
                &cfg.ingest,
                &cfg.ingest_limits,
            );
        }
    }
    let _ = cfg;
    Vec::new()
}
