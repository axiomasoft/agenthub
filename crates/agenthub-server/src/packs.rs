use std::sync::Arc;

use agenthub_core::config::{AgentHubConfig, CapabilityPackConfig};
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

pub fn is_pack_compiled(pack_id: &str) -> bool {
    pack_id != "document-analysis" || compiled_packs().contains(&pack_id)
}

pub fn is_pack_available(cfg: &AgentHubConfig, pack_id: &str) -> bool {
    cfg.capability_packs.get(pack_id).is_some_and(|p| p.enabled) && is_pack_compiled(pack_id)
}

pub fn pack_version(pack: &CapabilityPackConfig) -> String {
    pack.manifest
        .as_ref()
        .and_then(|p| std::fs::read_to_string(p).ok())
        .and_then(|raw| toml::from_str::<toml::Value>(&raw).ok())
        .and_then(|v| {
            v.get("version")
                .and_then(|ver| ver.as_str())
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "1.1.0".to_owned())
}

pub fn enabled_ingest_packs(cfg: &AgentHubConfig) -> Vec<String> {
    cfg.capability_packs
        .iter()
        .filter(|(id, pack)| pack.enabled && is_pack_compiled(id))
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
        Ok(reg)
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
