//! Generic versioned preset loader and validation.

use std::{collections::BTreeSet, fs, path::Path};

use rust_decimal::Decimal;

use crate::{
    decimal::BoundedDecimal,
    errors::DomainError,
    models::AgentPreset,
    preset_compiler::is_slug,
    validation::validate_json_schema,
};

pub struct PresetLoader;

impl PresetLoader {
    /// Parse and validate a single TOML preset definition.
    pub fn parse_toml(raw: &str) -> Result<AgentPreset, DomainError> {
        let preset: AgentPreset = toml::from_str(raw)
            .map_err(|err| DomainError::InvalidRequest(format!("invalid preset TOML: {err}")))?;
        Self::validate(&preset)?;
        Ok(preset)
    }

    /// Validate preset metadata, optional inline JSON schema, and methodology bounds.
    pub fn validate(preset: &AgentPreset) -> Result<(), DomainError> {
        if !is_slug(&preset.slug) {
            return Err(DomainError::InvalidRequest("invalid preset slug".into()));
        }
        if preset.version < 1 {
            return Err(DomainError::InvalidRequest(
                "preset version must be >= 1".into(),
            ));
        }
        if preset.system_prompt.trim().is_empty() {
            return Err(DomainError::InvalidRequest(
                "preset system_prompt must not be empty".into(),
            ));
        }
        if let Some(schema) = &preset.default_json_schema {
            validate_json_schema(schema)?;
        }
        if let Some(methodology) = &preset.methodology_config {
            if methodology.version.trim().is_empty() {
                return Err(DomainError::InvalidRequest(
                    "methodology version must not be empty".into(),
                ));
            }
            if methodology.rounding_scale > 7 {
                return Err(DomainError::InvalidRequest(
                    "methodology rounding_scale must be <= 7".into(),
                ));
            }
            for decimal in [
                methodology.line_tolerance,
                methodology.section_tolerance,
                methodology.vat_rate,
            ] {
                BoundedDecimal::from_decimal(decimal)?;
                if decimal < Decimal::ZERO {
                    return Err(DomainError::InvalidRequest(
                        "methodology decimal parameters must be non-negative".into(),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Load all `.toml` presets from a directory ordered deterministically by `(slug, version)`.
    pub fn load_dir(dir: &Path) -> Result<Vec<AgentPreset>, DomainError> {
        let entries = fs::read_dir(dir)
            .map_err(|err| DomainError::InvalidRequest(format!("cannot read presets dir: {err}")))?;
        let mut presets = Vec::new();
        let mut seen = BTreeSet::new();
        for entry in entries {
            let entry = entry.map_err(|err| {
                DomainError::InvalidRequest(format!("preset directory error: {err}"))
            })?;
            let path = entry.path();
            if path.extension().and_then(|ext| ext.to_str()) != Some("toml") {
                continue;
            }
            let raw = fs::read_to_string(&path).map_err(|err| {
                DomainError::InvalidRequest(format!("cannot read preset {}: {err}", path.display()))
            })?;
            let preset = Self::parse_toml(&raw)?;
            if !seen.insert((preset.slug.clone(), preset.version)) {
                return Err(DomainError::InvalidRequest(format!(
                    "duplicate preset version {}:v{}",
                    preset.slug, preset.version
                )));
            }
            presets.push(preset);
        }
        presets.sort_by(|a, b| a.slug.cmp(&b.slug).then_with(|| a.version.cmp(&b.version)));
        Ok(presets)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_versioned_preset_toml_and_rejects_duplicates() -> Result<(), Box<dyn std::error::Error>>
    {
        let dir =
            std::env::temp_dir().join(format!("agenthub_preset_loader_{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir)?;
        let v1 = r#"
slug = "doc-auditor"
version = 1
title = "Auditor v1"
reasoning_effort = "high"
max_reasoning_effort = "xhigh"
sandbox_policy = "doc_read"
allowed_tools = ["view_file"]
system_prompt = "Audit."
[preferred_models]
codex = "gpt-6.1-sol"
[methodology_config]
version = "v1"
rounding_scale = 2
line_tolerance = "0.02"
section_tolerance = "0.05"
vat_rate = "0.20"
"#;
        let v2 = v1.replace("version = 1", "version = 2");
        fs::write(dir.join("v2.toml"), &v2)?;
        fs::write(dir.join("v1.toml"), v1)?;

        let loaded = PresetLoader::load_dir(&dir)?;
        assert_eq!(loaded.len(), 2);
        assert_eq!((loaded[0].version, loaded[1].version), (1, 2));

        fs::write(dir.join("dup.toml"), v1)?;
        assert!(PresetLoader::load_dir(&dir).is_err());
        let _ = fs::remove_dir_all(&dir);
        Ok(())
    }
}
