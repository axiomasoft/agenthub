use agenthub_core::{
    BoundedDecimal, PresetLoader,
    config::{AgentHubConfig, CgroupMode},
    models::{ProviderKind, ReasoningEffort, SandboxPolicy, ValidatorSpec},
    validation::{CompiledJsonSchemaValidator, ResponseValidator},
};
use serde_json::json;

#[test]
fn catalog_tariffs_require_plain_decimal_strings_and_normalize_trailing_zeros() {
    use agenthub_core::config::HttpPricing;
    use serde_json::json;

    let mut value = json!({
        "currency":"USD",
        "input_per_million_usd":"01.000000000",
        "cached_input_per_million_usd":"0.0000000",
        "output_per_million_usd":"0.000001000"
    });
    assert_eq!(
        HttpPricing::from_catalog(&value).and_then(|price| serde_json::to_value(price).ok()),
        Some(json!({
            "input_per_million_usd":"1",
            "cached_input_per_million_usd":"0",
            "output_per_million_usd":"0.000001"
        }))
    );

    for invalid in [
        json!("n/a"),
        json!("0.0000001"),
        json!("1000000.000001"),
        json!("1e0"),
        json!("1_000"),
        json!("+1"),
        json!("-0"),
        json!("1."),
        json!(".1"),
        json!(1),
    ] {
        value["input_per_million_usd"] = invalid;
        assert!(HttpPricing::from_catalog(&value).is_none(), "{value}");
    }
}

const EXAMPLE_CONFIG: &str = include_str!("../../../config/agenthub.example.toml");

#[test]
fn example_config_deserializes_with_all_limits() -> Result<(), toml::de::Error> {
    let config: AgentHubConfig = toml::from_str(EXAMPLE_CONFIG)?;

    assert!(config.server.bind_addr.ip().is_loopback());
    assert_eq!(config.sandbox.cgroup_mode, CgroupMode::StrictV2);
    assert_eq!(config.cli_bundles.len(), 5);
    assert!(config.cli_bundles[&ProviderKind::Codex].enabled);
    assert!(config.cli_bundles[&ProviderKind::Grok].enabled);
    assert_eq!(config.http_pricing.len(), 2);
    assert_eq!(config.http_fallbacks.len(), 2);

    let server = &config.server;
    assert_eq!(server.shutdown_grace_secs, 30);
    assert_eq!(server.max_request_body_bytes, 115_343_360);
    assert_eq!(server.max_concurrent_workers, 32);

    let database = &config.database;
    assert_eq!(database.max_connections, 20);
    assert_eq!(database.acquire_timeout_secs, 5);
    assert_eq!(database.lock_timeout_ms, 2_000);

    let sandbox = &config.sandbox;
    assert_eq!(sandbox.ingest_memory_max_bytes, 536_870_912);
    assert_eq!(sandbox.ingest_pids_max, 32);
    assert_eq!(sandbox.attempt_memory_max_bytes, 2_147_483_648);
    assert_eq!(sandbox.attempt_pids_max, 128);
    assert_eq!(sandbox.scratch_tmpfs_bytes, 268_435_456);
    assert_eq!(sandbox.max_result_artifact_bytes, 16_777_216);

    let leases = &config.leases;
    assert_eq!(leases.ttl_secs, 30);
    assert_eq!(leases.heartbeat_interval_secs, 10);
    assert_eq!(leases.reaper_interval_secs, 5);

    let scheduler = &config.scheduler;
    assert_eq!(scheduler.max_5h_utilization, 0.94);
    assert_eq!(scheduler.max_7d_utilization, 0.96);
    assert_eq!(scheduler.weight_7d, 0.65);
    assert_eq!(scheduler.weight_5h, 0.35);
    assert_eq!(scheduler.urgency_cap, 3.5);
    assert_eq!(scheduler.min_tau_7d, 0.02);
    assert_eq!(scheduler.min_tau_5h, 0.05);
    assert_eq!(scheduler.beta_warm, 1.0);
    assert_eq!(scheduler.unknown_window_assumed_remaining, 0.5);
    assert_eq!(scheduler.warm_worker_idle_ttl_secs, 300);

    let timeouts = &config.timeouts;
    assert_eq!(timeouts.upload_timeout_secs, 120);
    assert_eq!(timeouts.queue_wait_timeout_secs, 60);
    assert_eq!(timeouts.spawn_timeout_secs, 10);
    assert_eq!(timeouts.handshake_timeout_secs, 15);
    assert_eq!(timeouts.idle_no_progress_timeout_secs, 180);
    assert_eq!(timeouts.job_deadline_secs, 480);
    assert_eq!(timeouts.ingest_timeout_secs, 60);
    assert_eq!(timeouts.probe_rpc_timeout_secs, 10);

    let ingest_limits = &config.ingest_limits;
    assert_eq!(ingest_limits.max_total_upload_bytes, 104_857_600);
    assert_eq!(ingest_limits.max_part_bytes, 52_428_800);
    assert_eq!(ingest_limits.max_files, 32);
    assert_eq!(ingest_limits.max_parts, 48);
    assert_eq!(ingest_limits.max_concurrent_uploads_per_tenant, 4);
    assert_eq!(ingest_limits.max_zip_entries, 2_000);
    assert_eq!(ingest_limits.max_zip_entry_uncompressed_bytes, 33_554_432);
    assert_eq!(ingest_limits.max_zip_total_uncompressed_bytes, 134_217_728);
    assert_eq!(ingest_limits.max_zip_compression_ratio, 100);
    assert_eq!(ingest_limits.max_xlsx_compression_ratio, 500);
    assert_eq!(ingest_limits.max_sheets, 64);
    assert_eq!(ingest_limits.max_rows_per_sheet, 50_000);
    assert_eq!(ingest_limits.max_cols_per_sheet, 256);
    assert_eq!(ingest_limits.max_cells_per_workbook, 500_000);
    assert_eq!(ingest_limits.max_shared_strings_bytes, 33_554_432);
    assert_eq!(ingest_limits.max_ole_file_bytes, 33_554_432);
    assert_eq!(ingest_limits.max_ole_streams, 256);
    assert_eq!(ingest_limits.max_xml_depth, 64);
    assert_eq!(ingest_limits.max_xml_nodes, 500_000);
    assert_eq!(ingest_limits.max_xml_attrs_per_node, 128);
    assert_eq!(ingest_limits.max_xml_text_bytes, 67_108_864);
    assert_eq!(ingest_limits.max_schema_bytes, 262_144);
    assert_eq!(ingest_limits.max_pdf_pages, 200);
    assert_eq!(ingest_limits.max_ocr_pixels_per_page, 25_000_000);
    assert_eq!(ingest_limits.max_ocr_output_bytes, 33_554_432);

    assert_eq!(config.docling_ocr.timeout_secs, 120);

    let webhooks = &config.webhooks;
    assert_eq!(webhooks.worker_poll_interval_secs, 2);
    assert_eq!(webhooks.batch_size, 20);
    assert_eq!(webhooks.claim_ttl_secs, 60);
    assert_eq!(webhooks.request_timeout_secs, 10);
    assert_eq!(webhooks.max_attempts, 6);
    assert!(!webhooks.allow_private_destinations);
    assert!(!webhooks.allow_http_for_private);
    assert!(webhooks.allowed_internal_hosts.is_empty());
    assert!(webhooks.custom_ca_bundle_path.is_none());

    let retention = &config.retention;
    assert_eq!(retention.orphan_runtime_max_age_secs, 3_600);
    assert_eq!(retention.uploads_ttl_hours, 24);
    assert_eq!(retention.files_ttl_hours, 24);
    assert_eq!(retention.results_ttl_hours, 24);
    assert_eq!(retention.auth_sessions_ttl_hours, 24);
    assert_eq!(retention.webhook_delivered_ttl_days, 7);
    assert_eq!(retention.webhook_dead_letter_ttl_days, 30);
    assert_eq!(retention.job_metadata_ttl_days, 90);
    assert!(retention.cleanup_after_job_completion);
    assert_eq!(retention.retention_poll_interval_secs, 30);

    for (fallback, max_context_tokens) in config.http_fallbacks.iter().zip([64_000, 128_000]) {
        assert_eq!(fallback.max_context_tokens, max_context_tokens);
        assert_eq!(fallback.timeout_secs, 120);
        assert!(config.http_pricing.contains_key(&fallback.default_model));
    }
    Ok(())
}

#[test]
fn docker_config_deserializes_with_declarative_client() -> Result<(), toml::de::Error> {
    let config: AgentHubConfig =
        toml::from_str(include_str!("../../../config/agenthub.docker.toml"))?;
    assert!(config.server.admin_allow_loopback);
    assert_eq!(config.server.max_concurrent_workers, 32);
    assert_eq!(config.sandbox.cgroup_mode, CgroupMode::FallbackProcessGroup);
    assert!(config.retention.cleanup_after_job_completion);
    assert_eq!(config.webhooks.worker_poll_interval_secs, 15);
    assert!(config.webhooks.allow_private_destinations);
    assert!(config.webhooks.allow_http_for_private);
    assert!(config.webhooks.allowed_internal_hosts.is_empty());
    assert!(config.webhooks.custom_ca_bundle_path.is_none());
    assert_eq!(config.api_clients.len(), 1);
    assert_eq!(config.api_clients[0].key_id, "local-dev");
    assert!(config.cli_bundles[&ProviderKind::Grok].enabled);
    Ok(())
}

#[test]
fn core_and_pack_images_ship_matching_configuration() -> Result<(), Box<dyn std::error::Error>> {
    let core: AgentHubConfig = toml::from_str(EXAMPLE_CONFIG)?;
    assert!(core.capability_packs.is_empty());

    let fragment = include_str!("../../../packs/document-analysis/agenthub.toml");
    let image: AgentHubConfig = toml::from_str(&format!("{EXAMPLE_CONFIG}{fragment}"))?;
    let compose: AgentHubConfig =
        toml::from_str(include_str!("../../../config/agenthub.docker.toml"))?;
    assert_eq!(image.capability_packs, compose.capability_packs);
    let pack = &image.capability_packs["document-analysis"];
    assert!(pack.enabled && pack.required);
    let manifest: toml::Value =
        toml::from_str(include_str!("../../../packs/document-analysis/pack.toml"))?;
    assert_eq!(
        serde_json::to_value(&pack.requires_binaries)?,
        serde_json::to_value(&manifest["requires_binaries"])?
    );
    assert_eq!(
        serde_json::to_value(&pack.sandbox_policies)?,
        serde_json::to_value(&manifest["sandbox_policies"])?
    );
    Ok(())
}

#[test]
fn cli_account_slot_limit_is_optional_and_bounded() -> Result<(), toml::de::Error> {
    use agenthub_core::config::DeclarativeAccountConfig;
    let account = "email_label = 'fixture'\nprovider = 'codex'\n";
    let parse =
        |extra: &str| toml::from_str::<DeclarativeAccountConfig>(&format!("{account}{extra}"));
    assert_eq!(parse("")?.max_concurrency, None);
    for limit in 1..=8 {
        assert_eq!(
            parse(&format!("max_concurrency = {limit}"))?.max_concurrency,
            Some(limit)
        );
    }
    for invalid in ["-1", "0", "9", "1.5", "'2'"] {
        assert!(
            parse(&format!("max_concurrency = {invalid}")).is_err(),
            "{invalid}"
        );
    }
    Ok(())
}

#[test]
fn server_config_validates_positive_max_concurrent_workers() -> Result<(), toml::de::Error> {
    let with_custom = EXAMPLE_CONFIG.replace(
        "max_request_body_bytes = 115343360",
        "max_request_body_bytes = 115343360\nmax_concurrent_workers = 64",
    );
    let parsed: AgentHubConfig = toml::from_str(&with_custom)?;
    assert_eq!(parsed.server.max_concurrent_workers, 64);

    let with_zero = EXAMPLE_CONFIG.replace(
        "max_request_body_bytes = 115343360",
        "max_request_body_bytes = 115343360\nmax_concurrent_workers = 0",
    );
    assert!(toml::from_str::<AgentHubConfig>(&with_zero).is_err());
    Ok(())
}

#[test]
fn seed_presets_deserialize_with_prompts_and_methodology() -> Result<(), Box<dyn std::error::Error>>
{
    let presets = [
        (
            include_str!("../../../config/seed_presets/structured-document-extractor.toml"),
            "structured-document-extractor",
            true,
        ),
        (
            include_str!("../../../config/seed_presets/code-architect.toml"),
            "code-architect",
            false,
        ),
    ];

    for (source, slug, is_extractor) in presets {
        let preset = PresetLoader::parse_toml(source)?;
        assert_eq!(preset.slug, slug);
        assert!(!preset.system_prompt.trim().is_empty(), "{slug}");
        assert_eq!(preset.sandbox_policy, SandboxPolicy::DocRead);
        assert_eq!(preset.reasoning_effort, ReasoningEffort::High);
        assert_eq!(preset.max_repair_turns, u8::from(is_extractor));

        if is_extractor {
            assert_eq!(preset.max_reasoning_effort, ReasoningEffort::XHigh);
            assert_eq!(preset.skills_enabled, ["workspace-document-tools"]);
            assert_eq!(preset.capability_packs, ["document-analysis"]);
            assert_eq!(preset.validators, [ValidatorSpec::JsonSchema]);
        } else {
            assert!(preset.validators.is_empty());
            assert_eq!(preset.max_reasoning_effort, ReasoningEffort::Max);
        }
    }

    assert!(BoundedDecimal::parse("100.1234567").is_ok());
    assert!(BoundedDecimal::parse("100.12345678").is_err());

    let result_schema = json!({
        "type": "object",
        "required": ["summary"],
        "additionalProperties": false,
        "properties": {
            "summary": {
                "type": "object",
                "required": ["recalculated_vat"],
                "additionalProperties": false,
                "properties": {
                    "recalculated_vat": {"type": "string", "pattern": "^-?[0-9]{1,15}(\\.[0-9]{1,7})?$"}
                }
            }
        }
    });
    let result_validator = CompiledJsonSchemaValidator::compile(&result_schema)?;
    let valid_result = json!({
        "summary": {
            "recalculated_vat": "20.0246913"
        }
    });
    assert!(result_validator.validate(&valid_result.to_string()).is_ok());
    let mut too_precise = valid_result;
    too_precise["summary"]["recalculated_vat"] = json!("20.02469134");
    assert!(result_validator.validate(&too_precise.to_string()).is_err());

    let schema = json!({
        "type": "object",
        "required": ["total"],
        "additionalProperties": false,
        "properties": {"total": {"type": "string", "pattern": "^-?[0-9]{1,15}(\\.[0-9]{1,7})?$"}}
    });
    let validator = CompiledJsonSchemaValidator::compile(&schema)?;
    assert!(validator.validate(r#"{"total":"42.1234567"}"#).is_ok());
    Ok(())
}
