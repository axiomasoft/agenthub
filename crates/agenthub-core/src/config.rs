use std::{
    collections::HashMap,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::models::{ContractTier, ProviderKind, ReasoningEffort};
pub use crate::pamws::SchedulerConfig;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentHubConfig {
    pub server: ServerConfig,
    pub database: DatabaseConfig,
    pub storage: StorageConfig,
    pub sandbox: SandboxConfig,
    pub cli_bundles: HashMap<ProviderKind, CliBundleConfig>,
    pub leases: LeaseConfig,
    #[serde(default)]
    pub scheduler: SchedulerConfig,
    pub timeouts: TimeoutConfig,
    pub ingest_limits: IngestLimits,
    pub docling_ocr: DoclingOcrConfig,
    pub webhooks: WebhookConfig,
    pub retention: RetentionConfig,
    pub http_pricing: HashMap<String, HttpPricing>,
    pub http_fallbacks: Vec<HttpFallbackConfig>,
    #[serde(default)]
    pub api_clients: Vec<DeclarativeClientConfig>,
    #[serde(default)]
    pub accounts: Vec<DeclarativeAccountConfig>,
    #[serde(default)]
    pub provider_models: Vec<crate::models::ProviderModel>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    pub bind_addr: SocketAddr,
    pub node_id: String,
    pub shutdown_grace_secs: u64,
    #[serde(default)]
    pub admin_proxy_ip: Option<IpAddr>,
    #[serde(default)]
    pub admin_allow_loopback: bool,
    #[serde(default)]
    pub mcp_allowed_origins: Vec<String>,
    pub admin_allowed_origins: Vec<String>,
    pub admin_token_secret_ref: String,
    pub client_key_pepper_secret_ref: String,
    pub max_request_body_bytes: u64,
    #[serde(
        default = "default_max_concurrent_workers",
        deserialize_with = "deserialize_positive_usize"
    )]
    pub max_concurrent_workers: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatabaseConfig {
    pub url_env: String,
    pub max_connections: u64,
    pub acquire_timeout_secs: u64,
    pub lock_timeout_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    pub data_root: PathBuf,
    pub profiles_dir: PathBuf,
    pub uploads_dir: PathBuf,
    pub files_dir: PathBuf,
    pub staging_dir: PathBuf,
    pub snapshots_dir: PathBuf,
    pub runtime_dir: PathBuf,
    pub results_dir: PathBuf,
    pub locks_dir: PathBuf,
    pub seed_presets_dir: PathBuf,
    pub schemas_dir: PathBuf,
    pub skills_root_dir: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SandboxConfig {
    pub bwrap_bin: PathBuf,
    pub cgroup_mode: CgroupMode,
    pub cgroup_root: PathBuf,
    pub ingest_memory_max_bytes: u64,
    pub ingest_pids_max: u64,
    pub attempt_memory_max_bytes: u64,
    pub attempt_pids_max: u64,
    pub scratch_tmpfs_bytes: u64,
    pub max_result_artifact_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CgroupMode {
    #[serde(rename = "strict_v2")]
    StrictV2,
    #[serde(rename = "fallback_pgroup")]
    FallbackProcessGroup,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CliBundleConfig {
    pub enabled: bool,
    pub bundle_dir: PathBuf,
    pub entrypoint_rel: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseConfig {
    pub ttl_secs: u64,
    pub heartbeat_interval_secs: u64,
    pub reaper_interval_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeoutConfig {
    pub upload_timeout_secs: u64,
    pub queue_wait_timeout_secs: u64,
    pub spawn_timeout_secs: u64,
    pub handshake_timeout_secs: u64,
    pub idle_no_progress_timeout_secs: u64,
    pub job_deadline_secs: u64,
    pub ingest_timeout_secs: u64,
    pub probe_rpc_timeout_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestLimits {
    pub max_total_upload_bytes: u64,
    pub max_part_bytes: u64,
    pub max_files: u64,
    pub max_parts: u64,
    pub max_concurrent_uploads_per_tenant: u64,
    pub max_zip_entries: u64,
    pub max_zip_entry_uncompressed_bytes: u64,
    pub max_zip_total_uncompressed_bytes: u64,
    pub max_zip_compression_ratio: u64,
    #[serde(default = "default_max_xlsx_compression_ratio")]
    pub max_xlsx_compression_ratio: u64,
    pub max_sheets: u64,
    pub max_rows_per_sheet: u64,
    pub max_cols_per_sheet: u64,
    pub max_cells_per_workbook: u64,
    pub max_shared_strings_bytes: u64,
    pub max_ole_file_bytes: u64,
    pub max_ole_streams: u64,
    pub max_xml_depth: u64,
    pub max_xml_nodes: u64,
    pub max_xml_attrs_per_node: u64,
    pub max_xml_text_bytes: u64,
    pub max_schema_bytes: u64,
    pub max_pdf_pages: u64,
    pub max_ocr_pixels_per_page: u64,
    pub max_ocr_output_bytes: u64,
}

impl Default for IngestLimits {
    fn default() -> Self {
        const MIB: u64 = 1024 * 1024;
        Self {
            max_total_upload_bytes: 100 * MIB,
            max_part_bytes: 50 * MIB,
            max_files: 32,
            max_parts: 48,
            max_concurrent_uploads_per_tenant: 4,
            max_zip_entries: 2_000,
            max_zip_entry_uncompressed_bytes: 32 * MIB,
            max_zip_total_uncompressed_bytes: 128 * MIB,
            max_zip_compression_ratio: 100,
            max_xlsx_compression_ratio: default_max_xlsx_compression_ratio(),
            max_sheets: 64,
            max_rows_per_sheet: 50_000,
            max_cols_per_sheet: 256,
            max_cells_per_workbook: 500_000,
            max_shared_strings_bytes: 32 * MIB,
            max_ole_file_bytes: 32 * MIB,
            max_ole_streams: 256,
            max_xml_depth: 64,
            max_xml_nodes: 500_000,
            max_xml_attrs_per_node: 128,
            max_xml_text_bytes: 64 * MIB,
            max_schema_bytes: 256 * 1024,
            max_pdf_pages: 200,
            max_ocr_pixels_per_page: 25_000_000,
            max_ocr_output_bytes: 32 * MIB,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoclingOcrConfig {
    pub enabled: bool,
    pub base_url: String,
    pub timeout_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebhookConfig {
    pub worker_poll_interval_secs: u64,
    pub batch_size: u64,
    pub claim_ttl_secs: u64,
    pub request_timeout_secs: u64,
    pub max_attempts: u64,
    pub allowed_host_suffixes: Vec<String>,
    #[serde(default)]
    pub allow_private_destinations: bool,
    #[serde(default)]
    pub allow_http_for_private: bool,
    #[serde(default)]
    pub allowed_internal_hosts: Vec<String>,
    #[serde(default)]
    pub custom_ca_bundle_path: Option<PathBuf>,
}

impl Default for WebhookConfig {
    fn default() -> Self {
        Self {
            worker_poll_interval_secs: 15,
            batch_size: 20,
            claim_ttl_secs: 60,
            request_timeout_secs: 10,
            max_attempts: 6,
            allowed_host_suffixes: Vec::new(),
            allow_private_destinations: false,
            allow_http_for_private: false,
            allowed_internal_hosts: Vec::new(),
            custom_ca_bundle_path: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetentionConfig {
    pub orphan_runtime_max_age_secs: u64,
    pub uploads_ttl_hours: u64,
    pub files_ttl_hours: u64,
    pub results_ttl_hours: u64,
    pub auth_sessions_ttl_hours: u64,
    pub webhook_delivered_ttl_days: u64,
    pub webhook_dead_letter_ttl_days: u64,
    pub job_metadata_ttl_days: u64,
    #[serde(default = "default_true")]
    pub cleanup_after_job_completion: bool,
    #[serde(default = "default_retention_poll_secs")]
    pub retention_poll_interval_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeclarativeClientConfig {
    pub key_id: String,
    pub secret_ref: String,
    #[serde(default)]
    pub tenant_id: Option<uuid::Uuid>,
    pub label: String,
    #[serde(default = "default_client_scopes")]
    pub scopes: Vec<String>,
    #[serde(default = "default_max_concurrent_jobs")]
    pub max_concurrent_jobs: i32,
    #[serde(default = "default_max_cost_usd", with = "rust_decimal::serde::str")]
    pub max_cost_usd_per_job: Decimal,
    #[serde(default = "default_true")]
    pub allow_external_egress: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeclarativeAccountConfig {
    pub email_label: String,
    pub provider: ProviderKind,
    #[serde(default = "default_contract_tier")]
    pub contract_tier: ContractTier,
    #[serde(default)]
    pub owner_tenant_id: Option<uuid::Uuid>,
    #[serde(default)]
    pub owner_client_key_id: Option<String>,
    #[serde(default)]
    pub allowed_tenants: Vec<uuid::Uuid>,
    #[serde(default)]
    pub allow_shared_tenants: bool,
    #[serde(default = "default_true")]
    pub allow_auto_failover_on_429: bool,
    #[serde(default)]
    pub allow_background_probe: bool,
    #[serde(default = "default_true")]
    pub allow_external_data_egress: bool,
    #[serde(default = "default_quota_scope")]
    pub quota_scope_id: String,
    #[serde(default)]
    pub allowed_models: Vec<String>,
    #[serde(default)]
    pub denied_models: Vec<String>,
    #[serde(default)]
    pub max_reasoning_effort: Option<ReasoningEffort>,
    #[serde(default, deserialize_with = "deserialize_account_max_concurrency")]
    pub max_concurrency: Option<u32>,
}

fn default_true() -> bool {
    true
}

fn default_max_xlsx_compression_ratio() -> u64 {
    500
}

fn default_max_concurrent_workers() -> usize {
    32
}

fn deserialize_positive_usize<'de, D>(deserializer: D) -> Result<usize, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = usize::deserialize(deserializer)?;
    if value == 0 {
        return Err(serde::de::Error::custom(
            "max_concurrent_workers must be >= 1",
        ));
    }
    Ok(value)
}

fn deserialize_account_max_concurrency<'de, D>(deserializer: D) -> Result<Option<u32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<u32>::deserialize(deserializer)?;
    if let Some(v) = value
        && !(1..=8).contains(&v)
    {
        return Err(serde::de::Error::custom(
            "account max_concurrency must be between 1 and 8",
        ));
    }
    Ok(value)
}

fn default_retention_poll_secs() -> u64 {
    30
}

fn default_client_scopes() -> Vec<String> {
    [
        "chat:write",
        "documents:analyze",
        "files:read",
        "files:write",
        "jobs:read",
        "jobs:cancel",
        "webhooks:manage",
        "mcp:invoke",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect()
}

fn default_max_concurrent_jobs() -> i32 {
    8
}

fn default_max_cost_usd() -> Decimal {
    Decimal::new(500, 2)
}

fn default_contract_tier() -> ContractTier {
    ContractTier::PersonalSubscription
}

fn default_quota_scope() -> String {
    "default".into()
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpPricing {
    #[serde(with = "rust_decimal::serde::str")]
    pub input_per_million_usd: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub cached_input_per_million_usd: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub output_per_million_usd: Decimal,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "rust_decimal::serde::str_option"
    )]
    pub cache_write_30m_per_million_usd: Option<Decimal>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "rust_decimal::serde::str_option"
    )]
    pub cache_write_12h_per_million_usd: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub long_context_threshold_tokens: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "rust_decimal::serde::str_option"
    )]
    pub long_context_input_multiplier: Option<Decimal>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "rust_decimal::serde::str_option"
    )]
    pub long_context_output_multiplier: Option<Decimal>,
}

pub const DEFAULT_LONG_CONTEXT_THRESHOLD_TOKENS: u64 = 272_000;

impl HttpPricing {
    /// The catalog contract is a positive USD tariff with bounded decimal rates.
    pub fn from_catalog(value: &serde_json::Value) -> Option<Self> {
        if value.get("currency").is_some_and(|v| v != "USD") {
            return None;
        }
        let max_multiplier = Decimal::from(100);
        let rate = |key| parse_catalog_rate(value.get(key)?.as_str()?);
        let optional_rate = |key| -> Option<Option<Decimal>> {
            match value.get(key) {
                None | Some(serde_json::Value::Null) => Some(None),
                Some(v) => Some(Some(parse_catalog_rate(v.as_str()?)?)),
            }
        };
        let optional_multiplier = |key| -> Option<Option<Decimal>> {
            match value.get(key) {
                None | Some(serde_json::Value::Null) => Some(None),
                Some(v) => {
                    let mult = parse_catalog_rate(v.as_str()?)?;
                    (mult > Decimal::ZERO && mult <= max_multiplier).then_some(Some(mult))
                }
            }
        };
        let long_context_input_multiplier = optional_multiplier("long_context_input_multiplier")?;
        let long_context_output_multiplier = optional_multiplier("long_context_output_multiplier")?;
        let mut long_context_threshold_tokens = match value.get("long_context_threshold_tokens") {
            None | Some(serde_json::Value::Null) => None,
            Some(v) => Some(v.as_u64().filter(|&n| n > 0)?),
        };
        if long_context_threshold_tokens.is_none()
            && (long_context_input_multiplier.is_some_and(|m| m != Decimal::ONE)
                || long_context_output_multiplier.is_some_and(|m| m != Decimal::ONE))
        {
            long_context_threshold_tokens = Some(DEFAULT_LONG_CONTEXT_THRESHOLD_TOKENS);
        }
        let pricing = Self {
            input_per_million_usd: rate("input_per_million_usd")?,
            cached_input_per_million_usd: rate("cached_input_per_million_usd")?,
            output_per_million_usd: rate("output_per_million_usd")?,
            cache_write_30m_per_million_usd: optional_rate("cache_write_30m_per_million_usd")?,
            cache_write_12h_per_million_usd: optional_rate("cache_write_12h_per_million_usd")?,
            long_context_threshold_tokens,
            long_context_input_multiplier,
            long_context_output_multiplier,
        };
        (pricing.input_per_million_usd > Decimal::ZERO
            || pricing.output_per_million_usd > Decimal::ZERO)
            .then_some(pricing)
    }

    pub fn effective_cache_write_30m_rate(&self) -> Decimal {
        self.cache_write_30m_per_million_usd
            .unwrap_or(self.input_per_million_usd)
    }

    pub fn effective_cache_write_12h_rate(&self) -> Decimal {
        self.cache_write_12h_per_million_usd
            .unwrap_or(self.input_per_million_usd)
    }

    pub fn input_multiplier_for(&self, input_tokens: u64) -> Decimal {
        if input_tokens
            > self
                .long_context_threshold_tokens
                .unwrap_or(DEFAULT_LONG_CONTEXT_THRESHOLD_TOKENS)
        {
            self.long_context_input_multiplier.unwrap_or(Decimal::ONE)
        } else {
            Decimal::ONE
        }
    }

    pub fn output_multiplier_for(&self, input_tokens: u64) -> Decimal {
        if input_tokens
            > self
                .long_context_threshold_tokens
                .unwrap_or(DEFAULT_LONG_CONTEXT_THRESHOLD_TOKENS)
        {
            self.long_context_output_multiplier.unwrap_or(Decimal::ONE)
        } else {
            Decimal::ONE
        }
    }

    pub fn has_valid_bounds(&self) -> bool {
        let max_rate = Decimal::from(1_000_000);
        let max_mult = Decimal::from(100);
        [
            self.input_per_million_usd,
            self.cached_input_per_million_usd,
            self.output_per_million_usd,
        ]
        .iter()
        .all(|v| !v.is_sign_negative() && *v <= max_rate)
            && self
                .cache_write_30m_per_million_usd
                .is_none_or(|v| !v.is_sign_negative() && v <= max_rate)
            && self
                .cache_write_12h_per_million_usd
                .is_none_or(|v| !v.is_sign_negative() && v <= max_rate)
            && self
                .long_context_input_multiplier
                .is_none_or(|v| v > Decimal::ZERO && v <= max_mult)
            && self
                .long_context_output_multiplier
                .is_none_or(|v| v > Decimal::ZERO && v <= max_mult)
    }
}

fn parse_catalog_rate(value: &str) -> Option<Decimal> {
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
    let (whole, fraction) = value
        .split_once('.')
        .map_or((value, None), |(whole, fraction)| (whole, Some(fraction)));
    if !digits(whole)
        || fraction.is_some_and(|part| !digits(part) || part.trim_end_matches('0').len() > 6)
    {
        return None;
    }
    let canonical = if fraction.is_some() {
        value.trim_end_matches('0').trim_end_matches('.')
    } else {
        value
    };
    let amount = Decimal::from_str_exact(canonical).ok()?;
    (amount <= Decimal::from(1_000_000)).then_some(amount)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpFallbackConfig {
    pub route_name: String,
    pub display_name: String,
    pub base_url: String,
    pub default_model: String,
    pub secret_ref: String,
    pub timeout_secs: u64,
    pub max_context_tokens: u64,
    pub allow_external_data_egress: bool,
}

// Preserve the original Rust spelling as well as the persisted "fallback_pgroup" name.
impl CgroupMode {
    #[allow(non_upper_case_globals)]
    pub const FallbackPgroup: Self = Self::FallbackProcessGroup;
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn http_pricing_v2_parses_optional_cache_write_and_long_context_multipliers()
    -> Result<(), Box<dyn std::error::Error>> {
        let catalog = json!({
            "currency": "USD",
            "input_per_million_usd": "2.00",
            "cached_input_per_million_usd": "0.20",
            "output_per_million_usd": "10.00",
            "cache_write_30m_per_million_usd": "2.50",
            "cache_write_12h_per_million_usd": "4.00",
            "long_context_threshold_tokens": 272_000,
            "long_context_input_multiplier": "2.0",
            "long_context_output_multiplier": "1.5"
        });
        let pricing = HttpPricing::from_catalog(&catalog).ok_or("expected valid v2 pricing")?;
        assert_eq!(pricing.input_per_million_usd, Decimal::new(2, 0));
        assert_eq!(pricing.cached_input_per_million_usd, Decimal::new(2, 1));
        assert_eq!(pricing.output_per_million_usd, Decimal::new(10, 0));
        assert_eq!(
            pricing.cache_write_30m_per_million_usd,
            Some(Decimal::new(25, 1))
        );
        assert_eq!(
            pricing.cache_write_12h_per_million_usd,
            Some(Decimal::new(4, 0))
        );
        assert_eq!(pricing.long_context_threshold_tokens, Some(272_000));
        assert_eq!(pricing.input_multiplier_for(272_000), Decimal::ONE);
        assert_eq!(pricing.output_multiplier_for(272_000), Decimal::ONE);
        assert_eq!(pricing.input_multiplier_for(272_001), Decimal::new(2, 0));
        assert_eq!(pricing.output_multiplier_for(272_001), Decimal::new(15, 1));

        // Invalid optional fields must reject the tariff rather than silently zeroing out.
        let mut zero_threshold = catalog.clone();
        zero_threshold["long_context_threshold_tokens"] = json!(0);
        assert!(HttpPricing::from_catalog(&zero_threshold).is_none());

        let mut zero_mult = catalog.clone();
        zero_mult["long_context_input_multiplier"] = json!("0");
        assert!(HttpPricing::from_catalog(&zero_mult).is_none());

        let mut numeric_write = catalog.clone();
        numeric_write["cache_write_30m_per_million_usd"] = json!(2.5);
        assert!(HttpPricing::from_catalog(&numeric_write).is_none());

        // Legacy v1 tariff falls back to input rate for cache writes and 1x multipliers.
        let v1 = json!({
            "currency": "USD",
            "input_per_million_usd": "2.00",
            "cached_input_per_million_usd": "0.20",
            "output_per_million_usd": "10.00"
        });
        let legacy = HttpPricing::from_catalog(&v1).ok_or("expected valid v1 pricing")?;
        assert_eq!(legacy.effective_cache_write_30m_rate(), Decimal::new(2, 0));
        assert_eq!(legacy.effective_cache_write_12h_rate(), Decimal::new(2, 0));
        assert_eq!(legacy.input_multiplier_for(500_000), Decimal::ONE);
        assert_eq!(legacy.output_multiplier_for(500_000), Decimal::ONE);

        // Multiplier > 1 without threshold defaults to 272_000; multiplier > 100 is rejected.
        let omitted_threshold = json!({
            "currency": "USD",
            "input_per_million_usd": "2.00",
            "cached_input_per_million_usd": "0.20",
            "output_per_million_usd": "10.00",
            "long_context_input_multiplier": "2.0",
            "long_context_output_multiplier": "1.5"
        });
        let defaulted = HttpPricing::from_catalog(&omitted_threshold)
            .ok_or("expected default long_context_threshold_tokens")?;
        assert_eq!(defaulted.long_context_threshold_tokens, Some(272_000));
        assert_eq!(defaulted.input_multiplier_for(272_000), Decimal::ONE);
        assert_eq!(defaulted.output_multiplier_for(272_000), Decimal::ONE);
        assert_eq!(defaulted.input_multiplier_for(272_001), Decimal::new(2, 0));
        assert_eq!(
            defaulted.output_multiplier_for(272_001),
            Decimal::new(15, 1)
        );

        let mut oversized_mult = catalog;
        oversized_mult["long_context_input_multiplier"] = json!("100.000001");
        assert!(HttpPricing::from_catalog(&oversized_mult).is_none());
        Ok(())
    }
}
