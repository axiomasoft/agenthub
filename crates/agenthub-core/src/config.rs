use std::{
    collections::HashMap,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::models::ProviderKind;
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    pub bind_addr: SocketAddr,
    pub node_id: String,
    pub shutdown_grace_secs: u64,
    #[serde(default)]
    pub admin_proxy_ip: Option<IpAddr>,
    #[serde(default)]
    pub mcp_allowed_origins: Vec<String>,
    pub admin_allowed_origins: Vec<String>,
    pub admin_token_secret_ref: String,
    pub client_key_pepper_secret_ref: String,
    pub max_request_body_bytes: u64,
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpPricing {
    #[serde(with = "rust_decimal::serde::str")]
    pub input_per_million_usd: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub cached_input_per_million_usd: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub output_per_million_usd: Decimal,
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
