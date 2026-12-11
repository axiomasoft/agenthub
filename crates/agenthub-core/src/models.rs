use std::{collections::HashMap, path::PathBuf};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

pub use crate::ids::{AccountId, AttemptId, AuthSessionId, JobId, LeaseId, TenantId};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderKind {
    Agy,
    Codex,
    Claude,
    Gemini,
    Grok,
    #[serde(rename = "openai")]
    OpenAi,
    #[serde(rename = "openai_compatible", alias = "open_ai_compatible")]
    OpenAiCompatible,
}

impl ProviderKind {
    pub(crate) fn supports_local_tools(self) -> bool {
        !matches!(self, Self::OpenAi | Self::OpenAiCompatible)
    }

    pub fn supports_raw_pdf_vision(self) -> bool {
        matches!(self, Self::Agy | Self::Gemini | Self::OpenAi)
    }
}

/// Returns true if `model_id` (with optional `models/` prefix) is on the banned-model denylist.
pub fn is_banned_model_id(model_id: &str) -> bool {
    let trimmed = model_id.trim();
    let normalized = trimmed
        .strip_prefix("models/")
        .unwrap_or(trimmed)
        .to_ascii_lowercase();
    normalized == "gemini-4-argon"
        || normalized.ends_with("-latest")
        || normalized.ends_with("-healthcare")
        || normalized.ends_with("-cyber")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContractTier {
    PersonalSubscription,
    WorkspaceEnterprise,
    ApiKeyPaid,
    LocalSelfHosted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReasoningEffort {
    None,
    Low,
    Medium,
    High,
    #[serde(rename = "xhigh")]
    XHigh,
    Max,
}

impl ReasoningEffort {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::XHigh => "xhigh",
            Self::Max => "max",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SandboxPolicy {
    DocRead,
    WorkspaceCompute,
}

pub type SandboxPolicyKind = SandboxPolicy;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ValidatorSpec {
    JsonSchema,
    ExternalCommand { validator_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtraSkill {
    pub name: String,
    pub content_md: String,
    pub sha256: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AccountStatus {
    PendingAuth,
    Active,
    Cooldown,
    AuthExpired,
    Disabled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum JobStatus {
    Queued,
    Ingesting,
    Running,
    Validating,
    Repairing,
    Completed,
    Failed,
    ValidationFailed,
    Cancelled,
    UnknownOutcome,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    Sync,
    Sse,
    Async,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountPolicy {
    pub account_id: AccountId,
    pub provider: ProviderKind,
    pub contract_tier: ContractTier,
    pub node_id: String,
    pub profile_dir: PathBuf,
    pub secret_ref: Option<String>,
    pub status: AccountStatus,
    pub owner_tenant_id: Option<TenantId>,
    pub allowed_tenants: Vec<TenantId>,
    #[serde(default)]
    pub allow_shared_tenants: bool,
    #[serde(default)]
    pub allow_auto_failover_on_429: bool,
    #[serde(default)]
    pub allow_background_probe: bool,
    pub allow_external_data_egress: bool,
    pub quota_scope_id: String,
    pub allowed_models: Vec<String>,
    pub denied_models: Vec<String>,
    #[serde(default)]
    pub max_reasoning_effort: Option<ReasoningEffort>,
    pub max_concurrency: u32,
    pub lease_generation: i64,
    pub auth_generation: i64,
    pub cooldown_until: Option<DateTime<Utc>>,
}

impl AccountPolicy {
    pub(crate) fn allows_model(&self, model: &str) -> bool {
        !self.denied_models.iter().any(|denied| denied == model)
            && (self.allowed_models.is_empty()
                || self.allowed_models.iter().any(|allowed| allowed == model))
    }

    pub(crate) fn allows_egress(&self, routing: &RoutingPolicy, job_allows_egress: bool) -> bool {
        self.contract_tier == ContractTier::LocalSelfHosted
            || (job_allows_egress
                && routing.allow_external_egress
                && self.allow_external_data_egress
                && (self.provider != ProviderKind::OpenAiCompatible
                    || self.contract_tier != ContractTier::ApiKeyPaid
                    || routing.allow_paid_fallback))
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailoverPolicy {
    #[default]
    None,
    Pool,
    PoolThenHttp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaMode {
    NativeFile,
    NativeInline,
    PostValidate,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelCapabilities {
    pub schema_mode: SchemaMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_native_schema_bytes: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fallback_schema_mode: Option<SchemaMode>,
    pub normalized_files: bool,
    pub supports_attachments: bool,
    #[serde(default)]
    pub raw_pdf_vision: bool,
    #[serde(default)]
    pub enforces_output_token_cap: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderModel {
    pub provider: String,
    pub model_id: String,
    pub display_name: String,
    pub allowed_efforts: Vec<ReasoningEffort>,
    pub default_effort: Option<ReasoningEffort>,
    pub capabilities: ModelCapabilities,
    pub pricing: Option<serde_json::Value>,
    pub quota_group: String,
    #[serde(default = "enabled")]
    pub enabled: bool,
    #[serde(default = "default_sort_order")]
    pub sort_order: i32,
}
fn enabled() -> bool {
    true
}
fn default_sort_order() -> i32 {
    100
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuotaWindowSummary {
    pub window_seconds: i32,
    pub used_ratio: f64,
    pub remaining_ratio: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<DateTime<Utc>>,
    pub window_state: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogQuotaSummary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_5h: Option<QuotaWindowSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_7d: Option<QuotaWindowSummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_windows: Vec<QuotaWindowSummary>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "rust_decimal::serde::str_option"
    )]
    pub daily_budget_used_usd: Option<rust_decimal::Decimal>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "rust_decimal::serde::str_option"
    )]
    pub daily_budget_limit_usd: Option<rust_decimal::Decimal>,
    pub active_inflight: i64,
    pub max_concurrency: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogTarget {
    pub account_id: AccountId,
    pub kind: String,
    pub provider: ProviderKind,
    pub label: String,
    pub model_id: String,
    pub display_name: String,
    pub allowed_efforts: Vec<ReasoningEffort>,
    pub default_effort: Option<ReasoningEffort>,
    pub capabilities: ModelCapabilities,
    pub pricing: Option<serde_json::Value>,
    pub quota_group: String,
    pub billing_mode: String,
    pub availability: String,
    pub cooldown_until: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_summary: Option<CatalogQuotaSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum TargetSelector {
    Account {
        account_id: AccountId,
        model: String,
        reasoning_effort: Option<ReasoningEffort>,
    },
    Route {
        route_id: String,
        model: String,
        reasoning_effort: Option<ReasoningEffort>,
    },
    Pool {
        pool_id: String,
        model: String,
        reasoning_effort: Option<ReasoningEffort>,
    },
}
impl TargetSelector {
    pub fn matches(&self, account: AccountId, provider: &str, model: &str) -> bool {
        if self.model_effort().0 != model {
            return false;
        }
        match self {
            Self::Account { account_id, .. } => *account_id == account,
            Self::Route { route_id, .. } => {
                route_id == provider || route_id.strip_suffix("_cli") == Some(provider)
            }
            Self::Pool { pool_id, .. } => {
                matches!(pool_id.as_str(), "auto" | "pool/auto" | "cli_pool") || pool_id == provider
            }
        }
    }

    pub fn model_effort(&self) -> (&str, Option<ReasoningEffort>) {
        match self {
            Self::Account {
                model,
                reasoning_effort,
                ..
            }
            | Self::Route {
                model,
                reasoning_effort,
                ..
            }
            | Self::Pool {
                model,
                reasoning_effort,
                ..
            } => (model, *reasoning_effort),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestedTarget {
    #[serde(flatten)]
    pub selector: TargetSelector,
    #[serde(default)]
    pub failover_policy: FailoverPolicy,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoutingPolicy {
    #[serde(default)]
    pub requested_account_id: Option<AccountId>,
    #[serde(default)]
    pub requested_effort: Option<ReasoningEffort>,
    #[serde(default = "legacy_failover_policy")]
    pub failover_policy: FailoverPolicy,
    #[serde(default)]
    pub require_native_schema: bool,
    pub allowed_providers: Vec<ProviderKind>,
    pub explicit_model: Option<String>,
    pub requires_local_tools: bool,
    pub requires_raw_pdf_vision: bool,
    pub allow_external_egress: bool,
    pub allow_paid_fallback: bool,
    pub max_cost_usd: Decimal,
}

fn legacy_failover_policy() -> FailoverPolicy {
    FailoverPolicy::PoolThenHttp
}

impl RoutingPolicy {
    pub fn allows_provider(&self, provider: ProviderKind) -> bool {
        self.allowed_providers.is_empty() || self.allowed_providers.contains(&provider)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobContext {
    pub tenant_id: TenantId,
    pub job_id: JobId,
    pub caller_project: String,
    pub execution_mode: ExecutionMode,
    pub preset_slug: Option<String>,
    pub preset_version: Option<i32>,
    pub snapshot_dir: PathBuf,
    pub snapshot_sha256: String,
    pub schema_path: Option<PathBuf>,
    pub schema_sha256: Option<String>,
    pub out_dir: PathBuf,
    pub scratch_dir: Option<PathBuf>,
    pub sandbox_policy: SandboxPolicy,
    pub routing_policy: RoutingPolicy,
    #[serde(default)]
    pub request_body_sha256: Option<String>,
    #[serde(default)]
    pub previous_job_id: Option<JobId>,
    pub session_affinity: Option<String>,
    pub deadline_at: DateTime<Utc>,
    #[serde(default)]
    pub max_cost_usd: Decimal,
    /// External egress requires consent here and in the effective routing policy.
    #[serde(default)]
    pub allow_external_egress: bool,
    #[serde(default)]
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub allow_retry_on_unknown_outcome: bool,
    #[serde(default)]
    pub traceparent: Option<String>,
    /// LEGACY: remove in PR 1.3
    pub enable_smeta_validator: bool,
    pub max_repair_turns: u8,
    /// LEGACY: remove in PR 1.3
    pub methodology_config: Option<MethodologyConfig>,
    #[serde(default)]
    pub effective_packs: Vec<String>,
    #[serde(default)]
    pub extra_skills: Vec<ExtraSkill>,
    #[serde(default)]
    pub validators: Vec<ValidatorSpec>,
    #[serde(default)]
    pub validator_config: Option<serde_json::Value>,
    #[serde(default)]
    pub repair_prompt_template: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum QuotaWindowState {
    Unknown,
    NotApplicable,
    Active {
        used_fraction: f64,
        resets_at: Option<DateTime<Utc>>,
        window_seconds: u32,
        window_generation: i64,
        probed_at: Option<DateTime<Utc>>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuotaSnapshot {
    pub account_id: AccountId,
    pub model_group: String,
    pub quota_scope_id: String,
    pub window_5h: QuotaWindowState,
    pub window_7d: QuotaWindowState,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentPreset {
    pub slug: String,
    pub version: i32,
    pub title: String,
    pub system_prompt: String,
    pub preferred_models: HashMap<ProviderKind, String>,
    pub reasoning_effort: ReasoningEffort,
    pub max_reasoning_effort: ReasoningEffort,
    pub sandbox_policy: SandboxPolicy,
    pub allowed_tools: Vec<String>,
    #[serde(default)]
    pub skills_enabled: Vec<String>,
    #[serde(default = "default_empty_json_object")]
    pub mcp_servers: serde_json::Value,
    #[serde(default)]
    pub default_json_schema_path: Option<String>,
    #[serde(default)]
    pub default_json_schema: Option<serde_json::Value>,
    /// LEGACY: remove in PR 1.3
    #[serde(default)]
    pub enable_smeta_validator: bool,
    #[serde(default)]
    pub max_repair_turns: u8,
    /// LEGACY: remove in PR 1.3
    #[serde(default)]
    pub methodology_config: Option<MethodologyConfig>,
    #[serde(default)]
    pub capability_packs: Vec<String>,
    #[serde(default)]
    pub validators: Vec<ValidatorSpec>,
    #[serde(default)]
    pub validator_config: Option<serde_json::Value>,
    #[serde(default)]
    pub repair_prompt_template: Option<String>,
}

fn default_empty_json_object() -> serde_json::Value {
    serde_json::Value::Object(serde_json::Map::new())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MethodologyConfig {
    pub version: String,
    pub rounding_scale: u32,
    #[serde(with = "rust_decimal::serde::str")]
    pub line_tolerance: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub section_tolerance: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub vat_rate: Decimal,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::test_support::account;

    #[test]
    fn persisted_enum_names_match_sql_contract() -> Result<(), serde_json::Error> {
        assert_eq!(
            serde_json::to_value(ProviderKind::OpenAiCompatible)?,
            json!("openai_compatible")
        );
        for name in ["openai_compatible", "open_ai_compatible"] {
            assert_eq!(
                serde_json::from_value::<ProviderKind>(json!(name))?,
                ProviderKind::OpenAiCompatible
            );
        }
        assert_eq!(serde_json::to_value(ReasoningEffort::None)?, json!("none"));
        assert_eq!(
            serde_json::from_value::<Option<ReasoningEffort>>(json!("none"))?,
            Some(ReasoningEffort::None)
        );
        assert_eq!(
            serde_json::from_value::<Option<ReasoningEffort>>(json!(null))?,
            None
        );
        assert!(ReasoningEffort::None < ReasoningEffort::Low);
        assert_eq!(
            serde_json::to_value(ReasoningEffort::XHigh)?,
            json!("xhigh")
        );
        assert_eq!(
            serde_json::to_value(AccountStatus::PendingAuth)?,
            json!("PENDING_AUTH")
        );
        assert_eq!(
            serde_json::to_value(JobStatus::UnknownOutcome)?,
            json!("UNKNOWN_OUTCOME")
        );
        assert_eq!(
            serde_json::to_value(QuotaWindowState::NotApplicable)?,
            json!({"state": "NOT_APPLICABLE"})
        );
        Ok(())
    }

    #[test]
    fn provider_supports_raw_pdf_vision_allows_agy_gemini_and_openai() {
        assert!(ProviderKind::Agy.supports_raw_pdf_vision());
        assert!(ProviderKind::Gemini.supports_raw_pdf_vision());
        assert!(ProviderKind::OpenAi.supports_raw_pdf_vision());
        assert!(!ProviderKind::Codex.supports_raw_pdf_vision());
        assert!(!ProviderKind::Claude.supports_raw_pdf_vision());
        assert!(!ProviderKind::Grok.supports_raw_pdf_vision());
        assert!(!ProviderKind::OpenAiCompatible.supports_raw_pdf_vision());
    }

    #[test]
    fn model_capabilities_context_and_output_fields_default_to_none_and_roundtrip()
    -> Result<(), serde_json::Error> {
        let legacy = json!({
            "schema_mode": "native_inline",
            "normalized_files": true,
            "supports_attachments": true
        });
        let parsed: ModelCapabilities = serde_json::from_value(legacy)?;
        assert_eq!(parsed.context_window_tokens, None);
        assert_eq!(parsed.max_output_tokens, None);
        let serialized = serde_json::to_value(&parsed)?;
        assert!(serialized.get("context_window_tokens").is_none());
        assert!(serialized.get("max_output_tokens").is_none());

        let v2 = json!({
            "schema_mode": "native_inline",
            "normalized_files": true,
            "supports_attachments": true,
            "raw_pdf_vision": true,
            "enforces_output_token_cap": true,
            "context_window_tokens": 1_048_576,
            "max_output_tokens": 65_536
        });
        let parsed_v2: ModelCapabilities = serde_json::from_value(v2)?;
        assert_eq!(parsed_v2.context_window_tokens, Some(1_048_576));
        assert_eq!(parsed_v2.max_output_tokens, Some(65_536));
        assert!(parsed_v2.raw_pdf_vision);
        Ok(())
    }

    #[test]
    fn missing_account_opt_ins_default_to_false() -> Result<(), serde_json::Error> {
        let account = account(ProviderKind::Agy);
        let mut stored = serde_json::to_value(account)?;
        if let Some(fields) = stored.as_object_mut() {
            fields.remove("allow_auto_failover_on_429");
            fields.remove("allow_background_probe");
            fields.remove("allow_shared_tenants");
            fields.remove("max_reasoning_effort");
        }
        let account: AccountPolicy = serde_json::from_value(stored)?;
        assert!(!account.allow_auto_failover_on_429);
        assert!(!account.allow_background_probe);
        assert!(!account.allow_shared_tenants);
        assert_eq!(account.max_reasoning_effort, None);
        Ok(())
    }

    #[test]
    fn banned_model_helper_strips_models_prefix_and_rejects_denylist() {
        for banned in [
            "gemini-4-argon",
            "models/gemini-4-argon",
            "GEMINI-4-ARGON",
            "gpt-6.2-sol-latest",
            "models/gemini-4-hydrogen-latest",
            "gpt-6.2-sol-healthcare",
            "gpt-6.2-sol-cyber",
        ] {
            assert!(is_banned_model_id(banned), "expected banned: {banned}");
        }
        for allowed in [
            "gemini-4-hydrogen",
            "models/gemini-4-neon",
            "gpt-6.2-sol",
            "gpt-6.2-astra",
            "gpt-6-luna",
            "gpt-6.1-terra",
        ] {
            assert!(!is_banned_model_id(allowed), "expected allowed: {allowed}");
        }
    }
}
