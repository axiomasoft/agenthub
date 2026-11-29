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
    #[serde(rename = "openai_compatible", alias = "open_ai_compatible")]
    OpenAiCompatible,
}

impl ProviderKind {
    pub(crate) fn supports_local_tools(self) -> bool {
        self != Self::OpenAiCompatible
    }

    pub(crate) fn supports_raw_pdf_vision(self) -> bool {
        self == Self::Agy
    }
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
    Low,
    Medium,
    High,
    #[serde(rename = "xhigh")]
    XHigh,
    Max,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SandboxPolicy {
    DocRead,
    WorkspaceCompute,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoutingPolicy {
    pub allowed_providers: Vec<ProviderKind>,
    pub explicit_model: Option<String>,
    pub requires_local_tools: bool,
    pub requires_raw_pdf_vision: bool,
    pub allow_external_egress: bool,
    pub allow_paid_fallback: bool,
    pub max_cost_usd: Decimal,
}

impl RoutingPolicy {
    pub(crate) fn allows_provider(&self, provider: ProviderKind) -> bool {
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
    pub enable_smeta_validator: bool,
    pub max_repair_turns: u8,
    pub methodology_config: Option<MethodologyConfig>,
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
    #[serde(default)]
    pub enable_smeta_validator: bool,
    #[serde(default)]
    pub max_repair_turns: u8,
    #[serde(default)]
    pub methodology_config: Option<MethodologyConfig>,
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
}
