use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use uuid::Uuid;

use crate::models::{
    AccountId, AccountPolicy, AccountStatus, ContractTier, ExecutionMode, JobContext, JobId,
    ProviderKind, RoutingPolicy, SandboxPolicy, TenantId,
};

pub fn timestamp() -> DateTime<Utc> {
    DateTime::UNIX_EPOCH
}

pub fn account(provider: ProviderKind) -> AccountPolicy {
    AccountPolicy {
        account_id: AccountId(Uuid::from_u128(1)),
        provider,
        contract_tier: ContractTier::PersonalSubscription,
        node_id: "node-a".into(),
        profile_dir: "/profiles/1".into(),
        secret_ref: None,
        status: AccountStatus::Active,
        owner_tenant_id: Some(TenantId(Uuid::from_u128(2))),
        allowed_tenants: vec![],
        allow_shared_tenants: false,
        allow_auto_failover_on_429: false,
        allow_background_probe: false,
        allow_external_data_egress: true,
        quota_scope_id: "default-scope".into(),
        allowed_models: vec![],
        denied_models: vec![],
        max_reasoning_effort: None,
        max_concurrency: 1,
        lease_generation: 0,
        auth_generation: 0,
        cooldown_until: None,
    }
}

pub fn routing_policy() -> RoutingPolicy {
    RoutingPolicy {
        requested_account_id: None,
        requested_effort: None,
        require_native_schema: false,
        failover_policy: crate::models::FailoverPolicy::PoolThenHttp,
        allowed_providers: vec![],
        explicit_model: None,
        requires_local_tools: false,
        requires_raw_pdf_vision: false,
        allow_external_egress: true,
        allow_paid_fallback: true,
        max_cost_usd: Decimal::ONE,
    }
}

pub fn job() -> JobContext {
    JobContext {
        tenant_id: TenantId(Uuid::from_u128(2)),
        job_id: JobId(Uuid::from_u128(3)),
        caller_project: "test-project".into(),
        execution_mode: ExecutionMode::Async,
        preset_slug: None,
        preset_version: None,
        snapshot_dir: "/snapshots/3".into(),
        snapshot_sha256: "snapshot-digest".into(),
        schema_path: None,
        schema_sha256: None,
        out_dir: "/out".into(),
        scratch_dir: None,
        sandbox_policy: SandboxPolicy::DocRead,
        routing_policy: routing_policy(),
        request_body_sha256: None,
        previous_job_id: None,
        session_affinity: None,
        deadline_at: timestamp(),
        max_cost_usd: Decimal::ONE,
        allow_external_egress: true,
        idempotency_key: None,
        allow_retry_on_unknown_outcome: false,
        traceparent: None,
        enable_smeta_validator: false,
        max_repair_turns: 0,
        methodology_config: None,
        effective_packs: vec![],
        extra_skills: vec![],
        validators: vec![],
        validator_config: None,
        repair_prompt_template: None,
    }
}
