//! Sandboxed official CLI runners and job-scoped embacle routing.
pub mod agy;
mod api_http;
pub mod claude;
pub mod codex;
pub mod gemini;
mod gemini_http;
pub mod grok;
pub mod http_context;
pub mod orchestrator;
pub mod pool_tier;
pub mod prober;
mod process;
pub mod repair;
mod rpc;
pub mod types;
pub mod warm_registry;

pub use api_http::encode_native_attachment_payload;
pub use process::{CliSandbox, invoke_cold};
pub mod journal;

#[cfg(test)]
pub(crate) mod test_fixtures {
    use agenthub_core::{
        AccountId, AttemptId, JobId, LeaseId, TenantId,
        models::{
            AccountPolicy, AccountStatus, ContractTier, ExecutionMode, FailoverPolicy, JobContext,
            ProviderKind, RoutingPolicy, SandboxPolicy,
        },
    };
    use agenthub_db::lease::AcquiredLease;
    use chrono::Utc;
    use rust_decimal::Decimal;
    use std::path::PathBuf;

    pub fn account(provider: ProviderKind, profile_dir: PathBuf) -> AccountPolicy {
        AccountPolicy {
            account_id: AccountId::new_v4(),
            provider,
            contract_tier: ContractTier::PersonalSubscription,
            node_id: "node".into(),
            profile_dir,
            secret_ref: None,
            status: AccountStatus::Active,
            owner_tenant_id: Some(TenantId::new_v4()),
            allowed_tenants: vec![],
            allow_shared_tenants: false,
            allow_auto_failover_on_429: true,
            allow_background_probe: false,
            allow_external_data_egress: true,
            quota_scope_id: "scope".into(),
            allowed_models: vec![],
            denied_models: vec![],
            max_reasoning_effort: None,
            max_concurrency: 1,
            lease_generation: 0,
            auth_generation: 0,
            cooldown_until: None,
        }
    }

    pub fn routing_policy(providers: Vec<ProviderKind>) -> RoutingPolicy {
        RoutingPolicy {
            requested_account_id: None,
            requested_effort: None,
            require_native_schema: false,
            failover_policy: FailoverPolicy::PoolThenHttp,
            allowed_providers: providers,
            explicit_model: None,
            requires_local_tools: false,
            requires_raw_pdf_vision: false,
            allow_external_egress: true,
            allow_paid_fallback: true,
            max_cost_usd: Decimal::ONE,
        }
    }

    pub fn job_context(
        tenant_id: TenantId,
        snapshot_dir: PathBuf,
        routing_policy: RoutingPolicy,
    ) -> JobContext {
        JobContext {
            tenant_id,
            job_id: JobId::new_v4(),
            caller_project: "proj".into(),
            execution_mode: ExecutionMode::Sync,
            preset_slug: None,
            preset_version: None,
            snapshot_dir,
            snapshot_sha256: "snapshot".into(),
            schema_path: None,
            schema_sha256: None,
            out_dir: PathBuf::from("/out"),
            scratch_dir: None,
            sandbox_policy: SandboxPolicy::DocRead,
            routing_policy,
            request_body_sha256: None,
            previous_job_id: None,
            session_affinity: None,
            deadline_at: Utc::now() + chrono::TimeDelta::seconds(60),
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

    pub fn lease(account_id: AccountId) -> AcquiredLease {
        AcquiredLease {
            lease_id: LeaseId::new_v4(),
            account_id,
            slot: 0,
            owner_instance: "inst".into(),
            generation: 1,
            expires_at: Utc::now() + chrono::TimeDelta::seconds(60),
            attempt_id: AttemptId::new_v4(),
            job_generation: 1,
        }
    }
}
