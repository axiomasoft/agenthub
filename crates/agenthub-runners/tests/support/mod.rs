use agenthub_core::{
    errors::ValidationDiagnostic,
    models::*,
    preset_compiler::{BOOTSTRAP_PROMPT, PresetCompiler, TenantContext},
    validation::ResponseValidator,
};
use agenthub_db::lease::AcquiredLease;
use agenthub_runners::{CliSandbox, types::CliInvokeRequest};
use agenthub_sandbox::{CgroupManager, CgroupMode, CliBundleMount};
use chrono::Utc;
use rust_decimal::Decimal;
use serde_json::json;
use std::{fs, os::unix::fs::PermissionsExt, path::Path, sync::Arc, time::Duration};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

pub type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
pub struct Harness {
    pub root: TempDir,
    pub sandbox: CliSandbox,
    pub req: CliInvokeRequest,
}
impl Harness {
    pub fn new(provider: ProviderKind, mode: &str) -> TestResult<Self> {
        let root = tempfile::tempdir()?;
        let dir = root.path();
        for sub in ["bundle", "home", "profile", "snapshot", "out"] {
            fs::create_dir(dir.join(sub))?;
        }
        fs::create_dir(dir.join("snapshot/normalized"))?;
        fs::write(
            dir.join("snapshot/normalized/cells.json"),
            r#"{"source_ref":"ЛСР!H15","qty":"10"}"#,
        )?;
        fs::write(
            dir.join("snapshot/manifest.json"),
            r#"{"normalized_artifacts":[{"path":"/workspace/normalized/cells.json"}]}"#,
        )?;
        fs::write(dir.join("snapshot/task_instructions.md"), "audit totals")?;
        fs::write(dir.join("snapshot/schema.json"), r#"{"type":"object"}"#)?;
        let name = match provider {
            ProviderKind::Agy => "agy",
            ProviderKind::Codex => "codex",
            ProviderKind::Claude => "claude",
            ProviderKind::Gemini => "gemini",
            ProviderKind::Grok => "grok",
            _ => return Err("expected CLI".into()),
        };
        let harness = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../plan/examples/mock_cli/mock_cli_harness.sh");
        fs::copy(harness, dir.join("bundle/cli"))?;
        fs::write(dir.join("mode"), mode)?;
        fs::write(dir.join("provider"), name)?;
        // Substitute only bwrap in this test. Production constructs the full sandbox argv,
        // pipes, process group and cleanup through ManagedChild in both modes.
        let bwrap = dir.join("bwrap");
        fs::write(
            &bwrap,
            r#"#!/bin/bash
set -eu
dir="$(dirname "$0")"
printf '%s\n' "$@" > "$dir/argv"
readlink /proc/self/fd/0 > "$dir/stdin"
echo "$$" >> "$dir/pids"
while [ "$1" != -- ]; do shift; done
shift 2
export MOCK_MODE="$(cat "$dir/mode")" MOCK_PROVIDER="$(cat "$dir/provider")" MOCK_OUT_FILE="$dir/out/result.json" MOCK_STATE_FILE="$dir/state"
export MOCK_WARM_REPAIR=1
if [ -f "$dir/interrupt" ]; then export MOCK_WARM_WAIT_INTERRUPT=1; fi
exec bash "$dir/bundle/cli" "$@"
"#,
        )?;
        fs::set_permissions(&bwrap, fs::Permissions::from_mode(0o700))?;
        let tenant = TenantId::new_v4();
        let account = AccountPolicy {
            account_id: AccountId::new_v4(),
            provider,
            contract_tier: ContractTier::PersonalSubscription,
            node_id: "node".into(),
            profile_dir: dir.join("profile"),
            secret_ref: None,
            status: AccountStatus::Active,
            owner_tenant_id: Some(tenant),
            allowed_tenants: vec![],
            allow_shared_tenants: false,
            allow_auto_failover_on_429: true,
            allow_background_probe: false,
            allow_external_data_egress: true,
            quota_scope_id: "scope-group".into(),
            allowed_models: vec![],
            denied_models: vec![],
            max_reasoning_effort: None,
            max_concurrency: 1,
            lease_generation: 0,
            auth_generation: 0,
            cooldown_until: None,
        };
        let routing = RoutingPolicy {
            requested_account_id: None,
            requested_effort: None,
            require_native_schema: false,
            failover_policy: agenthub_core::models::FailoverPolicy::PoolThenHttp,
            allowed_providers: vec![],
            explicit_model: None,
            requires_local_tools: false,
            requires_raw_pdf_vision: false,
            allow_external_egress: true,
            allow_paid_fallback: true,
            max_cost_usd: Decimal::ONE,
        };
        let job = JobContext {
            tenant_id: tenant,
            job_id: JobId::new_v4(),
            caller_project: "test".into(),
            execution_mode: ExecutionMode::Async,
            preset_slug: None,
            preset_version: None,
            snapshot_dir: dir.join("snapshot"),
            snapshot_sha256: "snapshot".into(),
            schema_path: Some("/workspace/schema.json".into()),
            schema_sha256: Some("schema".into()),
            out_dir: dir.join("out"),
            scratch_dir: None,
            sandbox_policy: SandboxPolicy::DocRead,
            routing_policy: routing.clone(),
            request_body_sha256: None,
            previous_job_id: None,
            session_affinity: None,
            deadline_at: Utc::now() + chrono::Duration::seconds(30),
            max_cost_usd: Decimal::ONE,
            allow_external_egress: true,
            idempotency_key: None,
            allow_retry_on_unknown_outcome: false,
            traceparent: None,
            enable_smeta_validator: true,
            max_repair_turns: 1,
            methodology_config: None,
            effective_packs: vec![],
            extra_skills: vec![],
            validators: vec![],
            validator_config: None,
            repair_prompt_template: None,
        };
        let preset: AgentPreset = serde_json::from_value(
            json!({"slug":"audit","title":"audit","version":1,"system_prompt":"audit","preferred_models":{name:"gemini-2.5-pro"},"reasoning_effort":"low","max_reasoning_effort":"high","sandbox_policy":"doc_read","allowed_tools":[],"default_json_schema":{"type":"object"},"enable_smeta_validator":true,"max_repair_turns":1}),
        )?;
        let compiled = PresetCompiler::compile(
            &account,
            &preset,
            &TenantContext {
                routing_policy: routing,
                project_instructions: String::new(),
            },
            &json!({}),
            30,
        )?;
        let lease = AcquiredLease {
            lease_id: LeaseId::new_v4(),
            account_id: account.account_id,
            slot: 0,
            owner_instance: "test".into(),
            generation: 1,
            expires_at: job.deadline_at,
            attempt_id: AttemptId::new_v4(),
            job_generation: 1,
        };
        let req = CliInvokeRequest {
            account,
            lease,
            job_ctx: Arc::new(job),
            compiled_preset: compiled,
            prompt_turn_text: BOOTSTRAP_PROMPT.into(),
            remaining_deadline: Duration::from_secs(10),
            cancel_token: CancellationToken::new(),
            quota_scope_id: "scope-group".into(),
        };
        let sandbox = CliSandbox {
            bwrap_bin: bwrap,
            bundle: CliBundleMount {
                host_bundle_dir: dir.join("bundle"),
                entrypoint_rel: "cli".into(),
            },
            ephemeral_home: dir.join("home"),
            out_dir: dir.join("out"),
            uid: 1000,
            scratch_size_bytes: 1 << 20,
            cgroups: CgroupManager::with_mode(dir.into(), CgroupMode::FallbackProcessGroup)?,
            leaf: None,
            termination_grace: Duration::from_millis(150),
            max_result_artifact_bytes: 16 << 20,
        };
        Ok(Self { root, sandbox, req })
    }
}

pub struct StubResponseValidator;
impl ResponseValidator for StubResponseValidator {
    fn validate(&self, raw: &str) -> Result<(), Vec<ValidationDiagnostic>> {
        if raw == "valid"
            || serde_json::from_str::<serde_json::Value>(raw)
                .is_ok_and(|v| v["summary"]["recalculated_subtotal"] == "12000.00")
        {
            return Ok(());
        }
        Err(vec![ValidationDiagnostic {
            rule: "stub".into(),
            json_pointer: "/summary/recalculated_subtotal".into(),
            source_ref: Some("ЛСР!H15".into()),
            expected: Some("12000.00".into()),
            actual: Some("invalid".into()),
            message: "check total".into(),
        }])
    }
}
