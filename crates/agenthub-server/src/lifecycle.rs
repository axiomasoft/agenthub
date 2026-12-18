use std::{
    collections::{HashMap, HashSet},
    io,
    net::SocketAddr,
    path::Path,
    sync::{Arc, atomic::Ordering},
    time::{Duration, SystemTime},
};

use agenthub_auth::secrets::{RedactedString, resolve_secret_ref};
use agenthub_core::{
    PresetLoader,
    config::{AgentHubConfig, CgroupMode},
    models::{
        AccountPolicy, AccountStatus, AgentPreset, ContractTier, ProviderKind, RoutingPolicy,
        SandboxPolicy,
    },
    preset_compiler::{PresetCompiler, TenantContext, is_slug},
    validation::validate_json_schema,
};
use agenthub_db::{
    DbError,
    clients::{self, Client},
    lease, retention,
};
use agenthub_sandbox::{
    CgroupManager, CliBundleMount, CredentialsMount, PreflightReport, ProcessIdentity,
    RoutePreflightStatus,
    preflight::{CliProbeExecutor, ProbeRoute, StartupPreflight},
};
use hmac::{Hmac, Mac};
use nix::sys::signal::Signal;
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool, types::Json as PgJson};
use tokio::{fs, net::TcpListener};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    App, ServerResult, execution, routes, storage,
    webhook_worker::{HttpsTransport, WebhookOutboxWorker},
};

pub async fn prepare_storage(cfg: &AgentHubConfig) -> io::Result<()> {
    let s = &cfg.storage;
    for dir in [
        &s.data_root,
        &s.profiles_dir,
        &s.uploads_dir,
        &s.staging_dir,
        &s.snapshots_dir,
        &s.runtime_dir,
        &s.results_dir,
        &s.files_dir,
        &s.locks_dir,
    ] {
        if !dir.is_absolute() {
            return Err(io::Error::other("storage directories must be absolute"));
        }
        storage::private_dir(dir).await?;
    }
    Ok(())
}

pub fn validate_preset_against_config(
    cfg: &AgentHubConfig,
    preset: &AgentPreset,
    resolver: &agenthub_sandbox::SkillResolver,
) -> Result<(), agenthub_core::errors::DomainError> {
    use agenthub_core::{errors::DomainError, models::ValidatorSpec};

    for pack_id in &preset.capability_packs {
        if !cfg.capability_packs.contains_key(pack_id) {
            return Err(DomainError::InvalidRequest(format!(
                "preset capability_pack '{pack_id}' is not declared in config"
            )));
        }
    }
    for validator in &preset.validators {
        if let ValidatorSpec::ExternalCommand { validator_id } = validator {
            let vcfg = cfg.validators.get(validator_id).ok_or_else(|| {
                DomainError::InvalidRequest(format!(
                    "preset validator '{validator_id}' is not declared in config"
                ))
            })?;
            if !preset
                .capability_packs
                .iter()
                .any(|pack| pack == &vcfg.pack_id)
            {
                return Err(DomainError::InvalidRequest(format!(
                    "preset validator '{validator_id}' requires capability_pack '{}'",
                    vcfg.pack_id
                )));
            }
        }
    }
    for skill in &preset.skills_enabled {
        if !is_slug(skill) {
            return Err(DomainError::InvalidRequest(format!(
                "invalid preset skill slug: {skill}"
            )));
        }
        resolver.read(skill, 1 << 20).map_err(|err| {
            DomainError::InvalidRequest(format!("unreadable preset skill '{skill}': {err}"))
        })?;
    }
    Ok(())
}

pub async fn load_seed_presets(cfg: &AgentHubConfig) -> ServerResult<Vec<AgentPreset>> {
    let dir = cfg.storage.seed_presets_dir.clone();
    let resolver = agenthub_sandbox::SkillResolver::from_config(cfg)?;
    let mut presets = tokio::task::spawn_blocking(move || PresetLoader::load_dir(&dir)).await??;
    for preset in &mut presets {
        load_preset_schema(cfg, preset).await?;
        PresetLoader::validate(preset)?;
        validate_preset_against_config(cfg, preset, &resolver)?;
    }
    Ok(presets)
}

pub async fn seed(cfg: &AgentHubConfig, db: &PgPool) -> ServerResult<()> {
    for preset in load_seed_presets(cfg).await? {
        agenthub_db::presets::seed(db, &preset).await?;
    }
    Ok(())
}

pub fn deterministic_tenant_id(key_id: &str) -> Uuid {
    let hash = Sha256::digest(format!("agenthub-tenant:{key_id}").as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&hash[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

pub async fn sync_declarative_config(
    cfg: &AgentHubConfig,
    db: &PgPool,
    pepper: &RedactedString,
) -> ServerResult<()> {
    for model in &cfg.provider_models {
        agenthub_db::catalog::put_model(db, model).await?;
    }
    let mut tenants_by_key = HashMap::new();
    for client_cfg in &cfg.api_clients {
        if client_cfg.key_id.trim().is_empty() || client_cfg.label.trim().is_empty() {
            return Err(
                io::Error::other("declarative api_client requires key_id and label").into(),
            );
        }
        let secret = resolve_secret_ref(&client_cfg.secret_ref)?;
        let mut mac = Hmac::<Sha256>::new_from_slice(pepper.expose().as_bytes())?;
        mac.update(secret.expose().as_bytes());
        let secret_hmac = hex::encode(mac.finalize().into_bytes());
        let tenant_id = client_cfg
            .tenant_id
            .unwrap_or_else(|| deterministic_tenant_id(&client_cfg.key_id));
        clients::upsert_declarative(
            db,
            &Client {
                tenant_id,
                key_id: client_cfg.key_id.clone(),
                secret_hmac,
                label: client_cfg.label.clone(),
                scopes: PgJson(client_cfg.scopes.clone()),
                max_concurrent_jobs: client_cfg.max_concurrent_jobs,
                max_cost_usd_per_job: client_cfg.max_cost_usd_per_job,
                allow_external_egress: client_cfg.allow_external_egress,
            },
        )
        .await?;
        tenants_by_key.insert(client_cfg.key_id.clone(), tenant_id);
    }

    for acct_cfg in &cfg.accounts {
        if matches!(
            acct_cfg.provider,
            ProviderKind::OpenAi | ProviderKind::OpenAiCompatible
        ) || acct_cfg.email_label.trim().is_empty()
            || acct_cfg.quota_scope_id.trim().is_empty()
        {
            return Err(io::Error::other(
                "declarative account requires a CLI provider, email_label and quota_scope_id",
            )
            .into());
        }
        let owner_tenant_id = match (acct_cfg.owner_tenant_id, &acct_cfg.owner_client_key_id) {
            (Some(id), _) => Some(id),
            (None, Some(key_id)) => Some(*tenants_by_key.get(key_id).ok_or_else(|| {
                io::Error::other(format!(
                    "declarative account '{}' references unknown owner_client_key_id '{key_id}'",
                    acct_cfg.email_label
                ))
            })?),
            (None, None) => None,
        };
        if acct_cfg.contract_tier == ContractTier::PersonalSubscription
            && (acct_cfg.allow_shared_tenants || owner_tenant_id.is_none())
        {
            return Err(io::Error::other(format!(
                "declarative personal_subscription account '{}' requires owner_tenant_id or owner_client_key_id and allow_shared_tenants = false",
                acct_cfg.email_label
            ))
            .into());
        }
        let fresh_id = Uuid::new_v4();
        let policy = AccountPolicy {
            account_id: fresh_id.into(),
            provider: acct_cfg.provider,
            contract_tier: acct_cfg.contract_tier,
            node_id: cfg.server.node_id.clone(),
            profile_dir: cfg.storage.profiles_dir.join(fresh_id.to_string()),
            secret_ref: None,
            status: AccountStatus::PendingAuth,
            owner_tenant_id: owner_tenant_id.map(Into::into),
            allowed_tenants: acct_cfg
                .allowed_tenants
                .iter()
                .copied()
                .map(Into::into)
                .collect(),
            allow_shared_tenants: acct_cfg.allow_shared_tenants,
            allow_auto_failover_on_429: acct_cfg.allow_auto_failover_on_429,
            allow_background_probe: acct_cfg.allow_background_probe,
            allow_external_data_egress: acct_cfg.allow_external_data_egress,
            quota_scope_id: acct_cfg.quota_scope_id.clone(),
            allowed_models: acct_cfg.allowed_models.clone(),
            denied_models: acct_cfg.denied_models.clone(),
            max_reasoning_effort: acct_cfg.max_reasoning_effort,
            max_concurrency: acct_cfg.max_concurrency.unwrap_or(1),
            lease_generation: 0,
            auth_generation: 0,
            cooldown_until: None,
        };
        let account_id =
            agenthub_db::accounts::upsert_declarative(db, &policy, &acct_cfg.email_label).await?;
        let profile_dir = cfg.storage.profiles_dir.join(account_id.to_string());
        storage::private_dir(&profile_dir).await?;
        if acct_cfg.provider == ProviderKind::Agy {
            agenthub_auth::codex_device::configure_agy_settings(&profile_dir)?;
        }
    }
    Ok(())
}

pub async fn load_preset_schema(
    cfg: &AgentHubConfig,
    preset: &mut AgentPreset,
) -> ServerResult<()> {
    if preset.default_json_schema.is_none()
        && let Some(name) = &preset.default_json_schema_path
    {
        let bytes = agenthub_sandbox::workspace::read_artifact(
            &cfg.storage.schemas_dir,
            Path::new(name),
            cfg.ingest_limits.max_schema_bytes,
        )?;
        preset.default_json_schema = Some(serde_json::from_slice(&bytes)?);
    }
    if let Some(schema) = &preset.default_json_schema {
        validate_json_schema(schema)?;
    }
    Ok(())
}

pub fn host_ready(cfg: &AgentHubConfig, report: &PreflightReport) -> bool {
    report.bwrap_ok
        && report.ingest_sandbox_ok
        && report.packs.iter().all(|p| !p.required || p.ok)
        && (cfg.sandbox.cgroup_mode != CgroupMode::StrictV2 || report.cgroup_v2_ok)
}

pub fn provider_name(provider: ProviderKind) -> &'static str {
    match provider {
        ProviderKind::Agy => "agy",
        ProviderKind::Codex => "codex",
        ProviderKind::Claude => "claude",
        ProviderKind::Gemini => "gemini",
        ProviderKind::Grok => "grok",
        ProviderKind::OpenAi => "openai",
        ProviderKind::OpenAiCompatible => "openai_compatible",
    }
}

pub fn bundle(cfg: &AgentHubConfig, provider: ProviderKind) -> Option<CliBundleMount> {
    cfg.cli_bundles
        .get(&provider)
        .filter(|bundle| bundle.enabled)
        .map(|bundle| CliBundleMount {
            host_bundle_dir: bundle.bundle_dir.clone(),
            entrypoint_rel: bundle.entrypoint_rel.clone(),
        })
}

pub fn host_binary(cfg: &AgentHubConfig, provider: ProviderKind) -> Option<std::path::PathBuf> {
    cfg.cli_bundles
        .get(&provider)
        .filter(|bundle| bundle.enabled)
        .and_then(|bundle| bundle.host_binary())
}

pub fn credential_target(provider: ProviderKind) -> &'static str {
    match provider {
        ProviderKind::Codex => "/home/runner/.codex",
        ProviderKind::Claude => "/home/runner/.claude",
        ProviderKind::Grok => "/home/runner/.grok",
        _ => "/home/runner/.gemini",
    }
}

pub async fn preflight(
    cfg: &AgentHubConfig,
    bin: &Path,
    host_only: bool,
) -> ServerResult<PreflightReport> {
    storage::private_dir(&cfg.storage.runtime_dir).await?;
    let checker = StartupPreflight {
        config: cfg.sandbox.clone(),
        runtime_dir: cfg.storage.runtime_dir.clone(),
        probe_binary: bin.into(),
        timeout: Duration::from_secs(cfg.timeouts.probe_rpc_timeout_secs),
    };
    if host_only {
        let mut report = checker.host_only().await;
        report.packs = agenthub_sandbox::preflight::check_packs(&cfg.capability_packs);
        return Ok(report);
    }

    let scratch = tempfile::tempdir_in(&cfg.storage.runtime_dir)?;
    let mut probes = Vec::new();
    let mut failures = Vec::new();
    for &provider in cfg.cli_bundles.keys() {
        let Some(bundle) = bundle(cfg, provider) else {
            continue;
        };
        if let Some(host_bin) = host_binary(cfg, provider) {
            let (healthy, reason) = match std::fs::metadata(&host_bin) {
                Ok(meta) if meta.is_file() => {
                    use std::os::unix::fs::PermissionsExt;
                    if meta.permissions().mode() & 0o111 != 0 {
                        (true, None)
                    } else {
                        (
                            false,
                            Some(format!(
                                "host binary is not executable: {}",
                                host_bin.display()
                            )),
                        )
                    }
                }
                Ok(_) => (
                    false,
                    Some(format!(
                        "host binary is not a regular file: {}",
                        host_bin.display()
                    )),
                ),
                Err(e) => (
                    false,
                    Some(format!(
                        "host binary unavailable ({}): {e}",
                        host_bin.display()
                    )),
                ),
            };
            for policy in [SandboxPolicy::DocRead, SandboxPolicy::WorkspaceCompute] {
                failures.push(RoutePreflightStatus {
                    provider,
                    policy,
                    healthy,
                    reason: reason.clone(),
                });
            }
            continue;
        }
        for policy in [SandboxPolicy::DocRead, SandboxPolicy::WorkspaceCompute] {
            let dir = scratch.path().join(Uuid::new_v4().to_string());
            let provisioned = cfg
                .storage
                .profiles_dir
                .join("preflight")
                .join(provider_name(provider));
            let dir = if fs::try_exists(&provisioned).await? {
                provisioned
            } else {
                storage::private_dir(&dir).await?;
                dir
            };
            let account = AccountPolicy {
                account_id: Uuid::new_v4().into(),
                provider,
                contract_tier: ContractTier::LocalSelfHosted,
                node_id: cfg.server.node_id.clone(),
                profile_dir: dir.clone(),
                secret_ref: None,
                status: AccountStatus::Active,
                owner_tenant_id: None,
                allowed_tenants: Vec::new(),
                allow_shared_tenants: false,
                allow_auto_failover_on_429: false,
                allow_background_probe: false,
                allow_external_data_egress: false,
                quota_scope_id: "preflight".into(),
                allowed_models: Vec::new(),
                denied_models: Vec::new(),
                max_reasoning_effort: None,
                max_concurrency: 1,
                lease_generation: 0,
                auth_generation: 0,
                cooldown_until: None,
            };
            let mut preset = execution::default_preset();
            preset.sandbox_policy = policy;
            let ctx = TenantContext {
                routing_policy: RoutingPolicy {
                    requested_account_id: None,
                    requested_effort: None,
                    require_native_schema: false,
                    failover_policy: Default::default(),
                    explicit_model: None,
                    allowed_providers: vec![provider],
                    requires_local_tools: true,
                    requires_raw_pdf_vision: false,
                    allow_external_egress: false,
                    allow_paid_fallback: false,
                    max_cost_usd: Default::default(),
                },
                project_instructions: String::new(),
            };
            match PresetCompiler::compile(
                &account,
                &preset,
                &ctx,
                &json!({}),
                cfg.timeouts.probe_rpc_timeout_secs,
            ) {
                Ok(preset) => probes.push(ProbeRoute {
                    bundle: bundle.clone(),
                    credentials: CredentialsMount {
                        host_dir: dir,
                        container_target: credential_target(provider).into(),
                        extra_env: Default::default(),
                    },
                    preset,
                }),
                Err(_) => failures.push(RoutePreflightStatus {
                    provider,
                    policy,
                    healthy: false,
                    reason: Some("preset compilation failed".into()),
                }),
            }
        }
    }
    let mut report = checker.run(&probes, &CliProbeExecutor).await;
    report.packs = agenthub_sandbox::preflight::check_packs(&cfg.capability_packs);
    report.routes.extend(failures);
    Ok(report)
}

const CLEANUP_GRACE: Duration = Duration::from_secs(2);

async fn reap_candidate(
    db: &PgPool,
    node: &str,
    cgroups: Option<&CgroupManager>,
    candidate: &lease::ReclaimingLease,
) -> ServerResult<bool> {
    if let Some(path) = &candidate.cgroup_path {
        let group = cgroups.ok_or_else(|| io::Error::other("cgroup manager unavailable"))?;
        let path = Path::new(path);
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| io::Error::other("invalid cgroup"))?;
        if group.leaf_path(name)? != path {
            return Err(io::Error::other("invalid cgroup path").into());
        }
        if fs::try_exists(path).await? {
            group.kill_and_wait(path, CLEANUP_GRACE).await?;
        }
        let completed =
            lease::complete_lease_reclaim(db, node, candidate.id.into(), candidate.generation)
                .await?;
        if fs::try_exists(path).await? {
            group.kill_and_remove(path, CLEANUP_GRACE).await?;
        }
        Ok(completed)
    } else {
        let identity = match (candidate.process_pgid, candidate.process_start_ticks) {
            (Some(pgid), Some(start_ticks)) => Some(ProcessIdentity { pgid, start_ticks }),
            (None, None) => None,
            _ => return Err(DbError::CleanupPending.into()),
        };
        if let Some(identity) = identity
            && !identity.stopped()?
        {
            identity.signal(Signal::SIGKILL)?;
            let end = tokio::time::Instant::now() + CLEANUP_GRACE;
            loop {
                if identity.stopped()? {
                    break;
                }
                if tokio::time::Instant::now() >= end {
                    return Err(DbError::CleanupPending.into());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        let completed = lease::complete_pgroup_reclaim(
            db,
            node,
            candidate.id.into(),
            candidate.generation,
            |_| {
                identity.map_or(Ok(true), |identity| {
                    identity.stopped().map_err(DbError::from)
                })
            },
        )
        .await?;
        Ok(completed)
    }
}

async fn reap(
    db: &PgPool,
    node: &str,
    cgroups: Option<&CgroupManager>,
    warm_workers: Option<&agenthub_runners::warm_registry::WarmWorkerRegistry>,
) -> ServerResult<bool> {
    let candidates = lease::mark_expired_leases_reclaiming(db, node).await?;
    let mut reclaimed = false;
    for candidate in &candidates {
        match reap_candidate(db, node, cgroups, candidate).await {
            Ok(completed) => {
                if completed && let Some(registry) = warm_workers {
                    registry
                        .remove_reclaimed(
                            candidate.account_id.into(),
                            &lease::LeaseFence {
                                lease_id: candidate.id.into(),
                                owner_instance: candidate.owner_instance.clone(),
                                generation: candidate.generation,
                            },
                        )
                        .await;
                }
                reclaimed |= completed;
            }
            Err(err) => {
                tracing::warn!(
                    lease_id = %candidate.id,
                    account_id = %candidate.account_id,
                    error = %err,
                    "failed to reclaim expired account lease; continuing with remaining candidates"
                );
            }
        }
    }
    Ok(reclaimed)
}

pub async fn reconcile(
    cfg: &AgentHubConfig,
    db: &PgPool,
    cgroups: Option<&CgroupManager>,
) -> ServerResult<()> {
    let node = &cfg.server.node_id;
    sqlx::query("UPDATE account_leases SET state='RECLAIMING' WHERE node_id=$1 AND state='ACTIVE'")
        .bind(node)
        .execute(db)
        .await?;
    reap(db, node, cgroups, None).await?;
    if let Some(cgroups) = cgroups {
        cgroups.reconcile_orphan_cgroups(&HashSet::new()).await?;
    }

    recover_ingest(cfg, db, None).await?;
    recover_http(db, node, None).await?;
    recover_between_routes(db, node, None).await?;
    clean_orphans(cfg, db).await?;
    clean_orphan_files(cfg, db, true).await?;
    Ok(())
}

type ActiveJobs = dashmap::DashMap<Uuid, CancellationToken>;

async fn recover_ingest(
    cfg: &AgentHubConfig,
    db: &PgPool,
    active: Option<&ActiveJobs>,
) -> ServerResult<()> {
    let node = &cfg.server.node_id;
    let ingest: Vec<(Uuid, String, i64)> = sqlx::query_as(
        "SELECT id,owner_instance,job_generation FROM execution_jobs
        WHERE node_id=$1 AND status='INGESTING' AND owner_instance IS NOT NULL",
    )
    .bind(node)
    .fetch_all(db)
    .await?;
    for (id, owner, generation) in ingest {
        if active.is_some_and(|workers| workers.contains_key(&id)) {
            continue;
        }
        storage::remove_dir(&cfg.storage.staging_dir.join(id.to_string())).await?;
        remove_snapshot(&cfg.storage.snapshots_dir.join(id.to_string())).await?;
        agenthub_db::jobs::recover_ingest(db, id.into(), node, &owner, generation).await?;
    }
    Ok(())
}

async fn recover_between_routes(
    db: &PgPool,
    node: &str,
    active: Option<&ActiveJobs>,
) -> ServerResult<()> {
    let between: Vec<(Uuid, String, i64)> = sqlx::query_as("SELECT id,owner_instance,job_generation FROM execution_jobs
        WHERE node_id=$1 AND status IN ('RUNNING','REPAIRING') AND owner_instance IS NOT NULL
        AND NOT EXISTS(SELECT FROM account_leases l WHERE l.job_id=execution_jobs.id AND l.state IN ('ACTIVE','RECLAIMING'))
        AND NOT EXISTS(SELECT FROM execution_attempts a WHERE a.job_id=execution_jobs.id AND a.status='RUNNING')")
        .bind(node).fetch_all(db).await?;
    for (job, owner, generation) in between {
        if active.is_none_or(|workers| !workers.contains_key(&job)) {
            match lease::finish_between_routes(
                db,
                job.into(),
                &owner,
                generation,
                "failed_orphaned",
                None,
            )
            .await
            {
                Ok(()) | Err(DbError::LeaseLost | DbError::LeaseConflict) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
    Ok(())
}

async fn recover_http(db: &PgPool, node: &str, active: Option<&ActiveJobs>) -> ServerResult<()> {
    agenthub_db::api_accounts::reclaim_expired_slots(db).await?;
    let attempts: Vec<(Uuid, String, i64, Uuid)> = sqlx::query_as("SELECT j.id,j.owner_instance,j.job_generation,a.id
        FROM execution_jobs j JOIN execution_attempts a ON a.job_id=j.id WHERE j.node_id=$1 AND j.owner_instance IS NOT NULL
        AND a.route_tier='http_fallback' AND a.status='RUNNING'").bind(node).fetch_all(db).await?;
    for (job, owner, generation, attempt) in attempts {
        if active.is_none_or(|active| !active.contains_key(&job)) {
            lease::recover_http_attempt(db, job.into(), &owner, generation, attempt.into()).await?;
        }
    }
    Ok(())
}

async fn clean_orphans(cfg: &AgentHubConfig, db: &PgPool) -> ServerResult<()> {
    for dir in [&cfg.storage.uploads_dir, &cfg.storage.staging_dir] {
        let mut entries = fs::read_dir(dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            let Some(id) = entry
                .file_name()
                .to_str()
                .and_then(|name| Uuid::parse_str(name).ok())
            else {
                continue;
            };
            let exists: bool =
                sqlx::query_scalar("SELECT EXISTS(SELECT FROM execution_jobs WHERE id=$1)")
                    .bind(id)
                    .fetch_one(db)
                    .await?;
            if !exists {
                storage::remove_dir(&entry.path()).await?;
            }
        }
    }
    let mut entries = fs::read_dir(&cfg.storage.runtime_dir).await?;
    while let Some(entry) = entries.next_entry().await? {
        if entry.file_name().to_str().is_some_and(|name| {
            Uuid::parse_str(name).is_ok() || name.starts_with("agenthub-warm-session-")
        }) {
            remove_runtime_dir(&entry.path()).await?;
        }
    }
    let mut snapshot_entries = fs::read_dir(&cfg.storage.snapshots_dir).await?;
    while let Some(entry) = snapshot_entries.next_entry().await? {
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with(".publish-"))
            && entry.file_type().await?.is_dir()
        {
            remove_snapshot(&entry.path()).await?;
        }
    }
    Ok(())
}

async fn remove_runtime_dir(path: &Path) -> io::Result<()> {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || agenthub_sandbox::workspace::remove_dir_thawed(&path))
        .await?
}

async fn remove_snapshot(path: &Path) -> io::Result<()> {
    fn thaw(path: &Path) -> io::Result<()> {
        use std::{fs, os::unix::fs::PermissionsExt};
        if !fs::symlink_metadata(path)?.is_dir() {
            return Err(io::Error::other("invalid snapshot directory"));
        }
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            let ft = entry.file_type()?;
            if ft.is_dir() {
                thaw(&entry.path())?;
            } else if ft.is_file() {
                let _ = fs::set_permissions(entry.path(), fs::Permissions::from_mode(0o600));
            }
        }
        Ok(())
    }
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || match thaw(&path) {
        Ok(()) => std::fs::remove_dir_all(path),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    })
    .await?
}

async fn clean_orphan_files(cfg: &AgentHubConfig, db: &PgPool, startup: bool) -> ServerResult<()> {
    let mut entries = fs::read_dir(&cfg.storage.files_dir).await?;
    let mut batch = Vec::with_capacity(128);
    while let Some(entry) = entries.next_entry().await? {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if startup
            && (name.starts_with(".upload-") || Uuid::parse_str(name).is_ok())
            && entry.file_type().await?.is_dir()
        {
            storage::remove_dir(&entry.path()).await?;
        }
        if let Some(id) = name
            .strip_suffix(".bin")
            .and_then(|id| Uuid::parse_str(id).ok())
        {
            batch.push((id, entry.path()));
            if batch.len() == 128 {
                remove_unregistered_files(db, &cfg.server.node_id, &batch).await?;
                batch.clear();
            }
        }
    }
    remove_unregistered_files(db, &cfg.server.node_id, &batch).await
}

async fn remove_unregistered_files(
    db: &PgPool,
    node: &str,
    batch: &[(Uuid, std::path::PathBuf)],
) -> ServerResult<()> {
    if batch.is_empty() {
        return Ok(());
    }
    let ids: Vec<_> = batch.iter().map(|(id, _)| *id).collect();
    let registered: HashSet<Uuid> = sqlx::query_scalar(
        "SELECT id FROM uploaded_files WHERE id=ANY($1) AND node_id=$2 AND deleted_at IS NULL",
    )
    .bind(&ids)
    .bind(node)
    .fetch_all(db)
    .await?
    .into_iter()
    .collect();
    for (id, path) in batch {
        if registered.contains(id) {
            continue;
        }
        let mut tx = db.begin().await?;
        if agenthub_db::uploaded_files::lock_file(&mut tx, *id, false).await? {
            // Check again after locking to account for a concurrent upload commit.
            let registered: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT FROM uploaded_files WHERE id=$1 AND node_id=$2 AND deleted_at IS NULL)",
            )
            .bind(id).bind(node).fetch_one(&mut *tx).await?;
            if !registered {
                storage::remove_file(path).await?;
            }
        }
        tx.commit().await?;
    }
    Ok(())
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct CleanupReport {
    pub expired_files_removed: usize,
    pub job_artifacts_cleaned: usize,
    pub orphan_runtime_dirs_removed: usize,
}

#[derive(sqlx::FromRow)]
struct JobArtifactRow {
    upload_dir: Option<String>,
    snapshot_dir: Option<String>,
    finished_at: Option<chrono::DateTime<chrono::Utc>>,
}

pub async fn cleanup_finished_job_artifacts(app: &App, job_id: Uuid) -> ServerResult<bool> {
    let row: Option<JobArtifactRow> = sqlx::query_as(
        "SELECT CASE WHEN request_body_sha256 IS NULL OR status <> 'COMPLETED' THEN upload_dir END AS upload_dir,
        snapshot_dir, finished_at FROM execution_jobs WHERE id=$1 AND node_id=$2",
    )
    .bind(job_id)
    .bind(&app.cfg.server.node_id)
    .fetch_optional(&app.db)
    .await?;
    let Some(row) = row else {
        return Ok(false);
    };
    let (upload_dir, snapshot_dir, finished_at) =
        (row.upload_dir, row.snapshot_dir, row.finished_at);
    if finished_at.is_none() || (upload_dir.is_none() && snapshot_dir.is_none()) {
        return Ok(false);
    }
    let job = job_id.to_string();
    if upload_dir.is_some() {
        storage::remove_dir(&app.cfg.storage.uploads_dir.join(&job)).await?;
    }
    if snapshot_dir.is_some() {
        remove_snapshot(&app.cfg.storage.snapshots_dir.join(&job)).await?;
    }
    sqlx::query(
        "UPDATE execution_jobs SET
            upload_dir = CASE WHEN upload_dir=$3 THEN NULL ELSE upload_dir END,
            snapshot_dir = CASE WHEN snapshot_dir=$4 THEN NULL ELSE snapshot_dir END
        WHERE id=$1 AND node_id=$2 AND finished_at IS NOT NULL",
    )
    .bind(job_id)
    .bind(&app.cfg.server.node_id)
    .bind(&upload_dir)
    .bind(&snapshot_dir)
    .execute(&app.db)
    .await?;
    Ok(true)
}

async fn clean_stale_runtime_dirs(app: &App) -> ServerResult<usize> {
    let max_age = Duration::from_secs(app.cfg.retention.orphan_runtime_max_age_secs);
    let now = SystemTime::now();
    let mut removed = 0usize;
    let mut entries = fs::read_dir(&app.cfg.storage.runtime_dir).await?;
    while let Some(entry) = entries.next_entry().await? {
        let Some(id) = entry
            .file_name()
            .to_str()
            .and_then(|name| Uuid::parse_str(name).ok())
        else {
            continue;
        };
        if app.active.contains_key(&id) {
            continue;
        }
        let Ok(meta) = entry.metadata().await else {
            continue;
        };
        let Ok(modified) = meta.modified() else {
            continue;
        };
        if now.duration_since(modified).is_ok_and(|age| age >= max_age) {
            remove_runtime_dir(&entry.path()).await?;
            removed += 1;
        }
    }
    Ok(removed)
}

pub async fn clean_retention(app: &App) -> ServerResult<CleanupReport> {
    let cfg = &app.cfg;
    let node = &cfg.server.node_id;
    let mut report = CleanupReport::default();
    clean_orphan_files(cfg, &app.db, false).await?;
    for entry in retention::expired_files(&app.db, node, 128).await? {
        storage::remove_file(&cfg.storage.files_dir.join(format!("{}.bin", entry.id))).await?;
        agenthub_db::uploaded_files::mark_deleted(&app.db, entry.tenant_id.into(), entry.id, node)
            .await?;
        report.expired_files_removed += 1;
    }
    for entry in retention::expired_artifacts(&app.db, node, &cfg.retention, 128).await? {
        let job = entry.job_id.to_string();
        if entry.upload_dir.is_some() {
            storage::remove_dir(&cfg.storage.uploads_dir.join(&job)).await?;
        }
        if entry.snapshot_dir.is_some() {
            remove_snapshot(&cfg.storage.snapshots_dir.join(&job)).await?;
        }
        if entry.result_artifact_path.is_some() {
            storage::remove_dir(&cfg.storage.results_dir.join(&job)).await?;
        }
        retention::acknowledge_artifacts(&app.db, node, &entry).await?;
        report.job_artifacts_cleaned += 1;
    }
    report.orphan_runtime_dirs_removed = clean_stale_runtime_dirs(app).await?;
    retention::purge(&app.db, &cfg.retention, 128).await?;
    Ok(report)
}

async fn maintenance(app: App) {
    let mut reaper = tokio::time::interval(Duration::from_secs(
        app.cfg.leases.reaper_interval_secs.max(1),
    ));
    let mut retention = tokio::time::interval(Duration::from_secs(
        app.cfg.retention.retention_poll_interval_secs.max(1),
    ));
    let mut queue_expiry = tokio::time::interval(Duration::from_millis(200));
    loop {
        tokio::select! {
            biased;
            () = app.stop.cancelled() => break,
            _ = queue_expiry.tick() => {
                if execution::expire_queued(&app).await.is_err() {
                    tracing::warn!("queue deadline reconciliation deferred");
                }
            }
            _ = reaper.tick() => {
                match reap(&app.db, &app.cfg.server.node_id, app.cgroups.as_ref(), Some(&app.warm_workers)).await {
                    Ok(true) => app.lease_released.notify_waiters(),
                    Ok(false) => {}
                    Err(_) => tracing::warn!("lease cleanup deferred"),
                }
                if recover_ingest(&app.cfg, &app.db, Some(&app.active)).await.is_err() {
                    tracing::warn!("ingest reconciliation deferred");
                }
                if recover_between_routes(&app.db, &app.cfg.server.node_id, Some(&app.active)).await.is_err() {
                    tracing::warn!("between-route reconciliation deferred");
                }
                if recover_http(&app.db, &app.cfg.server.node_id, Some(&app.active)).await.is_err() {
                    tracing::warn!("HTTP attempt reconciliation deferred");
                }
            }
            _ = retention.tick() => {
                if clean_retention(&app).await.is_err() { tracing::warn!("retention cleanup deferred"); }
            }
        }
    }
}

async fn maintain_node_lock(leader: &mut PgConnection) {
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        if !tokio::time::timeout(
            Duration::from_secs(2),
            sqlx::query("SELECT 1").execute(&mut *leader),
        )
        .await
        .is_ok_and(|result| result.is_ok())
        {
            return;
        }
    }
}

pub async fn run(
    app: App,
    listener: TcpListener,
    shutdown: impl Future<Output = ()>,
    mut leader: PgConnection,
) -> ServerResult<()> {
    run_with_lock_monitor(app, listener, shutdown, maintain_node_lock(&mut leader)).await
}

async fn run_with_lock_monitor(
    app: App,
    listener: TcpListener,
    shutdown: impl Future<Output = ()>,
    leader_lost: impl Future<Output = ()>,
) -> ServerResult<()> {
    // Construct fallible runtime transports BEFORE spawning any background or HTTP tasks
    // so startup errors (e.g., invalid custom_ca_bundle_path) never leak detached tasks.
    let webhook_transport = Arc::new(HttpsTransport::new(app.cfg.webhooks.clone())?);
    let http_stop = CancellationToken::new();
    let server_stop = http_stop.clone();
    let router = routes::router(app.clone());
    let mut http = tokio::spawn(async move {
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(server_stop.cancelled_owned())
        .await
    });
    let queue = tokio::spawn(execution::dispatch(app.clone()));
    let job_events = tokio::spawn(execution::listen_job_events(app.clone()));
    let maintenance = tokio::spawn(maintenance(app.clone()));
    let worker = WebhookOutboxWorker {
        db: app.db.clone(),
        config: app.cfg.webhooks.clone(),
        transport: webhook_transport,
    };
    let webhooks = tokio::spawn(worker.run(app.stop.clone()));
    let mut http_finished = false;
    let mut failure = None;
    tokio::select! {
        () = shutdown => {},
        () = leader_lost => { failure = Some("database node lock connection lost".into()); },
        result = &mut http => { http_finished = true; failure = result.as_ref().err().map(|e| e.to_string())
            .or_else(|| result.ok().and_then(|result| result.err().map(|e| e.to_string()))); },
    }
    app.stopping.store(true, Ordering::Release);
    app.stop.cancel();
    if let Some(auth) = &app.auth {
        auth.begin_shutdown();
    }
    let grace = Duration::from_secs(app.cfg.server.shutdown_grace_secs);
    let drain = async {
        let http_drain = async {
            if !http_finished {
                tokio::time::sleep(grace.min(Duration::from_millis(150))).await;
                http_stop.cancel();
                let _ = http.await;
            }
            if let Some(auth) = &app.auth {
                auth.shutdown().await;
            }
        };
        let _ = tokio::join!(queue, job_events, maintenance, webhooks, http_drain);
        let _ = app.warm_workers.shutdown_all().await;
    };
    tokio::pin!(drain);
    let exceeded_grace = tokio::time::timeout(grace, &mut drain).await.is_err();
    if exceeded_grace {
        tracing::warn!("shutdown grace expired");
        if tokio::time::timeout(Duration::from_secs(8), &mut drain)
            .await
            .is_err()
        {
            // Some requests or workers may still own filesystem or database work.
            // The next process reconciles after acquiring the node locks.
            return Err(io::Error::other("shutdown cleanup deferred to startup").into());
        }
    }
    if failure.is_none()
        && exceeded_grace
        && !tokio::time::timeout(
            Duration::from_secs(4),
            reconcile(&app.cfg, &app.db, app.cgroups.as_ref()),
        )
        .await
        .is_ok_and(|result| result.is_ok())
    {
        failure = Some("shutdown cleanup could not be confirmed".into());
    }
    if tokio::time::timeout(Duration::from_secs(2), app.db.close())
        .await
        .is_err()
    {
        failure.get_or_insert_with(|| "database connections did not close before shutdown".into());
    }
    if let Some(failure) = failure {
        return Err(io::Error::other(failure).into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use dashmap::DashMap;
    use sqlx::postgres::PgPoolOptions;
    use std::sync::atomic::AtomicBool;
    use tokio::sync::{Notify, broadcast};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

    #[tokio::test]
    async fn run_rejects_invalid_custom_ca_bundle_before_spawning_tasks() -> TestResult {
        let mut cfg: AgentHubConfig =
            toml::from_str(include_str!("../../../config/agenthub.example.toml"))?;
        cfg.webhooks.custom_ca_bundle_path = Some("/nonexistent/agenthub-ca-bundle.pem".into());
        let db = PgPoolOptions::new()
            .connect_lazy("postgres://postgres:postgres@127.0.0.1:5432/agenthub")?;
        let app = App(Arc::new(crate::Server {
            cfg: Arc::new(cfg),
            db,
            owner: "test".into(),
            bin: std::path::PathBuf::from("agenthub-server"),
            cgroups: None,
            auth: None,
            pepper: RedactedString::new(String::new()),
            admin_token: RedactedString::new(String::new()),
            preflight: PreflightReport {
                checked_at: chrono::Utc::now(),
                bwrap_ok: false,
                ingest_sandbox_ok: false,
                cgroup_v2_ok: false,
                routes: Vec::new(),
                packs: Vec::new(),
            },
            manifest_validator: crate::manifest_validator()?,
            http_routes: Vec::new(),
            stop: CancellationToken::new(),
            stopping: AtomicBool::new(false),
            wake_jobs: Notify::new(),
            job_events: broadcast::channel(16).0,
            lease_released: Arc::new(Notify::new()),
            active: DashMap::new(),
            upload_slots: DashMap::new(),
            streams: DashMap::new(),
            warm_workers: Arc::new(agenthub_runners::warm_registry::WarmWorkerRegistry::new(
                Duration::from_secs(60),
            )),
            skill_resolver: Arc::new(agenthub_sandbox::SkillResolver::from_roots(Vec::new())?),
            validator_sem: Arc::new(tokio::sync::Semaphore::new(1)),
        }));
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;

        let res = run_with_lock_monitor(
            app,
            listener,
            std::future::pending::<()>(),
            std::future::pending::<()>(),
        )
        .await;
        assert!(res.is_err());

        // Listener was dropped without spawning an HTTP task, so connecting must fail immediately.
        assert!(tokio::net::TcpStream::connect(addr).await.is_err());
        Ok(())
    }
}
