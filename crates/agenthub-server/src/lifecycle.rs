use std::{
    collections::HashSet,
    io,
    net::SocketAddr,
    path::Path,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use agenthub_core::{
    config::{AgentHubConfig, CgroupMode},
    models::{
        AccountPolicy, AccountStatus, AgentPreset, ContractTier, ProviderKind, RoutingPolicy,
        SandboxPolicy,
    },
    preset_compiler::{PresetCompiler, TenantContext},
    validation::validate_json_schema,
};
use agenthub_db::{DbError, lease, retention};
use agenthub_sandbox::{
    CgroupManager, CliBundleMount, CredentialsMount, PreflightReport, ProcessIdentity,
    RoutePreflightStatus,
    preflight::{CliProbeExecutor, ProbeRoute, StartupPreflight},
};
use nix::sys::signal::Signal;
use serde_json::json;
use sqlx::{PgConnection, PgPool};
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

pub async fn seed(cfg: &AgentHubConfig, db: &PgPool) -> ServerResult<()> {
    let mut entries = fs::read_dir(&cfg.storage.seed_presets_dir).await?;
    while let Some(entry) = entries.next_entry().await? {
        if !entry.file_type().await?.is_file()
            || entry.path().extension().is_none_or(|ext| ext != "toml")
        {
            continue;
        }
        let mut preset: AgentPreset = toml::from_str(&fs::read_to_string(entry.path()).await?)?;
        load_preset_schema(cfg, &mut preset).await?;
        agenthub_db::presets::seed(db, &preset).await?;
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
        && (cfg.sandbox.cgroup_mode != CgroupMode::StrictV2 || report.cgroup_v2_ok)
}

pub fn provider_name(provider: ProviderKind) -> &'static str {
    match provider {
        ProviderKind::Agy => "agy",
        ProviderKind::Codex => "codex",
        ProviderKind::Claude => "claude",
        ProviderKind::Gemini => "gemini",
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

pub fn credential_target(provider: ProviderKind) -> &'static str {
    match provider {
        ProviderKind::Codex => "/home/runner/.codex",
        ProviderKind::Claude => "/home/runner/.claude",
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
        return Ok(checker.host_only().await);
    }

    let scratch = tempfile::tempdir_in(&cfg.storage.runtime_dir)?;
    let mut probes = Vec::new();
    let mut failures = Vec::new();
    for &provider in cfg.cli_bundles.keys() {
        let Some(bundle) = bundle(cfg, provider) else {
            continue;
        };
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
    report.routes.extend(failures);
    Ok(report)
}

const CLEANUP_GRACE: Duration = Duration::from_secs(2);

async fn reap(db: &PgPool, node: &str, cgroups: Option<&CgroupManager>) -> ServerResult<()> {
    let candidates = lease::mark_expired_leases_reclaiming(db, node).await?;
    for candidate in candidates {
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
            lease::complete_lease_reclaim(db, node, candidate.id.into(), candidate.generation)
                .await?;
            if fs::try_exists(path).await? {
                group.kill_and_remove(path, CLEANUP_GRACE).await?;
            }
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
            lease::complete_pgroup_reclaim(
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
        }
    }
    Ok(())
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
    reap(db, node, cgroups).await?;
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
        WHERE node_id=$1 AND status='RUNNING' AND owner_instance IS NOT NULL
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
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| Uuid::parse_str(name).is_ok())
        {
            storage::remove_dir(&entry.path()).await?;
        }
    }
    Ok(())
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
            if entry.file_type()?.is_dir() {
                thaw(&entry.path())?;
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

async fn clean_retention(app: &App) -> ServerResult<()> {
    let cfg = &app.cfg;
    let node = &cfg.server.node_id;
    clean_orphan_files(cfg, &app.db, false).await?;
    for entry in retention::expired_files(&app.db, node, 128).await? {
        storage::remove_file(&cfg.storage.files_dir.join(format!("{}.bin", entry.id))).await?;
        agenthub_db::uploaded_files::mark_deleted(&app.db, entry.tenant_id.into(), entry.id, node)
            .await?;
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
    }
    retention::purge(&app.db, &cfg.retention, 128).await?;
    Ok(())
}

async fn maintenance(app: App) {
    let mut reaper = tokio::time::interval(Duration::from_secs(
        app.cfg.leases.reaper_interval_secs.max(1),
    ));
    let mut retention = tokio::time::interval(Duration::from_secs(30));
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
                if reap(&app.db, &app.cfg.server.node_id, app.cgroups.as_ref()).await.is_err() {
                    tracing::warn!("lease cleanup deferred");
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
    let maintenance = tokio::spawn(maintenance(app.clone()));
    let worker = WebhookOutboxWorker {
        db: app.db.clone(),
        config: app.cfg.webhooks.clone(),
        transport: Arc::new(HttpsTransport {
            allowed_host_suffixes: app.cfg.webhooks.allowed_host_suffixes.clone(),
            timeout: Duration::from_secs(app.cfg.webhooks.request_timeout_secs),
        }),
    };
    let webhooks = tokio::spawn(worker.run(app.stop.clone()));
    let mut http_finished = false;
    let mut failure = None;
    tokio::select! {
        () = shutdown => {},
        () = maintain_node_lock(&mut leader) => { failure = Some("database node lock connection lost".into()); },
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
        let _ = tokio::join!(queue, maintenance, webhooks, http_drain);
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
