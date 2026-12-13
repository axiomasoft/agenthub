pub mod cli_admin;
pub mod webhook_worker;

mod auth_mw;
mod error;
mod execution;
mod lifecycle;
pub mod packs;
mod routes;
mod storage;

use std::{
    io,
    path::{Path, PathBuf},
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};

use agenthub_auth::{
    AuthManager,
    secrets::{RedactedString, resolve_secret_ref},
};
use agenthub_core::config::{AgentHubConfig, CgroupMode};
use agenthub_runners::{orchestrator::HttpRoute, warm_registry::WarmWorkerRegistry};
use agenthub_sandbox::{CgroupManager, PreflightReport};
use dashmap::DashMap;
use sqlx::{
    Connection, PgConnection, PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use tokio::{
    net::TcpListener,
    sync::{Notify, Semaphore, broadcast},
};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::{
    EnvFilter, filter::filter_fn, layer::SubscriberExt, util::SubscriberInitExt,
};
use uuid::Uuid;

#[derive(Clone)]
struct App(Arc<Server>);
impl std::ops::Deref for App {
    type Target = Server;
    fn deref(&self) -> &Server {
        &self.0
    }
}

struct Server {
    cfg: Arc<AgentHubConfig>,
    db: PgPool,
    owner: String,
    bin: PathBuf,
    cgroups: Option<CgroupManager>,
    auth: Option<AuthManager>,
    pepper: RedactedString,
    admin_token: RedactedString,
    preflight: PreflightReport,
    manifest_validator: jsonschema::Validator,
    http_routes: Vec<Arc<HttpRoute>>,
    stop: CancellationToken,
    stopping: AtomicBool,
    wake_jobs: Notify,
    job_events: broadcast::Sender<execution::JobEvent>,
    lease_released: Arc<Notify>,
    active: DashMap<Uuid, CancellationToken>,
    upload_slots: DashMap<Uuid, Arc<Semaphore>>,
    streams: DashMap<Uuid, broadcast::Sender<execution::StreamUpdate>>,
    warm_workers: Arc<WarmWorkerRegistry>,
    skill_resolver: Arc<agenthub_sandbox::SkillResolver>,
    validator_sem: Arc<Semaphore>,
}

impl Server {
    fn notify_job_event(&self, event: execution::JobEvent) {
        let _ = self.job_events.send(event);
    }
}

pub type ServerResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub fn init_tracing() -> ServerResult<()> {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info"))
        .add_directive("embacle::http_api=warn".parse()?)
        .add_directive("embacle::http_api::openai_compatible=warn".parse()?)
        .add_directive("embacle::vendor_log=error".parse()?)
        .add_directive("embacle::http_api::client=warn".parse()?);
    // A second filter caps every descendant, even when RUST_LOG names a narrower span or target.
    let privacy = filter_fn(|meta| {
        use tracing::Level;
        let target = meta.target();
        let in_module = |module| {
            target == module
                || target
                    .strip_prefix(module)
                    .is_some_and(|suffix| suffix.starts_with("::"))
        };
        let http_api = in_module("embacle::http_api");
        // Fallback and HTTP retry warnings can format errors containing upstream response bodies.
        if (http_api || in_module("embacle::fallback")) && meta.fields().field("error").is_some() {
            false
        } else if in_module("embacle::vendor_log") {
            *meta.level() <= Level::ERROR
        } else if http_api
            || ["reqwest", "hyper", "hyper_util", "h2", "tungstenite"]
                .into_iter()
                .any(in_module)
        {
            *meta.level() <= Level::WARN
        } else {
            true
        }
    });
    tracing_subscriber::registry()
        .with(filter)
        .with(privacy)
        .with(
            tracing_subscriber::fmt::layer()
                .json()
                .with_current_span(false)
                .with_span_list(false),
        )
        .try_init()?;
    Ok(())
}

pub fn load_config(path: &Path) -> ServerResult<AgentHubConfig> {
    let mut cfg: AgentHubConfig = toml::from_str(&std::fs::read_to_string(path)?)?;
    if let Ok(addr) = std::env::var("AGENTHUB_SERVER_BIND_ADDR") {
        cfg.server.bind_addr = addr.parse()?;
    }
    if let Ok(node_id) = std::env::var("AGENTHUB_SERVER_NODE_ID") {
        cfg.server.node_id = node_id;
    }
    if let Ok(ip) = std::env::var("AGENTHUB_ADMIN_PROXY_IP") {
        cfg.server.admin_proxy_ip = Some(ip.parse()?);
    }
    if let Ok(allow) = std::env::var("AGENTHUB_ADMIN_ALLOW_LOOPBACK") {
        cfg.server.admin_allow_loopback = allow.parse()?;
    }
    if let Ok(mode) = std::env::var("AGENTHUB_SANDBOX_CGROUP_MODE") {
        cfg.sandbox.cgroup_mode = match mode.as_str() {
            "fallback_pgroup" => CgroupMode::FallbackPgroup,
            "strict_v2" => CgroupMode::StrictV2,
            _ => return Err(io::Error::other("invalid cgroup mode").into()),
        };
    }
    if let Ok(url) = std::env::var("AGENTHUB_DOCLING_OCR_BASE_URL") {
        cfg.docling_ocr.base_url = url;
    }
    if let Ok(enabled) = std::env::var("AGENTHUB_DOCLING_OCR_ENABLED") {
        cfg.docling_ocr.enabled = enabled.parse()?;
    }
    if let Ok(workers) = std::env::var("AGENTHUB_SERVER_MAX_CONCURRENT_WORKERS") {
        cfg.server.max_concurrent_workers = workers.parse()?;
    }
    if cfg.server.max_concurrent_workers == 0 {
        return Err(io::Error::other("max_concurrent_workers must be >= 1").into());
    }
    if let Ok(allow) = std::env::var("AGENTHUB_WEBHOOK_ALLOW_PRIVATE_DESTINATIONS") {
        cfg.webhooks.allow_private_destinations = allow.parse()?;
    }
    if let Ok(allow) = std::env::var("AGENTHUB_WEBHOOK_ALLOW_HTTP_FOR_PRIVATE") {
        cfg.webhooks.allow_http_for_private = allow.parse()?;
    }
    if let Ok(hosts) = std::env::var("AGENTHUB_ALLOWED_INTERNAL_HOSTS") {
        let parsed: Vec<String> = hosts
            .split(',')
            .map(str::trim)
            .filter(|host| !host.is_empty())
            .map(str::to_owned)
            .collect();
        cfg.ssrf.allowed_internal_hosts = parsed.clone();
        cfg.webhooks.allowed_internal_hosts = parsed;
    }
    if let Ok(hosts) = std::env::var("AGENTHUB_WEBHOOK_ALLOWED_INTERNAL_HOSTS") {
        cfg.webhooks.allowed_internal_hosts = hosts
            .split(',')
            .map(str::trim)
            .filter(|host| !host.is_empty())
            .map(str::to_owned)
            .collect();
    }
    if let Ok(path) = std::env::var("AGENTHUB_WEBHOOK_CUSTOM_CA_BUNDLE_PATH") {
        let trimmed = path.trim();
        cfg.webhooks.custom_ca_bundle_path = (!trimmed.is_empty()).then(|| PathBuf::from(trimmed));
    }
    cfg.validate()?;
    Ok(cfg)
}

pub async fn preflight(cfg: &AgentHubConfig, host_only: bool) -> ServerResult<()> {
    let report = lifecycle::preflight(cfg, &std::env::current_exe()?, host_only).await?;
    println!("{}", serde_json::to_string(&report)?);
    if !lifecycle::host_ready(cfg, &report)
        || (!host_only && report.routes.iter().any(|route| !route.healthy))
    {
        return Err(io::Error::other("preflight failed").into());
    }
    Ok(())
}

pub async fn serve(cfg: AgentHubConfig) -> ServerResult<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut sigterm = signal(SignalKind::terminate())?;
    let mut sigint = signal(SignalKind::interrupt())?;
    let shutdown = async {
        tokio::select! {
            _ = sigterm.recv() => {},
            _ = sigint.recv() => {},
        }
    };
    tokio::pin!(shutdown);
    let (app, listener, leader, _lock) = tokio::select! {
        biased;
        () = &mut shutdown => return Ok(()),
        result = start(cfg) => result?,
    };
    lifecycle::run(app, listener, shutdown, leader).await
}

async fn start(
    cfg: AgentHubConfig,
) -> ServerResult<(App, TcpListener, PgConnection, std::fs::File)> {
    let cfg = Arc::new(cfg);
    let owner = Uuid::new_v4().to_string();
    lifecycle::prepare_storage(&cfg).await?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(cfg.storage.locks_dir.join(format!(
            "node-{}.lock",
            storage::digest(cfg.server.node_id.as_bytes())
        )))?;
    lock.try_lock()?;
    let pepper = resolve_secret_ref(&cfg.server.client_key_pepper_secret_ref)?;
    let admin_token = resolve_secret_ref(&cfg.server.admin_token_secret_ref)?;
    let db_url = std::env::var(&cfg.database.url_env)
        .map_err(|_| io::Error::other("database URL is unavailable"))?;
    let lock_timeout = format!("{}ms", cfg.database.lock_timeout_ms);
    let options = db_url
        .parse::<PgConnectOptions>()
        .map_err(|_| io::Error::other("invalid database URL"))?
        .options([("lock_timeout", &lock_timeout)]);
    let mut leader = tokio::time::timeout(
        Duration::from_secs(cfg.database.acquire_timeout_secs),
        PgConnection::connect_with(&options),
    )
    .await??;
    let acquired: bool = sqlx::query_scalar(
        "SELECT pg_try_advisory_lock(6,hashtext(current_schema()::text || ':' || $1::text))",
    )
    .bind(&cfg.server.node_id)
    .fetch_one(&mut leader)
    .await?;
    if !acquired {
        return Err(io::Error::other("another supervisor owns this database node").into());
    }
    let db = PgPoolOptions::new()
        .max_connections(cfg.database.max_connections.try_into()?)
        .acquire_timeout(Duration::from_secs(cfg.database.acquire_timeout_secs))
        .connect_with(options)
        .await?;
    agenthub_db::MIGRATOR.run(&db).await?;
    lifecycle::seed(&cfg, &db).await?;
    lifecycle::sync_declarative_config(&cfg, &db, &pepper).await?;
    let bin = std::env::current_exe()?;
    let cgroups =
        CgroupManager::with_mode(cfg.sandbox.cgroup_root.clone(), cfg.sandbox.cgroup_mode).ok();
    lifecycle::reconcile(&cfg, &db, cgroups.as_ref()).await?;
    let preflight = lifecycle::preflight(&cfg, &bin, false).await?;
    let warm_workers = Arc::new(
        WarmWorkerRegistry::with_leases(
            Duration::from_secs(cfg.scheduler.warm_worker_idle_ttl_secs),
            db.clone(),
            i32::try_from(cfg.leases.ttl_secs)?,
        )
        .with_runtime_dir(cfg.storage.runtime_dir.clone()),
    );
    let warm_for_auth = warm_workers.clone();
    let auth = AuthManager::new(db.clone(), cfg.clone(), owner.clone())
        .ok()
        .map(|manager| {
            manager.with_warm_evictor(move |account_id| {
                let warm = warm_for_auth.clone();
                async move {
                    warm.evict_account(account_id)
                        .await
                        .map_err(|e| e.to_string())
                }
            })
        });

    let mut fallback_configs = Vec::new();
    let mut fallback_keys = std::collections::HashMap::new();
    for route in &cfg.http_fallbacks {
        if let Ok(secret) = resolve_secret_ref(&route.secret_ref) {
            fallback_configs.push(route.clone());
            fallback_keys.insert(route.secret_ref.clone(), secret);
        } else {
            tracing::warn!(route = %route.route_name, "HTTP fallback unavailable");
        }
    }
    let http_routes = HttpRoute::configured(&fallback_configs, |reference| {
        fallback_keys
            .get(reference)
            .map(|key| key.expose().to_owned())
            .ok_or_else(|| embacle::types::RunnerError::config("fallback secret unavailable"))
    })?
    .into_iter()
    .map(Arc::new)
    .collect();

    let manifest_validator = manifest_validator()?;
    let skill_resolver = Arc::new(agenthub_sandbox::SkillResolver::from_config(&cfg)?);
    let validator_sem = Arc::new(Semaphore::new(
        std::thread::available_parallelism()
            .map(|n| (n.get() / 2).max(1))
            .unwrap_or(1),
    ));
    let app = App(Arc::new(Server {
        cfg,
        owner,
        db,
        bin,
        cgroups,
        auth,
        pepper,
        admin_token,
        preflight,
        manifest_validator,
        http_routes,
        stop: CancellationToken::new(),
        stopping: AtomicBool::new(false),
        wake_jobs: Notify::new(),
        job_events: broadcast::channel(1024).0,
        lease_released: Arc::new(Notify::new()),
        active: DashMap::new(),
        upload_slots: DashMap::new(),
        streams: DashMap::new(),
        warm_workers,
        skill_resolver,
        validator_sem,
    }));
    let listener = TcpListener::bind(app.cfg.server.bind_addr).await?;
    Ok((app, listener, leader, lock))
}

fn manifest_validator() -> ServerResult<jsonschema::Validator> {
    let manifest_schema: serde_json::Value = serde_json::from_str(include_str!(
        "../../../config/schemas/request_manifest.v1.schema.json"
    ))?;
    Ok(jsonschema::options()
        .should_validate_formats(true)
        .build(&manifest_schema)?)
}

pub async fn load_validated_seed_presets(
    cfg: &AgentHubConfig,
) -> ServerResult<Vec<agenthub_core::models::AgentPreset>> {
    lifecycle::load_seed_presets(cfg).await
}

pub fn resolve_worker_trace(
    upload: &Path,
    id: Uuid,
    generation: i64,
) -> agenthub_core::TraceContext {
    execution::resolve_worker_trace(upload, id, generation)
}

pub fn parse_idempotency_key(headers: &axum::http::HeaderMap) -> Result<Option<String>, String> {
    routes::documents::idempotency(headers).map_err(|err| err.message)
}

pub(crate) fn app_for_config(cfg: AgentHubConfig, db: PgPool) -> ServerResult<App> {
    let warm_workers = Arc::new(
        WarmWorkerRegistry::with_leases(
            Duration::from_secs(cfg.scheduler.warm_worker_idle_ttl_secs),
            db.clone(),
            i32::try_from(cfg.leases.ttl_secs)?,
        )
        .with_runtime_dir(cfg.storage.runtime_dir.clone()),
    );
    let skill_resolver = Arc::new(agenthub_sandbox::SkillResolver::from_config(&cfg)?);
    let validator_sem = Arc::new(Semaphore::new(
        std::thread::available_parallelism()
            .map(|n| (n.get() / 2).max(1))
            .unwrap_or(1),
    ));
    Ok(App(Arc::new(Server {
        cfg: Arc::new(cfg),
        db,
        owner: "router".into(),
        bin: PathBuf::from("agenthub-server"),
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
        manifest_validator: manifest_validator()?,
        http_routes: Vec::new(),
        stop: CancellationToken::new(),
        stopping: AtomicBool::new(false),
        wake_jobs: Notify::new(),
        job_events: broadcast::channel(1024).0,
        lease_released: Arc::new(Notify::new()),
        active: DashMap::new(),
        upload_slots: DashMap::new(),
        streams: DashMap::new(),
        warm_workers,
        skill_resolver,
        validator_sem,
    })))
}

pub fn router_for_config(cfg: AgentHubConfig, db: PgPool) -> ServerResult<axum::Router> {
    Ok(routes::router(app_for_config(cfg, db)?))
}
