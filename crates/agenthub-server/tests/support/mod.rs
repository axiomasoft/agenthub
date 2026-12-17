use std::{
    error::Error,
    fs, io,
    net::SocketAddr,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use agenthub_core::{
    TenantId,
    config::{AgentHubConfig, CgroupMode, CliBundleConfig, HttpFallbackConfig, HttpPricing},
    models::ProviderKind,
};
use agenthub_db::clients::{self, Client};
use axum::{
    Json, Router,
    extract::{Request, State},
    response::IntoResponse,
    routing::post,
};
use hmac::{Hmac, Mac};
use reqwest::{
    Client as HttpClient, RequestBuilder, StatusCode,
    multipart::{Form, Part},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sha2::Sha256;
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
    types::Json as PgJson,
};
use tokio::{
    net::TcpListener,
    process::{Child, Command},
    task::JoinHandle,
};
use url::Url;
use uuid::Uuid;

pub type TestResult<T = ()> = std::result::Result<T, Box<dyn Error + Send + Sync>>;
pub const ADMIN_DN: &str = "CN=agenthub-test";
pub const ADMIN_TOKEN: &str = "admin-token-e2e-canary";
pub const CLIENT_PEPPER: &str = "client-pepper-e2e";
const CLIENT_SECRET: &str = "client-secret-e2e-canary";
const CONFIG: &str = include_str!("../../../../config/agenthub.example.toml");
const HARNESS: &str = include_str!("../../../../plan/examples/mock_cli/mock_cli_harness.sh");
pub const GGE: &str = r#"<Construction><Object><LocalEstimate GrandTotal="14640.00">
  <Section Number="1" LimitedChargesTotal="0.00"><SectionTotal>12000.00</SectionTotal>
  <Position Number="1" Quantity="10" UnitPrice="1200.00" Coefficient="1" Index="1" Total="12000.00"/>
  </Section></LocalEstimate></Object></Construction>"#;

pub struct Database {
    pub db: PgPool,
    admin: PgPool,
    schema: String,
    pub url: Url,
}
impl Database {
    pub async fn open() -> TestResult<Self> {
        let url = std::env::var("TEST_DATABASE_URL")
            .map_err(|_| "TEST_DATABASE_URL must point to PostgreSQL 17 for this test")?;
        let mut url = Url::parse(&url)?;
        let admin = PgPoolOptions::new()
            .max_connections(2)
            .connect(url.as_str())
            .await?;
        let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
            .fetch_one(&admin)
            .await?;
        assert_eq!(version / 10000, 17, "phase 6 requires PostgreSQL 17");
        let schema = format!("agenthub_e2e_{}", Uuid::new_v4().simple());
        sqlx::query(&format!("CREATE SCHEMA {schema}"))
            .execute(&admin)
            .await?;
        let path = format!("{schema},public");
        let existing = url
            .query_pairs()
            .find(|(k, _)| k == "options")
            .map(|(_, v)| v.into_owned())
            .unwrap_or_default();
        let options = format!("{existing} -c search_path={path}");
        let pairs: Vec<_> = url
            .query_pairs()
            .filter(|(k, _)| k != "options")
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        url.query_pairs_mut()
            .clear()
            .extend_pairs(pairs)
            .append_pair("options", &options);
        let connect = url.as_str().parse::<PgConnectOptions>()?;
        let db = PgPoolOptions::new()
            .max_connections(10)
            .connect_with(connect)
            .await?;
        agenthub_db::MIGRATOR.run(&db).await?;
        Ok(Self {
            db,
            admin,
            schema,
            url,
        })
    }
    pub async fn close(self) -> TestResult {
        self.db.close().await;
        sqlx::query(&format!("DROP SCHEMA {} CASCADE", self.schema))
            .execute(&self.admin)
            .await?;
        self.admin.close().await;
        Ok(())
    }
}

// Mirror the selected image's preset layout without requiring an installed CLI pack.
fn fixture_config(root: &Path) -> TestResult<AgentHubConfig> {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let fragment = if cfg!(feature = "pack-document-analysis") {
        include_str!("../../../../packs/document-analysis/agenthub.toml")
    } else {
        ""
    };
    let mut config: AgentHubConfig = toml::from_str(&format!("{CONFIG}{fragment}"))?;
    let seeds = root.join("seed_presets");
    fs::create_dir(&seeds)?;
    let install = |name: &str| {
        fs::copy(
            repo.join("config/seed_presets").join(name),
            seeds.join(name),
        )
    };
    install("code-architect.toml")?;
    if cfg!(feature = "pack-document-analysis") {
        install("structured-document-extractor.toml")?;
        let source = repo.join("packs/document-analysis");
        let mount = root.join("document-analysis");
        fs::create_dir(&mount)?;
        fs::set_permissions(&mount, fs::Permissions::from_mode(0o555))?;
        let pack = config
            .capability_packs
            .get_mut("document-analysis")
            .ok_or("missing document-analysis runtime configuration")?;
        pack.mount_dir = mount;
        pack.skills_dir = Some(source.join("skills"));
        pack.manifest = Some(source.join("pack.toml"));
        // The CLI fixture inspects snapshots and never invokes the system tools.
        pack.requires_binaries.clear();
    }
    config.storage.seed_presets_dir = seeds;
    config.storage.schemas_dir = repo.join("config/schemas");
    config.storage.skills_root_dir = root.join("skills");
    fs::create_dir(&config.storage.skills_root_dir)?;
    Ok(config)
}

#[tokio::test]
async fn fixture_presets_match_server_features_without_database() -> TestResult {
    let root = tempfile::tempdir()?;
    let mut config = fixture_config(root.path())?;
    config.validate()?;
    let presets = agenthub_server::load_validated_seed_presets(&config).await?;
    let slugs: Vec<_> = presets.iter().map(|p| p.slug.as_str()).collect();
    if cfg!(feature = "pack-document-analysis") {
        assert_eq!(slugs, ["code-architect", "structured-document-extractor"]);
        config.capability_packs.clear();
    } else {
        assert_eq!(slugs, ["code-architect"]);
        assert!(config.capability_packs.is_empty());
        fs::write(
            config.storage.seed_presets_dir.join("extra.toml"),
            include_str!("../../../../config/seed_presets/structured-document-extractor.toml"),
        )?;
    }
    let failure = agenthub_server::load_validated_seed_presets(&config)
        .await
        .err()
        .ok_or("undeclared preset pack was accepted")?;
    assert!(failure.to_string().contains("not declared in config"));
    Ok(())
}

pub struct Harness {
    pub db: Database,
    pub root: tempfile::TempDir,
    pub config: AgentHubConfig,
    pub client: HttpClient,
    pub tenant: TenantId,
    pub bearer: String,
    pub child: Option<Child>,
    logs: PathBuf,
    config_path: PathBuf,
}

impl Harness {
    pub async fn setup() -> TestResult<Self> {
        let db = Database::open().await?;
        let root = tempfile::tempdir()?;
        let mut config = fixture_config(root.path())?;
        let data = root.path().join("data");
        config.server.bind_addr = ephemeral_addr().await?;
        config.server.node_id = "node-e2e".into();
        config.server.shutdown_grace_secs = 5;
        config.storage.data_root = data.clone();
        config.storage.profiles_dir = data.join("profiles");
        config.storage.uploads_dir = data.join("uploads");
        config.storage.files_dir = data.join("files");
        config.storage.staging_dir = data.join("staging");
        config.storage.snapshots_dir = data.join("snapshots");
        config.storage.runtime_dir = data.join("runtime");
        config.storage.results_dir = data.join("results");
        config.storage.locks_dir = data.join("locks");
        if let Ok(path) = std::env::var("TEST_AGENTHUB_CGROUP_ROOT") {
            config.sandbox.cgroup_root = path.into();
            config.sandbox.cgroup_mode = CgroupMode::StrictV2;
        } else {
            config.sandbox.cgroup_mode = CgroupMode::FallbackPgroup;
        }
        config.cli_bundles.clear();
        config.http_fallbacks.clear();
        config.leases.reaper_interval_secs = 1;
        config.webhooks.worker_poll_interval_secs = 60;
        config.webhooks.allowed_host_suffixes = vec!["localhost".into(), "example.test".into()];

        let tenant = TenantId::new_v4();
        let bearer = add_client(
            &db.db,
            tenant,
            true,
            &[
                "chat:write",
                "documents:analyze",
                "files:write",
                "jobs:read",
                "jobs:cancel",
                "mcp:invoke",
                "webhooks:manage",
            ],
        )
        .await?;
        let client = HttpClient::builder()
            .no_proxy()
            .timeout(Duration::from_secs(45))
            .build()?;
        let logs = root.path().join("server.log");
        let config_path = root.path().join("agenthub.toml");
        Ok(Self {
            db,
            root,
            config,
            client,
            tenant,
            bearer,
            child: None,
            logs,
            config_path,
        })
    }

    pub fn bundle(&mut self, provider: ProviderKind) -> TestResult {
        let bundle = self.root.path().join(format!("{provider:?}"));
        fs::create_dir_all(&bundle)?;
        let bin = bundle.join("cli");
        fs::write(&bin, include_bytes!("mock_cli.py"))?;
        fs::set_permissions(&bin, fs::Permissions::from_mode(0o700))?;
        let base = "/Construction[1]/Object[1]/LocalEstimate[1]/Section[1]";
        fs::write(
            bundle.join("mock-cli.sh"),
            HARNESS
                .replace("ЛСР!A10", base)
                .replace("ЛСР!H15", &format!("{base}/Position[1]")),
        )?;
        self.config.cli_bundles.insert(
            provider,
            CliBundleConfig {
                enabled: true,
                execution_mode: agenthub_core::config::CliExecutionMode::Isolated,
                bundle_dir: bundle,
                entrypoint_rel: "cli".into(),
                binary_path: None,
            },
        );
        Ok(())
    }

    pub fn spawn(&mut self) -> TestResult {
        fs::write(&self.config_path, toml::to_string(&self.config)?)?;
        let logs = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.logs)?;
        self.child = Some(
            Command::new(env!("CARGO_BIN_EXE_agenthub-server"))
                .args(["serve", "--config"])
                .arg(&self.config_path)
                .kill_on_drop(true)
                .env("DATABASE_URL", self.db.url.as_str())
                .env("AGENTHUB_ADMIN_TOKEN", ADMIN_TOKEN)
                .env("AGENTHUB_CLIENT_KEY_PEPPER", CLIENT_PEPPER)
                .env("AGENTHUB_E2E_HTTP_KEY", "upstream-bearer-canary")
                .env(
                    "RUST_LOG",
                    "trace,embacle::http_api::openai_compatible=trace,embacle::vendor_log=trace,tungstenite::protocol=trace",
                )
                .stdout(Stdio::from(logs.try_clone()?))
                .stderr(Stdio::from(logs))
                .spawn()?,
        );
        Ok(())
    }

    pub async fn start(&mut self) -> TestResult {
        self.spawn()?;
        for _ in 0..300 {
            if self
                .client
                .get(self.url("/healthz"))
                .send()
                .await
                .is_ok_and(|r| r.status().is_success())
            {
                return Ok(());
            }
            if self
                .child
                .as_mut()
                .ok_or("server process missing")?
                .try_wait()?
                .is_some()
            {
                return Err(format!("server exited at startup\n{}", self.logs()?).into());
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        Err(format!("server startup timed out\n{}", self.logs()?).into())
    }
    pub async fn require_sandbox(&self, cli: bool) -> TestResult {
        let response = self.client.get(self.url("/readyz")).send().await?;
        let report: Value = response.json().await?;
        assert_eq!(report["ingest_sandbox_ok"], true, "{report}");
        if cli {
            let healthy = report["routes"]
                .as_array()
                .ok_or("route preflight missing")?
                .iter()
                .any(|route| {
                    route["provider"] == "agy"
                        && route["policy"] == "doc_read"
                        && route["healthy"] == true
                });
            assert!(healthy, "{report}");
        }
        Ok(())
    }
    pub fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.config.server.bind_addr)
    }
    pub fn request(&self, method: reqwest::Method, path: &str) -> RequestBuilder {
        self.client
            .request(method, self.url(path))
            .bearer_auth(&self.bearer)
    }
    pub fn admin(&self, method: reqwest::Method, path: &str) -> RequestBuilder {
        self.client
            .request(method, self.url(path))
            .header("x-admin-client-verify", "SUCCESS")
            .header("x-admin-client-dn", ADMIN_DN)
            .header("x-admin-token", ADMIN_TOKEN)
    }
    pub fn logs(&self) -> io::Result<String> {
        fs::read_to_string(&self.logs)
    }
    pub async fn analyze(
        &self,
        mode: &str,
        filename: &str,
        body: Vec<u8>,
        fields: &[(&str, &str)],
        key: Option<&str>,
    ) -> TestResult<reqwest::Response> {
        let mut req = self
            .request(reqwest::Method::POST, "/v1/documents/analyze")
            .multipart(form(mode, filename, body, fields));
        if let Some(key) = key {
            req = req.header("idempotency-key", key);
        }
        Ok(req.send().await?)
    }
    pub async fn account(&self, provider: &str) -> TestResult<Uuid> {
        let fixture_id = Uuid::new_v4();
        let response = self
            .admin(reqwest::Method::POST, "/admin/api/accounts")
            .json(&json!({
                "provider": provider,
                "contract_tier": "personal_subscription",
                "email_label": format!("fixture-{fixture_id}@example.test"),
                "node_id": self.config.server.node_id,
                "owner_tenant_id": self.tenant,
                "allow_external_data_egress": true,
                "default_quota_scope_id": format!("{provider}:{fixture_id}")
            }))
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        Ok(serde_json::from_value(response["account_id"].clone())?)
    }
    pub async fn active_account(&self) -> TestResult<Uuid> {
        let id = self.account("agy").await?;
        // The admin route creates the private AGY profile before committing the account.
        let profile = self.config.storage.profiles_dir.join(id.to_string());
        assert_eq!(fs::metadata(&profile)?.permissions().mode() & 0o777, 0o700);
        let settings: Value = serde_json::from_slice(&fs::read(profile.join("settings.json"))?)?;
        assert_eq!(settings["modelProvider"], "gemini");
        assert_eq!(settings["useG1Credits"], false);
        sqlx::query("UPDATE cli_accounts SET status='ACTIVE' WHERE id=$1")
            .bind(id)
            .execute(&self.db.db)
            .await?;
        Ok(id)
    }
    pub async fn job(&self, id: Uuid, status: &str) -> TestResult<Value> {
        for _ in 0..300 {
            let value: Value = self
                .request(reqwest::Method::GET, &format!("/v1/jobs/{id}"))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            if value["status"] == status {
                return Ok(value);
            }
            if value["finished_at"].is_string() {
                return Err(format!("unexpected terminal job {value}").into());
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        Err(format!("job {id} never reached {status}").into())
    }
    pub fn signal(&self, signal: nix::sys::signal::Signal) -> TestResult {
        let child = self
            .child
            .as_ref()
            .and_then(Child::id)
            .ok_or("missing server pid")?;
        nix::sys::signal::kill(nix::unistd::Pid::from_raw(i32::try_from(child)?), signal)?;
        Ok(())
    }
    pub async fn stop(
        &mut self,
        signal: nix::sys::signal::Signal,
    ) -> TestResult<std::process::ExitStatus> {
        self.signal(signal)?;
        let mut child = self.child.take().ok_or("missing server process")?;
        Ok(tokio::time::timeout(Duration::from_secs(15), child.wait()).await??)
    }
    pub async fn close(mut self) -> TestResult {
        if self.child.is_some() {
            assert!(
                self.stop(nix::sys::signal::Signal::SIGTERM)
                    .await?
                    .success()
            );
        }
        self.db.close().await
    }

    pub fn add_http(&mut self, name: &str, model: &str, endpoint: SocketAddr, priced: bool) {
        self.config.http_fallbacks.push(HttpFallbackConfig {
            route_name: name.into(),
            display_name: name.into(),
            base_url: format!("http://{endpoint}/v1"),
            default_model: model.into(),
            secret_ref: "env:AGENTHUB_E2E_HTTP_KEY".into(),
            timeout_secs: 20,
            max_context_tokens: 96_000,
            allow_external_data_egress: true,
        });
        if priced {
            self.config.http_pricing.insert(
                model.into(),
                HttpPricing {
                    input_per_million_usd: Decimal::ONE,
                    cached_input_per_million_usd: Decimal::ONE,
                    output_per_million_usd: Decimal::ONE,
                    ..HttpPricing::default()
                },
            );
        }
    }
}

pub async fn add_client(
    pool: &PgPool,
    tenant: TenantId,
    egress: bool,
    scopes: &[&str],
) -> TestResult<String> {
    let key = Uuid::new_v4().simple().to_string();
    let mut hash = Hmac::<Sha256>::new_from_slice(CLIENT_PEPPER.as_bytes())?;
    hash.update(CLIENT_SECRET.as_bytes());
    clients::create(
        pool,
        &Client {
            tenant_id: tenant.0,
            key_id: key.clone(),
            secret_hmac: hex::encode(hash.finalize().into_bytes()),
            label: "e2e-client".into(),
            scopes: PgJson(scopes.iter().map(|scope| (*scope).into()).collect()),
            max_concurrent_jobs: 4,
            max_cost_usd_per_job: Decimal::ONE,
            allow_external_egress: egress,
        },
    )
    .await?;
    Ok(format!("sk-agenthub-{key}.{CLIENT_SECRET}"))
}

pub async fn ephemeral_addr() -> io::Result<SocketAddr> {
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    socket.local_addr()
}
pub fn form(mode: &str, filename: &str, body: Vec<u8>, fields: &[(&str, &str)]) -> Form {
    let mut form = Form::new()
        .text("execution_mode", mode.to_owned())
        .part("files[]", Part::bytes(body).file_name(filename.to_owned()));
    for (name, value) in fields {
        form = form.text((*name).to_owned(), (*value).to_owned());
    }
    form
}
pub async fn response_id(response: reqwest::Response) -> TestResult<Uuid> {
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let body: Value = response.json().await?;
    Ok(serde_json::from_value(body["job_id"].clone())?)
}
pub fn response_body(model: &str, content: &str) -> Value {
    json!({"id":"chatcmpl-test","object":"chat.completion","created":0,"model":model,
        "choices":[{"index":0,"message":{"role":"assistant","content":content},"finish_reason":"stop"}],
        "usage":{"prompt_tokens":30,"completion_tokens":20,"total_tokens":50}})
}

type MockReply = Arc<dyn Fn(usize, Value) -> axum::response::Response + Send + Sync>;
#[derive(Clone)]
struct MockState {
    calls: Arc<AtomicUsize>,
    reply: MockReply,
}
pub struct Upstream {
    pub addr: SocketAddr,
    pub calls: Arc<AtomicUsize>,
    task: JoinHandle<()>,
}
impl Upstream {
    pub async fn start(
        reply: impl Fn(usize, Value) -> axum::response::Response + Send + Sync + 'static,
    ) -> TestResult<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let calls = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route("/v1/chat/completions", post(mock_reply))
            .with_state(MockState {
                calls: calls.clone(),
                reply: Arc::new(reply),
            });
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Ok(Self { addr, calls, task })
    }
    pub fn count(&self) -> usize {
        self.calls.load(Ordering::Acquire)
    }
}
async fn mock_reply(State(state): State<MockState>, request: Request) -> axum::response::Response {
    let Ok(bytes) = axum::body::to_bytes(request.into_body(), 4 << 20).await else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Ok(body) = serde_json::from_slice(&bytes) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let call = state.calls.fetch_add(1, Ordering::AcqRel);
    (state.reply)(call, body)
}
impl Drop for Upstream {
    fn drop(&mut self) {
        self.task.abort();
    }
}
pub fn success(model: &str, content: &str) -> axum::response::Response {
    Json(response_body(model, content)).into_response()
}
