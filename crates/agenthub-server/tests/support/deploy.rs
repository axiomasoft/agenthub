use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tokio::process::Command;

use super::support::{ADMIN_TOKEN, Harness, TestResult, ephemeral_addr};
use agenthub_core::models::ProviderKind;

fn repo() -> TestResult<PathBuf> {
    Ok(Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?)
}

async fn run(command: &mut Command) -> TestResult<String> {
    let output = command.output().await?;
    if !output.status.success() {
        return Err(format!(
            "command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(String::from_utf8(output.stdout)?)
}

fn compose(repo: &Path) -> Command {
    let mut command = Command::new("docker");
    command
        .current_dir(repo)
        .args([
            "compose",
            "-f",
            "deploy/docker-compose.yml",
            "--profile",
            "ocr",
        ])
        .env("POSTGRES_PASSWORD", "fixture-value")
        .env("AGENTHUB_ADMIN_TOKEN", "fixture-value")
        .env("AGENTHUB_CLIENT_KEY_PEPPER", "fixture-value");
    command
}

// Keep IPAM local to the test project. The deploy file still owns the
// network drivers, internal flags and static app_net addresses.
fn test_networks(db_access: bool) -> TestResult<Value> {
    let mut networks = json!({});
    if db_access {
        networks["e2e_db_access"] = json!({"driver": "bridge"});
    }
    for (name, variable) in [
        ("db_net", "TEST_AGENTHUB_DB_SUBNET"),
        ("ocr_internal", "TEST_AGENTHUB_OCR_SUBNET"),
        ("e2e_db_access", "TEST_AGENTHUB_DB_ACCESS_SUBNET"),
    ] {
        if name == "e2e_db_access" && !db_access {
            continue;
        }
        let subnet = match std::env::var(variable) {
            Ok(value) if !value.is_empty() => value,
            Ok(_) | Err(std::env::VarError::NotPresent) => continue,
            Err(error) => return Err(error.into()),
        };
        let (address, prefix) = subnet
            .split_once('/')
            .ok_or_else(|| format!("{variable} requires an IPv4 CIDR"))?;
        let ip = address.parse::<std::net::Ipv4Addr>()?;
        let bits = prefix.parse::<u8>()?;
        if bits > 32 || u32::from(ip).trailing_zeros() < 32 - u32::from(bits) {
            return Err(format!("{variable} requires an aligned IPv4 subnet").into());
        }
        networks[name]["ipam"] = json!({"config": [{"subnet": format!("{ip}/{bits}")}]});
    }
    Ok(networks)
}

/// app_net is a small subnet in which deploy/docker-compose.yml gives the server and
/// nginx static addresses. A dynamically addressed test service starts first and takes
/// the first free host, which is the server's static address by default, and Docker then
/// fails the server with "Address already in use". Pick a host that neither of them uses,
/// honouring the AGENTHUB_APP_* overrides documented in README.md.
fn free_app_net_address() -> TestResult<std::net::Ipv4Addr> {
    use std::net::Ipv4Addr;
    let var = |name: &str, default: &str| -> TestResult<String> {
        match std::env::var(name) {
            Ok(value) if !value.is_empty() => Ok(value),
            Ok(_) | Err(std::env::VarError::NotPresent) => Ok(default.to_owned()),
            Err(error) => Err(error.into()),
        }
    };
    let taken = [
        var("AGENTHUB_APP_IP", "172.29.246.2")?.parse::<Ipv4Addr>()?,
        var("AGENTHUB_NGINX_IP", "172.29.246.3")?.parse::<Ipv4Addr>()?,
    ];
    first_free_host(&var("AGENTHUB_APP_SUBNET", "172.29.246.0/29")?, &taken)
}

fn first_free_host(subnet: &str, taken: &[std::net::Ipv4Addr]) -> TestResult<std::net::Ipv4Addr> {
    use std::net::Ipv4Addr;
    let (network, bits) = subnet
        .split_once('/')
        .ok_or("AGENTHUB_APP_SUBNET requires an IPv4 CIDR")?;
    let network = u32::from(network.parse::<Ipv4Addr>()?);
    let bits = bits.parse::<u32>()?;
    let size = 1_u32
        .checked_shl(
            32_u32
                .checked_sub(bits)
                .ok_or("invalid AGENTHUB_APP_SUBNET prefix")?,
        )
        .ok_or("AGENTHUB_APP_SUBNET is too large")?;
    // Offset 0 is the network, 1 is Docker's gateway and the last one is broadcast.
    (2..size.saturating_sub(1))
        .map(|offset| Ipv4Addr::from(network.wrapping_add(offset)))
        .find(|address| !taken.contains(address))
        .ok_or_else(|| "no free app_net address for the mock upstream".into())
}

#[test]
fn mock_upstream_address_avoids_static_app_net_hosts() -> TestResult {
    let ip = |s: &str| s.parse::<std::net::Ipv4Addr>();
    let defaults = [ip("172.29.246.2")?, ip("172.29.246.3")?];
    assert_eq!(
        first_free_host("172.29.246.0/29", &defaults)?,
        ip("172.29.246.4")?
    );
    // README.md example: server and nginx moved to .5 and .6.
    let moved = [ip("10.239.240.5")?, ip("10.239.240.6")?];
    assert_eq!(
        first_free_host("10.239.240.0/29", &moved)?,
        ip("10.239.240.2")?
    );
    let full = [
        ip("10.0.0.2")?,
        ip("10.0.0.3")?,
        ip("10.0.0.4")?,
        ip("10.0.0.5")?,
        ip("10.0.0.6")?,
    ];
    assert!(first_free_host("10.0.0.0/29", &full).is_err());
    Ok(())
}

#[tokio::test]
#[ignore = "requires the Docker Compose CLI"]
async fn s15_deployment_declares_sigterm_and_forty_five_second_grace() -> TestResult {
    let unit = std::fs::read_to_string(repo()?.join("deploy/agenthub.service"))?;
    for line in ["KillSignal=SIGTERM", "TimeoutStopSec=45", "KillMode=mixed"] {
        assert!(unit.lines().any(|candidate| candidate == line), "{line}");
    }
    let root = repo()?;
    let output = run(compose(&root).args(["config", "--format", "json"])).await?;
    let config: Value = serde_json::from_str(&output)?;
    let server = &config["services"]["agenthub-server"];
    assert_eq!(server["stop_signal"], "SIGTERM");
    assert_eq!(server["stop_grace_period"], "45s");
    let proxy = &config["services"]["nginx"];
    let server_ip = server["networks"]["app_net"]["ipv4_address"]
        .as_str()
        .ok_or("missing app_net address")?;
    assert_eq!(
        server["environment"]["AGENTHUB_SERVER_BIND_ADDR"],
        format!("{server_ip}:8080")
    );
    assert_eq!(
        server["environment"]["AGENTHUB_ADMIN_PROXY_IP"],
        proxy["networks"]["app_net"]["ipv4_address"]
    );
    assert!(proxy["networks"]["ocr_internal"].is_null());
    assert!(proxy["networks"]["db_net"].is_null());
    assert_eq!(config["networks"]["ocr_internal"]["internal"], true);
    let ocr_networks = config["services"]["docling-ocr"]["networks"]
        .as_object()
        .ok_or("OCR network missing")?;
    assert_eq!(ocr_networks.len(), 1);
    assert!(ocr_networks.contains_key("ocr_internal"));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker Compose with an available daemon"]
async fn s20_docling_first_request_pixel_limit_and_worker_timeout_offline() -> TestResult {
    let root = repo()?;
    let temp = tempfile::tempdir()?;
    let project = format!("agenthub-ocr-e2e-{}", uuid::Uuid::new_v4().simple());
    let override_path = temp.path().join("compose.override.json");
    std::fs::write(
        &override_path,
        serde_json::to_vec(&json!({"networks": test_networks(false)?}))?,
    )?;
    let command = || {
        let mut command = compose(&root);
        command
            .args(["--project-name", &project, "-f"])
            .arg(&override_path);
        command
    };
    run(command().args(["build", "docling-ocr"])).await?;
    let script = include_str!("ocr_e2e.py");
    let outcome = run(command().args([
        "run",
        "--rm",
        "--no-deps",
        "-T",
        "--entrypoint",
        "python",
        "docling-ocr",
        "-c",
        script,
    ]))
    .await;
    let cleanup = run(command().arg("down")).await;
    outcome?;
    cleanup?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_AGENTHUB_NGINX and PostgreSQL 17"]
async fn s13_real_nginx_mtls_forwards_browser_upgrade_and_scrubs_client_headers() -> TestResult {
    let nginx = std::env::var("TEST_AGENTHUB_NGINX")?;
    let mut h = Harness::setup().await?;
    h.bundle(ProviderKind::Agy)?;
    h.start().await?;
    h.require_sandbox(true).await?;
    let account = h.account("agy").await?;
    let dir = tempfile::tempdir()?;
    let prefix = dir.path();
    let cert = prefix.join("server.crt");
    let key = prefix.join("server.key");
    let admin_cert = prefix.join("admin-ca.crt");
    let admin_key = prefix.join("client.key");
    cert_pair(prefix, "/CN=admin.agenthub.internal", &cert, &key).await?;
    cert_pair(prefix, "/CN=nginx-e2e", &admin_cert, &admin_key).await?;
    let listen = ephemeral_addr().await?;
    let upstream = h.config.server.bind_addr.to_string();
    let phase = std::fs::read_to_string(repo()?.join("deploy/nginx.conf"))?;
    let phase = phase
        .replace("listen 443 ssl http2;", &format!("listen {listen} ssl;"))
        .replace("127.0.0.1:8080", &upstream)
        .replace("/etc/nginx/certs/", &format!("{}/", prefix.display()))
        .replace("/var/log/nginx/error.log", "stderr");
    let config = format!(
        "pid {}/nginx.pid; error_log stderr; events {{}} http {{ access_log off; {phase} }}",
        prefix.display()
    );
    std::fs::write(prefix.join("nginx.conf"), config)?;
    let mut nginx = Command::new(nginx)
        .current_dir(prefix)
        .args(["-p", ".", "-c", "nginx.conf", "-g", "daemon off;"])
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()?;
    let base = format!("https://admin.agenthub.internal:{}", listen.port());
    let url = |path: &str| format!("{base}{path}");
    let mut pem = std::fs::read(&admin_cert)?;
    pem.extend(std::fs::read(&admin_key)?);
    let client = reqwest::Client::builder()
        .danger_accept_invalid_certs(true)
        .no_proxy()
        .resolve("admin.agenthub.internal", listen)
        .identity(reqwest::Identity::from_pem(&pem)?)
        .build()?;
    for _ in 0..100 {
        if client
            .get(url("/admin/"))
            .send()
            .await
            .is_ok_and(|response| response.status() == StatusCode::OK)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let no_cert = reqwest::Client::builder()
        .danger_accept_invalid_certs(true)
        .no_proxy()
        .resolve("admin.agenthub.internal", listen)
        .build()?;
    let forged = no_cert
        .get(url("/admin/api/accounts"))
        .header("x-admin-client-verify", "SUCCESS")
        .header("x-admin-token", ADMIN_TOKEN)
        .send()
        .await;
    assert!(!forged.is_ok_and(|response| response.status().is_success()));
    let view: Value = client
        .request(
            Method::POST,
            url(&format!("/admin/api/accounts/{account}/activate")),
        )
        .header("x-admin-client-dn", "CN=client-spoof")
        .header("x-admin-token", ADMIN_TOKEN)
        .json(&json!({"flow_type":"pty_code_paste"}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let session = view["session_id"].as_str().ok_or("missing auth session")?;
    let ticket: Value = client
        .post(url(&format!("/admin/api/auth/{session}/ws-ticket")))
        .header("x-admin-token", ADMIN_TOKEN)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let ws_url = url(ticket["ws_url"].as_str().ok_or("missing ws ticket")?);
    for (origin, status) in [
        ("https://invalid.test", "403"),
        ("https://admin.agenthub.internal", "101"),
    ] {
        let curl = Command::new("curl")
            .args([
                "-ksS",
                "--noproxy",
                "*",
                "--max-time",
                "1",
                "--http1.1",
                "-o",
                "/dev/null",
                "-w",
                "%{http_code}",
            ])
            .arg("--cert")
            .arg(&admin_cert)
            .arg("--key")
            .arg(&admin_key)
            .arg("--resolve")
            .arg(format!(
                "admin.agenthub.internal:{}:127.0.0.1",
                listen.port()
            ))
            .arg("-H")
            .arg(format!("Origin: {origin}"))
            .args([
                "-H",
                "Connection: Upgrade",
                "-H",
                "Upgrade: websocket",
                "-H",
                "Sec-WebSocket-Version: 13",
                "-H",
                "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==",
            ])
            .arg(&ws_url)
            .output()
            .await?;
        assert_eq!(String::from_utf8(curl.stdout)?, status);
    }
    nginx.kill().await?;
    h.close().await
}

async fn cert_pair(work: &Path, subject: &str, cert: &Path, key: &Path) -> TestResult {
    run(Command::new("openssl")
        .current_dir(work)
        .args([
            "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", subject,
        ])
        .arg("-keyout")
        .arg(key)
        .arg("-out")
        .arg(cert))
    .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker Compose with an available daemon"]
async fn s15_compose_stop_drains_an_active_http_job() -> TestResult {
    let root = repo()?;
    let temp = tempfile::tempdir()?;
    let project = format!("agenthub-e2e-{}", uuid::Uuid::new_v4().simple());
    let config_path = temp.path().join("agenthub.toml");
    let override_path = temp.path().join("compose.override.json");
    let mut config = agenthub_server::load_config(&root.join("config/agenthub.example.toml"))?;
    config.cli_bundles.clear();
    config.storage.seed_presets_dir = "/opt/cli-bundles".into();
    config.http_fallbacks.truncate(1);
    config.http_fallbacks[0].base_url = "http://mock-upstream:8090/v1".into();
    config.http_fallbacks[0].timeout_secs = 90;
    config.server.shutdown_grace_secs = 5;
    std::fs::write(&config_path, toml::to_string(&config)?)?;
    let bundles = temp.path().join("bundles");
    std::fs::create_dir(&bundles)?;
    let override_config = json!({
        "services": {
            "postgres": {"ports": ["127.0.0.1::5432"],"networks":["db_net","e2e_db_access"]},
            "agenthub-server": {
                "ports": ["127.0.0.1::8080"],
                "volumes": [format!("{}:/etc/agenthub/agenthub.toml:ro", config_path.display())],
                "environment": {
                    "AGENTHUB_SERVER_BIND_ADDR": "0.0.0.0:8080",
                    "AGENTHUB_CLIENT_KEY_PEPPER":super::support::CLIENT_PEPPER,
                    "AGENTHUB_FALLBACK_DEEPSEEK_KEY":"compose-e2e-key",
                    "AGENTHUB_DOCLING_OCR_ENABLED":"false"
                },
                "depends_on": {"mock-upstream": {"condition": "service_started"}}
            },
            "mock-upstream": {
                "image": "python:3.12-slim",
                "command": ["python", "-c", "from http.server import BaseHTTPRequestHandler,HTTPServer\nimport time\nclass Handler(BaseHTTPRequestHandler):\n def do_POST(self):\n  self.rfile.read(int(self.headers.get('Content-Length',0)))\n  time.sleep(60)\n  self.send_error(503)\nHTTPServer(('0.0.0.0',8090),Handler).serve_forever()"],
                "networks": {"app_net": {"ipv4_address": free_app_net_address()?.to_string()}}
            }
        },
        "networks": test_networks(true)?
    });
    std::fs::write(&override_path, serde_json::to_vec(&override_config)?)?;
    let command = || {
        let mut command = Command::new("docker");
        command
            .current_dir(&root)
            .args([
                "compose",
                "--project-name",
                &project,
                "-f",
                "deploy/docker-compose.yml",
                "-f",
            ])
            .arg(&override_path)
            .env("POSTGRES_PASSWORD", "fixture-value")
            .env("AGENTHUB_ADMIN_TOKEN", "fixture-value")
            .env("AGENTHUB_CLIENT_KEY_PEPPER", "fixture-value")
            .env("CLI_BUNDLES_DIR", &bundles);
        command
    };
    let outcome = async {
        run(command().args(["up","--detach","--build","postgres","mock-upstream","agenthub-server"])).await?;
        let pg_addr = run(command().args(["port","postgres","5432"])).await?;
        let api_addr = run(command().args(["port","agenthub-server","8080"])).await?;
        let addr = format!("http://{}",api_addr.trim());
        let pool = sqlx::PgPool::connect(&format!("postgres://agenthub:fixture-value@{}/agenthub",pg_addr.trim())).await?;
        let http = reqwest::Client::builder().no_proxy().timeout(Duration::from_secs(10)).build()?;
        if let Err(err) = wait_for_http(&http,&format!("{addr}/healthz")).await {
            let logs = run(command().args(["logs", "--tail", "40", "agenthub-server"])).await.unwrap_or_default();
            return Err(format!("{err}; logs:\n{logs}").into());
        }
        let client = super::support::add_client(&pool,agenthub_core::TenantId::new_v4(),true,&["chat:write"]).await?;
        let response = tokio::spawn({
            let http = http.clone();
            let addr = addr.clone();
            async move { http.post(format!("{addr}/v1/chat/completions")).bearer_auth(client)
                .json(&json!({"model":"pool/auto","messages":[{"role":"user","content":"compose cancellation fixture"}]})).send().await }
        });
        let mut started = false;
        for _ in 0..200 {
            let active:bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM execution_attempts WHERE dispatched_at IS NOT NULL AND status='RUNNING')")
                .fetch_one(&pool).await?;
            if active { started = true; break; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(started,"Compose job never dispatched");
        let mut stop = command().args(["stop","agenthub-server"]).kill_on_drop(true).spawn()?;
        observe_shutdown(&http,&format!("{addr}/readyz")).await?;
        assert!(tokio::time::timeout(Duration::from_secs(50),stop.wait()).await??.success());
        let id = run(command().args(["ps","--all","--quiet","agenthub-server"])).await?;
        assert_eq!(run(Command::new("docker").args(["inspect","--format","{{.State.ExitCode}}",id.trim()])).await?.trim(),"0");
        let status:String = sqlx::query_scalar("SELECT status FROM execution_jobs").fetch_one(&pool).await?;
        assert_eq!(status,"CANCELLED");
        pool.close().await;
        response.abort();
        Ok::<_,Box<dyn std::error::Error+Send+Sync>>(())
    }.await;
    let cleanup = run(command().args(["down", "--volumes", "--remove-orphans"])).await;
    outcome?;
    cleanup?;
    Ok(())
}

async fn wait_for_http(client: &reqwest::Client, url: &str) -> TestResult {
    for _ in 0..200 {
        if client
            .get(url)
            .send()
            .await
            .is_ok_and(|response| response.status().is_success())
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err("HTTP endpoint did not become healthy".into())
}

async fn observe_shutdown(client: &reqwest::Client, url: &str) -> TestResult {
    for _ in 0..200 {
        if let Ok(response) = client.get(url).send().await
            && response.status() == StatusCode::SERVICE_UNAVAILABLE
            && response
                .json::<Value>()
                .await
                .is_ok_and(|report| report["shutting_down"] == true)
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    Err("the service did not publish its draining state".into())
}

#[tokio::test]
#[ignore = "requires a delegated user systemd manager and PostgreSQL 17"]
async fn s15_systemd_stop_cancels_an_active_cli_lease() -> TestResult {
    let mut h = Harness::setup().await?;
    h.bundle(ProviderKind::Agy)?;
    let unit = format!("agenthub-e2e-{}", uuid::Uuid::new_v4().simple());
    h.config.sandbox.cgroup_mode = agenthub_core::config::CgroupMode::StrictV2;
    h.config.sandbox.cgroup_root = "/agenthub-cgroup-placeholder".into();
    let config = h.root.path().join("systemd-agenthub.toml");
    std::fs::write(&config, toml::to_string(&h.config)?)?;
    let mut start = Command::new("systemd-run");
    start
        .args([
            "--user",
            "--unit",
            &unit,
            "--property=KillSignal=SIGTERM",
            "--property=KillMode=mixed",
            "--property=TimeoutStopSec=45s",
            "--property=Delegate=memory pids cpu",
            "--property=DelegateSubgroup=supervisor",
        ])
        .arg(format!("--setenv=DATABASE_URL={}", h.db.url))
        .arg(format!("--setenv=AGENTHUB_ADMIN_TOKEN={ADMIN_TOKEN}"))
        .arg(format!(
            "--setenv=AGENTHUB_CLIENT_KEY_PEPPER={}",
            super::support::CLIENT_PEPPER
        ))
        .args([
            "/bin/sh",
            "-eu",
            "-c",
            r#"
            group=$(sed -n 's/^0:://p' /proc/self/cgroup)
            case "$group" in */supervisor) group=${group%/supervisor} ;; *) exit 1 ;; esac
            sed "s|/agenthub-cgroup-placeholder|/sys/fs/cgroup$group|" "$1" > "$2"
            exec "$3" serve --config "$2"
        "#,
            "agenthub-cgroup-fixture",
        ])
        .arg(&config)
        .arg(h.root.path().join("systemd-effective.toml"))
        .arg(env!("CARGO_BIN_EXE_agenthub-server"));
    run(&mut start).await?;
    let outcome = async {
        wait_for_http(&h.client, &h.url("/healthz")).await?;
        h.require_sandbox(true).await?;
        h.active_account().await?;
        let response = h
            .analyze(
                "async",
                "systemd.txt",
                b"fixture".to_vec(),
                &[("instructions", "slow-test")],
                None,
            )
            .await?;
        let job = super::support::response_id(response).await?;
        h.job(job, "RUNNING").await?;
        super::wait_for_dispatch(&h, job).await?;
        let cgroup: String =
            sqlx::query_scalar("SELECT cgroup_path FROM account_leases WHERE job_id=$1")
                .bind(job)
                .fetch_one(&h.db.db)
                .await?;
        assert!(Path::new(&cgroup).join("cgroup.procs").is_file());
        let metrics = h
            .client
            .get(h.url("/metrics"))
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?;
        assert!(metrics.contains("agenthub_cgroup_oom_kills_total "));
        let mut stop = Command::new("systemctl")
            .args(["--user", "stop", &unit])
            .kill_on_drop(true)
            .spawn()?;
        observe_shutdown(&h.client, &h.url("/readyz")).await?;
        assert!(
            tokio::time::timeout(Duration::from_secs(50), stop.wait())
                .await??
                .success()
        );
        let (status, count): (String, i64) = sqlx::query_as(
            "SELECT j.status,(SELECT count(*) FROM account_leases WHERE job_id=j.id
            AND state IN ('ACTIVE','RECLAIMING')) FROM execution_jobs j WHERE j.id=$1",
        )
        .bind(job)
        .fetch_one(&h.db.db)
        .await?;
        assert_eq!((status.as_str(), count), ("CANCELLED", 0));
        assert!(
            !Path::new(&cgroup).exists(),
            "delegated attempt cgroup survived shutdown"
        );
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    }
    .await;
    if outcome.is_err() {
        let _ = run(Command::new("systemctl").args(["--user", "stop", &unit])).await;
    }
    outcome?;
    h.close().await
}
