#![cfg(target_os = "linux")]
use agenthub_auth::{
    AuthError, codex_device::*, codex_loopback::*, osc_filter::OscSanitizer, pty_flow::PtyFlow,
    secrets::*,
};
use agenthub_sandbox::{
    AttemptDirs, BwrapProfile, CliBundleMount, CredentialsMount, ManagedChild, SpawnOptions,
    StdinMode,
};
use std::{
    error::Error,
    fs,
    io::{self, Write},
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::Mutex,
    time::{Instant, timeout},
};
use tokio_util::sync::CancellationToken;
use url::Url;
use uuid::Uuid;
type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;
static PORTS: Mutex<()> = Mutex::const_new(());
fn authorize(port: u16, deadline: Instant) -> Result<LoopbackChallenge> {
    let mut u = Url::parse("https://auth.example.test/authorize")?;
    u.query_pairs_mut()
        .append_pair(
            "redirect_uri",
            &format!("http://localhost:{port}/auth/callback"),
        )
        .append_pair("state", "a+b");
    Ok(LoopbackChallenge::from_authorization_url(&u, deadline)?)
}
const GOOD: &str = "http://localhost:1455/auth/callback?state=a%2Bb&code=x%26y&ignored=1";
#[test]
fn callback_requires_exact_authority_path_state_and_code() -> Result {
    let valid = validate_loopback_callback(GOOD, 1455, "a+b")?;
    assert_eq!(valid.code, "x&y");
    for (key, val) in [
        ("http:", "https:"),
        ("localhost", "evil.test"),
        ("localhost", "localhost.evil.test"),
        ("localhost", "127.1"),
        ("localhost", "user@localhost"),
        ("localhost", "localhost:secret@localhost"),
        ("1455", "1457"),
        ("1455", "80"),
        ("/auth/callback", "/other"),
        ("/auth/callback", "/x/../auth/callback"),
        ("state=a%2Bb", "state=no"),
        ("state=a%2Bb", "state=a%2Bb&state=a%2Bb"),
        ("code=x%26y", "code="),
        ("code=x%26y", "code=x&code=y"),
        ("code=x%26y", "other=x"),
    ] {
        assert!(
            matches!(
                validate_loopback_callback(&GOOD.replace(key, val), 1455, "a+b"),
                Err(AuthError::InvalidRequest(_))
            ),
            "{key} {val}"
        );
    }
    assert!(
        validate_loopback_callback(&GOOD.replace("x%26y", &"a".repeat(2049)), 1455, "a+b").is_err()
    );
    assert!(validate_loopback_callback(&GOOD.replace("1455", "1456"), 1456, "a+b").is_err());
    Ok(())
}
#[tokio::test]
async fn node_lock_expiry_and_one_shot() -> Result {
    let dir = tempfile::tempdir()?;
    let mutex = Arc::new(Mutex::new(()));
    let guard = LoopbackLock::acquire(mutex.clone(), dir.path())?;
    assert!(LoopbackLock::acquire(mutex.clone(), dir.path()).is_err());
    assert!(LoopbackLock::acquire(Arc::new(Mutex::new(())), dir.path()).is_err());
    drop(guard);
    let _guard = LoopbackLock::acquire(mutex, dir.path())?;
    assert!(matches!(
        authorize(1455, Instant::now())?.relay(GOOD).await,
        Err(AuthError::InvalidRequest(_))
    ));
    Ok(())
}
async fn serve_callback(port: u16, response: &'static str) -> Result {
    let _serial = PORTS.lock().await;
    let listener = TcpListener::bind(("127.0.0.1", port)).await?;
    let server = tokio::spawn(async move {
        let (mut conn, _) = listener.accept().await?;
        let mut data = vec![0; 4096];
        let n = conn.read(&mut data).await?;
        assert!(
            String::from_utf8_lossy(&data[..n])
                .starts_with("GET /auth/callback?code=x%26y&state=a%2Bb HTTP/1.1")
        );
        conn.write_all(response.as_bytes()).await?;
        conn.shutdown().await?;
        assert!(
            timeout(Duration::from_millis(150), listener.accept())
                .await
                .is_err()
        );
        io::Result::Ok(())
    });
    let challenge = authorize(port, Instant::now() + Duration::from_secs(5))?;
    let raw = GOOD.replace("1455", &port.to_string());
    assert_eq!(
        challenge.relay(&raw).await.is_ok(),
        response.contains("200 OK")
    );
    assert!(matches!(
        challenge.relay(&raw).await,
        Err(AuthError::InvalidRequest(_))
    ));
    timeout(Duration::from_secs(3), server).await???;
    Ok(())
}
#[tokio::test]
async fn relay_rebuilds_query_and_refuses_redirect_and_replay() -> Result {
    if let Err(e) = tokio::net::TcpSocket::new_v4() {
        if e.kind() == io::ErrorKind::PermissionDenied
            && std::env::var_os("AGENTHUB_REQUIRE_LOOPBACK").is_none()
        {
            eprintln!("host denied AF_INET; live relay requires loopback sockets");
            return Ok(());
        }
        return Err(e.into());
    }
    serve_callback(1455, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").await?;
    serve_callback(
        1457,
        "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:1457/other\r\nContent-Length: 0\r\n\r\n",
    )
    .await
}
#[test]
fn filter_handles_all_boundaries_and_utf8() {
    let ordinary = "Мир 🌍 \x1b[31mred\x1b[0m";
    for sequence in [
        "\x1b]52;c;clipboard\x07",
        "\x1b]0;title\x1b\\",
        "\x1b]8;;https://fake\x07",
        "\x1bPprivate\x1b\\",
        "\x1b_hidden\x07",
        "\x1b^hidden\x07",
        "\u{009d}52;clip\u{009c}",
    ] {
        let input = format!("{ordinary}{sequence}done");
        for split in 0..=input.len() {
            let mut f = OscSanitizer::default();
            let mut out = f.filter(&input.as_bytes()[..split]);
            out.extend(f.filter(&input.as_bytes()[split..]));
            assert_eq!(out, format!("{ordinary}done").as_bytes());
        }
    }
}
#[test]
fn secret_refs_redaction_and_bearer_hmac() -> Result {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("pepper");
    fs::write(&path, "private pepper\n")?;
    let p = resolve_secret_ref(&format!("file:{}", path.display()))?;
    assert_eq!(format!("{p} {p:?}"), "***REDACTED*** ***REDACTED***");
    for bad in ["raw-key", "file:relative", "env:BAD=KEY", "env:"] {
        assert!(resolve_secret_ref(bad).is_err());
    }
    let (id, secret) = parse_bearer_token("Bearer sk-agenthub-local.test-key")?;
    assert_eq!(id, "local");
    let mut mac = Hmac::<Sha256>::new_from_slice(b"private pepper")?;
    mac.update(secret.as_bytes());
    let hex = hex::encode(mac.finalize().into_bytes());
    assert!(verify_client_secret(&p, secret, &hex));
    assert!(!verify_client_secret(&p, "other", &hex));
    Ok(())
}

const LOGIN_CLI: &str = r#"#!/usr/bin/python3
import os,sys
assert os.umask(0o077)==0o077
assert not os.environ.get("DISPLAY") and not os.environ.get("WAYLAND_DISPLAY")
assert os.environ.get("AGY_CLI_DISABLE_AUTO_UPDATE")=="true"
assert not os.path.exists("/workspace")
home=os.environ['HOME']
if sys.argv[1:]==['login','--device-auth']:
    assert 'cli_auth_credentials_store = "file"' in open(home+'/.codex/config.toml').read()
    print('https://auth.example.test/device\nABCD-1234',flush=True)
    open(home+'/.codex/auth.json','w').write('mock-token-private')
elif sys.argv[1:]==['login','status']:
    print('Logged in as owner@example.test',file=sys.stderr)
else:
    assert sys.argv[1:]==[] and os.isatty(0)
    assert os.environ['NO_BROWSER']=='true'
    print('\x1b]52;c;mock-clipboard\x07https://auth.example.test/oauth',flush=True)
    assert input()=='PastedMockCode'
    open(home+'/.gemini/oauth_creds.json','w').write('mock-token-private')
"#;
fn mock_spawn(
    dir: &Path,
    dirs: &AttemptDirs,
    provider: &str,
    args: &[&str],
    stdin_mode: StdinMode,
) -> Result<ManagedChild> {
    let bundle = dir.join("bundle");
    fs::create_dir_all(&bundle)?;
    fs::write(bundle.join("mock"), LOGIN_CLI)?;
    fs::set_permissions(bundle.join("mock"), fs::Permissions::from_mode(0o700))?;
    let creds = dir.join(provider);
    fs::create_dir_all(&creds)?;
    let profile = BwrapProfile::Login {
        ephemeral_home: dirs.ephemeral_home.clone(),
        credentials: CredentialsMount {
            host_dir: creds,
            container_target: format!("/home/runner/.{provider}").into(),
            extra_env: if provider == "gemini" {
                vec![("NO_BROWSER".into(), "true".into())]
            } else {
                vec![]
            },
        },
        cli_bundle: CliBundleMount {
            host_bundle_dir: bundle,
            entrypoint_rel: "mock".into(),
        },
        args: args.iter().map(|s| s.to_string()).collect(),
        uid: rustix::process::getuid().as_raw(),
    };
    Ok(ManagedChild::spawn(SpawnOptions {
        bwrap_bin: "/usr/bin/bwrap".into(),
        profile,
        cgroup: None,
        stdin_mode,
        umask_077: false,
    })?)
}
#[derive(Clone, Default)]
struct Log(Arc<StdMutex<Vec<u8>>>);
impl Write for Log {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .map_err(|_| io::Error::other("log poisoned"))?
            .extend_from_slice(data);
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
#[tokio::test]
async fn device_and_pty_login_under_real_bwrap_do_not_log_credentials() -> Result {
    let logs = Log::default();
    let sink = logs.clone();
    let _trace = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || sink.clone())
            .finish(),
    );
    tracing::info!("capture active");
    let temp = tempfile::tempdir()?;
    let d = AttemptDirs::new(temp.path(), Uuid::new_v4())?;
    let store = temp.path().join("codex");
    fs::create_dir(&store)?;
    fs::write(store.join("config.toml"), "model = 'kept'\n")?;
    configure_file_store(&store)?;
    assert!(fs::read_to_string(store.join("config.toml"))?.contains("kept"));
    let path = store.join("auth.json");
    let before = before_login(&path)?;
    let login = mock_spawn(
        temp.path(),
        &d,
        "codex",
        &["login", "--device-auth"],
        StdinMode::Null,
    )?
    .child
    .wait_with_output()
    .await?;
    assert!(
        login.status.success(),
        "{}",
        String::from_utf8_lossy(&login.stderr)
    );
    let (url, code) =
        device_challenge(std::str::from_utf8(&login.stdout)?).ok_or("missing challenge")?;
    assert_eq!(url.path(), "/device");
    assert_eq!(code.expose(), "ABCD-1234");
    verify_fresh_credentials(&path, before.as_ref())?;
    assert!(verify_fresh_credentials(&path, before_login(&path)?.as_ref()).is_err());
    assert_eq!(fs::metadata(&path)?.permissions().mode() & 0o777, 0o600);
    let status = mock_spawn(
        temp.path(),
        &d,
        "codex",
        &["login", "status"],
        StdinMode::Null,
    )?
    .child
    .wait_with_output()
    .await?;
    assert!(status.status.success());
    assert!(authenticated_identity(
        std::str::from_utf8(&status.stderr)?,
        "owner@example.test"
    )?);
    assert!(
        authenticated_identity(std::str::from_utf8(&status.stderr)?, "other@example.test").is_err()
    );
    assert!(!authenticated_identity(
        "Logged in using ChatGPT",
        "owner@example.test"
    )?);
    assert!(!authenticated_identity(
        "You are logged in with grok.com.",
        "owner@example.test"
    )?);
    let (grok_url, grok_code) = device_challenge(
        "\nTo sign in, open this URL in your browser:\n\n  https://accounts.x.ai/oauth2/device?user_code=A9TW-J38J\n\nConfirm this code in your browser:\n\n  A9TW-J38J\n\nWaiting for authorization...\n",
    )
    .ok_or("missing grok device challenge")?;
    assert_eq!(grok_url.host_str(), Some("accounts.x.ai"));
    assert_eq!(grok_code.expose(), "A9TW-J38J");
    symlink(&path, store.join("linked"))?;
    assert!(before_login(&store.join("linked")).is_err());

    let cancel = CancellationToken::new();
    let (pty, slave) = PtyFlow::open(Instant::now() + Duration::from_secs(5), cancel.clone())?;
    let mut ws = pty.attach()?;
    assert!(matches!(pty.attach(), Err(AuthError::Conflict(_))));
    let mut child = mock_spawn(temp.path(), &d, "gemini", &[], StdinMode::Terminal(slave))?;
    let mut filter = OscSanitizer::default();
    let mut text = Vec::new();
    while authorization_url(&String::from_utf8_lossy(&text)).is_none() {
        let bytes = pty
            .read_output(&mut filter)
            .await?
            .ok_or("missing PTY challenge")?;
        if !bytes.is_empty() {
            assert_eq!(bytes, ws.read().await?);
        }
        text.extend(bytes);
    }
    assert!(!String::from_utf8_lossy(&text).contains("mock-clipboard"));
    assert!(pty.submit_code("two\nlines").await.is_err());
    pty.submit_code("PastedMockCode").await?;
    assert!(
        timeout(Duration::from_secs(3), child.child.wait())
            .await??
            .success()
    );
    assert_eq!(
        fs::metadata(temp.path().join("gemini/oauth_creds.json"))?
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    drop(ws);
    let ws = pty.attach()?;
    cancel.cancel();
    assert!(ws.write(b"more").await.is_err());
    let log = logs.0.lock().map_err(|_| "log poisoned")?;
    let log = String::from_utf8_lossy(&log);
    assert!(log.contains("capture active"));
    for secret in [
        "ABCD-1234",
        "PastedMockCode",
        "mock-token-private",
        "mock-clipboard",
    ] {
        assert!(!log.contains(secret));
    }
    Ok(())
}

#[tokio::test]
async fn postgres_auth_slot_fences_refresh_until_verified_exit() -> Result {
    use agenthub_auth::{AuthFlowType, AuthManager};
    use agenthub_core::{
        AccountId,
        config::{AgentHubConfig, CgroupMode, CliBundleConfig},
        models::ProviderKind,
    };
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    use std::str::FromStr;
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        eprintln!("PostgreSQL test requires TEST_DATABASE_URL");
        return Ok(());
    };
    let options = PgConnectOptions::from_str(&url)?;
    let admin = PgPoolOptions::new().connect_with(options.clone()).await?;
    let schema = format!("auth_test_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await?;
    let pool = PgPoolOptions::new()
        .connect_with(options.options([("search_path", format!("{schema},public"))]))
        .await?;
    let result=async{
        agenthub_db::MIGRATOR.run(&pool).await?;
        let temp=tempfile::tempdir()?;
        let mut cfg:AgentHubConfig=toml::from_str(include_str!("../../../config/agenthub.example.toml"))?;
        cfg.sandbox.cgroup_mode=CgroupMode::FallbackProcessGroup;
        cfg.storage.profiles_dir=temp.path().join("profiles");cfg.storage.runtime_dir=temp.path().join("runtime");cfg.storage.locks_dir=temp.path().join("locks");
        for d in [&cfg.storage.profiles_dir,&cfg.storage.runtime_dir,&cfg.storage.locks_dir]{fs::create_dir(d)?;}
        let bundle=temp.path().join("bundle");fs::create_dir(&bundle)?;
        let script=LOGIN_CLI.replace("    open(home+'/.codex/auth.json'", "    import time\n    while not os.path.exists(home+'/.codex/finish'): time.sleep(0.05)\n    open(home+'/.codex/auth.json'");
        fs::write(bundle.join("mock"),script)?;fs::set_permissions(bundle.join("mock"),fs::Permissions::from_mode(0o700))?;
        let account=AccountId::new_v4();let profile=cfg.storage.profiles_dir.join(account.to_string());
        sqlx::query("INSERT INTO cli_accounts(id,email_label,node_id,profile_dir,provider,contract_tier,default_quota_scope_id)
            VALUES ($1,'owner@example.test',$2,$3,'codex','personal_subscription','local')")
            .bind(account.0).bind(&cfg.server.node_id).bind(profile.display().to_string()).execute(&pool).await?;
        cfg.cli_bundles.insert(ProviderKind::Codex,CliBundleConfig{enabled:true,execution_mode:Default::default(),bundle_dir:bundle,entrypoint_rel:"mock".into(),binary_path:None});
        let cfg=Arc::new(cfg);let m=AuthManager::new(pool.clone(),cfg.clone(),"owner-1".into())?;
        let contender=AuthManager::new(pool.clone(),cfg,"owner-2".into())?;
        let view=timeout(Duration::from_secs(10),m.start_activation(account,AuthFlowType::DeviceCode,"admin")).await??;
        assert_eq!(view.user_code.as_deref(),Some("ABCD-1234"));
        assert!(matches!(contender.start_refresh(account,AuthFlowType::DeviceCode,"admin").await,Err(AuthError::PoolBusy{..})));
        fs::write(profile.join("finish"),"ok")?;
        timeout(Duration::from_secs(10),async{
            loop{
                let state:String=sqlx::query_scalar("SELECT state FROM auth_sessions WHERE id=$1").bind(view.session_id.0).fetch_one(&pool).await?;
                if state=="SUCCEEDED"{break;}
                assert!(matches!(state.as_str(),"WAITING_USER"|"COMPLETING"),"{state}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }Ok::<_,sqlx::Error>(())
        }).await??;
        let state:(String,i64,bool,String)=sqlx::query_as("SELECT a.status,a.auth_generation,(a.metadata->>'identity_verified')::boolean,l.state
            FROM cli_accounts a JOIN account_leases l ON a.id=l.account_id WHERE l.auth_session_id=$1").bind(view.session_id.0).fetch_one(&pool).await?;
        assert_eq!(state,("ACTIVE".into(),1,true,"RELEASED".into()));
        Ok(())
    }.await;
    pool.close().await;
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&admin)
        .await?;
    admin.close().await;
    result
}
