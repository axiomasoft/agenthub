use crate::{
    AuthError,
    codex_device::{self, CredentialStamp},
    codex_loopback::{LoopbackChallenge, LoopbackLock},
    fault, invalid,
    osc_filter::OscSanitizer,
    pty_flow::{PtyFlow, PtyWsBridgeHandle},
    secrets::RedactedString,
};
use agenthub_core::{AccountId, AuthSessionId, config::AgentHubConfig, models::ProviderKind};
use agenthub_db::{
    DbError, auth_sessions,
    lease::{self, LeaseFence, ProfileOwner},
};
use agenthub_sandbox::{
    AttemptDirs, BwrapProfile, CgroupHandle, CgroupLimits, CgroupManager, CgroupMode,
    CliBundleMount, CredentialsMount, ManagedChild, SpawnOptions, StdinMode,
};
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use serde::Serialize;
use sqlx::PgPool;
use std::{
    fs::{self, File},
    future::Future,
    io,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    sync::{Mutex, mpsc, watch},
    time::Instant,
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use zeroize::Zeroizing;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthFlowType {
    DeviceCode,
    LoopbackRelay,
    PtyCodePaste,
}
impl AuthFlowType {
    fn db(self) -> &'static str {
        match self {
            Self::DeviceCode => "device_code",
            Self::LoopbackRelay => "loopback_relay",
            Self::PtyCodePaste => "pty_code_paste",
        }
    }
}
#[derive(Clone, Serialize)]
pub struct AuthSessionView {
    pub session_id: AuthSessionId,
    pub flow_type: AuthFlowType,
    pub state: &'static str,
    pub auth_url: Option<String>,
    pub user_code: Option<String>,
    pub callback_port: Option<u16>,
    pub expires_at: DateTime<Utc>,
}
struct ActiveAuthHandle {
    view: watch::Sender<AuthSessionView>,
    fence: LeaseFence,
    cancel: CancellationToken,
    pty: Option<Arc<PtyFlow>>,
    callback: Mutex<Option<LoopbackChallenge>>,
    deadline: Instant,
    // The lock covers the listener lifetime AND any in-flight HTTP request.
    _ports: Option<LoopbackLock>,
}
type WarmEvictor = Arc<
    dyn Fn(AccountId) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>> + Send + Sync,
>;

#[derive(Clone)]
pub struct AuthManager {
    pool: PgPool,
    config: Arc<AgentHubConfig>,
    owner: String,
    cgroups: CgroupManager,
    active: Arc<DashMap<AuthSessionId, Arc<ActiveAuthHandle>>>,
    ports: Arc<Mutex<()>>,
    shutdown: CancellationToken,
    tasks: TaskTracker,
    warm_evictor: Option<WarmEvictor>,
}
fn db_error(e: DbError) -> AuthError {
    match e {
        DbError::LeaseConflict => AuthError::PoolBusy {
            retry_after_secs: 1,
        },
        DbError::LeaseLost => AuthError::LeaseLost,
        DbError::NotFound => AuthError::NotFound("account".into()),
        _ => fault(e),
    }
}
impl AuthManager {
    pub fn new(
        pool: PgPool,
        config: Arc<AgentHubConfig>,
        owner_instance: String,
    ) -> Result<Self, AuthError> {
        let cgroups = CgroupManager::with_mode(
            config.sandbox.cgroup_root.clone(),
            config.sandbox.cgroup_mode,
        )
        .map_err(fault)?;
        Ok(Self {
            pool,
            config,
            owner: owner_instance,
            cgroups,
            active: Default::default(),
            ports: Default::default(),
            shutdown: CancellationToken::new(),
            tasks: TaskTracker::new(),
            warm_evictor: None,
        })
    }
    pub fn with_warm_evictor<F, Fut>(mut self, evictor: F) -> Self
    where
        F: Fn(AccountId) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        self.warm_evictor = Some(Arc::new(move |id| Box::pin(evictor(id))));
        self
    }
    async fn evict_warm(&self, account: AccountId) -> Result<(), AuthError> {
        if let Some(evictor) = &self.warm_evictor {
            evictor(account).await.map_err(fault)?;
        }
        Ok(())
    }
    fn handle(&self, id: AuthSessionId) -> Result<Arc<ActiveAuthHandle>, AuthError> {
        self.active
            .get(&id)
            .map(|h| h.clone())
            .ok_or(AuthError::NotFound("local auth session".into()))
    }
    pub fn session_view(&self, id: AuthSessionId) -> Result<AuthSessionView, AuthError> {
        Ok(self.handle(id)?.view.borrow().clone())
    }
    pub async fn start_activation(
        &self,
        account: AccountId,
        flow: AuthFlowType,
        user: &str,
    ) -> Result<AuthSessionView, AuthError> {
        self.start(account, flow, user, false).await
    }
    pub async fn start_refresh(
        &self,
        account: AccountId,
        flow: AuthFlowType,
        user: &str,
    ) -> Result<AuthSessionView, AuthError> {
        self.start(account, flow, user, true).await
    }

    async fn start(
        &self,
        account: AccountId,
        flow: AuthFlowType,
        user: &str,
        refresh: bool,
    ) -> Result<AuthSessionView, AuthError> {
        // Once the DB transaction starts, the node must finish registering
        // or cleaning up the lease even if the initiating HTTP client leaves.
        let manager = self.clone();
        let user = user.to_owned();
        self.tasks
            .spawn(async move { manager.start_owned(account, flow, &user, refresh).await })
            .await
            .map_err(fault)?
    }

    async fn start_owned(
        &self,
        account: AccountId,
        flow: AuthFlowType,
        user: &str,
        refresh: bool,
    ) -> Result<AuthSessionView, AuthError> {
        if self.shutdown.is_cancelled() {
            return Err(AuthError::Cancelled);
        }
        let policy = agenthub_db::accounts::get(&self.pool, account)
            .await
            .map_err(db_error)?;
        let provider = policy.provider;
        if !matches!(
            (provider, flow),
            (
                ProviderKind::Codex | ProviderKind::Grok,
                AuthFlowType::DeviceCode
            ) | (ProviderKind::Codex, AuthFlowType::LoopbackRelay)
                | (
                    ProviderKind::Agy | ProviderKind::Gemini,
                    AuthFlowType::PtyCodePaste
                )
        ) {
            return Err(invalid("unsupported login flow for provider"));
        }
        let cfg = self
            .config
            .cli_bundles
            .get(&provider)
            .filter(|c| c.enabled)
            .ok_or(invalid("CLI bundle disabled"))?;
        let bundle = CliBundleMount {
            host_bundle_dir: cfg.bundle_dir.clone(),
            entrypoint_rel: cfg.entrypoint_rel.clone(),
        };
        let id = AuthSessionId::new_v4();
        let expires_at = Utc::now() + chrono::Duration::minutes(5);
        let deadline = Instant::now() + Duration::from_secs(300);
        let cancel = self.shutdown.child_token();
        let (pty, terminal) = if flow == AuthFlowType::PtyCodePaste {
            let (pty, slave) = PtyFlow::open(deadline, cancel.clone())?;
            (Some(pty), Some(slave))
        } else {
            (None, None)
        };
        let ports = if flow == AuthFlowType::LoopbackRelay {
            Some(LoopbackLock::acquire(
                self.ports.clone(),
                &self.config.storage.locks_dir,
            )?)
        } else {
            None
        };
        let ttl = i32::try_from(self.config.leases.ttl_secs).map_err(fault)?;
        if self.config.leases.heartbeat_interval_secs == 0
            || self.config.leases.heartbeat_interval_secs >= self.config.leases.ttl_secs
        {
            return Err(invalid("invalid auth heartbeat interval"));
        }
        let name = format!("attempt-{id}");
        let cgroup_path = if self.cgroups.mode() == CgroupMode::StrictV2 {
            Some(
                self.cgroups
                    .leaf_path(&name)
                    .map_err(fault)?
                    .to_string_lossy()
                    .into_owned(),
            )
        } else {
            None
        };
        let owner = ProfileOwner {
            account_id: account,
            node_id: self.config.server.node_id.clone(),
            owner_instance: self.owner.clone(),
            cgroup_path,
            ttl_secs: ttl,
        };
        let dirs = AttemptDirs::new(&self.config.storage.runtime_dir, id.0).map_err(fault)?;
        let profile = policy.profile_dir;
        let profile_root = self
            .config
            .storage
            .profiles_dir
            .canonicalize()
            .map_err(fault)?;
        // The database contains a service-owned per-account directory. Its
        // components must not redirect creation into another profile.
        let relative = profile
            .strip_prefix(&profile_root)
            .map_err(|_| invalid("profile outside storage root"))?;
        if relative.as_os_str().is_empty()
            || !relative
                .components()
                .all(|p| matches!(p, std::path::Component::Normal(_)))
        {
            return Err(invalid("invalid account profile path"));
        }
        let expected: String =
            sqlx::query_scalar("SELECT email_label FROM cli_accounts WHERE id=$1")
                .bind(account.0)
                .fetch_one(&self.pool)
                .await
                .map_err(fault)?;
        let lease =
            lease::start_auth_session(&self.pool, &owner, id, user, flow.db(), expires_at, refresh)
                .await
                .map_err(db_error)?;
        if let Err(err) = self.evict_warm(account).await {
            let _ = auth_sessions::finalize(&self.pool, id, &lease.fence, "FAILED", None).await;
            return Err(err);
        }
        let initial = AuthSessionView {
            session_id: id,
            flow_type: flow,
            state: "STARTING",
            auth_url: None,
            user_code: None,
            callback_port: None,
            expires_at,
        };
        let (view, mut updates) = watch::channel(initial.clone());
        let handle = Arc::new(ActiveAuthHandle {
            view,
            pty,
            deadline,
            cancel,
            callback: Mutex::new(None),
            _ports: ports,
            fence: lease.fence,
        });
        self.active.insert(id, handle.clone());
        let manager = self.clone();
        self.tasks.spawn(async move {
            let mut run = LoginRun {
                manager: &manager,
                handle: &handle,
                id,
                provider,
                flow,
                dirs,
                profile,
                profile_root,
                bundle,
                terminal,
                leaf: None,
                child: None,
                expected,
            };
            run.supervise(ttl).await;
            manager.active.remove(&id);
        });
        // Interactive theme/trust prompts can precede the OAuth URL.
        if flow == AuthFlowType::PtyCodePaste {
            return Ok(initial);
        }
        updates
            .wait_for(|v| v.state != "STARTING")
            .await
            .map_err(fault)?;
        let result = updates.borrow().clone();
        if result.state == "WAITING_USER" || result.state == "SUCCEEDED" {
            Ok(result)
        } else {
            Err(AuthError::AuthRequired)
        }
    }
    async fn consume(
        &self,
        id: AuthSessionId,
        h: &ActiveAuthHandle,
        hash: Option<String>,
    ) -> Result<(), AuthError> {
        if !auth_sessions::consume(
            &self.pool,
            id,
            &self.config.server.node_id,
            &h.fence,
            hash.as_deref(),
        )
        .await
        .map_err(db_error)?
        {
            return Err(invalid("session expired or consumed"));
        }
        h.view.send_modify(|v| v.state = "COMPLETING");
        Ok(())
    }
    pub async fn submit_callback_url(
        &self,
        id: AuthSessionId,
        url: &str,
    ) -> Result<AuthSessionView, AuthError> {
        let h = self.handle(id)?;
        let guard = h.callback.lock().await;
        let challenge = guard.as_ref().ok_or(invalid("session has no callback"))?;
        challenge.validate(url)?;
        self.consume(id, &h, Some(challenge.state_hash())).await?;
        let result = tokio::select! {
            biased;
            _ = h.cancel.cancelled() => Err(AuthError::Cancelled),
            _ = tokio::time::sleep_until(h.deadline) => Err(invalid("expired callback")),
            response = challenge.relay(url) => response,
        };
        if let Err(e) = result {
            h.cancel.cancel();
            return Err(e);
        }
        Ok(h.view.borrow().clone())
    }
    pub async fn submit_code(
        &self,
        id: AuthSessionId,
        code: &str,
    ) -> Result<AuthSessionView, AuthError> {
        self.submit_pty_code(id, code).await
    }
    pub async fn submit_loopback_callback(
        &self,
        id: AuthSessionId,
        url: &str,
    ) -> Result<AuthSessionView, AuthError> {
        self.submit_callback_url(id, url).await
    }
    pub async fn submit_pty_code(
        &self,
        id: AuthSessionId,
        code: &str,
    ) -> Result<AuthSessionView, AuthError> {
        let h = self.handle(id)?;
        let pty = h.pty.as_ref().ok_or(invalid("not a PTY session"))?;
        if !PtyFlow::valid_code(code) {
            return Err(invalid("invalid authorization code"));
        }
        self.consume(id, &h, None).await?;
        if let Err(e) = pty.submit_code(code).await {
            h.cancel.cancel();
            return Err(e);
        }
        Ok(h.view.borrow().clone())
    }
    pub async fn attach_ws_pty(&self, id: AuthSessionId) -> Result<PtyWsBridgeHandle, AuthError> {
        self.handle(id)?
            .pty
            .as_ref()
            .ok_or(invalid("not a PTY session"))?
            .attach()
    }
    pub fn begin_shutdown(&self) {
        self.shutdown.cancel();
    }

    pub async fn shutdown(&self) {
        self.begin_shutdown();
        self.tasks.close();
        self.tasks.wait().await;
    }

    pub async fn cancel_session(&self, id: AuthSessionId) -> Result<(), AuthError> {
        let h = self.handle(id)?;
        let mut updates = h.view.subscribe();
        h.cancel.cancel();
        updates
            .wait_for(|v| matches!(v.state, "CANCELLED" | "FAILED" | "SUCCEEDED" | "EXPIRED"))
            .await
            .map_err(fault)?;
        Ok(())
    }
}

struct LoginRun<'a> {
    manager: &'a AuthManager,
    handle: &'a ActiveAuthHandle,
    id: AuthSessionId,
    provider: ProviderKind,
    flow: AuthFlowType,
    dirs: AttemptDirs,
    profile: PathBuf,
    profile_root: PathBuf,
    bundle: CliBundleMount,
    terminal: Option<File>,
    leaf: Option<CgroupHandle>,
    child: Option<ManagedChild>,
    expected: String,
}

impl LoginRun<'_> {
    async fn supervise(&mut self, ttl: i32) {
        let manager = self.manager;
        let h = self.handle;
        let interval = Duration::from_secs(manager.config.leases.heartbeat_interval_secs);
        let pool = manager.pool.clone();
        let fence = h.fence.clone();
        let mut heartbeat = tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                if !matches!(lease::heartbeat_lease(&pool, &fence, ttl).await, Ok(true)) {
                    break;
                }
            }
        });
        let (mut status, verified) = tokio::select! {
            biased;
            _ = h.cancel.cancelled() => ("CANCELLED", None),
            _ = tokio::time::sleep_until(h.deadline) => ("EXPIRED", None),
            _ = &mut heartbeat => ("FAILED", None),
            result = self.execute() => match result {
                Ok(verified) => ("SUCCEEDED", Some(verified)),
                Err(_) => ("FAILED", None),
            },
        };
        h.cancel.cancel();
        // Never release a profile until cleanup is confirmed. Recovery owns an
        // expired lease if the kernel or database cannot confirm termination.
        if self.stop().await.is_err() || self.finalize(status, verified).await.is_err() {
            status = "FAILED";
        } else if let Some(leaf) = &self.leaf {
            // A crash here only leaves an empty, unleased leaf for reconciliation.
            let _ = fs::remove_dir(&leaf.path);
        }
        heartbeat.abort();
        if !heartbeat.is_finished() {
            let _ = heartbeat.await;
        }
        h.view.send_modify(|v| {
            v.state = status;
            v.user_code = None;
            v.auth_url = None;
        });
    }
    async fn finalize(&self, status: &str, verified: Option<bool>) -> Result<(), AuthError> {
        auth_sessions::finalize(
            &self.manager.pool,
            self.id,
            &self.handle.fence,
            status,
            verified,
        )
        .await
        .map_err(db_error)
    }
    fn credentials(&self) -> CredentialsMount {
        let (target, env) = match self.provider {
            ProviderKind::Codex => (
                "/home/runner/.codex",
                vec![("CODEX_HOME", "/home/runner/.codex")],
            ),
            ProviderKind::Grok => ("/home/runner/.grok", vec![]),
            ProviderKind::Gemini => (
                "/home/runner/.gemini",
                vec![
                    ("GEMINI_CLI_HOME", "/home/runner"),
                    ("GEMINI_FORCE_FILE_STORAGE", "true"),
                    ("NO_BROWSER", "true"),
                ],
            ),
            ProviderKind::Agy => {
                let _ = std::fs::create_dir_all(self.profile.join("xdg-config"));
                (
                    "/home/runner/.gemini",
                    vec![("XDG_CONFIG_HOME", "/home/runner/.gemini/xdg-config")],
                )
            }
            _ => ("/home/runner/.gemini", vec![]),
        };
        CredentialsMount {
            host_dir: self.profile.clone(),
            container_target: target.into(),
            extra_env: env.into_iter().map(|(k, v)| (k.into(), v.into())).collect(),
        }
    }
    async fn spawn(&mut self, args: &[&str], stdin_mode: StdinMode) -> Result<(), AuthError> {
        let config = &self.manager.config.sandbox;
        if self.manager.cgroups.mode() == CgroupMode::StrictV2 && self.leaf.is_none() {
            let limits = CgroupLimits {
                memory_max_bytes: config.attempt_memory_max_bytes,
                pids_max: config.attempt_pids_max.try_into().map_err(fault)?,
                cpu_quota_us: 200000,
                cpu_period_us: 100000,
            };
            self.leaf = Some(
                self.manager
                    .cgroups
                    .create_leaf(&format!("attempt-{}", self.id), &limits)
                    .map_err(fault)?,
            );
        }
        let profile = BwrapProfile::Login {
            ephemeral_home: self.dirs.ephemeral_home.clone(),
            credentials: self.credentials(),
            cli_bundle: self.bundle.clone(),
            args: args.iter().map(|s| s.to_string()).collect(),
            uid: rustix::process::getuid().as_raw(),
        };
        self.child = Some(
            ManagedChild::spawn(SpawnOptions {
                profile,
                bwrap_bin: config.bwrap_bin.clone(),
                cgroup: self.leaf.clone(),
                stdin_mode,
                umask_077: true,
            })
            .map_err(fault)?,
        );
        if self.leaf.is_none() {
            let child = self.child.as_ref().ok_or(AuthError::LeaseLost)?;
            if !lease::record_auth_process_group(
                &self.manager.pool,
                &self.handle.fence,
                self.id,
                child.identity.pgid,
                child.identity.start_ticks,
            )
            .await
            .map_err(db_error)?
            {
                return Err(AuthError::LeaseLost);
            }
        }
        Ok(())
    }
    async fn stop(&mut self) -> Result<(), AuthError> {
        if let Some(child) = &mut self.child {
            child
                .stop_tree(&self.manager.cgroups, Duration::from_millis(100))
                .await
                .map_err(fault)?;
        } else if let Some(leaf) = &self.leaf {
            self.manager
                .cgroups
                .kill_and_wait(&leaf.path, Duration::from_secs(5))
                .await
                .map_err(fault)?;
        }
        self.child = None;
        Ok(())
    }
    async fn execute(&mut self) -> Result<bool, AuthError> {
        let mut dir = self.profile_root.clone();
        for part in self
            .profile
            .strip_prefix(&self.profile_root)
            .map_err(fault)?
            .iter()
        {
            dir.push(part);
            match fs::DirBuilder::new().mode(0o700).create(&dir) {
                Ok(()) => (),
                Err(e)
                    if e.kind() == io::ErrorKind::AlreadyExists
                        && fs::symlink_metadata(&dir).is_ok_and(|m| m.is_dir()) => {}
                Err(e) => return Err(fault(e)),
            }
        }
        fs::set_permissions(&self.profile, fs::Permissions::from_mode(0o700)).map_err(fault)?;
        let credentials = if self.provider == ProviderKind::Codex {
            codex_device::configure_file_store(&self.profile)?;
            Some(self.profile.join("auth.json"))
        } else if self.provider == ProviderKind::Agy {
            codex_device::configure_agy_settings(&self.profile)?;
            None
        } else if self.provider == ProviderKind::Grok {
            Some(self.profile.join("auth.json"))
        } else {
            None
        };
        let before = credentials
            .as_ref()
            .map(|p| codex_device::before_login(p))
            .transpose()?
            .flatten();
        let args: &[&str] = match self.flow {
            AuthFlowType::DeviceCode => &["login", "--device-auth"],
            AuthFlowType::LoopbackRelay => &["login"],
            AuthFlowType::PtyCodePaste => &[],
        };
        let stdin = self
            .terminal
            .take()
            .map(StdinMode::Terminal)
            .unwrap_or(StdinMode::Null);
        self.spawn(args, stdin).await?;
        self.login_output().await?;
        if !self
            .child
            .as_mut()
            .ok_or(AuthError::LeaseLost)?
            .child
            .wait()
            .await
            .map_err(fault)?
            .success()
        {
            return Err(AuthError::AuthRequired);
        }
        if self.flow == AuthFlowType::LoopbackRelay {
            // Wait for relay response validation before permitting success.
            let relay = self.handle.callback.lock().await;
            if self.handle.cancel.is_cancelled()
                || !relay.as_ref().is_some_and(LoopbackChallenge::delivered)
            {
                return Err(AuthError::AuthRequired);
            }
        } else if self.handle.view.borrow().state == "WAITING_USER" {
            self.manager.consume(self.id, self.handle, None).await?;
        }
        self.stop().await?;
        if self.provider == ProviderKind::Agy {
            codex_device::configure_agy_settings(&self.profile)?;
        }
        self.verify(credentials.as_deref(), before.as_ref()).await
    }
    async fn login_output(&mut self) -> Result<(), AuthError> {
        let mut rx = mpsc::channel(8);
        let child = &mut self.child.as_mut().ok_or(AuthError::LeaseLost)?.child;
        if let Some(pty) = self.handle.pty.clone() {
            let tx = rx.0.clone();
            tokio::spawn(async move {
                let mut sanitizer = OscSanitizer::default();
                while let Ok(Some(bytes)) = pty.read_output(&mut sanitizer).await {
                    if tx.send((0, bytes)).await.is_err() {
                        break;
                    }
                }
            });
        } else {
            tokio::spawn(pipe_output(
                child.stdout.take().ok_or(AuthError::LeaseLost)?,
                rx.0.clone(),
                0,
            ));
            tokio::spawn(pipe_output(
                child.stderr.take().ok_or(AuthError::LeaseLost)?,
                rx.0.clone(),
                1,
            ));
        }
        drop(rx.0);
        let mut buffers = [Zeroizing::new(Vec::new()), Zeroizing::new(Vec::new())];
        let mut waiting = false;
        while let Some((index, bytes)) = rx.1.recv().await {
            if waiting {
                continue;
            }
            let buffer = &mut buffers[index];
            buffer.extend(bytes);
            if buffer.len() > 65536 {
                return Err(invalid("login challenge too large"));
            }
            let text = Zeroizing::new(codex_device::plain_output(buffer));
            let challenge = match self.flow {
                AuthFlowType::DeviceCode => {
                    codex_device::device_challenge(&text).map(|(u, c)| (u, Some(c), None))
                }
                AuthFlowType::LoopbackRelay => {
                    LoopbackChallenge::from_output(&text, self.handle.deadline)
                        .map(|(u, challenge)| (u, None, Some(challenge)))
                }
                AuthFlowType::PtyCodePaste => {
                    codex_device::authorization_url(&text).map(|u| (u, None, None))
                }
            };
            if let Some((url, code, parsed)) = challenge {
                let mut callback = self.handle.callback.lock().await;
                let hash = parsed.as_ref().map(LoopbackChallenge::state_hash);
                let port = parsed.as_ref().map(|c| c.callback_port);
                // The full PKCE URL contains state. Keep it and user codes in memory.
                let origin = url.origin().ascii_serialization();
                let db = auth_sessions::Challenge {
                    auth_url: &origin,
                    user_code: None,
                    callback_port: port.map(i32::from),
                    expected_state_hash: hash.as_deref(),
                };
                if !auth_sessions::waiting_user(
                    &self.manager.pool,
                    self.id,
                    &self.handle.fence,
                    &db,
                )
                .await
                .map_err(db_error)?
                {
                    return Err(AuthError::LeaseLost);
                }
                *callback = parsed;
                self.handle.view.send_modify(|v| {
                    v.state = "WAITING_USER";
                    v.auth_url = Some(url.into());
                    v.user_code = code.as_ref().map(RedactedString::expose).map(String::from);
                    v.callback_port = port;
                });
                waiting = true;
                buffers.iter_mut().for_each(|v| v.clear());
            }
        }
        if !waiting {
            return Err(AuthError::AuthRequired);
        }
        Ok(())
    }
    async fn verify(
        &mut self,
        path: Option<&Path>,
        before: Option<&CredentialStamp>,
    ) -> Result<bool, AuthError> {
        if let Some(path) = path {
            codex_device::wait_for_fresh_credentials(path, before).await?;
        }
        let args: &[&str] = match self.provider {
            ProviderKind::Codex => &["login", "status"],
            ProviderKind::Grok => &["models"],
            ProviderKind::Agy => &["-p", "/usage", "--output-format", "json"],
            _ => &["-p", "/stats", "-o", "json"],
        };
        self.spawn(args, StdinMode::Null).await?;
        let child = &mut self.child.as_mut().ok_or(AuthError::LeaseLost)?.child;
        let stdout = child.stdout.take().ok_or(AuthError::LeaseLost)?;
        let stderr = child.stderr.take().ok_or(AuthError::LeaseLost)?;
        let (out, err, status) =
            tokio::try_join!(bounded_status(stdout), bounded_status(stderr), child.wait())
                .map_err(fault)?;
        if !status.success() {
            return Err(AuthError::AuthRequired);
        }
        if matches!(self.provider, ProviderKind::Codex | ProviderKind::Grok) {
            let status = format!(
                "{}\n{}",
                codex_device::plain_output(&out),
                codex_device::plain_output(&err)
            );
            return codex_device::authenticated_identity(&status, &self.expected);
        }
        verify_pty_status(self.provider, &self.expected, [&out, &err])
    }
}

fn verify_pty_status(
    provider: ProviderKind,
    expected: &str,
    streams: [&[u8]; 2],
) -> Result<bool, AuthError> {
    for buf in streams {
        let text = codex_device::plain_output(buf);
        let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) else {
            match codex_device::authenticated_identity(&text, expected) {
                Err(AuthError::AuthRequired) => continue,
                result => return result,
            }
        };
        if v.get("error").is_some_and(|e| !e.is_null()) {
            return Err(AuthError::AuthRequired);
        }
        let authenticated = match v.get("authenticated") {
            Some(flag) => flag.as_bool() == Some(true),
            None => match provider {
                ProviderKind::Agy => {
                    let groups = v.pointer("/command/data/groups");
                    (groups.is_some_and(|g| g.is_array())
                        && v.get("status").is_none_or(|s| s == "SUCCESS"))
                        || (v["status"] == "SUCCESS" && v["usage"].is_object())
                }
                ProviderKind::Gemini => v["stats"].is_object(),
                _ => false,
            },
        };
        if authenticated {
            let identity = v
                .get("email")
                .or_else(|| v.get("account_id"))
                .and_then(|s| s.as_str());
            return codex_device::check_identity(identity, expected);
        }
    }
    Err(AuthError::AuthRequired)
}
async fn bounded_status(reader: impl AsyncRead + Unpin) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    reader.take(65537).read_to_end(&mut out).await?;
    if out.len() > 65536 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(out)
}
async fn pipe_output(
    mut pipe: impl AsyncRead + Unpin,
    tx: mpsc::Sender<(usize, Vec<u8>)>,
    stream: usize,
) {
    let mut filter = OscSanitizer::default();
    let mut buf = [0; 4096];
    while let Ok(n @ 1..) = pipe.read(&mut buf).await {
        if tx.send((stream, filter.filter(&buf[..n]))).await.is_err() {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verifies_agy_zero_turn_usage_and_checks_reported_identity() -> Result<(), AuthError> {
        let expected = "owner@example.test";
        let mut usage = serde_json::json!({
            "command": {"data": {"groups": [{"buckets": [{"remaining_fraction": 0.8}]}]}}
        });
        let verify = |v: &serde_json::Value| {
            verify_pty_status(ProviderKind::Agy, expected, [v.to_string().as_bytes(), b""])
        };
        assert!(!verify(&usage)?);
        usage["email"] = "OWNER@example.test".into();
        usage["error"] = serde_json::Value::Null;
        assert!(verify(&usage)?);
        usage["email"] = "other@example.test".into();
        assert!(matches!(verify(&usage), Err(AuthError::InvalidRequest(_))));
        usage["error"] = "login required".into();
        assert!(matches!(verify(&usage), Err(AuthError::AuthRequired)));
        for bad in [
            r#"{"command":{"data":{"groups":{}}}}"#,
            r#"{"authenticated":false,"command":{"data":{"groups":[]}}}"#,
            r#"{"status":"ERROR","command":{"data":{"groups":[]}}}"#,
        ] {
            assert!(matches!(
                verify_pty_status(ProviderKind::Agy, expected, [b"", bad.as_bytes()]),
                Err(AuthError::AuthRequired)
            ));
        }
        assert!(matches!(
            verify_pty_status(
                ProviderKind::Gemini,
                expected,
                [br#"{"command":{"data":{"groups":[]}}}"#, b""]
            ),
            Err(AuthError::AuthRequired)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn auth_manager_warm_evictor_invokes_and_propagates_cleanup_failure()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        use std::sync::atomic::{AtomicBool, Ordering};
        let mut cfg: AgentHubConfig =
            toml::from_str(include_str!("../../../config/agenthub.example.toml"))?;
        cfg.sandbox.cgroup_mode = CgroupMode::FallbackPgroup;
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/nonexistent")?;
        pool.close().await;
        let called = Arc::new(AtomicBool::new(false));
        let flag = called.clone();
        let target = AccountId::new_v4();
        let manager = AuthManager::new(pool.clone(), Arc::new(cfg.clone()), "owner".into())?
            .with_warm_evictor(move |id| {
                let flag = flag.clone();
                async move {
                    assert_eq!(id, target);
                    flag.store(true, Ordering::SeqCst);
                    Ok(())
                }
            });
        manager.evict_warm(target).await?;
        assert!(called.load(Ordering::SeqCst));

        let failing = AuthManager::new(pool, Arc::new(cfg), "owner".into())?
            .with_warm_evictor(|_| async { Err("child still alive".to_owned()) });
        assert!(matches!(
            failing.evict_warm(target).await,
            Err(AuthError::Internal(_))
        ));
        Ok(())
    }
}
