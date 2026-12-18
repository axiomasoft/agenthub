use crate::{
    CliSandbox, agy, codex,
    process::{IsolatedCredentialsGuard, record_identity, remaining, rewrite_host_paths},
    rpc::Wire,
    types::*,
};
use agenthub_core::{AccountId, JobId, TenantId, errors::TimeoutStage, models::ProviderKind};
use agenthub_db::lease::{LeaseFence, heartbeat_lease};
use agenthub_sandbox::{ManagedChild, StdinMode};
use dashmap::DashMap;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use std::{
    collections::BTreeMap,
    fs,
    io::Read,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{Mutex, Notify, OwnedMutexGuard},
    task::JoinHandle,
    time::{Instant, timeout},
};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum WarmOwner {
    Job(JobId),
    Session {
        tenant_id: TenantId,
        session_id: String,
    },
}

impl WarmOwner {
    pub fn from_job(job: &agenthub_core::models::JobContext) -> Self {
        match &job.session_affinity {
            Some(session_id) => Self::Session {
                tenant_id: job.tenant_id,
                session_id: session_id.clone(),
            },
            None => Self::Job(job.job_id),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WorkspaceIdentity {
    pub attachment_set_sha256: String,
}

impl WorkspaceIdentity {
    pub fn from_job(job: &agenthub_core::models::JobContext) -> Self {
        if !job.snapshot_dir.exists() {
            return Self {
                attachment_set_sha256: job.snapshot_sha256.clone(),
            };
        }
        Self {
            attachment_set_sha256: hash_verified_attachment_set(&job.snapshot_dir),
        }
    }
}

fn hash_file_sha256(path: &Path) -> std::io::Result<String> {
    let mut file = fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 65536];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

fn collect_attachment_files(
    root: &Path,
    prefix: &Path,
    out: &mut BTreeMap<PathBuf, String>,
) -> std::io::Result<()> {
    let dir = root.join(prefix);
    let mut entries: Vec<_> = fs::read_dir(dir)?.collect::<Result<Vec<_>, _>>()?;
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        let rel = prefix.join(entry.file_name());
        if rel == Path::new("task_instructions.md")
            || rel == Path::new("manifest.json")
            || rel == Path::new("history/previous.json")
        {
            continue;
        }
        let ft = entry.file_type()?;
        if ft.is_dir() {
            collect_attachment_files(root, &rel, out)?;
        } else if ft.is_file() {
            out.insert(rel, hash_file_sha256(&entry.path())?);
        }
    }
    Ok(())
}

fn hash_verified_attachment_set(snapshot_dir: &Path) -> String {
    let mut hasher = Sha256::new();

    // Hash manifest attachment descriptors while ignoring per-job metadata (job_id, created_at).
    if let Ok(bytes) = fs::read(snapshot_dir.join("manifest.json"))
        && let Ok(manifest) = serde_json::from_slice::<serde_json::Value>(&bytes)
    {
        let mut raw_entries: Vec<(String, u64, String)> = manifest["files"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|entry| {
                (
                    entry["raw_path"].as_str().unwrap_or_default().to_owned(),
                    entry["size_bytes"].as_u64().unwrap_or_default(),
                    entry["sha256"].as_str().unwrap_or_default().to_owned(),
                )
            })
            .collect();
        raw_entries.sort();
        for (raw_path, size_bytes, sha) in raw_entries {
            hasher.update(b"manifest-raw:");
            hasher.update(raw_path.as_bytes());
            hasher.update(b":");
            hasher.update(size_bytes.to_le_bytes());
            hasher.update(b":");
            hasher.update(sha.as_bytes());
            hasher.update(b"\n");
        }

        let mut normalized_entries: Vec<(String, String)> = manifest["normalized_artifacts"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|entry| {
                (
                    entry["path"].as_str().unwrap_or_default().to_owned(),
                    entry["sha256"].as_str().unwrap_or_default().to_owned(),
                )
            })
            .collect();
        normalized_entries.sort();
        for (path, sha) in normalized_entries {
            hasher.update(b"manifest-norm:");
            hasher.update(path.as_bytes());
            hasher.update(b":");
            hasher.update(sha.as_bytes());
            hasher.update(b"\n");
        }
    }

    let mut files = BTreeMap::new();
    if let Err(err) = collect_attachment_files(snapshot_dir, Path::new(""), &mut files) {
        hasher.update(b"walk-err:");
        hasher.update(err.to_string().as_bytes());
        hasher.update(b"\n");
    }
    for (rel, digest) in files {
        hasher.update(b"file:");
        hasher.update(rel.to_string_lossy().as_bytes());
        hasher.update(b":");
        hasher.update(digest.as_bytes());
        hasher.update(b"\n");
    }
    format!("{:x}", hasher.finalize())
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WarmWorkerKey {
    pub owner: WarmOwner,
    pub account_id: AccountId,
    pub auth_generation: i64,
    pub provider: ProviderKind,
    pub model: String,
    pub session_compatibility_hash: String,
    pub schema_hash: Option<String>,
    pub tool_policy_hash: String,
    pub workspace_identity: WorkspaceIdentity,
    // The document MCP pins a directory fd for its lifetime. Equal contents
    // at a different path cannot produce read evidence for this snapshot.
    pub document_snapshot: Option<PathBuf>,
}

impl WarmWorkerKey {
    pub fn for_request(r: &CliInvokeRequest, _sandbox: &CliSandbox) -> Self {
        Self::from(r)
    }
}

impl From<&CliInvokeRequest> for WarmWorkerKey {
    fn from(r: &CliInvokeRequest) -> Self {
        Self {
            owner: WarmOwner::from_job(&r.job_ctx),
            account_id: r.account.account_id,
            auth_generation: r.account.auth_generation,
            provider: r.account.provider,
            model: r.compiled_preset.model.clone(),
            session_compatibility_hash: r.compiled_preset.session_compatibility_hash.clone(),
            schema_hash: r.job_ctx.schema_sha256.clone(),
            tool_policy_hash: r.compiled_preset.tool_policy_hash.clone(),
            workspace_identity: WorkspaceIdentity::from_job(&r.job_ctx),
            document_snapshot: codex::uses_document_reader(r)
                .then(|| r.job_ctx.snapshot_dir.clone()),
        }
    }
}

pub(crate) struct LeaseHeartbeatHandle {
    pub lost: CancellationToken,
    task: JoinHandle<()>,
}
impl LeaseHeartbeatHandle {
    pub(crate) fn start(db: PgPool, fence: LeaseFence, ttl: i32) -> Self {
        let lost = CancellationToken::new();
        let notify = lost.clone();
        let interval = Duration::from_millis((ttl.max(1) as u64) * 1000 / 3);
        let task = tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                if !matches!(
                    timeout(interval, heartbeat_lease(&db, &fence, ttl)).await,
                    Ok(Ok(true))
                ) {
                    notify.cancel();
                    break;
                }
            }
        });
        Self { lost, task }
    }
    #[cfg(test)]
    pub(crate) fn dummy() -> Self {
        Self {
            lost: CancellationToken::new(),
            task: tokio::spawn(std::future::pending::<()>()),
        }
    }
}
impl Drop for LeaseHeartbeatHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct WarmSessionDir(PathBuf);

impl WarmSessionDir {
    fn new(runtime_dir: Option<&Path>) -> std::io::Result<Self> {
        let mut builder = tempfile::Builder::new();
        builder
            .prefix("agenthub-warm-session-")
            .permissions(fs::Permissions::from_mode(0o700));
        let dir = if let Some(runtime_dir) = runtime_dir {
            builder.tempdir_in(runtime_dir)?
        } else {
            builder.tempdir()?
        };
        Ok(Self(dir.keep()))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for WarmSessionDir {
    fn drop(&mut self) {
        let _ = agenthub_sandbox::workspace::remove_dir_thawed(&self.0);
    }
}

fn same_fence(a: &LeaseFence, b: &LeaseFence) -> bool {
    a.lease_id == b.lease_id && a.generation == b.generation && a.owner_instance == b.owner_instance
}

struct Worker {
    snapshot_dir: std::path::PathBuf,
    child: ManagedChild,
    wire: Wire,
    sandbox: CliSandbox,
    isolated_creds: Option<IsolatedCredentialsGuard>,
    _session_dir: Option<WarmSessionDir>,
    thread: Option<String>,
    fence: LeaseFence,
    session_scoped: bool,
    cleanup_pending: bool,
    last_used: Instant,
    deadline: Instant,
    heartbeat: Option<Arc<LeaseHeartbeatHandle>>,
}

impl Drop for Worker {
    fn drop(&mut self) {
        if self.session_scoped
            && let Some(path) = &self.child.cgroup_path
        {
            // A populated cgroup cannot be removed; only clean up empty leaves
            // whose originating attempt's SandboxResources already dropped.
            let _ = fs::remove_dir(path);
        }
    }
}
#[derive(Default)]
struct Slot {
    worker: Mutex<Option<Worker>>,
    retired: CancellationToken,
    active_turn: AtomicBool,
    turn_idle: Notify,
}

struct ActiveTurnGuard<'a> {
    slot: &'a Slot,
}

impl<'a> ActiveTurnGuard<'a> {
    fn enter(slot: &'a Slot) -> Self {
        slot.active_turn.store(true, Ordering::Release);
        Self { slot }
    }
}

impl Drop for ActiveTurnGuard<'_> {
    fn drop(&mut self) {
        self.slot.active_turn.store(false, Ordering::Release);
        self.slot.turn_idle.notify_waiters();
    }
}

fn resolve_turn_prompt(req: &CliInvokeRequest) -> String {
    if req.job_ctx.session_affinity.is_some()
        && req.prompt_turn_text == agenthub_core::preset_compiler::BOOTSTRAP_PROMPT
        && let Ok(bytes) = agenthub_sandbox::workspace::read_artifact(
            &req.job_ctx.snapshot_dir,
            Path::new("task_instructions.md"),
            1 << 20,
        )
        && let Ok(text) = String::from_utf8(bytes)
        && !text.trim().is_empty()
    {
        return text;
    }
    req.prompt_turn_text.clone()
}

type HandoffLocks<K> = Arc<DashMap<K, Arc<Mutex<()>>>>;

#[derive(Clone)]
pub struct WarmWorkerRegistry {
    entries: Arc<DashMap<WarmWorkerKey, Arc<Slot>>>,
    idle_ttl: Duration,
    db: Option<(PgPool, i32)>,
    runtime_dir: Option<PathBuf>,
    shared_heartbeat: Option<Arc<LeaseHeartbeatHandle>>,
    account_handoffs: HandoffLocks<AccountId>,
    owner_handoffs: HandoffLocks<(AccountId, WarmOwner)>,
}
impl WarmWorkerRegistry {
    pub fn new(idle_ttl: Duration) -> Self {
        Self {
            entries: Arc::default(),
            idle_ttl,
            db: None,
            runtime_dir: None,
            shared_heartbeat: None,
            account_handoffs: Arc::default(),
            owner_handoffs: Arc::default(),
        }
    }
    pub fn with_leases(idle_ttl: Duration, db: PgPool, ttl_secs: i32) -> Self {
        Self {
            db: Some((db, ttl_secs)),
            ..Self::new(idle_ttl)
        }
    }
    pub fn with_runtime_dir(mut self, runtime_dir: PathBuf) -> Self {
        self.runtime_dir = Some(runtime_dir);
        self
    }
    pub(crate) fn with_heartbeat(mut self, heartbeat: Arc<LeaseHeartbeatHandle>) -> Self {
        self.shared_heartbeat = Some(heartbeat);
        self
    }

    async fn lock_account_handoff(&self, account_id: AccountId) -> OwnedMutexGuard<()> {
        let mutex = self
            .account_handoffs
            .entry(account_id)
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone();
        mutex.lock_owned().await
    }

    async fn lock_owner_handoff(
        &self,
        account_id: AccountId,
        owner: WarmOwner,
    ) -> OwnedMutexGuard<()> {
        let mutex = self
            .owner_handoffs
            .entry((account_id, owner))
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone();
        mutex.lock_owned().await
    }

    async fn get_or_spawn(
        &self,
        req: &CliInvokeRequest,
        sandbox: &CliSandbox,
        key: &WarmWorkerKey,
    ) -> WireResult<Arc<Slot>> {
        // Serialize per-account handoffs for single-concurrency accounts so policy/workspace
        // changes retire the old idle process before spawning; multi-concurrency accounts
        // serialize only within the same WarmOwner so concurrent slots do not stall each other.
        let handoff = if req.account.max_concurrency > 1 {
            self.lock_owner_handoff(key.account_id, key.owner.clone())
                .await
        } else {
            self.lock_account_handoff(key.account_id).await
        };
        let caller_fence = req.lease.fence();
        let stale: Vec<_> = self
            .entries
            .iter()
            .filter(|e| {
                e.key().owner == key.owner && e.key().account_id == key.account_id && e.key() != key
            })
            .map(|e| e.key().clone())
            .collect();
        for old in stale {
            self.evict_and_kill_with_fence(&old, Some(&caller_fence))
                .await?;
        }
        // If an earlier stop attempt on the same key failed with CleanupPending,
        // complete retirement before allocating a replacement slot.
        let retired_same_key = self
            .entries
            .get(key)
            .filter(|e| e.value().retired.is_cancelled())
            .map(|e| e.value().clone());
        if let Some(old_slot) = retired_same_key {
            self.retire_idle_with_fence(key, &old_slot, Some(&caller_fence))
                .await?;
        }
        let slot = self.entries.entry(key.clone()).or_default().clone();
        drop(handoff);
        let mut guard = slot.worker.lock().await;
        if slot.retired.is_cancelled() {
            return Err(fault("worker retired"));
        }
        if guard.is_none() {
            let session_scoped = req.job_ctx.session_affinity.is_some();
            let (worker_sandbox, session_dir) = if session_scoped {
                let dir = WarmSessionDir::new(self.runtime_dir.as_deref()).map_err(fault)?;
                let home = dir.path().join("home");
                let out = dir.path().join("out");
                fs::DirBuilder::new()
                    .mode(0o700)
                    .create(&home)
                    .map_err(fault)?;
                fs::DirBuilder::new()
                    .mode(0o700)
                    .create(&out)
                    .map_err(fault)?;
                let mut cloned = sandbox.clone();
                cloned.ephemeral_home = home;
                cloned.out_dir = out;
                (cloned, Some(dir))
            } else {
                (sandbox.clone(), None)
            };
            let args = req
                .compiled_preset
                .warm_args
                .clone()
                .ok_or_else(|| fault("provider has no warm protocol"))?;
            let (mut child, isolated_creds) =
                match worker_sandbox.spawn(req, args, StdinMode::Piped).await {
                    Ok(spawned) => spawned,
                    Err(e) => {
                        slot.retired.cancel();
                        self.entries.remove_if(key, |_, s| Arc::ptr_eq(s, &slot));
                        return Err(e);
                    }
                };
            let init = async {
                if let Some((db, _)) = &self.db {
                    record_identity(db, &req.lease.fence(), &child).await?;
                }
                let mut wire = Wire::attach(&mut child, worker_sandbox.max_result_artifact_bytes)?;
                let host_cwd = worker_sandbox
                    .host_binary
                    .is_some()
                    .then(|| isolated_creds.as_ref().map(|g| g.path()))
                    .flatten();
                let thread = if req.account.provider == ProviderKind::Codex {
                    Some(codex::start_thread(&mut wire, req, host_cwd).await?)
                } else {
                    None
                };
                Ok((wire, thread))
            };
            let initialized = tokio::select! {
                _ = req.cancel_token.cancelled() => Err(CliInvokeError::Cancelled),
                _ = slot.retired.cancelled() => Err(CliInvokeError::Cancelled),
                r = timeout(remaining(req),init) => r.unwrap_or(Err(CliInvokeError::Timeout{stage:TimeoutStage::Handshake})),
            };
            let (wire, thread) = match initialized {
                Ok(parts) => parts,
                Err(e) => {
                    slot.retired.cancel();
                    let stop_res = worker_sandbox.stop(&mut child).await;
                    if let Some(creds) = isolated_creds {
                        creds.cleanup().await;
                    }
                    if stop_res.is_err()
                        && let Some((db, _)) = &self.db
                    {
                        let _ = record_identity(db, &req.lease.fence(), &child).await;
                    }
                    self.entries.remove_if(key, |_, s| Arc::ptr_eq(s, &slot));
                    stop_res?;
                    return Err(e);
                }
            };
            let heartbeat = self.shared_heartbeat.clone().or_else(|| {
                (!session_scoped)
                    .then(|| {
                        self.db.as_ref().map(|(db, ttl)| {
                            Arc::new(LeaseHeartbeatHandle::start(
                                db.clone(),
                                req.lease.fence(),
                                *ttl,
                            ))
                        })
                    })
                    .flatten()
            });
            *guard = Some(Worker {
                snapshot_dir: req.job_ctx.snapshot_dir.clone(),
                child,
                wire,
                sandbox: worker_sandbox,
                isolated_creds,
                _session_dir: session_dir,
                thread,
                fence: req.lease.fence(),
                session_scoped,
                cleanup_pending: false,
                last_used: Instant::now(),
                deadline: Instant::now() + remaining(req),
                heartbeat,
            });
            let registry = self.clone();
            let watch_key = key.clone();
            let watched = slot.clone();
            tokio::spawn(async move {
                loop {
                    let (wake, lost) = {
                        let guard = watched.worker.lock().await;
                        let Some(w) = guard.as_ref() else { break };
                        let idle_at = w.last_used + registry.idle_ttl;
                        (
                            if w.session_scoped {
                                idle_at
                            } else {
                                w.deadline.min(idle_at)
                            },
                            w.heartbeat
                                .as_ref()
                                .map(|h| h.lost.clone())
                                .unwrap_or_default(),
                        )
                    };
                    tokio::select! {
                        _=watched.retired.cancelled()=>break,
                        _=lost.cancelled()=>{let _=registry.retire(&watch_key,&watched).await;break;}
                        _=tokio::time::sleep_until(wake)=>()
                    }
                    if registry.expired(&watched, Instant::now()).await {
                        let _ = registry.retire_idle(&watch_key, &watched).await;
                        break;
                    }
                }
            });
        }
        drop(guard);
        Ok(slot)
    }

    pub async fn invoke(
        &self,
        req: &CliInvokeRequest,
        sandbox: &CliSandbox,
    ) -> WireResult<CliInvokeOutput> {
        if req.cancel_token.is_cancelled() {
            return Err(CliInvokeError::Cancelled);
        }
        if remaining(req).is_zero() {
            return Err(CliInvokeError::Timeout {
                stage: TimeoutStage::JobDeadline,
            });
        }
        let key = WarmWorkerKey::for_request(req, sandbox);
        let slot = self.get_or_spawn(req, sandbox, &key).await?;
        let mut guard = slot.worker.lock().await;
        let worker = guard.as_mut().ok_or_else(|| fault("worker evicted"))?;
        let lost = worker
            .heartbeat
            .as_ref()
            .map(|h| h.lost.clone())
            .unwrap_or_default();
        let started = Instant::now();
        let req_fence = req.lease.fence();
        let lease_mismatch = !worker.session_scoped && !same_fence(&worker.fence, &req_fence);
        let cgroup_mode_mismatch = worker.child.cgroup_path.is_some() != sandbox.leaf.is_some();
        let expired_for_job = !worker.session_scoped && started >= worker.deadline;
        let result = if req.cancel_token.is_cancelled() {
            Err(CliInvokeError::Cancelled)
        } else if slot.retired.is_cancelled()
            || lease_mismatch
            || cgroup_mode_mismatch
            || expired_for_job
            || started.duration_since(worker.last_used) >= self.idle_ttl
        {
            Err(fault("worker lease or lifetime expired"))
        } else {
            if worker.session_scoped && !same_fence(&worker.fence, &req_fence) {
                if let Some((db, _)) = &self.db {
                    record_identity(db, &req_fence, &worker.child).await?;
                }
                worker.fence = req_fence.clone();
            }
            if worker.session_scoped {
                worker.deadline = started + remaining(req);
            }
            let turn_prompt = {
                let prompt = resolve_turn_prompt(req);
                if worker.sandbox.host_binary.is_some()
                    && let Some(host_ws) = worker.isolated_creds.as_ref()
                {
                    rewrite_host_paths(
                        &prompt,
                        &host_ws.path().to_string_lossy(),
                        &worker.sandbox.out_dir.to_string_lossy(),
                    )
                } else {
                    prompt
                }
            };
            let _active_turn = ActiveTurnGuard::enter(&slot);
            // The workspace identity calculation reads every attachment. Start
            // only after it, and never attribute another job's mount to this one.
            let reads = if worker.snapshot_dir == req.job_ctx.snapshot_dir {
                agenthub_sandbox::workspace::AttachmentReads::start(&worker.snapshot_dir)
            } else {
                None
            };
            let call = async {
                if let Some(thread) = &worker.thread {
                    let mut turn_req = req.clone();
                    turn_req.prompt_turn_text = turn_prompt.clone();
                    return codex::turn(&mut worker.wire, &turn_req, thread).await;
                }
                let read = async {
                    if let Some(classified) =
                        classify_agy_stderr(req, &worker.wire.stderr_text(), true)
                    {
                        return Err(classified);
                    }
                    if let Err(err) = worker
                        .wire
                        .send(serde_json::json!({"event":"user","message":{"content":turn_prompt}}))
                        .await
                    {
                        let stderr = worker.wire.drain_stderr().await;
                        if let Some(classified) = classify_agy_stderr(req, &stderr, true) {
                            return Err(classified);
                        }
                        return Err(err);
                    }
                    let mut agy_tools = agy::AgyStreamToolTracker::default();
                    loop {
                        match worker.wire.read_or_agy_error().await {
                            Ok(Ok(event)) => {
                                agy_tools.observe_event(&event);
                                if event["event"] == "result" {
                                    let mut parsed = agy::parse(req, &event)?;
                                    if parsed.tool_calls_count.is_none() {
                                        parsed.tool_calls_count = agy_tools.resolved_count();
                                    }
                                    return Ok(parsed);
                                }
                                if event["event"] == "error"
                                    || event["type"] == "error"
                                    || matches!(event["status"].as_str(), Some("ERROR" | "FAILED"))
                                {
                                    return agy::parse(req, &event);
                                }
                            }
                            Ok(Err(stderr)) => {
                                if let Some(classified) = classify_agy_stderr(req, &stderr, true) {
                                    return Err(classified);
                                }
                            }
                            Err(err) => {
                                let stderr = worker.wire.drain_stderr().await;
                                if let Some(classified) = classify_agy_stderr(req, &stderr, true) {
                                    return Err(classified);
                                }
                                return Err(err);
                            }
                        }
                    }
                };
                tokio::select! {r=read=>r, _=req.cancel_token.cancelled()=>Err(CliInvokeError::Cancelled)}
            };
            let mut output = tokio::select! {
                biased;
                _=slot.retired.cancelled()=>Err(CliInvokeError::Cancelled),
                _=lost.cancelled()=>Err(CliInvokeError::LeaseLost),
                r=timeout(remaining(req).min(worker.deadline.saturating_duration_since(started)),call)=>r.unwrap_or(Err(CliInvokeError::Timeout{stage:TimeoutStage::JobDeadline})),
            };
            if let Ok(value) = &mut output {
                value.read_attachment_ids =
                    reads.and_then(agenthub_sandbox::workspace::AttachmentReads::finish);
            }
            output
        };
        worker.last_used = Instant::now();
        if result.is_err() {
            slot.retired.cancel();
        }
        drop(guard);
        if result.is_err() {
            self.retire_with_fence(&key, &slot, Some(&req_fence))
                .await?;
        }
        result.map(|mut o| {
            o.duration_ms = started.elapsed().as_millis() as u64;
            o
        })
    }
    async fn finish_retire(
        &self,
        key: &WarmWorkerKey,
        slot: &Arc<Slot>,
        mut guard: tokio::sync::MutexGuard<'_, Option<Worker>>,
        caller_fence: Option<&LeaseFence>,
    ) -> WireResult<()> {
        if let Some(worker) = guard.as_mut() {
            let stopped = worker.sandbox.stop(&mut worker.child).await;
            worker.heartbeat.take();
            if let Some(creds) = worker.isolated_creds.take() {
                creds.cleanup().await;
            }
            if let Err(err) = stopped {
                worker.cleanup_pending = true;
                if let (Some((db, _)), Some(fence)) = (&self.db, caller_fence)
                    && !same_fence(&worker.fence, fence)
                    && record_identity(db, fence, &worker.child).await.is_ok()
                {
                    worker.fence = fence.clone();
                }
                return Err(err);
            }
            if let Some((db, _)) = &self.db {
                let id = worker.child.identity;
                let ignore_lease_lost = worker.session_scoped
                    || worker.cleanup_pending
                    || caller_fence.is_some_and(|fence| !same_fence(&worker.fence, fence));
                let cleared = agenthub_db::lease::clear_stopped_process_group(
                    db,
                    &worker.fence,
                    id.pgid,
                    id.start_ticks,
                )
                .await;
                guard.take();
                self.entries.remove_if(key, |_, s| Arc::ptr_eq(s, slot));
                return match cleared {
                    Err(agenthub_db::DbError::LeaseLost) if ignore_lease_lost => Ok(()),
                    other => other.map_err(storage),
                };
            }
        }
        guard.take();
        self.entries.remove_if(key, |_, s| Arc::ptr_eq(s, slot));
        Ok(())
    }
    async fn retire(&self, key: &WarmWorkerKey, slot: &Arc<Slot>) -> WireResult<()> {
        self.retire_with_fence(key, slot, None).await
    }
    async fn retire_with_fence(
        &self,
        key: &WarmWorkerKey,
        slot: &Arc<Slot>,
        caller_fence: Option<&LeaseFence>,
    ) -> WireResult<()> {
        slot.retired.cancel();
        let guard = slot.worker.lock().await;
        self.finish_retire(key, slot, guard, caller_fence).await
    }
    async fn retire_idle(&self, key: &WarmWorkerKey, slot: &Arc<Slot>) -> WireResult<()> {
        self.retire_idle_with_fence(key, slot, None).await
    }
    async fn retire_idle_with_fence(
        &self,
        key: &WarmWorkerKey,
        slot: &Arc<Slot>,
        caller_fence: Option<&LeaseFence>,
    ) -> WireResult<()> {
        loop {
            let notified = slot.turn_idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if slot.active_turn.load(Ordering::Acquire) {
                notified.await;
                continue;
            }
            let guard = slot.worker.lock().await;
            if slot.active_turn.load(Ordering::Acquire) {
                drop(guard);
                continue;
            }
            slot.retired.cancel();
            return self.finish_retire(key, slot, guard, caller_fence).await;
        }
    }
    async fn expired(&self, slot: &Slot, now: Instant) -> bool {
        if slot.active_turn.load(Ordering::Acquire) {
            return false;
        }
        let Ok(guard) = slot.worker.try_lock() else {
            return false;
        };
        guard.as_ref().is_some_and(|w| {
            (!w.session_scoped && now >= w.deadline)
                || now.saturating_duration_since(w.last_used) >= self.idle_ttl
        })
    }
    pub async fn evict_and_kill(&self, key: &WarmWorkerKey) -> WireResult<()> {
        self.evict_and_kill_with_fence(key, None).await
    }
    async fn evict_and_kill_with_fence(
        &self,
        key: &WarmWorkerKey,
        caller_fence: Option<&LeaseFence>,
    ) -> WireResult<()> {
        let slot = self.entries.get(key).map(|v| v.clone());
        if let Some(slot) = slot {
            self.retire_idle_with_fence(key, &slot, caller_fence)
                .await?;
        }
        Ok(())
    }
    async fn sweep_matching(
        &self,
        predicate: impl Fn(&WarmWorkerKey) -> bool,
        now: Option<Instant>,
        idle_only: bool,
        caller_fence: Option<&LeaseFence>,
    ) -> WireResult<()> {
        let slots: Vec<_> = self
            .entries
            .iter()
            .filter(|e| predicate(e.key()))
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        let mut result = Ok(());
        for (key, slot) in slots {
            if let Some(now) = now
                && !self.expired(&slot, now).await
            {
                continue;
            }
            let res = if idle_only {
                self.retire_idle_with_fence(&key, &slot, caller_fence).await
            } else {
                self.retire_with_fence(&key, &slot, caller_fence).await
            };
            if let Err(e) = res {
                result = Err(e);
            }
        }
        result
    }
    pub async fn evict_account(&self, account_id: AccountId) -> WireResult<()> {
        let _handoff = self.lock_account_handoff(account_id).await;
        self.sweep_matching(|key| key.account_id == account_id, None, true, None)
            .await
    }
    pub async fn evict_account_except(
        &self,
        account_id: AccountId,
        owner: &WarmOwner,
    ) -> WireResult<()> {
        let _handoff = self.lock_account_handoff(account_id).await;
        self.sweep_matching(
            |key| key.account_id == account_id && &key.owner != owner,
            None,
            true,
            None,
        )
        .await
    }
    pub(crate) async fn evict_account_for_lease(
        &self,
        account_id: AccountId,
        except_owner: Option<&WarmOwner>,
        fence: &LeaseFence,
    ) -> WireResult<()> {
        let _handoff = self.lock_account_handoff(account_id).await;
        self.sweep_matching(
            |key| {
                key.account_id == account_id && except_owner.is_none_or(|owner| &key.owner != owner)
            },
            None,
            true,
            Some(fence),
        )
        .await
    }
    /// Clean up and remove any worker slot whose recorded lease fence was
    /// confirmed reclaimed by the node reaper, after confirming process exit
    /// and reaping its child handle.
    pub async fn remove_reclaimed(&self, account_id: AccountId, fence: &LeaseFence) {
        let _handoff = self.lock_account_handoff(account_id).await;
        let slots: Vec<_> = self
            .entries
            .iter()
            .filter(|e| e.key().account_id == account_id)
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        for (key, slot) in slots {
            let mut guard = slot.worker.lock().await;
            if !guard.as_ref().is_some_and(|w| same_fence(&w.fence, fence)) {
                continue;
            }
            slot.retired.cancel();
            if let Some(worker) = guard.as_mut() {
                let stopped = worker.sandbox.stop(&mut worker.child).await;
                worker.heartbeat.take();
                if let Some(creds) = worker.isolated_creds.take() {
                    creds.cleanup().await;
                }
                if let Err(err) = stopped {
                    worker.cleanup_pending = true;
                    tracing::warn!(
                        account_id = %account_id,
                        lease_id = %fence.lease_id,
                        generation = fence.generation,
                        error = %err,
                        "reclaimed warm worker stop confirmation failed; keeping slot until confirmed"
                    );
                    continue;
                }
            }
            guard.take();
            self.entries.remove_if(&key, |_, s| Arc::ptr_eq(s, &slot));
        }
    }
    pub async fn evict_job(&self, id: JobId) -> WireResult<()> {
        let slots: Vec<_> = self
            .entries
            .iter()
            .filter(|e| e.key().owner == WarmOwner::Job(id))
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        let mut result = Ok(());
        for (key, slot) in slots {
            let _handoff = self
                .lock_owner_handoff(key.account_id, key.owner.clone())
                .await;
            if let Err(e) = self.retire_idle(&key, &slot).await {
                result = Err(e);
            }
        }
        result
    }
    pub async fn evict_session(&self, tenant_id: TenantId, session_id: &str) -> WireResult<()> {
        let slots: Vec<_> = self
            .entries
            .iter()
            .filter(|e| {
                matches!(
                    &e.key().owner,
                    WarmOwner::Session {
                        tenant_id: owner_tenant,
                        session_id: owner_session,
                    } if *owner_tenant == tenant_id && owner_session == session_id
                )
            })
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        let mut result = Ok(());
        for (key, slot) in slots {
            let _handoff = self
                .lock_owner_handoff(key.account_id, key.owner.clone())
                .await;
            if let Err(e) = self.retire_idle(&key, &slot).await {
                result = Err(e);
            }
        }
        result
    }
    pub async fn reap_idle_expired(&self, now: Instant) -> WireResult<()> {
        self.sweep_matching(|_| true, Some(now), true, None).await
    }
    pub async fn shutdown_all(&self) -> WireResult<()> {
        self.sweep_matching(|_| true, None, false, None).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_fixtures;
    use agenthub_core::{
        config::CgroupMode,
        models::AgentPreset,
        preset_compiler::{BOOTSTRAP_PROMPT, PresetCompiler, TenantContext},
    };
    use agenthub_sandbox::{CgroupManager, CliBundleMount};
    use std::{fs, os::unix::fs::PermissionsExt};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

    fn test_harness(
        script: &str,
        session_affinity: Option<String>,
    ) -> TestResult<(tempfile::TempDir, CliSandbox, CliInvokeRequest)> {
        let root = tempfile::tempdir()?;
        let dir = root.path();
        for sub in ["bundle", "home", "profile", "snapshot", "out"] {
            fs::create_dir(dir.join(sub))?;
        }
        fs::write(dir.join("bundle/cli"), script)?;
        fs::set_permissions(dir.join("bundle/cli"), fs::Permissions::from_mode(0o700))?;
        let bwrap = dir.join("bwrap");
        fs::write(
            &bwrap,
            r#"#!/bin/bash
set -eu
dir="$(dirname "$0")"
echo "$$" >> "$dir/pids"
workspace_src=""
while [ "$#" -gt 0 ]; do
  if [ "$1" = "--" ]; then
    shift 2
    break
  elif [ "$1" = "--ro-bind" ] && [ "${3:-}" = "/workspace" ]; then
    workspace_src="$2"
    shift 3
  else
    shift
  fi
done
export WORKSPACE_MOUNT="$workspace_src"
exec bash "$dir/bundle/cli" "$@"
"#,
        )?;
        fs::set_permissions(&bwrap, fs::Permissions::from_mode(0o700))?;

        let mut account = test_fixtures::account(ProviderKind::Agy, dir.join("profile"));
        account.quota_scope_id = "scope-gemini".into();
        let mut routing_policy = test_fixtures::routing_policy(vec![ProviderKind::Agy]);
        routing_policy.allow_paid_fallback = false;
        let preset: AgentPreset = serde_json::from_value(serde_json::json!({
            "slug": "test",
            "version": 1,
            "title": "Test",
            "system_prompt": "sys",
            "preferred_models": {"agy": "gemini-4-hydrogen"},
            "reasoning_effort": "medium",
            "max_reasoning_effort": "high",
            "sandbox_policy": "doc_read",
            "allowed_tools": [],
        }))?;
        let compiled_preset = PresetCompiler::compile(
            &account,
            &preset,
            &TenantContext {
                routing_policy: routing_policy.clone(),
                project_instructions: String::new(),
            },
            &serde_json::json!({}),
            60,
        )?;
        let sandbox = CliSandbox {
            bwrap_bin: bwrap,
            bundle: CliBundleMount {
                host_bundle_dir: dir.join("bundle"),
                entrypoint_rel: "cli".into(),
            },
            host_binary: None,
            packs: Vec::new(),
            ephemeral_home: dir.join("home"),
            out_dir: dir.join("out"),
            uid: 1000,
            scratch_size_bytes: 1 << 20,
            cgroups: CgroupManager::with_mode(dir.join("cg"), CgroupMode::FallbackPgroup)?,
            leaf: None,
            termination_grace: Duration::from_millis(50),
            max_result_artifact_bytes: 1 << 20,
        };
        let tenant_id = account.owner_tenant_id.unwrap_or_else(TenantId::new_v4);
        let mut job_ctx =
            test_fixtures::job_context(tenant_id, dir.join("snapshot"), routing_policy);
        job_ctx.out_dir = dir.join("out");
        job_ctx.session_affinity = session_affinity;

        let req = CliInvokeRequest {
            lease: test_fixtures::lease(account.account_id),
            account,
            job_ctx: Arc::new(job_ctx),
            compiled_preset,
            prompt_turn_text: BOOTSTRAP_PROMPT.into(),
            remaining_deadline: Duration::from_secs(10),
            cancel_token: CancellationToken::new(),
            quota_scope_id: "scope-gemini".into(),
        };
        Ok((root, sandbox, req))
    }

    #[tokio::test]
    async fn retiring_an_active_slot_cannot_evict_its_replacement() -> TestResult {
        let (_root, sandbox, req) = test_harness("exit 0", None)?;
        let key = WarmWorkerKey::for_request(&req, &sandbox);
        let registry = WarmWorkerRegistry::new(Duration::from_secs(30));
        let old = Arc::new(Slot::default());
        registry.entries.insert(key.clone(), old.clone());
        let turn = ActiveTurnGuard::enter(&old);
        let retirement = registry.retire_idle(&key, &old);
        tokio::pin!(retirement);
        assert!(futures::poll!(&mut retirement).is_pending());
        assert!(!old.retired.is_cancelled());

        let replacement = Arc::new(Slot::default());
        registry.entries.insert(key.clone(), replacement.clone());
        drop(turn);
        timeout(Duration::from_secs(1), retirement).await??;
        assert!(old.retired.is_cancelled());
        assert!(!replacement.retired.is_cancelled());
        assert!(
            registry
                .entries
                .get(&key)
                .is_some_and(|s| Arc::ptr_eq(&s, &replacement))
        );
        Ok(())
    }

    #[test]
    fn warm_worker_key_uses_session_id_or_falls_back_to_job_id() -> TestResult {
        let (_root, sandbox, mut req) = test_harness("exit 0", Some("session-42".into()))?;
        let key1 = WarmWorkerKey::for_request(&req, &sandbox);
        assert_eq!(
            key1.owner,
            WarmOwner::Session {
                tenant_id: req.job_ctx.tenant_id,
                session_id: "session-42".into()
            }
        );

        std::sync::Arc::make_mut(&mut req.job_ctx).job_id = JobId::new_v4();
        let key2 = WarmWorkerKey::for_request(&req, &sandbox);
        assert_eq!(key1, key2);

        std::sync::Arc::make_mut(&mut req.job_ctx).session_affinity = None;
        let key3 = WarmWorkerKey::for_request(&req, &sandbox);
        assert_eq!(key3.owner, WarmOwner::Job(req.job_ctx.job_id));
        assert_ne!(key3, key1);

        std::sync::Arc::make_mut(&mut req.job_ctx).job_id = JobId::new_v4();
        let key4 = WarmWorkerKey::for_request(&req, &sandbox);
        assert_ne!(key3, key4);
        Ok(())
    }

    #[tokio::test]
    async fn warm_read_evidence_excludes_workspace_hashing_and_previous_turns() -> TestResult {
        let script = r#"
while IFS= read -r line; do
  [ -z "$line" ] && continue
  if [ -z "${seen:-}" ]; then
    cat "$WORKSPACE_MOUNT/raw/doc.txt" >/dev/null
    seen=1
    count=1
  else
    count=0
  fi
  printf '{"event":"result","status":"SUCCESS","response":"ok","usage":{"input_tokens":10,"output_tokens":5,"tool_calls_count":%s}}\n' "$count"
done
"#;
        let (_root, sandbox, req) = test_harness(script, None)?;
        let dir = &req.job_ctx.snapshot_dir;
        fs::create_dir(dir.join("raw"))?;
        fs::write(dir.join("raw/doc.txt"), "test")?;
        let id = uuid::Uuid::new_v4();
        fs::write(dir.join("manifest.json"), serde_json::json!({
            "job_id": req.job_ctx.job_id.0,
            "files":[{"file_id":id, "raw_path":"/workspace/raw/doc.txt", "size_bytes":4,"sha256":"abc"}],
            "normalized_artifacts":[]
        }).to_string())?;
        let registry = WarmWorkerRegistry::new(Duration::from_secs(30));
        let first = registry.invoke(&req, &sandbox).await?;
        assert_eq!(first.tool_calls_count, Some(1));
        assert_eq!(first.read_attachment_ids, Some(vec![id]));
        let second = registry.invoke(&req, &sandbox).await?;
        assert_eq!(second.tool_calls_count, Some(0));
        assert_eq!(second.read_attachment_ids, Some(vec![]));
        registry.shutdown_all().await?;
        Ok(())
    }

    #[tokio::test]
    async fn warm_agy_counts_stream_step_update_tools_when_usage_omits_tool_calls_count()
    -> TestResult {
        let script = r#"
while IFS= read -r line; do
  [ -z "$line" ] && continue
  printf '{"event":"init","init":{"conversation_id":"c1"}}\n'
  printf '{"event":"step_update","step_update":{"conversation_id":"c1","step_index":0,"state":"DONE","step_type":"user_input"}}\n'
  if [ -z "${seen:-}" ]; then
    cat "$WORKSPACE_MOUNT/raw/doc.txt" >/dev/null
    seen=1
    printf '{"event":"step_update","step_update":{"conversation_id":"c1","step_index":1,"state":"ACTIVE","step_type":"tool","tool_name":"read_file"}}\n'
    printf '{"event":"step_update","step_update":{"conversation_id":"c1","step_index":1,"state":"DONE","step_type":"tool","tool_name":"read_file"}}\n'
    printf '{"event":"step_update","step_update":{"conversation_id":"c1","step_index":2,"state":"DONE","step_type":"tool","tool_name":"grep_search"}}\n'
  else
    printf '{"event":"step_update","step_update":{"conversation_id":"c1","step_index":1,"state":"DONE","step_type":"planner_response"}}\n'
  fi
  printf '{"event":"result","result":{"conversation_id":"c1","status":"SUCCESS","response":"ok","usage":{"input_tokens":10,"output_tokens":5}}}\n'
done
"#;
        let (_root, sandbox, req) = test_harness(script, None)?;
        let dir = &req.job_ctx.snapshot_dir;
        fs::create_dir(dir.join("raw"))?;
        fs::write(dir.join("raw/doc.txt"), "test")?;
        let id = uuid::Uuid::new_v4();
        fs::write(
            dir.join("manifest.json"),
            serde_json::json!({
                "job_id": req.job_ctx.job_id.0,
                "files": [{"file_id": id, "raw_path": "/workspace/raw/doc.txt", "size_bytes": 4, "sha256": "abc"}],
                "normalized_artifacts": []
            })
            .to_string(),
        )?;
        let registry = WarmWorkerRegistry::new(Duration::from_secs(30));
        let first = registry.invoke(&req, &sandbox).await?;
        assert_eq!(first.tool_calls_count, Some(2));
        assert_eq!(first.read_attachment_ids, Some(vec![id]));

        let second = registry.invoke(&req, &sandbox).await?;
        assert_eq!(second.tool_calls_count, Some(0));
        assert_eq!(second.read_attachment_ids, Some(vec![]));
        registry.shutdown_all().await?;
        Ok(())
    }

    #[tokio::test]
    async fn warm_worker_reuses_process_across_jobs_in_same_session() -> TestResult {
        let script = r#"
printf '{"event":"session_started","conversation_id":"c1"}\n'
while IFS= read -r line; do
  [ -z "$line" ] && continue
  printf '{"event":"result","status":"SUCCESS","response":"ok","usage":{"input_tokens":10,"output_tokens":5}}\n'
done
"#;
        let (root, sandbox, mut req) = test_harness(script, Some("shared-session".into()))?;
        let registry = WarmWorkerRegistry::new(Duration::from_secs(30));

        let out1 = registry.invoke(&req, &sandbox).await?;
        assert_eq!(out1.content, "ok");

        let next_job = JobId::new_v4();
        std::sync::Arc::make_mut(&mut req.job_ctx).job_id = next_job;
        req.lease.lease_id = agenthub_core::LeaseId::new_v4();
        req.lease.generation += 1;

        let out2 = registry.invoke(&req, &sandbox).await?;
        assert_eq!(out2.content, "ok");

        let pids = fs::read_to_string(root.path().join("pids"))?;
        assert_eq!(
            pids.lines().count(),
            1,
            "expected 1 warm process across session turns"
        );
        registry.shutdown_all().await?;
        Ok(())
    }

    #[tokio::test]
    async fn warm_agy_handles_agy_error_on_stderr() -> TestResult {
        let script = r#"
read -r line
echo 'AGY_ERROR: {"canonical_status":"RESOURCE_EXHAUSTED","error_code":429,"model_group":"gemini","retry_after_seconds":120}' >&2
exit 3
"#;
        let (_root, sandbox, req) = test_harness(script, None)?;
        let registry = WarmWorkerRegistry::new(Duration::from_secs(10));
        let err = registry.invoke(&req, &sandbox).await;
        assert!(
            matches!(
                err,
                Err(CliInvokeError::QuotaRefusal {
                    retry_after_secs: Some(120),
                    ..
                })
            ),
            "expected QuotaRefusal from warm AGY_ERROR, got: {err:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn warm_worker_reuses_process_across_turns_with_different_instructions() -> TestResult {
        let script = r#"
while IFS= read -r line; do
  [ -z "$line" ] && continue
  printf '{"event":"result","status":"SUCCESS","response":"ok","usage":{"input_tokens":10,"output_tokens":5}}\n'
done
"#;
        let (root, sandbox, mut req) = test_harness(script, Some("dialogue-session".into()))?;
        let preset: AgentPreset = serde_json::from_value(serde_json::json!({
            "slug": "test",
            "version": 1,
            "title": "Test",
            "system_prompt": "sys",
            "preferred_models": {"agy": "gemini-4-hydrogen"},
            "reasoning_effort": "medium",
            "max_reasoning_effort": "high",
            "sandbox_policy": "doc_read",
            "allowed_tools": [],
        }))?;
        let tenant = TenantContext {
            routing_policy: req.job_ctx.routing_policy.clone(),
            project_instructions: String::new(),
        };
        req.compiled_preset = PresetCompiler::compile(
            &req.account,
            &preset,
            &tenant,
            &serde_json::json!({"instructions": "Turn 1 instructions"}),
            60,
        )?;
        req.prompt_turn_text = "Turn 1 instructions".into();

        let registry = WarmWorkerRegistry::new(Duration::from_secs(30));
        let out1 = registry.invoke(&req, &sandbox).await?;
        assert_eq!(out1.content, "ok");

        req.compiled_preset = PresetCompiler::compile(
            &req.account,
            &preset,
            &tenant,
            &serde_json::json!({"instructions": "Turn 2 instructions"}),
            60,
        )?;
        req.prompt_turn_text = "Turn 2 instructions".into();
        let out2 = registry.invoke(&req, &sandbox).await?;
        assert_eq!(out2.content, "ok");

        let pids = fs::read_to_string(root.path().join("pids"))?;
        assert_eq!(
            pids.lines().count(),
            1,
            "warm worker must be reused when only per-turn instructions change"
        );
        registry.shutdown_all().await?;
        Ok(())
    }

    #[tokio::test]
    async fn warm_worker_recreates_sandbox_when_attachment_workspace_changes() -> TestResult {
        let script = r#"
marker=$(cat "$WORKSPACE_MOUNT/attachment.txt")
while IFS= read -r line; do
  [ -z "$line" ] && continue
  printf '{"event":"result","status":"SUCCESS","response":"%s","usage":{"input_tokens":10,"output_tokens":5}}\n' "$marker"
done
"#;
        let (root, sandbox, mut req) = test_harness(script, Some("attach-session".into()))?;
        let snap1 = root.path().join("snapshot1");
        let snap2 = root.path().join("snapshot2");
        fs::create_dir(&snap1)?;
        fs::create_dir(&snap2)?;
        fs::write(snap1.join("attachment.txt"), "TURN_1_MARKER")?;
        fs::write(snap2.join("attachment.txt"), "TURN_2_MARKER")?;

        {
            let ctx = std::sync::Arc::make_mut(&mut req.job_ctx);
            ctx.snapshot_dir = snap1;
            ctx.snapshot_sha256 = "sha-turn-1".into();
        }
        let registry = WarmWorkerRegistry::new(Duration::from_secs(30));
        let out1 = registry.invoke(&req, &sandbox).await?;
        assert_eq!(out1.content, "TURN_1_MARKER");

        {
            let ctx = std::sync::Arc::make_mut(&mut req.job_ctx);
            ctx.job_id = JobId::new_v4();
            ctx.snapshot_dir = snap2;
            ctx.snapshot_sha256 = "sha-turn-2".into();
        }
        let out2 = registry.invoke(&req, &sandbox).await?;
        assert_eq!(out2.content, "TURN_2_MARKER");
        assert_ne!(out2.content, "TURN_1_MARKER");

        let pids: Vec<u32> = fs::read_to_string(root.path().join("pids"))?
            .lines()
            .map(str::parse)
            .collect::<Result<_, _>>()?;
        assert_eq!(pids.len(), 2);
        assert!(
            !std::path::Path::new(&format!("/proc/{}", pids[0])).exists(),
            "old warm worker must be terminated when workspace changes"
        );
        registry.shutdown_all().await?;
        Ok(())
    }

    #[tokio::test]
    async fn warm_agy_captures_immediate_stderr_error_while_streams_stay_open() -> TestResult {
        let script = r#"
echo 'AGY_ERROR: {"canonical_status":"RESOURCE_EXHAUSTED","error_code":429,"model_group":"gemini","retry_after_seconds":95}' >&2
sleep 30
"#;
        let (_root, sandbox, req) = test_harness(script, None)?;
        let registry = WarmWorkerRegistry::new(Duration::from_secs(10));
        let err = timeout(Duration::from_secs(3), registry.invoke(&req, &sandbox))
            .await
            .map_err(|_| "timed out waiting for immediate AGY_ERROR")?;
        assert!(
            matches!(
                err,
                Err(CliInvokeError::QuotaRefusal {
                    retry_after_secs: Some(95),
                    ..
                })
            ),
            "expected immediate QuotaRefusal while stdout/stderr stay open, got: {err:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn warm_registry_same_session_name_different_tenants_never_evict_each_other() -> TestResult
    {
        let script = r#"
while IFS= read -r line; do
  [ -z "$line" ] && continue
  printf '{"event":"result","status":"SUCCESS","response":"ok","usage":{"input_tokens":10,"output_tokens":5}}\n'
done
"#;
        let (root, sandbox, mut req_a) = test_harness(script, Some("shared-session".into()))?;
        let mut req_b = req_a.clone();
        let tenant_a = TenantId::new_v4();
        let tenant_b = TenantId::new_v4();
        std::sync::Arc::make_mut(&mut req_a.job_ctx).tenant_id = tenant_a;
        std::sync::Arc::make_mut(&mut req_b.job_ctx).tenant_id = tenant_b;
        std::sync::Arc::make_mut(&mut req_b.job_ctx).job_id = JobId::new_v4();

        let registry = WarmWorkerRegistry::new(Duration::from_secs(30));
        assert_eq!(registry.invoke(&req_a, &sandbox).await?.content, "ok");
        assert_eq!(registry.invoke(&req_b, &sandbox).await?.content, "ok");

        let pids: Vec<u32> = fs::read_to_string(root.path().join("pids"))?
            .lines()
            .map(str::parse)
            .collect::<Result<_, _>>()?;
        assert_eq!(pids.len(), 2);
        assert!(
            std::path::Path::new(&format!("/proc/{}", pids[0])).exists(),
            "Tenant A warm worker must NOT be evicted by Tenant B"
        );
        assert!(
            std::path::Path::new(&format!("/proc/{}", pids[1])).exists(),
            "Tenant B warm worker must be alive"
        );

        registry.evict_session(tenant_a, "shared-session").await?;
        assert!(
            !std::path::Path::new(&format!("/proc/{}", pids[0])).exists(),
            "Tenant A warm worker should stop on tenant-scoped eviction"
        );
        assert!(
            std::path::Path::new(&format!("/proc/{}", pids[1])).exists(),
            "Tenant B warm worker must remain alive after Tenant A eviction"
        );
        registry.shutdown_all().await?;
        Ok(())
    }

    #[tokio::test]
    async fn warm_worker_evict_account_confirms_termination_before_intervening_caller() -> TestResult
    {
        let script = r#"
while IFS= read -r line; do
  [ -z "$line" ] && continue
  printf '{"event":"result","status":"SUCCESS","response":"ok","usage":{"input_tokens":10,"output_tokens":5}}\n'
done
"#;
        let (root, sandbox, req) = test_harness(script, Some("session-1".into()))?;
        let registry = WarmWorkerRegistry::new(Duration::from_secs(30));
        registry.invoke(&req, &sandbox).await?;
        let pid: u32 = fs::read_to_string(root.path().join("pids"))?
            .trim()
            .parse()?;
        assert!(std::path::Path::new(&format!("/proc/{pid}")).exists());

        // An intervening login, probe, or other session on this account must terminate the child first.
        registry
            .evict_account_except(
                req.account.account_id,
                &WarmOwner::Session {
                    tenant_id: TenantId::new_v4(),
                    session_id: "session-2".into(),
                },
            )
            .await?;
        assert!(
            !std::path::Path::new(&format!("/proc/{pid}")).exists(),
            "warm worker child must be confirmed dead before intervening session acquires profile"
        );
        Ok(())
    }

    #[tokio::test]
    async fn warm_evict_account_waits_for_active_turn_without_cancelling_it_and_retires_once_idle()
    -> TestResult {
        let dir = tempfile::tempdir()?;
        let started_marker = dir.path().join("turn-started");
        let gate_file = dir.path().join("release-turn");
        let script = format!(
            r#"
while IFS= read -r line; do
  [ -z "$line" ] && continue
  touch "{started}"
  while [ ! -f "{gate}" ]; do
    sleep 0.01
  done
  printf '{{"event":"result","status":"SUCCESS","response":"turn-1-ok","usage":{{"input_tokens":10,"output_tokens":5}}}}\n'
done
"#,
            started = started_marker.display(),
            gate = gate_file.display(),
        );
        let (root, sandbox, req) = test_harness(&script, Some("session-active".into()))?;
        let registry = Arc::new(WarmWorkerRegistry::new(Duration::from_secs(30)));

        let turn_task = {
            let registry = registry.clone();
            let req = req.clone();
            let sandbox = sandbox.clone();
            tokio::spawn(async move { registry.invoke(&req, &sandbox).await })
        };

        timeout(Duration::from_secs(5), async {
            while !started_marker.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;

        let pid: u32 = fs::read_to_string(root.path().join("pids"))?
            .trim()
            .parse()?;
        assert!(Path::new(&format!("/proc/{pid}")).exists());

        // Contender arrives during active turn: must NOT cancel active turn, must wait until idle.
        let evict_task = {
            let registry = registry.clone();
            let account_id = req.account.account_id;
            tokio::spawn(async move {
                registry
                    .evict_account_except(
                        account_id,
                        &WarmOwner::Session {
                            tenant_id: TenantId::new_v4(),
                            session_id: "contender-session".into(),
                        },
                    )
                    .await
            })
        };

        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            !evict_task.is_finished(),
            "evict_account_except must wait for active turn to finish"
        );
        assert!(
            !turn_task.is_finished() && Path::new(&format!("/proc/{pid}")).exists(),
            "active turn must NOT be cancelled by arriving contender"
        );

        fs::write(&gate_file, "go")?;
        let turn_out = timeout(Duration::from_secs(5), turn_task).await???;
        assert_eq!(turn_out.content, "turn-1-ok");

        timeout(Duration::from_secs(5), evict_task).await???;
        assert!(
            !Path::new(&format!("/proc/{pid}")).exists(),
            "worker must be retired with confirmed termination once idle"
        );
        Ok(())
    }

    #[tokio::test]
    async fn warm_worker_reuses_same_pid_across_separately_submitted_jobs_with_compatible_attachments()
    -> TestResult {
        let script = r#"
python3 -c '
import json, os, pathlib, sys
ws = pathlib.Path(os.environ["WORKSPACE_MOUNT"])
doc = (ws / "raw/doc.txt").read_text()
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    prompt = msg["message"]["content"]
    print(json.dumps({"event":"result","status":"SUCCESS","response":f"{prompt}|{doc}","usage":{"input_tokens":10,"output_tokens":5}}), flush=True)
'
"#;
        let (root, mut sandbox1, mut req1) =
            test_harness(script, Some("cross-job-session".into()))?;
        let job1_root = root.path().join("job1");
        let job2_root = root.path().join("job2");
        for job_dir in [&job1_root, &job2_root] {
            fs::create_dir_all(job_dir.join("snapshot/raw"))?;
            fs::create_dir_all(job_dir.join("out"))?;
            fs::write(job_dir.join("snapshot/raw/doc.txt"), "invoice-100")?;
        }
        let job1_id = JobId::new_v4();
        let job2_id = JobId::new_v4();
        fs::write(
            job1_root.join("snapshot/task_instructions.md"),
            "TURN_1_ANSWER",
        )?;
        fs::write(
            job2_root.join("snapshot/task_instructions.md"),
            "TURN_2_ANSWER",
        )?;
        fs::write(
            job1_root.join("snapshot/manifest.json"),
            serde_json::json!({
                "schema_version": "1.0",
                "job_id": job1_id.0,
                "created_at": "2026-12-07T00:00:00Z",
                "files": [{"file_id": uuid::Uuid::new_v4(), "raw_path": "/workspace/raw/doc.txt", "size_bytes": 11, "sha256": "abc"}],
                "normalized_artifacts": []
            })
            .to_string(),
        )?;
        fs::write(
            job2_root.join("snapshot/manifest.json"),
            serde_json::json!({
                "schema_version": "1.0",
                "job_id": job2_id.0,
                "created_at": "2026-12-07T00:05:00Z",
                "files": [{"file_id": uuid::Uuid::new_v4(), "raw_path": "/workspace/raw/doc.txt", "size_bytes": 11, "sha256": "abc"}],
                "normalized_artifacts": []
            })
            .to_string(),
        )?;

        {
            let ctx1 = Arc::make_mut(&mut req1.job_ctx);
            ctx1.job_id = job1_id;
            ctx1.snapshot_dir = job1_root.join("snapshot");
            ctx1.snapshot_sha256 = "sha-job-1".into();
            ctx1.out_dir = job1_root.join("out");
        }
        sandbox1.out_dir = job1_root.join("out");
        req1.prompt_turn_text = BOOTSTRAP_PROMPT.into();

        let registry = WarmWorkerRegistry::new(Duration::from_secs(30));
        let out1 = registry.invoke(&req1, &sandbox1).await?;
        assert_eq!(out1.content, "TURN_1_ANSWER|invoice-100");

        // Simulate Job 1 attempt directory cleanup before Job 2 arrives.
        fs::remove_dir_all(job1_root.join("out"))?;

        let mut req2 = req1.clone();
        {
            let ctx2 = Arc::make_mut(&mut req2.job_ctx);
            ctx2.job_id = job2_id;
            ctx2.snapshot_dir = job2_root.join("snapshot");
            ctx2.snapshot_sha256 = "sha-job-2".into();
            ctx2.out_dir = job2_root.join("out");
        }
        req2.lease = test_fixtures::lease(req2.account.account_id);
        req2.prompt_turn_text = BOOTSTRAP_PROMPT.into();
        let mut sandbox2 = sandbox1.clone();
        sandbox2.out_dir = job2_root.join("out");

        let out2 = registry.invoke(&req2, &sandbox2).await?;
        assert_eq!(out2.content, "TURN_2_ANSWER|invoice-100");
        assert_eq!(out2.read_attachment_ids, None);

        let pids = fs::read_to_string(root.path().join("pids"))?;
        assert_eq!(
            pids.lines().count(),
            1,
            "separately submitted compatible session jobs must reuse the exact same worker PID"
        );
        registry.shutdown_all().await?;
        Ok(())
    }
}
