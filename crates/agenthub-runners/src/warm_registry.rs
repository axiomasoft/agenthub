use crate::{
    CliSandbox, agy, codex,
    process::{record_identity, remaining},
    rpc::Wire,
    types::*,
};
use agenthub_core::{AccountId, JobId, TenantId, errors::TimeoutStage, models::ProviderKind};
use agenthub_db::lease::{LeaseFence, heartbeat_lease};
use agenthub_sandbox::{ManagedChild, StdinMode};
use dashmap::DashMap;
use sqlx::PgPool;
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::Mutex,
    task::JoinHandle,
    time::{Instant, timeout},
};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WarmWorkerKey {
    pub tenant_id: TenantId,
    pub job_id: JobId,
    pub account_id: AccountId,
    pub auth_generation: i64,
    pub provider: ProviderKind,
    pub model: String,
    pub effective_preset_hash: String,
    pub schema_hash: Option<String>,
    pub tool_policy_hash: String,
}
impl From<&CliInvokeRequest> for WarmWorkerKey {
    fn from(r: &CliInvokeRequest) -> Self {
        Self {
            tenant_id: r.job_ctx.tenant_id,
            job_id: r.job_ctx.job_id,
            account_id: r.account.account_id,
            auth_generation: r.account.auth_generation,
            provider: r.account.provider,
            model: r.compiled_preset.model.clone(),
            effective_preset_hash: r.compiled_preset.effective_preset_hash.clone(),
            schema_hash: r.job_ctx.schema_sha256.clone(),
            tool_policy_hash: r.compiled_preset.tool_policy_hash.clone(),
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
}
impl Drop for LeaseHeartbeatHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Worker {
    child: ManagedChild,
    wire: Wire,
    sandbox: CliSandbox,
    thread: Option<String>,
    fence: LeaseFence,
    last_used: Instant,
    deadline: Instant,
    heartbeat: Option<Arc<LeaseHeartbeatHandle>>,
}
struct Slot {
    worker: Mutex<Option<Worker>>,
    retired: CancellationToken,
}

#[derive(Clone)]
pub struct WarmWorkerRegistry {
    entries: Arc<DashMap<WarmWorkerKey, Arc<Slot>>>,
    idle_ttl: Duration,
    db: Option<(PgPool, i32)>,
    shared_heartbeat: Option<Arc<LeaseHeartbeatHandle>>,
    policy_change: Arc<Mutex<()>>,
}
impl WarmWorkerRegistry {
    pub fn new(idle_ttl: Duration) -> Self {
        Self {
            entries: Arc::default(),
            idle_ttl,
            db: None,
            shared_heartbeat: None,
            policy_change: Arc::default(),
        }
    }
    pub fn with_leases(idle_ttl: Duration, db: PgPool, ttl_secs: i32) -> Self {
        Self {
            db: Some((db, ttl_secs)),
            ..Self::new(idle_ttl)
        }
    }
    pub(crate) fn with_heartbeat(mut self, heartbeat: Arc<LeaseHeartbeatHandle>) -> Self {
        self.shared_heartbeat = Some(heartbeat);
        self
    }

    async fn get_or_spawn(
        &self,
        req: &CliInvokeRequest,
        sandbox: &CliSandbox,
        key: &WarmWorkerKey,
    ) -> WireResult<Arc<Slot>> {
        // Account policy/auth changes retire the old process before using the profile again.
        let policy_change = self.policy_change.lock().await;
        let stale: Vec<_> = self
            .entries
            .iter()
            .filter(|e| {
                e.key().job_id == key.job_id
                    && e.key().account_id == key.account_id
                    && e.key() != key
            })
            .map(|e| e.key().clone())
            .collect();
        for old in stale {
            self.evict_and_kill(&old).await?;
        }
        let slot = self
            .entries
            .entry(key.clone())
            .or_insert_with(|| {
                Arc::new(Slot {
                    worker: Mutex::new(None),
                    retired: CancellationToken::new(),
                })
            })
            .clone();
        drop(policy_change);
        let mut guard = slot.worker.lock().await;
        if slot.retired.is_cancelled() {
            return Err(fault("worker retired"));
        }
        if guard.is_none() {
            let args = req
                .compiled_preset
                .warm_args
                .clone()
                .ok_or_else(|| fault("provider has no warm protocol"))?;
            let mut child = match sandbox.spawn(req, args, StdinMode::Piped) {
                Ok(c) => c,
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
                let mut wire = Wire::attach(&mut child, sandbox.max_result_artifact_bytes)?;
                let thread = if req.account.provider == ProviderKind::Codex {
                    Some(codex::start_thread(&mut wire, req).await?)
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
                    sandbox.stop(&mut child).await?;
                    self.entries.remove_if(key, |_, s| Arc::ptr_eq(s, &slot));
                    return Err(e);
                }
            };
            let heartbeat = self.shared_heartbeat.clone().or_else(|| {
                self.db.as_ref().map(|(db, ttl)| {
                    Arc::new(LeaseHeartbeatHandle::start(
                        db.clone(),
                        req.lease.fence(),
                        *ttl,
                    ))
                })
            });
            *guard = Some(Worker {
                child,
                wire,
                sandbox: sandbox.clone(),
                thread,
                fence: req.lease.fence(),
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
                        (
                            w.deadline.min(w.last_used + registry.idle_ttl),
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
                        let _ = registry.retire(&watch_key, &watched).await;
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
        let key = WarmWorkerKey::from(req);
        let slot = self.get_or_spawn(req, sandbox, &key).await?;
        let mut guard = slot.worker.lock().await;
        let worker = guard.as_mut().ok_or_else(|| fault("worker evicted"))?;
        let lost = worker
            .heartbeat
            .as_ref()
            .map(|h| h.lost.clone())
            .unwrap_or_default();
        let started = Instant::now();
        let result = if req.cancel_token.is_cancelled() {
            Err(CliInvokeError::Cancelled)
        } else if slot.retired.is_cancelled()
            || worker.fence.lease_id != req.lease.lease_id
            || worker.fence.generation != req.lease.generation
            || started >= worker.deadline
            || started.duration_since(worker.last_used) >= self.idle_ttl
        {
            Err(fault("worker lease or lifetime expired"))
        } else {
            let call = async {
                if let Some(thread) = &worker.thread {
                    return codex::turn(&mut worker.wire, req, thread).await;
                }
                let read = async {
                    worker.wire.send(serde_json::json!({"event":"user","message":{"content":req.prompt_turn_text}})).await?;
                    loop {
                        let event = worker.wire.read().await?;
                        if event["event"] == "result" {
                            return agy::parse(req, &event);
                        }
                    }
                };
                tokio::select! {r=read=>r, _=req.cancel_token.cancelled()=>Err(CliInvokeError::Cancelled)}
            };
            tokio::select! {
                biased;
                _=slot.retired.cancelled()=>Err(CliInvokeError::Cancelled),
                _=lost.cancelled()=>Err(CliInvokeError::LeaseLost),
                r=timeout(remaining(req).min(worker.deadline.saturating_duration_since(started)),call)=>r.unwrap_or(Err(CliInvokeError::Timeout{stage:TimeoutStage::JobDeadline})),
            }
        };
        worker.last_used = Instant::now();
        if result.is_err() {
            slot.retired.cancel();
        }
        drop(guard);
        if result.is_err() {
            self.retire(&key, &slot).await?;
        }
        result.map(|mut o| {
            o.duration_ms = started.elapsed().as_millis() as u64;
            o
        })
    }
    async fn retire(&self, key: &WarmWorkerKey, slot: &Arc<Slot>) -> WireResult<()> {
        slot.retired.cancel();
        let mut guard = slot.worker.lock().await;
        if let Some(worker) = guard.as_mut() {
            let stopped = worker.sandbox.stop(&mut worker.child).await;
            worker.heartbeat.take();
            stopped?;
            if let Some((db, _)) = &self.db {
                let id = worker.child.identity;
                let cleared = agenthub_db::lease::clear_stopped_process_group(
                    db,
                    &worker.fence,
                    id.pgid,
                    id.start_ticks,
                )
                .await;
                guard.take();
                self.entries.remove_if(key, |_, s| Arc::ptr_eq(s, slot));
                return cleared.map_err(storage);
            }
        }
        guard.take();
        self.entries.remove_if(key, |_, s| Arc::ptr_eq(s, slot));
        Ok(())
    }
    async fn expired(&self, slot: &Slot, now: Instant) -> bool {
        slot.worker.lock().await.as_ref().is_some_and(|w| {
            now >= w.deadline || now.saturating_duration_since(w.last_used) >= self.idle_ttl
        })
    }
    pub async fn evict_and_kill(&self, key: &WarmWorkerKey) -> WireResult<()> {
        let slot = self.entries.get(key).map(|v| v.clone());
        if let Some(slot) = slot {
            self.retire(key, &slot).await?;
        }
        Ok(())
    }
    async fn sweep(&self, job: Option<JobId>, now: Option<Instant>) -> WireResult<()> {
        let slots: Vec<_> = self
            .entries
            .iter()
            .filter(|e| job.is_none_or(|id| e.key().job_id == id))
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        let mut result = Ok(());
        for (key, slot) in slots {
            if let Some(now) = now
                && !self.expired(&slot, now).await
            {
                continue;
            }
            if let Err(e) = self.retire(&key, &slot).await {
                result = Err(e);
            }
        }
        result
    }
    pub async fn evict_job(&self, id: JobId) -> WireResult<()> {
        self.sweep(Some(id), None).await
    }
    pub async fn reap_idle_expired(&self, now: Instant) -> WireResult<()> {
        self.sweep(None, Some(now)).await
    }
    pub async fn shutdown_all(&self) -> WireResult<()> {
        self.sweep(None, None).await
    }
}
