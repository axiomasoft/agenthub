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
    pub session_or_job_id: String,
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
            session_or_job_id: r
                .job_ctx
                .session_affinity
                .clone()
                .unwrap_or_else(|| r.job_ctx.job_id.to_string()),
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
    session_scoped: bool,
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
                e.key().session_or_job_id == key.session_or_job_id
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
            let session_scoped = req.job_ctx.session_affinity.is_some();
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
                child,
                wire,
                sandbox: sandbox.clone(),
                thread,
                fence: req.lease.fence(),
                session_scoped,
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
        let lease_mismatch = !worker.session_scoped
            && (worker.fence.lease_id != req.lease.lease_id
                || worker.fence.generation != req.lease.generation);
        let expired_for_job = !worker.session_scoped && started >= worker.deadline;
        let result = if req.cancel_token.is_cancelled() {
            Err(CliInvokeError::Cancelled)
        } else if slot.retired.is_cancelled()
            || lease_mismatch
            || expired_for_job
            || started.duration_since(worker.last_used) >= self.idle_ttl
        {
            Err(fault("worker lease or lifetime expired"))
        } else {
            if worker.session_scoped
                && (worker.fence.lease_id != req.lease.lease_id
                    || worker.fence.generation != req.lease.generation
                    || worker.fence.owner_instance != req.lease.owner_instance)
            {
                if let Some((db, _)) = &self.db {
                    record_identity(db, &req.lease.fence(), &worker.child).await?;
                }
                worker.fence = req.lease.fence();
            }
            if worker.session_scoped {
                worker.deadline = started + remaining(req);
            }
            let call = async {
                if let Some(thread) = &worker.thread {
                    return codex::turn(&mut worker.wire, req, thread).await;
                }
                let read = async {
                    if let Some(classified) =
                        classify_agy_stderr(req, &worker.wire.stderr_text(), true)
                    {
                        return Err(classified);
                    }
                    if let Err(err) = worker
                        .wire
                        .send(serde_json::json!({"event":"user","message":{"content":req.prompt_turn_text}}))
                        .await
                    {
                        let stderr = worker.wire.drain_stderr().await;
                        if let Some(classified) = classify_agy_stderr(req, &stderr, true) {
                            return Err(classified);
                        }
                        return Err(err);
                    }
                    let agy_error_notify = worker.wire.agy_error_notifier();
                    loop {
                        tokio::select! {
                            biased;
                            () = agy_error_notify.notified() => {
                                let stderr = worker.wire.stderr_text();
                                if let Some(classified) = classify_agy_stderr(req, &stderr, true) {
                                    return Err(classified);
                                }
                            }
                            r = worker.wire.read() => {
                                match r {
                                    Ok(event) => {
                                        if event["event"] == "result" {
                                            return agy::parse(req, &event);
                                        }
                                        if event["event"] == "error"
                                            || event["type"] == "error"
                                            || matches!(event["status"].as_str(), Some("ERROR" | "FAILED"))
                                        {
                                            return agy::parse(req, &event);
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
                let session_scoped = worker.session_scoped;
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
                    Err(agenthub_db::DbError::LeaseLost) if session_scoped => Ok(()),
                    other => other.map_err(storage),
                };
            }
        }
        guard.take();
        self.entries.remove_if(key, |_, s| Arc::ptr_eq(s, slot));
        Ok(())
    }
    async fn expired(&self, slot: &Slot, now: Instant) -> bool {
        slot.worker.lock().await.as_ref().is_some_and(|w| {
            (!w.session_scoped && now >= w.deadline)
                || now.saturating_duration_since(w.last_used) >= self.idle_ttl
        })
    }
    pub async fn evict_and_kill(&self, key: &WarmWorkerKey) -> WireResult<()> {
        let slot = self.entries.get(key).map(|v| v.clone());
        if let Some(slot) = slot {
            self.retire(key, &slot).await?;
        }
        Ok(())
    }
    async fn sweep(&self, session_or_job: Option<&str>, now: Option<Instant>) -> WireResult<()> {
        let slots: Vec<_> = self
            .entries
            .iter()
            .filter(|e| session_or_job.is_none_or(|id| e.key().session_or_job_id == id))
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
        let key = id.to_string();
        self.sweep(Some(&key), None).await
    }
    pub async fn evict_session(&self, session_id: &str) -> WireResult<()> {
        self.sweep(Some(session_id), None).await
    }
    pub async fn reap_idle_expired(&self, now: Instant) -> WireResult<()> {
        self.sweep(None, Some(now)).await
    }
    pub async fn shutdown_all(&self) -> WireResult<()> {
        self.sweep(None, None).await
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
while [ "$1" != -- ]; do shift; done
shift 2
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

    #[test]
    fn warm_worker_key_uses_session_id_or_falls_back_to_job_id() -> TestResult {
        let (_root, _sandbox, mut req) = test_harness("exit 0", Some("session-42".into()))?;
        let key1 = WarmWorkerKey::from(&req);
        assert_eq!(key1.session_or_job_id, "session-42");

        std::sync::Arc::make_mut(&mut req.job_ctx).job_id = JobId::new_v4();
        let key2 = WarmWorkerKey::from(&req);
        assert_eq!(key1, key2);

        std::sync::Arc::make_mut(&mut req.job_ctx).session_affinity = None;
        let key3 = WarmWorkerKey::from(&req);
        assert_eq!(key3.session_or_job_id, req.job_ctx.job_id.to_string());
        assert_ne!(key3, key1);

        std::sync::Arc::make_mut(&mut req.job_ctx).job_id = JobId::new_v4();
        let key4 = WarmWorkerKey::from(&req);
        assert_ne!(key3, key4);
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
}
