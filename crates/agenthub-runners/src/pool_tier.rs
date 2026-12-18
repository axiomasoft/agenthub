use crate::{
    CliSandbox,
    journal::db_error,
    process::invoke_cold_with_fence,
    repair::{JobAbortLatch, ValidationRepairExecutor},
    types::*,
    warm_registry::{LeaseHeartbeatHandle, WarmOwner, WarmWorkerRegistry},
};
use agenthub_core::{
    eligibility::{EligibilityMatrix, FailoverContext},
    errors::DomainError,
    models::{AccountPolicy, is_banned_model_id},
    pamws::{AccountCandidate, SchedulerConfig, rank_candidates, score_account},
    preset_compiler::{BOOTSTRAP_PROMPT, CompiledPreset},
};
use agenthub_db::{DbError, lease::ProfileOwner, quotas};
use async_trait::async_trait;
use chrono::Utc;
use embacle::types::*;
use std::{
    collections::HashSet,
    ffi::OsString,
    fs, io,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

pub struct CliRoute {
    pub name: &'static str,
    pub account: AccountPolicy,
    pub candidate: AccountCandidate,
    pub model_group: String,
    pub quota_scope_id: String,
    pub preset: CompiledPreset,
    pub sandbox: CliSandbox,
    pub warm: bool,
}
pub struct PoolTierProvider {
    pub(crate) repair: Arc<ValidationRepairExecutor>,
    pub routes: Vec<Arc<CliRoute>>,
    pub scheduler: SchedulerConfig,
    pub lease_ttl_secs: i32,
    pub cancel: CancellationToken,
    pub lease_released: Option<Arc<Notify>>,
    pub warm_workers: Option<Arc<WarmWorkerRegistry>>,
    pub(crate) has_http: bool,
}
impl PoolTierProvider {
    pub fn new(
        repair: Arc<ValidationRepairExecutor>,
        routes: Vec<Arc<CliRoute>>,
        scheduler: SchedulerConfig,
        ttl: i32,
        cancel: CancellationToken,
    ) -> Result<Self, DomainError> {
        if repair.database.is_none() || ttl <= 0 {
            return Err(DomainError::InvalidRequest(
                "CLI pool requires a job database and lease TTL".into(),
            ));
        }
        Ok(Self {
            repair,
            routes,
            scheduler,
            lease_ttl_secs: ttl,
            cancel,
            lease_released: None,
            warm_workers: None,
            has_http: false,
        })
    }

    pub fn with_lease_notifier(mut self, notifier: Arc<Notify>) -> Self {
        self.lease_released = Some(notifier);
        self
    }

    pub fn with_warm_registry(mut self, registry: Arc<WarmWorkerRegistry>) -> Self {
        self.warm_workers = Some(registry);
        self
    }

    fn notify_lease_released(&self) {
        if let Some(notifier) = &self.lease_released {
            notifier.notify_waiters();
        }
    }

    async fn finish_route_and_notify(
        &self,
        db: &crate::journal::JobDatabase,
        records: &[crate::repair::PhysicalCallRecord],
        outcome: &Result<ChatResponse, RunnerError>,
        retry: bool,
        domain: Option<&DomainError>,
    ) -> Result<(), RunnerError> {
        let finished = db
            .finish_route(records, outcome, retry, domain)
            .await
            .map_err(|e| self.repair.abort.record(e));
        self.notify_lease_released();
        finished
    }
}

pub(crate) fn lease_conflict_backoff(attempt: u32, jitter_seed: u64) -> Duration {
    let exp_ms = 250u64.saturating_mul(1u64 << attempt.min(3)).min(2_000);
    let low_ms = if exp_ms >= 2_000 { 1_600 } else { exp_ms };
    let span_ms = (exp_ms / 4).min(2_000 - low_ms).max(1);
    let jitter_ms = jitter_seed % span_ms;
    Duration::from_millis(low_ms.saturating_add(jitter_ms).min(2_000))
}
struct CandidateRefusals {
    busy: usize,
    provider_error: Option<RunnerError>,
}

impl CandidateRefusals {
    fn record_acquire(&mut self, error: DbError, scope: &str) -> Result<(), DomainError> {
        match error {
            DbError::LeaseConflict => self.busy += 1,
            DbError::QuotaUnavailable => {
                self.provider_error = Some(RunnerError::rate_limit("cli_pool", scope));
            }
            DbError::Ineligible(_) => {
                self.provider_error
                    .get_or_insert_with(|| RunnerError::model_unavailable(error.to_string()));
            }
            other => return Err(db_error(other)),
        }
        Ok(())
    }

    fn exhausted(self, candidates: usize, abort: &JobAbortLatch) -> RunnerError {
        if let Some(error) = self.provider_error {
            error
        } else if self.busy > 0 && self.busy == candidates {
            abort.record(DomainError::PoolBusy {
                retry_after_secs: 1,
            })
        } else {
            RunnerError::model_unavailable("no eligible CLI account")
        }
    }
}

// Take the inventory while holding slot zero. Keep credential rotations in
// existing files and discard session files produced in the writable mount.
fn profile_entries(profile: &Path) -> io::Result<HashSet<OsString>> {
    fs::read_dir(profile)?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect()
}

fn clean_profile(profile: &Path, baseline: &HashSet<OsString>) -> io::Result<()> {
    for entry in fs::read_dir(profile)? {
        let entry = entry?;
        let name = entry.file_name();
        let session_file = matches!(
            name.to_str(),
            Some("sessions" | "archived_sessions" | "history.jsonl" | "logs" | "hooks" | "plugins")
        );
        if session_file || !baseline.contains(&name) {
            if entry.file_type()?.is_dir() {
                fs::remove_dir_all(entry.path())?;
            } else {
                fs::remove_file(entry.path())?;
            }
        }
    }
    Ok(())
}

struct PinnedCli {
    route: Arc<CliRoute>,
    req: CliInvokeRequest,
    warm: Option<Arc<WarmWorkerRegistry>>,
    repair: Arc<ValidationRepairExecutor>,
    error: Mutex<Option<DomainError>>,
    lost: CancellationToken,
    cleanup_pending: std::sync::atomic::AtomicBool,
    started: std::sync::atomic::AtomicBool,
}
#[async_trait]
impl LlmProvider for PinnedCli {
    fn name(&self) -> &'static str {
        self.route.name
    }
    fn display_name(&self) -> &str {
        self.name()
    }
    fn capabilities(&self) -> LlmCapabilities {
        LlmCapabilities::JSON_MODE | LlmCapabilities::SYSTEM_MESSAGES
    }
    fn default_model(&self) -> &str {
        &self.req.compiled_preset.model
    }
    fn available_models(&self) -> &[String] {
        std::slice::from_ref(&self.req.compiled_preset.model)
    }
    async fn health_check(&self) -> Result<bool, RunnerError> {
        Ok(true)
    }
    async fn complete(&self, chat: &ChatRequest) -> Result<ChatResponse, RunnerError> {
        if is_banned_model_id(&self.req.compiled_preset.model) {
            return Err(self.repair.abort.record(DomainError::PolicyDenied(format!(
                "model '{}' is banned",
                self.req.compiled_preset.model
            ))));
        }
        let mut req = self.req.clone();
        if self.started.swap(true, std::sync::atomic::Ordering::AcqRel) {
            if let Some((last, history)) = chat.messages.split_last()
                && history
                    .last()
                    .is_some_and(|m| m.role == MessageRole::Assistant)
            {
                req.prompt_turn_text = if self.warm.is_some() {
                    last.content.clone()
                } else {
                    format!(
                        "{}\nPrevious answer:\n{}\n{}",
                        BOOTSTRAP_PROMPT,
                        history.last().map_or("", |m| &m.content),
                        last.content
                    )
                };
            }
        } else if self.warm.is_some() && req.job_ctx.session_affinity.is_some() {
            if let Ok(bytes) = agenthub_sandbox::workspace::read_artifact(
                &req.job_ctx.snapshot_dir,
                Path::new("task_instructions.md"),
                1 << 20,
            ) && let Ok(text) = String::from_utf8(bytes)
                && !text.trim().is_empty()
            {
                req.prompt_turn_text = text;
            } else if let Some(last) = chat.messages.last()
                && last.content != BOOTSTRAP_PROMPT
            {
                req.prompt_turn_text = last.content.clone();
            }
        }
        let cancel = req.cancel_token.child_token();
        req.cancel_token = cancel.clone();
        let db = self
            .repair
            .database
            .as_ref()
            .ok_or_else(|| RunnerError::config("missing database"))?;
        let invoke = async {
            match &self.warm {
                Some(registry) => registry.invoke(&req, &self.route.sandbox).await,
                None => invoke_cold_with_fence(&req, &self.route.sandbox, Some(&db.pool)).await,
            }
        };
        tokio::pin!(invoke);
        let outcome = tokio::select! {
            biased;
            _=self.lost.cancelled()=>{
                cancel.cancel();
                if matches!(invoke.await,Err(CliInvokeError::CleanupPending(_))){
                    self.cleanup_pending.store(true,std::sync::atomic::Ordering::Release);
                }
                Err(DomainError::LeaseLost)
            }
            r=&mut invoke=>{
                if matches!(r,Err(CliInvokeError::CleanupPending(_))){self.cleanup_pending.store(true,std::sync::atomic::Ordering::Release);}
                match r {
                    Err(CliInvokeError::QuotaRefusal{model_group,retry_after_secs,..})=>{
                        let group=model_group.as_deref().unwrap_or(&self.route.model_group);
                        let scopes:Vec<String>=sqlx::query_scalar("SELECT DISTINCT quota_scope_id FROM account_quota_windows WHERE account_id=$1 AND model_group=$2")
                            .bind(req.account.account_id.0).bind(group).fetch_all(&db.pool).await
                            .map_err(|e|self.repair.abort.record(DomainError::StorageFault(e.to_string())))?;
                        match scopes.as_slice(){
                            [scope]=>Err(DomainError::QuotaExhausted{scope_id:scope.clone(),retry_after_secs}),
                            _=>Err(DomainError::PolicyDenied(format!("unconfirmed quota scope for model group {group}"))),
                        }
                    }
                    other=>other.map_err(DomainError::from),
                }
            },
        };
        if let Ok(output) = &outcome {
            db.report_cli(output).await;
        }
        outcome.map(ChatResponse::from).map_err(|error| {
            let e = match &error {
                DomainError::QuotaExhausted {
                    retry_after_secs, ..
                } => {
                    let message = match retry_after_secs {
                        Some(secs) => format!("{error} (retry_after={secs}s)"),
                        None => error.to_string(),
                    };
                    RunnerError::rate_limit(self.name(), message)
                }
                DomainError::AuthRequired => RunnerError::auth_failure(error.to_string()),
                _ => self.repair.abort.record(error.clone()),
            };
            *self.error.lock().unwrap_or_else(|e| e.into_inner()) = Some(error);
            e
        })
    }
    async fn complete_stream(&self, _: &ChatRequest) -> Result<ChatStream, RunnerError> {
        Err(RunnerError::config("CLI uses turn events"))
    }
}

#[async_trait]
impl LlmProvider for PoolTierProvider {
    fn name(&self) -> &'static str {
        "cli_pool"
    }
    fn display_name(&self) -> &str {
        "CLI account pool"
    }
    fn capabilities(&self) -> LlmCapabilities {
        LlmCapabilities::JSON_MODE | LlmCapabilities::SYSTEM_MESSAGES
    }
    fn default_model(&self) -> &str {
        self.routes.first().map_or("", |r| &r.preset.model)
    }
    fn available_models(&self) -> &[String] {
        &[]
    }
    async fn health_check(&self) -> Result<bool, RunnerError> {
        Ok(!self.routes.is_empty())
    }
    async fn complete_stream(&self, request: &ChatRequest) -> Result<ChatStream, RunnerError> {
        self.repair.check_request(request)?;
        if self.repair.has_validator() || self.repair.job.schema_path.is_some() {
            return Err(self.repair.abort.record(DomainError::PolicyDenied(
                "validated jobs cannot stream".into(),
            )));
        }
        let resp = self.complete(request).await?;
        Ok(Box::pin(futures::stream::once(async move {
            Ok(StreamChunk {
                delta: resp.content,
                is_final: true,
                finish_reason: resp.finish_reason,
            })
        })))
    }
    async fn complete(&self, request: &ChatRequest) -> Result<ChatResponse, RunnerError> {
        self.repair.check_request(request)?;
        let db = self
            .repair
            .database
            .as_ref()
            .ok_or_else(|| RunnerError::config("missing job database"))?;
        let now = Utc::now();
        let eligible = |r: &CliRoute, f: Option<&FailoverContext>| {
            r.candidate.account_id == r.account.account_id
                && !is_banned_model_id(&r.preset.model)
                && EligibilityMatrix::evaluate_candidate(
                    &r.account,
                    &r.quota_scope_id,
                    &self.repair.job,
                    &r.preset.model,
                    &db.node,
                    f,
                )
                .is_ok()
        };
        let candidates: Vec<_> = self
            .routes
            .iter()
            .filter(|r| eligible(r, None))
            .map(|r| {
                let mut candidate = r.candidate.clone();
                if Some(candidate.account_id) == self.repair.job.routing_policy.requested_account_id
                {
                    // The database slot is authoritative. Wait on this account even if the snapshot is busy.
                    candidate.has_free_slot = true;
                }
                candidate
            })
            .collect();
        let mut ranked = rank_candidates(&candidates, &self.scheduler, now);
        if self.repair.job.routing_policy.failover_policy
            == agenthub_core::models::FailoverPolicy::None
        {
            ranked.truncate(1);
        }
        let mut failover = None;
        let mut exhausted = HashSet::new();
        // Count snapshot contention only when a free slot would make this
        // candidate rankable. Saturated windows and cooldowns allow HTTP fallback.
        let busy = candidates
            .iter()
            .filter(|c| {
                !c.has_free_slot
                    && !c.owns_warm_lease_for_job
                    && score_account(
                        &AccountCandidate {
                            has_free_slot: true,
                            ..(*c).clone()
                        },
                        &self.scheduler,
                        now,
                    )
                    .is_some()
            })
            .count();
        let mut refusals = CandidateRefusals {
            busy,
            provider_error: None,
        };
        for (idx, (id, _)) in ranked.iter().enumerate() {
            if self.cancel.is_cancelled() {
                return Err(self.repair.abort.record(DomainError::Cancelled));
            }
            let Some(route) = self
                .routes
                .iter()
                .find(|r| r.account.account_id == *id && eligible(r, failover.as_ref()))
            else {
                continue;
            };
            let profile = ProfileOwner {
                account_id: *id,
                node_id: db.node.clone(),
                owner_instance: db.owner.clone(),
                cgroup_path: route
                    .sandbox
                    .leaf
                    .as_ref()
                    .map(|h| h.path.to_string_lossy().into_owned()),
                ttl_secs: self.lease_ttl_secs,
            };
            let mut conflict_attempt = 0u32;
            let lease = loop {
                let notified = self.lease_released.as_ref().map(|n| n.notified());
                tokio::pin!(notified);
                if let Some(fut) = notified.as_mut().as_pin_mut() {
                    fut.enable();
                }
                match db
                    .acquire(
                        &profile,
                        &route.preset,
                        route.name,
                        &route.model_group,
                        &self.scheduler,
                        failover.as_ref(),
                    )
                    .await
                {
                    Ok(lease) => break Some(lease),
                    Err(DbError::LeaseConflict)
                        if self.repair.job.routing_policy.requested_account_id == Some(*id) =>
                    {
                        let Ok(remaining) = (self.repair.job.deadline_at - Utc::now()).to_std()
                        else {
                            return Err(self.repair.abort.record(DomainError::PoolBusy {
                                retry_after_secs: 1,
                            }));
                        };
                        let delay = lease_conflict_backoff(
                            conflict_attempt,
                            uuid::Uuid::new_v4().as_u128() as u64,
                        )
                        .min(remaining);
                        conflict_attempt = conflict_attempt.saturating_add(1);
                        tokio::select! {
                            biased;
                            () = self.cancel.cancelled() => {
                                return Err(self.repair.abort.record(DomainError::Cancelled));
                            }
                            () = async {
                                if let Some(fut) = notified.as_pin_mut() {
                                    fut.await;
                                } else {
                                    std::future::pending::<()>().await;
                                }
                            } => {
                                conflict_attempt = 0;
                            }
                            () = tokio::time::sleep(delay) => {}
                        }
                    }
                    Err(error) => {
                        refusals
                            .record_acquire(error, &route.quota_scope_id)
                            .map_err(|e| self.repair.abort.record(e))?;
                        break None;
                    }
                }
            };
            let Some(lease) = lease else {
                continue;
            };
            #[cfg(test)]
            let heartbeat = if db.is_test_simulated() {
                Arc::new(LeaseHeartbeatHandle::dummy())
            } else {
                Arc::new(LeaseHeartbeatHandle::start(
                    db.pool.clone(),
                    lease.fence(),
                    self.lease_ttl_secs,
                ))
            };
            #[cfg(not(test))]
            let heartbeat = Arc::new(LeaseHeartbeatHandle::start(
                db.pool.clone(),
                lease.fence(),
                self.lease_ttl_secs,
            ));
            // Only evict competing warm workers for single-concurrency accounts AFTER acquiring the lease.
            if let Some(registry) = &self.warm_workers
                && route.account.max_concurrency <= 1
            {
                let except_owner = (route.warm && self.repair.job.session_affinity.is_some())
                    .then(|| WarmOwner::from_job(&self.repair.job));
                let evict_result = registry
                    .evict_account_for_lease(*id, except_owner.as_ref(), &lease.fence())
                    .await;
                if let Err(err) = evict_result {
                    let cleanup_pending = matches!(err, CliInvokeError::CleanupPending(_));
                    let error = self.repair.abort.record(err.into());
                    let result = Err(error);
                    if cleanup_pending {
                        drop(heartbeat);
                        if let Err(mark_err) = db.mark_current_lease_reclaiming().await {
                            tracing::warn!(
                                job_id = %self.repair.job.job_id,
                                account_id = %id,
                                error = %mark_err,
                                "failed to mark warm-evict cleanup-pending lease as RECLAIMING"
                            );
                        }
                        return result;
                    }
                    self.finish_route_and_notify(
                        db,
                        &[],
                        &result,
                        false,
                        self.repair.abort.status().as_ref(),
                    )
                    .await?;
                    drop(heartbeat);
                    return result;
                }
            }
            let warm = route.warm.then(|| {
                self.warm_workers.clone().unwrap_or_else(|| {
                    Arc::new(
                        WarmWorkerRegistry::with_leases(
                            Duration::from_secs(self.scheduler.warm_worker_idle_ttl_secs),
                            db.pool.clone(),
                            self.lease_ttl_secs,
                        )
                        .with_heartbeat(heartbeat.clone()),
                    )
                })
            });
            let pinned = Arc::new(PinnedCli {
                req: CliInvokeRequest {
                    account: route.account.clone(),
                    lease,
                    job_ctx: self.repair.job.clone(),
                    compiled_preset: route.preset.clone(),
                    prompt_turn_text: BOOTSTRAP_PROMPT.into(),
                    remaining_deadline: (self.repair.job.deadline_at - now)
                        .to_std()
                        .unwrap_or_default(),
                    cancel_token: self.cancel.clone(),
                    quota_scope_id: route.quota_scope_id.clone(),
                },
                route: route.clone(),
                repair: self.repair.clone(),
                warm,
                error: Mutex::new(None),
                lost: heartbeat.lost.clone(),
                cleanup_pending: Default::default(),
                started: Default::default(),
            });
            if route.account.provider == agenthub_core::models::ProviderKind::Agy
                && agenthub_auth::codex_device::configure_agy_settings(&route.account.profile_dir)
                    .is_err()
            {
                let error = self.repair.abort.record(DomainError::StorageFault(
                    "credential directory is unavailable".into(),
                ));
                let result = Err(error);
                drop(pinned);
                self.finish_route_and_notify(
                    db,
                    &[],
                    &result,
                    false,
                    self.repair.abort.status().as_ref(),
                )
                .await?;
                drop(heartbeat);
                return result;
            }
            let baseline = if route.account.max_concurrency > 1 {
                Ok(std::collections::HashSet::new())
            } else {
                profile_entries(&route.account.profile_dir).and_then(|baseline| {
                    clean_profile(&route.account.profile_dir, &baseline)?;
                    Ok(baseline)
                })
            };
            let first = self.repair.ledger.records().len();
            let baseline = match baseline {
                Ok(baseline) => baseline,
                Err(_) => {
                    let error = self.repair.abort.record(DomainError::StorageFault(
                        "credential directory is unavailable".into(),
                    ));
                    let result = Err(error);
                    drop(pinned);
                    self.finish_route_and_notify(
                        db,
                        &[],
                        &result,
                        false,
                        self.repair.abort.status().as_ref(),
                    )
                    .await?;
                    drop(heartbeat);
                    return result;
                }
            };
            let result = self
                .repair
                .run(route.name, pinned.clone(), false, request)
                .await;
            if pinned
                .cleanup_pending
                .load(std::sync::atomic::Ordering::Acquire)
            {
                drop(pinned);
                drop(heartbeat);
                if let Err(err) = db.mark_current_lease_reclaiming().await {
                    tracing::warn!(
                        job_id = %self.repair.job.job_id,
                        account_id = %id,
                        error = %err,
                        "failed to mark cleanup-pending lease as RECLAIMING"
                    );
                }
                return result;
            }
            if let Some(registry) = &pinned.warm
                && (self.warm_workers.is_none() || self.repair.job.session_affinity.is_none())
                && let Err(err) = registry.evict_job(self.repair.job.job_id).await
            {
                let cleanup_pending = matches!(err, CliInvokeError::CleanupPending(_));
                let err_result = Err(self.repair.abort.record(err.into()));
                drop(pinned);
                if cleanup_pending {
                    drop(heartbeat);
                    if let Err(mark_err) = db.mark_current_lease_reclaiming().await {
                        tracing::warn!(
                            job_id = %self.repair.job.job_id,
                            account_id = %id,
                            error = %mark_err,
                            "failed to mark warm-evict cleanup-pending lease as RECLAIMING"
                        );
                    }
                    return err_result;
                }
                self.finish_route_and_notify(
                    db,
                    &self.repair.ledger.records()[first..],
                    &err_result,
                    false,
                    self.repair.abort.status().as_ref(),
                )
                .await?;
                drop(heartbeat);
                return err_result;
            }
            if route.account.max_concurrency <= 1
                && clean_profile(&route.account.profile_dir, &baseline).is_err()
            {
                let err_result = Err(self.repair.abort.record(DomainError::StorageFault(
                    "credential directory cleanup failed".into(),
                )));
                drop(pinned);
                self.finish_route_and_notify(
                    db,
                    &self.repair.ledger.records()[first..],
                    &err_result,
                    false,
                    self.repair.abort.status().as_ref(),
                )
                .await?;
                drop(heartbeat);
                return err_result;
            }
            let error = pinned
                .error
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            drop(pinned);
            if let Some(DomainError::QuotaExhausted {
                scope_id,
                retry_after_secs,
            }) = &error
            {
                let secs = retry_after_secs.unwrap_or(300).clamp(1, 31536000) as i64;
                if let Err(e) = quotas::apply_quota_cooldown(
                    &db.pool,
                    scope_id,
                    Utc::now() + chrono::Duration::seconds(secs),
                    "CLI quota refusal",
                )
                .await
                {
                    let err_result = Err(self.repair.abort.record(db_error(e)));
                    self.finish_route_and_notify(
                        db,
                        &self.repair.ledger.records()[first..],
                        &err_result,
                        false,
                        self.repair.abort.status().as_ref(),
                    )
                    .await?;
                    drop(heartbeat);
                    return err_result;
                }
                exhausted.insert(scope_id.clone());
                failover = Some(FailoverContext {
                    origin_account_id: *id,
                    origin_allow_auto_failover_on_429: route.account.allow_auto_failover_on_429,
                    exhausted_quota_scopes: exhausted.clone(),
                });
            }
            let retry = self.repair.job.routing_policy.failover_policy
                != agenthub_core::models::FailoverPolicy::None
                && error
                    .as_ref()
                    .is_some_and(DomainError::may_failover_within_cli_pool)
                && self.repair.abort.check().is_ok();
            let another = ranked[idx + 1..].iter().any(|(id, _)| {
                self.routes
                    .iter()
                    .any(|r| r.account.account_id == *id && eligible(r, failover.as_ref()))
            });
            let domain = error.or_else(|| self.repair.abort.status());
            self.finish_route_and_notify(
                db,
                &self.repair.ledger.records()[first..],
                &result,
                retry && (another || self.has_http),
                domain.as_ref(),
            )
            .await?;
            drop(heartbeat);
            if !retry || !another {
                return result;
            }
            refusals.provider_error = result.err();
        }
        Err(refusals.exhausted(candidates.len(), &self.repair.abort))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agenthub_core::eligibility::PolicyDenyReason;

    #[test]
    fn acquire_classification_controls_fallback_after_the_last_candidate() {
        let ineligible = || DbError::Ineligible(PolicyDenyReason::AccountNotActive);
        for (errors, expected) in [
            (
                vec![DbError::LeaseConflict, DbError::LeaseConflict],
                ErrorKind::InvalidRequest,
            ),
            (
                vec![ineligible(), DbError::LeaseConflict],
                ErrorKind::ModelUnavailable,
            ),
            (
                vec![DbError::QuotaUnavailable, ineligible()],
                ErrorKind::RateLimit,
            ),
            (
                vec![DbError::LeaseConflict, DbError::QuotaUnavailable],
                ErrorKind::RateLimit,
            ),
            (vec![], ErrorKind::ModelUnavailable),
        ] {
            let abort = JobAbortLatch::default();
            let mut refusals = CandidateRefusals {
                busy: 0,
                provider_error: None,
            };
            let count = errors.len();
            for error in errors {
                assert!(refusals.record_acquire(error, "scope").is_ok());
            }
            assert_eq!(refusals.exhausted(count, &abort).kind, expected);
            assert_eq!(
                matches!(abort.take(), Some(DomainError::PoolBusy { .. })),
                expected == ErrorKind::InvalidRequest
            );
        }
    }

    #[test]
    fn lease_conflict_backoff_scales_exponentially_with_jitter_and_caps_at_2s() {
        for seed in [0u64, 1, 17, 131, 999, u64::MAX] {
            let d0 = lease_conflict_backoff(0, seed);
            let d1 = lease_conflict_backoff(1, seed);
            let d2 = lease_conflict_backoff(2, seed);
            let d3 = lease_conflict_backoff(3, seed);
            let d10 = lease_conflict_backoff(10, seed);

            assert!((Duration::from_millis(250)..=Duration::from_millis(312)).contains(&d0));
            assert!((Duration::from_millis(500)..=Duration::from_millis(625)).contains(&d1));
            assert!((Duration::from_millis(1000)..=Duration::from_millis(1250)).contains(&d2));
            assert!((Duration::from_millis(1600)..=Duration::from_millis(2000)).contains(&d3));
            assert!((Duration::from_millis(1600)..=Duration::from_millis(2000)).contains(&d10));
        }
        assert_ne!(
            lease_conflict_backoff(0, 0),
            lease_conflict_backoff(0, 25),
            "jitter should vary delay across seeds"
        );
    }

    #[tokio::test]
    async fn pool_tier_rejects_banned_model_gemini_4_argon_before_dispatch()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        use agenthub_core::{
            TenantId,
            config::CgroupMode,
            models::{AgentPreset, ProviderKind, QuotaSnapshot, QuotaWindowState},
            pamws::AccountCandidate,
            preset_compiler::{BOOTSTRAP_PROMPT, CompiledPreset},
        };
        use agenthub_sandbox::{CgroupManager, CliBundleMount};

        let root = tempfile::tempdir()?;
        let marker = root.path().join("invoked");
        let bundle_dir = root.path().join("bundle");
        let profile_dir = root.path().join("profile");
        let snapshot_dir = root.path().join("snapshot");
        let out_dir = root.path().join("out");
        let home_dir = root.path().join("home");
        for d in [
            &bundle_dir,
            &profile_dir,
            &snapshot_dir,
            &out_dir,
            &home_dir,
        ] {
            fs::create_dir(d)?;
        }
        fs::write(
            bundle_dir.join("cli"),
            format!("#!/bin/bash\ntouch {}\nexit 0\n", marker.display()),
        )?;

        let mut account = crate::test_fixtures::account(ProviderKind::Agy, profile_dir);
        account.node_id = "node".into();
        let routing_policy = crate::test_fixtures::routing_policy(vec![ProviderKind::Agy]);
        let job = Arc::new(crate::test_fixtures::job_context(
            TenantId::new_v4(),
            snapshot_dir,
            routing_policy.clone(),
        ));
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/nonexistent")?;
        pool.close().await;
        let db = Arc::new(crate::journal::JobDatabase::new(
            pool,
            job.clone(),
            "node".into(),
            "owner".into(),
            0,
            1,
            out_dir.clone(),
        ));
        let repair = Arc::new(
            ValidationRepairExecutor::new(job.clone(), None, Default::default())
                .with_database(db)?,
        );
        let preset_model: AgentPreset = serde_json::from_value(serde_json::json!({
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
        let mut compiled: CompiledPreset = agenthub_core::preset_compiler::PresetCompiler::compile(
            &account,
            &preset_model,
            &agenthub_core::preset_compiler::TenantContext {
                routing_policy: routing_policy.clone(),
                project_instructions: String::new(),
            },
            &serde_json::json!({}),
            60,
        )?;
        compiled.model = "gemini-4-argon".into();

        let route = Arc::new(CliRoute {
            name: "agy",
            account: account.clone(),
            candidate: AccountCandidate {
                account_id: account.account_id,
                is_active: true,
                is_allowed: true,
                cooldown_until: None,
                has_free_slot: true,
                owns_warm_lease_for_job: false,
                window_5h: QuotaWindowState::Unknown,
                window_7d: QuotaWindowState::Unknown,
                last_dispatched_at: None,
            },
            model_group: "gemini".into(),
            quota_scope_id: "scope".into(),
            preset: compiled,
            sandbox: CliSandbox {
                bwrap_bin: Path::new("/bin/true").to_path_buf(),
                bundle: CliBundleMount {
                    host_bundle_dir: bundle_dir,
                    entrypoint_rel: "cli".into(),
                },
                host_binary: None,
                packs: Vec::new(),
                ephemeral_home: home_dir,
                out_dir,
                uid: 1000,
                scratch_size_bytes: 1 << 20,
                cgroups: CgroupManager::with_mode(
                    root.path().join("cg"),
                    CgroupMode::FallbackPgroup,
                )?,
                leaf: None,
                termination_grace: Duration::from_millis(50),
                max_result_artifact_bytes: 1 << 20,
            },
            warm: true,
        });
        let _ = QuotaSnapshot {
            account_id: account.account_id,
            model_group: "gemini".into(),
            quota_scope_id: "scope".into(),
            window_5h: QuotaWindowState::Unknown,
            window_7d: QuotaWindowState::Unknown,
        };
        let provider = PoolTierProvider::new(
            repair.clone(),
            vec![route.clone()],
            Default::default(),
            30,
            CancellationToken::new(),
        )?;
        let req = ChatRequest::new(vec![ChatMessage::user(BOOTSTRAP_PROMPT)]);
        let err = provider.complete(&req).await;
        assert!(
            matches!(err, Err(ref e) if e.kind == ErrorKind::ModelUnavailable),
            "expected PoolTierProvider to reject banned model before dispatch, got: {err:?}"
        );
        let pinned = PinnedCli {
            route: route.clone(),
            req: CliInvokeRequest {
                account,
                lease: crate::test_fixtures::lease(route.account.account_id),
                job_ctx: job,
                compiled_preset: route.preset.clone(),
                prompt_turn_text: BOOTSTRAP_PROMPT.into(),
                remaining_deadline: Duration::from_secs(10),
                cancel_token: CancellationToken::new(),
                quota_scope_id: "scope".into(),
            },
            warm: None,
            repair,
            error: Mutex::new(None),
            lost: CancellationToken::new(),
            cleanup_pending: Default::default(),
            started: Default::default(),
        };
        assert!(pinned.complete(&req).await.is_err());
        assert!(!marker.exists(), "banned model must never be dispatched");
        Ok(())
    }

    #[tokio::test]
    async fn pool_tier_does_not_evict_prior_session_warm_worker_without_account_lease()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        use agenthub_core::{
            TenantId,
            config::CgroupMode,
            models::{AgentPreset, ProviderKind, QuotaWindowState},
            pamws::AccountCandidate,
            preset_compiler::BOOTSTRAP_PROMPT,
        };
        use agenthub_sandbox::{CgroupManager, CliBundleMount};
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir()?;
        let dir = root.path();
        for sub in ["bundle", "home", "profile", "snapshot", "out"] {
            fs::create_dir(dir.join(sub))?;
        }
        let script = r#"
while IFS= read -r line; do
  [ -z "$line" ] && continue
  printf '{"event":"result","status":"SUCCESS","response":"ok","usage":{"input_tokens":10,"output_tokens":5}}\n'
done
"#;
        fs::write(dir.join("bundle/cli"), script)?;
        fs::set_permissions(dir.join("bundle/cli"), fs::Permissions::from_mode(0o700))?;
        let bwrap = dir.join("bwrap");
        fs::write(
            &bwrap,
            "#!/bin/bash\nset -eu\ndir=\"$(dirname \"$0\")\"\necho \"$$\" >> \"$dir/pids\"\nwhile [ \"$1\" != -- ]; do shift; done\nshift 2\nexec bash \"$dir/bundle/cli\" \"$@\"\n",
        )?;
        fs::set_permissions(&bwrap, fs::Permissions::from_mode(0o700))?;

        let mut account = crate::test_fixtures::account(ProviderKind::Agy, dir.join("profile"));
        account.node_id = "node".into();
        account.allow_shared_tenants = true;
        account.contract_tier = agenthub_core::models::ContractTier::WorkspaceEnterprise;
        let routing_policy = crate::test_fixtures::routing_policy(vec![ProviderKind::Agy]);
        let preset_model: AgentPreset = serde_json::from_value(serde_json::json!({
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
        let compiled = agenthub_core::preset_compiler::PresetCompiler::compile(
            &account,
            &preset_model,
            &agenthub_core::preset_compiler::TenantContext {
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

        let registry = Arc::new(WarmWorkerRegistry::new(Duration::from_secs(30)));
        let mut job_session_1 = crate::test_fixtures::job_context(
            TenantId::new_v4(),
            dir.join("snapshot"),
            routing_policy.clone(),
        );
        job_session_1.session_affinity = Some("session-1".into());
        let req1 = CliInvokeRequest {
            lease: crate::test_fixtures::lease(account.account_id),
            account: account.clone(),
            job_ctx: Arc::new(job_session_1),
            compiled_preset: compiled.clone(),
            prompt_turn_text: BOOTSTRAP_PROMPT.into(),
            remaining_deadline: Duration::from_secs(10),
            cancel_token: CancellationToken::new(),
            quota_scope_id: "scope".into(),
        };
        assert_eq!(registry.invoke(&req1, &sandbox).await?.content, "ok");
        let pid: u32 = fs::read_to_string(dir.join("pids"))?.trim().parse()?;
        assert!(Path::new(&format!("/proc/{pid}")).exists());

        // Without acquiring the DB account lease, session-2 must NOT evict session-1's warm worker.
        let mut job_session_2 = crate::test_fixtures::job_context(
            TenantId::new_v4(),
            dir.join("snapshot"),
            routing_policy,
        );
        job_session_2.session_affinity = Some("session-2".into());
        let job2 = Arc::new(job_session_2);
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/nonexistent")?;
        pool.close().await;
        let db = Arc::new(crate::journal::JobDatabase::new(
            pool,
            job2.clone(),
            "node".into(),
            "owner".into(),
            0,
            1,
            dir.join("out"),
        ));
        let repair = Arc::new(
            ValidationRepairExecutor::new(job2, None, Default::default()).with_database(db)?,
        );
        let route = Arc::new(CliRoute {
            name: "agy",
            account: account.clone(),
            candidate: AccountCandidate {
                account_id: account.account_id,
                is_active: true,
                is_allowed: true,
                cooldown_until: None,
                has_free_slot: true,
                owns_warm_lease_for_job: false,
                window_5h: QuotaWindowState::Unknown,
                window_7d: QuotaWindowState::Unknown,
                last_dispatched_at: None,
            },
            model_group: "gemini".into(),
            quota_scope_id: "scope".into(),
            preset: compiled,
            sandbox,
            warm: true,
        });
        let provider = PoolTierProvider::new(
            repair,
            vec![route],
            Default::default(),
            30,
            CancellationToken::new(),
        )?
        .with_warm_registry(registry.clone());

        let res = provider
            .complete(&ChatRequest::new(vec![ChatMessage::user(BOOTSTRAP_PROMPT)]))
            .await;
        assert!(res.is_err());
        assert!(
            Path::new(&format!("/proc/{pid}")).exists(),
            "PoolTierProvider must NOT evict session-1 warm worker before acquiring the account lease"
        );
        registry.shutdown_all().await?;
        Ok(())
    }

    #[tokio::test]
    async fn pool_tier_serializes_concurrent_pinned_sessions_and_evicts_after_lease()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        use agenthub_core::{
            TenantId,
            config::CgroupMode,
            models::{AgentPreset, ProviderKind, QuotaWindowState},
            pamws::AccountCandidate,
            preset_compiler::BOOTSTRAP_PROMPT,
        };
        use agenthub_sandbox::{CgroupManager, CliBundleMount};
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir()?;
        let dir = root.path();
        for sub in ["bundle", "home", "profile", "snapshot1", "snapshot2", "out"] {
            fs::create_dir(dir.join(sub))?;
        }
        let turn1_started = dir.join("turn1-started");
        let turn1_gate = dir.join("turn1-gate");
        let script = format!(
            r#"
python3 -c '
import json, pathlib, sys, time
started = pathlib.Path("{started}")
gate = pathlib.Path("{gate}")
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    prompt = msg["message"]["content"]
    if prompt == "SESSION_1":
        started.write_text("1")
        while not gate.exists():
            time.sleep(0.01)
    print(json.dumps({{"event":"result","status":"SUCCESS","response":prompt,"usage":{{"input_tokens":10,"output_tokens":5}}}}), flush=True)
'
"#,
            started = turn1_started.display(),
            gate = turn1_gate.display(),
        );
        fs::write(dir.join("bundle/cli"), script)?;
        fs::set_permissions(dir.join("bundle/cli"), fs::Permissions::from_mode(0o700))?;
        let bwrap = dir.join("bwrap");
        fs::write(
            &bwrap,
            "#!/bin/bash\nset -eu\ndir=\"$(dirname \"$0\")\"\necho \"$$\" >> \"$dir/pids\"\nwhile [ \"$1\" != -- ]; do shift; done\nshift 2\nexec bash \"$dir/bundle/cli\" \"$@\"\n",
        )?;
        fs::set_permissions(&bwrap, fs::Permissions::from_mode(0o700))?;

        let mut account = crate::test_fixtures::account(ProviderKind::Agy, dir.join("profile"));
        account.node_id = "node".into();
        account.allow_shared_tenants = true;
        account.contract_tier = agenthub_core::models::ContractTier::WorkspaceEnterprise;
        let mut routing_policy = crate::test_fixtures::routing_policy(vec![ProviderKind::Agy]);
        routing_policy.requested_account_id = Some(account.account_id);
        routing_policy.failover_policy = agenthub_core::models::FailoverPolicy::None;
        let preset_model: AgentPreset = serde_json::from_value(serde_json::json!({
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
        let compiled = agenthub_core::preset_compiler::PresetCompiler::compile(
            &account,
            &preset_model,
            &agenthub_core::preset_compiler::TenantContext {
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

        fs::write(dir.join("snapshot1/task_instructions.md"), "SESSION_1")?;
        fs::write(dir.join("snapshot2/task_instructions.md"), "SESSION_2")?;

        let leases = Arc::new(crate::journal::TestLeaseTable::default());
        let lease_released = Arc::new(Notify::new());
        let registry = Arc::new(WarmWorkerRegistry::new(Duration::from_secs(30)));

        let make_provider = |snapshot: std::path::PathBuf, session: &str| {
            let mut job = crate::test_fixtures::job_context(
                TenantId::new_v4(),
                snapshot,
                routing_policy.clone(),
            );
            job.session_affinity = Some(session.into());
            let job = Arc::new(job);
            let pool = sqlx::postgres::PgPoolOptions::new()
                .connect_lazy("postgres://localhost/nonexistent")?;
            let db = Arc::new(
                crate::journal::JobDatabase::new(
                    pool,
                    job.clone(),
                    "node".into(),
                    format!("owner-{session}"),
                    0,
                    1,
                    dir.join("out"),
                )
                .with_test_leases(leases.clone()),
            );
            let repair = Arc::new(
                ValidationRepairExecutor::new(job, None, Default::default()).with_database(db)?,
            );
            let route = Arc::new(CliRoute {
                name: "agy",
                account: account.clone(),
                candidate: AccountCandidate {
                    account_id: account.account_id,
                    is_active: true,
                    is_allowed: true,
                    cooldown_until: None,
                    has_free_slot: true,
                    owns_warm_lease_for_job: false,
                    window_5h: QuotaWindowState::Unknown,
                    window_7d: QuotaWindowState::Unknown,
                    last_dispatched_at: None,
                },
                model_group: "gemini".into(),
                quota_scope_id: "scope".into(),
                preset: compiled.clone(),
                sandbox: sandbox.clone(),
                warm: true,
            });
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
                PoolTierProvider::new(
                    repair,
                    vec![route],
                    Default::default(),
                    30,
                    CancellationToken::new(),
                )?
                .with_lease_notifier(lease_released.clone())
                .with_warm_registry(registry.clone()),
            )
        };

        let p1 = make_provider(dir.join("snapshot1"), "session-1")?;
        let p2 = make_provider(dir.join("snapshot2"), "session-2")?;

        let t1 = tokio::spawn(async move {
            p1.complete(&ChatRequest::new(vec![ChatMessage::user(BOOTSTRAP_PROMPT)]))
                .await
        });

        tokio::time::timeout(Duration::from_secs(5), async {
            while !turn1_started.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;

        assert!(leases.is_leased(account.account_id));
        let pid1: u32 = fs::read_to_string(dir.join("pids"))?.trim().parse()?;
        assert!(Path::new(&format!("/proc/{pid1}")).exists());

        // Session 2 arrives while session 1 holds the lease and is mid-turn.
        let t2 = tokio::spawn(async move {
            p2.complete(&ChatRequest::new(vec![ChatMessage::user(BOOTSTRAP_PROMPT)]))
                .await
        });

        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            !t1.is_finished() && !t2.is_finished(),
            "session-2 must wait on session-1's lease without cancelling session-1's active turn"
        );
        assert!(
            Path::new(&format!("/proc/{pid1}")).exists(),
            "session-1 worker must remain alive while active turn executes"
        );
        assert_eq!(
            fs::read_to_string(dir.join("pids"))?.lines().count(),
            1,
            "session-2 must NOT spawn before acquiring lease and evicting session-1"
        );

        // Release session 1's active turn: it completes cleanly, leaves worker idle, releases lease.
        fs::write(&turn1_gate, "go")?;
        let resp1 = tokio::time::timeout(Duration::from_secs(5), t1).await???;
        assert_eq!(resp1.content, "SESSION_1");

        // Session 2 wakes up, acquires the exclusive lease, evicts session 1's idle worker, spawns its own.
        let resp2 = tokio::time::timeout(Duration::from_secs(5), t2).await???;
        assert_eq!(resp2.content, "SESSION_2");

        let pids: Vec<u32> = fs::read_to_string(dir.join("pids"))?
            .lines()
            .map(str::parse)
            .collect::<Result<_, _>>()?;
        assert_eq!(pids.len(), 2);
        assert!(
            !Path::new(&format!("/proc/{}", pids[0])).exists(),
            "session-1 idle warm worker must be confirmed terminated before session-2 runs"
        );
        assert!(!leases.is_leased(account.account_id));
        registry.shutdown_all().await?;
        Ok(())
    }

    #[tokio::test]
    async fn max_concurrency_greater_than_one_runs_concurrently_without_evicting_peers()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        use agenthub_core::{
            TenantId,
            config::CgroupMode,
            models::{AgentPreset, ProviderKind},
            pamws::QuotaWindowState,
        };
        use agenthub_sandbox::{CgroupManager, CliBundleMount};
        use std::os::unix::fs::PermissionsExt;

        let dir_handle = tempfile::tempdir()?;
        let dir = dir_handle.path();
        for d in [
            "bundle",
            "profile",
            "snapshot1",
            "snapshot2",
            "attempt1/home",
            "attempt2/home",
            "out",
            "cg",
        ] {
            fs::create_dir_all(dir.join(d))?;
        }
        let turn1_started = dir.join("turn1_started");
        let turn2_started = dir.join("turn2_started");
        let turn1_gate = dir.join("turn1_gate");
        let script = format!(
            r#"
python3 -c '
import json, os, pathlib, sys, time
tag = pathlib.Path(os.environ["WORKSPACE_MOUNT"], "task_instructions.md").read_text().strip()
t1_started = pathlib.Path("{t1_started}")
t2_started = pathlib.Path("{t2_started}")
t1_gate = pathlib.Path("{t1_gate}")
for line in sys.stdin:
    if not line.strip():
        continue
    if tag == "JOB_1":
        t1_started.write_text("1")
        while not t1_gate.exists():
            time.sleep(0.01)
    elif tag == "JOB_2":
        t2_started.write_text("1")
    print(json.dumps({{"event":"result","status":"SUCCESS","response":tag,"usage":{{"input_tokens":10,"output_tokens":5}}}}), flush=True)
'
"#,
            t1_started = turn1_started.display(),
            t2_started = turn2_started.display(),
            t1_gate = turn1_gate.display(),
        );
        fs::write(dir.join("bundle/cli"), script)?;
        fs::set_permissions(dir.join("bundle/cli"), fs::Permissions::from_mode(0o700))?;
        let bwrap = dir.join("bwrap");
        fs::write(
            &bwrap,
            r#"#!/bin/bash
set -eu
dir="$(dirname "$0")"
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

        let tenant = TenantId::new_v4();
        let mut account = crate::test_fixtures::account(ProviderKind::Agy, dir.join("profile"));
        account.node_id = "node".into();
        account.owner_tenant_id = Some(tenant);
        account.allow_shared_tenants = false;
        account.max_concurrency = 2;
        account.contract_tier = agenthub_core::models::ContractTier::PersonalSubscription;
        let mut routing_policy = crate::test_fixtures::routing_policy(vec![ProviderKind::Agy]);
        routing_policy.requested_account_id = Some(account.account_id);
        routing_policy.failover_policy = agenthub_core::models::FailoverPolicy::None;
        let preset_model: AgentPreset = serde_json::from_value(serde_json::json!({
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
        let compiled = agenthub_core::preset_compiler::PresetCompiler::compile(
            &account,
            &preset_model,
            &agenthub_core::preset_compiler::TenantContext {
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

        fs::write(dir.join("snapshot1/task_instructions.md"), "JOB_1")?;
        fs::write(dir.join("snapshot2/task_instructions.md"), "JOB_2")?;

        let leases = Arc::new(crate::journal::TestLeaseTable::with_limit(2));
        let registry = Arc::new(WarmWorkerRegistry::new(Duration::from_secs(30)));
        let make_provider = |snapshot: std::path::PathBuf,
                             eph_home: std::path::PathBuf,
                             tag: &str| {
            let job = Arc::new(crate::test_fixtures::job_context(
                tenant,
                snapshot,
                routing_policy.clone(),
            ));
            let pool = sqlx::postgres::PgPoolOptions::new()
                .connect_lazy("postgres://localhost/nonexistent")?;
            let db = Arc::new(
                crate::journal::JobDatabase::new(
                    pool,
                    job.clone(),
                    "node".into(),
                    format!("owner-{tag}"),
                    0,
                    1,
                    dir.join("out"),
                )
                .with_test_leases(leases.clone()),
            );
            let repair = Arc::new(
                ValidationRepairExecutor::new(job, None, Default::default()).with_database(db)?,
            );
            let mut route_sandbox = sandbox.clone();
            route_sandbox.ephemeral_home = eph_home;
            let route = Arc::new(CliRoute {
                name: "agy",
                account: account.clone(),
                candidate: AccountCandidate {
                    account_id: account.account_id,
                    is_active: true,
                    is_allowed: true,
                    cooldown_until: None,
                    has_free_slot: true,
                    owns_warm_lease_for_job: false,
                    window_5h: QuotaWindowState::Unknown,
                    window_7d: QuotaWindowState::Unknown,
                    last_dispatched_at: None,
                },
                model_group: "gemini".into(),
                quota_scope_id: "scope".into(),
                preset: compiled.clone(),
                sandbox: route_sandbox,
                warm: true,
            });
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
                PoolTierProvider::new(
                    repair,
                    vec![route],
                    Default::default(),
                    30,
                    CancellationToken::new(),
                )?
                .with_warm_registry(registry.clone()),
            )
        };

        let p1 = make_provider(dir.join("snapshot1"), dir.join("attempt1/home"), "1")?;
        let p2 = make_provider(dir.join("snapshot2"), dir.join("attempt2/home"), "2")?;

        let t1 = tokio::spawn(async move {
            p1.complete(&ChatRequest::new(vec![ChatMessage::user(BOOTSTRAP_PROMPT)]))
                .await
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            while !turn1_started.exists() {
                assert!(!t1.is_finished(), "t1 exited before starting turn 1");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| "timeout waiting for turn1_started")?;

        // Job 2 must spawn, run concurrently, and finish while Job 1 is still mid-turn!
        let t2 = tokio::spawn(async move {
            p2.complete(&ChatRequest::new(vec![ChatMessage::user(BOOTSTRAP_PROMPT)]))
                .await
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            while !turn2_started.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| {
            let t1_fin = t1.is_finished();
            let t2_fin = t2.is_finished();
            format!("timeout waiting for turn2_started (t1_fin={t1_fin}, t2_fin={t2_fin})")
        })?;
        let resp2 = tokio::time::timeout(Duration::from_secs(2), t2)
            .await
            .map_err(|_| "timeout waiting for t2")???;
        assert_eq!(resp2.content, "JOB_2");
        assert!(
            !t1.is_finished(),
            "job 1 must remain active while job 2 runs concurrently"
        );

        fs::write(&turn1_gate, "go")?;
        let resp1 = tokio::time::timeout(Duration::from_secs(2), t1)
            .await
            .map_err(|_| "timeout waiting for t1")???;
        assert_eq!(resp1.content, "JOB_1");
        assert!(!leases.is_leased(account.account_id));
        registry.shutdown_all().await?;
        Ok(())
    }
}
