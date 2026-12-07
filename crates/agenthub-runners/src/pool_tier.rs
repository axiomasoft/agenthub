use crate::{
    CliSandbox,
    journal::db_error,
    process::invoke_cold_with_fence,
    repair::{JobAbortLatch, SmetaRepairExecutor},
    types::*,
    warm_registry::{LeaseHeartbeatHandle, WarmWorkerRegistry},
};
use agenthub_core::{
    eligibility::{EligibilityMatrix, FailoverContext},
    errors::DomainError,
    models::AccountPolicy,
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
    pub(crate) repair: Arc<SmetaRepairExecutor>,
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
        repair: Arc<SmetaRepairExecutor>,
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
    repair: Arc<SmetaRepairExecutor>,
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
        let mut req = self.req.clone();
        if self.started.swap(true, std::sync::atomic::Ordering::AcqRel)
            && let Some((last, history)) = chat.messages.split_last()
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
            db.report_model(output.reported_model.clone()).await;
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
        if self.repair.validator.is_some()
            || self.repair.job.enable_smeta_validator
            || self.repair.job.schema_path.is_some()
        {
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
            let heartbeat = Arc::new(LeaseHeartbeatHandle::start(
                db.pool.clone(),
                lease.fence(),
                self.lease_ttl_secs,
            ));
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
                db.finish_route(&[], &result, false, self.repair.abort.status().as_ref())
                    .await
                    .map_err(|e| self.repair.abort.record(e))?;
                self.notify_lease_released();
                return result;
            }
            let baseline = profile_entries(&route.account.profile_dir).and_then(|baseline| {
                clean_profile(&route.account.profile_dir, &baseline)?;
                Ok(baseline)
            });
            let first = self.repair.ledger.records().len();
            let baseline = match baseline {
                Ok(baseline) => baseline,
                Err(_) => {
                    let error = self.repair.abort.record(DomainError::StorageFault(
                        "credential directory is unavailable".into(),
                    ));
                    let result = Err(error);
                    db.finish_route(&[], &result, false, self.repair.abort.status().as_ref())
                        .await
                        .map_err(|e| self.repair.abort.record(e))?;
                    self.notify_lease_released();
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
                return result;
            }
            if let Some(registry) = &pinned.warm
                && self.repair.job.session_affinity.is_none()
            {
                registry
                    .evict_job(self.repair.job.job_id)
                    .await
                    .map_err(|e| self.repair.abort.record(e.into()))?;
            }
            if clean_profile(&route.account.profile_dir, &baseline).is_err() {
                return Err(self.repair.abort.record(DomainError::StorageFault(
                    "credential directory cleanup failed".into(),
                )));
            }
            let error = pinned
                .error
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(DomainError::QuotaExhausted {
                scope_id,
                retry_after_secs,
            }) = &error
            {
                let secs = retry_after_secs.unwrap_or(300).clamp(1, 31536000) as i64;
                quotas::apply_quota_cooldown(
                    &db.pool,
                    scope_id,
                    Utc::now() + chrono::Duration::seconds(secs),
                    "CLI quota refusal",
                )
                .await
                .map_err(|e| self.repair.abort.record(db_error(e)))?;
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
            db.finish_route(
                &self.repair.ledger.records()[first..],
                &result,
                retry && (another || self.has_http),
                domain.as_ref(),
            )
            .await
            .map_err(|e| self.repair.abort.record(e))?;
            self.notify_lease_released();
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
}
