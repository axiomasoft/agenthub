//! Fenced storage for one job. The dispatcher supplies the generation it claimed.
use crate::repair::PhysicalCallRecord;
use agenthub_core::{
    AttemptId,
    eligibility::FailoverContext,
    errors::DomainError,
    models::{JobContext, ReasoningEffort},
    pamws::SchedulerConfig,
};
use agenthub_db::{
    DbError,
    jobs::{self, Attempt},
    lease::{
        self, AcquireLeaseParams, AcquiredLease, AttemptResult, FinalizeOutcome, FinalizeParams,
        LeaseFence, ProfileOwner,
    },
    quotas::Usage,
};
use embacle::types::ChatResponse;
use sqlx::PgPool;
use std::{path::PathBuf, sync::Arc};
use tokio::sync::Mutex;

pub(crate) fn db_error(e: DbError) -> DomainError {
    match e {
        DbError::Cancelled => DomainError::Cancelled,
        DbError::LeaseLost => DomainError::LeaseLost,
        DbError::DeadlineExceeded => DomainError::Timeout {
            stage: agenthub_core::errors::TimeoutStage::JobDeadline,
        },
        DbError::ApiAccountUnavailable | DbError::ApiCatalogChanged => {
            DomainError::NoEligibleRoute(e.to_string())
        }
        DbError::ApiBudgetExceeded | DbError::ApiAccountBudgetExceeded => {
            DomainError::QuotaBudgetExceeded(e.to_string())
        }
        DbError::LeaseConflict => DomainError::PoolBusy {
            retry_after_secs: 1,
        },
        e => DomainError::StorageFault(e.to_string()),
    }
}
struct Current {
    turn: u8,
    metered_api: bool,
    id: AttemptId,
    fence: Option<LeaseFence>,
    group: String,
    reported_model: Option<String>,
    tool_calls_count: Option<i64>,
    read_attachment_ids: Option<Vec<uuid::Uuid>>,
}
struct State {
    between_routes: bool,
    generation: i64,
    number: i32,
    current: Option<Current>,
}
#[cfg(test)]
pub(crate) struct TestLeaseTable {
    limit: usize,
    active: std::sync::Mutex<
        std::collections::HashMap<agenthub_core::LeaseId, agenthub_core::AccountId>,
    >,
}

#[cfg(test)]
impl Default for TestLeaseTable {
    fn default() -> Self {
        Self::with_limit(1)
    }
}

#[cfg(test)]
impl TestLeaseTable {
    pub(crate) fn with_limit(limit: usize) -> Self {
        Self {
            limit: limit.max(1),
            active: Default::default(),
        }
    }

    pub(crate) fn acquire(
        &self,
        profile: &ProfileOwner,
        attempt_id: AttemptId,
        next_job_generation: i64,
    ) -> Result<AcquiredLease, DbError> {
        let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
        let active_for_account = active
            .values()
            .filter(|&&id| id == profile.account_id)
            .count();
        if active_for_account >= self.limit {
            return Err(DbError::LeaseConflict);
        }
        let lease_id = agenthub_core::LeaseId::new_v4();
        active.insert(lease_id, profile.account_id);
        Ok(AcquiredLease {
            lease_id,
            account_id: profile.account_id,
            slot: 0,
            owner_instance: profile.owner_instance.clone(),
            generation: 1,
            expires_at: chrono::Utc::now()
                + chrono::TimeDelta::seconds(i64::from(profile.ttl_secs)),
            attempt_id,
            job_generation: next_job_generation,
        })
    }

    pub(crate) fn release(&self, lease_id: agenthub_core::LeaseId) {
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&lease_id);
    }

    pub(crate) fn is_leased(&self, account_id: agenthub_core::AccountId) -> bool {
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .any(|&id| id == account_id)
    }
}

pub struct JobDatabase {
    pub pool: PgPool,
    pub(crate) job: Arc<JobContext>,
    pub node: String,
    pub owner: String,
    results_dir: PathBuf,
    state: Mutex<State>,
    #[cfg(test)]
    test_leases: Option<Arc<TestLeaseTable>>,
}
impl JobDatabase {
    pub fn new(
        pool: PgPool,
        job: Arc<JobContext>,
        node: String,
        owner: String,
        generation: i64,
        next_attempt: i32,
        results_dir: PathBuf,
    ) -> Self {
        Self {
            pool,
            job,
            node,
            owner,
            results_dir,
            state: Mutex::new(State {
                between_routes: false,
                generation,
                number: next_attempt,
                current: None,
            }),
            #[cfg(test)]
            test_leases: None,
        }
    }
    #[cfg(test)]
    pub(crate) fn with_test_leases(mut self, leases: Arc<TestLeaseTable>) -> Self {
        self.test_leases = Some(leases);
        self
    }
    #[cfg(test)]
    pub(crate) fn is_test_simulated(&self) -> bool {
        self.test_leases.is_some()
    }
    pub(crate) async fn acquire(
        &self,
        profile: &ProfileOwner,
        preset: &agenthub_core::preset_compiler::CompiledPreset,
        route: &str,
        group: &str,
        scheduler: &SchedulerConfig,
        failover: Option<&FailoverContext>,
    ) -> Result<AcquiredLease, DbError> {
        let mut s = self.state.lock().await;
        let attempt = Attempt {
            id: AttemptId::new_v4(),
            number: s.number,
            route_name: route.into(),
            resolved_model: preset.model.clone(),
            resolved_effort: preset.reasoning_effort,
        };
        #[cfg(test)]
        if let Some(leases) = &self.test_leases {
            let lease = leases.acquire(profile, attempt.id, s.generation + 1)?;
            s.generation = lease.job_generation;
            s.number += 1;
            s.between_routes = false;
            s.current = Some(Current {
                turn: 0,
                metered_api: false,
                id: attempt.id,
                fence: Some(lease.fence()),
                group: group.into(),
                reported_model: None,
                tool_calls_count: None,
                read_attachment_ids: None,
            });
            return Ok(lease);
        }
        let lease = lease::acquire_job_and_account_lease(
            &self.pool,
            &AcquireLeaseParams {
                job: &self.job,
                profile,
                expected_job_generation: s.generation,
                attempt: &attempt,
                model_group: group,
                scheduler,
                failover,
            },
        )
        .await?;
        s.generation = lease.job_generation;
        s.number += 1;
        s.between_routes = false;
        s.current = Some(Current {
            turn: 0,
            metered_api: false,
            id: attempt.id,
            fence: Some(lease.fence()),
            group: group.into(),
            reported_model: None,
            tool_calls_count: None,
            read_attachment_ids: None,
        });
        Ok(lease)
    }
    pub(crate) async fn begin_http(&self, route: &str, model: &str) -> Result<(), DomainError> {
        let mut s = self.state.lock().await;
        let attempt = Attempt {
            id: AttemptId::new_v4(),
            number: s.number,
            route_name: route.into(),
            resolved_model: model.into(),
            resolved_effort: None,
        };
        s.generation = jobs::claim_job_for_http_fallback(
            &self.pool,
            self.job.job_id,
            &self.node,
            &self.owner,
            s.generation,
            &attempt,
        )
        .await
        .map_err(db_error)?;
        s.number += 1;
        s.between_routes = false;
        s.current = Some(Current {
            turn: 0,
            metered_api: false,
            id: attempt.id,
            fence: None,
            group: model.into(),
            reported_model: None,
            tool_calls_count: None,
            read_attachment_ids: None,
        });
        Ok(())
    }
    pub(crate) async fn dispatch_api(
        &self,
        target: &agenthub_core::models::CatalogTarget,
        effort: Option<ReasoningEffort>,
        revision: i64,
        turn: u8,
        upper_bound: rust_decimal::Decimal,
    ) -> Result<(), DbError> {
        use agenthub_db::api_accounts::{ApiDispatch, dispatch};
        let mut state = self.state.lock().await;
        let attempt = Attempt {
            id: AttemptId::new_v4(),
            number: state.number,
            route_name: format!("api:{}", target.account_id),
            resolved_model: target.model_id.clone(),
            resolved_effort: effort,
        };
        state.generation = dispatch(
            &self.pool,
            &ApiDispatch {
                job: &self.job,
                node: &self.node,
                owner: &self.owner,
                generation: state.generation,
                attempt: &attempt,
                account: target.account_id,
                revision,
                call_index: turn,
                upper_bound,
            },
        )
        .await?;
        state.number += 1;
        state.between_routes = false;
        state.current = Some(Current {
            turn,
            metered_api: true,
            id: attempt.id,
            fence: None,
            group: target.quota_group.clone(),
            reported_model: None,
            tool_calls_count: None,
            read_attachment_ids: None,
        });
        Ok(())
    }

    pub(crate) async fn report_cli(&self, output: &crate::types::CliInvokeOutput) {
        if let Some(current) = self.state.lock().await.current.as_mut() {
            current.reported_model.clone_from(&output.reported_model);
            current.tool_calls_count = output.tool_calls_count;
            current
                .read_attachment_ids
                .clone_from(&output.read_attachment_ids);
        }
    }

    pub(crate) async fn report_model(&self, model: Option<String>) {
        if let Some(current) = self.state.lock().await.current.as_mut() {
            current.reported_model = model;
        }
    }

    pub(crate) async fn dispatch(&self) -> Result<(), DomainError> {
        let s = self.state.lock().await;
        let c = s.current.as_ref().ok_or(DomainError::LeaseLost)?;
        #[cfg(test)]
        if self.test_leases.is_some() {
            return Ok(());
        }
        match &c.fence {
            Some(f) => lease::mark_attempt_dispatched(&self.pool, f, c.id).await,
            None => {
                jobs::mark_http_attempt_dispatched(
                    &self.pool,
                    self.job.job_id,
                    &self.owner,
                    s.generation,
                    c.id,
                )
                .await
            }
        }
        .map_err(db_error)
    }
    pub(crate) async fn finish(
        &self,
        rec: &PhysicalCallRecord,
        result: AttemptResult,
        next: Next,
        response: Option<&ChatResponse>,
    ) -> Result<(), DomainError> {
        let mut s = self.state.lock().await;
        #[cfg(test)]
        if let Some(leases) = &self.test_leases {
            if let Some(current) = s.current.as_mut() {
                if matches!(next, Next::Repair) {
                    current.id = AttemptId::new_v4();
                    current.reported_model = None;
                    current.tool_calls_count = None;
                    current.read_attachment_ids = None;
                    current.turn += 1;
                    s.number += 1;
                } else {
                    if let Some(fence) = &current.fence {
                        leases.release(fence.lease_id);
                    }
                    s.current = None;
                    s.between_routes = matches!(next, Next::Route | Next::ApiRepair);
                }
            }
            return Ok(());
        }
        let c = s.current.as_ref().ok_or(DomainError::LeaseLost)?;
        let t = rec.usage.clone().unwrap_or_default();
        let usage = Usage {
            tool_calls_count: c.tool_calls_count,
            read_attachment_ids: c.read_attachment_ids.clone(),
            input_tokens: t.prompt_tokens.into(),
            output_tokens: i64::from(t.completion_tokens)
                + if c.metered_api {
                    i64::from(t.reasoning_tokens.unwrap_or(0))
                } else {
                    0
                },
            cached_read_tokens: t.cached_read_tokens.unwrap_or(0).into(),
            reasoning_tokens: t.reasoning_tokens.unwrap_or(0).into(),
            cost_usd: rec.cost_usd,
            ..Usage::default()
        };
        let path = if let Some(response) = response {
            let dir = self.results_dir.join(self.job.job_id.to_string());
            async {
                use tokio::fs::{DirBuilder, File};
                DirBuilder::new()
                    .mode(0o700)
                    .recursive(true)
                    .create(&dir)
                    .await?;
                File::open(&self.results_dir).await?.sync_all().await?;
                Ok::<_, std::io::Error>(())
            }
            .await
            .map_err(|e| DomainError::StorageFault(e.to_string()))?;
            let path = dir.join(format!("{}.json", c.id));
            let temp = dir.join(format!("{}.tmp", c.id));
            async {
                use tokio::{
                    fs::{File, OpenOptions},
                    io::AsyncWriteExt,
                };
                let mut artifact = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(&temp)
                    .await?;
                artifact.write_all(response.content.as_bytes()).await?;
                artifact.sync_all().await?;
                tokio::fs::rename(&temp, &path).await?;
                File::open(&dir).await?.sync_all().await
            }
            .await
            .map_err(|e| DomainError::StorageFault(e.to_string()))?;
            Some(path)
        } else {
            None
        };
        use sha2::{Digest, Sha256};
        let digest =
            response.map(|response| format!("{:x}", Sha256::digest(response.content.as_bytes())));
        let params = FinalizeParams {
            result_sha256: digest.as_deref(),
            reported_model: c.reported_model.as_deref(),
            job_id: self.job.job_id,
            attempt_id: c.id,
            owner_instance: &self.owner,
            job_generation: s.generation,
            result,
            model_group: &c.group,
            usage: &usage,
            cost_confirmed: rec.cost_confirmed,
            duration_ms: Some(rec.duration_ms.try_into().unwrap_or(i32::MAX)),
            result_artifact_path: path.as_deref().and_then(|p| p.to_str()),
            error_code: match result {
                AttemptResult::Completed => None,
                AttemptResult::Rejected => Some("provider_rejected"),
                AttemptResult::RateLimited => Some("quota_exhausted"),
                AttemptResult::AuthExpired => Some("auth_required"),
                AttemptResult::ValidationFailed => Some("validation_failed"),
                AttemptResult::Timeout => Some("timeout"),
                AttemptResult::Cancelled => Some("cancelled"),
                AttemptResult::UnknownOutcome => Some("unknown_outcome"),
                _ => Some("provider_error"),
            },
            error_message: None,
            retry_after_secs: rec.retry_after_secs,
        };
        let next_id = AttemptId::new_v4();
        let outcome = match next {
            Next::Repair => {
                lease::advance_repair(&self.pool, c.fence.as_ref(), &params, next_id).await
            }
            Next::ApiRepair => lease::finish_api_call_for_repair(&self.pool, &params).await,
            Next::Route => {
                lease::finish_provider_refusal(&self.pool, c.fence.as_ref(), &params).await
            }
            Next::Terminal => match &c.fence {
                Some(f) => lease::finalize_attempt_and_publish(&self.pool, f, &params).await,
                None => lease::finalize_http_attempt_and_publish(&self.pool, &params).await,
            },
        }
        .map_err(db_error)?;
        match outcome {
            FinalizeOutcome::LeaseLost => Err(DomainError::LeaseLost),
            FinalizeOutcome::Published {
                job_transitioned_to_terminal: false,
            } if matches!(next, Next::Repair) => {
                let current = s.current.as_mut().ok_or(DomainError::LeaseLost)?;
                current.id = next_id;
                current.reported_model = None;
                current.tool_calls_count = None;
                current.read_attachment_ids = None;
                current.turn += 1;
                s.number += 1;
                Ok(())
            }
            FinalizeOutcome::Published {
                job_transitioned_to_terminal: true,
            } if !matches!(next, Next::Terminal) => Err(DomainError::Cancelled),
            _ => {
                s.current = None;
                s.between_routes = matches!(next, Next::Route | Next::ApiRepair);
                if result == AttemptResult::Completed {
                    let job = jobs::get(&self.pool, self.job.tenant_id, self.job.job_id)
                        .await
                        .map_err(db_error)?
                        .ok_or(DomainError::LeaseLost)?;
                    if job.status == "CANCELLED" {
                        return Err(DomainError::Cancelled);
                    }
                    if job.status != "COMPLETED" {
                        return Err(DomainError::LeaseLost);
                    }
                }
                Ok(())
            }
        }
    }
}
#[derive(Clone, Copy)]
pub(crate) enum Next {
    Repair,
    ApiRepair,
    Route,
    Terminal,
}

impl JobDatabase {
    pub(crate) async fn mark_current_lease_reclaiming(&self) -> Result<bool, DomainError> {
        let mut state = self.state.lock().await;
        let Some(fence) = state.current.as_ref().and_then(|c| c.fence.clone()) else {
            return Ok(false);
        };
        #[cfg(test)]
        if let Some(leases) = &self.test_leases {
            leases.release(fence.lease_id);
            state.current = None;
            return Ok(true);
        }
        let marked = lease::mark_lease_reclaiming(&self.pool, &fence)
            .await
            .map_err(db_error)?;
        if marked {
            state.current = None;
        }
        Ok(marked)
    }

    pub(crate) async fn finish_between_routes(
        &self,
        error: &DomainError,
    ) -> Result<(), DomainError> {
        let mut state = self.state.lock().await;
        #[cfg(test)]
        if self.test_leases.is_some() {
            state.between_routes = false;
            return Ok(());
        }
        if state.between_routes {
            let retry_after_secs = match error {
                DomainError::QuotaExhausted {
                    retry_after_secs, ..
                } => *retry_after_secs,
                DomainError::PoolBusy { retry_after_secs } => Some(*retry_after_secs),
                _ => None,
            };
            lease::finish_between_routes(
                &self.pool,
                self.job.job_id,
                &self.owner,
                state.generation,
                error.error_code(),
                retry_after_secs,
            )
            .await
            .map_err(db_error)?;
            state.between_routes = false;
        }
        Ok(())
    }
    pub(crate) async fn finish_route(
        &self,
        ledger: &[PhysicalCallRecord],
        outcome: &Result<ChatResponse, embacle::types::RunnerError>,
        retry: bool,
        domain: Option<&DomainError>,
    ) -> Result<(), DomainError> {
        use embacle::types::ErrorKind;
        let Some(turn) = self.state.lock().await.current.as_ref().map(|c| c.turn) else {
            return Ok(());
        };
        let empty = PhysicalCallRecord {
            call_index: 0,
            route_name: "",
            model: String::new(),
            usage: None,
            metrics: None,
            cost_usd: Default::default(),
            cost_confirmed: false,
            succeeded: false,
            duration_ms: 0,
            retry_after_secs: None,
        };
        let status = match (outcome, domain) {
            (_, Some(DomainError::UnknownOutcome(_))) => AttemptResult::UnknownOutcome,
            (_, Some(DomainError::QuotaExhausted { .. })) => AttemptResult::RateLimited,
            (_, Some(DomainError::Cancelled)) => AttemptResult::Cancelled,
            (_, Some(DomainError::Timeout { .. })) => AttemptResult::Timeout,
            (_, Some(DomainError::ValidationFailed { .. })) => AttemptResult::ValidationFailed,
            (Ok(_), _) => AttemptResult::Completed,
            (Err(e), _) => match e.kind {
                ErrorKind::AuthFailure => AttemptResult::AuthExpired,
                ErrorKind::RateLimit => AttemptResult::RateLimited,
                _ => AttemptResult::Failed,
            },
        };
        let mut record = ledger
            .last()
            .filter(|r| r.call_index == turn)
            .cloned()
            .unwrap_or(empty);
        if record.retry_after_secs.is_none()
            && let Some(DomainError::QuotaExhausted {
                retry_after_secs: Some(secs),
                ..
            }) = domain
        {
            record.retry_after_secs = Some(*secs);
        }
        self.finish(
            &record,
            status,
            if retry { Next::Route } else { Next::Terminal },
            outcome.as_ref().ok(),
        )
        .await
    }
}
