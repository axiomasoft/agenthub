use crate::{
    DbError, Tx, accounts, begin,
    jobs::{self, Attempt},
    outbox,
    quotas::{self, Usage},
};
use agenthub_core::{
    AccountId, AttemptId, AuthSessionId, JobId, LeaseId,
    eligibility::{EligibilityMatrix, FailoverContext, PolicyDenyReason},
    models::{AccountStatus, JobContext, ProviderKind},
};
use chrono::{DateTime, Utc};
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

#[derive(Clone, Debug)]
pub struct ProfileOwner {
    pub account_id: AccountId,
    pub node_id: String,
    pub owner_instance: String,
    pub cgroup_path: Option<String>,
    pub ttl_secs: i32,
}
#[derive(Clone, Debug)]
pub struct LeaseFence {
    pub lease_id: LeaseId,
    pub owner_instance: String,
    pub generation: i64,
}
#[derive(Clone, Debug)]
pub struct ProfileLease {
    pub fence: LeaseFence,
    pub account_id: AccountId,
    pub slot: i32,
    pub expires_at: DateTime<Utc>,
}
#[derive(Clone, Debug)]
pub struct AcquiredLease {
    pub lease_id: LeaseId,
    pub account_id: AccountId,
    pub slot: i32,
    pub owner_instance: String,
    pub generation: i64,
    pub expires_at: DateTime<Utc>,
    pub attempt_id: AttemptId,
    pub job_generation: i64,
}

impl AcquiredLease {
    pub fn fence(&self) -> LeaseFence {
        LeaseFence {
            lease_id: self.lease_id,
            owner_instance: self.owner_instance.clone(),
            generation: self.generation,
        }
    }
}

pub struct AcquireLeaseParams<'a> {
    pub profile: &'a ProfileOwner,
    pub job: &'a JobContext,
    pub expected_job_generation: i64,
    pub attempt: &'a Attempt,
    pub model_group: &'a str,
    pub scheduler: &'a agenthub_core::pamws::SchedulerConfig,
    pub failover: Option<&'a FailoverContext>,
}

async fn ensure_slot_free(
    tx: &mut Tx<'_>,
    account: AccountId,
    max_concurrency: u32,
    exclusive: bool,
) -> Result<(), DbError> {
    // An uncommitted release still occupies the profile. Check before taking
    // quota locks, which its finalizer may be waiting to acquire.
    let occupied: bool = if exclusive {
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM account_leases WHERE account_id=$1
            AND state IN ('ACTIVE','RECLAIMING'))",
        )
        .bind(account.0)
        .fetch_one(&mut **tx)
        .await?
    } else {
        sqlx::query_scalar(
            "SELECT
                EXISTS(SELECT FROM account_leases WHERE account_id=$1 AND lease_purpose != 'work' AND state IN ('ACTIVE','RECLAIMING'))
                OR (SELECT count(*) FROM account_leases WHERE account_id=$1 AND lease_purpose = 'work' AND state IN ('ACTIVE','RECLAIMING')) >= $2",
        )
        .bind(account.0)
        .bind(max_concurrency.max(1) as i64)
        .fetch_one(&mut **tx)
        .await?
    };
    if occupied {
        return Err(DbError::LeaseConflict);
    }
    Ok(())
}

async fn insert_lease(
    tx: &mut Tx<'_>,
    p: &ProfileOwner,
    purpose: &str,
    job: Option<JobId>,
    session: Option<AuthSessionId>,
) -> Result<ProfileLease, DbError> {
    if p.ttl_secs <= 0 {
        return Err(DbError::Invalid("ttl_secs"));
    }
    let (generation, max_concurrency): (i64, i32) = sqlx::query_as(
        "UPDATE cli_accounts SET lease_generation=lease_generation+1,
        last_dispatched_at=CASE WHEN $2='work' THEN clock_timestamp() ELSE last_dispatched_at END,
        updated_at=clock_timestamp() WHERE id=$1 RETURNING lease_generation, max_concurrency",
    )
    .bind(p.account_id.0)
    .bind(purpose)
    .fetch_one(&mut **tx)
    .await?;
    let slot: i32 = if purpose == "work" {
        let exclusive_active: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM account_leases WHERE account_id=$1
            AND lease_purpose != 'work' AND state IN ('ACTIVE','RECLAIMING'))",
        )
        .bind(p.account_id.0)
        .fetch_one(&mut **tx)
        .await?;
        if exclusive_active {
            return Err(DbError::LeaseConflict);
        }
        sqlx::query_scalar(
            "SELECT s FROM generate_series(0, $2 - 1) AS s
            WHERE NOT EXISTS (
                SELECT 1 FROM account_leases
                WHERE account_id = $1 AND slot = s AND state IN ('ACTIVE','RECLAIMING')
            )
            ORDER BY s LIMIT 1",
        )
        .bind(p.account_id.0)
        .bind(max_concurrency.max(1))
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(DbError::LeaseConflict)?
    } else {
        let any_active: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM account_leases WHERE account_id=$1
            AND state IN ('ACTIVE','RECLAIMING'))",
        )
        .bind(p.account_id.0)
        .fetch_one(&mut **tx)
        .await?;
        if any_active {
            return Err(DbError::LeaseConflict);
        }
        0
    };
    let lease_id = LeaseId::new_v4();
    let sql = "INSERT INTO account_leases(id,account_id,slot,lease_purpose,job_id,
        auth_session_id,owner_instance,node_id,cgroup_path,generation,state,expires_at)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'ACTIVE',clock_timestamp()+make_interval(secs=>$11::int))
        ON CONFLICT(account_id,slot) WHERE state IN ('ACTIVE','RECLAIMING') DO NOTHING RETURNING expires_at";
    let expires_at = sqlx::query_scalar(sql)
        .bind(lease_id.0)
        .bind(p.account_id.0)
        .bind(slot)
        .bind(purpose)
        .bind(job.map(|id| id.0))
        .bind(session.map(|id| id.0))
        .bind(&p.owner_instance)
        .bind(&p.node_id)
        .bind(&p.cgroup_path)
        .bind(generation)
        .bind(p.ttl_secs)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(DbError::LeaseConflict)?;
    Ok(ProfileLease {
        fence: LeaseFence {
            lease_id,
            owner_instance: p.owner_instance.clone(),
            generation,
        },
        account_id: p.account_id,
        slot,
        expires_at,
    })
}

pub async fn acquire_job_and_account_lease(
    pool: &PgPool,
    p: &AcquireLeaseParams<'_>,
) -> Result<AcquiredLease, DbError> {
    let mut tx = begin(pool).await?;
    let result = acquire_job_and_account_lease_in(&mut tx, p).await;
    crate::settle(tx, result).await
}

async fn acquire_job_and_account_lease_in(
    tx: &mut Tx<'_>,
    p: &AcquireLeaseParams<'_>,
) -> Result<AcquiredLease, DbError> {
    let profile = p.profile;
    let id = p.job.job_id;
    let job = jobs::lock(tx, id, true).await?;
    if job
        .requested_account_id
        .is_some_and(|pin| pin != profile.account_id.0)
    {
        return Err(DbError::Ineligible(PolicyDenyReason::AccountNotRequested));
    }
    let after_auth: bool = if job.status == "RUNNING" {
        sqlx::query_scalar("SELECT COALESCE((SELECT status='AUTH_EXPIRED' FROM execution_attempts WHERE job_id=$1 ORDER BY attempt_number DESC LIMIT 1),false)")
            .bind(id.0).fetch_one(&mut **tx).await?
    } else {
        false
    };
    job.check_claim(
        &profile.node_id,
        &profile.owner_instance,
        p.expected_job_generation,
        p.failover.is_some() || after_auth,
    )?;
    if job.tenant_id != p.job.tenant_id.0 {
        return Err(DbError::LeaseLost);
    }
    if let Some(ctx) = p.failover
        && (job.status != "RUNNING"
            || (!after_auth && job.pinned_account_id != Some(ctx.origin_account_id.0)))
    {
        return Err(DbError::LeaseLost);
    }
    if let Some(ctx) = p.failover {
        let origin = accounts::lock(tx, ctx.origin_account_id).await?;
        if !origin.allow_auto_failover_on_429 {
            return Err(DbError::Ineligible(
                PolicyDenyReason::FailoverOn429Disallowed,
            ));
        }
    }
    jobs::ensure_no_inflight(tx, id).await?;
    let account = accounts::lock(tx, profile.account_id).await?;
    ensure_slot_free(tx, account.account_id, account.max_concurrency, false).await?;
    if account.provider == ProviderKind::OpenAiCompatible {
        return Err(DbError::Invalid("CLI account required"));
    }
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&mut **tx)
        .await?;
    if account.cooldown_until.is_some_and(|until| until > now) {
        return Err(DbError::QuotaUnavailable);
    }
    let windows = quotas::lock_windows(
        tx,
        account.account_id.0,
        p.model_group,
        &account.quota_scope_id,
    )
    .await?;
    for window in windows {
        EligibilityMatrix::evaluate_candidate(
            &account,
            &window.quota_scope_id,
            p.job,
            &p.attempt.resolved_model,
            &profile.node_id,
            p.failover,
        )
        .map_err(DbError::Ineligible)?;
        let ceiling = if window.window_seconds == quotas::FIVE_HOURS {
            p.scheduler.max_5h_utilization
        } else {
            p.scheduler.max_7d_utilization
        };
        if window.unavailable
            || (window.metered
                && (!ceiling.is_finite()
                    || !window.utilization.is_finite()
                    || window.utilization >= ceiling))
        {
            return Err(DbError::QuotaUnavailable);
        }
    }
    let job_generation = sqlx::query_scalar(
        "UPDATE execution_jobs j SET status='RUNNING',owner_instance=$2,
        job_generation=job_generation+1,pinned_account_id=$3 WHERE id=$1 AND job_generation=$4
        AND (j.requested_account_id IS NULL OR j.requested_account_id=$3)
        AND (j.requested_model IS NULL OR (j.requested_model=$5 AND (j.requested_effort IS NULL OR j.requested_effort=$6::jsonb#>>'{}') AND catalog_permits_attempt($3,j.tenant_id,j.node_id,$5,$6::jsonb#>>'{}')))
        AND (j.failover_policy <> 'none' OR NOT EXISTS (SELECT FROM execution_attempts a
             WHERE a.job_id=j.id AND a.account_id IS DISTINCT FROM $3))
        AND clock_timestamp()<deadline_at RETURNING job_generation",
    )
    .bind(id.0)
    .bind(&profile.owner_instance)
    .bind(profile.account_id.0)
    .bind(p.expected_job_generation)
    .bind(&p.attempt.resolved_model)
    .bind(sqlx::types::Json(p.attempt.resolved_effort))
    .fetch_optional(&mut **tx)
    .await?;
    let Some(job_generation) = job_generation else {
        let expired: bool = sqlx::query_scalar(
            "SELECT clock_timestamp() >= deadline_at FROM execution_jobs WHERE id=$1",
        )
        .bind(id.0)
        .fetch_one(&mut **tx)
        .await?;
        return Err(if expired {
            DbError::DeadlineExceeded
        } else {
            DbError::LeaseLost
        });
    };
    let lease = insert_lease(tx, profile, "work", Some(id), None).await?;
    let sql = "INSERT INTO execution_attempts(id,job_id,lease_id,attempt_number,call_index,is_repair,route_tier,
        route_name,account_id,lease_generation,resolved_model,resolved_effort) VALUES($1,$2,$3,$4,0,false,'cli',$5,$6,$7,$8,$9::jsonb#>>'{}')";
    sqlx::query(sql)
        .bind(p.attempt.id.0)
        .bind(id.0)
        .bind(lease.fence.lease_id.0)
        .bind(p.attempt.number)
        .bind(&p.attempt.route_name)
        .bind(profile.account_id.0)
        .bind(lease.fence.generation)
        .bind(&p.attempt.resolved_model)
        .bind(sqlx::types::Json(p.attempt.resolved_effort))
        .execute(&mut **tx)
        .await?;
    Ok(AcquiredLease {
        lease_id: lease.fence.lease_id,
        owner_instance: lease.fence.owner_instance,
        generation: lease.fence.generation,
        expires_at: lease.expires_at,
        account_id: lease.account_id,
        slot: lease.slot,
        attempt_id: p.attempt.id,
        job_generation,
    })
}

#[derive(Clone, Copy)]
pub enum Maintenance {
    Login(AuthSessionId),
    Refresh(AuthSessionId),
    Probe,
    ManualProbe,
    ScheduledProbe,
}

pub async fn acquire_account_lease(
    pool: &PgPool,
    p: &ProfileOwner,
    purpose: Maintenance,
) -> Result<ProfileLease, DbError> {
    let mut tx = begin(pool).await?;
    let result = acquire_account_lease_in(&mut tx, p, purpose).await;
    crate::settle(tx, result).await
}

async fn acquire_account_lease_in(
    tx: &mut Tx<'_>,
    p: &ProfileOwner,
    purpose: Maintenance,
) -> Result<ProfileLease, DbError> {
    let account = accounts::lock(tx, p.account_id).await?;
    ensure_slot_free(tx, account.account_id, account.max_concurrency, true).await?;
    if account.node_id != p.node_id
        || account.status == AccountStatus::Disabled
        || account.provider == ProviderKind::OpenAiCompatible
    {
        return Err(DbError::LeaseLost);
    }
    let (purpose, session) = match purpose {
        Maintenance::Login(id) => ("login", Some(id)),
        Maintenance::Refresh(id) => ("refresh", Some(id)),
        Maintenance::ScheduledProbe => {
            let due:bool=sqlx::query_scalar("SELECT EXISTS(SELECT FROM account_quota_windows WHERE account_id=$1 AND estimated_delta>0
                    AND (last_probed_at IS NULL OR last_probed_at<=clock_timestamp()-interval '45 minutes'))
                AND NOT EXISTS(SELECT FROM account_leases WHERE account_id=$1 AND lease_purpose='probe'
                    AND acquired_at>clock_timestamp()-interval '45 minutes')")
                .bind(account.account_id.0).fetch_one(&mut **tx).await?;
            if !account.allow_background_probe || !due {
                return Err(DbError::ProbeNotDue);
            }
            ("probe", None)
        }
        Maintenance::ManualProbe => ("probe", None),
        Maintenance::Probe if account.allow_background_probe => ("probe", None),
        Maintenance::Probe => return Err(DbError::Invalid("background probes disabled")),
    };
    if let Some(id) = session {
        let session = sqlx::query(
            "SELECT id FROM auth_sessions WHERE id=$1 AND account_id=$2 AND node_id=$3
            AND state IN ('STARTING','WAITING_USER','COMPLETING') FOR UPDATE",
        )
        .bind(id.0)
        .bind(p.account_id.0)
        .bind(&p.node_id)
        .fetch_optional(&mut **tx)
        .await?;
        if session.is_none() {
            return Err(DbError::LeaseLost);
        }
        let live: bool = sqlx::query_scalar(
            "SELECT clock_timestamp()<expires_at FROM auth_sessions WHERE id=$1",
        )
        .bind(id.0)
        .fetch_one(&mut **tx)
        .await?;
        if !live {
            return Err(DbError::LeaseLost);
        }
    }
    let lease = insert_lease(tx, p, purpose, None, session).await?;
    Ok(lease)
}

// Keep the time predicate out of the locking SELECT. LockRows may wait after
// evaluating its target list. The subsequent statement observes time under lock.
async fn lock_active(tx: &mut Tx<'_>, f: &LeaseFence) -> Result<bool, DbError> {
    Ok(sqlx::query(
        "SELECT id FROM account_leases WHERE id=$1 AND owner_instance=$2 AND generation=$3
        AND state='ACTIVE' FOR UPDATE",
    )
    .bind(f.lease_id.0)
    .bind(&f.owner_instance)
    .bind(f.generation)
    .fetch_optional(&mut **tx)
    .await?
    .is_some())
}
pub async fn heartbeat_lease(
    pool: &PgPool,
    f: &LeaseFence,
    extend_ttl: i32,
) -> Result<bool, DbError> {
    if extend_ttl <= 0 {
        return Err(DbError::Invalid("extend_ttl"));
    }
    let mut tx = begin(pool).await?;
    if !lock_active(&mut tx, f).await? {
        return Ok(false);
    }
    let changed = sqlx::query(
        "UPDATE account_leases SET heartbeat_at=clock_timestamp(),
        expires_at=clock_timestamp()+make_interval(secs=>$4::int) WHERE id=$1 AND owner_instance=$2
        AND generation=$3 AND state='ACTIVE' AND clock_timestamp()<expires_at",
    )
    .bind(f.lease_id.0)
    .bind(&f.owner_instance)
    .bind(f.generation)
    .bind(extend_ttl)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    tx.commit().await?;
    Ok(changed == 1)
}

pub async fn mark_attempt_dispatched(
    pool: &PgPool,
    f: &LeaseFence,
    attempt: AttemptId,
) -> Result<(), DbError> {
    let mut tx = begin(pool).await?;
    if !lock_active(&mut tx, f).await? {
        return Err(DbError::LeaseLost);
    }
    let sql = "UPDATE execution_attempts a SET dispatched_at=clock_timestamp()
        FROM account_leases l JOIN execution_jobs j ON j.id=l.job_id
        WHERE j.status IN ('RUNNING','VALIDATING','REPAIRING') AND j.owner_instance=l.owner_instance
        AND (j.requested_account_id IS NULL OR j.requested_account_id=l.account_id)
        AND (j.requested_model IS NULL OR (a.resolved_model=j.requested_model AND
             catalog_permits_attempt(l.account_id,j.tenant_id,j.node_id,a.resolved_model,a.resolved_effort)))
        AND j.pinned_account_id=l.account_id AND j.cancel_requested_at IS NULL AND clock_timestamp()<j.deadline_at
        AND a.id=$4 AND a.lease_id=l.id AND a.status='RUNNING' AND a.dispatched_at IS NULL
        AND l.id=$1 AND l.owner_instance=$2 AND l.generation=$3 AND l.state='ACTIVE' AND clock_timestamp()<l.expires_at";
    let changed = sqlx::query(sql)
        .bind(f.lease_id.0)
        .bind(&f.owner_instance)
        .bind(f.generation)
        .bind(attempt.0)
        .execute(&mut *tx)
        .await?
        .rows_affected();
    if changed == 0 {
        return Err(DbError::LeaseLost);
    }
    tx.commit().await?;
    Ok(())
}

async fn release(tx: &mut Tx<'_>, f: &LeaseFence, job: Option<JobId>) -> Result<bool, DbError> {
    if !lock_active(tx, f).await? {
        return Ok(false);
    }
    let sql = "UPDATE account_leases SET state='RELEASED',released_at=clock_timestamp()
        WHERE id=$1 AND owner_instance=$2 AND generation=$3 AND state='ACTIVE' AND clock_timestamp()<expires_at
        AND job_id IS NOT DISTINCT FROM $4";
    let changed = sqlx::query(sql)
        .bind(f.lease_id.0)
        .bind(&f.owner_instance)
        .bind(f.generation)
        .bind(job.map(|id| id.0))
        .execute(&mut **tx)
        .await?
        .rows_affected();
    Ok(changed == 1)
}

pub async fn release_maintenance_lease(pool: &PgPool, f: &LeaseFence) -> Result<bool, DbError> {
    let mut tx = begin(pool).await?;
    let released = release(&mut tx, f, None).await?;
    tx.commit().await?;
    Ok(released)
}

/// Immediately move an active lease into `RECLAIMING` when local process cleanup
/// could not be confirmed, so the node reaper kills and reclaims it without waiting
/// for lease TTL and without releasing the profile to concurrent jobs.
pub async fn mark_lease_reclaiming(pool: &PgPool, f: &LeaseFence) -> Result<bool, DbError> {
    let mut tx = begin(pool).await?;
    if !lock_active(&mut tx, f).await? {
        return Ok(false);
    }
    let changed = sqlx::query(
        "UPDATE account_leases SET state='RECLAIMING'
        WHERE id=$1 AND owner_instance=$2 AND generation=$3 AND state='ACTIVE'",
    )
    .bind(f.lease_id.0)
    .bind(&f.owner_instance)
    .bind(f.generation)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    tx.commit().await?;
    Ok(changed == 1)
}

#[derive(Debug, PartialEq, Eq)]
pub enum FinalizeOutcome {
    Published { job_transitioned_to_terminal: bool },
    AlreadyPublished,
    LeaseLost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptResult {
    Completed,
    Failed,
    Rejected,
    ValidationFailed,
    Cancelled,
    UnknownOutcome,
    RateLimited,
    AuthExpired,
    Timeout,
}
impl AttemptResult {
    fn statuses(self) -> (&'static str, &'static str) {
        match self {
            Self::Completed => ("SUCCEEDED", "COMPLETED"),
            Self::Failed | Self::Rejected => ("FAILED", "FAILED"),
            Self::ValidationFailed => ("VALIDATION_FAILED", "VALIDATION_FAILED"),
            Self::Cancelled => ("CANCELLED", "CANCELLED"),
            Self::UnknownOutcome => ("UNKNOWN_OUTCOME", "UNKNOWN_OUTCOME"),
            Self::RateLimited => ("RATE_LIMITED", "FAILED"),
            Self::AuthExpired => ("AUTH_EXPIRED", "FAILED"),
            Self::Timeout => ("TIMEOUT", "FAILED"),
        }
    }
}

pub struct FinalizeParams<'a> {
    pub job_id: JobId,
    pub attempt_id: AttemptId,
    pub owner_instance: &'a str,
    pub job_generation: i64,
    pub result: AttemptResult,
    pub model_group: &'a str,
    pub usage: &'a Usage,
    pub cost_confirmed: bool,
    pub duration_ms: Option<i32>,
    pub result_sha256: Option<&'a str>,
    pub reported_model: Option<&'a str>,
    pub result_artifact_path: Option<&'a str>,
    pub error_code: Option<&'a str>,
    pub error_message: Option<&'a str>,
    pub retry_after_secs: Option<u64>,
}

pub async fn finalize_attempt_and_publish(
    pool: &PgPool,
    f: &LeaseFence,
    p: &FinalizeParams<'_>,
) -> Result<FinalizeOutcome, DbError> {
    finalize(pool, Some(f), p, Continuation::Terminal).await
}
pub async fn finalize_http_attempt_and_publish(
    pool: &PgPool,
    p: &FinalizeParams<'_>,
) -> Result<FinalizeOutcome, DbError> {
    finalize(pool, None, p, Continuation::Terminal).await
}
/// Close a rate-limited CLI attempt before the owning dispatcher selects a new route.
pub async fn finish_rate_limited_attempt(
    pool: &PgPool,
    f: &LeaseFence,
    p: &FinalizeParams<'_>,
) -> Result<FinalizeOutcome, DbError> {
    if p.result != AttemptResult::RateLimited {
        return Err(DbError::Invalid("rate-limited attempt required"));
    }
    finalize(pool, Some(f), p, Continuation::Route).await
}

enum Continuation {
    Terminal,
    Route,
    Repair(AttemptId),
    ApiRepair,
}

/// Record the rejected output and allocate the next physical call on the same route atomically.
pub async fn advance_repair(
    pool: &PgPool,
    fence: Option<&LeaseFence>,
    p: &FinalizeParams<'_>,
    next: AttemptId,
) -> Result<FinalizeOutcome, DbError> {
    if p.result != AttemptResult::ValidationFailed {
        return Err(DbError::Invalid("repair requires rejected output"));
    }
    finalize(pool, fence, p, Continuation::Repair(next)).await
}

pub async fn finish_api_call_for_repair(
    pool: &PgPool,
    p: &FinalizeParams<'_>,
) -> Result<FinalizeOutcome, DbError> {
    finalize(pool, None, p, Continuation::ApiRepair).await
}

pub async fn finish_provider_refusal(
    pool: &PgPool,
    fence: Option<&LeaseFence>,
    p: &FinalizeParams<'_>,
) -> Result<FinalizeOutcome, DbError> {
    if !matches!(
        p.result,
        AttemptResult::RateLimited | AttemptResult::AuthExpired
    ) && !(fence.is_none() && p.result == AttemptResult::Failed)
    {
        return Err(DbError::Invalid("ineligible route transition"));
    }
    finalize(pool, fence, p, Continuation::Route).await
}

#[derive(FromRow)]
struct FinishedAttempt {
    account_id: Option<Uuid>,
    route_name: String,
    resolved_model: String,
}

async fn finalize(
    pool: &PgPool,
    fence: Option<&LeaseFence>,
    p: &FinalizeParams<'_>,
    continuation: Continuation,
) -> Result<FinalizeOutcome, DbError> {
    let mut tx = begin(pool).await?;
    let job = jobs::lock(&mut tx, p.job_id, false).await?;
    if job.winning_attempt_id == Some(p.attempt_id.0) {
        tx.commit().await?;
        return Ok(FinalizeOutcome::AlreadyPublished);
    }
    if job.terminal()
        || job.owner_instance.as_deref() != Some(p.owner_instance)
        || job.job_generation != p.job_generation
    {
        return Ok(FinalizeOutcome::LeaseLost);
    }
    let repair = matches!(
        continuation,
        Continuation::Repair(_) | Continuation::ApiRepair
    );
    // The warm child can still be alive here. The caller stops it before terminal finalization.
    if matches!(continuation, Continuation::Repair(_)) && job.cancel_requested_at.is_some() {
        return Err(DbError::Cancelled);
    }
    if let Some(f) = fence {
        let valid = if repair {
            lock_active(&mut tx,f).await? && sqlx::query_scalar::<_,bool>("SELECT job_id=$2 AND clock_timestamp()<expires_at FROM account_leases WHERE id=$1")
                .bind(f.lease_id.0).bind(p.job_id.0).fetch_one(&mut *tx).await?
        } else {
            release(&mut tx, f, Some(p.job_id)).await?
        };
        if f.owner_instance != p.owner_instance || !valid {
            return Ok(FinalizeOutcome::LeaseLost);
        }
    }
    let result = if job.cancel_requested_at.is_some() && p.result != AttemptResult::UnknownOutcome {
        AttemptResult::Cancelled
    } else {
        p.result
    };
    let (attempt_status, job_status) = result.statuses();
    let path = if result == AttemptResult::Cancelled {
        None
    } else {
        p.result_artifact_path
    };
    let usage = p.usage;
    let sql = "UPDATE execution_attempts SET status=$4,input_tokens=$5,cached_read_tokens=$6,
        output_tokens=$7,reasoning_tokens=$8,reported_model=$15,cost_usd=$9,duration_ms=$10,result_artifact_path=$11,error_code=$12,
        tool_calls_count=$17,read_attachment_ids=$18,
        api_cost_confirmed=route_tier='http_fallback' AND dispatched_at IS NOT NULL AND $16,
        finished_at=clock_timestamp() WHERE id=$1 AND job_id=$2 AND lease_id IS NOT DISTINCT FROM $3
        AND route_tier=$13 AND status='RUNNING' AND (NOT $14 OR NOT is_repair) RETURNING account_id,route_name,resolved_model";
    let attempt: Option<FinishedAttempt> = sqlx::query_as(sql)
        .bind(p.attempt_id.0)
        .bind(p.job_id.0)
        .bind(fence.map(|f| f.lease_id.0))
        .bind(attempt_status)
        .bind(usage.input_tokens)
        .bind(usage.cached_read_tokens)
        .bind(usage.output_tokens)
        .bind(usage.reasoning_tokens)
        .bind(usage.cost_usd)
        .bind(p.duration_ms)
        .bind(path)
        .bind(p.error_code)
        .bind(if fence.is_some() {
            "cli"
        } else {
            "http_fallback"
        })
        .bind(matches!(continuation, Continuation::Route))
        .bind(p.reported_model)
        .bind(p.cost_confirmed && p.result != AttemptResult::UnknownOutcome)
        .bind(usage.tool_calls_count)
        .bind(usage.read_attachment_ids.as_deref())
        .fetch_optional(&mut *tx)
        .await?;
    let Some(attempt) = attempt else {
        tx.rollback().await?;
        return Ok(FinalizeOutcome::LeaseLost);
    };
    quotas::record_attempt_usage(
        &mut tx,
        p.attempt_id,
        fence.and(attempt.account_id),
        p.model_group,
        usage,
    )
    .await?;
    if let Continuation::Repair(next) = continuation {
        sqlx::query("INSERT INTO execution_attempts(id,job_id,lease_id,attempt_number,call_index,is_repair,route_tier,route_name,account_id,lease_generation,resolved_model,resolved_effort)
            SELECT $2,job_id,lease_id,attempt_number+1,call_index+1,true,route_tier,route_name,account_id,lease_generation,resolved_model,resolved_effort FROM execution_attempts WHERE id=$1")
            .bind(p.attempt_id.0).bind(next.0).execute(&mut *tx).await?;
    }
    if result == AttemptResult::AuthExpired
        && fence.is_some()
        && let Some(id) = attempt.account_id
    {
        sqlx::query("UPDATE cli_accounts SET status='AUTH_EXPIRED',updated_at=clock_timestamp() WHERE id=$1 AND status='ACTIVE'")
            .bind(id).execute(&mut *tx).await?;
    }
    let retry_after_secs = p
        .retry_after_secs
        .map(|s| i64::try_from(s.clamp(1, 31_536_000)).unwrap_or(31_536_000));
    let terminal =
        matches!(continuation, Continuation::Terminal) || result == AttemptResult::Cancelled;
    let sql = "UPDATE execution_jobs SET status=$2,resolved_route=$3,resolved_model=$4,
        result_sha256=$16,result_artifact_path=$5,winning_attempt_id=$6,error_code=$7,error_message=$8,total_input_tokens=total_input_tokens+$9,
        total_cached_tokens=total_cached_tokens+$10,total_output_tokens=total_output_tokens+$11,total_cost_usd=total_cost_usd+$12,
        retry_after_at=CASE WHEN $15 AND $17::bigint IS NOT NULL THEN clock_timestamp()+make_interval(secs=>($17::bigint)::double precision) END,
        finished_at=CASE WHEN $15 THEN clock_timestamp() END WHERE id=$1 AND owner_instance=$13 AND job_generation=$14
        AND status NOT IN ('COMPLETED','FAILED','VALIDATION_FAILED','CANCELLED','UNKNOWN_OUTCOME')";
    let changed = sqlx::query(sql)
        .bind(p.job_id.0)
        .bind(if terminal {
            job_status
        } else if repair {
            "REPAIRING"
        } else {
            "RUNNING"
        })
        .bind(attempt.route_name)
        .bind(attempt.resolved_model)
        .bind(path)
        .bind(terminal.then_some(p.attempt_id.0))
        .bind(p.error_code)
        .bind(p.error_message)
        .bind(usage.input_tokens)
        .bind(usage.cached_read_tokens)
        .bind(usage.output_tokens)
        .bind(usage.cost_usd)
        .bind(p.owner_instance)
        .bind(p.job_generation)
        .bind(terminal)
        .bind(path.and(p.result_sha256))
        .bind(retry_after_secs)
        .execute(&mut *tx)
        .await?
        .rows_affected();
    if changed == 0 {
        tx.rollback().await?;
        return Ok(FinalizeOutcome::LeaseLost);
    }
    if terminal {
        outbox::enqueue(&mut tx, job.tenant_id, p.job_id.0, job_status).await?;
        jobs::notify_event(&mut tx, "finished", p.job_id.0).await?;
    } else {
        jobs::notify_event(&mut tx, "updated", p.job_id.0).await?;
    }
    tx.commit().await?;
    Ok(FinalizeOutcome::Published {
        job_transitioned_to_terminal: terminal,
    })
}

/// A provider refusal closed the last attempt, but the next eligible route was
/// rejected before dispatch (for example, its model has no configured price).
pub async fn finish_between_routes(
    pool: &PgPool,
    job_id: JobId,
    owner: &str,
    generation: i64,
    error: &str,
    retry_after_secs: Option<u64>,
) -> Result<(), DbError> {
    let mut tx = begin(pool).await?;
    let job = jobs::lock(&mut tx, job_id, false).await?;
    if !matches!(job.status.as_str(), "RUNNING" | "REPAIRING")
        || job.owner_instance.as_deref() != Some(owner)
        || job.job_generation != generation
    {
        return Err(DbError::LeaseLost);
    }
    jobs::ensure_no_inflight(&mut tx, job_id).await?;
    let status = if job.cancel_requested_at.is_some() {
        "CANCELLED"
    } else {
        "FAILED"
    };
    let retry_after_secs =
        retry_after_secs.map(|s| i64::try_from(s.clamp(1, 31_536_000)).unwrap_or(31_536_000));
    sqlx::query(
        "UPDATE execution_jobs SET status=$2,error_code=$3,
        retry_after_at=CASE WHEN $4::bigint IS NOT NULL THEN clock_timestamp()+make_interval(secs=>($4::bigint)::double precision) END,
        finished_at=clock_timestamp() WHERE id=$1",
    )
        .bind(job_id.0).bind(status).bind(error).bind(retry_after_secs).execute(&mut *tx).await?;
    outbox::enqueue(&mut tx, job.tenant_id, job_id.0, status).await?;
    jobs::notify_event(&mut tx, "finished", job_id.0).await?;
    tx.commit().await?;
    Ok(())
}

pub enum WithoutCliLease<'a> {
    Http(&'a FinalizeParams<'a>),
    NoAttempt(TerminalNoAttempt<'a>),
}

pub enum TerminalNoAttempt<'a> {
    QueuedDeadline {
        job_id: JobId,
    },
    QueuedTimeout {
        job_id: JobId,
        queue_wait_secs: i64,
    },
    QueuedCancellation {
        job_id: JobId,
    },
    IngestFailure {
        job_id: JobId,
        owner_instance: &'a str,
        job_generation: i64,
        error_code: &'a str,
    },
}

pub async fn finalize_job_without_cli_lease(
    pool: &PgPool,
    params: WithoutCliLease<'_>,
) -> Result<FinalizeOutcome, DbError> {
    match params {
        WithoutCliLease::Http(p) => finalize_http_attempt_and_publish(pool, p).await,
        WithoutCliLease::NoAttempt(reason) => finalize_job_terminal_no_attempt(pool, reason).await,
    }
}

pub async fn finalize_job_terminal_no_attempt(
    pool: &PgPool,
    reason: TerminalNoAttempt<'_>,
) -> Result<FinalizeOutcome, DbError> {
    let deadline = matches!(
        reason,
        TerminalNoAttempt::QueuedDeadline { .. } | TerminalNoAttempt::QueuedTimeout { .. }
    );
    let queue_wait_secs = match reason {
        TerminalNoAttempt::QueuedTimeout {
            queue_wait_secs, ..
        } => Some(queue_wait_secs),
        _ => None,
    };
    let (id, owner, generation, error) = match reason {
        TerminalNoAttempt::QueuedDeadline { job_id }
        | TerminalNoAttempt::QueuedTimeout { job_id, .. } => (job_id, None, 0, Some("timeout")),
        TerminalNoAttempt::QueuedCancellation { job_id } => (job_id, None, 0, None),
        TerminalNoAttempt::IngestFailure {
            job_id,
            owner_instance,
            job_generation,
            error_code,
        } => (
            job_id,
            Some(owner_instance),
            job_generation,
            Some(error_code),
        ),
    };
    let mut tx = begin(pool).await?;
    let job = jobs::lock(&mut tx, id, false).await?;
    let status = if (owner.is_none() && !deadline) || job.cancel_requested_at.is_some() {
        "CANCELLED"
    } else {
        "FAILED"
    };
    let changed = sqlx::query(
        "UPDATE execution_jobs SET status=$2,error_code=$3,finished_at=clock_timestamp()
        WHERE id=$1 AND ((status='QUEUED' AND $4::text IS NULL AND (NOT $6 OR clock_timestamp()>=deadline_at
        OR clock_timestamp()>=created_at+make_interval(secs=>($7::bigint)::double precision))) OR
        (status='INGESTING' AND owner_instance=$4 AND job_generation=$5))",
    )
    .bind(id.0)
    .bind(status)
    .bind(error)
    .bind(owner)
    .bind(generation)
    .bind(deadline)
    .bind(queue_wait_secs)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if changed == 0 {
        return Ok(FinalizeOutcome::LeaseLost);
    }
    outbox::enqueue(&mut tx, job.tenant_id, id.0, status).await?;
    jobs::notify_event(&mut tx, "finished", id.0).await?;
    tx.commit().await?;
    Ok(FinalizeOutcome::Published {
        job_transitioned_to_terminal: true,
    })
}

#[derive(Debug, FromRow)]
pub struct ReclaimingLease {
    pub id: Uuid,
    pub account_id: Uuid,
    pub lease_purpose: String,
    pub job_id: Option<Uuid>,
    pub auth_session_id: Option<Uuid>,
    pub owner_instance: String,
    pub node_id: String,
    pub cgroup_path: Option<String>,
    pub process_pgid: Option<i32>,
    pub process_start_ticks: Option<i64>,
    pub generation: i64,
}

/// Return outstanding cleanup as well as newly expired leases, so a crashed reaper can resume.
pub async fn mark_expired_leases_reclaiming(
    pool: &PgPool,
    node: &str,
) -> Result<Vec<ReclaimingLease>, DbError> {
    let mut tx = begin(pool).await?;
    let candidates: Vec<Uuid> = sqlx::query_scalar(
        "SELECT id FROM account_leases WHERE node_id=$1 AND state='ACTIVE'
        AND expires_at<=statement_timestamp() ORDER BY id FOR UPDATE SKIP LOCKED",
    )
    .bind(node)
    .fetch_all(&mut *tx)
    .await?;
    sqlx::query("UPDATE account_leases SET state='RECLAIMING' WHERE id=ANY($1) AND state='ACTIVE' AND expires_at<=clock_timestamp()")
        .bind(candidates).execute(&mut *tx).await?;
    let leases = sqlx::query_as(
        "SELECT * FROM account_leases WHERE node_id=$1 AND state='RECLAIMING' ORDER BY id",
    )
    .bind(node)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(leases)
}

pub async fn record_process_group(
    pool: &PgPool,
    f: &LeaseFence,
    pgid: i32,
    start_ticks: i64,
) -> Result<bool, DbError> {
    write_process_group(pool, f, None, pgid, start_ticks, None).await
}

/// Atomically record process identity together with the actual cgroup leaf
/// under the active lease fence (e.g. when a session-scoped warm worker
/// continues running in its original strict cgroup under a new job lease).
pub async fn record_process_identity(
    pool: &PgPool,
    f: &LeaseFence,
    pgid: i32,
    start_ticks: i64,
    cgroup_path: Option<&str>,
) -> Result<bool, DbError> {
    write_process_group(pool, f, None, pgid, start_ticks, cgroup_path).await
}

/// Called after stop_tree confirmed the previous cold turn's process tree is empty.
pub async fn clear_stopped_process_group(
    pool: &PgPool,
    f: &LeaseFence,
    pgid: i32,
    start_ticks: i64,
) -> Result<(), DbError> {
    let changed=sqlx::query("UPDATE account_leases SET process_pgid=NULL,process_start_ticks=NULL
        WHERE id=$1 AND owner_instance=$2 AND generation=$3 AND state='ACTIVE' AND clock_timestamp()<expires_at
        AND process_pgid=$4 AND process_start_ticks=$5")
        .bind(f.lease_id.0).bind(&f.owner_instance).bind(f.generation).bind(pgid).bind(start_ticks).execute(pool).await?.rows_affected();
    if changed != 1 {
        return Err(DbError::LeaseLost);
    }
    Ok(())
}

/// Login and verification run sequentially under the same auth lease. The
/// caller stops the previous tree before replacing its recorded identity.
pub async fn record_auth_process_group(
    pool: &PgPool,
    f: &LeaseFence,
    session: AuthSessionId,
    pgid: i32,
    start_ticks: i64,
) -> Result<bool, DbError> {
    write_process_group(pool, f, Some(session), pgid, start_ticks, None).await
}

async fn write_process_group(
    pool: &PgPool,
    f: &LeaseFence,
    session: Option<AuthSessionId>,
    pgid: i32,
    start_ticks: i64,
    cgroup_path: Option<&str>,
) -> Result<bool, DbError> {
    if pgid <= 0 || start_ticks <= 0 {
        return Err(DbError::Invalid("process identity"));
    }
    if cgroup_path.is_some_and(str::is_empty) {
        return Err(DbError::Invalid("cgroup_path"));
    }
    let mut tx = begin(pool).await?;
    if !lock_active(&mut tx, f).await? {
        return Ok(false);
    }
    let changed = sqlx::query(
        "UPDATE account_leases SET process_pgid=$2,process_start_ticks=$3,
        cgroup_path=COALESCE($5,cgroup_path) WHERE id=$1
        AND (($4::uuid IS NULL AND process_pgid IS NULL) OR auth_session_id=$4)
        AND clock_timestamp()<expires_at",
    )
    .bind(f.lease_id.0)
    .bind(pgid)
    .bind(start_ticks)
    .bind(session.map(|id| id.0))
    .bind(cgroup_path)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    tx.commit().await?;
    Ok(changed == 1)
}

async fn reclaim_candidate(
    pool: &PgPool,
    node: &str,
    id: LeaseId,
    generation: i64,
) -> Result<Option<ReclaimingLease>, DbError> {
    Ok(sqlx::query_as("SELECT * FROM account_leases WHERE id=$1 AND generation=$2 AND node_id=$3 AND state='RECLAIMING'")
        .bind(id.0).bind(generation).bind(node).fetch_optional(pool).await?)
}

/// Called on the profile's node after the supervisor has stopped the cgroup.
pub async fn complete_lease_reclaim(
    pool: &PgPool,
    node: &str,
    id: LeaseId,
    generation: i64,
) -> Result<bool, DbError> {
    let Some(lease) = reclaim_candidate(pool, node, id, generation).await? else {
        return Ok(false);
    };
    let path = lease.cgroup_path.as_ref().ok_or(DbError::CleanupPending)?;
    match tokio::fs::read_to_string(std::path::Path::new(path).join("cgroup.procs")).await {
        Ok(procs) if procs.trim().is_empty() => {}
        Ok(_) => return Err(DbError::CleanupPending),
        Err(error)
            if error.kind() == std::io::ErrorKind::NotFound
                && !tokio::fs::try_exists(path).await? => {}
        Err(error) => return Err(error.into()),
    }
    finish_reclaim(pool, &lease).await
}

/// The node supervisor verifies the recorded process identity in its PID namespace
/// (or confirms that the old isolated namespace has been destroyed).
pub async fn complete_pgroup_reclaim(
    pool: &PgPool,
    node: &str,
    id: LeaseId,
    generation: i64,
    verify_stopped: impl FnOnce(&ReclaimingLease) -> Result<bool, DbError>,
) -> Result<bool, DbError> {
    let Some(lease) = reclaim_candidate(pool, node, id, generation).await? else {
        return Ok(false);
    };
    if lease.cgroup_path.is_some() || !verify_stopped(&lease)? {
        return Err(DbError::CleanupPending);
    }
    finish_reclaim(pool, &lease).await
}

async fn finish_reclaim(pool: &PgPool, l: &ReclaimingLease) -> Result<bool, DbError> {
    let mut tx = begin(pool).await?;
    let job = if let Some(id) = l.job_id {
        Some(jobs::lock(&mut tx, id.into(), false).await?)
    } else {
        None
    };
    let changed = sqlx::query(
        "UPDATE account_leases SET state='RECLAIMED',released_at=clock_timestamp()
        WHERE id=$1 AND generation=$2 AND state='RECLAIMING'",
    )
    .bind(l.id)
    .bind(l.generation)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if changed == 0 {
        return Ok(false);
    }
    sqlx::query(
        "INSERT INTO execution_node_events (node_id,event,total) VALUES ($1,'lease_reclaimed',1)
        ON CONFLICT (node_id,event) DO UPDATE SET total=execution_node_events.total+1",
    )
    .bind(&l.node_id)
    .execute(&mut *tx)
    .await?;
    if let (Some(id), Some(job)) = (l.job_id, job) {
        let statuses: Vec<String> = sqlx::query_scalar(
            "UPDATE execution_attempts SET status=CASE WHEN dispatched_at IS NULL
            THEN 'FAILED_ORPHANED' ELSE 'UNKNOWN_OUTCOME' END,finished_at=clock_timestamp()
            WHERE lease_id=$1 AND status='RUNNING' RETURNING status",
        )
        .bind(l.id)
        .fetch_all(&mut *tx)
        .await?;
        if !job.terminal()
            && job.owner_instance.as_deref() == Some(&l.owner_instance)
            && job.pinned_account_id == Some(l.account_id)
        {
            let unknown = statuses.iter().any(|s| s == "UNKNOWN_OUTCOME");
            publish_orphan(&mut tx, id, job.tenant_id, unknown).await?;
        }
    }
    if let Some(session) = l.auth_session_id {
        let sql = "UPDATE auth_sessions SET state='EXPIRED',error_code='LEASE_LOST',finished_at=clock_timestamp()
            WHERE id=$1 AND state IN ('STARTING','WAITING_USER','COMPLETING')";
        sqlx::query(sql).bind(session).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(true)
}
async fn publish_orphan(
    tx: &mut Tx<'_>,
    job: Uuid,
    tenant: Uuid,
    unknown: bool,
) -> Result<(), DbError> {
    let (status, code) = if unknown {
        ("UNKNOWN_OUTCOME", "UNKNOWN_OUTCOME")
    } else {
        ("FAILED", "FAILED_ORPHANED")
    };
    let sql = "UPDATE execution_jobs SET status=$2,error_code=$3,finished_at=clock_timestamp() WHERE id=$1
        AND status NOT IN ('COMPLETED','FAILED','VALIDATION_FAILED','CANCELLED','UNKNOWN_OUTCOME')";
    sqlx::query(sql)
        .bind(job)
        .bind(status)
        .bind(code)
        .execute(&mut **tx)
        .await?;
    outbox::enqueue(tx, tenant, job, status).await?;
    jobs::notify_event(tx, "finished", job).await
}

/// Reconcile an HTTP call after the node supervisor confirms the owner is gone.
pub async fn recover_http_attempt(
    pool: &PgPool,
    id: JobId,
    owner: &str,
    generation: i64,
    attempt: AttemptId,
) -> Result<bool, DbError> {
    let mut tx = begin(pool).await?;
    let job = jobs::lock(&mut tx, id, false).await?;
    if job.terminal()
        || job.owner_instance.as_deref() != Some(owner)
        || job.job_generation != generation
    {
        return Ok(false);
    }
    let sql = "UPDATE execution_attempts SET status=CASE WHEN dispatched_at IS NULL
        THEN 'FAILED_ORPHANED' ELSE 'UNKNOWN_OUTCOME' END,finished_at=clock_timestamp()
        WHERE id=$1 AND job_id=$2 AND route_tier='http_fallback' AND status='RUNNING' RETURNING dispatched_at IS NOT NULL";
    let unknown: Option<bool> = sqlx::query_scalar(sql)
        .bind(attempt.0)
        .bind(id.0)
        .fetch_optional(&mut *tx)
        .await?;
    let Some(unknown) = unknown else {
        return Ok(false);
    };
    publish_orphan(&mut tx, id.0, job.tenant_id, unknown).await?;
    tx.commit().await?;
    Ok(true)
}

/// Reserve the session and its exclusive profile slot in one transaction.
pub async fn start_auth_session(
    pool: &PgPool,
    owner: &ProfileOwner,
    id: AuthSessionId,
    user: &str,
    flow: &str,
    expires: DateTime<Utc>,
    refresh: bool,
) -> Result<ProfileLease, DbError> {
    let mut tx = begin(pool).await?;
    let account = accounts::lock(&mut tx, owner.account_id).await?;
    if account.node_id != owner.node_id
        || account.status == AccountStatus::Disabled
        || account.provider == ProviderKind::OpenAiCompatible
    {
        return Err(DbError::LeaseLost);
    }
    ensure_slot_free(&mut tx, owner.account_id, account.max_concurrency, true).await?;
    let inserted = sqlx::query(
        "INSERT INTO auth_sessions(id,account_id,node_id,initiated_by,flow_type,expires_at)
        VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING",
    )
    .bind(id.0)
    .bind(owner.account_id.0)
    .bind(&owner.node_id)
    .bind(user)
    .bind(flow)
    .bind(expires)
    .execute(&mut *tx)
    .await?;
    if inserted.rows_affected() != 1 {
        return Err(DbError::LeaseConflict);
    }
    let lease = insert_lease(
        &mut tx,
        owner,
        if refresh { "refresh" } else { "login" },
        None,
        Some(id),
    )
    .await?;
    // A failed or interrupted login can already have replaced the credentials.
    // Dispatch must wait for a successful verification under this lease.
    sqlx::query(
        "UPDATE cli_accounts SET status='PENDING_AUTH',updated_at=clock_timestamp() WHERE id=$1",
    )
    .bind(owner.account_id.0)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(lease)
}
