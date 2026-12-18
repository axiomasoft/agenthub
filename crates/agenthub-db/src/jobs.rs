use crate::{DbError, Tx, begin, outbox};
use agenthub_core::{AttemptId, JobId, TenantId, models::JobContext};
use chrono::{DateTime, Utc};
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

pub const JOB_EVENTS_CHANNEL: &str = "job_events";

pub(crate) async fn notify_event(tx: &mut Tx<'_>, kind: &str, job_id: Uuid) -> Result<(), DbError> {
    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(JOB_EVENTS_CHANNEL)
        .bind(format!("{kind}:{job_id}"))
        .execute(&mut **tx)
        .await?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub enum CreateOutcome {
    Created(JobId),
    Existing(JobId),
}

pub async fn create_job_idempotent(
    pool: &PgPool,
    job: &JobContext,
    request_sha256: &str,
    node_id: &str,
    manifest: &str,
    max_concurrent_jobs: i64,
) -> Result<CreateOutcome, DbError> {
    create_job_idempotent_with_priority(
        pool,
        job,
        request_sha256,
        node_id,
        manifest,
        max_concurrent_jobs,
        0,
    )
    .await
}

pub async fn create_job_idempotent_with_priority(
    pool: &PgPool,
    job: &JobContext,
    request_sha256: &str,
    node_id: &str,
    manifest: &str,
    max_concurrent_jobs: i64,
    priority: i16,
) -> Result<CreateOutcome, DbError> {
    let clamped_priority = priority.clamp(-100, 100);
    let mut tx = begin(pool).await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1::uuid::text))")
        .bind(job.tenant_id.0)
        .execute(&mut *tx)
        .await?;
    if let Some(key) = &job.idempotency_key {
        let existing: Option<(Uuid,String)> = sqlx::query_as(
            "SELECT id, request_sha256 FROM execution_jobs WHERE tenant_id=$1 AND idempotency_key=$2")
            .bind(job.tenant_id.0).bind(key).fetch_optional(&mut *tx).await?;
        if let Some((id, hash)) = existing {
            if hash != request_sha256 {
                return Err(DbError::IdempotencyConflict);
            }
            tx.commit().await?;
            return Ok(CreateOutcome::Existing(id.into()));
        }
    }
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM execution_jobs WHERE tenant_id=$1
        AND status IN ('QUEUED','INGESTING','RUNNING','VALIDATING','REPAIRING')",
    )
    .bind(job.tenant_id.0)
    .fetch_one(&mut *tx)
    .await?;
    if count >= max_concurrent_jobs {
        return Err(DbError::ConcurrentJobLimit);
    }
    sqlx::query(
        "INSERT INTO execution_jobs(id,tenant_id,node_id,caller_project,idempotency_key,
        request_sha256,execution_mode,priority,preset_slug,preset_version,request_manifest_path,deadline_at,upload_dir,
        requested_account_id,requested_model,requested_effort,failover_policy,previous_job_id,session_id,request_body_sha256)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16::jsonb#>>'{}',$17::jsonb#>>'{}',$18,$19,$20)",
    )
    .bind(job.job_id.0)
    .bind(job.tenant_id.0)
    .bind(node_id)
    .bind(&job.caller_project)
    .bind(&job.idempotency_key)
    .bind(request_sha256)
    .bind(match job.execution_mode {
        agenthub_core::models::ExecutionMode::Async => "async",
        agenthub_core::models::ExecutionMode::Sync => "sync",
        agenthub_core::models::ExecutionMode::Sse => "sse",
    })
    .bind(clamped_priority)
    .bind(&job.preset_slug)
    .bind(job.preset_version)
    .bind(manifest)
    .bind(job.deadline_at)
    .bind(manifest.strip_suffix("/request_manifest.json").filter(|dir| !dir.is_empty()))
    .bind(job.routing_policy.requested_account_id.map(|id| id.0))
    .bind(&job.routing_policy.explicit_model)
    .bind(sqlx::types::Json(job.routing_policy.requested_effort))
    .bind(sqlx::types::Json(job.routing_policy.failover_policy))
    .bind(job.previous_job_id.map(|id| id.0))
    .bind(&job.session_affinity)
    .bind(&job.request_body_sha256)
    .execute(&mut *tx)
    .await?;
    notify_event(&mut tx, "updated", job.job_id.0).await?;
    tx.commit().await?;
    Ok(CreateOutcome::Created(job.job_id))
}

pub async fn get_by_idempotency_key(
    pool: &PgPool,
    tenant: TenantId,
    key: &str,
) -> Result<Option<Uuid>, DbError> {
    let row: Option<(Uuid,)> =
        sqlx::query_as("SELECT id FROM execution_jobs WHERE tenant_id=$1 AND idempotency_key=$2")
            .bind(tenant.0)
            .bind(key)
            .fetch_optional(pool)
            .await?;
    Ok(row.map(|(id,)| id))
}

#[derive(FromRow)]
pub(crate) struct LockedJob {
    pub tenant_id: Uuid,
    pub node_id: String,
    pub status: String,
    pub owner_instance: Option<String>,
    pub job_generation: i64,
    pub winning_attempt_id: Option<Uuid>,
    pub cancel_requested_at: Option<DateTime<Utc>>,
    pub requested_account_id: Option<Uuid>,
    pub pinned_account_id: Option<Uuid>,
}
impl LockedJob {
    pub fn terminal(&self) -> bool {
        matches!(
            self.status.as_str(),
            "COMPLETED" | "FAILED" | "VALIDATION_FAILED" | "CANCELLED" | "UNKNOWN_OUTCOME"
        )
    }

    pub fn check_claim(
        &self,
        node: &str,
        owner: &str,
        generation: i64,
        allow_running: bool,
    ) -> Result<(), DbError> {
        let eligible = match self.status.as_str() {
            "QUEUED" => self.owner_instance.is_none(),
            "INGESTING" => self.owner_instance.as_deref() == Some(owner),
            "RUNNING" | "REPAIRING" => {
                allow_running && self.owner_instance.as_deref() == Some(owner)
            }
            _ => false,
        };
        if !eligible
            || self.node_id != node
            || self.job_generation != generation
            || self.cancel_requested_at.is_some()
        {
            return Err(DbError::LeaseLost);
        }
        Ok(())
    }
}
pub(crate) async fn lock(
    tx: &mut Tx<'_>,
    id: JobId,
    skip_locked: bool,
) -> Result<LockedJob, DbError> {
    let base = "SELECT tenant_id,node_id,status,owner_instance,job_generation,winning_attempt_id,
        cancel_requested_at,requested_account_id,pinned_account_id FROM execution_jobs WHERE id=$1 FOR UPDATE";
    let sql = if skip_locked {
        format!("{base} SKIP LOCKED")
    } else {
        base.to_owned()
    };
    sqlx::query_as(&sql)
        .bind(id.0)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(if skip_locked {
            DbError::LeaseConflict
        } else {
            DbError::NotFound
        })
}

#[derive(FromRow)]
pub struct QueueEntry {
    pub request_sha256: String,
    pub request_body_sha256: Option<String>,
    pub requested_account_id: Option<Uuid>,
    pub requested_model: Option<String>,
    pub requested_effort: Option<String>,
    pub failover_policy: String,
    pub previous_job_id: Option<Uuid>,
    pub session_id: Option<String>,
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub job_generation: i64,
    pub request_manifest_path: String,
    pub deadline_at: DateTime<Utc>,
    pub preset_slug: Option<String>,
    pub preset_version: Option<i32>,
}

const DISPATCH_CANDIDATES_SQL: &str = "WITH queued AS (
    SELECT j.*, row_number() OVER (PARTITION BY tenant_id ORDER BY priority DESC, created_at, id) AS position
    FROM execution_jobs j
    WHERE node_id=$1 AND status='QUEUED' AND id<>ALL($2) AND id<>ALL($3)
), occupied AS (
    SELECT tenant_id,count(*) AS slots FROM execution_jobs WHERE id=ANY($2) GROUP BY tenant_id
)
SELECT q.request_sha256,q.request_body_sha256,q.requested_account_id,q.requested_model,q.requested_effort,q.failover_policy,q.previous_job_id,q.session_id,
q.id,q.tenant_id,q.job_generation,q.request_manifest_path,q.deadline_at,q.preset_slug,q.preset_version
FROM queued q LEFT JOIN occupied o USING (tenant_id)
ORDER BY q.position+COALESCE(o.slots,0),q.priority DESC,q.created_at,q.id LIMIT $4";

/// Apply PAMWS tenant order with each preceding selection counted as an
/// occupied slot. This lets a single batch distribute free workers across tenants.
/// Both `active` and `backed_off` jobs are excluded from candidate selection, while
/// only `active` worker jobs count toward occupied tenant slots.
pub async fn dispatch_candidates(
    pool: &PgPool,
    node: &str,
    active: &[Uuid],
    backed_off: &[Uuid],
    slots: i64,
) -> Result<Vec<QueueEntry>, DbError> {
    Ok(sqlx::query_as(DISPATCH_CANDIDATES_SQL)
        .bind(node)
        .bind(active)
        .bind(backed_off)
        .bind(slots)
        .fetch_all(pool)
        .await?)
}

pub async fn claim_job_for_ingest(
    pool: &PgPool,
    id: JobId,
    node: &str,
    owner: &str,
    expected_generation: i64,
) -> Result<i64, DbError> {
    claim_job_for_ingest_with_timeout(pool, id, node, owner, expected_generation, None).await
}

pub async fn claim_job_for_ingest_with_timeout(
    pool: &PgPool,
    id: JobId,
    node: &str,
    owner: &str,
    expected_generation: i64,
    queue_wait_secs: Option<i64>,
) -> Result<i64, DbError> {
    let mut tx = begin(pool).await?;
    let job = lock(&mut tx, id, true).await?;
    job.check_claim(node, owner, expected_generation, false)?;
    if job.status != "QUEUED" {
        return Err(DbError::LeaseLost);
    }
    let sql = "UPDATE execution_jobs SET status='INGESTING',owner_instance=$2,
        job_generation=job_generation+1,ingest_started_at=COALESCE(ingest_started_at,clock_timestamp())
        WHERE id=$1 AND job_generation=$3 AND clock_timestamp()<deadline_at
        AND ($4::bigint IS NULL OR clock_timestamp()<created_at+make_interval(secs=>($4::bigint)::double precision))
        RETURNING job_generation";
    let generation = sqlx::query_scalar(sql)
        .bind(id.0)
        .bind(owner)
        .bind(expected_generation)
        .bind(queue_wait_secs)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::DeadlineExceeded)?;
    tx.commit().await?;
    Ok(generation)
}

#[derive(Clone, Debug)]
pub struct Attempt {
    pub id: AttemptId,
    pub number: i32,
    pub route_name: String,
    pub resolved_model: String,
    pub resolved_effort: Option<agenthub_core::models::ReasoningEffort>,
}

pub(crate) async fn ensure_no_inflight(tx: &mut Tx<'_>, job: JobId) -> Result<(), DbError> {
    let busy: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM execution_attempts WHERE job_id=$1 AND status='RUNNING')
        OR EXISTS(SELECT FROM account_leases WHERE job_id=$1 AND state IN ('ACTIVE','RECLAIMING'))",
    )
    .bind(job.0)
    .fetch_one(&mut **tx)
    .await?;
    if busy {
        return Err(DbError::LeaseConflict);
    }
    Ok(())
}

pub async fn claim_job_for_http_fallback(
    pool: &PgPool,
    id: JobId,
    node: &str,
    owner: &str,
    generation: i64,
    attempt: &Attempt,
) -> Result<i64, DbError> {
    let mut tx = begin(pool).await?;
    lock(&mut tx, id, true)
        .await?
        .check_claim(node, owner, generation, true)?;
    ensure_no_inflight(&mut tx, id).await?;
    let generation = sqlx::query_scalar(
        "UPDATE execution_jobs SET status='RUNNING',owner_instance=$2,
        job_generation=job_generation+1,pinned_account_id=NULL WHERE id=$1 AND job_generation=$3 AND requested_account_id IS NULL AND failover_policy='pool_then_http'
        AND clock_timestamp()<deadline_at RETURNING job_generation",
    )
    .bind(id.0)
    .bind(owner)
    .bind(generation)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(DbError::DeadlineExceeded)?;
    let sql = "INSERT INTO execution_attempts(id,job_id,attempt_number,route_tier,route_name,resolved_model)
        VALUES($1,$2,$3,'http_fallback',$4,$5)";
    sqlx::query(sql)
        .bind(attempt.id.0)
        .bind(id.0)
        .bind(attempt.number)
        .bind(&attempt.route_name)
        .bind(&attempt.resolved_model)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(generation)
}

pub async fn mark_http_attempt_dispatched(
    pool: &PgPool,
    id: JobId,
    owner: &str,
    generation: i64,
    attempt: AttemptId,
) -> Result<(), DbError> {
    let mut tx = begin(pool).await?;
    let job = lock(&mut tx, id, false).await?;
    job.check_claim(&job.node_id, owner, generation, true)?;
    let updated = sqlx::query(
        "UPDATE execution_attempts SET dispatched_at=clock_timestamp() FROM execution_jobs j
        WHERE execution_attempts.id=$1 AND job_id=j.id AND j.id=$2 AND j.status IN ('RUNNING','REPAIRING')
        AND route_tier='http_fallback' AND execution_attempts.status='RUNNING'
        AND dispatched_at IS NULL AND clock_timestamp()<j.deadline_at",
    )
    .bind(attempt.0)
    .bind(id.0)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if updated == 0 {
        return Err(DbError::LeaseLost);
    }
    tx.commit().await?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub enum CancelOutcome {
    Cancelled,
    Requested,
    AlreadyTerminal,
}

pub async fn request_cancel(
    pool: &PgPool,
    tenant: TenantId,
    id: JobId,
) -> Result<CancelOutcome, DbError> {
    let mut tx = begin(pool).await?;
    let job = lock(&mut tx, id, false).await?;
    if job.tenant_id != tenant.0 {
        return Err(DbError::NotFound);
    }
    let outcome = if job.terminal() {
        CancelOutcome::AlreadyTerminal
    } else if job.status == "QUEUED" {
        sqlx::query(
            "UPDATE execution_jobs SET status='CANCELLED',cancel_requested_at=clock_timestamp(),
            finished_at=clock_timestamp() WHERE id=$1 AND status='QUEUED'",
        )
        .bind(id.0)
        .execute(&mut *tx)
        .await?;
        outbox::enqueue(&mut tx, tenant.0, id.0, "CANCELLED").await?;
        notify_event(&mut tx, "finished", id.0).await?;
        CancelOutcome::Cancelled
    } else {
        let sql = "UPDATE execution_jobs SET cancel_requested_at=COALESCE(cancel_requested_at,clock_timestamp())
            WHERE id=$1";
        sqlx::query(sql).bind(id.0).execute(&mut *tx).await?;
        notify_event(&mut tx, "cancel", id.0).await?;
        CancelOutcome::Requested
    };
    tx.commit().await?;
    Ok(outcome)
}

/// Reconcile an ingest worker once its node supervisor confirms the process tree is empty.
pub async fn recover_ingest(
    pool: &PgPool,
    id: JobId,
    node: &str,
    owner: &str,
    generation: i64,
) -> Result<bool, DbError> {
    let mut tx = begin(pool).await?;
    let job = lock(&mut tx, id, false).await?;
    if job.node_id != node
        || job.status != "INGESTING"
        || job.owner_instance.as_deref() != Some(owner)
        || job.job_generation != generation
    {
        return Ok(false);
    }
    let sql = "WITH recovery AS (SELECT CASE WHEN cancel_requested_at IS NOT NULL
        THEN 'CANCELLED' WHEN clock_timestamp()>=deadline_at THEN 'FAILED' ELSE 'QUEUED' END AS status
        FROM execution_jobs WHERE id=$1)
        UPDATE execution_jobs j SET owner_instance=NULL,job_generation=job_generation+1,status=r.status,
        snapshot_dir=NULL,snapshot_sha256=NULL,
        error_code=CASE WHEN r.status='FAILED' THEN 'timeout' END,
        finished_at=CASE WHEN r.status<>'QUEUED' THEN clock_timestamp() END FROM recovery r WHERE j.id=$1 RETURNING j.status";
    let status: String = sqlx::query_scalar(sql)
        .bind(id.0)
        .fetch_one(&mut *tx)
        .await?;
    if status != "QUEUED" {
        outbox::enqueue(&mut tx, job.tenant_id, id.0, &status).await?;
        notify_event(&mut tx, "finished", id.0).await?;
    } else {
        notify_event(&mut tx, "updated", id.0).await?;
    }
    tx.commit().await?;
    Ok(true)
}

/// Tenant-scoped metadata for idempotent replay, status polling and result retrieval.
#[derive(FromRow, Debug)]
pub struct JobRecord {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub node_id: String,
    pub status: String,
    pub owner_instance: Option<String>,
    pub job_generation: i64,
    pub request_manifest_path: String,
    pub snapshot_dir: Option<String>,
    pub snapshot_sha256: Option<String>,
    pub winning_attempt_id: Option<Uuid>,
    pub result_artifact_path: Option<String>,
    pub artifact_purged_at: Option<DateTime<Utc>>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub total_cost_usd: rust_decimal::Decimal,
    pub deadline_at: DateTime<Utc>,
    pub cancel_requested_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
}

pub async fn get(pool: &PgPool, tenant: TenantId, id: JobId) -> Result<Option<JobRecord>, DbError> {
    Ok(
        sqlx::query_as("SELECT * FROM execution_jobs WHERE tenant_id=$1 AND id=$2")
            .bind(tenant.0)
            .bind(id.0)
            .fetch_optional(pool)
            .await?,
    )
}

pub async fn find_by_idempotency_key(
    pool: &PgPool,
    tenant: TenantId,
    key: &str,
) -> Result<Option<(Uuid, String)>, DbError> {
    Ok(sqlx::query_as(
        "SELECT id,request_sha256 FROM execution_jobs WHERE tenant_id=$1 AND idempotency_key=$2",
    )
    .bind(tenant.0)
    .bind(key)
    .fetch_optional(pool)
    .await?)
}

pub async fn load_terminal_receipt(
    pool: &PgPool,
    tenant: TenantId,
    id: JobId,
) -> Result<Option<serde_json::Value>, DbError> {
    Ok(sqlx::query_scalar("SELECT jsonb_build_object(
        'schema_version','1.0','job_id',j.id,'idempotency_key',j.idempotency_key,'request_sha256',j.request_sha256,
        'status',j.status,'actual_account_id',w.account_id,'provider',coalesce(c.provider,CASE WHEN w.route_tier='http_fallback' THEN 'openai_compatible' END),
        'resolved_route',w.route_name,'requested_model',coalesce(j.requested_model,w.resolved_model,'pool/auto'),
        'reported_model',w.reported_model,'requested_effort',j.requested_effort,
        'billing_mode',CASE WHEN w.route_tier='http_fallback' OR p.kind='api' THEN 'metered_api' ELSE 'subscription_quota' END,
        'cost_confirmed',j.status <> 'UNKNOWN_OUTCOME' AND NOT EXISTS(SELECT FROM execution_attempts
        WHERE job_id=j.id AND route_tier='http_fallback' AND dispatched_at IS NOT NULL AND NOT api_cost_confirmed),
        'total_cost_usd',j.total_cost_usd::text,'usage',jsonb_build_object('input_tokens',j.total_input_tokens,
        'cached_read_tokens',j.total_cached_tokens,'output_tokens',j.total_output_tokens,'reasoning_tokens',a.reasoning_tokens,
        'tool_calls_count',w.tool_calls_count,'read_attachment_ids',w.read_attachment_ids),
        'result_sha256',j.result_sha256,'error_code',j.error_code,'created_at',j.created_at,'finished_at',j.finished_at,'attempts',a.attempts)
        FROM execution_jobs j LEFT JOIN LATERAL (SELECT * FROM execution_attempts WHERE job_id=j.id
        ORDER BY (id = j.winning_attempt_id) DESC NULLS LAST, (status = 'SUCCEEDED') DESC, attempt_number DESC LIMIT 1) w ON true LEFT JOIN accounts c ON c.id=w.account_id
        LEFT JOIN accounts p ON p.id=j.requested_account_id
        CROSS JOIN LATERAL (SELECT coalesce(sum(reasoning_tokens),0) reasoning_tokens,
        coalesce(jsonb_agg(jsonb_build_object('attempt_id',id,'attempt_number',attempt_number,'call_index',call_index,'is_repair',is_repair,
        'account_id',account_id,'dispatched_at',dispatched_at,'status',status,'error_code',error_code,'cost_usd',cost_usd::text,
        'duration_ms',duration_ms,'usage',jsonb_build_object('input_tokens',input_tokens,'cached_read_tokens',cached_read_tokens,
        'output_tokens',output_tokens,'reasoning_tokens',reasoning_tokens,
        'tool_calls_count',tool_calls_count,'read_attachment_ids',read_attachment_ids)) ORDER BY attempt_number),'[]') attempts FROM execution_attempts WHERE job_id=j.id) a
        WHERE j.id=$1 AND j.tenant_id=$2 AND j.finished_at IS NOT NULL")
        .bind(id.0).bind(tenant.0).fetch_optional(pool).await?)
}

#[cfg(test)]
mod tests {
    use super::DISPATCH_CANDIDATES_SQL;

    #[test]
    fn dispatch_candidates_sql_excludes_backed_off_without_counting_as_occupied() {
        assert!(DISPATCH_CANDIDATES_SQL.contains("id<>ALL($2) AND id<>ALL($3)"));
        assert!(DISPATCH_CANDIDATES_SQL.contains("WHERE id=ANY($2) GROUP BY tenant_id"));
        assert!(!DISPATCH_CANDIDATES_SQL.contains("ANY($3)"));
    }
}
