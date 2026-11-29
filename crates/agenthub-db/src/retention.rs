//! Filesystem cleanup is acknowledged after unlink, so a crashed cleaner can retry.
use crate::{DbError, begin, uploaded_files::UploadedFile};
use agenthub_core::config::RetentionConfig;
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

#[derive(FromRow, Debug)]
pub struct ArtifactCleanup {
    pub job_id: Uuid,
    pub upload_dir: Option<String>,
    pub snapshot_dir: Option<String>,
    pub result_artifact_path: Option<String>,
}

pub async fn expired_files(
    pool: &PgPool,
    node: &str,
    limit: i64,
) -> Result<Vec<UploadedFile>, DbError> {
    Ok(sqlx::query_as(
        "SELECT * FROM uploaded_files WHERE node_id=$1 AND expires_at<=clock_timestamp()
        AND deleted_at IS NULL ORDER BY expires_at,id LIMIT $2",
    )
    .bind(node)
    .bind(limit)
    .fetch_all(pool)
    .await?)
}

pub async fn expired_artifacts(
    pool: &PgPool,
    node: &str,
    config: &RetentionConfig,
    limit: i64,
) -> Result<Vec<ArtifactCleanup>, DbError> {
    let sql = "WITH due AS (SELECT id AS job_id,
        CASE WHEN finished_at<=clock_timestamp()-make_interval(hours=>CASE WHEN request_body_sha256 IS NOT NULL AND status='COMPLETED' THEN GREATEST($2,$3) ELSE $2 END) THEN upload_dir END AS upload_dir,
        CASE WHEN finished_at<=clock_timestamp()-make_interval(hours=>$2) THEN snapshot_dir END AS snapshot_dir,
        CASE WHEN finished_at<=clock_timestamp()-make_interval(hours=>$3) AND artifact_purged_at IS NULL
        THEN result_artifact_path END AS result_artifact_path,finished_at FROM execution_jobs WHERE node_id=$1)
        SELECT * FROM due WHERE upload_dir IS NOT NULL OR snapshot_dir IS NOT NULL OR result_artifact_path IS NOT NULL
        ORDER BY finished_at,job_id LIMIT $4";
    Ok(sqlx::query_as(sql)
        .bind(node)
        .bind(interval(config.uploads_ttl_hours)?)
        .bind(interval(config.results_ttl_hours)?)
        .bind(limit)
        .fetch_all(pool)
        .await?)
}

pub async fn acknowledge_artifacts(
    pool: &PgPool,
    node: &str,
    done: &ArtifactCleanup,
) -> Result<(), DbError> {
    let sql = "UPDATE execution_jobs SET upload_dir=CASE WHEN upload_dir=$3 THEN NULL ELSE upload_dir END,
        snapshot_dir=CASE WHEN snapshot_dir=$4 THEN NULL ELSE snapshot_dir END,
        artifact_purged_at=CASE WHEN result_artifact_path=$5 THEN COALESCE(artifact_purged_at,clock_timestamp())
        ELSE artifact_purged_at END WHERE id=$1 AND node_id=$2 AND finished_at IS NOT NULL";
    sqlx::query(sql)
        .bind(done.job_id)
        .bind(node)
        .bind(&done.upload_dir)
        .bind(&done.snapshot_dir)
        .bind(&done.result_artifact_path)
        .execute(pool)
        .await?;
    Ok(())
}

fn interval(value: u64) -> Result<i32, DbError> {
    value
        .try_into()
        .map_err(|_| DbError::Invalid("retention interval"))
}

/// Purge completed metadata in FK order. Keep undelivered events and unacknowledged files.
pub async fn purge(pool: &PgPool, config: &RetentionConfig, limit: i64) -> Result<(), DbError> {
    let mut tx = begin(pool).await?;
    sqlx::query("DELETE FROM ws_tickets WHERE expires_at<=clock_timestamp()")
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "UPDATE auth_sessions SET state='EXPIRED',finished_at=clock_timestamp() WHERE
        state IN ('STARTING','WAITING_USER','COMPLETING') AND expires_at<=clock_timestamp()",
    )
    .execute(&mut *tx)
    .await?;
    let sql = "SELECT id FROM auth_sessions s WHERE finished_at<=clock_timestamp()-make_interval(hours=>$1)
        AND NOT EXISTS(SELECT FROM account_leases WHERE auth_session_id=s.id AND state IN ('ACTIVE','RECLAIMING'))
        ORDER BY id LIMIT $2 FOR UPDATE SKIP LOCKED";
    let sessions: Vec<Uuid> = sqlx::query_scalar(sql)
        .bind(interval(config.auth_sessions_ttl_hours)?)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
    sqlx::query("DELETE FROM account_leases WHERE auth_session_id=ANY($1) AND state IN ('RELEASED','RECLAIMED')")
        .bind(&sessions).execute(&mut *tx).await?;
    sqlx::query("DELETE FROM auth_sessions WHERE id=ANY($1)")
        .bind(sessions)
        .execute(&mut *tx)
        .await?;
    let sql = "DELETE FROM webhook_outbox WHERE (status='DELIVERED' AND delivered_at<=clock_timestamp()-make_interval(days=>$1))
        OR (status IN ('DEAD_LETTER','CANCELLED') AND next_attempt_at<=clock_timestamp()-make_interval(days=>$2))";
    sqlx::query(sql)
        .bind(interval(config.webhook_delivered_ttl_days)?)
        .bind(interval(config.webhook_dead_letter_ttl_days)?)
        .execute(&mut *tx)
        .await?;
    let sql = "WITH cutoff AS (SELECT date_trunc('day',statement_timestamp(),'UTC') AS utc_day)
        SELECT j.id FROM execution_jobs j CROSS JOIN cutoff WHERE j.finished_at<=clock_timestamp()-make_interval(days=>$1)
        AND upload_dir IS NULL AND snapshot_dir IS NULL AND (result_artifact_path IS NULL OR artifact_purged_at IS NOT NULL)
        AND NOT EXISTS(SELECT FROM execution_jobs child WHERE child.previous_job_id=j.id)
        AND NOT EXISTS(SELECT FROM webhook_outbox WHERE job_id=j.id)
        AND NOT EXISTS(SELECT FROM account_leases WHERE job_id=j.id AND state IN ('ACTIVE','RECLAIMING'))
        AND NOT EXISTS(SELECT FROM execution_attempts a WHERE a.job_id=j.id AND a.api_reserved_usd IS NOT NULL
            AND (a.api_slot_release_at IS NOT NULL OR a.dispatched_at>=cutoff.utc_day
                OR a.started_at>=cutoff.utc_day OR a.finished_at>=cutoff.utc_day
                OR j.created_at>=cutoff.utc_day OR j.finished_at>=cutoff.utc_day))
        ORDER BY id LIMIT $2 FOR UPDATE SKIP LOCKED";
    let ids: Vec<Uuid> = sqlx::query_scalar(sql)
        .bind(interval(config.job_metadata_ttl_days)?)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
    for statement in [
        "UPDATE execution_jobs SET winning_attempt_id=NULL WHERE id=ANY($1)",
        "DELETE FROM attempt_usage_log WHERE job_id=ANY($1)",
        "DELETE FROM execution_attempts WHERE job_id=ANY($1)",
        "DELETE FROM account_leases WHERE job_id=ANY($1)",
        "DELETE FROM execution_jobs WHERE id=ANY($1)",
    ] {
        sqlx::query(statement).bind(&ids).execute(&mut *tx).await?;
    }
    sqlx::query(
        "DELETE FROM uploaded_files WHERE deleted_at<=clock_timestamp()-make_interval(hours=>$1)",
    )
    .bind(interval(config.files_ttl_hours)?)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}
