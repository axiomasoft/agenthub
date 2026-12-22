use crate::{DbError, Tx, begin};
use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

pub const WEBHOOK_OUTBOX_CHANNEL: &str = "webhook_outbox_ready";

pub(crate) async fn enqueue(
    tx: &mut Tx<'_>,
    tenant: Uuid,
    job: Uuid,
    status: &str,
) -> Result<(), DbError> {
    let sql = "WITH events AS MATERIALIZED (SELECT gen_random_uuid() eid,id FROM webhook_endpoints
        WHERE tenant_id=$1 AND enabled)
        INSERT INTO webhook_outbox(event_id,endpoint_id,tenant_id,job_id,event_type,payload)
        SELECT eid,id,$1,$2,'job.'||lower($3),jsonb_build_object('event_id',eid,'job_id',$2::uuid,'status',$3::text)
        FROM events";
    let inserted = sqlx::query(sql)
        .bind(tenant)
        .bind(job)
        .bind(status)
        .execute(&mut **tx)
        .await?;
    if inserted.rows_affected() > 0 {
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(WEBHOOK_OUTBOX_CHANNEL)
            .bind(job.to_string())
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

#[derive(Debug, FromRow)]
pub struct Delivery {
    pub event_id: Uuid,
    pub endpoint_id: Uuid,
    pub tenant_id: Uuid,
    pub job_id: Uuid,
    pub event_type: String,
    pub payload: Value,
    pub attempts: i32,
    pub claimed_by: String,
    pub claim_expires_at: DateTime<Utc>,
    pub url: String,
    pub connection_id: String,
    pub signing_secret_ref: String,
}

pub async fn claim_pending_batch(
    pool: &PgPool,
    limit: i64,
    worker: &str,
    ttl_secs: i32,
) -> Result<Vec<Delivery>, DbError> {
    if ttl_secs <= 0 || limit < 1 {
        return Err(DbError::Invalid("claim TTL or batch size"));
    }
    let mut tx = begin(pool).await?;
    let sql = "WITH batch AS (SELECT o.event_id,e.url,e.connection_id,e.signing_secret_ref FROM webhook_outbox o
        JOIN webhook_endpoints e ON e.id=o.endpoint_id WHERE
        ((o.status='PENDING' AND o.next_attempt_at<=clock_timestamp()) OR
        (o.status='DELIVERING' AND o.claim_expires_at<=clock_timestamp())) ORDER BY o.next_attempt_at,o.event_id
        LIMIT $1 FOR UPDATE OF o SKIP LOCKED)
        UPDATE webhook_outbox o SET status='DELIVERING',attempts=o.attempts+1,claimed_by=$2,
        claim_expires_at=clock_timestamp()+make_interval(secs=>$3::int) FROM batch WHERE o.event_id=batch.event_id
        RETURNING o.*,batch.url,batch.connection_id,batch.signing_secret_ref";
    let batch = sqlx::query_as(sql)
        .bind(limit)
        .bind(worker)
        .bind(ttl_secs)
        .fetch_all(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(batch)
}

pub async fn delivery_window(
    pool: &PgPool,
    d: &Delivery,
) -> Result<Option<(bool, i64, i64)>, DbError> {
    Ok(sqlx::query_as(
        "WITH measured AS (SELECT clock_timestamp() AS now)
        SELECT e.enabled,floor(EXTRACT(EPOCH FROM measured.now))::bigint,
            floor(EXTRACT(EPOCH FROM o.claim_expires_at-measured.now)*1000)::bigint
        FROM webhook_outbox o JOIN webhook_endpoints e ON e.id=o.endpoint_id, measured
        WHERE o.event_id=$1 AND o.claimed_by=$2 AND o.attempts=$3
          AND o.status='DELIVERING' AND o.claim_expires_at>measured.now",
    )
    .bind(d.event_id)
    .bind(&d.claimed_by)
    .bind(d.attempts)
    .fetch_optional(pool)
    .await?)
}

pub enum DeliveryResult<'a> {
    Cancelled,
    Delivered(i32),
    Retry {
        delay_secs: i32,
        http_status: Option<i32>,
        error: &'a str,
    },
    DeadLetter {
        http_status: Option<i32>,
        error: &'a str,
    },
}

pub async fn finish_delivery(
    pool: &PgPool,
    d: &Delivery,
    result: DeliveryResult<'_>,
) -> Result<bool, DbError> {
    let (status, http, error, retry) = match result {
        DeliveryResult::Cancelled => ("CANCELLED", None, Some("endpoint_disabled"), None),
        DeliveryResult::Delivered(code) => ("DELIVERED", Some(code), None, None),
        DeliveryResult::Retry {
            delay_secs,
            http_status,
            error,
        } => ("PENDING", http_status, Some(error), Some(delay_secs)),
        DeliveryResult::DeadLetter { http_status, error } => {
            ("DEAD_LETTER", http_status, Some(error), None)
        }
    };
    let mut tx = begin(pool).await?;
    sqlx::query("SELECT event_id FROM webhook_outbox WHERE event_id=$1 FOR UPDATE")
        .bind(d.event_id)
        .execute(&mut *tx)
        .await?;
    let sql = "UPDATE webhook_outbox SET status=$4,last_http_status=$5,last_error=$6,
        next_attempt_at=clock_timestamp()+make_interval(secs=>COALESCE($7::int,0)),delivered_at=CASE WHEN $4='DELIVERED' THEN clock_timestamp() END,
        claimed_by=NULL,claim_expires_at=NULL WHERE event_id=$1 AND claimed_by=$2 AND attempts=$3
        AND status='DELIVERING' AND clock_timestamp()<claim_expires_at";
    let count = sqlx::query(sql)
        .bind(d.event_id)
        .bind(&d.claimed_by)
        .bind(d.attempts)
        .bind(status)
        .bind(http)
        .bind(error)
        .bind(retry)
        .execute(&mut *tx)
        .await?
        .rows_affected();
    tx.commit().await?;
    Ok(count == 1)
}

pub async fn register_endpoint(
    pool: &PgPool,
    tenant: agenthub_core::TenantId,
    url: &str,
    signing_secret_ref: &str,
) -> Result<Uuid, DbError> {
    Ok(sqlx::query_scalar("INSERT INTO webhook_endpoints(tenant_id,url,signing_secret_ref) VALUES($1,$2,$3) RETURNING id")
        .bind(tenant.0).bind(url).bind(signing_secret_ref).fetch_one(pool).await?)
}

/// Register the endpoint and its server-generated secret in the same transaction.
pub async fn register_managed_endpoint(
    pool: &PgPool,
    tenant: agenthub_core::TenantId,
    url: &str,
    secret: &str,
) -> Result<Uuid, DbError> {
    register_bound_endpoint(pool, tenant, url, secret, "default").await
}

pub async fn register_bound_endpoint(
    pool: &PgPool,
    tenant: agenthub_core::TenantId,
    url: &str,
    secret: &str,
    connection_id: &str,
) -> Result<Uuid, DbError> {
    let id = Uuid::new_v4();
    let reference = format!("db:{id}");
    let mut tx = begin(pool).await?;
    sqlx::query(
        "INSERT INTO webhook_endpoints(id,tenant_id,url,signing_secret_ref,connection_id) VALUES($1,$2,$3,$4,$5)",
    )
    .bind(id)
    .bind(tenant.0)
    .bind(url)
    .bind(reference)
    .bind(connection_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("INSERT INTO webhook_signing_secrets(endpoint_id,secret) VALUES($1,$2)")
        .bind(id)
        .bind(secret)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(id)
}

pub async fn managed_secret(pool: &PgPool, endpoint: Uuid) -> Result<Option<String>, DbError> {
    Ok(
        sqlx::query_scalar("SELECT secret FROM webhook_signing_secrets WHERE endpoint_id=$1")
            .bind(endpoint)
            .fetch_optional(pool)
            .await?,
    )
}

#[cfg(test)]
mod tests {
    #[test]
    fn migration_0002_webhook_endpoints_allows_http_and_https_schemes() {
        let sql = include_str!("../../../migrations/0002_presets_jobs_clients_outbox.sql");
        assert!(sql.contains("CHECK (url LIKE 'https://%' OR url LIKE 'http://%')"));
        assert!(!sql.contains("CHECK (url LIKE 'https://%'),"));
    }
}
