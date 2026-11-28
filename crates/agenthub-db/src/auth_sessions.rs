use crate::{DbError, Tx, begin, lease::LeaseFence};
use agenthub_core::{AccountId, AuthSessionId};
use chrono::{DateTime, Utc};
use sqlx::PgPool;

pub async fn create(
    pool: &PgPool,
    account: AccountId,
    node: &str,
    user: &str,
    flow: &str,
    expires: DateTime<Utc>,
) -> Result<AuthSessionId, DbError> {
    let id = AuthSessionId::new_v4();
    let result = sqlx::query(
        "INSERT INTO auth_sessions(id,account_id,node_id,initiated_by,flow_type,expires_at)
        SELECT $1,id,node_id,$4,$5,$6 FROM cli_accounts WHERE id=$2 AND node_id=$3
        ON CONFLICT(account_id) WHERE state IN ('STARTING','WAITING_USER','COMPLETING') DO NOTHING",
    )
    .bind(id.0)
    .bind(account.0)
    .bind(node)
    .bind(user)
    .bind(flow)
    .bind(expires)
    .execute(pool)
    .await?;
    if result.rows_affected() == 0 {
        return Err(DbError::LeaseConflict);
    }
    Ok(id)
}

pub struct Challenge<'a> {
    pub auth_url: &'a str,
    pub user_code: Option<&'a str>,
    pub callback_port: Option<i32>,
    pub expected_state_hash: Option<&'a str>,
}

pub async fn waiting_user(
    pool: &PgPool,
    id: AuthSessionId,
    f: &LeaseFence,
    c: &Challenge<'_>,
) -> Result<bool, DbError> {
    let mut tx = begin(pool).await?;
    if !lock_auth_session(&mut tx, id, f).await? {
        return Ok(false);
    }
    let changed = sqlx::query(
        "UPDATE auth_sessions s SET state='WAITING_USER',auth_url=$2,user_code=$3,callback_port=$4,
         expected_state_hash=$5 FROM account_leases l WHERE s.id=$1 AND s.state='STARTING'
         AND l.id=$6 AND clock_timestamp()<s.expires_at AND clock_timestamp()<l.expires_at",
    )
    .bind(id.0)
    .bind(c.auth_url)
    .bind(c.user_code)
    .bind(c.callback_port)
    .bind(c.expected_state_hash)
    .bind(f.lease_id.0)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(changed.rows_affected() == 1)
}
pub async fn begin_completion(pool: &PgPool, id: AuthSessionId) -> Result<bool, DbError> {
    Ok(sqlx::query(
        "UPDATE auth_sessions SET state='COMPLETING' WHERE id=$1 AND state='WAITING_USER'
        AND clock_timestamp()<expires_at",
    )
    .bind(id.0)
    .execute(pool)
    .await?
    .rows_affected()
        == 1)
}

pub async fn finish(
    pool: &PgPool,
    id: AuthSessionId,
    status: &str,
    error: Option<&str>,
) -> Result<bool, DbError> {
    if !matches!(status, "SUCCEEDED" | "FAILED" | "EXPIRED" | "CANCELLED") {
        return Err(DbError::Invalid("terminal auth status"));
    }
    Ok(sqlx::query(
        "UPDATE auth_sessions SET state=$2,error_code=$3,finished_at=clock_timestamp()
        WHERE id=$1 AND state IN ('STARTING','WAITING_USER','COMPLETING')
        AND ($2<>'SUCCEEDED' OR (state='COMPLETING' AND clock_timestamp()<expires_at))",
    )
    .bind(id.0)
    .bind(status)
    .bind(error)
    .execute(pool)
    .await?
    .rows_affected()
        == 1)
}

// Both deadlines must be checked after acquiring both row locks. A locker
// can hold either row past its deadline and roll back without changing it.
async fn lock_auth_session(
    tx: &mut Tx<'_>,
    id: AuthSessionId,
    f: &LeaseFence,
) -> Result<bool, DbError> {
    Ok(sqlx::query(
        "SELECT l.id FROM account_leases l JOIN auth_sessions s
         ON s.id=l.auth_session_id AND s.account_id=l.account_id AND s.node_id=l.node_id
         WHERE l.id=$1 AND l.owner_instance=$2 AND l.generation=$3 AND l.state='ACTIVE'
         AND l.lease_purpose IN ('login','refresh') AND s.id=$4 FOR UPDATE OF l,s",
    )
    .bind(f.lease_id.0)
    .bind(&f.owner_instance)
    .bind(f.generation)
    .bind(id.0)
    .fetch_optional(&mut **tx)
    .await?
    .is_some())
}

pub async fn consume(
    pool: &PgPool,
    id: AuthSessionId,
    node: &str,
    f: &LeaseFence,
    expected_state_hash: Option<&str>,
) -> Result<bool, DbError> {
    let mut tx = begin(pool).await?;
    if !lock_auth_session(&mut tx, id, f).await? {
        return Ok(false);
    }
    let changed = sqlx::query(
        "UPDATE auth_sessions s SET state='COMPLETING' FROM account_leases l
         WHERE s.id=$1 AND s.node_id=$2 AND s.state='WAITING_USER'
         AND s.expected_state_hash IS NOT DISTINCT FROM $3 AND l.id=$4
         AND clock_timestamp()<s.expires_at AND clock_timestamp()<l.expires_at",
    )
    .bind(id.0)
    .bind(node)
    .bind(expected_state_hash)
    .bind(f.lease_id.0)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(changed.rows_affected() == 1)
}

pub async fn finalize(
    pool: &PgPool,
    id: AuthSessionId,
    f: &LeaseFence,
    status: &str,
    verified: Option<bool>,
) -> Result<(), DbError> {
    if !matches!(status, "SUCCEEDED" | "FAILED" | "EXPIRED" | "CANCELLED")
        || (status == "SUCCEEDED") != verified.is_some()
    {
        return Err(DbError::Invalid("terminal auth outcome"));
    }
    let mut tx = begin(pool).await?;
    if !lock_auth_session(&mut tx, id, f).await? {
        return Err(DbError::LeaseLost);
    }
    let account: uuid::Uuid = sqlx::query_scalar(
        "UPDATE account_leases SET state='RELEASED',released_at=clock_timestamp()
         WHERE id=$1 AND clock_timestamp()<expires_at RETURNING account_id",
    )
    .bind(f.lease_id.0)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(DbError::LeaseLost)?;
    let changed = sqlx::query(
        "UPDATE auth_sessions SET state=$2,finished_at=clock_timestamp(),
         user_code=NULL,auth_url=NULL,expected_state_hash=NULL
         WHERE id=$1 AND state IN ('STARTING','WAITING_USER','COMPLETING')
         AND ($2<>'SUCCEEDED' OR (state='COMPLETING' AND clock_timestamp()<expires_at))",
    )
    .bind(id.0)
    .bind(status)
    .execute(&mut *tx)
    .await?;
    if changed.rows_affected() != 1 {
        return Err(DbError::LeaseLost);
    }
    if let Some(verified) = verified {
        sqlx::query(
            "UPDATE cli_accounts SET auth_generation=auth_generation+1,
             status=CASE WHEN COALESCE((metadata->>'require_verified_identity')::boolean,false)
                        AND NOT $2 THEN 'PENDING_AUTH' ELSE 'ACTIVE' END,
             metadata=metadata||jsonb_build_object('identity_verified',$2::boolean),
             updated_at=clock_timestamp() WHERE id=$1 AND status<>'DISABLED'",
        )
        .bind(account)
        .bind(verified)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}
