use crate::DbError;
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
    c: &Challenge<'_>,
) -> Result<bool, DbError> {
    Ok(sqlx::query(
        "UPDATE auth_sessions SET state='WAITING_USER',auth_url=$2,user_code=$3,callback_port=$4,
        expected_state_hash=$5 WHERE id=$1 AND state='STARTING' AND clock_timestamp()<expires_at",
    )
    .bind(id.0)
    .bind(c.auth_url)
    .bind(c.user_code)
    .bind(c.callback_port)
    .bind(c.expected_state_hash)
    .execute(pool)
    .await?
    .rows_affected()
        == 1)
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
