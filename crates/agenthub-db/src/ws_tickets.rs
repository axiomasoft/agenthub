use crate::{DbError, begin};
use agenthub_core::AuthSessionId;
use chrono::{DateTime, Utc};
use sqlx::PgPool;
use uuid::Uuid;

pub async fn issue(
    pool: &PgPool,
    token_hash: &str,
    admin: &str,
    session: AuthSessionId,
    expires: DateTime<Utc>,
) -> Result<Uuid, DbError> {
    Ok(sqlx::query_scalar(
        "INSERT INTO ws_tickets(token_hash,admin_user,auth_session_id,expires_at)
        VALUES($1,$2,$3,$4) RETURNING id",
    )
    .bind(token_hash)
    .bind(admin)
    .bind(session.0)
    .bind(expires)
    .fetch_one(pool)
    .await?)
}

pub async fn redeem_ticket_once(
    pool: &PgPool,
    hash: &str,
    admin: &str,
    session: AuthSessionId,
) -> Result<Option<Uuid>, DbError> {
    let mut tx = begin(pool).await?;
    sqlx::query("SELECT id FROM ws_tickets WHERE token_hash=$1 AND admin_user=$2 AND auth_session_id=$3 AND redeemed_at IS NULL FOR UPDATE")
        .bind(hash).bind(admin).bind(session.0).execute(&mut *tx).await?;
    let sql = "UPDATE ws_tickets SET redeemed_at=clock_timestamp() WHERE token_hash=$1
        AND admin_user=$2 AND auth_session_id=$3 AND redeemed_at IS NULL AND expires_at>clock_timestamp() RETURNING id";
    let id = sqlx::query_scalar(sql)
        .bind(hash)
        .bind(admin)
        .bind(session.0)
        .fetch_optional(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(id)
}
