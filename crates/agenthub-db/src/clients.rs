use crate::DbError;
use agenthub_core::TenantId;
use rust_decimal::Decimal;
use sqlx::{FromRow, PgPool, types::Json};
use uuid::Uuid;

#[derive(FromRow)]
pub struct Client {
    pub tenant_id: Uuid,
    pub key_id: String,
    pub secret_hmac: String,
    pub label: String,
    pub scopes: Json<Vec<String>>,
    pub max_concurrent_jobs: i32,
    pub max_cost_usd_per_job: Decimal,
    pub allow_external_egress: bool,
}

pub async fn create(pool: &PgPool, c: &Client) -> Result<Uuid, DbError> {
    let sql = "INSERT INTO api_clients(tenant_id,key_id,secret_hmac,label,scopes,
        max_concurrent_jobs,max_cost_usd_per_job,allow_external_egress) VALUES($1,$2,$3,$4,$5,$6,$7,$8) RETURNING id";
    Ok(sqlx::query_scalar(sql)
        .bind(c.tenant_id)
        .bind(&c.key_id)
        .bind(&c.secret_hmac)
        .bind(&c.label)
        .bind(&c.scopes)
        .bind(c.max_concurrent_jobs)
        .bind(c.max_cost_usd_per_job)
        .bind(c.allow_external_egress)
        .fetch_one(pool)
        .await?)
}

pub async fn upsert_declarative(pool: &PgPool, c: &Client) -> Result<Uuid, DbError> {
    let sql = "INSERT INTO api_clients(tenant_id,key_id,secret_hmac,label,scopes,
        max_concurrent_jobs,max_cost_usd_per_job,allow_external_egress)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8)
        ON CONFLICT (key_id) DO UPDATE SET
            tenant_id = EXCLUDED.tenant_id,
            secret_hmac = EXCLUDED.secret_hmac,
            label = EXCLUDED.label,
            scopes = EXCLUDED.scopes,
            max_concurrent_jobs = EXCLUDED.max_concurrent_jobs,
            max_cost_usd_per_job = EXCLUDED.max_cost_usd_per_job,
            allow_external_egress = EXCLUDED.allow_external_egress
        WHERE api_clients.revoked_at IS NULL
        RETURNING id";
    sqlx::query_scalar(sql)
        .bind(c.tenant_id)
        .bind(&c.key_id)
        .bind(&c.secret_hmac)
        .bind(&c.label)
        .bind(&c.scopes)
        .bind(c.max_concurrent_jobs)
        .bind(c.max_cost_usd_per_job)
        .bind(c.allow_external_egress)
        .fetch_optional(pool)
        .await?
        .ok_or(DbError::Invalid("declarative api_client key_id is revoked"))
}
pub async fn active_by_key(pool: &PgPool, key_id: &str) -> Result<Option<Client>, DbError> {
    Ok(
        sqlx::query_as("SELECT * FROM api_clients WHERE key_id=$1 AND revoked_at IS NULL")
            .bind(key_id)
            .fetch_optional(pool)
            .await?,
    )
}
pub async fn revoke(pool: &PgPool, tenant: TenantId, id: Uuid) -> Result<bool, DbError> {
    Ok(sqlx::query("UPDATE api_clients SET revoked_at=clock_timestamp() WHERE id=$1 AND tenant_id=$2 AND revoked_at IS NULL")
        .bind(id).bind(tenant.0).execute(pool).await?.rows_affected()==1)
}
