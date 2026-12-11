use crate::DbError;
use agenthub_core::TenantId;
use chrono::{DateTime, Utc};
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

#[derive(Debug, FromRow)]
pub struct UploadedFile {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub node_id: String,
    pub purpose: String,
    pub original_filename: String,
    pub detected_format: String,
    pub storage_path: String,
    pub size_bytes: i64,
    pub sha256: String,
    pub expires_at: DateTime<Utc>,
    #[sqlx(default)]
    pub container_profile_id: Option<String>,
}

pub async fn register<'e>(db: impl sqlx::PgExecutor<'e>, f: &UploadedFile) -> Result<(), DbError> {
    if f.sha256.len() != 64 || !f.sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(DbError::Invalid("SHA-256 digest"));
    }
    sqlx::query(
        "INSERT INTO uploaded_files(id,tenant_id,node_id,purpose,original_filename,detected_format,
        storage_path,size_bytes,sha256,expires_at,container_profile_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)",
    )
    .bind(f.id)
    .bind(f.tenant_id)
    .bind(&f.node_id)
    .bind(&f.purpose)
    .bind(&f.original_filename)
    .bind(&f.detected_format)
    .bind(&f.storage_path)
    .bind(f.size_bytes)
    .bind(&f.sha256)
    .bind(f.expires_at)
    .bind(&f.container_profile_id)
    .execute(db)
    .await?;
    Ok(())
}
pub async fn lock_file(tx: &mut crate::Tx<'_>, id: Uuid, wait: bool) -> Result<bool, DbError> {
    let key = "hashtextextended($1::uuid::text, 614)";
    if wait {
        sqlx::query(&format!("SELECT pg_advisory_xact_lock({key})"))
            .bind(id)
            .execute(&mut **tx)
            .await?;
        return Ok(true);
    }
    Ok(
        sqlx::query_scalar(&format!("SELECT pg_try_advisory_xact_lock({key})"))
            .bind(id)
            .fetch_one(&mut **tx)
            .await?,
    )
}

pub async fn get(
    pool: &PgPool,
    tenant: TenantId,
    id: Uuid,
) -> Result<Option<UploadedFile>, DbError> {
    Ok(sqlx::query_as(
        "SELECT * FROM uploaded_files WHERE id=$1 AND tenant_id=$2 AND deleted_at IS NULL
        AND expires_at>clock_timestamp()",
    )
    .bind(id)
    .bind(tenant.0)
    .fetch_optional(pool)
    .await?)
}
pub async fn mark_deleted(
    pool: &PgPool,
    tenant: TenantId,
    id: Uuid,
    node: &str,
) -> Result<bool, DbError> {
    Ok(sqlx::query(
        "UPDATE uploaded_files SET deleted_at=clock_timestamp() WHERE id=$1 AND tenant_id=$2
        AND node_id=$3 AND deleted_at IS NULL",
    )
    .bind(id)
    .bind(tenant.0)
    .bind(node)
    .execute(pool)
    .await?
    .rows_affected()
        == 1)
}
