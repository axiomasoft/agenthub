use crate::{DbError, Tx};
use agenthub_core::{AccountId, models::AccountPolicy};
use sqlx::{PgPool, types::Json};

// Keep the SQL names used for storage separate from the domain's serde names.
const POLICY: &str = "SELECT to_jsonb(a) || jsonb_build_object(
    'account_id', a.id, 'quota_scope_id', a.default_quota_scope_id,
    'max_reasoning_effort', a.metadata->'max_reasoning_effort')
    FROM cli_accounts a WHERE a.id = $1";

pub async fn get(pool: &PgPool, id: AccountId) -> Result<AccountPolicy, DbError> {
    let policy: Json<AccountPolicy> = sqlx::query_scalar(POLICY)
        .bind(id.0)
        .fetch_optional(pool)
        .await?
        .ok_or(DbError::NotFound)?;
    Ok(policy.0)
}

pub(crate) async fn lock(tx: &mut Tx<'_>, id: AccountId) -> Result<AccountPolicy, DbError> {
    let policy: Json<AccountPolicy> =
        sqlx::query_scalar(&format!("{POLICY} FOR UPDATE SKIP LOCKED"))
            .bind(id.0)
            .fetch_optional(&mut **tx)
            .await?
            .ok_or(DbError::LeaseConflict)?;
    Ok(policy.0)
}

pub async fn create(
    pool: &PgPool,
    policy: &AccountPolicy,
    email_label: &str,
) -> Result<(), DbError> {
    // jsonb_populate_record decodes the serde enum strings using the migration's column types.
    let sql = "INSERT INTO cli_accounts (id, provider, contract_tier, email_label, node_id,
        profile_dir, secret_ref, status, owner_tenant_id, allowed_tenants, allow_shared_tenants,
        allow_auto_failover_on_429, allow_background_probe, allow_external_data_egress,
        default_quota_scope_id, allowed_models, denied_models, max_concurrency, cooldown_until, metadata)
        SELECT $1, p.provider, p.contract_tier, $2, p.node_id, p.profile_dir, p.secret_ref, p.status,
        p.owner_tenant_id, p.allowed_tenants, p.allow_shared_tenants, p.allow_auto_failover_on_429,
        p.allow_background_probe, p.allow_external_data_egress, $3, p.allowed_models, p.denied_models,
        p.max_concurrency, p.cooldown_until, jsonb_build_object('max_reasoning_effort', $4::jsonb->'max_reasoning_effort')
        FROM jsonb_populate_record(NULL::cli_accounts, $4) p";
    sqlx::query(sql)
        .bind(policy.account_id.0)
        .bind(email_label)
        .bind(&policy.quota_scope_id)
        .bind(Json(policy))
        .execute(pool)
        .await?;
    Ok(())
}
