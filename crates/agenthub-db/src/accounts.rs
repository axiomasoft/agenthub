use crate::{DbError, Tx, begin};
use agenthub_core::{AccountId, models::AccountPolicy};
use sqlx::{PgPool, types::Json};
use uuid::Uuid;

// Keep the SQL names used for storage separate from the domain's serde names.
const POLICY: &str = "SELECT to_jsonb(a) || jsonb_build_object(
    'account_id', a.id, 'quota_scope_id', a.default_quota_scope_id,
    'max_reasoning_effort', a.metadata->'max_reasoning_effort')
    FROM cli_accounts a WHERE a.id = $1";

pub async fn get_by_id(pool: &PgPool, id: AccountId) -> Result<Option<AccountPolicy>, DbError> {
    let policy: Option<Json<AccountPolicy>> = sqlx::query_scalar(POLICY)
        .bind(id.0)
        .fetch_optional(pool)
        .await?;
    Ok(policy.map(|row| row.0))
}

pub async fn get(pool: &PgPool, id: AccountId) -> Result<AccountPolicy, DbError> {
    get_by_id(pool, id).await?.ok_or(DbError::NotFound)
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
    let mut conn = pool.acquire().await?;
    create_with(&mut conn, policy, email_label).await
}

async fn create_with(
    conn: &mut sqlx::PgConnection,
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
        .execute(conn)
        .await?;
    Ok(())
}

/// Insert a declarative account or update its mutable policy fields without clobbering status,
/// profile directory, or auth generation.
pub async fn upsert_declarative(
    pool: &PgPool,
    policy: &AccountPolicy,
    email_label: &str,
) -> Result<Uuid, DbError> {
    let mut tx = begin(pool).await?;
    let existing: Option<(Uuid, String, String)> = sqlx::query_as(
        "SELECT id, provider, node_id FROM cli_accounts WHERE email_label = $1 FOR UPDATE",
    )
    .bind(email_label)
    .fetch_optional(&mut *tx)
    .await?;

    let id = if let Some((existing_id, existing_provider, existing_node)) = existing {
        let wanted_provider = serde_json::to_value(policy.provider)
            .ok()
            .and_then(|v| v.as_str().map(str::to_owned))
            .ok_or(DbError::Invalid("invalid provider"))?;
        if existing_provider != wanted_provider || existing_node != policy.node_id {
            return Err(DbError::Invalid(
                "declarative account email_label conflicts with existing provider or node_id",
            ));
        }
        let sql = "UPDATE cli_accounts SET
            contract_tier = p.contract_tier,
            owner_tenant_id = p.owner_tenant_id,
            allowed_tenants = p.allowed_tenants,
            allow_shared_tenants = p.allow_shared_tenants,
            allow_auto_failover_on_429 = p.allow_auto_failover_on_429,
            allow_background_probe = p.allow_background_probe,
            allow_external_data_egress = p.allow_external_data_egress,
            default_quota_scope_id = $2,
            allowed_models = p.allowed_models,
            denied_models = p.denied_models,
            max_concurrency = p.max_concurrency,
            metadata = jsonb_set(
                COALESCE(cli_accounts.metadata, '{}'::jsonb),
                '{max_reasoning_effort}',
                COALESCE($3::jsonb->'max_reasoning_effort', 'null'::jsonb),
                true
            ),
            updated_at = clock_timestamp()
            FROM jsonb_populate_record(NULL::cli_accounts, $3) p
            WHERE cli_accounts.id = $1";
        sqlx::query(sql)
            .bind(existing_id)
            .bind(&policy.quota_scope_id)
            .bind(Json(policy))
            .execute(&mut *tx)
            .await?;
        existing_id
    } else {
        create_with(&mut tx, policy, email_label).await?;
        policy.account_id.0
    };
    tx.commit().await?;
    Ok(id)
}
