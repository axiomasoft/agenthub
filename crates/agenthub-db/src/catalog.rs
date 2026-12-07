use crate::DbError;
use agenthub_core::{
    AccountId, TenantId,
    config::HttpPricing,
    eligibility::{PolicyDenyReason, check_model_effort},
    models::{CatalogTarget, ProviderModel, ReasoningEffort},
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, types::Json};

// Explicit projection shared by admission and dispatch. The view's tenant ACL is private.
const TARGET: &str = "SELECT e.account_id, 'cli' AS kind, e.provider, e.label, e.model_id,
    e.display_name, e.allowed_efforts, e.default_effort, e.capabilities, e.pricing,
    e.sort_order, e.quota_group, 'subscription_quota' AS billing_mode, e.availability, e.cooldown_until
    FROM effective_account_models e";
const API_TARGET: &str = "SELECT e.account_id, 'api' AS kind, e.provider, e.label, e.model_id,
    e.display_name, e.allowed_efforts, e.default_effort, e.capabilities, e.pricing,
    e.sort_order, e.quota_group, 'metered_api' AS billing_mode, e.availability, e.cooldown_until
    FROM effective_api_models e";

pub async fn list_tenant_catalog(
    pool: &PgPool,
    tenant: TenantId,
    node: &str,
) -> Result<(i64, Vec<CatalogTarget>), DbError> {
    let sql = format!("SELECT revision, COALESCE((SELECT jsonb_agg(to_jsonb(t) - 'sort_order' ORDER BY t.label,t.sort_order,t.model_id,t.account_id) FROM
        ({TARGET} WHERE e.node_id=$2 AND (e.owner_tenant_id=$1 OR e.allowed_tenants ? ($1::uuid)::text OR e.shared)
        UNION ALL {API_TARGET} WHERE e.owner_tenant_id=$1 OR e.allowed_tenants ? ($1::uuid)::text OR e.shared) t),'[]') FROM catalog_state WHERE id=1");
    let (revision, Json(targets)) = sqlx::query_as(&sql)
        .bind(tenant.0)
        .bind(node)
        .fetch_one(pool)
        .await?;
    Ok((revision, targets))
}

pub async fn resolve_model_for_account(
    pool: &PgPool,
    account: AccountId,
    model: &str,
    effort: Option<ReasoningEffort>,
) -> Result<CatalogTarget, DbError> {
    let sql = format!(
        "SELECT to_jsonb(t) - 'sort_order' FROM ({TARGET} WHERE e.account_id=$1 AND e.model_id=$2 UNION ALL {API_TARGET} WHERE e.account_id=$1 AND e.model_id=$2) t"
    );
    let Json(target): Json<CatalogTarget> = sqlx::query_scalar(&sql)
        .bind(account.0)
        .bind(model)
        .fetch_optional(pool)
        .await?
        .ok_or_else(|| DbError::Ineligible(PolicyDenyReason::ModelDenied(model.to_owned())))?;
    check_model_effort(&target, model, effort).map_err(DbError::Ineligible)?;
    Ok(target)
}

pub async fn list_models(pool: &PgPool) -> Result<Vec<ProviderModel>, DbError> {
    let models = sqlx::query_scalar::<_, Json<ProviderModel>>(
        "SELECT to_jsonb(m)-'updated_at' FROM provider_models m ORDER BY provider,sort_order,model_id",
    )
    .fetch_all(pool)
    .await?;
    Ok(models.into_iter().map(|model| model.0).collect())
}

pub async fn put_model(pool: &PgPool, model: &ProviderModel) -> Result<(), DbError> {
    let pricing = model
        .pricing
        .as_ref()
        .map(|value| {
            HttpPricing::from_catalog(value).ok_or(DbError::Invalid("invalid provider model"))
        })
        .transpose()?;
    if (model.capabilities.enforces_output_token_cap
        && !matches!(
            model.provider.as_str(),
            "gemini" | "openai" | "openai_compatible"
        ))
        || model.capabilities.max_native_schema_bytes == Some(0)
        || model.capabilities.context_window_tokens == Some(0)
        || model.capabilities.max_output_tokens == Some(0)
        || model
            .capabilities
            .fallback_schema_mode
            .is_some_and(|mode| mode != agenthub_core::models::SchemaMode::PostValidate)
        || (pricing.is_some()
            && !matches!(
                model.provider.as_str(),
                "gemini" | "openai" | "openai_compatible"
            ))
        || model.model_id.trim().is_empty()
        || model.model_id.starts_with('-')
        || model.model_id.len() > 128
        || model.display_name.trim().is_empty()
        || model.display_name.len() > 128
        || model.quota_group.trim().is_empty()
        || model
            .default_effort
            .is_some_and(|e| !model.allowed_efforts.contains(&e))
        || !matches!(
            model.provider.as_str(),
            "agy" | "codex" | "claude" | "grok" | "gemini" | "openai" | "openai_compatible"
        )
    {
        return Err(DbError::Invalid("invalid provider model"));
    }
    sqlx::query("INSERT INTO provider_models(provider,model_id,display_name,allowed_efforts,default_effort,capabilities,pricing,quota_group,enabled,sort_order)
        SELECT provider,model_id,display_name,allowed_efforts,default_effort,capabilities,pricing || $2::jsonb,quota_group,enabled,sort_order
        FROM jsonb_populate_record(NULL::provider_models,$1)
        ON CONFLICT(provider,model_id) DO UPDATE SET display_name=excluded.display_name,allowed_efforts=excluded.allowed_efforts,
        default_effort=excluded.default_effort,capabilities=excluded.capabilities,pricing=excluded.pricing,quota_group=excluded.quota_group,
        enabled=excluded.enabled,sort_order=excluded.sort_order,updated_at=clock_timestamp()")
        .bind(Json(model)).bind(pricing.map(Json)).execute(pool).await?;
    Ok(())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountModelPolicy {
    pub allowed_efforts: Option<Vec<ReasoningEffort>>,
    pub enabled: bool,
}

pub async fn put_policy(
    pool: &PgPool,
    account: AccountId,
    model: &str,
    policy: &AccountModelPolicy,
) -> Result<(), DbError> {
    let updated = sqlx::query(
        "INSERT INTO account_model_policy(account_id,provider,model_id,allowed_efforts,enabled)
        SELECT a.id,a.provider,m.model_id,p.allowed_efforts,p.enabled FROM accounts a JOIN provider_models m USING(provider),
        jsonb_populate_record(NULL::account_model_policy,$3) p WHERE a.id=$1 AND m.model_id=$2
        ON CONFLICT(account_id,provider,model_id) DO UPDATE SET allowed_efforts=excluded.allowed_efforts,
        enabled=excluded.enabled,updated_at=clock_timestamp()",
    )
    .bind(account.0)
    .bind(model)
    .bind(Json(policy))
    .execute(pool)
    .await?;
    if updated.rows_affected() == 0 {
        return Err(DbError::NotFound);
    }
    Ok(())
}

pub async fn delete_model(pool: &PgPool, provider: &str, model: &str) -> Result<(), DbError> {
    sqlx::query("DELETE FROM provider_models WHERE provider=$1 AND model_id=$2")
        .bind(provider)
        .bind(model)
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn delete_policy(pool: &PgPool, account: AccountId, model: &str) -> Result<(), DbError> {
    sqlx::query("DELETE FROM account_model_policy WHERE account_id=$1 AND model_id=$2")
        .bind(account.0)
        .bind(model)
        .execute(pool)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use agenthub_core::config::HttpPricing;
    use rust_decimal::Decimal;
    use serde_json::json;

    #[test]
    fn effective_api_models_view_exports_all_v2_pricing_fields_with_original_types()
    -> Result<(), Box<dyn std::error::Error>> {
        let sql = include_str!("../../../migrations/0007_api_accounts.sql");
        let view_start = sql
            .find("CREATE VIEW effective_api_models AS")
            .ok_or("missing effective_api_models view")?;
        let view_sql = &sql[view_start..];
        assert!(view_sql.contains("jsonb_strip_nulls(jsonb_build_object("));
        for field in [
            "cache_write_30m_per_million_usd",
            "cache_write_12h_per_million_usd",
            "long_context_threshold_tokens",
            "long_context_input_multiplier",
            "long_context_output_multiplier",
        ] {
            assert!(
                view_sql.contains(&format!("'{field}', m.pricing->'{field}'")),
                "view must preserve JSON type for {field}"
            );
        }

        // Simulate the exact JSONB object projected by effective_api_models and parse via HttpPricing::from_catalog
        let projected = json!({
            "currency": "USD",
            "input_per_million_usd": "2.00",
            "cached_input_per_million_usd": "0.20",
            "output_per_million_usd": "10.00",
            "cache_write_30m_per_million_usd": "2.50",
            "cache_write_12h_per_million_usd": "4.00",
            "long_context_threshold_tokens": 272_000,
            "long_context_input_multiplier": "2.0",
            "long_context_output_multiplier": "1.5",
            "max_cost_usd": "5.000000"
        });
        let parsed = HttpPricing::from_catalog(&projected).ok_or("expected valid v2 pricing")?;
        assert_eq!(
            parsed.cache_write_30m_per_million_usd,
            Some(Decimal::new(25, 1))
        );
        assert_eq!(
            parsed.cache_write_12h_per_million_usd,
            Some(Decimal::new(4, 0))
        );
        assert_eq!(parsed.long_context_threshold_tokens, Some(272_000));
        assert_eq!(
            parsed.long_context_input_multiplier,
            Some(Decimal::new(2, 0))
        );
        assert_eq!(
            parsed.long_context_output_multiplier,
            Some(Decimal::new(15, 1))
        );
        Ok(())
    }
}
