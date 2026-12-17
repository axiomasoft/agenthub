use crate::DbError;
use agenthub_core::{
    AccountId, TenantId,
    config::HttpPricing,
    eligibility::{PolicyDenyReason, check_model_effort},
    models::{
        CatalogQuotaSummary, CatalogTarget, ProviderModel, QuotaWindowSummary, ReasoningEffort,
    },
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgPool, types::Json};
use std::collections::{BTreeSet, HashMap};
use uuid::Uuid;

// Explicit projection shared by admission and dispatch. The view's tenant ACL is private.
const TARGET: &str = "SELECT e.account_id, 'cli' AS kind, e.provider, e.label, e.model_id,
    e.display_name, e.allowed_efforts, e.default_effort, e.capabilities, e.pricing,
    e.sort_order, e.quota_group, 'subscription_quota' AS billing_mode,
    CASE a.contract_tier
        WHEN 'personal_subscription' THEN 'subscription_pro'
        WHEN 'workspace_enterprise' THEN 'subscription_team'
        WHEN 'api_key_paid' THEN 'paid_standard'
        WHEN 'local_self_hosted' THEN 'subscription_enterprise'
        ELSE NULL
    END AS billing_tier,
    e.availability, e.cooldown_until
    FROM effective_account_models e
    JOIN accounts a ON a.id = e.account_id";
const API_TARGET: &str = "SELECT e.account_id, 'api' AS kind, e.provider, e.label, e.model_id,
    e.display_name, e.allowed_efforts, e.default_effort, e.capabilities, e.pricing,
    e.sort_order, e.quota_group, 'metered_api' AS billing_mode,
    CASE a.contract_tier
        WHEN 'personal_subscription' THEN 'subscription_pro'
        WHEN 'workspace_enterprise' THEN 'subscription_team'
        WHEN 'api_key_paid' THEN 'paid_standard'
        WHEN 'local_self_hosted' THEN 'paid_standard'
        ELSE NULL
    END AS billing_tier,
    e.availability, e.cooldown_until
    FROM effective_api_models e
    JOIN accounts a ON a.id = e.account_id";

#[derive(FromRow)]
struct QuotaWindowRow {
    account_id: Uuid,
    model_group: String,
    window_seconds: i32,
    window_state: String,
    provider_reported_used: f64,
    estimated_delta: f64,
    resets_at: Option<DateTime<Utc>>,
    last_probed_at: Option<DateTime<Utc>>,
}

#[derive(FromRow)]
struct CliConcurrencyRow {
    id: Uuid,
    active_inflight: i64,
    max_concurrency: i64,
}

#[derive(FromRow)]
struct ApiQuotaRow {
    account_id: Uuid,
    active_inflight: i64,
    max_concurrency: i64,
    daily_budget_limit_usd: Option<Decimal>,
    daily_budget_used_usd: Decimal,
}

pub async fn list_tenant_catalog(
    pool: &PgPool,
    tenant: TenantId,
    node: &str,
) -> Result<(i64, Vec<CatalogTarget>), DbError> {
    let sql = format!("SELECT revision, COALESCE((SELECT jsonb_agg(to_jsonb(t) - 'sort_order' ORDER BY t.label,t.sort_order,t.model_id,t.account_id) FROM
        ({TARGET} WHERE e.node_id=$2 AND (e.owner_tenant_id=$1 OR e.allowed_tenants ? ($1::uuid)::text OR e.shared)
        UNION ALL {API_TARGET} WHERE e.owner_tenant_id=$1 OR e.allowed_tenants ? ($1::uuid)::text OR e.shared) t),'[]') FROM catalog_state WHERE id=1");
    let (revision, Json(mut targets)): (i64, Json<Vec<CatalogTarget>>) = sqlx::query_as(&sql)
        .bind(tenant.0)
        .bind(node)
        .fetch_one(pool)
        .await?;
    populate_quota_summaries(pool, &mut targets).await?;
    Ok((revision, targets))
}

async fn populate_quota_summaries(
    pool: &PgPool,
    targets: &mut [CatalogTarget],
) -> Result<(), DbError> {
    if targets.is_empty() {
        return Ok(());
    }
    let cli_ids: Vec<Uuid> = targets
        .iter()
        .filter(|t| t.kind == "cli")
        .map(|t| t.account_id.0)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let api_ids: Vec<Uuid> = targets
        .iter()
        .filter(|t| t.kind == "api")
        .map(|t| t.account_id.0)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    let mut windows_by_scope: HashMap<(Uuid, String), Vec<QuotaWindowRow>> = HashMap::new();
    let mut cli_concurrency: HashMap<Uuid, (i64, i64)> = HashMap::new();
    if !cli_ids.is_empty() {
        let rows: Vec<QuotaWindowRow> = sqlx::query_as(
            "SELECT account_id, model_group, window_seconds, window_state,
                    provider_reported_used, estimated_delta, resets_at, last_probed_at
             FROM account_quota_windows
             WHERE account_id = ANY($1)
             ORDER BY account_id, model_group, window_seconds",
        )
        .bind(&cli_ids)
        .fetch_all(pool)
        .await?;
        for row in rows {
            windows_by_scope
                .entry((row.account_id, row.model_group.clone()))
                .or_default()
                .push(row);
        }

        let conc_rows: Vec<CliConcurrencyRow> = sqlx::query_as(
            "SELECT c.id,
                    COALESCE(l.active, 0)::bigint AS active_inflight,
                    c.max_concurrency::bigint AS max_concurrency
             FROM cli_accounts c
             LEFT JOIN (
                 SELECT account_id, count(*)::bigint AS active
                 FROM account_leases
                 WHERE state IN ('ACTIVE', 'RECLAIMING')
                 GROUP BY account_id
             ) l ON l.account_id = c.id
             WHERE c.id = ANY($1)",
        )
        .bind(&cli_ids)
        .fetch_all(pool)
        .await?;
        for row in conc_rows {
            cli_concurrency.insert(row.id, (row.active_inflight, row.max_concurrency));
        }
    }

    let mut api_quotas: HashMap<Uuid, ApiQuotaRow> = HashMap::new();
    if !api_ids.is_empty() {
        let rows: Vec<ApiQuotaRow> = sqlx::query_as(
            "SELECT a.account_id,
                    a.active_inflight::bigint AS active_inflight,
                    a.max_concurrency::bigint AS max_concurrency,
                    a.daily_budget_usd AS daily_budget_limit_usd,
                    COALESCE((
                        SELECT sum(CASE WHEN ea.api_cost_confirmed THEN ea.cost_usd
                                        ELSE greatest(ea.api_reserved_usd, ea.cost_usd) END)
                        FROM execution_attempts ea
                        WHERE ea.account_id = a.account_id
                          AND ea.api_reserved_usd IS NOT NULL
                          AND ea.dispatched_at >= date_trunc('day', clock_timestamp(), 'UTC')
                    ), 0) AS daily_budget_used_usd
             FROM api_accounts a
             WHERE a.account_id = ANY($1)",
        )
        .bind(&api_ids)
        .fetch_all(pool)
        .await?;
        for row in rows {
            api_quotas.insert(row.account_id, row);
        }
    }

    for target in targets {
        if target.kind == "api" {
            let Some(row) = api_quotas.get(&target.account_id.0) else {
                continue;
            };
            target.quota_summary = Some(CatalogQuotaSummary {
                window_5h: None,
                window_7d: None,
                extra_windows: Vec::new(),
                daily_budget_used_usd: Some(row.daily_budget_used_usd.round_dp(6).normalize()),
                daily_budget_limit_usd: row.daily_budget_limit_usd.map(|d| d.normalize()),
                active_inflight: row.active_inflight,
                max_concurrency: row.max_concurrency,
                probed_at: None,
            });
            continue;
        }

        let (active_inflight, max_concurrency) = cli_concurrency
            .get(&target.account_id.0)
            .copied()
            .unwrap_or((i64::from(target.availability == "busy"), 1));
        let mut window_5h = None;
        let mut window_7d = None;
        let mut extra_windows = Vec::new();
        let mut probed_at: Option<DateTime<Utc>> = None;

        if let Some(rows) = windows_by_scope.get(&(target.account_id.0, target.quota_group.clone()))
        {
            for row in rows {
                if let Some(ts) = row.last_probed_at {
                    probed_at = Some(probed_at.map_or(ts, |prev| prev.max(ts)));
                }
                let used = (row.provider_reported_used + row.estimated_delta).clamp(0.0, 1.0);
                let summary = QuotaWindowSummary {
                    window_seconds: row.window_seconds,
                    used_ratio: used,
                    remaining_ratio: (1.0 - used).clamp(0.0, 1.0),
                    resets_at: row.resets_at,
                    window_state: row.window_state.clone(),
                };
                match row.window_seconds {
                    18_000 => window_5h = Some(summary),
                    604_800 => window_7d = Some(summary),
                    _ => extra_windows.push(summary),
                }
            }
        }

        target.quota_summary = Some(CatalogQuotaSummary {
            window_5h,
            window_7d,
            extra_windows,
            daily_budget_used_usd: None,
            daily_budget_limit_usd: None,
            active_inflight,
            max_concurrency,
            probed_at,
        });
    }
    Ok(())
}

pub async fn resolve_model_for_account(
    pool: &PgPool,
    account: AccountId,
    model: &str,
    effort: Option<ReasoningEffort>,
) -> Result<CatalogTarget, DbError> {
    if agenthub_core::models::is_banned_model_id(model) {
        return Err(DbError::Ineligible(PolicyDenyReason::ModelDenied(
            model.to_owned(),
        )));
    }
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
        || agenthub_core::models::is_banned_model_id(&model.model_id)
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

    #[tokio::test]
    async fn put_model_rejects_banned_models()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        use agenthub_core::models::{ModelCapabilities, ProviderModel, SchemaMode};

        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/nonexistent")?;
        pool.close().await;
        for bad_id in [
            "gemini-4-argon",
            "models/gemini-4-argon",
            "gpt-6.2-sol-latest",
            "gpt-6.2-sol-healthcare",
            "gpt-6.2-sol-cyber",
        ] {
            let model = ProviderModel {
                provider: "gemini".into(),
                model_id: bad_id.into(),
                display_name: "Banned".into(),
                allowed_efforts: vec![],
                default_effort: None,
                capabilities: ModelCapabilities {
                    schema_mode: SchemaMode::NativeInline,
                    max_native_schema_bytes: None,
                    fallback_schema_mode: None,
                    normalized_files: true,
                    supports_attachments: true,
                    raw_pdf_vision: false,
                    enforces_output_token_cap: true,
                    context_window_tokens: Some(100_000),
                    max_output_tokens: Some(8_192),
                },
                pricing: Some(json!({
                    "currency": "USD",
                    "input_per_million_usd": "1.00",
                    "cached_input_per_million_usd": "0.10",
                    "output_per_million_usd": "2.00"
                })),
                quota_group: "gemini".into(),
                enabled: true,
                sort_order: 10,
            };
            let err = super::put_model(&pool, &model).await;
            assert!(
                matches!(err, Err(crate::DbError::Invalid(_))),
                "expected put_model to reject {bad_id}, got: {err:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn seed_migration_enables_exact_six_2026_metered_api_models_and_20m_slot_hold() {
        let m6 = include_str!("../../../migrations/0006_provider_models_and_policy.sql");
        assert!(
            m6.contains("'openai', 'gpt-6.1-sol'") && m6.contains("'openai', false, 30"),
            "gpt-6.1-sol must be disabled as A/B reserve for openai in 0006"
        );
        for enabled_api in [
            "('openai', 'gpt-6-luna'",
            "('openai', 'gpt-6.1-terra'",
            "('openai', 'gpt-6.2-sol'",
            "('openai', 'gpt-6.2-astra'",
            "('gemini', 'gemini-4-hydrogen'",
            "('gemini', 'gemini-4-neon'",
        ] {
            assert!(m6.contains(enabled_api), "missing {enabled_api}");
        }
        let m7 = include_str!("../../../migrations/0007_api_accounts.sql");
        assert!(
            m7.contains("clock_timestamp() + interval '20 minutes'"),
            "UNKNOWN_OUTCOME API slot hold must be 20 minutes"
        );
    }
}
