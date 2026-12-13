//! Metered accounts and the cross-tenant dispatch fence.
use crate::{
    DbError, begin,
    jobs::{self, Attempt},
};
use agenthub_core::{
    AccountId,
    models::{AccountStatus, JobContext, ProviderKind},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{PgPool, types::Json};
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ApiAccountSettings {
    pub label: String,
    pub adapter: ProviderKind,
    pub origin: String,
    pub secret_ref: String,
    #[serde(default = "active")]
    pub status: AccountStatus,
    pub owner_tenant_id: Option<Uuid>,
    #[serde(default)]
    pub allowed_tenants: Vec<Uuid>,
    #[serde(default)]
    pub allow_shared_tenants: bool,
    #[serde(default = "enabled")]
    pub allow_external_data_egress: bool,
    #[serde(default)]
    pub allowed_models: Vec<String>,
    #[serde(default)]
    pub denied_models: Vec<String>,
    #[serde(default = "concurrency")]
    pub max_concurrency: i32,
    #[serde(default = "timeout")]
    pub timeout_secs: u64,
    #[serde(default = "max_cost")]
    pub max_cost_usd_per_job: Decimal,
    pub daily_budget_usd: Option<Decimal>,
}

fn active() -> AccountStatus {
    AccountStatus::Active
}
fn enabled() -> bool {
    true
}
fn concurrency() -> i32 {
    8
}
fn timeout() -> u64 {
    180
}
fn max_cost() -> Decimal {
    Decimal::from(5)
}

impl ApiAccountSettings {
    fn validate(&mut self) -> Result<(), DbError> {
        if !matches!(
            self.adapter,
            ProviderKind::Gemini | ProviderKind::OpenAi | ProviderKind::OpenAiCompatible
        ) || self.label.trim().is_empty()
            || self.label.len() > 128
            || !(1..=256).contains(&self.max_concurrency)
            || !(5..=1200).contains(&self.timeout_secs)
            || !valid_limit(self.max_cost_usd_per_job)
            || self
                .daily_budget_usd
                .is_some_and(|limit| !valid_limit(limit))
        {
            return Err(DbError::Invalid("invalid API account settings"));
        }
        self.origin = parse_origin(&self.origin)?.to_string();
        validate_secret_ref(&self.secret_ref)?;
        Ok(())
    }
}

fn valid_limit(limit: Decimal) -> bool {
    limit > Decimal::ZERO && limit < Decimal::from(1_000_000) && limit.normalize().scale() <= 6
}

fn is_internal_docker_hostname(host: &str) -> bool {
    !host.is_empty()
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

pub fn parse_origin(value: &str) -> Result<url::Url, DbError> {
    let url = url::Url::parse(value).map_err(|_| DbError::Invalid("invalid API origin"))?;
    let valid_transport = match (url.scheme(), url.host()) {
        ("https", Some(url::Host::Domain(host))) => !host.is_empty(),
        ("https", Some(url::Host::Ipv4(ip))) => {
            agenthub_core::ssrf::public_ip(std::net::IpAddr::V4(ip))
        }
        ("https", Some(url::Host::Ipv6(ip))) => {
            agenthub_core::ssrf::public_ip(std::net::IpAddr::V6(ip))
        }
        ("http", Some(url::Host::Domain(host))) => is_internal_docker_hostname(host),
        ("http", Some(url::Host::Ipv4(ip))) => ip == std::net::Ipv4Addr::LOCALHOST,
        ("http", Some(url::Host::Ipv6(ip))) => ip == std::net::Ipv6Addr::LOCALHOST,
        _ => false,
    };
    if !valid_transport
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(DbError::Invalid("invalid API origin"));
    }
    Ok(url)
}

fn validate_secret_ref(value: &str) -> Result<(), DbError> {
    let valid = if let Some(name) = value.strip_prefix("env:") {
        !name.is_empty()
            && !name.starts_with(|ch: char| ch.is_ascii_digit())
            && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    } else {
        value
            .strip_prefix("file:")
            .is_some_and(|path| path.starts_with('/') && !path.contains('\0'))
    };
    if !valid {
        return Err(DbError::Invalid(
            "expected env: or absolute file: secret_ref",
        ));
    }
    Ok(())
}

const SETTINGS: &str =
    "(to_jsonb(a) || to_jsonb(h)) - ARRAY['id','kind','provider','contract_tier',
    'account_id','active_inflight','created_at','updated_at','cooldown_until']";
const PUBLIC: &str = "(to_jsonb(a) || to_jsonb(h)) - ARRAY['id','kind','secret_ref']";

async fn lock_api_account(tx: &mut crate::Tx<'_>, id: Uuid) -> Result<Option<String>, DbError> {
    Ok(
        sqlx::query_scalar("SELECT provider FROM accounts WHERE id=$1 AND kind='api' FOR UPDATE")
            .bind(id)
            .fetch_optional(&mut **tx)
            .await?,
    )
}

pub async fn list(pool: &PgPool, id: Option<Uuid>) -> Result<Vec<Value>, DbError> {
    Ok(sqlx::query_scalar(&format!(
        "SELECT {PUBLIC} FROM accounts a JOIN api_accounts h ON a.id=h.account_id
        WHERE ($1::uuid IS NULL OR a.id=$1) ORDER BY a.label"
    ))
    .bind(id)
    .fetch_all(pool)
    .await?)
}

pub async fn write(pool: &PgPool, id: Option<Uuid>, changes: Value) -> Result<Value, DbError> {
    let changes = changes
        .as_object()
        .ok_or(DbError::Invalid("expected an API account object"))?;
    let mut tx = begin(pool).await?;
    let (id, mut settings) = if let Some(id) = id {
        lock_api_account(&mut tx, id)
            .await?
            .ok_or(DbError::NotFound)?;
        let current: Value = sqlx::query_scalar(&format!(
            "SELECT {SETTINGS} FROM accounts a
            JOIN api_accounts h ON h.account_id=a.id WHERE a.id=$1 FOR UPDATE OF h"
        ))
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::NotFound)?;
        if changes
            .get("adapter")
            .is_some_and(|adapter| *adapter != current["adapter"])
        {
            return Err(DbError::Invalid("API account adapter is immutable"));
        }
        (id, current)
    } else {
        (Uuid::new_v4(), json!({}))
    };
    settings
        .as_object_mut()
        .ok_or(DbError::Invalid("invalid API account settings"))?
        .extend(changes.clone());
    let mut settings: ApiAccountSettings = serde_json::from_value(settings)
        .map_err(|_| DbError::Invalid("invalid API account settings"))?;
    settings.validate()?;
    let payload = Json(&settings);
    sqlx::query("INSERT INTO accounts (id,kind,provider,contract_tier,label,status,owner_tenant_id,
        allowed_tenants,allow_shared_tenants,allow_external_data_egress,allowed_models,denied_models)
        SELECT $1,'api',$2->>'adapter','api_key_paid',label,status,owner_tenant_id,
        allowed_tenants,allow_shared_tenants,allow_external_data_egress,allowed_models,denied_models
        FROM jsonb_populate_record(NULL::accounts,$2)
        ON CONFLICT (id) DO UPDATE SET label=excluded.label,status=excluded.status,
        owner_tenant_id=excluded.owner_tenant_id,allowed_tenants=excluded.allowed_tenants,
        allow_shared_tenants=excluded.allow_shared_tenants,allow_external_data_egress=excluded.allow_external_data_egress,
        allowed_models=excluded.allowed_models,denied_models=excluded.denied_models,updated_at=clock_timestamp()")
        .bind(id).bind(payload).execute(&mut *tx).await.map_err(|err| {
            if err.as_database_error().is_some_and(|db| {
                db.is_unique_violation() && db.constraint() == Some("accounts_label_key")
            }) {
                DbError::ApiAccountLabelConflict
            } else {
                err.into()
            }
        })?;
    sqlx::query("INSERT INTO api_accounts (account_id,adapter,origin,secret_ref,max_concurrency,timeout_secs,max_cost_usd_per_job,daily_budget_usd)
        SELECT $1,adapter,origin,secret_ref,max_concurrency,timeout_secs,max_cost_usd_per_job,daily_budget_usd
        FROM jsonb_populate_record(NULL::api_accounts,$2)
        ON CONFLICT (account_id) DO UPDATE SET origin=excluded.origin,secret_ref=excluded.secret_ref,
        max_concurrency=excluded.max_concurrency,timeout_secs=excluded.timeout_secs,max_cost_usd_per_job=excluded.max_cost_usd_per_job,
        daily_budget_usd=excluded.daily_budget_usd,updated_at=clock_timestamp()")
        .bind(id).bind(payload).execute(&mut *tx).await?;
    let value = sqlx::query_scalar(&format!(
        "SELECT {PUBLIC} FROM accounts a
        JOIN api_accounts h ON a.id=h.account_id WHERE a.id=$1"
    ))
    .bind(id)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(value)
}

pub async fn disable(pool: &PgPool, id: Uuid) -> Result<(), DbError> {
    // Accepted jobs and receipts retain this account identity.
    if sqlx::query("UPDATE accounts SET status='DISABLED',updated_at=clock_timestamp() WHERE id=$1 AND kind='api'")
        .bind(id).execute(pool).await?.rows_affected() == 0 {
        return Err(DbError::NotFound);
    }
    Ok(())
}

#[derive(Deserialize)]
pub struct ApiConnection {
    pub origin: String,
    pub secret_ref: String,
    pub timeout_secs: i32,
}

pub async fn connection(
    pool: &PgPool,
    id: AccountId,
    revision: i64,
) -> Result<ApiConnection, DbError> {
    let (actual_revision, config): (i64, Option<Json<ApiConnection>>) = sqlx::query_as(
        "SELECT c.revision, (SELECT to_jsonb(h) FROM api_accounts h JOIN accounts a ON h.account_id=a.id
        WHERE a.id=$1 AND a.status='ACTIVE' AND c.revision=$2) FROM catalog_state c WHERE id=1"
    ).bind(id.0).bind(revision).fetch_one(pool).await?;
    if actual_revision != revision {
        return Err(DbError::ApiCatalogChanged);
    }
    config
        .map(|row| row.0)
        .ok_or(DbError::ApiAccountUnavailable)
}

pub struct ApiDispatch<'a> {
    pub job: &'a JobContext,
    pub node: &'a str,
    pub owner: &'a str,
    pub generation: i64,
    pub attempt: &'a Attempt,
    pub account: AccountId,
    pub revision: i64,
    pub call_index: u8,
    pub upper_bound: Decimal,
}

/// Serialize job accounting and account capacity before issuing a physical call.
/// Catalog mutations commit their revision with the settings; a stale dispatcher
/// cannot make a new dispatch using a revoked account, old pricing or old credentials.
pub async fn dispatch(pool: &PgPool, p: &ApiDispatch<'_>) -> Result<i64, DbError> {
    let routing = &p.job.routing_policy;
    let direct = routing.requested_account_id == Some(p.account);
    let fallback = routing.requested_account_id.is_none()
        && routing.allow_paid_fallback
        && routing.failover_policy == agenthub_core::models::FailoverPolicy::PoolThenHttp;
    if !(direct || fallback)
        || !p.job.allow_external_egress
        || !routing.allow_external_egress
        || routing.requires_local_tools
        || p.upper_bound <= Decimal::ZERO
    {
        return Err(DbError::ApiAccountUnavailable);
    }
    let mut tx = begin(pool).await?;
    let locked_job = jobs::lock(&mut tx, p.job.job_id, false).await?;
    if locked_job.cancel_requested_at.is_some() {
        return Err(DbError::Cancelled);
    }
    locked_job.check_claim(p.node, p.owner, p.generation, true)?;
    if locked_job.tenant_id != p.job.tenant_id.0
        || locked_job.requested_account_id != routing.requested_account_id.map(|id| id.0)
    {
        return Err(DbError::ApiAccountUnavailable);
    }
    jobs::ensure_no_inflight(&mut tx, p.job.job_id).await?;
    let provider = lock_api_account(&mut tx, p.account.0)
        .await?
        .ok_or(DbError::ApiAccountUnavailable)?;
    if routing.requires_raw_pdf_vision && !matches!(provider.as_str(), "agy" | "gemini" | "openai")
    {
        return Err(DbError::ApiAccountUnavailable);
    }
    let (active, max, daily): (i32, i32, Option<Decimal>) = sqlx::query_as(
        "SELECT active_inflight,max_concurrency,daily_budget_usd
        FROM api_accounts WHERE account_id=$1 FOR UPDATE",
    )
    .bind(p.account.0)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(DbError::ApiAccountUnavailable)?;
    sqlx::query("SELECT 1 FROM provider_models WHERE provider=$1 AND model_id=$2 FOR SHARE")
        .bind(provider)
        .bind(&p.attempt.resolved_model)
        .execute(&mut *tx)
        .await?;
    let revision: i64 =
        sqlx::query_scalar("SELECT revision FROM catalog_state WHERE id=1 FOR SHARE")
            .fetch_one(&mut *tx)
            .await?;
    if revision != p.revision {
        return Err(DbError::ApiCatalogChanged);
    }
    let price_limit: Option<Decimal> = sqlx::query_scalar(
        "SELECT h.max_cost_usd_per_job
        FROM effective_api_models e JOIN api_accounts h ON h.account_id=e.account_id
        WHERE e.account_id=$1 AND e.model_id=$2 AND e.availability IN ('ready','busy')
        AND (e.owner_tenant_id=$3 OR e.allowed_tenants ? ($3::uuid)::text OR e.shared)
        AND (($4::text IS NULL AND cardinality(e.allowed_efforts)=0) OR $4=ANY(e.allowed_efforts))
        AND (NOT $5::boolean OR (e.provider IN ('agy','gemini','openai') AND e.capabilities @> '{\"raw_pdf_vision\":true}'::jsonb))",
    )
    .bind(p.account.0)
    .bind(&p.attempt.resolved_model)
    .bind(p.job.tenant_id.0)
    .bind(p.attempt.resolved_effort.map(|e| e.as_str()))
    .bind(routing.requires_raw_pdf_vision)
    .fetch_optional(&mut *tx)
    .await?;
    let account_limit = price_limit.ok_or(DbError::ApiAccountUnavailable)?;
    let (unexpired, spent): (bool, Decimal) = sqlx::query_as(
        "SELECT clock_timestamp()<deadline_at,total_cost_usd
        FROM execution_jobs WHERE id=$1",
    )
    .bind(p.job.job_id.0)
    .fetch_one(&mut *tx)
    .await?;
    if !unexpired {
        return Err(DbError::DeadlineExceeded);
    }
    let projected = spent + p.upper_bound;
    if projected > p.job.max_cost_usd.min(routing.max_cost_usd) {
        return Err(DbError::ApiBudgetExceeded);
    }
    if projected > account_limit {
        return Err(DbError::ApiAccountBudgetExceeded);
    }

    if active >= max {
        return Err(DbError::LeaseConflict);
    }
    // Use the same statement snapshot and UTC day even if purge runs across midnight.
    let (dispatched_at, exposure): (chrono::DateTime<chrono::Utc>, Decimal) = sqlx::query_as(
        "WITH dispatch_time AS MATERIALIZED (SELECT clock_timestamp() AS dispatched_at)
        SELECT dispatch_time.dispatched_at, CASE WHEN $2::boolean THEN (
            SELECT coalesce(sum(CASE WHEN api_cost_confirmed THEN cost_usd
                ELSE greatest(api_reserved_usd,cost_usd) END),0)
            FROM execution_attempts WHERE account_id=$1 AND api_reserved_usd IS NOT NULL
            AND execution_attempts.dispatched_at >= date_trunc('day',dispatch_time.dispatched_at,'UTC')
        ) ELSE 0 END FROM dispatch_time",
    )
    .bind(p.account.0)
    .bind(daily.is_some())
    .fetch_one(&mut *tx)
    .await?;
    if daily.is_some_and(|limit| exposure + p.upper_bound > limit) {
        return Err(DbError::ApiAccountBudgetExceeded);
    }
    let generation: i64 = sqlx::query_scalar("UPDATE execution_jobs SET status=CASE WHEN $4 THEN 'REPAIRING' ELSE 'RUNNING' END,
        owner_instance=$2,job_generation=job_generation+1,pinned_account_id=NULL
        WHERE id=$1 AND job_generation=$3 AND clock_timestamp()<deadline_at
        AND (requested_account_id=$5 OR (requested_account_id IS NULL AND failover_policy='pool_then_http'))
        AND (requested_model IS NULL OR requested_model=$6) AND (requested_effort IS NULL OR requested_effort=$7)
        RETURNING job_generation")
        .bind(p.job.job_id.0).bind(p.owner).bind(p.generation).bind(p.call_index != 0).bind(p.account.0)
        .bind(&p.attempt.resolved_model).bind(p.attempt.resolved_effort.map(|e| e.as_str()))
        .fetch_optional(&mut *tx).await?.ok_or(DbError::DeadlineExceeded)?;
    sqlx::query("UPDATE api_accounts SET active_inflight=active_inflight+1 WHERE account_id=$1")
        .bind(p.account.0)
        .execute(&mut *tx)
        .await?;
    sqlx::query("INSERT INTO execution_attempts(id,job_id,attempt_number,route_tier,route_name,resolved_model,
        resolved_effort,account_id,call_index,is_repair,api_reserved_usd,dispatched_at)
        VALUES($1,$2,$3,'http_fallback',$4,$5,$6,$7,$8,$9,$10,$11)")
        .bind(p.attempt.id.0).bind(p.job.job_id.0).bind(p.attempt.number).bind(&p.attempt.route_name)
        .bind(&p.attempt.resolved_model).bind(p.attempt.resolved_effort.map(|e| e.as_str())).bind(p.account.0)
        .bind(i32::from(p.call_index)).bind(p.call_index != 0).bind(p.upper_bound).bind(dispatched_at)
        .execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(generation)
}

/// Clear expired holds and release exactly one slot per hold, serialized with dispatch.
pub async fn reclaim_expired_slots(pool: &PgPool) -> Result<(), DbError> {
    sqlx::query(
        "WITH locked AS MATERIALIZED (
            SELECT h.account_id FROM api_accounts h
            WHERE EXISTS (SELECT FROM execution_attempts a WHERE a.account_id=h.account_id
                AND a.api_slot_release_at<=statement_timestamp())
            ORDER BY h.account_id FOR UPDATE SKIP LOCKED
        ), released AS (
            UPDATE execution_attempts a SET api_slot_release_at=NULL FROM locked l
            WHERE a.account_id=l.account_id AND a.api_slot_release_at<=statement_timestamp()
            RETURNING a.account_id
        ), totals AS (
            SELECT account_id,count(*)::int AS slots FROM released GROUP BY account_id
        )
        UPDATE api_accounts h SET active_inflight=h.active_inflight-t.slots
        FROM totals t WHERE h.account_id=t.account_id",
    )
    .execute(pool)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn matches_sql_origin_check(origin: &str) -> bool {
        if origin.starts_with("https://") {
            return true;
        }
        // Exact equivalent of PostgreSQL CHECK regex:
        // ^http://(127\.0\.0\.1|localhost|\[::1\]|[a-zA-Z0-9_-]+)(:[0-9]+)?(/.*)?$
        let Some(rest) = origin.strip_prefix("http://") else {
            return false;
        };
        let authority = match rest.find('/') {
            Some(idx) => &rest[..idx],
            None => rest,
        };
        let (host_ok, port) = if let Some(after_v6) = authority.strip_prefix("[::1]") {
            if after_v6.is_empty() {
                (true, None)
            } else if let Some(port) = after_v6.strip_prefix(':') {
                (true, Some(port))
            } else {
                (false, None)
            }
        } else {
            let (host, port) = match authority.split_once(':') {
                Some((h, p)) => (h, Some(p)),
                None => (authority, None),
            };
            let ok = host == "127.0.0.1"
                || host == "localhost"
                || (!host.is_empty()
                    && host
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'));
            (ok, port)
        };
        let port_ok = port.is_none_or(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()));
        host_ok && port_ok
    }

    #[test]
    fn parse_origin_allows_https_loopback_and_docker_http_and_rejects_public_http() {
        for valid in [
            "http://vllm:8000",
            "http://litellm:4000",
            "http://litellm:4000/v1",
            "http://app",
            "http://internal-app:8080/api",
            "http://my_service-1:9000",
            "http://127.0.0.1:8080",
            "http://localhost:8080",
            "http://[::1]:8080",
            "https://api.openai.com",
            "https://api.openai.com/v1",
            "https://93.184.216.34/v1",
        ] {
            assert!(parse_origin(valid).is_ok(), "expected valid: {valid}");
            assert!(
                matches_sql_origin_check(valid),
                "expected SQL CHECK valid: {valid}"
            );
        }

        for invalid in [
            "http://example.com",
            "http://example.com:8000/v1",
            "http://api.openai.com/v1",
            "http://localhost.evil.com",
            "http://localhost.evil.com:8080/v1",
            "http://127.0.0.1.evil.com",
            "http://127.0.0.1.evil.com:8080/v1",
            "http://[::1].evil.com",
            "http://10.0.0.1:8000",
            "http://app@example.com",
            "http://vllm:8000?key=1",
            "http://vllm:8000#frag",
            "ftp://vllm:8000",
            "https://127.0.0.1:8443/v1",
            "https://[::1]:8443/v1",
            "https://[::ffff:127.0.0.1]/v1",
            "https://169.254.169.254/latest/meta-data",
            "https://[::ffff:169.254.169.254]/v1",
            "https://100.100.100.200/v1",
            "https://10.0.0.1:8443/v1",
            "https://172.16.0.1/v1",
            "https://192.168.1.1/v1",
            "https://100.64.0.1/v1",
            "https://[fe80::1]/v1",
            "https://[fd00:ec2::254]/v1",
            "https://[fc00::1]/v1",
            "https://0.0.0.0/v1",
        ] {
            assert!(
                parse_origin(invalid).is_err(),
                "expected invalid: {invalid}"
            );
        }

        for sql_rejected in [
            "http://example.com",
            "http://example.com:8000/v1",
            "http://api.openai.com",
            "http://localhost.evil.com",
            "http://localhost.evil.com:8080/v1",
            "http://127.0.0.1.evil.com",
            "http://127.0.0.1.evil.com:8080/v1",
            "http://[::1].evil.com",
            "http://10.0.0.1:8000",
            "http://app@example.com",
            "ftp://vllm:8000",
        ] {
            assert!(
                !matches_sql_origin_check(sql_rejected),
                "expected SQL CHECK invalid: {sql_rejected}"
            );
        }
    }

    #[test]
    fn migration_0007_drops_closed_check_in_lists_and_includes_docker_origin_regex() {
        let sql = include_str!("../../../migrations/0007_api_accounts.sql");
        assert!(!sql.contains("CHECK (provider IN ("));
        assert!(!sql.contains("CHECK (status IN ("));
        assert!(!sql.contains("CHECK (adapter IN ("));
        assert!(sql.contains("CHECK (length(provider) BETWEEN 1 AND 64)"));
        assert!(sql.contains("CHECK (length(status) BETWEEN 1 AND 64)"));
        assert!(sql.contains("CHECK (length(adapter) BETWEEN 1 AND 64)"));
        assert!(!sql.contains("origin LIKE 'http://localhost%'"));
        assert!(!sql.contains("origin LIKE 'http://127.0.0.1%'"));
        assert!(!sql.contains("origin LIKE 'http://[::1]%'"));
        assert!(sql.contains(
            r"origin ~ '^http://(127\.0\.0\.1|localhost|\[::1\]|[a-zA-Z0-9_-]+)(:[0-9]+)?(/.*)?$'"
        ));
    }
}
