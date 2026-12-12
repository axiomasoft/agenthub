use crate::{DbError, Tx, begin};
use agenthub_core::{AccountId, AttemptId};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

pub const FIVE_HOURS: i32 = 18_000;
pub const SEVEN_DAYS: i32 = 604_800;
pub const MIN_WINDOW_SECONDS: i32 = 60;
pub const MAX_WINDOW_SECONDS: i32 = 2_678_400;

#[derive(Clone, Debug, Default)]
pub struct Usage {
    pub tool_calls_count: Option<i64>,
    pub read_attachment_ids: Option<Vec<Uuid>>,
    pub input_tokens: i64,
    pub cached_read_tokens: i64,
    pub output_tokens: i64,
    pub reasoning_tokens: i64,
    pub cost_usd: Decimal,
    pub estimated_5h_delta: f64,
    pub estimated_7d_delta: f64,
}

#[derive(FromRow)]
pub(crate) struct Window {
    pub quota_scope_id: String,
    pub window_generation: i64,
    pub unavailable: bool,
    pub window_seconds: i32,
    pub metered: bool,
    pub utilization: f64,
}

async fn ensure_window(
    tx: &mut Tx<'_>,
    account: Uuid,
    group: &str,
    seconds: i32,
    scope: &str,
    resets_at: Option<DateTime<Utc>>,
) -> Result<(), DbError> {
    sqlx::query(
        "INSERT INTO account_quota_windows(account_id,model_group,window_seconds,quota_scope_id,resets_at)
        VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
    )
    .bind(account)
    .bind(group)
    .bind(seconds)
    .bind(scope)
    .bind(resets_at)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(crate) async fn lock_windows(
    tx: &mut Tx<'_>,
    account: Uuid,
    group: &str,
    scope: &str,
) -> Result<Vec<Window>, DbError> {
    for seconds in [FIVE_HOURS, SEVEN_DAYS] {
        ensure_window(tx, account, group, seconds, scope, None).await?;
        sqlx::query(
            "SELECT 1 FROM account_quota_windows WHERE account_id=$1 AND model_group=$2
            AND window_seconds=$3 FOR UPDATE",
        )
        .bind(account)
        .bind(group)
        .bind(seconds)
        .execute(&mut **tx)
        .await?;
    }
    let sql = "SELECT quota_scope_id, window_generation,window_seconds,
        (NOT is_allowed OR COALESCE(cooldown_until>clock_timestamp(),false)) AS unavailable,
        window_state<>'NOT_APPLICABLE' AS metered,provider_reported_used+estimated_delta AS utilization
        FROM account_quota_windows WHERE account_id=$1 AND model_group=$2 AND window_seconds IN (18000,604800)
        ORDER BY window_seconds";
    Ok(sqlx::query_as(sql)
        .bind(account)
        .bind(group)
        .fetch_all(&mut **tx)
        .await?)
}

pub(crate) async fn record_attempt_usage(
    tx: &mut Tx<'_>,
    attempt: AttemptId,
    account: Option<Uuid>,
    group: &str,
    usage: &Usage,
) -> Result<(), DbError> {
    if [usage.estimated_5h_delta, usage.estimated_7d_delta]
        .iter()
        .any(|value| !value.is_finite() || *value < 0.0)
    {
        return Err(DbError::Invalid("estimated quota delta"));
    }
    let mut generation = None;
    if let Some(id) = account {
        let scope: String =
            sqlx::query_scalar("SELECT default_quota_scope_id FROM cli_accounts WHERE id=$1")
                .bind(id)
                .fetch_one(&mut **tx)
                .await?;
        generation = lock_windows(tx, id, group, &scope)
            .await?
            .first()
            .map(|w| w.window_generation);
    }
    let sql = "INSERT INTO attempt_usage_log(account_id,route_name,model_group,window_generation,
        job_id,attempt_id,call_index,input_tokens,cached_read_tokens,output_tokens,reasoning_tokens,
        estimated_5h_delta,estimated_7d_delta,cost_usd,created_at)
        SELECT account_id,route_name,$2,$3,job_id,id,call_index,input_tokens,cached_read_tokens,output_tokens,
        reasoning_tokens,$4,$5,cost_usd,clock_timestamp() FROM execution_attempts WHERE id=$1
        ON CONFLICT(attempt_id,call_index) DO NOTHING";
    let inserted = sqlx::query(sql)
        .bind(attempt.0)
        .bind(group)
        .bind(generation)
        .bind(usage.estimated_5h_delta)
        .bind(usage.estimated_7d_delta)
        .execute(&mut **tx)
        .await?
        .rows_affected();
    if let Some(account) = account
        && inserted == 1
    {
        let sql = "UPDATE account_quota_windows SET estimated_delta=estimated_delta+
            CASE window_seconds WHEN 18000 THEN $3::float8 WHEN 604800 THEN $4::float8 ELSE 0.0 END, updated_at=clock_timestamp()
            WHERE account_id=$1 AND model_group=$2 AND window_seconds IN (18000,604800)";
        sqlx::query(sql)
            .bind(account)
            .bind(group)
            .bind(usage.estimated_5h_delta)
            .bind(usage.estimated_7d_delta)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

pub struct ProbeSnapshot<'a> {
    pub account_id: AccountId,
    pub model_group: &'a str,
    pub window_seconds: i32,
    pub quota_scope_id: &'a str,
    pub window_state: &'a str,
    pub reported_used: f64,
    pub probed_at: DateTime<Utc>,
    pub resets_at: Option<DateTime<Utc>>,
    pub is_allowed: bool,
}

fn validate_window_seconds(window_seconds: i32) -> Result<(), DbError> {
    if !(MIN_WINDOW_SECONDS..=MAX_WINDOW_SECONDS).contains(&window_seconds) {
        return Err(DbError::Invalid("window_seconds"));
    }
    Ok(())
}

pub async fn apply_probe_snapshot(pool: &PgPool, p: &ProbeSnapshot<'_>) -> Result<bool, DbError> {
    validate_window_seconds(p.window_seconds)?;
    let mut tx = begin(pool).await?;
    let changed = apply_snapshot(&mut tx, p, Some(p.quota_scope_id), Some(p.is_allowed)).await?;
    tx.commit().await?;
    Ok(changed)
}

/// Store a native probe atomically under its live profile fence. Keep a known scope
/// and allowance when the provider has not supplied a replacement.
pub async fn apply_leased_probe(
    pool: &PgPool,
    lease: &crate::lease::ProfileLease,
    snapshots: &[ProbeSnapshot<'_>],
    allowed: Option<bool>,
) -> Result<(), DbError> {
    for p in snapshots {
        validate_window_seconds(p.window_seconds)?;
    }
    let mut tx = begin(pool).await?;
    let live=sqlx::query_scalar::<_,bool>("SELECT lease_purpose='probe' AND clock_timestamp()<expires_at FROM account_leases
        WHERE id=$1 AND owner_instance=$2 AND generation=$3 AND state='ACTIVE' AND account_id=$4 FOR UPDATE")
        .bind(lease.fence.lease_id.0).bind(&lease.fence.owner_instance).bind(lease.fence.generation).bind(lease.account_id.0)
        .fetch_optional(&mut *tx).await?;
    if live != Some(true) {
        return Err(DbError::LeaseLost);
    }
    for p in snapshots {
        if p.account_id != lease.account_id {
            return Err(DbError::LeaseLost);
        }
        apply_snapshot(&mut tx, p, None, allowed).await?;
    }
    tx.commit().await?;
    Ok(())
}
async fn apply_snapshot(
    tx: &mut Tx<'_>,
    p: &ProbeSnapshot<'_>,
    scope: Option<&str>,
    allowed: Option<bool>,
) -> Result<bool, DbError> {
    validate_window_seconds(p.window_seconds)?;
    // Take the FK lock before inserting a missing window. Dispatchers take
    // the account lock before waiting for the same unique index entry.
    sqlx::query("SELECT id FROM cli_accounts WHERE id=$1 FOR KEY SHARE")
        .bind(p.account_id.0)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(DbError::NotFound)?;
    ensure_window(
        tx,
        p.account_id.0,
        p.model_group,
        p.window_seconds,
        p.quota_scope_id,
        p.resets_at,
    )
    .await?;
    sqlx::query("SELECT 1 FROM account_quota_windows WHERE account_id=$1 AND model_group=$2 AND window_seconds=$3 FOR UPDATE")
        .bind(p.account_id.0).bind(p.model_group).bind(p.window_seconds).execute(&mut **tx).await?;
    let sql = "UPDATE account_quota_windows SET quota_scope_id=COALESCE($4,quota_scope_id), window_state=$5,
        provider_reported_used=$6, last_probed_at=$7, window_generation=window_generation+
        CASE WHEN $8::timestamptz IS NOT NULL AND (resets_at IS NULL OR $8>resets_at) THEN 1 ELSE 0 END,
        resets_at=$8,is_allowed=COALESCE($9,is_allowed),updated_at=clock_timestamp(),estimated_delta=(SELECT COALESCE(SUM(
        CASE WHEN $3=18000 THEN estimated_5h_delta WHEN $3=604800 THEN estimated_7d_delta ELSE 0.0 END),0) FROM attempt_usage_log
        WHERE account_id=$1 AND model_group=$2 AND created_at>$7)
        WHERE account_id=$1 AND model_group=$2 AND window_seconds=$3 AND (last_probed_at IS NULL OR $7>last_probed_at)";
    let changed = sqlx::query(sql)
        .bind(p.account_id.0)
        .bind(p.model_group)
        .bind(p.window_seconds)
        .bind(scope)
        .bind(p.window_state)
        .bind(p.reported_used)
        .bind(p.probed_at)
        .bind(p.resets_at)
        .bind(allowed)
        .execute(&mut **tx)
        .await?
        .rows_affected();
    Ok(changed == 1)
}

pub async fn apply_quota_cooldown(
    pool: &PgPool,
    scope: &str,
    until: DateTime<Utc>,
    reason: &str,
) -> Result<u64, DbError> {
    let mut tx = begin(pool).await?;
    let sql = "WITH locked AS MATERIALIZED (SELECT account_id,model_group,window_seconds
        FROM account_quota_windows WHERE quota_scope_id=$1 ORDER BY account_id,model_group,window_seconds FOR UPDATE)
        UPDATE account_quota_windows q SET cooldown_until=GREATEST(q.cooldown_until,$2),cooldown_reason=$3,
        updated_at=clock_timestamp() FROM locked l WHERE (q.account_id,q.model_group,q.window_seconds)=
        (l.account_id,l.model_group,l.window_seconds)";
    let changed = sqlx::query(sql)
        .bind(scope)
        .bind(until)
        .bind(reason)
        .execute(&mut *tx)
        .await?
        .rows_affected();
    tx.commit().await?;
    Ok(changed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn apply_probe_snapshot_rejects_out_of_range_window_seconds()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/nonexistent")?;
        pool.close().await;
        let account_id = AccountId::new_v4();
        let now = Utc::now();
        for bad in [0, -1, 59, 2_678_401] {
            let err = apply_probe_snapshot(
                &pool,
                &ProbeSnapshot {
                    account_id,
                    model_group: "gemini",
                    window_seconds: bad,
                    quota_scope_id: "scope",
                    window_state: "ACTIVE",
                    reported_used: 0.25,
                    probed_at: now,
                    resets_at: None,
                    is_allowed: true,
                },
            )
            .await;
            assert!(
                matches!(err, Err(DbError::Invalid("window_seconds"))),
                "expected Invalid(window_seconds) for {bad}, got: {err:?}"
            );
        }
        let migration = include_str!("../../../migrations/0001_init_accounts_and_leases.sql");
        assert!(migration.contains("CHECK (window_seconds BETWEEN 60 AND 2678400)"));
        Ok(())
    }
}
