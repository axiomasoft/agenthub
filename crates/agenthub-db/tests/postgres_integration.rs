//! TEST_DATABASE_URL points at a PostgreSQL 17 database where the test user can create schemas.
use std::{error::Error, path::PathBuf, str::FromStr, sync::Arc, time::Duration};

use agenthub_core::{AccountId, AttemptId, JobId, TenantId, models::*};
use agenthub_db::{
    DbError, MIGRATOR, accounts,
    api_accounts::{self, ApiDispatch},
    auth_sessions, catalog, clients,
    jobs::{self, Attempt},
    lease::{self, *},
    outbox, presets,
    quotas::{self, Usage},
    retention, uploaded_files, ws_tickets,
};
use chrono::{TimeDelta, Utc};
use rust_decimal::Decimal;
use sqlx::{
    PgPool,
    migrate::Migrator,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use tokio::sync::Barrier;
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

struct Database {
    pool: PgPool,
    admin: PgPool,
    schema: String,
}

impl Database {
    async fn open() -> TestResult<Self> {
        Self::open_with(&MIGRATOR).await
    }

    async fn open_with(migrator: &Migrator) -> TestResult<Self> {
        let url = std::env::var("TEST_DATABASE_URL")
            .map_err(|_| "set TEST_DATABASE_URL to run the PostgreSQL 17 integration suite")?;
        let options = PgConnectOptions::from_str(&url)?;
        let admin = PgPoolOptions::new()
            .max_connections(2)
            .connect_with(options.clone())
            .await?;
        let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
            .fetch_one(&admin)
            .await?;
        assert_eq!(version / 10000, 17, "phase 2 requires PostgreSQL 17");
        let schema = format!("agenthub_test_{}", Uuid::new_v4().simple());
        sqlx::query(&format!("CREATE SCHEMA {schema}"))
            .execute(&admin)
            .await?;
        let options = options
            .application_name(&schema)
            .options([("search_path", format!("{schema},public"))]);
        let pool = PgPoolOptions::new()
            .max_connections(14)
            .connect_with(options)
            .await?;
        migrator.run(&pool).await?;
        Ok(Self {
            pool,
            admin,
            schema,
        })
    }
    async fn close(self) -> TestResult {
        self.pool.close().await;
        sqlx::query(&format!("DROP SCHEMA {} CASCADE", self.schema))
            .execute(&self.admin)
            .await?;
        self.admin.close().await;
        Ok(())
    }
}

fn context(tenant: TenantId) -> JobContext {
    JobContext {
        tenant_id: tenant,
        job_id: JobId::new_v4(),
        caller_project: "project".into(),
        execution_mode: ExecutionMode::Async,
        preset_slug: None,
        preset_version: None,
        snapshot_dir: PathBuf::new(),
        snapshot_sha256: String::new(),
        schema_path: None,
        schema_sha256: None,
        out_dir: PathBuf::new(),
        scratch_dir: None,
        sandbox_policy: SandboxPolicy::DocRead,
        routing_policy: RoutingPolicy {
            requested_account_id: None,
            requested_effort: None,
            require_native_schema: false,
            failover_policy: agenthub_core::models::FailoverPolicy::PoolThenHttp,
            allowed_providers: vec![ProviderKind::Codex],
            explicit_model: None,
            requires_local_tools: false,
            requires_raw_pdf_vision: false,
            allow_external_egress: true,
            allow_paid_fallback: true,
            max_cost_usd: Decimal::ONE,
        },
        request_body_sha256: None,
        previous_job_id: None,
        session_affinity: None,
        deadline_at: Utc::now() + TimeDelta::hours(1),
        max_cost_usd: Decimal::ONE,
        allow_external_egress: true,
        idempotency_key: None,
        allow_retry_on_unknown_outcome: false,
        traceparent: None,
        max_repair_turns: 0,
        effective_packs: vec![],
        extra_skills: vec![],
        validators: vec![],
        validator_config: None,
        repair_prompt_template: None,
    }
}

async fn new_job(db: &PgPool, tenant: TenantId) -> TestResult<JobContext> {
    let job = context(tenant);
    let result = jobs::create_job_idempotent(db, &job, "digest", "node", "/manifest", 100).await?;
    assert_eq!(result, jobs::CreateOutcome::Created(job.job_id));
    Ok(job)
}

async fn api_fixture(db: &PgPool, tenant: TenantId) -> TestResult<(AccountId, ProviderModel)> {
    let value = api_accounts::write(
        db,
        None,
        serde_json::json!({
            "label":"api-fixture","adapter":"openai_compatible","origin":"https://api.example.test",
            "secret_ref":"env:FIXTURE","owner_tenant_id":tenant,"max_concurrency":2,"daily_budget_usd":"0.10"
        }),
    )
    .await?;
    let account = serde_json::from_value(value["account_id"].clone())?;
    let model: ProviderModel = serde_json::from_value(serde_json::json!({
        "provider":"openai_compatible","model_id":"model","display_name":"Fixture","allowed_efforts":[],
        "capabilities":{"schema_mode":"post_validate","normalized_files":false,
            "supports_attachments":false,"enforces_output_token_cap":true},
        "pricing":{"currency":"USD","input_per_million_usd":"01.000000000",
            "cached_input_per_million_usd":"0.000","output_per_million_usd":"2.000001000"},
        "quota_group":"fixture"
    }))?;
    catalog::put_model(db, &model).await?;
    Ok((account, model))
}

async fn new_api_job(db: &PgPool, tenant: TenantId) -> TestResult<JobContext> {
    let mut job = context(tenant);
    job.routing_policy.allowed_providers = vec![ProviderKind::OpenAiCompatible];
    jobs::create_job_idempotent(db, &job, "digest", "node", "/manifest", 100).await?;
    Ok(job)
}

async fn dispatch_api(
    db: &PgPool,
    job: &JobContext,
    account: AccountId,
    attempt: &Attempt,
    upper_bound: Decimal,
) -> Result<i64, DbError> {
    let (revision, _) = catalog::list_tenant_catalog(db, job.tenant_id, "node").await?;
    api_accounts::dispatch(
        db,
        &ApiDispatch {
            job,
            node: "node",
            owner: "api-worker",
            generation: 0,
            attempt,
            account,
            revision,
            call_index: 0,
            upper_bound,
        },
    )
    .await
}

async fn profile(db: &PgPool, tenant: TenantId) -> TestResult<ProfileOwner> {
    let id = AccountId::new_v4();
    let policy = AccountPolicy {
        account_id: id,
        provider: ProviderKind::Codex,
        contract_tier: ContractTier::PersonalSubscription,
        node_id: "node".into(),
        profile_dir: format!("/profiles/{id}").into(),
        secret_ref: None,
        status: AccountStatus::Active,
        owner_tenant_id: Some(tenant),
        allowed_tenants: vec![],
        allow_shared_tenants: false,
        allow_auto_failover_on_429: true,
        allow_background_probe: true,
        allow_external_data_egress: true,
        quota_scope_id: format!("scope-{id}"),
        allowed_models: vec![],
        denied_models: vec![],
        max_reasoning_effort: None,
        max_concurrency: 1,
        lease_generation: 0,
        auth_generation: 0,
        cooldown_until: None,
    };
    accounts::create(db, &policy, &format!("{id}@example.test")).await?;
    Ok(ProfileOwner {
        account_id: id,
        node_id: "node".into(),
        owner_instance: "node:dispatcher".into(),
        cgroup_path: None,
        ttl_secs: 30,
    })
}

fn attempt() -> Attempt {
    Attempt {
        id: AttemptId::new_v4(),
        number: 1,
        route_name: "route".into(),
        resolved_effort: None,
        resolved_model: "model".into(),
    }
}

async fn acquire(
    db: &PgPool,
    job: &JobContext,
    profile: &ProfileOwner,
) -> Result<AcquiredLease, DbError> {
    lease::acquire_job_and_account_lease(
        db,
        &AcquireLeaseParams {
            profile,
            job,
            expected_job_generation: 0,
            attempt: &attempt(),
            model_group: "group",
            scheduler: &Default::default(),
            failover: None,
        },
    )
    .await
}

async fn ready(db: &PgPool) -> TestResult<(JobContext, ProfileOwner, AcquiredLease)> {
    let tenant = TenantId::new_v4();
    let job = new_job(db, tenant).await?;
    let p = profile(db, tenant).await?;
    let lease = acquire(db, &job, &p).await?;
    Ok((job, p, lease))
}
fn publication<'a>(
    job: JobId,
    attempt: AttemptId,
    owner: &'a str,
    generation: i64,
    usage: &'a Usage,
) -> FinalizeParams<'a> {
    FinalizeParams {
        job_id: job,
        attempt_id: attempt,
        owner_instance: owner,
        job_generation: generation,
        result: AttemptResult::Completed,
        model_group: "group",
        usage,
        cost_confirmed: false,
        duration_ms: Some(5),
        result_sha256: None,
        reported_model: None,
        result_artifact_path: Some("/result"),
        error_code: None,
        error_message: None,
        retry_after_secs: None,
    }
}
async fn endpoints(db: &PgPool, tenant: TenantId) -> TestResult {
    let sql = "INSERT INTO webhook_endpoints(tenant_id,url,signing_secret_ref,enabled)
        VALUES ($1,'https://one.test','secret1',true),($1,'https://two.test','secret2',true),($1,'https://off.test','secret3',false),
        (gen_random_uuid(),'https://other.test','secret4',true)";
    sqlx::query(sql).bind(tenant.0).execute(db).await?;
    Ok(())
}
async fn counts(db: &PgPool) -> TestResult<(i64, i64, i64, i64)> {
    Ok(sqlx::query_as(
        "SELECT (SELECT count(*) FROM account_leases),(SELECT count(*) FROM execution_attempts),
        (SELECT count(*) FROM attempt_usage_log),(SELECT count(*) FROM webhook_outbox)",
    )
    .fetch_one(db)
    .await?)
}

#[tokio::test]
async fn one_queued_job_two_dispatchers() -> TestResult {
    let db = Database::open().await?;
    let tenant = TenantId::new_v4();
    let job = new_job(&db.pool, tenant).await?;
    let a = profile(&db.pool, tenant).await?;
    let mut b = profile(&db.pool, tenant).await?;
    b.owner_instance = "node:other".into();
    let (left, right) = tokio::join!(acquire(&db.pool, &job, &a), acquire(&db.pool, &job, &b));
    assert_eq!(usize::from(left.is_ok()) + usize::from(right.is_ok()), 1);
    assert!(matches!(
        left.err().or(right.err()),
        Some(DbError::LeaseConflict | DbError::LeaseLost)
    ));
    assert_eq!(counts(&db.pool).await?, (1, 1, 0, 0));
    db.close().await
}

#[tokio::test]
async fn api_catalog_normalizes_saved_tariffs_and_filters_malformed_rows() -> TestResult {
    let db = Database::open().await?;
    let tenant = TenantId::new_v4();
    let (_, mut model) = api_fixture(&db.pool, tenant).await?;
    let (_, targets) = catalog::list_tenant_catalog(&db.pool, tenant, "node").await?;
    assert_eq!(targets.len(), 1);
    let pricing = targets[0].pricing.as_ref().ok_or("missing tariff")?;
    assert_eq!(pricing["input_per_million_usd"], "1");
    assert_eq!(pricing["cached_input_per_million_usd"], "0");
    assert_eq!(pricing["output_per_million_usd"], "2.000001");

    let raw = model.pricing.as_mut().ok_or("missing fixture tariff")?;
    raw["output_per_million_usd"] = serde_json::json!("0.0000001");
    assert!(matches!(
        catalog::put_model(&db.pool, &model).await,
        Err(DbError::Invalid(_))
    ));

    for (key, invalid) in [
        ("input_per_million_usd", "n/a"),
        ("cached_input_per_million_usd", "1.000000000"),
        ("output_per_million_usd", "1e0"),
    ] {
        sqlx::query(
            "INSERT INTO provider_models(provider,model_id,display_name,allowed_efforts,capabilities,pricing,quota_group)
             SELECT provider,$1,display_name,allowed_efforts,capabilities,pricing || jsonb_build_object($1::text,$2::text),quota_group
             FROM provider_models WHERE provider='openai_compatible' AND model_id='model'",
        )
        .bind(key)
        .bind(invalid)
        .execute(&db.pool)
        .await?;
    }
    assert_eq!(
        catalog::list_tenant_catalog(&db.pool, tenant, "node")
            .await?
            .1
            .len(),
        1
    );
    db.close().await
}

#[tokio::test]
async fn purge_preserves_confirmed_cost_and_reclaimed_reservations_until_the_next_utc_day()
-> TestResult {
    let db = Database::open().await?;
    let tenant = TenantId::new_v4();
    let (account, _) = api_fixture(&db.pool, tenant).await?;
    let mut attempts = Vec::new();
    let mut jobs = Vec::new();
    for (result, reserved, usage) in [
        (
            AttemptResult::UnknownOutcome,
            Decimal::new(4, 2),
            Usage::default(),
        ),
        (
            AttemptResult::Completed,
            Decimal::new(6, 2),
            Usage {
                cost_usd: Decimal::new(5, 2),
                ..Usage::default()
            },
        ),
    ] {
        let job = new_api_job(&db.pool, tenant).await?;
        let attempt = attempt();
        let generation = dispatch_api(&db.pool, &job, account, &attempt, reserved).await?;
        let mut params = publication(job.job_id, attempt.id, "api-worker", generation, &usage);
        params.result = result;
        params.cost_confirmed = result == AttemptResult::Completed;
        params.result_artifact_path = None;
        lease::finalize_http_attempt_and_publish(&db.pool, &params).await?;
        attempts.push(attempt.id.0);
        jobs.push(job.job_id.0);
    }
    sqlx::query("UPDATE execution_attempts SET api_slot_release_at=clock_timestamp() WHERE id=$1")
        .bind(attempts[0])
        .execute(&db.pool)
        .await?;
    api_accounts::reclaim_expired_slots(&db.pool).await?;
    let cfg = agenthub_core::config::RetentionConfig {
        orphan_runtime_max_age_secs: 1,
        uploads_ttl_hours: 0,
        files_ttl_hours: 0,
        results_ttl_hours: 0,
        auth_sessions_ttl_hours: 0,
        webhook_delivered_ttl_days: 0,
        webhook_dead_letter_ttl_days: 0,
        job_metadata_ttl_days: 0,
        cleanup_after_job_completion: true,
        retention_poll_interval_secs: 30,
    };
    retention::purge(&db.pool, &cfg, 100).await?;
    assert_eq!(counts(&db.pool).await?, (0, 2, 2, 0));

    let next = new_api_job(&db.pool, tenant).await?;
    let attempt = attempt();
    let cost = Decimal::new(2, 2);
    assert!(matches!(
        dispatch_api(&db.pool, &next, account, &attempt, cost).await,
        Err(DbError::ApiAccountBudgetExceeded)
    ));

    let yesterday: chrono::DateTime<Utc> = sqlx::query_scalar(
        "SELECT date_trunc('day',statement_timestamp(),'UTC') - interval '1 second'",
    )
    .fetch_one(&db.pool)
    .await?;
    sqlx::query("UPDATE execution_attempts SET dispatched_at=$2,started_at=$2,finished_at=$2 WHERE id=ANY($1)")
        .bind(&attempts).bind(yesterday).execute(&db.pool).await?;
    sqlx::query("UPDATE execution_jobs SET created_at=$2,finished_at=$2 WHERE id=ANY($1)")
        .bind(&jobs)
        .bind(yesterday)
        .execute(&db.pool)
        .await?;
    retention::purge(&db.pool, &cfg, 100).await?;
    assert_eq!(counts(&db.pool).await?, (0, 0, 0, 0));
    assert_eq!(
        dispatch_api(&db.pool, &next, account, &attempt, cost).await?,
        1
    );
    db.close().await
}

#[tokio::test]
async fn api_completion_locks_the_account_before_releasing_its_slot() -> TestResult {
    let db = Database::open().await?;
    let tenant = TenantId::new_v4();
    let (account, _) = api_fixture(&db.pool, tenant).await?;
    let job = new_api_job(&db.pool, tenant).await?;
    let attempt = attempt();
    let generation = dispatch_api(&db.pool, &job, account, &attempt, Decimal::new(5, 2)).await?;

    let mut dispatcher = db.pool.begin().await?;
    // Pause dispatch after its account lock and before its API-account lock.
    let pid: i32 =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM accounts WHERE id=$1 FOR UPDATE")
            .bind(account.0)
            .fetch_one(&mut *dispatcher)
            .await?;
    let pool = db.pool.clone();
    let finish = tokio::spawn(async move {
        let usage = Usage::default();
        let mut params = publication(job.job_id, attempt.id, "api-worker", generation, &usage);
        params.cost_confirmed = true;
        params.result_artifact_path = None;
        lease::finalize_http_attempt_and_publish(&pool, &params).await
    });
    tokio::time::timeout(Duration::from_millis(1500), async {
        loop {
            let blocked: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE application_name=$1 AND $2=ANY(pg_blocking_pids(pid)))",
            )
            .bind(&db.schema)
            .bind(pid)
            .fetch_one(&db.pool)
            .await?;
            if blocked {
                return Ok::<(), sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    sqlx::query("SELECT 1 FROM api_accounts WHERE account_id=$1 FOR UPDATE NOWAIT")
        .bind(account.0)
        .execute(&mut *dispatcher)
        .await?;
    dispatcher.commit().await?;

    assert_eq!(
        finish.await??,
        FinalizeOutcome::Published {
            job_transitioned_to_terminal: true
        }
    );
    assert_eq!(counts(&db.pool).await?, (0, 1, 1, 0));
    let slots: i32 =
        sqlx::query_scalar("SELECT active_inflight FROM api_accounts WHERE account_id=$1")
            .bind(account.0)
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(slots, 0);
    db.close().await
}

#[tokio::test]
async fn ten_jobs_and_all_maintenance_operations_share_slot_zero() -> TestResult {
    let db = Database::open().await?;
    let tenant = TenantId::new_v4();
    let p = profile(&db.pool, tenant).await?;
    let barrier = Arc::new(Barrier::new(10));
    let mut tasks = tokio::task::JoinSet::new();
    for n in 0..10 {
        let job = new_job(&db.pool, tenant).await?;
        let mut p = p.clone();
        p.owner_instance = format!("node:{n}");
        let (pool, start) = (db.pool.clone(), barrier.clone());
        tasks.spawn(async move {
            start.wait().await;
            acquire(&pool, &job, &p).await
        });
    }
    let mut wins = 0;
    let mut conflicts = 0;
    while let Some(result) = tasks.join_next().await {
        match result? {
            Ok(_) => wins += 1,
            Err(DbError::LeaseConflict) => conflicts += 1,
            Err(e) => return Err(e.into()),
        }
    }
    assert_eq!((wins, conflicts), (1, 9));
    assert_eq!(counts(&db.pool).await?, (1, 1, 0, 0));
    let session = auth_sessions::create(
        &db.pool,
        p.account_id,
        "node",
        "admin",
        "device_code",
        Utc::now() + TimeDelta::minutes(5),
    )
    .await?;
    for kind in [
        Maintenance::Login(session),
        Maintenance::Refresh(session),
        Maintenance::Probe,
    ] {
        assert!(matches!(
            lease::acquire_account_lease(&db.pool, &p, kind).await,
            Err(DbError::LeaseConflict)
        ));
    }
    let p = profile(&db.pool, tenant).await?;
    let session = auth_sessions::create(
        &db.pool,
        p.account_id,
        "node",
        "admin",
        "device_code",
        Utc::now() + TimeDelta::minutes(5),
    )
    .await?;
    let job = new_job(&db.pool, tenant).await?;
    for kind in [
        Maintenance::Login(session),
        Maintenance::Refresh(session),
        Maintenance::Probe,
    ] {
        let held = lease::acquire_account_lease(&db.pool, &p, kind).await?;
        assert!(matches!(
            acquire(&db.pool, &job, &p).await,
            Err(DbError::LeaseConflict)
        ));
        assert!(lease::release_maintenance_lease(&db.pool, &held.fence).await?);
    }
    db.close().await
}

#[tokio::test]
async fn ttl_crossed_while_waiting_for_lock_fences_every_write() -> TestResult {
    let db = Database::open().await?;
    let (job, p, l) = ready(&db.pool).await?;
    endpoints(&db.pool, job.tenant_id).await?;
    let fence = l.fence();
    // Commit the expiry before taking the lock. Updating the tuple inside the
    // blocker would make PostgreSQL recheck a stale predicate via EvalPlanQual.
    sqlx::query(
        "UPDATE account_leases SET expires_at=clock_timestamp()+interval '1.2 seconds' WHERE id=$1",
    )
    .bind(fence.lease_id.0)
    .execute(&db.pool)
    .await?;
    let mut blocker = db.pool.begin().await?;
    sqlx::query("SELECT id FROM account_leases WHERE id=$1 FOR UPDATE")
        .bind(fence.lease_id.0)
        .execute(&mut *blocker)
        .await?;
    let pool = db.pool.clone();
    let f = fence.clone();
    let heartbeat = tokio::spawn(async move { lease::heartbeat_lease(&pool, &f, 30).await });
    let pool = db.pool.clone();
    let f = fence.clone();
    let dispatch =
        tokio::spawn(async move { lease::mark_attempt_dispatched(&pool, &f, l.attempt_id).await });
    let pool = db.pool.clone();
    let f = fence.clone();
    let finalize = tokio::spawn(async move {
        let usage = Usage::default();
        let params = publication(
            job.job_id,
            l.attempt_id,
            &p.owner_instance,
            l.job_generation,
            &usage,
        );
        lease::finalize_attempt_and_publish(&pool, &f, &params).await
    });
    // Wait for actual Lock waits; merely spawning tasks does not establish the TTL crossing.
    tokio::time::timeout(Duration::from_millis(1500), async {
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity WHERE application_name=$1
                AND wait_event_type='Lock' AND query LIKE 'SELECT id FROM account_leases%'",
            )
            .bind(&db.schema)
            .fetch_one(&db.admin)
            .await?;
            if waiting == 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok::<(), sqlx::Error>(())
    })
    .await??;
    let remaining:f64=sqlx::query_scalar("SELECT extract(epoch FROM expires_at-clock_timestamp())::float8 FROM account_leases WHERE id=$1")
        .bind(fence.lease_id.0).fetch_one(&mut *blocker).await?;
    assert!(remaining > 0.0, "all waiters must start before expiry");
    sqlx::query("SELECT pg_sleep($1)")
        .bind(remaining + 0.05)
        .execute(&mut *blocker)
        .await?;
    blocker.commit().await?;
    assert!(!heartbeat.await??);
    assert!(matches!(dispatch.await?, Err(DbError::LeaseLost)));
    assert_eq!(finalize.await??, FinalizeOutcome::LeaseLost);
    assert_eq!(counts(&db.pool).await?, (1, 1, 0, 0));
    let state: (String, bool, bool) = sqlx::query_as(
        "SELECT j.status,j.result_artifact_path IS NULL,a.dispatched_at IS NULL
        FROM execution_jobs j JOIN execution_attempts a ON a.job_id=j.id",
    )
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(state, ("RUNNING".into(), true, true));
    db.close().await
}

#[tokio::test]
async fn fenced_publication_late_probe_and_outbox_redelivery() -> TestResult {
    let db = Database::open().await?;
    let (job, p, l) = ready(&db.pool).await?;
    endpoints(&db.pool, job.tenant_id).await?;
    let attachment = Uuid::new_v4();
    let usage = Usage {
        input_tokens: 10,
        tool_calls_count: Some(2),
        read_attachment_ids: Some(vec![attachment]),
        estimated_5h_delta: 0.25,
        estimated_7d_delta: 0.125,
        ..Default::default()
    };
    let mut params = publication(
        job.job_id,
        AttemptId::new_v4(),
        &p.owner_instance,
        l.job_generation,
        &usage,
    );
    let f = &l.fence();
    assert_eq!(
        lease::finalize_attempt_and_publish(&db.pool, f, &params).await?,
        FinalizeOutcome::LeaseLost
    );
    assert!(lease::heartbeat_lease(&db.pool, f, 30).await?);
    let sampled = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&db.pool)
        .await?;
    lease::mark_attempt_dispatched(&db.pool, f, l.attempt_id).await?;
    params.attempt_id = l.attempt_id;
    assert_eq!(
        lease::finalize_attempt_and_publish(&db.pool, f, &params).await?,
        FinalizeOutcome::Published {
            job_transitioned_to_terminal: true
        }
    );
    assert_eq!(
        lease::finalize_attempt_and_publish(&db.pool, f, &params).await?,
        FinalizeOutcome::AlreadyPublished
    );
    let receipt = jobs::load_terminal_receipt(&db.pool, job.tenant_id, job.job_id)
        .await?
        .ok_or("missing receipt")?;
    for usage in [&receipt["usage"], &receipt["attempts"][0]["usage"]] {
        assert_eq!(usage["tool_calls_count"], 2);
        assert_eq!(
            usage["read_attachment_ids"],
            serde_json::json!([attachment])
        );
    }
    assert_eq!(counts(&db.pool).await?, (1, 1, 1, 2));
    for (seconds, delta) in [(quotas::FIVE_HOURS, 0.25), (quotas::SEVEN_DAYS, 0.125)] {
        let mut snap = quotas::ProbeSnapshot {
            account_id: p.account_id,
            model_group: "group",
            window_seconds: seconds,
            quota_scope_id: "shared_scope",
            window_state: "ACTIVE",
            reported_used: 0.125,
            probed_at: sampled,
            resets_at: None,
            is_allowed: true,
        };
        assert!(quotas::apply_probe_snapshot(&db.pool, &snap).await?);
        snap.reported_used = 0.0;
        assert!(!quotas::apply_probe_snapshot(&db.pool, &snap).await?);
        snap.probed_at -= TimeDelta::seconds(1);
        assert!(!quotas::apply_probe_snapshot(&db.pool, &snap).await?);
        let values: (f64, f64) = sqlx::query_as(
            "SELECT provider_reported_used,estimated_delta FROM account_quota_windows
            WHERE account_id=$1 AND model_group='group' AND window_seconds=$2",
        )
        .bind(p.account_id.0)
        .bind(seconds)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(values, (0.125, delta));
    }
    assert_eq!(
        quotas::apply_quota_cooldown(
            &db.pool,
            "shared_scope",
            Utc::now() + TimeDelta::hours(1),
            "429"
        )
        .await?,
        2
    );
    let next = new_job(&db.pool, job.tenant_id).await?;
    assert!(matches!(
        acquire(&db.pool, &next, &p).await,
        Err(DbError::QuotaUnavailable)
    ));
    let (a, b) = tokio::join!(
        outbox::claim_pending_batch(&db.pool, 1, "worker-a", 30),
        outbox::claim_pending_batch(&db.pool, 1, "worker-b", 30)
    );
    let mut events = a?;
    events.extend(b?);
    assert_eq!(events.len(), 2);
    assert_ne!(events[0].event_id, events[1].event_id);
    assert_ne!(events[0].endpoint_id, events[1].endpoint_id);
    for e in &events {
        assert_eq!(e.tenant_id, job.tenant_id.0);
        assert_eq!(
            e.payload,
            serde_json::json!({"event_id":e.event_id,"job_id":job.job_id,"status":"COMPLETED"})
        );
    }
    sqlx::query("UPDATE webhook_outbox SET claim_expires_at=clock_timestamp() WHERE event_id=$1")
        .bind(events[0].event_id)
        .execute(&db.pool)
        .await?;
    assert!(
        outbox::delivery_window(&db.pool, &events[0])
            .await?
            .is_none()
    );
    let mut again = outbox::claim_pending_batch(&db.pool, 10, &events[0].claimed_by, 30).await?;
    assert_eq!(again.len(), 1);
    again[0].claim_expires_at = Utc::now() - TimeDelta::days(2);
    let (enabled, timestamp, remaining_ms) = outbox::delivery_window(&db.pool, &again[0])
        .await?
        .ok_or("valid database claim was rejected")?;
    assert!(enabled);
    assert!(timestamp > 0 && (1..=30_000).contains(&remaining_ms));
    assert!(
        outbox::delivery_window(&db.pool, &events[0])
            .await?
            .is_none()
    );
    assert!(
        !outbox::finish_delivery(&db.pool, &events[0], outbox::DeliveryResult::Delivered(200))
            .await?
    );
    assert!(
        outbox::finish_delivery(&db.pool, &again[0], outbox::DeliveryResult::Delivered(200))
            .await?
    );
    assert!(
        outbox::finish_delivery(
            &db.pool,
            &events[1],
            outbox::DeliveryResult::Retry {
                delay_secs: 120,
                http_status: Some(503),
                error: "retry_fixture",
            }
        )
        .await?
    );
    let retry_due: bool = sqlx::query_scalar(
        "SELECT status='PENDING' AND next_attempt_at BETWEEN
        clock_timestamp()+interval '110 seconds' AND clock_timestamp()+interval '120 seconds'
        FROM webhook_outbox WHERE event_id=$1",
    )
    .bind(events[1].event_id)
    .fetch_one(&db.pool)
    .await?;
    assert!(retry_due);
    assert!(
        outbox::claim_pending_batch(&db.pool, 10, "other", 30)
            .await?
            .is_empty()
    );
    db.close().await
}

#[tokio::test]
async fn reclaim_waits_for_empty_cgroup_and_classifies_by_dispatch() -> TestResult {
    let db = Database::open().await?;
    let tenant = TenantId::new_v4();
    for dispatched in [false, true] {
        let job = new_job(&db.pool, tenant).await?;
        let mut p = profile(&db.pool, tenant).await?;
        let dir = std::env::temp_dir().join(format!("agenthub-test-cgroup-{}", Uuid::new_v4()));
        tokio::fs::create_dir(&dir).await?;
        let procs = dir.join("cgroup.procs");
        tokio::fs::write(&procs, "12345\n").await?;
        p.cgroup_path = Some(dir.to_string_lossy().into_owned());
        let l = acquire(&db.pool, &job, &p).await?;
        let f = &l.fence();
        if dispatched {
            lease::mark_attempt_dispatched(&db.pool, f, l.attempt_id).await?;
        }
        sqlx::query("UPDATE account_leases SET expires_at=clock_timestamp() WHERE id=$1")
            .bind(f.lease_id.0)
            .execute(&db.pool)
            .await?;
        for _ in 0..2 {
            assert_eq!(
                lease::mark_expired_leases_reclaiming(&db.pool, "node")
                    .await?
                    .len(),
                1
            );
        }
        assert!(matches!(
            lease::complete_lease_reclaim(&db.pool, "node", f.lease_id, f.generation).await,
            Err(DbError::CleanupPending)
        ));
        assert!(matches!(
            lease::acquire_account_lease(&db.pool, &p, Maintenance::Probe).await,
            Err(DbError::LeaseConflict)
        ));
        tokio::fs::write(&procs, "").await?;
        assert!(
            !lease::complete_lease_reclaim(&db.pool, "node", f.lease_id, f.generation + 1).await?
        );
        assert!(lease::complete_lease_reclaim(&db.pool, "node", f.lease_id, f.generation).await?);
        assert!(!lease::complete_lease_reclaim(&db.pool, "node", f.lease_id, f.generation).await?);
        let usage = Usage::default();
        let params = publication(
            job.job_id,
            l.attempt_id,
            &p.owner_instance,
            l.job_generation,
            &usage,
        );
        assert_eq!(
            lease::finalize_attempt_and_publish(&db.pool, f, &params).await?,
            FinalizeOutcome::LeaseLost
        );
        assert_eq!(
            lease::finalize_http_attempt_and_publish(&db.pool, &params).await?,
            FinalizeOutcome::LeaseLost
        );
        let result: (String, String) = sqlx::query_as(
            "SELECT j.status,a.status FROM execution_jobs j JOIN execution_attempts a
            ON a.job_id=j.id WHERE j.id=$1",
        )
        .bind(job.job_id.0)
        .fetch_one(&db.pool)
        .await?;
        let expected = if dispatched {
            ("UNKNOWN_OUTCOME", "UNKNOWN_OUTCOME")
        } else {
            ("FAILED", "FAILED_ORPHANED")
        };
        assert_eq!((result.0.as_str(), result.1.as_str()), expected);
        let probe = lease::acquire_account_lease(&db.pool, &p, Maintenance::Probe).await?;
        assert!(probe.fence.generation > f.generation);
        tokio::fs::remove_file(procs).await?;
        tokio::fs::remove_dir(dir).await?;
    }
    db.close().await
}

#[tokio::test]
async fn no_cli_finalizers_and_cancel_commit_race() -> TestResult {
    let db = Database::open().await?;
    let tenant = TenantId::new_v4();
    endpoints(&db.pool, tenant).await?;
    let queued = new_job(&db.pool, tenant).await?;
    assert_eq!(
        lease::finalize_job_without_cli_lease(
            &db.pool,
            WithoutCliLease::NoAttempt(TerminalNoAttempt::QueuedCancellation {
                job_id: queued.job_id
            })
        )
        .await?,
        FinalizeOutcome::Published {
            job_transitioned_to_terminal: true
        }
    );
    let ingest = new_job(&db.pool, tenant).await?;
    let generation =
        jobs::claim_job_for_ingest(&db.pool, ingest.job_id, "node", "owner", 0).await?;
    for (owner, expected) in [
        ("other", FinalizeOutcome::LeaseLost),
        (
            "owner",
            FinalizeOutcome::Published {
                job_transitioned_to_terminal: true,
            },
        ),
        ("owner", FinalizeOutcome::LeaseLost),
    ] {
        assert_eq!(
            lease::finalize_job_without_cli_lease(
                &db.pool,
                WithoutCliLease::NoAttempt(TerminalNoAttempt::IngestFailure {
                    job_id: ingest.job_id,
                    owner_instance: owner,
                    job_generation: generation,
                    error_code: "PARSE_ERROR"
                })
            )
            .await?,
            expected
        );
    }
    assert_eq!(counts(&db.pool).await?, (0, 0, 0, 4));
    for race in [false, true] {
        let job = new_job(&db.pool, tenant).await?;
        let a = attempt();
        let generation =
            jobs::claim_job_for_http_fallback(&db.pool, job.job_id, "node", "owner", 0, &a).await?;
        jobs::mark_http_attempt_dispatched(&db.pool, job.job_id, "owner", generation, a.id).await?;
        let usage = Usage {
            cost_usd: Decimal::ONE,
            ..Default::default()
        };
        let mut params = publication(job.job_id, a.id, "owner", generation - 1, &usage);
        assert_eq!(
            lease::finalize_http_attempt_and_publish(&db.pool, &params).await?,
            FinalizeOutcome::LeaseLost
        );
        params.job_generation = generation;
        let finalize =
            lease::finalize_job_without_cli_lease(&db.pool, WithoutCliLease::Http(&params));
        let (published, status) = if race {
            let (cancel, published) =
                tokio::join!(jobs::request_cancel(&db.pool, tenant, job.job_id), finalize);
            let status = match cancel? {
                jobs::CancelOutcome::AlreadyTerminal => "COMPLETED",
                jobs::CancelOutcome::Requested => "CANCELLED",
                jobs::CancelOutcome::Cancelled => {
                    return Err("running HTTP job treated as queued".into());
                }
            };
            (published?, status)
        } else {
            (finalize.await?, "COMPLETED")
        };
        assert_eq!(
            published,
            FinalizeOutcome::Published {
                job_transitioned_to_terminal: true
            }
        );
        assert_eq!(
            lease::finalize_http_attempt_and_publish(&db.pool, &params).await?,
            FinalizeOutcome::AlreadyPublished
        );
        let actual: (String, Decimal, Option<String>) = sqlx::query_as(
            "SELECT status,total_cost_usd,result_artifact_path
            FROM execution_jobs WHERE id=$1",
        )
        .bind(job.job_id.0)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            actual,
            (
                status.into(),
                Decimal::ONE,
                (status == "COMPLETED").then(|| "/result".into())
            )
        );
        let event_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM webhook_outbox WHERE job_id=$1 AND payload->>'status'=$2",
        )
        .bind(job.job_id.0)
        .bind(status)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(event_count, 2);
    }
    assert_eq!(counts(&db.pool).await?, (0, 2, 2, 8));
    db.close().await
}

#[tokio::test]
async fn http_recovery_fences_stale_finalizer() -> TestResult {
    let db = Database::open().await?;
    for dispatched in [false, true] {
        let job = new_job(&db.pool, TenantId::new_v4()).await?;
        let a = attempt();
        let generation =
            jobs::claim_job_for_http_fallback(&db.pool, job.job_id, "node", "owner", 0, &a).await?;
        if dispatched {
            jobs::mark_http_attempt_dispatched(&db.pool, job.job_id, "owner", generation, a.id)
                .await?;
        }
        assert!(
            !lease::recover_http_attempt(&db.pool, job.job_id, "other", generation, a.id).await?
        );
        assert!(
            lease::recover_http_attempt(&db.pool, job.job_id, "owner", generation, a.id).await?
        );
        let usage = Usage::default();
        let params = publication(job.job_id, a.id, "owner", generation, &usage);
        assert_eq!(
            lease::finalize_http_attempt_and_publish(&db.pool, &params).await?,
            FinalizeOutcome::LeaseLost
        );
        let code: String = sqlx::query_scalar("SELECT error_code FROM execution_jobs WHERE id=$1")
            .bind(job.job_id.0)
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(
            code,
            if dispatched {
                "UNKNOWN_OUTCOME"
            } else {
                "FAILED_ORPHANED"
            }
        );
    }
    db.close().await
}

#[tokio::test]
async fn job_replay_precedes_limit_and_ticket_has_one_winner() -> TestResult {
    let db = Database::open().await?;
    let tenant = TenantId::new_v4();
    let mut a = context(tenant);
    a.idempotency_key = Some("key".into());
    let mut b = a.clone();
    b.job_id = JobId::new_v4();
    let (first, replay) = tokio::join!(
        jobs::create_job_idempotent(&db.pool, &a, "same", "node", "/a", 1),
        jobs::create_job_idempotent(&db.pool, &b, "same", "node", "/b", 1)
    );
    match (first?, replay?) {
        (jobs::CreateOutcome::Created(id), jobs::CreateOutcome::Existing(other))
        | (jobs::CreateOutcome::Existing(other), jobs::CreateOutcome::Created(id)) => {
            assert_eq!(id, other)
        }
        x => panic!("expected one created and one replay, got {x:?}"),
    }
    assert!(matches!(
        jobs::create_job_idempotent(&db.pool, &b, "different", "node", "/b", 1).await,
        Err(DbError::IdempotencyConflict)
    ));
    b.idempotency_key = None;
    assert!(matches!(
        jobs::create_job_idempotent(&db.pool, &b, "same", "node", "/b", 1).await,
        Err(DbError::ConcurrentJobLimit)
    ));
    let p = profile(&db.pool, tenant).await?;
    let expires = Utc::now() + TimeDelta::minutes(1);
    let session = auth_sessions::create(
        &db.pool,
        p.account_id,
        "node",
        "admin",
        "pty_code_paste",
        expires,
    )
    .await?;
    let ticket = ws_tickets::issue(&db.pool, "token-hash", "admin", session, expires).await?;
    assert!(
        ws_tickets::redeem_ticket_once(&db.pool, "token-hash", "wrong", session)
            .await?
            .is_none()
    );
    let (a, b) = tokio::join!(
        ws_tickets::redeem_ticket_once(&db.pool, "token-hash", "admin", session),
        ws_tickets::redeem_ticket_once(&db.pool, "token-hash", "admin", session)
    );
    assert_eq!(a?.into_iter().chain(b?).collect::<Vec<_>>(), vec![ticket]);
    db.close().await
}

#[tokio::test]
async fn seed_preserves_existing_versions_and_keeps_the_newest_latest() -> TestResult {
    let db = Database::open().await?;
    let mut preset: AgentPreset = serde_json::from_value(serde_json::json!({
        "slug":"seeded","title":"Seeded","system_prompt":"original","version":1,
        "preferred_models":{},"reasoning_effort":"high","max_reasoning_effort":"high",
        "sandbox_policy":"doc_read","allowed_tools":[],"max_repair_turns":0
    }))?;
    presets::seed(&db.pool, &preset).await?;
    preset.version = 3;
    preset.system_prompt = "newest".into();
    presets::seed(&db.pool, &preset).await?;
    preset.version = 2;
    preset.system_prompt = "backfill".into();
    presets::seed(&db.pool, &preset).await?;
    preset.system_prompt = "replacement".into();
    presets::seed(&db.pool, &preset).await?;

    for (version, prompt) in [(1, "original"), (2, "backfill"), (3, "newest")] {
        let stored = presets::get(&db.pool, "seeded", Some(version))
            .await?
            .ok_or("missing seeded version")?;
        assert_eq!(stored.system_prompt, prompt);
    }
    let latest = presets::get(&db.pool, "seeded", None)
        .await?
        .ok_or("missing latest version")?;
    assert_eq!(latest.version, 3);
    db.close().await
}

#[tokio::test]
async fn immutable_presets_client_and_file_retention() -> TestResult {
    let db = Database::open().await?;
    let mut preset: AgentPreset = serde_json::from_value(
        serde_json::json!({"slug":"a","title":"A","system_prompt":"original",
        "version":1,"default_json_schema_path":"schema.json","preferred_models":{},"reasoning_effort":"high","max_reasoning_effort":"high","sandbox_policy":"doc_read",
        "allowed_tools":[],"max_repair_turns":0}),
    )?;
    assert_eq!(presets::publish(&db.pool, &preset).await?, 1);
    preset.system_prompt = "updated".into();
    let (v2, v3) = tokio::join!(
        presets::publish(&db.pool, &preset),
        presets::publish(&db.pool, &preset)
    );
    let mut versions = [v2?, v3?];
    versions.sort();
    assert_eq!(versions, [2, 3]);
    assert_eq!(
        presets::get(&db.pool, "a", Some(1))
            .await?
            .ok_or("missing v1")?
            .system_prompt,
        "original"
    );
    assert_eq!(
        presets::get(&db.pool, "a", None)
            .await?
            .ok_or("missing latest")?
            .version,
        3
    );
    let tenant = TenantId::new_v4();
    let client = clients::Client {
        tenant_id: tenant.0,
        key_id: "key".into(),
        secret_hmac: "hmac".into(),
        label: "client".into(),
        scopes: sqlx::types::Json(vec!["jobs:read".into()]),
        max_concurrent_jobs: 1,
        max_cost_usd_per_job: Decimal::ONE,
        allow_external_egress: false,
    };
    let id = clients::create(&db.pool, &client).await?;
    assert!(clients::active_by_key(&db.pool, "key").await?.is_some());
    assert!(clients::revoke(&db.pool, tenant, id).await?);
    assert!(clients::active_by_key(&db.pool, "key").await?.is_none());
    let file = uploaded_files::UploadedFile {
        id: Uuid::new_v4(),
        tenant_id: tenant.0,
        node_id: "node".into(),
        purpose: "user_data".into(),
        original_filename: "data.csv".into(),
        detected_format: "csv".into(),
        container_profile_id: None,
        storage_path: "/upload/data".into(),
        size_bytes: 12,
        sha256: "ab".repeat(32),
        expires_at: Utc::now() + TimeDelta::hours(1),
    };
    uploaded_files::register(&db.pool, &file).await?;
    assert!(
        uploaded_files::get(&db.pool, TenantId::new_v4(), file.id)
            .await?
            .is_none()
    );
    assert_eq!(
        uploaded_files::get(&db.pool, tenant, file.id)
            .await?
            .ok_or("missing file")?
            .sha256,
        file.sha256
    );
    sqlx::query("UPDATE uploaded_files SET expires_at=clock_timestamp()")
        .execute(&db.pool)
        .await?;
    assert!(
        uploaded_files::get(&db.pool, tenant, file.id)
            .await?
            .is_none()
    );
    assert_eq!(
        retention::expired_files(&db.pool, "node", 10).await?.len(),
        1
    );
    assert!(uploaded_files::mark_deleted(&db.pool, tenant, file.id, "node").await?);
    let cfg = agenthub_core::config::RetentionConfig {
        orphan_runtime_max_age_secs: 1,
        uploads_ttl_hours: 0,
        files_ttl_hours: 0,
        results_ttl_hours: 0,
        auth_sessions_ttl_hours: 0,
        webhook_delivered_ttl_days: 0,
        webhook_dead_letter_ttl_days: 0,
        job_metadata_ttl_days: 0,
        cleanup_after_job_completion: true,
        retention_poll_interval_secs: 30,
    };
    let (job, p, l) = ready(&db.pool).await?;
    let usage = Usage::default();
    let params = publication(
        job.job_id,
        l.attempt_id,
        &p.owner_instance,
        l.job_generation,
        &usage,
    );
    lease::finalize_attempt_and_publish(&db.pool, &l.fence(), &params).await?;
    let targets = retention::expired_artifacts(&db.pool, "node", &cfg, 1).await?;
    assert_eq!(targets.len(), 1);
    retention::acknowledge_artifacts(&db.pool, "node", &targets[0]).await?;
    retention::purge(&db.pool, &cfg, 100).await?;
    assert_eq!(counts(&db.pool).await?, (0, 0, 0, 0));
    db.close().await
}

#[tokio::test]
async fn terminal_job_is_checked_before_touching_a_still_live_lease() -> TestResult {
    let db = Database::open().await?;
    let (job, p, l) = ready(&db.pool).await?;
    sqlx::query("UPDATE execution_jobs SET status='UNKNOWN_OUTCOME',finished_at=clock_timestamp() WHERE id=$1")
        .bind(job.job_id.0).execute(&db.pool).await?;
    let usage = Usage::default();
    let params = publication(
        job.job_id,
        l.attempt_id,
        &p.owner_instance,
        l.job_generation,
        &usage,
    );
    assert_eq!(
        lease::finalize_attempt_and_publish(&db.pool, &l.fence(), &params).await?,
        FinalizeOutcome::LeaseLost
    );
    let state: (String, String, String) = sqlx::query_as(
        "SELECT j.status,l.state,a.status FROM execution_jobs j
        JOIN account_leases l ON l.job_id=j.id JOIN execution_attempts a ON a.lease_id=l.id",
    )
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(
        state,
        ("UNKNOWN_OUTCOME".into(), "ACTIVE".into(), "RUNNING".into())
    );
    assert_eq!(counts(&db.pool).await?, (1, 1, 0, 0));
    db.close().await
}

#[tokio::test]
async fn quota_log_timestamp_is_taken_after_waiting_for_window_lock() -> TestResult {
    let db = Database::open().await?;
    let (job, p, l) = ready(&db.pool).await?;
    lease::mark_attempt_dispatched(&db.pool, &l.fence(), l.attempt_id).await?;
    let mut locked = db.pool.begin().await?;
    sqlx::query("SELECT window_seconds FROM account_quota_windows WHERE account_id=$1 AND window_seconds=18000 FOR UPDATE")
        .bind(p.account_id.0).execute(&mut *locked).await?;
    let pool = db.pool.clone();
    let writer = tokio::spawn(async move {
        let usage = Usage {
            estimated_5h_delta: 0.25,
            ..Usage::default()
        };
        let params = publication(
            job.job_id,
            l.attempt_id,
            &p.owner_instance,
            l.job_generation,
            &usage,
        );
        lease::finalize_attempt_and_publish(&pool, &l.fence(), &params).await
    });
    tokio::time::timeout(Duration::from_millis(1500), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE application_name=$1
                AND wait_event_type='Lock' AND query LIKE '%account_quota_windows%')",
            )
            .bind(&db.schema)
            .fetch_one(&db.admin)
            .await?;
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok::<(), sqlx::Error>(())
    })
    .await??;
    let probed_at = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&mut *locked)
        .await?;
    locked.commit().await?;
    assert_eq!(
        writer.await??,
        FinalizeOutcome::Published {
            job_transitioned_to_terminal: true
        }
    );
    let snapshot = quotas::ProbeSnapshot {
        account_id: p.account_id,
        model_group: "group",
        window_seconds: 18000,
        quota_scope_id: "scope",
        window_state: "ACTIVE",
        reported_used: 0.5,
        probed_at,
        resets_at: None,
        is_allowed: true,
    };
    assert!(quotas::apply_probe_snapshot(&db.pool, &snapshot).await?);
    let delta: f64 = sqlx::query_scalar(
        "SELECT estimated_delta FROM account_quota_windows WHERE account_id=$1
        AND window_seconds=18000",
    )
    .bind(p.account_id.0)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(delta, 0.25);
    db.close().await
}

#[tokio::test]
async fn job_claim_rechecks_eligibility_deadline_and_generation() -> TestResult {
    let db = Database::open().await?;
    let tenant = TenantId::new_v4();
    let job = new_job(&db.pool, tenant).await?;
    let p = profile(&db.pool, tenant).await?;
    let other_tenant_profile = profile(&db.pool, TenantId::new_v4()).await?;
    assert!(matches!(
        acquire(&db.pool, &job, &other_tenant_profile).await,
        Err(DbError::Ineligible(_))
    ));
    let snap = quotas::ProbeSnapshot {
        account_id: p.account_id,
        model_group: "group",
        window_seconds: 18000,
        quota_scope_id: "scope",
        window_state: "ACTIVE",
        reported_used: 0.95,
        probed_at: Utc::now(),
        resets_at: None,
        is_allowed: true,
    };
    assert!(quotas::apply_probe_snapshot(&db.pool, &snap).await?);
    assert!(matches!(
        acquire(&db.pool, &job, &p).await,
        Err(DbError::QuotaUnavailable)
    ));
    let p = profile(&db.pool, tenant).await?;
    sqlx::query("UPDATE execution_jobs SET deadline_at=clock_timestamp() WHERE id=$1")
        .bind(job.job_id.0)
        .execute(&db.pool)
        .await?;
    assert!(matches!(
        acquire(&db.pool, &job, &p).await,
        Err(DbError::DeadlineExceeded)
    ));
    assert_eq!(
        accounts::get(&db.pool, p.account_id)
            .await?
            .lease_generation,
        0
    );
    assert_eq!(counts(&db.pool).await?, (0, 0, 0, 0));
    let job = new_job(&db.pool, tenant).await?;
    let generation = jobs::claim_job_for_ingest(&db.pool, job.job_id, "node", "owner", 0).await?;
    assert!(!jobs::recover_ingest(&db.pool, job.job_id, "node", "other", generation).await?);
    assert!(jobs::recover_ingest(&db.pool, job.job_id, "node", "owner", generation).await?);
    assert!(matches!(
        acquire(&db.pool, &job, &p).await,
        Err(DbError::LeaseLost)
    ));
    let actual: (String, i64) =
        sqlx::query_as("SELECT status,job_generation FROM execution_jobs WHERE id=$1")
            .bind(job.job_id.0)
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(actual, ("QUEUED".into(), generation + 1));
    db.close().await
}

#[tokio::test]
async fn failover_requires_origin_policy_and_current_job_owner() -> TestResult {
    use agenthub_core::eligibility::FailoverContext;
    let db = Database::open().await?;
    let (job, origin, first) = ready(&db.pool).await?;
    let mut candidate = profile(&db.pool, job.tenant_id).await?;
    let usage = Usage {
        input_tokens: 10,
        ..Default::default()
    };
    lease::mark_attempt_dispatched(&db.pool, &first.fence(), first.attempt_id).await?;
    let mut params = publication(
        job.job_id,
        first.attempt_id,
        &origin.owner_instance,
        first.job_generation,
        &usage,
    );
    params.result = AttemptResult::RateLimited;
    params.result_artifact_path = None;
    assert_eq!(
        lease::finish_rate_limited_attempt(&db.pool, &first.fence(), &params).await?,
        FinalizeOutcome::Published {
            job_transitioned_to_terminal: false
        }
    );
    let origin_scope = accounts::get(&db.pool, origin.account_id)
        .await?
        .quota_scope_id;
    let ctx = FailoverContext {
        origin_account_id: origin.account_id,
        origin_allow_auto_failover_on_429: true,
        exhausted_quota_scopes: [origin_scope].into_iter().collect(),
    };
    let second = Attempt {
        number: 2,
        ..attempt()
    };
    let scheduler = Default::default();
    candidate.owner_instance = "node:stranger".into();
    let mut claim = AcquireLeaseParams {
        job: &job,
        profile: &candidate,
        expected_job_generation: first.job_generation,
        attempt: &second,
        model_group: "group",
        scheduler: &scheduler,
        failover: Some(&ctx),
    };
    assert!(matches!(
        lease::acquire_job_and_account_lease(&db.pool, &claim).await,
        Err(DbError::LeaseLost)
    ));
    let owner = ProfileOwner {
        owner_instance: origin.owner_instance.clone(),
        ..candidate.clone()
    };
    claim.profile = &owner;
    claim.expected_job_generation -= 1;
    assert!(matches!(
        lease::acquire_job_and_account_lease(&db.pool, &claim).await,
        Err(DbError::LeaseLost)
    ));
    claim.expected_job_generation = first.job_generation;
    sqlx::query("UPDATE cli_accounts SET allow_auto_failover_on_429=false WHERE id=$1")
        .bind(origin.account_id.0)
        .execute(&db.pool)
        .await?;
    assert!(matches!(
        lease::acquire_job_and_account_lease(&db.pool, &claim).await,
        Err(DbError::Ineligible(_))
    ));
    sqlx::query("UPDATE cli_accounts SET allow_auto_failover_on_429=true WHERE id=$1")
        .bind(origin.account_id.0)
        .execute(&db.pool)
        .await?;
    let lease = lease::acquire_job_and_account_lease(&db.pool, &claim).await?;
    assert_eq!(lease.job_generation, first.job_generation + 1);
    assert!(!lease::heartbeat_lease(&db.pool, &first.fence(), 30).await?);
    assert_eq!(counts(&db.pool).await?, (2, 2, 1, 0));
    db.close().await
}

const LOGIN_CHALLENGE: auth_sessions::Challenge<'static> = auth_sessions::Challenge {
    auth_url: "https://auth.example.test",
    user_code: None,
    callback_port: Some(1455),
    expected_state_hash: Some("hash"),
};

async fn starting_login(pool: &PgPool) -> TestResult<(agenthub_core::AuthSessionId, LeaseFence)> {
    let owner = profile(pool, TenantId::new_v4()).await?;
    let id = agenthub_core::AuthSessionId::new_v4();
    let lease = lease::start_auth_session(
        pool,
        &owner,
        id,
        "admin",
        "loopback_relay",
        Utc::now() + TimeDelta::minutes(5),
        false,
    )
    .await?;
    Ok((id, lease.fence))
}

#[tokio::test]
async fn auth_writes_recheck_deadlines_after_row_lock_rollback() -> TestResult {
    #[derive(Clone, Copy, Debug)]
    enum Write {
        WaitingUser,
        Consume,
        Finalize,
        RecordGroup,
    }
    use Write::*;
    let db = Database::open().await?;
    for (write, locked_table, expires_table) in [
        (WaitingUser, "auth_sessions", "auth_sessions"),
        (WaitingUser, "account_leases", "account_leases"),
        (Consume, "auth_sessions", "auth_sessions"),
        (Consume, "account_leases", "account_leases"),
        (Finalize, "auth_sessions", "auth_sessions"),
        (Finalize, "auth_sessions", "account_leases"),
        (Finalize, "account_leases", "account_leases"),
        (RecordGroup, "account_leases", "account_leases"),
    ] {
        let (id, fence) = starting_login(&db.pool).await?;
        assert!(lease::record_auth_process_group(&db.pool, &fence, id, 101, 1).await?);
        let state = match write {
            WaitingUser => "STARTING",
            _ => {
                assert!(auth_sessions::waiting_user(&db.pool, id, &fence, &LOGIN_CHALLENGE).await?);
                if matches!(write, Finalize) {
                    assert!(
                        auth_sessions::consume(&db.pool, id, "node", &fence, Some("hash")).await?
                    );
                    "COMPLETING"
                } else {
                    "WAITING_USER"
                }
            }
        };
        let row = |table| {
            if table == "auth_sessions" {
                id.0
            } else {
                fence.lease_id.0
            }
        };
        // Commit the deadline separately so the lock holder can roll back unchanged.
        let expires: chrono::DateTime<Utc> = sqlx::query_scalar(&format!(
            "UPDATE {expires_table} SET expires_at=clock_timestamp()+interval '1.2 seconds' WHERE id=$1 RETURNING expires_at"
        )).bind(row(expires_table)).fetch_one(&db.pool).await?;
        let mut blocker = db.pool.begin().await?;
        sqlx::query(&format!(
            "SELECT id FROM {locked_table} WHERE id=$1 FOR UPDATE"
        ))
        .bind(row(locked_table))
        .execute(&mut *blocker)
        .await?;
        let pool = db.pool.clone();
        let writer = tokio::spawn(async move {
            match write {
                WaitingUser => {
                    auth_sessions::waiting_user(&pool, id, &fence, &LOGIN_CHALLENGE).await
                }
                Consume => auth_sessions::consume(&pool, id, "node", &fence, Some("hash")).await,
                Finalize => auth_sessions::finalize(&pool, id, &fence, "SUCCEEDED", Some(true))
                    .await
                    .map(|()| true),
                RecordGroup => lease::record_auth_process_group(&pool, &fence, id, 102, 2).await,
            }
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE application_name=$1 AND wait_event_type='Lock')",
                ).bind(&db.schema).fetch_one(&db.admin).await?;
                if waiting { return Ok::<(), sqlx::Error>(()) }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }).await??;
        let remaining: f64 = sqlx::query_scalar(
            "SELECT extract(epoch FROM $1::timestamptz-clock_timestamp())::float8",
        )
        .bind(expires)
        .fetch_one(&mut *blocker)
        .await?;
        assert!(remaining > 0., "{write:?} must start waiting before expiry");
        sqlx::query("SELECT pg_sleep($1)")
            .bind(remaining + 0.03)
            .execute(&mut *blocker)
            .await?;
        blocker.rollback().await?;
        let outcome = writer.await?;
        match write {
            Finalize => assert!(matches!(outcome, Err(DbError::LeaseLost))),
            _ => assert!(!outcome?),
        }
        let after: (String, String, i32, i64, i64) = sqlx::query_as(
            "SELECT s.state,l.state,l.process_pgid,l.process_start_ticks,a.auth_generation
             FROM auth_sessions s JOIN account_leases l ON l.auth_session_id=s.id
             JOIN cli_accounts a ON a.id=l.account_id WHERE s.id=$1",
        )
        .bind(id.0)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(after, (state.into(), "ACTIVE".into(), 101, 1, 0));
    }
    db.close().await
}

#[tokio::test]
async fn auth_lock_timeout_leaves_challenge_available_for_retry() -> TestResult {
    let db = Database::open().await?;
    let (id, fence) = starting_login(&db.pool).await?;
    let stale = LeaseFence {
        generation: fence.generation - 1,
        ..fence.clone()
    };
    assert!(!auth_sessions::waiting_user(&db.pool, id, &stale, &LOGIN_CHALLENGE).await?);
    let publish = || auth_sessions::waiting_user(&db.pool, id, &fence, &LOGIN_CHALLENGE);
    let mut blocker = db.pool.begin().await?;
    sqlx::query("SELECT id FROM account_leases WHERE id=$1 FOR UPDATE")
        .bind(fence.lease_id.0)
        .execute(&mut *blocker)
        .await?;
    let result = tokio::time::timeout(Duration::from_secs(5), publish()).await?;
    assert!(
        matches!(result, Err(DbError::Sql(sqlx::Error::Database(e))) if e.code().as_deref()==Some("55P03"))
    );
    blocker.rollback().await?;
    assert!(publish().await?);
    assert!(!publish().await?);
    let mut blocker = db.pool.begin().await?;
    sqlx::query("SELECT id FROM auth_sessions WHERE id=$1 FOR UPDATE")
        .bind(id.0)
        .execute(&mut *blocker)
        .await?;
    let consume = |hash| auth_sessions::consume(&db.pool, id, "node", &fence, Some(hash));
    let result = tokio::time::timeout(Duration::from_secs(5), consume("hash")).await?;
    assert!(
        matches!(result, Err(DbError::Sql(sqlx::Error::Database(e))) if e.code().as_deref()==Some("55P03"))
    );
    blocker.rollback().await?;
    assert!(!consume("wrong").await?);
    assert!(consume("hash").await?);
    assert!(!consume("hash").await?);
    for (pgid, ticks) in [(101, 1), (102, 2)] {
        assert!(lease::record_auth_process_group(&db.pool, &fence, id, pgid, ticks).await?);
    }
    auth_sessions::finalize(&db.pool, id, &fence, "SUCCEEDED", Some(true)).await?;
    let after: (String, String, i32, i64, i64) = sqlx::query_as(
        "SELECT s.state,l.state,l.process_pgid,l.process_start_ticks,a.auth_generation
         FROM auth_sessions s JOIN account_leases l ON l.auth_session_id=s.id
         JOIN cli_accounts a ON a.id=l.account_id WHERE s.id=$1",
    )
    .bind(id.0)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(after, ("SUCCEEDED".into(), "RELEASED".into(), 102, 2, 1));
    db.close().await
}

#[tokio::test]
async fn dispatch_balances_tenants_and_obeys_queue_wait_at_claim() -> TestResult {
    let db = Database::open().await?;
    let first = TenantId::new_v4();
    let second = TenantId::new_v4();
    let a1 = new_job(&db.pool, first).await?;
    let a2 = new_job(&db.pool, first).await?;
    let a3 = new_job(&db.pool, first).await?;
    let b1 = new_job(&db.pool, second).await?;
    let b2 = new_job(&db.pool, second).await?;
    let ids = |rows: Vec<jobs::QueueEntry>| rows.into_iter().map(|row| row.id).collect::<Vec<_>>();

    assert_eq!(
        ids(jobs::dispatch_candidates(&db.pool, "node", &[], &[], 3).await?),
        [a1.job_id.0, b1.job_id.0, a2.job_id.0]
    );
    // A backed-off queued job is excluded from candidates without counting as an occupied tenant slot.
    assert_eq!(
        ids(jobs::dispatch_candidates(&db.pool, "node", &[], &[a1.job_id.0], 3).await?),
        [a2.job_id.0, b1.job_id.0, a3.job_id.0]
    );
    let active = jobs::claim_job_for_ingest_with_timeout(
        &db.pool,
        a1.job_id,
        "node",
        "fixture",
        0,
        Some(60),
    )
    .await?;
    assert_eq!(active, 1);
    assert_eq!(
        ids(jobs::dispatch_candidates(&db.pool, "node", &[a1.job_id.0], &[], 3).await?),
        [b1.job_id.0, a2.job_id.0, b2.job_id.0]
    );
    sqlx::query(
        "UPDATE execution_jobs SET created_at=clock_timestamp()-interval '2 minutes' WHERE id=$1",
    )
    .bind(a3.job_id.0)
    .execute(&db.pool)
    .await?;
    assert!(matches!(
        jobs::claim_job_for_ingest_with_timeout(
            &db.pool,
            a3.job_id,
            "node",
            "fixture",
            0,
            Some(60)
        )
        .await,
        Err(DbError::DeadlineExceeded),
    ));
    assert!(matches!(
        lease::finalize_job_terminal_no_attempt(
            &db.pool,
            TerminalNoAttempt::QueuedTimeout {
                job_id: a3.job_id,
                queue_wait_secs: 60,
            }
        )
        .await?,
        FinalizeOutcome::Published { .. },
    ));
    db.close().await
}

#[tokio::test]
async fn tenant_catalog_and_durable_pin_survive_requeue_and_artifact_purge() -> TestResult {
    use agenthub_db::catalog::{self, AccountModelPolicy};
    let db = Database::open().await?;
    let tenant = TenantId::new_v4();
    let pin = profile(&db.pool, tenant).await?;
    let other = profile(&db.pool, tenant).await?;
    let foreign = profile(&db.pool, TenantId::new_v4()).await?;
    let (revision, _) = catalog::list_tenant_catalog(&db.pool, tenant, "node").await?;
    let model = "gpt-6.1-sol";
    catalog::put_policy(
        &db.pool,
        pin.account_id,
        model,
        &AccountModelPolicy {
            allowed_efforts: Some(vec![ReasoningEffort::Medium, ReasoningEffort::Max]),
            enabled: true,
        },
    )
    .await?;
    let (next, targets) = catalog::list_tenant_catalog(&db.pool, tenant, "node").await?;
    assert!(next > revision);
    assert!(targets.iter().all(|t| t.account_id != foreign.account_id));
    let entry = catalog::resolve_model_for_account(
        &db.pool,
        pin.account_id,
        model,
        Some(ReasoningEffort::Medium),
    )
    .await?;
    assert_eq!(entry.allowed_efforts, [ReasoningEffort::Medium]);
    assert!(matches!(
        catalog::resolve_model_for_account(
            &db.pool,
            pin.account_id,
            model,
            Some(ReasoningEffort::Max)
        )
        .await,
        Err(DbError::Ineligible(_))
    ));
    let mut job = context(tenant);
    job.routing_policy.requested_account_id = Some(pin.account_id);
    job.routing_policy.explicit_model = Some(model.into());
    job.routing_policy.requested_effort = Some(ReasoningEffort::Medium);
    job.routing_policy.failover_policy = FailoverPolicy::None;
    job.idempotency_key = Some("recover".into());
    let sha = "f".repeat(64);
    jobs::create_job_idempotent(&db.pool, &job, &sha, "node", "/manifest", 10).await?;
    assert_eq!(
        jobs::find_by_idempotency_key(&db.pool, tenant, "recover").await?,
        Some((job.job_id.0, sha))
    );
    assert!(
        jobs::find_by_idempotency_key(&db.pool, TenantId::new_v4(), "recover")
            .await?
            .is_none()
    );
    let mut physical = attempt();
    physical.resolved_model = model.into();
    physical.resolved_effort = Some(ReasoningEffort::Medium);
    // Simulate a stale dispatcher's view, including loss of the in-memory pin.
    let mut stale = job.clone();
    stale.routing_policy.requested_account_id = None;
    let scheduler = Default::default();
    let generation =
        jobs::claim_job_for_ingest(&db.pool, job.job_id, "node", &pin.owner_instance, 0).await?;
    sqlx::query("UPDATE execution_jobs SET status='QUEUED',owner_instance=NULL,pinned_account_id=NULL WHERE id=$1")
        .bind(job.job_id.0).execute(&db.pool).await?;
    let mut params = AcquireLeaseParams {
        job: &stale,
        profile: &other,
        expected_job_generation: generation,
        attempt: &physical,
        model_group: "codex",
        scheduler: &scheduler,
        failover: None,
    };
    assert!(
        lease::acquire_job_and_account_lease(&db.pool, &params)
            .await
            .is_err()
    );
    params.profile = &pin;
    let lease = lease::acquire_job_and_account_lease(&db.pool, &params).await?;
    lease::mark_attempt_dispatched(&db.pool, &lease.fence(), physical.id).await?;
    let usage = Usage::default();
    let mut done = publication(
        job.job_id,
        physical.id,
        &pin.owner_instance,
        lease.job_generation,
        &usage,
    );
    let result = "a".repeat(64);
    done.result_sha256 = Some(&result);
    lease::finalize_attempt_and_publish(&db.pool, &lease.fence(), &done).await?;
    let receipt = jobs::load_terminal_receipt(&db.pool, tenant, job.job_id)
        .await?
        .ok_or("missing receipt")?;
    assert_eq!(receipt["requested_model"], model);
    assert!(receipt["reported_model"].is_null());
    assert_eq!(receipt["result_sha256"], result);
    assert_eq!(
        receipt["attempts"][0]["account_id"],
        serde_json::json!(pin.account_id)
    );
    sqlx::query("UPDATE execution_jobs SET artifact_purged_at=clock_timestamp() WHERE id=$1")
        .bind(job.job_id.0)
        .execute(&db.pool)
        .await?;
    assert_eq!(
        jobs::load_terminal_receipt(&db.pool, tenant, job.job_id).await?,
        Some(receipt)
    );
    db.close().await
}

#[tokio::test]
async fn migration_0002_and_0007_constraints_and_dedicated_listeners() -> TestResult {
    let db = Database::open().await?;
    let tenant = TenantId::new_v4();

    // Finding 1: Docker HTTP webhook endpoint succeeds while non-HTTP/HTTPS schemes fail CHECK.
    let valid_secret = "0123456789abcdef".repeat(4);
    let http_endpoint = outbox::register_managed_endpoint(
        &db.pool,
        tenant,
        "http://app/api/agenthub/v1/webhook",
        &valid_secret,
    )
    .await?;
    assert_ne!(http_endpoint, Uuid::nil());
    let ftp_err =
        outbox::register_managed_endpoint(&db.pool, tenant, "ftp://app/webhook", &valid_secret)
            .await
            .err()
            .ok_or("expected ftp URL to fail webhook_endpoints_url_check")?;
    let DbError::Sql(sqlx::Error::Database(db_err)) = ftp_err else {
        return Err(format!("expected database error for ftp URL, got {ftp_err}").into());
    };
    assert_eq!(db_err.code().as_deref(), Some("23514"));
    assert_eq!(db_err.constraint(), Some("webhook_endpoints_url_check"));

    // Finding 8: Anchored origin CHECK rejects lookalike public domains and accepts Docker/loopback.
    let account_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO accounts(id, kind, provider, contract_tier, label)
         VALUES ($1, 'api', 'openai_compatible', 'local_self_hosted', 'local-vllm')",
    )
    .bind(account_id)
    .execute(&db.pool)
    .await?;
    sqlx::query(
        "INSERT INTO api_accounts(account_id, adapter, origin, secret_ref)
         VALUES ($1, 'openai_compatible', 'http://vllm:8000', 'env:TEST_KEY')",
    )
    .bind(account_id)
    .execute(&db.pool)
    .await?;
    for bad_origin in [
        "http://localhost.evil.com",
        "http://127.0.0.1.evil.com",
        "http://[::1].evil.com",
    ] {
        let bad_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO accounts(id, kind, provider, contract_tier, label)
             VALUES ($1, 'api', 'openai_compatible', 'local_self_hosted', $2)",
        )
        .bind(bad_id)
        .bind(format!("bad-{bad_id}"))
        .execute(&db.pool)
        .await?;
        let res = sqlx::query(
            "INSERT INTO api_accounts(account_id, adapter, origin, secret_ref)
             VALUES ($1, 'openai_compatible', $2, 'env:TEST_KEY')",
        )
        .bind(bad_id)
        .bind(bad_origin)
        .execute(&db.pool)
        .await;
        assert!(res.is_err(), "expected CHECK rejection for {bad_origin}");
    }

    // Finding 4: Two dedicated PG listeners do not starve a max_connections = 2 app pool.
    let small_opts = (*db.pool.connect_options()).clone();
    let small_app_pool = PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(2))
        .connect_with(small_opts)
        .await?;
    let l1 = agenthub_db::DedicatedPgListener::connect(&small_app_pool, jobs::JOB_EVENTS_CHANNEL)
        .await?;
    let l2 =
        agenthub_db::DedicatedPgListener::connect(&small_app_pool, outbox::WEBHOOK_OUTBOX_CHANNEL)
            .await?;
    let (c1, c2) = tokio::join!(small_app_pool.acquire(), small_app_pool.acquire());
    let conn1 = c1?;
    let conn2 = c2?;
    drop(conn1);
    drop(conn2);
    l1.close().await;
    l2.close().await;
    small_app_pool.close().await;

    db.close().await
}

#[tokio::test]
async fn round2_mixed_windows_20m_slot_hold_banned_models_and_six_api_seed() -> TestResult {
    let db = Database::open().await?;
    let tenant = TenantId::new_v4();
    let acc = profile(&db.pool, tenant).await?;
    let now = Utc::now();

    // Finding 12: Exact 6 active 2026 metered API models enabled on fresh seed (gpt-6.1-sol disabled).
    let seeded_api: Vec<(String, String)> = sqlx::query_as(
        "SELECT provider, model_id FROM provider_models
         WHERE provider IN ('openai', 'gemini') AND enabled = true AND pricing IS NOT NULL
         ORDER BY provider COLLATE \"C\", model_id COLLATE \"C\"",
    )
    .fetch_all(&db.pool)
    .await?;
    assert_eq!(
        seeded_api,
        vec![
            ("gemini".into(), "gemini-4-hydrogen".into()),
            ("gemini".into(), "gemini-4-neon".into()),
            ("openai".into(), "gpt-6-luna".into()),
            ("openai".into(), "gpt-6.1-terra".into()),
            ("openai".into(), "gpt-6.2-astra".into()),
            ("openai".into(), "gpt-6.2-sol".into()),
        ]
    );
    let sol_enabled: bool = sqlx::query_scalar(
        "SELECT enabled FROM provider_models WHERE provider='openai' AND model_id='gpt-6.1-sol'",
    )
    .fetch_one(&db.pool)
    .await?;
    assert!(!sol_enabled);

    // Finding 9: put_model rejects banned models on live DB.
    let banned = ProviderModel {
        provider: "gemini".into(),
        model_id: "gemini-4-argon".into(),
        display_name: "Argon".into(),
        allowed_efforts: vec![ReasoningEffort::Medium],
        default_effort: Some(ReasoningEffort::Medium),
        capabilities: ModelCapabilities {
            schema_mode: SchemaMode::NativeInline,
            max_native_schema_bytes: None,
            fallback_schema_mode: None,
            normalized_files: true,
            supports_attachments: true,
            raw_pdf_vision: true,
            enforces_output_token_cap: true,
            context_window_tokens: Some(1_048_576),
            max_output_tokens: Some(65_536),
        },
        pricing: Some(serde_json::json!({
            "currency": "USD",
            "input_per_million_usd": "1.00",
            "cached_input_per_million_usd": "0.10",
            "output_per_million_usd": "2.00"
        })),
        quota_group: "gemini".into(),
        enabled: true,
        sort_order: 99,
    };
    assert!(matches!(
        catalog::put_model(&db.pool, &banned).await,
        Err(DbError::Invalid(_))
    ));

    // Finding 5: Mixed-window probe (3600s + 18000s + 604800s) persists all windows
    // and only applies estimated_5h_delta / estimated_7d_delta to 18000 / 604800.
    for (secs, used) in [(3_600, 0.15), (18_000, 0.30), (604_800, 0.45)] {
        let changed = quotas::apply_probe_snapshot(
            &db.pool,
            &quotas::ProbeSnapshot {
                account_id: acc.account_id,
                model_group: "gemini",
                window_seconds: secs,
                quota_scope_id: "scope",
                window_state: "ACTIVE",
                reported_used: used,
                probed_at: now,
                resets_at: Some(now + TimeDelta::seconds(secs as i64)),
                is_allowed: true,
            },
        )
        .await?;
        assert!(changed);
    }
    let stored_windows: Vec<(i32, f64)> = sqlx::query_as(
        "SELECT window_seconds, provider_reported_used FROM account_quota_windows
         WHERE account_id=$1 AND model_group='gemini' ORDER BY window_seconds",
    )
    .bind(acc.account_id.0)
    .fetch_all(&db.pool)
    .await?;
    assert_eq!(
        stored_windows,
        vec![(3_600, 0.15), (18_000, 0.30), (604_800, 0.45)]
    );

    // Finding 8: release_api_slot holds UNKNOWN_OUTCOME slots for 20 minutes.
    let (api_acc, _model) = api_fixture(&db.pool, tenant).await?;
    api_accounts::write(
        &db.pool,
        Some(api_acc.0),
        serde_json::json!({"timeout_secs": 1200}),
    )
    .await?;
    let job = new_api_job(&db.pool, tenant).await?;
    let att = attempt();
    let generation = dispatch_api(&db.pool, &job, api_acc, &att, Decimal::new(5, 2)).await?;
    let zero_usage = Usage::default();
    let mut params = publication(job.job_id, att.id, "api-worker", generation, &zero_usage);
    params.result = AttemptResult::UnknownOutcome;
    params.cost_confirmed = false;
    params.result_artifact_path = None;
    lease::finalize_http_attempt_and_publish(&db.pool, &params).await?;
    let hold_secs: f64 = sqlx::query_scalar(
        "SELECT EXTRACT(EPOCH FROM (api_slot_release_at - finished_at))::float8
         FROM execution_attempts WHERE id=$1",
    )
    .bind(att.id.0)
    .fetch_one(&db.pool)
    .await?;
    assert!(
        (1190.0..=1210.0).contains(&hold_secs),
        "expected ~1200s (20 min) slot hold, got {hold_secs}"
    );

    db.close().await
}

#[tokio::test]
async fn webhook_worker_upgrade_binds_queued_events_to_their_original_endpoints() -> TestResult {
    let previous = Migrator {
        migrations: MIGRATOR
            .iter()
            .filter(|m| m.version < 12)
            .cloned()
            .collect::<Vec<_>>()
            .into(),
        ..Migrator::DEFAULT
    };
    let db = Database::open_with(&previous).await?;
    let tenant = TenantId::new_v4();
    let job = new_job(&db.pool, tenant).await?;
    let mut pending = std::collections::HashMap::new();
    for (query, expected) in [
        ("", "default"),
        ("?connection=alpha-1", "alpha-1"),
        ("?connection=Beta", "default"),
        ("?connection=a&connection=b", "default"),
        ("?connection=alpha&flag=x", "default"),
    ] {
        let url = format!("https://example.test/events{query}");
        let endpoint =
            outbox::register_endpoint(&db.pool, tenant, &url, "fixture:synthetic").await?;
        let event: Uuid = sqlx::query_scalar(
            "INSERT INTO webhook_outbox(endpoint_id,tenant_id,job_id,event_type,payload,attempts)
             VALUES ($1,$2,$3,'job.completed',jsonb_build_object('status','COMPLETED'),1) RETURNING event_id",
        )
        .bind(endpoint)
        .bind(tenant.0)
        .bind(job.job_id.0)
        .fetch_one(&db.pool).await?;
        pending.insert(event, (endpoint, expected));
    }
    MIGRATOR.run(&db.pool).await?;
    let deliveries = outbox::claim_pending_batch(&db.pool, 10, "after-upgrade", 30).await?;
    for delivery in deliveries {
        let (endpoint, expected) = pending
            .remove(&delivery.event_id)
            .ok_or("unexpected event")?;
        assert_eq!(delivery.endpoint_id, endpoint);
        assert_eq!(delivery.connection_id, expected);
        assert_eq!(delivery.attempts, 2);
    }
    assert!(pending.is_empty());
    db.close().await
}
