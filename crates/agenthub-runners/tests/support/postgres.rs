use super::*;
use agenthub_core::models::AccountStatus;
use agenthub_db::{
    accounts, jobs,
    lease::{self, Maintenance, ProfileOwner},
};
use agenthub_runners::prober::{self, ProbeTrigger};
use chrono::{TimeDelta, Utc};
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use std::{fs, str::FromStr, time::Duration};

// Follow the workspace PostgreSQL convention. Isolate each test's migrations and rows.
async fn with_postgres(test: impl AsyncFnOnce(&PgPool) -> TestResult) -> TestResult {
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        eprintln!("skipped live PostgreSQL assertions: TEST_DATABASE_URL is unset");
        return Ok(());
    };
    let options = PgConnectOptions::from_str(&url)?;
    let admin = PgPoolOptions::new().connect_with(options.clone()).await?;
    let schema = format!("runners_test_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await?;
    let pool = PgPoolOptions::new()
        .connect_with(options.options([("search_path", format!("{schema},public"))]))
        .await?;
    let result = async {
        agenthub_db::MIGRATOR.run(&pool).await?;
        test(&pool).await
    }
    .await;
    pool.close().await;
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&admin)
        .await?;
    result
}

fn owner(h: &Harness) -> ProfileOwner {
    ProfileOwner {
        account_id: h.req.account.account_id,
        node_id: "node".into(),
        owner_instance: "test".into(),
        cgroup_path: None,
        ttl_secs: 30,
    }
}

async fn attach_database(
    h: &Harness,
    base: Arc<ValidationRepairExecutor>,
    pool: &PgPool,
) -> TestResult<Arc<ValidationRepairExecutor>> {
    let base = Arc::into_inner(base).ok_or("executor shared")?;
    jobs::create_job_idempotent(pool, &base.job, "digest", "node", "/manifest", 10).await?;
    let db = JobDatabase::new(
        pool.clone(),
        base.job.clone(),
        "node".into(),
        "test".into(),
        0,
        1,
        h.root.path().into(),
    );
    Ok(Arc::new(base.with_database(Arc::new(db))?))
}

#[tokio::test]
async fn static_http_receipt_uses_evidence_from_the_physical_attempt() -> TestResult {
    with_postgres(async |pool| {
        for (reply, streaming, confirmed) in [
            (Reply::Text("valid"), false, true),
            (Reply::UnpricedModel, false, false),
            (Reply::Text("valid"), true, false),
        ] {
            let h = Harness::new(ProviderKind::Agy, "success")?;
            let exec = attach_database(&h, executor(&h, &["paid", "unknown"], false), pool).await?;
            let transport = Transport::new("paid", [reply]);
            let run = chain(&exec, &[transport.route("paid")])?;
            if streaming {
                let mut stream = run.stream(&request()).await?;
                while stream.next().await.transpose()?.is_some() {}
            } else {
                assert_eq!(run.execute(&request()).await?.content, "valid");
            }
            let receipt = jobs::load_terminal_receipt(pool, exec.job.tenant_id, exec.job.job_id)
                .await?
                .ok_or("missing receipt")?;
            assert_eq!(receipt["status"], "COMPLETED");
            assert_eq!(receipt["cost_confirmed"], confirmed);
            let model = match (streaming, reply) {
                (true, _) => serde_json::Value::Null,
                (_, Reply::UnpricedModel) => serde_json::json!("unknown"),
                _ => serde_json::json!("paid"),
            };
            assert_eq!(receipt["reported_model"], model);
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn agy_probe_persists_most_restrictive_bucket_per_window() -> TestResult {
    with_postgres(async |pool| {
        let h = Harness::new(ProviderKind::Agy, "success")?;
        accounts::create(pool, &h.req.account, "agy").await?;
        fs::write(h.root.path().join("bundle/cli"), r#"
[[ "$*" == "-p /usage --output-format json" ]] || exit 1
echo '{"command":{"data":{"groups":[{"name":"gemini","buckets":[
    {"remaining_fraction":0.75,"reset_time":100},
    {"remaining_fraction":0.25,"reset_time":200},
    {"remaining_fraction":0.5,"reset_time":300},
    {"remaining_fraction":0.5,"window_seconds":604800,"reset_time":400}
]},{"name":"other","buckets":[{"remaining_fraction":1,"reset_time":null}]}]}}}'
"#)?;
        let report = prober::probe(pool, &owner(&h), &h.sandbox, ProbeTrigger::Admin, Duration::from_secs(8))
            .await?.ok_or("probe skipped")?;
        assert_eq!(report.windows.len(), 3);
        let rows: Vec<(String, i32, f64, Option<i64>)> = sqlx::query_as(
            "SELECT model_group, window_seconds, provider_reported_used, EXTRACT(EPOCH FROM resets_at)::bigint
             FROM account_quota_windows WHERE account_id=$1 AND last_probed_at IS NOT NULL ORDER BY model_group,window_seconds"
        ).bind(h.req.account.account_id.0).fetch_all(pool).await?;
        assert_eq!(rows, [
            ("gemini".into(), 18000, 0.75, Some(200)),
            ("gemini".into(), 604800, 0.5, Some(400)),
            ("other".into(), 18000, 0.0, None),
        ]);
        Ok(())
    }).await
}

#[tokio::test]
async fn stream_open_timeout_is_persisted() -> TestResult {
    with_postgres(async |pool| {
        let h = Harness::new(ProviderKind::Agy, "success")?;
        let mut base = executor(&h, &["paid"], false);
        Arc::make_mut(&mut Arc::get_mut(&mut base).ok_or("executor shared")?.job).deadline_at =
            Utc::now() + TimeDelta::seconds(2);
        let exec = attach_database(&h, base, pool).await?;
        let first = Transport::new("paid", [Reply::PendingStream]);
        let next = Transport::new("paid", []);
        let run = chain(&exec, &[first.route("first"), next.route("next")])?;
        assert!(matches!(
            run.stream(&request()).await,
            Err(DomainError::Timeout {
                stage: TimeoutStage::JobDeadline
            })
        ));
        let statuses: Vec<String> =
            sqlx::query_scalar("SELECT status FROM execution_attempts WHERE job_id=$1")
                .bind(exec.job.job_id.0)
                .fetch_all(pool)
                .await?;
        assert_eq!(statuses, ["TIMEOUT"]);
        assert!(next.calls().is_empty());
        Ok(())
    })
    .await
}

#[derive(Clone, Copy)]
enum Availability {
    Busy,
    Quota,
    Ineligible,
    Ready,
}

#[tokio::test]
async fn acquire_rejections_try_remaining_cli_before_paid_http() -> TestResult {
    use Availability::*;
    with_postgres(async |pool| {
        for states in [
            &[Busy, Quota, Ineligible, Ready][..],
            &[Busy, Busy],
            &[Quota, Quota],
            &[Ineligible, Ineligible],
            &[Busy, Quota],
        ] {
            let job = Harness::new(ProviderKind::Agy, "success")?;
            let exec = attach_database(&job, executor(&job, &["paid"], false), pool).await?;
            let mut harnesses = Vec::new();
            let mut routes = Vec::new();
            for (index, state) in states.iter().enumerate() {
                let mut h = Harness::new(ProviderKind::Agy, "success")?;
                h.req.account.owner_tenant_id = Some(exec.job.tenant_id);
                let mut route = cli_route(&h);
                Arc::get_mut(&mut route)
                    .ok_or("route shared")?
                    .candidate
                    .last_dispatched_at = Some(Utc::now() - TimeDelta::days(10 - index as i64));
                let mut account = h.req.account.clone();
                match state {
                    Quota => account.cooldown_until = Some(Utc::now() + TimeDelta::hours(1)),
                    Ineligible => account.status = AccountStatus::Disabled,
                    _ => {}
                }
                accounts::create(pool, &account, &account.account_id.to_string()).await?;
                if matches!(state, Busy) {
                    lease::acquire_account_lease(pool, &owner(&h), Maintenance::ManualProbe)
                        .await?;
                }
                harnesses.push(h);
                routes.push(route);
            }
            let cli = PoolTierProvider::new(
                exec.clone(),
                routes,
                Default::default(),
                30,
                CancellationToken::new(),
            )?;
            let paid = Transport::new("paid", [Reply::Text("paid result")]);
            let run = Orchestrator::new(
                exec.clone(),
                Some(cli),
                &[paid.route("paid")],
                Arc::new(HttpFallbackContextBuilder {
                    compiled_system_prompt: "audit".into(),
                    base_contains_task: true,
                }),
            )?;
            let result = run.execute(&request()).await;
            if states.iter().all(|s| matches!(s, Busy)) {
                assert!(matches!(result, Err(DomainError::PoolBusy { .. })));
                assert!(paid.calls().is_empty());
            } else if states.iter().any(|s| matches!(s, Ready)) {
                assert!(result?.content.contains("12000.00"));
                assert!(paid.calls().is_empty());
            } else {
                assert_eq!(result?.content, "paid result");
                assert_eq!(paid.calls().len(), 1);
            }
            for (h, state) in harnesses.iter().zip(states) {
                assert_eq!(h.root.path().join("pids").exists(), matches!(state, Ready));
            }
        }
        Ok(())
    })
    .await
}
