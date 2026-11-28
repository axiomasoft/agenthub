use std::fmt::Write as _;

use axum::{
    extract::State,
    http::header,
    response::{IntoResponse, Response},
};
use rust_decimal::Decimal;

use crate::{
    App,
    error::{ApiError, Result},
};

pub async fn get(State(app): State<App>) -> Result<Response> {
    let node = &app.cfg.server.node_id;
    let (jobs, leases, webhooks, reclaimed): (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT
        (SELECT count(*) FROM execution_jobs WHERE node_id=$1 AND status='QUEUED'),
        (SELECT count(*) FROM account_leases WHERE node_id=$1 AND state IN ('ACTIVE','RECLAIMING')),
        (SELECT count(*) FROM webhook_outbox WHERE status IN ('PENDING','DELIVERING')),
        COALESCE((SELECT total FROM execution_node_events WHERE node_id=$1 AND event='lease_reclaimed'),0)",
    )
    .bind(node)
    .fetch_one(&app.db)
    .await?;
    let running = app.active.len();
    let mut body = format!(
        "# TYPE agenthub_jobs_queued gauge\nagenthub_jobs_queued {jobs}\n\
         # TYPE agenthub_job_workers gauge\nagenthub_job_workers {running}\n\
         # TYPE agenthub_leases_active gauge\nagenthub_leases_active {leases}\n\
         # TYPE agenthub_webhooks_pending gauge\nagenthub_webhooks_pending {webhooks}\n\
         # TYPE agenthub_leases_reclaimed_total counter\nagenthub_leases_reclaimed_total {reclaimed}\n",
    );
    if app
        .cgroups
        .as_ref()
        .is_some_and(|manager| manager.mode() == agenthub_core::config::CgroupMode::StrictV2)
    {
        let memory_events =
            tokio::fs::read_to_string(app.cfg.sandbox.cgroup_root.join("memory.events")).await?;
        let oom = oom_kills(&memory_events).ok_or_else(ApiError::internal)?;
        writeln!(
            body,
            "# TYPE agenthub_cgroup_oom_kills_total counter\nagenthub_cgroup_oom_kills_total {oom}"
        )
        .map_err(|_| ApiError::internal())?;
    }
    append_job_metrics(&app, &mut body).await?;
    append_attempt_metrics(&app, &mut body).await?;
    Ok((
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
        .into_response())
}

fn oom_kills(events: &str) -> Option<u64> {
    events
        .lines()
        .find_map(|line| line.strip_prefix("oom_kill "))?
        .trim()
        .parse()
        .ok()
}

async fn append_job_metrics(app: &App, body: &mut String) -> Result<()> {
    let node = &app.cfg.server.node_id;
    let (count, average, p95): (i64, f64, f64) = sqlx::query_as(
        "SELECT count(*),COALESCE(avg(wait),0),COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY wait),0)
        FROM (SELECT GREATEST(EXTRACT(EPOCH FROM ingest_started_at-created_at)::double precision,0) AS wait
        FROM execution_jobs WHERE node_id=$1 AND ingest_started_at IS NOT NULL) queued",
    )
    .bind(node).fetch_one(&app.db).await?;
    writeln!(
        body,
        "# TYPE agenthub_queue_wait_samples gauge\nagenthub_queue_wait_samples {count}\n\
         # TYPE agenthub_queue_wait_seconds gauge\nagenthub_queue_wait_seconds{{statistic=\"mean\"}} {average}\n\
         agenthub_queue_wait_seconds{{statistic=\"p95\"}} {p95}",
    ).map_err(|_| ApiError::internal())?;

    let configured: Vec<&str> = app
        .cfg
        .http_fallbacks
        .iter()
        .map(|route| route.route_name.as_str())
        .chain(["agy", "codex", "claude", "gemini"])
        .collect();
    let routes: Vec<(String, i64)> = sqlx::query_as(
        "SELECT CASE WHEN resolved_route=ANY($2) THEN resolved_route ELSE 'other' END AS route,count(*)
        FROM execution_jobs WHERE node_id=$1 AND resolved_route IS NOT NULL GROUP BY 1 ORDER BY 1",
    ).bind(node).bind(configured).fetch_all(&app.db).await?;
    body.push_str("# TYPE agenthub_jobs_by_route gauge\n");
    for (route, count) in routes {
        let route = prometheus_label(&route);
        writeln!(body, "agenthub_jobs_by_route{{route=\"{route}\"}} {count}")
            .map_err(|_| ApiError::internal())?;
    }
    Ok(())
}

async fn append_attempt_metrics(app: &App, body: &mut String) -> Result<()> {
    let attempts: Vec<(String, String, bool, i64, Decimal)> = sqlx::query_as(
        "SELECT a.route_tier,a.status,a.is_repair,count(*),SUM(a.cost_usd) FROM execution_attempts a
        JOIN execution_jobs j ON j.id=a.job_id WHERE j.node_id=$1 AND a.dispatched_at IS NOT NULL
        GROUP BY a.route_tier,a.status,a.is_repair ORDER BY 1,2,3",
    ).bind(&app.cfg.server.node_id).fetch_all(&app.db).await?;
    body.push_str("# TYPE agenthub_physical_attempts gauge\n");
    let mut cost = Decimal::ZERO;
    for (tier, status, repair, count, attempt_cost) in &attempts {
        writeln!(body, "agenthub_physical_attempts{{tier=\"{tier}\",status=\"{status}\",repair=\"{repair}\"}} {count}")
            .map_err(|_| ApiError::internal())?;
        if tier == "http_fallback" {
            cost += attempt_cost;
        }
    }
    body.push_str("# TYPE agenthub_repair_outcomes gauge\n");
    for (tier, status, _, count, _) in attempts.into_iter().filter(|(_, _, repair, _, _)| *repair) {
        writeln!(
            body,
            "agenthub_repair_outcomes{{tier=\"{tier}\",status=\"{status}\"}} {count}"
        )
        .map_err(|_| ApiError::internal())?;
    }
    writeln!(
        body,
        "# TYPE agenthub_fallback_cost_usd gauge\nagenthub_fallback_cost_usd {cost}"
    )
    .map_err(|_| ApiError::internal())?;
    Ok(())
}

fn prometheus_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_kernel_oom_kills_and_escapes_configured_route_labels() {
        assert_eq!(oom_kills("oom 6\noom_kill 4\noom_group_kill 2\n"), Some(4));
        assert_eq!(oom_kills("oom 4\n"), None);
        assert_eq!(prometheus_label("a\\b\"\nc"), r#"a\\b\"\nc"#);
    }
}
