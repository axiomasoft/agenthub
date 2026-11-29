use std::{path::Path, sync::Arc, time::Duration};

use agenthub_core::{JobId, TenantId};
use axum::{
    Extension, Json,
    extract::{Path as AxumPath, State},
    http::StatusCode,
};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::FromRow;
use uuid::Uuid;

use crate::{
    App,
    auth_mw::TenantPrincipal,
    error::{ApiError, Result},
};

#[derive(FromRow)]
pub struct Job {
    pub id: Uuid,
    pub status: String,
    pub node_id: String,
    pub resolved_route: Option<String>,
    pub resolved_model: Option<String>,
    pub total_input_tokens: i64,
    pub total_cached_tokens: i64,
    pub total_output_tokens: i64,
    pub total_cost_usd: rust_decimal::Decimal,
    pub error_code: Option<String>,
    pub created_at: DateTime<Utc>,
    pub deadline_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
    pub artifact_purged_at: Option<DateTime<Utc>>,
    pub result_artifact_path: Option<String>,
    pub repair_turn: i32,
}

impl Job {
    pub fn usage(&self) -> Value {
        json!({"input_tokens":self.total_input_tokens,"cached_read_tokens":self.total_cached_tokens,"output_tokens":self.total_output_tokens})
    }
    pub fn metadata(&self) -> Value {
        json!({"job_id":self.id,"status":self.status,"resolved_route":self.resolved_route,"resolved_model":self.resolved_model,
            "usage":self.usage(),"total_cost_usd":self.total_cost_usd.to_string(),"error_code":self.error_code,
            "created_at":self.created_at,"finished_at":self.finished_at})
    }
    pub fn failed(&self) -> ApiError {
        let (status, code, message, retry) = match self.error_code.as_deref() {
            Some("ingest_invalid_input" | "invalid_request") => (
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "Input could not be processed",
                None,
            ),
            Some("policy_denied") => (
                StatusCode::FORBIDDEN,
                "policy_denied",
                "Request denied by policy",
                None,
            ),
            Some("quota_budget_exceeded") => (
                StatusCode::PAYMENT_REQUIRED,
                "quota_budget_exceeded",
                "Cost budget exceeded",
                None,
            ),
            Some("quota_exhausted") => (
                StatusCode::TOO_MANY_REQUESTS,
                "quota_exhausted",
                "Quota exhausted",
                Some(1),
            ),
            Some("pool_busy") => (
                StatusCode::SERVICE_UNAVAILABLE,
                "pool_busy",
                "Pool busy",
                Some(1),
            ),
            Some("no_eligible_route" | "node_unavailable" | "auth_required") => (
                StatusCode::SERVICE_UNAVAILABLE,
                "route_unavailable",
                "Route unavailable",
                None,
            ),
            Some("timeout") => (
                StatusCode::GATEWAY_TIMEOUT,
                "timeout",
                "Job timed out",
                None,
            ),
            _ if self.status == "VALIDATION_FAILED" => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "validation_failed",
                "Output validation failed",
                None,
            ),
            _ if self.status == "CANCELLED" => {
                (StatusCode::CONFLICT, "cancelled", "Job was cancelled", None)
            }
            _ if self.status == "UNKNOWN_OUTCOME" => (
                StatusCode::BAD_GATEWAY,
                "unknown_outcome",
                "Provider outcome is unknown",
                None,
            ),
            _ => return ApiError::internal(),
        };
        ApiError {
            retry,
            ..ApiError::new(status, code, message)
        }
    }
}

pub async fn find(app: &App, tenant: TenantId, id: JobId) -> Result<Job> {
    let row = sqlx::query_as("SELECT j.*,COALESCE((SELECT max(call_index) FROM execution_attempts WHERE job_id=j.id),-1) AS repair_turn
        FROM execution_jobs j WHERE j.id=$1 AND j.tenant_id=$2")
        .bind(id.0).bind(tenant.0).fetch_optional(&app.db).await?;
    row.ok_or_else(ApiError::missing)
}

pub async fn find_by_idempotency(app: &App, tenant: TenantId, key: &str) -> Result<Job> {
    let row = sqlx::query_as("SELECT j.*,COALESCE((SELECT max(call_index) FROM execution_attempts WHERE job_id=j.id),-1) AS repair_turn
        FROM execution_jobs j WHERE j.idempotency_key=$1 AND j.tenant_id=$2")
        .bind(key).bind(tenant.0).fetch_optional(&app.db).await?;
    row.ok_or_else(ApiError::missing)
}

pub async fn wait(app: &App, tenant: TenantId, id: JobId) -> Result<Job> {
    let first = find(app, tenant, id).await?;
    if first.finished_at.is_some() {
        return Ok(first);
    }
    let remaining = (first.deadline_at - Utc::now())
        .to_std()
        .unwrap_or_default();
    let poll = async {
        loop {
            tokio::time::sleep(Duration::from_millis(75)).await;
            let job = find(app, tenant, id).await?;
            if job.finished_at.is_some() {
                return Ok(job);
            }
        }
    };
    tokio::select! {
        () = app.stop.cancelled() => Err(ApiError::new(StatusCode::SERVICE_UNAVAILABLE,"shutting_down","Server is shutting down")),
        result = tokio::time::timeout(remaining, poll) => match result {
            Ok(job) => job,
            Err(_) => Err(ApiError::new(StatusCode::GATEWAY_TIMEOUT, "timeout", "Job deadline exceeded")),
        },
    }
}

pub async fn content(app: &App, job: &Job) -> Result<String> {
    if job.artifact_purged_at.is_some() {
        return Err(ApiError::gone());
    }
    if job.status != "COMPLETED" {
        return Err(ApiError::conflict(format!("Job status is {}", job.status)));
    }
    if job.node_id != app.cfg.server.node_id {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "node_unavailable",
            "Result is stored on another node",
        ));
    }
    let root = app.cfg.storage.results_dir.join(job.id.to_string());
    let path = job
        .result_artifact_path
        .as_deref()
        .and_then(|path| Path::new(path).strip_prefix(&root).ok())
        .ok_or_else(ApiError::internal)?
        .to_owned();
    let max = app.cfg.sandbox.max_result_artifact_bytes;
    let bytes = tokio::task::spawn_blocking(move || {
        agenthub_sandbox::workspace::read_artifact(&root, &path, max)
    })
    .await
    .map_err(|_| ApiError::internal())?;
    let bytes = match bytes {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let due: bool = sqlx::query_scalar("SELECT artifact_purged_at IS NOT NULL OR
                finished_at<=clock_timestamp()-make_interval(hours=>$2) FROM execution_jobs WHERE id=$1")
                .bind(job.id).bind(i32::try_from(app.cfg.retention.results_ttl_hours).map_err(|_|ApiError::internal())?)
                .fetch_one(&app.db).await?;
            if due {
                return Err(ApiError::gone());
            }
            return Err(ApiError::internal());
        }
        bytes => bytes?,
    };
    String::from_utf8(bytes).map_err(|_| ApiError::internal())
}

pub async fn output(app: &App, job: &Job) -> Result<Value> {
    let raw = content(app, job).await?;
    let output = serde_json::from_str::<Value>(&raw).unwrap_or(Value::String(raw));
    Ok(
        json!({"job_id":job.id,"status":job.status,"output":output,"usage":job.usage(),"route":job.resolved_route}),
    )
}

pub async fn get(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
    AxumPath(id): AxumPath<Uuid>,
) -> Result<Json<Value>> {
    client.require(&["jobs:read"])?;
    Ok(Json(
        find(&app, client.0.tenant_id.into(), id.into())
            .await?
            .metadata(),
    ))
}

pub async fn by_idempotency(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
    AxumPath(key): AxumPath<String>,
) -> Result<Json<Value>> {
    client.require(&["jobs:read"])?;
    if key.is_empty() || key.len() > 256 || key.chars().any(char::is_control) {
        return Err(ApiError::invalid("Invalid idempotency key"));
    }
    Ok(Json(
        find_by_idempotency(&app, client.0.tenant_id.into(), &key)
            .await?
            .metadata(),
    ))
}

pub async fn result(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
    AxumPath(id): AxumPath<Uuid>,
) -> Result<Json<Value>> {
    client.require(&["jobs:read"])?;
    let job = find(&app, client.0.tenant_id.into(), id.into()).await?;
    Ok(Json(output(&app, &job).await?))
}

pub async fn cancel(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
    AxumPath(id): AxumPath<Uuid>,
) -> Result<Json<Value>> {
    use agenthub_db::jobs::{CancelOutcome, request_cancel};
    client.require(&["jobs:cancel"])?;
    let tenant = client.0.tenant_id.into();
    let result = request_cancel(&app.db, tenant, id.into()).await?;
    if result == CancelOutcome::Requested
        && let Some(token) = app.active.get(&id)
    {
        token.cancel();
    }
    let job = find(&app, tenant, id.into()).await?;
    if result == CancelOutcome::AlreadyTerminal && job.status != "CANCELLED" {
        return Err(ApiError::conflict(format!("Job status is {}", job.status)));
    }
    Ok(Json(job.metadata()))
}
