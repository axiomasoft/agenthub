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
    pub request_sha256: String,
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
    pub retry_after_at: Option<DateTime<Utc>>,
    pub repair_turn: i32,
}

impl Job {
    fn remaining_retry_after_secs(&self) -> u64 {
        let Some(retry_at) = self.retry_after_at else {
            return 1;
        };
        let remaining_ms = retry_at
            .signed_duration_since(Utc::now())
            .num_milliseconds();
        if remaining_ms <= 0 {
            1
        } else {
            u64::try_from(remaining_ms)
                .unwrap_or(u64::MAX)
                .div_ceil(1000)
                .max(1)
        }
    }
    pub fn usage(&self) -> Value {
        json!({"input_tokens":self.total_input_tokens,"cached_read_tokens":self.total_cached_tokens,"output_tokens":self.total_output_tokens})
    }
    pub fn metadata(&self) -> Value {
        json!({"job_id":self.id,"request_sha256":self.request_sha256,"status":self.status,"resolved_route":self.resolved_route,"resolved_model":self.resolved_model,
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
            Some("ingest_limit_exceeded") => (
                StatusCode::BAD_REQUEST,
                "ingest_limit_exceeded",
                "Input exceeded ingest limits",
                None,
            ),
            Some("ingest_profile_unavailable") => (
                StatusCode::BAD_REQUEST,
                "ingest_profile_unavailable",
                "Ingest container profile unavailable",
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
                Some(self.remaining_retry_after_secs()),
            ),
            Some("pool_busy") => (
                StatusCode::SERVICE_UNAVAILABLE,
                "pool_busy",
                "Pool busy",
                Some(self.remaining_retry_after_secs()),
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
            Some("validator_unavailable") => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "validator_unavailable",
                "Validator unavailable",
                None,
            ),
            Some("validator_execution_failed") => (
                StatusCode::BAD_GATEWAY,
                "validator_execution_failed",
                "Validator execution failed",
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

const WAIT_FALLBACK_POLL_INTERVAL: Duration = Duration::from_secs(5);
const FINAL_WAIT_CHECK_TIMEOUT: Duration = Duration::from_secs(1);

#[allow(clippy::too_many_arguments)]
pub(crate) async fn wait_for_job_finish<T, E, F, Fut>(
    job_id: Uuid,
    stop: &tokio_util::sync::CancellationToken,
    mut events: tokio::sync::broadcast::Receiver<crate::execution::JobEvent>,
    fallback_interval: Duration,
    mut fetch: F,
    is_finished: impl Fn(&T) -> bool,
    deadline_at: impl Fn(&T) -> DateTime<Utc>,
    on_shutdown: impl Fn() -> E,
    on_timeout: impl Fn() -> E,
) -> std::result::Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = std::result::Result<T, E>>,
{
    let first = fetch().await?;
    if is_finished(&first) {
        return Ok(first);
    }
    let remaining = (deadline_at(&first) - Utc::now())
        .to_std()
        .unwrap_or_default();
    let timed_out = {
        let poll = async {
            let mut fallback = tokio::time::interval(fallback_interval);
            fallback.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            fallback.tick().await;
            let mut channel_open = true;
            loop {
                let should_check = if channel_open {
                    tokio::select! {
                        biased;
                        event = events.recv() => match event {
                            Ok(ev) => matches!(
                                ev,
                                crate::execution::JobEvent::Finished(id) if id == job_id
                            ) || matches!(ev, crate::execution::JobEvent::Resync),
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => true,
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                                channel_open = false;
                                false
                            }
                        },
                        _ = fallback.tick() => true,
                    }
                } else {
                    fallback.tick().await;
                    true
                };
                if !should_check {
                    continue;
                }
                let job = fetch().await?;
                if is_finished(&job) {
                    return Ok(job);
                }
            }
        };
        tokio::select! {
            biased;
            () = stop.cancelled() => return Err(on_shutdown()),
            result = tokio::time::timeout(remaining, poll) => match result {
                Ok(job) => return job,
                Err(_) => true,
            },
        }
    };
    if timed_out {
        tokio::select! {
            biased;
            () = stop.cancelled() => return Err(on_shutdown()),
            final_check = tokio::time::timeout(FINAL_WAIT_CHECK_TIMEOUT, fetch()) => {
                if let Ok(job_result) = final_check {
                    let job = job_result?;
                    if is_finished(&job) {
                        return Ok(job);
                    }
                }
            }
        }
    }
    Err(on_timeout())
}

pub async fn wait(app: &App, tenant: TenantId, id: JobId) -> Result<Job> {
    // Subscribe before the first DB query so a terminal transition cannot slip between them.
    let events = app.job_events.subscribe();
    wait_for_job_finish(
        id.0,
        &app.stop,
        events,
        WAIT_FALLBACK_POLL_INTERVAL,
        || find(app, tenant, id),
        |job| job.finished_at.is_some(),
        |job| job.deadline_at,
        || {
            ApiError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "shutting_down",
                "Server is shutting down",
            )
        },
        || {
            ApiError::new(
                StatusCode::GATEWAY_TIMEOUT,
                "timeout",
                "Job deadline exceeded",
            )
        },
    )
    .await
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
    Ok(output_body(job, content(app, job).await?, false))
}

fn output_body(job: &Job, raw: String, include_raw: bool) -> Value {
    let output = serde_json::from_str::<Value>(&raw).unwrap_or_else(|_| Value::String(raw.clone()));
    let mut body = json!({"job_id":job.id,"status":job.status,"output":output,"usage":job.usage(),"route":job.resolved_route});
    if include_raw {
        body["raw_output"] = Value::String(raw);
    }
    body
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
    Ok(Json(output_body(&job, content(&app, &job).await?, true)))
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
    match result {
        CancelOutcome::Requested => {
            if let Some(token) = app.active.get(&id) {
                token.cancel();
            }
            app.notify_job_event(crate::execution::JobEvent::CancelRequested(id));
        }
        CancelOutcome::Cancelled => {
            app.notify_job_event(crate::execution::JobEvent::Finished(id));
        }
        CancelOutcome::AlreadyTerminal => {}
    }
    let job = find(&app, tenant, id.into()).await?;
    if result == CancelOutcome::AlreadyTerminal && job.status != "CANCELLED" {
        return Err(ApiError::conflict(format!("Job status is {}", job.status)));
    }
    Ok(Json(job.metadata()))
}

async fn terminal(app: &App, tenant: TenantId, id: JobId) -> Result<Value> {
    if let Some(mut receipt) = agenthub_db::jobs::load_terminal_receipt(&app.db, tenant, id).await?
    {
        let dir = app.cfg.storage.uploads_dir.join(id.to_string());
        if let Ok(bytes) = agenthub_sandbox::workspace::read_artifact(
            &dir,
            Path::new(execution::MANIFEST),
            app.cfg.server.max_request_body_bytes.saturating_mul(4),
        ) && let Ok(manifest) = serde_json::from_slice::<RequestManifest>(&bytes)
            && !manifest.warnings.is_empty()
            && let Some(obj) = receipt.as_object_mut()
        {
            let warnings = obj
                .entry("warnings")
                .or_insert_with(|| Value::Array(Vec::new()));
            if let Some(arr) = warnings.as_array_mut() {
                for w in manifest.warnings {
                    let val = Value::String(w);
                    if !arr.contains(&val) {
                        arr.push(val);
                    }
                }
            }
        }
        return Ok(receipt);
    }
    find(app, tenant, id).await?;
    Err(ApiError::conflict("Job is still running"))
}

pub async fn receipt(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
    AxumPath(id): AxumPath<Uuid>,
) -> Result<Json<Value>> {
    client.require(&["jobs:read"])?;
    Ok(Json(
        terminal(&app, client.0.tenant_id.into(), id.into()).await?,
    ))
}

use super::{documents, openai};
use crate::{
    execution::{self, DialogueManifest, RequestManifest},
    storage,
};
use agenthub_core::models::{ExecutionMode, FailoverPolicy, RequestedTarget, TargetSelector};
use axum::{
    http::{HeaderMap, header},
    response::{IntoResponse, Response},
};
use embacle::types::ChatRequest;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Attachment {
    role: Option<String>,
    file_id: Uuid,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DialogueRequest {
    messages: Vec<Value>,
    #[serde(default)]
    attachments: Vec<Attachment>,
    response_format: Option<Value>,
    target: RequestedTarget,
    execution_mode: Option<ExecutionMode>,
    #[serde(default)]
    priority: Option<i16>,
    preset: Option<String>,
    max_repair_turns: Option<u8>,
    #[serde(default)]
    allow_paid_fallback: bool,
    #[serde(default)]
    pass_through: bool,
    max_cost_usd: Option<String>,
    previous_job_id: Option<JobId>,
    session_id: Option<String>,
    #[serde(default)]
    capability_packs: Option<Vec<String>>,
    #[serde(default)]
    extra_skills: Option<Vec<agenthub_core::models::ExtraSkill>>,
    #[serde(default)]
    validator_config: Option<Value>,
    #[serde(default)]
    repair_prompt_template: Option<String>,
    /// LEGACY v1, ignored; remove in v1.2
    #[serde(default)]
    methodology_config: Option<Value>,
}

fn request_schema() -> Result<&'static jsonschema::Validator> {
    static SCHEMA: std::sync::OnceLock<Option<jsonschema::Validator>> = std::sync::OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            let schema = serde_json::from_str(include_str!(
                "../../../../config/schemas/agenthub_job_request.v1.schema.json"
            ))
            .ok()?;
            jsonschema::options()
                .should_validate_formats(true)
                .build(&schema)
                .ok()
        })
        .as_ref()
        .ok_or_else(ApiError::internal)
}

pub async fn submit(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
    headers: HeaderMap,
    Json(raw): Json<Value>,
) -> Result<Response> {
    client.require(&["chat:write"])?;
    let deprecated_preset = raw
        .get("preset")
        .and_then(Value::as_str)
        .and_then(|s| documents::resolve_preset_alias(s).1);
    let (submission, mode) = enqueue_dialogue(&app, &client, &headers, raw, None).await?;
    let mut response =
        dialogue_response(app, client.0.tenant_id.into(), submission.id, mode).await?;
    if let Some(old_preset) = deprecated_preset
        && let Ok(val) = old_preset.parse()
    {
        response
            .headers_mut()
            .insert("X-AgentHub-Deprecated-Preset", val);
    }
    Ok(response)
}

pub(super) async fn dialogue_response(
    app: App,
    tenant: TenantId,
    id: JobId,
    mode: ExecutionMode,
) -> Result<Response> {
    match mode {
        ExecutionMode::Async => Ok((
            StatusCode::ACCEPTED,
            [(header::LOCATION, format!("/v1/jobs/{id}"))],
            Json(find(&app, tenant, id).await?.metadata()),
        )
            .into_response()),
        ExecutionMode::Sse => Ok(documents::document_events(app, tenant, id)),
        ExecutionMode::Sync => {
            let job = wait(&app, tenant, id).await?;
            if job.status != "COMPLETED" {
                return Err(job.failed());
            }
            let mut result = output(&app, &job).await?;
            result["receipt"] = terminal(&app, tenant, id).await?;
            Ok(Json(result).into_response())
        }
    }
}

pub(super) async fn enqueue_dialogue(
    app: &App,
    client: &TenantPrincipal,
    headers: &HeaderMap,
    raw: Value,
    token_cap: Option<u32>,
) -> Result<(execution::Submission, ExecutionMode)> {
    enqueue_dialogue_inputs(app, client, headers, raw, token_cap, None).await
}

struct UploadDirGuard {
    path: std::path::PathBuf,
    armed: bool,
}

impl UploadDirGuard {
    fn new(path: std::path::PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for UploadDirGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}

pub(super) async fn enqueue_dialogue_inputs(
    app: &App,
    client: &TenantPrincipal,
    headers: &HeaderMap,
    raw: Value,
    token_cap: Option<u32>,
    inline: Option<(&Path, &[storage::InputFile])>,
) -> Result<(execution::Submission, ExecutionMode)> {
    if !request_schema()?.is_valid(&raw) {
        return Err(ApiError::invalid("Invalid dialogue request"));
    }
    let req: DialogueRequest = serde_json::from_value(raw.clone())
        .map_err(|_| ApiError::invalid("Invalid target selector"))?;
    if req.methodology_config.is_some() {
        tracing::warn!(
            tenant_id = %client.0.tenant_id,
            "deprecated v1 field methodology_config ignored; remove in v1.2"
        );
    }
    if !req.attachments.is_empty() {
        client.require(&["files:read", "documents:analyze"])?;
    }
    let mode = req.execution_mode.unwrap_or(ExecutionMode::Async);
    let tenant = client.0.tenant_id.into();
    let key = documents::idempotency(headers)?;
    let inline_files = inline.map(|(_, files)| storage::file_digests(files));
    let fingerprint = execution::dialogue_body_hash(&raw, token_cap, &inline_files);
    if let Some(key) = &key {
        let existing: Option<(Uuid, Option<String>)> = sqlx::query_as(
            "SELECT id,request_body_sha256 FROM execution_jobs WHERE tenant_id=$1 AND idempotency_key=$2",
        )
            .bind(client.0.tenant_id).bind(key).fetch_optional(&app.db).await?;
        if let Some((id, digest)) = existing {
            if digest.as_ref() != Some(&fingerprint) {
                return Err(agenthub_db::DbError::IdempotencyConflict.into());
            }
            return Ok((
                execution::Submission {
                    id: id.into(),
                    updates: None,
                },
                mode,
            ));
        }
    }
    let id = JobId::new_v4();
    let mut task = documents::Task {
        mode,
        preset: req.preset.clone(),
        allow_paid_fallback: req.allow_paid_fallback,
        pass_through: req.pass_through,
        capability_packs: req.capability_packs.clone(),
        extra_skills: req.extra_skills.clone().unwrap_or_default(),
        validator_config: req.validator_config.clone(),
        repair_prompt_template: req.repair_prompt_template.clone(),
        ..Default::default()
    };
    let mut messages = Vec::new();
    let mut sources = Vec::new();
    let mut history = None;
    if let Some(previous) = req.previous_job_id {
        let prior = find(app, tenant, previous).await?;
        let answer = content(app, &prior).await?;
        let dir = app.cfg.storage.uploads_dir.join(previous.to_string());
        let bytes = agenthub_sandbox::workspace::read_artifact(
            &dir,
            Path::new(execution::MANIFEST),
            app.cfg.server.max_request_body_bytes.saturating_mul(4),
        )
        .map_err(|err| {
            if err.kind() == std::io::ErrorKind::NotFound {
                ApiError::gone()
            } else {
                ApiError::internal()
            }
        })?;
        let manifest: RequestManifest =
            serde_json::from_slice(&bytes).map_err(|_| ApiError::internal())?;
        if manifest.tenant_id != tenant || manifest.job_id != previous {
            return Err(ApiError::missing());
        }
        messages = match agenthub_sandbox::workspace::read_artifact(
            &dir,
            Path::new(execution::CHAT),
            app.cfg.server.max_request_body_bytes.saturating_mul(4),
        ) {
            Ok(chat_bytes) => {
                let prev_chat: ChatRequest =
                    serde_json::from_slice(&chat_bytes).map_err(|_| ApiError::internal())?;
                prev_chat
                    .messages
                    .into_iter()
                    .map(|m| json!({"role": m.role, "content": m.content}))
                    .collect()
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                serde_json::from_str::<Vec<Value>>(&manifest.instructions).unwrap_or_else(|_| {
                    vec![json!({"role":"user","content":manifest.instructions})]
                })
            }
            Err(_) => return Err(ApiError::internal()),
        };
        messages.push(json!({"role":"assistant","content":answer}));
        history = Some(json!({"previous_job_id":previous,"messages":messages}));
        if manifest.effective_routing_policy.requires_raw_pdf_vision {
            task.requires_raw_pdf_vision = true;
        }
        if !manifest.uploaded_files.is_empty() {
            client.require(&["files:read", "documents:analyze"])?;
        }
        for file in manifest.uploaded_files {
            sources.push(dir.join(format!("{}.bin", file.file_id)));
            task.files.push(file);
        }
        if req.capability_packs.is_none() {
            task.capability_packs = manifest.capability_packs;
        }
        if req.extra_skills.is_none() {
            task.extra_skills = manifest.extra_skills;
        }
        if req.validator_config.is_none() {
            task.validator_config = manifest.validator_config;
        }
        if req.repair_prompt_template.is_none() {
            task.repair_prompt_template = manifest.repair_prompt_template;
        }
    }
    if let Some((dir, files)) = inline {
        for file in files {
            sources.push(dir.join(&file.server_rel_path));
            task.files.push(file.clone());
        }
    }
    messages.extend(req.messages);
    task.instructions = execution::messages_to_markdown(&messages);
    let mut chat = ChatRequest::new(
        messages
            .into_iter()
            .map(openai::message)
            .collect::<Result<_>>()?,
    );
    chat.response_format = req
        .response_format
        .as_ref()
        .map(|v| openai::format_type(v, true))
        .transpose()?;
    chat.max_tokens = token_cap;
    task.schema = execution::schema_format(&chat);
    if let Some(schema) = &task.schema {
        agenthub_ingest::limits::parse_json_schema(
            schema.to_string().as_bytes(),
            &app.cfg.ingest_limits,
        )
        .map_err(|_| ApiError::invalid("Invalid JSON Schema"))?;
    }
    let explicit_pdf_vision = task.requires_raw_pdf_vision;
    for attachment in req.attachments {
        let file = agenthub_db::uploaded_files::get(&app.db, tenant, attachment.file_id)
            .await?
            .filter(|f| f.node_id == app.cfg.server.node_id)
            .ok_or_else(ApiError::missing)?;
        if file.detected_format == "pdf" {
            task.requires_raw_pdf_vision = true;
        }
        if let Some(input) = task.files.iter_mut().find(|f| f.file_id == file.id) {
            input.role = attachment.role;
            continue;
        }
        let name = format!("{}.bin", file.id);
        sources.push(app.cfg.storage.files_dir.join(&name));
        task.files.push(storage::InputFile {
            role: attachment.role,
            file_id: file.id,
            original_filename: file.original_filename,
            server_rel_path: name,
            size_bytes: u64::try_from(file.size_bytes).map_err(|_| ApiError::internal())?,
            sha256: file.sha256,
            container_profile_id: file.container_profile_id,
        });
    }
    let total = task
        .files
        .iter()
        .try_fold(0u64, |n, f| n.checked_add(f.size_bytes))
        .ok_or_else(storage::too_large)?;
    if task.files.len() as u64 > app.cfg.ingest_limits.max_files.min(32)
        || total > app.cfg.ingest_limits.max_total_upload_bytes
    {
        return Err(storage::too_large());
    }
    if !task.requires_raw_pdf_vision {
        for source in &sources {
            if storage::is_pdf_file(source).await {
                task.requires_raw_pdf_vision = true;
                break;
            }
        }
    }
    if !explicit_pdf_vision
        && task
            .files
            .iter()
            .any(|f| f.role.as_deref() == Some("reference"))
    {
        task.requires_raw_pdf_vision = false;
    }
    let has_files = !task.files.is_empty();
    let requested = &req.target;
    let (model, effort) = requested.selector.model_effort();
    task.model = Some(model.to_owned());
    if let Some(effort) = effort {
        task.overrides["reasoning_effort"] = json!(effort);
    }
    let mut manifest = documents::manifest(app, client, id, task).await?;
    if let Some(max) = req.max_cost_usd {
        let max = max
            .parse::<rust_decimal::Decimal>()
            .map_err(|_| ApiError::invalid("Invalid cost limit"))?;
        if max.is_sign_negative() || max > manifest.effective_max_cost_usd {
            return Err(ApiError::denied("Cost exceeds client limit"));
        }
        manifest.effective_max_cost_usd = max;
        manifest.effective_routing_policy.max_cost_usd = max;
    }
    let native = req
        .response_format
        .as_ref()
        .and_then(|f| f.pointer("/json_schema/require_native_schema"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let policy = &mut manifest.effective_routing_policy;
    policy.require_native_schema = native;
    policy.failover_policy = requested.failover_policy;
    let candidates =
        agenthub_db::catalog::list_tenant_catalog(&app.db, tenant, &app.cfg.server.node_id)
            .await?
            .1;
    let matching = candidates.iter().filter(|t| {
        requested.selector.matches(
            t.account_id,
            crate::lifecycle::provider_name(t.provider),
            &t.model_id,
        )
    });
    if let TargetSelector::Account { account_id, .. } = &requested.selector {
        if requested.failover_policy != FailoverPolicy::None {
            return Err(ApiError::invalid(
                "Account pin requires failover_policy none",
            ));
        }
        policy.requested_account_id = Some(*account_id);
    }
    let bytes = manifest
        .custom_json_schema
        .as_ref()
        .map_or(0, |s| s.to_string().len());
    let mut usable = Vec::new();
    for t in matching {
        if t.kind == "api"
            && !api_target_allowed(
                t,
                policy,
                req.allow_paid_fallback,
                requested.failover_policy,
                has_files,
            )
        {
            continue;
        }
        if agenthub_core::eligibility::check_model_effort(t, model, effort).is_err()
            || (has_files && !t.capabilities.supports_attachments)
            || (policy.requires_raw_pdf_vision
                && !(t.provider.supports_raw_pdf_vision() && t.capabilities.raw_pdf_vision))
        {
            continue;
        }
        if native
            && (t.capabilities.schema_mode == agenthub_core::models::SchemaMode::PostValidate
                || t.capabilities
                    .max_native_schema_bytes
                    .is_some_and(|max| bytes > max)
                || (t.provider == agenthub_core::models::ProviderKind::Grok && bytes > 32768))
        {
            continue;
        }
        if token_cap.is_some() && !t.capabilities.enforces_output_token_cap {
            continue;
        }
        usable.push(t);
    }
    if usable.is_empty() {
        return Err(ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported_parameter",
            "Target cannot fulfill the requested model, effort or capabilities",
        ));
    }
    agenthub_db::catalog::resolve_model_for_account(&app.db, usable[0].account_id, model, effort)
        .await?;
    policy.requested_effort = effort;
    for t in usable {
        if !policy.allowed_providers.contains(&t.provider) {
            policy.allowed_providers.push(t.provider);
        }
    }
    if req.allow_paid_fallback && requested.failover_policy == FailoverPolicy::PoolThenHttp {
        append_pool_then_http_providers(&mut policy.allowed_providers);
    }
    let dialogue = DialogueManifest {
        requested_target: req.target,
        request: raw,
        body_sha256: fingerprint,
        inline_files,
        previous_job_id: req.previous_job_id,
        session_id: req.session_id,
        max_repair_turns: req.max_repair_turns,
        history,
    };
    let digest = dialogue.request_digest(&manifest.uploaded_files);
    manifest.dialogue = Some(dialogue);
    let _permit = documents::upload_permit(app, client)?;
    let dir = app.cfg.storage.uploads_dir.join(id.to_string());
    let mut upload_guard = UploadDirGuard::new(dir.clone());
    storage::private_dir(&dir).await?;
    for (source, file) in sources.iter().zip(&manifest.uploaded_files) {
        let dest = dir.join(format!("{}.bin", file.file_id));
        if let Err(err) = storage::snapshot_file(source, &dest).await {
            storage::remove_dir(&dir).await?;
            upload_guard.disarm();
            return Err(if err.kind() == std::io::ErrorKind::NotFound {
                ApiError::missing()
            } else {
                err.into()
            });
        }
    }
    // Transfer ownership of the upload directory to `submit_with_trace`, which
    // cleans up deterministic failures and preserves the directory after
    // ambiguous SQL commit errors for startup reconciliation.
    upload_guard.disarm();
    let submitted = execution::submit_with_trace_with_priority(
        app,
        &manifest,
        &digest,
        key,
        client.0.max_concurrent_jobs,
        Some(&chat),
        execution::extract_traceparent(headers).as_ref(),
        req.priority.unwrap_or(0),
    )
    .await?;
    Ok((submitted, mode))
}

fn api_target_allowed(
    target: &agenthub_core::models::CatalogTarget,
    policy: &agenthub_core::models::RoutingPolicy,
    allow_paid_fallback: bool,
    failover_policy: FailoverPolicy,
    has_files: bool,
) -> bool {
    let paid = policy.requested_account_id.is_some()
        || (allow_paid_fallback && failover_policy == FailoverPolicy::PoolThenHttp);
    paid && policy.allow_external_egress
        && !policy.requires_local_tools
        && (!policy.requires_raw_pdf_vision
            || (target.provider.supports_raw_pdf_vision() && target.capabilities.raw_pdf_vision))
        && policy.max_cost_usd > rust_decimal::Decimal::ZERO
        && (!has_files || target.capabilities.normalized_files)
}

fn append_pool_then_http_providers(
    allowed_providers: &mut Vec<agenthub_core::models::ProviderKind>,
) {
    for provider in [
        agenthub_core::models::ProviderKind::OpenAi,
        agenthub_core::models::ProviderKind::Gemini,
        agenthub_core::models::ProviderKind::OpenAiCompatible,
    ] {
        if !allowed_providers.contains(&provider) {
            allowed_providers.push(provider);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::JobEvent;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio_util::sync::CancellationToken;

    type TestResult<T = ()> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

    struct FakeJob {
        finished: bool,
        deadline_at: DateTime<Utc>,
    }

    #[tokio::test]
    async fn wait_for_job_finish_wakes_immediately_on_broadcast_without_5s_poll() -> TestResult {
        let (tx, rx) = tokio::sync::broadcast::channel(16);
        let stop = CancellationToken::new();
        let target_id = Uuid::new_v4();
        let other_id = Uuid::new_v4();
        let finished = Arc::new(AtomicBool::new(false));
        let fetches = Arc::new(AtomicUsize::new(0));
        let deadline = Utc::now() + chrono::TimeDelta::seconds(30);

        let waiter = tokio::spawn({
            let stop = stop.clone();
            let finished = finished.clone();
            let fetches = fetches.clone();
            async move {
                wait_for_job_finish(
                    target_id,
                    &stop,
                    rx,
                    Duration::from_secs(5),
                    || {
                        let finished = finished.clone();
                        let fetches = fetches.clone();
                        async move {
                            fetches.fetch_add(1, Ordering::SeqCst);
                            Ok::<_, &'static str>(FakeJob {
                                finished: finished.load(Ordering::SeqCst),
                                deadline_at: deadline,
                            })
                        }
                    },
                    |job| job.finished,
                    |job| job.deadline_at,
                    || "shutdown",
                    || "timeout",
                )
                .await
            }
        });

        tokio::time::sleep(Duration::from_millis(20)).await;
        let _ = tx.send(JobEvent::Finished(other_id));
        let _ = tx.send(JobEvent::Updated(target_id));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(fetches.load(Ordering::SeqCst), 1);

        let started = tokio::time::Instant::now();
        finished.store(true, Ordering::SeqCst);
        let _ = tx.send(JobEvent::Finished(target_id));

        let result = tokio::time::timeout(Duration::from_millis(500), waiter).await??;
        assert!(result.is_ok_and(|job| job.finished));
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(fetches.load(Ordering::SeqCst), 2);
        Ok(())
    }

    #[tokio::test]
    async fn wait_for_job_finish_preserves_event_sent_before_initial_fetch() -> TestResult {
        let (tx, rx) = tokio::sync::broadcast::channel(16);
        let stop = CancellationToken::new();
        let target_id = Uuid::new_v4();
        let fetches = Arc::new(AtomicUsize::new(0));
        let deadline = Utc::now() + chrono::TimeDelta::seconds(30);

        // Event arrives after subscribe() but before first fetch observes finished_at.
        let _ = tx.send(JobEvent::Finished(target_id));

        let started = tokio::time::Instant::now();
        let result = tokio::time::timeout(
            Duration::from_millis(500),
            wait_for_job_finish(
                target_id,
                &stop,
                rx,
                Duration::from_secs(5),
                || {
                    let fetches = fetches.clone();
                    async move {
                        let n = fetches.fetch_add(1, Ordering::SeqCst);
                        Ok::<_, &'static str>(FakeJob {
                            finished: n >= 1,
                            deadline_at: deadline,
                        })
                    }
                },
                |job| job.finished,
                |job| job.deadline_at,
                || "shutdown",
                || "timeout",
            ),
        )
        .await?;

        assert!(result.is_ok_and(|job| job.finished));
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(fetches.load(Ordering::SeqCst), 2);
        Ok(())
    }

    #[tokio::test]
    async fn wait_for_job_finish_checks_db_once_on_deadline_when_no_notification_arrived()
    -> TestResult {
        let (_tx, rx) = tokio::sync::broadcast::channel(16);
        let stop = CancellationToken::new();
        let target_id = Uuid::new_v4();
        let finished = Arc::new(AtomicBool::new(false));
        let fetches = Arc::new(AtomicUsize::new(0));
        // Deadline is well under the 5s fallback poll interval.
        let deadline = Utc::now() + chrono::TimeDelta::milliseconds(100);

        let flipper = tokio::spawn({
            let finished = finished.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(30)).await;
                finished.store(true, Ordering::SeqCst);
            }
        });

        let result = wait_for_job_finish(
            target_id,
            &stop,
            rx,
            Duration::from_secs(5),
            || {
                let finished = finished.clone();
                let fetches = fetches.clone();
                async move {
                    fetches.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, &'static str>(FakeJob {
                        finished: finished.load(Ordering::SeqCst),
                        deadline_at: deadline,
                    })
                }
            },
            |job| job.finished,
            |job| job.deadline_at,
            || "shutdown",
            || "timeout",
        )
        .await;

        flipper.await?;
        assert!(result.is_ok_and(|job| job.finished));
        assert_eq!(fetches.load(Ordering::SeqCst), 2);
        Ok(())
    }

    #[tokio::test]
    async fn wait_for_job_finish_returns_timeout_when_final_check_still_unfinished() -> TestResult {
        let (_tx, rx) = tokio::sync::broadcast::channel(16);
        let stop = CancellationToken::new();
        let target_id = Uuid::new_v4();
        let fetches = Arc::new(AtomicUsize::new(0));
        let deadline = Utc::now() + chrono::TimeDelta::milliseconds(40);

        let result = wait_for_job_finish(
            target_id,
            &stop,
            rx,
            Duration::from_secs(5),
            || {
                let fetches = fetches.clone();
                async move {
                    fetches.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, &'static str>(FakeJob {
                        finished: false,
                        deadline_at: deadline,
                    })
                }
            },
            |job| job.finished,
            |job| job.deadline_at,
            || "shutdown",
            || "timeout",
        )
        .await;

        assert!(matches!(result, Err("timeout")));
        assert_eq!(fetches.load(Ordering::SeqCst), 2);
        Ok(())
    }

    #[tokio::test]
    async fn wait_for_job_finish_wakes_immediately_on_resync_event() -> TestResult {
        let (tx, rx) = tokio::sync::broadcast::channel(16);
        let stop = CancellationToken::new();
        let target_id = Uuid::new_v4();
        let finished = Arc::new(AtomicBool::new(false));
        let deadline = Utc::now() + chrono::TimeDelta::seconds(30);

        let waiter = tokio::spawn({
            let stop = stop.clone();
            let finished = finished.clone();
            async move {
                wait_for_job_finish(
                    target_id,
                    &stop,
                    rx,
                    Duration::from_secs(5),
                    || {
                        let finished = finished.clone();
                        async move {
                            Ok::<_, &'static str>(FakeJob {
                                finished: finished.load(Ordering::SeqCst),
                                deadline_at: deadline,
                            })
                        }
                    },
                    |job| job.finished,
                    |job| job.deadline_at,
                    || "shutdown",
                    || "timeout",
                )
                .await
            }
        });

        tokio::time::sleep(Duration::from_millis(20)).await;
        finished.store(true, Ordering::SeqCst);
        let started = tokio::time::Instant::now();
        let _ = tx.send(JobEvent::Resync);
        let result = tokio::time::timeout(Duration::from_millis(500), waiter).await??;
        assert!(result.is_ok_and(|job| job.finished));
        assert!(started.elapsed() < Duration::from_secs(1));
        Ok(())
    }

    #[test]
    fn pool_then_http_includes_openai_gemini_and_openai_compatible_without_duplicates() {
        use agenthub_core::models::ProviderKind;

        let mut allowed = vec![ProviderKind::Agy, ProviderKind::Gemini];
        append_pool_then_http_providers(&mut allowed);
        assert_eq!(
            allowed,
            vec![
                ProviderKind::Agy,
                ProviderKind::Gemini,
                ProviderKind::OpenAi,
                ProviderKind::OpenAiCompatible,
            ]
        );
    }

    #[test]
    fn api_target_allowed_respects_raw_pdf_vision_capability() {
        use agenthub_core::models::{
            AccountId, CatalogTarget, ModelCapabilities, ProviderKind, RoutingPolicy, SchemaMode,
        };
        use rust_decimal::Decimal;

        let make_target = |raw_pdf_vision: bool| CatalogTarget {
            account_id: AccountId::new_v4(),
            kind: "api".into(),
            provider: ProviderKind::Gemini,
            label: "paid-gemini".into(),
            model_id: "gemini-4-hydrogen".into(),
            display_name: "Gemini 4".into(),
            allowed_efforts: vec![],
            default_effort: None,
            capabilities: ModelCapabilities {
                schema_mode: SchemaMode::NativeInline,
                max_native_schema_bytes: None,
                fallback_schema_mode: None,
                normalized_files: true,
                supports_attachments: true,
                raw_pdf_vision,
                enforces_output_token_cap: true,
                context_window_tokens: Some(1_048_576),
                max_output_tokens: Some(65_536),
            },
            pricing: None,
            quota_group: "gemini".into(),
            billing_mode: "metered_api".into(),
            billing_tier: None,
            availability: "ready".into(),
            cooldown_until: None,
            quota_summary: None,
        };

        let policy = RoutingPolicy {
            requested_account_id: None,
            requested_effort: None,
            failover_policy: FailoverPolicy::PoolThenHttp,
            require_native_schema: false,
            allowed_providers: vec![ProviderKind::Gemini],
            explicit_model: None,
            requires_local_tools: false,
            requires_raw_pdf_vision: true,
            allow_external_egress: true,
            allow_paid_fallback: true,
            max_cost_usd: Decimal::ONE,
        };

        assert!(api_target_allowed(
            &make_target(true),
            &policy,
            true,
            FailoverPolicy::PoolThenHttp,
            true
        ));
        assert!(!api_target_allowed(
            &make_target(false),
            &policy,
            true,
            FailoverPolicy::PoolThenHttp,
            true
        ));

        let mut compat_target = make_target(true);
        compat_target.provider = ProviderKind::OpenAiCompatible;
        let mut compat_policy = policy;
        compat_policy.allowed_providers = vec![ProviderKind::OpenAiCompatible];
        assert!(!api_target_allowed(
            &compat_target,
            &compat_policy,
            true,
            FailoverPolicy::PoolThenHttp,
            true
        ));
    }

    #[test]
    fn job_failed_propagates_retry_after_header_and_clamps_to_at_least_one() -> TestResult {
        let make_job = |error_code: &str, retry_after_at: Option<DateTime<Utc>>| Job {
            id: Uuid::new_v4(),
            request_sha256: "abc".into(),
            status: "FAILED".into(),
            node_id: "node".into(),
            resolved_route: None,
            resolved_model: None,
            total_input_tokens: 0,
            total_cached_tokens: 0,
            total_output_tokens: 0,
            total_cost_usd: rust_decimal::Decimal::ZERO,
            error_code: Some(error_code.into()),
            created_at: Utc::now(),
            deadline_at: Utc::now() + chrono::TimeDelta::minutes(5),
            finished_at: Some(Utc::now()),
            artifact_purged_at: None,
            result_artifact_path: None,
            retry_after_at,
            repair_turn: 0,
        };

        let resp_60 = make_job(
            "quota_exhausted",
            Some(Utc::now() + chrono::TimeDelta::seconds(60)),
        )
        .failed()
        .into_response();
        assert_eq!(resp_60.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            resp_60
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("60")
        );

        let resp_past = make_job(
            "quota_exhausted",
            Some(Utc::now() - chrono::TimeDelta::seconds(10)),
        )
        .failed()
        .into_response();
        assert_eq!(
            resp_past
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("1")
        );

        let resp_none = make_job("quota_exhausted", None).failed().into_response();
        assert_eq!(
            resp_none
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("1")
        );
        Ok(())
    }

    #[test]
    fn reasoning_effort_none_is_accepted_by_schemas_and_distinguished_from_omitted() -> TestResult {
        use agenthub_core::models::ReasoningEffort;
        let validator = request_schema().map_err(|e| e.message)?;

        let with_none = json!({
            "messages": [{"role": "user", "content": "hi"}],
            "target": {
                "route_id": "openai",
                "model": "gpt-5.4",
                "reasoning_effort": "none"
            }
        });
        assert!(validator.is_valid(&with_none));
        let parsed_none: DialogueRequest = serde_json::from_value(with_none)?;
        assert_eq!(
            parsed_none.target.selector.model_effort().1,
            Some(ReasoningEffort::None)
        );

        let omitted = json!({
            "messages": [{"role": "user", "content": "hi"}],
            "target": {
                "route_id": "openai",
                "model": "gpt-5.4"
            }
        });
        assert!(validator.is_valid(&omitted));
        let parsed_omitted: DialogueRequest = serde_json::from_value(omitted)?;
        assert_eq!(parsed_omitted.target.selector.model_effort().1, None);

        let manifest_schema: Value = serde_json::from_str(include_str!(
            "../../../../config/schemas/request_manifest.v1.schema.json"
        ))?;
        let manifest_validator = jsonschema::options()
            .should_validate_formats(true)
            .build(&manifest_schema)?;
        let manifest = json!({
            "schema_version": "1.0",
            "job_id": Uuid::new_v4(),
            "tenant_id": Uuid::new_v4(),
            "caller_project": "test",
            "execution_mode": "sync",
            "instructions": "hi",
            "allowed_overrides": { "reasoning_effort": "none" },
            "effective_routing_policy": {},
            "effective_max_cost_usd": "1.00",
            "allow_external_egress": true,
            "allow_paid_fallback": false,
            "allow_retry_on_unknown_outcome": false,
            "deadline_at": Utc::now(),
            "uploaded_files": []
        });
        assert!(manifest_validator.is_valid(&manifest));

        let catalog_schema: Value = serde_json::from_str(include_str!(
            "../../../../config/schemas/agenthub_catalog.v1.schema.json"
        ))?;
        let catalog_validator = jsonschema::options()
            .should_validate_formats(true)
            .build(&catalog_schema)?;
        let catalog = json!({
            "revision": 1,
            "observed_at": Utc::now(),
            "targets": [{
                "account_id": Uuid::new_v4(),
                "kind": "api",
                "provider": "openai",
                "label": "oa",
                "model_id": "gpt-5.4",
                "display_name": "GPT-5.4",
                "allowed_efforts": ["none", "low", "medium", "high"],
                "default_effort": "none",
                "capabilities": {
                    "schema_mode": "native_inline",
                    "normalized_files": true,
                    "supports_attachments": true
                },
                "pricing": {
                    "currency": "USD",
                    "input_per_million_usd": "2.00",
                    "cached_input_per_million_usd": "0.20",
                    "output_per_million_usd": "10.00",
                    "cache_write_30m_per_million_usd": "2.50",
                    "cache_write_12h_per_million_usd": "4.00",
                    "long_context_threshold_tokens": 272000,
                    "long_context_input_multiplier": "2.0",
                    "long_context_output_multiplier": "1.5",
                    "max_cost_usd": "5.000000"
                },
                "quota_group": "openai",
                "billing_mode": "metered_api",
                "availability": "ready",
                "cooldown_until": null
            }]
        });
        assert!(catalog_validator.is_valid(&catalog));

        // Verify DialogueRequest + schemas default pass_through=false and accept pass_through=true
        let req_pt = json!({
            "messages": [{"role": "user", "content": "hi"}],
            "target": {"route_id": "openai", "model": "gpt-5.4"},
            "pass_through": true
        });
        assert!(validator.is_valid(&req_pt));
        let parsed_pt: DialogueRequest = serde_json::from_value(req_pt)?;
        assert!(parsed_pt.pass_through);
        let parsed_default: DialogueRequest = serde_json::from_value(json!({
            "messages": [{"role": "user", "content": "hi"}],
            "target": {"route_id": "openai", "model": "gpt-5.4"}
        }))?;
        assert!(!parsed_default.pass_through);
        Ok(())
    }

    #[test]
    fn v11_idempotency_hash_tracks_v11_fields_and_canonicalizes_validator_config() {
        let base = json!({
            "messages": [{"role": "user", "content": "hi"}],
            "target": {"route_id": "openai", "model": "gpt-5.4"},
            "capability_packs": ["document-analysis"],
            "extra_skills": [{"name": "s1", "content_md": "# x", "sha256": "a".repeat(64)}],
            "validator_config": {"b": 2, "a": 1},
            "repair_prompt_template": "Fix {{diagnostics}}"
        });
        let reordered_cfg = json!({
            "messages": [{"role": "user", "content": "hi"}],
            "target": {"route_id": "openai", "model": "gpt-5.4"},
            "capability_packs": ["document-analysis"],
            "extra_skills": [{"name": "s1", "content_md": "# x", "sha256": "a".repeat(64)}],
            "validator_config": {"a": 1, "b": 2},
            "repair_prompt_template": "Fix {{diagnostics}}"
        });
        let diff_skill = json!({
            "messages": [{"role": "user", "content": "hi"}],
            "target": {"route_id": "openai", "model": "gpt-5.4"},
            "capability_packs": ["document-analysis"],
            "extra_skills": [{"name": "s1", "content_md": "# y", "sha256": "b".repeat(64)}],
            "validator_config": {"a": 1, "b": 2},
            "repair_prompt_template": "Fix {{diagnostics}}"
        });
        let h_base = execution::dialogue_body_hash(&base, None, &None);
        let h_reordered = execution::dialogue_body_hash(&reordered_cfg, None, &None);
        let h_diff = execution::dialogue_body_hash(&diff_skill, None, &None);
        assert_eq!(h_base, h_reordered);
        assert_ne!(h_base, h_diff);
    }

    #[test]
    fn v1_backcompat_contract_accepts_legacy_preset_and_fields()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let validator = request_schema().map_err(|e| e.message)?;
        let legacy_req = json!({
            "messages": [{"role": "user", "content": "Extract"}],
            "attachments": [{"file_id": "11111111-1111-4111-8111-111111111111", "role": "reference"}],
            "target": {"route_id": "openai", "model": "gpt-5.4"},
            "preset": "structured-document-auditor",
            "pass_through": true,
            "methodology_config": {"version": "v1"},
            "response_format": {
                "type": "json_schema",
                "json_schema": {
                    "name": "items",
                    "schema": {"type": "object"}
                }
            }
        });
        assert!(validator.is_valid(&legacy_req));
        let parsed: DialogueRequest = serde_json::from_value(legacy_req)?;
        assert!(parsed.methodology_config.is_some());
        assert_eq!(
            documents::resolve_preset_alias("structured-document-auditor"),
            (
                "structured-document-extractor",
                Some("structured-document-auditor")
            )
        );
        Ok(())
    }
}
