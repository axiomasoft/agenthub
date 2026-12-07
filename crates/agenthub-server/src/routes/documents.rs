use std::{collections::BTreeMap, convert::Infallible, sync::Arc, time::Duration};

use agenthub_core::{
    JobId, TenantId,
    models::{ExecutionMode, ProviderKind, RoutingPolicy},
    preset_compiler::PerRequestOverrides,
};
use axum::{
    Extension, Json,
    extract::{Multipart, State, multipart::MultipartRejection},
    http::{HeaderMap, StatusCode, header},
    response::{
        IntoResponse, Response, Sse,
        sse::{Event, KeepAlive},
    },
};
use futures::stream;
use serde_json::{Value, json};

use super::jobs;
use crate::{
    App,
    auth_mw::{TenantPrincipal, header_str},
    error::{ApiError, Result},
    execution::{self, RequestManifest},
    storage,
};

pub struct Task {
    pub target: Option<Value>,
    pub attachments: Vec<Value>,
    pub preset: Option<String>,
    pub instructions: String,
    pub schema: Option<Value>,
    pub overrides: Value,
    pub mode: ExecutionMode,
    pub files: Vec<storage::InputFile>,
    pub allow_paid_fallback: bool,
    pub model: Option<String>,
}

impl Default for Task {
    fn default() -> Self {
        Self {
            target: None,
            attachments: Vec::new(),
            preset: None,
            instructions: String::new(),
            schema: None,
            overrides: json!({}),
            mode: ExecutionMode::Sync,
            files: Vec::new(),
            // The legacy automatic routing contract includes configured HTTP routes.
            allow_paid_fallback: true,
            model: None,
        }
    }
}

pub fn parse_overrides(value: &Value) -> Result<PerRequestOverrides> {
    let fields = value
        .as_object()
        .ok_or_else(|| ApiError::invalid("Overrides must be an object"))?;
    if fields
        .keys()
        .any(|name| !matches!(name.as_str(), "reasoning_effort" | "routing_hint"))
    {
        return Err(ApiError::denied("Override is outside the allowlist"));
    }
    Ok(PerRequestOverrides::try_from(value)?)
}

pub fn idempotency(headers: &HeaderMap) -> Result<Option<String>> {
    if !headers.contains_key("idempotency-key") {
        return Ok(None);
    }
    let key = header_str(headers, "idempotency-key")
        .filter(|key| !key.is_empty() && key.len() <= 256 && !key.chars().any(char::is_control))
        .ok_or_else(|| ApiError::invalid("Invalid Idempotency-Key"))?;
    Ok(Some(key.into()))
}

pub async fn manifest(
    app: &App,
    client: &TenantPrincipal,
    id: JobId,
    task: Task,
) -> Result<RequestManifest> {
    let parsed = parse_overrides(&task.overrides)?;
    if task.instructions.chars().count() > 1_048_576 {
        return Err(storage::too_large());
    }
    let preset = if let Some(slug) = &task.preset {
        if slug.is_empty() || slug.len() > 128 {
            return Err(ApiError::invalid("Invalid preset slug"));
        }
        Some(
            agenthub_db::presets::get(&app.db, slug, None)
                .await?
                .ok_or_else(ApiError::missing)?,
        )
    } else {
        None
    };
    let max_effort = preset
        .as_ref()
        .map_or(agenthub_core::models::ReasoningEffort::Max, |p| {
            p.max_reasoning_effort
        });
    if parsed
        .reasoning_effort
        .is_some_and(|effort| effort > max_effort)
    {
        return Err(ApiError::denied(
            "Requested reasoning effort exceeds the preset limit",
        ));
    }
    let allow_external_egress = client.0.allow_external_egress;
    let allow_paid_fallback = task.allow_paid_fallback;
    let max_cost_usd = client.0.max_cost_usd_per_job;
    let model = task.model.filter(|model| model != "pool/auto");
    let allowed_providers = match parsed.routing_hint {
        Some(ProviderKind::OpenAiCompatible) => vec![ProviderKind::OpenAiCompatible],
        Some(provider) => vec![provider],
        None => Vec::new(),
    };
    let routing = RoutingPolicy {
        requested_account_id: None,
        requested_effort: None,
        require_native_schema: false,
        failover_policy: agenthub_core::models::FailoverPolicy::PoolThenHttp,
        allowed_providers,
        explicit_model: model,
        requires_local_tools: preset.as_ref().is_some_and(|p| {
            matches!(
                p.sandbox_policy,
                agenthub_core::models::SandboxPolicy::WorkspaceCompute
            )
        }),
        requires_raw_pdf_vision: false,
        allow_external_egress,
        allow_paid_fallback,
        max_cost_usd,
    };
    Ok(RequestManifest {
        schema_version: "1.0".into(),
        job_id: id,
        tenant_id: client.0.tenant_id.into(),
        caller_project: if client.0.label.is_empty() {
            "api".into()
        } else {
            client.0.label.chars().take(128).collect()
        },
        execution_mode: task.mode,
        preset_slug: task.preset,
        preset_version: preset.map(|p| p.version),
        instructions: task.instructions,
        allowed_overrides: task.overrides,
        custom_json_schema: task.schema,
        effective_routing_policy: routing,
        effective_max_cost_usd: max_cost_usd,
        allow_external_egress,
        allow_paid_fallback,
        allow_retry_on_unknown_outcome: false,
        deadline_at: execution::deadline(app.cfg.timeouts.job_deadline_secs)?,
        dialogue: None,
        uploaded_files: task.files,
    })
}

fn canonical(value: Value) -> Value {
    match value {
        Value::Object(fields) => {
            let fields: BTreeMap<_, _> = fields
                .into_iter()
                .map(|(key, value)| (key, canonical(value)))
                .collect();
            Value::Object(fields.into_iter().collect())
        }
        Value::Array(values) => Value::Array(values.into_iter().map(canonical).collect()),
        value => value,
    }
}

pub fn hash(value: Value) -> String {
    storage::digest(canonical(value).to_string().as_bytes())
}

fn task_hash(task: &Task) -> String {
    let mut files: Vec<_> = task
        .files
        .iter()
        .map(|file| (&file.sha256, &file.original_filename, file.size_bytes))
        .collect();
    files.sort_unstable();
    let files: Vec<_> = files
        .into_iter()
        .map(|(sha, name, size)| (name, size, sha))
        .collect();
    hash(
        json!({"preset_slug":task.preset,"instructions":task.instructions,"json_schema":task.schema,
        "overrides":task.overrides,"execution_mode":task.mode,"files":files}),
    )
}

pub async fn analyze(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
    headers: HeaderMap,
    multipart: std::result::Result<Multipart, MultipartRejection>,
) -> Result<Response> {
    client.require(&["documents:analyze"])?;
    let key = idempotency(&headers)?;
    let multipart = multipart
        .map_err(|e| ApiError::new(e.status(), "invalid_multipart", "Invalid multipart request"))?;
    let permit = upload_permit(&app, &client)?;
    let id = JobId::new_v4();
    let dir = app.cfg.storage.uploads_dir.join(id.to_string());
    storage::private_dir(&dir).await?;
    let task = match tokio::time::timeout(
        Duration::from_secs(app.cfg.timeouts.upload_timeout_secs),
        read_multipart(multipart, &app, &dir),
    )
    .await
    {
        Ok(Ok(task)) => task,
        Ok(Err(error)) => {
            storage::remove_dir(&dir).await?;
            return Err(error);
        }
        Err(_) => {
            storage::remove_dir(&dir).await?;
            return Err(ApiError::new(
                StatusCode::REQUEST_TIMEOUT,
                "upload_timeout",
                "Upload timed out",
            ));
        }
    };
    if let Some(target) = task.target.as_ref() {
        let mut raw = json!({"target":target,"messages":[{"role":"user","content":if task.instructions.is_empty() {"Analyze the attached documents."} else {&task.instructions}}],
            "execution_mode":task.mode,"preset":task.preset,"attachments":task.attachments,"allow_paid_fallback":false});
        if let Some(schema) = task.schema {
            raw["response_format"] =
                json!({"type":"json_schema","json_schema":{"name":"document","schema":schema}});
        }
        let result = async {
            let overrides = parse_overrides(&task.overrides)?;
            if overrides.routing_hint.is_some() {
                return Err(ApiError::invalid("routing_hint conflicts with target"));
            }
            if let Some(effort) = overrides.reasoning_effort {
                if !raw["target"].is_object()
                    || (!raw["target"]["reasoning_effort"].is_null()
                        && raw["target"]["reasoning_effort"] != json!(effort))
                {
                    return Err(ApiError::invalid("Conflicting target effort"));
                }
                raw["target"]["reasoning_effort"] = json!(effort);
            }
            drop(permit);
            jobs::enqueue_dialogue_inputs(
                &app,
                &client,
                &headers,
                raw,
                None,
                Some((&dir, &task.files)),
            )
            .await
        }
        .await;
        storage::remove_dir(&dir).await?;
        let (submitted, mode) = result?;
        return jobs::dialogue_response(app, client.0.tenant_id.into(), submitted.id, mode).await;
    }
    let digest = task_hash(&task);
    let mode = task.mode;
    let existing = execution::replay(&app, client.0.tenant_id, key.as_deref(), &digest).await;
    let submitted = match existing {
        Ok(None) => {
            let manifest = match manifest(&app, &client, id, task).await {
                Ok(manifest) => manifest,
                Err(error) => {
                    storage::remove_dir(&dir).await?;
                    return Err(error);
                }
            };
            execution::submit_with_trace(
                &app,
                &manifest,
                &digest,
                key,
                client.0.max_concurrent_jobs,
                None,
                execution::extract_traceparent(&headers).as_ref(),
            )
            .await?
        }
        replay => {
            storage::remove_dir(&dir).await?;
            replay?.ok_or_else(ApiError::internal)?
        }
    };
    drop(permit);
    let id = submitted.id;
    let tenant = client.0.tenant_id.into();
    match mode {
        ExecutionMode::Async => {
            let job = jobs::find(&app, tenant, id).await?;
            Ok((
                StatusCode::ACCEPTED,
                [(header::LOCATION, format!("/v1/jobs/{id}"))],
                Json(json!({"job_id":id,"status":job.status})),
            )
                .into_response())
        }
        ExecutionMode::Sync => {
            let job = jobs::wait(&app, tenant, id).await?;
            if job.status != "COMPLETED" {
                return Err(job.failed());
            }
            Ok(Json(jobs::output(&app, &job).await?).into_response())
        }
        ExecutionMode::Sse => Ok(document_events(app, tenant, id)),
    }
}

pub fn upload_permit(
    app: &App,
    client: &TenantPrincipal,
) -> Result<tokio::sync::OwnedSemaphorePermit> {
    let limit = usize::try_from(app.cfg.ingest_limits.max_concurrent_uploads_per_tenant)
        .map_err(|_| ApiError::internal())?;
    let sem = app
        .upload_slots
        .entry(client.0.tenant_id)
        .or_insert_with(|| {
            Arc::new(tokio::sync::Semaphore::new(
                limit.min(tokio::sync::Semaphore::MAX_PERMITS),
            ))
        })
        .clone();
    sem.try_acquire_owned().map_err(|_| {
        agenthub_core::errors::DomainError::PoolBusy {
            retry_after_secs: 1,
        }
        .into()
    })
}

async fn read_multipart(mut form: Multipart, app: &App, dir: &std::path::Path) -> Result<Task> {
    let limits = &app.cfg.ingest_limits;
    let mut task = Task::default();
    let mut total = 0u64;
    let mut parts = 0;
    let mut seen = std::collections::HashSet::new();
    while let Some(mut field) = form.next_field().await? {
        parts += 1;
        if parts > limits.max_parts {
            return Err(storage::too_large());
        }
        let name = field.name().unwrap_or_default().to_owned();
        if name == "files[]" {
            if task.files.len() as u64 >= limits.max_files {
                return Err(storage::too_large());
            }
            let limit = limits
                .max_part_bytes
                .min(limits.max_total_upload_bytes.saturating_sub(total));
            let file = storage::receive(&mut field, dir, limit).await?;
            total += file.size_bytes;
            task.files.push(file);
            continue;
        }
        if !seen.insert(name.clone()) {
            return Err(ApiError::invalid("Duplicate multipart part"));
        }
        let bound = match name.as_str() {
            "preset" | "execution_mode" => 128,
            "instructions" => 1_048_576,
            "json_schema" => limits.max_schema_bytes,
            "overrides" | "attachments" | "target" => 16_384,
            _ => return Err(ApiError::unsupported(&name)),
        };
        let value = storage::text(&mut field, bound).await?;
        match name.as_str() {
            "target" => {
                task.target = Some(
                    serde_json::from_str(&value)
                        .map_err(|_| ApiError::invalid("Invalid target"))?,
                )
            }
            "attachments" => {
                task.attachments = serde_json::from_str(&value)
                    .map_err(|_| ApiError::invalid("Invalid attachments"))?
            }
            "preset" => task.preset = Some(value),
            "instructions" => task.instructions = value,
            "json_schema" => {
                task.schema = Some(
                    agenthub_ingest::limits::parse_json_schema(value.as_bytes(), limits)
                        .map_err(|_| ApiError::invalid("Invalid JSON Schema"))?,
                )
            }
            "overrides" => {
                task.overrides = serde_json::from_str(&value)
                    .map_err(|_| ApiError::invalid("Invalid overrides JSON"))?
            }
            "execution_mode" => {
                task.mode = serde_json::from_value(Value::String(value))
                    .map_err(|_| ApiError::invalid("Invalid execution mode"))?
            }
            _ => return Err(ApiError::unsupported(&name)),
        }
    }
    if !task.attachments.is_empty() && task.target.is_none() {
        return Err(ApiError::invalid("Attachment references require a target"));
    }
    if task.files.is_empty() && task.attachments.is_empty() {
        return Err(ApiError::invalid("At least one files[] part is required"));
    }
    Ok(task)
}

pub(super) fn document_events(app: App, tenant: TenantId, id: JobId) -> Response {
    let events = stream::unfold(
        (app, None::<(String, i32)>, false),
        move |(app, previous, done)| async move {
            if done {
                return None;
            }
            if previous.is_none() {
                return Some((
                    Ok::<_, Infallible>(event(
                        "progress",
                        json!({"job_id":id,"stage":"ingesting"}),
                    )),
                    (app, Some(("INGESTING".into(), -1)), false),
                ));
            }
            loop {
                let result = jobs::find(&app, tenant, id).await;
                let (message, next, done) = match result {
                    Ok(job)
                        if job.repair_turn >= 0
                            && previous.as_ref().is_some_and(|state| state.1 < 0) =>
                    {
                        (
                            event("progress", json!({"job_id":id,"stage":"running"})),
                            Some(("RUNNING".into(), 0)),
                            false,
                        )
                    }
                    Ok(job) if job.repair_turn > previous.as_ref().map_or(0, |state| state.1) => {
                        let value =
                            json!({"job_id":id,"stage":"repairing","repair_turn":job.repair_turn});
                        (
                            event("progress", value),
                            Some((job.status, job.repair_turn)),
                            false,
                        )
                    }
                    Ok(job) if job.status == "COMPLETED" => match jobs::output(&app, &job).await {
                        Ok(value) => (event("result", value), previous, true),
                        Err(error) => (
                            event("error", json!({"job_id":id,"code":error.code})),
                            previous,
                            true,
                        ),
                    },
                    Ok(job) if job.finished_at.is_some() => (
                        event(
                            "error",
                            json!({"job_id":id,"status":job.status,"code":job.failed().code}),
                        ),
                        previous,
                        true,
                    ),
                    Ok(job)
                        if job.status != "QUEUED"
                            && previous.as_ref()
                                != Some(&(job.status.clone(), job.repair_turn)) =>
                    {
                        let stage = if job.repair_turn > 0 {
                            "repairing".into()
                        } else {
                            job.status.to_ascii_lowercase()
                        };
                        let mut value = json!({"job_id":id,"stage":stage});
                        if job.repair_turn > 0 {
                            value["repair_turn"] = json!(job.repair_turn);
                        }
                        (
                            event("progress", value),
                            Some((job.status, job.repair_turn)),
                            false,
                        )
                    }
                    Err(error) => (
                        event("error", json!({"job_id":id,"code":error.code})),
                        previous,
                        true,
                    ),
                    _ => {
                        tokio::select! {
                            () = app.stop.cancelled() => return None,
                            _ = tokio::time::sleep(Duration::from_millis(75)) => {},
                        }
                        continue;
                    }
                };
                return Some((Ok(message), (app, next, done)));
            }
        },
    );
    sse(events)
}

pub fn event(name: &str, data: Value) -> Event {
    Event::default().event(name).data(data.to_string())
}

pub fn sse(
    events: impl futures::Stream<Item = std::result::Result<Event, Infallible>> + Send + 'static,
) -> Response {
    let mut response = Sse::new(events)
        .keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("ping"),
        )
        .into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-cache, no-transform"),
    );
    response.headers_mut().insert(
        "x-accel-buffering",
        axum::http::HeaderValue::from_static("no"),
    );
    response
}
