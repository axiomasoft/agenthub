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

pub const PRESET_ALIASES: &[(&str, &str)] = &[(
    "structured-document-auditor",
    "structured-document-extractor",
)];

pub fn resolve_preset_alias(slug: &str) -> (&str, Option<&'static str>) {
    for &(old, new) in PRESET_ALIASES {
        if slug == old {
            return (new, Some(old));
        }
    }
    (slug, None)
}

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
    pub pass_through: bool,
    pub model: Option<String>,
    pub requires_raw_pdf_vision: bool,
    pub capability_packs: Option<Vec<String>>,
    pub extra_skills: Vec<agenthub_core::models::ExtraSkill>,
    pub validator_config: Option<Value>,
    pub repair_prompt_template: Option<String>,
    pub warnings: Vec<String>,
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
            pass_through: false,
            model: None,
            requires_raw_pdf_vision: false,
            capability_packs: None,
            extra_skills: Vec::new(),
            validator_config: None,
            repair_prompt_template: None,
            warnings: Vec::new(),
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
    mut task: Task,
) -> Result<RequestManifest> {
    let parsed = parse_overrides(&task.overrides)?;
    if task.instructions.chars().count() > 1_048_576 {
        return Err(storage::too_large());
    }
    let preset = if let Some(slug) = task.preset.clone() {
        if slug.is_empty() || slug.len() > 128 {
            return Err(ApiError::invalid("Invalid preset slug"));
        }
        let (canonical_slug, deprecated) = resolve_preset_alias(&slug);
        if let Some(old) = deprecated {
            let canonical_owned = canonical_slug.to_owned();
            task.warnings
                .push(format!("preset_alias:{old}->{canonical_owned}"));
            task.preset = Some(canonical_owned);
        }
        let effective_slug = task.preset.as_deref().unwrap_or(&slug);
        Some(
            agenthub_db::presets::get(&app.db, effective_slug, None)
                .await?
                .ok_or_else(ApiError::missing)?,
        )
    } else {
        None
    };
    validate_v11_task(app, preset.as_ref(), &task)?;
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
    let mut requires_raw_pdf_vision = task.requires_raw_pdf_vision;
    if !requires_raw_pdf_vision {
        let upload_dir = app.cfg.storage.uploads_dir.join(id.0.to_string());
        for file in &task.files {
            if storage::is_pdf_file(&upload_dir.join(&file.server_rel_path)).await {
                requires_raw_pdf_vision = true;
                break;
            }
        }
    }
    let routing = RoutingPolicy {
        requested_account_id: None,
        requested_effort: parsed.reasoning_effort,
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
        requires_raw_pdf_vision,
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
        pass_through: task.pass_through,
        deadline_at: execution::deadline(app.cfg.timeouts.job_deadline_secs)?,
        dialogue: None,
        uploaded_files: task.files,
        capability_packs: task.capability_packs,
        extra_skills: task.extra_skills,
        validator_config: task.validator_config,
        repair_prompt_template: task.repair_prompt_template,
        warnings: task.warnings,
    })
}

fn validate_v11_task(
    app: &App,
    preset: Option<&agenthub_core::models::AgentPreset>,
    task: &Task,
) -> Result<()> {
    use sha2::{Digest, Sha256};

    let default_preset = execution::default_preset();
    let effective_preset = preset.unwrap_or(&default_preset);
    if let Some(packs) = &task.capability_packs {
        for pack_id in packs {
            if !effective_preset
                .capability_packs
                .iter()
                .any(|p| p == pack_id)
            {
                return Err(ApiError::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "capability_pack_not_allowed",
                    format!("Capability pack '{pack_id}' is not allowed by preset"),
                ));
            }
            if !crate::packs::is_pack_available(&app.cfg, pack_id) {
                return Err(ApiError::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "capability_pack_unavailable",
                    format!("Capability pack '{pack_id}' is unavailable"),
                ));
            }
        }
    } else {
        for pack_id in &effective_preset.capability_packs {
            if !crate::packs::is_pack_available(&app.cfg, pack_id) {
                return Err(ApiError::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "capability_pack_unavailable",
                    format!("Capability pack '{pack_id}' is unavailable"),
                ));
            }
        }
    }

    if !task.extra_skills.is_empty() {
        if !app.cfg.jobs.extra_skills_enabled {
            return Err(ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "extra_skills_disabled",
                "extra_skills are disabled on this server",
            ));
        }
        if task.extra_skills.len() > 4 {
            return Err(ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "extra_skill_invalid",
                "At most 4 extra_skills are allowed per job",
            ));
        }
        let mut total_bytes = 0usize;
        let mut seen = std::collections::BTreeSet::new();
        for skill in &task.extra_skills {
            if !agenthub_core::ids::is_id(&skill.name) {
                return Err(ApiError::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "extra_skill_invalid",
                    format!("Invalid extra_skill name '{}'", skill.name),
                ));
            }
            if !seen.insert(skill.name.as_str())
                || app.skill_resolver.contains(&skill.name)
                || preset.is_some_and(|p| p.skills_enabled.iter().any(|s| s == &skill.name))
            {
                return Err(ApiError::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "extra_skill_name_conflict",
                    format!("Skill name '{}' conflicts with existing skill", skill.name),
                ));
            }
            if skill.content_md.len() > 64 * 1024 || skill.content_md.contains('\0') {
                return Err(ApiError::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "extra_skill_invalid",
                    format!("Invalid extra_skill content for '{}'", skill.name),
                ));
            }
            total_bytes += skill.content_md.len();
            if total_bytes > 256 * 1024 {
                return Err(ApiError::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "extra_skill_invalid",
                    "Total extra_skills content exceeds 256 KiB",
                ));
            }
            let expected_sha = hex::encode(Sha256::digest(skill.content_md.as_bytes()));
            if skill.sha256 != expected_sha {
                return Err(ApiError::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "extra_skill_invalid",
                    format!("sha256 mismatch for extra_skill '{}'", skill.name),
                ));
            }
            validate_extra_skill_frontmatter(&skill.name, &skill.content_md)?;
        }
    }

    if let Some(cfg) = &task.validator_config {
        let len = serde_json::to_vec(cfg)
            .map_err(|_| ApiError::invalid("Invalid validator_config"))?
            .len();
        if len > 32 * 1024 {
            return Err(ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "validator_config_too_large",
                "validator_config exceeds 32 KiB",
            ));
        }
    }

    if let Some(tpl) = &task.repair_prompt_template
        && (tpl.len() > 4 * 1024
            || tpl
                .chars()
                .any(|c| c == '\0' || (c.is_control() && !matches!(c, '\n' | '\t'))))
    {
        return Err(ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "repair_prompt_template_invalid",
            "Invalid repair_prompt_template",
        ));
    }

    Ok(())
}

fn validate_extra_skill_frontmatter(name: &str, content_md: &str) -> Result<()> {
    let trimmed = content_md.trim_start();
    let Some(rest) = trimmed.strip_prefix("---") else {
        return Ok(());
    };
    let rest = rest
        .strip_prefix('\n')
        .or_else(|| rest.strip_prefix("\r\n"));
    let Some(rest) = rest else {
        return Err(ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "extra_skill_invalid",
            "Malformed skill frontmatter",
        ));
    };
    let Some(end) = rest.find("\n---") else {
        return Err(ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "extra_skill_invalid",
            "Unterminated skill frontmatter",
        ));
    };
    let fm = &rest[..end];
    for line in fm.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, val)) = line.split_once(':') else {
            return Err(ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "extra_skill_invalid",
                "Unsupported frontmatter syntax in extra_skill",
            ));
        };
        match key.trim() {
            "name" => {
                let v = val.trim().trim_matches('"').trim_matches('\'');
                if v != name {
                    return Err(ApiError::new(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "extra_skill_invalid",
                        "Frontmatter name does not match extra_skill name",
                    ));
                }
            }
            "description" => {}
            other => {
                return Err(ApiError::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "extra_skill_invalid",
                    format!("Frontmatter key '{other}' is not allowed in extra_skill"),
                ));
            }
        }
    }
    Ok(())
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
    let mut payload = json!({
        "preset_slug": task.preset,
        "instructions": task.instructions,
        "json_schema": task.schema,
        "overrides": task.overrides,
        "execution_mode": task.mode,
        "files": files
    });
    if task.pass_through {
        payload["pass_through"] = json!(true);
    }
    hash(payload)
}

fn targeted_dialogue_request(target: &Value, task: &Task) -> Value {
    let mut raw = json!({
        "target": target,
        "messages": [{
            "role": "user",
            "content": if task.instructions.is_empty() {
                "Analyze the attached documents."
            } else {
                &task.instructions
            }
        }],
        "execution_mode": task.mode,
        "preset": task.preset,
        "attachments": task.attachments,
        "allow_paid_fallback": false
    });
    if task.pass_through {
        raw["pass_through"] = json!(true);
    }
    if let Some(schema) = &task.schema {
        raw["response_format"] = json!({
            "type": "json_schema",
            "json_schema": { "name": "document", "schema": schema }
        });
    }
    raw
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
        let mut raw = targeted_dialogue_request(target, &task);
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

pub(crate) async fn read_multipart(
    mut form: Multipart,
    app: &App,
    dir: &std::path::Path,
) -> Result<Task> {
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
            if storage::is_pdf_file(&dir.join(&file.server_rel_path)).await {
                task.requires_raw_pdf_vision = true;
            }
            total += file.size_bytes;
            task.files.push(file);
            continue;
        }
        if !seen.insert(name.clone()) {
            return Err(ApiError::invalid("Duplicate multipart part"));
        }
        let bound = match name.as_str() {
            "preset" | "execution_mode" => 128,
            "pass_through" => 16,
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
            "pass_through" => {
                task.pass_through = value
                    .trim()
                    .parse::<bool>()
                    .map_err(|_| ApiError::invalid("Invalid pass_through flag"))?;
            }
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

#[cfg(test)]
mod tests {
    use super::*;
    use agenthub_core::config::AgentHubConfig;
    use agenthub_db::clients::Client;
    use agenthub_ingest::{
        NormalizerRegistry,
        worker::{IngestFile, IngestSpec, run_worker},
    };
    use agenthub_runners::{
        encode_native_attachment_payload, http_context::HttpFallbackContextBuilder,
    };
    use agenthub_sandbox::{SnapshotPublisher, UploadRecord, UploadRegistry};
    use axum::extract::FromRequest;
    use embacle::types::ChatRequest;
    use rust_decimal::Decimal;
    use sqlx::types::Json as SqlxJson;
    use uuid::Uuid;

    type TestResult<T = ()> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

    fn minimal_pdf() -> TestResult<Vec<u8>> {
        use std::fmt::Write;
        let objects = [
            "<</Type /Catalog /Pages 2 0 R>>",
            "<</Type /Pages /Count 1 /Kids [3 0 R]>>",
            "<</Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources <<>>>>",
        ];
        let mut pdf = "%PDF-1.4\n".to_owned();
        let mut offsets = String::new();
        for (i, object) in objects.iter().enumerate() {
            writeln!(offsets, "{:010} 00000 n ", pdf.len())?;
            writeln!(pdf, "{} 0 obj\n{object}\nendobj", i + 1)?;
        }
        let start = pdf.len();
        write!(
            pdf,
            "xref\n0 4\n0000000000 65535 f \n{offsets}trailer\n<</Size 4 /Root 1 0 R>>\nstartxref\n{start}\n%%EOF\n"
        )?;
        Ok(pdf.into_bytes())
    }

    async fn multipart_from_file(
        filename: &str,
        content_type: &str,
        bytes: &[u8],
    ) -> TestResult<Multipart> {
        let boundary = "agenthubtestboundary";
        let mut body = Vec::new();
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"files[]\"; filename=\"{filename}\"\r\nContent-Type: {content_type}\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(bytes);
        body.extend_from_slice(
            format!(
                "\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"instructions\"\r\n\r\nInspect attachment\r\n--{boundary}--\r\n"
            )
            .as_bytes(),
        );
        let req = axum::http::Request::builder()
            .method("POST")
            .header(
                header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(axum::body::Body::from(body))?;
        Ok(Multipart::from_request(req, &()).await?)
    }

    #[tokio::test]
    async fn submitted_pdf_sets_requires_raw_pdf_vision_and_reaches_native_attachment_encoder()
    -> TestResult {
        let dir = tempfile::tempdir()?;
        let mut cfg: AgentHubConfig =
            toml::from_str(include_str!("../../../../config/agenthub.example.toml"))?;
        cfg.storage.uploads_dir = dir.path().join("uploads");
        cfg.storage.staging_dir = dir.path().join("staging");
        cfg.storage.snapshots_dir = dir.path().join("snapshots");
        std::fs::create_dir_all(&cfg.storage.uploads_dir)?;
        std::fs::create_dir_all(&cfg.storage.staging_dir)?;
        std::fs::create_dir_all(&cfg.storage.snapshots_dir)?;

        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/nonexistent")?;
        pool.close().await;
        let app = crate::app_for_config(cfg.clone(), pool)?;
        let client = TenantPrincipal(Client {
            tenant_id: Uuid::new_v4(),
            key_id: "k".into(),
            secret_hmac: "h".into(),
            label: "test".into(),
            scopes: SqlxJson(vec!["documents:analyze".into()]),
            max_concurrent_jobs: 4,
            max_cost_usd_per_job: Decimal::ONE,
            allow_external_egress: true,
        });

        // Non-PDF upload leaves requires_raw_pdf_vision false
        let txt_id = JobId::new_v4();
        let txt_upload = cfg.storage.uploads_dir.join(txt_id.to_string());
        storage::private_dir(&txt_upload).await?;
        let txt_form = multipart_from_file("notes.txt", "text/plain", b"plain text").await?;
        let txt_task = read_multipart(txt_form, &app, &txt_upload)
            .await
            .map_err(|e| e.message)?;
        let txt_manifest = manifest(&app, &client, txt_id, txt_task)
            .await
            .map_err(|e| e.message)?;
        assert!(
            !txt_manifest
                .effective_routing_policy
                .requires_raw_pdf_vision
        );

        // Submitted PDF sets requires_raw_pdf_vision: true and reaches the native encoder
        let pdf_bytes = minimal_pdf()?;
        let id = JobId::new_v4();
        let upload = cfg.storage.uploads_dir.join(id.to_string());
        storage::private_dir(&upload).await?;
        let form = multipart_from_file("scan.pdf", "application/pdf", &pdf_bytes).await?;
        let task = read_multipart(form, &app, &upload)
            .await
            .map_err(|e| e.message)?;
        let req_manifest = manifest(&app, &client, id, task)
            .await
            .map_err(|e| e.message)?;
        assert!(
            req_manifest
                .effective_routing_policy
                .requires_raw_pdf_vision
        );
        let mut ctx = req_manifest.context();
        assert!(ctx.routing_policy.requires_raw_pdf_vision);

        let spec = IngestSpec {
            job_id: id.0,
            created_at: chrono::Utc::now(),
            limits: cfg.ingest_limits.clone(),
            pass_through: req_manifest.pass_through,
            zip_profiles: cfg.ingest.zip_profiles.clone(),
            enabled_packs: vec![],
            files: req_manifest
                .uploaded_files
                .iter()
                .map(|file| IngestFile {
                    file_id: file.file_id,
                    original_filename: file.original_filename.clone(),
                    container_profile_id: file.container_profile_id.clone(),
                })
                .collect(),
        };
        let spec_path = upload.join("ingest_spec.json");
        storage::write_durable(&spec_path, &serde_json::to_vec(&spec)?).await?;
        let staging = cfg.storage.staging_dir.join(id.to_string());
        storage::private_dir(&staging).await?;
        run_worker(&spec_path, &staging, &NormalizerRegistry::default()).await?;

        let registry: UploadRegistry = req_manifest
            .uploaded_files
            .iter()
            .map(|f| {
                (
                    f.file_id,
                    UploadRecord {
                        size_bytes: f.size_bytes,
                        sha256: f.sha256.clone(),
                    },
                )
            })
            .collect();
        let presets = BTreeMap::from([(
            std::path::PathBuf::from("task_instructions.md"),
            req_manifest.instructions.clone(),
        )]);
        let snapshot = SnapshotPublisher::publish(
            &staging,
            &cfg.storage.snapshots_dir,
            id.0,
            &registry,
            &presets,
        )?;
        ctx.snapshot_dir = snapshot.dir;
        ctx.snapshot_sha256 = snapshot.snapshot_sha256;

        let builder = HttpFallbackContextBuilder {
            compiled_system_prompt: String::new(),
            base_contains_task: false,
        };
        let (built_req, raw_pdfs) = builder.build_for_api_with_pdfs(
            &ctx,
            &ChatRequest::new(vec![]),
            "gpt-6.2-sol",
            240_000,
        )?;
        assert_eq!(raw_pdfs.len(), 1);
        assert_eq!(raw_pdfs[0].filename, "scan.pdf");
        assert_eq!(raw_pdfs[0].bytes, pdf_bytes);

        let openai_payload = encode_native_attachment_payload(
            ProviderKind::OpenAi,
            "gpt-6.2-sol",
            &built_req,
            None,
            &raw_pdfs,
        )?;
        let openai_user = openai_payload["input"]
            .as_array()
            .and_then(|arr| arr.iter().rfind(|item| item["role"] == "user"))
            .ok_or("missing user input")?;
        let openai_parts = openai_user["content"]
            .as_array()
            .ok_or("missing user content parts")?;
        assert!(openai_parts.iter().any(|part| {
            part["type"] == "input_file"
                && part["filename"] == "scan.pdf"
                && part["file_data"]
                    .as_str()
                    .is_some_and(|url| url.starts_with("data:application/pdf;base64,"))
        }));

        let gemini_payload = encode_native_attachment_payload(
            ProviderKind::Gemini,
            "gemini-4-hydrogen",
            &built_req,
            None,
            &raw_pdfs,
        )?;
        let gemini_parts = gemini_payload["contents"]
            .as_array()
            .and_then(|arr| arr.last())
            .and_then(|content| content["parts"].as_array())
            .ok_or("missing gemini parts")?;
        assert!(gemini_parts.iter().any(|part| {
            part["inlineData"]["mimeType"] == "application/pdf"
                && part["inlineData"]["data"]
                    .as_str()
                    .is_some_and(|d| !d.is_empty())
        }));
        Ok(())
    }

    #[test]
    fn idempotency_fingerprints_preserve_pre_change_hashes_when_pass_through_is_false() -> TestResult
    {
        let file = storage::InputFile {
            role: None,
            file_id: Uuid::new_v4(),
            original_filename: "notes.txt".into(),
            size_bytes: 12,
            sha256: "deadbeef".repeat(8),
            server_rel_path: "f.bin".into(),
            container_profile_id: None,
        };
        let default_task = Task {
            preset: Some("structured-document-auditor".into()),
            instructions: "Audit notes".into(),
            files: vec![file.clone()],
            ..Default::default()
        };
        let explicit_false_task = Task {
            pass_through: false,
            preset: Some("structured-document-auditor".into()),
            instructions: "Audit notes".into(),
            files: vec![file.clone()],
            ..Default::default()
        };
        let pass_through_task = Task {
            pass_through: true,
            preset: Some("structured-document-auditor".into()),
            instructions: "Audit notes".into(),
            files: vec![file.clone()],
            ..Default::default()
        };

        let pre_change_task_hash = hash(json!({
            "preset_slug": default_task.preset,
            "instructions": default_task.instructions,
            "json_schema": default_task.schema,
            "overrides": default_task.overrides,
            "execution_mode": default_task.mode,
            "files": [(&file.original_filename, file.size_bytes, &file.sha256)],
        }));
        assert_eq!(task_hash(&default_task), pre_change_task_hash);
        assert_eq!(task_hash(&explicit_false_task), pre_change_task_hash);
        assert_ne!(task_hash(&pass_through_task), pre_change_task_hash);

        let target = json!({"route_id": "openai", "model": "gpt-5.4"});
        let default_dialogue = targeted_dialogue_request(&target, &default_task);
        let explicit_false_dialogue = targeted_dialogue_request(&target, &explicit_false_task);
        let pass_through_dialogue = targeted_dialogue_request(&target, &pass_through_task);

        assert!(default_dialogue.get("pass_through").is_none());
        assert!(explicit_false_dialogue.get("pass_through").is_none());
        assert_eq!(pass_through_dialogue["pass_through"], json!(true));

        let pre_change_dialogue = json!({
            "target": target,
            "messages": [{"role": "user", "content": "Audit notes"}],
            "execution_mode": ExecutionMode::Sync,
            "preset": "structured-document-auditor",
            "attachments": [],
            "allow_paid_fallback": false,
        });
        let inline = Some(storage::file_digests(&default_task.files));
        let pre_change_dialogue_hash =
            execution::dialogue_body_hash(&pre_change_dialogue, None, &inline);
        assert_eq!(
            execution::dialogue_body_hash(&default_dialogue, None, &inline),
            pre_change_dialogue_hash
        );
        assert_eq!(
            execution::dialogue_body_hash(&explicit_false_dialogue, None, &inline),
            pre_change_dialogue_hash
        );
        assert_ne!(
            execution::dialogue_body_hash(&pass_through_dialogue, None, &inline),
            pre_change_dialogue_hash
        );
        Ok(())
    }

    #[tokio::test]
    async fn validate_v11_task_enforces_preset_capability_packs_and_availability() -> TestResult {
        use agenthub_core::config::{AgentHubConfig, CapabilityPackConfig};

        let mut cfg: AgentHubConfig =
            toml::from_str(include_str!("../../../../config/agenthub.example.toml"))?;
        cfg.capability_packs.insert(
            "ext-validator".into(),
            CapabilityPackConfig {
                enabled: true,
                mount_dir: "/opt/packs/ext-validator".into(),
                skills_dir: None,
                manifest: None,
                requires_binaries: vec![],
                sandbox_policies: vec![],
                required: false,
            },
        );
        cfg.capability_packs.insert(
            "disabled-pack".into(),
            CapabilityPackConfig {
                enabled: false,
                mount_dir: "/opt/packs/disabled-pack".into(),
                skills_dir: None,
                manifest: None,
                requires_binaries: vec![],
                sandbox_policies: vec![],
                required: false,
            },
        );
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/nonexistent")?;
        pool.close().await;
        let app = crate::app_for_config(cfg, pool)?;

        // preset = None uses default_preset() (capability_packs = []), so any requested pack is denied.
        let req_with_pack_no_preset = Task {
            capability_packs: Some(vec!["ext-validator".into()]),
            ..Default::default()
        };
        let err = match validate_v11_task(&app, None, &req_with_pack_no_preset) {
            Err(err) => err,
            Ok(()) => return Err("must reject pack when preset is None".into()),
        };
        assert_eq!(err.status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(err.code, "capability_pack_not_allowed");

        // preset = None with omitted or empty capability_packs is allowed.
        validate_v11_task(&app, None, &Task::default()).map_err(|e| e.message)?;
        let empty_packs_no_preset = Task {
            capability_packs: Some(vec![]),
            ..Default::default()
        };
        validate_v11_task(&app, None, &empty_packs_no_preset).map_err(|e| e.message)?;

        // External pack without skills_dir is allowed and available when listed in preset.
        let mut preset = execution::default_preset();
        preset.capability_packs = vec!["ext-validator".into(), "disabled-pack".into()];
        let allowed_ext = Task {
            capability_packs: Some(vec!["ext-validator".into()]),
            ..Default::default()
        };
        validate_v11_task(&app, Some(&preset), &allowed_ext).map_err(|e| e.message)?;

        // Pack not in preset is rejected with capability_pack_not_allowed even if enabled in config.
        let mut narrow_preset = execution::default_preset();
        narrow_preset.capability_packs = vec!["disabled-pack".into()];
        let err = match validate_v11_task(&app, Some(&narrow_preset), &allowed_ext) {
            Err(err) => err,
            Ok(()) => return Err("must reject pack outside preset".into()),
        };
        assert_eq!(err.status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(err.code, "capability_pack_not_allowed");

        // Disabled pack in preset fails with capability_pack_unavailable (both explicit and omitted).
        let req_disabled = Task {
            capability_packs: Some(vec!["disabled-pack".into()]),
            ..Default::default()
        };
        let err = match validate_v11_task(&app, Some(&preset), &req_disabled) {
            Err(err) => err,
            Ok(()) => return Err("must reject disabled pack".into()),
        };
        assert_eq!(err.status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(err.code, "capability_pack_unavailable");

        let err = match validate_v11_task(&app, Some(&preset), &Task::default()) {
            Err(err) => err,
            Ok(()) => {
                return Err(
                    "must reject preset with disabled pack when capability_packs omitted".into(),
                );
            }
        };
        assert_eq!(err.status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(err.code, "capability_pack_unavailable");

        // Narrowing to [] succeeds even when preset includes a disabled pack.
        validate_v11_task(&app, Some(&preset), &empty_packs_no_preset).map_err(|e| e.message)?;
        Ok(())
    }
}
