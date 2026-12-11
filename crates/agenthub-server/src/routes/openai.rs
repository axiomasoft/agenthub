use std::{convert::Infallible, sync::Arc, time::Duration};

use agenthub_core::{JobId, TenantId, models::ExecutionMode};
use axum::{
    Extension, Json,
    extract::{State, rejection::JsonRejection},
    http::HeaderMap,
    response::{IntoResponse, Response, sse::Event},
};
use embacle::types::{ChatMessage, ChatRequest, ResponseFormat};
use futures::stream;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tokio::sync::broadcast;

use super::{
    documents::{self, Task},
    jobs,
};
use crate::{
    App,
    auth_mw::TenantPrincipal,
    error::{ApiError, Result},
    execution::{self, StreamUpdate, Submission},
    storage,
};

pub async fn models(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
) -> Result<Json<Value>> {
    client.require(&["chat:write"])?;
    Ok(Json(model_list(&app, &client)))
}

pub fn model_list(app: &App, client: &TenantPrincipal) -> Value {
    let mut models = std::collections::BTreeSet::from(["pool/auto"]);
    if client.0.allow_external_egress {
        models.extend(
            app.http_routes
                .iter()
                .filter_map(|route| route.available_model())
                .filter(|model| app.cfg.http_pricing.contains_key(*model)),
        );
    }
    let data: Vec<_> = models
        .into_iter()
        .map(|model| json!({"id":model,"object":"model","created":0,"owned_by":"agenthub"}))
        .collect();
    json!({"object":"list","data":data})
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ChatBody {
    model: String,
    messages: Vec<Message>,
    attachments: Option<Value>,
    #[serde(default)]
    stream: bool,
    #[serde(alias = "max_completion_tokens")]
    max_tokens: Option<u32>,
    reasoning_effort: Option<agenthub_core::models::ReasoningEffort>,
    response_format: Option<Value>,
    #[serde(default)]
    agenthub: ChatOptions,
}
#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Message {
    role: String,
    content: String,
}
impl Message {
    fn into_chat(self) -> Result<ChatMessage> {
        match self.role.as_str() {
            "system" | "developer" => Ok(ChatMessage::system(self.content)),
            "user" => Ok(ChatMessage::user(self.content)),
            "assistant" => Ok(ChatMessage::assistant(self.content)),
            _ => Err(ApiError::unsupported("messages.role")),
        }
    }
}
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ChatOptions {
    target: Option<Value>,
    attachments: Option<Value>,
    allow_paid_fallback: Option<bool>,
    pass_through: Option<bool>,
    preset: Option<String>,
    reasoning_effort: Option<agenthub_core::models::ReasoningEffort>,
    routing_hint: Option<agenthub_core::models::ProviderKind>,
    idempotency_key: Option<String>,
}

pub async fn chat(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
    headers: HeaderMap,
    body: std::result::Result<Json<Value>, JsonRejection>,
) -> Result<Response> {
    client.require(&["chat:write"])?;
    let Json(body) = body?;
    let (submitted, options) = submit_chat(&app, &client, &headers, body).await?;
    finish(app, client.0.tenant_id.into(), submitted, options).await
}

pub async fn submit_chat(
    app: &App,
    client: &TenantPrincipal,
    headers: &HeaderMap,
    body: Value,
) -> Result<(Submission, WireOptions)> {
    check_fields(
        &body,
        &[
            "model",
            "messages",
            "attachments",
            "stream",
            "max_tokens",
            "max_completion_tokens",
            "reasoning_effort",
            "response_format",
            "agenthub",
        ],
    )?;
    if let Some(options) = body.get("agenthub") {
        check_fields(
            options,
            &[
                "preset",
                "reasoning_effort",
                "routing_hint",
                "target",
                "attachments",
                "allow_paid_fallback",
                "pass_through",
                "idempotency_key",
            ],
        )?;
    }
    let hash = documents::hash(json!({"chat_completions":body}));
    let body: ChatBody = decode(body)?;
    if body.max_tokens == Some(0) || body.model.is_empty() || body.model.len() > 128 {
        return Err(ApiError::invalid("Invalid model or token cap"));
    }
    if body
        .reasoning_effort
        .zip(body.agenthub.reasoning_effort)
        .is_some_and(|(a, b)| a != b)
    {
        return Err(ApiError::invalid("Conflicting reasoning_effort"));
    }
    let effort = body.reasoning_effort.or(body.agenthub.reasoning_effort);
    let key = documents::idempotency(headers)?.or(body.agenthub.idempotency_key.clone());
    if key
        .as_ref()
        .is_some_and(|key| key.is_empty() || key.len() > 256)
    {
        return Err(ApiError::invalid("Invalid idempotency key"));
    }
    let native_schema = body
        .response_format
        .as_ref()
        .and_then(|f| f.pointer("/json_schema/require_native_schema"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if native_schema
        || body.agenthub.target.is_some()
        || body.attachments.is_some()
        || body.agenthub.attachments.is_some()
    {
        let (dialogue, model, stream, max_tokens) = pinned_dialogue_request(body, effort)?;
        let mut headers = headers.clone();
        if let Some(key) = key {
            headers.insert(
                "idempotency-key",
                key.parse()
                    .map_err(|_| ApiError::invalid("Invalid idempotency key"))?,
            );
        }
        let (submission, _) =
            jobs::enqueue_dialogue(app, client, &headers, dialogue, max_tokens).await?;
        return Ok((
            submission,
            WireOptions {
                model,
                stream,
                metadata: None,
                responses: false,
                trace: execution::extract_traceparent(&headers),
            },
        ));
    }
    let (task, req, options) = unpinned_chat_inputs(headers, body, effort)?;
    let submitted = enqueue(app, client, hash, key, task, req, &options).await?;
    Ok((submitted, options))
}

fn pinned_dialogue_request(
    body: ChatBody,
    effort: Option<agenthub_core::models::ReasoningEffort>,
) -> Result<(Value, String, bool, Option<u32>)> {
    if body.agenthub.routing_hint.is_some()
        || (body.attachments.is_some() && body.agenthub.attachments.is_some())
    {
        return Err(ApiError::invalid("Conflicting dialogue options"));
    }
    let mut target = body
        .agenthub
        .target
        .unwrap_or_else(|| json!({"pool_id":"auto","model":body.model}));
    if body.model != "pool/auto" && target["model"] != body.model {
        return Err(ApiError::invalid("Conflicting target model"));
    }
    if let Some(effort) = effort {
        if !target.is_object()
            || (!target["reasoning_effort"].is_null()
                && target["reasoning_effort"] != json!(effort))
        {
            return Err(ApiError::invalid("Conflicting target effort"));
        }
        target["reasoning_effort"] = json!(effort);
    }
    let mut dialogue = json!({
        "target": target,
        "messages": body.messages,
        "preset": body.agenthub.preset,
        "attachments": body.attachments.or(body.agenthub.attachments).unwrap_or_else(|| json!([])),
        "allow_paid_fallback": body.agenthub.allow_paid_fallback.unwrap_or(false),
        "execution_mode": if body.stream { "sse" } else { "sync" }
    });
    if body.agenthub.pass_through.unwrap_or(false) {
        dialogue["pass_through"] = json!(true);
    }
    if let Some(format) = body.response_format {
        dialogue["response_format"] = format;
    }
    Ok((dialogue, body.model, body.stream, body.max_tokens))
}

fn unpinned_chat_inputs(
    headers: &HeaderMap,
    body: ChatBody,
    effort: Option<agenthub_core::models::ReasoningEffort>,
) -> Result<(Task, ChatRequest, WireOptions)> {
    let mut overrides = serde_json::Map::new();
    if let Some(effort) = effort {
        overrides.insert("reasoning_effort".into(), json!(effort));
    }
    if let Some(hint) = body.agenthub.routing_hint {
        overrides.insert("routing_hint".into(), json!(hint));
    }
    let messages = body
        .messages
        .into_iter()
        .map(Message::into_chat)
        .collect::<Result<Vec<_>>>()?;
    let mut req = ChatRequest::new(messages);
    req.max_tokens = body.max_tokens;
    req.stream = body.stream;
    req.response_format = body
        .response_format
        .as_ref()
        .map(|format| format_type(format, true))
        .transpose()?;
    let task = Task {
        preset: body.agenthub.preset,
        allow_paid_fallback: body.agenthub.allow_paid_fallback.unwrap_or(true),
        pass_through: body.agenthub.pass_through.unwrap_or(false),
        overrides: Value::Object(overrides),
        ..Task::default()
    };
    let options = WireOptions {
        model: body.model,
        stream: body.stream,
        metadata: None,
        responses: false,
        trace: execution::extract_traceparent(headers),
    };
    Ok((task, req, options))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResponsesBody {
    attachments: Option<Value>,
    agenthub: Option<Value>,
    model: String,
    input: Value,
    instructions: Option<String>,
    text: Option<Value>,
    max_output_tokens: Option<u32>,
    #[serde(default)]
    stream: bool,
    metadata: Option<std::collections::BTreeMap<String, String>>,
}

pub async fn responses(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
    headers: HeaderMap,
    body: std::result::Result<Json<Value>, JsonRejection>,
) -> Result<Response> {
    client.require(&["chat:write"])?;
    let Json(body) = body?;
    check_fields(
        &body,
        &[
            "model",
            "input",
            "instructions",
            "text",
            "max_output_tokens",
            "attachments",
            "agenthub",
            "stream",
            "metadata",
        ],
    )?;
    let hash = documents::hash(json!({"responses":body}));
    let body: ResponsesBody = decode(body)?;
    let mut messages = Vec::new();
    if let Some(instructions) = body.instructions {
        messages.push(ChatMessage::system(instructions));
    }
    match body.input {
        Value::String(input) => messages.push(ChatMessage::user(input)),
        Value::Array(items) if !items.is_empty() => {
            for item in items {
                messages.push(input_message(item)?);
            }
        }
        _ => {
            return Err(ApiError::invalid(
                "input must be text or a non-empty list of messages",
            ));
        }
    }
    let mut req = ChatRequest::new(messages);
    req.max_tokens = body.max_output_tokens;
    req.stream = body.stream;
    if let Some(text) = &body.text {
        check_fields(text, &["format"])?;
        req.response_format = text
            .get("format")
            .map(|format| format_type(format, false))
            .transpose()?;
    }
    if body.agenthub.is_some() || body.attachments.is_some() {
        let messages: Vec<_> = req
            .messages
            .iter()
            .map(|m| json!({"role":m.role,"content":m.content}))
            .collect();
        let mut chat = json!({"model":body.model,"messages":messages,"stream":body.stream});
        if let Some(value) = body.agenthub {
            chat["agenthub"] = value;
        }
        if let Some(value) = body.attachments {
            chat["attachments"] = value;
        }
        if let Some(value) = req.max_tokens {
            chat["max_completion_tokens"] = json!(value);
        }
        if let Some(mut format) = body.text.and_then(|t| t.get("format").cloned()) {
            if format["type"] == "json_schema" {
                format
                    .as_object_mut()
                    .ok_or_else(|| ApiError::invalid("Invalid response format"))?
                    .remove("type");
                format = json!({"type":"json_schema","json_schema":format});
            }
            chat["response_format"] = format;
        }
        let (submitted, mut options) = submit_chat(&app, &client, &headers, chat).await?;
        options.responses = true;
        options.metadata = body.metadata.map(|meta| json!(meta));
        return finish(app, client.0.tenant_id.into(), submitted, options).await;
    }
    let options = WireOptions {
        model: body.model,
        stream: body.stream,
        metadata: body.metadata.map(|meta| json!(meta)),
        responses: true,
        trace: execution::extract_traceparent(&headers),
    };
    let submitted = enqueue(
        &app,
        &client,
        hash,
        documents::idempotency(&headers)?,
        Task::default(),
        req,
        &options,
    )
    .await?;
    finish(app, client.0.tenant_id.into(), submitted, options).await
}

fn input_message(value: Value) -> Result<ChatMessage> {
    check_fields(&value, &["type", "role", "content"])?;
    if value
        .get("type")
        .is_some_and(|value| value.as_str() != Some("message"))
    {
        return Err(ApiError::unsupported("input.type"));
    }
    let role = value["role"]
        .as_str()
        .ok_or_else(|| ApiError::invalid("Missing input role"))?
        .to_owned();
    let content = match &value["content"] {
        Value::String(text) => text.clone(),
        Value::Array(parts) => {
            let mut text = String::new();
            for part in parts {
                check_fields(part, &["type", "text"])?;
                if !matches!(part["type"].as_str(), Some("input_text" | "output_text")) {
                    return Err(ApiError::unsupported("input.content.type"));
                }
                text.push_str(
                    part["text"]
                        .as_str()
                        .ok_or_else(|| ApiError::invalid("Missing input text"))?,
                );
            }
            text
        }
        _ => return Err(ApiError::invalid("Invalid input message content")),
    };
    Message { role, content }.into_chat()
}

fn check_fields(value: &Value, allowed: &[&str]) -> Result<()> {
    let object = value
        .as_object()
        .ok_or_else(|| ApiError::invalid("Expected a JSON object"))?;
    if let Some(name) = object.keys().find(|name| !allowed.contains(&name.as_str())) {
        return Err(ApiError::unsupported(name));
    }
    Ok(())
}
fn decode<T: DeserializeOwned>(value: Value) -> Result<T> {
    serde_json::from_value(value).map_err(|_| ApiError::invalid("Invalid request parameters"))
}

pub(super) fn format_type(value: &Value, chat: bool) -> Result<ResponseFormat> {
    match value["type"].as_str() {
        Some("text") => {
            check_fields(value, &["type"])?;
            Ok(ResponseFormat::Text)
        }
        Some("json_object") => {
            check_fields(value, &["type"])?;
            Ok(ResponseFormat::JsonObject)
        }
        Some("json_schema") => {
            let object = if chat {
                check_fields(value, &["type", "json_schema"])?;
                let schema = &value["json_schema"];
                check_fields(
                    schema,
                    &["name", "schema", "strict", "require_native_schema"],
                )?;
                for name in ["strict", "require_native_schema"] {
                    if schema.get(name).is_some_and(|v| !v.is_boolean()) {
                        return Err(ApiError::invalid("schema options must be boolean"));
                    }
                }
                schema
            } else {
                check_fields(value, &["type", "name", "schema"])?;
                value
            };
            let name = object["name"]
                .as_str()
                .filter(|name| !name.is_empty() && name.len() <= 64)
                .ok_or_else(|| ApiError::invalid("A schema name is required"))?;
            let schema = object
                .get("schema")
                .ok_or_else(|| ApiError::invalid("A JSON Schema is required"))?
                .clone();
            Ok(ResponseFormat::JsonSchema {
                name: name.into(),
                schema,
            })
        }
        _ => Err(ApiError::unsupported("response_format.type")),
    }
}

pub struct WireOptions {
    model: String,
    stream: bool,
    metadata: Option<Value>,
    responses: bool,
    trace: Option<agenthub_core::TraceContext>,
}

async fn build_enqueue_manifest(
    app: &App,
    client: &TenantPrincipal,
    id: JobId,
    mut task: Task,
    req: &ChatRequest,
    options: &WireOptions,
) -> Result<execution::RequestManifest> {
    task.model = Some(options.model.clone());
    task.mode = if options.stream {
        ExecutionMode::Sse
    } else {
        ExecutionMode::Sync
    };
    task.schema = execution::schema_format(req);
    if let Some(schema) = &task.schema {
        let bytes =
            serde_json::to_vec(schema).map_err(|_| ApiError::invalid("Invalid JSON Schema"))?;
        agenthub_ingest::limits::parse_json_schema(&bytes, &app.cfg.ingest_limits)
            .map_err(|_| ApiError::invalid("Invalid JSON Schema"))?;
    }
    // Native CLIs consume the role-preserving conversation through the immutable workspace.
    task.instructions =
        serde_json::to_string(&req.messages).map_err(|_| ApiError::invalid("Invalid messages"))?;
    documents::manifest(app, client, id, task).await
}

async fn enqueue(
    app: &App,
    client: &TenantPrincipal,
    hash: String,
    key: Option<String>,
    task: Task,
    req: ChatRequest,
    options: &WireOptions,
) -> Result<Submission> {
    if req.messages.is_empty()
        || options.model.is_empty()
        || options.model.len() > 128
        || req.max_tokens == Some(0)
    {
        return Err(ApiError::invalid(
            "Model, input and token limits must be valid",
        ));
    }
    if let Some(existing) =
        execution::replay(app, client.0.tenant_id, key.as_deref(), &hash).await?
    {
        return Ok(existing);
    }
    let id = JobId::new_v4();
    let manifest = build_enqueue_manifest(app, client, id, task, &req, options).await?;
    if req.max_tokens.is_some() {
        let context = manifest.context();
        let supports_limit = app.http_routes.iter().any(|route| route.permits(&context))
            || agenthub_db::catalog::list_tenant_catalog(
                &app.db,
                context.tenant_id,
                &app.cfg.server.node_id,
            )
            .await?
            .1
            .iter()
            .any(|t| {
                t.capabilities.enforces_output_token_cap
                    && context.routing_policy.allows_provider(t.provider)
                    && context
                        .routing_policy
                        .explicit_model
                        .as_ref()
                        .is_none_or(|m| *m == t.model_id)
            });
        if !supports_limit {
            let parameter = if options.responses {
                "max_output_tokens"
            } else {
                "max_tokens"
            };
            return Err(ApiError::unsupported(parameter));
        }
    }
    let dir = app.cfg.storage.uploads_dir.join(id.to_string());
    storage::private_dir(&dir).await?;
    execution::submit_with_trace(
        app,
        &manifest,
        &hash,
        key,
        client.0.max_concurrent_jobs,
        Some(&req),
        options.trace.as_ref(),
    )
    .await
}

fn chat_usage(job: &jobs::Job) -> Value {
    json!({"prompt_tokens":job.total_input_tokens,"completion_tokens":job.total_output_tokens,
        "total_tokens":job.total_input_tokens.saturating_add(job.total_output_tokens),
        "prompt_tokens_details":{"cached_tokens":job.total_cached_tokens}})
}
fn id(job: JobId, responses: bool) -> String {
    if responses {
        format!("resp_{job}")
    } else {
        format!("chatcmpl-{job}")
    }
}
fn complete_doc(job: &jobs::Job, value: &str, options: &WireOptions) -> Value {
    let id = id(job.id.into(), options.responses);
    let model = job.resolved_model.as_deref().unwrap_or(&options.model);
    let created = job.created_at.timestamp();
    if options.responses {
        json!({"id":id,"object":"response","created_at":created,"status":"completed","model":model,
            "metadata":options.metadata.clone().unwrap_or_else(||json!({})),
            "output":[{"id":format!("msg_{}",job.id),"type":"message","role":"assistant","status":"completed",
                "content":[{"type":"output_text","text":value,"annotations":[]}]}],
            "usage":{"input_tokens":job.total_input_tokens,"output_tokens":job.total_output_tokens,
                "total_tokens":job.total_input_tokens.saturating_add(job.total_output_tokens),
                "input_tokens_details":{"cached_tokens":job.total_cached_tokens},"output_tokens_details":{"reasoning_tokens":0}}})
    } else {
        json!({"id":id,"object":"chat.completion","created":created,"model":model,
            "choices":[{"index":0,"message":{"role":"assistant","content":value},"finish_reason":"stop"}],"usage":chat_usage(job)})
    }
}

pub async fn completed(
    app: &App,
    tenant: TenantId,
    job: JobId,
    options: &WireOptions,
) -> Result<Value> {
    let job = jobs::wait(app, tenant, job).await?;
    if job.status != "COMPLETED" {
        return Err(job.failed());
    }
    let content = jobs::content(app, &job).await?;
    Ok(complete_doc(&job, &content, options))
}

async fn finish(
    app: App,
    tenant: TenantId,
    submitted: Submission,
    options: WireOptions,
) -> Result<Response> {
    if !options.stream {
        return Ok(Json(completed(&app, tenant, submitted.id, &options).await?).into_response());
    }
    Ok(stream_response(app, tenant, submitted, options))
}

struct StreamState {
    app: App,
    tenant: TenantId,
    job: JobId,
    updates: Option<broadcast::Receiver<StreamUpdate>>,
    options: WireOptions,
    pending: std::collections::VecDeque<Event>,
    sent: bool,
    done: bool,
    sequence: u64,
}
impl StreamState {
    fn chunk(&mut self, chunk: &str) -> Event {
        let id = id(self.job, self.options.responses);
        if self.options.responses {
            let sequence = self.sequence;
            self.sequence += 1;
            documents::event(
                "response.output_text.delta",
                json!({"type":"response.output_text.delta","sequence_number":sequence,
                "item_id":format!("msg_{}",self.job),"output_index":0,"content_index":0,"delta":chunk}),
            )
        } else {
            Event::default().data(json!({"id":id,"object":"chat.completion.chunk","created":chrono::Utc::now().timestamp(),"model":self.options.model,
                "choices":[{"index":0,"delta":{"content":chunk},"finish_reason":null}]}).to_string())
        }
    }
    async fn terminal(&mut self) -> Result<()> {
        let job = jobs::find(&self.app, self.tenant, self.job).await?;
        if job.status != "COMPLETED" {
            return Err(job.failed());
        }
        let content = jobs::content(&self.app, &job).await?;
        if !self.sent {
            let event = self.chunk(&content);
            self.pending.push_back(event);
        }
        if self.options.responses {
            let value = complete_doc(&job, &content, &self.options);
            self.pending.push_back(documents::event("response.completed",json!({"type":"response.completed","sequence_number":self.sequence,"response":value})));
        } else {
            self.pending.push_back(Event::default().data(json!({"id":id(self.job,false),"object":"chat.completion.chunk",
                "created":job.created_at.timestamp(),"model":job.resolved_model.as_deref().unwrap_or(&self.options.model),
                "choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}).to_string()));
            self.pending.push_back(Event::default().data("[DONE]"));
        }
        self.done = true;
        Ok(())
    }
}
fn stream_response(
    app: App,
    tenant: TenantId,
    submitted: Submission,
    options: WireOptions,
) -> Response {
    let mut state = StreamState {
        app,
        tenant,
        job: submitted.id,
        updates: submitted.updates,
        options,
        pending: Default::default(),
        sent: false,
        done: false,
        sequence: 0,
    };
    if state.options.responses {
        state.pending.push_back(documents::event("response.created",json!({"type":"response.created","sequence_number":0,
            "response":{"id":id(state.job,true),"object":"response","model":state.options.model,"status":"in_progress","output":[]}})));
        state.sequence = 1;
    }
    let events = stream::unfold(state, |mut state| async move {
        loop {
            if let Some(event) = state.pending.pop_front() {
                return Some((Ok::<_, Infallible>(event), state));
            }
            if state.done {
                return None;
            }
            if let Some(receiver) = &mut state.updates {
                match tokio::time::timeout(Duration::from_millis(100), receiver.recv()).await {
                    Ok(Ok(StreamUpdate::Chunk(chunk))) => {
                        if !chunk.delta.is_empty() {
                            state.sent = true;
                            let event = state.chunk(&chunk.delta);
                            state.pending.push_back(event);
                        }
                        if chunk.is_final && state.terminal().await.is_err() {
                            return None;
                        }
                        continue;
                    }
                    Ok(Ok(StreamUpdate::Failed) | Err(broadcast::error::RecvError::Lagged(_))) => {
                        return None;
                    }
                    Ok(Err(broadcast::error::RecvError::Closed)) => state.updates = None,
                    Err(_) => {}
                }
            }
            if state.app.stop.is_cancelled() {
                return None;
            }
            match jobs::find(&state.app, state.tenant, state.job).await {
                Ok(job) if job.finished_at.is_none() && job.deadline_at > chrono::Utc::now() => {}
                Ok(job) if job.finished_at.is_none() => return None,
                Ok(_) if state.updates.is_some() => {}
                Ok(_) => {
                    if state.sent || state.terminal().await.is_err() {
                        return None;
                    }
                }
                Err(_) => return None,
            }
            if state.updates.is_none() && !state.done {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    });
    documents::sse(events)
}

pub(super) fn message(value: Value) -> Result<ChatMessage> {
    decode::<Message>(value)?.into_chat()
}

#[cfg(test)]
mod tests {
    use super::*;
    use agenthub_core::{config::AgentHubConfig, models::ReasoningEffort};
    use agenthub_db::clients::Client;
    use rust_decimal::Decimal;
    use sqlx::types::Json as SqlxJson;
    use uuid::Uuid;

    type TestResult<T = ()> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

    async fn unpinned_chat_manifest(
        app: &App,
        client: &TenantPrincipal,
        raw: Value,
    ) -> std::result::Result<execution::RequestManifest, ApiError> {
        let body: ChatBody = decode(raw)?;
        let effort = body.reasoning_effort.or(body.agenthub.reasoning_effort);
        let headers = HeaderMap::new();
        let (task, req, options) = unpinned_chat_inputs(&headers, body, effort)?;
        build_enqueue_manifest(app, client, JobId::new_v4(), task, &req, &options).await
    }

    #[tokio::test]
    async fn unpinned_chat_preserves_explicit_none_effort_and_leaves_omitted_as_none() -> TestResult
    {
        let dir = tempfile::tempdir()?;
        let mut cfg: AgentHubConfig =
            toml::from_str(include_str!("../../../../config/agenthub.example.toml"))?;
        cfg.storage.uploads_dir = dir.path().join("uploads");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/nonexistent")?;
        pool.close().await;
        let app = crate::app_for_config(cfg, pool)?;
        let client = TenantPrincipal(Client {
            tenant_id: Uuid::new_v4(),
            key_id: "k".into(),
            secret_hmac: "h".into(),
            label: "test".into(),
            scopes: SqlxJson(vec!["chat:write".into()]),
            max_concurrent_jobs: 4,
            max_cost_usd_per_job: Decimal::ONE,
            allow_external_egress: true,
        });

        let explicit_none = json!({
            "model": "gpt-5.4",
            "messages": [{"role": "user", "content": "hello"}],
            "reasoning_effort": "none"
        });
        let manifest_none = unpinned_chat_manifest(&app, &client, explicit_none)
            .await
            .map_err(|e| e.message)?;
        assert_eq!(
            manifest_none.effective_routing_policy.requested_effort,
            Some(ReasoningEffort::None)
        );
        assert_eq!(
            manifest_none.context().routing_policy.requested_effort,
            Some(ReasoningEffort::None)
        );

        let agenthub_none = json!({
            "model": "gpt-5.4",
            "messages": [{"role": "user", "content": "hello"}],
            "agenthub": {"reasoning_effort": "none"}
        });
        let manifest_agenthub_none = unpinned_chat_manifest(&app, &client, agenthub_none)
            .await
            .map_err(|e| e.message)?;
        assert_eq!(
            manifest_agenthub_none
                .effective_routing_policy
                .requested_effort,
            Some(ReasoningEffort::None)
        );

        let omitted = json!({
            "model": "gpt-5.4",
            "messages": [{"role": "user", "content": "hello"}]
        });
        let manifest_omitted = unpinned_chat_manifest(&app, &client, omitted)
            .await
            .map_err(|e| e.message)?;
        assert_eq!(
            manifest_omitted.effective_routing_policy.requested_effort,
            None
        );
        Ok(())
    }

    #[test]
    fn pinned_chat_adapter_preserves_pre_change_dialogue_fingerprint_when_pass_through_omitted_or_false()
    -> TestResult {
        let omitted_raw = json!({
            "model": "gpt-5.4",
            "messages": [{"role": "user", "content": "Inspect attachment"}],
            "agenthub": {
                "target": {"route_id": "openai", "model": "gpt-5.4"},
                "preset": "structured-document-extractor"
            }
        });
        let false_raw = json!({
            "model": "gpt-5.4",
            "messages": [{"role": "user", "content": "Inspect attachment"}],
            "agenthub": {
                "target": {"route_id": "openai", "model": "gpt-5.4"},
                "preset": "structured-document-extractor",
                "pass_through": false
            }
        });
        let true_raw = json!({
            "model": "gpt-5.4",
            "messages": [{"role": "user", "content": "Inspect attachment"}],
            "agenthub": {
                "target": {"route_id": "openai", "model": "gpt-5.4"},
                "preset": "structured-document-extractor",
                "pass_through": true
            }
        });

        let omitted_body: ChatBody = decode(omitted_raw).map_err(|e| e.message)?;
        let false_body: ChatBody = decode(false_raw).map_err(|e| e.message)?;
        let true_body: ChatBody = decode(true_raw).map_err(|e| e.message)?;

        let (omitted_dialogue, _, _, cap_omitted) =
            pinned_dialogue_request(omitted_body, None).map_err(|e| e.message)?;
        let (false_dialogue, _, _, cap_false) =
            pinned_dialogue_request(false_body, None).map_err(|e| e.message)?;
        let (true_dialogue, _, _, cap_true) =
            pinned_dialogue_request(true_body, None).map_err(|e| e.message)?;

        assert!(omitted_dialogue.get("pass_through").is_none());
        assert!(false_dialogue.get("pass_through").is_none());
        assert_eq!(true_dialogue["pass_through"], json!(true));

        let pre_change_dialogue = json!({
            "target": {"route_id": "openai", "model": "gpt-5.4"},
            "messages": [{"role": "user", "content": "Inspect attachment"}],
            "preset": "structured-document-extractor",
            "attachments": [],
            "allow_paid_fallback": false,
            "execution_mode": "sync"
        });
        let pre_change_hash = execution::dialogue_body_hash(&pre_change_dialogue, None, &None);
        assert_eq!(
            execution::dialogue_body_hash(&omitted_dialogue, cap_omitted, &None),
            pre_change_hash
        );
        assert_eq!(
            execution::dialogue_body_hash(&false_dialogue, cap_false, &None),
            pre_change_hash
        );
        assert_ne!(
            execution::dialogue_body_hash(&true_dialogue, cap_true, &None),
            pre_change_hash
        );
        Ok(())
    }
}
