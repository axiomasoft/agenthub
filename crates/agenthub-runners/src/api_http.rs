//! Prepare exactly one metered HTTP request. The caller acquires the durable dispatch fence.
use agenthub_core::{
    config::HttpPricing,
    models::{CatalogTarget, ProviderKind, ReasoningEffort, SchemaMode},
    ssrf::{is_private_ip, public_ip},
};
use agenthub_db::api_accounts::{ApiConnection, parse_origin};
use embacle::types::{
    ChatRequest, ChatResponse, MessageRole, ResponseFormat, RunnerError, TokenUsage,
};
use reqwest::{
    Client, Request, StatusCode,
    dns::{Addrs, Name, Resolve, Resolving},
    header,
};
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::{Value, json};
use std::{
    fmt,
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};

pub(crate) struct ApiHttp {
    pub request: Request,
    pub upper_bound: Decimal,
    pub has_prompt: bool,
}

pub(crate) enum CallOutcome {
    Response(ChatResponse),
    Rejected(RunnerError),
    PermanentQuotaExhausted(String),
    TransientRateLimit {
        error: RunnerError,
        retry_after_secs: Option<u64>,
    },
    Unknown,
}

pub(crate) fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(chunk.get(1).copied().unwrap_or(0));
        let b2 = u32::from(chunk.get(2).copied().unwrap_or(0));
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HttpErrorClass {
    AuthFailure,
    QuotaExhausted {
        code: Option<String>,
        message: String,
    },
    TransientRateLimit {
        retry_after_secs: Option<u64>,
        message: String,
    },
    InvalidRequest,
    Unknown,
}

#[derive(Debug)]
struct BlockedCleartextOrigin;

impl fmt::Display for BlockedCleartextOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("cleartext HTTP API origin resolved to a non-private IP")
    }
}

impl std::error::Error for BlockedCleartextOrigin {}

#[derive(Debug)]
struct BlockedHttpsOrigin;

impl fmt::Display for BlockedHttpsOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HTTPS API origin resolved to a blocked IP")
    }
}

impl std::error::Error for BlockedHttpsOrigin {}

fn validate_private_addrs(addrs: &[SocketAddr]) -> Result<(), BlockedCleartextOrigin> {
    if addrs.is_empty() || !addrs.iter().all(|addr| is_private_ip(addr.ip())) {
        return Err(BlockedCleartextOrigin);
    }
    Ok(())
}

fn validate_public_addrs(addrs: &[SocketAddr]) -> Result<(), BlockedHttpsOrigin> {
    if addrs.is_empty() || !addrs.iter().all(|addr| public_ip(addr.ip())) {
        return Err(BlockedHttpsOrigin);
    }
    Ok(())
}

struct PrivateOnlyDnsResolver;

impl Resolve for PrivateOnlyDnsResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await
                .map_err(|err| Box::new(err) as Box<dyn std::error::Error + Send + Sync>)?
                .collect();
            validate_private_addrs(&addrs)
                .map_err(|err| Box::new(err) as Box<dyn std::error::Error + Send + Sync>)?;
            Ok(Box::new(addrs.into_iter()) as Addrs)
        })
    }
}

struct PublicOnlyDnsResolver;

impl Resolve for PublicOnlyDnsResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await
                .map_err(|err| Box::new(err) as Box<dyn std::error::Error + Send + Sync>)?
                .collect();
            validate_public_addrs(&addrs)
                .map_err(|err| Box::new(err) as Box<dyn std::error::Error + Send + Sync>)?;
            Ok(Box::new(addrs.into_iter()) as Addrs)
        })
    }
}

#[derive(Clone)]
pub(crate) struct ApiClients {
    pub https: Client,
    pub http_private: Client,
}

impl ApiClients {
    fn for_scheme(&self, scheme: &str) -> &Client {
        if scheme == "http" {
            &self.http_private
        } else {
            &self.https
        }
    }
}

fn build_http_private_client<R: Resolve + 'static>(
    resolver: Arc<R>,
) -> Result<Client, RunnerError> {
    Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .no_proxy()
        .dns_resolver(resolver)
        .build()
        .map_err(|_| RunnerError::config("API HTTP transport could not initialize"))
}

fn build_https_client<R: Resolve + 'static>(resolver: Arc<R>) -> Result<Client, RunnerError> {
    Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .no_proxy()
        .dns_resolver(resolver)
        .build()
        .map_err(|_| RunnerError::config("API transport could not initialize"))
}

pub(crate) fn build_client_for_scheme(scheme: &str) -> Result<Client, RunnerError> {
    if scheme == "http" {
        build_http_private_client(Arc::new(PrivateOnlyDnsResolver))
    } else {
        build_https_client(Arc::new(PublicOnlyDnsResolver))
    }
}

pub(crate) fn client() -> Result<ApiClients, RunnerError> {
    let https = build_https_client(Arc::new(PublicOnlyDnsResolver))?;
    let http_private = build_http_private_client(Arc::new(PrivateOnlyDnsResolver))?;
    Ok(ApiClients {
        https,
        http_private,
    })
}

pub(crate) fn estimate_pdf_tokens(raw_pdfs: &[crate::http_context::RawPdfAttachment]) -> u64 {
    raw_pdfs.iter().fold(0u64, |acc, pdf| {
        let bytes = pdf.bytes.len() as u64;
        acc.saturating_add((bytes / 12).max(2048))
    })
}

pub(crate) fn estimate_input_tokens(
    req: &ChatRequest,
    raw_pdfs: &[crate::http_context::RawPdfAttachment],
) -> u64 {
    let text_chars = req
        .messages
        .iter()
        .map(|m| m.content.chars().count() as u64)
        .fold(0u64, u64::saturating_add);
    let schema_chars = match &req.response_format {
        Some(ResponseFormat::JsonSchema { schema, .. }) => {
            schema.to_string().chars().count() as u64
        }
        _ => 0,
    };
    (text_chars / 2)
        .saturating_add(schema_chars / 2)
        .saturating_add(2048)
        .saturating_add(estimate_pdf_tokens(raw_pdfs))
}

pub(crate) fn estimate_upper_bound(
    req: &ChatRequest,
    raw_pdfs: &[crate::http_context::RawPdfAttachment],
    price: &HttpPricing,
    max_output_tokens: u32,
    thinking_budget: u64,
) -> Result<Decimal, RunnerError> {
    if !price.has_valid_bounds() {
        return Err(RunnerError::invalid_request(
            "HTTP pricing tariff out of bounds",
        ));
    }
    let overflow = || RunnerError::invalid_request("HTTP pricing estimate overflow");
    let estimated_input = estimate_input_tokens(req, raw_pdfs);
    let input_mult = price.input_multiplier_for(estimated_input);
    let output_mult = price.output_multiplier_for(estimated_input);
    let base_input_rate = price
        .input_per_million_usd
        .max(price.cached_input_per_million_usd)
        .max(
            price
                .cache_write_30m_per_million_usd
                .unwrap_or(Decimal::ZERO),
        )
        .max(
            price
                .cache_write_12h_per_million_usd
                .unwrap_or(Decimal::ZERO),
        );
    let input_rate = base_input_rate
        .checked_mul(input_mult)
        .ok_or_else(overflow)?;
    let output_rate = price
        .output_per_million_usd
        .checked_mul(output_mult)
        .ok_or_else(overflow)?;
    let output_tokens = u64::from(max_output_tokens).saturating_add(thinking_budget);
    let input_part = Decimal::from(estimated_input)
        .checked_mul(input_rate)
        .ok_or_else(overflow)?;
    let output_part = Decimal::from(output_tokens)
        .checked_mul(output_rate)
        .ok_or_else(overflow)?;
    input_part
        .checked_add(output_part)
        .and_then(|total| total.checked_div(Decimal::from(1_000_000)))
        .map(|total| total.round_dp_with_strategy(6, RoundingStrategy::AwayFromZero))
        .ok_or_else(overflow)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn prepare(
    clients: &ApiClients,
    conn: &ApiConnection,
    target: &CatalogTarget,
    price: &HttpPricing,
    mut req: ChatRequest,
    effort: Option<ReasoningEffort>,
    require_native_schema: bool,
    raw_pdfs: &[crate::http_context::RawPdfAttachment],
) -> Result<ApiHttp, RunnerError> {
    if agenthub_core::models::is_banned_model_id(&target.model_id) {
        return Err(RunnerError::invalid_request(format!(
            "API model '{}' is banned",
            target.model_id
        )));
    }
    if !raw_pdfs.is_empty()
        && (!target.provider.supports_raw_pdf_vision() || !target.capabilities.raw_pdf_vision)
    {
        return Err(RunnerError::invalid_request(
            "API account does not support raw PDF vision",
        ));
    }
    if req.tools.is_some()
        || req.messages.iter().any(|message| {
            message.role == MessageRole::Tool
                || message.images.is_some()
                || message.tool_calls.is_some()
        })
    {
        return Err(RunnerError::invalid_request(
            "API account requires text-only messages without tools",
        ));
    }
    if let Some(ResponseFormat::JsonSchema { schema, .. }) = &req.response_format {
        let caps = &target.capabilities;
        let too_large = caps
            .max_native_schema_bytes
            .is_some_and(|max| schema.to_string().len() > max);
        if caps.schema_mode != SchemaMode::NativeInline || too_large {
            if require_native_schema
                || (caps.schema_mode != SchemaMode::PostValidate
                    && caps.fallback_schema_mode != Some(SchemaMode::PostValidate))
            {
                return Err(RunnerError::invalid_request(
                    "API account cannot enforce the requested native schema",
                ));
            }
            // Preserve the schema in the prompt for adapters configured for local validation.
            req.messages.push(embacle::types::ChatMessage::user(format!(
                "Return JSON matching this schema:\n{schema}"
            )));
            req.response_format = Some(ResponseFormat::JsonObject);
        }
    }
    let gemini = target.provider == ProviderKind::Gemini;
    let default_cap =
        target
            .capabilities
            .max_output_tokens
            .unwrap_or(if gemini { 65_536 } else { 32_768 });
    let cap = req.max_tokens.unwrap_or(default_cap);
    if cap == 0 {
        return Err(RunnerError::invalid_request(
            "API output cap must be positive",
        ));
    }
    req.max_tokens = Some(cap);
    let secret = agenthub_auth::secrets::resolve_secret_ref(&conn.secret_ref)
        .map_err(|_| RunnerError::auth_failure("API credential unavailable"))?;
    let mut origin =
        parse_origin(&conn.origin).map_err(|_| RunnerError::config("Invalid API origin"))?;
    if let Some(ip) = origin.host_str().and_then(|host| {
        host.trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<IpAddr>()
            .ok()
    }) {
        if origin.scheme() == "http" && !is_private_ip(ip) {
            return Err(RunnerError::config("Invalid cleartext HTTP API origin"));
        }
        if origin.scheme() == "https" && !public_ip(ip) {
            return Err(RunnerError::config("Invalid HTTPS API origin"));
        }
    }
    let trimmed_path = origin.path().trim_end_matches('/');
    let has_version =
        trimmed_path.ends_with("/v1") || (gemini && trimmed_path.ends_with("/v1beta"));
    {
        let mut path = origin
            .path_segments_mut()
            .map_err(|_| RunnerError::config("Invalid API origin path"))?;
        path.pop_if_empty();
        if !has_version {
            path.push("v1");
        }
        match target.provider {
            ProviderKind::Gemini => {
                path.push("models")
                    .push(&format!("{}:generateContent", target.model_id));
            }
            ProviderKind::OpenAi => {
                path.push("responses");
            }
            _ => {
                path.extend(["chat", "completions"]);
            }
        }
    }
    let body = match target.provider {
        ProviderKind::Gemini => {
            super::gemini_http::request(&req, &target.model_id, effort, raw_pdfs)?
        }
        ProviderKind::OpenAi => openai_responses_request(&req, &target.model_id, effort, raw_pdfs),
        _ => openai_compatible_request(&req, target, effort),
    };
    let bytes = serde_json::to_vec(&body)
        .map_err(|_| RunnerError::invalid_request("Invalid API request"))?;
    // Reserve the explicit 2.5 thinking allowance in addition to the output cap.
    let thinking = body
        .pointer("/generationConfig/thinkingConfig/thinkingBudget")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let upper_bound = estimate_upper_bound(&req, raw_pdfs, price, cap, thinking)?;

    let mut auth = if gemini {
        header::HeaderValue::from_str(secret.expose())
    } else {
        header::HeaderValue::from_str(&format!("Bearer {}", secret.expose()))
    }
    .map_err(|_| RunnerError::auth_failure("Invalid API credential"))?;
    auth.set_sensitive(true);
    let request = clients
        .for_scheme(origin.scheme())
        .post(origin)
        .header(header::CONTENT_TYPE, "application/json")
        .header(
            if gemini {
                header::HeaderName::from_static("x-goog-api-key")
            } else {
                header::AUTHORIZATION
            },
            auth,
        )
        .timeout(Duration::from_secs(
            conn.timeout_secs
                .try_into()
                .map_err(|_| RunnerError::config("Invalid API timeout"))?,
        ))
        .body(bytes)
        .build()
        .map_err(|_| RunnerError::config("Invalid API request"))?;
    Ok(ApiHttp {
        request,
        upper_bound,
        has_prompt: has_prompt(&req) || !raw_pdfs.is_empty(),
    })
}

pub fn encode_native_attachment_payload(
    provider: ProviderKind,
    model: &str,
    req: &ChatRequest,
    effort: Option<ReasoningEffort>,
    raw_pdfs: &[crate::http_context::RawPdfAttachment],
) -> Result<Value, RunnerError> {
    if !provider.supports_raw_pdf_vision() {
        return Err(RunnerError::invalid_request(
            "Provider does not support native raw PDF attachments",
        ));
    }
    match provider {
        ProviderKind::Gemini => super::gemini_http::request(req, model, effort, raw_pdfs),
        ProviderKind::OpenAi => Ok(openai_responses_request(req, model, effort, raw_pdfs)),
        _ => Err(RunnerError::invalid_request(
            "Provider does not support native raw PDF attachments",
        )),
    }
}

fn openai_forbids_sampling_params(model_id: &str, effort: Option<ReasoningEffort>) -> bool {
    effort != Some(ReasoningEffort::None)
        || matches!(model_id, "gpt-6.1-sol" | "gpt-6.2-sol" | "gpt-6.2-astra")
        || model_id.starts_with("gpt-6.1-sol-")
        || model_id.starts_with("gpt-6.2-sol-")
        || model_id.starts_with("gpt-6.2-astra-")
}

fn openai_responses_request(
    req: &ChatRequest,
    model_id: &str,
    effort: Option<ReasoningEffort>,
    raw_pdfs: &[crate::http_context::RawPdfAttachment],
) -> Value {
    // Keep developer/system messages at input[0..] (never top-level `instructions`) for prefix caching.
    let mut input = Vec::with_capacity(req.messages.len());
    for m in req
        .messages
        .iter()
        .filter(|m| m.role == MessageRole::System)
    {
        input.push(json!({"role": "developer", "content": m.content}));
    }
    let non_system: Vec<_> = req
        .messages
        .iter()
        .filter(|m| m.role != MessageRole::System)
        .collect();
    let last_user_idx = non_system.iter().rposition(|m| m.role == MessageRole::User);
    let pdf_parts = || -> Vec<Value> {
        raw_pdfs
            .iter()
            .map(|pdf| {
                json!({
                    "type": "input_file",
                    "filename": pdf.filename,
                    "file_data": format!("data:application/pdf;base64,{}", encode_base64(&pdf.bytes)),
                    "detail": "high",
                })
            })
            .collect()
    };
    for (idx, m) in non_system.iter().enumerate() {
        if !raw_pdfs.is_empty() && Some(idx) == last_user_idx {
            let mut content = Vec::new();
            if !m.content.is_empty() {
                content.push(json!({"type": "input_text", "text": m.content}));
            }
            content.extend(pdf_parts());
            input.push(json!({"role": m.role.as_str(), "content": content}));
        } else {
            input.push(json!({"role": m.role.as_str(), "content": m.content}));
        }
    }
    if !raw_pdfs.is_empty() && last_user_idx.is_none() {
        input.push(json!({"role": "user", "content": pdf_parts()}));
    }
    let mut body = json!({
        "model": model_id,
        "input": input,
        "store": false,
        "prompt_cache_options": { "mode": "explicit" },
    });
    if let Some(cap) = req.max_tokens {
        body["max_output_tokens"] = json!(cap);
    }
    if let Some(effort) = effort {
        body["reasoning"] = json!({ "effort": effort.as_str() });
    }
    if !openai_forbids_sampling_params(model_id, effort) {
        if let Some(value) = req.temperature {
            body["temperature"] = json!(value);
        }
        if let Some(value) = req.top_p {
            body["top_p"] = json!(value);
        }
    }
    match &req.response_format {
        Some(ResponseFormat::JsonObject) => {
            body["text"] = json!({ "format": { "type": "json_object" } });
        }
        Some(ResponseFormat::JsonSchema { name, schema }) => {
            body["text"] = json!({
                "format": {
                    "type": "json_schema",
                    "name": name,
                    "strict": true,
                    "schema": schema,
                }
            });
        }
        _ => {}
    }
    body
}

pub(crate) fn encode_chat_completions_body(
    req: &ChatRequest,
    model: &str,
    effort: Option<ReasoningEffort>,
    stream: bool,
    include_n: bool,
) -> Value {
    let messages: Vec<_> = req
        .messages
        .iter()
        .map(|m| json!({"role":m.role.as_str(),"content":m.content}))
        .collect();
    let mut body = json!({"model": model, "messages": messages});
    if include_n {
        body["n"] = json!(1);
    }
    if stream {
        body["stream"] = json!(true);
    }
    if let Some(cap) = req.max_tokens {
        body["max_tokens"] = json!(cap);
    }
    if let Some(effort) = effort {
        body["reasoning_effort"] = json!(effort);
    }
    if let Some(value) = req.temperature {
        body["temperature"] = json!(value);
    }
    if let Some(value) = req.top_p {
        body["top_p"] = json!(value);
    }
    if let Some(value) = &req.stop {
        body["stop"] = json!(value);
    }
    match &req.response_format {
        Some(ResponseFormat::JsonObject) => body["response_format"] = json!({"type":"json_object"}),
        Some(ResponseFormat::JsonSchema { name, schema }) => {
            body["response_format"] = json!({
                "type": "json_schema",
                "json_schema": {
                    "name": name,
                    "strict": true,
                    "schema": schema
                }
            });
        }
        _ => {}
    }
    body
}

fn openai_compatible_request(
    req: &ChatRequest,
    target: &CatalogTarget,
    effort: Option<ReasoningEffort>,
) -> Value {
    let mut body = encode_chat_completions_body(req, &target.model_id, effort, false, true);
    body["max_tokens"] = json!(req.max_tokens);
    body
}

pub(crate) fn is_blocked_error(err: &reqwest::Error) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(source) = current {
        if source.is::<BlockedCleartextOrigin>() || source.is::<BlockedHttpsOrigin>() {
            return true;
        }
        current = source.source();
    }
    false
}

fn is_openai_quota_exhausted_code(code: &str) -> bool {
    matches!(
        code,
        "credit_balance_exhausted" | "insufficient_quota" | "organization_usage_limit_exceeded"
    ) || code.ends_with("_spend_limit_exceeded")
}

fn has_permanent_gemini_marker(text: &str) -> Option<&'static str> {
    if text.contains("limit: 0") || text.contains("limit:0") {
        Some("limit:0")
    } else if text.contains("PerDay") {
        Some("PerDay")
    } else if text.contains("FreeTier") {
        Some("FreeTier")
    } else if text.contains("credit_balance_exhausted") {
        Some("credit_balance_exhausted")
    } else if text.contains("insufficient_quota") {
        Some("insufficient_quota")
    } else if text
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .any(|tok| tok.ends_with("_spend_limit_exceeded"))
    {
        Some("spend_limit_exceeded")
    } else {
        None
    }
}

fn parse_quota_value_f64(value: &Value) -> Option<f64> {
    if let Some(n) = value.as_f64() {
        n.is_finite().then_some(n)
    } else if let Some(s) = value.as_str() {
        s.trim().parse::<f64>().ok().filter(|n| n.is_finite())
    } else {
        None
    }
}

fn extract_gemini_quota_exhausted(json: &Value) -> Option<String> {
    let mut saw_violation = false;
    let mut all_positive_rate_window = true;
    if let Some(details) = json.pointer("/error/details").and_then(Value::as_array) {
        for detail in details {
            let is_quota_failure = detail
                .get("@type")
                .and_then(Value::as_str)
                .is_none_or(|t| t.contains("QuotaFailure"));
            if !is_quota_failure {
                continue;
            }
            let Some(violations) = detail.get("violations").and_then(Value::as_array) else {
                continue;
            };
            for violation in violations {
                saw_violation = true;
                let quota_id = violation.get("quotaId").and_then(Value::as_str);
                if let Some(id) = quota_id
                    && let Some(marker) = has_permanent_gemini_marker(id)
                {
                    let _ = marker;
                    return Some(id.to_owned());
                }
                if violation
                    .get("quotaValue")
                    .is_some_and(|v| parse_quota_value_f64(v) == Some(0.0))
                {
                    let id = quota_id.unwrap_or("limit:0");
                    return Some(id.to_owned());
                }
                if let Some(desc) = violation.get("description").and_then(Value::as_str)
                    && let Some(marker) = has_permanent_gemini_marker(desc)
                {
                    return Some(marker.to_owned());
                }
                let is_rate_window_id =
                    quota_id.is_some_and(|id| id.contains("PerMinute") || id.contains("PerSecond"));
                let value_ok = match violation.get("quotaValue") {
                    Some(v) => parse_quota_value_f64(v).is_some_and(|n| n > 0.0),
                    None => is_rate_window_id,
                };
                if !(is_rate_window_id && value_ok) {
                    all_positive_rate_window = false;
                }
            }
        }
    }
    let error_status = json.pointer("/error/status").and_then(Value::as_str);
    if let Some(message) = json.pointer("/error/message").and_then(Value::as_str) {
        if let Some(marker) = has_permanent_gemini_marker(message) {
            return Some(marker.to_owned());
        }
        if saw_violation && all_positive_rate_window && parse_gemini_retry_delay(json).is_some() {
            return None;
        }
        if error_status == Some("RESOURCE_EXHAUSTED") {
            let lower = message.to_ascii_lowercase();
            if (lower.contains("quota") && lower.contains("exhausted"))
                || lower.contains("exceeded your current quota")
            {
                return Some("RESOURCE_EXHAUSTED".to_owned());
            }
        }
    }
    None
}

fn parse_retry_after_header(value: Option<&str>) -> Option<u64> {
    let raw = value?.trim();
    if raw.is_empty() {
        return None;
    }
    if let Ok(secs) = raw.parse::<u64>() {
        return Some(secs);
    }
    if let Ok(secs_f) = raw.parse::<f64>()
        && secs_f.is_finite()
        && secs_f >= 0.0
    {
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        return Some(secs_f.ceil() as u64);
    }
    if let Ok(at) = chrono::DateTime::parse_from_rfc2822(raw) {
        let delta = at.signed_duration_since(chrono::Utc::now()).num_seconds();
        return Some(u64::try_from(delta.max(0)).unwrap_or(0));
    }
    None
}

fn parse_gemini_retry_delay(json: &Value) -> Option<u64> {
    let details = json.pointer("/error/details")?.as_array()?;
    for detail in details {
        if detail
            .get("@type")
            .and_then(Value::as_str)
            .is_some_and(|t| t.contains("RetryInfo"))
            && let Some(delay) = detail.get("retryDelay").and_then(Value::as_str)
            && let Some(num) = delay.strip_suffix('s')
        {
            if let Ok(secs) = num.parse::<u64>() {
                return Some(secs);
            }
            if let Ok(secs_f) = num.parse::<f64>()
                && secs_f.is_finite()
                && secs_f >= 0.0
            {
                #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                return Some(secs_f.ceil() as u64);
            }
        }
    }
    None
}

pub(crate) fn parse_retry_after_hint(message: &str) -> Option<u64> {
    let marker = "retry_after=";
    let pos = message.find(marker)?;
    let rest = &message[pos + marker.len()..];
    let digits_len = rest.bytes().take_while(u8::is_ascii_digit).count();
    if digits_len == 0 {
        return None;
    }
    rest[..digits_len].parse::<u64>().ok()
}

pub(crate) fn classify_http_error(
    status: StatusCode,
    retry_after_header: Option<&str>,
    body: &[u8],
) -> HttpErrorClass {
    match status {
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => HttpErrorClass::AuthFailure,
        StatusCode::PAYMENT_REQUIRED => {
            let parsed = serde_json::from_slice::<Value>(body).ok();
            let code = parsed
                .as_ref()
                .and_then(|v| {
                    v.pointer("/error/code")
                        .or_else(|| v.pointer("/error/type"))
                        .and_then(Value::as_str)
                })
                .map(str::to_owned);
            let message = parsed
                .as_ref()
                .and_then(|v| v.pointer("/error/message").and_then(Value::as_str))
                .unwrap_or("payment required")
                .to_owned();
            HttpErrorClass::QuotaExhausted { code, message }
        }
        StatusCode::TOO_MANY_REQUESTS => {
            let parsed = serde_json::from_slice::<Value>(body).ok();
            if let Some(json) = &parsed {
                let code = json
                    .pointer("/error/code")
                    .and_then(Value::as_str)
                    .or_else(|| json.pointer("/error/type").and_then(Value::as_str));
                if let Some(code) = code
                    && is_openai_quota_exhausted_code(code)
                {
                    let message = json
                        .pointer("/error/message")
                        .and_then(Value::as_str)
                        .unwrap_or(code)
                        .to_owned();
                    return HttpErrorClass::QuotaExhausted {
                        code: Some(code.to_owned()),
                        message,
                    };
                }
                if let Some(quota_id) = extract_gemini_quota_exhausted(json) {
                    let message = json
                        .pointer("/error/message")
                        .and_then(Value::as_str)
                        .unwrap_or(&quota_id)
                        .to_owned();
                    return HttpErrorClass::QuotaExhausted {
                        code: Some(quota_id),
                        message,
                    };
                }
            }
            let retry_after_secs = parse_retry_after_header(retry_after_header)
                .or_else(|| parsed.as_ref().and_then(parse_gemini_retry_delay));
            let message = parsed
                .as_ref()
                .and_then(|v| v.pointer("/error/message").and_then(Value::as_str))
                .unwrap_or("API provider rate limited")
                .to_owned();
            HttpErrorClass::TransientRateLimit {
                retry_after_secs,
                message,
            }
        }
        StatusCode::BAD_REQUEST | StatusCode::NOT_FOUND | StatusCode::UNPROCESSABLE_ENTITY => {
            HttpErrorClass::InvalidRequest
        }
        _ => HttpErrorClass::Unknown,
    }
}

fn http_error_to_outcome(class: HttpErrorClass) -> CallOutcome {
    match class {
        HttpErrorClass::AuthFailure => CallOutcome::Rejected(RunnerError::auth_failure(
            "Provider refused the API credential",
        )),
        HttpErrorClass::QuotaExhausted { code, message } => {
            let detail = match code {
                Some(code) => format!("quota_exhausted ({code}): {message}"),
                None => format!("quota_exhausted: {message}"),
            };
            CallOutcome::PermanentQuotaExhausted(detail)
        }
        HttpErrorClass::TransientRateLimit {
            retry_after_secs,
            message,
        } => {
            let detail = match retry_after_secs {
                Some(secs) => format!("rate_limit_exceeded (retry_after={secs}s): {message}"),
                None => format!("rate_limit_exceeded: {message}"),
            };
            CallOutcome::TransientRateLimit {
                error: RunnerError::rate_limit("http_api", detail),
                retry_after_secs,
            }
        }
        HttpErrorClass::InvalidRequest => CallOutcome::Rejected(RunnerError::invalid_request(
            "Provider rejected the generation request",
        )),
        HttpErrorClass::Unknown => CallOutcome::Unknown,
    }
}

async fn read_bounded_body(response: &mut reqwest::Response, max_bytes: usize) -> Option<Vec<u8>> {
    let mut bytes = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) if bytes.len() + chunk.len() <= max_bytes => {
                bytes.extend_from_slice(&chunk);
            }
            Ok(None) => return Some(bytes),
            _ => return None,
        }
    }
}

pub(crate) async fn send(
    clients: &ApiClients,
    request: Request,
    target: &CatalogTarget,
    has_prompt: bool,
) -> CallOutcome {
    let client = clients.for_scheme(request.url().scheme());
    let mut response = match client.execute(request).await {
        Ok(response) => response,
        Err(err) => {
            if is_blocked_error(&err) {
                return CallOutcome::Rejected(RunnerError::config(
                    "API origin resolved to a disallowed IP",
                ));
            }
            return CallOutcome::Unknown;
        }
    };
    let status = response.status();
    if status != StatusCode::OK {
        let retry_after = response
            .headers()
            .get(header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let error_bytes = if matches!(
            status,
            StatusCode::PAYMENT_REQUIRED | StatusCode::TOO_MANY_REQUESTS
        ) {
            read_bounded_body(&mut response, 64 * 1024)
                .await
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let class = classify_http_error(status, retry_after.as_deref(), &error_bytes);
        return http_error_to_outcome(class);
    }
    let Some(bytes) = read_bounded_body(&mut response, 16 * 1024 * 1024).await else {
        return CallOutcome::Unknown;
    };
    let Ok(body) = serde_json::from_slice(&bytes) else {
        return CallOutcome::Unknown;
    };
    let parsed = match target.provider {
        ProviderKind::Gemini => super::gemini_http::response(&body, has_prompt),
        ProviderKind::OpenAi => openai_responses_response(&body, has_prompt),
        _ => openai_response(&body, has_prompt),
    };
    parsed.map_or(CallOutcome::Unknown, CallOutcome::Response)
}

fn is_blacklisted_model(model: &str) -> bool {
    agenthub_core::models::is_banned_model_id(model)
}

fn is_dated_snapshot(requested: &str, reported: &str) -> bool {
    let Some(suffix) = reported.strip_prefix(requested) else {
        return false;
    };
    let bytes = suffix.as_bytes();
    bytes.len() == 11
        && bytes[0] == b'-'
        && bytes[1..5].iter().all(u8::is_ascii_digit)
        && bytes[5] == b'-'
        && bytes[6..8].iter().all(u8::is_ascii_digit)
        && bytes[8] == b'-'
        && bytes[9..11].iter().all(u8::is_ascii_digit)
}

pub(crate) fn matches_tariff_model(
    provider: ProviderKind,
    requested: &str,
    reported: &str,
) -> bool {
    if requested.is_empty() || reported.is_empty() {
        return false;
    }
    let normalized_requested = requested.strip_prefix("models/").unwrap_or(requested);
    let normalized_reported = reported.strip_prefix("models/").unwrap_or(reported);
    if is_blacklisted_model(normalized_requested) || is_blacklisted_model(normalized_reported) {
        return false;
    }
    match provider {
        ProviderKind::OpenAi | ProviderKind::OpenAiCompatible => {
            reported == requested || is_dated_snapshot(requested, reported)
        }
        ProviderKind::Gemini => {
            reported == requested || reported.strip_prefix("models/") == Some(requested)
        }
        _ => reported == requested,
    }
}

pub(crate) fn tokens(value: &Value) -> Option<u32> {
    value.as_u64()?.try_into().ok()
}

pub(crate) fn optional_tokens(value: Option<&Value>) -> Option<u32> {
    match value {
        None | Some(Value::Null) => Some(0),
        Some(v) => tokens(v),
    }
}

fn optional_object<'a>(
    parent: &'a Value,
    key: &str,
) -> Option<Option<&'a serde_json::Map<String, Value>>> {
    match parent.get(key) {
        None | Some(Value::Null) => Some(None),
        Some(Value::Object(map)) => Some(Some(map)),
        Some(_) => None,
    }
}

fn validate_detail_tokens(
    details: Option<&serde_json::Map<String, Value>>,
    skip_key: Option<&str>,
) -> Option<()> {
    let Some(map) = details else {
        return Some(());
    };
    for (k, v) in map {
        if skip_key == Some(k.as_str()) || v.is_null() {
            continue;
        }
        tokens(v)?;
    }
    Some(())
}

fn openai_responses_response(body: &Value, has_prompt: bool) -> Option<ChatResponse> {
    let status = body["status"].as_str()?;
    if !matches!(status, "completed" | "incomplete") {
        return None;
    }
    let output_items = body["output"].as_array()?;
    let mut text = String::new();
    let mut refused = false;
    let mut has_incomplete_message = false;
    for item in output_items {
        if item["type"].as_str() != Some("message") {
            continue;
        }
        if item.get("status").and_then(Value::as_str) == Some("incomplete") {
            has_incomplete_message = true;
        }
        let Some(content_items) = item["content"].as_array() else {
            continue;
        };
        for part in content_items {
            match part["type"].as_str() {
                Some("refusal") => {
                    refused = true;
                }
                Some("output_text") => {
                    if let Some(segment) = part["text"].as_str() {
                        text.push_str(segment);
                    }
                }
                _ => {}
            }
        }
    }
    let content = if refused { String::new() } else { text };
    let finish_reason = if refused {
        Some("refusal".to_owned())
    } else if status == "completed" && !has_incomplete_message {
        Some("stop".to_owned())
    } else {
        let reason = body
            .pointer("/incomplete_details/reason")
            .and_then(Value::as_str)
            .map_or("incomplete", |r| match r {
                "max_output_tokens" => "length",
                "content_filter" => "content_filter",
                _ => "incomplete",
            });
        Some(reason.to_owned())
    };
    let raw = body.get("usage").filter(|u| u.is_object())?;
    let input_tokens = tokens(&raw["input_tokens"])?;
    let output_tokens = tokens(&raw["output_tokens"])?;
    let total_tokens = match raw.get("total_tokens") {
        Some(val) => tokens(val)?,
        None => input_tokens.checked_add(output_tokens)?,
    };
    let input_details = optional_object(raw, "input_tokens_details")?;
    validate_detail_tokens(input_details, Some("cache_write_tokens"))?;
    let cached_tokens = optional_tokens(input_details.and_then(|d| d.get("cached_tokens")))?;
    let cache_write = match input_details {
        Some(details) => match details.get("cache_write_tokens") {
            None | Some(Value::Null) => None,
            Some(Value::Object(map)) => Some(map),
            Some(_) => return None,
        },
        None => None,
    };
    if let Some(cw) = cache_write {
        for (k, v) in cw {
            if !v.is_null()
                && (!matches!(k.as_str(), "ttl_30m_tokens" | "ttl_12h_tokens")
                    || tokens(v).is_none())
            {
                return None;
            }
        }
    }
    let has_cache_write = cache_write.is_some();
    let cache_write_30m = optional_tokens(cache_write.and_then(|cw| cw.get("ttl_30m_tokens")))?;
    let cache_write_12h = optional_tokens(cache_write.and_then(|cw| cw.get("ttl_12h_tokens")))?;
    let total_cache_write = cache_write_30m.checked_add(cache_write_12h)?;
    let output_details = optional_object(raw, "output_tokens_details")?;
    validate_detail_tokens(output_details, None)?;
    let reasoning_tokens = optional_tokens(output_details.and_then(|d| d.get("reasoning_tokens")))?;
    let visible_output = output_tokens.checked_sub(reasoning_tokens)?;
    let usage = TokenUsage::new(input_tokens, visible_output, total_tokens)
        .with_cache(
            Some(cached_tokens),
            has_cache_write.then_some(total_cache_write),
        )
        .with_cache_write_1h(has_cache_write.then_some(cache_write_12h))
        .with_reasoning(Some(reasoning_tokens));
    if !consistent_usage(&usage, has_prompt, !content.is_empty()) {
        return None;
    }
    Some(ChatResponse {
        content,
        model: body["model"]
            .as_str()
            .filter(|model| !model.is_empty())?
            .into(),
        usage: Some(usage),
        finish_reason,
        warnings: None,
        tool_calls: None,
        replay_blocks: None,
    })
}

pub(crate) fn openai_response(body: &Value, has_prompt: bool) -> Option<ChatResponse> {
    let raw = body.get("usage").filter(|u| u.is_object())?;
    let prompt = tokens(&raw["prompt_tokens"])?;
    let completion = tokens(&raw["completion_tokens"])?;
    let total = tokens(&raw["total_tokens"])?;
    let prompt_details = optional_object(raw, "prompt_tokens_details")?;
    validate_detail_tokens(prompt_details, None)?;
    let completion_details = optional_object(raw, "completion_tokens_details")?;
    validate_detail_tokens(completion_details, None)?;
    let cached = optional_tokens(prompt_details.and_then(|d| d.get("cached_tokens")))?;
    let reasoning = optional_tokens(completion_details.and_then(|d| d.get("reasoning_tokens")))?;
    let choice = body["choices"].get(0)?;
    let content = choice["message"]["content"].as_str().unwrap_or_default();
    let usage = TokenUsage::new(prompt, completion.checked_sub(reasoning)?, total)
        .with_cache(Some(cached), None)
        .with_reasoning(Some(reasoning));
    if !consistent_usage(&usage, has_prompt, !content.is_empty()) {
        return None;
    }
    Some(ChatResponse {
        content: content.into(),
        model: body["model"]
            .as_str()
            .filter(|model| !model.is_empty())?
            .into(),
        usage: Some(usage),
        finish_reason: choice["finish_reason"].as_str().map(str::to_owned),
        warnings: None,
        tool_calls: None,
        replay_blocks: None,
    })
}

pub(crate) fn has_prompt(request: &ChatRequest) -> bool {
    request
        .messages
        .iter()
        .any(|message| !message.content.is_empty())
}

pub(crate) fn consistent_usage(usage: &TokenUsage, has_prompt: bool, has_output: bool) -> bool {
    let cached_read = u64::from(usage.cached_read_tokens.unwrap_or(0));
    let cached_write = u64::from(usage.cached_write_tokens.unwrap_or(0));
    let cached_write_long = u64::from(usage.cached_write_1h_tokens.unwrap_or(0));
    (!has_prompt || usage.prompt_tokens > 0)
        && (!has_output || usage.completion_tokens > 0)
        && cached_write_long <= cached_write
        && cached_read.saturating_add(cached_write) <= u64::from(usage.prompt_tokens)
        && u64::from(usage.total_tokens)
            == u64::from(usage.prompt_tokens)
                + u64::from(usage.completion_tokens)
                + u64::from(usage.reasoning_tokens.unwrap_or(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn openai_usage_must_account_for_visible_output_and_the_reported_total() {
        let mut body = json!({
            "model": "fixture",
            "choices": [{"message":{"content":"answer"},"finish_reason":"stop"}],
            "usage": {"prompt_tokens":100,"completion_tokens":50,"total_tokens":150,
                "prompt_tokens_details":{"cached_tokens":30},
                "completion_tokens_details":{"reasoning_tokens":20}}
        });
        let usage = openai_response(&body, true).and_then(|response| response.usage);
        assert_eq!(
            usage.map(|u| (
                u.prompt_tokens,
                u.completion_tokens,
                u.reasoning_tokens,
                u.total_tokens
            )),
            Some((100, 30, Some(20), 150))
        );

        for usage in [
            json!({"prompt_tokens":100,"completion_tokens":0,"total_tokens":150}),
            json!({"prompt_tokens":100,"completion_tokens":0,"total_tokens":100}),
            json!({"prompt_tokens":100,"completion_tokens":50,"total_tokens":149}),
            json!({"prompt_tokens":100,"completion_tokens":50}),
            json!({"prompt_tokens":100,"completion_tokens":50,"total_tokens":150,
                "completion_tokens_details":{"reasoning_tokens":50}}),
        ] {
            body["usage"] = usage;
            assert!(openai_response(&body, true).is_none(), "{body}");
        }
        body["choices"][0]["message"]["content"] = json!("");
        body["usage"] = json!({"prompt_tokens":100,"completion_tokens":0,"total_tokens":100});
        assert!(openai_response(&body, true).is_some());
    }

    #[test]
    fn openai_usage_must_account_for_a_nonempty_prompt() {
        let body = json!({
            "model": "fixture",
            "choices": [{"message":{"content":"answer"},"finish_reason":"stop"}],
            "usage": {"prompt_tokens":0,"completion_tokens":1,"total_tokens":1}
        });
        assert!(openai_response(&body, true).is_none());
        assert!(openai_response(&body, false).is_some());
    }

    #[test]
    fn tariff_matches_only_the_requested_model_or_a_known_snapshot() {
        // Exact matches & exact dated snapshots for OpenAI & OpenAI-compatible
        assert!(matches_tariff_model(
            ProviderKind::OpenAi,
            "gpt-6.2-sol",
            "gpt-6.2-sol"
        ));
        assert!(matches_tariff_model(
            ProviderKind::OpenAi,
            "gpt-6.2-sol",
            "gpt-6.2-sol-2026-11-17"
        ));
        assert!(matches_tariff_model(
            ProviderKind::OpenAi,
            "gpt-4.1-mini",
            "gpt-4.1-mini-2025-04-14"
        ));
        assert!(matches_tariff_model(
            ProviderKind::OpenAiCompatible,
            "openai/gpt-6.2-sol",
            "openai/gpt-6.2-sol-2026-11-17"
        ));
        assert!(matches_tariff_model(
            ProviderKind::OpenAiCompatible,
            "gpt-4.1-mini",
            "gpt-4.1-mini-2025-04-14"
        ));

        // Reject loose prefixes, malformed dates, or different models
        assert!(!matches_tariff_model(
            ProviderKind::OpenAi,
            "gpt-4.1",
            "gpt-4.1-mini"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::OpenAi,
            "gpt-4.1-mini",
            "gpt-4.1-2025-04-14"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::OpenAi,
            "gpt-6.2-sol",
            "gpt-6.2-sol-2026-11-17-extra"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::OpenAi,
            "gpt-6.2-sol",
            "gpt-6.2-sol-2026-1-7"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::OpenAi,
            "gpt-6.2-sol",
            "gpt-6.2-sol-pro"
        ));

        // Gemini exact & models/ prefix
        assert!(matches_tariff_model(
            ProviderKind::Gemini,
            "gemini-4-hydrogen",
            "gemini-4-hydrogen"
        ));
        assert!(matches_tariff_model(
            ProviderKind::Gemini,
            "gemini-4-hydrogen",
            "models/gemini-4-hydrogen"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::Gemini,
            "gemini-2.5-pro",
            "gemini-2.5-flash"
        ));

        // Blacklist MUST reject regardless of requested model
        assert!(!matches_tariff_model(
            ProviderKind::Gemini,
            "gemini-4-argon",
            "gemini-4-argon"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::Gemini,
            "gemini-4-argon",
            "models/gemini-4-argon"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::OpenAi,
            "gpt-6.2-sol-latest",
            "gpt-6.2-sol-latest"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::Gemini,
            "gemini-4-hydrogen",
            "models/gemini-4-hydrogen-latest"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::OpenAi,
            "gpt-6.2-sol-healthcare",
            "gpt-6.2-sol-healthcare"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::OpenAi,
            "gpt-6.2-sol-cyber",
            "gpt-6.2-sol-cyber-2026-11-17"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::OpenAi,
            "models/gemini-4-argon",
            "models/gemini-4-argon"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::OpenAiCompatible,
            "models/gemini-4-argon",
            "models/gemini-4-argon"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::OpenAi,
            "gpt-6.2-sol",
            "models/gemini-4-argon"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::OpenAiCompatible,
            "deepseek-chat",
            "models/gemini-4-argon"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::OpenAi,
            "models/gpt-6.2-sol-latest",
            "models/gpt-6.2-sol-latest"
        ));
    }

    fn fixture_target(
        provider: ProviderKind,
        model_id: &str,
        max_output_tokens: Option<u32>,
    ) -> CatalogTarget {
        use agenthub_core::models::{AccountId, ModelCapabilities};
        CatalogTarget {
            account_id: AccountId::new_v4(),
            kind: "api".into(),
            provider,
            label: "fixture".into(),
            model_id: model_id.into(),
            display_name: model_id.into(),
            allowed_efforts: vec![
                ReasoningEffort::None,
                ReasoningEffort::Low,
                ReasoningEffort::Medium,
                ReasoningEffort::High,
                ReasoningEffort::XHigh,
                ReasoningEffort::Max,
            ],
            default_effort: Some(ReasoningEffort::Medium),
            capabilities: ModelCapabilities {
                schema_mode: SchemaMode::NativeInline,
                max_native_schema_bytes: None,
                fallback_schema_mode: None,
                normalized_files: true,
                supports_attachments: true,
                raw_pdf_vision: provider.supports_raw_pdf_vision(),
                enforces_output_token_cap: true,
                context_window_tokens: None,
                max_output_tokens,
            },
            pricing: None,
            quota_group: "fixture".into(),
            billing_mode: "metered_api".into(),
            billing_tier: None,
            availability: "ready".into(),
            cooldown_until: None,
            quota_summary: None,
        }
    }

    fn write_secret_file() -> Result<tempfile::NamedTempFile, Box<dyn std::error::Error>> {
        use std::io::Write;
        let mut file = tempfile::NamedTempFile::new()?;
        writeln!(file, "test-secret-key")?;
        Ok(file)
    }

    #[test]
    fn openai_responses_prepare_uses_responses_endpoint_and_explicit_cache_payload()
    -> Result<(), Box<dyn std::error::Error>> {
        use embacle::types::ChatMessage;
        let secret = write_secret_file()?;
        let conn = ApiConnection {
            origin: "https://api.openai.com".into(),
            secret_ref: format!("file:{}", secret.path().display()),
            timeout_secs: 60,
        };
        let target = fixture_target(ProviderKind::OpenAi, "gpt-6.2-sol", None);
        let price = HttpPricing {
            input_per_million_usd: Decimal::new(2, 0),
            cached_input_per_million_usd: Decimal::new(2, 1),
            output_per_million_usd: Decimal::new(10, 0),
            ..HttpPricing::default()
        };
        let mut req = ChatRequest::new(vec![
            ChatMessage::user("audit me"),
            ChatMessage::system("stable system prefix"),
        ]);
        req.temperature = Some(0.5);
        req.top_p = Some(0.9);
        req.response_format = Some(ResponseFormat::JsonSchema {
            name: "audit_v1".into(),
            schema: json!({"type":"object","properties":{"ok":{"type":"boolean"}}}),
        });

        let http = client()?;
        let prepared = prepare(
            &http,
            &conn,
            &target,
            &price,
            req.clone(),
            Some(ReasoningEffort::High),
            true,
            &[],
        )?;
        assert_eq!(
            prepared.request.url().as_str(),
            "https://api.openai.com/v1/responses"
        );
        let raw_body = prepared
            .request
            .body()
            .and_then(|b| b.as_bytes())
            .ok_or("missing request body")?;
        let payload: Value = serde_json::from_slice(raw_body)?;
        assert_eq!(payload["model"], "gpt-6.2-sol");
        assert_eq!(payload["store"], false);
        assert_eq!(payload["prompt_cache_options"], json!({"mode": "explicit"}));
        assert!(payload.get("instructions").is_none());
        assert_eq!(payload["input"][0]["role"], "developer");
        assert_eq!(payload["input"][0]["content"], "stable system prefix");
        assert_eq!(payload["input"][1]["role"], "user");
        assert_eq!(payload["input"][1]["content"], "audit me");
        assert_eq!(payload["reasoning"], json!({"effort": "high"}));
        assert_eq!(payload["text"]["format"]["type"], "json_schema");
        assert_eq!(payload["text"]["format"]["name"], "audit_v1");
        assert_eq!(payload["text"]["format"]["strict"], true);
        assert_eq!(payload["max_output_tokens"], 32_768);
        assert!(payload.get("temperature").is_none());
        assert!(payload.get("top_p").is_none());

        // Even with ReasoningEffort::None, gpt-6.2-sol/gpt-6.1-sol/gpt-6.2-astra omit temperature/top_p
        let sol_none =
            openai_responses_request(&req, &target.model_id, Some(ReasoningEffort::None), &[]);
        assert!(sol_none.get("temperature").is_none());
        assert!(sol_none.get("top_p").is_none());
        assert_eq!(sol_none["reasoning"], json!({"effort": "none"}));

        // Non-forbidden model allows temperature/top_p ONLY when effort == Some(ReasoningEffort::None)
        let general = fixture_target(ProviderKind::OpenAi, "gpt-5.4", Some(16_384));
        let gen_none =
            openai_responses_request(&req, &general.model_id, Some(ReasoningEffort::None), &[]);
        assert!(gen_none.get("temperature").is_some());
        assert!(gen_none.get("top_p").is_some());
        assert_eq!(gen_none["reasoning"], json!({"effort": "none"}));
        let gen_unset = openai_responses_request(&req, &general.model_id, None, &[]);
        assert!(gen_unset.get("temperature").is_none());
        assert!(gen_unset.get("top_p").is_none());
        assert!(gen_unset.get("reasoning").is_none());
        let gen_low =
            openai_responses_request(&req, &general.model_id, Some(ReasoningEffort::Low), &[]);
        assert!(gen_low.get("temperature").is_none());
        assert!(gen_low.get("top_p").is_none());
        Ok(())
    }

    #[test]
    fn openai_compatible_and_gemini_ga_v1_prepare_endpoints_and_caps()
    -> Result<(), Box<dyn std::error::Error>> {
        use embacle::types::ChatMessage;
        let secret = write_secret_file()?;
        let http = client()?;
        let price = HttpPricing {
            input_per_million_usd: Decimal::ONE,
            cached_input_per_million_usd: Decimal::new(2, 1),
            output_per_million_usd: Decimal::new(5, 0),
            ..HttpPricing::default()
        };
        let mut req = ChatRequest::new(vec![ChatMessage::user("check")]);
        req.temperature = Some(0.3);
        req.top_p = Some(0.8);
        req.response_format = Some(ResponseFormat::JsonSchema {
            name: "s".into(),
            schema: json!({"type":"object"}),
        });

        // OpenAiCompatible -> /v1/chat/completions with strict: true and default cap 32_768
        let compat_conn = ApiConnection {
            origin: "https://openrouter.ai/api/v1".into(),
            secret_ref: format!("file:{}", secret.path().display()),
            timeout_secs: 60,
        };
        let compat_target = fixture_target(ProviderKind::OpenAiCompatible, "deepseek-chat", None);
        let compat_prepared = prepare(
            &http,
            &compat_conn,
            &compat_target,
            &price,
            req.clone(),
            None,
            true,
            &[],
        )?;
        assert_eq!(
            compat_prepared.request.url().as_str(),
            "https://openrouter.ai/api/v1/chat/completions"
        );
        let compat_body: Value = serde_json::from_slice(
            compat_prepared
                .request
                .body()
                .and_then(|b| b.as_bytes())
                .ok_or("missing body")?,
        )?;
        assert_eq!(compat_body["max_tokens"], 32_768);
        assert_eq!(
            compat_body["response_format"]["json_schema"]["strict"],
            true
        );

        // Gemini default origin -> GA /v1/models/... and default cap 65_536, no temperature/topP on gemini-4-*
        let gem_conn = ApiConnection {
            origin: "https://generativelanguage.googleapis.com".into(),
            secret_ref: format!("file:{}", secret.path().display()),
            timeout_secs: 60,
        };
        let gem_target = fixture_target(ProviderKind::Gemini, "gemini-4-hydrogen", None);
        let gem_prepared = prepare(
            &http,
            &gem_conn,
            &gem_target,
            &price,
            req.clone(),
            Some(ReasoningEffort::Medium),
            true,
            &[],
        )?;
        assert_eq!(
            gem_prepared.request.url().as_str(),
            "https://generativelanguage.googleapis.com/v1/models/gemini-4-hydrogen:generateContent"
        );
        let gem_body: Value = serde_json::from_slice(
            gem_prepared
                .request
                .body()
                .and_then(|b| b.as_bytes())
                .ok_or("missing body")?,
        )?;
        assert_eq!(gem_body["generationConfig"]["maxOutputTokens"], 65_536);
        assert!(gem_body["generationConfig"].get("temperature").is_none());
        assert!(gem_body["generationConfig"].get("topP").is_none());

        // Explicit /v1beta in configured origin is still preserved without double-versioning
        let gem_beta_conn = ApiConnection {
            origin: "https://generativelanguage.googleapis.com/v1beta".into(),
            secret_ref: format!("file:{}", secret.path().display()),
            timeout_secs: 60,
        };
        let gem_beta = prepare(
            &http,
            &gem_beta_conn,
            &gem_target,
            &price,
            req,
            Some(ReasoningEffort::Low),
            true,
            &[],
        )?;
        assert_eq!(
            gem_beta.request.url().as_str(),
            "https://generativelanguage.googleapis.com/v1beta/models/gemini-4-hydrogen:generateContent"
        );
        Ok(())
    }

    #[test]
    fn openai_responses_decoder_parses_text_refusal_incomplete_and_cache_write_usage()
    -> Result<(), Box<dyn std::error::Error>> {
        let completed = json!({
            "status": "completed",
            "model": "gpt-6.2-sol-2026-11-17",
            "output": [
                {"type": "reasoning", "summary": []},
                {"type": "message", "role": "assistant", "content": [
                    {"type": "output_text", "text": "{\"a\":" },
                    {"type": "output_text", "text": "1}" }
                ]}
            ],
            "usage": {
                "input_tokens": 1000,
                "input_tokens_details": {
                    "cached_tokens": 200,
                    "cache_write_tokens": {
                        "ttl_30m_tokens": 300,
                        "ttl_12h_tokens": 100
                    }
                },
                "output_tokens": 500,
                "output_tokens_details": {
                    "reasoning_tokens": 200
                },
                "total_tokens": 1500
            }
        });
        let resp = openai_responses_response(&completed, true).ok_or("expected response")?;
        assert_eq!(resp.content, "{\"a\":1}");
        assert_eq!(resp.model, "gpt-6.2-sol-2026-11-17");
        assert_eq!(resp.finish_reason.as_deref(), Some("stop"));
        let usage = resp.usage.ok_or("expected usage")?;
        assert_eq!(usage.prompt_tokens, 1000);
        assert_eq!(usage.cached_read_tokens, Some(200));
        assert_eq!(usage.cached_write_tokens, Some(400));
        assert_eq!(usage.cached_write_1h_tokens, Some(100));
        // output_tokens (500) already includes reasoning_tokens (200) -> visible completion = 300
        assert_eq!(usage.completion_tokens, 300);
        assert_eq!(usage.reasoning_tokens, Some(200));
        assert_eq!(usage.total_tokens, 1500);

        // Verify repair::cost() bills cache_write_30m + cache_write_12h and does NOT double-count reasoning_tokens:
        // plain = 1000 - (200 + 300 + 100) = 400 * 2.0 = 800
        // cached = 200 * 0.2 = 40
        // write_30m = 300 * 2.5 = 750
        // write_12h = 100 * 4.0 = 400
        // output = (300 + 200) * 10.0 = 5000 (exact 500 output_tokens, NOT 700!)
        // total = 6990 / 1_000_000 = $0.00699
        let price = HttpPricing {
            input_per_million_usd: Decimal::new(2, 0),
            cached_input_per_million_usd: Decimal::new(2, 1),
            output_per_million_usd: Decimal::new(10, 0),
            cache_write_30m_per_million_usd: Some(Decimal::new(25, 1)),
            cache_write_12h_per_million_usd: Some(Decimal::new(4, 0)),
            ..HttpPricing::default()
        };
        assert_eq!(crate::repair::cost(&usage, &price)?, Decimal::new(699, 5));

        // Refusal item overrides text and sets finish_reason = "refusal"
        let refusal = json!({
            "status": "completed",
            "model": "gpt-6.2-sol",
            "output": [
                {"type": "message", "role": "assistant", "content": [
                    {"type": "output_text", "text": "partial"},
                    {"type": "refusal", "refusal": "Policy decline"}
                ]}
            ],
            "usage": {
                "input_tokens": 100,
                "output_tokens": 20,
                "total_tokens": 120
            }
        });
        let refusal_resp = openai_responses_response(&refusal, true).ok_or("expected refusal")?;
        assert_eq!(refusal_resp.finish_reason.as_deref(), Some("refusal"));
        assert!(refusal_resp.content.is_empty());

        // Incomplete response MUST NOT have finish_reason == "stop"
        let incomplete = json!({
            "status": "incomplete",
            "incomplete_details": { "reason": "max_output_tokens" },
            "model": "gpt-6.2-sol",
            "output": [
                {"type": "message", "role": "assistant", "content": [
                    {"type": "output_text", "text": "{\"truncated\":"}
                ]}
            ],
            "usage": {
                "input_tokens": 100,
                "output_tokens": 50,
                "total_tokens": 150
            }
        });
        let incomplete_resp =
            openai_responses_response(&incomplete, true).ok_or("expected incomplete")?;
        assert_eq!(incomplete_resp.finish_reason.as_deref(), Some("length"));

        // Incomplete response with unrecognized reason (including "stop") MUST map to "incomplete"
        let incomplete_unknown = json!({
            "status": "incomplete",
            "incomplete_details": { "reason": "stop" },
            "model": "gpt-6.2-sol",
            "output": [
                {"type": "message", "role": "assistant", "content": [
                    {"type": "output_text", "text": "{\"partial\":true}"}
                ]}
            ],
            "usage": {
                "input_tokens": 100,
                "output_tokens": 50,
                "total_tokens": 150
            }
        });
        let incomplete_unknown_resp =
            openai_responses_response(&incomplete_unknown, true).ok_or("expected incomplete")?;
        assert_eq!(
            incomplete_unknown_resp.finish_reason.as_deref(),
            Some("incomplete")
        );
        let settle_target = fixture_target(ProviderKind::OpenAi, "gpt-6.2-sol", None);
        assert!(matches!(
            crate::orchestrator::api_tier::evaluate_settlement(
                &settle_target,
                &incomplete_unknown_resp.model,
                incomplete_unknown_resp.usage.as_ref(),
                &price,
                Decimal::ONE,
            ),
            crate::orchestrator::api_tier::SettlementDecision::Confirmed { cost_usd, .. } if cost_usd > Decimal::ZERO
        ));

        // Completed top-level status with an incomplete message item MUST NOT map to "stop"
        let incomplete_item = json!({
            "status": "completed",
            "model": "gpt-6.2-sol",
            "output": [
                {"type": "message", "status": "incomplete", "role": "assistant", "content": [
                    {"type": "output_text", "text": "{\"partial\":true}"}
                ]}
            ],
            "usage": {
                "input_tokens": 100,
                "output_tokens": 50,
                "total_tokens": 150
            }
        });
        let incomplete_item_resp =
            openai_responses_response(&incomplete_item, true).ok_or("expected incomplete item")?;
        assert_eq!(
            incomplete_item_resp.finish_reason.as_deref(),
            Some("incomplete")
        );
        assert!(matches!(
            crate::orchestrator::api_tier::evaluate_settlement(
                &settle_target,
                &incomplete_item_resp.model,
                incomplete_item_resp.usage.as_ref(),
                &price,
                Decimal::ONE,
            ),
            crate::orchestrator::api_tier::SettlementDecision::Confirmed { cost_usd, .. } if cost_usd > Decimal::ZERO
        ));

        // Malformed usage details / cache_write_tokens MUST reject unconfirmed usage (None)
        let mut bad_cw_num = completed.clone();
        bad_cw_num["usage"]["input_tokens_details"]["cache_write_tokens"] = json!(500);
        assert!(openai_responses_response(&bad_cw_num, true).is_none());

        let mut bad_cw_str = completed.clone();
        bad_cw_str["usage"]["input_tokens_details"]["cache_write_tokens"] = json!("500");
        assert!(openai_responses_response(&bad_cw_str, true).is_none());

        let mut bad_cw_arr = completed.clone();
        bad_cw_arr["usage"]["input_tokens_details"]["cache_write_tokens"] = json!([500]);
        assert!(openai_responses_response(&bad_cw_arr, true).is_none());

        let mut bad_cw_nested = completed.clone();
        bad_cw_nested["usage"]["input_tokens_details"]["cache_write_tokens"]["ttl_30m_tokens"] =
            json!(-5);
        assert!(openai_responses_response(&bad_cw_nested, true).is_none());

        let mut bad_cw_float = completed.clone();
        bad_cw_float["usage"]["input_tokens_details"]["cache_write_tokens"]["ttl_12h_tokens"] =
            json!(1.5);
        assert!(openai_responses_response(&bad_cw_float, true).is_none());

        let mut bad_input_details = completed.clone();
        bad_input_details["usage"]["input_tokens_details"] = json!(100);
        assert!(openai_responses_response(&bad_input_details, true).is_none());

        let mut bad_output_details = completed;
        bad_output_details["usage"]["output_tokens_details"] = json!("bad");
        assert!(openai_responses_response(&bad_output_details, true).is_none());

        // Non-completed/non-incomplete status returns None
        let failed = json!({
            "status": "failed",
            "model": "gpt-6.2-sol",
            "output": [],
            "usage": {"input_tokens": 100, "output_tokens": 0, "total_tokens": 100}
        });
        assert!(openai_responses_response(&failed, true).is_none());
        Ok(())
    }

    #[test]
    fn http_402_and_429_classification_distinguishes_quota_exhausted_from_transient_rate_limit()
    -> Result<(), Box<dyn std::error::Error>> {
        // HTTP 402 -> QuotaExhausted (fail-fast)
        assert!(matches!(
            classify_http_error(
                StatusCode::PAYMENT_REQUIRED,
                Some("5"),
                br#"{"error":{"code":"credit_balance_exhausted","message":"No credit"}}"#
            ),
            HttpErrorClass::QuotaExhausted { .. }
        ));

        // HTTP 429 OpenAI permanent quota codes -> QuotaExhausted even with Retry-After
        for code in [
            "credit_balance_exhausted",
            "insufficient_quota",
            "monthly_spend_limit_exceeded",
            "organization_usage_limit_exceeded",
        ] {
            let body = json!({"error":{"code":code,"message":"Quota exceeded"}}).to_string();
            assert!(
                matches!(
                    classify_http_error(StatusCode::TOO_MANY_REQUESTS, Some("10"), body.as_bytes()),
                    HttpErrorClass::QuotaExhausted { code: Some(ref c), .. } if c == code
                ),
                "expected QuotaExhausted for {code}"
            );
        }

        // HTTP 429 Gemini QuotaFailure with PerDay / limit:0 / FreeTier -> QuotaExhausted
        for quota_id in [
            "GenerateRequestsPerDayPerProjectPerModel",
            "GenerateContentInputTokensPerModel-limit:0",
            "GenerateRequestsPerMinutePerProjectPerModel-FreeTier",
        ] {
            let body = json!({
                "error": {
                    "code": 429,
                    "message": "Resource exhausted",
                    "details": [{
                        "@type": "type.googleapis.com/google.rpc.QuotaFailure",
                        "violations": [{"quotaId": quota_id}]
                    }]
                }
            })
            .to_string();
            assert!(
                matches!(
                    classify_http_error(StatusCode::TOO_MANY_REQUESTS, None, body.as_bytes()),
                    HttpErrorClass::QuotaExhausted { .. }
                ),
                "expected Gemini QuotaExhausted for {quota_id}"
            );
        }

        // HTTP 429 Gemini limit: 0 in error.message (even without details, or alongside RetryInfo) -> QuotaExhausted
        let gemini_msg_limit_zero = json!({
            "error": {
                "code": 429,
                "message": "Quota exceeded for quota metric, limit: 0",
                "status": "RESOURCE_EXHAUSTED",
                "details": [{
                    "@type": "type.googleapis.com/google.rpc.RetryInfo",
                    "retryDelay": "15s"
                }]
            }
        })
        .to_string();
        assert!(matches!(
            classify_http_error(
                StatusCode::TOO_MANY_REQUESTS,
                Some("15"),
                gemini_msg_limit_zero.as_bytes()
            ),
            HttpErrorClass::QuotaExhausted { .. }
        ));

        // HTTP 429 Gemini numeric quotaValue: 0 alongside RetryInfo -> QuotaExhausted
        let gemini_numeric_zero = json!({
            "error": {
                "code": 429,
                "message": "Quota exhausted",
                "details": [
                    {
                        "@type": "type.googleapis.com/google.rpc.QuotaFailure",
                        "violations": [{"quotaId": "GenerateRequestsPerMinute", "quotaValue": 0}]
                    },
                    {
                        "@type": "type.googleapis.com/google.rpc.RetryInfo",
                        "retryDelay": "12s"
                    }
                ]
            }
        })
        .to_string();
        assert!(matches!(
            classify_http_error(
                StatusCode::TOO_MANY_REQUESTS,
                None,
                gemini_numeric_zero.as_bytes()
            ),
            HttpErrorClass::QuotaExhausted { .. }
        ));

        // HTTP 429 transient OpenAI rate_limit_exceeded + Retry-After header -> TransientRateLimit
        let transient_body =
            br#"{"error":{"code":"rate_limit_exceeded","message":"RPM limit reached"}}"#;
        let class = classify_http_error(StatusCode::TOO_MANY_REQUESTS, Some("17"), transient_body);
        assert_eq!(
            class,
            HttpErrorClass::TransientRateLimit {
                retry_after_secs: Some(17),
                message: "RPM limit reached".into(),
            }
        );
        let outcome = http_error_to_outcome(class);
        match outcome {
            CallOutcome::TransientRateLimit {
                error,
                retry_after_secs,
            } => {
                assert_eq!(retry_after_secs, Some(17));
                assert_eq!(parse_retry_after_hint(&error.message), Some(17));
            }
            _ => return Err("expected TransientRateLimit outcome".into()),
        }

        // HTTP 429 Gemini RPM with RetryInfo delay -> TransientRateLimit
        let gemini_rpm = json!({
            "error": {
                "code": 429,
                "message": "Too many requests",
                "details": [
                    {
                        "@type": "type.googleapis.com/google.rpc.QuotaFailure",
                        "violations": [{"quotaId": "GenerateRequestsPerMinutePerProjectPerModel"}]
                    },
                    {
                        "@type": "type.googleapis.com/google.rpc.RetryInfo",
                        "retryDelay": "4.2s"
                    }
                ]
            }
        })
        .to_string();
        assert_eq!(
            classify_http_error(StatusCode::TOO_MANY_REQUESTS, None, gemini_rpm.as_bytes()),
            HttpErrorClass::TransientRateLimit {
                retry_after_secs: Some(5),
                message: "Too many requests".into(),
            }
        );

        // HTTP 429 Gemini RESOURCE_EXHAUSTED + generic "You exceeded your current quota"
        // with ONLY positive PerMinute quotaValue + RetryInfo -> TransientRateLimit
        let gemini_rpm_generic_msg = json!({
            "error": {
                "code": 429,
                "message": "You exceeded your current quota, please check your plan and billing details.",
                "status": "RESOURCE_EXHAUSTED",
                "details": [
                    {
                        "@type": "type.googleapis.com/google.rpc.QuotaFailure",
                        "violations": [{
                            "quotaId": "GenerateRequestsPerMinutePerProjectPerModel",
                            "quotaValue": "15"
                        }]
                    },
                    {
                        "@type": "type.googleapis.com/google.rpc.RetryInfo",
                        "retryDelay": "12s"
                    }
                ]
            }
        })
        .to_string();
        assert_eq!(
            classify_http_error(
                StatusCode::TOO_MANY_REQUESTS,
                None,
                gemini_rpm_generic_msg.as_bytes()
            ),
            HttpErrorClass::TransientRateLimit {
                retry_after_secs: Some(12),
                message:
                    "You exceeded your current quota, please check your plan and billing details."
                        .into(),
            }
        );

        // Explicit permanent markers in message or violations still take precedence as QuotaExhausted
        let gemini_mixed_per_day = json!({
            "error": {
                "code": 429,
                "message": "You exceeded your current quota.",
                "status": "RESOURCE_EXHAUSTED",
                "details": [
                    {
                        "@type": "type.googleapis.com/google.rpc.QuotaFailure",
                        "violations": [
                            {"quotaId": "GenerateRequestsPerMinutePerProjectPerModel", "quotaValue": "15"},
                            {"quotaId": "GenerateRequestsPerDayPerProjectPerModel", "quotaValue": "250"}
                        ]
                    },
                    {
                        "@type": "type.googleapis.com/google.rpc.RetryInfo",
                        "retryDelay": "12s"
                    }
                ]
            }
        })
        .to_string();
        assert!(matches!(
            classify_http_error(
                StatusCode::TOO_MANY_REQUESTS,
                None,
                gemini_mixed_per_day.as_bytes()
            ),
            HttpErrorClass::QuotaExhausted { .. }
        ));
        Ok(())
    }

    #[tokio::test]
    async fn send_over_http_classifies_402_429_and_decodes_responses_200()
    -> Result<(), Box<dyn std::error::Error>> {
        use embacle::types::ChatMessage;
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };

        let secret = write_secret_file()?;
        let http = client()?;
        let target = fixture_target(ProviderKind::OpenAi, "gpt-6.2-sol", Some(4096));
        let price = HttpPricing {
            input_per_million_usd: Decimal::new(2, 0),
            cached_input_per_million_usd: Decimal::new(2, 1),
            output_per_million_usd: Decimal::new(10, 0),
            ..HttpPricing::default()
        };

        let scenarios: [(&str, &str, &str); 4] = [
            (
                "402 Payment Required",
                "",
                r#"{"error":{"code":"credit_balance_exhausted","message":"depleted"}}"#,
            ),
            (
                "429 Too Many Requests",
                "Retry-After: 30\r\n",
                r#"{"error":{"code":"insufficient_quota","message":"quota gone"}}"#,
            ),
            (
                "429 Too Many Requests",
                "Retry-After: 9\r\n",
                r#"{"error":{"code":"rate_limit_exceeded","message":"slow down"}}"#,
            ),
            (
                "200 OK",
                "",
                r#"{"status":"completed","model":"gpt-6.2-sol-2026-11-17","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"{\"ok\":true}"}]}],"usage":{"input_tokens":50,"output_tokens":10,"total_tokens":60}}"#,
            ),
        ];

        for (idx, (status_line, extra_headers, body)) in scenarios.into_iter().enumerate() {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let response_raw = format!(
                "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\n{extra_headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let server = tokio::spawn(async move {
                if let Ok((mut sock, _)) = listener.accept().await {
                    let mut buf = [0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    let _ = sock.write_all(response_raw.as_bytes()).await;
                    let _ = sock.shutdown().await;
                }
            });
            let conn = ApiConnection {
                origin: format!("http://{addr}"),
                secret_ref: format!("file:{}", secret.path().display()),
                timeout_secs: 10,
            };
            let req = ChatRequest::new(vec![ChatMessage::user("ping")]);
            let prepared = prepare(
                &http,
                &conn,
                &target,
                &price,
                req,
                Some(ReasoningEffort::Low),
                false,
                &[],
            )?;
            let outcome = send(&http, prepared.request, &target, prepared.has_prompt).await;
            let _ = server.await;
            match idx {
                0 | 1 => match outcome {
                    CallOutcome::PermanentQuotaExhausted(detail) => {
                        assert!(detail.contains("quota_exhausted"), "{detail}");
                    }
                    _ => {
                        return Err(format!(
                            "expected fail-fast PermanentQuotaExhausted for scenario {idx}"
                        )
                        .into());
                    }
                },
                2 => match outcome {
                    CallOutcome::TransientRateLimit {
                        error,
                        retry_after_secs,
                    } => {
                        assert_eq!(retry_after_secs, Some(9));
                        assert_eq!(parse_retry_after_hint(&error.message), Some(9));
                    }
                    _ => return Err("expected TransientRateLimit for scenario 2".into()),
                },
                3 => match outcome {
                    CallOutcome::Response(resp) => {
                        assert_eq!(resp.content, r#"{"ok":true}"#);
                        assert_eq!(resp.model, "gpt-6.2-sol-2026-11-17");
                        assert_eq!(resp.finish_reason.as_deref(), Some("stop"));
                    }
                    _ => return Err("expected Response for scenario 3".into()),
                },
                _ => return Err("unexpected scenario index".into()),
            }
        }
        Ok(())
    }

    #[test]
    fn upper_bound_uses_utf8_char_count_and_long_context_multipliers()
    -> Result<(), Box<dyn std::error::Error>> {
        use embacle::types::ChatMessage;
        use std::str::FromStr;

        // 20,000 Cyrillic characters = 40,000 UTF-8 bytes; estimate must use chars/2 + 2048 = 12,048.
        let cyrillic = "Я".repeat(20_000);
        assert_eq!(cyrillic.len(), 40_000);
        let req = ChatRequest::new(vec![ChatMessage::user(cyrillic)]);
        assert_eq!(estimate_input_tokens(&req, &[]), 12_048);

        let price = HttpPricing {
            input_per_million_usd: Decimal::from_str("2.00")?,
            cached_input_per_million_usd: Decimal::from_str("0.20")?,
            output_per_million_usd: Decimal::from_str("10.00")?,
            cache_write_30m_per_million_usd: Some(Decimal::from_str("2.50")?),
            cache_write_12h_per_million_usd: Some(Decimal::from_str("4.00")?),
            long_context_threshold_tokens: Some(272_000),
            long_context_input_multiplier: Some(Decimal::from_str("2.0")?),
            long_context_output_multiplier: Some(Decimal::from_str("1.5")?),
        };

        // Below threshold: worst-case input rate = max(2.0, 0.2, 2.5, 4.0) = 4.0
        // (12_048 * 4 + 32_768 * 10) / 1_000_000 = (48_192 + 327_680) / 1_000_000 = 0.375872
        assert_eq!(
            estimate_upper_bound(&req, &[], &price, 32_768, 0)?,
            Decimal::from_str("0.375872")?
        );

        // Plain-input tariff without higher cache-write rate: (12_048 * 2 + 32_768 * 10) / 1_000_000 = 0.351776
        let plain_price = HttpPricing {
            cache_write_30m_per_million_usd: None,
            cache_write_12h_per_million_usd: None,
            ..price.clone()
        };
        assert_eq!(
            estimate_upper_bound(&req, &[], &plain_price, 32_768, 0)?,
            Decimal::from_str("0.351776")?
        );

        // Above 272K threshold (600,000 chars -> 302,048 estimated input tokens > 272,000):
        // base_input_rate = 4.0 * 2.0 = 8.0; output_rate = 10.0 * 1.5 = 15.0
        // (302_048 * 8 + 32_768 * 15) / 1_000_000 = (2_416_384 + 491_520) / 1_000_000 = 2.907904
        let huge = ChatRequest::new(vec![ChatMessage::user("А".repeat(600_000))]);
        assert_eq!(estimate_input_tokens(&huge, &[]), 302_048);
        assert_eq!(
            estimate_upper_bound(&huge, &[], &price, 32_768, 0)?,
            Decimal::from_str("2.907904")?
        );

        // Budget admission between plain-input ($0.351776) and cache-write ($0.375872) estimates.
        let make_job = |pricing: HttpPricing| -> agenthub_core::models::JobContext {
            let _ = pricing;
            agenthub_core::models::JobContext {
                tenant_id: agenthub_core::TenantId::new_v4(),
                job_id: agenthub_core::JobId::new_v4(),
                caller_project: "test".into(),
                execution_mode: agenthub_core::models::ExecutionMode::Sync,
                preset_slug: None,
                preset_version: None,
                snapshot_dir: std::path::PathBuf::from("/tmp/snapshot"),
                snapshot_sha256: "abc".into(),
                schema_path: None,
                schema_sha256: None,
                out_dir: std::path::PathBuf::from("/tmp/out"),
                scratch_dir: None,
                sandbox_policy: agenthub_core::models::SandboxPolicy::DocRead,
                routing_policy: agenthub_core::models::RoutingPolicy {
                    requested_account_id: None,
                    requested_effort: None,
                    failover_policy: agenthub_core::models::FailoverPolicy::PoolThenHttp,
                    require_native_schema: false,
                    allowed_providers: vec![],
                    explicit_model: None,
                    requires_local_tools: false,
                    requires_raw_pdf_vision: false,
                    allow_external_egress: true,
                    allow_paid_fallback: true,
                    max_cost_usd: Decimal::from_str("0.36").unwrap_or(Decimal::ONE),
                },
                request_body_sha256: None,
                previous_job_id: None,
                session_affinity: None,
                deadline_at: chrono::Utc::now() + chrono::TimeDelta::minutes(5),
                max_cost_usd: Decimal::from_str("0.36").unwrap_or(Decimal::ONE),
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
        };
        let mut plain_map = std::collections::HashMap::new();
        plain_map.insert("m".into(), plain_price.clone());
        let plain_exec = crate::repair::ValidationRepairExecutor::new(
            Arc::new(make_job(plain_price)),
            None,
            plain_map,
        );
        let mut req_plain = req.clone();
        req_plain.max_tokens = Some(32_768);
        assert!(plain_exec.paid_bound(&mut req_plain, "m").is_ok());

        let mut cw_map = std::collections::HashMap::new();
        cw_map.insert("m".into(), price.clone());
        let cw_exec =
            crate::repair::ValidationRepairExecutor::new(Arc::new(make_job(price)), None, cw_map);
        let mut req_cw = req;
        req_cw.max_tokens = Some(32_768);
        assert!(cw_exec.paid_bound(&mut req_cw, "m").is_err());

        // Overflow returns Err instead of panicking.
        let overflow_price = HttpPricing {
            input_per_million_usd: Decimal::MAX,
            ..HttpPricing::default()
        };
        assert!(
            estimate_upper_bound(
                &ChatRequest::new(vec![ChatMessage::user("x")]),
                &[],
                &overflow_price,
                1,
                0
            )
            .is_err()
        );
        Ok(())
    }

    struct StaticPrivateCheckedResolver(SocketAddr);

    impl Resolve for StaticPrivateCheckedResolver {
        fn resolve(&self, _name: Name) -> Resolving {
            let addr = self.0;
            Box::pin(async move {
                let addrs = vec![addr];
                validate_private_addrs(&addrs)
                    .map_err(|err| Box::new(err) as Box<dyn std::error::Error + Send + Sync>)?;
                Ok(Box::new(addrs.into_iter()) as Addrs)
            })
        }
    }

    #[test]
    fn cleartext_http_api_dns_policy_allows_only_private_and_loopback_ips()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        for allowed in [
            "127.0.0.1:8000",
            "[::1]:8000",
            "172.18.0.5:8000",
            "10.0.0.5:8000",
            "192.168.1.5:8000",
        ] {
            let addr: SocketAddr = allowed.parse()?;
            assert!(
                validate_private_addrs(&[addr]).is_ok(),
                "expected allowed: {allowed}"
            );
        }
        for rejected in [
            "93.184.216.34:8000",
            "169.254.169.254:8000",
            "100.100.100.200:8000",
            "[fd00:ec2::254]:8000",
            "[fe80::1]:8000",
        ] {
            let addr: SocketAddr = rejected.parse()?;
            assert!(
                validate_private_addrs(&[addr]).is_err(),
                "expected rejected: {rejected}"
            );
        }
        let mixed = vec![
            "172.18.0.5:8000".parse::<SocketAddr>()?,
            "93.184.216.34:8000".parse::<SocketAddr>()?,
        ];
        assert!(validate_private_addrs(&mixed).is_err());
        Ok(())
    }

    #[test]
    fn https_api_dns_policy_allows_only_public_ips()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        for allowed in [
            "93.184.216.34:443",
            "8.8.8.8:443",
            "[2606:4700:4700::1111]:443",
        ] {
            let addr: SocketAddr = allowed.parse()?;
            assert!(
                validate_public_addrs(&[addr]).is_ok(),
                "expected allowed: {allowed}"
            );
        }
        for rejected in [
            "127.0.0.1:443",
            "[::1]:443",
            "[::ffff:127.0.0.1]:443",
            "10.0.0.5:443",
            "172.18.0.5:443",
            "192.168.1.5:443",
            "100.64.0.5:443",
            "169.254.169.254:443",
            "100.100.100.200:443",
            "[fd00:ec2::254]:443",
            "[fe80::1]:443",
            "[fc00::1]:443",
            "0.0.0.0:443",
        ] {
            let addr: SocketAddr = rejected.parse()?;
            assert!(
                validate_public_addrs(&[addr]).is_err(),
                "expected rejected: {rejected}"
            );
        }
        let mixed = vec![
            "93.184.216.34:443".parse::<SocketAddr>()?,
            "169.254.169.254:443".parse::<SocketAddr>()?,
        ];
        assert!(validate_public_addrs(&mixed).is_err());
        assert!(validate_public_addrs(&[]).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn cleartext_single_label_http_origin_blocks_public_ip_and_allows_loopback()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        use agenthub_core::models::ModelCapabilities;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let target = CatalogTarget {
            account_id: agenthub_core::AccountId::new_v4(),
            kind: "api".into(),
            provider: ProviderKind::OpenAiCompatible,
            label: "vllm".into(),
            model_id: "qwen2.5".into(),
            display_name: "Qwen 2.5".into(),
            allowed_efforts: Vec::new(),
            default_effort: None,
            capabilities: ModelCapabilities {
                schema_mode: SchemaMode::PostValidate,
                max_native_schema_bytes: None,
                fallback_schema_mode: None,
                normalized_files: false,
                supports_attachments: false,
                raw_pdf_vision: false,
                enforces_output_token_cap: false,
                context_window_tokens: None,
                max_output_tokens: None,
            },
            pricing: None,
            quota_group: "default".into(),
            billing_mode: "metered_api".into(),
            billing_tier: None,
            availability: "available".into(),
            cooldown_until: None,
            quota_summary: None,
        };

        // 1. Single-label http://vllm:8000 resolving to a public IP must be rejected before connect.
        let public_client = build_http_private_client(Arc::new(StaticPrivateCheckedResolver(
            "93.184.216.34:8000".parse()?,
        )))?;
        let clients = ApiClients {
            https: public_client.clone(),
            http_private: public_client,
        };
        let req = clients
            .http_private
            .post("http://vllm:8000/v1/chat/completions")
            .body("{}")
            .build()?;
        match send(&clients, req, &target, true).await {
            CallOutcome::Rejected(err) => assert_eq!(err.kind, embacle::types::ErrorKind::Config),
            CallOutcome::Response(_) => return Err("public IP should not succeed".into()),
            CallOutcome::PermanentQuotaExhausted(_) => {
                return Err(
                    "blocked DNS should return Rejected, not PermanentQuotaExhausted".into(),
                );
            }
            CallOutcome::TransientRateLimit { .. } => {
                return Err("blocked DNS should return Rejected, not TransientRateLimit".into());
            }
            CallOutcome::Unknown => {
                return Err("blocked DNS should return Rejected, not Unknown".into());
            }
        }

        // 2. Real loopback connection via http://localhost:<port> using production client() succeeds.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let body = r#"{"model":"qwen2.5","choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}}"#;
        let server = tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });

        let prod_clients = client()?;
        let ok_req = prod_clients
            .http_private
            .post(format!("http://localhost:{port}/v1/chat/completions"))
            .body("{}")
            .build()?;
        match send(&prod_clients, ok_req, &target, true).await {
            CallOutcome::Response(resp) => assert_eq!(resp.content, "ok"),
            CallOutcome::Rejected(err) => {
                return Err(format!("loopback should be allowed: {}", err.message).into());
            }
            CallOutcome::PermanentQuotaExhausted(_) => {
                return Err("loopback request returned PermanentQuotaExhausted".into());
            }
            CallOutcome::TransientRateLimit { .. } => {
                return Err("loopback request returned TransientRateLimit".into());
            }
            CallOutcome::Unknown => return Err("loopback request returned Unknown".into()),
        }
        let _ = server.await;
        Ok(())
    }

    #[test]
    fn raw_pdf_vision_attaches_base64_pdf_to_openai_and_gemini_and_rejects_openai_compatible()
    -> Result<(), Box<dyn std::error::Error>> {
        use agenthub_core::models::{ExecutionMode, FailoverPolicy, RoutingPolicy, SandboxPolicy};
        use sha2::{Digest, Sha256};
        use std::fmt::Write;

        assert_eq!(encode_base64(b""), "");
        assert_eq!(encode_base64(b"f"), "Zg==");
        assert_eq!(encode_base64(b"fo"), "Zm8=");
        assert_eq!(encode_base64(b"foo"), "Zm9v");
        assert_eq!(encode_base64(b"foobar"), "Zm9vYmFy");

        let dir = tempfile::tempdir()?;
        let snap = dir.path();
        std::fs::create_dir(snap.join("raw"))?;
        std::fs::create_dir(snap.join("normalized"))?;
        let pdf_bytes = b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF\n";
        let expected_b64 = encode_base64(pdf_bytes);
        let file_id = uuid::Uuid::new_v4();
        std::fs::write(snap.join(format!("raw/{file_id}.pdf")), pdf_bytes)?;
        let digest = Sha256::digest(pdf_bytes);
        let mut sha = String::with_capacity(digest.len() * 2);
        for b in digest {
            let _ = write!(sha, "{b:02x}");
        }
        std::fs::write(snap.join("task_instructions.md"), "")?;
        std::fs::write(
            snap.join("manifest.json"),
            json!({
                "schema_version": "1.0",
                "job_id": uuid::Uuid::new_v4(),
                "created_at": chrono::Utc::now(),
                "untrusted_data_notice": "Untrusted workspace",
                "files": [{
                    "file_id": file_id,
                    "original_filename": "scan.pdf",
                    "detected_format": "pdf",
                    "raw_path": format!("/workspace/raw/{file_id}.pdf"),
                    "size_bytes": pdf_bytes.len(),
                    "sha256": sha
                }],
                "normalized_artifacts": [{
                    "kind": "pdf_page_ref",
                    "path": "/workspace/raw/pdf_pages/p1.pdf",
                    "source_file_id": file_id,
                    "sha256": sha
                }]
            })
            .to_string(),
        )?;

        let job = agenthub_core::models::JobContext {
            tenant_id: agenthub_core::TenantId::new_v4(),
            job_id: agenthub_core::JobId::new_v4(),
            caller_project: "test".into(),
            execution_mode: ExecutionMode::Sync,
            preset_slug: None,
            preset_version: None,
            snapshot_dir: snap.to_path_buf(),
            snapshot_sha256: "snap".into(),
            schema_path: None,
            schema_sha256: None,
            out_dir: dir.path().join("out"),
            scratch_dir: None,
            sandbox_policy: SandboxPolicy::DocRead,
            routing_policy: RoutingPolicy {
                requested_account_id: None,
                requested_effort: None,
                failover_policy: FailoverPolicy::PoolThenHttp,
                require_native_schema: false,
                allowed_providers: vec![ProviderKind::OpenAi, ProviderKind::Gemini],
                explicit_model: None,
                requires_local_tools: false,
                requires_raw_pdf_vision: true,
                allow_external_egress: true,
                allow_paid_fallback: true,
                max_cost_usd: Decimal::ONE,
            },
            request_body_sha256: None,
            previous_job_id: None,
            session_affinity: None,
            deadline_at: chrono::Utc::now() + chrono::TimeDelta::minutes(5),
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
        };

        let ctx_builder = crate::http_context::HttpFallbackContextBuilder {
            compiled_system_prompt: String::new(),
            base_contains_task: false,
        };
        let base_req = ChatRequest::new(vec![]);
        let (built_req, raw_pdfs) =
            ctx_builder.build_for_api_with_pdfs(&job, &base_req, "gpt-6.2-sol", 240_000)?;
        assert_eq!(raw_pdfs.len(), 1);
        assert_eq!(raw_pdfs[0].filename, "scan.pdf");
        assert_eq!(raw_pdfs[0].bytes, pdf_bytes);

        let secret = write_secret_file()?;
        let http = client()?;
        let price = HttpPricing {
            input_per_million_usd: Decimal::new(2, 0),
            cached_input_per_million_usd: Decimal::new(2, 1),
            output_per_million_usd: Decimal::new(10, 0),
            ..HttpPricing::default()
        };

        // OpenAI Responses payload attaches input_file with base64 PDF and detail: "high"
        let openai_conn = ApiConnection {
            origin: "https://api.openai.com".into(),
            secret_ref: format!("file:{}", secret.path().display()),
            timeout_secs: 60,
        };
        let openai_target = fixture_target(ProviderKind::OpenAi, "gpt-6.2-sol", None);
        let openai_prepared = prepare(
            &http,
            &openai_conn,
            &openai_target,
            &price,
            built_req.clone(),
            Some(ReasoningEffort::Low),
            false,
            &raw_pdfs,
        )?;
        assert!(openai_prepared.has_prompt);
        let openai_body: Value = serde_json::from_slice(
            openai_prepared
                .request
                .body()
                .and_then(|b| b.as_bytes())
                .ok_or("missing openai body")?,
        )?;
        let openai_user = openai_body["input"]
            .as_array()
            .and_then(|arr| arr.iter().rfind(|item| item["role"] == "user"))
            .ok_or("missing user input")?;
        let openai_parts = openai_user["content"]
            .as_array()
            .ok_or("user content must be array")?;
        assert!(openai_parts.iter().any(|part| {
            part["type"] == "input_file"
                && part["filename"] == "scan.pdf"
                && part["detail"] == "high"
                && part["file_data"] == format!("data:application/pdf;base64,{expected_b64}")
        }));

        // Even with completely empty text messages, raw PDF produces an input_file part
        let empty_text_req = ChatRequest::new(vec![]);
        let empty_openai = prepare(
            &http,
            &openai_conn,
            &openai_target,
            &price,
            empty_text_req.clone(),
            Some(ReasoningEffort::Low),
            false,
            &raw_pdfs,
        )?;
        assert!(empty_openai.has_prompt);
        let empty_openai_body: Value = serde_json::from_slice(
            empty_openai
                .request
                .body()
                .and_then(|b| b.as_bytes())
                .ok_or("missing empty openai body")?,
        )?;
        assert_eq!(
            empty_openai_body["input"][0]["content"][0],
            json!({
                "type": "input_file",
                "filename": "scan.pdf",
                "file_data": format!("data:application/pdf;base64,{expected_b64}"),
                "detail": "high"
            })
        );

        // Gemini GenerateContent attaches inlineData + mediaResolution: MEDIA_RESOLUTION_HIGH
        let gem_conn = ApiConnection {
            origin: "https://generativelanguage.googleapis.com".into(),
            secret_ref: format!("file:{}", secret.path().display()),
            timeout_secs: 60,
        };
        let gem_target = fixture_target(ProviderKind::Gemini, "gemini-4-hydrogen", None);
        let gem_prepared = prepare(
            &http,
            &gem_conn,
            &gem_target,
            &price,
            empty_text_req,
            Some(ReasoningEffort::Medium),
            false,
            &raw_pdfs,
        )?;
        assert!(gem_prepared.has_prompt);
        let gem_body: Value = serde_json::from_slice(
            gem_prepared
                .request
                .body()
                .and_then(|b| b.as_bytes())
                .ok_or("missing gemini body")?,
        )?;
        assert_eq!(
            gem_body["generationConfig"]["mediaResolution"],
            "MEDIA_RESOLUTION_HIGH"
        );
        assert_eq!(
            gem_body["contents"][0]["parts"][0],
            json!({
                "inlineData": {
                    "mimeType": "application/pdf",
                    "data": expected_b64
                }
            })
        );

        // OpenAiCompatible is rejected even if capabilities.raw_pdf_vision was forced true
        let mut compat_target = fixture_target(ProviderKind::OpenAiCompatible, "qwen2.5", None);
        compat_target.capabilities.raw_pdf_vision = true;
        assert!(
            prepare(
                &http,
                &openai_conn,
                &compat_target,
                &price,
                built_req,
                None,
                false,
                &raw_pdfs,
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn pdf_token_allowance_triggers_long_context_multiplier_and_rejects_insufficient_budget()
    -> Result<(), Box<dyn std::error::Error>> {
        use embacle::types::ChatMessage;
        use std::str::FromStr;

        let secret = write_secret_file()?;
        let http = client()?;
        let conn = ApiConnection {
            origin: "https://api.openai.com".into(),
            secret_ref: format!("file:{}", secret.path().display()),
            timeout_secs: 60,
        };
        let target = fixture_target(ProviderKind::OpenAi, "gpt-6.2-sol", Some(4096));
        let price = HttpPricing {
            input_per_million_usd: Decimal::from_str("2.00")?,
            cached_input_per_million_usd: Decimal::from_str("0.20")?,
            output_per_million_usd: Decimal::from_str("10.00")?,
            long_context_threshold_tokens: Some(272_000),
            long_context_input_multiplier: Some(Decimal::from_str("2.0")?),
            long_context_output_multiplier: Some(Decimal::from_str("1.5")?),
            ..HttpPricing::default()
        };
        let req = ChatRequest::new(vec![ChatMessage::user("Summarize attached PDF")]);
        let text_prepared = prepare(
            &http,
            &conn,
            &target,
            &price,
            req.clone(),
            Some(ReasoningEffort::Low),
            false,
            &[],
        )?;

        // 4 MiB multi-page PDF -> > 272K estimated input tokens -> triggers 2.0x/1.5x multipliers
        let multipage_pdf = crate::http_context::RawPdfAttachment {
            filename: "multipage.pdf".into(),
            bytes: vec![b'A'; 4 * 1024 * 1024],
        };
        assert!(estimate_input_tokens(&req, std::slice::from_ref(&multipage_pdf)) > 272_000);
        let pdf_prepared = prepare(
            &http,
            &conn,
            &target,
            &price,
            req,
            Some(ReasoningEffort::Low),
            false,
            &[multipage_pdf],
        )?;

        assert!(pdf_prepared.upper_bound > text_prepared.upper_bound);
        let budget = Decimal::from_str("0.10")?;
        assert!(
            text_prepared.upper_bound <= budget,
            "text-only upper bound {} should fit within budget {budget}",
            text_prepared.upper_bound
        );
        assert!(
            pdf_prepared.upper_bound > budget,
            "multi-page PDF upper bound {} must exceed budget {budget}",
            pdf_prepared.upper_bound
        );
        Ok(())
    }
}
