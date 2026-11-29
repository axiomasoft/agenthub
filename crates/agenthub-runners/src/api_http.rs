//! Prepare exactly one metered HTTP request. The caller acquires the durable dispatch fence.
use agenthub_core::{
    config::HttpPricing,
    models::{CatalogTarget, ProviderKind, ReasoningEffort, SchemaMode},
};
use agenthub_db::api_accounts::{ApiConnection, parse_origin};
use embacle::types::{
    ChatRequest, ChatResponse, MessageRole, ResponseFormat, RunnerError, TokenUsage,
};
use reqwest::{Client, Request, StatusCode, header};
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::{Value, json};
use std::time::Duration;

pub(crate) struct ApiHttp {
    pub request: Request,
    pub upper_bound: Decimal,
    pub has_prompt: bool,
}

pub(crate) enum CallOutcome {
    Response(ChatResponse),
    Rejected(RunnerError),
    Unknown,
}

pub(crate) fn client() -> Result<Client, RunnerError> {
    Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .no_proxy()
        .build()
        .map_err(|_| RunnerError::config("API transport could not initialize"))
}

pub(crate) fn prepare(
    client: &Client,
    conn: &ApiConnection,
    target: &CatalogTarget,
    price: &HttpPricing,
    mut req: ChatRequest,
    effort: Option<ReasoningEffort>,
    require_native_schema: bool,
) -> Result<ApiHttp, RunnerError> {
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
    let cap = *req.max_tokens.get_or_insert(4096);
    if cap == 0 {
        return Err(RunnerError::invalid_request(
            "API output cap must be positive",
        ));
    }
    let secret = agenthub_auth::secrets::resolve_secret_ref(&conn.secret_ref)
        .map_err(|_| RunnerError::auth_failure("API credential unavailable"))?;
    let mut origin =
        parse_origin(&conn.origin).map_err(|_| RunnerError::config("Invalid API origin"))?;
    let gemini = target.provider == ProviderKind::Gemini;
    let has_version =
        origin
            .path()
            .trim_end_matches('/')
            .ends_with(if gemini { "/v1beta" } else { "/v1" })
            || (gemini && origin.path().trim_end_matches('/').ends_with("/v1"));
    {
        let mut path = origin
            .path_segments_mut()
            .map_err(|_| RunnerError::config("Invalid API origin path"))?;
        path.pop_if_empty();
        if !has_version {
            path.push(if gemini { "v1beta" } else { "v1" });
        }
        if gemini {
            path.push("models")
                .push(&format!("{}:generateContent", target.model_id));
        } else {
            path.extend(["chat", "completions"]);
        }
    }
    let body = if gemini {
        super::gemini_http::request(&req, &target.model_id, effort)?
    } else {
        openai_request(&req, target, effort)
    };
    let bytes = serde_json::to_vec(&body)
        .map_err(|_| RunnerError::invalid_request("Invalid API request"))?;
    let input = bytes
        .len()
        .saturating_add(req.messages.len().saturating_mul(32))
        .saturating_add(1024);
    // Reserve the explicit 2.5 thinking allowance in addition to the output cap.
    let thinking = body
        .pointer("/generationConfig/thinkingConfig/thinkingBudget")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let upper_bound = ((Decimal::from(input)
        * price
            .input_per_million_usd
            .max(price.cached_input_per_million_usd)
        + Decimal::from(u64::from(cap) + thinking) * price.output_per_million_usd)
        / Decimal::from(1_000_000))
    .round_dp_with_strategy(6, RoundingStrategy::AwayFromZero);

    let mut auth = if gemini {
        header::HeaderValue::from_str(secret.expose())
    } else {
        header::HeaderValue::from_str(&format!("Bearer {}", secret.expose()))
    }
    .map_err(|_| RunnerError::auth_failure("Invalid API credential"))?;
    auth.set_sensitive(true);
    let request = client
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
        has_prompt: has_prompt(&req),
    })
}

fn openai_request(
    req: &ChatRequest,
    target: &CatalogTarget,
    effort: Option<ReasoningEffort>,
) -> Value {
    let messages: Vec<_> = req
        .messages
        .iter()
        .map(|m| json!({"role":m.role.as_str(),"content":m.content}))
        .collect();
    let mut body = json!({"model":target.model_id,"messages":messages,"n":1});
    let cap = if target.provider == ProviderKind::OpenAi {
        "max_completion_tokens"
    } else {
        "max_tokens"
    };
    body[cap] = json!(req.max_tokens);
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
            body["response_format"] =
                json!({"type":"json_schema","json_schema":{"name":name,"schema":schema}});
        }
        _ => {}
    }
    body
}

pub(crate) async fn send(
    client: &Client,
    request: Request,
    target: &CatalogTarget,
    has_prompt: bool,
) -> CallOutcome {
    let Ok(mut response) = client.execute(request).await else {
        return CallOutcome::Unknown;
    };
    match response.status() {
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
            return CallOutcome::Rejected(RunnerError::auth_failure(
                "Provider refused the API credential",
            ));
        }
        StatusCode::TOO_MANY_REQUESTS => {
            return CallOutcome::Rejected(RunnerError::rate_limit(
                "http_api",
                "API provider rate limited",
            ));
        }
        StatusCode::BAD_REQUEST | StatusCode::NOT_FOUND | StatusCode::UNPROCESSABLE_ENTITY => {
            return CallOutcome::Rejected(RunnerError::invalid_request(
                "Provider rejected the generation request",
            ));
        }
        StatusCode::OK => {}
        _ => return CallOutcome::Unknown,
    }
    let mut bytes = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) if bytes.len() + chunk.len() <= 16 * 1024 * 1024 => {
                bytes.extend_from_slice(&chunk)
            }
            Ok(None) => break,
            _ => return CallOutcome::Unknown,
        }
    }
    let Ok(body) = serde_json::from_slice(&bytes) else {
        return CallOutcome::Unknown;
    };
    let parsed = if target.provider == ProviderKind::Gemini {
        super::gemini_http::response(&body, has_prompt)
    } else {
        openai_response(&body, has_prompt)
    };
    parsed.map_or(CallOutcome::Unknown, CallOutcome::Response)
}

pub(crate) fn matches_tariff_model(
    provider: ProviderKind,
    requested: &str,
    reported: &str,
) -> bool {
    if requested == reported {
        return true;
    }
    match provider {
        ProviderKind::Gemini => reported.strip_prefix("models/") == Some(requested),
        // These documented snapshots share the requested model's tariff.
        ProviderKind::OpenAi => matches!(
            (requested, reported),
            ("gpt-4.1", "gpt-4.1-2025-04-14")
                | ("gpt-4.1-mini", "gpt-4.1-mini-2025-04-14")
                | ("gpt-4.1-nano", "gpt-4.1-nano-2025-04-14")
        ),
        _ => false,
    }
}

pub(crate) fn tokens(value: &Value) -> Option<u32> {
    value.as_u64()?.try_into().ok()
}

pub(crate) fn optional_tokens(value: Option<&Value>) -> Option<u32> {
    value.map_or(Some(0), tokens)
}

fn openai_response(body: &Value, has_prompt: bool) -> Option<ChatResponse> {
    let raw = &body["usage"];
    let prompt = tokens(&raw["prompt_tokens"])?;
    let completion = tokens(&raw["completion_tokens"])?;
    let total = tokens(&raw["total_tokens"])?;
    let cached = optional_tokens(raw.pointer("/prompt_tokens_details/cached_tokens"))?;
    let reasoning = optional_tokens(raw.pointer("/completion_tokens_details/reasoning_tokens"))?;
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
    (!has_prompt || usage.prompt_tokens > 0)
        && (!has_output || usage.completion_tokens > 0)
        && usage.cached_read_tokens.unwrap_or(0) <= usage.prompt_tokens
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
        assert!(matches_tariff_model(
            ProviderKind::OpenAi,
            "gpt-4.1-mini",
            "gpt-4.1-mini"
        ));
        assert!(matches_tariff_model(
            ProviderKind::OpenAi,
            "gpt-4.1-mini",
            "gpt-4.1-mini-2025-04-14"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::OpenAi,
            "gpt-4.1-mini",
            "gpt-4.1-mini-2026-01-01"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::OpenAi,
            "gpt-4.1-mini",
            "gpt-4.1-2025-04-14"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::OpenAiCompatible,
            "gpt-4.1-mini",
            "gpt-4.1-mini-2025-04-14"
        ));
        assert!(matches_tariff_model(
            ProviderKind::Gemini,
            "gemini-2.5-pro",
            "models/gemini-2.5-pro"
        ));
        assert!(!matches_tariff_model(
            ProviderKind::Gemini,
            "gemini-2.5-pro",
            "gemini-2.5-flash"
        ));
    }
}
