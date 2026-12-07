//! Prepare exactly one metered HTTP request. The caller acquires the durable dispatch fence.
use agenthub_core::{
    config::HttpPricing,
    models::{CatalogTarget, ProviderKind, ReasoningEffort, SchemaMode},
    ssrf::is_private_ip,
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

fn validate_private_addrs(addrs: &[SocketAddr]) -> Result<(), BlockedCleartextOrigin> {
    if addrs.is_empty() || !addrs.iter().all(|addr| is_private_ip(addr.ip())) {
        return Err(BlockedCleartextOrigin);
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

pub(crate) fn client() -> Result<ApiClients, RunnerError> {
    let https = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .no_proxy()
        .build()
        .map_err(|_| RunnerError::config("API transport could not initialize"))?;
    let http_private = build_http_private_client(Arc::new(PrivateOnlyDnsResolver))?;
    Ok(ApiClients {
        https,
        http_private,
    })
}

pub(crate) fn prepare(
    clients: &ApiClients,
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
    if origin.scheme() == "http"
        && let Some(ip) = origin.host_str().and_then(|host| {
            host.trim_start_matches('[')
                .trim_end_matches(']')
                .parse::<IpAddr>()
                .ok()
        })
        && !is_private_ip(ip)
    {
        return Err(RunnerError::config("Invalid cleartext HTTP API origin"));
    }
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

fn is_blocked_error(err: &reqwest::Error) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(source) = current {
        if source.is::<BlockedCleartextOrigin>() {
            return true;
        }
        current = source.source();
    }
    false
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
                    "Cleartext HTTP API origin resolved to a non-private IP",
                ));
            }
            return CallOutcome::Unknown;
        }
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
            },
            pricing: None,
            quota_group: "default".into(),
            billing_mode: "metered_api".into(),
            availability: "available".into(),
            cooldown_until: None,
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
            CallOutcome::Unknown => return Err("loopback request returned Unknown".into()),
        }
        let _ = server.await;
        Ok(())
    }
}
