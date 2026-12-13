pub(crate) mod api_tier;

use crate::journal::Next;
use crate::{
    http_context::{HttpFallbackContextBuilder, allowed},
    repair::{PhysicalCallRecord, ValidationRepairExecutor, cost},
};
use agenthub_auth::secrets::RedactedString;
use agenthub_core::{
    config::{HttpFallbackConfig, HttpPricing},
    errors::DomainError,
};
use agenthub_db::lease::AttemptResult;
use async_trait::async_trait;
use embacle::{
    fallback::{FallbackProvider, QuotaCooldowns, ResponsePolicy},
    http_api::{OpenAiCompatibleConfig, OpenAiCompatibleProvider},
    types::*,
};
use futures::Stream;
use rust_decimal::Decimal;
use std::{
    collections::HashSet,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Instant,
};

struct StrictOpenAiCompatibleProvider {
    inner: OpenAiCompatibleProvider,
    client: reqwest::Client,
    base_url: String,
    api_key: Option<RedactedString>,
    default_model: String,
    timeout: std::time::Duration,
}

#[derive(serde::Deserialize)]
struct SseStreamFrame {
    choices: Vec<SseStreamChoice>,
}

#[derive(serde::Deserialize)]
struct SseStreamChoice {
    #[serde(default)]
    delta: SseStreamDelta,
    finish_reason: Option<String>,
}

#[derive(Default, serde::Deserialize)]
struct SseStreamDelta {
    #[serde(default)]
    content: Option<String>,
}

fn parse_openai_sse_frame(
    provider: &'static str,
    json: &str,
) -> Option<Result<StreamChunk, RunnerError>> {
    match serde_json::from_str::<SseStreamFrame>(json) {
        Ok(frame) => {
            let choice = frame.choices.into_iter().next()?;
            Some(Ok(StreamChunk {
                delta: choice.delta.content.unwrap_or_default(),
                is_final: choice.finish_reason.is_some(),
                finish_reason: choice.finish_reason,
            }))
        }
        Err(e) => Some(Err(RunnerError::external_service(
            provider,
            format!("SSE parse error: {e}"),
        ))),
    }
}

impl StrictOpenAiCompatibleProvider {
    async fn send_http(
        &self,
        request: &ChatRequest,
        stream: bool,
    ) -> Result<reqwest::Response, RunnerError> {
        let model = request.model.as_deref().unwrap_or(&self.default_model);
        if agenthub_core::models::is_banned_model_id(model) {
            return Err(RunnerError::model_unavailable(model));
        }
        let body =
            crate::api_http::encode_chat_completions_body(request, model, None, stream, false);
        let url = format!("{}/chat/completions", self.base_url.trim_end_matches('/'));
        let mut req = self
            .client
            .post(url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .timeout(self.timeout)
            .json(&body);
        if let Some(key) = &self.api_key {
            let mut auth =
                reqwest::header::HeaderValue::from_str(&format!("Bearer {}", key.expose()))
                    .map_err(|_| {
                        RunnerError::auth_failure("Invalid HTTP fallback API credential")
                    })?;
            auth.set_sensitive(true);
            req = req.header(reqwest::header::AUTHORIZATION, auth);
        }
        let response = req.send().await.map_err(|e| {
            if crate::api_http::is_blocked_error(&e) {
                RunnerError::config(format!(
                    "{}: destination blocked by SSRF policy",
                    self.name()
                ))
            } else if e.is_timeout() {
                let sanitized = e.without_url();
                RunnerError::timeout(format!("{}: {sanitized}", self.name()))
            } else {
                let sanitized = e.without_url();
                RunnerError::external_service(self.name(), sanitized.to_string())
            }
        })?;
        let status = response.status();
        if !status.is_success() {
            let retry_after = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            let bytes = response.bytes().await.unwrap_or_default();
            return Err(match status.as_u16() {
                401 | 403 => RunnerError::auth_failure("HTTP fallback refused API credential"),
                402 | 429 => {
                    match crate::api_http::classify_http_error(
                        status,
                        retry_after.as_deref(),
                        &bytes,
                    ) {
                        crate::api_http::HttpErrorClass::TransientRateLimit {
                            retry_after_secs: Some(secs),
                            message,
                        } => RunnerError::rate_limit(
                            self.name(),
                            format!("rate_limit_exceeded (retry_after={secs}s): {message}"),
                        ),
                        crate::api_http::HttpErrorClass::TransientRateLimit {
                            retry_after_secs: None,
                            message,
                        } => RunnerError::rate_limit(self.name(), message),
                        crate::api_http::HttpErrorClass::QuotaExhausted { code, message } => {
                            let detail = match code {
                                Some(code) => format!("quota_exhausted ({code}): {message}"),
                                None => format!("quota_exhausted: {message}"),
                            };
                            RunnerError {
                                kind: ErrorKind::Guardrail,
                                message: detail,
                            }
                        }
                        _ => RunnerError::rate_limit(self.name(), "HTTP fallback rate limited"),
                    }
                }
                400 | 422 => RunnerError::invalid_request("HTTP fallback rejected request"),
                404 => RunnerError::model_unavailable(model),
                408 | 504 => RunnerError::timeout(format!("{}: HTTP {status}", self.name())),
                _ => RunnerError::external_service(self.name(), format!("HTTP {status}")),
            });
        }
        Ok(response)
    }
}

#[async_trait]
impl LlmProvider for StrictOpenAiCompatibleProvider {
    fn name(&self) -> &'static str {
        self.inner.name()
    }
    fn display_name(&self) -> &str {
        self.inner.display_name()
    }
    fn capabilities(&self) -> LlmCapabilities {
        self.inner.capabilities()
    }
    fn default_model(&self) -> &str {
        self.inner.default_model()
    }
    fn available_models(&self) -> &[String] {
        self.inner.available_models()
    }
    async fn health_check(&self) -> Result<bool, RunnerError> {
        self.inner.health_check().await
    }
    async fn complete(&self, request: &ChatRequest) -> Result<ChatResponse, RunnerError> {
        let response = self.send_http(request, false).await?;
        let unknown = || RunnerError {
            kind: ErrorKind::Guardrail,
            message: "unknown_outcome: HTTP fallback returned invalid or unconfirmed response"
                .into(),
        };
        let bytes = response.bytes().await.map_err(|_| unknown())?;
        let value: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| unknown())?;
        crate::api_http::openai_response(&value, crate::api_http::has_prompt(request))
            .ok_or_else(unknown)
    }
    async fn complete_stream(&self, request: &ChatRequest) -> Result<ChatStream, RunnerError> {
        let response = self.send_http(request, true).await?;
        let provider = self.name();
        Ok(embacle::http_api::sse::create_sse_stream(
            response.bytes_stream(),
            move |json| parse_openai_sse_frame(provider, json),
            provider,
        ))
    }
}

/// Construct configured routes once at startup. embacle requires static cooldown keys.
pub struct HttpRoute {
    name: &'static str,
    provider: Arc<dyn LlmProvider>,
    max_context_tokens: u64,
    allow_egress: bool,
}
impl HttpRoute {
    pub fn configured(
        configs: &[HttpFallbackConfig],
        secret: impl Fn(&str) -> Result<String, RunnerError>,
    ) -> Result<Vec<Self>, RunnerError> {
        Self::validate_names(configs.iter().map(|cfg| cfg.route_name.as_str()))?;
        configs
            .iter()
            .map(|cfg| {
                if agenthub_core::models::is_banned_model_id(&cfg.default_model) {
                    return Err(RunnerError::config(format!(
                        "HTTP fallback model '{}' is banned",
                        cfg.default_model
                    )));
                }
                let parsed_origin = agenthub_db::api_accounts::parse_origin(&cfg.base_url)
                    .map_err(|_| RunnerError::config("Invalid HTTP fallback base_url"))?;
                let mut config = OpenAiCompatibleConfig::vllm(&cfg.default_model);
                config.base_url = cfg.base_url.clone();
                config.provider_name = cfg.route_name.clone();
                config.display_name = cfg.display_name.clone();
                config.timeout = std::time::Duration::from_secs(cfg.timeout_secs);
                let api_key = RedactedString::new(secret(&cfg.secret_ref)?);
                config.api_key = Some(api_key.expose().to_owned());
                config.capabilities |=
                    LlmCapabilities::RESPONSE_FORMAT | LlmCapabilities::MAX_TOKENS;
                let client = crate::api_http::build_client_for_scheme(parsed_origin.scheme())
                    .map_err(|_| {
                        RunnerError::config("HTTP fallback transport could not initialize")
                    })?;
                let inner = OpenAiCompatibleProvider::with_client(config.clone(), client.clone());
                let provider = Arc::new(StrictOpenAiCompatibleProvider {
                    inner,
                    client,
                    base_url: config.base_url,
                    api_key: Some(api_key),
                    default_model: config.default_model,
                    timeout: config.timeout,
                });
                Ok(Self {
                    name: Box::leak(cfg.route_name.clone().into_boxed_str()),
                    provider,
                    max_context_tokens: cfg.max_context_tokens,
                    allow_egress: cfg.allow_external_data_egress,
                })
            })
            .collect()
    }
    pub fn available_model(&self) -> Option<&str> {
        self.allow_egress
            .then(|| self.provider.default_model())
            .filter(|model| !agenthub_core::models::is_banned_model_id(model))
    }

    pub fn permits(&self, job: &agenthub_core::models::JobContext) -> bool {
        allowed(job)
            && self.available_model().is_some_and(|model| {
                job.routing_policy
                    .explicit_model
                    .as_deref()
                    .is_none_or(|requested| {
                        !agenthub_core::models::is_banned_model_id(requested) && requested == model
                    })
            })
    }

    fn validate_names<'a>(names: impl Iterator<Item = &'a str>) -> Result<(), RunnerError> {
        let mut seen = HashSet::from(["", "local", "cli_pool", "http_api"]);
        for name in names {
            if !seen.insert(name) {
                return Err(RunnerError::config("duplicate or invalid route_name"));
            }
        }
        Ok(())
    }
    pub fn new(
        name: &'static str,
        provider: Arc<dyn LlmProvider>,
        max_context_tokens: u64,
        allow_egress: bool,
    ) -> Self {
        Self {
            name,
            provider,
            max_context_tokens,
            allow_egress,
        }
    }
}

fn translate_strict_error(
    repair: &ValidationRepairExecutor,
    err: RunnerError,
) -> (RunnerError, bool) {
    if err.kind == ErrorKind::Guardrail {
        if err.message.starts_with("quota_exhausted") {
            let aborted = repair.abort.record(DomainError::QuotaExhausted {
                scope_id: err.message,
                retry_after_secs: None,
            });
            return (aborted, true);
        }
        if let Some(detail) = err.message.strip_prefix("unknown_outcome: ") {
            let aborted = repair
                .abort
                .record(DomainError::UnknownOutcome(detail.to_owned()));
            return (aborted, false);
        }
    }
    (err, false)
}

/// embacle's HTTP transport reports "local" for custom names. The inner metering
/// layer needs the same route identity as the outer cooldown layer.
struct HttpPhysicalProvider {
    route: Arc<HttpRoute>,
    repair: Arc<ValidationRepairExecutor>,
}
#[async_trait]
impl LlmProvider for HttpPhysicalProvider {
    fn name(&self) -> &'static str {
        self.route.name
    }
    fn display_name(&self) -> &str {
        self.route.provider.display_name()
    }
    fn default_model(&self) -> &str {
        self.route.provider.default_model()
    }
    fn available_models(&self) -> &[String] {
        self.route.provider.available_models()
    }
    fn capabilities(&self) -> LlmCapabilities {
        self.route.provider.capabilities()
    }
    async fn health_check(&self) -> Result<bool, RunnerError> {
        self.route.provider.health_check().await
    }
    async fn complete(&self, req: &ChatRequest) -> Result<ChatResponse, RunnerError> {
        self.repair
            .with_deadline(self.route.provider.complete(req))
            .await
            .map_err(|err| translate_strict_error(&self.repair, err).0)
    }
    async fn complete_stream(&self, req: &ChatRequest) -> Result<ChatStream, RunnerError> {
        self.repair
            .with_deadline(self.route.provider.complete_stream(req))
            .await
            .map_err(|err| translate_strict_error(&self.repair, err).0)
    }
}

pub struct HttpFallbackTier {
    has_successor: bool,
    route: Arc<HttpRoute>,
    context: Arc<HttpFallbackContextBuilder>,
    repair: Arc<ValidationRepairExecutor>,
}
#[async_trait]
impl LlmProvider for HttpFallbackTier {
    fn name(&self) -> &'static str {
        self.route.name
    }
    fn display_name(&self) -> &str {
        self.route.provider.display_name()
    }
    fn capabilities(&self) -> LlmCapabilities {
        self.route.provider.capabilities()
    }
    fn default_model(&self) -> &str {
        self.route.provider.default_model()
    }
    fn available_models(&self) -> &[String] {
        self.route.provider.available_models()
    }
    async fn health_check(&self) -> Result<bool, RunnerError> {
        self.route.provider.health_check().await
    }
    async fn complete(&self, request: &ChatRequest) -> Result<ChatResponse, RunnerError> {
        self.repair.check_request(request)?;
        let req = self.context.build(
            &self.repair.job,
            request,
            self.default_model(),
            self.route.max_context_tokens,
        )?;
        let first = self.repair.ledger.records().len();
        let result = self
            .repair
            .run(
                self.name(),
                Arc::new(HttpPhysicalProvider {
                    route: self.route.clone(),
                    repair: self.repair.clone(),
                }),
                true,
                &req,
            )
            .await;
        if let Some(db) = &self.repair.database {
            let retry = self.has_successor
                && result.as_ref().is_err_and(|e| e.kind.is_provider_fault())
                && self.repair.abort.check().is_ok();
            db.finish_route(
                &self.repair.ledger.records()[first..],
                &result,
                retry,
                self.repair.abort.status().as_ref(),
            )
            .await
            .map_err(|e| self.repair.abort.record(e))?;
        }
        result
    }
    async fn complete_stream(&self, request: &ChatRequest) -> Result<ChatStream, RunnerError> {
        self.repair.check_request(request)?;
        if self.repair.validator.is_some() {
            return Err(self.repair.abort.record(DomainError::PolicyDenied(
                "validated jobs cannot stream".into(),
            )));
        }
        let mut req = self.context.build(
            &self.repair.job,
            request,
            self.default_model(),
            self.route.max_context_tokens,
        )?;
        let (price, prompt, _) = self.repair.paid_bound(&mut req, self.default_model())?;
        let start = Instant::now();
        let rec = PhysicalCallRecord {
            call_index: 0,
            route_name: self.name(),
            model: self.default_model().into(),
            usage: None,
            metrics: None,
            cost_usd: Decimal::ZERO,
            cost_confirmed: false,
            succeeded: false,
            duration_ms: 0,
            retry_after_secs: None,
        };
        if let Some(db) = &self.repair.database {
            db.begin_http(self.name(), self.default_model())
                .await
                .map_err(|e| self.repair.abort.record(e))?;
            db.dispatch()
                .await
                .map_err(|e| self.repair.abort.record(e))?;
        }
        match self
            .repair
            .with_deadline(self.route.provider.complete_stream(&req))
            .await
        {
            Ok(stream) => Ok(Box::pin(MeteredChatStream {
                stream,
                pending: None,
                terminal: None,
                repair: self.repair.clone(),
                rec: Some(rec),
                price,
                prompt,
                deadline: Box::pin(tokio::time::sleep(self.repair.remaining())),
                runtime: tokio::runtime::Handle::current(),
                cancel: Box::pin(self.repair.cancel.clone().cancelled_owned()),
                content: String::new(),
                finish_reason: None,
                start,
            })),
            Err(e) => {
                let (e, cost_confirmed) = translate_strict_error(&self.repair, e);
                let retry_after_secs = (e.kind == ErrorKind::RateLimit)
                    .then(|| crate::api_http::parse_retry_after_hint(&e.message))
                    .flatten();
                let rec = PhysicalCallRecord {
                    duration_ms: start.elapsed().as_millis() as u64,
                    cost_confirmed,
                    retry_after_secs,
                    ..rec
                };
                self.repair.ledger.push(rec.clone());
                let result = Err(e);
                if let Some(db) = &self.repair.database {
                    let retry = self.has_successor
                        && result
                            .as_ref()
                            .is_err_and(|e: &RunnerError| e.kind.is_provider_fault())
                        && self.repair.abort.check().is_ok();
                    db.finish_route(&[rec], &result, retry, self.repair.abort.status().as_ref())
                        .await
                        .map_err(|e| self.repair.abort.record(e))?;
                }
                result.map(|_| Box::pin(futures::stream::empty()) as ChatStream)
            }
        }
    }
}
struct MeteredChatStream {
    deadline: Pin<Box<tokio::time::Sleep>>,
    runtime: tokio::runtime::Handle,
    pending: Option<futures::future::BoxFuture<'static, Result<(), RunnerError>>>,
    terminal: Option<Result<StreamChunk, RunnerError>>,
    stream: ChatStream,
    repair: Arc<ValidationRepairExecutor>,
    rec: Option<PhysicalCallRecord>,
    price: HttpPricing,
    prompt: u32,
    cancel: Pin<Box<dyn Future<Output = ()> + Send>>,
    content: String,
    finish_reason: Option<String>,
    start: Instant,
}
impl MeteredChatStream {
    fn finish(&mut self, succeeded: bool) {
        if let Some(mut rec) = self.rec.take() {
            let out = u32::try_from(self.content.len())
                .unwrap_or(u32::MAX)
                .div_ceil(2);
            let usage = TokenUsage::new(self.prompt, out, self.prompt.saturating_add(out));
            rec.cost_usd = cost(&usage, &self.price).unwrap_or(Decimal::ZERO);
            rec.usage = Some(usage.clone());
            rec.succeeded = succeeded;
            rec.duration_ms = self.start.elapsed().as_millis() as u64;
            self.repair.ledger.push(rec.clone());
            if let Some(db) = self.repair.database.clone() {
                let repair = self.repair.clone();
                let status = if succeeded {
                    AttemptResult::Completed
                } else if repair.cancel.is_cancelled() {
                    AttemptResult::Cancelled
                } else {
                    AttemptResult::UnknownOutcome
                };
                let content = std::mem::take(&mut self.content);
                let response = succeeded.then(|| ChatResponse {
                    content,
                    model: rec.model.clone(),
                    usage: Some(usage),
                    finish_reason: self.finish_reason.clone(),
                    warnings: None,
                    tool_calls: None,
                    replay_blocks: None,
                });
                self.pending = Some(Box::pin(async move {
                    db.finish(&rec, status, Next::Terminal, response.as_ref())
                        .await
                        .map_err(|e| repair.abort.record(e))
                }));
            }
        }
    }
}
impl Stream for MeteredChatStream {
    type Item = Result<StreamChunk, RunnerError>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.rec.is_some() {
            let polled = if self.cancel.as_mut().poll(cx).is_ready() {
                Poll::Ready(Some(Err(self.repair.abort.record(DomainError::Cancelled))))
            } else if self.deadline.as_mut().poll(cx).is_ready() {
                Poll::Ready(Some(Err(self.repair.deadline_error())))
            } else {
                self.stream.as_mut().poll_next(cx)
            };
            match polled {
                Poll::Ready(Some(Ok(c))) => {
                    if self.content.len().saturating_add(c.delta.len()) > 16 * 1024 * 1024 {
                        self.terminal = Some(Err(RunnerError::invalid_request(
                            "stream output exceeds limit",
                        )));
                        self.finish(false);
                        return self.poll_next(cx);
                    }
                    self.content.push_str(&c.delta);
                    self.finish_reason = c.finish_reason.clone();
                    if !c.is_final {
                        return Poll::Ready(Some(Ok(c)));
                    }
                    self.terminal = Some(Ok(c));
                    self.finish(true);
                }
                Poll::Ready(Some(Err(e))) => {
                    self.terminal = Some(Err(e));
                    self.finish(false);
                }
                Poll::Ready(None) => self.finish(false),
                Poll::Pending => return Poll::Pending,
            }
        }
        if let Some(pending) = self.pending.as_mut() {
            let result = std::task::ready!(pending.as_mut().poll(cx));
            self.pending = None;
            if let Err(e) = result {
                self.terminal = None;
                return Poll::Ready(Some(Err(e)));
            }
        }
        Poll::Ready(self.terminal.take())
    }
}
impl Drop for MeteredChatStream {
    fn drop(&mut self) {
        self.finish(false);
        if let Some(write) = self.pending.take() {
            self.runtime.spawn(write);
        }
    }
}

pub struct Orchestrator {
    operation: Arc<tokio::sync::Mutex<()>>,
    chain: FallbackProvider,
    repair: Arc<ValidationRepairExecutor>,
}
impl Orchestrator {
    pub fn new(
        repair: Arc<ValidationRepairExecutor>,
        cli: Option<crate::pool_tier::PoolTierProvider>,
        routes: &[Arc<HttpRoute>],
        context: Arc<HttpFallbackContextBuilder>,
    ) -> Result<Self, RunnerError> {
        Self::build(repair, cli, routes, context, None)
    }

    pub async fn with_api_catalog(
        repair: Arc<ValidationRepairExecutor>,
        cli: Option<crate::pool_tier::PoolTierProvider>,
        routes: &[Arc<HttpRoute>],
        context: Arc<HttpFallbackContextBuilder>,
        selector: Option<agenthub_core::models::TargetSelector>,
        has_attachments: bool,
        max_reasoning_effort: agenthub_core::models::ReasoningEffort,
    ) -> Result<Self, DomainError> {
        let database = repair
            .database
            .clone()
            .ok_or_else(|| DomainError::Internal("Missing job database".into()))?;
        let api = api_tier::ApiTier {
            repair: repair.clone(),
            database,
            context: context.clone(),
            selector,
            has_attachments,
            max_reasoning_effort,
            client: crate::api_http::client().map_err(|e| DomainError::Internal(e.to_string()))?,
        };
        let dynamic = !api
            .targets()
            .await
            .map_err(|e| {
                repair
                    .abort
                    .take()
                    .unwrap_or_else(|| DomainError::Internal(e.to_string()))
            })?
            .1
            .is_empty();
        Self::build(repair, cli, routes, context, dynamic.then_some(api))
            .map_err(|e| DomainError::NoEligibleRoute(e.to_string()))
    }

    fn build(
        repair: Arc<ValidationRepairExecutor>,
        cli: Option<crate::pool_tier::PoolTierProvider>,
        routes: &[Arc<HttpRoute>],
        context: Arc<HttpFallbackContextBuilder>,
        api: Option<api_tier::ApiTier>,
    ) -> Result<Self, RunnerError> {
        let mut tiers: Vec<Box<dyn LlmProvider>> = Vec::new();
        HttpRoute::validate_names(routes.iter().map(|r| r.name))?;
        let allowed_routes: Vec<_> = routes
            .iter()
            .filter(|route| {
                repair.job.routing_policy.failover_policy
                    == agenthub_core::models::FailoverPolicy::PoolThenHttp
                    && repair.job.routing_policy.allow_paid_fallback
                    && route.permits(&repair.job)
            })
            .collect();
        let strict_api = api.is_some() && repair.job.routing_policy.requested_account_id.is_some();
        if let Some(mut cli) = cli.filter(|_| !strict_api) {
            cli.has_http = api.is_some() || !allowed_routes.is_empty();
            if !Arc::ptr_eq(&repair, &cli.repair) {
                return Err(RunnerError::config(
                    "CLI tier belongs to another job executor",
                ));
            }
            tiers.push(Box::new(cli));
        }
        if let Some(api) = api {
            tiers.push(Box::new(api));
        }
        for (idx, route) in allowed_routes.iter().copied().enumerate() {
            tiers.push(Box::new(HttpFallbackTier {
                has_successor: idx + 1 < allowed_routes.len(),
                route: route.clone(),
                context: context.clone(),
                repair: repair.clone(),
            }));
        }

        Ok(Self {
            operation: Arc::default(),
            chain: FallbackProvider::new(tiers)?
                .with_fallthrough(ResponsePolicy::strict())
                .with_cooldowns(QuotaCooldowns::default()),
            repair,
        })
    }
    pub fn cooldowns(&self) -> &QuotaCooldowns {
        self.chain.cooldowns()
    }
    pub async fn execute(&self, request: &ChatRequest) -> Result<ChatResponse, DomainError> {
        let _operation = self.operation.lock().await;
        match self.chain.complete(request).await {
            Ok(response) => Ok(response),
            Err(error) => Err(self.domain(error).await),
        }
    }
    pub async fn stream(&self, request: &ChatRequest) -> Result<ChatStream, DomainError> {
        // Hold the job budget and journal exclusively until consumption or drop.
        let operation = self.operation.clone().lock_owned().await;
        let stream = match self.chain.complete_stream(request).await {
            Ok(stream) => stream,
            Err(error) => return Err(self.domain(error).await),
        };
        Ok(Box::pin(futures::stream::unfold(
            (stream, operation),
            |(mut stream, guard)| async move {
                use futures::StreamExt;
                let item = stream.next().await?;
                Some((item, (stream, guard)))
            },
        )))
    }
    async fn domain(&self, e: RunnerError) -> DomainError {
        let error = self.repair.abort.take().unwrap_or_else(|| match e.kind {
            ErrorKind::RateLimit => DomainError::QuotaExhausted {
                retry_after_secs: crate::api_http::parse_retry_after_hint(&e.message),
                scope_id: e.message,
            },
            ErrorKind::AuthFailure => DomainError::AuthRequired,
            ErrorKind::ContextLength | ErrorKind::InvalidRequest => {
                DomainError::InvalidRequest(e.message)
            }
            ErrorKind::ModelUnavailable => DomainError::NoEligibleRoute(e.message),
            _ => DomainError::Internal(e.to_string()),
        });
        if let Some(db) = &self.repair.database
            && let Err(storage) = db.finish_between_routes(&error).await
        {
            return storage;
        }
        error
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

    fn fallback_cfg(route_name: &str, base_url: &str, model: &str) -> HttpFallbackConfig {
        HttpFallbackConfig {
            route_name: route_name.into(),
            display_name: "Fallback".into(),
            base_url: base_url.into(),
            secret_ref: "env:UNUSED".into(),
            default_model: model.into(),
            max_context_tokens: 65_536,
            timeout_secs: 10,
            allow_external_data_egress: true,
        }
    }

    #[test]
    fn configured_http_routes_reject_banned_models() {
        for banned in ["gemini-4-argon", "models/gemini-4-argon", "gpt-6-latest"] {
            let cfg = fallback_cfg("fallback_test", "https://api.example.test/v1", banned);
            let err = HttpRoute::configured(&[cfg], |_| Ok("secret".into()))
                .err()
                .map(|e| e.kind);
            assert_eq!(
                err,
                Some(ErrorKind::Config),
                "expected HttpRoute::configured to reject banned model {banned}"
            );
        }
    }

    #[tokio::test]
    async fn configured_http_fallback_blocks_banned_models_in_non_streaming_and_streaming()
    -> TestResult {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let hits = Arc::new(AtomicUsize::new(0));
        let server_hits = hits.clone();
        let server = tokio::spawn(async move {
            while let Ok((_stream, _)) = listener.accept().await {
                server_hits.fetch_add(1, Ordering::SeqCst);
            }
        });

        let base_url = format!("http://{addr}/v1");
        let routes = HttpRoute::configured(
            &[fallback_cfg("fallback_safe", &base_url, "gpt-6-luna")],
            |_| Ok("test-key".into()),
        )?;
        let route = &routes[0];

        // Also test a StrictOpenAiCompatibleProvider whose default_model itself is banned.
        let banned_default_provider = StrictOpenAiCompatibleProvider {
            inner: OpenAiCompatibleProvider::with_client(
                OpenAiCompatibleConfig::vllm("gpt-6-latest"),
                reqwest::Client::new(),
            ),
            client: reqwest::Client::new(),
            base_url: base_url.clone(),
            api_key: Some(RedactedString::new("test-key".into())),
            default_model: "gpt-6-latest".into(),
            timeout: std::time::Duration::from_secs(5),
        };

        for banned in ["gemini-4-argon", "gpt-6-latest"] {
            let req = ChatRequest::new(vec![ChatMessage::user("hello")]).with_model(banned);
            let non_stream = route.provider.complete(&req).await;
            assert!(
                matches!(non_stream, Err(ref e) if e.kind == ErrorKind::ModelUnavailable),
                "expected ModelUnavailable for non-streaming {banned}, got {non_stream:?}"
            );
            let stream = route.provider.complete_stream(&req).await;
            let stream_err = stream.err();
            assert!(
                matches!(stream_err, Some(ref e) if e.kind == ErrorKind::ModelUnavailable),
                "expected ModelUnavailable for streaming {banned}, got {stream_err:?}"
            );
        }

        let default_req = ChatRequest::new(vec![ChatMessage::user("hello")]);
        assert!(matches!(
            banned_default_provider.complete(&default_req).await,
            Err(ref e) if e.kind == ErrorKind::ModelUnavailable
        ));
        assert!(matches!(
            banned_default_provider.complete_stream(&default_req).await,
            Err(ref e) if e.kind == ErrorKind::ModelUnavailable
        ));

        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert_eq!(
            hits.load(Ordering::SeqCst),
            0,
            "banned models must make ZERO upstream HTTP requests"
        );
        server.abort();
        Ok(())
    }
}
