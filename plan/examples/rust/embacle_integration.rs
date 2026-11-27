//! Эталонная склейка доменного контекста `agenthub` с `embacle =0.48.1`.
//!
//! Закрытые инварианты:
//! 1. `HttpFallbackTier` принимает реальные трейты `HttpContextBuilder` и `ResponseValidator`
//!    (никаких заглушек `|_resp| Ok(())`!) — непроверенная смета не может пройти через HTTP-резерв!
//! 2. На платном HTTP-маршруте отсутствие `resp.usage` или отсутствие фактической `resp.model`
//!    в явной таблице `http_pricing` трактуется как ошибка (`PolicyDenied`), а НЕ `0.0`!
//! 3. Ошибка `metered.report()` не глотается; каждый вызов пишется в `ledger` (и в БД через callback)
//!    с учётом общего бюджета `job_budget`.
//! 4. `complete_stream()` запрещён при `enable_smeta_validator == true`, а для обычного чата
//!    оборачивает `ChatStream` собственным счётчиком `MeteredStream` (т.к. `MetricsProvider::complete_stream`
//!    в `embacle 0.48.1` делегирует без учёта).

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use embacle::fallback::{FallbackProvider, QuotaCooldowns, ResponsePolicy};
use embacle::http_api::{OpenAiCompatibleConfig, OpenAiCompatibleProvider};
use embacle::metrics::{MetricsProvider, MetricsReport};
use embacle::types::{
    ChatMessage, ChatRequest, ChatResponse, ChatStream, LlmCapabilities, LlmProvider, RunnerError,
    StreamChunk, TokenUsage,
};
use futures::Stream;
use rust_decimal::Decimal;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub enum NonFallbackAbort {
    LeaseLost,
    StorageFault(String),
    PolicyDenied(String),
    BudgetExceeded(String),
    DeadlineExceeded,
    Cancelled,
    UnknownOutcome(String),
    RepairRouteFault(String),
    ValidationExhausted(String),
}

#[derive(Debug, Default)]
pub struct JobAbortLatch {
    inner: Mutex<Option<NonFallbackAbort>>,
}

impl JobAbortLatch {
    pub fn record(&self, abort: NonFallbackAbort) -> RunnerError {
        let msg = format!("{abort:?}");
        if let Ok(mut guard) = self.inner.lock() {
            *guard = Some(abort);
        }
        // `ErrorKind::InvalidRequest` имеет `is_provider_fault() == false`,
        // поэтому `FallbackProvider` с `ResponsePolicy::strict()` немедленно прерывает цепочку!
        RunnerError::invalid_request(msg)
    }

    pub fn take(&self) -> Option<NonFallbackAbort> {
        self.inner.lock().ok().and_then(|mut g| g.take())
    }
}

/// Диагностика валидации (в реальном workspace импортируется из `agenthub_core::validation`).
#[derive(Debug, Clone)]
pub struct ValidationDiagnostic {
    pub rule: String,
    pub json_pointer: String,
    pub source_ref: Option<String>,
    pub expected: String,
    pub actual: String,
    pub message: String,
}

/// Трейт валидации ответов (в реальном workspace импортируется из `agenthub_core::validation` —
/// точное совпадение сигнатуры с `specs/01-workspace-and-core.md`!).
pub trait ResponseValidator: Send + Sync {
    fn validate(&self, raw_json: &str) -> Result<(), Vec<ValidationDiagnostic>>;
}

fn format_diagnostics(diags: &[ValidationDiagnostic]) -> String {
    diags
        .iter()
        .map(|d| {
            format!(
                "- [{}] {} (source_ref={}): expected={}, actual={} — {}",
                d.rule,
                d.json_pointer,
                d.source_ref.as_deref().unwrap_or("n/a"),
                d.expected,
                d.actual,
                d.message
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Построитель HTTP-контекста (упаковывает нормализованные чанки + координаты + схему в лимит окна).
pub trait HttpContextBuilder: Send + Sync {
    fn build_http_request(
        &self,
        job_ctx: &JobContextRef,
        base_req: &ChatRequest,
        model: &str,
    ) -> Result<ChatRequest, RunnerError>;
}

#[derive(Debug, Clone)]
pub struct ModelPricePerMillion {
    pub input_usd: Decimal,
    pub cached_input_usd: Decimal,
    pub output_usd: Decimal,
}

#[derive(Debug, Clone)]
pub struct PhysicalCallRecord {
    pub call_index: u32,
    pub is_repair: bool,
    pub route_name: &'static str,
    pub model: String,
    pub usage: Option<TokenUsage>,
    pub metrics: Option<MetricsReport>,
    pub estimated_cost_usd: Decimal,
    pub succeeded: bool,
}

#[derive(Debug, Default)]
pub struct JobSpendTracker {
    spent_usd: Mutex<Decimal>,
    records: Mutex<Vec<PhysicalCallRecord>>,
}

impl JobSpendTracker {
    pub fn spent(&self) -> Decimal {
        self.spent_usd.lock().map(|g| *g).unwrap_or(Decimal::MAX)
    }

    pub fn push(&self, rec: PhysicalCallRecord) {
        if let Ok(mut s) = self.spent_usd.lock() {
            *s += rec.estimated_cost_usd;
        }
        if let Ok(mut r) = self.records.lock() {
            r.push(rec);
        }
    }
}

#[derive(Debug, Clone)]
pub struct JobContextRef {
    pub job_id: Uuid,
    pub allow_external_egress: bool,
    pub allow_paid_fallback: bool,
    pub requires_local_tools: bool,
    pub requires_raw_pdf_vision: bool,
    pub enable_smeta_validator: bool,
    pub max_repair_turns: u8,
    pub max_cost_usd: Decimal,
    pub deadline_at: DateTime<Utc>,
}

#[async_trait]
pub trait PinnedExecutor: Send + Sync {
    fn route_name(&self) -> &'static str;
    fn default_model(&self) -> &str;
    fn is_paid_http(&self) -> bool;
    async fn invoke_once(&self, req: &ChatRequest) -> Result<ChatResponse, RunnerError>;
}

struct PhysicalCallProvider {
    exec: Arc<dyn PinnedExecutor>,
    models: Vec<String>,
}

#[async_trait]
impl LlmProvider for PhysicalCallProvider {
    fn name(&self) -> &'static str {
        self.exec.route_name()
    }

    fn display_name(&self) -> &str {
        self.exec.route_name()
    }

    fn capabilities(&self) -> LlmCapabilities {
        LlmCapabilities::SYSTEM_MESSAGES
            | LlmCapabilities::JSON_MODE
            | LlmCapabilities::RESPONSE_FORMAT
    }

    fn default_model(&self) -> &str {
        self.exec.default_model()
    }

    fn available_models(&self) -> &[String] {
        &self.models
    }

    async fn complete(&self, request: &ChatRequest) -> Result<ChatResponse, RunnerError> {
        self.exec.invoke_once(request).await
    }

    async fn complete_stream(&self, _request: &ChatRequest) -> Result<ChatStream, RunnerError> {
        Err(RunnerError::config(
            "validated jobs use progress SSE and emit one committed result",
        ))
    }

    async fn health_check(&self) -> Result<bool, RunnerError> {
        Ok(true)
    }
}

pub fn compute_explicit_cost(usage: &TokenUsage, price: &ModelPricePerMillion) -> Decimal {
    let million = Decimal::from(1_000_000u64);
    let cached = usage.cached_read_tokens.unwrap_or(0);
    let uncached_prompt = usage.prompt_tokens.saturating_sub(cached);
    let completion = usage
        .completion_tokens
        .saturating_add(usage.reasoning_tokens.unwrap_or(0));

    (Decimal::from(uncached_prompt) * price.input_usd
        + Decimal::from(cached) * price.cached_input_usd
        + Decimal::from(completion) * price.output_usd)
        / million
}

const DEFAULT_PAID_MAX_OUTPUT_TOKENS: u32 = 4096;
const PER_MESSAGE_FRAMING_TOKENS: usize = 16;
const REQUEST_OVERHEAD_TOKENS: usize = 256;

/// Гарантированная верхняя оценка стоимости платного HTTP-вызова ДО отправки провайдеру.
///
/// Инварианты:
/// 1. Выставляет явный `req.max_tokens = Some(effective_max_tokens)` в самом отправляемом `ChatRequest`,
///    чтобы провайдер физически не мог сгенерировать больше выходных токенов, чем учтено в бюджете.
/// 2. Сериализует весь `ChatRequest` в JSON (включая `messages`, роли, `tools`, `tool_choice`, `response_format`),
///    и использует верхнюю границу `1 байт UTF-8 <= 1 BPE-токен` + накладные расходы фрейминга сообщений,
///    поэтому оценка не может быть занижена ни на коротких сообщениях, ни на кириллице, ни на больших JSON-схемах.
pub fn enforce_and_estimate_paid_upper_bound(
    req: &mut ChatRequest,
    price: &ModelPricePerMillion,
) -> Result<(u32, u32, Decimal), RunnerError> {
    let effective_max_output = req.max_tokens.unwrap_or(DEFAULT_PAID_MAX_OUTPUT_TOKENS);
    req.max_tokens = Some(effective_max_output);

    let wire_bytes = serde_json::to_vec(req)
        .map_err(|e| RunnerError::invalid_request(format!("failed to serialize ChatRequest: {e}")))?
        .len();
    let framing_tokens = req
        .messages
        .len()
        .saturating_mul(PER_MESSAGE_FRAMING_TOKENS)
        .saturating_add(REQUEST_OVERHEAD_TOKENS);
    let prompt_tokens_upper = wire_bytes
        .saturating_add(framing_tokens)
        .max(1)
        .min(u32::MAX as usize) as u32;

    let est_usage = TokenUsage::new(
        prompt_tokens_upper,
        effective_max_output,
        prompt_tokens_upper.saturating_add(effective_max_output),
    );
    Ok((
        prompt_tokens_upper,
        effective_max_output,
        compute_explicit_cost(&est_usage, price),
    ))
}

/// Цикл валидации и ограниченного ремонта НА ОДНОМ ЗАКРЕПЛЁННОМ МАРШРУТЕ.
pub async fn run_pinned_with_repair(
    exec: Arc<dyn PinnedExecutor>,
    job_ctx: &JobContextRef,
    pricing: &HashMap<String, ModelPricePerMillion>,
    initial_req: &ChatRequest,
    validator: Option<&dyn ResponseValidator>,
    abort_latch: &JobAbortLatch,
    tracker: &Arc<JobSpendTracker>,
) -> Result<ChatResponse, RunnerError> {
    let mut current_req = initial_req.clone();

    for turn in 0..=job_ctx.max_repair_turns {
        let is_repair = turn > 0;
        if Utc::now() >= job_ctx.deadline_at {
            return Err(abort_latch.record(NonFallbackAbort::DeadlineExceeded));
        }

        let paid_precheck = if exec.is_paid_http() {
            let model_key = current_req
                .model
                .as_deref()
                .unwrap_or_else(|| exec.default_model())
                .to_owned();
            let Some(requested_price) = pricing.get(&model_key) else {
                return Err(abort_latch.record(NonFallbackAbort::PolicyDenied(format!(
                    "missing explicit pricing for paid model {model_key}"
                ))));
            };
            // Важно: выставляем явный `current_req.max_tokens` в отправляемом запросе!
            let (_pt, _ot, est_max_cost) =
                enforce_and_estimate_paid_upper_bound(&mut current_req, requested_price)?;
            let projected_total = tracker.spent() + est_max_cost;
            if job_ctx.max_cost_usd <= Decimal::ZERO || projected_total > job_ctx.max_cost_usd {
                return Err(abort_latch.record(NonFallbackAbort::BudgetExceeded(format!(
                    "projected job cost {projected_total} (spent {} + est_max {est_max_cost}) > max {}",
                    tracker.spent(),
                    job_ctx.max_cost_usd
                ))));
            }
            Some((requested_price.clone(), est_max_cost))
        } else {
            None
        };

        let metered = MetricsProvider::new(Box::new(PhysicalCallProvider {
            exec: Arc::clone(&exec),
            models: vec![exec.default_model().to_owned()],
        }));

        let call_res = metered.complete(&current_req).await;
        let (report_opt, report_err) = match metered.report() {
            Ok(r) => (Some(r), None),
            Err(e) => (None, Some(e)),
        };

        match call_res {
            Err(err) => {
                tracker.push(PhysicalCallRecord {
                    call_index: u32::from(turn),
                    is_repair,
                    route_name: exec.route_name(),
                    model: exec.default_model().to_owned(),
                    usage: None,
                    metrics: report_opt,
                    estimated_cost_usd: Decimal::ZERO,
                    succeeded: false,
                });
                if let Some(re) = report_err {
                    return Err(abort_latch.record(NonFallbackAbort::StorageFault(re.to_string())));
                }
                if is_repair {
                    return Err(
                        abort_latch.record(NonFallbackAbort::RepairRouteFault(err.to_string()))
                    );
                }
                return Err(err);
            }
            Ok(resp) => {
                let (call_cost, policy_err) = if let Some((requested_price, est_max_cost)) =
                    paid_precheck.as_ref()
                {
                    match resp.usage.as_ref() {
                        None => (
                            *est_max_cost,
                            Some(NonFallbackAbort::PolicyDenied(format!(
                                "paid HTTP provider {} omitted TokenUsage",
                                exec.route_name()
                            ))),
                        ),
                        Some(usage) => match pricing.get(&resp.model) {
                            None => (
                                compute_explicit_cost(usage, requested_price),
                                Some(NonFallbackAbort::PolicyDenied(format!(
                                    "actual response model '{}' missing from explicit http_pricing",
                                    resp.model
                                ))),
                            ),
                            Some(price) => (compute_explicit_cost(usage, price), None),
                        },
                    }
                } else {
                    (Decimal::ZERO, None)
                };

                // Всегда фиксируем выполненный физический вызов в tracker ДО возврата любых post-call ошибок!
                tracker.push(PhysicalCallRecord {
                    call_index: u32::from(turn),
                    is_repair,
                    route_name: exec.route_name(),
                    model: resp.model.clone(),
                    usage: resp.usage.clone(),
                    metrics: report_opt,
                    estimated_cost_usd: call_cost,
                    succeeded: policy_err.is_none() && report_err.is_none(),
                });

                if let Some(pe) = policy_err {
                    return Err(abort_latch.record(pe));
                }
                if let Some(re) = report_err {
                    return Err(abort_latch.record(NonFallbackAbort::StorageFault(re.to_string())));
                }

                if job_ctx.enable_smeta_validator && validator.is_none() {
                    return Err(abort_latch.record(NonFallbackAbort::PolicyDenied(
                        "enable_smeta_validator=true requires a ResponseValidator".into(),
                    )));
                }

                // Если передан ЛЮБОЙ ResponseValidator (включая пользовательскую JSON Schema при enable_smeta_validator=false) —
                // он обязательно исполняется!
                let Some(val) = validator else {
                    return Ok(resp);
                };

                match val.validate(&resp.content) {
                    Ok(()) => return Ok(resp),
                    Err(diags) if turn < job_ctx.max_repair_turns => {
                        let rendered = format_diagnostics(&diags);
                        current_req
                            .messages
                            .push(ChatMessage::assistant(resp.content.clone()));
                        current_req.messages.push(ChatMessage::user(format!(
                            "В предыдущем ответе обнаружены ошибки валидации модели:\n{rendered}\n\
                             Исправь только указанные поля, опираясь на исходные данные. \
                             Если расхождение присутствует в исходном документе, зафиксируй его \
                             через source_discrepancy=true с корректным пересчётом."
                        )));
                    }
                    Err(diags) => {
                        return Err(abort_latch.record(NonFallbackAbort::ValidationExhausted(
                            format_diagnostics(&diags),
                        )));
                    }
                }
            }
        }
    }

    Err(abort_latch.record(NonFallbackAbort::ValidationExhausted(
        "repair budget exhausted".into(),
    )))
}

/// Потоковая обёртка для обычного чата: фиксирует факт завершения/обрыва, оценку токенов и стоимость в `JobSpendTracker`.
struct MeteredChatStream {
    inner: ChatStream,
    route_name: &'static str,
    model: String,
    pricing: Option<ModelPricePerMillion>,
    prompt_tokens_est: u32,
    tracker: Arc<JobSpendTracker>,
    output_chars: usize,
    recorded: bool,
}

impl MeteredChatStream {
    fn record_once(&mut self, succeeded: bool) {
        if self.recorded {
            return;
        }
        self.recorded = true;
        let est_output_tokens = ((self.output_chars / 2).max(1)).min(u32::MAX as usize) as u32;
        let usage = TokenUsage::new(
            self.prompt_tokens_est,
            est_output_tokens,
            self.prompt_tokens_est.saturating_add(est_output_tokens),
        );
        let estimated_cost_usd = self
            .pricing
            .as_ref()
            .map(|p| compute_explicit_cost(&usage, p))
            .unwrap_or(Decimal::ZERO);
        self.tracker.push(PhysicalCallRecord {
            call_index: 0,
            is_repair: false,
            route_name: self.route_name,
            model: self.model.clone(),
            usage: Some(usage),
            metrics: None,
            estimated_cost_usd,
            succeeded,
        });
    }
}

impl Stream for MeteredChatStream {
    type Item = Result<StreamChunk, RunnerError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.inner.as_mut().poll_next(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(chunk))) => {
                self.output_chars += chunk.delta.len();
                if chunk.is_final {
                    self.record_once(true);
                }
                Poll::Ready(Some(Ok(chunk)))
            }
            Poll::Ready(Some(Err(err))) => {
                self.record_once(false);
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(None) => {
                self.record_once(true);
                Poll::Ready(None)
            }
        }
    }
}

impl Drop for MeteredChatStream {
    fn drop(&mut self) {
        self.record_once(false);
    }
}

pub struct HttpFallbackTier {
    route_name: &'static str,
    inner: Arc<OpenAiCompatibleProvider>,
    default_model: String,
    job_ctx: Arc<JobContextRef>,
    context_builder: Arc<dyn HttpContextBuilder>,
    validator: Option<Arc<dyn ResponseValidator>>,
    pricing: Arc<HashMap<String, ModelPricePerMillion>>,
    abort_latch: Arc<JobAbortLatch>,
    tracker: Arc<JobSpendTracker>,
    available_models: Vec<String>,
}

struct HttpPinnedExec {
    route_name: &'static str,
    default_model: String,
    inner: Arc<OpenAiCompatibleProvider>,
}

#[async_trait]
impl PinnedExecutor for HttpPinnedExec {
    fn route_name(&self) -> &'static str {
        self.route_name
    }

    fn default_model(&self) -> &str {
        &self.default_model
    }

    fn is_paid_http(&self) -> bool {
        true
    }

    async fn invoke_once(&self, req: &ChatRequest) -> Result<ChatResponse, RunnerError> {
        self.inner.complete(req).await
    }
}

#[async_trait]
impl LlmProvider for HttpFallbackTier {
    fn name(&self) -> &'static str {
        self.route_name
    }

    fn display_name(&self) -> &str {
        self.route_name
    }

    fn capabilities(&self) -> LlmCapabilities {
        self.inner.capabilities()
    }

    fn default_model(&self) -> &str {
        &self.default_model
    }

    fn available_models(&self) -> &[String] {
        &self.available_models
    }

    async fn complete(&self, request: &ChatRequest) -> Result<ChatResponse, RunnerError> {
        let routed_req =
            self.context_builder
                .build_http_request(&self.job_ctx, request, &self.default_model)?;

        let exec: Arc<dyn PinnedExecutor> = Arc::new(HttpPinnedExec {
            route_name: self.route_name,
            default_model: self.default_model.clone(),
            inner: Arc::clone(&self.inner),
        });

        run_pinned_with_repair(
            exec,
            &self.job_ctx,
            &self.pricing,
            &routed_req,
            self.validator.as_deref(),
            &self.abort_latch,
            &self.tracker,
        )
        .await
    }

    async fn complete_stream(&self, request: &ChatRequest) -> Result<ChatStream, RunnerError> {
        if self.job_ctx.enable_smeta_validator || self.validator.is_some() {
            return Err(self.abort_latch.record(NonFallbackAbort::PolicyDenied(
                "validated jobs (smeta or custom JSON Schema) cannot stream raw unvalidated chunks"
                    .into(),
            )));
        }
        if Utc::now() >= self.job_ctx.deadline_at {
            return Err(self.abort_latch.record(NonFallbackAbort::DeadlineExceeded));
        }

        let mut routed_req =
            self.context_builder
                .build_http_request(&self.job_ctx, request, &self.default_model)?;

        let model_key = routed_req
            .model
            .as_deref()
            .unwrap_or(&self.default_model)
            .to_owned();
        let Some(price) = self.pricing.get(&model_key).cloned() else {
            return Err(self
                .abort_latch
                .record(NonFallbackAbort::PolicyDenied(format!(
                    "missing explicit pricing for paid streaming model {model_key}"
                ))));
        };
        // Выставляем явный `routed_req.max_tokens` в отправляемом streaming-запросе!
        let (prompt_tokens_est, _max_out, est_max_cost) =
            enforce_and_estimate_paid_upper_bound(&mut routed_req, &price)?;
        let projected_total = self.tracker.spent() + est_max_cost;
        if self.job_ctx.max_cost_usd <= Decimal::ZERO || projected_total > self.job_ctx.max_cost_usd
        {
            return Err(self
                .abort_latch
                .record(NonFallbackAbort::BudgetExceeded(format!(
                    "streaming projected cost {projected_total} > max {}",
                    self.job_ctx.max_cost_usd
                ))));
        }

        let raw_stream = self.inner.complete_stream(&routed_req).await?;
        Ok(Box::pin(MeteredChatStream {
            inner: raw_stream,
            route_name: self.route_name,
            model: model_key,
            pricing: Some(price),
            prompt_tokens_est,
            tracker: Arc::clone(&self.tracker),
            output_chars: 0,
            recorded: false,
        }))
    }

    async fn health_check(&self) -> Result<bool, RunnerError> {
        self.inner.health_check().await
    }
}

pub fn build_job_fallback_chain(
    cli_tier: Option<Box<dyn LlmProvider>>,
    http_fallbacks: Vec<(&'static str, OpenAiCompatibleConfig)>,
    job_ctx: Arc<JobContextRef>,
    context_builder: Arc<dyn HttpContextBuilder>,
    validator: Option<Arc<dyn ResponseValidator>>,
    pricing: Arc<HashMap<String, ModelPricePerMillion>>,
    abort_latch: Arc<JobAbortLatch>,
    tracker: Arc<JobSpendTracker>,
) -> Result<FallbackProvider, RunnerError> {
    let mut tiers: Vec<Box<dyn LlmProvider>> = Vec::new();
    if let Some(cli) = cli_tier {
        tiers.push(cli);
    }

    let http_allowed = job_ctx.allow_paid_fallback
        && job_ctx.allow_external_egress
        && !job_ctx.requires_local_tools
        && !job_ctx.requires_raw_pdf_vision;

    if http_allowed {
        for (route_name, cfg) in http_fallbacks {
            let default_model = cfg.default_model.clone();
            let inner = Arc::new(OpenAiCompatibleProvider::new(cfg)?);
            tiers.push(Box::new(HttpFallbackTier {
                route_name,
                inner,
                available_models: vec![default_model.clone()],
                default_model,
                job_ctx: Arc::clone(&job_ctx),
                context_builder: Arc::clone(&context_builder),
                validator: validator.clone(),
                pricing: Arc::clone(&pricing),
                abort_latch: Arc::clone(&abort_latch),
                tracker: Arc::clone(&tracker),
            }));
        }
    }

    let per_job_cooldowns = QuotaCooldowns::default();
    Ok(FallbackProvider::new(tiers)?
        .with_fallthrough(ResponsePolicy::strict())
        .with_cooldowns(per_job_cooldowns))
}
