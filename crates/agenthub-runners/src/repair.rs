use agenthub_core::{
    config::HttpPricing,
    errors::{DomainError, TimeoutStage, ValidationDiagnostic},
    models::JobContext,
    validation::ResponseValidator,
};
use chrono::Utc;
use embacle::{
    metrics::{MetricsProvider, MetricsReport},
    types::{
        ChatMessage, ChatRequest, ChatResponse, LlmProvider, ResponseFormat, RunnerError,
        TokenUsage,
    },
};
use rust_decimal::Decimal;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Instant,
};
use tracing::Instrument as _;

#[derive(Default)]
pub struct JobAbortLatch(Mutex<Option<DomainError>>);
impl JobAbortLatch {
    pub fn record(&self, error: DomainError) -> RunnerError {
        let mut lock = self.0.lock().unwrap_or_else(|e| e.into_inner());
        RunnerError::invalid_request(lock.get_or_insert(error).to_string())
    }
    pub fn check(&self) -> Result<(), RunnerError> {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map_or(Ok(()), |e| Err(RunnerError::invalid_request(e.to_string())))
    }
    pub(crate) fn status(&self) -> Option<DomainError> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
    pub fn take(&self) -> Option<DomainError> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
}
#[derive(Debug, Clone)]
pub struct PhysicalCallRecord {
    pub call_index: u8,
    pub route_name: &'static str,
    pub model: String,
    pub usage: Option<TokenUsage>,
    pub metrics: Option<MetricsReport>,
    pub cost_usd: Decimal,
    pub cost_confirmed: bool,
    pub succeeded: bool,
    pub duration_ms: u64,
    pub retry_after_secs: Option<u64>,
}
#[derive(Default)]
pub struct JobLedger(Mutex<Vec<PhysicalCallRecord>>);
impl JobLedger {
    pub fn records(&self) -> Vec<PhysicalCallRecord> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
    pub fn spent(&self) -> Decimal {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .fold(Decimal::ZERO, |acc, rec| {
                acc.checked_add(rec.cost_usd).unwrap_or(Decimal::MAX)
            })
    }
    pub(crate) fn push(&self, r: PhysicalCallRecord) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).push(r);
    }
}
pub(crate) fn cost(usage: &TokenUsage, price: &HttpPricing) -> Result<Decimal, RunnerError> {
    if !price.has_valid_bounds() {
        return Err(RunnerError::invalid_request(
            "HTTP pricing tariff out of bounds",
        ));
    }
    let overflow = || RunnerError::invalid_request("HTTP pricing calculation overflow");
    let input_tokens = u64::from(usage.prompt_tokens);
    let cached_tokens = u64::from(usage.cached_read_tokens.unwrap_or(0)).min(input_tokens);
    let total_write = u64::from(usage.cached_write_tokens.unwrap_or(0))
        .max(u64::from(usage.cached_write_1h_tokens.unwrap_or(0)))
        .min(input_tokens.saturating_sub(cached_tokens));
    let cache_write_12h = u64::from(usage.cached_write_1h_tokens.unwrap_or(0)).min(total_write);
    let cache_write_30m = total_write.saturating_sub(cache_write_12h);
    let plain_input =
        input_tokens.saturating_sub(cached_tokens + cache_write_30m + cache_write_12h);

    let input_mult = price.input_multiplier_for(input_tokens);
    let output_mult = price.output_multiplier_for(input_tokens);

    let plain_cost = Decimal::from(plain_input)
        .checked_mul(price.input_per_million_usd)
        .ok_or_else(overflow)?;
    let cached_cost = Decimal::from(cached_tokens)
        .checked_mul(price.cached_input_per_million_usd)
        .ok_or_else(overflow)?;
    let write_30m_cost = Decimal::from(cache_write_30m)
        .checked_mul(price.effective_cache_write_30m_rate())
        .ok_or_else(overflow)?;
    let write_12h_cost = Decimal::from(cache_write_12h)
        .checked_mul(price.effective_cache_write_12h_rate())
        .ok_or_else(overflow)?;

    let input_subtotal = plain_cost
        .checked_add(cached_cost)
        .and_then(|v| v.checked_add(write_30m_cost))
        .and_then(|v| v.checked_add(write_12h_cost))
        .and_then(|v| v.checked_mul(input_mult))
        .ok_or_else(overflow)?;

    let output_tokens =
        u64::from(usage.completion_tokens) + u64::from(usage.reasoning_tokens.unwrap_or(0));
    let output_subtotal = Decimal::from(output_tokens)
        .checked_mul(price.output_per_million_usd)
        .and_then(|v| v.checked_mul(output_mult))
        .ok_or_else(overflow)?;

    input_subtotal
        .checked_add(output_subtotal)
        .and_then(|v| v.checked_div(Decimal::from(1_000_000)))
        .ok_or_else(overflow)
}

pub const DEFAULT_REPAIR_PROMPT: &str = "Fix the listed validation diagnostics strictly using source files in /workspace.\n\n{{diagnostics}}";

pub struct ValidationRepairExecutor {
    pub job: Arc<JobContext>,
    pub(crate) database: Option<Arc<crate::journal::JobDatabase>>,
    pub validator: Option<Arc<dyn ResponseValidator>>,
    pub pricing: HashMap<String, HttpPricing>,
    pub abort: JobAbortLatch,
    pub ledger: Arc<JobLedger>,
    pub(crate) cancel: tokio_util::sync::CancellationToken,
}

impl ValidationRepairExecutor {
    pub fn has_validator(&self) -> bool {
        self.validator.is_some()
            || self.job.validators.iter().any(|v| {
                matches!(
                    v,
                    agenthub_core::models::ValidatorSpec::ExternalCommand { .. }
                )
            })
    }
    pub fn new(
        job: Arc<JobContext>,
        validator: Option<Arc<dyn ResponseValidator>>,
        pricing: HashMap<String, HttpPricing>,
    ) -> Self {
        Self {
            job,
            validator,
            pricing,
            database: None,
            abort: JobAbortLatch::default(),
            ledger: Arc::default(),
            cancel: Default::default(),
        }
    }
    pub fn with_database(
        mut self,
        db: Arc<crate::journal::JobDatabase>,
    ) -> Result<Self, DomainError> {
        if !Arc::ptr_eq(&db.job, &self.job) {
            return Err(DomainError::InvalidRequest(
                "job database context mismatch".into(),
            ));
        }
        self.database = Some(db);
        Ok(self)
    }
    pub fn with_cancellation(mut self, cancel: tokio_util::sync::CancellationToken) -> Self {
        self.cancel = cancel;
        self
    }
    pub(crate) fn remaining(&self) -> std::time::Duration {
        (self.job.deadline_at - Utc::now())
            .to_std()
            .unwrap_or_default()
    }
    pub(crate) fn deadline_error(&self) -> RunnerError {
        self.abort.record(DomainError::Timeout {
            stage: TimeoutStage::JobDeadline,
        })
    }
    pub(crate) async fn with_deadline<T>(
        &self,
        f: impl Future<Output = Result<T, RunnerError>>,
    ) -> Result<T, RunnerError> {
        tokio::select! {
            biased;
            () = self.cancel.cancelled() => Err(self.abort.record(DomainError::Cancelled)),
            result = tokio::time::timeout(self.remaining(), f) => result.map_err(|_| self.deadline_error())?,
        }
    }
    pub(crate) fn check(&self) -> Result<(), RunnerError> {
        self.abort.check()?;
        if self.cancel.is_cancelled() {
            return Err(self.abort.record(DomainError::Cancelled));
        }
        if Utc::now() >= self.job.deadline_at {
            return Err(self.abort.record(DomainError::Timeout {
                stage: TimeoutStage::JobDeadline,
            }));
        }
        let requires_validator = self.job.schema_path.is_some()
            || self.job.validators.iter().any(|v| {
                matches!(
                    v,
                    agenthub_core::models::ValidatorSpec::ExternalCommand { .. }
                )
            });
        if requires_validator && self.validator.is_none() {
            return Err(self.abort.record(DomainError::PolicyDenied(
                "validated job requires a ResponseValidator".into(),
            )));
        }
        Ok(())
    }
    pub(crate) fn check_request(&self, request: &ChatRequest) -> Result<(), RunnerError> {
        self.check()?;
        if matches!(
            request.response_format,
            Some(ResponseFormat::JsonSchema { .. })
        ) && self.validator.is_none()
        {
            return Err(self.abort.record(DomainError::PolicyDenied(
                "JSON Schema requires a ResponseValidator".into(),
            )));
        }
        Ok(())
    }
    fn valid_price(&self, model: &str) -> Option<&HttpPricing> {
        self.pricing
            .get(model)
            .filter(|price| price.has_valid_bounds())
    }
    pub(crate) fn paid_bound(
        &self,
        req: &mut ChatRequest,
        default_model: &str,
    ) -> Result<(HttpPricing, u32, Decimal), RunnerError> {
        let model = req.model.as_deref().unwrap_or(default_model);
        let price = self.valid_price(model).ok_or_else(|| {
            self.abort.record(DomainError::PolicyDenied(format!(
                "missing or invalid http_pricing for {model}"
            )))
        })?;
        let max = *req.max_tokens.get_or_insert(32_768);
        let estimated = crate::api_http::estimate_input_tokens(req, &[]);
        let prompt = u32::try_from(estimated).map_err(|_| {
            self.abort
                .record(DomainError::PolicyDenied("oversized HTTP request".into()))
        })?;
        let upper = crate::api_http::estimate_upper_bound(req, &[], price, max, 0)
            .map_err(|e| self.abort.record(DomainError::PolicyDenied(e.message)))?;
        let budget = self
            .job
            .max_cost_usd
            .min(self.job.routing_policy.max_cost_usd);
        if budget <= Decimal::ZERO
            || self
                .ledger
                .spent()
                .checked_add(upper)
                .is_none_or(|total| total > budget)
        {
            return Err(self.abort.record(DomainError::QuotaBudgetExceeded(
                "projected HTTP cost exceeds job budget".into(),
            )));
        }
        Ok((price.clone(), prompt, upper))
    }

    pub async fn run(
        &self,
        route: &'static str,
        provider: Arc<dyn LlmProvider>,
        paid: bool,
        request: &ChatRequest,
    ) -> Result<ChatResponse, RunnerError> {
        let span = tracing::info_span!(
            "runner_attempt",
            job_id = %self.job.job_id,
            route = route,
            traceparent = self.job.traceparent.as_deref().unwrap_or("")
        );
        self.run_inner(route, provider, paid, request)
            .instrument(span)
            .await
    }

    async fn run_inner(
        &self,
        route: &'static str,
        provider: Arc<dyn LlmProvider>,
        paid: bool,
        request: &ChatRequest,
    ) -> Result<ChatResponse, RunnerError> {
        let mut current = request.clone();
        let requested_model = request.model.as_deref().unwrap_or(provider.default_model());
        for turn in 0..=self.job.max_repair_turns {
            self.check_request(&current)?;
            let bound = if paid {
                Some(self.paid_bound(&mut current, provider.default_model())?)
            } else {
                None
            };
            if let Some(db) = &self.database {
                if paid && turn == 0 {
                    db.begin_http(route, requested_model)
                        .await
                        .map_err(|e| self.abort.record(e))?;
                }
                db.dispatch().await.map_err(|e| self.abort.record(e))?;
            }
            let metered = MetricsProvider::new(Box::new(provider.clone()));
            let start = Instant::now();
            let response = metered.complete(&current).await;
            let report = metered.report();
            let mut call_cost = Decimal::ZERO;
            let mut cost_confirmed = if response.is_err() {
                matches!(
                    self.abort.status(),
                    Some(DomainError::QuotaExhausted { .. })
                )
            } else {
                false
            };
            let mut policy_error = None;
            if let (Ok(resp), Some((requested, _, upper))) = (&response, &bound) {
                if let Some(db) = &self.database {
                    db.report_model(Some(resp.model.clone())).await;
                }
                let has_prompt = crate::api_http::has_prompt(&current);
                match (&resp.usage, self.valid_price(&resp.model)) {
                    (Some(u), Some(p)) => match cost(u, p) {
                        Ok(computed) => {
                            call_cost = computed;
                            cost_confirmed = !resp.model.is_empty()
                                && resp.model == requested_model
                                && crate::api_http::consistent_usage(
                                    u,
                                    has_prompt,
                                    !resp.content.is_empty()
                                        || resp
                                            .tool_calls
                                            .as_ref()
                                            .is_some_and(|calls| !calls.is_empty()),
                                );
                        }
                        Err(err) => {
                            call_cost = *upper;
                            policy_error = Some(DomainError::PolicyDenied(err.message));
                        }
                    },
                    (usage, price) => {
                        call_cost = usage
                            .as_ref()
                            .and_then(|u| cost(u, requested).ok())
                            .unwrap_or(*upper);
                        policy_error = Some(DomainError::PolicyDenied(if price.is_none() {
                            format!(
                                "missing or invalid http_pricing for returned model {}",
                                resp.model
                            )
                        } else {
                            "paid route omitted usage".into()
                        }));
                    }
                }
                if has_prompt && resp.usage.as_ref().is_some_and(|u| u.prompt_tokens == 0) {
                    policy_error = Some(DomainError::UnknownOutcome(
                        "paid route reported zero tokens for a nonempty prompt".into(),
                    ));
                }
            }
            let retry_after_secs = response.as_ref().err().and_then(|err| {
                (err.kind == embacle::types::ErrorKind::RateLimit)
                    .then(|| crate::api_http::parse_retry_after_hint(&err.message))
                    .flatten()
            });
            let record = PhysicalCallRecord {
                call_index: turn,
                route_name: route,
                model: response
                    .as_ref()
                    .map_or_else(|_| provider.default_model().into(), |r| r.model.clone()),
                usage: response.as_ref().ok().and_then(|r| r.usage.clone()),
                metrics: report.as_ref().ok().cloned(),
                cost_usd: call_cost,
                cost_confirmed,
                succeeded: response.is_ok() && policy_error.is_none() && report.is_ok(),
                duration_ms: start.elapsed().as_millis() as u64,
                retry_after_secs,
            };
            self.ledger.push(record.clone());
            report.map_err(|e| self.abort.record(DomainError::StorageFault(e.to_string())))?;
            if let Some(error) = policy_error {
                return Err(self.abort.record(error));
            }
            let resp = response.map_err(|e| {
                if turn > 0 {
                    self.abort
                        .record(DomainError::RepairRouteFault(format!("{route}: {e}")))
                } else {
                    e
                }
            })?;
            self.check()?;
            if paid
                && self.ledger.spent()
                    > self
                        .job
                        .max_cost_usd
                        .min(self.job.routing_policy.max_cost_usd)
            {
                return Err(self.abort.record(DomainError::QuotaBudgetExceeded(
                    "actual cost exceeds job budget".into(),
                )));
            }
            if embacle::fallback::is_empty_completion(&resp) {
                return Err(self.abort.record(DomainError::UnknownOutcome(
                    "empty provider response".into(),
                )));
            }
            let Some(val) = &self.validator else {
                return Ok(resp);
            };
            let validator = Arc::clone(val);
            let content = resp.content.clone();
            let validation_res =
                tokio::task::spawn_blocking(move || validator.try_validate(&content))
                    .await
                    .map_err(|e| {
                        self.abort
                            .record(DomainError::Internal(format!("validator task failed: {e}")))
                    })?;
            let diagnostics = match validation_res {
                Ok(()) => return Ok(resp),
                Err(DomainError::ValidationFailed { diagnostics }) => diagnostics,
                Err(err) => return Err(self.abort.record(err)),
            };
            if turn == self.job.max_repair_turns {
                return Err(self
                    .abort
                    .record(DomainError::ValidationFailed { diagnostics }));
            }
            if let Some(db) = &self.database {
                db.finish(
                    &record,
                    agenthub_db::lease::AttemptResult::ValidationFailed,
                    crate::journal::Next::Repair,
                    None,
                )
                .await
                .map_err(|e| self.abort.record(e))?;
            }
            current.messages.push(ChatMessage::assistant(resp.content));
            current
                .messages
                .push(ChatMessage::user(render_repair_prompt(
                    self.job.repair_prompt_template.as_deref(),
                    turn + 1,
                    &diagnostics,
                )));
        }
        Err(self
            .abort
            .record(DomainError::Internal("invalid repair turn limit".into())))
    }
}

fn sanitize_diag_field(s: &str, max_bytes: usize) -> String {
    let mut end = s.len().min(max_bytes);
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end]
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace("```", "\\u0060\\u0060\\u0060")
}

pub fn render_repair_prompt(
    template: Option<&str>,
    attempt: u8,
    diagnostics: &[ValidationDiagnostic],
) -> String {
    let sanitized: Vec<ValidationDiagnostic> = diagnostics
        .iter()
        .map(|d| ValidationDiagnostic {
            rule: sanitize_diag_field(&d.rule, 128),
            json_pointer: sanitize_diag_field(&d.json_pointer, 512),
            source_ref: d.source_ref.as_deref().map(|v| sanitize_diag_field(v, 512)),
            expected: d.expected.as_deref().map(|v| sanitize_diag_field(v, 2048)),
            actual: d.actual.as_deref().map(|v| sanitize_diag_field(v, 2048)),
            message: sanitize_diag_field(&d.message, 2048),
        })
        .collect();
    let json_payload = serde_json::to_string_pretty(&sanitized).unwrap_or_else(|_| "[]".into());
    let fenced_block = format!(
        "<validation_diagnostics untrusted=\"true\">\n{json_payload}\n</validation_diagnostics>"
    );

    let tpl = template.unwrap_or(DEFAULT_REPAIR_PROMPT);
    let attempt_str = attempt.to_string();
    let mut out = String::with_capacity(tpl.len() + fenced_block.len() + 16);
    let mut rest = tpl;
    let mut saw_diagnostics = false;

    while !rest.is_empty() {
        let next_diag = rest.find("{{diagnostics}}");
        let next_att = rest.find("{{attempt}}");
        match (next_diag, next_att) {
            (Some(d), Some(a)) if d <= a => {
                out.push_str(&rest[..d]);
                out.push_str(&fenced_block);
                saw_diagnostics = true;
                rest = &rest[d + "{{diagnostics}}".len()..];
            }
            (Some(_), Some(a)) => {
                out.push_str(&rest[..a]);
                out.push_str(&attempt_str);
                rest = &rest[a + "{{attempt}}".len()..];
            }
            (Some(d), None) => {
                out.push_str(&rest[..d]);
                out.push_str(&fenced_block);
                saw_diagnostics = true;
                rest = &rest[d + "{{diagnostics}}".len()..];
            }
            (None, Some(a)) => {
                out.push_str(&rest[..a]);
                out.push_str(&attempt_str);
                rest = &rest[a + "{{attempt}}".len()..];
            }
            (None, None) => {
                out.push_str(rest);
                break;
            }
        }
    }

    if !saw_diagnostics {
        if !out.ends_with('\n') && !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&fenced_block);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn dec(value: &str) -> Result<Decimal, rust_decimal::Error> {
        Decimal::from_str(value)
    }

    #[test]
    fn cost_bills_cache_write_30m_and_12h_and_long_context_multipliers_with_exact_decimal()
    -> Result<(), Box<dyn std::error::Error>> {
        let price = HttpPricing {
            input_per_million_usd: dec("2.00")?,
            cached_input_per_million_usd: dec("0.20")?,
            output_per_million_usd: dec("10.00")?,
            cache_write_30m_per_million_usd: Some(dec("2.50")?),
            cache_write_12h_per_million_usd: Some(dec("4.00")?),
            long_context_threshold_tokens: Some(272_000),
            long_context_input_multiplier: Some(dec("2.0")?),
            long_context_output_multiplier: Some(dec("1.5")?),
        };

        // Below threshold (100K <= 272K):
        // plain = 100K - (40K + 20K + 10K) = 30K * 2.0 = 60_000
        // cached = 40K * 0.2 = 8_000
        // write_30m = 20K * 2.5 = 50_000
        // write_12h = 10K * 4.0 = 40_000
        // output = (6K + 4K) * 10.0 = 100_000
        // total = 258_000 / 1_000_000 = $0.258
        let short_usage = TokenUsage::new(100_000, 6_000, 110_000)
            .with_cache(Some(40_000), Some(30_000))
            .with_cache_write_1h(Some(10_000))
            .with_reasoning(Some(4_000));
        assert_eq!(cost(&short_usage, &price)?, dec("0.258")?);

        // Exactly AT threshold (272_000) stays at 1.0x:
        // plain = 272K * 2.0 = 544_000; output = 10K * 10.0 = 100_000 -> $0.644
        let boundary_usage = TokenUsage::new(272_000, 10_000, 282_000);
        assert_eq!(cost(&boundary_usage, &price)?, dec("0.644")?);

        // Above threshold (300_000 > 272_000): 2.0x on ALL input components + 1.5x on output:
        // plain = 100K * 2.0 = 200_000
        // cached = 100K * 0.2 = 20_000
        // write_30m = 50K * 2.5 = 125_000
        // write_12h = 50K * 4.0 = 200_000
        // input_subtotal = 545_000 * 2.0 = 1_090_000
        // output_subtotal = (7K + 3K) * 10.0 * 1.5 = 150_000
        // total = 1_240_000 / 1_000_000 = $1.24
        let long_usage = TokenUsage::new(300_000, 7_000, 310_000)
            .with_cache(Some(100_000), Some(100_000))
            .with_cache_write_1h(Some(50_000))
            .with_reasoning(Some(3_000));
        assert_eq!(cost(&long_usage, &price)?, dec("1.24")?);

        // When cache_write_* rates are omitted, cache writes fall back to input_per_million_usd.
        let legacy_price = HttpPricing {
            input_per_million_usd: dec("3.00")?,
            cached_input_per_million_usd: dec("0.30")?,
            output_per_million_usd: dec("15.00")?,
            ..HttpPricing::default()
        };
        let fallback_usage = TokenUsage::new(100_000, 10_000, 110_000)
            .with_cache(Some(20_000), Some(30_000))
            .with_cache_write_1h(Some(10_000));
        // plain = 50K * 3.0 + write_30m = 20K * 3.0 + write_12h = 10K * 3.0 = 80K * 3.0 = 240_000
        // cached = 20K * 0.3 = 6_000
        // output = 10K * 15.0 = 150_000
        // total = 396_000 / 1_000_000 = $0.396
        assert_eq!(cost(&fallback_usage, &legacy_price)?, dec("0.396")?);

        // Oversized rates and multipliers are rejected by valid_price, and Decimal overflow returns Err.
        let overflow_price = HttpPricing {
            input_per_million_usd: Decimal::MAX,
            ..HttpPricing::default()
        };
        let huge_usage = TokenUsage::new(100, 10, 110);
        assert!(cost(&huge_usage, &overflow_price).is_err());

        let job = agenthub_core::models::JobContext {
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
                max_cost_usd: Decimal::ONE,
            },
            request_body_sha256: None,
            previous_job_id: None,
            session_affinity: None,
            deadline_at: Utc::now() + chrono::TimeDelta::minutes(5),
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
        let mut pricing = HashMap::new();
        pricing.insert(
            "too_high_rate".into(),
            HttpPricing {
                input_per_million_usd: dec("1000000.000001")?,
                ..HttpPricing::default()
            },
        );
        pricing.insert(
            "too_high_mult".into(),
            HttpPricing {
                input_per_million_usd: Decimal::ONE,
                long_context_input_multiplier: Some(dec("100.000001")?),
                ..HttpPricing::default()
            },
        );
        pricing.insert(
            "valid_max".into(),
            HttpPricing {
                input_per_million_usd: Decimal::from(1_000_000),
                long_context_input_multiplier: Some(Decimal::from(100)),
                ..HttpPricing::default()
            },
        );
        let exec = ValidationRepairExecutor::new(Arc::new(job), None, pricing);
        assert!(exec.valid_price("too_high_rate").is_none());
        assert!(exec.valid_price("too_high_mult").is_none());
        assert!(exec.valid_price("valid_max").is_some());
        Ok(())
    }

    #[test]
    fn cost_and_upper_bound_reject_out_of_range_rates_and_multipliers_without_overflow()
    -> Result<(), Box<dyn std::error::Error>> {
        let small_usage = TokenUsage::new(10, 5, 15);
        let small_req = ChatRequest::new(vec![ChatMessage::user("hi")]);

        let high_rate = HttpPricing {
            input_per_million_usd: Decimal::from(1_000_001),
            cached_input_per_million_usd: Decimal::ONE,
            output_per_million_usd: Decimal::ONE,
            ..HttpPricing::default()
        };
        assert!(cost(&small_usage, &high_rate).is_err());
        assert!(crate::api_http::estimate_upper_bound(&small_req, &[], &high_rate, 16, 0).is_err());

        let high_input_mult = HttpPricing {
            input_per_million_usd: Decimal::ONE,
            cached_input_per_million_usd: Decimal::ONE,
            output_per_million_usd: Decimal::ONE,
            long_context_threshold_tokens: Some(10),
            long_context_input_multiplier: Some(Decimal::from(101)),
            long_context_output_multiplier: Some(Decimal::ONE),
            ..HttpPricing::default()
        };
        assert!(cost(&small_usage, &high_input_mult).is_err());
        assert!(
            crate::api_http::estimate_upper_bound(&small_req, &[], &high_input_mult, 16, 0)
                .is_err()
        );

        let high_output_mult = HttpPricing {
            input_per_million_usd: Decimal::ONE,
            cached_input_per_million_usd: Decimal::ONE,
            output_per_million_usd: Decimal::ONE,
            long_context_threshold_tokens: Some(10),
            long_context_input_multiplier: Some(Decimal::ONE),
            long_context_output_multiplier: Some(Decimal::from(101)),
            ..HttpPricing::default()
        };
        assert!(cost(&small_usage, &high_output_mult).is_err());
        assert!(
            crate::api_http::estimate_upper_bound(&small_req, &[], &high_output_mult, 16, 0)
                .is_err()
        );

        let valid_boundary = HttpPricing {
            input_per_million_usd: Decimal::from(1_000_000),
            cached_input_per_million_usd: Decimal::from(1_000_000),
            output_per_million_usd: Decimal::from(1_000_000),
            long_context_threshold_tokens: Some(10),
            long_context_input_multiplier: Some(Decimal::from(100)),
            long_context_output_multiplier: Some(Decimal::from(100)),
            ..HttpPricing::default()
        };
        assert!(cost(&small_usage, &valid_boundary).is_ok());
        assert!(
            crate::api_http::estimate_upper_bound(&small_req, &[], &valid_boundary, 16, 0).is_ok()
        );
        Ok(())
    }
}
