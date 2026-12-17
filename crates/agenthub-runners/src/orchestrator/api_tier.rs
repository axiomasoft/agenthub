use crate::{
    api_http::{self, CallOutcome},
    http_context::HttpFallbackContextBuilder,
    journal::{JobDatabase, Next, db_error},
    repair::{PhysicalCallRecord, ValidationRepairExecutor, cost, render_repair_prompt},
};
use agenthub_core::{
    AccountId,
    config::HttpPricing,
    eligibility::check_model_effort,
    errors::DomainError,
    models::{
        CatalogTarget, FailoverPolicy, JobContext, ProviderKind, ReasoningEffort, TargetSelector,
        is_banned_model_id,
    },
};
use agenthub_db::{DbError, api_accounts, catalog, lease::AttemptResult};
use async_trait::async_trait;
use embacle::types::*;
use rust_decimal::{Decimal, RoundingStrategy};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

pub(crate) fn target_context_window(target: &CatalogTarget) -> u64 {
    target.capabilities.context_window_tokens.unwrap_or(
        if target.provider == ProviderKind::Gemini {
            900_000
        } else {
            240_000
        },
    )
}

pub(crate) fn filter_targets(
    job: &JobContext,
    has_attachments: bool,
    selector: Option<&TargetSelector>,
    mut targets: Vec<CatalogTarget>,
) -> Vec<CatalogTarget> {
    let p = &job.routing_policy;
    if !job.allow_external_egress
        || !p.allow_external_egress
        || p.requires_local_tools
        || (p.requested_account_id.is_none()
            && !(p.allow_paid_fallback && p.failover_policy == FailoverPolicy::PoolThenHttp))
    {
        return Vec::new();
    }
    targets.retain(|target| {
        target.kind == "api"
            && !is_banned_model_id(&target.model_id)
            && (!p.requires_raw_pdf_vision
                || (target.provider.supports_raw_pdf_vision()
                    && target.capabilities.raw_pdf_vision))
            && (!has_attachments
                || (target.capabilities.supports_attachments
                    && target.capabilities.normalized_files))
            && p.requested_account_id
                .is_none_or(|id| id == target.account_id)
            && (p.requested_account_id.is_none() || p.failover_policy == FailoverPolicy::None)
            && p.explicit_model
                .as_ref()
                .is_none_or(|model| model == &target.model_id)
            && p.allows_provider(target.provider)
            && check_model_effort(target, &target.model_id, p.requested_effort).is_ok()
            && selector.is_none_or(|selector| {
                selector.matches(
                    target.account_id,
                    provider_name(target.provider),
                    &target.model_id,
                )
            })
    });
    targets
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SettlementDecision {
    Confirmed {
        cost_usd: Decimal,
        exceeded_upper_bound: bool,
    },
    UnknownOutcome,
}

pub(crate) fn evaluate_settlement(
    target: &CatalogTarget,
    reported_model: &str,
    usage: Option<&TokenUsage>,
    price: &HttpPricing,
    upper_bound: Decimal,
) -> SettlementDecision {
    let priced_model =
        api_http::matches_tariff_model(target.provider, &target.model_id, reported_model);
    let Some(usage) = usage.filter(|_| priced_model) else {
        return SettlementDecision::UnknownOutcome;
    };
    let Ok(actual_cost) = cost(usage, price) else {
        return SettlementDecision::UnknownOutcome;
    };
    let actual_cost = actual_cost.round_dp_with_strategy(6, RoundingStrategy::AwayFromZero);
    SettlementDecision::Confirmed {
        cost_usd: actual_cost,
        exceeded_upper_bound: actual_cost > upper_bound,
    }
}

pub(super) struct ApiTier {
    pub repair: Arc<ValidationRepairExecutor>,
    pub database: Arc<JobDatabase>,
    pub context: Arc<HttpFallbackContextBuilder>,
    pub selector: Option<TargetSelector>,
    pub has_attachments: bool,
    pub max_reasoning_effort: ReasoningEffort,
    pub client: api_http::ApiClients,
}

impl ApiTier {
    pub(super) async fn targets(&self) -> Result<(i64, Vec<CatalogTarget>), RunnerError> {
        let job = &self.repair.job;
        let p = &job.routing_policy;
        if !job.allow_external_egress
            || !p.allow_external_egress
            || p.requires_local_tools
            || (p.requested_account_id.is_none()
                && !(p.allow_paid_fallback && p.failover_policy == FailoverPolicy::PoolThenHttp))
        {
            return Ok((0, Vec::new()));
        }
        let (revision, targets) =
            catalog::list_tenant_catalog(&self.database.pool, job.tenant_id, &self.database.node)
                .await
                .map_err(|err| self.repair.abort.record(db_error(err)))?;
        let targets = filter_targets(job, self.has_attachments, self.selector.as_ref(), targets);
        Ok((revision, targets))
    }

    async fn run_account(
        &self,
        target: &CatalogTarget,
        request: &ChatRequest,
    ) -> Result<ChatResponse, RunnerError> {
        if is_banned_model_id(&target.model_id) {
            return Err(self.repair.abort.record(DomainError::PolicyDenied(format!(
                "model '{}' is banned",
                target.model_id
            ))));
        }
        let context_window = target_context_window(target);
        let (mut request, raw_pdfs) = self.context.build_for_api_with_pdfs(
            &self.repair.job,
            request,
            &target.model_id,
            context_window,
        )?;
        let account = target.account_id;
        let model = target.model_id.as_str();
        for turn in 0..=self.repair.job.max_repair_turns {
            self.repair.check_request(&request)?;
            let authorized = self
                .authorize(account, model, turn, &request, &raw_pdfs)
                .await;
            let (target, price, prepared) = authorized.map_err(|error| {
                if turn == 0 {
                    error
                } else {
                    self.repair
                        .abort
                        .record(DomainError::RepairRouteFault(error.message))
                }
            })?;
            let start = Instant::now();
            let outcome =
                self.repair
                    .with_deadline(async {
                        Ok(api_http::send(
                            &self.client,
                            prepared.request,
                            &target,
                            prepared.has_prompt,
                        )
                        .await)
                    })
                    .await
                    .unwrap_or(CallOutcome::Unknown);
            let mut record = PhysicalCallRecord {
                call_index: turn,
                route_name: self.name(),
                model: target.model_id.clone(),
                usage: None,
                metrics: None,
                cost_usd: Default::default(),
                cost_confirmed: false,
                succeeded: false,
                duration_ms: start.elapsed().as_millis() as u64,
                retry_after_secs: None,
            };
            let reported_model = match &outcome {
                CallOutcome::Response(response) => Some(response.model.clone()),
                _ => None,
            };
            if let Some(reported) = reported_model {
                self.database.report_model(Some(reported)).await;
            }
            let (result, status, next) = self.handle_outcome(
                outcome,
                &target,
                &price,
                prepared.upper_bound,
                &mut request,
                turn,
                &mut record,
            );
            record.succeeded = result.is_ok() && matches!(status, AttemptResult::Completed);
            self.repair.ledger.push(record.clone());
            self.database
                .finish(
                    &record,
                    status,
                    next,
                    result.as_ref().ok().filter(|_| record.succeeded),
                )
                .await
                .map_err(|err| self.repair.abort.record(err))?;
            if !matches!(next, Next::ApiRepair) {
                return result;
            }
        }
        Err(self
            .repair
            .abort
            .record(DomainError::Internal("invalid API repair limit".into())))
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_outcome(
        &self,
        outcome: CallOutcome,
        target: &CatalogTarget,
        price: &HttpPricing,
        upper_bound: Decimal,
        request: &mut ChatRequest,
        turn: u8,
        record: &mut PhysicalCallRecord,
    ) -> (Result<ChatResponse, RunnerError>, AttemptResult, Next) {
        let unknown = || {
            self.repair.abort.record(DomainError::UnknownOutcome(
                "API generation charge is unconfirmed".into(),
            ))
        };
        match outcome {
            CallOutcome::Rejected(error) => {
                record.cost_confirmed = true;
                let status = match error.kind {
                    ErrorKind::RateLimit => AttemptResult::RateLimited,
                    ErrorKind::AuthFailure => AttemptResult::AuthExpired,
                    _ => AttemptResult::Rejected,
                };
                let next = if turn == 0
                    && self
                        .repair
                        .job
                        .routing_policy
                        .requested_account_id
                        .is_none()
                    && matches!(
                        status,
                        AttemptResult::RateLimited | AttemptResult::AuthExpired
                    ) {
                    Next::Route
                } else {
                    Next::Terminal
                };
                let error = if turn == 0 {
                    error
                } else {
                    self.repair
                        .abort
                        .record(DomainError::RepairRouteFault(error.message))
                };
                (Err(error), status, next)
            }
            CallOutcome::PermanentQuotaExhausted(detail) => {
                record.cost_confirmed = true;
                record.cost_usd = Decimal::ZERO;
                let error = self.repair.abort.record(DomainError::QuotaExhausted {
                    scope_id: detail,
                    retry_after_secs: None,
                });
                (Err(error), AttemptResult::RateLimited, Next::Terminal)
            }
            CallOutcome::TransientRateLimit {
                error,
                retry_after_secs,
            } => {
                tracing::warn!(
                    job_id = %self.repair.job.job_id,
                    account_id = %target.account_id,
                    model = %target.model_id,
                    retry_after_secs,
                    "api_transient_rate_limit"
                );
                record.cost_confirmed = true;
                record.retry_after_secs = retry_after_secs;
                let status = AttemptResult::RateLimited;
                let next = if turn == 0
                    && self
                        .repair
                        .job
                        .routing_policy
                        .requested_account_id
                        .is_none()
                {
                    Next::Route
                } else {
                    Next::Terminal
                };
                let error = if turn == 0 {
                    error
                } else {
                    self.repair
                        .abort
                        .record(DomainError::RepairRouteFault(error.message))
                };
                (Err(error), status, next)
            }
            CallOutcome::Unknown => (
                Err(unknown()),
                AttemptResult::UnknownOutcome,
                Next::Terminal,
            ),
            CallOutcome::Response(response) => {
                record.usage = response.usage.clone();
                match evaluate_settlement(
                    target,
                    &response.model,
                    record.usage.as_ref(),
                    price,
                    upper_bound,
                ) {
                    SettlementDecision::UnknownOutcome => (
                        Err(unknown()),
                        AttemptResult::UnknownOutcome,
                        Next::Terminal,
                    ),
                    SettlementDecision::Confirmed {
                        cost_usd,
                        exceeded_upper_bound,
                    } => {
                        record.cost_usd = cost_usd;
                        if exceeded_upper_bound {
                            tracing::warn!(
                                job_id = %self.repair.job.job_id,
                                account_id = %target.account_id,
                                model = %target.model_id,
                                reported_model = %response.model,
                                actual_cost_usd = %record.cost_usd,
                                upper_bound_usd = %upper_bound,
                                "api_cost_exceeded_upper_bound"
                            );
                        }
                        record.cost_confirmed = true;
                        self.validate(response, request, turn)
                    }
                }
            }
        }
    }

    async fn authorize(
        &self,
        account: AccountId,
        model: &str,
        turn: u8,
        request: &ChatRequest,
        raw_pdfs: &[crate::http_context::RawPdfAttachment],
    ) -> Result<(CatalogTarget, HttpPricing, api_http::ApiHttp), RunnerError> {
        loop {
            self.repair.check()?;
            let (revision, targets) = self.targets().await?;
            let target = targets
                .into_iter()
                .find(|t| t.account_id == account && t.model_id == model)
                .ok_or_else(|| RunnerError::model_unavailable("API target revoked"))?;
            match target.availability.as_str() {
                "auth_expired" => {
                    return Err(RunnerError::auth_failure(
                        "API account requires credentials",
                    ));
                }
                "cooldown" => {
                    return Err(RunnerError::rate_limit(
                        self.name(),
                        "API account is cooling down",
                    ));
                }
                "disabled" => return Err(RunnerError::model_unavailable("API account disabled")),
                _ => {}
            }
            let price = target
                .pricing
                .as_ref()
                .and_then(HttpPricing::from_catalog)
                .ok_or_else(|| RunnerError::invalid_request("API target has no valid tariff"))?;
            let connection =
                match api_accounts::connection(&self.database.pool, account, revision).await {
                    Ok(connection) => connection,
                    Err(DbError::ApiCatalogChanged) => continue,
                    Err(err) => return Err(self.api_error(err, turn)),
                };
            let policy = &self.repair.job.routing_policy;
            let effort = match policy.requested_effort {
                Some(effort) if effort <= self.max_reasoning_effort => Some(effort),
                None if target.allowed_efforts.is_empty() => None,
                None => Some(
                    target
                        .allowed_efforts
                        .iter()
                        .copied()
                        .filter(|effort| {
                            *effort
                                <= target
                                    .default_effort
                                    .unwrap_or(self.max_reasoning_effort)
                                    .min(self.max_reasoning_effort)
                        })
                        .max()
                        .ok_or_else(|| {
                            RunnerError::model_unavailable(
                                "API target has no effort within the preset limit",
                            )
                        })?,
                ),
                Some(_) => {
                    return Err(RunnerError::invalid_request(
                        "Requested effort exceeds the preset limit",
                    ));
                }
            };
            // Gemini 2.5 needs a bounded wire default even without catalog effort choices.
            let wire_effort = effort.or_else(|| {
                (target.provider == ProviderKind::Gemini
                    && target.model_id.starts_with("gemini-2.5-"))
                .then_some(ReasoningEffort::High.min(self.max_reasoning_effort))
            });
            let prepared = api_http::prepare(
                &self.client,
                &connection,
                &target,
                &price,
                request.clone(),
                wire_effort,
                policy.require_native_schema,
                raw_pdfs,
            )?;
            match self
                .database
                .dispatch_api(&target, effort, revision, turn, prepared.upper_bound)
                .await
            {
                Ok(()) => return Ok((target, price, prepared)),
                Err(DbError::ApiCatalogChanged) => {}
                Err(DbError::LeaseConflict) if policy.requested_account_id.is_some() => {
                    self.repair
                        .with_deadline(async {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            Ok(())
                        })
                        .await?;
                }
                Err(err) => return Err(self.api_error(err, turn)),
            }
        }
    }

    fn api_error(&self, error: DbError, turn: u8) -> RunnerError {
        match error {
            DbError::ApiAccountUnavailable => RunnerError::model_unavailable(error.to_string()),
            DbError::ApiAccountBudgetExceeded
                if turn == 0
                    && self
                        .repair
                        .job
                        .routing_policy
                        .requested_account_id
                        .is_none() =>
            {
                RunnerError::model_unavailable(error.to_string())
            }
            DbError::LeaseConflict if turn == 0 => {
                RunnerError::rate_limit(self.name(), error.to_string())
            }
            _ => self.repair.abort.record(db_error(error)),
        }
    }

    fn validate(
        &self,
        response: ChatResponse,
        request: &mut ChatRequest,
        turn: u8,
    ) -> (Result<ChatResponse, RunnerError>, AttemptResult, Next) {
        if response.finish_reason.as_deref() != Some("stop")
            || embacle::fallback::is_empty_completion(&response)
        {
            let error = self.repair.abort.record(DomainError::ValidationFailed {
                diagnostics: Vec::new(),
            });
            return (Err(error), AttemptResult::ValidationFailed, Next::Terminal);
        }
        let diagnostics = match self
            .repair
            .validator
            .as_ref()
            .map(|validator| validator.try_validate(&response.content))
        {
            None | Some(Ok(())) => return (Ok(response), AttemptResult::Completed, Next::Terminal),
            Some(Err(DomainError::ValidationFailed { diagnostics })) => diagnostics,
            Some(Err(err)) => {
                let error = self.repair.abort.record(err);
                return (Err(error), AttemptResult::ValidationFailed, Next::Terminal);
            }
        };
        if turn == self.repair.job.max_repair_turns {
            let error = self
                .repair
                .abort
                .record(DomainError::ValidationFailed { diagnostics });
            return (Err(error), AttemptResult::ValidationFailed, Next::Terminal);
        }
        request
            .messages
            .push(ChatMessage::assistant(&response.content));
        request
            .messages
            .push(ChatMessage::user(render_repair_prompt(
                self.repair.job.repair_prompt_template.as_deref(),
                turn + 1,
                &diagnostics,
            )));
        (
            Ok(response),
            AttemptResult::ValidationFailed,
            Next::ApiRepair,
        )
    }
    async fn complete_over_targets<F, Fut>(
        &self,
        targets: Vec<CatalogTarget>,
        mut run: F,
    ) -> Result<ChatResponse, RunnerError>
    where
        F: FnMut(CatalogTarget) -> Fut,
        Fut: std::future::Future<Output = Result<ChatResponse, RunnerError>>,
    {
        let mut error = RunnerError::model_unavailable("No eligible API account");
        for target in targets {
            let next = run(target).await;
            match next {
                Err(err)
                    if err.kind.is_provider_fault()
                        && self.repair.abort.check().is_ok()
                        && self
                            .repair
                            .job
                            .routing_policy
                            .requested_account_id
                            .is_none() =>
                {
                    error = err;
                }
                result => return result,
            }
        }
        Err(error)
    }
}

#[async_trait]
impl LlmProvider for ApiTier {
    fn name(&self) -> &'static str {
        "http_api"
    }
    fn display_name(&self) -> &str {
        "Metered API accounts"
    }
    fn capabilities(&self) -> LlmCapabilities {
        LlmCapabilities::RESPONSE_FORMAT | LlmCapabilities::MAX_TOKENS | LlmCapabilities::STREAMING
    }
    fn default_model(&self) -> &str {
        self.repair
            .job
            .routing_policy
            .explicit_model
            .as_deref()
            .unwrap_or("pool/auto")
    }
    fn available_models(&self) -> &[String] {
        &[]
    }
    async fn health_check(&self) -> Result<bool, RunnerError> {
        Ok(!self.targets().await?.1.is_empty())
    }
    async fn complete(&self, request: &ChatRequest) -> Result<ChatResponse, RunnerError> {
        let targets = self.targets().await?.1;
        self.complete_over_targets(targets, |target| async move {
            self.run_account(&target, request).await
        })
        .await
    }
    async fn complete_stream(&self, request: &ChatRequest) -> Result<ChatStream, RunnerError> {
        let response = self.complete(request).await?;
        Ok(Box::pin(futures::stream::iter([
            Ok(StreamChunk {
                delta: response.content,
                is_final: false,
                finish_reason: None,
            }),
            Ok(StreamChunk {
                delta: String::new(),
                is_final: true,
                finish_reason: response.finish_reason,
            }),
        ])))
    }
}

fn provider_name(provider: ProviderKind) -> &'static str {
    match provider {
        ProviderKind::Gemini => "gemini",
        ProviderKind::OpenAi => "openai",
        ProviderKind::OpenAiCompatible => "openai_compatible",
        _ => "",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agenthub_core::{
        JobId, TenantId,
        models::{ExecutionMode, ModelCapabilities, RoutingPolicy, SandboxPolicy, SchemaMode},
    };
    use chrono::Utc;
    use std::path::PathBuf;
    use std::str::FromStr;

    fn make_target(
        provider: ProviderKind,
        model_id: &str,
        raw_pdf_vision: bool,
        context_window_tokens: Option<u64>,
    ) -> CatalogTarget {
        CatalogTarget {
            account_id: AccountId::new_v4(),
            kind: "api".into(),
            provider,
            label: format!("{model_id}-label"),
            model_id: model_id.into(),
            display_name: model_id.into(),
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
                context_window_tokens,
                max_output_tokens: None,
            },
            pricing: None,
            quota_group: "test".into(),
            billing_mode: "metered_api".into(),
            billing_tier: None,
            availability: "ready".into(),
            cooldown_until: None,
            quota_summary: None,
        }
    }

    fn make_job(requires_raw_pdf_vision: bool) -> JobContext {
        JobContext {
            tenant_id: TenantId::new_v4(),
            job_id: JobId::new_v4(),
            caller_project: "test".into(),
            execution_mode: ExecutionMode::Sync,
            preset_slug: None,
            preset_version: None,
            snapshot_dir: PathBuf::from("/tmp/snapshot"),
            snapshot_sha256: "abc".into(),
            schema_path: None,
            schema_sha256: None,
            out_dir: PathBuf::from("/tmp/out"),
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
                requires_raw_pdf_vision,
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
        }
    }

    #[test]
    fn target_context_window_uses_capability_or_provider_default() {
        let gem_default = make_target(ProviderKind::Gemini, "gemini-4-hydrogen", true, None);
        assert_eq!(target_context_window(&gem_default), 900_000);

        let openai_default = make_target(ProviderKind::OpenAi, "gpt-6.2-sol", true, None);
        assert_eq!(target_context_window(&openai_default), 240_000);

        let explicit = make_target(ProviderKind::OpenAi, "gpt-6.2-sol", true, Some(400_000));
        assert_eq!(target_context_window(&explicit), 400_000);
    }

    #[test]
    fn filter_targets_allows_raw_pdf_vision_only_when_capability_and_provider_allow() {
        let vision_ok = make_target(ProviderKind::Gemini, "gemini-4-hydrogen", true, None);
        let vision_no = make_target(ProviderKind::OpenAi, "gpt-4.1-mini", false, None);
        let compat_forced = make_target(ProviderKind::OpenAiCompatible, "qwen2.5", true, None);
        let mut job = make_job(true);
        job.routing_policy.allowed_providers = vec![
            ProviderKind::OpenAi,
            ProviderKind::Gemini,
            ProviderKind::OpenAiCompatible,
        ];
        let filtered = filter_targets(
            &job,
            true,
            None,
            vec![vision_ok.clone(), vision_no, compat_forced],
        );
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].account_id, vision_ok.account_id);
    }

    #[tokio::test]
    async fn permanent_quota_exhausted_terminates_without_failing_over_to_second_target()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };

        let mut file = tempfile::NamedTempFile::new()?;
        std::io::Write::write_all(&mut file, b"test-secret-key\n")?;
        let secret_ref = format!("file:{}", file.path().display());

        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/nonexistent")?;
        pool.close().await;
        let price = HttpPricing {
            input_per_million_usd: Decimal::new(2, 0),
            cached_input_per_million_usd: Decimal::new(2, 1),
            output_per_million_usd: Decimal::new(10, 0),
            ..HttpPricing::default()
        };

        for (status_line, body) in [
            (
                "402 Payment Required",
                r#"{"error":{"code":"credit_balance_exhausted","message":"No credit"}}"#,
            ),
            (
                "429 Too Many Requests",
                r#"{"error":{"code":"insufficient_quota","message":"Permanent quota exhausted"}}"#,
            ),
        ] {
            let job = Arc::new(make_job(false));
            let db = Arc::new(JobDatabase::new(
                pool.clone(),
                job.clone(),
                "node".into(),
                "owner".into(),
                0,
                1,
                PathBuf::from("/tmp/results"),
            ));
            let repair = Arc::new(
                ValidationRepairExecutor::new(job.clone(), None, Default::default())
                    .with_database(db.clone())?,
            );
            let tier = ApiTier {
                repair: repair.clone(),
                database: db,
                context: Arc::new(HttpFallbackContextBuilder {
                    compiled_system_prompt: "system".into(),
                    base_contains_task: true,
                }),
                selector: None,
                has_attachments: false,
                max_reasoning_effort: ReasoningEffort::High,
                client: api_http::client()?,
            };

            let l1 = TcpListener::bind("127.0.0.1:0").await?;
            let a1 = l1.local_addr()?;
            let resp1 = format!(
                "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let s1 = tokio::spawn(async move {
                if let Ok((mut sock, _)) = l1.accept().await {
                    let mut buf = [0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    let _ = sock.write_all(resp1.as_bytes()).await;
                    let _ = sock.shutdown().await;
                }
            });

            let l2 = TcpListener::bind("127.0.0.1:0").await?;
            let a2 = l2.local_addr()?;
            let srv2_hits = Arc::new(AtomicUsize::new(0));
            let hits_clone = srv2_hits.clone();
            let s2 = tokio::spawn(async move {
                if let Ok((mut sock, _)) = l2.accept().await {
                    hits_clone.fetch_add(1, Ordering::SeqCst);
                    let _ = sock.shutdown().await;
                }
            });

            let t1 = make_target(ProviderKind::OpenAi, "gpt-6.2-sol", false, None);
            let t2 = make_target(ProviderKind::OpenAi, "gpt-6.2-sol", false, None);
            let origins = [format!("http://{a1}"), format!("http://{a2}")];
            let mut idx = 0usize;

            let outcome_result = tier
                .complete_over_targets(vec![t1, t2], |target| {
                    let origin = origins[idx].clone();
                    idx += 1;
                    let secret_ref = secret_ref.clone();
                    let tier_ref = &tier;
                    let price_ref = &price;
                    async move {
                        let conn = api_accounts::ApiConnection {
                            origin,
                            secret_ref,
                            timeout_secs: 5,
                        };
                        let mut req = ChatRequest::new(vec![ChatMessage::user("audit")]);
                        let prepared = api_http::prepare(
                            &tier_ref.client,
                            &conn,
                            &target,
                            price_ref,
                            req.clone(),
                            Some(ReasoningEffort::Low),
                            false,
                            &[],
                        )?;
                        let outcome = api_http::send(
                            &tier_ref.client,
                            prepared.request,
                            &target,
                            prepared.has_prompt,
                        )
                        .await;
                        let mut record = PhysicalCallRecord {
                            call_index: 0,
                            route_name: "http_api",
                            model: target.model_id.clone(),
                            usage: None,
                            metrics: None,
                            cost_usd: Decimal::ZERO,
                            cost_confirmed: false,
                            succeeded: false,
                            duration_ms: 0,
                            retry_after_secs: None,
                        };
                        let (res, attempt_status, next) = tier_ref.handle_outcome(
                            outcome,
                            &target,
                            price_ref,
                            prepared.upper_bound,
                            &mut req,
                            0,
                            &mut record,
                        );
                        assert!(record.cost_confirmed);
                        assert_eq!(record.cost_usd, Decimal::ZERO);
                        assert_eq!(attempt_status, AttemptResult::RateLimited);
                        assert!(matches!(next, Next::Terminal));
                        res
                    }
                })
                .await;

            assert!(outcome_result.is_err());
            assert!(matches!(
                repair.abort.take(),
                Some(DomainError::QuotaExhausted {
                    retry_after_secs: None,
                    ..
                })
            ));
            let _ = s1.await;
            s2.abort();
            assert_eq!(
                srv2_hits.load(Ordering::SeqCst),
                0,
                "2nd target must receive ZERO requests on {status_line}"
            );
        }
        Ok(())
    }

    #[test]
    fn evaluate_settlement_settles_actual_cost_when_exceeding_upper_bound()
    -> Result<(), Box<dyn std::error::Error>> {
        let target = make_target(ProviderKind::OpenAi, "gpt-6.2-sol", true, None);
        let price = HttpPricing {
            input_per_million_usd: Decimal::from_str("2.00")?,
            cached_input_per_million_usd: Decimal::from_str("0.20")?,
            output_per_million_usd: Decimal::from_str("10.00")?,
            ..HttpPricing::default()
        };
        // Actual cost = (100_000 * 2 + 10_000 * 10) / 1_000_000 = $0.30 > upper_bound ($0.10)
        let usage = TokenUsage::new(100_000, 10_000, 110_000);
        let decision = evaluate_settlement(
            &target,
            "gpt-6.2-sol-2026-11-17",
            Some(&usage),
            &price,
            Decimal::from_str("0.10")?,
        );
        assert_eq!(
            decision,
            SettlementDecision::Confirmed {
                cost_usd: Decimal::from_str("0.300000")?,
                exceeded_upper_bound: true,
            }
        );

        // Missing usage or mismatched/blacklisted model still returns UnknownOutcome
        assert_eq!(
            evaluate_settlement(
                &target,
                "gpt-6.2-sol",
                None,
                &price,
                Decimal::from_str("1.00")?
            ),
            SettlementDecision::UnknownOutcome
        );
        assert_eq!(
            evaluate_settlement(
                &target,
                "gpt-6.2-sol-latest",
                Some(&usage),
                &price,
                Decimal::from_str("1.00")?
            ),
            SettlementDecision::UnknownOutcome
        );
        Ok(())
    }

    #[tokio::test]
    async fn permanent_quota_exhausted_on_repair_turn_latches_quota_exhausted_not_repair_fault()
    -> Result<(), Box<dyn std::error::Error>> {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/nonexistent")?;
        pool.close().await;
        let job = Arc::new(make_job(false));
        let db = Arc::new(JobDatabase::new(
            pool,
            job.clone(),
            "node".into(),
            "owner".into(),
            0,
            1,
            PathBuf::from("/tmp/results"),
        ));
        let repair = Arc::new(
            ValidationRepairExecutor::new(job, None, Default::default())
                .with_database(db.clone())?,
        );
        let tier = ApiTier {
            repair: repair.clone(),
            database: db,
            context: Arc::new(HttpFallbackContextBuilder {
                compiled_system_prompt: "system".into(),
                base_contains_task: true,
            }),
            selector: None,
            has_attachments: false,
            max_reasoning_effort: ReasoningEffort::High,
            client: api_http::client()?,
        };
        let target = make_target(ProviderKind::OpenAi, "gpt-6.2-sol", false, None);
        let price = HttpPricing {
            input_per_million_usd: Decimal::new(2, 0),
            cached_input_per_million_usd: Decimal::new(2, 1),
            output_per_million_usd: Decimal::new(10, 0),
            ..HttpPricing::default()
        };
        let mut req = ChatRequest::new(vec![ChatMessage::user("repair")]);
        let mut record = PhysicalCallRecord {
            call_index: 1,
            route_name: "http_api",
            model: target.model_id.clone(),
            usage: None,
            metrics: None,
            cost_usd: Decimal::ZERO,
            cost_confirmed: false,
            succeeded: false,
            duration_ms: 0,
            retry_after_secs: None,
        };
        let (res, attempt_status, next) = tier.handle_outcome(
            CallOutcome::PermanentQuotaExhausted(
                "quota_exhausted (insufficient_quota): depleted".into(),
            ),
            &target,
            &price,
            Decimal::ONE,
            &mut req,
            1,
            &mut record,
        );
        assert!(res.is_err());
        assert!(record.cost_confirmed);
        assert_eq!(record.cost_usd, Decimal::ZERO);
        assert_eq!(attempt_status, AttemptResult::RateLimited);
        assert!(matches!(next, Next::Terminal));
        assert!(matches!(
            repair.abort.take(),
            Some(DomainError::QuotaExhausted {
                retry_after_secs: None,
                ..
            })
        ));
        Ok(())
    }

    #[tokio::test]
    async fn api_tier_rejects_banned_model_gemini_4_argon() -> Result<(), Box<dyn std::error::Error>>
    {
        let mut job = make_job(false);
        job.routing_policy.allowed_providers = vec![ProviderKind::Gemini];
        let banned_raw = make_target(ProviderKind::Gemini, "gemini-4-argon", false, None);
        let banned_prefixed =
            make_target(ProviderKind::Gemini, "models/gemini-4-argon", false, None);
        let valid = make_target(ProviderKind::Gemini, "gemini-4-hydrogen", false, None);

        let filtered = filter_targets(
            &job,
            false,
            None,
            vec![banned_raw.clone(), banned_prefixed.clone(), valid.clone()],
        );
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].model_id, "gemini-4-hydrogen");

        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/nonexistent")?;
        pool.close().await;
        let job = Arc::new(job);
        let db = Arc::new(JobDatabase::new(
            pool,
            job.clone(),
            "node".into(),
            "owner".into(),
            0,
            1,
            PathBuf::from("/tmp/results"),
        ));
        let repair = Arc::new(
            ValidationRepairExecutor::new(job, None, Default::default())
                .with_database(db.clone())?,
        );
        let tier = ApiTier {
            repair: repair.clone(),
            database: db,
            context: Arc::new(HttpFallbackContextBuilder {
                compiled_system_prompt: "system".into(),
                base_contains_task: true,
            }),
            selector: None,
            has_attachments: false,
            max_reasoning_effort: ReasoningEffort::High,
            client: api_http::client()?,
        };
        let req = ChatRequest::new(vec![ChatMessage::user("audit")]);
        assert!(tier.run_account(&banned_raw, &req).await.is_err());
        assert!(matches!(
            repair.abort.take(),
            Some(DomainError::PolicyDenied(_))
        ));
        assert!(tier.run_account(&banned_prefixed, &req).await.is_err());
        assert!(matches!(
            repair.abort.take(),
            Some(DomainError::PolicyDenied(_))
        ));
        Ok(())
    }
}
