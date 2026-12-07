use crate::{
    api_http::{self, CallOutcome},
    http_context::HttpFallbackContextBuilder,
    journal::{JobDatabase, Next, db_error},
    repair::{PhysicalCallRecord, SmetaRepairExecutor, cost, repair_prompt},
};
use agenthub_core::{
    AccountId,
    config::HttpPricing,
    eligibility::check_model_effort,
    errors::DomainError,
    models::{CatalogTarget, FailoverPolicy, ProviderKind, ReasoningEffort, TargetSelector},
};
use agenthub_db::{DbError, api_accounts, catalog, lease::AttemptResult};
use async_trait::async_trait;
use embacle::types::*;
use rust_decimal::RoundingStrategy;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

pub(super) struct ApiTier {
    pub repair: Arc<SmetaRepairExecutor>,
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
            || p.requires_raw_pdf_vision
            || (p.requested_account_id.is_none()
                && !(p.allow_paid_fallback && p.failover_policy == FailoverPolicy::PoolThenHttp))
        {
            return Ok((0, Vec::new()));
        }
        let (revision, mut targets) =
            catalog::list_tenant_catalog(&self.database.pool, job.tenant_id, &self.database.node)
                .await
                .map_err(|err| self.repair.abort.record(db_error(err)))?;
        targets.retain(|target| {
            target.kind == "api"
                && (!self.has_attachments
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
                && self.selector.as_ref().is_none_or(|selector| {
                    selector.matches(
                        target.account_id,
                        provider_name(target.provider),
                        &target.model_id,
                    )
                })
        });
        Ok((revision, targets))
    }

    async fn run_account(
        &self,
        account: AccountId,
        model: &str,
        request: &ChatRequest,
    ) -> Result<ChatResponse, RunnerError> {
        let mut request = self
            .context
            .build_for_api(&self.repair.job, request, model, 128_000)?;
        for turn in 0..=self.repair.job.max_repair_turns {
            self.repair.check_request(&request)?;
            let authorized = self.authorize(account, model, turn, &request).await;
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
            };
            let unknown = || {
                self.repair.abort.record(DomainError::UnknownOutcome(
                    "API generation charge is unconfirmed".into(),
                ))
            };
            let (result, status, next) = match outcome {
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
                CallOutcome::Unknown => (
                    Err(unknown()),
                    AttemptResult::UnknownOutcome,
                    Next::Terminal,
                ),
                CallOutcome::Response(response) => {
                    record.usage = response.usage.clone();
                    let priced_model = api_http::matches_tariff_model(
                        target.provider,
                        &target.model_id,
                        &response.model,
                    );
                    if priced_model && let Some(usage) = &record.usage {
                        record.cost_usd = cost(usage, &price)
                            .round_dp_with_strategy(6, RoundingStrategy::AwayFromZero);
                    }
                    self.database
                        .report_model(Some(response.model.clone()))
                        .await;
                    if !priced_model
                        || record.usage.is_none()
                        || record.cost_usd > prepared.upper_bound
                    {
                        (
                            Err(unknown()),
                            AttemptResult::UnknownOutcome,
                            Next::Terminal,
                        )
                    } else {
                        record.cost_confirmed = true;
                        self.validate(response, &mut request, turn)
                    }
                }
            };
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

    async fn authorize(
        &self,
        account: AccountId,
        model: &str,
        turn: u8,
        request: &ChatRequest,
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
        let Some(Err(diagnostics)) = self
            .repair
            .validator
            .as_ref()
            .map(|validator| validator.validate(&response.content))
        else {
            return (Ok(response), AttemptResult::Completed, Next::Terminal);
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
            .push(ChatMessage::user(repair_prompt(&diagnostics)));
        (
            Ok(response),
            AttemptResult::ValidationFailed,
            Next::ApiRepair,
        )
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
        let mut error = RunnerError::model_unavailable("No eligible API account");
        for target in self.targets().await?.1 {
            let next = self
                .run_account(target.account_id, &target.model_id, request)
                .await;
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
