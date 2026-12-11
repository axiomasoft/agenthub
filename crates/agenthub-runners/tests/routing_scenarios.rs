mod support;
use agenthub_core::{
    config::HttpPricing,
    errors::{DomainError, TimeoutStage},
    models::ProviderKind,
    pamws::{AccountCandidate, QuotaWindowState},
};
use agenthub_runners::{
    http_context::HttpFallbackContextBuilder,
    orchestrator::{HttpRoute, Orchestrator},
    repair::ValidationRepairExecutor,
};
use agenthub_runners::{
    journal::JobDatabase,
    pool_tier::{CliRoute, PoolTierProvider},
};
use async_trait::async_trait;
use embacle::types::*;
use futures::StreamExt;
use rust_decimal::Decimal;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
use support::{Harness, StubResponseValidator, TestResult};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy)]
enum Reply {
    Text(&'static str),
    Quota,
    MissingUsage,
    UnpricedModel,
    InconsistentUsage,
    ZeroPromptUsage,
    PendingStream,
}
struct Transport {
    model: &'static str,
    replies: Mutex<VecDeque<Reply>>,
    requests: Mutex<Vec<ChatRequest>>,
}
impl Transport {
    fn new(model: &'static str, replies: impl IntoIterator<Item = Reply>) -> Arc<Self> {
        Arc::new(Self {
            model,
            replies: Mutex::new(replies.into_iter().collect()),
            requests: Mutex::default(),
        })
    }
    fn calls(&self) -> Vec<ChatRequest> {
        self.requests
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    fn route(self: &Arc<Self>, name: &'static str) -> Arc<HttpRoute> {
        Arc::new(HttpRoute::new(name, self.clone(), 65536, true))
    }
}
#[async_trait]
impl LlmProvider for Transport {
    fn name(&self) -> &'static str {
        "local"
    }
    fn display_name(&self) -> &str {
        "test transport"
    }
    fn default_model(&self) -> &str {
        self.model
    }
    fn available_models(&self) -> &[String] {
        &[]
    }
    fn capabilities(&self) -> LlmCapabilities {
        LlmCapabilities::STREAMING
            | LlmCapabilities::SYSTEM_MESSAGES
            | LlmCapabilities::RESPONSE_FORMAT
    }
    async fn health_check(&self) -> Result<bool, RunnerError> {
        Ok(true)
    }
    async fn complete(&self, req: &ChatRequest) -> Result<ChatResponse, RunnerError> {
        self.requests
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(req.clone());
        let reply = self
            .replies
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop_front()
            .ok_or_else(|| RunnerError::internal("unexpected call"))?;
        if matches!(reply, Reply::Quota) {
            return Err(RunnerError::rate_limit(self.model, "429"));
        }
        let text = if let Reply::Text(s) = reply {
            s
        } else {
            "valid"
        };
        Ok(ChatResponse {
            content: text.into(),
            model: if matches!(reply, Reply::UnpricedModel) {
                "unknown"
            } else {
                self.model
            }
            .into(),
            usage: match reply {
                Reply::MissingUsage => None,
                Reply::InconsistentUsage => Some(TokenUsage::new(50, 10, 70)),
                Reply::ZeroPromptUsage => Some(TokenUsage::new(0, 1, 1)),
                _ => Some(TokenUsage::new(50, 10, 60)),
            },
            finish_reason: Some("stop".into()),
            warnings: None,
            tool_calls: None,
            replay_blocks: None,
        })
    }
    async fn complete_stream(&self, req: &ChatRequest) -> Result<ChatStream, RunnerError> {
        self.requests
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(req.clone());
        if matches!(
            self.replies
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pop_front(),
            Some(Reply::PendingStream)
        ) {
            return std::future::pending().await;
        }
        Ok(Box::pin(futures::stream::iter([false, true].map(
            |is_final| {
                Ok(StreamChunk {
                    delta: "data".into(),
                    is_final,
                    finish_reason: None,
                })
            },
        ))))
    }
}
fn executor(h: &Harness, models: &[&str], validated: bool) -> Arc<ValidationRepairExecutor> {
    let mut job = (*h.req.job_ctx).clone();
    if !validated {
        job.schema_path = None;
        job.validators.clear();
    }
    Arc::new(ValidationRepairExecutor::new(
        Arc::new(job),
        validated.then(|| Arc::new(StubResponseValidator) as Arc<_>),
        models
            .iter()
            .map(|m| {
                (
                    m.to_string(),
                    HttpPricing {
                        input_per_million_usd: Decimal::ONE,
                        cached_input_per_million_usd: Decimal::ONE,
                        output_per_million_usd: Decimal::ONE,
                        ..HttpPricing::default()
                    },
                )
            })
            .collect(),
    ))
}
fn chain(
    exec: &Arc<ValidationRepairExecutor>,
    routes: &[Arc<HttpRoute>],
) -> TestResult<Orchestrator> {
    Ok(Orchestrator::new(
        exec.clone(),
        None,
        routes,
        Arc::new(HttpFallbackContextBuilder {
            compiled_system_prompt: "stable system prefix".into(),
            base_contains_task: true,
        }),
    )?)
}
fn request() -> ChatRequest {
    ChatRequest::new(vec![ChatMessage::user("audit")])
}

#[tokio::test]
async fn static_http_cost_confirmation_requires_the_requested_model_and_consistent_usage()
-> TestResult {
    let h = Harness::new(ProviderKind::Agy, "success")?;
    for (reply, confirmed) in [
        (Reply::Text("valid"), true),
        (Reply::UnpricedModel, false),
        (Reply::InconsistentUsage, false),
    ] {
        // Give the mismatched model a tariff so model identity is checked independently.
        let exec = executor(&h, &["paid", "unknown"], false);
        let a = Transport::new("paid", [reply]);
        let result = chain(&exec, &[a.route("paid")])?
            .execute(&request())
            .await?;
        assert_eq!(result.content, "valid");
        let records = exec.ledger.records();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].cost_confirmed, confirmed);
    }
    Ok(())
}

#[tokio::test]
async fn static_http_zero_prompt_usage_is_an_unknown_outcome() -> TestResult {
    let h = Harness::new(ProviderKind::Agy, "success")?;
    let exec = executor(&h, &["paid"], false);
    let transport = Transport::new("paid", [Reply::ZeroPromptUsage]);
    let result = chain(&exec, &[transport.route("paid")])?
        .execute(&request())
        .await;
    assert!(matches!(result, Err(DomainError::UnknownOutcome(_))));
    let records = exec.ledger.records();
    assert_eq!(records.len(), 1);
    assert!(!records[0].cost_confirmed);
    assert!(!records[0].succeeded);
    Ok(())
}

#[tokio::test]
async fn independent_http_cooldowns_and_repair() -> TestResult {
    for first_quota in [false, true] {
        let h = Harness::new(ProviderKind::Codex, "success")?;
        let exec = executor(&h, &["deepseek", "openrouter"], true);
        let sequence = if first_quota {
            vec![Reply::Quota]
        } else {
            vec![Reply::Text("broken"), Reply::Text("valid")]
        };
        let a = Transport::new("deepseek", sequence);
        let b = Transport::new("openrouter", [Reply::Text("broken"), Reply::Text("valid")]);
        let run = chain(
            &exec,
            &[a.route("fallback_deepseek"), b.route("fallback_openrouter")],
        )?;
        assert_eq!(run.execute(&request()).await?.content, "valid");
        assert_eq!(run.cooldowns().is_cooling("fallback_deepseek"), first_quota);
        assert!(!run.cooldowns().is_cooling("fallback_openrouter"));
        let records = exec.ledger.records();
        assert_eq!(records.len(), if first_quota { 3 } else { 2 });
        assert!(
            records
                .iter()
                .all(|r| r.metrics.as_ref().is_some_and(|m| m.call_count == 1))
        );
        if first_quota {
            assert_eq!(records[0].metrics.as_ref().map(|m| m.errors_count), Some(1));
        }
        let calls = if first_quota { b.calls() } else { a.calls() };
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].messages[0].content, "stable system prefix");
        assert!(
            calls[0]
                .messages
                .iter()
                .any(|m| m.content.contains("ЛСР!H15"))
        );
        assert!(matches!(
            calls[0].response_format,
            Some(ResponseFormat::JsonSchema { .. })
        ));
        assert!(calls[0].max_tokens.is_some());
        assert!(
            calls[1]
                .messages
                .last()
                .is_some_and(|m| m.content.contains("/summary/recalculated_subtotal"))
        );
        assert!(exec.ledger.spent() > Decimal::ZERO);
    }
    Ok(())
}
#[tokio::test]
async fn any_repair_failure_stays_on_its_route() -> TestResult {
    let h = Harness::new(ProviderKind::Agy, "success")?;
    for reply in [
        Reply::Quota,
        Reply::Text("still broken"),
        Reply::UnpricedModel,
        Reply::MissingUsage,
    ] {
        let exec = executor(&h, &["a", "b"], true);
        let a = Transport::new("a", [Reply::Text("broken"), reply]);
        let b = Transport::new("b", [Reply::Text("valid")]);
        let run = chain(
            &exec,
            &[a.route("fallback_deepseek"), b.route("fallback_openrouter")],
        )?;
        let error = run
            .execute(&request())
            .await
            .err()
            .ok_or("expected failure")?;
        match reply {
            Reply::Quota => assert!(matches!(error, DomainError::RepairRouteFault(_))),
            Reply::Text(_) => assert!(matches!(error, DomainError::ValidationFailed { .. })),
            _ => assert!(matches!(error, DomainError::PolicyDenied(_))),
        }
        let records = exec.ledger.records();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].call_index, 1);
        assert!(b.calls().is_empty());
        assert!(!run.cooldowns().is_cooling("fallback_deepseek"));
    }
    Ok(())
}
#[tokio::test]
async fn price_and_context_rejected_before_dispatch() -> TestResult {
    let h = Harness::new(ProviderKind::Agy, "success")?;
    let exec = executor(&h, &[], true);
    let a = Transport::new("unpriced", []);
    assert!(matches!(
        chain(&exec, &[a.route("paid")])?.execute(&request()).await,
        Err(DomainError::PolicyDenied(_))
    ));
    let route = Arc::new(HttpRoute::new("small_context", a.clone(), 10, true));
    assert!(matches!(
        chain(&exec, &[route])?.execute(&request()).await,
        Err(DomainError::InvalidRequest(_))
    ));
    assert!(exec.ledger.records().is_empty());
    assert!(a.calls().is_empty());
    Ok(())
}
#[tokio::test]
async fn stream_accounts_for_consumption_drop_and_policy() -> TestResult {
    let h = Harness::new(ProviderKind::Agy, "success")?;
    let a = Transport::new("paid", []);
    let validated = executor(&h, &["paid"], true);
    assert!(matches!(
        chain(&validated, &[a.route("paid")])?
            .stream(&request())
            .await,
        Err(DomainError::PolicyDenied(_))
    ));
    for consume in [false, true] {
        let exec = executor(&h, &["paid"], false);
        let run = chain(&exec, &[a.route("paid")])?;
        let mut stream = run.stream(&request()).await?;
        assert!(stream.next().await.transpose()?.is_some());
        if consume {
            assert!(stream.next().await.transpose()?.is_some_and(|c| c.is_final));
            assert!(stream.next().await.is_none());
        }
        drop(stream);
        let records = exec.ledger.records();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].succeeded, consume);
        assert!(!records[0].cost_confirmed);
        assert!(records[0].cost_usd > Decimal::ZERO);
    }
    Ok(())
}

fn cli_route(h: &Harness) -> Arc<CliRoute> {
    Arc::new(CliRoute {
        name: "agy",
        account: h.req.account.clone(),
        candidate: AccountCandidate {
            account_id: h.req.account.account_id,
            is_active: true,
            is_allowed: true,
            cooldown_until: None,
            has_free_slot: true,
            owns_warm_lease_for_job: false,
            window_5h: QuotaWindowState::Unknown,
            window_7d: QuotaWindowState::Unknown,
            last_dispatched_at: None,
        },
        model_group: "gemini".into(),
        quota_scope_id: h.req.quota_scope_id.clone(),
        preset: h.req.compiled_preset.clone(),
        sandbox: h.sandbox.clone(),
        warm: false,
    })
}

#[tokio::test]
async fn storage_and_lease_loss_never_dispatch_paid_http() -> TestResult {
    let h = Harness::new(ProviderKind::Agy, "success")?;
    let transport = Transport::new("paid", []);
    let base = executor(&h, &["paid"], true);
    let pool =
        sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://localhost/nonexistent")?;
    pool.close().await;
    let db = Arc::new(JobDatabase::new(
        pool,
        base.job.clone(),
        "node".into(),
        "owner".into(),
        0,
        1,
        h.root.path().into(),
    ));
    let exec = Arc::new(
        ValidationRepairExecutor::new(
            base.job.clone(),
            base.validator.clone(),
            base.pricing.clone(),
        )
        .with_database(db)?,
    );
    let cli = cli_route(&h);
    let pool = PoolTierProvider::new(
        exec.clone(),
        vec![cli],
        Default::default(),
        30,
        CancellationToken::new(),
    )?;
    let run = Orchestrator::new(
        exec.clone(),
        Some(pool),
        &[transport.route("paid")],
        Arc::new(HttpFallbackContextBuilder {
            compiled_system_prompt: "audit".into(),
            base_contains_task: true,
        }),
    )?;
    assert!(matches!(
        run.execute(&request()).await,
        Err(DomainError::StorageFault(_))
    ));
    let _ = exec.abort.record(DomainError::LeaseLost);
    assert!(matches!(
        run.execute(&request()).await,
        Err(DomainError::LeaseLost)
    ));
    assert!(transport.calls().is_empty());
    Ok(())
}

#[tokio::test]
async fn gated_http_is_never_constructed_for_ineligible_jobs() -> TestResult {
    let h = Harness::new(ProviderKind::Agy, "success")?;
    let a = Transport::new("paid", []);
    for reason in 0..6 {
        let mut exec = executor(&h, &["paid"], true);
        let e = Arc::get_mut(&mut exec).ok_or("executor shared")?;
        let job = Arc::make_mut(&mut e.job);
        match reason {
            0 => job.allow_external_egress = false,
            1 => job.routing_policy.allow_paid_fallback = false,
            2 => job.routing_policy.requires_raw_pdf_vision = true,
            3 => job.routing_policy.requires_local_tools = true,
            4 => job.routing_policy.allowed_providers = vec![ProviderKind::Agy],
            _ => job.routing_policy.explicit_model = Some("different".into()),
        };
        assert!(chain(&exec, &[a.route("paid")]).is_err());
    }
    assert!(a.calls().is_empty());
    Ok(())
}

#[test]
fn local_http_route_is_reserved_at_both_entry_points() -> TestResult {
    let config = agenthub_core::config::HttpFallbackConfig {
        route_name: "local".into(),
        display_name: "custom".into(),
        base_url: "http://localhost".into(),
        default_model: "paid".into(),
        secret_ref: "test".into(),
        timeout_secs: 1,
        max_context_tokens: 65536,
        allow_external_data_egress: true,
    };
    assert!(
        matches!(HttpRoute::configured(&[config], |_| panic!("route validation must precede secret lookup")), Err(e) if e.kind == ErrorKind::Config)
    );
    let h = Harness::new(ProviderKind::Agy, "success")?;
    let exec = executor(&h, &["paid"], false);
    let transport = Transport::new("paid", []);
    assert!(chain(&exec, &[transport.route("local")]).is_err());
    Ok(())
}

#[tokio::test]
async fn invalid_returned_model_price_uses_requested_price_and_stops_fallback() -> TestResult {
    let h = Harness::new(ProviderKind::Agy, "success")?;
    for component in 0..3 {
        let mut exec = executor(&h, &["requested", "unknown"], false);
        let price = Arc::get_mut(&mut exec)
            .ok_or("executor shared")?
            .pricing
            .get_mut("unknown")
            .ok_or("missing test model")?;
        match component {
            0 => price.input_per_million_usd = Decimal::NEGATIVE_ONE,
            1 => price.cached_input_per_million_usd = Decimal::NEGATIVE_ONE,
            _ => price.output_per_million_usd = Decimal::NEGATIVE_ONE,
        }
        let first = Transport::new("requested", [Reply::UnpricedModel]);
        let next = Transport::new("requested", [Reply::Text("valid")]);
        assert!(
            matches!(chain(&exec, &[first.route("first"), next.route("next")])?.execute(&request()).await,
            Err(DomainError::PolicyDenied(message)) if message.contains("unknown"))
        );
        assert!(next.calls().is_empty());
        let records = exec.ledger.records();
        assert_eq!(records.len(), 1);
        assert!(!records[0].succeeded);
        assert_eq!(records[0].cost_usd, Decimal::new(60, 6));
    }
    Ok(())
}

#[tokio::test]
async fn stream_open_deadline_stops_before_successor() -> TestResult {
    let h = Harness::new(ProviderKind::Agy, "success")?;
    let mut exec = executor(&h, &["paid"], false);
    Arc::make_mut(&mut Arc::get_mut(&mut exec).ok_or("executor shared")?.job).deadline_at =
        chrono::Utc::now() + chrono::Duration::milliseconds(200);
    let first = Transport::new("paid", [Reply::PendingStream]);
    let next = Transport::new("paid", []);
    let run = chain(&exec, &[first.route("first"), next.route("next")])?;
    assert!(matches!(
        run.stream(&request()).await,
        Err(DomainError::Timeout {
            stage: TimeoutStage::JobDeadline
        })
    ));
    assert_eq!(first.calls().len(), 1);
    assert!(next.calls().is_empty());
    assert_eq!(exec.ledger.records().len(), 1);
    Ok(())
}

#[tokio::test]
async fn configured_http_fallback_emits_strict_true_on_json_schema() -> TestResult {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let captured = Arc::new(Mutex::new(Vec::<u8>::new()));
    let captured_clone = captured.clone();
    let server = tokio::spawn(async move {
        if let Ok((mut sock, _)) = listener.accept().await {
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let mut content_len = None;
            let mut header_end = None;
            loop {
                let n = sock.read(&mut tmp).await.unwrap_or(0);
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if header_end.is_none()
                    && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                {
                    header_end = Some(pos + 4);
                    let headers = String::from_utf8_lossy(&buf[..pos]);
                    for line in headers.lines() {
                        if let Some((k, v)) = line.split_once(':')
                            && k.trim().eq_ignore_ascii_case("content-length")
                        {
                            content_len = v.trim().parse::<usize>().ok();
                        }
                    }
                }
                if let (Some(end), Some(len)) = (header_end, content_len)
                    && buf.len() >= end + len
                {
                    *captured_clone.lock().unwrap_or_else(|e| e.into_inner()) =
                        buf[end..end + len].to_vec();
                    break;
                }
            }
            let body = r#"{"model":"deepseek-chat","choices":[{"message":{"content":"valid"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
            let _ = sock.shutdown().await;
        }
    });

    let h = Harness::new(ProviderKind::Codex, "success")?;
    let exec = executor(&h, &["deepseek-chat"], true);
    let config = agenthub_core::config::HttpFallbackConfig {
        route_name: "fallback_strict".into(),
        display_name: "Strict Fallback".into(),
        base_url: format!("http://{addr}/v1"),
        default_model: "deepseek-chat".into(),
        secret_ref: "env:UNUSED".into(),
        timeout_secs: 10,
        max_context_tokens: 65536,
        allow_external_data_egress: true,
    };
    let routes: Vec<_> = HttpRoute::configured(&[config], |_| Ok("test-key".into()))?
        .into_iter()
        .map(Arc::new)
        .collect();
    let result = chain(&exec, &routes)?.execute(&request()).await?;
    assert_eq!(result.content, "valid");
    let _ = server.await;

    let body_bytes = captured.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let sent: serde_json::Value = serde_json::from_slice(&body_bytes)?;
    assert_eq!(sent["response_format"]["type"], "json_schema");
    assert_eq!(sent["response_format"]["json_schema"]["strict"], true);
    assert_eq!(sent["response_format"]["json_schema"]["name"], "response");
    Ok(())
}

fn configured_route_cfg(
    name: &str,
    addr: std::net::SocketAddr,
    model: &str,
) -> agenthub_core::config::HttpFallbackConfig {
    agenthub_core::config::HttpFallbackConfig {
        route_name: name.into(),
        display_name: name.into(),
        base_url: format!("http://{addr}/v1"),
        default_model: model.into(),
        secret_ref: "env:UNUSED".into(),
        timeout_secs: 10,
        max_context_tokens: 65536,
        allow_external_data_egress: true,
    }
}

async fn spawn_http_once(
    raw_response: String,
) -> TestResult<(
    std::net::SocketAddr,
    Arc<std::sync::atomic::AtomicUsize>,
    tokio::task::JoinHandle<()>,
)> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = hits.clone();
    let handle = tokio::spawn(async move {
        if let Ok((mut sock, _)) = listener.accept().await {
            hits_clone.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let _ = sock.write_all(raw_response.as_bytes()).await;
            let _ = sock.shutdown().await;
        }
    });
    Ok((addr, hits, handle))
}

#[tokio::test]
async fn configured_http_permanent_quota_stops_failover_and_confirms_zero_cost() -> TestResult {
    use std::sync::atomic::Ordering;

    for validated in [false, true] {
        for (status_line, body) in [
            (
                "402 Payment Required",
                r#"{"error":{"code":"credit_balance_exhausted","message":"No credit"}}"#,
            ),
            (
                "429 Too Many Requests",
                r#"{"error":{"code":"insufficient_quota","message":"Quota depleted"}}"#,
            ),
        ] {
            let h = Harness::new(ProviderKind::Codex, "success")?;
            let exec = executor(&h, &["model-a", "model-b"], validated);
            let resp1 = format!(
                "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nRetry-After: 30\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let (a1, hits1, s1) = spawn_http_once(resp1).await?;
            let body2 = r#"{"model":"model-b","choices":[{"message":{"content":"valid"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}"#;
            let resp2 = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body2}",
                body2.len()
            );
            let (a2, hits2, s2) = spawn_http_once(resp2).await?;

            let routes: Vec<_> = HttpRoute::configured(
                &[
                    configured_route_cfg("route_a", a1, "model-a"),
                    configured_route_cfg("route_b", a2, "model-b"),
                ],
                |_| Ok("test-key".into()),
            )?
            .into_iter()
            .map(Arc::new)
            .collect();

            let err = chain(&exec, &routes)?
                .execute(&request())
                .await
                .err()
                .ok_or("expected terminal QuotaExhausted")?;
            let _ = s1.await;
            s2.abort();

            assert!(
                matches!(
                    err,
                    DomainError::QuotaExhausted {
                        retry_after_secs: None,
                        ..
                    }
                ),
                "expected QuotaExhausted for {status_line}, got {err:?}"
            );
            assert_eq!(hits1.load(Ordering::SeqCst), 1);
            assert_eq!(
                hits2.load(Ordering::SeqCst),
                0,
                "2nd route must receive ZERO requests on {status_line}"
            );
            let records = exec.ledger.records();
            assert_eq!(records.len(), 1);
            assert!(records[0].cost_confirmed);
            assert_eq!(records[0].cost_usd, Decimal::ZERO);
            assert!(!records[0].succeeded);
        }
    }
    Ok(())
}

#[tokio::test]
async fn configured_http_200_malformed_or_unconfirmed_usage_is_unknown_outcome_and_stops_failover()
-> TestResult {
    use std::sync::atomic::Ordering;

    let bad_bodies = [
        "not-valid-json",
        r#"{"model":"model-a","choices":[{"message":{"content":"valid"},"finish_reason":"stop"}]}"#,
        r#"{"model":"model-a","choices":[{"message":{"content":"valid"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":99}}"#,
        r#"{"model":"model-a","choices":[{"message":{"content":"valid"},"finish_reason":"stop"}],"usage":{"prompt_tokens":0,"completion_tokens":5,"total_tokens":5}}"#,
    ];

    for validated in [false, true] {
        for bad_body in bad_bodies {
            let h = Harness::new(ProviderKind::Codex, "success")?;
            let exec = executor(&h, &["model-a", "model-b"], validated);
            let resp1 = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{bad_body}",
                bad_body.len()
            );
            let (a1, hits1, s1) = spawn_http_once(resp1).await?;
            let body2 = r#"{"model":"model-b","choices":[{"message":{"content":"valid"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}"#;
            let resp2 = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body2}",
                body2.len()
            );
            let (a2, hits2, s2) = spawn_http_once(resp2).await?;

            let routes: Vec<_> = HttpRoute::configured(
                &[
                    configured_route_cfg("route_a", a1, "model-a"),
                    configured_route_cfg("route_b", a2, "model-b"),
                ],
                |_| Ok("test-key".into()),
            )?
            .into_iter()
            .map(Arc::new)
            .collect();

            let err = chain(&exec, &routes)?
                .execute(&request())
                .await
                .err()
                .ok_or("expected terminal UnknownOutcome")?;
            let _ = s1.await;
            s2.abort();

            assert!(
                matches!(err, DomainError::UnknownOutcome(_)),
                "expected UnknownOutcome for body={bad_body}, got {err:?}"
            );
            assert_eq!(hits1.load(Ordering::SeqCst), 1);
            assert_eq!(
                hits2.load(Ordering::SeqCst),
                0,
                "2nd route must receive ZERO requests on malformed 200"
            );
            let records = exec.ledger.records();
            assert_eq!(records.len(), 1);
            assert!(!records[0].cost_confirmed);
            assert!(!records[0].succeeded);
        }
    }
    Ok(())
}

#[tokio::test]
async fn configured_http_header_only_429_propagates_retry_after_on_execute_and_stream() -> TestResult
{
    let raw_429 = "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 30\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_owned();

    // Non-streaming path
    {
        let h = Harness::new(ProviderKind::Codex, "success")?;
        let exec = executor(&h, &["model-a"], false);
        let (addr, _, srv) = spawn_http_once(raw_429.clone()).await?;
        let routes: Vec<_> =
            HttpRoute::configured(&[configured_route_cfg("route_a", addr, "model-a")], |_| {
                Ok("test-key".into())
            })?
            .into_iter()
            .map(Arc::new)
            .collect();
        let err = chain(&exec, &routes)?
            .execute(&request())
            .await
            .err()
            .ok_or("expected QuotaExhausted on execute")?;
        let _ = srv.await;
        assert!(matches!(
            err,
            DomainError::QuotaExhausted {
                retry_after_secs: Some(30),
                ..
            }
        ));
        let records = exec.ledger.records();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].retry_after_secs, Some(30));
    }

    // Streaming path
    {
        let h = Harness::new(ProviderKind::Codex, "success")?;
        let exec = executor(&h, &["model-a"], false);
        let (addr, _, srv) = spawn_http_once(raw_429).await?;
        let routes: Vec<_> =
            HttpRoute::configured(&[configured_route_cfg("route_a", addr, "model-a")], |_| {
                Ok("test-key".into())
            })?
            .into_iter()
            .map(Arc::new)
            .collect();
        let err = chain(&exec, &routes)?
            .stream(&request())
            .await
            .err()
            .ok_or("expected QuotaExhausted on stream")?;
        let _ = srv.await;
        assert!(matches!(
            err,
            DomainError::QuotaExhausted {
                retry_after_secs: Some(30),
                ..
            }
        ));
        let records = exec.ledger.records();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].retry_after_secs, Some(30));
    }
    Ok(())
}

#[path = "support/postgres.rs"]
mod postgres;
