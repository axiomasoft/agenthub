mod support;
use agenthub_core::{
    errors::TimeoutStage,
    models::ProviderKind::*,
    preset_compiler::{PresetCompiler, TenantContext},
    preset_loader::PresetLoader,
    validation::ResponseValidator,
};
use agenthub_runners::{
    agy, claude, codex, grok, invoke_cold, prober, types::CliInvokeError as E,
    warm_registry::WarmWorkerRegistry,
};
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    time::Duration,
};
use support::{Harness, StubResponseValidator, TestResult};
use uuid::Uuid;
macro_rules! fixture {
    ($name:literal) => {
        include_str!(concat!("../../../plan/examples/fixtures/", $name))
    };
}

#[tokio::test]
async fn cold_cli_contracts() -> TestResult {
    for provider in [Agy, Codex, Claude, Gemini, Grok] {
        for mode in [
            "success",
            "rate_limit",
            "auth_error",
            "eof_after_send",
            "slow_cancel",
        ] {
            let h = Harness::new(provider, mode)?;
            if mode == "slow_cancel" {
                let token = h.req.cancel_token.clone();
                let ready = h.root.path().join("pids");
                tokio::spawn(async move {
                    while !ready.exists() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    token.cancel();
                });
            }
            let r = invoke_cold(&h.req, &h.sandbox).await;
            match mode {
                "success" => {
                    let out = r?;
                    assert!(StubResponseValidator.validate(&out.content).is_ok());
                    assert!(out.usage.total_tokens > 0);
                    assert_eq!(out.requested_model, h.req.compiled_preset.model);
                    if provider == Codex {
                        assert_eq!(out.reported_model, None);
                    }
                    let args = fs::read_to_string(h.root.path().join("argv"))?;
                    assert!(
                        args.contains("/workspace")
                            && ![
                                "--dangerously-skip-permissions",
                                "--ignore-user-config",
                                "--bare"
                            ]
                            .iter()
                            .any(|v| args.lines().any(|line| line == *v))
                    );
                    if provider == Gemini {
                        assert!(
                            args.contains("GEMINI_CLI_HOME")
                                && args.contains("GEMINI_FORCE_FILE_STORAGE")
                        );
                    }
                    assert_eq!(
                        fs::read_to_string(h.root.path().join("stdin"))?.trim(),
                        "/dev/null"
                    );
                }
                "rate_limit" => assert!(
                    matches!(r,Err(E::QuotaRefusal{ref quota_scope_id,..}) if quota_scope_id=="scope-group"),
                    "{r:?}"
                ),
                "auth_error" => assert!(matches!(r, Err(E::AuthExpired(_))), "{r:?}"),
                "eof_after_send" => assert!(matches!(r, Err(E::UnknownOutcome(_))), "{r:?}"),
                "slow_cancel" => assert!(matches!(r, Err(E::Cancelled)), "{r:?}"),
                _ => unreachable!(),
            }
        }
    }
    for (provider, mode) in [
        (Agy, "print_timeout"),
        (Codex, "turn_failed"),
        (Claude, "permission_denial"),
    ] {
        let h = Harness::new(provider, mode)?;
        let result = invoke_cold(&h.req, &h.sandbox).await;
        assert!(matches!(
            (provider, result),
            (
                Agy,
                Err(E::Timeout {
                    stage: TimeoutStage::IdleNoProgress
                })
            ) | (Codex, Err(E::ProcessFault(_)))
                | (Claude, Err(E::PermissionDenied(_)))
        ));
    }
    Ok(())
}

#[test]
fn recorded_wire_fixtures() -> TestResult {
    let h = Harness::new(Agy, "success")?;
    let response = agy::parse(&h.req, &serde_json::from_str(fixture!("agy_success.json"))?)?;
    assert_eq!(response.usage.reasoning_tokens, Some(640));
    assert!(matches!(
        agy::parse(
            &h.req,
            &serde_json::from_str(fixture!("agy_print_timeout.json"))?
        ),
        Err(E::Timeout { .. })
    ));
    let event: Value = serde_json::from_str(
        fixture!("agy_stream_json.ndjson")
            .lines()
            .last()
            .ok_or("no result")?,
    )?;
    assert_eq!(
        agy::parse(&h.req, &event)?.usage.cached_read_tokens,
        Some(11200)
    );
    assert!(matches!(
        claude::parse(
            &h.req,
            &serde_json::from_str(fixture!("claude_print_permission_denial.json"))?
        ),
        Err(E::PermissionDenied(_))
    ));
    let out = &h.sandbox.out_dir;
    let transcript = fixture!("codex_exec_success.jsonl").as_bytes();
    fs::write(out.join("result.json"), r#"{"ok":true}"#)?;
    assert_eq!(
        codex::parse(&h.req, transcript, out, 100)?
            .usage
            .cached_read_tokens,
        Some(7900)
    );
    assert!(codex::parse(&h.req, transcript, out, 2).is_err());
    fs::remove_file(out.join("result.json"))?;
    std::os::unix::fs::symlink(h.root.path().join("mode"), out.join("result.json"))?;
    assert!(codex::parse(&h.req, transcript, out, 100).is_err());
    assert!(matches!(
        codex::parse(
            &h.req,
            fixture!("codex_exec_turn_failed.jsonl").as_bytes(),
            out,
            100
        ),
        Err(E::QuotaRefusal { .. })
    ));
    Ok(())
}
#[tokio::test]
async fn recorded_agy_quota_stderr() -> TestResult {
    let h = Harness::new(Agy, "success")?;
    fs::write(
        h.root.path().join("bundle/cli"),
        format!(
            "cat >&2 <<'WIRE'\n{}WIRE\nexit 1\n",
            fixture!("agy_rate_limit_stderr.txt")
        ),
    )?;
    assert!(matches!(
        invoke_cold(&h.req, &h.sandbox).await,
        Err(E::QuotaRefusal {
            retry_after_secs: Some(900),
            ..
        })
    ));
    Ok(())
}

#[test]
fn codex_result_artifact_obeys_job_or_preset_schema() -> TestResult {
    let mut h = Harness::new(Codex, "success")?;
    let out = &h.sandbox.out_dir;
    let transcript = fixture!("codex_exec_success.jsonl").as_bytes();
    fs::write(out.join("result.json"), "plain text")?;
    h.req.compiled_preset.json_schema = None;
    assert!(codex::parse(&h.req, transcript, out, 100).is_err());
    std::sync::Arc::make_mut(&mut h.req.job_ctx).schema_path = None;
    assert_eq!(
        codex::parse(&h.req, transcript, out, 100)?.content,
        "plain text"
    );
    h.req.compiled_preset.json_schema = Some(json!({"type":"object"}));
    assert!(codex::parse(&h.req, transcript, out, 100).is_err());
    Ok(())
}

#[test]
fn recorded_codex_app_server_messages_match_pinned_schemas() -> TestResult {
    let messages = fixture!("codex_app_server_rpc.jsonl")
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(messages.len(), 5);
    let mut payloads = Vec::new();
    for (message, id) in messages
        .iter()
        .zip([Some(1), Some(2), Some(3), None, Some(4)])
    {
        assert_eq!(message["jsonrpc"], "2.0");
        payloads.push(if let Some(id) = id {
            assert_eq!(message["id"], id);
            message["result"].clone()
        } else {
            assert_eq!(message["method"], "turn/completed");
            message["params"].clone()
        });
    }
    let schema =
        serde_json::from_str(include_str!("support/codex_app_server_0_172_0.schema.json"))?;
    jsonschema::validator_for(&schema)?
        .validate(&Value::Array(payloads))
        .map_err(|e| e.to_string())?;
    assert_eq!(
        messages[1]["result"]["thread"]["id"],
        messages[3]["params"]["threadId"]
    );
    assert_eq!(
        messages[2]["result"]["turn"]["id"],
        messages[3]["params"]["turn"]["id"]
    );
    Ok(())
}
struct HarnessTransport {
    req: agenthub_runners::types::CliInvokeRequest,
    sandbox: agenthub_runners::CliSandbox,
    registry: Option<WarmWorkerRegistry>,
}
#[async_trait::async_trait]
impl embacle::types::LlmProvider for HarnessTransport {
    fn name(&self) -> &'static str {
        "warm"
    }
    fn display_name(&self) -> &str {
        self.name()
    }
    fn default_model(&self) -> &str {
        &self.req.compiled_preset.model
    }
    fn available_models(&self) -> &[String] {
        std::slice::from_ref(&self.req.compiled_preset.model)
    }
    fn capabilities(&self) -> embacle::types::LlmCapabilities {
        embacle::types::LlmCapabilities::JSON_MODE
    }
    async fn health_check(&self) -> Result<bool, embacle::types::RunnerError> {
        Ok(true)
    }
    async fn complete_stream(
        &self,
        _: &embacle::types::ChatRequest,
    ) -> Result<embacle::types::ChatStream, embacle::types::RunnerError> {
        Err(embacle::types::RunnerError::config("validated turn"))
    }
    async fn complete(
        &self,
        chat: &embacle::types::ChatRequest,
    ) -> Result<embacle::types::ChatResponse, embacle::types::RunnerError> {
        let mut req = self.req.clone();
        req.prompt_turn_text = chat
            .messages
            .last()
            .ok_or_else(|| embacle::types::RunnerError::invalid_request("missing prompt"))?
            .content
            .clone();
        match &self.registry {
            Some(registry) => registry.invoke(&req, &self.sandbox).await,
            None => invoke_cold(&req, &self.sandbox).await,
        }
        .map(Into::into)
        .map_err(|e| embacle::types::RunnerError::external_service("mock", e.to_string()))
    }
}
#[tokio::test]
async fn cold_and_warm_repair_contracts() -> TestResult {
    use agenthub_runners::repair::ValidationRepairExecutor;
    use embacle::types::{ChatMessage, ChatRequest};
    use std::sync::Arc;
    let cold = [Agy, Codex, Claude, Gemini, Grok]
        .into_iter()
        .flat_map(|p| [(p, "invalid_arithmetic"), (p, "repair_once")]);
    for (provider, mode) in cold.chain([(Agy, "warm_agy_stream"), (Codex, "warm_codex_app_server")])
    {
        let h = Harness::new(provider, mode)?;
        let registry = mode
            .starts_with("warm_")
            .then(|| WarmWorkerRegistry::new(Duration::from_secs(10)));
        let repair = ValidationRepairExecutor::new(
            h.req.job_ctx.clone(),
            Some(Arc::new(StubResponseValidator)),
            Default::default(),
        );
        let pinned = Arc::new(HarnessTransport {
            req: h.req.clone(),
            sandbox: h.sandbox.clone(),
            registry: registry.clone(),
        });
        let result = repair
            .run(
                "warm",
                pinned,
                false,
                &ChatRequest::new(vec![ChatMessage::user(&h.req.prompt_turn_text)]),
            )
            .await;
        if mode == "invalid_arithmetic" {
            assert!(result.is_err());
            assert!(matches!(
                repair.abort.take(),
                Some(agenthub_core::errors::DomainError::ValidationFailed { .. })
            ));
        } else {
            assert!(StubResponseValidator.validate(&result?.content).is_ok());
        }
        let records = repair.ledger.records();
        assert_eq!(
            records.iter().map(|r| r.call_index).collect::<Vec<_>>(),
            [0, 1]
        );
        assert!(records.iter().all(|r| {
            r.metrics
                .as_ref()
                .is_some_and(|report| report.call_count == 1)
        }));
        assert_eq!(
            fs::read_to_string(h.root.path().join("pids"))?
                .lines()
                .count(),
            if registry.is_some() { 1 } else { 2 }
        );
        if let Some(registry) = registry {
            registry.evict_job(h.req.job_ctx.job_id).await?;
        }
    }
    Ok(())
}
#[tokio::test]
async fn codex_interrupt_waits_for_both_messages() -> TestResult {
    let h = Harness::new(Codex, "warm_codex_app_server")?;
    fs::write(h.root.path().join("interrupt"), "1")?;
    // Tee requests to a separate file to observe dispatch without scheduling assumptions.
    let proxy = h.root.path().join("bundle/cli");
    fs::rename(&proxy, h.root.path().join("bundle/mock"))?;
    fs::write(
        proxy,
        r#"dir="$(dirname "$0")"; tee "$dir/requests" | bash "$dir/mock" "$@""#,
    )?;
    let token = h.req.cancel_token.clone();
    let path = h.root.path().join("bundle/requests");
    tokio::spawn(async move {
        while !fs::read_to_string(&path)
            .unwrap_or_default()
            .contains("turn/start")
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        token.cancel();
    });
    let result = WarmWorkerRegistry::new(Duration::from_secs(10))
        .invoke(&h.req, &h.sandbox)
        .await;
    assert!(matches!(result, Err(E::Cancelled)), "{result:?}");
    assert!(fs::read_to_string(h.root.path().join("bundle/requests"))?.contains("turn/interrupt"));
    Ok(())
}
#[tokio::test]
async fn truncated_warm_frame_retires_worker() -> TestResult {
    let h = Harness::new(Agy, "warm_agy_stream")?;
    fs::write(
        h.root.path().join("bundle/cli"),
        "read -r line; printf '{\"event\":'",
    )?;
    let registry = WarmWorkerRegistry::new(Duration::from_secs(10));
    for _ in 0..2 {
        assert!(matches!(
            registry.invoke(&h.req, &h.sandbox).await,
            Err(E::UnknownOutcome(_))
        ));
    }
    assert_eq!(
        fs::read_to_string(h.root.path().join("pids"))?
            .lines()
            .count(),
        2
    );
    Ok(())
}
#[test]
fn quota_windows_and_probe_policy() -> TestResult {
    let transcript = fixture!("codex_app_server_rpc.jsonl");
    let event: Value = serde_json::from_str(transcript.lines().last().ok_or("missing RPC")?)?;
    let mut payload = event["result"].clone();
    let report = prober::parse_codex(payload.clone())?;
    assert_eq!(report.windows.len(), 2);
    assert_eq!(report.windows[0].resets_at, Some(1795798800));
    assert_eq!(report.windows[1].seconds, Some(604800));
    payload["ordinaryUsageAllowed"] = Value::Null;
    assert_eq!(prober::parse_codex(payload)?.ordinary_usage_allowed, None);
    let mut buckets = vec![
        json!({"remaining_fraction":0.25,"reset_time":100}),
        json!({"remaining_fraction":0.5,"reset_time":300}),
        json!({"remaining_fraction":0.25,"window_seconds":18000,"reset_time":200}),
        json!({"remaining_fraction":0.75,"window_seconds":604800}),
    ];
    for _ in 0..2 {
        let report = prober::parse_agy(
            &json!({"command":{"data":{"groups":[{"name":"gemini","buckets":buckets}]}}}),
        )?;
        let windows: Vec<_> = report
            .windows
            .iter()
            .map(|w| (w.group.as_str(), w.seconds, w.used_fraction, w.resets_at))
            .collect();
        assert_eq!(
            windows,
            [
                ("gemini", Some(18_000), 0.75, Some(200)),
                ("gemini", Some(604_800), 0.25, None),
            ]
        );
        buckets.reverse();
    }
    let mut h = Harness::new(Agy, "success")?;
    let now = chrono::Utc::now();
    let trigger = prober::ProbeTrigger::Background {
        last_probe: Some(now - chrono::Duration::minutes(45)),
        estimated_delta: 0.1,
    };
    assert!(!trigger.eligible(&h.req.account, now));
    assert!(prober::ProbeTrigger::Admin.eligible(&h.req.account, now));
    h.req.account.allow_background_probe = true;
    assert!(trigger.eligible(&h.req.account, now));
    assert!(!trigger.eligible(&h.req.account, now - chrono::Duration::seconds(1)));
    Ok(())
}

#[tokio::test]
async fn registry_isolates_jobs_and_evicts_changed_policy_and_idle_workers() -> TestResult {
    let mut h = Harness::new(Agy, "warm_agy_stream")?;
    let registry = WarmWorkerRegistry::new(Duration::from_secs(10));
    let first_job = h.req.job_ctx.job_id;
    registry.invoke(&h.req, &h.sandbox).await?;
    let (a, b) = tokio::join!(
        registry.invoke(&h.req, &h.sandbox),
        registry.invoke(&h.req, &h.sandbox)
    );
    assert!(StubResponseValidator.validate(&a?.content).is_ok());
    assert!(StubResponseValidator.validate(&b?.content).is_ok());
    let pids = || -> TestResult<Vec<u32>> {
        Ok(fs::read_to_string(h.root.path().join("pids"))?
            .lines()
            .map(str::parse)
            .collect::<Result<_, _>>()?)
    };
    let first = pids()?;
    assert_eq!(first.len(), 1);
    h.req.compiled_preset.tool_policy_hash.push('2');
    registry.invoke(&h.req, &h.sandbox).await?;
    assert!(!std::path::Path::new(&format!("/proc/{}", first[0])).exists());
    std::sync::Arc::make_mut(&mut h.req.job_ctx).job_id = agenthub_core::JobId::new_v4();
    h.req.lease.lease_id = agenthub_core::LeaseId::new_v4();
    registry.invoke(&h.req, &h.sandbox).await?;
    let ids = pids()?;
    assert_eq!(ids.len(), 3);
    registry.evict_job(first_job).await?;
    assert!(std::path::Path::new(&format!("/proc/{}", ids[2])).exists());
    registry
        .reap_idle_expired(tokio::time::Instant::now() + Duration::from_secs(11))
        .await?;
    assert!(!std::path::Path::new(&format!("/proc/{}", ids[2])).exists());
    Ok(())
}
#[tokio::test]
async fn gemini_rejects_json_error_at_exit_zero() -> TestResult {
    let h = Harness::new(Gemini, "success")?;
    fs::write(
        h.root.path().join("bundle/cli"),
        r#"echo '{"error":{"code":403,"message":"blocked by policy"}}'"#,
    )?;
    assert!(matches!(
        invoke_cold(&h.req, &h.sandbox).await,
        Err(E::ProcessFault(_))
    ));
    Ok(())
}

#[test]
fn grok_wire_parser_handles_text_structured_and_errors() -> TestResult {
    let mut h = Harness::new(Grok, "success")?;
    let structured = grok::parse(
        &h.req,
        &json!({
            "text": "{\"ok\":true}",
            "structuredOutput": {"ok": true},
            "usage": {"input_tokens": 100, "cache_read_input_tokens": 20, "output_tokens": 10, "reasoning_tokens": 4},
            "modelUsage": {"grok-4.7-build": {"inputTokens": 100}}
        }),
    )?;
    assert_eq!(structured.content, r#"{"ok":true}"#);
    assert_eq!(structured.reported_model.as_deref(), Some("grok-4.7-build"));
    assert_eq!(structured.usage.cached_read_tokens, Some(20));
    assert_eq!(structured.usage.reasoning_tokens, Some(4));

    h.req.compiled_preset.json_schema = None;
    std::sync::Arc::make_mut(&mut h.req.job_ctx).schema_path = None;
    let plain = grok::parse(
        &h.req,
        &json!({
            "text": "OK",
            "usage": {"input_tokens": 50, "output_tokens": 5},
            "modelUsage": {"grok-4.7": {}}
        }),
    )?;
    assert_eq!(plain.content, "OK");
    assert_eq!(plain.reported_model.as_deref(), Some("grok-4.7"));

    assert!(matches!(
        grok::parse(
            &h.req,
            &json!({"is_error": true, "error": "429 rate_limit_exceeded"})
        ),
        Err(E::QuotaRefusal { .. })
    ));
    assert!(matches!(
        grok::parse(&h.req, &json!({"error": "401 unauthorized"})),
        Err(E::AuthExpired(_))
    ));
    Ok(())
}

async fn run_validation_contract(
    h: &Harness,
    _reported: &str,
    _grand_total: &str,
) -> TestResult<Vec<agenthub_runners::repair::PhysicalCallRecord>> {
    use agenthub_core::validation::{ResponseValidator, ValidationDiagnostic};
    use agenthub_runners::repair::ValidationRepairExecutor;
    use embacle::types::{ChatMessage, ChatRequest};
    use std::sync::Arc;

    struct FixedDiagnostics;
    impl ResponseValidator for FixedDiagnostics {
        fn validate(&self, raw_json: &str) -> Result<(), Vec<ValidationDiagnostic>> {
            if raw_json.contains("99999.00") {
                return Err(vec![ValidationDiagnostic {
                    rule: "line_recalculation_error".into(),
                    json_pointer: "/sections/0/lines/0/recalculated_total".into(),
                    source_ref: Some("ЛСР!H15".into()),
                    expected: Some("12000.00".into()),
                    actual: Some("99999.00".into()),
                    message: "line total mismatch".into(),
                }]);
            }
            Ok(())
        }
    }

    let validator = Arc::new(FixedDiagnostics);
    let repair = ValidationRepairExecutor::new(
        h.req.job_ctx.clone(),
        Some(validator.clone()),
        Default::default(),
    );
    let result = repair
        .run(
            "agy",
            Arc::new(HarnessTransport {
                req: h.req.clone(),
                sandbox: h.sandbox.clone(),
                registry: None,
            }),
            false,
            &ChatRequest::new(vec![ChatMessage::user(&h.req.prompt_turn_text)]),
        )
        .await?;
    assert!(validator.validate(&result.content).is_ok());
    assert!(repair.abort.take().is_none());
    Ok(repair.ledger.records())
}

#[tokio::test]
async fn response_validator_repairs_mock_arithmetic_on_the_same_route() -> TestResult {
    let h = Harness::new(Agy, "repair_once")?;
    let records = run_validation_contract(&h, "12000.00", "14640.00").await?;
    assert_eq!(
        records
            .iter()
            .map(|call| (call.call_index, call.route_name))
            .collect::<Vec<_>>(),
        [(0, "agy"), (1, "agy")]
    );
    assert_eq!(records[0].model, records[1].model);
    assert_eq!(fs::read_to_string(h.root.path().join("state"))?, "2");
    let argv = fs::read_to_string(h.root.path().join("argv"))?;
    assert!(argv.contains("validation_diagnostics") && argv.contains("line_recalculation_error"));
    Ok(())
}

#[tokio::test]
async fn reported_source_discrepancy_completes_without_a_repair_turn() -> TestResult {
    let h = Harness::new(Agy, "success")?;
    fs::write(
        h.root.path().join("bundle/cli"),
        format!("cat <<'WIRE'\n{}\nWIRE\n", fixture!("agy_success.json")),
    )?;
    let records = run_validation_contract(&h, "15000.00", "18000.00").await?;
    assert_eq!(records.len(), 1);
    assert_eq!((records[0].call_index, records[0].route_name), (0, "agy"));
    assert_eq!(
        fs::read_to_string(h.root.path().join("pids"))?
            .lines()
            .count(),
        1
    );
    Ok(())
}

fn codex_extractor() -> TestResult<Harness> {
    let mut h = Harness::new(Codex, "success")?;
    let preset = PresetLoader::parse_toml(include_str!(
        "../../../config/seed_presets/structured-document-extractor.toml"
    ))?;
    h.req.compiled_preset = PresetCompiler::compile(
        &h.req.account,
        &preset,
        &TenantContext {
            routing_policy: h.req.job_ctx.routing_policy.clone(),
            project_instructions: String::new(),
        },
        &json!({}),
        30,
    )?;
    Ok(h)
}

#[tokio::test]
async fn codex_doc_read_uses_the_mounted_workspace_without_shell() -> TestResult {
    let mut h = codex_extractor()?;
    invoke_cold(&h.req, &h.sandbox).await?;
    let args = fs::read_to_string(h.root.path().join("argv"))?;
    assert!(args.contains("features.shell_tool=false"));
    assert!(args.contains("--sandbox\nread-only\n"));
    let config = args
        .lines()
        .find(|line| line.starts_with("mcp_servers="))
        .ok_or("missing read-only MCP server")?;
    assert!(config.contains("/workspace"));
    assert!(!config.contains(h.root.path().to_str().ok_or("temp path")?));
    h.req.compiled_preset.allowed_tools.clear();
    invoke_cold(&h.req, &h.sandbox).await?;
    let args = fs::read_to_string(h.root.path().join("argv"))?;
    assert!(!args.contains("mcp_servers="));
    Ok(())
}

#[test]
fn codex_reader_does_not_reuse_a_different_snapshot_with_identical_files() -> TestResult {
    use agenthub_runners::warm_registry::WarmWorkerKey;
    let mut h = codex_extractor()?;
    let other = codex_extractor()?;
    std::sync::Arc::make_mut(&mut h.req.job_ctx).session_affinity = Some("session".into());
    let first = WarmWorkerKey::from(&h.req);
    std::sync::Arc::make_mut(&mut h.req.job_ctx).snapshot_dir =
        other.req.job_ctx.snapshot_dir.clone();
    let second = WarmWorkerKey::from(&h.req);
    assert_eq!(first.workspace_identity, second.workspace_identity);
    assert_ne!(first, second);
    Ok(())
}

#[tokio::test]
async fn codex_doc_read_tracks_only_real_mcp_reads_cold_and_warm() -> TestResult {
    let mut h = codex_extractor()?;
    let root = h.root.path();
    let cli = root.join("codex");
    fs::write(&cli, include_str!("support/codex_document_client.py"))?;
    fs::set_permissions(&cli, fs::Permissions::from_mode(0o700))?;
    h.sandbox.host_binary = Some(cli);

    let snapshot = &h.req.job_ctx.snapshot_dir;
    fs::create_dir(snapshot.join("raw"))?;
    let raw = Uuid::new_v4();
    let normalized = Uuid::new_v4();
    fs::write(snapshot.join("raw/doc.txt"), raw.to_string())?;
    fs::write(snapshot.join("raw/other.bin"), "unused")?;
    fs::write(
        snapshot.join("normalized/large.txt"),
        format!("{}я", "x".repeat(16383)),
    )?;
    fs::write(
        snapshot.join("normalized/cells.json"),
        format!("строка {normalized}"),
    )?;
    fs::write(snapshot.join("manifest.json"), json!({
        "job_id": h.req.job_ctx.job_id.0,
        "files":[
            {"file_id":raw,"raw_path":"/workspace/raw/doc.txt","size_bytes":36,"sha256":"a"},
            {"file_id":normalized,"raw_path":"/workspace/raw/other.bin","size_bytes":6,"sha256":"b"}
        ],
        "normalized_artifacts":[{"source_file_id":normalized,"path":"/workspace/normalized/cells.json","sha256":"c"}]
    }).to_string())?;
    fs::write(root.join("private"), "outside")?;
    symlink(root.join("private"), snapshot.join("raw/link"))?;
    symlink(root, snapshot.join("raw/dir"))?;
    fs::hard_link(root.join("private"), snapshot.join("raw/hard"))?;

    let registry = WarmWorkerRegistry::new(Duration::from_secs(30));
    let mut expected = vec![raw, normalized];
    expected.sort();
    for output in [
        invoke_cold(&h.req, &h.sandbox).await?,
        registry.invoke(&h.req, &h.sandbox).await?,
    ] {
        assert_eq!(output.read_attachment_ids.as_ref(), Some(&expected));
        assert_eq!(output.tool_calls_count, Some(2));
        assert!(output.content.contains(&raw.to_string()));
        assert!(output.content.contains(&normalized.to_string()));
    }
    let idle = registry.invoke(&h.req, &h.sandbox).await?;
    assert_eq!(idle.read_attachment_ids, Some(vec![]));
    registry.shutdown_all().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires the 0.172.0 Codex bundle, bubblewrap and a local Ollama model"]
async fn codex_doc_read_from_real_bundle_returns_both_file_canaries() -> TestResult {
    let mut h = codex_extractor()?;
    h.sandbox.bwrap_bin = "/usr/bin/bwrap".into();
    h.sandbox.bundle.host_bundle_dir = std::env::var("TEST_CODEX_BUNDLE")?.into();
    h.sandbox.bundle.entrypoint_rel = std::env::var("TEST_CODEX_ENTRYPOINT")
        .unwrap_or_else(|_| "bin/codex".into())
        .into();
    let local_model = std::env::var("TEST_OLLAMA_MODEL")?;
    let compiled = &mut h.req.compiled_preset;
    compiled.model = local_model.clone();
    let index = compiled
        .cli_args
        .iter()
        .position(|a| a == "-m")
        .ok_or("model flag")?;
    compiled.cli_args[index + 1] = local_model;
    compiled.cli_args.splice(
        index..index,
        ["--oss", "--local-provider", "ollama"].map(str::to_owned),
    );
    let snapshot = &h.req.job_ctx.snapshot_dir;
    for (file, content) in &compiled.files_to_stage {
        let path = snapshot.join(file);
        fs::create_dir_all(path.parent().ok_or("missing parent")?)?;
        fs::write(path, content)?;
    }
    let raw = uuid::Uuid::new_v4().to_string();
    let normalized = uuid::Uuid::new_v4().to_string();
    fs::create_dir(snapshot.join("raw"))?;
    fs::write(snapshot.join("raw/value.txt"), &raw)?;
    fs::write(snapshot.join("normalized/value.txt"), &normalized)?;
    let id = Uuid::new_v4();
    fs::write(snapshot.join("manifest.json"), json!({
        "job_id": h.req.job_ctx.job_id.0,
        "files":[{"file_id":id, "raw_path":"/workspace/raw/value.txt","size_bytes":36,"sha256":"a"}],
        "normalized_artifacts":[{"source_file_id":id,"path":"/workspace/normalized/value.txt","sha256":"b"}]
    }).to_string())?;
    fs::write(
        snapshot.join("task_instructions.md"),
        "Read /workspace/raw/value.txt and /workspace/normalized/value.txt and return their exact contents as JSON string properties raw and normalized.",
    )?;
    h.req.remaining_deadline = Duration::from_secs(120);
    std::sync::Arc::make_mut(&mut h.req.job_ctx).deadline_at =
        chrono::Utc::now() + chrono::TimeDelta::seconds(120);
    let output = invoke_cold(&h.req, &h.sandbox).await?;
    assert_eq!(
        serde_json::from_str::<Value>(&output.content)?,
        json!({"raw":raw,"normalized":normalized})
    );
    assert_eq!(output.read_attachment_ids, Some(vec![id]));
    assert_eq!(output.reported_model, None);
    Ok(())
}
