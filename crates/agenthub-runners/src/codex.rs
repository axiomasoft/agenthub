//! codex-cli 0.172.0 exec and app-server contracts.
use crate::{output_parse::extract_last_json_object, types::*};
use agenthub_core::models::{ProviderKind, SandboxPolicy};
use std::path::Path;

pub(crate) fn uses_document_reader(req: &CliInvokeRequest) -> bool {
    let preset = &req.compiled_preset;
    preset.provider == ProviderKind::Codex
        && preset.sandbox_policy == SandboxPolicy::DocRead
        && !preset.allowed_tools.is_empty()
}

/// Both exec and app-server accept the same process-level MCP configuration.
/// Materialize it after host path rewriting: the host workspace is a view with
/// symlinks, so use its name only as an alias for the original snapshot.
pub(crate) fn configure_document_reader(
    req: &CliInvokeRequest,
    args: &mut Vec<String>,
    host_workspace: Option<&str>,
) -> WireResult<()> {
    if !uses_document_reader(req) {
        return Ok(());
    }
    let root = match host_workspace {
        Some(_) => req
            .job_ctx
            .snapshot_dir
            .to_str()
            .ok_or_else(|| fault("invalid snapshot path"))?,
        None => "/workspace",
    };
    // The script is compiled into the runner. Isolated Python skips imports
    // from the workspace, user site, PYTHONPATH and site initialization.
    let mut argv = vec![
        "-I",
        "-S",
        "-B",
        "-u",
        "-c",
        include_str!("codex_documents.py"),
        root,
        host_workspace.unwrap_or("/workspace"),
    ];
    argv.extend(req.compiled_preset.allowed_tools.iter().map(String::as_str));
    let encoded = serde_json::to_string(&argv).map_err(fault)?;
    args.extend([
        "-c".into(),
        format!(r#"mcp_servers={{agenthub={{command="/usr/bin/python3",args={encoded},required=true}}}}"#),
    ]);
    Ok(())
}

// Count completed CLI tool items. Attachment evidence is collected separately
// so a command or a tool call on an unrelated file never proves a read.
fn tool_item(item: &Value) -> bool {
    matches!(
        item["type"].as_str(),
        Some(
            "command_execution"
                | "commandExecution"
                | "mcp_tool_call"
                | "mcpToolCall"
                | "dynamicToolCall"
                | "imageView"
                | "image_view"
                | "viewImage"
                | "view_image"
        )
    )
}

pub fn parse(
    req: &CliInvokeRequest,
    stdout: &[u8],
    out: &Path,
    limit: u64,
) -> WireResult<CliInvokeOutput> {
    let mut completed = None;
    let mut tool_calls = None;
    let mut provider_count = None;
    let mut reported_model = None;
    for line in stdout
        .split(|b| *b == b'\n')
        .filter(|line| !line.is_empty())
    {
        let event = json(line)?;
        match event["type"].as_str() {
            Some("turn.failed") => {
                return Err(wire_error(
                    req,
                    event["error"]["code"].as_str().unwrap_or("turn.failed"),
                    &event["error"],
                ));
            }
            Some("item.completed") => {
                *tool_calls.get_or_insert(0_i64) += i64::from(tool_item(&event["item"]));
            }
            Some("turn.completed") => {
                provider_count = reported_tool_calls(&event["usage"]);
                reported_model = event["model"].as_str().map(str::to_owned);
                completed = Some(usage(
                    &event["usage"],
                    "input_tokens",
                    "output_tokens",
                    "cached_input_tokens",
                    "reasoning_tokens",
                )?)
            }
            _ => (),
        }
    }
    let tokens = completed.ok_or_else(|| unknown("EOF before turn.completed"))?;
    let bytes = agenthub_sandbox::workspace::read_artifact(out, Path::new("result.json"), limit)
        .map_err(unknown)?;
    let mut content = String::from_utf8(bytes).map_err(unknown)?;
    if (req.compiled_preset.json_schema.is_some() || req.job_ctx.schema_path.is_some())
        && serde_json::from_str::<Value>(&content).is_err()
    {
        if let Some(extracted) = extract_last_json_object(&content) {
            content = extracted.to_owned();
        } else {
            json(content.as_bytes())?;
        }
    }
    let mut output = result(req, content, reported_model.as_deref(), tokens);
    output.tool_calls_count = provider_count.or(tool_calls);
    Ok(output)
}

use crate::rpc::Wire;
use embacle::types::TokenUsage;
use serde_json::{Value, json};

pub(crate) fn resolve_thread_start_params(
    req: &CliInvokeRequest,
    host_cwd: Option<&Path>,
) -> WireResult<Value> {
    let mut params = req
        .compiled_preset
        .codex_warm_thread_params
        .clone()
        .ok_or_else(|| fault("missing compiled thread policy"))?;
    if let Some(host_workspace) = host_cwd
        && let Some(obj) = params.as_object_mut()
    {
        let host_str = host_workspace.to_string_lossy().into_owned();
        if let Some(Value::String(cwd)) = obj.get_mut("cwd") {
            *cwd = if cwd == "/scratch" {
                let scratch = host_workspace.join("scratch");
                let _ = std::fs::create_dir_all(&scratch);
                scratch.to_string_lossy().into_owned()
            } else {
                cwd.replace("/workspace", &host_str)
            };
        }
        if let Some(Value::Object(cfg)) = obj.get_mut("config") {
            for val in cfg.values_mut() {
                if let Value::String(s) = val {
                    *s = s.replace("/workspace", &host_str);
                }
            }
        }
    }
    Ok(params)
}

pub(crate) async fn start_thread(
    wire: &mut Wire,
    req: &CliInvokeRequest,
    host_cwd: Option<&Path>,
) -> WireResult<String> {
    wire.initialize().await?;
    let params = resolve_thread_start_params(req, host_cwd)?;
    let thread = wire.rpc("thread/start", params.clone()).await?;
    if thread["approvalPolicy"] != "never"
        || thread["cwd"] != params["cwd"]
        || match params["sandbox"].as_str() {
            Some("read-only") => thread["sandbox"]["type"] != "readOnly",
            Some("workspace-write") => {
                thread["sandbox"]["type"] != "workspaceWrite"
                    || thread["sandbox"]["networkAccess"] != false
            }
            _ => true,
        }
    {
        return Err(fault("thread rejected compiled sandbox policy"));
    }
    Ok(thread["thread"]["id"]
        .as_str()
        .ok_or_else(|| fault("missing thread id"))?
        .into())
}

fn resolve_output_schema(req: &CliInvokeRequest) -> WireResult<Option<Value>> {
    if let Some(path) = &req.job_ctx.schema_path {
        let rel = if let Ok(rel) = path.strip_prefix("/workspace") {
            rel
        } else if let Ok(rel) = path.strip_prefix(&req.job_ctx.snapshot_dir) {
            rel
        } else if path.is_relative() {
            path.as_path()
        } else {
            return Err(fault("schema_path outside workspace"));
        };
        let bytes =
            agenthub_sandbox::workspace::read_artifact(&req.job_ctx.snapshot_dir, rel, 1024 * 1024)
                .map_err(fault)?;
        let schema = serde_json::from_slice(&bytes).map_err(fault)?;
        return Ok(Some(schema));
    }
    Ok(req.compiled_preset.json_schema.clone())
}

pub(crate) async fn turn(
    wire: &mut Wire,
    req: &CliInvokeRequest,
    thread: &str,
) -> WireResult<CliInvokeOutput> {
    let preset = &req.compiled_preset;
    let output_schema = resolve_output_schema(req)?;
    let started = wire
        .rpc(
            "turn/start",
            json!({"threadId":thread,"input":[{"type":"text","text":req.prompt_turn_text}],
        "model":preset.model,"effort":preset.reasoning_effort,"outputSchema":output_schema}),
        )
        .await?;
    let id = started["turn"]["id"]
        .as_str()
        .ok_or_else(|| unknown("missing turn id"))?;
    let mut interrupt = None;
    let mut acknowledged = false;
    let mut interrupted = false;
    let mut tokens = TokenUsage::default();
    let mut observed_stream_tool_calls: Option<i64> = None;
    loop {
        let event = tokio::select! {
            biased;
            _ = req.cancel_token.cancelled(), if interrupt.is_none() => {
                interrupt = Some(wire.request("turn/interrupt",json!({"threadId":thread,"turnId":id})).await?);
                continue;
            }
            e = wire.read() => e?,
        };
        if interrupt.is_some() && event["id"].as_u64() == interrupt {
            if event.get("result").is_none() {
                return Err(unknown("interrupt acknowledgement missing"));
            }
            acknowledged = true;
        }
        let p = &event["params"];
        if event["method"] == "item/completed" && p["threadId"] == thread {
            let item = &p["item"];
            *observed_stream_tool_calls.get_or_insert(0_i64) += i64::from(tool_item(item));
        }
        if event["method"] == "thread/tokenUsage/updated"
            && p["threadId"] == thread
            && p["turnId"] == id
        {
            tokens = usage(
                &p["tokenUsage"]["last"],
                "inputTokens",
                "outputTokens",
                "cachedInputTokens",
                "reasoningOutputTokens",
            )?;
        }
        let t = &p["turn"];
        if event["method"] == "turn/completed" && p["threadId"] == thread && t["id"] == id {
            match t["status"].as_str() {
                Some("interrupted") if interrupt.is_some() => interrupted = true,
                Some("completed") if interrupt.is_none() => {
                    let mut text = t["items"]
                        .as_array()
                        .and_then(|items| items.iter().rev().find(|x| x["type"] == "agentMessage"))
                        .and_then(|item| item["text"].as_str())
                        .ok_or_else(|| unknown("missing agentMessage"))?
                        .to_owned();
                    if output_schema.is_some()
                        && serde_json::from_str::<Value>(&text).is_err()
                        && let Some(extracted) = extract_last_json_object(&text)
                    {
                        text = extracted.to_owned();
                    }
                    let mut output = result(req, text, t["model"].as_str(), tokens);
                    let turn_items_count = t["items"].as_array().and_then(|items| {
                        let tools =
                            i64::try_from(items.iter().filter(|item| tool_item(item)).count())
                                .ok()?;
                        if tools > 0 || observed_stream_tool_calls.is_none() {
                            Some(tools)
                        } else {
                            None
                        }
                    });
                    output.tool_calls_count = turn_items_count.or(observed_stream_tool_calls);
                    return Ok(output);
                }
                _ => {
                    return Err(wire_error(
                        req,
                        &t.get("error").unwrap_or(&Value::Null).to_string(),
                        &t["error"],
                    ));
                }
            }
        }
        if acknowledged && interrupted {
            return Err(CliInvokeError::Cancelled);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_fixtures;
    use agenthub_core::{
        TenantId,
        models::{AgentPreset, ProviderKind},
        preset_compiler::{BOOTSTRAP_PROMPT, PresetCompiler, TenantContext},
    };
    use std::{fs, path::PathBuf, sync::Arc};
    use tokio_util::sync::CancellationToken;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

    fn codex_request(
        snapshot_dir: PathBuf,
        schema_path: Option<PathBuf>,
    ) -> TestResult<CliInvokeRequest> {
        let mut account = test_fixtures::account(ProviderKind::Codex, snapshot_dir.join("profile"));
        account.quota_scope_id = "scope-codex".into();
        let mut routing_policy = test_fixtures::routing_policy(vec![ProviderKind::Codex]);
        routing_policy.allow_paid_fallback = false;
        let preset: AgentPreset = serde_json::from_value(json!({
            "slug": "test",
            "version": 1,
            "title": "Test",
            "system_prompt": "sys",
            "preferred_models": {"codex": "gpt-6.1-sol"},
            "reasoning_effort": "medium",
            "max_reasoning_effort": "high",
            "sandbox_policy": "doc_read",
            "allowed_tools": [],
            "default_json_schema": {"type": "object", "properties": {"preset": {"type": "string"}}},
        }))?;
        let compiled_preset = PresetCompiler::compile(
            &account,
            &preset,
            &TenantContext {
                routing_policy: routing_policy.clone(),
                project_instructions: String::new(),
            },
            &json!({}),
            60,
        )?;
        let tenant_id = account.owner_tenant_id.unwrap_or_else(TenantId::new_v4);
        let mut job_ctx = test_fixtures::job_context(tenant_id, snapshot_dir, routing_policy);
        job_ctx.schema_path = schema_path;

        Ok(CliInvokeRequest {
            lease: test_fixtures::lease(account.account_id),
            account,
            job_ctx: Arc::new(job_ctx),
            compiled_preset,
            prompt_turn_text: BOOTSTRAP_PROMPT.into(),
            remaining_deadline: std::time::Duration::from_secs(10),
            cancel_token: CancellationToken::new(),
            quota_scope_id: "scope-codex".into(),
        })
    }

    #[test]
    fn doc_read_mcp_binds_the_snapshot_and_only_the_enabled_tools() -> TestResult {
        use crate::warm_registry::WarmWorkerKey;
        let snapshot = tempfile::tempdir()?;
        let mut req = codex_request(snapshot.path().to_path_buf(), None)?;
        let mut args = Vec::new();
        configure_document_reader(&req, &mut args, None)?;
        assert!(args.is_empty());

        req.compiled_preset.allowed_tools = vec!["view_file".into()];
        for (alias, root) in [
            (None, "/workspace"),
            (
                Some("/view with spaces"),
                snapshot.path().to_str().ok_or("snapshot path")?,
            ),
        ] {
            args.clear();
            configure_document_reader(&req, &mut args, alias)?;
            assert_eq!(args.len(), 2);
            assert_eq!(args[0], "-c");
            let encoded = args[1]
                .strip_prefix(r#"mcp_servers={agenthub={command="/usr/bin/python3",args="#)
                .and_then(|value| value.strip_suffix(",required=true}}"))
                .ok_or("missing required document reader")?;
            let argv: Vec<String> = serde_json::from_str(encoded)?;
            assert_eq!(argv[..5], ["-I", "-S", "-B", "-u", "-c"]);
            assert_eq!(argv[5], include_str!("codex_documents.py"));
            assert_eq!(
                argv[6..],
                [root, alias.unwrap_or("/workspace"), "view_file"]
            );
        }

        for (provider, policy) in [
            (ProviderKind::Codex, SandboxPolicy::WorkspaceCompute),
            (ProviderKind::Claude, SandboxPolicy::DocRead),
        ] {
            req.compiled_preset.provider = provider;
            req.compiled_preset.sandbox_policy = policy;
            args.clear();
            configure_document_reader(&req, &mut args, None)?;
            assert!(args.is_empty());
            assert!(WarmWorkerKey::from(&req).document_snapshot.is_none());
        }
        Ok(())
    }

    #[test]
    fn counts_only_cli_items_not_model_output() -> TestResult {
        let dir = tempfile::tempdir()?;
        let req = codex_request(dir.path().to_path_buf(), None)?;
        fs::write(dir.path().join("result.json"), r#"{"tool_calls_count":99}"#)?;
        let done = json!({"type":"turn.completed","usage":{"input_tokens":1,"output_tokens":2}});
        let answer = json!({"type":"item.completed","item":{"type":"agent_message"}});
        let command = json!({"type":"item.completed","item":{"type":"command_execution"}});
        for (events, expected) in [
            (done.to_string(), None),
            (format!("{answer}\n{done}"), Some(0)),
            (format!("{command}\n{answer}\n{done}"), Some(1)),
        ] {
            let output = super::parse(&req, events.as_bytes(), dir.path(), 4096)?;
            assert_eq!(output.tool_calls_count, expected);
        }
        Ok(())
    }

    #[test]
    fn resolve_output_schema_prefers_job_schema_path_and_falls_back_to_preset() -> TestResult {
        let dir = tempfile::tempdir()?;
        let job_schema = json!({"type": "object", "required": ["from_job"]});
        fs::write(dir.path().join("schema.json"), job_schema.to_string())?;

        let req_with_job_schema = codex_request(
            dir.path().to_path_buf(),
            Some(PathBuf::from("/workspace/schema.json")),
        )?;
        assert_eq!(
            resolve_output_schema(&req_with_job_schema)?,
            Some(job_schema)
        );

        let mut req_without_job_schema = codex_request(dir.path().to_path_buf(), None)?;
        assert_eq!(
            resolve_output_schema(&req_without_job_schema)?,
            req_without_job_schema.compiled_preset.json_schema
        );

        req_without_job_schema.compiled_preset.json_schema = None;
        assert_eq!(resolve_output_schema(&req_without_job_schema)?, None);
        Ok(())
    }

    #[test]
    fn tool_item_recognizes_image_view_variants() {
        for kind in [
            "command_execution",
            "commandExecution",
            "mcp_tool_call",
            "mcpToolCall",
            "dynamicToolCall",
            "imageView",
            "image_view",
            "viewImage",
            "view_image",
        ] {
            assert!(tool_item(&json!({"type": kind})), "missing {kind}");
        }
        assert!(!tool_item(&json!({"type": "agentMessage"})));
    }

    #[test]
    fn resolve_thread_start_params_rewrites_host_workspace_paths() -> TestResult {
        let dir = tempfile::tempdir()?;
        let req = codex_request(dir.path().to_path_buf(), None)?;
        let container_params = resolve_thread_start_params(&req, None)?;
        assert_eq!(container_params["cwd"], "/workspace");
        assert_eq!(
            container_params["config"]["model_instructions_file"],
            "/workspace/system_prompt.md"
        );

        let host_ws = dir.path().join("host_ws");
        std::fs::create_dir_all(&host_ws)?;
        let host_params = resolve_thread_start_params(&req, Some(&host_ws))?;
        assert_eq!(host_params["cwd"], host_ws.to_string_lossy().as_ref());
        assert_eq!(
            host_params["config"]["model_instructions_file"],
            host_ws.join("system_prompt.md").to_string_lossy().as_ref()
        );
        Ok(())
    }
}
