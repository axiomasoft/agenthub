//! codex-cli 0.172.0 exec and app-server contracts.
use crate::{output_parse::extract_last_json_object, types::*};
use std::path::Path;

pub fn parse(
    req: &CliInvokeRequest,
    stdout: &[u8],
    out: &Path,
    limit: u64,
) -> WireResult<CliInvokeOutput> {
    let mut completed = None;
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
            Some("turn.completed") => {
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
    if req.compiled_preset.json_schema.is_some() || req.job_ctx.schema_path.is_some() {
        if serde_json::from_str::<Value>(&content).is_err() {
            if let Some(extracted) = extract_last_json_object(&content) {
                content = extracted.to_owned();
            } else {
                json(content.as_bytes())?;
            }
        }
    }
    Ok(result(req, content, reported_model.as_deref(), tokens))
}

use crate::rpc::Wire;
use embacle::types::TokenUsage;
use serde_json::{Value, json};

pub(crate) async fn start_thread(wire: &mut Wire, req: &CliInvokeRequest) -> WireResult<String> {
    wire.initialize().await?;
    let params = req
        .compiled_preset
        .codex_warm_thread_params
        .as_ref()
        .ok_or_else(|| fault("missing compiled thread policy"))?;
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
                    let text = t["items"]
                        .as_array()
                        .and_then(|items| items.iter().rev().find(|x| x["type"] == "agentMessage"))
                        .and_then(|item| item["text"].as_str())
                        .ok_or_else(|| unknown("missing agentMessage"))?;
                    return Ok(result(req, text.into(), t["model"].as_str(), tokens));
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
}
