//! codex-cli 0.172.0 exec and app-server contracts.
use crate::types::*;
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
    let content = String::from_utf8(bytes).map_err(unknown)?;
    if req.compiled_preset.json_schema.is_some() || req.job_ctx.schema_path.is_some() {
        json(content.as_bytes())?;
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

pub(crate) async fn turn(
    wire: &mut Wire,
    req: &CliInvokeRequest,
    thread: &str,
) -> WireResult<CliInvokeOutput> {
    let preset = &req.compiled_preset;
    let started = wire
        .rpc(
            "turn/start",
            json!({"threadId":thread,"input":[{"type":"text","text":req.prompt_turn_text}],
        "model":preset.model,"effort":preset.reasoning_effort,"outputSchema":preset.json_schema}),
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
