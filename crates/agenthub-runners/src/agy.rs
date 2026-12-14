//! agy 1.5.x print and stream-json result envelopes.
use crate::{output_parse::extract_last_json_object, types::*};
use agenthub_core::errors::TimeoutStage;
use serde_json::Value;

pub fn parse(req: &CliInvokeRequest, value: &Value) -> WireResult<CliInvokeOutput> {
    let value = if value["event"] == "result" && value["result"].is_object() {
        &value["result"]
    } else {
        value
    };
    if value["finished_reason"] == "print_timeout" {
        return Err(CliInvokeError::Timeout {
            stage: TimeoutStage::IdleNoProgress,
        });
    }
    if value["status"] != "SUCCESS" {
        let detail = if value["error"].is_null() {
            value
        } else {
            &value["error"]
        };
        let code = format!(
            "{} {} {}",
            value["status"], value["error"], value["message"]
        );
        return Err(wire_error(req, &code, detail));
    }
    let content = if req.compiled_preset.json_schema.is_some() || req.job_ctx.schema_path.is_some()
    {
        if let Some(structured) = value.get("structured_output").filter(|v| !v.is_null()) {
            structured.to_string()
        } else if let Some(recovered) = value["response"]
            .as_str()
            .and_then(extract_last_json_object)
        {
            recovered.to_owned()
        } else {
            return Err(fault("missing structured_output"));
        }
    } else {
        value["response"]
            .as_str()
            .ok_or_else(|| fault("missing response"))?
            .into()
    };
    let mut output = result(
        req,
        content,
        value["model"].as_str(),
        usage(
            &value["usage"],
            "input_tokens",
            "output_tokens",
            "cache_read_tokens",
            "thinking_tokens",
        )?,
    );
    output.tool_calls_count = reported_tool_calls(&value["usage"]);
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_fixtures;
    use agenthub_core::{
        TenantId,
        models::{AgentPreset, ProviderKind},
        preset_compiler::{PresetCompiler, TenantContext},
    };
    use serde_json::json;
    use tokio_util::sync::CancellationToken;

    #[test]
    fn parses_nested_stream_json_result_envelope() -> Result<(), Box<dyn std::error::Error>> {
        let account = test_fixtures::account(ProviderKind::Agy, std::path::PathBuf::from("/tmp"));
        let preset: AgentPreset = serde_json::from_value(json!({
            "slug": "test",
            "version": 1,
            "title": "Test",
            "system_prompt": "sys",
            "preferred_models": {"agy": "gemini-4-hydrogen"},
            "reasoning_effort": "low",
            "max_reasoning_effort": "high",
            "sandbox_policy": "doc_read",
            "allowed_tools": [],
        }))?;
        let mut compiled_preset = PresetCompiler::compile(
            &account,
            &preset,
            &TenantContext {
                routing_policy: test_fixtures::routing_policy(vec![ProviderKind::Agy]),
                project_instructions: String::new(),
            },
            &json!({}),
            60,
        )?;
        compiled_preset.json_schema = Some(json!({"type": "object"}));
        let req = CliInvokeRequest {
            job_ctx: std::sync::Arc::new(test_fixtures::job_context(
                TenantId::new_v4(),
                std::path::PathBuf::from("/tmp"),
                test_fixtures::routing_policy(vec![ProviderKind::Agy]),
            )),
            account: account.clone(),
            lease: test_fixtures::lease(account.account_id),
            compiled_preset,
            prompt_turn_text: "test".into(),
            remaining_deadline: std::time::Duration::from_secs(60),
            cancel_token: CancellationToken::new(),
            quota_scope_id: "agy-local".into(),
        };
        let event = json!({
            "event": "result",
            "result": {
                "conversation_id": "conv-1",
                "status": "SUCCESS",
                "response": "{\"ok\":true}",
                "structured_output": {"ok": true},
                "model": "gemini-4-hydrogen",
                "usage": {
                    "input_tokens": 100,
                    "output_tokens": 20,
                    "cache_read_tokens": 50,
                    "thinking_tokens": 10
                }
            }
        });
        let out = parse(&req, &event)?;
        assert_eq!(out.content, "{\"ok\":true}");
        assert_eq!(out.usage.prompt_tokens, 100);
        assert_eq!(out.usage.completion_tokens, 20);
        Ok(())
    }
}
