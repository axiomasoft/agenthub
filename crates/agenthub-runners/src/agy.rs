//! agy 1.5.x print and stream-json result envelopes.
use crate::types::*;
use agenthub_core::errors::TimeoutStage;
use serde_json::Value;

pub fn parse(req: &CliInvokeRequest, value: &Value) -> WireResult<CliInvokeOutput> {
    if value["finished_reason"] == "print_timeout" {
        return Err(CliInvokeError::Timeout {
            stage: TimeoutStage::IdleNoProgress,
        });
    }
    if value["status"] != "SUCCESS" {
        return Err(wire_error(
            req,
            &format!("{} {}", value["status"], value["error"]),
            &value["error"],
        ));
    }
    let content = if req.compiled_preset.json_schema.is_some() || req.job_ctx.schema_path.is_some()
    {
        value
            .get("structured_output")
            .filter(|v| !v.is_null())
            .ok_or_else(|| fault("missing structured_output"))?
            .to_string()
    } else {
        value["response"]
            .as_str()
            .ok_or_else(|| fault("missing response"))?
            .into()
    };
    Ok(result(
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
    ))
}
