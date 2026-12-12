//! agy 1.5.x print and stream-json result envelopes.
use crate::{output_parse::extract_last_json_object, types::*};
use agenthub_core::errors::TimeoutStage;
use serde_json::Value;

pub fn parse(req: &CliInvokeRequest, value: &Value) -> WireResult<CliInvokeOutput> {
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
