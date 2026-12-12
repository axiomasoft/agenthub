//! Gemini headless JSON output.
use crate::{output_parse::extract_last_json_object, types::*};
use serde_json::Value;

pub fn parse(req: &CliInvokeRequest, v: &Value) -> WireResult<CliInvokeOutput> {
    if !v["error"].is_null() {
        return Err(wire_error(req, &v["error"].to_string(), &v["error"]));
    }
    let raw = v["response"]
        .as_str()
        .ok_or_else(|| fault("missing Gemini response"))?;
    let expects_schema =
        req.compiled_preset.json_schema.is_some() || req.job_ctx.schema_path.is_some();
    let content = if expects_schema && serde_json::from_str::<Value>(raw).is_err() {
        extract_last_json_object(raw).unwrap_or(raw)
    } else {
        raw
    };
    let models = v["stats"]["models"]
        .as_object()
        .ok_or_else(|| fault("missing Gemini model usage"))?;
    let (model, stats) = models
        .get_key_value(&req.compiled_preset.model)
        .or_else(|| models.iter().next())
        .ok_or_else(|| fault("empty Gemini model usage"))?;
    let mut output = result(
        req,
        content.into(),
        Some(model),
        usage(
            &stats["tokens"],
            "prompt",
            "candidates",
            "cached",
            "thoughts",
        )?,
    );
    output.tool_calls_count = reported_tool_calls(&v["stats"]).or_else(|| {
        v["stats"]["tools"]["totalCalls"]
            .as_i64()
            .filter(|n| *n >= 0)
    });
    Ok(output)
}
