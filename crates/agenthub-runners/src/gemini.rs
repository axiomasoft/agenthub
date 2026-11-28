//! Gemini headless JSON output.
use crate::types::*;
use serde_json::Value;

pub fn parse(req: &CliInvokeRequest, v: &Value) -> WireResult<CliInvokeOutput> {
    if !v["error"].is_null() {
        return Err(wire_error(req, &v["error"].to_string(), &v["error"]));
    }
    let content = v["response"]
        .as_str()
        .ok_or_else(|| fault("missing Gemini response"))?;
    let models = v["stats"]["models"]
        .as_object()
        .ok_or_else(|| fault("missing Gemini model usage"))?;
    let (model, stats) = models
        .get_key_value(&req.compiled_preset.model)
        .or_else(|| models.iter().next())
        .ok_or_else(|| fault("empty Gemini model usage"))?;
    Ok(result(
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
    ))
}
