//! Grok Build CLI headless JSON output envelope.
use crate::types::*;
use serde_json::Value;

pub fn parse(req: &CliInvokeRequest, v: &Value) -> WireResult<CliInvokeOutput> {
    if v["is_error"] == true || !v["error"].is_null() {
        let code = v["error"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{} {}", v["error"], v["result"]));
        return Err(wire_error(req, &code, &v["error"]));
    }
    let content = match v
        .get("structuredOutput")
        .or_else(|| v.get("structured_output"))
        .filter(|val| !val.is_null())
    {
        Some(value) => value.to_string(),
        None => v["text"]
            .as_str()
            .or_else(|| v["result"].as_str())
            .ok_or_else(|| fault("missing Grok text response"))?
            .into(),
    };
    let resolved_model = v["model"].as_str().or_else(|| {
        v["modelUsage"]
            .as_object()
            .and_then(|models| models.keys().next().map(String::as_str))
    });
    Ok(result(
        req,
        content,
        resolved_model,
        usage(
            &v["usage"],
            "input_tokens",
            "output_tokens",
            "cache_read_input_tokens",
            "reasoning_tokens",
        )?,
    ))
}
