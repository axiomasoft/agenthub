//! Grok Build CLI headless JSON output envelope.
use crate::{output_parse::extract_last_json_object, types::*};
use serde_json::Value;

pub fn parse(req: &CliInvokeRequest, v: &Value) -> WireResult<CliInvokeOutput> {
    let expects_schema =
        req.compiled_preset.json_schema.is_some() || req.job_ctx.schema_path.is_some();
    let recovered_from_error = if v["is_error"] == true && v["error"].is_null() {
        v["result"]
            .as_str()
            .or_else(|| v["text"].as_str())
            .and_then(extract_last_json_object)
            .map(str::to_owned)
    } else {
        None
    };
    if recovered_from_error.is_none() && (v["is_error"] == true || !v["error"].is_null()) {
        let code = v["error"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{} {}", v["error"], v["result"]));
        return Err(wire_error(req, &code, &v["error"]));
    }
    let content = match recovered_from_error {
        Some(recovered) => recovered,
        None => match v
            .get("structuredOutput")
            .or_else(|| v.get("structured_output"))
            .filter(|val| !val.is_null())
        {
            Some(value) => value.to_string(),
            None => {
                let raw = v["text"]
                    .as_str()
                    .or_else(|| v["result"].as_str())
                    .ok_or_else(|| fault("missing Grok text response"))?;
                if (expects_schema || serde_json::from_str::<Value>(raw).is_err())
                    && serde_json::from_str::<Value>(raw).is_err()
                {
                    extract_last_json_object(raw)
                        .map(str::to_owned)
                        .unwrap_or_else(|| raw.into())
                } else {
                    raw.into()
                }
            }
        },
    };
    let resolved_model = v["model"].as_str().or_else(|| {
        v["modelUsage"]
            .as_object()
            .and_then(|models| models.keys().next().map(String::as_str))
    });
    let mut output = result(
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
    );
    output.tool_calls_count = reported_tool_calls(&v["usage"]);
    Ok(output)
}
