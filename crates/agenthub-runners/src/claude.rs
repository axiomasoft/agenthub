//! Claude 2.1.x print results.
use crate::{output_parse::extract_last_json_object, types::*};
use serde_json::Value;

pub fn parse(req: &CliInvokeRequest, v: &Value) -> WireResult<CliInvokeOutput> {
    if v.get("permission_denials")
        .is_some_and(|denials| !denials.is_array())
    {
        return Err(fault("invalid permission_denials"));
    }
    if v["permission_denials"]
        .as_array()
        .is_some_and(|denials| !denials.is_empty())
    {
        return Err(CliInvokeError::PermissionDenied(
            "tool permission denied".into(),
        ));
    }
    if v["type"] != "result" || v["is_error"] != false || v["subtype"] != "success" {
        return Err(wire_error(
            req,
            &format!("{} {} {}", v["subtype"], v["error"], v["result"]),
            &v["error"],
        ));
    }
    let expects_schema =
        req.compiled_preset.json_schema.is_some() || req.job_ctx.schema_path.is_some();
    let content = match v.get("structured_output").filter(|v| !v.is_null()) {
        Some(value) => value.to_string(),
        None => {
            let raw = v["result"]
                .as_str()
                .ok_or_else(|| fault("missing Claude result"))?;
            if expects_schema && serde_json::from_str::<Value>(raw).is_err() {
                extract_last_json_object(raw)
                    .map(str::to_owned)
                    .unwrap_or_else(|| raw.into())
            } else {
                raw.into()
            }
        }
    };
    let mut output = result(
        req,
        content,
        v["model"].as_str(),
        usage(
            &v["usage"],
            "input_tokens",
            "output_tokens",
            "cache_read_input_tokens",
            "thinking_tokens",
        )?,
    );
    output.tool_calls_count = reported_tool_calls(&v["usage"]);
    Ok(output)
}
