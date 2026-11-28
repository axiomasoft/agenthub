//! Claude 2.1.x print results.
use crate::types::*;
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
    let content = match v.get("structured_output").filter(|v| !v.is_null()) {
        Some(value) => value.to_string(),
        None => v["result"]
            .as_str()
            .ok_or_else(|| fault("missing Claude result"))?
            .into(),
    };
    Ok(result(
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
    ))
}
