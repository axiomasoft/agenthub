//! Grok Build CLI headless JSON output envelope.
use crate::types::*;
use serde_json::Value;

pub fn parse(req: &CliInvokeRequest, v: &Value) -> WireResult<CliInvokeOutput> {
    let recovered_from_error = if v["is_error"] == true && v["error"].is_null() {
        v["result"]
            .as_str()
            .or_else(|| v["text"].as_str())
            .and_then(extract_last_json_object)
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
                if serde_json::from_str::<Value>(raw).is_err() {
                    extract_last_json_object(raw).unwrap_or_else(|| raw.into())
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

/// Extract the last valid JSON object from a stream of concatenated JSON values
/// (e.g. multi-turn CLI output where intermediate and final JSON objects are separated by `\n\n`).
pub(crate) fn extract_last_json_object(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let stream = serde_json::Deserializer::from_str(trimmed).into_iter::<Value>();
    let mut last_obj: Option<Value> = None;
    for item in stream {
        match item {
            Ok(v @ Value::Object(_)) => last_obj = Some(v),
            Ok(_) => {}
            Err(_) => break,
        }
    }
    last_obj.map(|v| v.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovers_last_json_object_from_concatenated_multi_turn_output() {
        let raw = "{\"estimates\":[]}\n\n{\"estimates\":[{\"ordinal\":1,\"rows\":[{\"name\":\"A\"}]}]}";
        let extracted = extract_last_json_object(raw).expect("should extract last object");
        let parsed: Value = serde_json::from_str(&extracted).expect("valid json");
        assert_eq!(parsed["estimates"][0]["ordinal"], 1);
    }

    #[test]
    fn extract_last_json_object_returns_none_for_plain_error_text() {
        assert!(extract_last_json_object("rate limit exceeded").is_none());
        assert!(extract_last_json_object("   ").is_none());
    }
}
