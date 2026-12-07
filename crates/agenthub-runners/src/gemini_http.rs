//! Native Gemini Developer API representation for generateContent.
use agenthub_core::models::ReasoningEffort;
use embacle::types::{
    ChatRequest, ChatResponse, MessageRole, ResponseFormat, RunnerError, TokenUsage,
};
use serde_json::{Value, json};

pub(crate) fn request(
    req: &ChatRequest,
    model: &str,
    effort: Option<ReasoningEffort>,
    raw_pdfs: &[crate::http_context::RawPdfAttachment],
) -> Result<Value, RunnerError> {
    let mut system = Vec::new();
    let mut contents = Vec::new();
    let last_user_idx = req
        .messages
        .iter()
        .rposition(|message| message.role == MessageRole::User);
    let pdf_parts = || -> Vec<Value> {
        raw_pdfs
            .iter()
            .map(|pdf| {
                json!({
                    "inlineData": {
                        "mimeType": "application/pdf",
                        "data": crate::api_http::encode_base64(&pdf.bytes),
                    }
                })
            })
            .collect()
    };
    for (idx, message) in req.messages.iter().enumerate() {
        let mut parts = Vec::new();
        if !message.content.is_empty() || raw_pdfs.is_empty() || Some(idx) != last_user_idx {
            parts.push(json!({"text": message.content}));
        }
        if Some(idx) == last_user_idx && !raw_pdfs.is_empty() {
            parts.extend(pdf_parts());
        }
        match message.role {
            MessageRole::System => system.push(json!({"text": message.content})),
            MessageRole::User => contents.push(json!({"role":"user","parts":parts})),
            MessageRole::Assistant => contents.push(json!({"role":"model","parts":parts})),
            MessageRole::Tool => {
                return Err(RunnerError::invalid_request(
                    "Gemini HTTP requires text messages",
                ));
            }
        }
    }
    if last_user_idx.is_none() && !raw_pdfs.is_empty() {
        contents.push(json!({"role": "user", "parts": pdf_parts()}));
    }
    let normalized_model = model.strip_prefix("models/").unwrap_or(model);
    let is_gemini_4 = normalized_model.starts_with("gemini-4-");
    let mut config = json!({"maxOutputTokens":req.max_tokens});
    if !raw_pdfs.is_empty() {
        config["mediaResolution"] = json!("MEDIA_RESOLUTION_HIGH");
    }
    if !is_gemini_4 {
        if let Some(value) = req.temperature {
            config["temperature"] = json!(value);
        }
        if let Some(value) = req.top_p {
            config["topP"] = json!(value);
        }
    }
    if let Some(value) = &req.stop {
        config["stopSequences"] = json!(value);
    }
    match &req.response_format {
        Some(ResponseFormat::JsonSchema { schema, .. }) => {
            config["responseMimeType"] = json!("application/json");
            config["responseJsonSchema"] = schema.clone();
        }
        Some(ResponseFormat::JsonObject) => config["responseMimeType"] = json!("application/json"),
        _ => {}
    }
    if normalized_model.starts_with("gemini-2.5-") {
        // Gemini 2.5 uses an explicit token budget. Bound it even when no effort is pinned.
        let budget = match effort.unwrap_or(ReasoningEffort::High) {
            ReasoningEffort::Low => 512,
            ReasoningEffort::Medium => 1024,
            ReasoningEffort::High => 4096,
            ReasoningEffort::None | ReasoningEffort::XHigh | ReasoningEffort::Max => {
                return Err(RunnerError::invalid_request(
                    "Unsupported Gemini thinking effort",
                ));
            }
        };
        config["thinkingConfig"] = json!({"thinkingBudget":budget});
    } else if let Some(effort) = effort {
        let allows_xhigh = matches!(normalized_model, "gemini-4-hydrogen" | "gemini-4-neon")
            || normalized_model.starts_with("gemini-4-hydrogen-")
            || normalized_model.starts_with("gemini-4-neon-");
        let level = match effort {
            ReasoningEffort::Low => "LOW",
            ReasoningEffort::Medium => "MEDIUM",
            ReasoningEffort::High => "HIGH",
            ReasoningEffort::XHigh if allows_xhigh => "XHIGH",
            ReasoningEffort::None | ReasoningEffort::XHigh | ReasoningEffort::Max => {
                return Err(RunnerError::invalid_request(
                    "Unsupported Gemini thinking effort",
                ));
            }
        };
        config["thinkingConfig"] = json!({"thinkingLevel":level});
    }
    let mut body = json!({"contents":contents,"generationConfig":config});
    if !system.is_empty() {
        body["systemInstruction"] = json!({"parts":system});
    }
    Ok(body)
}

pub(crate) fn response(body: &Value, has_prompt: bool) -> Option<ChatResponse> {
    let candidate = &body["candidates"][0];
    let content = candidate
        .pointer("/content/parts")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|part| part["thought"] != true)
        .filter_map(|part| part["text"].as_str())
        .collect::<String>();
    let raw = &body["usageMetadata"];
    let prompt = super::api_http::tokens(&raw["promptTokenCount"])?;
    let reasoning = super::api_http::optional_tokens(raw.get("thoughtsTokenCount"))?;
    let cached = super::api_http::optional_tokens(raw.get("cachedContentTokenCount"))?;
    if super::api_http::optional_tokens(raw.get("toolUsePromptTokenCount"))? != 0 {
        return None;
    }
    let base = prompt.checked_add(reasoning)?;
    let completion = match raw.get("candidatesTokenCount") {
        Some(count) => super::api_http::tokens(count)?,
        None if content.is_empty()
            && super::api_http::tokens(&raw["totalTokenCount"]) == Some(base) =>
        {
            0
        }
        None => return None,
    };
    let total = base.checked_add(completion)?;
    if raw
        .get("totalTokenCount")
        .is_some_and(|value| super::api_http::tokens(value) != Some(total))
    {
        return None;
    }
    let usage = TokenUsage::new(prompt, completion, total)
        .with_reasoning(Some(reasoning))
        .with_cache(Some(cached), None);
    if !super::api_http::consistent_usage(&usage, has_prompt, !content.is_empty()) {
        return None;
    }
    Some(ChatResponse {
        content,
        model: body["modelVersion"]
            .as_str()
            .filter(|model| !model.is_empty())?
            .into(),
        usage: Some(usage),
        finish_reason: candidate["finishReason"].as_str().map(|reason| {
            match reason {
                "STOP" => "stop",
                "MAX_TOKENS" => "length",
                other => other,
            }
            .into()
        }),
        warnings: None,
        tool_calls: None,
        replay_blocks: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use embacle::types::ChatMessage;

    #[test]
    fn native_schema_thinking_and_usage() -> Result<(), Box<dyn std::error::Error>> {
        let mut req = ChatRequest::new(vec![
            ChatMessage::system("system"),
            ChatMessage::user("question"),
        ]);
        req.max_tokens = Some(500);
        // Verbatim schema from Agelto resources/ai/schemas.
        let schema: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/agelto_attached_estimate_result.v1.schema.json"
        ))?;
        req.response_format = Some(ResponseFormat::JsonSchema {
            name: "agelto_estimates_v1".into(),
            schema: schema.clone(),
        });
        let config = request(&req, "gemini-4-fixture", Some(ReasoningEffort::Medium), &[])?;
        assert_eq!(config["generationConfig"]["responseJsonSchema"], schema);
        assert!(config["generationConfig"].get("responseSchema").is_none());
        assert_eq!(
            config["generationConfig"]["responseMimeType"],
            "application/json"
        );
        assert_eq!(
            config["generationConfig"]["thinkingConfig"],
            json!({"thinkingLevel":"MEDIUM"})
        );
        assert_eq!(config["generationConfig"]["maxOutputTokens"], 500);
        assert_eq!(config["systemInstruction"]["parts"][0]["text"], "system");
        let budget = request(&req, "gemini-2.5-pro", Some(ReasoningEffort::Low), &[])?;
        assert_eq!(
            budget["generationConfig"]["thinkingConfig"],
            json!({"thinkingBudget":512})
        );
        let result = response(&json!({
            "modelVersion":"fixture-version",
            "candidates":[{"content":{"parts":[{"text":"thought","thought":true},{"text":"{}"}]},"finishReason":"STOP"}],
            "usageMetadata":{"promptTokenCount":50,"cachedContentTokenCount":10,"candidatesTokenCount":2,"thoughtsTokenCount":20,"totalTokenCount":72}
        }), true).ok_or("missing response")?;
        assert_eq!(result.content, "{}");
        assert_eq!(result.model, "fixture-version");
        let usage = result.usage.ok_or("missing usage")?;
        assert_eq!(
            (
                usage.cached_read_tokens,
                usage.completion_tokens,
                usage.reasoning_tokens,
                usage.total_tokens
            ),
            (Some(10), 2, Some(20), 72)
        );
        Ok(())
    }

    #[test]
    fn nonempty_output_requires_a_consistent_candidate_token_count() {
        let mut body = json!({
            "modelVersion":"gemini-4-fixture",
            "candidates":[{"content":{"parts":[{"text":"{}"}]},"finishReason":"STOP"}],
            "usageMetadata":{"promptTokenCount":50,"thoughtsTokenCount":20,"totalTokenCount":72}
        });
        assert!(response(&body, true).is_none());
        body["usageMetadata"]["candidatesTokenCount"] = json!(0);
        body["usageMetadata"]["totalTokenCount"] = json!(70);
        assert!(response(&body, true).is_none());
        body["usageMetadata"]["candidatesTokenCount"] = json!(2);
        assert!(response(&body, true).is_none());
        body["usageMetadata"]["totalTokenCount"] = json!(72);
        assert!(response(&body, true).is_some());
        body["modelVersion"] = Value::Null;
        assert!(response(&body, true).is_none());
    }

    #[test]
    fn gemini_4_omits_temperature_and_top_p_while_gemini_25_keeps_them()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut req = ChatRequest::new(vec![ChatMessage::user("hello")]);
        req.max_tokens = Some(1024);
        req.temperature = Some(0.4);
        req.top_p = Some(0.9);

        let g4 = request(
            &req,
            "gemini-4-hydrogen",
            Some(ReasoningEffort::Medium),
            &[],
        )?;
        assert!(g4["generationConfig"].get("temperature").is_none());
        assert!(g4["generationConfig"].get("topP").is_none());
        assert_eq!(g4["generationConfig"]["maxOutputTokens"], 1024);

        let g4_prefixed = request(
            &req,
            "models/gemini-4-neon",
            Some(ReasoningEffort::High),
            &[],
        )?;
        assert!(g4_prefixed["generationConfig"].get("temperature").is_none());
        assert!(g4_prefixed["generationConfig"].get("topP").is_none());

        let g25 = request(&req, "gemini-2.5-pro", Some(ReasoningEffort::Low), &[])?;
        assert!(g25["generationConfig"].get("temperature").is_some());
        assert!(g25["generationConfig"].get("topP").is_some());
        Ok(())
    }

    #[test]
    fn gemini_4_hydrogen_and_neon_unlock_xhigh_while_carbon_and_25_reject_it()
    -> Result<(), Box<dyn std::error::Error>> {
        let req = ChatRequest::new(vec![ChatMessage::user("analyze")]);
        for model in [
            "gemini-4-hydrogen",
            "models/gemini-4-hydrogen",
            "gemini-4-neon",
            "models/gemini-4-neon",
        ] {
            let body = request(&req, model, Some(ReasoningEffort::XHigh), &[])?;
            assert_eq!(
                body["generationConfig"]["thinkingConfig"],
                json!({"thinkingLevel": "XHIGH"}),
                "expected XHIGH for {model}"
            );
        }
        for model in ["gemini-4-carbon", "gemini-2.5-pro"] {
            assert!(
                request(&req, model, Some(ReasoningEffort::XHigh), &[]).is_err(),
                "expected {model} to reject XHigh"
            );
        }
        Ok(())
    }
}
