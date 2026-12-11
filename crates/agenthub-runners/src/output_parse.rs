//! Output parsing helpers for CLI runners.

/// Extract the last valid JSON object (`{ ... }`) from a string that may contain
/// multiple concatenated JSON objects, leading prose, or trailing garbage.
pub fn extract_last_json_object(s: &str) -> Option<&str> {
    let bytes = s.as_bytes();
    let mut last_valid: Option<&str> = None;
    let mut i = 0;

    while i < bytes.len() {
        if bytes[i] != b'{' {
            i += 1;
            continue;
        }
        let mut depth = 0usize;
        let mut in_string = false;
        let mut escaped = false;
        let mut j = i;
        let mut matched_end: Option<usize> = None;

        while j < bytes.len() {
            let b = bytes[j];
            if in_string {
                if escaped {
                    escaped = false;
                } else if b == b'\\' {
                    escaped = true;
                } else if b == b'"' {
                    in_string = false;
                }
            } else {
                match b {
                    b'"' => in_string = true,
                    b'{' => depth += 1,
                    b'}' => {
                        depth -= 1;
                        if depth == 0 {
                            matched_end = Some(j);
                            break;
                        }
                    }
                    _ => {}
                }
            }
            j += 1;
        }

        if let Some(end) = matched_end {
            let candidate = &s[i..=end];
            if serde_json::from_str::<serde::de::IgnoredAny>(candidate).is_ok() {
                last_valid = Some(candidate);
                i = end + 1;
                continue;
            }
        }
        i += 1;
    }

    last_valid
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[test]
    fn recovers_last_json_object_from_concatenated_multi_turn_output()
    -> Result<(), Box<dyn std::error::Error>> {
        let raw = "{\"items\":[]}\n\n{\"items\":[{\"ordinal\":1,\"rows\":[{\"name\":\"A\"}]}]}";
        let extracted = extract_last_json_object(raw).ok_or("should extract last object")?;
        let parsed: Value = serde_json::from_str(extracted)?;
        assert_eq!(parsed["items"][0]["ordinal"], 1);
        Ok(())
    }

    #[test]
    fn handles_nested_objects_and_braces_in_strings() -> Result<(), Box<dyn std::error::Error>> {
        let raw = r#"{"outer":{"inner":"value } with { braces and \"escaped\" }"}}"#;
        let extracted = extract_last_json_object(raw).ok_or("should extract nested object")?;
        assert_eq!(extracted, raw);
        let parsed: Value = serde_json::from_str(extracted)?;
        assert_eq!(
            parsed["outer"]["inner"],
            "value } with { braces and \"escaped\" }"
        );
        Ok(())
    }

    #[test]
    fn ignores_leading_and_trailing_garbage() -> Result<(), Box<dyn std::error::Error>> {
        let raw =
            "Thinking { not json\n{\"first\":1}\nintermediate\n{\"second\":{\"ok\":true}}\ndone!";
        let extracted = extract_last_json_object(raw).ok_or("should extract second object")?;
        let parsed: Value = serde_json::from_str(extracted)?;
        assert_eq!(parsed["second"]["ok"], true);
        Ok(())
    }

    #[test]
    fn returns_none_for_plain_error_text() {
        assert!(extract_last_json_object("rate limit exceeded").is_none());
        assert!(extract_last_json_object("   ").is_none());
        assert!(extract_last_json_object("{not: valid json}").is_none());
    }
}
