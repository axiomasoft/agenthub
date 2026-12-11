use std::sync::Arc;

use jsonschema::Draft;
use serde_json::Value;

use crate::errors::DomainError;
pub use crate::errors::ValidationDiagnostic;

pub const MAX_DIAGNOSTICS: usize = 200;

pub trait ResponseValidator: Send + Sync {
    fn validate(&self, raw_json: &str) -> Result<(), Vec<ValidationDiagnostic>>;

    fn try_validate(&self, raw_json: &str) -> Result<(), DomainError> {
        self.validate(raw_json)
            .map_err(|diagnostics| DomainError::ValidationFailed { diagnostics })
    }

    fn is_schema_validator(&self) -> bool {
        false
    }
}

#[derive(Default, Clone)]
pub struct CompositeValidator(pub Vec<Arc<dyn ResponseValidator>>);

impl ResponseValidator for CompositeValidator {
    fn validate(&self, raw_json: &str) -> Result<(), Vec<ValidationDiagnostic>> {
        let mut combined = Vec::new();
        for validator in &self.0 {
            if let Err(diags) = validator.validate(raw_json) {
                combined.extend(diags);
                if validator.is_schema_validator() && !combined.is_empty() {
                    return Err(truncate_diagnostics(combined));
                }
            }
        }
        if combined.is_empty() {
            Ok(())
        } else {
            Err(truncate_diagnostics(combined))
        }
    }

    fn try_validate(&self, raw_json: &str) -> Result<(), DomainError> {
        let mut combined = Vec::new();
        for validator in &self.0 {
            match validator.try_validate(raw_json) {
                Ok(()) => {}
                Err(DomainError::ValidationFailed { diagnostics }) => {
                    combined.extend(diagnostics);
                    if validator.is_schema_validator() && !combined.is_empty() {
                        return Err(DomainError::ValidationFailed {
                            diagnostics: truncate_diagnostics(combined),
                        });
                    }
                }
                Err(other) => return Err(other),
            }
        }
        if combined.is_empty() {
            Ok(())
        } else {
            Err(DomainError::ValidationFailed {
                diagnostics: truncate_diagnostics(combined),
            })
        }
    }
}

pub fn truncate_diagnostics(
    mut diagnostics: Vec<ValidationDiagnostic>,
) -> Vec<ValidationDiagnostic> {
    let total = diagnostics.len();
    if total > MAX_DIAGNOSTICS {
        diagnostics.truncate(MAX_DIAGNOSTICS.saturating_sub(1));
        diagnostics.push(ValidationDiagnostic {
            rule: "truncated".into(),
            json_pointer: String::new(),
            source_ref: None,
            expected: None,
            actual: None,
            message: format!("diagnostics truncated to {MAX_DIAGNOSTICS} entries (total {total})"),
        });
    }
    diagnostics
}

/// Generic composable validation seam wrapping JSON Schema and optional domain checks.
pub trait SchemaValidationSeam: Send + Sync {
    fn validate_value(&self, value: &Value) -> Result<(), Vec<ValidationDiagnostic>>;
}

pub struct CompiledJsonSchemaValidator {
    validator: jsonschema::Validator,
}

impl CompiledJsonSchemaValidator {
    pub fn compile(schema: &Value) -> Result<Self, DomainError> {
        validate_json_schema(schema)?;
        let draft = Draft::default().detect(schema).map_err(|error| {
            DomainError::InvalidRequest(format!("invalid JSON Schema: {error}"))
        })?;
        let validator = jsonschema::options()
            .with_draft(draft)
            .with_retriever(OfflineSchemaRetriever)
            .build(schema)
            .map_err(|error| {
                DomainError::InvalidRequest(format!("invalid JSON Schema: {error}"))
            })?;
        Ok(Self { validator })
    }
}

impl SchemaValidationSeam for CompiledJsonSchemaValidator {
    fn validate_value(&self, value: &Value) -> Result<(), Vec<ValidationDiagnostic>> {
        let diagnostics: Vec<_> = self
            .validator
            .iter_errors(value)
            .map(|error| ValidationDiagnostic {
                rule: "schema_validation_failed".into(),
                message: error.to_string(),
                json_pointer: error.instance_path.to_string(),
                source_ref: None,
                expected: Some("schema-compliant JSON".into()),
                actual: Some(error.to_string()),
            })
            .collect();
        if diagnostics.is_empty() {
            Ok(())
        } else {
            Err(diagnostics)
        }
    }
}

impl ResponseValidator for CompiledJsonSchemaValidator {
    fn validate(&self, raw_json: &str) -> Result<(), Vec<ValidationDiagnostic>> {
        let value: Value = serde_json::from_str(raw_json).map_err(|error| {
            vec![ValidationDiagnostic {
                rule: "invalid_json".into(),
                message: error.to_string(),
                json_pointer: String::new(),
                source_ref: None,
                expected: Some("valid JSON".into()),
                actual: Some(error.to_string()),
            }]
        })?;
        self.validate_value(&value)
    }

    fn is_schema_validator(&self) -> bool {
        true
    }
}

pub fn validate_json_schema(schema: &Value) -> Result<(), DomainError> {
    if schema.get("type").and_then(Value::as_str) != Some("object") {
        return Err(DomainError::InvalidRequest(
            "JSON Schema root must have type 'object'".into(),
        ));
    }

    let draft = Draft::default()
        .detect(schema)
        .map_err(|error| DomainError::InvalidRequest(format!("invalid JSON Schema: {error}")))?;
    if matches!(draft, Draft::Draft4 | Draft::Draft6 | Draft::Draft7)
        && schema.get("$ref").is_some()
    {
        return Err(DomainError::InvalidRequest(
            "a root '$ref' overrides 'type' in JSON Schema drafts 4, 6 and 7".into(),
        ));
    }

    let mut pending = vec![schema];
    while let Some(value) = pending.pop() {
        match value {
            Value::Object(fields) => {
                for (key, value) in fields {
                    if matches!(key.as_str(), "$ref" | "$dynamicRef" | "$recursiveRef")
                        && value.as_str().is_some_and(|reference| {
                            !reference.is_empty() && !reference.starts_with('#')
                        })
                    {
                        return Err(DomainError::InvalidRequest(format!(
                            "external JSON Schema reference in {key}"
                        )));
                    }
                    pending.push(value);
                }
            }
            Value::Array(items) => pending.extend(items),
            _ => {}
        }
    }

    jsonschema::options()
        .with_draft(draft)
        .with_retriever(OfflineSchemaRetriever)
        .build(schema)
        .map_err(|error| DomainError::InvalidRequest(format!("invalid JSON Schema: {error}")))?;
    Ok(())
}

struct OfflineSchemaRetriever;

impl jsonschema::Retrieve for OfflineSchemaRetriever {
    fn retrieve(
        &self,
        uri: &jsonschema::Uri<String>,
    ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        Err(format!("external JSON Schema resource: {uri}").into())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn compiled_schema_validator_validates_payloads_and_reports_paths() -> Result<(), DomainError> {
        let schema = json!({
            "type": "object",
            "required": ["amount"],
            "additionalProperties": false,
            "properties": {
                "amount": {"type": "string", "pattern": "^-?[0-9]{1,15}(\\.[0-9]{1,7})?$"}
            }
        });
        let validator = CompiledJsonSchemaValidator::compile(&schema)?;
        assert!(validator.validate(r#"{"amount":"12.1234567"}"#).is_ok());
        assert!(validator.validate(r#"{"amount":"12.12345678"}"#).is_err());
        Ok(())
    }

    struct StubValidator {
        count: usize,
        called: std::sync::atomic::AtomicBool,
    }

    impl ResponseValidator for StubValidator {
        fn validate(&self, _raw_json: &str) -> Result<(), Vec<ValidationDiagnostic>> {
            self.called.store(true, std::sync::atomic::Ordering::SeqCst);
            if self.count == 0 {
                return Ok(());
            }
            Err((0..self.count)
                .map(|i| ValidationDiagnostic {
                    rule: format!("stub_{i}"),
                    json_pointer: format!("/items/{i}"),
                    source_ref: None,
                    expected: None,
                    actual: None,
                    message: "err".into(),
                })
                .collect())
        }
    }

    #[test]
    fn composite_validator_short_circuits_on_schema_and_truncates_diagnostics()
    -> Result<(), DomainError> {
        let schema = json!({"type": "object", "required": ["x"]});
        let compiled = Arc::new(CompiledJsonSchemaValidator::compile(&schema)?);
        let ext = Arc::new(StubValidator {
            count: 1,
            called: std::sync::atomic::AtomicBool::new(false),
        });
        let comp = CompositeValidator(vec![compiled, ext.clone()]);
        assert!(comp.validate(r#"{"y":1}"#).is_err());
        assert!(!ext.called.load(std::sync::atomic::Ordering::SeqCst));

        assert!(comp.validate(r#"{"x":1}"#).is_err());
        assert!(ext.called.load(std::sync::atomic::Ordering::SeqCst));

        let big = Arc::new(StubValidator {
            count: MAX_DIAGNOSTICS + 1,
            called: std::sync::atomic::AtomicBool::new(false),
        });
        let comp_big = CompositeValidator(vec![big]);
        let Err(diags) = comp_big.validate(r#"{}"#) else {
            return Err(DomainError::Internal("expected truncation".into()));
        };
        assert_eq!(diags.len(), MAX_DIAGNOSTICS);
        assert_eq!(diags.last().map(|d| d.rule.as_str()), Some("truncated"));
        Ok(())
    }
}
