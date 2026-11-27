use jsonschema::Draft;
use serde_json::Value;

use crate::errors::DomainError;
pub use crate::errors::ValidationDiagnostic;

pub trait ResponseValidator: Send + Sync {
    fn validate(&self, raw_json: &str) -> Result<(), Vec<ValidationDiagnostic>>;
}

pub(crate) fn validate_json_schema(schema: &Value) -> Result<(), DomainError> {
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
