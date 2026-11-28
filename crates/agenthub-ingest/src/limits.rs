//! Shared server and worker resource limits.

pub use agenthub_core::config::IngestLimits;
use serde_json::Value;

use crate::{IngestError, Result};

pub const DEFAULT_UPLOAD_TIMEOUT_SECS: u64 = 120;
pub const DEFAULT_OCR_TIMEOUT_SECS: u64 = 120;

pub(crate) fn bound(value: u64, limit: u64, name: &'static str) -> Result<()> {
    if value > limit {
        return Err(IngestError::Limit(name));
    }
    Ok(())
}

pub fn parse_json_schema(bytes: &[u8], limits: &IngestLimits) -> Result<Value> {
    bound(
        bytes.len() as u64,
        limits.max_schema_bytes,
        "max_schema_bytes",
    )?;
    let schema = serde_json::from_slice(bytes)?;
    agenthub_core::validation::validate_json_schema(&schema)
        .map_err(|error| IngestError::invalid(error.to_string()))?;
    Ok(schema)
}
