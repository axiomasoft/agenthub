use std::{sync::Arc, time::Duration};

use agenthub_core::{
    errors::{DomainError, TimeoutStage},
    models::{AccountPolicy, JobContext},
    preset_compiler::CompiledPreset,
};
use agenthub_db::lease::AcquiredLease;
use embacle::types::{ChatResponse, TokenUsage};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct CliInvokeRequest {
    pub account: AccountPolicy,
    pub lease: AcquiredLease,
    pub job_ctx: Arc<JobContext>,
    pub compiled_preset: CompiledPreset,
    pub prompt_turn_text: String,
    pub remaining_deadline: Duration,
    pub cancel_token: CancellationToken,
    /// Effective quota window scope from the scheduler for this account and model group.
    pub quota_scope_id: String,
}

#[derive(Clone, Debug)]
pub struct CliInvokeOutput {
    pub tool_calls_count: Option<i64>,
    pub read_attachment_ids: Option<Vec<uuid::Uuid>>,
    pub content: String,
    pub requested_model: String,
    pub reported_model: Option<String>,
    pub usage: TokenUsage,
    pub finish_reason: String,
    pub duration_ms: u64,
}

impl From<CliInvokeOutput> for ChatResponse {
    fn from(value: CliInvokeOutput) -> Self {
        ChatResponse {
            content: value.content,
            model: value.reported_model.unwrap_or(value.requested_model),
            usage: Some(value.usage),
            finish_reason: Some(value.finish_reason),
            warnings: None,
            tool_calls: None,
            replay_blocks: None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CliInvokeError {
    #[error("quota refused on scope {quota_scope_id}: {message}")]
    QuotaRefusal {
        model_group: Option<String>,
        quota_scope_id: String,
        retry_after_secs: Option<u64>,
        message: String,
    },
    #[error("authentication expired: {0}")]
    AuthExpired(String),
    #[error("timeout ({stage:?})")]
    Timeout { stage: TimeoutStage },
    #[error("cancelled")]
    Cancelled,
    #[error("permission denied: {0}")]
    PermissionDenied(String),
    #[error("unknown outcome after dispatch: {0}")]
    UnknownOutcome(String),
    #[error("lease lost")]
    LeaseLost,
    #[error("storage fault: {0}")]
    StorageFault(String),
    #[error("process cleanup unconfirmed: {0}")]
    CleanupPending(String),
    #[error("CLI fault: {0}")]
    ProcessFault(String),
}

impl From<CliInvokeError> for DomainError {
    fn from(e: CliInvokeError) -> Self {
        match e {
            CliInvokeError::QuotaRefusal {
                quota_scope_id,
                retry_after_secs,
                ..
            } => Self::QuotaExhausted {
                scope_id: quota_scope_id,
                retry_after_secs,
            },
            CliInvokeError::AuthExpired(_) => Self::AuthRequired,
            CliInvokeError::Timeout { stage } => Self::Timeout { stage },
            CliInvokeError::Cancelled => Self::Cancelled,
            CliInvokeError::PermissionDenied(s) => Self::PolicyDenied(s),
            CliInvokeError::UnknownOutcome(s) => Self::UnknownOutcome(s),
            CliInvokeError::LeaseLost => Self::LeaseLost,
            CliInvokeError::StorageFault(s) => Self::StorageFault(s),
            CliInvokeError::CleanupPending(s) => {
                Self::UnknownOutcome(format!("unconfirmed cleanup: {s}"))
            }
            CliInvokeError::ProcessFault(s) => Self::SandboxFault(s),
        }
    }
}
pub(crate) type WireResult<T> = Result<T, CliInvokeError>;
pub(crate) fn fault(e: impl ToString) -> CliInvokeError {
    CliInvokeError::ProcessFault(e.to_string())
}
pub(crate) fn unknown(e: impl ToString) -> CliInvokeError {
    CliInvokeError::UnknownOutcome(e.to_string())
}
pub(crate) fn json(bytes: &[u8]) -> WireResult<Value> {
    serde_json::from_slice(bytes).map_err(unknown)
}

pub(crate) fn wire_error(req: &CliInvokeRequest, code: &str, detail: &Value) -> CliInvokeError {
    let lower = code.to_ascii_lowercase();
    if ["rate_limit", "usage_limit", "resource_exhausted", "429"]
        .iter()
        .any(|v| lower.contains(v))
    {
        CliInvokeError::QuotaRefusal {
            model_group: detail["model_group"].as_str().map(str::to_owned),
            quota_scope_id: req.quota_scope_id.clone(),
            retry_after_secs: detail["retry_after_seconds"].as_u64(),
            message: code.into(),
        }
    } else if lower.starts_with("auth")
        || [
            "unauth",
            "auth_expired",
            "authentication",
            "auth_error",
            "invalid_grant",
            "401",
            "auth_required",
        ]
        .iter()
        .any(|v| lower.contains(v))
    {
        CliInvokeError::AuthExpired(code.into())
    } else {
        fault(code)
    }
}

pub(crate) fn parse_agy_error_detail(msg: &str) -> Option<Value> {
    msg.lines().find_map(|line| {
        line.strip_prefix("AGY_ERROR:")
            .and_then(|s| serde_json::from_str(s).ok())
    })
}

pub(crate) fn classify_agy_stderr(
    req: &CliInvokeRequest,
    msg: &str,
    process_failed: bool,
) -> Option<CliInvokeError> {
    if req.account.provider == agenthub_core::models::ProviderKind::Agy {
        let detail: Value = parse_agy_error_detail(msg).unwrap_or_default();
        if detail["canonical_status"] == "RESOURCE_EXHAUSTED" || detail["error_code"] == 429 {
            return Some(wire_error(req, "RESOURCE_EXHAUSTED", &detail));
        }
        if let Some(status) = detail["canonical_status"].as_str() {
            return Some(wire_error(req, status, &detail));
        }
        if let Some(line) = msg.lines().find(|s| s.starts_with("AGY_ERROR:")) {
            return Some(wire_error(req, line, &detail));
        }
    }
    if !msg.is_empty() && process_failed {
        let e = wire_error(req, msg, &Value::Null);
        if !matches!(e, CliInvokeError::ProcessFault(_)) {
            return Some(e);
        }
    }
    None
}
pub(crate) fn usage(
    v: &Value,
    input: &str,
    output: &str,
    cache: &str,
    reasoning: &str,
) -> WireResult<TokenUsage> {
    let number = |key: &str| {
        v.get(key)
            .filter(|val| !val.is_null())
            .map(|n| {
                n.as_u64()
                    .and_then(|n| u32::try_from(n).ok())
                    .ok_or_else(|| fault(format!("invalid {key}")))
            })
            .transpose()
    };
    let i = number(input)?.ok_or_else(|| fault(format!("missing {input}")))?;
    let o = number(output)?.ok_or_else(|| fault(format!("missing {output}")))?;
    let r = number(reasoning)?;
    Ok(
        TokenUsage::new(i, o, i.saturating_add(o).saturating_add(r.unwrap_or(0)))
            .with_cache(number(cache)?, None)
            .with_reasoning(r),
    )
}
pub(crate) fn result(
    req: &CliInvokeRequest,
    content: String,
    model: Option<&str>,
    usage: TokenUsage,
) -> CliInvokeOutput {
    CliInvokeOutput {
        tool_calls_count: None,
        read_attachment_ids: None,
        content,
        requested_model: req.compiled_preset.model.clone(),
        reported_model: model.map(str::to_owned),
        usage,
        finish_reason: "stop".into(),
        duration_ms: 0,
    }
}

pub(crate) fn storage(e: agenthub_db::DbError) -> CliInvokeError {
    match e {
        agenthub_db::DbError::LeaseLost => CliInvokeError::LeaseLost,
        other => CliInvokeError::StorageFault(other.to_string()),
    }
}

/// Read only provider metadata, never a model-generated answer.
pub(crate) fn reported_tool_calls(usage: &Value) -> Option<i64> {
    usage.get("tool_calls_count")?.as_i64().filter(|n| *n >= 0)
}

#[test]
fn unavailable_or_invalid_usage_is_not_a_zero_tool_count() -> WireResult<()> {
    use serde_json::json;
    assert_eq!(reported_tool_calls(&json!({})), None);
    assert_eq!(reported_tool_calls(&json!({"tool_calls_count": -1})), None);
    assert_eq!(reported_tool_calls(&json!({"tool_calls_count": "1"})), None);
    assert_eq!(
        reported_tool_calls(&json!({"tool_calls_count": 0})),
        Some(0)
    );
    assert_eq!(
        reported_tool_calls(&json!({"tool_calls_count": 2})),
        Some(2)
    );
    let optional_null = usage(
        &json!({
            "input_tokens": 12,
            "output_tokens": 4,
            "cache_read_tokens": null,
            "reasoning_tokens": null
        }),
        "input_tokens",
        "output_tokens",
        "cache_read_tokens",
        "reasoning_tokens",
    )?;
    assert_eq!(optional_null.prompt_tokens, 12);
    assert_eq!(optional_null.completion_tokens, 4);
    assert_eq!(optional_null.cached_read_tokens, None);
    assert_eq!(optional_null.reasoning_tokens, None);
    Ok(())
}
