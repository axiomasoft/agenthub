use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeoutStage {
    QueueWait,
    Spawn,
    Handshake,
    IdleNoProgress,
    JobDeadline,
    Ingest,
    Probe,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidationDiagnostic {
    pub rule: String,
    pub json_pointer: String,
    #[serde(default)]
    pub source_ref: Option<String>,
    #[serde(default)]
    pub expected: Option<String>,
    #[serde(default)]
    pub actual: Option<String>,
    pub message: String,
}

#[derive(Clone, Debug, Error)]
pub enum DomainError {
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("unsupported parameter: {0}")]
    UnsupportedParameter(String),
    /// A recognized API parameter whose functionality is unavailable in this implementation.
    #[error("unimplemented parameter: {0}")]
    UnimplementedParameter(String),
    #[error("policy denied: {0}")]
    PolicyDenied(String),
    #[error("budget exceeded: {0}")]
    QuotaBudgetExceeded(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("idempotency conflict for key {0}")]
    IdempotencyConflict(String),
    #[error("not found: {0}")]
    NotFound(String),

    #[error("no eligible route: {0}")]
    NoEligibleRoute(String),
    #[error("pool busy, retry after {retry_after_secs}s")]
    PoolBusy { retry_after_secs: u64 },
    #[error("quota exhausted on {scope_id}")]
    QuotaExhausted {
        scope_id: String,
        retry_after_secs: Option<u64>,
    },
    #[error("account authentication expired")]
    AuthRequired,
    #[error("node unavailable: {0}")]
    NodeUnavailable(String),

    #[error("execution timed out ({stage:?})")]
    Timeout { stage: TimeoutStage },
    #[error("job cancelled")]
    Cancelled,
    #[error("account lease lost")]
    LeaseLost,
    #[error("unknown outcome after request dispatch: {0}")]
    UnknownOutcome(String),
    #[error("pinned repair route failed: {0}")]
    RepairRouteFault(String),
    #[error("sandbox fault: {0}")]
    SandboxFault(String),
    #[error("validation failed ({} diagnostics)", .diagnostics.len())]
    ValidationFailed {
        diagnostics: Vec<ValidationDiagnostic>,
    },
    #[error("validator unavailable: {0}")]
    ValidatorUnavailable(String),
    #[error("validator execution failed: {0}")]
    ValidatorExecutionFailed(String),

    #[error("storage fault: {0}")]
    StorageFault(String),
    #[error("internal fault: {0}")]
    Internal(String),
}

impl DomainError {
    pub fn http_status_code(&self) -> u16 {
        match self {
            Self::InvalidRequest(_) | Self::UnsupportedParameter(_) => 400,
            Self::QuotaBudgetExceeded(_) => 402,
            Self::PolicyDenied(_) => 403,
            Self::NotFound(_) => 404,
            Self::Conflict(_) | Self::IdempotencyConflict(_) => 409,
            Self::ValidationFailed { .. } | Self::ValidatorUnavailable(_) => 422,
            Self::QuotaExhausted { .. } => 429,
            Self::Cancelled => 499,
            Self::Internal(_) => 500,
            Self::UnimplementedParameter(_) => 501,
            Self::UnknownOutcome(_)
            | Self::SandboxFault(_)
            | Self::RepairRouteFault(_)
            | Self::ValidatorExecutionFailed(_) => 502,
            Self::NoEligibleRoute(_)
            | Self::PoolBusy { .. }
            | Self::AuthRequired
            | Self::NodeUnavailable(_)
            | Self::LeaseLost
            | Self::StorageFault(_) => 503,
            Self::Timeout { .. } => 504,
        }
    }

    pub fn error_code(&self) -> &'static str {
        match self {
            Self::InvalidRequest(_) => "invalid_request",
            Self::UnsupportedParameter(_) | Self::UnimplementedParameter(_) => {
                "unsupported_parameter"
            }
            Self::PolicyDenied(_) => "policy_denied",
            Self::QuotaBudgetExceeded(_) => "quota_budget_exceeded",
            Self::Conflict(_) => "conflict",
            Self::IdempotencyConflict(_) => "idempotency_conflict",
            Self::NotFound(_) => "not_found",
            Self::NoEligibleRoute(_) => "no_eligible_route",
            Self::PoolBusy { .. } => "pool_busy",
            Self::QuotaExhausted { .. } => "quota_exhausted",
            Self::AuthRequired => "auth_required",
            Self::NodeUnavailable(_) => "node_unavailable",
            Self::Timeout { .. } => "timeout",
            Self::Cancelled => "cancelled",
            Self::LeaseLost => "lease_lost",
            Self::UnknownOutcome(_) => "unknown_outcome",
            Self::SandboxFault(_) => "sandbox_fault",
            Self::RepairRouteFault(_) => "repair_route_fault",
            Self::ValidationFailed { .. } => "validation_failed",
            Self::ValidatorUnavailable(_) => "validator_unavailable",
            Self::ValidatorExecutionFailed(_) => "validator_execution_failed",
            Self::StorageFault(_) => "storage_fault",
            Self::Internal(_) => "internal",
        }
    }

    pub fn is_client_error(&self) -> bool {
        matches!(
            self,
            Self::InvalidRequest(_)
                | Self::UnsupportedParameter(_)
                | Self::UnimplementedParameter(_)
                | Self::PolicyDenied(_)
                | Self::QuotaBudgetExceeded(_)
                | Self::Conflict(_)
                | Self::IdempotencyConflict(_)
                | Self::NotFound(_)
        )
    }

    /// Consult after exhausting the eligible CLI pool and checking the job's routing policy.
    pub fn may_fallthrough_to_http_fallback(&self) -> bool {
        matches!(
            self,
            Self::QuotaExhausted { .. } | Self::AuthRequired | Self::NoEligibleRoute(_)
        )
    }

    pub fn may_fallback_to_next_tier(&self) -> bool {
        self.may_fallthrough_to_http_fallback()
    }

    /// The next account still has to pass eligibility, including the independent quota scope check.
    pub fn may_failover_within_cli_pool(&self) -> bool {
        matches!(self, Self::QuotaExhausted { .. } | Self::AuthRequired)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsupported_parameters_distinguish_invalid_input_from_unimplemented_features() {
        let error = DomainError::UnsupportedParameter("tools".into());
        assert_eq!(error.http_status_code(), 400);
        assert_eq!(error.error_code(), "unsupported_parameter");
        let error = DomainError::UnimplementedParameter("background".into());
        assert_eq!(error.http_status_code(), 501);
        assert_eq!(error.error_code(), "unsupported_parameter");
    }

    #[test]
    fn route_classifiers_allow_only_explicitly_safe_errors() {
        let message = String::new;
        let cases = [
            (
                DomainError::InvalidRequest(message()),
                "invalid_request",
                true,
                false,
                false,
            ),
            (
                DomainError::UnsupportedParameter(message()),
                "unsupported_parameter",
                true,
                false,
                false,
            ),
            (
                DomainError::UnimplementedParameter(message()),
                "unsupported_parameter",
                true,
                false,
                false,
            ),
            (
                DomainError::PolicyDenied(message()),
                "policy_denied",
                true,
                false,
                false,
            ),
            (
                DomainError::QuotaBudgetExceeded(message()),
                "quota_budget_exceeded",
                true,
                false,
                false,
            ),
            (
                DomainError::IdempotencyConflict(message()),
                "idempotency_conflict",
                true,
                false,
                false,
            ),
            (
                DomainError::NotFound(message()),
                "not_found",
                true,
                false,
                false,
            ),
            (
                DomainError::NoEligibleRoute(message()),
                "no_eligible_route",
                false,
                false,
                true,
            ),
            (
                DomainError::PoolBusy {
                    retry_after_secs: 1,
                },
                "pool_busy",
                false,
                false,
                false,
            ),
            (
                DomainError::QuotaExhausted {
                    scope_id: message(),
                    retry_after_secs: Some(10),
                },
                "quota_exhausted",
                false,
                true,
                true,
            ),
            (
                DomainError::AuthRequired,
                "auth_required",
                false,
                true,
                true,
            ),
            (
                DomainError::NodeUnavailable(message()),
                "node_unavailable",
                false,
                false,
                false,
            ),
            (
                DomainError::Timeout {
                    stage: TimeoutStage::JobDeadline,
                },
                "timeout",
                false,
                false,
                false,
            ),
            (DomainError::Cancelled, "cancelled", false, false, false),
            (DomainError::LeaseLost, "lease_lost", false, false, false),
            (
                DomainError::UnknownOutcome(message()),
                "unknown_outcome",
                false,
                false,
                false,
            ),
            (
                DomainError::SandboxFault(message()),
                "sandbox_fault",
                false,
                false,
                false,
            ),
            (
                DomainError::ValidationFailed {
                    diagnostics: vec![],
                },
                "validation_failed",
                false,
                false,
                false,
            ),
            (
                DomainError::StorageFault(message()),
                "storage_fault",
                false,
                false,
                false,
            ),
            (
                DomainError::Internal(message()),
                "internal",
                false,
                false,
                false,
            ),
        ];

        for (error, code, client, cli, next_tier) in cases {
            assert_eq!(error.error_code(), code);
            assert_eq!(error.is_client_error(), client, "{error}");
            assert_eq!(error.may_failover_within_cli_pool(), cli, "{error}");
            assert_eq!(error.may_fallback_to_next_tier(), next_tier, "{error}");
            assert_eq!(
                error.may_fallthrough_to_http_fallback(),
                next_tier,
                "{error}"
            );
        }
    }
}
