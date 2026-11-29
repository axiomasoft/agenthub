use agenthub_core::errors::DomainError;
use agenthub_db::DbError;
use axum::{
    Json,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use serde_json::json;
use uuid::Uuid;

pub type Result<T> = std::result::Result<T, ApiError>;

#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: String,
    pub param: Option<String>,
    pub retry: Option<u64>,
}

impl ApiError {
    pub fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
            param: None,
            retry: None,
        }
    }
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_request", message)
    }
    pub fn denied(message: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, "policy_denied", message)
    }
    pub fn missing() -> Self {
        Self::new(StatusCode::NOT_FOUND, "not_found", "Resource not found")
    }
    pub fn gone() -> Self {
        Self::new(StatusCode::GONE, "artifact_gone", "Artifact has expired")
    }
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, "conflict", message)
    }
    pub fn internal() -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
            "Internal server error",
        )
    }
    pub fn unsupported(param: &str) -> Self {
        let mut error = Self::new(
            StatusCode::BAD_REQUEST,
            "unsupported_parameter",
            format!("Parameter '{param}' is not supported in agenthub v1"),
        );
        error.param = Some(param.into());
        error
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let request_id = format!("req_{}", Uuid::new_v4().simple());
        let mut response = (self.status, Json(json!({"error": {
            "code": self.code, "message": self.message, "param": self.param, "request_id": request_id
        }}))).into_response();
        if let Some(seconds) = self.retry
            && let Ok(value) = seconds.to_string().parse()
        {
            response.headers_mut().insert(header::RETRY_AFTER, value);
        }
        response
    }
}

impl From<DomainError> for ApiError {
    fn from(e: DomainError) -> Self {
        let (status, message, retry) = match &e {
            DomainError::InvalidRequest(_) | DomainError::UnsupportedParameter(_) => {
                (StatusCode::BAD_REQUEST, "Invalid request", None)
            }
            DomainError::UnimplementedParameter(_) => {
                (StatusCode::NOT_IMPLEMENTED, "Unsupported parameter", None)
            }
            DomainError::PolicyDenied(_) | DomainError::QuotaBudgetExceeded(_) => {
                (StatusCode::FORBIDDEN, "Request denied by policy", None)
            }
            DomainError::NotFound(_) => return Self::missing(),
            DomainError::Conflict(_)
            | DomainError::IdempotencyConflict(_)
            | DomainError::Cancelled
            | DomainError::LeaseLost => (StatusCode::CONFLICT, "Job state conflict", None),
            DomainError::PoolBusy { retry_after_secs } => (
                StatusCode::SERVICE_UNAVAILABLE,
                "Pool busy",
                Some(*retry_after_secs),
            ),
            DomainError::QuotaExhausted {
                retry_after_secs, ..
            } => (
                StatusCode::TOO_MANY_REQUESTS,
                "Quota exhausted",
                Some(retry_after_secs.unwrap_or(1)),
            ),
            DomainError::AuthRequired
            | DomainError::NoEligibleRoute(_)
            | DomainError::NodeUnavailable(_) => {
                (StatusCode::SERVICE_UNAVAILABLE, "Route unavailable", None)
            }
            DomainError::Timeout { .. } => (StatusCode::GATEWAY_TIMEOUT, "Job timed out", None),
            DomainError::ValidationFailed { .. } => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "Output validation failed",
                None,
            ),
            _ => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Job execution failed",
                None,
            ),
        };
        Self {
            retry,
            ..Self::new(status, e.error_code(), message)
        }
    }
}

impl From<DbError> for ApiError {
    fn from(e: DbError) -> Self {
        match e {
            DbError::NotFound => Self::missing(),
            DbError::Cancelled => DomainError::Cancelled.into(),
            DbError::DeadlineExceeded => DomainError::Timeout {
                stage: agenthub_core::errors::TimeoutStage::JobDeadline,
            }
            .into(),
            DbError::ConcurrentJobLimit | DbError::LeaseConflict => DomainError::PoolBusy {
                retry_after_secs: 1,
            }
            .into(),
            DbError::IdempotencyConflict => Self::new(
                StatusCode::CONFLICT,
                "idempotency_conflict",
                "Idempotency key belongs to another request",
            ),
            DbError::Ineligible(_) => Self::denied("Account model policy changed"),
            DbError::ApiAccountLabelConflict => Self::conflict(e.to_string()),
            DbError::Invalid(message) => Self::invalid(message),
            _ => Self::internal(),
        }
    }
}
impl From<sqlx::Error> for ApiError {
    fn from(_: sqlx::Error) -> Self {
        Self::internal()
    }
}
impl From<std::io::Error> for ApiError {
    fn from(_: std::io::Error) -> Self {
        Self::internal()
    }
}
impl From<axum::extract::rejection::JsonRejection> for ApiError {
    fn from(error: axum::extract::rejection::JsonRejection) -> Self {
        Self::new(error.status(), "invalid_request", "Invalid JSON request")
    }
}
impl From<axum::extract::multipart::MultipartError> for ApiError {
    fn from(error: axum::extract::multipart::MultipartError) -> Self {
        Self::new(
            error.status(),
            "invalid_multipart",
            "Invalid multipart request",
        )
    }
}
