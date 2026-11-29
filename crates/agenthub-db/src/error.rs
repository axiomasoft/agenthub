use agenthub_core::eligibility::PolicyDenyReason;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum DbError {
    #[error("database error: {0}")]
    Sql(#[from] sqlx::Error),
    #[error("record not found")]
    NotFound,
    #[error("job or account already claimed")]
    LeaseConflict,
    #[error("ownership lost or job unavailable")]
    LeaseLost,
    #[error("background quota probe is not due")]
    ProbeNotDue,
    #[error("job cancelled")]
    Cancelled,
    #[error("job deadline exceeded")]
    DeadlineExceeded,
    #[error("account policy denied the route: {0:?}")]
    Ineligible(PolicyDenyReason),
    #[error("quota or cooldown prevents dispatch")]
    QuotaUnavailable,
    #[error("idempotency key reused with another request")]
    IdempotencyConflict,
    #[error("tenant concurrency limit reached")]
    ConcurrentJobLimit,
    #[error("API account cannot dispatch this target")]
    ApiAccountUnavailable,
    #[error("API catalog revision changed")]
    ApiCatalogChanged,
    #[error("projected API cost exceeds the job budget")]
    ApiBudgetExceeded,
    #[error("projected API cost exceeds the account budget")]
    ApiAccountBudgetExceeded,
    #[error("API account label already exists")]
    ApiAccountLabelConflict,
    #[error("invalid parameter: {0}")]
    Invalid(&'static str),
    #[error("process group cleanup is unconfirmed")]
    CleanupPending,
    #[error("checking process cleanup: {0}")]
    Io(#[from] std::io::Error),
}
