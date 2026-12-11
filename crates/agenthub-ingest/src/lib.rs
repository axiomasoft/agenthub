//! Bounded document ingestion, container profile detection, and normalizer registry.

pub mod external_validator;
pub mod limits;
pub mod magic;
pub mod registry;
pub mod worker;
pub mod zip_profiles;

pub use limits::IngestLimits;
pub use magic::DetectedFormat;
pub use registry::{
    NormalizeCtx, NormalizedArtifact, Normalizer, NormalizerRegistry, PostIngestHook,
    expected_pass_through,
};
pub use zip_profiles::{Detection, ZipProfileSet};

#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    #[error("{0}")]
    Invalid(String),
    #[error("ingest limit exceeded: {0}")]
    Limit(&'static str),
    #[error("ingest profile unavailable: {0}")]
    ProfileUnavailable(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Zip(#[from] zip::result::ZipError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("ingest task failed")]
    Join(#[from] tokio::task::JoinError),
}

impl IngestError {
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::Invalid(message.into())
    }

    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::Invalid(message.into())
    }

    pub fn profile_unavailable(message: impl Into<String>) -> Self {
        Self::ProfileUnavailable(message.into())
    }
}

pub type Result<T> = std::result::Result<T, IngestError>;
