//! Bounded document ingestion and deterministic estimate validation.

pub mod gge_xml;
pub mod limits;
pub mod magic;
pub mod pdf_sidecar;
pub mod smeta_guardrail;
pub mod smeta_validator;
pub mod worker;
pub mod xlsx_normalizer;

pub use limits::IngestLimits;
pub use magic::DetectedFormat;
pub use smeta_guardrail::SmetaGuardrail;
pub use smeta_validator::{
    EstimateSourceIndex, MethodologyConfig, SmetaValidator, SourceLineExpectation,
    SourceSectionExpectation,
};

#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    #[error("{0}")]
    Invalid(String),
    #[error("ingest limit exceeded: {0}")]
    Limit(&'static str),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Zip(#[from] zip::result::ZipError),
    #[error("invalid XML document")]
    Xml(#[from] quick_xml::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Http(#[from] reqwest::Error),
    #[error("ingest task failed")]
    Join(#[from] tokio::task::JoinError),
}

impl IngestError {
    pub(crate) fn invalid(message: impl Into<String>) -> Self {
        Self::Invalid(message.into())
    }

    pub(crate) fn unsupported(message: impl Into<String>) -> Self {
        Self::Invalid(message.into())
    }
}

pub type Result<T> = std::result::Result<T, IngestError>;
