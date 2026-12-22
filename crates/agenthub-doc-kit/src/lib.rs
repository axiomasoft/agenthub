#![forbid(unsafe_code)]

pub mod excel;
pub mod inspect;
pub mod pdf;
mod poppler;
pub mod reference;

use clap::ValueEnum;
use thiserror::Error;

#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
pub enum OutputFormat {
    Tsv,
    Json,
}

#[derive(Debug, Error)]
pub enum DocKitError {
    #[error("{0}")]
    Internal(String),
    #[error("pdf_timeout")]
    PdfTimeout,
    #[error("pdf_cancelled")]
    PdfCancelled,
    #[error("pdf_stop_unconfirmed")]
    PdfStopUnconfirmed,
    #[error("usage error: {0}")]
    Usage(String),
    #[error("{0}")]
    UnsupportedOrMissingTool(String),
    #[error("limit exceeded: {0}")]
    LimitExceeded(String),
}

impl DocKitError {
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::Internal(_) => 1,
            Self::PdfTimeout => 20,
            Self::PdfCancelled => 21,
            Self::PdfStopUnconfirmed => 22,
            Self::Usage(_) => 2,
            Self::UnsupportedOrMissingTool(_) => 3,
            Self::LimitExceeded(_) => 4,
        }
    }
}

pub type Result<T> = std::result::Result<T, DocKitError>;
