#![forbid(unsafe_code)]

pub mod excel;
pub mod inspect;
pub mod pdf;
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
            Self::Usage(_) => 2,
            Self::UnsupportedOrMissingTool(_) => 3,
            Self::LimitExceeded(_) => 4,
        }
    }
}

pub type Result<T> = std::result::Result<T, DocKitError>;
