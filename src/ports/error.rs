use crate::domain::error::DomainError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum AppError {
    #[error("another daemon owns the state directory")]
    DaemonAlreadyRunning,

    #[error(transparent)]
    Domain(#[from] DomainError),

    #[error("workspace error: {0}")]
    Workspace(String),

    #[error("ACP runtime error: {0}")]
    Runtime(String),

    #[error("persistence error: {0}")]
    Storage(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}
