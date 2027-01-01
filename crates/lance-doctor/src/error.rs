//! Error types for `lance-doctor`.

use thiserror::Error;

/// Result alias for `lance-doctor` operations.
pub type Result<T> = std::result::Result<T, DoctorError>;

/// Errors produced while validating configuration or inspecting an opened Lance dataset.
#[derive(Debug, Error)]
pub enum DoctorError {
    /// A diagnostic configuration value is invalid.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// An underlying Lance API call failed while inspecting the dataset.
    #[error("lance error: {0}")]
    Lance(#[from] lance::Error),

    /// Failed to query metadata from the underlying object store while inspecting the dataset.
    #[error("storage error: {0}")]
    Storage(String),

    /// Failed while probing dataset files for diagnostic estimation.
    #[error("probe error: {0}")]
    Probe(String),
}
