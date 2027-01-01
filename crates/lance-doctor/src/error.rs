//! Error types for `lance-doctor`.

use thiserror::Error;

/// Result alias for `lance-doctor` operations.
pub type Result<T> = std::result::Result<T, DoctorError>;

/// Errors produced when validating inputs or inspecting a Lance dataset.
#[derive(Debug, Error)]
pub enum DoctorError {
    /// The provided URI or configuration value is invalid.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// Failed to open the target Lance dataset (network, auth, missing path, or corrupt manifest).
    #[error("failed to open dataset `{uri}`: {source}")]
    OpenDataset {
        /// Normalized URI that was opened.
        uri: String,
        /// Underlying Lance error.
        #[source]
        source: lance::Error,
    },

    /// Failed to query metadata from the underlying object store while inspecting the dataset.
    #[error("storage error while inspecting `{uri}`: {message}")]
    Storage {
        /// Normalized dataset URI.
        uri: String,
        /// Error description.
        message: String,
    },
}
