//! Read-only pre-flight health diagnostics for Lance datasets.
//!
//! This crate inspects an already-opened [`lance::Dataset`] without ever mutating
//! it (100% read-only: `LIST` / `HEAD` / `GET` only). Opening datasets — whether
//! via local paths, native object stores, or an OpenDAL `Operator` — is left to
//! the caller.

pub(crate) mod blob;
pub mod doctor;
pub mod doctors;
pub mod error;
pub mod model;

pub(crate) use crate::doctor::DataFileKey;
pub use crate::doctor::{LanceDoctor, elapsed_ms};
pub use crate::doctors::base_path::{BasePathDoctor, BasePathReport, UnreachableDataFile};
pub use crate::doctors::blob_inline::{BlobInlineColumnReport, BlobInlineDoctor, BlobInlineReport};
pub use crate::doctors::compression::{
    ColumnCompressionOpportunity, CompressionDoctor, CompressionReport,
};
pub use crate::doctors::deletion::{DeletionDoctor, DeletionReport, HighDeletionDataFile};
pub use crate::doctors::file_size::{FileSizeDoctor, FileSizeReport};
pub use crate::doctors::storage_version::{
    StorageVersion, StorageVersionDoctor, StorageVersionReport,
};
pub use crate::error::{DoctorError, Result};
pub use crate::model::{DoctorReport, SnapshotSummary};
