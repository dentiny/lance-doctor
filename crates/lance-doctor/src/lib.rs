//! Read-only pre-flight health diagnostics for Lance datasets.
//!
//! This crate inspects an already-opened [`lance::Dataset`] without ever mutating
//! it (100% read-only: `LIST` / `HEAD` / `GET` only). Opening datasets — whether
//! via local paths, native object stores, or an OpenDAL `Operator` — is left to
//! the caller.

pub(crate) mod blob;
pub mod doctors;
pub mod error;
pub mod model;

use std::collections::HashSet;
use std::time::{Duration, Instant};

use lance::Dataset;
use lance_table::format::{DataFile, Manifest};

pub use crate::doctors::base_path::{BasePathDoctor, BasePathReport, UnreachableDataFile};
pub use crate::doctors::blob_inline::{BlobInlineColumnReport, BlobInlineDoctor, BlobInlineReport};
pub use crate::doctors::compression::{
    ColumnCompressionOpportunity, CompressionDoctor, CompressionReport,
};
pub use crate::doctors::file_size::{FileSizeDoctor, FileSizeReport};
pub use crate::doctors::storage_version::{
    StorageVersion, StorageVersionDoctor, StorageVersionReport,
};
pub use crate::error::{DoctorError, Result};
pub use crate::model::{DoctorReport, SnapshotSummary};

/// Configuration for executing `lance-doctor` diagnostics against an opened [`Dataset`].
#[derive(Debug, Clone, Default)]
pub struct DoctorConfig {}

/// Convert a [`Duration`] to whole milliseconds, saturating at `u64::MAX`.
#[must_use]
pub fn elapsed_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Run configured read-only diagnostics against an already-opened [`Dataset`].
#[must_use]
pub fn run_doctor(dataset: &Dataset, _config: &DoctorConfig) -> DoctorReport {
    let started = Instant::now();
    let manifest = dataset.manifest();

    DoctorReport {
        dataset_uri: dataset.uri().to_string(),
        branch: manifest
            .branch
            .clone()
            .unwrap_or_else(|| "main".to_string()),
        version: manifest.version,
        snapshot: summarize_snapshot(manifest),
        elapsed_ms: elapsed_ms(started.elapsed()),
    }
}

/// Deduplication key identifying a referenced Lance data file within a dataset snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct DataFileKey<'a> {
    pub(crate) base_id: Option<u32>,
    pub(crate) path: &'a str,
}

impl<'a> DataFileKey<'a> {
    #[must_use]
    pub(crate) fn from_data_file(file: &'a DataFile) -> Self {
        Self {
            base_id: file.base_id,
            path: file.path.as_str(),
        }
    }
}

fn summarize_snapshot(manifest: &Manifest) -> SnapshotSummary {
    let mut rows: u64 = 0;
    let mut seen_files: HashSet<DataFileKey<'_>> = HashSet::new();
    let mut total_data_bytes: u64 = 0;

    for fragment in manifest.fragments.iter() {
        if let Some(frag_rows) = fragment.num_rows().or(fragment.physical_rows) {
            rows = rows.saturating_add(u64::try_from(frag_rows).unwrap_or(u64::MAX));
        }
        for data_file in fragment.referenced_lance_files() {
            if seen_files.insert(DataFileKey::from_data_file(data_file))
                && let Some(size) = data_file.file_size_bytes.get()
            {
                total_data_bytes = total_data_bytes.saturating_add(size.get());
            }
        }
    }

    SnapshotSummary {
        rows,
        fragments: manifest.fragments.len(),
        data_files: seen_files.len(),
        base_paths: manifest.base_paths.len(),
        total_data_bytes,
    }
}
