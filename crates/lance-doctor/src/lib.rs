//! Read-only pre-flight health diagnostics for Lance datasets.
//!
//! This crate inspects an already-opened [`lance::Dataset`] without ever mutating
//! it (100% read-only: `LIST` / `HEAD` / `GET` only). Opening datasets — whether
//! via local paths, native object stores, or an OpenDAL `Operator` — is left to
//! the caller.

pub mod checks;
pub mod error;
pub mod model;

use std::collections::HashSet;
use std::time::{Duration, Instant};

use lance::Dataset;
use lance_table::format::{DataFile, Manifest};

pub use crate::checks::fragment_sizes::FragmentSizesReport;
pub use crate::error::{DoctorError, Result};
pub use crate::model::{DoctorReport, SnapshotSummary};

const MIB: u64 = 1024 * 1024;

/// Default target lower-bound data file size (`512 MiB`).
pub const DEFAULT_TARGET_FILE_SIZE_BYTES: u64 = 512 * MIB;
/// Default tiny-file warning threshold (`64 MiB`).
pub const DEFAULT_SMALL_FILE_WARN_BYTES: u64 = 64 * MIB;
/// Default concurrency cap for metadata `HEAD` requests.
pub const DEFAULT_HEAD_CONCURRENCY: usize = 32;

/// Configuration for executing `lance-doctor` diagnostics against an opened [`Dataset`].
#[derive(Debug, Clone)]
pub struct DoctorConfig {
    /// Expected lower-bound target data file size in bytes (default: `512 MiB`).
    pub target_file_size_bytes: u64,
    /// Threshold in bytes below which a data file is counted as tiny (default: `64 MiB`).
    pub small_file_warn_bytes: u64,
    /// Maximum concurrent `HEAD` requests when fallback sizing is required (default: `32`).
    pub head_concurrency: usize,
}

impl Default for DoctorConfig {
    fn default() -> Self {
        Self {
            target_file_size_bytes: DEFAULT_TARGET_FILE_SIZE_BYTES,
            small_file_warn_bytes: DEFAULT_SMALL_FILE_WARN_BYTES,
            head_concurrency: DEFAULT_HEAD_CONCURRENCY,
        }
    }
}

impl DoctorConfig {
    /// Validate configuration invariants before running checks.
    pub fn validate(&self) -> Result<()> {
        if self.head_concurrency == 0 {
            return Err(DoctorError::InvalidArgument(
                "`head_concurrency` must be at least 1".to_string(),
            ));
        }
        if self.target_file_size_bytes == 0 {
            return Err(DoctorError::InvalidArgument(
                "`target_file_size_bytes` must be greater than 0".to_string(),
            ));
        }
        if self.small_file_warn_bytes == 0 {
            return Err(DoctorError::InvalidArgument(
                "`small_file_warn_bytes` must be greater than 0".to_string(),
            ));
        }
        if self.small_file_warn_bytes > self.target_file_size_bytes {
            return Err(DoctorError::InvalidArgument(format!(
                "`small_file_warn_bytes` ({}) must not exceed `target_file_size_bytes` ({})",
                self.small_file_warn_bytes, self.target_file_size_bytes
            )));
        }
        Ok(())
    }
}

/// Convert a [`Duration`] to whole milliseconds, saturating at `u64::MAX`.
#[must_use]
pub fn elapsed_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Run configured read-only diagnostics against an already-opened [`Dataset`].
pub async fn run_doctor(dataset: &Dataset, config: &DoctorConfig) -> Result<DoctorReport> {
    config.validate()?;
    let started = Instant::now();
    let manifest = dataset.manifest();

    let fragment_sizes = checks::fragment_sizes::check(dataset, config).await?;
    let mut snapshot = summarize_snapshot(manifest);
    snapshot.total_data_bytes = fragment_sizes.total_data_bytes;
    snapshot.data_files = fragment_sizes.data_file_count;

    Ok(DoctorReport {
        dataset_uri: dataset.uri().to_string(),
        branch: manifest
            .branch
            .clone()
            .unwrap_or_else(|| "main".to_string()),
        version: manifest.version,
        snapshot,
        fragment_sizes,
        elapsed_ms: elapsed_ms(started.elapsed()),
    })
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
