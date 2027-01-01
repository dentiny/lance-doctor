//! Read-only pre-flight health diagnostics for Lance datasets.
//!
//! This crate inspects Lance dataset manifests and metadata without ever mutating
//! the target dataset (100% read-only: `LIST` / `HEAD` / `GET` only).

pub mod error;
pub mod model;
pub mod uri;

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use lance::Dataset;
use lance_table::format::{DataFile, Manifest};

pub use crate::error::{DoctorError, Result};
pub use crate::model::{
    CheckResult, CheckStatus, DoctorReport, Finding, REPORT_SCHEMA_VERSION, Severity,
    SnapshotSummary, StorageVersion,
};
pub use crate::uri::{NormalizedUri, normalize_dataset_uri, open_dataset_readonly};

/// Configuration for opening a dataset snapshot and executing `lance-doctor` checks.
#[derive(Debug, Clone, Default)]
pub struct DoctorConfig {
    /// Target branch name (`None` or `"main"` inspects the default branch).
    pub branch: Option<String>,
    /// Target manifest version (`None` inspects the latest version on the branch).
    pub version: Option<u64>,
    /// Storage backend options passed to Lance when opening remote datasets.
    pub storage_options: HashMap<String, String>,
}

/// Convert a [`Duration`] to whole milliseconds, saturating at `u64::MAX`.
#[must_use]
pub fn elapsed_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Open a Lance dataset by URI (strictly read-only) and run all configured diagnostic checks.
pub async fn run_doctor(dataset_uri: &str, config: &DoctorConfig) -> Result<DoctorReport> {
    let started = Instant::now();
    let normalized = normalize_dataset_uri(dataset_uri)?;
    let dataset = open_dataset_readonly(
        &normalized,
        config.branch.as_deref(),
        config.version,
        &config.storage_options,
    )
    .await?;

    let mut report = run_doctor_on_dataset(&dataset, &normalized.normalized, config);
    report.elapsed_ms = elapsed_ms(started.elapsed());
    Ok(report)
}

/// Run all configured diagnostic checks against an already-opened [`Dataset`].
#[must_use]
pub fn run_doctor_on_dataset(
    dataset: &Dataset,
    display_uri: &str,
    _config: &DoctorConfig,
) -> DoctorReport {
    let started = Instant::now();
    let manifest = dataset.manifest();

    let checks: Vec<CheckResult> = Vec::new();
    let overall_status = checks
        .iter()
        .fold(CheckStatus::Pass, |acc, check| acc.combine(check.status));

    DoctorReport {
        schema_version: REPORT_SCHEMA_VERSION.to_string(),
        dataset_uri: display_uri.to_string(),
        branch: manifest
            .branch
            .clone()
            .unwrap_or_else(|| "main".to_string()),
        version: manifest.version,
        snapshot: summarize_snapshot(manifest),
        overall_status,
        checks,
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
