//! `lance-doctor` — Read-only pre-flight health diagnostics for Lance datasets.
//!
//! This crate inspects Lance dataset manifests and metadata without ever mutating
//! the target dataset (100% read-only: `LIST` / `HEAD` / `GET` only).

pub mod checks;
pub mod error;
pub mod model;
pub mod uri;

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use lance::Dataset;

pub use crate::error::{DoctorError, Result};
pub use crate::model::{
    CheckResult, CheckStatus, DoctorReport, Finding, REPORT_SCHEMA_VERSION, Severity,
    SnapshotSummary, StorageVersion,
};
pub use crate::uri::{NormalizedUri, normalize_dataset_uri, open_dataset_readonly};

/// Default minimum required Lance storage format version (`2.2`).
pub const DEFAULT_MIN_VERSION: StorageVersion = StorageVersion::V2_2;

/// Configuration for running `lance-doctor` diagnostics.
#[derive(Debug, Clone)]
pub struct DoctorConfig {
    /// Target branch name (`None` or `"main"` inspects the default branch).
    pub branch: Option<String>,
    /// Target manifest version (`None` inspects the latest version on the branch).
    pub version: Option<u64>,
    /// Minimum allowed Lance file storage version (default: `2.2`).
    pub min_version: StorageVersion,
    /// Treat mixed storage versions across fragments as `Fail` instead of `Warn`.
    pub fail_on_mixed_versions: bool,
    /// Treat presence of deletion files as `Fail` instead of `Warn`.
    pub fail_on_deletion_files: bool,
    /// Storage backend options passed to Lance when opening remote datasets.
    pub storage_options: HashMap<String, String>,
}

impl Default for DoctorConfig {
    fn default() -> Self {
        Self {
            branch: None,
            version: None,
            min_version: DEFAULT_MIN_VERSION,
            fail_on_mixed_versions: false,
            fail_on_deletion_files: false,
            storage_options: HashMap::new(),
        }
    }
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
    report.elapsed_ms = checks::elapsed_ms(started.elapsed());
    Ok(report)
}

/// Run all configured diagnostic checks against an already-opened [`Dataset`].
#[must_use]
pub fn run_doctor_on_dataset(
    dataset: &Dataset,
    display_uri: &str,
    config: &DoctorConfig,
) -> DoctorReport {
    let started = Instant::now();
    let manifest = dataset.manifest();

    let storage_version_result = checks::storage_version::run(dataset, config);

    let checks = vec![storage_version_result];
    let overall_status = checks
        .iter()
        .fold(CheckStatus::Pass, |acc, check| acc.combine(check.status));

    let snapshot = summarize_snapshot(manifest);

    DoctorReport {
        schema_version: REPORT_SCHEMA_VERSION.to_string(),
        dataset_uri: display_uri.to_string(),
        branch: manifest
            .branch
            .clone()
            .unwrap_or_else(|| "main".to_string()),
        version: manifest.version,
        snapshot,
        overall_status,
        checks,
        elapsed_ms: checks::elapsed_ms(started.elapsed()),
    }
}

fn summarize_snapshot(manifest: &lance_table::format::Manifest) -> SnapshotSummary {
    let mut rows: u64 = 0;
    let mut seen_files: HashSet<(Option<u32>, &str)> = HashSet::new();
    let mut total_data_bytes: u64 = 0;

    for fragment in manifest.fragments.iter() {
        if let Some(frag_rows) = fragment.num_rows().or(fragment.physical_rows) {
            rows = rows.saturating_add(u64::try_from(frag_rows).unwrap_or(u64::MAX));
        }
        for data_file in fragment.referenced_lance_files() {
            if seen_files.insert((data_file.base_id, data_file.path.as_str()))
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
