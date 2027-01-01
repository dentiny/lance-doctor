//! Fragment and data file size threshold diagnostics.

use std::collections::HashSet;
use std::time::Instant;

use futures::{StreamExt, stream};
use lance::Dataset;
use lance_table::format::DataFile;
use serde::{Deserialize, Serialize};

use crate::error::{DoctorError, Result};
use crate::{DataFileKey, DoctorConfig, elapsed_ms};

/// Strongly-typed report comparing active data file sizes against configured thresholds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FragmentSizesReport {
    /// Number of active fragments in the manifest.
    pub fragment_count: usize,
    /// Number of unique active Lance data files inspected.
    pub data_file_count: usize,
    /// Total size in bytes across all unique active Lance data files.
    pub total_data_bytes: u64,
    /// Number of active fragments containing 0 rows.
    pub empty_fragment_count: usize,
    /// Target lower-bound data file size threshold in bytes.
    pub target_file_size_bytes: u64,
    /// Tiny-file warning threshold in bytes.
    pub small_file_warn_bytes: u64,
    /// Count of active data files smaller than `target_file_size_bytes`.
    pub below_target_count: usize,
    /// Fraction of active data files smaller than `target_file_size_bytes`.
    pub below_target_ratio: f64,
    /// Count of active data files smaller than `small_file_warn_bytes`.
    pub tiny_file_count: usize,
    /// Fraction of active data files smaller than `small_file_warn_bytes`.
    pub tiny_file_ratio: f64,
    /// Number of data files lacking cached `file_size_bytes` that were measured via `HEAD`.
    pub head_fallback_count: usize,
    /// Execution time for this check in milliseconds.
    pub elapsed_ms: u64,
}

/// Inspect active data file sizes against `target_file_size_bytes` and `small_file_warn_bytes`.
///
/// Uses cached `DataFile.file_size_bytes` from the manifest (zero extra object-store I/O) and
/// falls back to bounded concurrent `HEAD` requests only when a manifest entry omits its size.
pub async fn check(dataset: &Dataset, config: &DoctorConfig) -> Result<FragmentSizesReport> {
    let started = Instant::now();
    let manifest = dataset.manifest();

    let fragment_count = manifest.fragments.len();
    let mut empty_fragment_count: usize = 0;

    let mut seen_files: HashSet<DataFileKey<'_>> = HashSet::new();
    let mut sizes: Vec<u64> = Vec::new();
    let mut missing_size_files: Vec<DataFile> = Vec::new();

    for fragment in manifest.fragments.iter() {
        if let Some(rows) = fragment.num_rows().or(fragment.physical_rows)
            && rows == 0
        {
            empty_fragment_count += 1;
        }

        for data_file in fragment.referenced_lance_files() {
            if !seen_files.insert(DataFileKey::from_data_file(data_file)) {
                continue;
            }
            if let Some(cached) = data_file.file_size_bytes.get() {
                sizes.push(cached.get());
            } else {
                missing_size_files.push(data_file.clone());
            }
        }
    }

    let head_fallback_count = missing_size_files.len();
    if !missing_size_files.is_empty() {
        let fetched: Vec<Result<u64>> = stream::iter(missing_size_files)
            .map(|data_file| async move {
                let (store, path) = dataset
                    .resolve_data_file_location(&data_file)
                    .await
                    .map_err(|err| {
                        DoctorError::Storage(format!(
                            "failed to resolve location for data file `{}`: {err}",
                            data_file.path
                        ))
                    })?;
                store.size(&path).await.map_err(|err| {
                    DoctorError::Storage(format!(
                        "failed to HEAD data file `{}` (`{path}`): {err}",
                        data_file.path
                    ))
                })
            })
            .buffer_unordered(config.head_concurrency)
            .collect()
            .await;

        for size in fetched {
            sizes.push(size?);
        }
    }

    let data_file_count = sizes.len();
    let total_data_bytes = sizes.iter().copied().fold(0_u64, u64::saturating_add);
    let target_bytes = config.target_file_size_bytes;
    let tiny_bytes = config.small_file_warn_bytes;

    let below_target_count = sizes.iter().filter(|&&size| size < target_bytes).count();
    let tiny_file_count = sizes.iter().filter(|&&size| size < tiny_bytes).count();

    #[allow(clippy::cast_precision_loss)]
    let below_target_ratio = if data_file_count > 0 {
        below_target_count as f64 / data_file_count as f64
    } else {
        0.0
    };
    #[allow(clippy::cast_precision_loss)]
    let tiny_file_ratio = if data_file_count > 0 {
        tiny_file_count as f64 / data_file_count as f64
    } else {
        0.0
    };

    Ok(FragmentSizesReport {
        fragment_count,
        data_file_count,
        total_data_bytes,
        empty_fragment_count,
        target_file_size_bytes: target_bytes,
        small_file_warn_bytes: tiny_bytes,
        below_target_count,
        below_target_ratio,
        tiny_file_count,
        tiny_file_ratio,
        head_fallback_count,
        elapsed_ms: elapsed_ms(started.elapsed()),
    })
}
