//! Deletion doctor for detecting Lance data files with excessive soft-deleted row ratios.

use std::collections::HashSet;

use futures::{StreamExt, stream};
use lance::Dataset;
use lance_table::format::DataFile;
use serde::{Deserialize, Serialize};

use crate::DataFileKey;
use crate::error::{DoctorError, Result};

/// Default maximum deleted-row percentage (`30%`) before reporting a data file error.
pub const DEFAULT_MAX_DELETED_PERCENT: u8 = 30;

/// Default concurrency limit for fallback fragment metadata lookups when cached counts are absent.
pub const DEFAULT_CONCURRENCY: usize = 256;

/// Doctor that inspects active Lance data files and reports an error whenever the owning
/// fragment's deleted row count reaches or exceeds `max_deleted_percent` of its physical rows
/// (default: `30%`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeletionDoctor {
    /// Deleted-row percentage threshold (`0..=100`); files with deleted ratio `>=` this value
    /// are reported as errors.
    pub max_deleted_percent: u8,
    /// Maximum concurrent fragment metadata lookups when manifest row counts are absent.
    pub concurrency: usize,
}

impl Default for DeletionDoctor {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_DELETED_PERCENT)
    }
}

impl DeletionDoctor {
    /// Create a new [`DeletionDoctor`] with the given maximum deleted-row percentage threshold.
    #[must_use]
    pub const fn new(max_deleted_percent: u8) -> Self {
        Self {
            max_deleted_percent,
            concurrency: DEFAULT_CONCURRENCY,
        }
    }

    /// Inspect all unique active Lance data files in `dataset`.
    ///
    /// Reads cached `physical_rows` and `deletion_file.num_deleted_rows` from the manifest
    /// (zero extra object-store I/O) and falls back to bounded concurrent fragment lookups only
    /// when a fragment with a deletion file lacks cached row counts.
    pub async fn check(&self, dataset: &Dataset) -> Result<DeletionReport> {
        if self.max_deleted_percent > 100 {
            return Err(DoctorError::InvalidArgument(format!(
                "max_deleted_percent `{}` must be within 0..=100",
                self.max_deleted_percent
            )));
        }

        let mut seen_files: HashSet<DataFileKey<'_>> = HashSet::new();
        let mut total_file_count: usize = 0;
        let mut exceeded_files: Vec<HighDeletionDataFile> = Vec::new();
        let mut fallback_fragments: Vec<PendingFragment> = Vec::new();

        for fragment in dataset.manifest().fragments.iter() {
            let mut fragment_files: Vec<DataFile> = Vec::new();
            for data_file in fragment.referenced_lance_files() {
                if seen_files.insert(DataFileKey::from_data_file(data_file)) {
                    total_file_count += 1;
                    fragment_files.push(data_file.clone());
                }
            }

            if fragment_files.is_empty() {
                continue;
            }

            let Some(deletion_file) = &fragment.deletion_file else {
                continue;
            };
            if deletion_file.num_deleted_rows == Some(0) {
                continue;
            }

            if let (Some(physical), Some(deleted)) =
                (fragment.physical_rows, deletion_file.num_deleted_rows)
            {
                let physical_rows = u64::try_from(physical).unwrap_or(u64::MAX);
                let deleted_rows = u64::try_from(deleted).unwrap_or(u64::MAX);
                collect_exceeded(
                    fragment.id,
                    &fragment_files,
                    physical_rows,
                    deleted_rows,
                    self.max_deleted_percent,
                    &mut exceeded_files,
                );
            } else {
                fallback_fragments.push(PendingFragment {
                    fragment_id: fragment.id,
                    cached_physical_rows: fragment.physical_rows,
                    cached_deleted_rows: deletion_file.num_deleted_rows,
                    files: fragment_files,
                });
            }
        }

        if !fallback_fragments.is_empty() {
            let max_deleted_percent = self.max_deleted_percent;
            let mut lookups = stream::iter(fallback_fragments)
                .map(|pending| resolve_pending_fragment(dataset, pending, max_deleted_percent))
                .buffer_unordered(self.concurrency.max(1));

            while let Some(result) = lookups.next().await {
                exceeded_files.extend(result?);
            }
        }

        exceeded_files.sort_by(|a, b| {
            a.fragment_id
                .cmp(&b.fragment_id)
                .then_with(|| a.path.cmp(&b.path))
        });

        Ok(DeletionReport {
            max_deleted_percent: self.max_deleted_percent,
            total_file_count,
            exceeded_files,
        })
    }
}

/// Report returned by [`DeletionDoctor::check`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletionReport {
    /// Deleted-row percentage threshold (`0..=100`); files at or above this threshold are reported.
    pub max_deleted_percent: u8,
    /// Total number of unique active Lance data files inspected.
    pub total_file_count: usize,
    /// Active Lance data files whose deleted row ratio is `>= max_deleted_percent`.
    pub exceeded_files: Vec<HighDeletionDataFile>,
}

impl DeletionReport {
    /// Returns `true` if any data file reached or exceeded `max_deleted_percent`.
    #[must_use]
    pub const fn has_errors(&self) -> bool {
        !self.exceeded_files.is_empty()
    }
}

/// Details of an active Lance data file whose deleted-row ratio reached or exceeded the threshold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HighDeletionDataFile {
    /// Active fragment ID owning this data file.
    pub fragment_id: u64,
    /// External base path ID, or `None` for the dataset root.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_id: Option<u32>,
    /// Relative path of the data file within its base.
    pub path: String,
    /// Total physical rows in the owning fragment.
    pub physical_rows: u64,
    /// Number of soft-deleted rows in the owning fragment.
    pub deleted_rows: u64,
    /// Floor percentage of deleted rows (`0..=100`).
    pub deleted_percent: u8,
    /// Human-readable error message explaining the threshold violation.
    pub error: String,
}

struct PendingFragment {
    fragment_id: u64,
    cached_physical_rows: Option<usize>,
    cached_deleted_rows: Option<usize>,
    files: Vec<DataFile>,
}

async fn resolve_pending_fragment(
    dataset: &Dataset,
    pending: PendingFragment,
    max_deleted_percent: u8,
) -> Result<Vec<HighDeletionDataFile>> {
    let frag_id = usize::try_from(pending.fragment_id).map_err(|_| {
        DoctorError::Storage(format!(
            "fragment id `{}` overflows usize",
            pending.fragment_id
        ))
    })?;
    let file_fragment = dataset.get_fragment(frag_id).ok_or_else(|| {
        DoctorError::Storage(format!(
            "fragment `{}` not found in dataset manifest",
            pending.fragment_id
        ))
    })?;

    let deleted = match pending.cached_deleted_rows {
        Some(d) => d,
        None => file_fragment.count_deletions().await?,
    };
    if deleted == 0 {
        return Ok(Vec::new());
    }

    let physical = match pending.cached_physical_rows {
        Some(p) => p,
        None => file_fragment.physical_rows().await?,
    };

    let physical_rows = u64::try_from(physical).unwrap_or(u64::MAX);
    let deleted_rows = u64::try_from(deleted).unwrap_or(u64::MAX);
    let mut flagged = Vec::new();
    collect_exceeded(
        pending.fragment_id,
        &pending.files,
        physical_rows,
        deleted_rows,
        max_deleted_percent,
        &mut flagged,
    );
    Ok(flagged)
}

fn collect_exceeded(
    fragment_id: u64,
    files: &[DataFile],
    physical_rows: u64,
    deleted_rows: u64,
    max_deleted_percent: u8,
    out: &mut Vec<HighDeletionDataFile>,
) {
    if !exceeds_threshold(deleted_rows, physical_rows, max_deleted_percent) {
        return;
    }

    let deleted_percent = deleted_percent_u8(deleted_rows, physical_rows);
    let error = format_violation_error(deleted_rows, physical_rows, max_deleted_percent);

    for data_file in files {
        out.push(HighDeletionDataFile {
            fragment_id,
            base_id: data_file.base_id,
            path: data_file.path.clone(),
            physical_rows,
            deleted_rows,
            deleted_percent,
            error: error.clone(),
        });
    }
}

fn exceeds_threshold(deleted_rows: u64, physical_rows: u64, max_deleted_percent: u8) -> bool {
    if physical_rows == 0 || deleted_rows == 0 {
        return false;
    }
    u128::from(deleted_rows) * 100 >= u128::from(physical_rows) * u128::from(max_deleted_percent)
}

fn deleted_percent_u8(deleted_rows: u64, physical_rows: u64) -> u8 {
    if physical_rows == 0 {
        return 0;
    }
    let pct = (u128::from(deleted_rows) * 100) / u128::from(physical_rows);
    u8::try_from(pct.min(100)).unwrap_or(100)
}

#[allow(clippy::cast_precision_loss)]
fn format_violation_error(
    deleted_rows: u64,
    physical_rows: u64,
    max_deleted_percent: u8,
) -> String {
    let ratio_pct = (deleted_rows as f64 * 100.0) / (physical_rows as f64);
    format!(
        "deleted row ratio {ratio_pct:.1}% ({deleted_rows}/{physical_rows}) >= {max_deleted_percent}% threshold"
    )
}
