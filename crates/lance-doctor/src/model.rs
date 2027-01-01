//! Core report data model for `lance-doctor`.

use serde::{Deserialize, Serialize};

use crate::checks::fragment_sizes::FragmentSizesReport;

/// High-level metadata about the inspected dataset snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotSummary {
    /// Total logical rows (excluding soft-deleted rows when known).
    pub rows: u64,
    /// Number of active fragments in the manifest.
    pub fragments: usize,
    /// Total number of unique referenced Lance data files across active fragments.
    pub data_files: usize,
    /// Number of registered external base paths in the manifest.
    pub base_paths: usize,
    /// Total known size in bytes across all active Lance data files.
    pub total_data_bytes: u64,
}

/// Complete diagnostic report produced by [`crate::run_doctor`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DoctorReport {
    /// Dataset URI reported by the opened [`lance::Dataset`].
    pub dataset_uri: String,
    /// Inspected branch name (`"main"` for default branch).
    pub branch: String,
    /// Inspected manifest version number.
    pub version: u64,
    /// Snapshot summary statistics.
    pub snapshot: SnapshotSummary,
    /// Fragment and data file size threshold diagnostics.
    pub fragment_sizes: FragmentSizesReport,
    /// End-to-end execution duration in milliseconds.
    pub elapsed_ms: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn report_json_roundtrip() {
        let report = DoctorReport {
            dataset_uri: "/tmp/test.lance".to_string(),
            branch: "main".to_string(),
            version: 1,
            snapshot: SnapshotSummary {
                rows: 42,
                fragments: 1,
                data_files: 1,
                base_paths: 0,
                total_data_bytes: 1024,
            },
            fragment_sizes: FragmentSizesReport {
                fragment_count: 1,
                data_file_count: 1,
                total_data_bytes: 1024,
                empty_fragment_count: 0,
                target_file_size_bytes: 512 * 1024 * 1024,
                small_file_warn_bytes: 64 * 1024 * 1024,
                below_target_count: 1,
                below_target_ratio: 1.0,
                tiny_file_count: 1,
                tiny_file_ratio: 1.0,
                head_fallback_count: 0,
                elapsed_ms: 1,
            },
            elapsed_ms: 5,
        };

        let json = serde_json::to_string(&report).unwrap();
        let decoded: DoctorReport = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, report);
    }
}
