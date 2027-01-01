//! Core diagnostic data model and versioned JSON report schema.

use std::fmt::{Display, Formatter};
use std::str::FromStr;

use lance_file::version::ConcreteFileVersion;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::DoctorError;

/// Versioned schema identifier emitted in JSON reports.
pub const REPORT_SCHEMA_VERSION: &str = "lance-doctor-v1";

/// Diagnostic outcome of an individual check or an entire report.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CheckStatus {
    /// Check satisfied all health thresholds.
    Pass,
    /// Check detected a non-fatal degradation or hygiene issue.
    Warn,
    /// Check detected a blocking issue.
    Fail,
    /// Check was intentionally skipped by configuration.
    Skipped,
}

impl CheckStatus {
    /// Combine two statuses by severity (`Skipped < Pass < Warn < Fail`).
    #[must_use]
    pub const fn combine(self, other: Self) -> Self {
        match (self, other) {
            (Self::Fail, _) | (_, Self::Fail) => Self::Fail,
            (Self::Warn, _) | (_, Self::Warn) => Self::Warn,
            (Self::Pass, _) | (_, Self::Pass) => Self::Pass,
            (Self::Skipped, Self::Skipped) => Self::Skipped,
        }
    }

    /// Uppercase tag for human-readable output.
    #[must_use]
    pub const fn tag(self) -> &'static str {
        match self {
            Self::Pass => "PASS",
            Self::Warn => "WARN",
            Self::Fail => "FAIL",
            Self::Skipped => "SKIP",
        }
    }
}

/// Severity of an individual finding within a check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    /// Informational note.
    Info,
    /// Warning that degrades performance or breaks strict hygiene rules.
    Warn,
    /// Hard failure that should block promotion or training.
    Fail,
}

/// Concrete issue identified by a check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Finding {
    /// Finding severity.
    pub severity: Severity,
    /// Machine-readable finding code (e.g. `below_min_version`, `deletion_files_present`).
    pub code: String,
    /// Human-readable description of the finding.
    pub message: String,
    /// Optional target object (fragment id, file path, column name, or base path).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}

impl Finding {
    /// Create a finding without a specific target.
    #[must_use]
    pub fn new(severity: Severity, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            severity,
            code: code.into(),
            message: message.into(),
            target: None,
        }
    }

    /// Attach a target identifier to this finding.
    #[must_use]
    pub fn with_target(mut self, target: impl Into<String>) -> Self {
        self.target = Some(target.into());
        self
    }
}

/// Structured result returned by a single diagnostic check.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CheckResult {
    /// Stable `snake_case` identifier (e.g. `"storage_version"`).
    pub id: String,
    /// Human-readable title.
    pub title: String,
    /// Aggregated status for this check.
    pub status: CheckStatus,
    /// Single-line summary displayed in reports.
    pub summary: String,
    /// Structured metrics payload for JSON consumers and alerting.
    pub metrics: Value,
    /// Detailed findings surfaced by this check.
    pub findings: Vec<Finding>,
    /// Copy-pasteable remediation guidance.
    pub remediation: Vec<String>,
    /// Check execution time in milliseconds.
    pub elapsed_ms: u64,
}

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
    /// Total known size in bytes across all active Lance data files from manifest metadata.
    pub total_data_bytes: u64,
}

/// Complete diagnostic report produced by [`crate::run_doctor`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DoctorReport {
    /// Versioned JSON schema tag (`"lance-doctor-v1"`).
    pub schema_version: String,
    /// Normalized dataset URI that was inspected.
    pub dataset_uri: String,
    /// Inspected branch name (`"main"` for default branch).
    pub branch: String,
    /// Inspected manifest version number.
    pub version: u64,
    /// Snapshot summary statistics.
    pub snapshot: SnapshotSummary,
    /// Aggregated overall status across all executed checks.
    pub overall_status: CheckStatus,
    /// Per-check diagnostic results in deterministic execution order.
    pub checks: Vec<CheckResult>,
    /// End-to-end execution duration in milliseconds.
    pub elapsed_ms: u64,
}

impl DoctorReport {
    /// Compute the standard CLI exit code for this report.
    ///
    /// - `0`: All checks passed (or only warnings/skips when `strict == false`).
    /// - `1`: At least one `Fail` (or at least one `Warn` when `strict == true`).
    #[must_use]
    pub fn exit_code(&self, strict: bool) -> i32 {
        match self.overall_status {
            CheckStatus::Fail => 1,
            CheckStatus::Warn if strict => 1,
            CheckStatus::Pass | CheckStatus::Warn | CheckStatus::Skipped => 0,
        }
    }

    /// Count `(pass, warn, fail, skipped)` checks in this report.
    #[must_use]
    pub fn status_counts(&self) -> (usize, usize, usize, usize) {
        let mut pass = 0;
        let mut warn = 0;
        let mut fail = 0;
        let mut skipped = 0;
        for check in &self.checks {
            match check.status {
                CheckStatus::Pass => pass += 1,
                CheckStatus::Warn => warn += 1,
                CheckStatus::Fail => fail += 1,
                CheckStatus::Skipped => skipped += 1,
            }
        }
        (pass, warn, fail, skipped)
    }
}

/// Canonical `MAJOR.MINOR` Lance file storage version with total ordering.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StorageVersion {
    /// Major format version (e.g. `2`).
    pub major: u32,
    /// Minor format version (e.g. `2` for Lance 2.2).
    pub minor: u32,
}

impl StorageVersion {
    /// Legacy Lance v1 format (`0.1`).
    pub const V0_1: Self = Self::new(0, 1);
    /// Lance v2.0 format.
    pub const V2_0: Self = Self::new(2, 0);
    /// Lance v2.1 format.
    pub const V2_1: Self = Self::new(2, 1);
    /// Lance v2.2 format.
    pub const V2_2: Self = Self::new(2, 2);
    /// Lance v2.3 format.
    pub const V2_3: Self = Self::new(2, 3);

    /// Construct a new storage version.
    #[must_use]
    pub const fn new(major: u32, minor: u32) -> Self {
        Self { major, minor }
    }

    /// Convert a Lance [`ConcreteFileVersion`] to an ordered [`StorageVersion`].
    #[must_use]
    pub const fn from_concrete(version: ConcreteFileVersion) -> Self {
        match version {
            ConcreteFileVersion::V1 => Self::V0_1,
            ConcreteFileVersion::V2_0 => Self::V2_0,
            ConcreteFileVersion::V2_1 => Self::V2_1,
            ConcreteFileVersion::V2_2 => Self::V2_2,
            ConcreteFileVersion::V2_3 => Self::V2_3,
        }
    }

    /// Decode `(file_major_version, file_minor_version)` from a manifest `DataFile`.
    ///
    /// Known pairs are normalized through [`ConcreteFileVersion::from_data_file_numbers`]
    /// (for example `(0, 3)` is normalized to `2.0`, and `(0, 0..=2)` to `0.1`). Unknown
    /// future pairs are preserved verbatim so forward-compatible comparisons still work.
    #[must_use]
    pub fn from_data_file_numbers(major: u32, minor: u32) -> Self {
        match ConcreteFileVersion::from_data_file_numbers(major, minor) {
            Ok(concrete) => Self::from_concrete(concrete),
            Err(_) => Self::new(major, minor),
        }
    }
}

impl Display for StorageVersion {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.major, self.minor)
    }
}

impl FromStr for StorageVersion {
    type Err = DoctorError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let trimmed = s.trim();
        let trimmed = trimmed.strip_prefix('v').unwrap_or(trimmed);
        if trimmed.eq_ignore_ascii_case("legacy") {
            return Ok(Self::V0_1);
        }
        let Some((major_str, minor_str)) = trimmed.split_once('.') else {
            return Err(DoctorError::InvalidArgument(format!(
                "invalid storage version `{s}`: expected `<MAJOR>.<MINOR>` (e.g. `2.2`)"
            )));
        };
        let major = major_str.parse::<u32>().map_err(|_| {
            DoctorError::InvalidArgument(format!(
                "invalid storage version `{s}`: major version `{major_str}` is not an integer"
            ))
        })?;
        let minor = minor_str.parse::<u32>().map_err(|_| {
            DoctorError::InvalidArgument(format!(
                "invalid storage version `{s}`: minor version `{minor_str}` is not an integer"
            ))
        })?;
        Ok(Self::new(major, minor))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_version_parsing_and_ordering() {
        assert_eq!(
            "2.2".parse::<StorageVersion>().unwrap(),
            StorageVersion::V2_2
        );
        assert_eq!(
            "v2.3".parse::<StorageVersion>().unwrap(),
            StorageVersion::V2_3
        );
        assert_eq!(
            "legacy".parse::<StorageVersion>().unwrap(),
            StorageVersion::V0_1
        );
        assert!(StorageVersion::V0_1 < StorageVersion::V2_0);
        assert!(StorageVersion::V2_0 < StorageVersion::V2_1);
        assert!(StorageVersion::V2_1 < StorageVersion::V2_2);
        assert!(StorageVersion::V2_2 < StorageVersion::V2_3);

        assert!("2".parse::<StorageVersion>().is_err());
        assert!("2.x".parse::<StorageVersion>().is_err());
        assert!("".parse::<StorageVersion>().is_err());
    }

    #[test]
    fn data_file_version_normalization() {
        assert_eq!(
            StorageVersion::from_data_file_numbers(0, 0),
            StorageVersion::V0_1
        );
        assert_eq!(
            StorageVersion::from_data_file_numbers(0, 2),
            StorageVersion::V0_1
        );
        assert_eq!(
            StorageVersion::from_data_file_numbers(0, 3),
            StorageVersion::V2_0
        );
        assert_eq!(
            StorageVersion::from_data_file_numbers(2, 0),
            StorageVersion::V2_0
        );
        assert_eq!(
            StorageVersion::from_data_file_numbers(2, 2),
            StorageVersion::V2_2
        );
        assert_eq!(
            StorageVersion::from_data_file_numbers(2, 3),
            StorageVersion::V2_3
        );
        assert_eq!(
            StorageVersion::from_data_file_numbers(2, 9),
            StorageVersion::new(2, 9)
        );
    }

    #[test]
    fn status_combine_exit_code_and_json_roundtrip() {
        assert_eq!(
            CheckStatus::Pass.combine(CheckStatus::Skipped),
            CheckStatus::Pass
        );
        assert_eq!(
            CheckStatus::Pass.combine(CheckStatus::Warn),
            CheckStatus::Warn
        );
        assert_eq!(
            CheckStatus::Warn.combine(CheckStatus::Fail),
            CheckStatus::Fail
        );

        let mut report = DoctorReport {
            schema_version: REPORT_SCHEMA_VERSION.to_string(),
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
            overall_status: CheckStatus::Warn,
            checks: vec![],
            elapsed_ms: 5,
        };
        assert_eq!(report.exit_code(false), 0);
        assert_eq!(report.exit_code(true), 1);

        let json = serde_json::to_string(&report).unwrap();
        let decoded: DoctorReport = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, report);

        report.overall_status = CheckStatus::Fail;
        assert_eq!(report.exit_code(false), 1);
        assert_eq!(report.exit_code(true), 1);

        report.overall_status = CheckStatus::Pass;
        assert_eq!(report.exit_code(false), 0);
        assert_eq!(report.exit_code(true), 0);
    }
}
