//! Check 1: `storage_version` — Lance storage format version, version consistency,
//! deletion files, and V2 manifest path naming.

use std::collections::{BTreeMap, HashSet};
use std::fmt::{Display, Formatter};
use std::str::FromStr;
use std::time::Instant;

use lance::Dataset;
use lance_file::version::ConcreteFileVersion;
use lance_table::io::commit::ManifestNamingScheme;
use serde::{Deserialize, Serialize};

use crate::error::DoctorError;
use crate::{DataFileKey, elapsed_ms};

/// Default minimum required Lance storage format version (`2.2`).
pub const DEFAULT_MIN_VERSION: StorageVersion = StorageVersion::V2_2;

/// Maximum number of offending data files stored inline in [`StorageVersionReport::below_min_version_files`].
const MAX_SAMPLE_OUTDATED_FILES: usize = 20;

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

/// Reference to a data file whose Lance format version is below the required minimum.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutdatedDataFile {
    /// Fragment ID referencing this data file.
    pub fragment_id: u64,
    /// Relative path of the data file within its base.
    pub path: String,
    /// Optional external base path ID (`None` for dataset root).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_id: Option<u32>,
    /// Detected Lance file format version.
    pub version: StorageVersion,
}

/// Strongly-typed diagnostic report for storage version and manifest hygiene.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StorageVersionReport {
    /// Storage format version declared on the dataset manifest.
    pub manifest_version: StorageVersion,
    /// Minimum required storage format version evaluated against.
    pub min_required_version: StorageVersion,
    /// Whether `manifest_version < min_required_version`.
    pub manifest_below_min_version: bool,
    /// Total unique active Lance data files inspected.
    pub data_file_count: usize,
    /// Distribution of storage versions found across active data files (e.g. `{"2.2": 10}`).
    pub versions_found: BTreeMap<String, usize>,
    /// Whether active data files span more than one storage version.
    pub mixed_versions: bool,
    /// Exact count of active data files below `min_required_version`.
    pub below_min_version_count: usize,
    /// Sample of data files below `min_required_version` (capped for readability).
    pub below_min_version_files: Vec<OutdatedDataFile>,
    /// Number of active fragments carrying a deletion file.
    pub deletion_fragment_count: usize,
    /// Total known soft-deleted rows across fragments with deletion files.
    pub deleted_rows: u64,
    /// Number of fragments with a deletion file whose deleted row count is unknown.
    pub unknown_deleted_row_fragments: usize,
    /// Total known physical rows across active fragments.
    pub total_physical_rows: u64,
    /// Fraction of physical rows that are soft-deleted (`0.0` when `total_physical_rows == 0`).
    pub deleted_row_ratio: f64,
    /// Whether the dataset uses V2 reversed manifest path naming.
    pub v2_manifest_paths: bool,
    /// Execution time for this check in milliseconds.
    pub elapsed_ms: u64,
}

impl StorageVersionReport {
    /// Returns `true` if either the manifest format or any active data file is below `min_required_version`.
    #[must_use]
    pub const fn has_version_violation(&self) -> bool {
        self.manifest_below_min_version || self.below_min_version_count > 0
    }

    /// Returns `true` when there are no version violations, no mixed versions, no deletion files,
    /// and V2 manifest path naming is enabled.
    #[must_use]
    pub const fn is_clean(&self) -> bool {
        !self.has_version_violation()
            && !self.mixed_versions
            && self.deletion_fragment_count == 0
            && self.v2_manifest_paths
    }
}

/// Inspect storage format versions, deletion files, and V2 manifest naming from manifest metadata.
///
/// Performs zero additional object-store I/O.
#[must_use]
pub fn check(dataset: &Dataset, min_version: StorageVersion) -> StorageVersionReport {
    let started = Instant::now();
    let manifest = dataset.manifest();
    let manifest_version = StorageVersion::from_concrete(manifest.data_storage_format.version);

    let mut seen_files: HashSet<DataFileKey<'_>> = HashSet::new();
    let mut version_counts: BTreeMap<StorageVersion, usize> = BTreeMap::new();
    let mut below_min_version_count: usize = 0;
    let mut below_min_version_files: Vec<OutdatedDataFile> = Vec::new();

    let mut deletion_fragment_count: usize = 0;
    let mut deleted_rows: u64 = 0;
    let mut unknown_deleted_row_fragments: usize = 0;
    let mut total_physical_rows: u64 = 0;

    for fragment in manifest.fragments.iter() {
        if let Some(physical) = fragment.physical_rows {
            total_physical_rows =
                total_physical_rows.saturating_add(u64::try_from(physical).unwrap_or(u64::MAX));
        }
        if let Some(deletion) = &fragment.deletion_file {
            deletion_fragment_count += 1;
            if let Some(num_deleted) = deletion.num_deleted_rows {
                deleted_rows =
                    deleted_rows.saturating_add(u64::try_from(num_deleted).unwrap_or(u64::MAX));
            } else {
                unknown_deleted_row_fragments += 1;
            }
        }

        for data_file in fragment.referenced_lance_files() {
            if !seen_files.insert(DataFileKey::from_data_file(data_file)) {
                continue;
            }
            let file_version = StorageVersion::from_data_file_numbers(
                data_file.file_major_version,
                data_file.file_minor_version,
            );
            *version_counts.entry(file_version).or_insert(0) += 1;

            if file_version < min_version {
                below_min_version_count += 1;
                if below_min_version_files.len() < MAX_SAMPLE_OUTDATED_FILES {
                    below_min_version_files.push(OutdatedDataFile {
                        fragment_id: fragment.id,
                        path: data_file.path.clone(),
                        base_id: data_file.base_id,
                        version: file_version,
                    });
                }
            }
        }
    }

    let mixed_versions = version_counts.len() > 1;
    let versions_found: BTreeMap<String, usize> = version_counts
        .into_iter()
        .map(|(version, count)| (version.to_string(), count))
        .collect();

    #[allow(clippy::cast_precision_loss)]
    let deleted_row_ratio = if total_physical_rows > 0 {
        deleted_rows as f64 / total_physical_rows as f64
    } else {
        0.0
    };

    let v2_manifest_paths =
        dataset.manifest_location().naming_scheme == ManifestNamingScheme::V2;

    StorageVersionReport {
        manifest_version,
        min_required_version: min_version,
        manifest_below_min_version: manifest_version < min_version,
        data_file_count: seen_files.len(),
        versions_found,
        mixed_versions,
        below_min_version_count,
        below_min_version_files,
        deletion_fragment_count,
        deleted_rows,
        unknown_deleted_row_fragments,
        total_physical_rows,
        deleted_row_ratio,
        v2_manifest_paths,
        elapsed_ms: elapsed_ms(started.elapsed()),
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
}
