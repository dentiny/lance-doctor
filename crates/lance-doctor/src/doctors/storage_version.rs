//! Storage version doctor ensuring Lance datasets meet a minimum file format version.

use std::collections::{BTreeMap, HashSet};
use std::fmt::{Display, Formatter};
use std::str::FromStr;

use lance::Dataset;
use lance_file::version::ConcreteFileVersion;
use serde::{Deserialize, Serialize};

use crate::DataFileKey;
use crate::error::DoctorError;

/// Default minimum required Lance storage format version (`2.2`).
pub const DEFAULT_MIN_STORAGE_VERSION: StorageVersion = StorageVersion::V2_2;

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
    /// (for example `(0, 3)` maps to `2.0`, and `(0, 0..=2)` maps to `0.1`). Unknown
    /// future pairs are preserved verbatim.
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

/// Doctor that verifies a dataset's manifest and active data files meet a minimum
/// Lance storage version (default: `2.2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageVersionDoctor {
    /// Minimum required Lance storage format version.
    pub min_version: StorageVersion,
}

impl Default for StorageVersionDoctor {
    fn default() -> Self {
        Self::new(DEFAULT_MIN_STORAGE_VERSION)
    }
}

impl StorageVersionDoctor {
    /// Create a new [`StorageVersionDoctor`] with the given minimum version.
    #[must_use]
    pub const fn new(min_version: StorageVersion) -> Self {
        Self { min_version }
    }

    /// Inspect manifest and active data file storage versions (zero extra object-store I/O).
    #[must_use]
    pub fn check(&self, dataset: &Dataset) -> StorageVersionReport {
        let manifest = dataset.manifest();
        let manifest_version = StorageVersion::from_concrete(manifest.data_storage_format.version);

        let mut seen_files: HashSet<DataFileKey<'_>> = HashSet::new();
        let mut version_counts: BTreeMap<StorageVersion, usize> = BTreeMap::new();
        let mut below_min_file_count: usize = 0;

        for fragment in manifest.fragments.iter() {
            for data_file in fragment.referenced_lance_files() {
                if !seen_files.insert(DataFileKey::from_data_file(data_file)) {
                    continue;
                }
                let file_version = StorageVersion::from_data_file_numbers(
                    data_file.file_major_version,
                    data_file.file_minor_version,
                );
                *version_counts.entry(file_version).or_insert(0) += 1;
                if file_version < self.min_version {
                    below_min_file_count += 1;
                }
            }
        }

        let versions_found: BTreeMap<String, usize> = version_counts
            .into_iter()
            .map(|(version, count)| (version.to_string(), count))
            .collect();

        StorageVersionReport {
            min_version: self.min_version,
            manifest_version,
            manifest_below_min: manifest_version < self.min_version,
            total_file_count: seen_files.len(),
            below_min_file_count,
            versions_found,
        }
    }
}

/// Report returned by [`StorageVersionDoctor::check`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageVersionReport {
    /// Minimum required storage format version evaluated against.
    pub min_version: StorageVersion,
    /// Storage format version declared on the dataset manifest.
    pub manifest_version: StorageVersion,
    /// Whether `manifest_version < min_version`.
    pub manifest_below_min: bool,
    /// Total number of unique active Lance data files inspected.
    pub total_file_count: usize,
    /// Number of active Lance data files strictly below `min_version`.
    pub below_min_file_count: usize,
    /// Distribution of storage versions found across active data files (e.g. `{"2.2": 10}`).
    pub versions_found: BTreeMap<String, usize>,
}
