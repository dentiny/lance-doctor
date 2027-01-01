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

/// High-level orchestrator combining individual read-only doctors against an opened [`Dataset`].
///
/// Each field controls whether the corresponding doctor runs:
/// - `Some(doctor)` enables and configures that doctor;
/// - `None` disables it and omits its section from [`DoctorReport`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LanceDoctor {
    /// File size doctor checking for tiny Lance data files.
    pub file_size: Option<FileSizeDoctor>,
    /// Compression optimization doctor powered by `lance-compression-estimation`.
    pub compression: Option<CompressionDoctor>,
    /// Base path topology and physical `HEAD` reachability doctor.
    pub base_path: Option<BasePathDoctor>,
    /// Storage format version doctor enforcing a minimum Lance version.
    pub storage_version: Option<StorageVersionDoctor>,
    /// Blob V2 inline threshold doctor sampling descriptors per fragment.
    pub blob_inline: Option<BlobInlineDoctor>,
}

impl Default for LanceDoctor {
    /// Creates a [`LanceDoctor`] with all built-in doctors enabled using their defaults.
    fn default() -> Self {
        Self {
            file_size: Some(FileSizeDoctor::default()),
            compression: Some(CompressionDoctor::default()),
            base_path: Some(BasePathDoctor::default()),
            storage_version: Some(StorageVersionDoctor::default()),
            blob_inline: Some(BlobInlineDoctor::default()),
        }
    }
}

impl LanceDoctor {
    /// Creates a [`LanceDoctor`] with all doctors disabled for explicit opt-in composition.
    #[must_use]
    pub const fn empty() -> Self {
        Self {
            file_size: None,
            compression: None,
            base_path: None,
            storage_version: None,
            blob_inline: None,
        }
    }

    /// Enable and configure [`FileSizeDoctor`].
    #[must_use]
    pub const fn with_file_size(mut self, doctor: FileSizeDoctor) -> Self {
        self.file_size = Some(doctor);
        self
    }

    /// Disable [`FileSizeDoctor`].
    #[must_use]
    pub const fn without_file_size(mut self) -> Self {
        self.file_size = None;
        self
    }

    /// Enable and configure [`CompressionDoctor`].
    #[must_use]
    pub const fn with_compression(mut self, doctor: CompressionDoctor) -> Self {
        self.compression = Some(doctor);
        self
    }

    /// Disable [`CompressionDoctor`].
    #[must_use]
    pub const fn without_compression(mut self) -> Self {
        self.compression = None;
        self
    }

    /// Enable and configure [`BasePathDoctor`].
    #[must_use]
    pub const fn with_base_path(mut self, doctor: BasePathDoctor) -> Self {
        self.base_path = Some(doctor);
        self
    }

    /// Disable [`BasePathDoctor`].
    #[must_use]
    pub const fn without_base_path(mut self) -> Self {
        self.base_path = None;
        self
    }

    /// Enable and configure [`StorageVersionDoctor`].
    #[must_use]
    pub const fn with_storage_version(mut self, doctor: StorageVersionDoctor) -> Self {
        self.storage_version = Some(doctor);
        self
    }

    /// Disable [`StorageVersionDoctor`].
    #[must_use]
    pub const fn without_storage_version(mut self) -> Self {
        self.storage_version = None;
        self
    }

    /// Enable and configure [`BlobInlineDoctor`].
    #[must_use]
    pub const fn with_blob_inline(mut self, doctor: BlobInlineDoctor) -> Self {
        self.blob_inline = Some(doctor);
        self
    }

    /// Disable [`BlobInlineDoctor`].
    #[must_use]
    pub const fn without_blob_inline(mut self) -> Self {
        self.blob_inline = None;
        self
    }

    /// Run all enabled doctors against `dataset` concurrently and return a unified [`DoctorReport`].
    pub async fn check(&self, dataset: &Dataset) -> Result<DoctorReport> {
        let started = Instant::now();
        let manifest = dataset.manifest();

        let storage_version = self
            .storage_version
            .as_ref()
            .map(|doctor| doctor.check(dataset));

        let file_size_fut = async {
            match &self.file_size {
                Some(doctor) => doctor.check(dataset).await.map(Some),
                None => Ok(None),
            }
        };
        let compression_fut = async {
            match &self.compression {
                Some(doctor) => doctor.check(dataset).await.map(Some),
                None => Ok(None),
            }
        };
        let base_path_fut = async {
            let report = match &self.base_path {
                Some(doctor) => Some(doctor.check(dataset).await),
                None => None,
            };
            Ok::<_, DoctorError>(report)
        };
        let blob_inline_fut = async {
            match &self.blob_inline {
                Some(doctor) => doctor.check(dataset).await.map(Some),
                None => Ok(None),
            }
        };

        let (file_size, compression, base_path, blob_inline) = futures::try_join!(
            file_size_fut,
            compression_fut,
            base_path_fut,
            blob_inline_fut
        )?;

        Ok(DoctorReport {
            dataset_uri: dataset.uri().to_string(),
            branch: manifest
                .branch
                .clone()
                .unwrap_or_else(|| "main".to_string()),
            version: manifest.version,
            snapshot: summarize_snapshot(manifest),
            file_size,
            compression,
            base_path,
            storage_version,
            blob_inline,
            elapsed_ms: elapsed_ms(started.elapsed()),
        })
    }
}

/// Convert a [`Duration`] to whole milliseconds, saturating at `u64::MAX`.
#[must_use]
pub fn elapsed_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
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
