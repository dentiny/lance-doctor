//! File size doctor for detecting tiny Lance data files.

use std::collections::HashSet;

use futures::{StreamExt, stream};
use lance::Dataset;
use lance_table::format::DataFile;
use serde::{Deserialize, Serialize};

use crate::DataFileKey;
use crate::error::{DoctorError, Result};

/// Default tiny-file threshold (`512 MiB`).
pub const DEFAULT_TINY_FILE_THRESHOLD_BYTES: u64 = 512 * 1024 * 1024;

/// Default concurrency limit for `HEAD` fallback requests when cached file sizes are absent.
pub const DEFAULT_HEAD_CONCURRENCY: usize = 256;

/// Doctor that inspects Lance data file sizes against a configurable threshold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileSizeDoctor {
    /// Files strictly smaller than this threshold (in bytes) are counted as tiny files.
    pub tiny_file_threshold_bytes: u64,
    /// Maximum concurrent `HEAD` requests if a manifest entry lacks `file_size_bytes`.
    pub head_concurrency: usize,
}

impl Default for FileSizeDoctor {
    fn default() -> Self {
        Self::new(DEFAULT_TINY_FILE_THRESHOLD_BYTES)
    }
}

impl FileSizeDoctor {
    /// Create a new [`FileSizeDoctor`] with the given tiny-file threshold in bytes.
    #[must_use]
    pub const fn new(tiny_file_threshold_bytes: u64) -> Self {
        Self {
            tiny_file_threshold_bytes,
            head_concurrency: DEFAULT_HEAD_CONCURRENCY,
        }
    }

    /// Inspect all unique active Lance data files in `dataset`.
    ///
    /// Reads cached `file_size_bytes` from the manifest (zero extra object-store I/O) and
    /// falls back to bounded concurrent `HEAD` requests only when a file size is missing.
    pub async fn check(&self, dataset: &Dataset) -> Result<FileSizeReport> {
        if self.head_concurrency == 0 {
            return Err(DoctorError::InvalidArgument(
                "`head_concurrency` must be at least 1".to_string(),
            ));
        }

        let mut seen_files: HashSet<DataFileKey<'_>> = HashSet::new();
        let mut total_file_count: usize = 0;
        let mut tiny_file_count: usize = 0;
        let mut missing_size_files: Vec<DataFile> = Vec::new();

        for fragment in dataset.manifest().fragments.iter() {
            for data_file in fragment.referenced_lance_files() {
                if !seen_files.insert(DataFileKey::from_data_file(data_file)) {
                    continue;
                }
                total_file_count += 1;
                if let Some(cached) = data_file.file_size_bytes.get() {
                    if cached.get() < self.tiny_file_threshold_bytes {
                        tiny_file_count += 1;
                    }
                } else {
                    missing_size_files.push(data_file.clone());
                }
            }
        }

        if !missing_size_files.is_empty() {
            let mut sizes = stream::iter(missing_size_files)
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
                .buffer_unordered(self.head_concurrency);

            while let Some(size) = sizes.next().await {
                if size? < self.tiny_file_threshold_bytes {
                    tiny_file_count += 1;
                }
            }
        }

        Ok(FileSizeReport {
            total_file_count,
            tiny_file_count,
            tiny_file_threshold_bytes: self.tiny_file_threshold_bytes,
        })
    }
}

/// Report returned by [`FileSizeDoctor::check`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileSizeReport {
    /// Total number of unique active Lance data files.
    pub total_file_count: usize,
    /// Number of active Lance data files strictly smaller than `tiny_file_threshold_bytes`.
    pub tiny_file_count: usize,
    /// Threshold in bytes used to classify tiny files.
    pub tiny_file_threshold_bytes: u64,
}
