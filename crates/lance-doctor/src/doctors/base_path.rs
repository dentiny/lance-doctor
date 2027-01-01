//! Base path doctor for validating `DatasetBasePath` topology and physical file reachability.

use std::collections::{BTreeSet, HashSet};

use futures::{StreamExt, stream};
use lance::Dataset;
use lance_table::format::DataFile;
use serde::{Deserialize, Serialize};

use crate::DataFileKey;

/// Default concurrency limit for `HEAD` reachability checks.
pub const DEFAULT_HEAD_CONCURRENCY: usize = 256;

/// Doctor that validates registered `DatasetBasePath` entries and verifies every
/// active referenced Lance data file is physically reachable via `HEAD`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BasePathDoctor {
    /// Maximum concurrent `HEAD` requests when verifying file reachability.
    pub head_concurrency: usize,
}

impl Default for BasePathDoctor {
    fn default() -> Self {
        Self::new(DEFAULT_HEAD_CONCURRENCY)
    }
}

impl BasePathDoctor {
    /// Create a new [`BasePathDoctor`] with the given `HEAD` concurrency cap.
    #[must_use]
    pub const fn new(head_concurrency: usize) -> Self {
        Self { head_concurrency }
    }

    /// Inspect `manifest.base_paths` topology and verify physical reachability of all
    /// unique active referenced Lance data files.
    pub async fn check(&self, dataset: &Dataset) -> BasePathReport {
        let manifest = dataset.manifest();

        let mut referenced_base_ids: HashSet<u32> = HashSet::new();
        let mut missing_base_ids: BTreeSet<u32> = BTreeSet::new();
        let mut seen_files: HashSet<DataFileKey<'_>> = HashSet::new();
        let mut files_to_check: Vec<(u64, DataFile)> = Vec::new();

        for fragment in manifest.fragments.iter() {
            for data_file in fragment.referenced_lance_files() {
                if let Some(base_id) = data_file.base_id {
                    referenced_base_ids.insert(base_id);
                    if !manifest.base_paths.contains_key(&base_id) {
                        missing_base_ids.insert(base_id);
                    }
                }
                if seen_files.insert(DataFileKey::from_data_file(data_file)) {
                    files_to_check.push((fragment.id, data_file.clone()));
                }
            }
        }

        let mut unused_base_ids: Vec<u32> = manifest
            .base_paths
            .keys()
            .copied()
            .filter(|id| !referenced_base_ids.contains(id))
            .collect();
        unused_base_ids.sort_unstable();

        let checked_file_count = files_to_check.len();
        let mut unreachable_files = Vec::new();

        let mut checks = stream::iter(files_to_check)
            .map(|(fragment_id, data_file)| async move {
                let base_path = data_file
                    .base_id
                    .and_then(|id| manifest.base_paths.get(&id))
                    .map(|bp| bp.path.clone());

                match dataset.resolve_data_file_location(&data_file).await {
                    Ok((store, path)) => match store.exists(&path).await {
                        Ok(true) => None,
                        Ok(false) => Some(UnreachableDataFile {
                            base_id: data_file.base_id,
                            base_path,
                            fragment_id,
                            path: data_file.path,
                            error: format!("not found at `{path}`"),
                        }),
                        Err(err) => Some(UnreachableDataFile {
                            base_id: data_file.base_id,
                            base_path,
                            fragment_id,
                            path: data_file.path,
                            error: err.to_string(),
                        }),
                    },
                    Err(err) => Some(UnreachableDataFile {
                        base_id: data_file.base_id,
                        base_path,
                        fragment_id,
                        path: data_file.path,
                        error: err.to_string(),
                    }),
                }
            })
            .buffer_unordered(self.head_concurrency.max(1));

        while let Some(result) = checks.next().await {
            if let Some(unreachable) = result {
                unreachable_files.push(unreachable);
            }
        }

        unreachable_files.sort_by(|a, b| {
            a.fragment_id
                .cmp(&b.fragment_id)
                .then_with(|| a.path.cmp(&b.path))
        });

        BasePathReport {
            total_base_paths: manifest.base_paths.len(),
            missing_base_ids: missing_base_ids.into_iter().collect(),
            unused_base_ids,
            checked_file_count,
            unreachable_files,
        }
    }
}

/// Report returned by [`BasePathDoctor::check`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BasePathReport {
    /// Total number of external `BasePath` entries registered in the manifest.
    pub total_base_paths: usize,
    /// `base_id` values referenced by active data files that are missing from `manifest.base_paths`.
    pub missing_base_ids: Vec<u32>,
    /// `base_id` values registered in `manifest.base_paths` with zero active fragment references.
    pub unused_base_ids: Vec<u32>,
    /// Total number of unique active Lance data files checked via `HEAD`.
    pub checked_file_count: usize,
    /// Referenced data files that could not be resolved or were not found on storage.
    pub unreachable_files: Vec<UnreachableDataFile>,
}

/// Details of a referenced Lance data file that failed physical reachability verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnreachableDataFile {
    /// External base path ID, or `None` for the dataset root.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_id: Option<u32>,
    /// Registered URI of `base_id`, when present in the manifest.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_path: Option<String>,
    /// Active fragment ID referencing this data file.
    pub fragment_id: u64,
    /// Relative path of the data file within its base.
    pub path: String,
    /// Failure description (e.g. not found, permission denied, or invalid base path).
    pub error: String,
}
