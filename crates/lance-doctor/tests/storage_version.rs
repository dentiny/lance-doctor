//! Offline integration tests for [`lance_doctor::StorageVersionDoctor`].

mod common;

use std::sync::Arc;

use lance::dataset::{CommitBuilder, InsertBuilder, WriteMode, WriteParams};
use lance_file::version::LanceFileVersion;

use lance_doctor::{StorageVersion, StorageVersionDoctor};

use common::{TestDataset, sample_batch};

#[tokio::test]
async fn v2_2_dataset_meets_default_min_version() {
    let fixture = TestDataset::new("v2_2.lance");
    let dataset = fixture
        .write_with_params(
            sample_batch(0, 10),
            WriteParams {
                data_storage_version: Some(LanceFileVersion::V2_2),
                ..Default::default()
            },
        )
        .await;

    let report = StorageVersionDoctor::default().check(&dataset);
    assert_eq!(report.min_version, StorageVersion::V2_2);
    assert_eq!(report.manifest_version, StorageVersion::V2_2);
    assert!(!report.manifest_below_min);
    assert_eq!(report.total_file_count, 1);
    assert_eq!(report.below_min_file_count, 0);
    assert_eq!(report.versions_found.get("2.2"), Some(&1));
}

#[tokio::test]
async fn v2_1_dataset_is_flagged_below_default_min_version() {
    let fixture = TestDataset::new("v2_1.lance");
    let dataset = fixture
        .write_with_params(
            sample_batch(0, 8),
            WriteParams {
                data_storage_version: Some(LanceFileVersion::V2_1),
                ..Default::default()
            },
        )
        .await;

    let report = StorageVersionDoctor::default().check(&dataset);
    assert_eq!(report.manifest_version, StorageVersion::V2_1);
    assert!(report.manifest_below_min);
    assert_eq!(report.total_file_count, 1);
    assert_eq!(report.below_min_file_count, 1);
    assert_eq!(report.versions_found.get("2.1"), Some(&1));

    let relaxed = StorageVersionDoctor::new(StorageVersion::V2_1).check(&dataset);
    assert!(!relaxed.manifest_below_min);
    assert_eq!(relaxed.below_min_file_count, 0);
}

#[tokio::test]
async fn mixed_v2_1_and_v2_2_fragments_counts_below_min_files() {
    let fixture = TestDataset::new("mixed_versions.lance");
    let base = fixture
        .write_with_params(
            sample_batch(0, 5),
            WriteParams {
                data_storage_version: Some(LanceFileVersion::V2_2),
                ..Default::default()
            },
        )
        .await;

    let base = Arc::new(base);
    let append_v2_1 = WriteParams {
        mode: WriteMode::Append,
        data_storage_version: Some(LanceFileVersion::V2_1),
        ..Default::default()
    };
    let tx = InsertBuilder::new(base.clone())
        .with_params(&append_v2_1)
        .execute_uncommitted(vec![sample_batch(5, 5)])
        .await
        .unwrap();
    let mixed = CommitBuilder::new(base).execute(tx).await.unwrap();

    let report = StorageVersionDoctor::default().check(&mixed);
    assert_eq!(report.manifest_version, StorageVersion::V2_2);
    assert!(!report.manifest_below_min);
    assert_eq!(report.total_file_count, 2);
    assert_eq!(report.below_min_file_count, 1);
    assert_eq!(report.versions_found.get("2.1"), Some(&1));
    assert_eq!(report.versions_found.get("2.2"), Some(&1));
}
