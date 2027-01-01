//! Offline integration tests for the high-level [`lance_doctor::LanceDoctor`] orchestrator.

mod common;

use lance::dataset::{WriteMode, WriteParams};
use lance_file::version::LanceFileVersion;

use lance_doctor::{FileSizeDoctor, LanceDoctor, StorageVersionDoctor};

use common::{TestDataset, sample_batch};

#[tokio::test]
async fn default_lance_doctor_runs_all_built_in_doctors() {
    let fixture = TestDataset::new("all_doctors.lance");
    let dataset = fixture
        .write_with_params(
            sample_batch(0, 12),
            WriteParams {
                data_storage_version: Some(LanceFileVersion::V2_2),
                ..Default::default()
            },
        )
        .await;

    let report = LanceDoctor::default().check(&dataset).await.unwrap();
    assert_eq!(report.dataset_uri, dataset.uri());
    assert_eq!(report.branch, "main");
    assert_eq!(report.version, 1);
    assert_eq!(report.snapshot.rows, 12);
    assert_eq!(report.snapshot.fragments, 1);
    assert_eq!(report.snapshot.data_files, 1);
    assert!(report.snapshot.total_data_bytes > 0);

    assert!(report.file_size.is_some());
    assert!(report.compression.is_some());
    assert!(report.base_path.is_some());
    assert!(report.storage_version.is_some());
    assert!(report.blob_inline.is_some());
    assert!(report.deletion.is_some());
}

#[tokio::test]
async fn enables_and_disables_individual_doctors() {
    let fixture = TestDataset::new("selective_doctors.lance");
    fixture.write(sample_batch(0, 5), WriteMode::Create).await;
    let latest_ds = fixture.write(sample_batch(5, 7), WriteMode::Append).await;

    // Disable selected doctors and customize FileSizeDoctor threshold.
    let subset_report = LanceDoctor::default()
        .with_file_size(FileSizeDoctor::new(1))
        .with_storage_version(StorageVersionDoctor::default())
        .without_compression()
        .without_base_path()
        .without_blob_inline()
        .without_deletion()
        .check(&latest_ds)
        .await
        .unwrap();

    assert_eq!(subset_report.version, 2);
    assert_eq!(subset_report.snapshot.rows, 12);
    assert_eq!(subset_report.file_size.unwrap().tiny_file_count, 0);
    assert!(subset_report.storage_version.is_some());
    assert!(subset_report.compression.is_none());
    assert!(subset_report.base_path.is_none());
    assert!(subset_report.blob_inline.is_none());
    assert!(subset_report.deletion.is_none());

    // Disabled sections are omitted from JSON output.
    let json = serde_json::to_value(&subset_report).unwrap();
    assert!(json.get("compression").is_none());
    assert!(json.get("base_path").is_none());
    assert!(json.get("blob_inline").is_none());
    assert!(json.get("deletion").is_none());

    // Opt-out via LanceDoctor::default().without_*() on a checked-out historical version.
    let v1_ds = latest_ds.checkout_version(1).await.unwrap();
    let v1_report = LanceDoctor::default()
        .without_compression()
        .without_blob_inline()
        .check(&v1_ds)
        .await
        .unwrap();

    assert_eq!(v1_report.version, 1);
    assert_eq!(v1_report.snapshot.rows, 5);
    assert!(v1_report.file_size.is_some());
    assert!(v1_report.base_path.is_some());
    assert!(v1_report.storage_version.is_some());
    assert!(v1_report.deletion.is_some());
    assert!(v1_report.compression.is_none());
    assert!(v1_report.blob_inline.is_none());
}
