//! Offline integration tests for the core `lance-doctor` report builder.

mod common;

use lance::dataset::WriteMode;
use lance_doctor::{DoctorConfig, run_doctor};

use common::{TestDataset, sample_batch};

#[tokio::test]
async fn summarizes_opened_dataset_snapshot() {
    let fixture = TestDataset::new("sample.lance");
    let dataset = fixture.write(sample_batch(0, 12), WriteMode::Create).await;

    let report = run_doctor(&dataset, &DoctorConfig::default());
    assert_eq!(report.dataset_uri, dataset.uri());
    assert_eq!(report.branch, "main");
    assert_eq!(report.version, 1);
    assert_eq!(report.snapshot.rows, 12);
    assert_eq!(report.snapshot.fragments, 1);
    assert_eq!(report.snapshot.data_files, 1);
    assert_eq!(report.snapshot.base_paths, 0);
    assert!(report.snapshot.total_data_bytes > 0);
}

#[tokio::test]
async fn summarizes_checked_out_historical_version() {
    let fixture = TestDataset::new("versioned.lance");
    fixture.write(sample_batch(0, 5), WriteMode::Create).await;
    let latest_ds = fixture.write(sample_batch(5, 7), WriteMode::Append).await;

    let latest = run_doctor(&latest_ds, &DoctorConfig::default());
    assert_eq!(latest.version, 2);
    assert_eq!(latest.snapshot.rows, 12);
    assert_eq!(latest.snapshot.fragments, 2);
    assert_eq!(latest.snapshot.data_files, 2);

    let v1_ds = latest_ds.checkout_version(1).await.unwrap();
    let v1 = run_doctor(&v1_ds, &DoctorConfig::default());
    assert_eq!(v1.version, 1);
    assert_eq!(v1.snapshot.rows, 5);
    assert_eq!(v1.snapshot.fragments, 1);
    assert_eq!(v1.snapshot.data_files, 1);
}
