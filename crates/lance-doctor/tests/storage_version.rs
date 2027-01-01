//! Offline integration tests for the `storage_version` diagnostic check.

use std::sync::Arc;

use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field, Schema};
use lance::Dataset;
use lance::dataset::{CommitBuilder, InsertBuilder, WriteMode, WriteParams};
use lance_file::version::LanceFileVersion;
use tempfile::TempDir;

use lance_doctor::{
    CheckStatus, DoctorConfig, REPORT_SCHEMA_VERSION, StorageVersion, checks::storage_version,
    run_doctor,
};

fn sample_batch(start_id: i32, count: i32) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("text", DataType::Utf8, false),
    ]));
    let ids = Int32Array::from_iter_values(start_id..(start_id + count));
    let texts = StringArray::from_iter_values((start_id..(start_id + count)).map(|i| format!("row-{i}")));
    RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(texts)]).unwrap()
}

async fn write_dataset(uri: &str, batch: RecordBatch, params: WriteParams) -> Dataset {
    let schema = batch.schema();
    let reader = RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema);
    Dataset::write(reader, uri, Some(params)).await.unwrap()
}

#[tokio::test]
async fn healthy_v2_2_dataset_passes() {
    let dir = TempDir::new().unwrap();
    let uri = dir.path().join("healthy.lance");
    let uri_str = uri.to_str().unwrap();

    write_dataset(
        uri_str,
        sample_batch(0, 10),
        WriteParams {
            data_storage_version: Some(LanceFileVersion::V2_2),
            enable_v2_manifest_paths: true,
            ..Default::default()
        },
    )
    .await;

    let report = run_doctor(uri_str, &DoctorConfig::default()).await.unwrap();
    assert_eq!(report.schema_version, REPORT_SCHEMA_VERSION);
    assert_eq!(report.overall_status, CheckStatus::Pass);
    assert_eq!(report.exit_code(false), 0);
    assert_eq!(report.exit_code(true), 0);
    assert_eq!(report.snapshot.rows, 10);
    assert_eq!(report.snapshot.fragments, 1);
    assert_eq!(report.snapshot.data_files, 1);
    assert_eq!(report.branch, "main");
    assert_eq!(report.version, 1);

    let check = &report.checks[0];
    assert_eq!(check.id, storage_version::CHECK_ID);
    assert_eq!(check.status, CheckStatus::Pass);
    assert!(check.findings.is_empty());
    assert!(check.remediation.is_empty());
    assert_eq!(check.metrics["manifest_format_version"], "2.2");
    assert_eq!(check.metrics["below_min_version_count"], 0);
    assert_eq!(check.metrics["mixed_versions"], false);
    assert_eq!(check.metrics["deletion_fragment_count"], 0);
    assert_eq!(check.metrics["v2_manifest_paths"], true);
}

#[tokio::test]
async fn below_min_version_dataset_fails() {
    let dir = TempDir::new().unwrap();
    let uri = dir.path().join("v2_1.lance");
    let uri_str = uri.to_str().unwrap();

    write_dataset(
        uri_str,
        sample_batch(0, 8),
        WriteParams {
            data_storage_version: Some(LanceFileVersion::V2_1),
            enable_v2_manifest_paths: true,
            ..Default::default()
        },
    )
    .await;

    let report = run_doctor(uri_str, &DoctorConfig::default()).await.unwrap();
    assert_eq!(report.overall_status, CheckStatus::Fail);
    assert_eq!(report.exit_code(false), 1);

    let check = &report.checks[0];
    assert_eq!(check.status, CheckStatus::Fail);
    assert_eq!(check.metrics["manifest_format_version"], "2.1");
    assert_eq!(check.metrics["below_min_version_count"], 1);
    assert_eq!(check.metrics["manifest_below_min_version"], true);
    assert!(
        check
            .findings
            .iter()
            .any(|f| f.code == "data_file_below_min_version")
    );
    assert!(!check.remediation.is_empty());

    // Lowering min_version to 2.1 allows the same dataset to pass.
    let relaxed = DoctorConfig {
        min_version: StorageVersion::V2_1,
        ..Default::default()
    };
    let relaxed_report = run_doctor(uri_str, &relaxed).await.unwrap();
    assert_eq!(relaxed_report.overall_status, CheckStatus::Pass);
}

#[tokio::test]
async fn mixed_versions_warns_and_fails_when_strict() {
    let dir = TempDir::new().unwrap();
    let uri = dir.path().join("mixed.lance");
    let uri_str = uri.to_str().unwrap();

    let base = write_dataset(
        uri_str,
        sample_batch(0, 5),
        WriteParams {
            data_storage_version: Some(LanceFileVersion::V2_2),
            enable_v2_manifest_paths: true,
            ..Default::default()
        },
    )
    .await;

    let base = Arc::new(base);
    let append_v2_3 = WriteParams {
        mode: WriteMode::Append,
        data_storage_version: Some(LanceFileVersion::V2_3),
        ..Default::default()
    };
    let tx = InsertBuilder::new(base.clone())
        .with_params(&append_v2_3)
        .execute_uncommitted(vec![sample_batch(5, 5)])
        .await
        .unwrap();
    CommitBuilder::new(base).execute(tx).await.unwrap();

    let report = run_doctor(uri_str, &DoctorConfig::default()).await.unwrap();
    assert_eq!(report.overall_status, CheckStatus::Warn);
    assert_eq!(report.exit_code(false), 0);
    assert_eq!(report.exit_code(true), 1);

    let check = &report.checks[0];
    assert_eq!(check.metrics["mixed_versions"], true);
    assert_eq!(check.metrics["versions_found"]["2.2"], 1);
    assert_eq!(check.metrics["versions_found"]["2.3"], 1);
    assert!(
        check
            .findings
            .iter()
            .any(|f| f.code == "mixed_storage_versions")
    );

    let strict_cfg = DoctorConfig {
        fail_on_mixed_versions: true,
        ..Default::default()
    };
    let strict_report = run_doctor(uri_str, &strict_cfg).await.unwrap();
    assert_eq!(strict_report.overall_status, CheckStatus::Fail);
}

#[tokio::test]
async fn deletion_files_warn_and_version_checkout_works() {
    let dir = TempDir::new().unwrap();
    let uri = dir.path().join("deletions.lance");
    let uri_str = uri.to_str().unwrap();

    let mut dataset = write_dataset(
        uri_str,
        sample_batch(0, 10),
        WriteParams {
            data_storage_version: Some(LanceFileVersion::V2_2),
            enable_v2_manifest_paths: true,
            ..Default::default()
        },
    )
    .await;

    dataset.delete("id < 3").await.unwrap();

    let latest = run_doctor(uri_str, &DoctorConfig::default()).await.unwrap();
    assert_eq!(latest.overall_status, CheckStatus::Warn);
    assert_eq!(latest.version, 2);
    assert_eq!(latest.snapshot.rows, 7);

    let check = &latest.checks[0];
    assert_eq!(check.metrics["deletion_fragment_count"], 1);
    assert_eq!(check.metrics["deleted_rows"], 3);
    assert!(
        check
            .findings
            .iter()
            .any(|f| f.code == "deletion_files_present")
    );

    let fail_cfg = DoctorConfig {
        fail_on_deletion_files: true,
        ..Default::default()
    };
    let fail_report = run_doctor(uri_str, &fail_cfg).await.unwrap();
    assert_eq!(fail_report.overall_status, CheckStatus::Fail);

    // Checking out version 1 (before deletion) should pass cleanly.
    let v1_cfg = DoctorConfig {
        version: Some(1),
        ..Default::default()
    };
    let v1_report = run_doctor(uri_str, &v1_cfg).await.unwrap();
    assert_eq!(v1_report.version, 1);
    assert_eq!(v1_report.snapshot.rows, 10);
    assert_eq!(v1_report.overall_status, CheckStatus::Pass);
}

#[tokio::test]
async fn v1_manifest_paths_warns() {
    let dir = TempDir::new().unwrap();
    let uri = dir.path().join("v1_manifest.lance");
    let uri_str = uri.to_str().unwrap();

    write_dataset(
        uri_str,
        sample_batch(0, 5),
        WriteParams {
            data_storage_version: Some(LanceFileVersion::V2_2),
            enable_v2_manifest_paths: false,
            ..Default::default()
        },
    )
    .await;

    let report = run_doctor(uri_str, &DoctorConfig::default()).await.unwrap();
    assert_eq!(report.overall_status, CheckStatus::Warn);

    let check = &report.checks[0];
    assert_eq!(check.metrics["v2_manifest_paths"], false);
    assert!(
        check
            .findings
            .iter()
            .any(|f| f.code == "v1_manifest_paths")
    );
}
