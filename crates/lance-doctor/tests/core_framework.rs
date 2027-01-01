//! Offline integration tests for the core `lance-doctor` framework and read-only opener.

use std::sync::Arc;

use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field, Schema};
use lance::Dataset;
use lance::dataset::{WriteMode, WriteParams};
use tempfile::TempDir;

use lance_doctor::{CheckStatus, DoctorConfig, DoctorError, REPORT_SCHEMA_VERSION, run_doctor};

fn sample_batch(start_id: i32, count: i32) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("text", DataType::Utf8, false),
    ]));
    let ids = Int32Array::from_iter_values(start_id..(start_id + count));
    let texts =
        StringArray::from_iter_values((start_id..(start_id + count)).map(|i| format!("row-{i}")));
    RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(texts)]).unwrap()
}

async fn write_batch(uri: &str, batch: RecordBatch, mode: WriteMode) -> Dataset {
    let schema = batch.schema();
    let reader = RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema);
    Dataset::write(
        reader,
        uri,
        Some(WriteParams {
            mode,
            ..Default::default()
        }),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn opens_local_dataset_and_summarizes_snapshot() {
    let dir = TempDir::new().unwrap();
    let uri = dir.path().join("sample.lance");
    let uri_str = uri.to_str().unwrap();

    write_batch(uri_str, sample_batch(0, 12), WriteMode::Create).await;

    let report = run_doctor(uri_str, &DoctorConfig::default()).await.unwrap();
    assert_eq!(report.schema_version, REPORT_SCHEMA_VERSION);
    assert_eq!(report.dataset_uri, uri_str);
    assert_eq!(report.branch, "main");
    assert_eq!(report.version, 1);
    assert_eq!(report.overall_status, CheckStatus::Pass);
    assert_eq!(report.snapshot.rows, 12);
    assert_eq!(report.snapshot.fragments, 1);
    assert_eq!(report.snapshot.data_files, 1);
    assert_eq!(report.snapshot.base_paths, 0);
    assert!(report.snapshot.total_data_bytes > 0);

    // `file://` URI resolves to the same local dataset.
    let file_uri = format!("file://{uri_str}");
    let file_report = run_doctor(&file_uri, &DoctorConfig::default())
        .await
        .unwrap();
    assert_eq!(file_report.dataset_uri, uri_str);
    assert_eq!(file_report.snapshot.rows, 12);
}

#[tokio::test]
async fn checks_out_requested_historical_version() {
    let dir = TempDir::new().unwrap();
    let uri = dir.path().join("versioned.lance");
    let uri_str = uri.to_str().unwrap();

    write_batch(uri_str, sample_batch(0, 5), WriteMode::Create).await;
    write_batch(uri_str, sample_batch(5, 7), WriteMode::Append).await;

    let latest = run_doctor(uri_str, &DoctorConfig::default()).await.unwrap();
    assert_eq!(latest.version, 2);
    assert_eq!(latest.snapshot.rows, 12);
    assert_eq!(latest.snapshot.fragments, 2);

    let v1_cfg = DoctorConfig {
        version: Some(1),
        ..Default::default()
    };
    let v1 = run_doctor(uri_str, &v1_cfg).await.unwrap();
    assert_eq!(v1.version, 1);
    assert_eq!(v1.snapshot.rows, 5);
    assert_eq!(v1.snapshot.fragments, 1);
}

#[tokio::test]
async fn reports_typed_errors_for_invalid_or_missing_uri() {
    let err = run_doctor("   ", &DoctorConfig::default())
        .await
        .unwrap_err();
    assert!(matches!(err, DoctorError::InvalidArgument(_)));

    let dir = TempDir::new().unwrap();
    let missing = dir.path().join("does_not_exist.lance");
    let err = run_doctor(missing.to_str().unwrap(), &DoctorConfig::default())
        .await
        .unwrap_err();
    assert!(matches!(err, DoctorError::OpenDataset { .. }));
}
