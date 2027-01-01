//! Offline integration tests for the `fragment_sizes` diagnostic check.

use std::sync::Arc;

use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field, Schema};
use lance::Dataset;
use lance::dataset::{WriteMode, WriteParams};
use tempfile::TempDir;

use lance_doctor::{DoctorConfig, DoctorError, run_doctor};

fn sample_batch(start_id: i32, count: i32, payload_len: usize) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let ids = Int32Array::from_iter_values(start_id..(start_id + count));
    let filler = "x".repeat(payload_len);
    let payloads = StringArray::from_iter_values(
        (start_id..(start_id + count)).map(|i| format!("{i}-{filler}")),
    );
    RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(payloads)]).unwrap()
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
async fn counts_files_below_target_and_tiny_thresholds() {
    let dir = TempDir::new().unwrap();
    let uri = dir.path().join("mixed_sizes.lance");
    let uri_str = uri.to_str().unwrap();

    // Fragment 0: tiny file (a few KiB)
    write_batch(uri_str, sample_batch(0, 5, 16), WriteMode::Create).await;
    // Fragment 1: medium file (tens of KiB)
    write_batch(uri_str, sample_batch(100, 200, 256), WriteMode::Append).await;
    // Fragment 2: larger file (hundreds of KiB)
    let dataset = write_batch(uri_str, sample_batch(1000, 2000, 512), WriteMode::Append).await;

    let file_sizes: Vec<u64> = dataset
        .manifest()
        .fragments
        .iter()
        .flat_map(|f| f.referenced_lance_files())
        .map(|f| f.file_size_bytes.get().unwrap().get())
        .collect();
    assert_eq!(file_sizes.len(), 3);
    let mut sorted = file_sizes;
    sorted.sort_unstable();
    let smallest = sorted[0];
    let middle = sorted[1];
    let largest = sorted[2];
    assert!(smallest < middle && middle < largest);

    // Choose thresholds right between the three files:
    // - tiny threshold between smallest and middle -> 1 tiny file
    // - target threshold between middle and largest -> 2 files below target
    let config = DoctorConfig {
        small_file_warn_bytes: smallest + 1,
        target_file_size_bytes: middle + 1,
        ..Default::default()
    };

    let report = run_doctor(&dataset, &config).await.unwrap();
    let fs = &report.fragment_sizes;
    assert_eq!(fs.fragment_count, 3);
    assert_eq!(fs.data_file_count, 3);
    assert_eq!(fs.empty_fragment_count, 0);
    assert_eq!(fs.total_data_bytes, smallest + middle + largest);
    assert_eq!(fs.below_target_count, 2);
    assert!((fs.below_target_ratio - (2.0 / 3.0)).abs() < 1e-9);
    assert_eq!(fs.tiny_file_count, 1);
    assert!((fs.tiny_file_ratio - (1.0 / 3.0)).abs() < 1e-9);
    assert_eq!(fs.head_fallback_count, 0);
}

#[tokio::test]
async fn all_files_above_target_reports_zero_violations() {
    let dir = TempDir::new().unwrap();
    let uri = dir.path().join("healthy_sizes.lance");
    let uri_str = uri.to_str().unwrap();

    let dataset = write_batch(uri_str, sample_batch(0, 50, 64), WriteMode::Create).await;

    let config = DoctorConfig {
        small_file_warn_bytes: 1,
        target_file_size_bytes: 1,
        ..Default::default()
    };

    let report = run_doctor(&dataset, &config).await.unwrap();
    let fs = &report.fragment_sizes;
    assert_eq!(fs.data_file_count, 1);
    assert_eq!(fs.below_target_count, 0);
    assert_eq!(fs.tiny_file_count, 0);
    assert!((fs.below_target_ratio - 0.0).abs() < 1e-9);
    assert!((fs.tiny_file_ratio - 0.0).abs() < 1e-9);
}

#[tokio::test]
async fn rejects_invalid_threshold_configuration() {
    let dir = TempDir::new().unwrap();
    let uri = dir.path().join("config_err.lance");
    let uri_str = uri.to_str().unwrap();

    let dataset = write_batch(uri_str, sample_batch(0, 4, 8), WriteMode::Create).await;

    let bad_concurrency = DoctorConfig {
        head_concurrency: 0,
        ..Default::default()
    };
    assert!(matches!(
        run_doctor(&dataset, &bad_concurrency).await,
        Err(DoctorError::InvalidArgument(_))
    ));

    let bad_order = DoctorConfig {
        target_file_size_bytes: 100,
        small_file_warn_bytes: 200,
        ..Default::default()
    };
    assert!(matches!(
        run_doctor(&dataset, &bad_order).await,
        Err(DoctorError::InvalidArgument(_))
    ));
}
