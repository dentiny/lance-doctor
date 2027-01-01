//! Offline integration tests for [`lance_doctor::FileSizeDoctor`].

use std::sync::Arc;

use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field, Schema};
use lance::Dataset;
use lance::dataset::{WriteMode, WriteParams};
use tempfile::TempDir;

use lance_doctor::{DoctorError, FileSizeDoctor, FileSizeReport};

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
async fn counts_total_and_tiny_files_against_threshold() {
    let dir = TempDir::new().unwrap();
    let uri = dir.path().join("file_size.lance");
    let uri_str = uri.to_str().unwrap();

    write_batch(uri_str, sample_batch(0, 5, 16), WriteMode::Create).await;
    write_batch(uri_str, sample_batch(100, 200, 256), WriteMode::Append).await;
    let dataset = write_batch(uri_str, sample_batch(1000, 2000, 512), WriteMode::Append).await;

    let mut sizes: Vec<u64> = dataset
        .manifest()
        .fragments
        .iter()
        .flat_map(|f| f.referenced_lance_files())
        .map(|f| f.file_size_bytes.get().unwrap().get())
        .collect();
    sizes.sort_unstable();
    assert_eq!(sizes.len(), 3);
    assert!(sizes[0] < sizes[1] && sizes[1] < sizes[2]);

    // Threshold between sizes[0] and sizes[1] -> 1 tiny file out of 3.
    let threshold = sizes[0] + 1;
    let doctor = FileSizeDoctor::new(threshold);
    let report = doctor.check(&dataset).await.unwrap();
    assert_eq!(
        report,
        FileSizeReport {
            total_file_count: 3,
            tiny_file_count: 1,
            tiny_file_threshold_bytes: threshold,
        }
    );

    // Threshold below all files -> 0 tiny files.
    let report_none = FileSizeDoctor::new(1).check(&dataset).await.unwrap();
    assert_eq!(report_none.total_file_count, 3);
    assert_eq!(report_none.tiny_file_count, 0);

    // Threshold above all files -> all 3 files counted as tiny.
    let report_all = FileSizeDoctor::new(sizes[2] + 1)
        .check(&dataset)
        .await
        .unwrap();
    assert_eq!(report_all.total_file_count, 3);
    assert_eq!(report_all.tiny_file_count, 3);
}

#[tokio::test]
async fn rejects_zero_head_concurrency() {
    let dir = TempDir::new().unwrap();
    let uri = dir.path().join("bad_cfg.lance");
    let uri_str = uri.to_str().unwrap();

    let dataset = write_batch(uri_str, sample_batch(0, 4, 8), WriteMode::Create).await;
    let doctor = FileSizeDoctor {
        head_concurrency: 0,
        ..FileSizeDoctor::default()
    };

    assert!(matches!(
        doctor.check(&dataset).await,
        Err(DoctorError::InvalidArgument(_))
    ));
}
