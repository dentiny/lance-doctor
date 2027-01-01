//! Offline integration tests for [`lance_doctor::BlobInlineDoctor`].

mod common;

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use lance::blob::{BlobArrayBuilder, blob_field};
use lance::dataset::{WriteMode, WriteParams};
use lance_file::version::LanceFileVersion;

use lance_doctor::{BlobInlineDoctor, doctors::blob_inline::DEFAULT_BLOB_INLINE_THRESHOLD_BYTES};

use common::{TestDataset, sample_batch};

const BLOB_INLINE_THRESHOLD_KEY: &str = "lance-encoding:blob-inline-size-threshold";

fn blob_batch(payloads: &[&[u8]], configured_inline_threshold: Option<u64>) -> RecordBatch {
    let mut builder = BlobArrayBuilder::new(payloads.len());
    for payload in payloads {
        builder.push_bytes(*payload).unwrap();
    }

    let mut field = blob_field("media", true);
    if let Some(threshold) = configured_inline_threshold {
        let mut metadata = field.metadata().clone();
        metadata.insert(BLOB_INLINE_THRESHOLD_KEY.to_string(), threshold.to_string());
        field = field.with_metadata(metadata);
    }

    let schema = Arc::new(Schema::new(vec![field]));
    RecordBatch::try_new(schema, vec![Arc::new(builder.finish().unwrap())]).unwrap()
}

#[tokio::test]
async fn default_lance_2_3_inline_blobs_report_zero_undersized_out_of_line() {
    let fixture = TestDataset::new("blob_default.lance");
    let small = vec![0xAA_u8; 4 * 1024];
    let large = vec![0xBB_u8; 80 * 1024];

    fixture
        .write_with_params(
            blob_batch(&[&small, &large], None),
            WriteParams {
                mode: WriteMode::Create,
                data_storage_version: Some(LanceFileVersion::V2_3),
                ..Default::default()
            },
        )
        .await;
    let dataset = fixture
        .write_with_params(
            blob_batch(&[&small, &large], None),
            WriteParams {
                mode: WriteMode::Append,
                data_storage_version: Some(LanceFileVersion::V2_3),
                ..Default::default()
            },
        )
        .await;

    let report = BlobInlineDoctor::default().check(&dataset).await.unwrap();
    assert_eq!(
        report.inline_threshold_bytes,
        DEFAULT_BLOB_INLINE_THRESHOLD_BYTES
    );
    assert_eq!(report.columns.len(), 1);
    assert_eq!(report.columns[0].column, "media");
    assert_eq!(report.columns[0].configured_threshold_bytes, None);
    assert_eq!(report.columns[0].sampled_blob_count, 4);
    assert_eq!(report.columns[0].undersized_out_of_line_count, 0);
}

#[tokio::test]
async fn detects_undersized_out_of_line_blobs_and_respects_per_fragment_sample_limit() {
    let fixture = TestDataset::new("blob_non_inline.lance");
    let small = vec![0xCC_u8; 1024];

    // Setting inline threshold to 0 forces small 1 KiB blobs out-of-line.
    fixture
        .write_with_params(
            blob_batch(&[&small, &small, &small], Some(0)),
            WriteParams {
                mode: WriteMode::Create,
                data_storage_version: Some(LanceFileVersion::V2_3),
                ..Default::default()
            },
        )
        .await;
    let dataset = fixture
        .write_with_params(
            blob_batch(&[&small, &small, &small], Some(0)),
            WriteParams {
                mode: WriteMode::Append,
                data_storage_version: Some(LanceFileVersion::V2_3),
                ..Default::default()
            },
        )
        .await;

    let full = BlobInlineDoctor::default().check(&dataset).await.unwrap();
    assert_eq!(full.columns.len(), 1);
    assert_eq!(full.columns[0].configured_threshold_bytes, Some(0));
    assert_eq!(full.columns[0].sampled_blob_count, 6);
    assert_eq!(full.columns[0].undersized_out_of_line_count, 6);

    // Sampling 2 rows per fragment across 2 fragments inspects 4 blobs total.
    let sampled = BlobInlineDoctor {
        sample_rows_per_fragment: 2,
        ..BlobInlineDoctor::default()
    }
    .check(&dataset)
    .await
    .unwrap();
    assert_eq!(sampled.sample_rows_per_fragment, 2);
    assert_eq!(sampled.columns[0].sampled_blob_count, 4);
    assert_eq!(sampled.columns[0].undersized_out_of_line_count, 4);
}

#[tokio::test]
async fn scalar_dataset_without_blob_columns_returns_empty_report() {
    let fixture = TestDataset::new("no_blobs.lance");
    let dataset = fixture.write(sample_batch(0, 8), WriteMode::Create).await;

    let report = BlobInlineDoctor::default().check(&dataset).await.unwrap();
    assert!(report.columns.is_empty());
}
