//! Shared offline test fixtures for `lance-doctor` integration tests.
#![allow(dead_code)]

use std::sync::Arc;

use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field, Schema};
use lance::Dataset;
use lance::dataset::{WriteMode, WriteParams};
use tempfile::TempDir;

/// Temporary directory-backed Lance dataset fixture.
pub struct TestDataset {
    _dir: TempDir,
    /// Local path URI for the dataset.
    pub uri: String,
}

impl TestDataset {
    /// Create a fresh temporary dataset path with the given table directory name.
    #[must_use]
    pub fn new(name: &str) -> Self {
        let dir = TempDir::new().unwrap();
        let uri = dir.path().join(name).to_str().unwrap().to_string();
        Self { _dir: dir, uri }
    }

    /// Write a [`RecordBatch`] using the given [`WriteMode`].
    pub async fn write(&self, batch: RecordBatch, mode: WriteMode) -> Dataset {
        self.write_with_params(
            batch,
            WriteParams {
                mode,
                ..Default::default()
            },
        )
        .await
    }

    /// Write a [`RecordBatch`] using explicit [`WriteParams`].
    pub async fn write_with_params(&self, batch: RecordBatch, params: WriteParams) -> Dataset {
        let schema = batch.schema();
        let reader = RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema);
        Dataset::write(reader, &self.uri, Some(params))
            .await
            .unwrap()
    }
}

/// Build a small two-column (`id: Int32`, `text: Utf8`) sample batch.
#[must_use]
pub fn sample_batch(start_id: i32, count: i32) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("text", DataType::Utf8, false),
    ]));
    let ids = Int32Array::from_iter_values(start_id..(start_id + count));
    let texts =
        StringArray::from_iter_values((start_id..(start_id + count)).map(|i| format!("row-{i}")));
    RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(texts)]).unwrap()
}

/// Build a two-column (`id: Int32`, `payload: Utf8`) batch with controllable per-row payload size.
#[must_use]
pub fn sample_batch_with_payload(start_id: i32, count: i32, payload_len: usize) -> RecordBatch {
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
