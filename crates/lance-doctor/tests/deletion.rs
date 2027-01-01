//! Offline integration tests for [`lance_doctor::DeletionDoctor`].

mod common;

use lance::dataset::WriteMode;
use lance_doctor::{DeletionDoctor, DoctorError};

use common::{TestDataset, sample_batch};

#[tokio::test]
async fn clean_dataset_reports_no_errors() {
    let fixture = TestDataset::new("deletion_clean.lance");
    let dataset = fixture.write(sample_batch(0, 100), WriteMode::Create).await;

    let report = DeletionDoctor::default().check(&dataset).await.unwrap();
    assert_eq!(report.max_deleted_percent, 30);
    assert_eq!(report.total_file_count, 1);
    assert!(report.exceeded_files.is_empty());
    assert!(!report.has_errors());
}

#[tokio::test]
async fn flags_data_files_at_or_above_30_percent_boundary() {
    let fixture = TestDataset::new("deletion_boundary.lance");
    let mut dataset = fixture.write(sample_batch(0, 100), WriteMode::Create).await;

    // 29/100 = 29% (< 30%): should NOT report an error.
    dataset.delete("id < 29").await.unwrap();
    let below = DeletionDoctor::default().check(&dataset).await.unwrap();
    assert_eq!(below.total_file_count, 1);
    assert!(below.exceeded_files.is_empty());
    assert!(!below.has_errors());

    // Delete 1 more row -> 30/100 = exactly 30% (>= 30%): MUST report an error.
    dataset.delete("id = 29").await.unwrap();
    let at_threshold = DeletionDoctor::default().check(&dataset).await.unwrap();
    assert_eq!(at_threshold.total_file_count, 1);
    assert!(at_threshold.has_errors());
    assert_eq!(at_threshold.exceeded_files.len(), 1);

    let file = &at_threshold.exceeded_files[0];
    assert_eq!(file.fragment_id, 0);
    assert_eq!(file.physical_rows, 100);
    assert_eq!(file.deleted_rows, 30);
    assert_eq!(file.deleted_percent, 30);
    assert!(file.error.contains("30.0%"));
    assert!(file.error.contains("30/100"));
    assert!(file.error.contains(">= 30%"));
}

#[tokio::test]
async fn multi_fragment_reports_only_files_reaching_threshold() {
    let fixture = TestDataset::new("deletion_multi_fragment.lance");
    fixture.write(sample_batch(0, 100), WriteMode::Create).await;
    fixture
        .write(sample_batch(100, 100), WriteMode::Append)
        .await;
    let mut dataset = fixture
        .write(sample_batch(200, 100), WriteMode::Append)
        .await;

    // Fragment 0 (ids 0..100): delete 10% -> healthy.
    // Fragment 1 (ids 100..200): delete 35% -> error.
    // Fragment 2 (ids 200..300): delete 60% -> error.
    dataset
        .delete("(id >= 0 AND id < 10) OR (id >= 100 AND id < 135) OR (id >= 200 AND id < 260)")
        .await
        .unwrap();

    let report = DeletionDoctor::default().check(&dataset).await.unwrap();
    assert_eq!(report.total_file_count, 3);
    assert!(report.has_errors());
    assert_eq!(report.exceeded_files.len(), 2);

    assert_eq!(report.exceeded_files[0].fragment_id, 1);
    assert_eq!(report.exceeded_files[0].deleted_rows, 35);
    assert_eq!(report.exceeded_files[0].physical_rows, 100);
    assert_eq!(report.exceeded_files[0].deleted_percent, 35);

    assert_eq!(report.exceeded_files[1].fragment_id, 2);
    assert_eq!(report.exceeded_files[1].deleted_rows, 60);
    assert_eq!(report.exceeded_files[1].physical_rows, 100);
    assert_eq!(report.exceeded_files[1].deleted_percent, 60);

    // Raising threshold to 50% only flags fragment 2 (60%).
    let relaxed = DeletionDoctor::new(50).check(&dataset).await.unwrap();
    assert_eq!(relaxed.exceeded_files.len(), 1);
    assert_eq!(relaxed.exceeded_files[0].fragment_id, 2);

    // Threshold 0% flags any fragment with deleted_rows > 0 (all 3 fragments here).
    let strict = DeletionDoctor::new(0).check(&dataset).await.unwrap();
    assert_eq!(strict.exceeded_files.len(), 3);
}

#[tokio::test]
async fn rejects_invalid_threshold_above_100() {
    let fixture = TestDataset::new("deletion_invalid.lance");
    let dataset = fixture.write(sample_batch(0, 10), WriteMode::Create).await;

    let err = DeletionDoctor::new(101).check(&dataset).await.unwrap_err();
    assert!(matches!(err, DoctorError::InvalidArgument(_)));
}
