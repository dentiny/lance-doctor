//! Offline integration tests for [`lance_doctor::FileSizeDoctor`].

mod common;

use lance::dataset::WriteMode;
use lance_doctor::{DoctorError, FileSizeDoctor, FileSizeReport};

use common::{TestDataset, sample_batch_with_payload};

#[tokio::test]
async fn counts_total_and_tiny_files_against_threshold() {
    let fixture = TestDataset::new("file_size.lance");
    fixture
        .write(sample_batch_with_payload(0, 5, 16), WriteMode::Create)
        .await;
    fixture
        .write(sample_batch_with_payload(100, 200, 256), WriteMode::Append)
        .await;
    let dataset = fixture
        .write(sample_batch_with_payload(1000, 2000, 512), WriteMode::Append)
        .await;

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
    let fixture = TestDataset::new("bad_cfg.lance");
    let dataset = fixture
        .write(sample_batch_with_payload(0, 4, 8), WriteMode::Create)
        .await;

    let doctor = FileSizeDoctor {
        head_concurrency: 0,
        ..FileSizeDoctor::default()
    };

    assert!(matches!(
        doctor.check(&dataset).await,
        Err(DoctorError::InvalidArgument(_))
    ));
}
