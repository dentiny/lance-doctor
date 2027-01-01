//! Offline integration tests for [`lance_doctor::CompressionDoctor`].

mod common;

use lance::dataset::WriteParams;
use lance_file::version::LanceFileVersion;
use lance_doctor::CompressionDoctor;

use common::{TestDataset, sample_batch_with_payload};

#[tokio::test]
async fn reports_columns_meeting_savings_percent_threshold() {
    let fixture = TestDataset::new("compressible.lance");
    let dataset = fixture
        .write_with_params(
            sample_batch_with_payload(0, 512, 256),
            WriteParams {
                data_storage_version: Some(LanceFileVersion::V2_2),
                ..Default::default()
            },
        )
        .await;

    let report = CompressionDoctor::default().check(&dataset).await.unwrap();
    assert_eq!(report.min_savings_percent, 10);
    let payload_opportunity = report
        .optimizable_columns
        .iter()
        .find(|col| col.column == "payload")
        .expect("expected compressible `payload` column to exceed 10% savings");
    assert!(payload_opportunity.savings_percent >= 10);
    assert!(payload_opportunity.savings_bytes > 0);
    assert!(!payload_opportunity.recommended_plan.is_empty());

    // Raising the threshold to 100% filters out the opportunity.
    let strict_report = CompressionDoctor::new(100).check(&dataset).await.unwrap();
    assert!(strict_report.optimizable_columns.is_empty());
}
