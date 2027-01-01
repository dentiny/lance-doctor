//! Offline integration tests for [`lance_doctor::BasePathDoctor`].

mod common;

use std::path::Path;
use std::sync::Arc;

use lance::dataset::WriteMode;
use lance_table::format::BasePath;
use lance_doctor::BasePathDoctor;
use tempfile::TempDir;

use common::{TestDataset, sample_batch};

#[tokio::test]
async fn detects_unused_base_paths_and_dangling_zero_copy_files() {
    let source_fixture = TestDataset::new("source.lance");
    source_fixture
        .write(sample_batch(0, 5), WriteMode::Create)
        .await;
    let mut source = source_fixture
        .write(sample_batch(5, 5), WriteMode::Append)
        .await;

    let clone_fixture = TestDataset::new("cloned.lance");
    let cloned = source
        .shallow_clone(&clone_fixture.uri, source.version_id(), None)
        .await
        .unwrap();

    // Register an extra unused base path to exercise unused_base_ids detection.
    let unused_dir = TempDir::new().unwrap();
    let cloned = Arc::new(cloned)
        .add_bases(
            vec![BasePath::new(
                99,
                unused_dir.path().to_str().unwrap().to_string(),
                Some("unused".to_string()),
                false,
            )],
            None,
        )
        .await
        .unwrap();

    let healthy = BasePathDoctor::default().check(&cloned).await;
    assert_eq!(healthy.total_base_paths, 2);
    assert!(healthy.missing_base_ids.is_empty());
    assert_eq!(healthy.unused_base_ids, vec![99]);
    assert_eq!(healthy.checked_file_count, 2);
    assert!(healthy.unreachable_files.is_empty());

    // Delete one underlying .lance data file from the source shard to create a dangling ref.
    let victim_fragment = &cloned.manifest().fragments[0];
    let victim_file = victim_fragment.referenced_lance_files().next().unwrap();
    let victim_base_id = victim_file.base_id.expect("shallow clone uses base_id");
    let victim_base_path = &cloned.manifest().base_paths[&victim_base_id].path;
    let on_disk = Path::new(&source_fixture.uri)
        .join("data")
        .join(&victim_file.path);
    std::fs::remove_file(&on_disk).unwrap();

    let broken = BasePathDoctor::default().check(&cloned).await;
    assert_eq!(broken.checked_file_count, 2);
    assert_eq!(broken.unreachable_files.len(), 1);
    assert_eq!(broken.unreachable_files[0].base_id, Some(victim_base_id));
    assert_eq!(
        broken.unreachable_files[0].base_path.as_deref(),
        Some(victim_base_path.as_str())
    );
    assert_eq!(broken.unreachable_files[0].fragment_id, victim_fragment.id);
    assert_eq!(broken.unreachable_files[0].path, victim_file.path);
}
