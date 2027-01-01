//! Read-only dataset opening via Lance's built-in storage backends.

use anyhow::{Context, Result};
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;

/// Open a Lance dataset strictly for read-only inspection.
pub async fn open_dataset(source: &str, branch: &str, version: Option<u64>) -> Result<Dataset> {
    let builder = DatasetBuilder::from_uri(source);
    let effective_branch = branch.trim();
    let builder = if !effective_branch.is_empty() && effective_branch != "main" {
        builder.with_branch(effective_branch, version)
    } else if let Some(ver) = version {
        builder.with_version(ver)
    } else {
        builder
    };

    builder
        .load()
        .await
        .with_context(|| format!("failed to open Lance dataset `{source}`"))
}
