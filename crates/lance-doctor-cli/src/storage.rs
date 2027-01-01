//! Read-only dataset opening for local paths, `file://`, and `s3://` via OpenDAL.

use std::sync::Arc;

use anyhow::{Context, Result, bail};
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::session::Session;
use lance_io::object_store::{
    DEFAULT_DOWNLOAD_RETRY_COUNT, ObjectStore, ObjectStoreParams, ObjectStoreProvider,
};
use object_store_opendal::OpendalStore;
use opendal::{Operator, services};
use url::Url;

#[derive(Debug)]
struct S3Provider(Arc<OpendalStore>);

#[async_trait::async_trait]
impl ObjectStoreProvider for S3Provider {
    async fn new_store(
        &self,
        location: Url,
        params: &ObjectStoreParams,
    ) -> lance_core::Result<ObjectStore> {
        Ok(ObjectStore::new(
            self.0.clone(),
            location,
            params.block_size,
            None,
            false,
            false,
            1,
            DEFAULT_DOWNLOAD_RETRY_COUNT,
            None,
        ))
    }
}

/// Open a Lance dataset strictly for read-only inspection.
///
/// Supports local paths, `file://` URIs, and `s3://bucket/prefix` URIs backed by
/// OpenDAL (reading endpoint, region, and credentials from `AWS_*` environment variables).
pub async fn open_dataset(source: &str, branch: &str, version: Option<u64>) -> Result<Dataset> {
    let builder = dataset_builder(source)?;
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

fn dataset_builder(source: &str) -> Result<DatasetBuilder> {
    if !source.contains("://") {
        let path = std::fs::canonicalize(source)
            .with_context(|| format!("cannot resolve local dataset `{source}`"))?;
        let uri = path
            .to_str()
            .context("dataset path is not valid UTF-8")?
            .to_owned();
        return Ok(DatasetBuilder::from_uri(&uri));
    }

    let uri = Url::parse(source).with_context(|| format!("invalid dataset URI `{source}`"))?;
    if uri.scheme() == "file" {
        let path = uri
            .to_file_path()
            .map_err(|()| anyhow::anyhow!("invalid `file://` dataset URI `{source}`"))?;
        let local = path.to_str().context("dataset path is not valid UTF-8")?;
        return dataset_builder(local);
    }

    if uri.scheme() != "s3" {
        bail!(
            "unsupported dataset scheme `{}`; expected a local path, `file://`, or `s3://`",
            uri.scheme()
        );
    }

    let bucket = uri
        .host_str()
        .context("`s3://` dataset URI must include a bucket name")?;
    opendal::install_default();
    let operator = Operator::new(services::S3::default().bucket(bucket))?;
    let session = Arc::new(Session::default());
    session.store_registry().insert(
        "s3",
        Arc::new(S3Provider(Arc::new(OpendalStore::new(operator)))),
    );
    Ok(DatasetBuilder::from_uri(source).with_session(session))
}
