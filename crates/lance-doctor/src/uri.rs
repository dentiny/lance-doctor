//! URI normalization and read-only Lance dataset opening.

use std::collections::HashMap;

use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use url::Url;

use crate::error::{DoctorError, Result};

/// Normalized dataset URI plus optional metadata extracted from the input URI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NormalizedUri {
    /// Original URI supplied by the caller.
    pub original: String,
    /// Normalized URI passed to Lance (e.g. `oci://bucket@ns/key` -> `s3://bucket/key`).
    pub normalized: String,
    /// OCI Object Storage namespace extracted from `oci://bucket@namespace/key`, if present.
    pub oci_namespace: Option<String>,
}

/// Normalize a user-provided dataset URI for Lance.
///
/// Supported forms:
/// - Local filesystem paths (`/path/to/table.lance`, `./table.lance`)
/// - `file:///path/to/table.lance`
/// - `s3://bucket/prefix/table.lance`
/// - `oci://bucket@namespace/prefix/table.lance` -> `s3://bucket/prefix/table.lance`
/// - Other standard URI schemes (`gs://`, `az://`, etc.) passed through unchanged.
pub fn normalize_dataset_uri(input: &str) -> Result<NormalizedUri> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(DoctorError::InvalidArgument(
            "dataset URI must not be empty".to_string(),
        ));
    }

    if let Some(rest) = trimmed.strip_prefix("oci://") {
        return normalize_oci_uri(trimmed, rest);
    }

    if trimmed.contains("://") {
        // Validate syntax for explicit URI schemes.
        let parsed = Url::parse(trimmed).map_err(|err| {
            DoctorError::InvalidArgument(format!("invalid dataset URI `{trimmed}`: {err}"))
        })?;
        if parsed.scheme() == "file" {
            let path = parsed.to_file_path().map_err(|()| {
                DoctorError::InvalidArgument(format!(
                    "invalid `file://` dataset URI `{trimmed}`"
                ))
            })?;
            return Ok(NormalizedUri {
                original: trimmed.to_string(),
                normalized: path.to_string_lossy().into_owned(),
                oci_namespace: None,
            });
        }
    }

    Ok(NormalizedUri {
        original: trimmed.to_string(),
        normalized: trimmed.to_string(),
        oci_namespace: None,
    })
}

fn normalize_oci_uri(original: &str, without_scheme: &str) -> Result<NormalizedUri> {
    let (authority, key_path) = match without_scheme.split_once('/') {
        Some((auth, path)) => (auth, path),
        None => (without_scheme, ""),
    };

    if authority.is_empty() {
        return Err(DoctorError::InvalidArgument(format!(
            "invalid OCI URI `{original}`: missing bucket name"
        )));
    }

    let (bucket, namespace) = match authority.split_once('@') {
        Some((b, ns)) => {
            if b.is_empty() || ns.is_empty() {
                return Err(DoctorError::InvalidArgument(format!(
                    "invalid OCI URI `{original}`: expected `oci://<bucket>@<namespace>/<key>`"
                )));
            }
            (b, Some(ns.to_string()))
        }
        None => (authority, None),
    };

    let normalized = if key_path.is_empty() {
        format!("s3://{bucket}")
    } else {
        format!("s3://{bucket}/{key_path}")
    };

    Ok(NormalizedUri {
        original: original.to_string(),
        normalized,
        oci_namespace: namespace,
    })
}

/// Open a Lance dataset strictly for read-only inspection.
///
/// This function never performs any write, commit, or cleanup operation.
pub async fn open_dataset_readonly(
    uri: &NormalizedUri,
    branch: Option<&str>,
    version: Option<u64>,
    storage_options: &HashMap<String, String>,
) -> Result<Dataset> {
    let mut builder = DatasetBuilder::from_uri(&uri.normalized);

    let effective_branch = branch.map(str::trim).filter(|b| !b.is_empty() && *b != "main");
    if let Some(branch_name) = effective_branch {
        builder = builder.with_branch(branch_name, version);
    } else if let Some(ver) = version {
        builder = builder.with_version(ver);
    }

    if !storage_options.is_empty() {
        builder = builder.with_storage_options(storage_options.clone());
    }

    builder.load().await.map_err(|source| DoctorError::OpenDataset {
        uri: uri.normalized.clone(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_oci_uri_with_namespace() {
        let res = normalize_dataset_uri(
            "oci://pretrain-dataset@axnzj5nsewcd/namespaces/v1/table.lance",
        )
        .unwrap();
        assert_eq!(
            res.normalized,
            "s3://pretrain-dataset/namespaces/v1/table.lance"
        );
        assert_eq!(res.oci_namespace.as_deref(), Some("axnzj5nsewcd"));
    }

    #[test]
    fn normalizes_oci_uri_without_namespace() {
        let res = normalize_dataset_uri("oci://my-bucket/path/to/table.lance").unwrap();
        assert_eq!(res.normalized, "s3://my-bucket/path/to/table.lance");
        assert_eq!(res.oci_namespace, None);
    }

    #[test]
    fn rejects_malformed_oci_uri() {
        assert!(normalize_dataset_uri("oci://").is_err());
        assert!(normalize_dataset_uri("oci://@ns/key").is_err());
        assert!(normalize_dataset_uri("oci://bucket@/key").is_err());
    }

    #[test]
    fn normalizes_file_uri_and_local_paths() {
        let res = normalize_dataset_uri("file:///tmp/my_table.lance").unwrap();
        assert_eq!(res.normalized, "/tmp/my_table.lance");

        let local = normalize_dataset_uri("./data/table.lance").unwrap();
        assert_eq!(local.normalized, "./data/table.lance");

        let s3 = normalize_dataset_uri("s3://bucket/prefix/table.lance").unwrap();
        assert_eq!(s3.normalized, "s3://bucket/prefix/table.lance");
    }

    #[test]
    fn rejects_empty_uri() {
        assert!(normalize_dataset_uri("   ").is_err());
    }
}
