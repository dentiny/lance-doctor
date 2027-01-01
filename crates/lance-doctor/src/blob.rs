//! Shared helpers for discovering Blob V2 columns and resolving their descriptor arrays.

use std::collections::HashSet;

use arrow_array::{RecordBatch, StructArray, UInt8Array, UInt64Array};
use arrow_schema::DataType;
use lance_core::datatypes::Field;

use crate::error::{DoctorError, Result};

/// Field metadata key configuring the Blob V2 inline threshold in bytes.
pub(crate) const BLOB_INLINE_SIZE_THRESHOLD_META_KEY: &str =
    "lance-encoding:blob-inline-size-threshold";

/// Located Blob V2 column within a dataset schema (top-level or nested inside structs).
#[derive(Debug, Clone)]
pub(crate) struct BlobV2Column {
    /// Dot-separated logical column path (e.g. `"media"` or `"info.blob"`).
    pub(crate) path: String,
    /// Path segments from top-level column down to the Blob V2 field.
    pub(crate) segments: Vec<String>,
    /// Explicit inline threshold configured on field metadata, if present and valid.
    pub(crate) configured_inline_threshold_bytes: Option<u64>,
}

/// Extracted `kind` and `size` descriptor arrays for a Blob V2 column within a batch.
pub(crate) struct BlobDescriptorArrays<'a> {
    pub(crate) descriptor: &'a StructArray,
    pub(crate) kinds: &'a UInt8Array,
    pub(crate) sizes: &'a UInt64Array,
}

/// Collect all Blob V2 fields from `fields` (recursing through `Struct` fields).
#[must_use]
pub(crate) fn collect_blob_v2_columns(fields: &[Field]) -> Vec<BlobV2Column> {
    fn visit(field: &Field, prefix: &mut Vec<String>, out: &mut Vec<BlobV2Column>) {
        prefix.push(field.name.clone());
        if field.is_blob_v2() {
            let configured_inline_threshold_bytes = field
                .metadata
                .get(BLOB_INLINE_SIZE_THRESHOLD_META_KEY)
                .and_then(|v| v.parse::<u64>().ok());
            out.push(BlobV2Column {
                path: prefix.join("."),
                segments: prefix.clone(),
                configured_inline_threshold_bytes,
            });
        } else if matches!(field.data_type(), DataType::Struct(_)) {
            for child in &field.children {
                visit(child, prefix, out);
            }
        }
        prefix.pop();
    }

    let mut out = Vec::new();
    let mut prefix = Vec::new();
    for field in fields {
        visit(field, &mut prefix, &mut out);
    }
    out
}

/// Deduplicate top-level column names required to project all `columns`.
#[must_use]
pub(crate) fn top_level_projection(columns: &[BlobV2Column]) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut projection = Vec::new();
    for col in columns {
        if let Some(top) = col.segments.first()
            && seen.insert(top.as_str())
        {
            projection.push(top.clone());
        }
    }
    projection
}

/// Resolve a Blob V2 column's descriptor struct and its `kind`/`size` child arrays from `batch`.
pub(crate) fn resolve_descriptor_arrays<'a>(
    batch: &'a RecordBatch,
    column: &BlobV2Column,
) -> Result<BlobDescriptorArrays<'a>> {
    let Some((first, rest)) = column.segments.split_first() else {
        return Err(DoctorError::Storage(
            "empty Blob V2 column path".to_string(),
        ));
    };

    let mut descriptor = batch
        .column_by_name(first)
        .ok_or_else(|| DoctorError::Storage(format!("missing projected column `{first}`")))?
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            DoctorError::Storage(format!("expected struct array for column `{first}`"))
        })?;

    for seg in rest {
        descriptor = descriptor
            .column_by_name(seg)
            .ok_or_else(|| {
                DoctorError::Storage(format!(
                    "missing nested field `{seg}` in `{}`",
                    column.path
                ))
            })?
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                DoctorError::Storage(format!(
                    "expected struct array for nested field `{}`",
                    column.path
                ))
            })?;
    }

    let kinds = descriptor
        .column_by_name("kind")
        .and_then(|c| c.as_any().downcast_ref::<UInt8Array>())
        .ok_or_else(|| {
            DoctorError::Storage(format!(
                "Blob V2 descriptor `{}` is missing UInt8 `kind` column",
                column.path
            ))
        })?;
    let sizes = descriptor
        .column_by_name("size")
        .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
        .ok_or_else(|| {
            DoctorError::Storage(format!(
                "Blob V2 descriptor `{}` is missing UInt64 `size` column",
                column.path
            ))
        })?;

    Ok(BlobDescriptorArrays {
        descriptor,
        kinds,
        sizes,
    })
}
