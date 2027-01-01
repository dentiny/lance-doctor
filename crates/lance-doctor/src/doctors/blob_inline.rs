//! Blob inline threshold doctor checking that small Blob V2 payloads are inlined
//! according to Lance 2.3 defaults (`64 KiB`).

use std::collections::HashSet;

use arrow_array::{Array, RecordBatch, StructArray, UInt8Array, UInt64Array};
use arrow_schema::DataType;
use futures::{StreamExt, TryStreamExt, stream};
use lance::Dataset;
use lance_core::datatypes::{BlobKind, Field};
use lance_table::format::Fragment;
use serde::{Deserialize, Serialize};

use crate::error::{DoctorError, Result};

/// Lance 2.3 default Blob V2 inline threshold (`64 KiB`).
pub const DEFAULT_BLOB_INLINE_THRESHOLD_BYTES: u64 = 64 * 1024;

/// Default number of rows sampled per fragment when inspecting Blob V2 descriptors.
pub const DEFAULT_SAMPLE_ROWS_PER_FRAGMENT: usize = 256;

/// Default concurrency limit for per-fragment descriptor scans.
pub const DEFAULT_CONCURRENCY: usize = 256;

const BLOB_INLINE_SIZE_THRESHOLD_META_KEY: &str = "lance-encoding:blob-inline-size-threshold";

/// Doctor that samples Blob V2 descriptors per fragment and detects small blobs
/// (`size <= inline_threshold_bytes`) that were stored out-of-line instead of inline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlobInlineDoctor {
    /// Expected inline threshold in bytes (default: Lance 2.3 `64 KiB`).
    pub inline_threshold_bytes: u64,
    /// Maximum rows sampled from each fragment (default: `256`).
    pub sample_rows_per_fragment: usize,
    /// Maximum number of fragments scanned concurrently (default: `256`).
    pub concurrency: usize,
}

impl Default for BlobInlineDoctor {
    fn default() -> Self {
        Self::new(DEFAULT_BLOB_INLINE_THRESHOLD_BYTES)
    }
}

impl BlobInlineDoctor {
    /// Create a new [`BlobInlineDoctor`] with the given inline threshold in bytes.
    #[must_use]
    pub const fn new(inline_threshold_bytes: u64) -> Self {
        Self {
            inline_threshold_bytes,
            sample_rows_per_fragment: DEFAULT_SAMPLE_ROWS_PER_FRAGMENT,
            concurrency: DEFAULT_CONCURRENCY,
        }
    }

    /// Inspect all Blob V2 columns in `dataset` by sampling descriptor metadata per fragment.
    ///
    /// Scans only lightweight Blob V2 descriptor structs (`kind`, `size`, ...) without
    /// downloading external blob payloads.
    pub async fn check(&self, dataset: &Dataset) -> Result<BlobInlineReport> {
        let targets = collect_blob_v2_targets(&dataset.schema().fields);
        if targets.is_empty() {
            return Ok(BlobInlineReport {
                inline_threshold_bytes: self.inline_threshold_bytes,
                sample_rows_per_fragment: self.sample_rows_per_fragment,
                columns: Vec::new(),
            });
        }

        let mut totals = vec![ColumnCounts::default(); targets.len()];

        if self.sample_rows_per_fragment > 0 {
            let projection = unique_top_level_columns(&targets);
            let limit = i64::try_from(self.sample_rows_per_fragment).unwrap_or(i64::MAX);
            let fragments: Vec<Fragment> = dataset.manifest().fragments.iter().cloned().collect();
            let targets_ref = &targets;
            let projection_ref = &projection;
            let threshold = self.inline_threshold_bytes;

            let mut fragment_scans = stream::iter(fragments)
                .map(|fragment| async move {
                    scan_fragment_descriptors(
                        dataset,
                        fragment,
                        projection_ref,
                        targets_ref,
                        limit,
                        threshold,
                    )
                    .await
                })
                .buffer_unordered(self.concurrency.max(1));

            while let Some(counts) = fragment_scans.next().await {
                let per_col = counts?;
                for (acc, delta) in totals.iter_mut().zip(per_col) {
                    acc.sampled_blob_count = acc
                        .sampled_blob_count
                        .saturating_add(delta.sampled_blob_count);
                    acc.undersized_out_of_line_count = acc
                        .undersized_out_of_line_count
                        .saturating_add(delta.undersized_out_of_line_count);
                }
            }
        }

        let columns = targets
            .into_iter()
            .zip(totals)
            .map(|(target, counts)| BlobInlineColumnReport {
                column: target.column_path,
                configured_threshold_bytes: target.configured_threshold_bytes,
                sampled_blob_count: counts.sampled_blob_count,
                undersized_out_of_line_count: counts.undersized_out_of_line_count,
            })
            .collect();

        Ok(BlobInlineReport {
            inline_threshold_bytes: self.inline_threshold_bytes,
            sample_rows_per_fragment: self.sample_rows_per_fragment,
            columns,
        })
    }
}

/// Report returned by [`BlobInlineDoctor::check`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobInlineReport {
    /// Expected inline threshold in bytes evaluated against.
    pub inline_threshold_bytes: u64,
    /// Per-fragment row sample limit used for descriptor inspection.
    pub sample_rows_per_fragment: usize,
    /// Per-column Blob V2 inline diagnostics (empty when the dataset has no Blob V2 columns).
    pub columns: Vec<BlobInlineColumnReport>,
}

/// Per-column Blob V2 inline diagnostics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobInlineColumnReport {
    /// Logical column path (dot-separated for nested struct fields).
    pub column: String,
    /// Threshold explicitly set in field metadata (`lance-encoding:blob-inline-size-threshold`), if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub configured_threshold_bytes: Option<u64>,
    /// Total non-null Blob V2 descriptors sampled across fragments.
    pub sampled_blob_count: u64,
    /// Sampled blobs with `size <= inline_threshold_bytes` stored out-of-line (`kind != Inline`).
    pub undersized_out_of_line_count: u64,
}

#[derive(Debug, Clone)]
struct BlobV2Target {
    column_path: String,
    segments: Vec<String>,
    configured_threshold_bytes: Option<u64>,
}

#[derive(Debug, Default, Clone, Copy)]
struct ColumnCounts {
    sampled_blob_count: u64,
    undersized_out_of_line_count: u64,
}

fn collect_blob_v2_targets(fields: &[Field]) -> Vec<BlobV2Target> {
    fn visit(field: &Field, prefix: &mut Vec<String>, out: &mut Vec<BlobV2Target>) {
        prefix.push(field.name.clone());
        if field.is_blob_v2() {
            let configured_threshold_bytes = field
                .metadata
                .get(BLOB_INLINE_SIZE_THRESHOLD_META_KEY)
                .and_then(|v| v.parse::<u64>().ok());
            out.push(BlobV2Target {
                column_path: prefix.join("."),
                segments: prefix.clone(),
                configured_threshold_bytes,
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

fn unique_top_level_columns(targets: &[BlobV2Target]) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut cols = Vec::new();
    for target in targets {
        if let Some(top) = target.segments.first()
            && seen.insert(top.as_str())
        {
            cols.push(top.clone());
        }
    }
    cols
}

async fn scan_fragment_descriptors(
    dataset: &Dataset,
    fragment: Fragment,
    projection: &[String],
    targets: &[BlobV2Target],
    limit: i64,
    inline_threshold_bytes: u64,
) -> Result<Vec<ColumnCounts>> {
    let mut scanner = dataset.scan();
    scanner.with_fragments(vec![fragment]);
    scanner.project(projection)?;
    scanner.limit(Some(limit), None)?;

    let mut stream = scanner.try_into_stream().await?;
    let mut counts = vec![ColumnCounts::default(); targets.len()];

    while let Some(batch) = stream.try_next().await? {
        for (target, acc) in targets.iter().zip(counts.iter_mut()) {
            let desc = resolve_descriptor_struct(&batch, &target.segments)?;
            accumulate_descriptor_counts(desc, inline_threshold_bytes, acc)?;
        }
    }

    Ok(counts)
}

fn resolve_descriptor_struct<'a>(
    batch: &'a RecordBatch,
    segments: &[String],
) -> Result<&'a StructArray> {
    let Some((first, rest)) = segments.split_first() else {
        return Err(DoctorError::Storage(
            "empty Blob V2 column path".to_string(),
        ));
    };
    let mut current = batch
        .column_by_name(first)
        .ok_or_else(|| DoctorError::Storage(format!("missing projected column `{first}`")))?
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            DoctorError::Storage(format!("expected struct array for column `{first}`"))
        })?;

    for seg in rest {
        current = current
            .column_by_name(seg)
            .ok_or_else(|| {
                DoctorError::Storage(format!(
                    "missing nested field `{seg}` in `{}`",
                    segments.join(".")
                ))
            })?
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                DoctorError::Storage(format!(
                    "expected struct array for nested field `{}`",
                    segments.join(".")
                ))
            })?;
    }

    Ok(current)
}

fn accumulate_descriptor_counts(
    desc: &StructArray,
    inline_threshold_bytes: u64,
    acc: &mut ColumnCounts,
) -> Result<()> {
    let kinds = desc
        .column_by_name("kind")
        .and_then(|c| c.as_any().downcast_ref::<UInt8Array>())
        .ok_or_else(|| {
            DoctorError::Storage("Blob V2 descriptor is missing UInt8 `kind` column".to_string())
        })?;
    let sizes = desc
        .column_by_name("size")
        .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
        .ok_or_else(|| {
            DoctorError::Storage("Blob V2 descriptor is missing UInt64 `size` column".to_string())
        })?;

    let inline_kind = BlobKind::Inline as u8;
    for row in 0..desc.len() {
        if desc.is_null(row) || kinds.is_null(row) || sizes.is_null(row) {
            continue;
        }
        acc.sampled_blob_count = acc.sampled_blob_count.saturating_add(1);
        if kinds.value(row) != inline_kind && sizes.value(row) <= inline_threshold_bytes {
            acc.undersized_out_of_line_count = acc.undersized_out_of_line_count.saturating_add(1);
        }
    }

    Ok(())
}
