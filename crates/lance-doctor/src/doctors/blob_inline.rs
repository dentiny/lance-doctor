//! Blob inline threshold doctor checking that small Blob V2 payloads are inlined
//! according to Lance 2.3 defaults (`64 KiB`).

use arrow_array::Array;
use futures::{StreamExt, TryStreamExt, stream};
use lance::Dataset;
use lance_core::datatypes::BlobKind;
use lance_table::format::Fragment;
use serde::{Deserialize, Serialize};

use crate::blob::{
    BlobV2Column, collect_blob_v2_columns, resolve_descriptor_arrays, top_level_projection,
};
use crate::error::Result;

/// Lance 2.3 default Blob V2 inline threshold (`64 KiB`).
pub const DEFAULT_BLOB_INLINE_THRESHOLD_BYTES: u64 = 64 * 1024;

/// Default number of rows sampled per fragment when inspecting Blob V2 descriptors.
pub const DEFAULT_SAMPLE_ROWS_PER_FRAGMENT: usize = 256;

/// Default concurrency limit for per-fragment descriptor scans.
pub const DEFAULT_CONCURRENCY: usize = 256;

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
        let targets = collect_blob_v2_columns(&dataset.schema().fields);
        if targets.is_empty() {
            return Ok(BlobInlineReport {
                inline_threshold_bytes: self.inline_threshold_bytes,
                sample_rows_per_fragment: self.sample_rows_per_fragment,
                columns: Vec::new(),
            });
        }

        let mut totals = vec![ColumnCounts::default(); targets.len()];

        if self.sample_rows_per_fragment > 0 {
            let projection = top_level_projection(&targets);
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
                column: target.path,
                configured_threshold_bytes: target.configured_inline_threshold_bytes,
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

#[derive(Debug, Default, Clone, Copy)]
struct ColumnCounts {
    sampled_blob_count: u64,
    undersized_out_of_line_count: u64,
}

async fn scan_fragment_descriptors(
    dataset: &Dataset,
    fragment: Fragment,
    projection: &[String],
    targets: &[BlobV2Column],
    limit: i64,
    inline_threshold_bytes: u64,
) -> Result<Vec<ColumnCounts>> {
    let mut scanner = dataset.scan();
    scanner.with_fragments(vec![fragment]);
    scanner.project(projection)?;
    scanner.limit(Some(limit), None)?;

    let mut stream = scanner.try_into_stream().await?;
    let mut counts = vec![ColumnCounts::default(); targets.len()];
    let inline_kind = BlobKind::Inline as u8;

    while let Some(batch) = stream.try_next().await? {
        for (target, acc) in targets.iter().zip(counts.iter_mut()) {
            let desc = resolve_descriptor_arrays(&batch, target)?;
            for row in 0..desc.descriptor.len() {
                if desc.descriptor.is_null(row)
                    || desc.kinds.is_null(row)
                    || desc.sizes.is_null(row)
                {
                    continue;
                }
                acc.sampled_blob_count = acc.sampled_blob_count.saturating_add(1);
                if desc.kinds.value(row) != inline_kind
                    && desc.sizes.value(row) <= inline_threshold_bytes
                {
                    acc.undersized_out_of_line_count =
                        acc.undersized_out_of_line_count.saturating_add(1);
                }
            }
        }
    }

    Ok(counts)
}
