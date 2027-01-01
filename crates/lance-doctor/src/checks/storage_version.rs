//! Check 1: `storage_version` — Lance storage format version, version consistency,
//! deletion files, and V2 manifest path naming.

use std::collections::BTreeMap;
use std::time::Instant;

use lance::Dataset;
use lance_table::io::commit::ManifestNamingScheme;
use serde_json::json;

use crate::DoctorConfig;
use crate::checks::elapsed_ms;
use crate::model::{CheckResult, CheckStatus, Finding, Severity, StorageVersion};

/// Stable check identifier for storage version & manifest hygiene diagnostics.
pub const CHECK_ID: &str = "storage_version";

const MAX_DETAILED_FINDINGS: usize = 20;

struct StorageStats {
    manifest_version: StorageVersion,
    versions_found: BTreeMap<StorageVersion, usize>,
    below_min_files: Vec<(u64, String, StorageVersion)>,
    total_data_files: usize,
    deletion_fragment_count: usize,
    deleted_rows: u64,
    unknown_deleted_row_fragments: usize,
    total_physical_rows: u64,
    v2_manifest_paths: bool,
}

impl StorageStats {
    fn collect(dataset: &Dataset, min_version: StorageVersion) -> Self {
        let manifest = dataset.manifest();
        let manifest_version = StorageVersion::from_concrete(manifest.data_storage_format.version);

        let mut versions_found: BTreeMap<StorageVersion, usize> = BTreeMap::new();
        let mut below_min_files: Vec<(u64, String, StorageVersion)> = Vec::new();
        let mut total_data_files: usize = 0;

        let mut deletion_fragment_count: usize = 0;
        let mut deleted_rows: u64 = 0;
        let mut unknown_deleted_row_fragments: usize = 0;
        let mut total_physical_rows: u64 = 0;

        for fragment in manifest.fragments.iter() {
            if let Some(physical) = fragment.physical_rows {
                total_physical_rows = total_physical_rows
                    .saturating_add(u64::try_from(physical).unwrap_or(u64::MAX));
            }
            if let Some(deletion) = &fragment.deletion_file {
                deletion_fragment_count += 1;
                if let Some(num_deleted) = deletion.num_deleted_rows {
                    deleted_rows =
                        deleted_rows.saturating_add(u64::try_from(num_deleted).unwrap_or(u64::MAX));
                } else {
                    unknown_deleted_row_fragments += 1;
                }
            }

            for data_file in fragment.referenced_lance_files() {
                total_data_files += 1;
                let file_version = StorageVersion::from_data_file_numbers(
                    data_file.file_major_version,
                    data_file.file_minor_version,
                );
                *versions_found.entry(file_version).or_insert(0) += 1;

                if file_version < min_version {
                    below_min_files.push((fragment.id, data_file.path.clone(), file_version));
                }
            }
        }

        let v2_manifest_paths =
            dataset.manifest_location().naming_scheme == ManifestNamingScheme::V2;

        Self {
            manifest_version,
            versions_found,
            below_min_files,
            total_data_files,
            deletion_fragment_count,
            deleted_rows,
            unknown_deleted_row_fragments,
            total_physical_rows,
            v2_manifest_paths,
        }
    }

    #[allow(clippy::cast_precision_loss)]
    fn deleted_row_ratio(&self) -> f64 {
        if self.total_physical_rows > 0 {
            self.deleted_rows as f64 / self.total_physical_rows as f64
        } else {
            0.0
        }
    }
}

/// Run the `storage_version` check against an opened dataset (zero extra object-store I/O).
#[must_use]
pub fn run(dataset: &Dataset, config: &DoctorConfig) -> CheckResult {
    let started = Instant::now();
    let stats = StorageStats::collect(dataset, config.min_version);
    let manifest_below_min = stats.manifest_version < config.min_version;
    let mixed_versions = stats.versions_found.len() > 1;
    let deleted_row_ratio = stats.deleted_row_ratio();

    let mut status = CheckStatus::Pass;
    let mut findings = Vec::new();
    let mut remediation = Vec::new();

    evaluate_min_version(
        &stats,
        config.min_version,
        manifest_below_min,
        &mut status,
        &mut findings,
        &mut remediation,
    );
    evaluate_mixed_versions(
        &stats,
        mixed_versions,
        config.fail_on_mixed_versions,
        &mut status,
        &mut findings,
        &mut remediation,
    );
    evaluate_deletion_files(
        &stats,
        deleted_row_ratio,
        config.fail_on_deletion_files,
        &mut status,
        &mut findings,
        &mut remediation,
    );
    evaluate_manifest_naming(&stats, &mut status, &mut findings, &mut remediation);

    let summary = build_summary(&stats);
    let versions_json: BTreeMap<String, usize> = stats
        .versions_found
        .iter()
        .map(|(v, count)| (v.to_string(), *count))
        .collect();

    let metrics = json!({
        "manifest_format_version": stats.manifest_version.to_string(),
        "min_required_version": config.min_version.to_string(),
        "data_file_count": stats.total_data_files,
        "versions_found": versions_json,
        "below_min_version_count": stats.below_min_files.len(),
        "manifest_below_min_version": manifest_below_min,
        "mixed_versions": mixed_versions,
        "deletion_fragment_count": stats.deletion_fragment_count,
        "deleted_rows": stats.deleted_rows,
        "unknown_deleted_row_fragments": stats.unknown_deleted_row_fragments,
        "deleted_row_ratio": deleted_row_ratio,
        "v2_manifest_paths": stats.v2_manifest_paths,
    });

    CheckResult {
        id: CHECK_ID.to_string(),
        title: "Storage Version & Manifest Hygiene".to_string(),
        status,
        summary,
        metrics,
        findings,
        remediation,
        elapsed_ms: elapsed_ms(started.elapsed()),
    }
}

fn evaluate_min_version(
    stats: &StorageStats,
    min_version: StorageVersion,
    manifest_below_min: bool,
    status: &mut CheckStatus,
    findings: &mut Vec<Finding>,
    remediation: &mut Vec<String>,
) {
    if manifest_below_min {
        *status = status.combine(CheckStatus::Fail);
        findings.push(Finding::new(
            Severity::Fail,
            "manifest_below_min_version",
            format!(
                "manifest data storage format is v{}, below minimum required v{min_version}",
                stats.manifest_version
            ),
        ));
    }

    if !stats.below_min_files.is_empty() {
        *status = status.combine(CheckStatus::Fail);
        for (frag_id, path, version) in stats.below_min_files.iter().take(MAX_DETAILED_FINDINGS) {
            findings.push(
                Finding::new(
                    Severity::Fail,
                    "data_file_below_min_version",
                    format!(
                        "data file uses Lance v{version}, below minimum required v{min_version}"
                    ),
                )
                .with_target(format!("fragment={frag_id}:{path}")),
            );
        }
        if stats.below_min_files.len() > MAX_DETAILED_FINDINGS {
            findings.push(Finding::new(
                Severity::Fail,
                "data_file_below_min_version_truncated",
                format!(
                    "... and {} additional data files below v{min_version}",
                    stats.below_min_files.len() - MAX_DETAILED_FINDINGS
                ),
            ));
        }
    }

    if manifest_below_min || !stats.below_min_files.is_empty() {
        remediation.push(format!(
            "Rewrite legacy fragments using Lance data_storage_version >= {min_version} (e.g. write with `data_storage_version=\"{min_version}\"` or recreate the dataset)."
        ));
    }
}

fn evaluate_mixed_versions(
    stats: &StorageStats,
    mixed_versions: bool,
    fail_on_mixed_versions: bool,
    status: &mut CheckStatus,
    findings: &mut Vec<Finding>,
    remediation: &mut Vec<String>,
) {
    if !mixed_versions {
        return;
    }
    let severity = if fail_on_mixed_versions {
        *status = status.combine(CheckStatus::Fail);
        Severity::Fail
    } else {
        *status = status.combine(CheckStatus::Warn);
        Severity::Warn
    };
    let version_list = format_version_counts(&stats.versions_found);
    findings.push(Finding::new(
        severity,
        "mixed_storage_versions",
        format!("active data files mix multiple Lance storage versions: {version_list}"),
    ));
    remediation.push(
        "Consolidate or rewrite fragments so all active data files share a single Lance storage version."
            .to_string(),
    );
}

fn evaluate_deletion_files(
    stats: &StorageStats,
    deleted_row_ratio: f64,
    fail_on_deletion_files: bool,
    status: &mut CheckStatus,
    findings: &mut Vec<Finding>,
    remediation: &mut Vec<String>,
) {
    if stats.deletion_fragment_count == 0 {
        return;
    }
    let severity = if fail_on_deletion_files {
        *status = status.combine(CheckStatus::Fail);
        Severity::Fail
    } else {
        *status = status.combine(CheckStatus::Warn);
        Severity::Warn
    };
    let pct = deleted_row_ratio * 100.0;
    let detail = if stats.unknown_deleted_row_fragments > 0 {
        format!(
            "{} fragment(s) have deletion files ({} known deleted rows, {} fragment(s) with unknown deleted row count)",
            stats.deletion_fragment_count, stats.deleted_rows, stats.unknown_deleted_row_fragments
        )
    } else {
        format!(
            "{} fragment(s) have deletion files ({} deleted rows, {pct:.2}% of physical rows)",
            stats.deletion_fragment_count, stats.deleted_rows
        )
    };
    findings.push(Finding::new(severity, "deletion_files_present", detail));
    remediation.push(
        "Materialize deletions via `compact_files` (with `materialize_deletions=True`) or rewrite clean shards before downstream consolidation/training."
            .to_string(),
    );
}

fn evaluate_manifest_naming(
    stats: &StorageStats,
    status: &mut CheckStatus,
    findings: &mut Vec<Finding>,
    remediation: &mut Vec<String>,
) {
    if stats.v2_manifest_paths {
        return;
    }
    *status = status.combine(CheckStatus::Warn);
    findings.push(Finding::new(
        Severity::Warn,
        "v1_manifest_paths",
        "dataset uses legacy V1 manifest path naming (`_versions/{version}.manifest`), which degrades latest-version listing on object stores",
    ));
    remediation.push(
        "Migrate manifest naming to V2 via `dataset.migrate_manifest_paths_v2()` for O(1) latest-version lookup on object storage."
            .to_string(),
    );
}

fn format_version_counts(versions: &BTreeMap<StorageVersion, usize>) -> String {
    versions
        .iter()
        .map(|(v, count)| format!("v{v} ({count})"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn build_summary(stats: &StorageStats) -> String {
    let version_desc = if stats.total_data_files == 0 {
        format!("0 data files (manifest v{})", stats.manifest_version)
    } else if stats.versions_found.len() == 1 {
        let only_ver = stats
            .versions_found
            .keys()
            .next()
            .copied()
            .unwrap_or(stats.manifest_version);
        format!("all {} data file(s) are Lance v{only_ver}", stats.total_data_files)
    } else {
        format!(
            "{} data file(s) across mixed versions [{}]",
            stats.total_data_files,
            format_version_counts(&stats.versions_found)
        )
    };

    let mut parts = vec![version_desc];
    if !stats.below_min_files.is_empty() {
        parts.push(format!("{} below min_version", stats.below_min_files.len()));
    }
    parts.push(format!("del_frags={}", stats.deletion_fragment_count));
    parts.push(format!("v2_manifest={}", stats.v2_manifest_paths));
    parts.join(", ")
}
