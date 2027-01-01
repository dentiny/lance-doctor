//! Compression optimization doctor powered by `lance-compression-estimation`.

use lance::Dataset;
use lance_compression_estimation::{
    AnalyzeOptions, DEFAULT_SAMPLE_ROWS, DatasetAnalysisReport, Location,
    analyze_dataset_with_options, probe::probe_dataset,
};
use serde::{Deserialize, Serialize};

use crate::error::{DoctorError, Result};

/// Default minimum estimated storage savings percentage (`10%`) required to report a column.
pub const DEFAULT_MIN_SAVINGS_PERCENT: u8 = 10;

/// Doctor that identifies columns where better compression achieves at least
/// `min_savings_percent` estimated storage savings (using `lance-compression-estimation`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompressionDoctor {
    /// Minimum estimated storage savings percentage (`0..=100`) to flag a column.
    pub min_savings_percent: u8,
    /// Number of live rows sampled when probing candidate encodings.
    pub sample_rows: usize,
    /// Whether to apply `lance-compression-estimation`'s decoding penalty when ranking plans.
    pub consider_decoding_penalty: bool,
}

impl Default for CompressionDoctor {
    fn default() -> Self {
        Self::new(DEFAULT_MIN_SAVINGS_PERCENT)
    }
}

impl CompressionDoctor {
    /// Create a new [`CompressionDoctor`] with the given minimum savings percentage threshold.
    #[must_use]
    pub const fn new(min_savings_percent: u8) -> Self {
        Self {
            min_savings_percent,
            sample_rows: DEFAULT_SAMPLE_ROWS,
            consider_decoding_penalty: false,
        }
    }

    /// Probe `dataset` and return columns whose estimated savings meet `min_savings_percent`.
    pub async fn check(&self, dataset: &Dataset) -> Result<CompressionReport> {
        let manifest = dataset.manifest();
        let branch = manifest.branch.as_deref().unwrap_or("main");
        let probe = probe_dataset(
            dataset.uri(),
            branch,
            Some(manifest.version),
            self.sample_rows,
        )
        .await
        .map_err(|err| DoctorError::Probe(err.to_string()))?;

        let analysis = analyze_dataset_with_options(
            probe,
            AnalyzeOptions {
                consider_decoding_penalty: self.consider_decoding_penalty,
            },
        );

        Ok(self.extract_report(&analysis))
    }

    fn extract_report(&self, analysis: &DatasetAnalysisReport) -> CompressionReport {
        let mut optimizable_columns = Vec::new();

        for file in &analysis.files {
            for suggestion in &file.suggestions {
                let Location::Column { path, .. } = &suggestion.location else {
                    continue;
                };
                let Some(estimate) = &suggestion.estimate else {
                    continue;
                };
                if estimate.lower_percent < self.min_savings_percent {
                    continue;
                }

                let recommended_plan = suggestion
                    .candidate_scores
                    .first()
                    .map_or_else(|| suggestion.message.clone(), |score| score.plan.to_string());

                optimizable_columns.push(ColumnCompressionOpportunity {
                    file: file.probe.source.clone(),
                    column: path.clone(),
                    recommended_plan,
                    savings_bytes: estimate.lower_bytes,
                    savings_percent: estimate.lower_percent,
                });
            }
        }

        CompressionReport {
            min_savings_percent: self.min_savings_percent,
            optimizable_columns,
        }
    }
}

/// Report returned by [`CompressionDoctor::check`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompressionReport {
    /// Minimum savings percentage threshold used to filter recommendations.
    pub min_savings_percent: u8,
    /// Columns whose estimated storage savings meet or exceed `min_savings_percent`.
    pub optimizable_columns: Vec<ColumnCompressionOpportunity>,
}

/// A column that can save storage via a better compression/encoding plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnCompressionOpportunity {
    /// Data file source path reported by `lance-compression-estimation`.
    pub file: String,
    /// Top-level column name.
    pub column: String,
    /// Winning compression/encoding plan description.
    pub recommended_plan: String,
    /// Estimated bytes saved by adopting `recommended_plan`.
    pub savings_bytes: u64,
    /// Estimated storage savings percentage reported by `lance-compression-estimation`.
    pub savings_percent: u8,
}

#[cfg(test)]
mod tests {
    use lance_compression_estimation::{
        Action, AnalysisReport, CandidateScore, EncodingFileVersion, EncodingPlan, EstimateBasis,
        GeneralCompression, ProbeReport, SavingsEstimate, Severity, Suggestion,
    };

    use super::*;

    fn sample_analysis(percents: &[(&str, u8, u64)]) -> DatasetAnalysisReport {
        let suggestions = percents
            .iter()
            .enumerate()
            .map(|(index, (col, pct, saved))| {
                let plan = EncodingPlan {
                    general: GeneralCompression::Zstd { level: 3 },
                    ..EncodingPlan::baseline(EncodingFileVersion::V2_2)
                };
                Suggestion {
                    rule: "encoding-plan-opportunity".to_string(),
                    severity: Severity::Suggestion,
                    location: Location::Column {
                        index,
                        path: (*col).to_string(),
                    },
                    message: "zstd wins".to_string(),
                    action: Action::ProbeEncodingPlans { plans: vec![plan] },
                    estimate: Some(SavingsEstimate {
                        basis: EstimateBasis::MeasuredProbe,
                        lower_bytes: *saved,
                        upper_bytes: *saved,
                        lower_percent: *pct,
                        upper_percent: *pct,
                        caveat: String::new(),
                    }),
                    candidate_scores: vec![CandidateScore {
                        plan,
                        sample_rows: 1024,
                        encoded_bytes: 100,
                        resolved_page_encodings: vec![],
                        projected_column_bytes: 100,
                        projected_file_bytes: 100,
                        decoding_penalty: 1.0,
                        effective_score: 100.0,
                    }],
                    evidence: vec![],
                }
            })
            .collect();

        DatasetAnalysisReport {
            source: "test.lance".to_string(),
            branch: "main".to_string(),
            manifest_version: 1,
            fragment_count: 1,
            physical_rows: 1024,
            files: vec![AnalysisReport {
                probe: ProbeReport {
                    source: "test.lance/data/0.lance".to_string(),
                    file_version: EncodingFileVersion::V2_2,
                    file_size_bytes: 1000,
                    data_bytes: 900,
                    rows: 1024,
                    unsupported_nested_targets: vec![],
                    columns: vec![],
                },
                suggestions,
            }],
        }
    }

    #[test]
    fn filters_columns_by_min_savings_percent() {
        let analysis = sample_analysis(&[("small_gain", 9, 90), ("exact", 10, 100), ("big", 45, 450)]);
        let report = CompressionDoctor::default().extract_report(&analysis);

        assert_eq!(report.min_savings_percent, 10);
        assert_eq!(report.optimizable_columns.len(), 2);
        assert_eq!(report.optimizable_columns[0].column, "exact");
        assert_eq!(report.optimizable_columns[0].savings_percent, 10);
        assert_eq!(report.optimizable_columns[0].savings_bytes, 100);
        assert_eq!(report.optimizable_columns[1].column, "big");
        assert_eq!(report.optimizable_columns[1].savings_percent, 45);
        assert_eq!(report.optimizable_columns[1].savings_bytes, 450);
    }
}
