//! CLI arguments grouped by doctor.

use anyhow::Result;
use clap::{Args as ClapArgs, Parser, ValueEnum};
use lance_compression_estimation::DEFAULT_SAMPLE_ROWS;
use lance_doctor::doctors::blob_inline::DEFAULT_SAMPLE_ROWS_PER_FRAGMENT;
use lance_doctor::doctors::compression::DEFAULT_MIN_SAVINGS_PERCENT;
use lance_doctor::doctors::deletion::DEFAULT_MAX_DELETED_PERCENT;
use lance_doctor::doctors::file_size::DEFAULT_HEAD_CONCURRENCY;
use lance_doctor::doctors::storage_version::DEFAULT_MIN_STORAGE_VERSION;
use lance_doctor::{
    BasePathDoctor, BlobInlineDoctor, CompressionDoctor, DeletionDoctor, FileSizeDoctor,
    LanceDoctor, StorageVersion, StorageVersionDoctor,
};

const KIB: u64 = 1024;
const MIB: u64 = 1024 * 1024;

#[derive(Debug, Parser)]
#[command(
    name = "lance-doctor",
    about = "Read-only pre-flight health diagnostics for Lance datasets"
)]
pub struct CliArgs {
    /// Dataset path or URI supported by Lance (e.g. local path, `file://`, `s3://`).
    pub dataset: String,

    /// Target Lance branch name (defaults to `main`).
    #[arg(long, default_value = "main")]
    pub branch: String,

    /// Target manifest version number (defaults to latest on branch).
    #[arg(long)]
    pub version: Option<u64>,

    /// Run only the specified doctors (comma-separated).
    #[arg(long, value_enum, value_delimiter = ',', conflicts_with = "disable")]
    pub only: Option<Vec<DoctorKind>>,

    /// Disable the specified doctors (comma-separated).
    #[arg(long, value_enum, value_delimiter = ',', conflicts_with = "only")]
    pub disable: Vec<DoctorKind>,

    /// Concurrency cap for metadata `HEAD` and per-fragment descriptor scans.
    #[arg(long, default_value_t = DEFAULT_HEAD_CONCURRENCY)]
    pub concurrency: usize,

    /// Report output format.
    #[arg(long, value_enum, default_value_t = OutputFormat::Human)]
    pub output: OutputFormat,

    #[command(flatten)]
    pub file_size: FileSizeArgs,

    #[command(flatten)]
    pub storage_version: StorageVersionArgs,

    #[command(flatten)]
    pub compression: CompressionArgs,

    #[command(flatten)]
    pub blob_inline: BlobInlineArgs,

    #[command(flatten)]
    pub deletion: DeletionArgs,
}

#[derive(Debug, ClapArgs)]
#[command(next_help_heading = "File Size Doctor")]
pub struct FileSizeArgs {
    /// Tiny-file threshold in MiB.
    #[arg(long, default_value_t = 512)]
    pub tiny_file_threshold_mib: u64,
}

impl FileSizeArgs {
    fn build(&self, concurrency: usize) -> Result<FileSizeDoctor> {
        let tiny_bytes = self
            .tiny_file_threshold_mib
            .checked_mul(MIB)
            .ok_or_else(|| anyhow::anyhow!("`--tiny-file-threshold-mib` overflows u64"))?;
        Ok(FileSizeDoctor {
            tiny_file_threshold_bytes: tiny_bytes,
            head_concurrency: concurrency,
        })
    }
}

#[derive(Debug, ClapArgs)]
#[command(next_help_heading = "Storage Version Doctor")]
pub struct StorageVersionArgs {
    /// Minimum required Lance storage version (e.g. `2.2`, `2.3`).
    #[arg(long, default_value_t = DEFAULT_MIN_STORAGE_VERSION)]
    pub min_version: StorageVersion,
}

impl StorageVersionArgs {
    const fn build(&self) -> StorageVersionDoctor {
        StorageVersionDoctor::new(self.min_version)
    }
}

#[derive(Debug, ClapArgs)]
#[command(next_help_heading = "Compression Doctor")]
pub struct CompressionArgs {
    /// Minimum estimated storage savings percentage (`0..=100`) to report a column.
    #[arg(long, default_value_t = DEFAULT_MIN_SAVINGS_PERCENT)]
    pub min_compression_savings_percent: u8,

    /// Maximum live rows sampled for candidate evaluation.
    #[arg(long, default_value_t = DEFAULT_SAMPLE_ROWS)]
    pub compression_sample_rows: usize,

    /// Apply decoding-cost penalty when ranking compression plans.
    #[arg(long)]
    pub consider_decoding_penalty: bool,
}

impl CompressionArgs {
    const fn build(&self) -> CompressionDoctor {
        CompressionDoctor {
            min_savings_percent: self.min_compression_savings_percent,
            sample_rows: self.compression_sample_rows,
            consider_decoding_penalty: self.consider_decoding_penalty,
        }
    }
}

#[derive(Debug, ClapArgs)]
#[command(next_help_heading = "Blob Inline Doctor")]
pub struct BlobInlineArgs {
    /// Expected Blob V2 inline threshold in KiB (Lance 2.3 default: `64`).
    #[arg(long, default_value_t = 64)]
    pub blob_inline_threshold_kib: u64,

    /// Maximum rows sampled per fragment.
    #[arg(long, default_value_t = DEFAULT_SAMPLE_ROWS_PER_FRAGMENT)]
    pub blob_sample_rows: usize,
}

impl BlobInlineArgs {
    fn build(&self, concurrency: usize) -> Result<BlobInlineDoctor> {
        let inline_bytes = self
            .blob_inline_threshold_kib
            .checked_mul(KIB)
            .ok_or_else(|| anyhow::anyhow!("`--blob-inline-threshold-kib` overflows u64"))?;
        Ok(BlobInlineDoctor {
            inline_threshold_bytes: inline_bytes,
            sample_rows_per_fragment: self.blob_sample_rows,
            concurrency,
        })
    }
}

#[derive(Debug, ClapArgs)]
#[command(next_help_heading = "Deletion Doctor")]
pub struct DeletionArgs {
    /// Maximum deleted-row percentage (`0..=100`) before reporting a data file error.
    #[arg(long, default_value_t = DEFAULT_MAX_DELETED_PERCENT, value_parser = clap::value_parser!(u8).range(0..=100))]
    pub max_deleted_percent: u8,
}

impl DeletionArgs {
    const fn build(&self, concurrency: usize) -> DeletionDoctor {
        DeletionDoctor {
            max_deleted_percent: self.max_deleted_percent,
            concurrency,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum DoctorKind {
    FileSize,
    Compression,
    BasePath,
    StorageVersion,
    BlobInline,
    Deletion,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum OutputFormat {
    Human,
    Json,
}

impl CliArgs {
    fn is_enabled(&self, kind: DoctorKind) -> bool {
        if let Some(only) = &self.only {
            return only.contains(&kind);
        }
        !self.disable.contains(&kind)
    }

    /// Build a configured [`LanceDoctor`] from the parsed CLI arguments.
    pub fn build_doctor(&self) -> Result<LanceDoctor> {
        let mut doctor = LanceDoctor::default()
            .with_file_size(self.file_size.build(self.concurrency)?)
            .with_compression(self.compression.build())
            .with_base_path(BasePathDoctor::new(self.concurrency))
            .with_storage_version(self.storage_version.build())
            .with_blob_inline(self.blob_inline.build(self.concurrency)?)
            .with_deletion(self.deletion.build(self.concurrency));

        if !self.is_enabled(DoctorKind::FileSize) {
            doctor = doctor.without_file_size();
        }
        if !self.is_enabled(DoctorKind::Compression) {
            doctor = doctor.without_compression();
        }
        if !self.is_enabled(DoctorKind::BasePath) {
            doctor = doctor.without_base_path();
        }
        if !self.is_enabled(DoctorKind::StorageVersion) {
            doctor = doctor.without_storage_version();
        }
        if !self.is_enabled(DoctorKind::BlobInline) {
            doctor = doctor.without_blob_inline();
        }
        if !self.is_enabled(DoctorKind::Deletion) {
            doctor = doctor.without_deletion();
        }

        Ok(doctor)
    }
}
