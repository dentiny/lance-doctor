//! CLI entry point for `lance-doctor`.

mod output;
mod storage;

use anyhow::Result;
use clap::{Parser, ValueEnum};
use lance_compression_estimation::DEFAULT_SAMPLE_ROWS;
use lance_doctor::doctors::blob_inline::DEFAULT_SAMPLE_ROWS_PER_FRAGMENT;
use lance_doctor::doctors::compression::DEFAULT_MIN_SAVINGS_PERCENT;
use lance_doctor::doctors::file_size::DEFAULT_HEAD_CONCURRENCY;
use lance_doctor::doctors::storage_version::DEFAULT_MIN_STORAGE_VERSION;
use lance_doctor::{
    BasePathDoctor, BlobInlineDoctor, CompressionDoctor, FileSizeDoctor, LanceDoctor,
    StorageVersion, StorageVersionDoctor,
};

const KIB: u64 = 1024;
const MIB: u64 = 1024 * 1024;

#[derive(Debug, Parser)]
#[command(
    name = "lance-doctor",
    version,
    about = "Read-only pre-flight health diagnostics for Lance datasets"
)]
struct Args {
    /// Local dataset directory, `file://` URI, or `s3://bucket/prefix` URI.
    dataset: String,

    /// Target Lance branch name (defaults to `main`).
    #[arg(long, default_value = "main")]
    branch: String,

    /// Target manifest version number (defaults to latest on branch).
    #[arg(long)]
    version: Option<u64>,

    /// Run only the specified doctors (comma-separated).
    #[arg(long, value_enum, value_delimiter = ',', conflicts_with = "disable")]
    only: Option<Vec<DoctorKind>>,

    /// Disable the specified doctors (comma-separated).
    #[arg(long, value_enum, value_delimiter = ',', conflicts_with = "only")]
    disable: Vec<DoctorKind>,

    /// Tiny-file threshold in MiB for `file-size` doctor.
    #[arg(long, default_value_t = 512)]
    tiny_file_threshold_mib: u64,

    /// Minimum required Lance storage version (e.g. `2.2`, `2.3`) for `storage-version` doctor.
    #[arg(long, default_value_t = DEFAULT_MIN_STORAGE_VERSION)]
    min_version: StorageVersion,

    /// Minimum estimated storage savings percentage (`0..=100`) for `compression` doctor.
    #[arg(long, default_value_t = DEFAULT_MIN_SAVINGS_PERCENT)]
    min_compression_savings_percent: u8,

    /// Maximum live rows sampled for `compression` doctor.
    #[arg(long, default_value_t = DEFAULT_SAMPLE_ROWS)]
    compression_sample_rows: usize,

    /// Apply decoding-cost penalty when ranking compression plans.
    #[arg(long)]
    consider_decoding_penalty: bool,

    /// Expected Blob V2 inline threshold in KiB for `blob-inline` doctor (Lance 2.3 default: `64`).
    #[arg(long, default_value_t = 64)]
    blob_inline_threshold_kib: u64,

    /// Maximum rows sampled per fragment for `blob-inline` doctor.
    #[arg(long, default_value_t = DEFAULT_SAMPLE_ROWS_PER_FRAGMENT)]
    blob_sample_rows: usize,

    /// Concurrency cap for metadata `HEAD` and per-fragment descriptor scans.
    #[arg(long, default_value_t = DEFAULT_HEAD_CONCURRENCY)]
    concurrency: usize,

    /// Report output format.
    #[arg(long, value_enum, default_value_t = OutputFormat::Human)]
    output: OutputFormat,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum DoctorKind {
    FileSize,
    Compression,
    BasePath,
    StorageVersion,
    BlobInline,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum OutputFormat {
    Human,
    Json,
}

impl Args {
    fn is_enabled(&self, kind: DoctorKind) -> bool {
        if let Some(only) = &self.only {
            return only.contains(&kind);
        }
        !self.disable.contains(&kind)
    }

    fn build_doctor(&self) -> Result<LanceDoctor> {
        let tiny_bytes = self
            .tiny_file_threshold_mib
            .checked_mul(MIB)
            .ok_or_else(|| anyhow::anyhow!("`--tiny-file-threshold-mib` overflows u64"))?;
        let blob_inline_bytes = self
            .blob_inline_threshold_kib
            .checked_mul(KIB)
            .ok_or_else(|| anyhow::anyhow!("`--blob-inline-threshold-kib` overflows u64"))?;

        let mut doctor = LanceDoctor::default()
            .with_file_size(FileSizeDoctor {
                tiny_file_threshold_bytes: tiny_bytes,
                head_concurrency: self.concurrency,
            })
            .with_compression(CompressionDoctor {
                min_savings_percent: self.min_compression_savings_percent,
                sample_rows: self.compression_sample_rows,
                consider_decoding_penalty: self.consider_decoding_penalty,
            })
            .with_base_path(BasePathDoctor::new(self.concurrency))
            .with_storage_version(StorageVersionDoctor::new(self.min_version))
            .with_blob_inline(BlobInlineDoctor {
                inline_threshold_bytes: blob_inline_bytes,
                sample_rows_per_fragment: self.blob_sample_rows,
                concurrency: self.concurrency,
            });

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

        Ok(doctor)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let doctor = args.build_doctor()?;
    let dataset = storage::open_dataset(&args.dataset, &args.branch, args.version).await?;
    let report = doctor.check(&dataset).await?;

    match args.output {
        OutputFormat::Human => output::print_human(&report),
        OutputFormat::Json => println!("{}", serde_json::to_string_pretty(&report)?),
    }

    Ok(())
}
