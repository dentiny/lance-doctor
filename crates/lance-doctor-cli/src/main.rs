//! CLI entry point for `lance-doctor`.

mod args;
mod output;
mod storage;

use anyhow::Result;
use clap::Parser;

use crate::args::{CliArgs, OutputFormat};

#[tokio::main]
async fn main() -> Result<()> {
    let args = CliArgs::parse();
    let doctor = args.build_doctor()?;
    let dataset = storage::open_dataset(&args.dataset, &args.branch, args.version).await?;
    let report = doctor.check(&dataset).await?;

    match args.output {
        OutputFormat::Human => output::print_human(&report),
        OutputFormat::Json => println!("{}", serde_json::to_string_pretty(&report)?),
    }

    Ok(())
}
