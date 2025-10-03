//! Mapper executable for processing Common Crawl WAT files

use anyhow::Result;
use clap::Parser;
use std::path::PathBuf;

/// Process Common Crawl WAT files and extract domain relationships
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// WAT paths file (required)
    #[arg(long)]
    wat_paths: String,

    /// Output directory (required)
    #[arg(long)]
    out: PathBuf,

    /// Number of workers
    #[arg(long, default_value_t = num_cpus::get())]
    workers: usize,

    /// Limit number of WAT files (0 = no limit)
    #[arg(long, default_value_t = 0)]
    limit: usize,

    /// Prefix for WAT files
    #[arg(long, default_value = "s3://commoncrawl/")]
    prefix: String,

    /// CPU profile output file
    #[arg(long)]
    cpuprofile: Option<PathBuf>,

    /// Log file path
    #[arg(long)]
    log_file: Option<PathBuf>,
}

fn main() -> Result<()> {
    let args = Args::parse();

    // Setup logging
    setup_logging(args.log_file.as_deref())?;

    // TODO: Setup signal handling for graceful shutdown
    // TODO: Read WAT paths
    // TODO: Run map phase
    // TODO: CPU profiling support

    tracing::info!("Mapper started");
    tracing::info!(?args, "Configuration");

    Ok(())
}

fn setup_logging(log_file: Option<&std::path::Path>) -> Result<()> {
    use tracing_subscriber::{fmt, prelude::*, EnvFilter};

    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

    if let Some(log_path) = log_file {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(log_path)?;

        tracing_subscriber::registry()
            .with(filter)
            .with(fmt::layer().with_writer(std::sync::Arc::new(file)))
            .with(fmt::layer().with_writer(std::io::stderr))
            .init();

        tracing::info!(?log_path, "Logging initialized");
    } else {
        tracing_subscriber::registry()
            .with(filter)
            .with(fmt::layer().with_writer(std::io::stderr))
            .init();
    }

    Ok(())
}
