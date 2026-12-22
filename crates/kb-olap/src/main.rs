use clap::{Parser, Subcommand};
use kb_olap::{
    config::Config,
    dims::load_dims,
    etl::{self, Etl},
    load_dims_from_disk,
};
use mimalloc::MiMalloc;
use std::{path::PathBuf, process::ExitCode};

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

#[derive(Parser)]
#[command(name = "kb-olap", about = "killapi ClickHouse ETL")]
struct Cli {
    #[arg(long, default_value = "/etc/killapi/olap.toml")]
    config: PathBuf,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    Serve,
    Rebuild,
    Dims {
        #[command(subcommand)]
        command: DimsCommand,
    },
    ReplayIds {
        #[arg(long)]
        ids_file: PathBuf,
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum DimsCommand {
    Load,
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .json()
        .init();
    let cli = Cli::parse();
    let config: Config = match kb_core::config::load(&cli.config) {
        Ok(config) => config,
        Err(error) => {
            tracing::error!(%error, path = %cli.config.display(), "load configuration");
            return ExitCode::FAILURE;
        }
    };
    let result = match cli.command.unwrap_or(Command::Serve) {
        Command::Serve => etl::serve(config).await,
        Command::Rebuild => {
            async {
                let etl = Etl::open(config).await?;
                etl.rebuild().await
            }
            .await
        }
        Command::ReplayIds { ids_file, dry_run } => {
            async {
                let ids: Vec<u32> = std::fs::read_to_string(&ids_file)?
                    .lines()
                    .map(str::trim)
                    .filter(|line| !line.is_empty() && !line.starts_with('#'))
                    .map(|line| line.parse::<u32>())
                    .collect::<std::result::Result<_, _>>()?;
                let etl = Etl::open(config).await?;
                let stats = etl.replay_ids(&ids, dry_run).await?;
                println!("{}", serde_json::to_string_pretty(&stats)?);
                anyhow::ensure!(
                    stats.missing_raw == 0 && stats.extract_failed == 0,
                    "{} raw-missing and {} extraction-failed IDs require review",
                    stats.missing_raw,
                    stats.extract_failed
                );
                Ok(())
            }
            .await
        }
        Command::Dims {
            command: DimsCommand::Load,
        } => {
            async {
                config.validate()?;
                let etl = Etl::open(config.clone()).await?;
                let dims = load_dims_from_disk(&config)?;
                load_dims(&etl.client, &dims).await
            }
            .await
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(%error, "olap service");
            ExitCode::FAILURE
        }
    }
}
