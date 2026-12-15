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
