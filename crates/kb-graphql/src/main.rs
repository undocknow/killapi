use clap::Parser;
use kb_graphql::{Config, serve};
use mimalloc::MiMalloc;
use std::{path::PathBuf, process::ExitCode};

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

#[derive(Parser)]
#[command(name = "kb-graphql", about = "killapi ClickHouse GraphQL API")]
struct Cli {
    #[arg(long, default_value = "/etc/killapi/graphql.toml")]
    config: PathBuf,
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
    match serve(config).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(%error, "serve GraphQL");
            ExitCode::FAILURE
        }
    }
}
