use clap::{Parser, Subcommand};
use kb_core::prices::{PriceHistory, date_range};
use kb_index::{
    config::Config,
    etl::{Etl, open_store},
    server::load_dims,
};
use mimalloc::MiMalloc;
use std::{path::PathBuf, process::ExitCode};

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

#[derive(Parser)]
#[command(
    name = "kb-index",
    about = "killapi Tantivy simple-criteria search index"
)]
struct Cli {
    #[arg(long, default_value = "/etc/killapi/index.toml")]
    config: PathBuf,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    Serve,
    Rebuild,
    Prices {
        #[arg(long)]
        from: String,
        #[arg(long)]
        to: Option<String>,
        #[arg(long, default_value = "https://zkillboard.com")]
        source: String,
    },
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
        Command::Serve => kb_index::serve(config).await,
        Command::Rebuild => {
            async {
                let store = open_store(&config)?;
                let etl = Etl::open(config.clone(), store, load_dims(&config)?).await?;
                etl.bulk().await
            }
            .await
        }
        Command::Prices { from, to, source } => {
            async {
                let history = PriceHistory::new(config.data_dir.join("prices"));
                let client = reqwest::Client::builder()
                    .user_agent("killapi/0.0.0")
                    .timeout(std::time::Duration::from_secs(60))
                    .build()?;
                for date in date_range(&from, to.as_deref().unwrap_or(&from))? {
                    let count = history.download_day(&client, &source, &date).await?;
                    tracing::info!(%date, count, "downloaded daily price history");
                }
                Ok(())
            }
            .await
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(error = ?error, "index service");
            ExitCode::FAILURE
        }
    }
}
