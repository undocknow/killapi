use clap::{Parser, Subcommand};
use kb_core::store::StoreError;
use kb_store::{Config, Store, service, verify};
use mimalloc::MiMalloc;
use std::path::PathBuf;
use std::process::ExitCode;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

#[derive(Parser)]
#[command(name = "kb-store", about = "killapi sole store writer")]
struct Cli {
    #[arg(long, default_value = "/etc/killapi/store.toml", global = true)]
    config: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Serve,
    Import,
    Verify,
    SealNow,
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
            tracing::error!(%error, "load configuration");
            return ExitCode::from(1);
        }
    };
    match cli.command {
        Command::Serve => match Store::open(config.clone()) {
            Ok(store) => match service::serve(config, store).await {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    tracing::error!(%error, "store server stopped");
                    ExitCode::from(1)
                }
            },
            Err(error) => open_failure(error),
        },
        Command::Import => match Store::open(config) {
            Ok(mut store) => match store.import(std::io::stdin().lock()) {
                Ok(summary) => {
                    println!(
                        "{}",
                        serde_json::to_string(&summary).expect("serialize import summary")
                    );
                    ExitCode::SUCCESS
                }
                Err(error) => command_failure(error),
            },
            Err(error) => open_failure(error),
        },
        Command::Verify => match Store::open(config) {
            Ok(store) => {
                let report = verify::verify(&store);
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report).expect("serialize verify report")
                );
                if report.ok {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::from(1)
                }
            }
            Err(error) => {
                let report = verify::VerifyReport::open_error(&error);
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report).expect("serialize verify report")
                );
                if matches!(error, StoreError::Integrity(_)) {
                    ExitCode::from(2)
                } else {
                    ExitCode::from(1)
                }
            }
        },
        Command::SealNow => match Store::open(config) {
            Ok(mut store) => match store.seal_now().and_then(|()| store.sync_events()) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => command_failure(error),
            },
            Err(error) => open_failure(error),
        },
    }
}

fn open_failure(error: StoreError) -> ExitCode {
    tracing::error!(%error, "open store");
    if matches!(error, StoreError::Integrity(_)) {
        ExitCode::from(2)
    } else {
        ExitCode::from(1)
    }
}

fn command_failure(error: StoreError) -> ExitCode {
    tracing::error!(%error, "store command failed");
    if matches!(error, StoreError::Integrity(_)) {
        ExitCode::from(2)
    } else {
        ExitCode::from(1)
    }
}
