use axum::Router;
use clap::{Parser, Subcommand};
use kb_core::http::{Listeners, serve_all, shutdown_signal};
use kb_testkit::{
    esi::{EsiConfig, EsiMock, RateLimit},
    killmail_stream::{KillmailStreamMock, StreamConfig},
    r2z2::{R2z2Config, R2z2Mock},
    socketkill::{SocketConfig, SocketkillMock},
    sso::{SsoConfig, SsoMock},
};
use mimalloc::MiMalloc;
use std::time::Duration;
use tracing_subscriber::EnvFilter;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

#[derive(Debug, Parser)]
#[command(
    name = "kb-mock",
    about = "Deterministic ESI and killmail feed protocol mocks"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    Esi {
        #[arg(long, default_value = "tcp:127.0.0.1:18080")]
        listen: Vec<String>,
        #[arg(long, default_value_t = 1)]
        seed: u64,
        #[arg(long, default_value = "kb-testkit")]
        secret: String,
        #[arg(long, default_value = "2020-01-01")]
        compat_date: String,
        #[arg(long, default_value_t = 0.0)]
        fail_rate: f64,
        #[arg(long)]
        rate_limit: Option<String>,
        #[arg(long)]
        error_limit_after: Option<u64>,
        #[arg(long, default_value_t = 0)]
        kills: u32,
        #[arg(long, default_value_t = 1)]
        start_id: u32,
        #[arg(long, default_value_t = 42)]
        character_id: u64,
        #[arg(long, default_value_t = 98_000_001)]
        corporation_id: u64,
    },
    R2z2 {
        #[arg(long, default_value = "tcp:127.0.0.1:18081")]
        listen: Vec<String>,
        #[arg(long, default_value_t = 1)]
        seed: u64,
        #[arg(long, default_value = "kb-testkit")]
        secret: String,
        #[arg(long, default_value_t = 0)]
        kills: u32,
        #[arg(long, default_value_t = 1)]
        start_id: u32,
        #[arg(long, default_value_t = false)]
        banned: bool,
    },
    Sso {
        #[arg(long, default_value = "tcp:127.0.0.1:18082")]
        listen: Vec<String>,
        #[arg(long, default_value = "http://127.0.0.1:18082")]
        base_url: String,
        #[arg(long, default_value = "test-client")]
        client_id: String,
        #[arg(long, default_value = "test-secret")]
        client_secret: String,
        #[arg(long, default_value_t = 42)]
        character_id: u64,
        #[arg(long, default_value = "Test Character")]
        character_name: String,
        #[arg(long, default_value_t = 98_000_001)]
        corporation_id: u64,
        #[arg(long, default_value_t = 3_600)]
        expires_in: u64,
    },
    KillmailStream {
        #[arg(long, default_value = "tcp:127.0.0.1:18083")]
        listen: Vec<String>,
        #[arg(long, default_value_t = 1)]
        seed: u64,
        #[arg(long, default_value = "kb-testkit")]
        secret: String,
        #[arg(long, default_value_t = 60)]
        poll_timeout_secs: u64,
        #[arg(long, default_value_t = 100)]
        max_items: usize,
        #[arg(long, default_value_t = 0)]
        kills: u32,
        #[arg(long, default_value_t = 1)]
        start_id: u32,
    },
    Socketkill {
        #[arg(long, default_value = "tcp:127.0.0.1:18084")]
        listen: Vec<String>,
        #[arg(long, default_value_t = 1)]
        seed: u64,
        #[arg(long, default_value = "kb-testkit")]
        secret: String,
        #[arg(long, default_value_t = 5_000)]
        ping_interval_ms: u64,
        #[arg(long, default_value_t = 35)]
        poll_timeout_secs: u64,
        #[arg(long, default_value_t = 0)]
        kills: u32,
        #[arg(long, default_value_t = 1)]
        start_id: u32,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .json()
        .init();
    match Cli::parse().command {
        Command::Esi {
            listen,
            seed,
            secret,
            compat_date,
            fail_rate,
            rate_limit,
            error_limit_after,
            kills,
            start_id,
            character_id,
            corporation_id,
        } => {
            let rate_limit = rate_limit
                .map(|value| value.parse::<RateLimit>())
                .transpose()
                .map_err(|error| anyhow::anyhow!(error))?;
            let mock = EsiMock::with_config(EsiConfig {
                seed,
                secret,
                compat_date,
                fail_rate,
                rate_limit,
                error_limit_after,
                default_character_id: character_id,
                default_corporation_id: corporation_id,
                ..EsiConfig::default()
            });
            seed_kills(kills, start_id, |id| {
                mock.insert(id);
            });
            serve(mock.router(), listen).await?;
        }
        Command::R2z2 {
            listen,
            seed,
            secret,
            kills,
            start_id,
            banned,
        } => {
            let mock = R2z2Mock::with_config(R2z2Config { seed, secret });
            seed_kills(kills, start_id, |id| {
                mock.push(id);
            });
            mock.set_banned(banned);
            serve(mock.router(), listen).await?;
        }
        Command::Sso {
            listen,
            base_url,
            client_id,
            client_secret,
            character_id,
            character_name,
            corporation_id,
            expires_in,
        } => {
            let mock = SsoMock::with_config(SsoConfig {
                base_url,
                client_id,
                client_secret,
                character_id,
                character_name,
                corporation_id,
                expires_in,
            });
            serve(mock.router(), listen).await?;
        }
        Command::KillmailStream {
            listen,
            seed,
            secret,
            poll_timeout_secs,
            max_items,
            kills,
            start_id,
        } => {
            let mock = KillmailStreamMock::with_config(StreamConfig {
                seed,
                secret,
                poll_timeout: Duration::from_secs(poll_timeout_secs),
                max_items,
            });
            seed_kills(kills, start_id, |id| {
                mock.push(id);
            });
            serve(mock.router(), listen).await?;
        }
        Command::Socketkill {
            listen,
            seed,
            secret,
            ping_interval_ms,
            poll_timeout_secs,
            kills,
            start_id,
        } => {
            let mock = SocketkillMock::with_config(SocketConfig {
                seed,
                secret,
                ping_interval: Duration::from_millis(ping_interval_ms),
                poll_timeout: Duration::from_secs(poll_timeout_secs),
                ..SocketConfig::default()
            });
            seed_kills(kills, start_id, |id| {
                mock.push(id);
            });
            serve(mock.router(), listen).await?;
        }
    }
    Ok(())
}

fn seed_kills(count: u32, start_id: u32, mut insert: impl FnMut(u32)) {
    for offset in 0..count {
        insert(start_id.saturating_add(offset));
    }
}

async fn serve(app: Router, entries: Vec<String>) -> anyhow::Result<()> {
    let listeners = Listeners(
        entries
            .iter()
            .map(|entry| entry.parse())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error: String| anyhow::anyhow!(error))?,
    );
    tracing::info!(listeners = ?listeners.0, "mock listening");
    serve_all(&listeners, app, shutdown_signal()).await
}
