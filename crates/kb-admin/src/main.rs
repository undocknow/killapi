use clap::{Args, Parser, Subcommand};
use kb_admin::{backfill, bench, dims_fetch, fixture, gapfill, keys, requeue, schema_watch};
use mimalloc::MiMalloc;
use std::{path::PathBuf, process::ExitCode};

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

#[derive(Debug, Parser)]
#[command(
    name = "kb-admin",
    about = "killapi offline administration and data tools"
)]
pub struct Cli {
    /// Required by EVE Ref, R2Z2, ESI, and the SDE download server.
    #[arg(long, global = true, env = "KB_USER_AGENT")]
    pub user_agent: Option<String>,
    #[arg(
        long,
        global = true,
        default_value = "unix:/run/killapi/ingest-internal.sock"
    )]
    pub ingest_url: String,
    #[arg(long, global = true, default_value = "KB_INTERNAL_TOKEN")]
    pub internal_token_env: String,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    Backfill {
        #[command(subcommand)]
        command: BackfillCommand,
    },
    Gapfill {
        #[command(subcommand)]
        command: GapfillCommand,
    },
    Key {
        #[command(subcommand)]
        command: KeyCommand,
    },
    Dims {
        #[command(subcommand)]
        command: DimsCommand,
    },
    SchemaWatch(SchemaWatchArgs),
    Bench {
        #[command(subcommand)]
        command: BenchCommand,
    },
    Fixture(FixtureArgs),
    /// Replay unique ids from the tier's quarantine.log to stdout, one per line.
    RequeueQuarantine(RequeueQuarantineArgs),
}

#[derive(Debug, Subcommand)]
pub enum BackfillCommand {
    Everef(EverefArgs),
}

#[derive(Debug, Args)]
pub struct EverefArgs {
    #[arg(long)]
    pub from: String,
    #[arg(long)]
    pub to: String,
    #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u8).range(1..=4))]
    pub concurrency: u8,
    #[arg(long, default_value = "backfill.json")]
    pub state: PathBuf,
    #[arg(long, default_value = "https://data.everef.net")]
    pub base_url: String,
    /// POST append frames to a running kb-store instead of stdout.
    #[arg(long)]
    pub store_url: Option<String>,
}

#[derive(Debug, Subcommand)]
pub enum GapfillCommand {
    R2z2(R2z2Args),
    Peer(PeerArgs),
}

#[derive(Debug, Args)]
pub struct PeerArgs {
    #[arg(long)]
    pub base_url: String,
    #[arg(long)]
    pub from_pack: u32,
    #[arg(long)]
    pub to_pack: u32,
    #[arg(long, default_value = "file:/var/lib/killapi")]
    pub store_view: String,
}

#[derive(Debug, Args)]
pub struct R2z2Args {
    #[arg(long)]
    pub from: String,
    #[arg(long)]
    pub to: String,
    #[arg(long, default_value = "https://r2z2.zkillboard.com")]
    pub base_url: String,
    #[arg(long, default_value = "file:/var/lib/killapi")]
    pub store_view: String,
}

#[derive(Debug, Subcommand)]
pub enum KeyCommand {
    Create {
        #[arg(long)]
        name: String,
        #[arg(long, default_value_t = 600)]
        rate_per_hour: u32,
        #[arg(long, default_value_t = 100)]
        burst: u32,
    },
    List,
    Revoke {
        hash: String,
    },
    Unsuspend {
        hash: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum DimsCommand {
    Fetch {
        #[arg(long)]
        out: PathBuf,
        #[arg(long, default_value = "https://sde.evetech.net/tranquility/latest/")]
        url: String,
    },
}

#[derive(Debug, Args)]
pub struct FixtureArgs {
    /// EVE Ref archive date (YYYY-MM-DD).
    #[arg(long)]
    pub date: String,
    /// JSON array destination; at most --limit real killmail bodies.
    #[arg(long)]
    pub out: PathBuf,
    #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u8).range(1..=20))]
    pub limit: u8,
    #[arg(long, default_value = "https://data.everef.net")]
    pub base_url: String,
}

#[derive(Debug, Args)]
pub struct RequeueQuarantineArgs {
    pub tier: String,
    #[arg(long, default_value = "/var/lib/killapi")]
    pub data_dir: PathBuf,
}

#[derive(Debug, Args)]
pub struct SchemaWatchArgs {
    #[arg(long, default_value = "https://esi.evetech.net")]
    pub base_url: String,
    #[arg(long, default_value = "/var/lib/killapi")]
    pub data_dir: PathBuf,
}

#[derive(Debug, Subcommand)]
pub enum BenchCommand {
    Lookup {
        #[arg(long, default_value_t = 100_000)]
        n: usize,
        #[arg(long, default_value = "/var/lib/killapi")]
        data_dir: PathBuf,
        #[arg(long, default_value_t = 256 * 1024 * 1024)]
        block_cache_bytes: u64,
        /// Sample IDs from records actually present rather than the whole ID range.
        #[arg(long)]
        present: bool,
    },
    Sse {
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        url: String,
        #[arg(long, default_value_t = 20_000)]
        conns: usize,
        #[arg(long, default_value_t = 50)]
        events: usize,
        #[arg(long)]
        pid: Option<u32>,
        #[arg(long, default_value_t = 600)]
        rss_mb: u64,
        #[arg(long, default_value_t = 1_000)]
        max_event_latency_ms: u64,
        #[arg(long, default_value_t = 45)]
        heartbeat_timeout_secs: u64,
        #[arg(long)]
        start_file: Option<PathBuf>,
    },
}

fn print_json(value: &serde_json::Value) -> anyhow::Result<()> {
    println!("{}", serde_json::to_string(value)?);
    Ok(())
}

async fn run(cli: Cli) -> anyhow::Result<u8> {
    let agent = cli.user_agent.clone().unwrap_or_default();
    match cli.command {
        Command::Backfill {
            command: BackfillCommand::Everef(args),
        } => {
            backfill::run(backfill::BackfillOptions {
                base_url: args.base_url,
                from: args.from,
                to: args.to,
                concurrency: usize::from(args.concurrency),
                state: args.state,
                user_agent: agent.clone(),
                store_url: args.store_url,
                internal_token_env: cli.internal_token_env.clone(),
            })
            .await?;
            Ok(0)
        }
        Command::Gapfill {
            command: GapfillCommand::R2z2(args),
        } => {
            let result = gapfill::run(gapfill::GapfillOptions {
                base_url: args.base_url,
                ingest_url: cli.ingest_url.clone(),
                store_view: args.store_view,
                internal_token_env: cli.internal_token_env.clone(),
                from: args.from,
                to: args.to,
                user_agent: agent.clone(),
            })
            .await?;
            print_json(&result)?;
            Ok(0)
        }
        Command::Gapfill {
            command: GapfillCommand::Peer(args),
        } => {
            let result = gapfill::run_peer(gapfill::PeerGapfillOptions {
                base_url: args.base_url,
                ingest_url: cli.ingest_url.clone(),
                store_view: args.store_view,
                internal_token_env: cli.internal_token_env.clone(),
                from_pack: args.from_pack,
                to_pack: args.to_pack,
                user_agent: agent.clone(),
            })
            .await?;
            print_json(&result)?;
            Ok(0)
        }
        Command::Key { command } => {
            let result = match command {
                KeyCommand::Create {
                    name,
                    rate_per_hour,
                    burst,
                } => {
                    keys::create(
                        &cli.ingest_url,
                        &cli.internal_token_env,
                        &name,
                        rate_per_hour,
                        burst,
                    )
                    .await?
                }
                KeyCommand::List => keys::list(&cli.ingest_url, &cli.internal_token_env).await?,
                KeyCommand::Revoke { hash } => {
                    keys::revoke(&cli.ingest_url, &cli.internal_token_env, &hash).await?
                }
                KeyCommand::Unsuspend { hash } => {
                    keys::unsuspend(&cli.ingest_url, &cli.internal_token_env, &hash).await?
                }
            };
            print_json(&result)?;
            Ok(0)
        }
        Command::Dims {
            command: DimsCommand::Fetch { out, url },
        } => {
            let dims = dims_fetch::fetch(dims_fetch::FetchOptions {
                out: out.clone(),
                url,
                user_agent: agent.clone(),
            })
            .await?;
            print_json(&serde_json::json!({
                "build": dims.build, "systems": dims.systems.len(), "types": dims.types.len(),
                "path": out.join("dims.json"),
            }))?;
            Ok(0)
        }
        Command::Fixture(args) => {
            let result = fixture::run(fixture::FixtureOptions {
                base_url: args.base_url,
                date: args.date,
                out: args.out,
                limit: usize::from(args.limit),
                user_agent: agent.clone(),
            })
            .await?;
            print_json(&result)?;
            Ok(0)
        }
        Command::RequeueQuarantine(args) => {
            let ids = requeue::run(requeue::RequeueOptions {
                data_dir: args.data_dir,
                tier: args.tier,
            })?;
            for id in ids {
                println!("{id}");
            }
            Ok(0)
        }
        Command::SchemaWatch(args) => {
            let (changed, report) = schema_watch::run(schema_watch::WatchOptions {
                base_url: args.base_url,
                data_dir: args.data_dir,
                user_agent: agent.clone(),
            })
            .await?;
            print_json(&report)?;
            Ok(if changed { 3 } else { 0 })
        }
        Command::Bench { command } => match command {
            BenchCommand::Lookup {
                n,
                data_dir,
                block_cache_bytes,
                present,
            } => {
                print_json(&bench::run(bench::LookupOptions {
                    data_dir,
                    n,
                    block_cache_bytes,
                    present,
                })?)?;
                Ok(0)
            }
            BenchCommand::Sse {
                url,
                conns,
                events,
                pid,
                rss_mb,
                max_event_latency_ms,
                heartbeat_timeout_secs,
                start_file,
            } => {
                print_json(
                    &bench::run_sse(bench::SseOptions {
                        url,
                        conns,
                        events,
                        pid,
                        rss_mb,
                        max_event_latency_ms,
                        heartbeat_timeout_secs,
                        start_file,
                    })
                    .await?,
                )?;
                Ok(0)
            }
        },
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .json()
        .init();
    let cli = Cli::parse();
    match run(cli).await {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            eprintln!("kb-admin: {error:#}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_accepts_all_step8_command_shapes() {
        let cli = Cli::try_parse_from([
            "kb-admin",
            "--user-agent",
            "test-agent",
            "backfill",
            "everef",
            "--from",
            "2024-06-01",
            "--to",
            "2024-06-03",
            "--concurrency",
            "2",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Backfill {
                command: BackfillCommand::Everef(_)
            }
        ));
        assert!(
            Cli::try_parse_from([
                "kb-admin", "gapfill", "r2z2", "--from", "20240101", "--to", "20240102"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "kb-admin",
                "gapfill",
                "peer",
                "--base-url",
                "https://peer.invalid",
                "--from-pack",
                "10",
                "--to-pack",
                "20"
            ])
            .is_ok()
        );
        assert!(Cli::try_parse_from(["kb-admin", "key", "create", "--name", "test"]).is_ok());
        assert!(Cli::try_parse_from(["kb-admin", "dims", "fetch", "--out", "sde"]).is_ok());
        assert!(Cli::try_parse_from(["kb-admin", "schema-watch"]).is_ok());
        assert!(Cli::try_parse_from(["kb-admin", "bench", "lookup", "--n", "10"]).is_ok());
        assert!(
            Cli::try_parse_from([
                "kb-admin", "bench", "sse", "--conns", "20", "--events", "50"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "kb-admin",
                "fixture",
                "--date",
                "2008-01-01",
                "--out",
                "2008.json",
                "--limit",
                "3"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "kb-admin",
                "requeue-quarantine",
                "index",
                "--data-dir",
                "data"
            ])
            .is_ok()
        );
    }

    #[test]
    fn cli_rejects_more_than_four_downloads() {
        assert!(
            Cli::try_parse_from([
                "kb-admin",
                "backfill",
                "everef",
                "--from",
                "2024-01-01",
                "--to",
                "2024-01-01",
                "--concurrency",
                "5",
            ])
            .is_err()
        );
    }
}
