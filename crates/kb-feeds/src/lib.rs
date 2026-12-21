mod adapter;
mod config;
mod enqueue;
mod killmail_stream;
mod peer;
mod r2z2;
mod socketkill;
mod state;
mod supervisor;
mod war_killmails;

#[cfg(test)]
mod peer_tests;
#[cfg(test)]
mod tests;

use crate::adapter::{FeedAdapter, SourceKind};
use crate::enqueue::Enqueuer;
use crate::killmail_stream::KillmailStreamAdapter;
use crate::peer::PeerFollower;
use crate::r2z2::R2z2Adapter;
use crate::socketkill::SocketkillAdapter;
use crate::supervisor::{Supervisor, SupervisorSettings};
use crate::war_killmails::WarKillmailsAdapter;
pub use config::{Config, PeerConfig};
use kb_core::http::{Client as InternalClient, metrics_recorder, serve_metrics, shutdown_signal};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

fn build_feeds(config: &Config) -> anyhow::Result<Vec<Arc<dyn FeedAdapter>>> {
    let token = std::env::var(&config.internal_token_env)
        .ok()
        .filter(|token| !token.is_empty())
        .map(Arc::<str>::from);
    let internal = InternalClient::with_token(&config.ingest_url, token)?;
    let enqueuer = Arc::new(Enqueuer::new(internal, config.user_agent.trim()));
    let http = reqwest::Client::builder()
        .user_agent(config.user_agent.trim())
        .connect_timeout(Duration::from_secs(10))
        .build()?;
    let mut feeds: Vec<Arc<dyn FeedAdapter>> = Vec::new();
    for name in &config.failover.order {
        match SourceKind::parse(name).expect("validated source name") {
            SourceKind::R2z2 if config.r2z2.enabled => {
                feeds.push(Arc::new(R2z2Adapter::new(
                    config.r2z2.clone(),
                    http.clone(),
                    enqueuer.clone(),
                    config.r2z2_state_path(),
                )?));
            }
            SourceKind::KillmailStream if config.killmail_stream.enabled => {
                feeds.push(Arc::new(KillmailStreamAdapter::new(
                    config.killmail_stream.clone(),
                    http.clone(),
                    enqueuer.clone(),
                    config.killmail_stream_state_path(),
                )?));
            }
            SourceKind::Socketkill if config.socketkill.enabled => {
                feeds.push(Arc::new(SocketkillAdapter::new(
                    config.socketkill.clone(),
                    http.clone(),
                    enqueuer.clone(),
                )));
            }
            _ => {}
        }
    }
    Ok(feeds)
}

fn build_peers(config: &Config) -> anyhow::Result<Vec<Arc<PeerFollower>>> {
    let token = std::env::var(&config.internal_token_env)
        .ok()
        .filter(|token| !token.is_empty())
        .map(Arc::<str>::from);
    let internal = InternalClient::with_token(&config.ingest_url, token)?;
    let enqueuer = Arc::new(Enqueuer::new(internal, config.user_agent.trim()));
    let http = reqwest::Client::builder()
        .user_agent(config.user_agent.trim())
        .connect_timeout(Duration::from_secs(10))
        .build()?;
    config
        .peers
        .iter()
        .cloned()
        .map(|peer| {
            Ok(Arc::new(PeerFollower::new(
                peer.clone(),
                Duration::from_secs(config.peer_interval_secs),
                Duration::from_secs(config.peer_antientropy_secs),
                config.antientropy_packs,
                http.clone(),
                enqueuer.clone(),
                config.peer_state_path(&peer.name),
            )?))
        })
        .collect()
}

fn build_war_killmails(config: &Config) -> anyhow::Result<Option<Arc<dyn FeedAdapter>>> {
    if !config.war_killmails.enabled {
        return Ok(None);
    }
    let token = std::env::var(&config.internal_token_env)
        .ok()
        .filter(|token| !token.is_empty())
        .map(Arc::<str>::from);
    let internal = InternalClient::with_token(&config.ingest_url, token)?;
    let enqueuer = Arc::new(Enqueuer::new(internal, config.user_agent.trim()));
    let http = reqwest::Client::builder()
        .user_agent(config.user_agent.trim())
        .connect_timeout(Duration::from_secs(10))
        .build()?;
    let adapter: Arc<dyn FeedAdapter> = Arc::new(Arc::new(WarKillmailsAdapter::new(
        config.war_killmails.clone(),
        http,
        enqueuer,
        config.war_killmails_state_path(),
    )?));
    Ok(Some(adapter))
}

pub async fn serve(config: Config) -> anyhow::Result<()> {
    config.validate()?;
    std::fs::create_dir_all(config.state_dir())?;
    let feeds = build_feeds(&config)?;
    let peers = build_peers(&config)?;
    let war_killmails = build_war_killmails(&config)?;
    let metrics = metrics_recorder()?;
    let supervisor = Supervisor::new(feeds, SupervisorSettings::from(&config.failover));
    let cancel = CancellationToken::new();
    let signal_cancel = cancel.clone();
    let signal = tokio::spawn(async move {
        shutdown_signal().await;
        signal_cancel.cancel();
    });
    let metrics_cancel = cancel.clone();
    let metrics_server = serve_metrics(config.metrics_listen, metrics, async move {
        metrics_cancel.cancelled().await;
    });
    let supervisor_cancel = cancel.clone();
    let supervisor_task = async move {
        supervisor.run(supervisor_cancel).await;
        Ok::<(), anyhow::Error>(())
    };
    let mut peer_tasks = tokio::task::JoinSet::new();
    for peer in peers {
        let peer_cancel = cancel.clone();
        peer_tasks.spawn(async move { peer.run(peer_cancel).await });
    }
    let peers_task = async move {
        while let Some(result) = peer_tasks.join_next().await {
            result?;
        }
        Ok::<(), anyhow::Error>(())
    };
    let war_cancel = cancel.clone();
    let war_task = async move {
        if let Some(adapter) = war_killmails {
            let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(async move { while receiver.recv().await.is_some() {} });
            tokio::select! {
                _ = war_cancel.cancelled() => {}
                _ = adapter.run(sender) => {}
            }
            adapter.flush().await;
        } else {
            war_cancel.cancelled().await;
        }
        Ok::<(), anyhow::Error>(())
    };
    let result = tokio::try_join!(metrics_server, supervisor_task, peers_task, war_task);
    cancel.cancel();
    signal.abort();
    let _ = signal.await;
    result?;
    Ok(())
}
