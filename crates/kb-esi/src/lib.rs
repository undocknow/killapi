pub mod api;
pub mod config;
pub mod crypto;
pub mod db;
pub mod poller;
pub mod service;
pub mod sso;

#[cfg(test)]
mod tests;

pub use config::Config;
pub use db::Database;
pub use poller::Poller;
pub use service::{Esi, Secrets};

use kb_core::http::{metrics_recorder, serve_all, serve_metrics, shutdown_signal};
use tokio_util::sync::CancellationToken;

pub async fn serve(config: Config) -> anyhow::Result<()> {
    let service = Esi::open(config).await?;
    let metrics = metrics_recorder()?;
    let cancel = CancellationToken::new();
    let signal_cancel = cancel.clone();
    let signal = tokio::spawn(async move {
        shutdown_signal().await;
        signal_cancel.cancel();
    });
    let http_cancel = cancel.clone();
    let public = serve_all(
        &service.config.listen,
        api::router(service.clone()),
        async move {
            http_cancel.cancelled().await;
        },
    );
    let metrics_cancel = cancel.clone();
    let metrics_server = serve_metrics(service.config.metrics_listen, metrics, async move {
        metrics_cancel.cancelled().await;
    });
    let poller_cancel = cancel.clone();
    let poller = Poller::new(service.clone()).run(poller_cancel);
    let result = tokio::try_join!(public, metrics_server, poller);
    cancel.cancel();
    signal.abort();
    let _ = signal.await;
    result?;
    service.db.close().await;
    Ok(())
}
