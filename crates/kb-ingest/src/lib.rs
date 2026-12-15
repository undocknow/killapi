pub mod api;
pub mod budget;
pub mod config;
pub mod db;
pub mod service;
pub mod worker;
pub mod zkill;

pub use config::Config;
pub use db::Database;
pub use service::Ingest;
pub use worker::{Workers, start};

use kb_core::http::{metrics_recorder, serve_all, serve_metrics, shutdown_signal};

pub async fn serve(config: Config) -> anyhow::Result<()> {
    let ingest = Ingest::open(config).await?;
    let auth = ingest.internal_auth()?;
    let metrics = metrics_recorder()?;
    let workers = start(&ingest)?;
    let public = serve_all(
        &ingest.config.listen,
        api::public_router(ingest.clone()),
        shutdown_signal(),
    );
    let internal = serve_all(
        &ingest.config.internal_listen,
        api::internal_router(ingest.clone(), auth),
        shutdown_signal(),
    );
    let metrics_server = serve_metrics(ingest.config.metrics_listen, metrics, shutdown_signal());
    let result = tokio::try_join!(public, internal, metrics_server);
    workers.shutdown().await;
    result?;
    Ok(())
}
