use serde::Deserialize;
use std::{net::SocketAddr, path::PathBuf};

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct Config {
    pub data_dir: PathBuf,
    pub store_view: String,
    pub clickhouse_url: String,
    pub clickhouse_user: String,
    pub clickhouse_password_env: String,
    pub items: bool,
    pub batch_events: usize,
    pub batch_ms: u64,
    pub metrics_listen: SocketAddr,
    pub block_cache_bytes: u64,
    pub io_threads: usize,
    pub io_queue: usize,
    pub internal_token_env: String,
    pub bulk_concurrency: usize,
    pub rebuild_grace_secs: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: "/var/lib/killapi".into(),
            store_view: "file:/var/lib/killapi".into(),
            clickhouse_url: "http://127.0.0.1:8123".into(),
            clickhouse_user: "kb_etl".into(),
            clickhouse_password_env: "KB_CH_ETL_PASSWORD".into(),
            items: true,
            batch_events: 2_000,
            batch_ms: 2_000,
            metrics_listen: "127.0.0.1:9108".parse().expect("valid metrics address"),
            block_cache_bytes: 256 * 1024 * 1024,
            io_threads: 8,
            io_queue: 256,
            internal_token_env: "KB_INTERNAL_TOKEN".into(),
            bulk_concurrency: 4,
            rebuild_grace_secs: 3_600,
        }
    }
}

impl Config {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.clickhouse_url.is_empty(),
            "clickhouse_url is required"
        );
        anyhow::ensure!(
            !self.clickhouse_user.is_empty(),
            "clickhouse_user is required"
        );
        anyhow::ensure!(self.batch_events > 0, "batch_events must be nonzero");
        anyhow::ensure!(self.batch_ms > 0, "batch_ms must be nonzero");
        anyhow::ensure!(self.io_threads > 0, "io_threads must be nonzero");
        anyhow::ensure!(self.io_queue > 0, "io_queue must be nonzero");
        anyhow::ensure!(
            self.bulk_concurrency > 0 && self.bulk_concurrency <= 4,
            "bulk_concurrency must be between 1 and 4"
        );
        anyhow::ensure!(
            self.store_view.starts_with("file:")
                || self.store_view.starts_with("unix:")
                || self.store_view.starts_with("http://")
                || self.store_view.starts_with("https://"),
            "store_view must start with file:, unix:, http://, or https://"
        );
        Ok(())
    }
}
