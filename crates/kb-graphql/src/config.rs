use kb_core::http::Listeners;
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
    pub listen: Listeners,
    pub metrics_listen: SocketAddr,
    pub cache_ttl_secs: u64,
    pub max_window_days: u64,
    pub block_cache_bytes: u64,
    pub io_threads: usize,
    pub io_queue: usize,
    pub internal_token_env: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: "/var/lib/killapi".into(),
            store_view: "file:/var/lib/killapi".into(),
            clickhouse_url: "http://127.0.0.1:8123".into(),
            clickhouse_user: "kb_graphql".into(),
            clickhouse_password_env: "KB_CH_API_PASSWORD".into(),
            listen: Listeners(vec![
                "unix:/run/killapi/graphql.sock"
                    .parse()
                    .expect("valid default listener"),
            ]),
            metrics_listen: "127.0.0.1:9109"
                .parse()
                .expect("valid default metrics address"),
            cache_ttl_secs: 30,
            max_window_days: 366,
            block_cache_bytes: 256 * 1024 * 1024,
            io_threads: 8,
            io_queue: 256,
            internal_token_env: "KB_INTERNAL_TOKEN".into(),
        }
    }
}

impl Config {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.listen.0.is_empty(),
            "at least one listener is required"
        );
        anyhow::ensure!(
            !self.clickhouse_url.is_empty(),
            "clickhouse_url is required"
        );
        anyhow::ensure!(
            !self.clickhouse_user.is_empty(),
            "clickhouse_user is required"
        );
        anyhow::ensure!(self.cache_ttl_secs > 0, "cache_ttl_secs must be nonzero");
        anyhow::ensure!(self.max_window_days > 0, "max_window_days must be nonzero");
        anyhow::ensure!(self.io_threads > 0, "io_threads must be nonzero");
        anyhow::ensure!(self.io_queue > 0, "io_queue must be nonzero");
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
