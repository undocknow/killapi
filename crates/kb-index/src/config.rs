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
    pub clickhouse_timeout_ms: u64,
    pub listen: Listeners,
    pub metrics_listen: SocketAddr,
    pub block_cache_bytes: u64,
    pub io_threads: usize,
    pub io_queue: usize,
    pub internal_token_env: String,
    pub writer_heap_bytes: usize,
    pub writer_threads: usize,
    pub rebuild_heap_bytes: usize,
    pub rebuild_threads: usize,
    pub commit_every_ms: u64,
    pub commit_every_docs: usize,
    pub max_limit: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: "/var/lib/killapi".into(),
            store_view: "file:/var/lib/killapi".into(),
            clickhouse_url: "http://127.0.0.1:8123".into(),
            clickhouse_user: "kb_graphql".into(),
            clickhouse_password_env: "KB_CH_API_PASSWORD".into(),
            clickhouse_timeout_ms: 25_000,
            listen: Listeners(vec![
                "unix:/run/killapi/index.sock"
                    .parse()
                    .expect("valid default listener"),
            ]),
            metrics_listen: "127.0.0.1:9107"
                .parse()
                .expect("valid default metrics address"),
            block_cache_bytes: 256 * 1024 * 1024,
            io_threads: 8,
            io_queue: 256,
            internal_token_env: "KB_INTERNAL_TOKEN".into(),
            writer_heap_bytes: 512 * 1024 * 1024,
            writer_threads: 2,
            rebuild_heap_bytes: 2 * 1024 * 1024 * 1024,
            rebuild_threads: 4,
            commit_every_ms: 2_000,
            commit_every_docs: 5_000,
            max_limit: 200,
        }
    }
}

impl Config {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.listen.0.is_empty(),
            "at least one listener is required"
        );
        anyhow::ensure!(self.io_threads > 0, "io_threads must be nonzero");
        anyhow::ensure!(self.io_queue > 0, "io_queue must be nonzero");
        anyhow::ensure!(self.writer_threads > 0, "writer_threads must be nonzero");
        anyhow::ensure!(self.rebuild_threads > 0, "rebuild_threads must be nonzero");
        anyhow::ensure!(
            self.writer_heap_bytes > 0,
            "writer_heap_bytes must be nonzero"
        );
        anyhow::ensure!(
            self.rebuild_heap_bytes > 0,
            "rebuild_heap_bytes must be nonzero"
        );
        anyhow::ensure!(self.commit_every_ms > 0, "commit_every_ms must be nonzero");
        anyhow::ensure!(
            self.commit_every_docs > 0,
            "commit_every_docs must be nonzero"
        );
        anyhow::ensure!(self.max_limit > 0, "max_limit must be nonzero");
        anyhow::ensure!(
            self.clickhouse_timeout_ms > 0,
            "clickhouse_timeout_ms must be nonzero"
        );
        if !self.clickhouse_url.trim().is_empty() {
            anyhow::ensure!(
                !self.clickhouse_user.trim().is_empty(),
                "clickhouse_user must be nonempty when clickhouse_url is set"
            );
            anyhow::ensure!(
                !self.clickhouse_password_env.trim().is_empty(),
                "clickhouse_password_env must be nonempty when clickhouse_url is set"
            );
        }
        anyhow::ensure!(
            self.store_view.starts_with("file:")
                || self.store_view.starts_with("unix:")
                || self.store_view.starts_with("http://")
                || self.store_view.starts_with("https://"),
            "store_view must start with file:, unix:, http://, or https://"
        );
        Ok(())
    }

    pub fn index_root(&self) -> PathBuf {
        self.data_dir.join("index")
    }
}
