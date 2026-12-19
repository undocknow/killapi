use kb_core::http::Listeners;
use serde::Deserialize;
use std::{net::SocketAddr, path::PathBuf};

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct Config {
    pub data_dir: PathBuf,
    pub store_view: String,
    pub listen: Listeners,
    pub metrics_listen: SocketAddr,
    pub block_cache_bytes: u64,
    pub io_threads: usize,
    pub io_queue: usize,
    pub internal_token_env: String,
    pub dims_path: Option<PathBuf>,
    pub max_conns: usize,
    pub max_conns_per_ip: usize,
    pub max_body_conns: usize,
    pub shards: usize,
    pub client_queue_frames: usize,
    pub max_lifetime_secs: u64,
    pub heartbeat_secs: u64,
    pub max_since_age_hours: u64,
    pub poll_interval_ms: u64,
    pub broadcast_capacity: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: "/var/lib/killapi".into(),
            store_view: "file:/var/lib/killapi".into(),
            listen: Listeners(vec![
                "unix:/run/killapi/stream.sock"
                    .parse()
                    .expect("valid default listener"),
            ]),
            metrics_listen: "127.0.0.1:9106"
                .parse()
                .expect("valid default metrics address"),
            block_cache_bytes: 256 * 1024 * 1024,
            io_threads: 8,
            io_queue: 256,
            internal_token_env: "KB_INTERNAL_TOKEN".into(),
            dims_path: None,
            max_conns: 50_000,
            max_conns_per_ip: 20,
            max_body_conns: 200,
            shards: 4,
            client_queue_frames: 64,
            max_lifetime_secs: 3_300,
            heartbeat_secs: 15,
            max_since_age_hours: 168,
            poll_interval_ms: 20,
            broadcast_capacity: 10_000,
        }
    }
}

impl Config {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.listen.0.is_empty(),
            "at least one listener is required"
        );
        anyhow::ensure!(self.max_conns > 0, "max_conns must be nonzero");
        anyhow::ensure!(
            self.max_conns_per_ip > 0,
            "max_conns_per_ip must be nonzero"
        );
        anyhow::ensure!(self.max_body_conns > 0, "max_body_conns must be nonzero");
        anyhow::ensure!(self.shards > 0, "shards must be nonzero");
        anyhow::ensure!(
            self.client_queue_frames > 0,
            "client_queue_frames must be nonzero"
        );
        anyhow::ensure!(
            self.max_lifetime_secs > 0,
            "max_lifetime_secs must be nonzero"
        );
        anyhow::ensure!(self.heartbeat_secs > 0, "heartbeat_secs must be nonzero");
        anyhow::ensure!(
            self.max_since_age_hours > 0,
            "max_since_age_hours must be nonzero"
        );
        anyhow::ensure!(
            self.poll_interval_ms > 0,
            "poll_interval_ms must be nonzero"
        );
        anyhow::ensure!(
            self.broadcast_capacity > 0,
            "broadcast_capacity must be nonzero"
        );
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

    pub fn dimensions_path(&self) -> PathBuf {
        self.dims_path
            .clone()
            .unwrap_or_else(|| self.data_dir.join("sde").join("dims.json"))
    }
}
