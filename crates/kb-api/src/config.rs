use kb_core::http::Listeners;
use serde::Deserialize;
use std::net::SocketAddr;
use std::path::PathBuf;

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct Config {
    pub data_dir: PathBuf,
    pub store_view: String,
    pub listen: Listeners,
    pub metrics_listen: SocketAddr,
    pub block_cache_bytes: u64,
    pub max_batch_ids: usize,
    pub io_threads: usize,
    pub io_queue: usize,
    pub internal_token_env: String,
    pub dump_dir: PathBuf,
    pub dump_gen_concurrency: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: "/var/lib/killapi".into(),
            store_view: "file:/var/lib/killapi".into(),
            listen: Listeners(vec![
                "unix:/run/killapi/api.sock"
                    .parse()
                    .expect("valid default listener"),
            ]),
            metrics_listen: "127.0.0.1:9102"
                .parse()
                .expect("valid default metrics address"),
            block_cache_bytes: 256 * 1024 * 1024,
            max_batch_ids: 500,
            io_threads: 8,
            io_queue: 256,
            internal_token_env: "KB_INTERNAL_TOKEN".into(),
            dump_dir: "/var/lib/killapi/dump".into(),
            dump_gen_concurrency: 1,
        }
    }
}

impl Config {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.listen.0.is_empty(),
            "at least one listener is required"
        );
        anyhow::ensure!(self.max_batch_ids > 0, "max_batch_ids must be nonzero");
        anyhow::ensure!(self.io_threads > 0, "io_threads must be nonzero");
        anyhow::ensure!(self.io_queue > 0, "io_queue must be nonzero");
        anyhow::ensure!(
            self.dump_gen_concurrency > 0,
            "dump_gen_concurrency must be nonzero"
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
