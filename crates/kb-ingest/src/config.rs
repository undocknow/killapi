use kb_core::http::Listeners;
use serde::Deserialize;
use std::net::SocketAddr;
use std::path::PathBuf;

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct Config {
    pub data_dir: PathBuf,
    pub store_url: String,
    pub store_view: String,
    pub listen: Listeners,
    pub internal_listen: Listeners,
    pub metrics_listen: SocketAddr,
    pub internal_token_env: String,
    pub esi: EsiConfig,
    pub limits: Limits,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct EsiConfig {
    pub base_url: String,
    pub compat_date: String,
    pub user_agent: String,
    pub tokens_per_window: u32,
    pub window_secs: u64,
    pub untrusted_share: f64,
    pub peer_share: f64,
    pub max_inflight: usize,
    pub request_timeout_secs: u64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct Limits {
    pub max_pending: u64,
    pub submit_max_items: usize,
    pub submit_max_body_bytes: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: "/var/lib/killapi".into(),
            store_url: "unix:/run/killapi/store.sock".into(),
            store_view: "file:/var/lib/killapi".into(),
            listen: Listeners(vec![
                "unix:/run/killapi/ingest.sock"
                    .parse()
                    .expect("valid listener"),
            ]),
            internal_listen: Listeners(vec![
                "unix:/run/killapi/ingest-internal.sock"
                    .parse()
                    .expect("valid listener"),
            ]),
            metrics_listen: "127.0.0.1:9103".parse().expect("valid metrics address"),
            internal_token_env: "KB_INTERNAL_TOKEN".into(),
            esi: EsiConfig::default(),
            limits: Limits::default(),
        }
    }
}

impl Default for EsiConfig {
    fn default() -> Self {
        Self {
            base_url: "https://esi.evetech.net".into(),
            compat_date: "2020-01-01".into(),
            user_agent: String::new(),
            tokens_per_window: 1_800,
            window_secs: 900,
            untrusted_share: 0.2,
            peer_share: 0.2,
            max_inflight: 4,
            request_timeout_secs: 15,
        }
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_pending: 5_000_000,
            submit_max_items: 5000,
            submit_max_body_bytes: 1_048_576,
        }
    }
}

impl Config {
    pub fn database_path(&self) -> PathBuf {
        self.data_dir.join("ingest").join("ingest.sqlite3")
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.listen.0.is_empty(),
            "at least one public listener is required"
        );
        anyhow::ensure!(
            !self.internal_listen.0.is_empty(),
            "at least one internal listener is required"
        );
        anyhow::ensure!(
            !self.internal_token_env.is_empty(),
            "internal_token_env must not be empty"
        );
        anyhow::ensure!(
            self.esi.user_agent.trim().len() > 0,
            "esi.user_agent is required"
        );
        anyhow::ensure!(
            !self.esi.compat_date.is_empty(),
            "esi.compat_date must not be empty"
        );
        anyhow::ensure!(
            self.esi.tokens_per_window > 0,
            "esi.tokens_per_window must be nonzero"
        );
        anyhow::ensure!(self.esi.window_secs > 0, "esi.window_secs must be nonzero");
        anyhow::ensure!(
            self.esi.max_inflight > 0,
            "esi.max_inflight must be nonzero"
        );
        anyhow::ensure!(
            self.esi.request_timeout_secs > 0,
            "esi.request_timeout_secs must be nonzero"
        );
        anyhow::ensure!(
            (0.0..=1.0).contains(&self.esi.untrusted_share)
                && (0.0..=1.0).contains(&self.esi.peer_share)
                && self.esi.untrusted_share + self.esi.peer_share <= 1.0,
            "lane sub-bucket shares must be in 0..=1 and sum to at most one"
        );
        anyhow::ensure!(
            self.limits.max_pending > 0,
            "limits.max_pending must be nonzero"
        );
        anyhow::ensure!(
            self.limits.submit_max_items > 0,
            "limits.submit_max_items must be nonzero"
        );
        anyhow::ensure!(
            self.limits.submit_max_body_bytes > 0,
            "limits.submit_max_body_bytes must be nonzero"
        );
        anyhow::ensure!(
            self.esi.base_url.starts_with("http://") || self.esi.base_url.starts_with("https://"),
            "esi.base_url must be an HTTP URL"
        );
        anyhow::ensure!(
            self.store_url.starts_with("unix:")
                || self.store_url.starts_with("http://")
                || self.store_url.starts_with("https://"),
            "store_url must start with unix:, http://, or https://"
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
