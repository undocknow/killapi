use kb_core::http::Listeners;
use serde::Deserialize;
use std::net::SocketAddr;
use std::path::PathBuf;

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct Config {
    pub data_dir: PathBuf,
    pub ingest_url: String,
    pub store_view: String,
    pub listen: Listeners,
    pub metrics_listen: SocketAddr,
    pub internal_token_env: String,
    pub user_agent: String,
    pub compat_date: String,
    /// Public ESI origin. Overridable for tests; production remains esi.evetech.net.
    pub base_url: String,
    pub request_timeout_secs: u64,
    pub sso: SsoConfig,
    pub feeds: FeedsConfig,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct SsoConfig {
    pub client_id: String,
    pub redirect_uri: String,
    pub metadata_url: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct FeedsConfig {
    pub min_poll_secs: i64,
    pub max_pages_per_cycle: u32,
    pub concurrency: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: "/var/lib/killapi".into(),
            ingest_url: "unix:/run/killapi/ingest-internal.sock".into(),
            store_view: "file:/var/lib/killapi".into(),
            listen: Listeners(vec![
                "unix:/run/killapi/esi.sock"
                    .parse()
                    .expect("valid listener"),
            ]),
            metrics_listen: "127.0.0.1:9104".parse().expect("valid metrics address"),
            internal_token_env: "KB_INTERNAL_TOKEN".into(),
            user_agent: String::new(),
            compat_date: "2020-01-01".into(),
            base_url: "https://esi.evetech.net".into(),
            request_timeout_secs: 15,
            sso: SsoConfig::default(),
            feeds: FeedsConfig::default(),
        }
    }
}

impl Default for SsoConfig {
    fn default() -> Self {
        Self {
            client_id: String::new(),
            redirect_uri: String::new(),
            metadata_url: "https://login.eveonline.com/.well-known/oauth-authorization-server"
                .into(),
        }
    }
}

impl Default for FeedsConfig {
    fn default() -> Self {
        Self {
            min_poll_secs: 300,
            max_pages_per_cycle: 10,
            concurrency: 2,
        }
    }
}

impl Config {
    pub fn database_path(&self) -> PathBuf {
        self.data_dir.join("esi").join("esi.sqlite3")
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.listen.0.is_empty(),
            "at least one listener is required"
        );
        anyhow::ensure!(
            !self.internal_token_env.is_empty(),
            "internal_token_env must not be empty"
        );
        anyhow::ensure!(!self.user_agent.trim().is_empty(), "user_agent is required");
        anyhow::ensure!(
            !self.compat_date.is_empty(),
            "compat_date must not be empty"
        );
        anyhow::ensure!(!self.sso.client_id.is_empty(), "sso.client_id is required");
        anyhow::ensure!(
            !self.sso.redirect_uri.is_empty(),
            "sso.redirect_uri is required"
        );
        anyhow::ensure!(
            self.request_timeout_secs > 0,
            "request_timeout_secs must be nonzero"
        );
        anyhow::ensure!(
            self.feeds.min_poll_secs > 0,
            "feeds.min_poll_secs must be nonzero"
        );
        anyhow::ensure!(
            self.feeds.max_pages_per_cycle > 0,
            "feeds.max_pages_per_cycle must be nonzero"
        );
        anyhow::ensure!(
            self.feeds.concurrency > 0,
            "feeds.concurrency must be nonzero"
        );
        for (name, url) in [
            ("base_url", &self.base_url),
            ("sso.redirect_uri", &self.sso.redirect_uri),
            ("sso.metadata_url", &self.sso.metadata_url),
        ] {
            anyhow::ensure!(
                url.starts_with("http://") || url.starts_with("https://"),
                "{name} must be an HTTP URL"
            );
        }
        anyhow::ensure!(
            self.ingest_url.starts_with("unix:")
                || self.ingest_url.starts_with("http://")
                || self.ingest_url.starts_with("https://"),
            "ingest_url must start with unix:, http://, or https://"
        );
        anyhow::ensure!(
            self.store_view.starts_with("file:")
                || self.store_view.starts_with("http://")
                || self.store_view.starts_with("https://"),
            "store_view must start with file:, http://, or https://"
        );
        Ok(())
    }
}
