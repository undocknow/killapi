use serde::Deserialize;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::PathBuf;

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct Config {
    pub data_dir: PathBuf,
    pub ingest_url: String,
    pub metrics_listen: SocketAddr,
    pub internal_token_env: String,
    pub user_agent: String,
    pub failover: FailoverConfig,
    pub r2z2: R2z2Config,
    pub killmail_stream: KillmailStreamConfig,
    pub socketkill: SocketkillConfig,
    pub war_killmails: WarKillmailsConfig,
    pub peer_interval_secs: u64,
    pub peer_antientropy_secs: u64,
    pub antientropy_packs: usize,
    pub peers: Vec<PeerConfig>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct PeerConfig {
    pub name: String,
    pub base_url: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct FailoverConfig {
    pub order: Vec<String>,
    pub dead_after_errors_secs: u64,
    pub dead_after_silent_secs: u64,
    pub probe_primary_secs: u64,
    pub min_dwell_secs: u64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct R2z2Config {
    pub enabled: bool,
    pub base_url: String,
    pub idle_sleep_ms: u64,
    pub drain_sleep_ms: u64,
    pub max_rps: u32,
    pub gapfill_days: u32,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct KillmailStreamConfig {
    pub enabled: bool,
    pub base_url: String,
    pub queue_id: String,
    pub poll_timeout_secs: u64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct SocketkillConfig {
    pub enabled: bool,
    pub base_url: String,
    pub origin: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct WarKillmailsConfig {
    pub enabled: bool,
    pub base_url: String,
    /// Additional wars to poll. The ESI war directory is always refreshed.
    pub war_ids: Vec<u64>,
    pub poll_interval_secs: u64,
    pub request_timeout_secs: u64,
    pub request_interval_ms: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: "/var/lib/killapi".into(),
            ingest_url: "unix:/run/killapi/ingest-internal.sock".into(),
            metrics_listen: "127.0.0.1:9105".parse().expect("default metrics address"),
            internal_token_env: "KB_INTERNAL_TOKEN".into(),
            user_agent: String::new(),
            failover: FailoverConfig::default(),
            r2z2: R2z2Config::default(),
            killmail_stream: KillmailStreamConfig::default(),
            socketkill: SocketkillConfig::default(),
            war_killmails: WarKillmailsConfig::default(),
            peer_interval_secs: 30,
            peer_antientropy_secs: 3_600,
            antientropy_packs: 8,
            peers: Vec::new(),
        }
    }
}

impl Default for PeerConfig {
    fn default() -> Self {
        Self {
            name: String::new(),
            base_url: String::new(),
        }
    }
}

impl Default for FailoverConfig {
    fn default() -> Self {
        Self {
            order: vec!["r2z2".into(), "killmail_stream".into(), "socketkill".into()],
            dead_after_errors_secs: 120,
            dead_after_silent_secs: 900,
            probe_primary_secs: 600,
            min_dwell_secs: 300,
        }
    }
}

impl Default for R2z2Config {
    fn default() -> Self {
        Self {
            enabled: true,
            base_url: "https://r2z2.zkillboard.com".into(),
            idle_sleep_ms: 6_000,
            drain_sleep_ms: 100,
            max_rps: 10,
            gapfill_days: 7,
        }
    }
}

impl Default for KillmailStreamConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            base_url: "https://killmail.stream".into(),
            queue_id: String::new(),
            poll_timeout_secs: 75,
        }
    }
}

impl Default for SocketkillConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            base_url: "https://ws.socketkill.com".into(),
            origin: "https://socketkill.com".into(),
        }
    }
}

impl Default for WarKillmailsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            base_url: "https://esi.evetech.net".into(),
            war_ids: Vec::new(),
            poll_interval_secs: 300,
            request_timeout_secs: 30,
            request_interval_ms: 250,
        }
    }
}

impl Config {
    pub fn state_dir(&self) -> PathBuf {
        self.data_dir.join("feeds")
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        if self.user_agent.trim().is_empty() {
            anyhow::bail!("user_agent is required and must not be blank");
        }
        if self.failover.dead_after_errors_secs == 0
            || self.failover.dead_after_silent_secs == 0
            || self.failover.probe_primary_secs == 0
        {
            anyhow::bail!("failover timeouts must be greater than zero");
        }
        if self.r2z2.max_rps == 0 {
            anyhow::bail!("r2z2.max_rps must be greater than zero");
        }
        if self.r2z2.gapfill_days == 0 {
            anyhow::bail!("r2z2.gapfill_days must be greater than zero");
        }
        if self.killmail_stream.poll_timeout_secs == 0 {
            anyhow::bail!("killmail_stream.poll_timeout_secs must be greater than zero");
        }
        if self.war_killmails.poll_interval_secs == 0
            || self.war_killmails.request_timeout_secs == 0
            || self.war_killmails.request_interval_ms == 0
        {
            anyhow::bail!("war_killmails intervals must be greater than zero");
        }
        let mut names = HashSet::new();
        for name in &self.failover.order {
            if !matches!(name.as_str(), "r2z2" | "killmail_stream" | "socketkill") {
                anyhow::bail!("unknown failover source {name:?}");
            }
            if !names.insert(name) {
                anyhow::bail!("duplicate failover source {name:?}");
            }
        }
        for (name, url) in [
            ("r2z2.base_url", self.r2z2.base_url.as_str()),
            (
                "killmail_stream.base_url",
                self.killmail_stream.base_url.as_str(),
            ),
            ("socketkill.base_url", self.socketkill.base_url.as_str()),
            (
                "war_killmails.base_url",
                self.war_killmails.base_url.as_str(),
            ),
        ] {
            if !(url.starts_with("http://") || url.starts_with("https://")) {
                anyhow::bail!("{name} must be an HTTP(S) URL");
            }
        }
        if self.killmail_stream.queue_id.len() > 128 {
            anyhow::bail!("killmail_stream.queue_id must be at most 128 characters");
        }
        if self.peer_interval_secs == 0 || self.peer_antientropy_secs == 0 {
            anyhow::bail!("peer intervals must be greater than zero");
        }
        if self.antientropy_packs == 0 {
            anyhow::bail!("antientropy_packs must be greater than zero");
        }
        let mut peer_names = HashSet::new();
        for peer in &self.peers {
            if peer.name.trim().is_empty() {
                anyhow::bail!("peer name must not be blank");
            }
            if peer.name != peer.name.trim() || peer.name.contains('/') || peer.name.contains('\\')
            {
                anyhow::bail!(
                    "peer name {:?} must be trimmed and contain no path separators",
                    peer.name
                );
            }
            if !peer_names.insert(peer.name.as_str()) {
                anyhow::bail!("duplicate peer {:?}", peer.name);
            }
            if !(peer.base_url.starts_with("http://") || peer.base_url.starts_with("https://")) {
                anyhow::bail!("peer {:?} base_url must be an HTTP(S) URL", peer.name);
            }
        }
        Ok(())
    }

    pub fn r2z2_state_path(&self) -> PathBuf {
        self.state_dir().join("r2z2.json")
    }

    pub fn killmail_stream_state_path(&self) -> PathBuf {
        self.state_dir().join("killmail_stream.json")
    }

    pub fn war_killmails_state_path(&self) -> PathBuf {
        self.state_dir().join("war_killmails.json")
    }

    pub fn peer_state_path(&self, name: &str) -> PathBuf {
        self.state_dir().join(format!("peer-{name}.json"))
    }
}
