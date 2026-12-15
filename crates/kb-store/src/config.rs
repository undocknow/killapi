use kb_core::http::Listeners;
use kb_core::store::StorePaths;
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::path::PathBuf;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct Config {
    pub data_dir: PathBuf,
    #[serde(serialize_with = "serialize_listeners")]
    pub listen: Listeners,
    pub packs_dir: Option<PathBuf>,
    pub events_dir: Option<PathBuf>,
    pub journal_dir: Option<PathBuf>,
    pub metrics_listen: SocketAddr,
    pub seal_at_utc: String,
    pub journal_roll_bytes: u64,
    pub journal_retention_hours: u64,
    pub pack_gc_grace_secs: u64,
    pub min_free_bytes: u64,
    pub block_cache_bytes: u64,
    pub group_commit_ms: u64,
    pub group_commit_max: usize,
    pub internal_token_env: String,
    pub seal_unsealed_bytes: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: "/var/lib/killapi".into(),
            listen: Listeners(vec![
                "unix:/run/killapi/store.sock"
                    .parse()
                    .expect("valid default listener"),
            ]),
            packs_dir: None,
            events_dir: None,
            journal_dir: None,
            metrics_listen: "127.0.0.1:9101"
                .parse()
                .expect("valid default metrics address"),
            seal_at_utc: "00:10".into(),
            journal_roll_bytes: 64 * 1024 * 1024,
            journal_retention_hours: 72,
            pack_gc_grace_secs: 600,
            min_free_bytes: 5 * 1024 * 1024 * 1024,
            block_cache_bytes: 256 * 1024 * 1024,
            group_commit_ms: 20,
            group_commit_max: 256,
            internal_token_env: "KB_INTERNAL_TOKEN".into(),
            seal_unsealed_bytes: 512 * 1024 * 1024,
        }
    }
}

impl Config {
    pub fn paths(&self) -> StorePaths {
        let root = self.data_dir.join("store");
        StorePaths::with_directories(
            root.clone(),
            self.packs_dir.clone().unwrap_or_else(|| root.join("packs")),
            self.events_dir
                .clone()
                .unwrap_or_else(|| root.join("events")),
            self.journal_dir
                .clone()
                .unwrap_or_else(|| root.join("journal")),
        )
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.group_commit_max > 0,
            "group_commit_max must be nonzero"
        );
        anyhow::ensure!(
            self.journal_roll_bytes >= 16,
            "journal_roll_bytes must be at least 16"
        );
        let (hour, minute) = seal_time(&self.seal_at_utc)?;
        anyhow::ensure!(hour < 24 && minute < 60, "seal_at_utc must be HH:MM UTC");
        Ok(())
    }
}

pub fn seal_time(value: &str) -> anyhow::Result<(u32, u32)> {
    let (hour, minute) = value
        .split_once(':')
        .ok_or_else(|| anyhow::anyhow!("seal_at_utc must be HH:MM"))?;
    anyhow::ensure!(
        hour.len() == 2 && minute.len() == 2,
        "seal_at_utc must be HH:MM"
    );
    let hour: u32 = hour.parse()?;
    let minute: u32 = minute.parse()?;
    anyhow::ensure!(hour < 24 && minute < 60, "seal_at_utc must be HH:MM UTC");
    Ok((hour, minute))
}

pub fn next_seal_epoch(now: u32, seal_at_utc: &str) -> anyhow::Result<u64> {
    let (hour, minute) = seal_time(seal_at_utc)?;
    let now = now as u64;
    let mut target = now / 86_400 * 86_400 + hour as u64 * 3_600 + minute as u64 * 60;
    if target <= now {
        target += 86_400;
    }
    Ok(target)
}

pub fn serialize_listeners<S>(listeners: &Listeners, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    let values: Vec<String> = listeners
        .0
        .iter()
        .map(|listener| match listener {
            kb_core::http::ListenSpec::Unix(path) => format!("unix:{}", path.display()),
            kb_core::http::ListenSpec::Tcp(address) => format!("tcp:{address}"),
        })
        .collect();
    values.serialize(serializer)
}
