use crate::adapter::{
    ActivitySink, FeedAdapter, FeedError, SourceKind, bounded_body, note_error, note_items,
    note_skipped, note_success, record_error, record_items, record_success, send,
};
use crate::config::KillmailStreamConfig;
use crate::enqueue::{Enqueuer, Pair};
use crate::state::{load_json, save_json};
use async_trait::async_trait;
use kb_core::ids::{Hash20, KillId};
use rand::Rng as _;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

const MAX_POLL_BYTES: usize = 16 * 1024 * 1024;
const INITIAL_BACKOFF: Duration = Duration::from_secs(5);
const MAX_BACKOFF: Duration = Duration::from_secs(120);

#[derive(Debug, Deserialize, Serialize)]
struct QueueState {
    queue_id: String,
}

#[derive(Deserialize)]
struct StreamRecord {
    killmail_id: KillId,
    #[serde(default)]
    zkb: Option<Zkb>,
}

#[derive(Deserialize)]
struct Zkb {
    #[serde(default)]
    hash: Option<Hash20>,
}

pub(crate) struct KillmailStreamAdapter {
    config: KillmailStreamConfig,
    client: Client,
    enqueuer: Arc<Enqueuer>,
    queue_id: String,
}

impl KillmailStreamAdapter {
    pub(crate) fn new(
        config: KillmailStreamConfig,
        client: Client,
        enqueuer: Arc<Enqueuer>,
        state_path: PathBuf,
    ) -> anyhow::Result<Self> {
        let saved: Option<QueueState> = load_json(&state_path)?;
        let configured = config.queue_id.trim();
        let queue_id = if !configured.is_empty() {
            configured.to_owned()
        } else if let Some(saved) = saved {
            saved.queue_id
        } else {
            let random: [u8; 24] = rand::rng().random();
            hex::encode(random)
        };
        if queue_id.is_empty() || queue_id.len() > 128 {
            anyhow::bail!("killmail.stream queue ID must contain 1..=128 bytes");
        }
        save_json(
            &state_path,
            &QueueState {
                queue_id: queue_id.clone(),
            },
        )?;
        Ok(Self {
            config,
            client,
            enqueuer,
            queue_id,
        })
    }

    fn poll_url(&self) -> String {
        format!(
            "{}/poll/{}",
            self.config.base_url.trim_end_matches('/'),
            self.queue_id
        )
    }

    async fn poll(&self) -> Result<(Vec<Pair>, usize), FeedError> {
        let response = send(
            self.client.get(self.poll_url()),
            Duration::from_secs(self.config.poll_timeout_secs),
        )
        .await?;
        let status = response.status();
        let body = bounded_body(response, MAX_POLL_BYTES).await?;
        if !status.is_success() {
            return Err(FeedError::status(status));
        }
        let records: Vec<StreamRecord> =
            serde_json::from_slice(&body).map_err(|error| FeedError::new("decode", error))?;
        let mut pairs = Vec::with_capacity(records.len());
        let mut skipped = 0;
        for record in records {
            if let Some(hash) = record.zkb.and_then(|zkb| zkb.hash) {
                pairs.push(Pair {
                    id: record.killmail_id,
                    hash,
                });
            } else {
                skipped += 1;
            }
        }
        Ok((pairs, skipped))
    }

    async fn pause(activity: &ActivitySink, error: FeedError, backoff: &mut Duration) {
        note_error(activity, SourceKind::KillmailStream, error);
        tokio::time::sleep(*backoff).await;
        *backoff = (*backoff * 2).min(MAX_BACKOFF);
    }

    #[cfg(test)]
    pub(crate) fn queue_id(&self) -> &str {
        &self.queue_id
    }
}

#[async_trait]
impl FeedAdapter for KillmailStreamAdapter {
    fn kind(&self) -> SourceKind {
        SourceKind::KillmailStream
    }

    async fn run(&self, activity: ActivitySink) {
        let mut backoff = INITIAL_BACKOFF;
        let mut pending = Vec::new();
        loop {
            if !pending.is_empty() {
                match self.enqueuer.enqueue("killmail_stream", &pending).await {
                    Ok(()) => {
                        note_items(&activity, SourceKind::KillmailStream, pending.len());
                        pending.clear();
                    }
                    Err(error) => Self::pause(&activity, error, &mut backoff).await,
                }
                continue;
            }
            match self.poll().await {
                Ok((pairs, skipped)) => {
                    note_success(&activity, SourceKind::KillmailStream);
                    for _ in 0..skipped {
                        note_skipped("no_hash");
                    }
                    pending = pairs;
                    backoff = INITIAL_BACKOFF;
                }
                Err(error) => Self::pause(&activity, error, &mut backoff).await,
            }
        }
    }

    async fn probe(&self) -> Result<usize, FeedError> {
        match self.poll().await {
            Ok((pairs, skipped)) => {
                record_success(SourceKind::KillmailStream);
                for _ in 0..skipped {
                    note_skipped("no_hash");
                }
                let count = pairs.len();
                if let Err(error) = self.enqueuer.enqueue("killmail_stream", &pairs).await {
                    record_error(SourceKind::KillmailStream, &error);
                    return Err(error);
                }
                record_items(SourceKind::KillmailStream, count);
                Ok(count)
            }
            Err(error) => {
                record_error(SourceKind::KillmailStream, &error);
                Err(error)
            }
        }
    }
}
