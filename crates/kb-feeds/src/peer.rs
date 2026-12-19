use crate::adapter::{FeedError, bounded_body, send};
use crate::config::PeerConfig;
use crate::enqueue::{Enqueuer, Pair};
use crate::state::{load_json, save_json};
use arrow_array::{Array, FixedSizeBinaryArray, UInt32Array};
use bytes::Bytes;
use kb_core::ids::{Hash20, KillId};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rand::Rng as _;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_JSON_BYTES: usize = 4 * 1024 * 1024;
const MAX_BATCH_BYTES: usize = 4 * 1024 * 1024;
const MAX_SHARD_BYTES: usize = 256 * 1024 * 1024;
const FEED_BATCH_SIZE: u64 = 100;
const INITIAL_BACKOFF: Duration = Duration::from_secs(30);
const MAX_BACKOFF: Duration = Duration::from_secs(15 * 60);

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct PeerState {
    #[serde(default)]
    pub(crate) next_seq: u64,
    #[serde(default)]
    pub(crate) store_id: String,
    #[serde(default)]
    pub(crate) shards: BTreeMap<u32, u32>,
}

#[derive(Deserialize)]
struct Status {
    store_id: String,
}

#[derive(Deserialize)]
struct FeedHead {
    seq: u64,
}

#[derive(Deserialize)]
struct FeedEvent {
    seq: u64,
    killmail_id: KillId,
    killmail_hash: Hash20,
}

#[derive(Deserialize)]
struct DumpManifest {
    #[serde(default)]
    schema: u32,
    shards: Vec<DumpShard>,
}

#[derive(Clone, Deserialize)]
struct DumpShard {
    pack: u32,
    r#gen: u32,
    url: String,
}

pub(crate) struct PeerFollower {
    peer: PeerConfig,
    client: reqwest::Client,
    enqueuer: Arc<Enqueuer>,
    state_path: PathBuf,
    state: Mutex<PeerState>,
    interval: Duration,
    antientropy_interval: Duration,
    antientropy_packs: usize,
    last_status: Mutex<Option<Instant>>,
    last_antientropy: Mutex<Option<Instant>>,
}

impl PeerFollower {
    pub(crate) fn new(
        peer: PeerConfig,
        interval: Duration,
        antientropy_interval: Duration,
        antientropy_packs: usize,
        client: reqwest::Client,
        enqueuer: Arc<Enqueuer>,
        state_path: PathBuf,
    ) -> anyhow::Result<Self> {
        let state = load_json(&state_path)?.unwrap_or_default();
        Ok(Self {
            peer,
            client,
            enqueuer,
            state_path,
            state: Mutex::new(state),
            interval,
            antientropy_interval,
            antientropy_packs,
            last_status: Mutex::new(None),
            last_antientropy: Mutex::new(None),
        })
    }

    pub(crate) async fn state(&self) -> PeerState {
        self.state.lock().await.clone()
    }

    fn url(&self, path: &str) -> String {
        if path.starts_with("http://") || path.starts_with("https://") {
            path.to_owned()
        } else if path.starts_with('/') {
            format!("{}{}", self.peer.base_url.trim_end_matches('/'), path)
        } else {
            format!("{}/{}", self.peer.base_url.trim_end_matches('/'), path)
        }
    }

    async fn get(&self, path: &str) -> Result<reqwest::Response, FeedError> {
        send(self.client.get(self.url(path)), REQUEST_TIMEOUT).await
    }

    async fn json<T: DeserializeOwned>(&self, path: &str) -> Result<T, FeedError> {
        let response = self.get(path).await?;
        let status = response.status();
        let body = bounded_body(response, MAX_JSON_BYTES).await?;
        if !status.is_success() {
            return Err(FeedError::status(status));
        }
        serde_json::from_slice(&body).map_err(|error| FeedError::new("decode", error))
    }

    async fn head(&self) -> Result<u64, FeedError> {
        self.json::<FeedHead>("/v1/feed/head")
            .await
            .map(|head| head.seq)
    }

    pub(crate) async fn refresh_store(&self) -> Result<(), FeedError> {
        let status = self.json::<Status>("/v1/status").await?;
        let previous = self.state().await;
        let changed = !previous.store_id.is_empty() && previous.store_id != status.store_id;
        let new_head = if changed {
            Some(self.head().await?)
        } else {
            None
        };
        if previous.store_id != status.store_id {
            self.update_state(|state| {
                state.store_id = status.store_id;
                if let Some(head) = new_head {
                    state.next_seq = head.saturating_add(1);
                    state.shards.clear();
                }
            })
            .await?;
        }
        Ok(())
    }

    pub(crate) async fn update_state(
        &self,
        update: impl FnOnce(&mut PeerState),
    ) -> Result<(), FeedError> {
        let mut state = self.state.lock().await;
        update(&mut state);
        save_json(&self.state_path, &*state).map_err(|error| FeedError::new("state", error))
    }

    async fn live_cycle(&self) -> Result<(), FeedError> {
        let head = self.head().await?;
        let mut next = self.state().await.next_seq;
        if next == 0 {
            next = head.saturating_add(1);
            self.update_state(|state| state.next_seq = next).await?;
        }
        let mut start = next - next % FEED_BATCH_SIZE;
        while start <= head {
            let response = self.get(&format!("/v1/feed/batches/{start}")).await?;
            let status = response.status();
            if status == reqwest::StatusCode::NOT_FOUND {
                return Err(FeedError::status(status));
            }
            let body = bounded_body(response, MAX_BATCH_BYTES).await?;
            if !status.is_success() {
                return Err(FeedError::status(status));
            }
            let mut pairs = Vec::new();
            let mut new_next = next;
            for line in body.split(|byte| *byte == b'\n') {
                if line.is_empty() {
                    continue;
                }
                let event: FeedEvent = serde_json::from_slice(line)
                    .map_err(|error| FeedError::new("decode", error))?;
                if event.seq >= new_next {
                    pairs.push(Pair {
                        id: event.killmail_id,
                        hash: event.killmail_hash,
                    });
                    new_next = event.seq.saturating_add(1);
                }
            }
            if !pairs.is_empty() {
                self.enqueuer.enqueue_peer(&self.peer.name, &pairs).await?;
                metrics::counter!("kb_feed_items_total", "source" => "peer", "peer" => self.peer.name.clone())
                    .increment(pairs.len() as u64);
            }
            self.update_state(|state| state.next_seq = new_next).await?;
            next = new_next;
            if start.saturating_add(FEED_BATCH_SIZE) <= head {
                start = start.saturating_add(FEED_BATCH_SIZE);
            } else {
                break;
            }
        }
        Ok(())
    }

    pub(crate) async fn anti_entropy(&self) -> Result<(), FeedError> {
        let manifest = self.json::<DumpManifest>("/v1/dump/manifest.json").await?;
        if manifest.schema != 1 {
            return Err(FeedError::new(
                "decode",
                format_args!("unsupported dump schema {}", manifest.schema),
            ));
        }
        let mut shards = manifest.shards;
        shards.sort_by_key(|shard| std::cmp::Reverse(shard.pack));
        shards.truncate(self.antientropy_packs);
        let current = self.state().await.shards;
        for shard in shards {
            if current.get(&shard.pack).copied() == Some(shard.r#gen) {
                continue;
            }
            let response = self.get(&shard.url).await?;
            let status = response.status();
            let body = bounded_body(response, MAX_SHARD_BYTES).await?;
            if !status.is_success() {
                return Err(FeedError::status(status));
            }
            let pairs = parquet_pairs(&body).map_err(|error| FeedError::new("parquet", error))?;
            self.enqueuer.enqueue_peer(&self.peer.name, &pairs).await?;
            metrics::counter!("kb_feed_items_total", "source" => "peer", "peer" => self.peer.name.clone())
                .increment(pairs.len() as u64);
            self.update_state(|state| {
                state.shards.insert(shard.pack, shard.r#gen);
            })
            .await?;
        }
        Ok(())
    }

    pub(crate) async fn run_cycle(&self) -> Result<(), FeedError> {
        let status_due = self
            .last_status
            .lock()
            .await
            .is_none_or(|at| at.elapsed() >= Duration::from_secs(3_600));
        if status_due {
            self.refresh_store().await?;
            *self.last_status.lock().await = Some(Instant::now());
        }
        self.live_cycle().await?;
        let anti_entropy_due = self
            .last_antientropy
            .lock()
            .await
            .is_none_or(|at| at.elapsed() >= self.antientropy_interval);
        if anti_entropy_due {
            self.anti_entropy().await?;
            *self.last_antientropy.lock().await = Some(Instant::now());
        }
        Ok(())
    }

    pub(crate) async fn run(self: Arc<Self>, cancel: CancellationToken) {
        let initial = jitter(self.interval);
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep(initial) => {}
        }
        let mut backoff = INITIAL_BACKOFF;
        loop {
            let result = self.run_cycle().await;
            let delay = match result {
                Ok(()) => {
                    backoff = INITIAL_BACKOFF;
                    self.interval
                }
                Err(error) => {
                    metrics::counter!("kb_feed_errors_total", "source" => "peer", "peer" => self.peer.name.clone(), "kind" => error.kind)
                        .increment(1);
                    tracing::warn!(peer = self.peer.name, %error, "peer follow cycle failed");
                    let delay = backoff;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                    delay
                }
            };
            tokio::select! {
                _ = cancel.cancelled() => return,
                _ = tokio::time::sleep(jitter(delay)) => {}
            }
        }
    }
}

fn jitter(duration: Duration) -> Duration {
    let milliseconds = duration.as_millis().min(u64::MAX as u128) as u64;
    let low = milliseconds.saturating_mul(4) / 5;
    let high = milliseconds.saturating_mul(6) / 5;
    if high == 0 {
        Duration::ZERO
    } else {
        Duration::from_millis(rand::rng().random_range(low..=high))
    }
}

pub(crate) fn parquet_pairs(bytes: &[u8]) -> anyhow::Result<Vec<Pair>> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(bytes))?;
    let projection = {
        let schema = builder.metadata().file_metadata().schema_descr();
        let id = schema
            .columns()
            .iter()
            .position(|column| column.name() == "killmail_id")
            .ok_or_else(|| anyhow::anyhow!("Parquet is missing killmail_id"))?;
        let hash = schema
            .columns()
            .iter()
            .position(|column| column.name() == "killmail_hash")
            .ok_or_else(|| anyhow::anyhow!("Parquet is missing killmail_hash"))?;
        ProjectionMask::leaves(schema, [id, hash])
    };
    let reader = builder.with_projection(projection).build()?;
    let mut pairs = Vec::new();
    for batch in reader {
        let batch = batch?;
        let ids = batch
            .column_by_name("killmail_id")
            .ok_or_else(|| anyhow::anyhow!("projected batch is missing killmail_id"))?
            .as_any()
            .downcast_ref::<UInt32Array>()
            .ok_or_else(|| anyhow::anyhow!("killmail_id is not UINT32"))?;
        let hashes = batch
            .column_by_name("killmail_hash")
            .ok_or_else(|| anyhow::anyhow!("projected batch is missing killmail_hash"))?
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .ok_or_else(|| anyhow::anyhow!("killmail_hash is not FIXED_LEN_BYTE_ARRAY(20)"))?;
        if hashes.value_length() != 20 {
            anyhow::bail!("killmail_hash has length {}", hashes.value_length());
        }
        for row in 0..batch.num_rows() {
            if ids.is_null(row) || hashes.is_null(row) {
                anyhow::bail!("id and hash columns must not be null");
            }
            let mut hash = [0_u8; 20];
            hash.copy_from_slice(hashes.value(row));
            pairs.push(Pair {
                id: KillId::try_from(ids.value(row))?,
                hash: Hash20(hash),
            });
        }
    }
    Ok(pairs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, FixedSizeBinaryArray, UInt32Array};
    use arrow_schema::{DataType, Field, Schema};
    use parquet::arrow::ArrowWriter;
    use parquet::basic::Compression;
    use parquet::file::properties::WriterProperties;
    use std::sync::Arc;

    #[test]
    fn parquet_projection_reads_id_and_hash_only() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("killmail_hash", DataType::FixedSizeBinary(20), false),
            Field::new("fmt", DataType::UInt16, false),
            Field::new("killmail_id", DataType::UInt32, false),
        ]));
        let ids = Arc::new(UInt32Array::from(vec![1, 2])) as ArrayRef;
        let hashes = Arc::new(
            FixedSizeBinaryArray::try_from_iter([vec![0x11; 20], vec![0x22; 20]].into_iter())
                .unwrap(),
        ) as ArrayRef;
        let fmts = Arc::new(arrow_array::UInt16Array::from(vec![1, 1])) as ArrayRef;
        let batch =
            arrow_array::RecordBatch::try_new(schema.clone(), vec![hashes, fmts, ids]).unwrap();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(
            &mut bytes,
            schema,
            Some(
                WriterProperties::builder()
                    .set_compression(Compression::UNCOMPRESSED)
                    .build(),
            ),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let pairs = parquet_pairs(&bytes).unwrap();
        assert_eq!(pairs.len(), 2);
        assert_eq!(pairs[0].id.0, 1);
        assert_eq!(pairs[1].hash.0, [0x22; 20]);
    }
}
