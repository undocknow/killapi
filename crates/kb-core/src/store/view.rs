use super::{
    Event, EventKind, FormatInfo, FormatRegistry, IoPool, PackMeta, Reader, ReaderOpts, Record,
    Snapshot, StoreError, decode_append_frame,
};
use crate::http::Client;
use async_trait::async_trait;
use bytes::{Buf, BytesMut};
use futures_util::StreamExt;
use http::{Method, StatusCode};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

/// A bounded, id-ordered portion of a store scan.
///
/// `next_id` is the inclusive cursor to pass as `after_id` on the next call.
/// `None` means that the scan is exhausted. The byte budget is soft: a chunk
/// always contains its first record, even when that record is larger than the
/// budget.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RecordChunk {
    pub records: Vec<Record>,
    pub next_id: Option<u32>,
}

#[async_trait]
pub trait StoreView: Send + Sync {
    async fn has(&self, id: u32) -> Result<bool, StoreError>;
    async fn get(&self, id: u32) -> Result<Option<Record>, StoreError>;
    async fn get_many(&self, ids: &[u32]) -> Result<Vec<Option<Record>>, StoreError> {
        let mut records = Vec::with_capacity(ids.len());
        for &id in ids {
            records.push(self.get(id).await?);
        }
        Ok(records)
    }
    async fn events_after(&self, seq: u64, limit: usize) -> Result<Vec<Event>, StoreError>;
    async fn high_seq(&self) -> Result<u64, StoreError>;
    async fn status(&self) -> Result<RemoteState, StoreError>;
    async fn format(&self, id: u16) -> Result<Option<FormatInfo>, StoreError>;
    async fn iter_pack(&self, pack_no: u32) -> Result<Vec<Record>, StoreError>;
    async fn iter_unsealed(&self) -> Result<Vec<Record>, StoreError>;

    async fn pack_chunk(
        &self,
        pack_no: u32,
        after_id: Option<u32>,
        max_bytes: usize,
    ) -> Result<RecordChunk, StoreError> {
        let mut records = self.iter_pack(pack_no).await?;
        records.sort_unstable_by_key(|record| record.id.0);
        records.dedup_by_key(|record| record.id.0);
        Ok(chunk_records(records, after_id, max_bytes))
    }

    async fn unsealed_chunk(
        &self,
        after_id: Option<u32>,
        max_bytes: usize,
    ) -> Result<RecordChunk, StoreError> {
        let mut records = self.iter_unsealed().await?;
        records.sort_unstable_by_key(|record| record.id.0);
        records.dedup_by_key(|record| record.id.0);
        Ok(chunk_records(records, after_id, max_bytes))
    }
}

fn chunk_records(records: Vec<Record>, after_id: Option<u32>, max_bytes: usize) -> RecordChunk {
    let mut records = records
        .into_iter()
        .filter(|record| after_id.is_none_or(|after| record.id.0 > after))
        .peekable();
    let mut output = Vec::new();
    let mut bytes = 0_usize;
    while let Some(record) = records.next() {
        bytes = bytes.saturating_add(record.body.len());
        output.push(record);
        if bytes >= max_bytes {
            break;
        }
    }
    let next_id = match (output.last(), records.peek()) {
        (Some(last), Some(_)) if last.id.0 != u32::MAX => Some(last.id.0),
        _ => None,
    };
    RecordChunk {
        records: output,
        next_id,
    }
}

pub struct LocalStore {
    reader: Arc<Reader>,
    io: Arc<IoPool>,
}

impl LocalStore {
    pub fn new(reader: Arc<Reader>, io: Arc<IoPool>) -> Self {
        Self { reader, io }
    }

    async fn read_many_current(
        &self,
        snapshot: Arc<Snapshot>,
        ids: &[u32],
    ) -> Result<Vec<Option<Record>>, StoreError> {
        let mut output = Vec::with_capacity(ids.len());
        for chunk in ids.chunks(16) {
            let jobs = chunk.iter().map(|&id| {
                let snapshot = Arc::clone(&snapshot);
                async move { self.io.run(move || snapshot.get_current(id)).await }
            });
            let records = futures_util::future::try_join_all(jobs).await?;
            output.extend(records);
        }
        Ok(output)
    }

    pub fn open(
        dir: &Path,
        opts: ReaderOpts,
        io_threads: usize,
        io_queue: usize,
    ) -> Result<Self, StoreError> {
        Ok(Self::new(
            Arc::new(Reader::open(dir, opts)?),
            Arc::new(IoPool::new(io_threads, io_queue)?),
        ))
    }

    pub fn reader(&self) -> &Arc<Reader> {
        &self.reader
    }

    pub fn snapshot(&self) -> Result<Arc<Snapshot>, StoreError> {
        self.reader.try_snapshot()
    }
}

#[async_trait]
impl StoreView for LocalStore {
    async fn has(&self, id: u32) -> Result<bool, StoreError> {
        Ok(self.reader.try_snapshot()?.has(id))
    }

    async fn get(&self, id: u32) -> Result<Option<Record>, StoreError> {
        let snapshot = self.reader.try_snapshot()?;
        // Snapshot::get refreshes the active journal tail before deciding that
        // an id is absent; has() alone can lag by one polling interval.
        if let Some(record) = snapshot.cached_get(id) {
            return Ok(Some(record));
        }
        let record = self.io.run(move || snapshot.get(id)).await?;
        if record.is_some() {
            return Ok(record);
        }
        self.reader.refresh_now()?;
        let snapshot = self.reader.try_snapshot()?;
        self.io.run(move || snapshot.get(id)).await
    }

    async fn get_many(&self, ids: &[u32]) -> Result<Vec<Option<Record>>, StoreError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids = ids.to_vec();
        let snapshot = self.reader.try_snapshot()?;
        let records = self.read_many_current(snapshot, &ids).await?;
        if records.iter().all(Option::is_some) {
            return Ok(records);
        }
        self.reader.refresh_now()?;
        let snapshot = self.reader.try_snapshot()?;
        self.read_many_current(snapshot, &ids).await
    }

    async fn events_after(&self, seq: u64, limit: usize) -> Result<Vec<Event>, StoreError> {
        let snapshot = self.reader.try_snapshot()?;
        self.io.run(move || snapshot.events_after(seq, limit)).await
    }

    async fn high_seq(&self) -> Result<u64, StoreError> {
        Ok(self.reader.try_snapshot()?.high_seq())
    }

    async fn status(&self) -> Result<RemoteState, StoreError> {
        let snapshot = self.reader.try_snapshot()?;
        self.io.run(move || snapshot.state()).await
    }

    async fn format(&self, id: u16) -> Result<Option<FormatInfo>, StoreError> {
        let snapshot = self.reader.try_snapshot()?;
        Ok(id
            .checked_sub(1)
            .and_then(|index| snapshot.formats().get(index as usize))
            .cloned())
    }

    async fn iter_pack(&self, pack_no: u32) -> Result<Vec<Record>, StoreError> {
        let snapshot = self.reader.try_snapshot()?;
        self.io
            .run(move || snapshot.pack_and_unsealed(pack_no))
            .await
    }

    async fn iter_unsealed(&self) -> Result<Vec<Record>, StoreError> {
        let snapshot = self.reader.try_snapshot()?;
        self.io
            .run(move || snapshot.iter_unsealed().collect())
            .await
    }

    async fn pack_chunk(
        &self,
        pack_no: u32,
        after_id: Option<u32>,
        max_bytes: usize,
    ) -> Result<RecordChunk, StoreError> {
        let snapshot = self.reader.try_snapshot()?;
        self.io
            .run(move || snapshot.pack_chunk(pack_no, after_id, max_bytes))
            .await
    }

    async fn unsealed_chunk(
        &self,
        after_id: Option<u32>,
        max_bytes: usize,
    ) -> Result<RecordChunk, StoreError> {
        let snapshot = self.reader.try_snapshot()?;
        self.io
            .run(move || snapshot.unsealed_chunk(after_id, max_bytes))
            .await
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RemoteState {
    #[serde(default)]
    pub store_id: String,
    pub high_seq: u64,
    #[serde(default)]
    pub sealed_seq: u64,
    #[serde(default)]
    pub manifest_version: u64,
    #[serde(default)]
    pub records: u64,
    #[serde(default)]
    pub max_id: u32,
    #[serde(default)]
    pub newest_ingested_at: u32,
    #[serde(default)]
    pub unsealed_records: u64,
    #[serde(default)]
    pub free_bytes: u64,
    #[serde(default)]
    pub formats: Vec<FormatInfo>,
    #[serde(default)]
    pub packs: Vec<PackMeta>,
}

pub struct RemoteStore {
    client: Client,
    formats: RwLock<Option<FormatRegistry>>,
    state: tokio::sync::Mutex<Option<(Instant, RemoteState)>>,
}

impl RemoteStore {
    pub fn new(base_url: &str) -> Result<Self, StoreError> {
        Self::with_token(base_url, None)
    }

    pub fn with_token(base_url: &str, token: Option<Arc<str>>) -> Result<Self, StoreError> {
        Ok(Self {
            client: Client::with_token(base_url, token)
                .map_err(|e| StoreError::invalid(e.to_string()))?,
            formats: RwLock::new(None),
            state: tokio::sync::Mutex::new(None),
        })
    }

    pub fn from_client(client: Client) -> Self {
        Self {
            client,
            formats: RwLock::new(None),
            state: tokio::sync::Mutex::new(None),
        }
    }

    async fn state_fresh(&self) -> Result<RemoteState, StoreError> {
        let response = self
            .client
            .get("/internal/v1/state")
            .send()
            .await
            .map_err(remote_error)?;
        decode_json(response).await
    }

    pub async fn state(&self) -> Result<RemoteState, StoreError> {
        // One request in flight refreshes the cache for all callers. This also
        // matches the public status cache's five-second freshness window.
        let mut cache = self.state.lock().await;
        if let Some((at, state)) = cache.as_ref() {
            if at.elapsed() < Duration::from_secs(5) {
                return Ok(state.clone());
            }
        }
        let state = self.state_fresh().await?;
        *cache = Some((Instant::now(), state.clone()));
        Ok(state)
    }

    pub async fn snapshot(&self) -> Result<RemoteState, StoreError> {
        self.state().await
    }

    async fn ensure_formats(&self) -> Result<(), StoreError> {
        if self.formats.read().is_none() {
            self.refresh_formats().await?;
        }
        Ok(())
    }

    async fn refresh_formats(&self) -> Result<(), StoreError> {
        let response = self
            .client
            .get("/internal/v1/formats")
            .send()
            .await
            .map_err(remote_error)?;
        let formats = if response.status() == StatusCode::NOT_FOUND {
            self.state().await?.formats
        } else {
            decode_json::<Vec<FormatInfo>>(response).await?
        };
        let registry = FormatRegistry::new(formats)?;
        *self.formats.write() = Some(registry);
        Ok(())
    }

    pub fn formats(&self) -> Vec<FormatInfo> {
        self.formats
            .read()
            .as_ref()
            .map(|registry| registry.formats().to_vec())
            .unwrap_or_default()
    }

    fn resolve_fmt(&self, key: &str) -> Result<u16, StoreError> {
        let slot = self.formats.read();
        let registry = slot
            .as_ref()
            .ok_or_else(|| StoreError::invalid("remote format registry is not loaded"))?;
        if let Some(format) = registry.by_fmt_key(key)? {
            return Ok(format.id);
        }
        drop(slot);
        Ok(self
            .formats
            .write()
            .as_mut()
            .expect("checked above")
            .intern(key)?)
    }

    async fn unsealed_events(&self) -> Result<BTreeMap<u32, Event>, StoreError> {
        let mut cursor = self.state_fresh().await?.sealed_seq;
        let mut pending = BTreeMap::<u32, Event>::new();
        loop {
            let events = self.events_after(cursor, 5_000).await?;
            let Some(last) = events.last().map(|event| event.seq) else {
                break;
            };
            cursor = last;
            for event in events {
                if event.kind == EventKind::Record {
                    pending.insert(event.id, event);
                }
            }
        }
        Ok(pending)
    }

    async fn records_response(
        &self,
        response: reqwest::Response,
    ) -> Result<Vec<Record>, StoreError> {
        let bytes = response_bytes(response).await?;
        let mut records = Vec::new();
        let mut offset = 0;
        while offset < bytes.len() {
            let (mut record, key, used) = decode_append_frame(&bytes[offset..])?;
            record.fmt = self.resolve_fmt(&key)?;
            records.push(record);
            offset += used;
        }
        Ok(records)
    }
}

#[async_trait]
impl StoreView for RemoteStore {
    async fn has(&self, id: u32) -> Result<bool, StoreError> {
        let response = self
            .client
            .request(Method::HEAD, &format!("/internal/v1/records/{id}"))
            .send()
            .await
            .map_err(remote_error)?;
        match response.status() {
            StatusCode::NOT_FOUND => Ok(false),
            status if status.is_success() => Ok(true),
            _ => {
                response_bytes(response).await?;
                unreachable!("successful response returned no bytes")
            }
        }
    }

    async fn get(&self, id: u32) -> Result<Option<Record>, StoreError> {
        self.ensure_formats().await?;
        let response = self
            .client
            .get(&format!("/internal/v1/records/{id}"))
            .send()
            .await
            .map_err(remote_error)?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let mut records = self.records_response(response).await?;
        if records.len() != 1 {
            return Err(StoreError::integrity(
                "remote record response did not contain exactly one frame",
            ));
        }
        Ok(records.pop())
    }

    async fn get_many(&self, ids: &[u32]) -> Result<Vec<Option<Record>>, StoreError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        self.ensure_formats().await?;
        let response = self
            .client
            .request(Method::POST, "/internal/v1/records")
            .json(&ids)
            .send()
            .await
            .map_err(remote_error)?;
        let records = self.records_response(response).await?;
        let mut by_id = std::collections::HashMap::with_capacity(records.len());
        for record in records {
            by_id.insert(record.id.0, record);
        }
        Ok(ids.iter().map(|id| by_id.get(id).cloned()).collect())
    }

    async fn events_after(&self, seq: u64, limit: usize) -> Result<Vec<Event>, StoreError> {
        let response = self
            .client
            .get(&format!(
                "/internal/v1/events?after_seq={seq}&limit={limit}"
            ))
            .send()
            .await
            .map_err(remote_error)?;
        let bytes = response_bytes(response).await?;
        if bytes.len() % super::EVENT_RECORD_BYTES != 0 {
            return Err(StoreError::integrity(
                "remote event stream has a partial record",
            ));
        }
        let mut events = Vec::with_capacity(bytes.len() / super::EVENT_RECORD_BYTES);
        for chunk in bytes.chunks_exact(super::EVENT_RECORD_BYTES) {
            let event = Event::decode(chunk)?;
            if event.seq <= seq
                || events
                    .last()
                    .is_some_and(|last: &Event| event.seq != last.seq + 1)
            {
                return Err(StoreError::integrity(
                    "remote event stream is not ordered and contiguous",
                ));
            }
            events.push(event);
        }
        Ok(events)
    }

    async fn high_seq(&self) -> Result<u64, StoreError> {
        Ok(self.state().await?.high_seq)
    }

    async fn status(&self) -> Result<RemoteState, StoreError> {
        self.state().await
    }

    async fn format(&self, id: u16) -> Result<Option<FormatInfo>, StoreError> {
        self.ensure_formats().await?;
        let format = self
            .formats
            .read()
            .as_ref()
            .and_then(|registry| registry.get(id))
            .cloned();
        if format.is_some() {
            return Ok(format);
        }
        self.refresh_formats().await?;
        Ok(self
            .formats
            .read()
            .as_ref()
            .and_then(|registry| registry.get(id))
            .cloned())
    }

    async fn iter_pack(&self, pack_no: u32) -> Result<Vec<Record>, StoreError> {
        self.ensure_formats().await?;
        let response = self
            .client
            .get(&format!("/internal/v1/packs/{pack_no}/frames"))
            .send()
            .await
            .map_err(remote_error)?;
        let mut records = self.records_response(response).await?;
        records.sort_by_key(|record| record.id);
        Ok(records)
    }

    async fn iter_unsealed(&self) -> Result<Vec<Record>, StoreError> {
        let pending = self.unsealed_events().await?;
        let mut records = Vec::with_capacity(pending.len());
        for (id, event) in pending {
            if let Some(mut record) = self.get(id).await? {
                record.ingested_at = event.ingested_at;
                records.push(record);
            }
        }
        Ok(records)
    }

    async fn pack_chunk(
        &self,
        pack_no: u32,
        after_id: Option<u32>,
        max_bytes: usize,
    ) -> Result<RecordChunk, StoreError> {
        self.ensure_formats().await?;
        let after = after_id.unwrap_or(0);
        let response = self
            .client
            .get(&format!(
                "/internal/v1/packs/{pack_no}/frames?after_id={after}&max_bytes={max_bytes}"
            ))
            .send()
            .await
            .map_err(remote_error)?;
        if !response.status().is_success() {
            response_bytes(response).await?;
            unreachable!("error response returned bytes");
        }
        let mut stream = response.bytes_stream();
        let mut buffered = BytesMut::new();
        let mut stream_done = false;
        let mut records = Vec::new();
        let mut bytes = 0_usize;
        let mut last_seen_id = None;
        loop {
            if !buffered.is_empty() {
                match decode_append_frame(&buffered) {
                    Ok((mut record, key, used)) => {
                        buffered.advance(used);
                        let id = record.id.0;
                        if after_id.is_some_and(|after| id <= after) {
                            continue;
                        }
                        if let Some(previous) = last_seen_id {
                            if id < previous {
                                return Err(StoreError::integrity(
                                    "remote pack frames are not sorted by id",
                                ));
                            }
                            if id == previous {
                                continue;
                            }
                        }
                        last_seen_id = Some(id);
                        record.fmt = self.resolve_fmt(&key)?;
                        bytes = bytes.saturating_add(record.body.len());
                        records.push(record);
                        if bytes >= max_bytes {
                            return Ok(RecordChunk {
                                records,
                                next_id: (id != u32::MAX).then_some(id),
                            });
                        }
                    }
                    Err(error) if stream_done => return Err(error),
                    Err(_) => {}
                }
            }
            if stream_done {
                break;
            }
            match stream.next().await {
                Some(Ok(chunk)) => buffered.extend_from_slice(&chunk),
                Some(Err(error)) => return Err(remote_error(error)),
                None => stream_done = true,
            }
        }
        Ok(RecordChunk {
            records,
            next_id: None,
        })
    }

    async fn unsealed_chunk(
        &self,
        after_id: Option<u32>,
        max_bytes: usize,
    ) -> Result<RecordChunk, StoreError> {
        let pending = self.unsealed_events().await?;
        let mut pending = pending
            .into_iter()
            .filter(|(id, _)| after_id.is_none_or(|after| *id > after))
            .peekable();
        let mut records = Vec::new();
        let mut bytes = 0_usize;
        let mut next_id = None;
        while let Some((id, event)) = pending.next() {
            let Some(mut record) = self.get(id).await? else {
                continue;
            };
            record.ingested_at = event.ingested_at;
            bytes = bytes.saturating_add(record.body.len());
            records.push(record);
            if bytes >= max_bytes {
                next_id = (pending.peek().is_some() && id != u32::MAX).then_some(id);
                break;
            }
        }
        Ok(RecordChunk { records, next_id })
    }
}

fn remote_error(error: reqwest::Error) -> StoreError {
    StoreError::Remote {
        status: error.status().map_or(0, |status| status.as_u16()),
        message: error.to_string(),
    }
}

async fn response_bytes(response: reqwest::Response) -> Result<bytes::Bytes, StoreError> {
    let status = response.status();
    let bytes = response.bytes().await.map_err(remote_error)?;
    if status.is_success() {
        Ok(bytes)
    } else {
        let message = serde_json::from_slice::<crate::http::ErrorBody>(&bytes)
            .map(|body| body.message)
            .unwrap_or_else(|_| String::from_utf8_lossy(&bytes).into_owned());
        Err(StoreError::Remote {
            status: status.as_u16(),
            message,
        })
    }
}

async fn decode_json<T: serde::de::DeserializeOwned>(
    response: reqwest::Response,
) -> Result<T, StoreError> {
    let bytes = response_bytes(response).await?;
    serde_json::from_slice(&bytes).map_err(StoreError::from)
}
