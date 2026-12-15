use crate::adapter::{
    ActivitySink, FeedAdapter, FeedError, SourceKind, bounded_body, note_error, note_items,
    note_success, record_error, record_success, send, unix_time,
};
use crate::config::R2z2Config;
use crate::enqueue::{Enqueuer, Pair};
use crate::state::{load_json, save_json};
use async_trait::async_trait;
use kb_core::ids::{Hash20, KillId};
use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::str::FromStr as _;
use std::sync::Arc;
use std::time::Duration;
use time::macros::format_description;
use time::{Duration as CivilDuration, OffsetDateTime};
use tokio::sync::Mutex;
use tokio::time::Instant;

const MAX_EPHEMERAL_BYTES: usize = 2 * 1024 * 1024;
const MAX_SEQUENCE_BYTES: usize = 64 * 1024;
const MAX_HISTORY_BYTES: usize = 32 * 1024 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);
const INITIAL_BACKOFF: Duration = Duration::from_secs(6);
const MAX_BACKOFF: Duration = Duration::from_secs(300);
const STATE_ITEMS: usize = 50;
const STATE_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(crate) struct R2z2State {
    pub(crate) next_sequence: u64,
    pub(crate) last_ok_at: u64,
}

#[derive(Clone, Copy, Debug)]
struct Timings {
    sequence_reread: Duration,
    stuck_after: Duration,
    ban: Duration,
    history_politeness: Duration,
}

impl Default for Timings {
    fn default() -> Self {
        Self {
            sequence_reread: Duration::from_secs(60),
            stuck_after: Duration::from_secs(600),
            ban: Duration::from_secs(3_600),
            history_politeness: Duration::from_secs(10),
        }
    }
}

struct Bucket {
    rate: f64,
    state: Mutex<BucketState>,
}

struct BucketState {
    tokens: f64,
    updated: Instant,
}

impl Bucket {
    fn new(rate: u32) -> Self {
        Self {
            rate: f64::from(rate),
            state: Mutex::new(BucketState {
                tokens: f64::from(rate),
                updated: Instant::now(),
            }),
        }
    }

    async fn acquire(&self) {
        loop {
            let wait = {
                let mut state = self.state.lock().await;
                let now = Instant::now();
                let elapsed = now.duration_since(state.updated).as_secs_f64();
                state.tokens = (state.tokens + elapsed * self.rate).min(self.rate);
                state.updated = now;
                if state.tokens >= 1.0 {
                    state.tokens -= 1.0;
                    Duration::ZERO
                } else {
                    Duration::from_secs_f64((1.0 - state.tokens) / self.rate)
                }
            };
            if wait.is_zero() {
                return;
            }
            tokio::time::sleep(wait).await;
        }
    }
}

enum Ephemeral {
    Item(Pair),
    Head,
}

pub(crate) struct R2z2Adapter {
    config: R2z2Config,
    client: Client,
    enqueuer: Arc<Enqueuer>,
    state_path: PathBuf,
    state: Mutex<Option<R2z2State>>,
    bucket: Bucket,
    timings: Timings,
    last_history: Mutex<Option<Instant>>,
}

impl R2z2Adapter {
    pub(crate) fn new(
        config: R2z2Config,
        client: Client,
        enqueuer: Arc<Enqueuer>,
        state_path: PathBuf,
    ) -> anyhow::Result<Self> {
        let state = load_json(&state_path)?;
        Ok(Self {
            bucket: Bucket::new(config.max_rps),
            config,
            client,
            enqueuer,
            state_path,
            state: Mutex::new(state),
            timings: Timings::default(),
            last_history: Mutex::new(None),
        })
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.config.base_url.trim_end_matches('/'), path)
    }

    async fn get(&self, path: &str) -> Result<reqwest::Response, FeedError> {
        self.bucket.acquire().await;
        send(self.client.get(self.url(path)), REQUEST_TIMEOUT).await
    }

    async fn sequence(&self) -> Result<u64, FeedError> {
        let response = self.get("/ephemeral/sequence.json").await?;
        let status = response.status();
        let body = bounded_body(response, MAX_SEQUENCE_BYTES).await?;
        if !status.is_success() {
            return Err(FeedError::status(status));
        }
        #[derive(Deserialize)]
        struct Sequence {
            sequence: u64,
        }
        serde_json::from_slice::<Sequence>(&body)
            .map(|sequence| sequence.sequence)
            .map_err(|error| FeedError::new("decode", error))
    }

    async fn ephemeral(&self, sequence: u64) -> Result<Ephemeral, FeedError> {
        let response = self.get(&format!("/ephemeral/{sequence}.json")).await?;
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            return Ok(Ephemeral::Head);
        }
        let body = bounded_body(response, MAX_EPHEMERAL_BYTES).await?;
        if !status.is_success() {
            return Err(FeedError::status(status));
        }
        #[derive(Deserialize)]
        struct Record {
            killmail_id: KillId,
            hash: Hash20,
        }
        let record: Record =
            serde_json::from_slice(&body).map_err(|error| FeedError::new("decode", error))?;
        Ok(Ephemeral::Item(Pair {
            id: record.killmail_id,
            hash: record.hash,
        }))
    }

    async fn history(&self, date: time::Date) -> Result<Vec<Pair>, FeedError> {
        let wait = {
            let last = self.last_history.lock().await;
            last.map_or(Duration::ZERO, |at| {
                self.timings.history_politeness.saturating_sub(at.elapsed())
            })
        };
        tokio::time::sleep(wait).await;
        *self.last_history.lock().await = Some(Instant::now());
        let format = format_description!("[year][month][day]");
        let date = date.format(&format).expect("UTC date formats");
        let response = self.get(&format!("/history/{date}.json")).await?;
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            return Ok(Vec::new());
        }
        let body = bounded_body(response, MAX_HISTORY_BYTES).await?;
        if !status.is_success() {
            return Err(FeedError::status(status));
        }
        let object: BTreeMap<String, String> =
            serde_json::from_slice(&body).map_err(|error| FeedError::new("decode", error))?;
        object
            .into_iter()
            .map(|(id, hash)| {
                let id = KillId::from_str(&id).map_err(|error| FeedError::new("decode", error))?;
                let hash =
                    Hash20::from_hex(&hash).map_err(|error| FeedError::new("decode", error))?;
                Ok(Pair { id, hash })
            })
            .collect()
    }

    async fn gapfill(&self, last_ok_at: u64, activity: &ActivitySink) -> Result<usize, FeedError> {
        let now = OffsetDateTime::now_utc();
        let today = now.date();
        let earliest = today - CivilDuration::days(i64::from(self.config.gapfill_days - 1));
        let last_ok = OffsetDateTime::from_unix_timestamp(last_ok_at as i64)
            .unwrap_or(OffsetDateTime::UNIX_EPOCH);
        let mut date = last_ok.date().max(earliest);
        let mut total = 0;
        while date <= today {
            let pairs = self.history(date).await?;
            let count = pairs.len();
            if !pairs.is_empty() {
                self.enqueuer.enqueue("gapfill", &pairs).await?;
            }
            total += count;
            note_items(activity, SourceKind::R2z2, count);
            date += CivilDuration::days(1);
        }
        Ok(total)
    }

    fn save(&self, state: R2z2State) -> Result<(), FeedError> {
        save_json(&self.state_path, &state).map_err(|error| FeedError::new("state", error))
    }

    async fn pause_on_error(
        &self,
        activity: &ActivitySink,
        error: FeedError,
        backoff: &mut Duration,
    ) {
        let pause = if error.kind == "http_403" {
            self.timings.ban
        } else {
            *backoff
        };
        note_error(activity, SourceKind::R2z2, error);
        tokio::time::sleep(pause).await;
        if pause == self.timings.ban {
            *backoff = INITIAL_BACKOFF;
        } else {
            *backoff = (*backoff * 2).min(MAX_BACKOFF);
        }
    }

    async fn persist_after_item(
        &self,
        state: R2z2State,
        unsaved: &mut usize,
        last_persist: &mut Instant,
        activity: &ActivitySink,
    ) {
        if *unsaved > 0 && (*unsaved >= STATE_ITEMS || last_persist.elapsed() >= STATE_INTERVAL) {
            match self.save(state) {
                Ok(()) => {
                    *unsaved = 0;
                    *last_persist = Instant::now();
                }
                Err(error) => note_error(activity, SourceKind::R2z2, error),
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn state(&self) -> Option<R2z2State> {
        *self.state.lock().await
    }

    #[cfg(test)]
    pub(crate) fn set_test_timings(
        &mut self,
        sequence_reread: Duration,
        stuck_after: Duration,
        ban: Duration,
    ) {
        self.timings.sequence_reread = sequence_reread;
        self.timings.stuck_after = stuck_after;
        self.timings.ban = ban;
        self.timings.history_politeness = Duration::from_millis(1);
    }
}

#[async_trait]
impl FeedAdapter for R2z2Adapter {
    fn kind(&self) -> SourceKind {
        SourceKind::R2z2
    }

    async fn run(&self, activity: ActivitySink) {
        let mut backoff = INITIAL_BACKOFF;
        let mut last_sequence_check: Option<Instant> = None;
        let mut last_ephemeral_200 = Instant::now();
        let mut last_persist = Instant::now();
        let mut unsaved = 0_usize;
        loop {
            if self.state.lock().await.is_none() {
                match self.sequence().await {
                    Ok(sequence) => {
                        let state = R2z2State {
                            next_sequence: sequence,
                            last_ok_at: unix_time(),
                        };
                        *self.state.lock().await = Some(state);
                        note_success(&activity, SourceKind::R2z2);
                        if let Err(error) = self.save(state) {
                            note_error(&activity, SourceKind::R2z2, error);
                        }
                        backoff = INITIAL_BACKOFF;
                    }
                    Err(error) => self.pause_on_error(&activity, error, &mut backoff).await,
                }
                continue;
            }
            let next = self
                .state
                .lock()
                .await
                .expect("initialized above")
                .next_sequence;
            match self.ephemeral(next).await {
                Ok(Ephemeral::Item(pair)) => {
                    last_ephemeral_200 = Instant::now();
                    note_success(&activity, SourceKind::R2z2);
                    match self.enqueuer.enqueue("r2z2", &[pair]).await {
                        Ok(()) => {
                            let state = R2z2State {
                                next_sequence: next.saturating_add(1),
                                last_ok_at: unix_time(),
                            };
                            *self.state.lock().await = Some(state);
                            unsaved += 1;
                            self.persist_after_item(
                                state,
                                &mut unsaved,
                                &mut last_persist,
                                &activity,
                            )
                            .await;
                            note_items(&activity, SourceKind::R2z2, 1);
                            backoff = INITIAL_BACKOFF;
                            tokio::time::sleep(Duration::from_millis(self.config.drain_sleep_ms))
                                .await;
                        }
                        Err(error) => self.pause_on_error(&activity, error, &mut backoff).await,
                    }
                }
                Ok(Ephemeral::Head) => {
                    note_success(&activity, SourceKind::R2z2);
                    let check_sequence = last_sequence_check
                        .is_none_or(|checked| checked.elapsed() >= self.timings.sequence_reread);
                    let mut retry_without_sleep = false;
                    if check_sequence {
                        last_sequence_check = Some(Instant::now());
                        match self.sequence().await {
                            Ok(sequence) => {
                                note_success(&activity, SourceKind::R2z2);
                                let expired = next.saturating_add(200) < sequence;
                                let stuck = last_ephemeral_200.elapsed()
                                    >= self.timings.stuck_after
                                    && sequence > next.saturating_add(51);
                                if expired || stuck {
                                    let last_ok_at =
                                        self.state.lock().await.map_or(0, |state| state.last_ok_at);
                                    match self.gapfill(last_ok_at, &activity).await {
                                        Ok(_) => {
                                            let state = R2z2State {
                                                next_sequence: sequence,
                                                last_ok_at: unix_time(),
                                            };
                                            *self.state.lock().await = Some(state);
                                            if let Err(error) = self.save(state) {
                                                note_error(&activity, SourceKind::R2z2, error);
                                            }
                                            unsaved = 0;
                                            last_persist = Instant::now();
                                            last_ephemeral_200 = Instant::now();
                                            retry_without_sleep = true;
                                        }
                                        Err(error) => {
                                            last_sequence_check = None;
                                            self.pause_on_error(&activity, error, &mut backoff)
                                                .await;
                                            retry_without_sleep = true;
                                        }
                                    }
                                }
                                backoff = INITIAL_BACKOFF;
                            }
                            Err(error) => self.pause_on_error(&activity, error, &mut backoff).await,
                        }
                    }
                    if !retry_without_sleep {
                        tokio::time::sleep(Duration::from_millis(self.config.idle_sleep_ms)).await;
                    }
                }
                Err(error) => self.pause_on_error(&activity, error, &mut backoff).await,
            }
        }
    }

    async fn probe(&self) -> Result<usize, FeedError> {
        match self.sequence().await {
            Ok(_) => {
                record_success(SourceKind::R2z2);
                Ok(0)
            }
            Err(error) => {
                record_error(SourceKind::R2z2, &error);
                Err(error)
            }
        }
    }

    async fn flush(&self) {
        if let Some(state) = *self.state.lock().await {
            if let Err(error) = save_json(&self.state_path, &state) {
                tracing::error!(%error, "persist R2Z2 cursor");
            }
        }
    }
}
