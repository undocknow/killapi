pub mod config;

mod archives;
mod compat;
mod killmail_stream;
mod socketkill;

pub use config::Config;

use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use bytes::{Bytes, BytesMut};
use kb_core::{
    compat::{CompatBuilder, Space, make_zkb},
    dims::Dims,
    extract::{Extracted, ExtractorRegistry},
    http::{
        ApiError, CacheControl, metrics_recorder, open_cors, serve_all, serve_metrics,
        shutdown_signal,
    },
    prices::PriceHistory,
    store::{
        Event, EventKind, FormatInfo, LocalStore, ReaderOpts, RemoteStore, StoreError, StoreView,
    },
    summary::KillmailSummary,
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::{
    collections::{HashMap, VecDeque},
    convert::Infallible,
    net::IpAddr,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{broadcast, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, interval_at, sleep},
};

const HEARTBEAT: Bytes = Bytes::from_static(b": hb\n\n");
const RETRY: Bytes = Bytes::from_static(b"retry: 3000\n\n");
const BATCH_SIZE: u64 = 100;
const REPLAY_BATCH: usize = 256;

/// A clock is injected so retention tests do not depend on wall-clock sleeps.
pub trait Clock: Send + Sync {
    fn now(&self) -> u32;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> u32 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
            .min(u64::from(u32::MAX)) as u32
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Role {
    #[default]
    Any,
    Victim,
    Attacker,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct Include {
    summary: bool,
    body: bool,
}

#[derive(Clone, Debug, Default)]
struct Filter {
    character: Vec<u64>,
    corporation: Vec<u64>,
    alliance: Vec<u64>,
    faction: Vec<u64>,
    ship_type: Vec<u64>,
    system: Vec<u64>,
    constellation: Vec<u64>,
    region: Vec<u64>,
    role: Role,
}

/// The sorted, role-separated representation is shared by every subscriber.
/// No JSON is parsed while evaluating a subscriber's filter.
#[derive(Clone, Debug, Default)]
struct FilterView {
    victim_character: Vec<u64>,
    attacker_character: Vec<u64>,
    victim_corporation: Vec<u64>,
    attacker_corporation: Vec<u64>,
    victim_alliance: Vec<u64>,
    attacker_alliance: Vec<u64>,
    victim_faction: Vec<u64>,
    attacker_faction: Vec<u64>,
    victim_ship_type: Vec<u64>,
    attacker_ship_type: Vec<u64>,
    system: u64,
    constellation: u64,
    region: u64,
}

fn sorted_ids(values: impl Iterator<Item = Option<u64>>) -> Vec<u64> {
    let mut values: Vec<u64> = values.flatten().collect();
    values.sort_unstable();
    values.dedup();
    values
}

impl FilterView {
    fn from_extracted(extracted: &Extracted) -> Self {
        let attackers = &extracted.attackers;
        Self {
            victim_character: sorted_ids(std::iter::once(extracted.victim.character)),
            attacker_character: sorted_ids(attackers.iter().map(|attacker| attacker.character)),
            victim_corporation: sorted_ids(std::iter::once(extracted.victim.corporation)),
            attacker_corporation: sorted_ids(attackers.iter().map(|attacker| attacker.corporation)),
            victim_alliance: sorted_ids(std::iter::once(extracted.victim.alliance)),
            attacker_alliance: sorted_ids(attackers.iter().map(|attacker| attacker.alliance)),
            victim_faction: sorted_ids(std::iter::once(extracted.victim.faction)),
            attacker_faction: sorted_ids(attackers.iter().map(|attacker| attacker.faction)),
            victim_ship_type: vec![extracted.victim.ship_type],
            attacker_ship_type: sorted_ids(attackers.iter().map(|attacker| attacker.ship_type)),
            system: extracted.system,
            constellation: u64::from(extracted.constellation),
            region: u64::from(extracted.region),
        }
    }
}

fn contains_role(values: &[u64], victim: &[u64], attacker: &[u64], role: Role) -> bool {
    if values.is_empty() {
        return true;
    }
    values.iter().any(|value| {
        let in_victim = victim.binary_search(value).is_ok();
        let in_attacker = attacker.binary_search(value).is_ok();
        match role {
            Role::Any => in_victim || in_attacker,
            Role::Victim => in_victim,
            Role::Attacker => in_attacker,
        }
    })
}

impl Filter {
    fn matches(&self, view: &FilterView) -> bool {
        contains_role(
            &self.character,
            &view.victim_character,
            &view.attacker_character,
            self.role,
        ) && contains_role(
            &self.corporation,
            &view.victim_corporation,
            &view.attacker_corporation,
            self.role,
        ) && contains_role(
            &self.alliance,
            &view.victim_alliance,
            &view.attacker_alliance,
            self.role,
        ) && contains_role(
            &self.faction,
            &view.victim_faction,
            &view.attacker_faction,
            self.role,
        ) && contains_role(
            &self.ship_type,
            &view.victim_ship_type,
            &view.attacker_ship_type,
            self.role,
        ) && (self.system.is_empty() || self.system.binary_search(&view.system).is_ok())
            && (self.constellation.is_empty()
                || self
                    .constellation
                    .binary_search(&view.constellation)
                    .is_ok())
            && (self.region.is_empty() || self.region.binary_search(&view.region).is_ok())
    }
}

#[derive(Clone, Debug)]
struct EventFrames {
    plain: Bytes,
    summary: Bytes,
    body: Bytes,
    summary_body: Bytes,
}

#[derive(Clone, Debug)]
struct StreamEvent {
    seq: u64,
    json: Bytes,
    filter: FilterView,
    frames: EventFrames,
}

#[derive(Serialize)]
struct EventJson<'a> {
    seq: u64,
    killmail_id: u32,
    killmail_hash: String,
    format: &'a str,
    ingested_at: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    summary: Option<&'a KillmailSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    killmail: Option<&'a RawValue>,
}

struct EventBuilder {
    store: Arc<dyn StoreView>,
    dims: Dims,
    extractors: ExtractorRegistry,
    prices: PriceHistory,
}

impl EventBuilder {
    fn new(store: Arc<dyn StoreView>, dims: Dims, prices: PriceHistory) -> Self {
        Self {
            store,
            dims,
            extractors: ExtractorRegistry::new(),
            prices,
        }
    }

    async fn build(&self, event: Event) -> Result<Arc<StreamEvent>, StoreError> {
        if event.kind != EventKind::Record {
            return Err(StoreError::invalid(
                "only RECORD events can be public stream events",
            ));
        }
        let format = self.store.format(event.fmt).await?.ok_or_else(|| {
            StoreError::integrity(format!("record format {} is absent", event.fmt))
        })?;
        let mut record = None;
        for attempt in 0..4 {
            record = self.store.get(event.id).await?;
            if record.is_some() {
                break;
            }
            if attempt < 3 {
                sleep(Duration::from_millis(25)).await;
            }
        }
        let record = record.ok_or_else(|| {
            metrics::counter!("kb_stream_event_body_missing_total").increment(1);
            StoreError::integrity(format!(
                "record body {} is absent for event {}",
                event.id, event.seq
            ))
        })?;
        let body = Some(record.body.as_ref());
        let raw = body.filter(|_| is_json_format(&format)).and_then(|body| {
            std::str::from_utf8(body)
                .ok()
                .and_then(|body| RawValue::from_string(body.to_owned()).ok())
        });
        let extracted =
            body.and_then(|body| self.extractors.extract(&format, body, &self.dims).ok());
        let summary = extracted.as_ref().map(|extracted| {
            let mut summary = KillmailSummary::from_extracted(extracted, event.hash, event.fmt);
            let space = Space::classify(&self.dims, extracted.system, extracted.region);
            summary.total_value = Some(make_zkb(
                &self.dims,
                &self.prices,
                &record,
                extracted,
                space,
            ).total_value);
            summary
        });
        let filter = extracted
            .as_ref()
            .map(FilterView::from_extracted)
            .unwrap_or_default();
        let format_key = format.fmt_key();
        let json = |summary: Option<&KillmailSummary>, body: Option<&RawValue>| {
            serde_json::to_vec(&EventJson {
                seq: event.seq,
                killmail_id: event.id,
                killmail_hash: event.hash.to_hex(),
                format: &format_key,
                ingested_at: event.ingested_at,
                summary,
                killmail: body,
            })
            .map(Bytes::from)
            .map_err(|error| StoreError::invalid(format!("serialize public event: {error}")))
        };
        let plain_json = json(None, None)?;
        let summary_json = json(summary.as_ref(), None)?;
        let body_json = json(None, raw.as_deref())?;
        let summary_body_json = json(summary.as_ref(), raw.as_deref())?;
        let frames = EventFrames {
            plain: sse_frame(event.seq, &plain_json),
            summary: sse_frame(event.seq, &summary_json),
            body: sse_frame(event.seq, &body_json),
            summary_body: sse_frame(event.seq, &summary_body_json),
        };
        Ok(Arc::new(StreamEvent {
            seq: event.seq,
            json: plain_json,
            filter,
            frames,
        }))
    }
}

fn is_json_format(format: &FormatInfo) -> bool {
    let media_type = format.media_type.to_ascii_lowercase();
    media_type == "application/json" || media_type.ends_with("+json")
}

fn sse_frame(seq: u64, json: &[u8]) -> Bytes {
    let mut frame = BytesMut::with_capacity(40 + json.len());
    frame.extend_from_slice(b"id: ");
    frame.extend_from_slice(seq.to_string().as_bytes());
    frame.extend_from_slice(b"\nevent: killmail\ndata: ");
    for (index, line) in json.split(|byte| *byte == b'\n').enumerate() {
        if index > 0 {
            frame.extend_from_slice(b"\ndata: ");
        }
        frame.extend_from_slice(line);
    }
    frame.extend_from_slice(b"\n\n");
    frame.freeze()
}

fn lagged_frame(last_event_id: u64) -> Bytes {
    Bytes::from(format!(
        "id: {last_event_id}\nevent: lagged\ndata: {{}}\n\n"
    ))
}

#[derive(Clone, Debug)]
struct StreamQuery {
    since: Option<String>,
    include: Option<String>,
    role: Option<String>,
    character: Option<String>,
    corporation: Option<String>,
    alliance: Option<String>,
    faction: Option<String>,
    ship_type: Option<String>,
    system: Option<String>,
    constellation: Option<String>,
    region: Option<String>,
}

impl<'de> Deserialize<'de> for StreamQuery {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct Raw {
            since: Option<String>,
            include: Option<String>,
            role: Option<String>,
            character: Option<String>,
            corporation: Option<String>,
            alliance: Option<String>,
            faction: Option<String>,
            ship_type: Option<String>,
            system: Option<String>,
            constellation: Option<String>,
            region: Option<String>,
        }
        let raw = Raw::deserialize(deserializer)?;
        Ok(Self {
            since: raw.since,
            include: raw.include,
            role: raw.role,
            character: raw.character,
            corporation: raw.corporation,
            alliance: raw.alliance,
            faction: raw.faction,
            ship_type: raw.ship_type,
            system: raw.system,
            constellation: raw.constellation,
            region: raw.region,
        })
    }
}

fn parse_values(value: Option<&str>, name: &str) -> Result<Vec<u64>, ApiError> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let values: Vec<&str> = value.split(',').collect();
    if values.len() > 100 {
        return Err(ApiError::bad_request(format!(
            "{name} accepts at most 100 values"
        )));
    }
    let mut parsed = Vec::with_capacity(values.len());
    for value in values {
        if value.is_empty() {
            return Err(ApiError::bad_request(format!(
                "{name} contains an empty id"
            )));
        }
        parsed.push(
            value
                .parse::<u64>()
                .map_err(|_| ApiError::bad_request(format!("invalid {name} id")))?,
        );
    }
    parsed.sort_unstable();
    parsed.dedup();
    Ok(parsed)
}

fn parse_filter(query: &StreamQuery) -> Result<Filter, ApiError> {
    let role = match query.role.as_deref().unwrap_or("any") {
        "any" => Role::Any,
        "victim" => Role::Victim,
        "attacker" => Role::Attacker,
        _ => {
            return Err(ApiError::bad_request(
                "role must be any, victim, or attacker",
            ));
        }
    };
    Ok(Filter {
        character: parse_values(query.character.as_deref(), "character")?,
        corporation: parse_values(query.corporation.as_deref(), "corporation")?,
        alliance: parse_values(query.alliance.as_deref(), "alliance")?,
        faction: parse_values(query.faction.as_deref(), "faction")?,
        ship_type: parse_values(query.ship_type.as_deref(), "ship_type")?,
        system: parse_values(query.system.as_deref(), "system")?,
        constellation: parse_values(query.constellation.as_deref(), "constellation")?,
        region: parse_values(query.region.as_deref(), "region")?,
        role,
    })
}

fn parse_include(query: &StreamQuery) -> Result<Include, ApiError> {
    let Some(value) = query.include.as_deref() else {
        return Ok(Include::default());
    };
    if value.is_empty() {
        return Err(ApiError::bad_request(
            "include must contain summary or body",
        ));
    }
    let mut include = Include::default();
    for part in value.split([',', '/']) {
        match part {
            "summary" => include.summary = true,
            "body" => include.body = true,
            _ => {
                return Err(ApiError::bad_request(
                    "include must be summary, body, or both",
                ));
            }
        }
    }
    Ok(include)
}

fn parse_since(query: &StreamQuery, headers: &HeaderMap) -> Result<Option<u64>, ApiError> {
    let value = match query.since.as_deref() {
        Some(value) => Some(value),
        None => headers
            .get("last-event-id")
            .map(|value| {
                value
                    .to_str()
                    .map_err(|_| ApiError::bad_request("Last-Event-ID must be ASCII"))
            })
            .transpose()?,
    };
    value
        .map(|value| {
            value.parse::<u64>().map_err(|_| {
                ApiError::bad_request("since and Last-Event-ID must be unsigned integers")
            })
        })
        .transpose()
}

#[derive(Clone)]
pub struct StreamService {
    inner: Arc<Inner>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct StreamStats {
    pub active: usize,
    pub rejected_global: usize,
    pub rejected_per_ip: usize,
    pub rejected_body: usize,
    pub lagged: usize,
    pub queue_full: usize,
    pub broadcast_lagged: usize,
    pub sent_events: u64,
    pub heartbeat_ticks: u64,
    pub heartbeats: u64,
    pub fanout_events: u64,
    pub fanout_total_ms: f64,
    pub fanout_max_ms: f64,
}

#[derive(Default)]
struct StreamCounters {
    active: AtomicUsize,
    rejected_global: AtomicUsize,
    rejected_per_ip: AtomicUsize,
    rejected_body: AtomicUsize,
    lagged: AtomicUsize,
    queue_full: AtomicUsize,
    broadcast_lagged: AtomicUsize,
    sent_events: AtomicU64,
    heartbeat_ticks: AtomicU64,
    heartbeats: AtomicU64,
    fanout_events: AtomicU64,
    fanout_nanos: AtomicU64,
    fanout_max_nanos: AtomicU64,
}

impl StreamCounters {
    fn record_fanout(&self, duration: Duration) {
        let nanos = duration.as_nanos().min(u128::from(u64::MAX)) as u64;
        self.fanout_events.fetch_add(1, Ordering::Relaxed);
        self.fanout_nanos.fetch_add(nanos, Ordering::Relaxed);
        self.fanout_max_nanos.fetch_max(nanos, Ordering::Relaxed);
        metrics::histogram!("kb_stream_fanout_seconds").record(duration.as_secs_f64());
    }

    fn stats(&self) -> StreamStats {
        StreamStats {
            active: self.active.load(Ordering::Relaxed),
            rejected_global: self.rejected_global.load(Ordering::Relaxed),
            rejected_per_ip: self.rejected_per_ip.load(Ordering::Relaxed),
            rejected_body: self.rejected_body.load(Ordering::Relaxed),
            lagged: self.lagged.load(Ordering::Relaxed),
            queue_full: self.queue_full.load(Ordering::Relaxed),
            broadcast_lagged: self.broadcast_lagged.load(Ordering::Relaxed),
            sent_events: self.sent_events.load(Ordering::Relaxed),
            heartbeat_ticks: self.heartbeat_ticks.load(Ordering::Relaxed),
            heartbeats: self.heartbeats.load(Ordering::Relaxed),
            fanout_events: self.fanout_events.load(Ordering::Relaxed),
            fanout_total_ms: self.fanout_nanos.load(Ordering::Relaxed) as f64 / 1_000_000.0,
            fanout_max_ms: self.fanout_max_nanos.load(Ordering::Relaxed) as f64 / 1_000_000.0,
        }
    }
}

struct Inner {
    config: Config,
    store: Arc<dyn StoreView>,
    builder: Arc<EventBuilder>,
    compat: CompatBuilder,
    archives: archives::State,
    event_notify: tokio::sync::Notify,
    kms: killmail_stream::State,
    socket: socketkill::State,
    clock: Arc<dyn Clock>,
    broadcast: broadcast::Sender<Arc<StreamEvent>>,
    shards: Vec<ShardHandle>,
    next_shard: AtomicUsize,
    registry: Arc<Registry>,
    counters: Arc<StreamCounters>,
}

struct ShardHandle {
    tx: mpsc::UnboundedSender<ShardCommand>,
    rx: Mutex<Option<mpsc::UnboundedReceiver<ShardCommand>>>,
}

enum ShardCommand {
    Register(Connection, oneshot::Sender<()>),
}

struct Registry {
    max_conns: usize,
    max_conns_per_ip: usize,
    max_body_conns: usize,
    counts: Mutex<Counts>,
    next_id: AtomicU64,
    counters: Arc<StreamCounters>,
}

#[derive(Default)]
struct Counts {
    total: usize,
    body: usize,
    by_ip: HashMap<IpAddr, usize>,
}

struct ConnectionGuard {
    registry: Arc<Registry>,
    id: u64,
    ip: Option<IpAddr>,
    body: bool,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        let mut counts = self
            .registry
            .counts
            .lock()
            .expect("connection registry lock");
        self.registry
            .counters
            .active
            .fetch_sub(1, Ordering::Relaxed);
        metrics::gauge!("kb_stream_connections")
            .set(self.registry.counters.active.load(Ordering::Relaxed) as f64);
        counts.total = counts.total.saturating_sub(1);
        if self.body {
            counts.body = counts.body.saturating_sub(1);
        }
        if let Some(ip) = self.ip {
            if let Some(count) = counts.by_ip.get_mut(&ip) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    counts.by_ip.remove(&ip);
                }
            }
        }
    }
}

impl Registry {
    fn new(config: &Config, counters: Arc<StreamCounters>) -> Self {
        Self {
            max_conns: config.max_conns,
            max_conns_per_ip: config.max_conns_per_ip,
            max_body_conns: config.max_body_conns,
            counts: Mutex::new(Counts::default()),
            next_id: AtomicU64::new(1),
            counters,
        }
    }

    fn admit(
        self: &Arc<Self>,
        ip: Option<IpAddr>,
        body: bool,
    ) -> Result<ConnectionGuard, ApiError> {
        let mut counts = self.counts.lock().expect("connection registry lock");
        if counts.total >= self.max_conns {
            self.counters
                .rejected_global
                .fetch_add(1, Ordering::Relaxed);
            metrics::counter!("kb_stream_rejected_global_total").increment(1);
            return Err(ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                "global stream connection limit reached",
            )
            .with_retry_after(1));
        }
        if let Some(ip) = ip {
            if counts.by_ip.get(&ip).copied().unwrap_or(0) >= self.max_conns_per_ip {
                self.counters
                    .rejected_per_ip
                    .fetch_add(1, Ordering::Relaxed);
                metrics::counter!("kb_stream_rejected_per_ip_total").increment(1);
                return Err(ApiError::new(
                    StatusCode::TOO_MANY_REQUESTS,
                    "rate_limited",
                    "per-IP stream connection limit reached",
                )
                .with_retry_after(1));
            }
        }
        if body && counts.body >= self.max_body_conns {
            self.counters.rejected_body.fetch_add(1, Ordering::Relaxed);
            metrics::counter!("kb_stream_rejected_body_total").increment(1);
            return Err(ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                "body stream connection limit reached",
            )
            .with_retry_after(1));
        }
        counts.total += 1;
        if body {
            counts.body += 1;
        }
        if let Some(ip) = ip {
            *counts.by_ip.entry(ip).or_default() += 1;
        }
        self.counters.active.fetch_add(1, Ordering::Relaxed);
        metrics::gauge!("kb_stream_connections")
            .set(self.counters.active.load(Ordering::Relaxed) as f64);
        Ok(ConnectionGuard {
            registry: Arc::clone(self),
            id: self.next_id.fetch_add(1, Ordering::Relaxed),
            ip,
            body,
        })
    }
}

struct Connection {
    id: u64,
    tx: mpsc::Sender<Bytes>,
    close: Option<oneshot::Sender<Bytes>>,
    filter: Filter,
    include: Include,
    store: Arc<dyn StoreView>,
    builder: Arc<EventBuilder>,
    next_replay: u64,
    replay_end: u64,
    cursor: u64,
    ready: bool,
    pending: VecDeque<Arc<StreamEvent>>,
    last_event_id: u64,
    _guard: ConnectionGuard,
    counters: Arc<StreamCounters>,
    deadline: Instant,
    max_pending: usize,
}

impl Connection {
    fn frame(&self, event: &StreamEvent) -> Bytes {
        match (self.include.summary, self.include.body) {
            (false, false) => event.frames.plain.clone(),
            (true, false) => event.frames.summary.clone(),
            (false, true) => event.frames.body.clone(),
            (true, true) => event.frames.summary_body.clone(),
        }
    }

    fn close_with(&mut self, frame: Bytes) {
        if let Some(close) = self.close.take() {
            let _ = close.send(frame);
        }
    }

    fn lagged(&mut self) {
        self.counters.lagged.fetch_add(1, Ordering::Relaxed);
        metrics::counter!("kb_stream_lagged_total").increment(1);
        self.close_with(lagged_frame(self.last_event_id));
    }
}

enum SendStatus {
    Sent,
    Full,
    Closed,
}

impl Connection {
    fn note_queue_full(&self) {
        self.counters.queue_full.fetch_add(1, Ordering::Relaxed);
        metrics::counter!("kb_stream_queue_full_total").increment(1);
    }

    fn try_send_event(&mut self, event: Arc<StreamEvent>) -> SendStatus {
        if event.seq <= self.cursor {
            return SendStatus::Sent;
        }
        if !self.filter.matches(&event.filter) {
            self.cursor = event.seq;
            return SendStatus::Sent;
        }
        match self.tx.try_send(self.frame(&event)) {
            Ok(()) => {
                self.cursor = event.seq;
                self.last_event_id = event.seq;
                SendStatus::Sent
            }
            Err(mpsc::error::TrySendError::Full(_)) => SendStatus::Full,
            Err(mpsc::error::TrySendError::Closed(_)) => SendStatus::Closed,
        }
    }

    fn send_event(&mut self, event: Arc<StreamEvent>) -> bool {
        match self.try_send_event(event) {
            SendStatus::Sent => true,
            SendStatus::Full => {
                self.note_queue_full();
                self.lagged();
                false
            }
            SendStatus::Closed => false,
        }
    }

    async fn drive_replay(&mut self) -> Result<bool, StoreError> {
        if self.ready {
            return Ok(true);
        }
        let events = self
            .store
            .events_after(self.next_replay, REPLAY_BATCH)
            .await?;
        let mut last = self.next_replay;
        for event in events {
            if event.seq > self.replay_end {
                break;
            }
            last = event.seq;
            if event.kind == EventKind::Record {
                let event = self.builder.build(event).await?;
                if !self.send_event(event) {
                    return Ok(false);
                }
            }
        }
        self.next_replay = last;
        if last >= self.replay_end {
            self.ready = true;
            while let Some(event) = self.pending.pop_front() {
                if !self.send_event(event) {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}

struct Shard {
    receiver: broadcast::Receiver<Arc<StreamEvent>>,
    commands: mpsc::UnboundedReceiver<ShardCommand>,
    shutdown: watch::Receiver<bool>,
    connections: HashMap<u64, Connection>,
    heartbeat: tokio::time::Interval,
    counters: Arc<StreamCounters>,
}

impl Shard {
    fn new(
        receiver: broadcast::Receiver<Arc<StreamEvent>>,
        commands: mpsc::UnboundedReceiver<ShardCommand>,
        shutdown: watch::Receiver<bool>,
        heartbeat_secs: u64,
        counters: Arc<StreamCounters>,
    ) -> Self {
        let heartbeat = Duration::from_secs(heartbeat_secs);
        Self {
            receiver,
            commands,
            shutdown,
            connections: HashMap::new(),
            heartbeat: interval_at(Instant::now() + heartbeat, heartbeat),
            counters,
        }
    }

    async fn run(mut self) {
        loop {
            tokio::select! {
                command = self.commands.recv() => {
                    match command {
                        Some(ShardCommand::Register(mut connection, registered)) => {
                            if let Err(error) = connection.drive_replay().await {
                                tracing::warn!(connection_id = connection.id, %error, "stream replay");
                            }
                            self.connections.insert(connection.id, connection);
                            let _ = registered.send(());
                        }
                        None => break,
                    }
                }
                event = self.receiver.recv() => {
                    match event {
                        Ok(event) => {
                            self.handle_event(event).await;
                            // Let connection writers drain before the next burst event fills their queues.
                            tokio::task::yield_now().await;
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            self.counters.broadcast_lagged.fetch_add(1, Ordering::Relaxed);
                            metrics::counter!("kb_stream_broadcast_lagged_total").increment(1);
                            self.connections.retain(|_, connection| {
                                connection.lagged();
                                false
                            });
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
                _ = self.heartbeat.tick() => {
                    self.tick().await;
                }
                changed = self.shutdown.changed() => {
                    if changed.is_err() || *self.shutdown.borrow() {
                        break;
                    }
                }
            }
        }
        for (_, mut connection) in self.connections.drain() {
            connection.close_with(RETRY.clone());
        }
    }

    async fn handle_event(&mut self, event: Arc<StreamEvent>) {
        let started = Instant::now();
        let mut retry = Vec::new();
        self.connections.retain(|_, connection| {
            if !connection.ready {
                if event.seq <= connection.replay_end {
                    return true;
                }
                if connection.pending.len() >= connection.max_pending {
                    connection.note_queue_full();
                    connection.lagged();
                    return false;
                }
                connection.pending.push_back(Arc::clone(&event));
                true
            } else {
                match connection.try_send_event(Arc::clone(&event)) {
                    SendStatus::Sent => true,
                    SendStatus::Full => {
                        retry.push((connection.id, Arc::clone(&event)));
                        true
                    }
                    SendStatus::Closed => false,
                }
            }
        });
        if !retry.is_empty() {
            tokio::task::yield_now().await;
            for (id, event) in retry {
                let remove = match self.connections.get_mut(&id) {
                    Some(connection) => match connection.try_send_event(event) {
                        SendStatus::Sent => false,
                        SendStatus::Full => {
                            connection.note_queue_full();
                            connection.lagged();
                            true
                        }
                        SendStatus::Closed => true,
                    },
                    None => false,
                };
                if remove {
                    self.connections.remove(&id);
                }
            }
        }
        self.counters.record_fanout(started.elapsed());
    }

    async fn tick(&mut self) {
        self.counters
            .heartbeat_ticks
            .fetch_add(1, Ordering::Relaxed);
        metrics::counter!("kb_stream_heartbeat_ticks_total").increment(1);
        let now = Instant::now();
        self.connections.retain(|_, connection| {
            if now >= connection.deadline {
                connection.close_with(RETRY.clone());
                return false;
            }
            match connection.tx.try_send(HEARTBEAT.clone()) {
                Ok(()) => {
                    self.counters.heartbeats.fetch_add(1, Ordering::Relaxed);
                    metrics::counter!("kb_stream_heartbeats_total").increment(1);
                    true
                }
                Err(mpsc::error::TrySendError::Full(_)) => {
                    connection.note_queue_full();
                    connection.lagged();
                    false
                }
                Err(mpsc::error::TrySendError::Closed(_)) => false,
            }
        });
        let ids: Vec<u64> = self.connections.keys().copied().collect();
        for id in ids {
            let Some(mut connection) = self.connections.remove(&id) else {
                continue;
            };
            let alive = match connection.drive_replay().await {
                Ok(alive) => alive,
                Err(error) => {
                    tracing::warn!(connection_id = id, %error, "stream replay");
                    true
                }
            };
            if alive {
                self.connections.insert(id, connection);
            }
        }
    }
}

pub struct Running {
    shutdown_tx: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl Running {
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        for task in self.tasks.drain(..) {
            if let Err(error) = task.await {
                tracing::warn!(%error, "stream task shutdown");
            }
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

impl StreamService {
    pub fn new(store: Arc<dyn StoreView>, config: Config, clock: Arc<dyn Clock>) -> Self {
        let (broadcast, _) = broadcast::channel(config.broadcast_capacity);
        let shards = (0..config.shards)
            .map(|_| {
                let (tx, rx) = mpsc::unbounded_channel();
                ShardHandle {
                    tx,
                    rx: Mutex::new(Some(rx)),
                }
            })
            .collect();
        let prices = PriceHistory::new(config.data_dir.join("prices"));
        let builder = Arc::new(EventBuilder::new(
            Arc::clone(&store),
            Dims::default(),
            prices.clone(),
        ));
        let compat = CompatBuilder::with_prices(Arc::new(Dims::default()), prices);
        let counters = Arc::new(StreamCounters::default());
        Self {
            inner: Arc::new(Inner {
                config: config.clone(),
                store,
                builder,
                compat,
                archives: archives::State::default(),
                event_notify: tokio::sync::Notify::new(),
                kms: killmail_stream::State::default(),
                socket: socketkill::State::default(),
                clock,
                broadcast,
                shards,
                next_shard: AtomicUsize::new(0),
                registry: Arc::new(Registry::new(&config, Arc::clone(&counters))),
                counters,
            }),
        }
    }

    pub fn with_dims(
        store: Arc<dyn StoreView>,
        config: Config,
        clock: Arc<dyn Clock>,
        dims: Dims,
    ) -> Self {
        let mut service = Self::new(store, config, clock);
        Arc::get_mut(&mut service.inner)
            .expect("new service has one owner")
            .builder = Arc::new(EventBuilder::new(
            Arc::clone(&service.inner.store),
            dims.clone(),
            PriceHistory::new(service.inner.config.data_dir.join("prices")),
        ));
        Arc::get_mut(&mut service.inner)
            .expect("new service has one owner")
            .compat = CompatBuilder::with_prices(
            Arc::new(dims),
            PriceHistory::new(service.inner.config.data_dir.join("prices")),
        );
        service
    }

    pub fn start(&self) -> Running {
        let (shutdown, receiver) = watch::channel(false);
        let mut tasks = Vec::with_capacity(self.inner.shards.len() + 1);
        for handle in &self.inner.shards {
            let commands = handle
                .rx
                .lock()
                .expect("shard receiver lock")
                .take()
                .expect("stream service started once");
            let shard = Shard::new(
                self.inner.broadcast.subscribe(),
                commands,
                receiver.clone(),
                self.inner.config.heartbeat_secs,
                Arc::clone(&self.inner.counters),
            );
            tasks.push(tokio::spawn(shard.run()));
        }
        let tail = tail_events(Arc::clone(&self.inner), receiver);
        tasks.push(tokio::spawn(tail));
        Running {
            shutdown_tx: shutdown,
            tasks,
        }
    }

    /// Publish a store event directly; useful for an embedded tail and tests.
    pub async fn publish(&self, event: Event) -> Result<(), StoreError> {
        if event.kind == EventKind::Record {
            let stream_event = self.inner.builder.build(event.clone()).await?;
            let _ = self.inner.broadcast.send(stream_event.clone());
            self.inner.event_notify.notify_waiters();
            socketkill::publish(self, &event)
                .await
                .map_err(|error| StoreError::invalid(error.body.message))?;
            self.inner
                .counters
                .sent_events
                .fetch_add(1, Ordering::Relaxed);
            metrics::counter!("kb_stream_sent_events_total").increment(1);
        }
        Ok(())
    }

    pub fn stats(&self) -> StreamStats {
        self.inner.counters.stats()
    }

    pub fn store(&self) -> &Arc<dyn StoreView> {
        &self.inner.store
    }
}

async fn tail_events(inner: Arc<Inner>, mut shutdown: watch::Receiver<bool>) {
    let mut cursor = match inner.store.high_seq().await {
        Ok(high) => high,
        Err(error) => {
            tracing::warn!(%error, "initial stream event cursor");
            0
        }
    };
    let poll = Duration::from_millis(inner.config.poll_interval_ms);
    let mut interval = interval_at(Instant::now() + poll, poll);
    loop {
        tokio::select! {
            _ = interval.tick() => {
                match inner.store.events_after(cursor, 1_000).await {
                    Ok(events) => {
                        for event in events {
                            if event.kind == EventKind::Record {
                                match inner.builder.build(event.clone()).await {
                                    Ok(stream_event) => {
                                        let _ = inner.broadcast.send(stream_event.clone());
                                        inner.event_notify.notify_waiters();
                                        if let Err(error) = socketkill::publish(&StreamService { inner: Arc::clone(&inner) }, &event).await {
                                            tracing::warn!(seq = event.seq, ?error, "publish Socket.IO event");
                                        }
                                        inner.counters.sent_events.fetch_add(1, Ordering::Relaxed);
                                        metrics::counter!("kb_stream_sent_events_total").increment(1);
                                    }
                                    Err(error) => {
                                        tracing::warn!(seq = event.seq, %error, "build stream event");
                                        break;
                                    }
                                }
                            }
                            cursor = event.seq;
                        }
                    }
                    Err(error) => tracing::warn!(%error, "tail store events"),
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }
}

async fn validate_since(service: &StreamService, since: u64, high: u64) -> Result<(), ApiError> {
    if since > high {
        return Err(ApiError::bad_request("since is ahead of the event log"));
    }
    if since == high {
        return Ok(());
    }
    let after = if since == 0 { 0 } else { since - 1 };
    let events = service
        .inner
        .store
        .events_after(after, 100)
        .await
        .map_err(store_error)?;
    let timestamp = events
        .iter()
        .filter(|event| event.seq >= since && event.kind == EventKind::Record)
        .map(|event| event.ingested_at)
        .find(|timestamp| *timestamp > 0);
    if let Some(timestamp) = timestamp {
        let max_age = service
            .inner
            .config
            .max_since_age_hours
            .saturating_mul(3_600);
        if u64::from(service.inner.clock.now()).saturating_sub(u64::from(timestamp)) > max_age {
            return Err(ApiError::new(
                StatusCode::GONE,
                "gone",
                format!(
                    "resume sequence is older than retention; use /v1/search/killmails?after_id={since}"
                ),
            ));
        }
    }
    Ok(())
}

fn client_ip(headers: &HeaderMap) -> Option<IpAddr> {
    headers
        .get("x-real-ip")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse().ok())
        .or_else(|| {
            headers
                .get("x-forwarded-for")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.split(',').next())
                .and_then(|value| value.trim().parse().ok())
        })
}

fn initial_pad() -> Bytes {
    let mut pad = BytesMut::with_capacity(2_048);
    pad.extend_from_slice(b": ");
    pad.resize(2_046, b' ');
    pad.extend_from_slice(b"\n\n");
    pad.freeze()
}

async fn stream(
    State(service): State<StreamService>,
    Query(query): Query<StreamQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let filter = parse_filter(&query)?;
    let include = parse_include(&query)?;
    let since = parse_since(&query, &headers)?;
    let high = service.inner.store.high_seq().await.map_err(store_error)?;
    if let Some(since) = since {
        validate_since(&service, since, high).await?;
    }
    let cursor = since.unwrap_or(high);
    let ip = client_ip(&headers);
    let guard = service.inner.registry.admit(ip, include.body)?;
    let id = guard.id;
    let (tx, rx) = mpsc::channel(service.inner.config.client_queue_frames);
    let (close_tx, close_rx) = oneshot::channel();
    let connection = Connection {
        id,
        tx,
        close: Some(close_tx),
        filter,
        include,
        store: Arc::clone(&service.inner.store),
        builder: Arc::clone(&service.inner.builder),
        next_replay: cursor,
        replay_end: high,
        cursor,
        ready: cursor >= high,
        pending: VecDeque::new(),
        last_event_id: cursor,
        _guard: guard,
        counters: Arc::clone(&service.inner.counters),
        deadline: Instant::now() + Duration::from_secs(service.inner.config.max_lifetime_secs),
        max_pending: service.inner.config.client_queue_frames,
    };
    let shard =
        service.inner.next_shard.fetch_add(1, Ordering::Relaxed) % service.inner.shards.len();
    let (registered_tx, registered_rx) = oneshot::channel();
    service.inner.shards[shard]
        .tx
        .send(ShardCommand::Register(connection, registered_tx))
        .map_err(|_| ApiError::unavailable("stream shard is unavailable", 1))?;
    registered_rx
        .await
        .map_err(|_| ApiError::unavailable("stream shard is unavailable", 1))?;
    let body = Body::from_stream(connection_stream(rx, close_rx));
    let mut response = Response::new(body);
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream; charset=utf-8"),
    );
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache, no-transform"),
    );
    response
        .headers_mut()
        .insert("x-accel-buffering", HeaderValue::from_static("no"));
    Ok(response)
}

fn connection_stream(
    mut rx: mpsc::Receiver<Bytes>,
    mut close: oneshot::Receiver<Bytes>,
) -> impl futures_util::Stream<Item = Result<Bytes, Infallible>> {
    async_stream::stream! {
        yield Ok(initial_pad());
        loop {
            tokio::select! {
                biased;
                closed = &mut close => {
                    while let Ok(frame) = rx.try_recv() {
                        yield Ok(frame);
                    }
                    if let Ok(frame) = closed {
                        yield Ok(frame);
                    }
                    break;
                }
                frame = rx.recv() => {
                    match frame {
                        Some(frame) => yield Ok(frame),
                        None => break,
                    }
                }
            }
        }
    }
}

async fn feed_head(State(service): State<StreamService>) -> Result<Response, ApiError> {
    let seq = service.inner.store.high_seq().await.map_err(store_error)?;
    Ok(with_cache(
        Json(serde_json::json!({"seq": seq, "batch_size": BATCH_SIZE})),
        CacheControl::public(1),
    ))
}

async fn feed_batches(
    State(service): State<StreamService>,
    Path(start): Path<String>,
) -> Result<Response, ApiError> {
    let start = start
        .parse::<u64>()
        .map_err(|_| ApiError::bad_request("batch start must be an unsigned integer"))?;
    if start % BATCH_SIZE != 0 {
        return Err(ApiError::bad_request(
            "batch start must be a multiple of 100",
        ));
    }
    let head = service.inner.store.high_seq().await.map_err(store_error)?;
    if start > head {
        return Err(ApiError::not_found("batch is in the future"));
    }
    let end = start
        .checked_add(BATCH_SIZE)
        .ok_or_else(|| ApiError::bad_request("batch start is too large"))?;
    let events = service
        .inner
        .store
        .events_after(start.saturating_sub(1), BATCH_SIZE as usize)
        .await
        .map_err(store_error)?;
    let mut output = BytesMut::new();
    for event in events {
        if event.seq < start || event.seq >= end || event.kind != EventKind::Record {
            continue;
        }
        let event = service
            .inner
            .builder
            .build(event)
            .await
            .map_err(store_error)?;
        output.extend_from_slice(&event.json);
        output.extend_from_slice(b"\n");
    }
    let cache = if end <= head.saturating_add(1) {
        CacheControl::immutable()
    } else {
        CacheControl::public(1)
    };
    let mut response = Response::new(Body::from(output.freeze()));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/x-ndjson"),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, cache.header_value());
    Ok(response)
}

fn with_cache<T: IntoResponse>(response: T, cache: CacheControl) -> Response {
    let mut response = response.into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, cache.header_value());
    response
}

fn store_error(error: StoreError) -> ApiError {
    match error {
        StoreError::Unavailable { retry_after } => {
            ApiError::unavailable("store I/O queue is unavailable", retry_after)
        }
        StoreError::PoolStopped => ApiError::unavailable("store I/O pool stopped", 1),
        StoreError::Remote {
            status: 0 | 503, ..
        }
        | StoreError::Io { .. } => ApiError::unavailable(error.to_string(), 1),
        _ => ApiError::internal(error.to_string()),
    }
}

async fn cors_preflight() -> StatusCode {
    StatusCode::OK
}

pub fn router(service: StreamService) -> Router {
    let public = Router::new()
        .route("/v1/stream", get(stream).options(cors_preflight))
        .route("/v1/feed/head", get(feed_head).options(cors_preflight))
        .route(
            "/v1/feed/batches/{start}",
            get(feed_batches).options(cors_preflight),
        )
        .route_layer(open_cors());
    let compatibility = Router::new()
        .merge(archives::routes())
        .merge(killmail_stream::routes())
        .merge(socketkill::routes())
        .route_layer(open_cors());
    Router::new()
        .merge(public)
        .merge(compatibility)
        .fallback(|| async { ApiError::not_found("route not found") })
        .layer(open_cors())
        .with_state(service)
}

pub fn open_store(config: &Config) -> Result<Arc<dyn StoreView>, StoreError> {
    if let Some(path) = config.store_view.strip_prefix("file:") {
        let path = PathBuf::from(path);
        let store_dir = if path.join("MANIFEST.json").is_file() {
            path
        } else {
            path.join("store")
        };
        Ok(Arc::new(LocalStore::open(
            &store_dir,
            ReaderOpts {
                block_cache_bytes: config.block_cache_bytes,
                ..ReaderOpts::default()
            },
            config.io_threads,
            config.io_queue,
        )?))
    } else {
        let token = std::env::var(&config.internal_token_env)
            .ok()
            .filter(|token| !token.is_empty())
            .map(Arc::from);
        Ok(Arc::new(RemoteStore::with_token(
            &config.store_view,
            token,
        )?))
    }
}

pub async fn serve(config: Config) -> anyhow::Result<()> {
    config.validate()?;
    let store = open_store(&config)?;
    let dims_path = config.dimensions_path();
    let dims = if dims_path.is_file() {
        Dims::load(&dims_path)?
    } else {
        Dims::default()
    };
    let service = StreamService::with_dims(store, config.clone(), Arc::new(SystemClock), dims);
    let running = service.start();
    let metrics = metrics_recorder()?;
    let metrics_task = tokio::spawn(serve_metrics(
        config.metrics_listen,
        metrics,
        shutdown_signal(),
    ));
    let serving = serve_all(&config.listen, router(service), shutdown_signal()).await;
    running.shutdown().await;
    let metrics_result = metrics_task.await;
    serving?;
    metrics_result??;
    Ok(())
}

#[cfg(test)]
mod tests;
