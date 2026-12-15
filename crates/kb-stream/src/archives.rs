use crate::StreamService;
use crate::compat::{for_each_record, record as compat_record};
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Query, State as AxumState},
    http::{HeaderMap, HeaderValue, header},
    response::{IntoResponse, Response},
    routing::get,
};
use bytes::{Bytes, BytesMut};
use kb_core::{
    compat::CompatRecord,
    dims::Dims,
    http::{ApiError, CacheControl},
    store::EventKind,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    convert::Infallible,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use time::{Date, OffsetDateTime, format_description::FormatItem, macros::format_description};
use tokio::time::{Instant, interval_at};

const FEED_POLL_SCHEMA: &str = "https://eve-kill.com/api/schemas/feed-poll-response.json";
const FEED_INDEX_SCHEMA: &str = "https://eve-kill.com/api/schemas/feed-index-response.json";
const FEED_STATUS_SCHEMA: &str = "https://eve-kill.com/api/schemas/feed-status-response.json";
const DATE_FORMAT: &[FormatItem<'static>] = format_description!("[year][month][day]");
const SSE_BATCH_SIZE: usize = 1_000;
const SSE_HEARTBEAT: Duration = Duration::from_secs(15);

const TOTALS_CACHE_TTL: Duration = Duration::from_secs(60);

pub(crate) struct State {
    totals: Mutex<Option<TotalsCache>>,
}

struct TotalsCache {
    store_id: String,
    computed: Instant,
    totals: BTreeMap<String, u64>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            totals: Mutex::new(None),
        }
    }
}

static FEED_CLIENTS: AtomicUsize = AtomicUsize::new(0);

/// Routes used by the host-compatible R2Z2 and EVE-KILL APIs.
pub(crate) fn routes() -> Router<StreamService> {
    Router::new()
        .route("/ephemeral/sequence.json", get(r2z2_sequence))
        .route("/ephemeral/{sequence}", get(r2z2_ephemeral))
        .route("/history/totals.json", get(r2z2_totals))
        .route("/history/{date}", get(r2z2_history))
        .route("/history/raw/{date}", get(r2z2_raw_history))
        .route("/api/feed", get(feed_index))
        .route("/feed", get(feed_index))
        .route("/api/feed/poll", get(feed_poll))
        .route("/feed/poll", get(feed_poll))
        .route("/api/feed/status", get(feed_status))
        .route("/api/feed/stream", get(feed_stream))
        .route("/feed/stream", get(feed_stream))
}

fn cached<T: IntoResponse>(value: T) -> Response {
    crate::with_cache(value, CacheControl::public(1))
}

fn json_error(error: serde_json::Error) -> ApiError {
    ApiError::internal(format!("serialize compatibility record: {error}"))
}

async fn r2z2_sequence(AxumState(service): AxumState<StreamService>) -> Result<Response, ApiError> {
    let sequence = service
        .inner
        .store
        .high_seq()
        .await
        .map_err(crate::compat::store_error)?;
    Ok(cached(Json(json!({"sequence": sequence}))))
}

async fn r2z2_ephemeral(
    AxumState(service): AxumState<StreamService>,
    Path(sequence): Path<String>,
) -> Result<Response, ApiError> {
    let sequence = sequence
        .strip_suffix(".json")
        .and_then(|sequence| sequence.parse::<u64>().ok())
        .filter(|sequence| *sequence > 0)
        .ok_or_else(|| ApiError::not_found("sequence is not present"))?;
    let high = service
        .inner
        .store
        .high_seq()
        .await
        .map_err(crate::compat::store_error)?;
    if sequence > high {
        return Err(ApiError::not_found("sequence is in the future"));
    }
    let events = service
        .inner
        .store
        .events_after(sequence - 1, 1)
        .await
        .map_err(crate::compat::store_error)?;
    let event = events
        .iter()
        .find(|event| event.seq == sequence)
        .ok_or_else(|| ApiError::not_found("sequence is not present"))?;
    if event.kind != EventKind::Record {
        return Err(ApiError::not_found("sequence is not a killmail"));
    }
    let record = compat_record(&service, event)
        .await?
        .ok_or_else(|| ApiError::not_found("killmail is not present"))?;
    let esi = service
        .inner
        .compat
        .raw_json(&record)
        .map_err(crate::compat::store_error)?;
    let zkb = serde_json::to_value(&record.zkb).map_err(json_error)?;
    Ok(cached(Json(json!({
        "killmail_id": event.id,
        "hash": event.hash.to_hex(),
        "esi": esi,
        "zkb": zkb,
        "uploaded_at": event.ingested_at,
        "sequence_id": event.seq,
    }))))
}

fn parse_date(date: &str) -> Result<String, ApiError> {
    Date::parse(date.strip_suffix(".json").unwrap_or(date), DATE_FORMAT)
        .map_err(|_| ApiError::bad_request("date must be YYYYMMDD"))
        .and_then(|date| {
            date.format(DATE_FORMAT)
                .map_err(|_| ApiError::bad_request("invalid date"))
        })
}

fn record_date(record: &CompatRecord) -> Result<String, ApiError> {
    OffsetDateTime::from_unix_timestamp(i64::from(record.extracted.time))
        .map_err(|error| ApiError::internal(format!("invalid killmail timestamp: {error}")))
        .and_then(|time| {
            time.format(DATE_FORMAT)
                .map_err(|error| ApiError::internal(format!("format killmail date: {error}")))
        })
}

async fn compute_totals(service: &StreamService) -> Result<BTreeMap<String, u64>, ApiError> {
    let mut totals = BTreeMap::<String, u64>::new();
    for_each_record(&service.inner.store, &service.inner.compat, |record| {
        *totals.entry(record_date(&record)?).or_default() += 1;
        Ok(())
    })
    .await?;
    Ok(totals)
}

async fn r2z2_totals(AxumState(service): AxumState<StreamService>) -> Result<Response, ApiError> {
    let store_id = service
        .inner
        .store
        .status()
        .await
        .map_err(crate::compat::store_error)?
        .store_id;
    let cached_totals = {
        let cache = service
            .inner
            .archives
            .totals
            .lock()
            .expect("archive totals cache lock");
        cache
            .as_ref()
            .filter(|cache| {
                cache.store_id == store_id && cache.computed.elapsed() < TOTALS_CACHE_TTL
            })
            .map(|cache| cache.totals.clone())
    };
    if let Some(totals) = cached_totals {
        return Ok(cached(Json(totals)));
    }
    let totals = compute_totals(&service).await?;
    *service
        .inner
        .archives
        .totals
        .lock()
        .expect("archive totals cache lock") = Some(TotalsCache {
        store_id,
        computed: Instant::now(),
        totals: totals.clone(),
    });
    Ok(cached(Json(totals)))
}

async fn r2z2_history(
    AxumState(service): AxumState<StreamService>,
    Path(date): Path<String>,
) -> Result<Response, ApiError> {
    let date = parse_date(&date)?;
    let mut history = BTreeMap::<String, String>::new();
    for_each_record(&service.inner.store, &service.inner.compat, |record| {
        if record_date(&record)? == date {
            history.insert(record.record.id.0.to_string(), record.zkb.hash.clone());
        }
        Ok(())
    })
    .await?;
    Ok(cached(Json(history)))
}

async fn r2z2_raw_history(
    AxumState(service): AxumState<StreamService>,
    Path(date): Path<String>,
) -> Result<Response, ApiError> {
    let date = parse_date(&date)?;
    let mut history = BTreeMap::<String, Value>::new();
    for_each_record(&service.inner.store, &service.inner.compat, |record| {
        if record_date(&record)? == date {
            history.insert(
                record.record.id.0.to_string(),
                service
                    .inner
                    .compat
                    .zkill_json(&record)
                    .map_err(crate::compat::store_error)?,
            );
        }
        Ok(())
    })
    .await?;
    Ok(cached(Json(history)))
}

#[derive(Debug, Deserialize)]
struct PollQuery {
    after: Option<u64>,
    limit: Option<u64>,
}

fn poll_url(after: u64, limit: u64) -> String {
    format!("/feed/poll?after={after}&limit={limit}")
}

async fn feed_poll(
    AxumState(service): AxumState<StreamService>,
    Query(query): Query<PollQuery>,
) -> Result<Response, ApiError> {
    let after = query.after.unwrap_or(0);
    let limit = query.limit.unwrap_or(100).clamp(1, 1_000);
    let head = service
        .inner
        .store
        .high_seq()
        .await
        .map_err(crate::compat::store_error)?;
    let last = head.saturating_sub(limit);
    let mut data = Vec::new();
    let mut next = after;
    let has_more;

    // after=0 is a head-only kickstart, not a request to replay the whole log.
    if after != 0 {
        let events = service
            .inner
            .store
            .events_after(after, limit as usize + 1)
            .await
            .map_err(crate::compat::store_error)?;
        has_more = events.len() > limit as usize;
        for event in events.into_iter().take(limit as usize) {
            next = event.seq;
            if event.kind != EventKind::Record {
                continue;
            }
            let Some(record) = compat_record(&service, &event).await? else {
                continue;
            };
            let esi = service
                .inner
                .compat
                .eve_esi_json(&record)
                .map_err(crate::compat::store_error)?;
            data.push(json!({
                "seq": event.seq,
                "killmail_id": event.id,
                "killmail_hash": event.hash.to_hex(),
                "data": esi,
            }));
        }
    } else {
        has_more = head > 0;
    }

    let response = Json(json!({
        "$schema": FEED_POLL_SCHEMA,
        "data": data,
        "latest": (head > 0).then_some(head),
        "hasMore": has_more,
        "next": poll_url(next, limit),
        "last": poll_url(last, limit),
    }));
    let mut response = response.into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    Ok(response)
}

async fn feed_index() -> Response {
    cached(Json(json!({
        "$schema": FEED_INDEX_SCHEMA,
        "name": "EVE-Kill Feed API",
        "description": "Real-time killmail feed via SSE (push) or polling (pull). All killmails are delivered in ESI-compatible format. Events use a monotonic sequence ID that reflects processing order — use this as your cursor, not killmail_id.",
        "endpoints": {
            "GET /feed/stream": {
                "description": "Server-Sent Events stream of killmails in ESI format",
                "params": {"topics": "Comma-separated topic filters (default: all). Only matching kills are streamed."},
                "headers": {"Last-Event-ID": "Sequence ID to resume from after reconnect (catches up from database)"},
                "example": "curl -N '/api/feed/stream?topics=solo,10b'"
            },
            "GET /feed/poll": {
                "description": "Poll for killmails after a sequence ID, returned in ESI format.",
                "params": {"after": "Sequence cursor (0 returns the current head)", "limit": "Max results 1–1000 (default: 100)"},
                "example": "curl '/api/feed/poll?after=1&limit=100'"
            },
            "GET /feed/status": {"description": "Feed health: connected SSE clients, current sequence head"}
        },
        "topics": {
            "universal": ["all"],
            "kill_type": ["solo", "npc"],
            "value": ["10b", "5b"],
            "security": ["highsec", "lowsec", "nullsec", "wspace", "abyssal"],
            "ship_class": ["big", "citadel", "capitals", "freighters", "supercarriers", "titans", "frigates", "destroyers", "cruisers", "battlecruisers", "battleships", "t1", "t2", "t3"],
            "location": ["system.{id}", "region.{id}", "constellation.{id}"],
            "entity": ["victim.{id}", "attacker.{id}"]
        },
        "note": "Topic filtering is available on the SSE stream. The poll endpoint returns all kills — filter client-side if needed."
    })))
}

async fn feed_status(AxumState(service): AxumState<StreamService>) -> Result<Response, ApiError> {
    let latest_seq = service
        .inner
        .store
        .high_seq()
        .await
        .map_err(crate::compat::store_error)?;
    Ok(Json(json!({
        "$schema": FEED_STATUS_SCHEMA,
        "status": "ok",
        "clients": FEED_CLIENTS.load(Ordering::Relaxed),
        "latestSeq": (latest_seq > 0).then_some(latest_seq),
    }))
    .into_response())
}

#[derive(Debug, Deserialize)]
struct StreamQuery {
    #[serde(rename = "lastEventId")]
    last_event_id: Option<String>,
    topics: Option<String>,
}

#[derive(Debug, Default)]
struct Topics {
    all: bool,
    values: Vec<String>,
}

fn parse_topics(raw: Option<&str>) -> Topics {
    let mut topics = Topics::default();
    match raw {
        None => topics.all = true,
        Some("") => topics.all = true,
        Some(raw) => {
            for topic in raw
                .split(',')
                .map(str::trim)
                .filter(|topic| !topic.is_empty())
            {
                if topic == "all" {
                    topics.all = true;
                } else {
                    topics.values.push(topic.to_owned());
                }
            }
        }
    }
    topics
}

fn parse_last_event_id(query: &StreamQuery, headers: &HeaderMap) -> Result<Option<u64>, ApiError> {
    let value = match query.last_event_id.as_deref() {
        Some(value) => Some(value),
        None => headers
            .get(header::HeaderName::from_static("last-event-id"))
            .map(|value| {
                value
                    .to_str()
                    .map_err(|_| ApiError::bad_request("Last-Event-ID must be ASCII"))
            })
            .transpose()?,
    };
    value
        .map(|value| {
            value
                .parse::<u64>()
                .map_err(|_| ApiError::bad_request("lastEventId must be an unsigned integer"))
        })
        .transpose()
}

fn contains_entity(values: &[Option<u64>], id: u64) -> bool {
    values.iter().flatten().any(|value| *value == id)
}

fn entity_matches(record: &CompatRecord, victim: bool, id: u64) -> bool {
    let victim_record = &record.extracted.victim;
    if victim {
        contains_entity(
            &[
                victim_record.character,
                victim_record.corporation,
                victim_record.alliance,
                victim_record.faction,
            ],
            id,
        )
    } else {
        record.extracted.attackers.iter().any(|attacker| {
            contains_entity(
                &[
                    attacker.character,
                    attacker.corporation,
                    attacker.alliance,
                    attacker.faction,
                ],
                id,
            )
        })
    }
}

fn topic_matches(topics: &Topics, record: &CompatRecord, dims: &Dims) -> bool {
    if topics.all {
        return true;
    }
    topics.values.iter().any(|topic| {
        let group = record.extracted.victim.ship_group;
        let category = record.extracted.victim.ship_category;
        let ship_type = record.extracted.victim.ship_type;
        let meta_group = u32::try_from(ship_type)
            .ok()
            .and_then(|id| dims.meta_group(id));
        let value = record.zkb.total_value;
        match topic.as_str() {
            "solo" => record.zkb.solo,
            "npc" => record.zkb.npc,
            "5b" => value >= 5_000_000_000.0,
            "10b" => value >= 10_000_000_000.0,
            "big" => value >= 1_000_000_000.0,
            "highsec" | "lowsec" | "nullsec" | "abyssal" => record
                .space()
                .zkb_label()
                .strip_prefix("loc:")
                .is_some_and(|label| label == topic),
            "wspace" => record.space().zkb_label() == "loc:w-space",
            "citadel" => category == 65,
            "capitals" => matches!(group, 547 | 485 | 1538 | 883 | 659 | 30 | 4594),
            "freighters" => matches!(group, 513 | 902),
            "supercarriers" => group == 659,
            "titans" => group == 30,
            "frigates" => matches!(group, 25 | 324 | 830 | 831 | 834 | 893 | 1283 | 1527),
            "destroyers" => matches!(group, 420 | 1305 | 1534),
            "cruisers" => matches!(group, 26 | 358 | 832 | 833 | 906 | 894 | 963 | 1972),
            "battlecruisers" => matches!(group, 419 | 1201 | 540),
            "battleships" => matches!(group, 27 | 898 | 900),
            "t1" => meta_group.unwrap_or(1) == 1,
            "t2" => meta_group == Some(2),
            "t3" => meta_group == Some(14),
            _ => {
                if let Some(id) = topic
                    .strip_prefix("system.")
                    .and_then(|id| id.parse::<u64>().ok())
                {
                    record.extracted.system == id
                } else if let Some(id) = topic
                    .strip_prefix("region.")
                    .and_then(|id| id.parse::<u64>().ok())
                {
                    u64::from(record.extracted.region) == id
                } else if let Some(id) = topic
                    .strip_prefix("constellation.")
                    .and_then(|id| id.parse::<u64>().ok())
                {
                    u64::from(record.extracted.constellation) == id
                } else if let Some(id) = topic
                    .strip_prefix("victim.")
                    .and_then(|id| id.parse::<u64>().ok())
                {
                    entity_matches(record, true, id)
                } else if let Some(id) = topic
                    .strip_prefix("attacker.")
                    .and_then(|id| id.parse::<u64>().ok())
                {
                    entity_matches(record, false, id)
                } else {
                    false
                }
            }
        }
    })
}

struct FeedClientGuard;

impl FeedClientGuard {
    fn new() -> Self {
        FEED_CLIENTS.fetch_add(1, Ordering::Relaxed);
        Self
    }
}

impl Drop for FeedClientGuard {
    fn drop(&mut self) {
        FEED_CLIENTS.fetch_sub(1, Ordering::Relaxed);
    }
}

fn sse_frame(seq: u64, data: &Value) -> Result<Bytes, ApiError> {
    let data = serde_json::to_vec(data).map_err(json_error)?;
    let mut frame = BytesMut::with_capacity(40 + data.len());
    frame.extend_from_slice(b"id: ");
    frame.extend_from_slice(seq.to_string().as_bytes());
    frame.extend_from_slice(b"\nevent: killmail\ndata: ");
    frame.extend_from_slice(&data);
    frame.extend_from_slice(b"\n\n");
    Ok(frame.freeze())
}

async fn feed_stream(
    AxumState(service): AxumState<StreamService>,
    Query(query): Query<StreamQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let last = parse_last_event_id(&query, &headers)?;
    let topics = parse_topics(query.topics.as_deref());
    let high = service
        .inner
        .store
        .high_seq()
        .await
        .map_err(crate::compat::store_error)?;
    let mut cursor = last.unwrap_or(high);
    let client = FeedClientGuard::new();
    let stream = async_stream::stream! {
        let _client = client;
        let mut heartbeat = interval_at(Instant::now() + SSE_HEARTBEAT, SSE_HEARTBEAT);
        yield Ok::<Bytes, Infallible>(Bytes::from_static(b"retry: 3000\n: connected to EVE-Kill feed\n\n"));
        loop {
            let notified = service.inner.event_notify.notified();
            let events = service.inner.store.events_after(cursor, SSE_BATCH_SIZE).await;
            let mut more = false;
            match events {
                Ok(events) => {
                    more = events.len() == SSE_BATCH_SIZE;
                    for event in events {
                        if event.seq <= cursor {
                            continue;
                        }
                        cursor = event.seq;
                        if event.kind != EventKind::Record {
                            continue;
                        }
                        let record = match compat_record(&service, &event).await {
                            Ok(Some(record)) => record,
                            Ok(None) => continue,
                            Err(error) => {
                                tracing::warn!(seq = event.seq, ?error, "build EVE-KILL feed event");
                                continue;
                            }
                        };
                        if !topic_matches(&topics, &record, &service.inner.builder.dims) {
                            continue;
                        }
                        let data = match service.inner.compat.eve_esi_json(&record) {
                            Ok(data) => data,
                            Err(error) => {
                                tracing::warn!(seq = event.seq, %error, "build EVE-KILL feed JSON");
                                continue;
                            }
                        };
                        match sse_frame(event.seq, &data) {
                            Ok(frame) => yield Ok(frame),
                            Err(error) => {
                                tracing::warn!(seq = event.seq, ?error, "serialize EVE-KILL feed event");
                            }
                        }
                    }
                }
                Err(error) => tracing::warn!(%error, "read EVE-KILL feed events"),
            }
            if more {
                continue;
            }
            tokio::select! {
                _ = notified => {}
                _ = heartbeat.tick() => {
                    yield Ok(Bytes::from_static(b": heartbeat\n\n"));
                }
            }
        }
    };
    let mut response = Response::new(Body::from_stream(stream));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream; charset=utf-8"),
    );
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache, no-store"),
    );
    response
        .headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
    response
        .headers_mut()
        .insert("x-accel-buffering", HeaderValue::from_static("no"));
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use axum::{
        body::{Body, to_bytes},
        http::StatusCode,
    };
    use http_body_util::BodyExt;
    use kb_core::{
        compat::CompatBuilder,
        dims::Dims,
        ids::Hash20,
        store::{Event, FormatInfo, FormatOrigin, Record, RemoteState, StoreError, StoreView},
        time::parse_esi_time,
    };
    use std::{
        collections::HashMap,
        sync::{Arc, Mutex},
    };
    use tower::ServiceExt;

    #[derive(Clone)]
    struct MockStore {
        state: Arc<Mutex<MockState>>,
        unsealed_reads: Arc<AtomicUsize>,
    }

    struct MockState {
        events: Vec<Event>,
        records: HashMap<u32, Record>,
        high: u64,
        format: FormatInfo,
    }

    impl MockStore {
        fn new() -> Self {
            Self {
                state: Arc::new(Mutex::new(MockState {
                    events: Vec::new(),
                    records: HashMap::new(),
                    high: 0,
                    format: FormatInfo::new(
                        1,
                        "esi-killmail",
                        Some("2020-01-01".into()),
                        FormatOrigin::Esi,
                    ),
                })),
                unsealed_reads: Arc::new(AtomicUsize::new(0)),
            }
        }

        fn push(&self, record: Record, seq: u64) {
            let event = Event::record(seq, &record);
            let mut state = self.state.lock().unwrap();
            state.high = state.high.max(seq);
            state.events.push(event);
            state.records.insert(record.id.0, record);
        }

        fn push_pack_ref(&self, seq: u64) {
            let mut state = self.state.lock().unwrap();
            state.high = state.high.max(seq);
            state.events.push(Event::pack_ref(seq, 1, 0));
        }
    }

    #[async_trait]
    impl StoreView for MockStore {
        async fn has(&self, id: u32) -> Result<bool, StoreError> {
            Ok(self.state.lock().unwrap().records.contains_key(&id))
        }
        async fn get(&self, id: u32) -> Result<Option<Record>, StoreError> {
            Ok(self.state.lock().unwrap().records.get(&id).cloned())
        }
        async fn events_after(&self, seq: u64, limit: usize) -> Result<Vec<Event>, StoreError> {
            Ok(self
                .state
                .lock()
                .unwrap()
                .events
                .iter()
                .filter(|event| event.seq > seq)
                .take(limit)
                .cloned()
                .collect())
        }
        async fn high_seq(&self) -> Result<u64, StoreError> {
            Ok(self.state.lock().unwrap().high)
        }
        async fn status(&self) -> Result<RemoteState, StoreError> {
            Ok(RemoteState {
                high_seq: self.high_seq().await?,
                ..RemoteState::default()
            })
        }
        async fn format(&self, id: u16) -> Result<Option<FormatInfo>, StoreError> {
            Ok((id == 1).then(|| self.state.lock().unwrap().format.clone()))
        }
        async fn iter_pack(&self, _pack_no: u32) -> Result<Vec<Record>, StoreError> {
            Ok(Vec::new())
        }
        async fn iter_unsealed(&self) -> Result<Vec<Record>, StoreError> {
            self.unsealed_reads.fetch_add(1, Ordering::Relaxed);
            Ok(self
                .state
                .lock()
                .unwrap()
                .records
                .values()
                .cloned()
                .collect())
        }
    }

    fn record(id: u32, day: &str, group: u32) -> Record {
        let time = format!("{day}T00:00:00Z");
        let ship_type = if group == 25 { 587 } else { 588 };
        let body = format!(
            r#"{{"killmail_id":{id},"killmail_time":"{time}","solar_system_id":30000142,"victim":{{"character_id":1001,"corporation_id":2001,"alliance_id":3001,"ship_type_id":{ship_type},"damage_taken":7}},"attackers":[{{"character_id":4001,"corporation_id":5001,"alliance_id":6001,"ship_type_id":588,"final_blow":true,"damage_done":7}}]}}"#
        );
        Record {
            id: id.try_into().unwrap(),
            hash: Hash20([id as u8; 20]),
            fmt: 1,
            ingested_at: parse_esi_time(&time).unwrap(),
            body: Bytes::from(body),
        }
    }

    fn dimensions() -> Dims {
        let mut dims = Dims::new(1);
        dims.systems
            .insert(30000142, (20000020, 10000002, "Jita".into()));
        dims.types.insert(587, (25, "Frigate".into()));
        dims.types.insert(588, (26, "Cruiser".into()));
        dims.groups.insert(25, (6, "Frigate".into()));
        dims.groups.insert(26, (6, "Cruiser".into()));
        dims.security.insert(30000142, 0.9);
        dims.meta_groups.insert(587, 2);
        dims
    }

    fn service(store: MockStore) -> StreamService {
        StreamService::with_dims(
            Arc::new(store),
            crate::Config::default(),
            Arc::new(crate::SystemClock),
            dimensions(),
        )
    }

    async fn request(app: &Router, uri: &str) -> Response {
        app.clone()
            .oneshot(axum::http::Request::get(uri).body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    async fn value(response: Response) -> Value {
        let bytes = to_bytes(response.into_body(), 16 * 1024 * 1024)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn r2z2_uses_real_sequence_and_daily_utc_archives() {
        let store = MockStore::new();
        store.push(record(1, "2024-01-01", 25), 1);
        store.push(record(2, "2024-01-02", 25), 2);
        store.push_pack_ref(3);
        let app = routes().with_state(service(store.clone()));
        let reads = store.unsealed_reads.clone();

        let head = value(request(&app, "/ephemeral/sequence.json").await).await;
        assert_eq!(head["sequence"], 3);
        let ephemeral = value(request(&app, "/ephemeral/1.json").await).await;
        assert_eq!(ephemeral["sequence_id"], 1);
        assert_eq!(ephemeral["uploaded_at"], 1_704_067_200);
        assert_eq!(ephemeral["esi"]["killmail_id"], 1);
        assert_eq!(ephemeral["zkb"]["hash"], ephemeral["hash"]);
        assert_eq!(
            request(&app, "/ephemeral/4.json").await.status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            request(&app, "/ephemeral/3.json").await.status(),
            StatusCode::NOT_FOUND
        );

        let totals = value(request(&app, "/history/totals.json").await).await;
        let cached_totals = value(request(&app, "/history/totals.json").await).await;
        assert_eq!(totals, cached_totals);
        assert_eq!(reads.load(Ordering::Relaxed), 1);
        assert_eq!(totals["20240101"], 1);
        assert_eq!(totals["20240102"], 1);
        let history = value(request(&app, "/history/20240101.json").await).await;
        assert_eq!(history["1"], "0101010101010101010101010101010101010101");
        let raw = value(request(&app, "/history/raw/20240101.json").await).await;
        assert_eq!(raw["1"]["killmail_id"], 1);
        assert_eq!(raw["1"]["zkb"]["attackerCount"], 1);
    }

    #[tokio::test]
    async fn poll_kickstart_and_cursor_skip_non_record_events() {
        let store = MockStore::new();
        store.push(record(1, "2024-01-01", 25), 1);
        store.push_pack_ref(2);
        store.push(record(3, "2024-01-01", 25), 3);
        let app = routes().with_state(service(store));

        let kickstart = value(request(&app, "/api/feed/poll?after=0&limit=1").await).await;
        assert_eq!(kickstart["data"], json!([]));
        assert_eq!(kickstart["latest"], 3);
        assert_eq!(kickstart["hasMore"], true);
        assert_eq!(kickstart["next"], "/feed/poll?after=0&limit=1");
        let page = value(request(&app, "/api/feed/poll?after=1&limit=1").await).await;
        assert_eq!(page["data"], json!([]));
        assert_eq!(page["next"], "/feed/poll?after=2&limit=1");
        let next = value(request(&app, page["next"].as_str().unwrap()).await).await;
        assert_eq!(next["data"].as_array().unwrap().len(), 1);
        assert_eq!(next["data"][0]["seq"], 3);
        assert_eq!(next["data"][0]["data"]["killmail_id"], 3);
        assert_eq!(next["next"], "/feed/poll?after=3&limit=1");
    }

    #[tokio::test]
    async fn sse_replays_and_live_filters_and_emits_heartbeat() {
        tokio::time::pause();
        let store = MockStore::new();
        store.push(record(1, "2024-01-01", 25), 1);
        store.push(record(2, "2024-01-01", 26), 2);
        let service = service(store.clone());
        let app = routes().with_state(service.clone());
        let mut body = request(&app, "/api/feed/stream?lastEventId=0&topics=frigates")
            .await
            .into_body();
        let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert!(first.windows(6).any(|window| window == b"retry:"));
        let event = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert!(
            event
                .windows(b"event: kill".len())
                .any(|window| window == b"event: kill")
        );
        assert!(event.starts_with(b"id: 1\n"));
        tokio::time::advance(SSE_HEARTBEAT).await;
        let heartbeat = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert!(heartbeat.starts_with(b": heartbeat"));
        drop(body);

        store.push(record(3, "2024-01-01", 25), 3);
        let mut resumed = app
            .clone()
            .oneshot(
                axum::http::Request::get("/api/feed/stream?topics=frigates")
                    .header("Last-Event-ID", "2")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .into_body();
        resumed.frame().await.unwrap().unwrap();
        let event = resumed.frame().await.unwrap().unwrap().into_data().unwrap();
        assert!(event.starts_with(b"id: 3\n"));

        store.push(record(4, "2024-01-01", 25), 4);
        service.inner.event_notify.notify_waiters();
        let event = resumed.frame().await.unwrap().unwrap().into_data().unwrap();
        assert!(event.starts_with(b"id: 4\n"));
    }

    #[test]
    fn topic_filters_cover_documented_classes() {
        let builder = CompatBuilder::new(Arc::new(dimensions()));
        let format = FormatInfo::new(
            1,
            "esi-killmail",
            Some("2020-01-01".into()),
            FormatOrigin::Esi,
        );
        let record = builder.build(record(1, "2024-01-01", 25), format).unwrap();
        let topics = |raw: &str| parse_topics(Some(raw));
        for topic in [
            "frigates",
            "t2",
            "highsec",
            "system.30000142",
            "region.10000002",
            "constellation.20000020",
            "victim.1001",
            "attacker.4001",
        ] {
            assert!(
                topic_matches(&topics(topic), &record, &dimensions()),
                "{topic}"
            );
        }
        assert!(!topic_matches(&topics("t1"), &record, &dimensions()));
        assert!(!topic_matches(&topics("titans"), &record, &dimensions()));
        assert!(!topic_matches(&topics("npc"), &record, &dimensions()));
        assert!(!topic_matches(&topics("5b"), &record, &dimensions()));
    }
}
