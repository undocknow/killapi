use crate::{StreamService, compat};
use axum::{
    Json, Router,
    extract::{Path, Query, State as AxumState},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use kb_core::{compat::CompatRecord, store::EventKind};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::HashMap, sync::Mutex, time::Duration};
use tokio::time::{Instant, timeout};

const MAX_QUEUE_ID: usize = 128;
const MAX_ITEMS: usize = 100;
const MAX_QUEUES: usize = 100_000;
const RETENTION: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct QueueKey {
    id: String,
    fast: bool,
}

struct Cursor {
    seq: u64,
    touched: Instant,
    gate: std::sync::Arc<tokio::sync::Mutex<()>>,
}

pub(crate) struct State {
    queues: Mutex<HashMap<QueueKey, Cursor>>,
    last_sweep: Mutex<Instant>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            queues: Mutex::new(HashMap::new()),
            last_sweep: Mutex::new(Instant::now()),
        }
    }
}

#[derive(Debug, Deserialize)]
struct PollQuery {
    stream: Option<String>,
    ttw: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct ListenQuery {
    #[serde(rename = "queueID")]
    queue_id: Option<String>,
    stream: Option<String>,
    ttw: Option<u64>,
}

type Result<T, E = Response> = std::result::Result<T, E>;

pub(crate) fn routes() -> Router<StreamService> {
    Router::new()
        .route("/poll/{queue}", get(poll))
        .route("/listen.php", get(listen))
}

fn error(message: impl Into<String>) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({"code":400,"error":message.into()})),
    )
        .into_response()
}

fn validate_queue(value: &str) -> Result<()> {
    if value.is_empty() {
        return Err(error("queue ID must be specified"));
    }
    if value.len() > MAX_QUEUE_ID {
        return Err(error("queue ID must be 128 characters or less"));
    }
    Ok(())
}

fn fast_variant(value: Option<&str>) -> Result<bool> {
    match value.unwrap_or("full") {
        "" | "full" => Ok(false),
        "fast" => Ok(true),
        other => Err(error(format!(
            "unknown stream \"{other}\", must be \"full\" or \"fast\""
        ))),
    }
}

async fn poll(
    AxumState(service): AxumState<StreamService>,
    Path(queue): Path<String>,
    Query(query): Query<PollQuery>,
) -> Result<Json<Vec<Value>>> {
    validate_queue(&queue)?;
    let fast = fast_variant(query.stream.as_deref())?;
    let wait = query.ttw.unwrap_or(60).min(60);
    let records = next_records(&service, &queue, fast, MAX_ITEMS, wait).await?;
    let mut output = Vec::with_capacity(records.len());
    for record in records {
        let value = if fast {
            service.inner.compat.raw_json(&record)
        } else {
            service.inner.compat.zkill_json(&record)
        }
        .map_err(|error| compat::store_error(error).into_response())?;
        output.push(value);
    }
    Ok(Json(output))
}

async fn listen(
    AxumState(service): AxumState<StreamService>,
    Query(query): Query<ListenQuery>,
) -> Result<Json<Value>> {
    let queue_id = query.queue_id.unwrap_or_default();
    validate_queue(&queue_id)?;
    if query.stream.as_deref().is_some() {
        return Err(error("unsupported stream parameter"));
    }
    let wait = query.ttw.unwrap_or(10).min(10);
    let records = next_records(&service, &queue_id, false, 1, wait).await?;
    let Some(record) = records.into_iter().next() else {
        return Ok(Json(json!({"package":null})));
    };
    let killmail = service
        .inner
        .compat
        .raw_json(&record)
        .map_err(|error| compat::store_error(error).into_response())?;
    Ok(Json(json!({
        "package": {
            "killID": record.record.id.0,
            "killmail": killmail,
            "zkb": record.zkb
        }
    })))
}

async fn next_records(
    service: &StreamService,
    queue_id: &str,
    fast: bool,
    limit: usize,
    wait_seconds: u64,
) -> Result<Vec<CompatRecord>> {
    let key = QueueKey {
        id: queue_id.to_owned(),
        fast,
    };
    let deadline = Instant::now() + Duration::from_secs(wait_seconds);
    let mut gate = None;
    loop {
        let notified = service.inner.event_notify.notified();
        let high = service
            .inner
            .store
            .high_seq()
            .await
            .map_err(|error| compat::store_error(error).into_response())?;
        let now = Instant::now();
        let (cursor, current_gate) = {
            let mut last_sweep = service
                .inner
                .kms
                .last_sweep
                .lock()
                .expect("queue sweep lock");
            if now.duration_since(*last_sweep) >= Duration::from_secs(60) {
                let mut queues = service
                    .inner
                    .kms
                    .queues
                    .lock()
                    .expect("queue registry lock");
                queues.retain(|_, cursor| now.duration_since(cursor.touched) <= RETENTION);
                *last_sweep = now;
            }
            drop(last_sweep);
            let mut queues = service
                .inner
                .kms
                .queues
                .lock()
                .expect("queue registry lock");
            if !queues.contains_key(&key) && queues.len() >= MAX_QUEUES {
                let oldest = queues
                    .iter()
                    .min_by_key(|(_, cursor)| cursor.touched)
                    .map(|(key, _)| key.clone());
                if let Some(oldest) = oldest {
                    queues.remove(&oldest);
                }
            }
            let cursor = queues.entry(key.clone()).or_insert(Cursor {
                seq: high,
                touched: now,
                gate: std::sync::Arc::new(tokio::sync::Mutex::new(())),
            });
            if cursor.seq > high {
                cursor.seq = high;
            }
            cursor.touched = now;
            (cursor.seq, cursor.gate.clone())
        };
        if gate.is_none() {
            gate = Some(current_gate);
        }
        let _guard = gate.as_ref().expect("queue gate").lock().await;
        let events = service
            .inner
            .store
            .events_after(cursor, limit.saturating_mul(2).max(1))
            .await
            .map_err(|error| compat::store_error(error).into_response())?;
        let mut last = cursor;
        let mut records = Vec::new();
        for event in events {
            last = event.seq;
            if event.kind != EventKind::Record {
                continue;
            }
            let Some(record) = compat::record(service, &event)
                .await
                .map_err(|error| error.into_response())?
            else {
                continue;
            };
            records.push(record);
            if records.len() == limit {
                break;
            }
        }
        {
            let mut queues = service
                .inner
                .kms
                .queues
                .lock()
                .expect("queue registry lock");
            if let Some(cursor) = queues.get_mut(&key) {
                cursor.seq = last;
                cursor.touched = Instant::now();
            }
        }
        if !records.is_empty() {
            return Ok(records);
        }
        if last > cursor {
            continue;
        }
        if Instant::now() >= deadline {
            return Ok(records);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if timeout(remaining, notified).await.is_err() {
            return Ok(Vec::new());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use axum::{body::Body, http::Request};
    use bytes::Bytes;
    use http_body_util::BodyExt;
    use kb_core::{
        ids::Hash20,
        store::{Event, FormatInfo, FormatOrigin, Record, RemoteState, StoreError, StoreView},
    };
    use std::sync::Arc;
    use tower::ServiceExt;

    #[derive(Clone)]
    struct TestStore {
        state: Arc<Mutex<TestState>>,
    }

    struct TestState {
        events: Vec<Event>,
        record: Record,
        format: FormatInfo,
        high: u64,
    }

    impl TestStore {
        fn new(record: Record) -> Self {
            Self {
                state: Arc::new(Mutex::new(TestState {
                    events: Vec::new(),
                    record,
                    format: FormatInfo::new(1, "esi-killmail", None, FormatOrigin::Esi),
                    high: 0,
                })),
            }
        }

        fn push_pack_ref(&self, seq: u64) {
            let mut state = self.state.lock().unwrap();
            state.events.push(Event::pack_ref(seq, 1, 0));
            state.high = state.high.max(seq);
        }

        fn push_record(&self, seq: u64) {
            let mut state = self.state.lock().unwrap();
            let event = Event::record(seq, &state.record);
            state.events.push(event);
            state.high = state.high.max(seq);
        }
    }

    #[async_trait]
    impl StoreView for TestStore {
        async fn has(&self, id: u32) -> Result<bool, StoreError> {
            Ok(id == self.state.lock().unwrap().record.id.0)
        }
        async fn get(&self, id: u32) -> Result<Option<Record>, StoreError> {
            let state = self.state.lock().unwrap();
            Ok((id == state.record.id.0).then(|| state.record.clone()))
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
            Ok(Vec::new())
        }
    }

    async fn json_response(app: &Router, uri: &str) -> Value {
        let response = app
            .clone()
            .oneshot(Request::get(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        serde_json::from_slice(&body).unwrap()
    }

    #[tokio::test]
    async fn packref_batches_advance_and_redisq_contains_raw_body() {
        let record = Record {
            id: 3.try_into().unwrap(),
            hash: Hash20([3; 20]),
            fmt: 1,
            ingested_at: 1_700_000_000,
            body: Bytes::from_static(br#"{"killmail_id":3,"killmail_time":"2024-01-01T00:00:00Z","solar_system_id":30000142,"victim":{"ship_type_id":587},"attackers":[{"character_id":42,"final_blow":true}]}"#),
        };
        let store = TestStore::new(record);
        let service = StreamService::new(
            Arc::new(store.clone()),
            crate::Config::default(),
            Arc::new(crate::SystemClock),
        );
        let app = routes().with_state(service);
        assert_eq!(json_response(&app, "/poll/test?ttw=0").await, json!([]));
        assert_eq!(
            json_response(&app, "/listen.php?queueID=other&ttw=0").await,
            json!({"package": null})
        );
        store.push_pack_ref(1);
        store.push_pack_ref(2);
        store.push_record(3);
        let full = json_response(&app, "/poll/test?ttw=0").await;
        assert_eq!(full.as_array().unwrap().len(), 1);
        assert_eq!(full[0]["killmail_id"], 3);
        assert!(full[0].get("zkb").is_some());
        let package = json_response(&app, "/listen.php?queueID=other&ttw=0").await;
        assert_eq!(package["package"]["killID"], 3);
        assert_eq!(package["package"]["killmail"]["killmail_id"], 3);
        assert!(package["package"]["killmail"].get("zkb").is_none());
    }

    #[test]
    fn queue_and_stream_validation_match_upstream() {
        assert!(validate_queue("").is_err());
        assert!(validate_queue(&"a".repeat(128)).is_ok());
        assert!(validate_queue(&"a".repeat(129)).is_err());
        assert!(!fast_variant(None).unwrap());
        assert!(fast_variant(Some("fast")).unwrap());
        assert!(fast_variant(Some("bogus")).is_err());
    }
}
