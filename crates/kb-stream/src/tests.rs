use super::*;
use async_trait::async_trait;
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use bytes::Bytes;
use http_body_util::BodyExt;
use kb_core::{
    extract::Extractor,
    ids::Hash20,
    store::{FormatOrigin, Record, RemoteState},
};
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use std::sync::Mutex;
use tower::ServiceExt;

#[derive(Clone)]
struct MockStore {
    state: Arc<Mutex<MockState>>,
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
        }
    }

    fn push_event(&self, record: &Record, seq: u64) -> Event {
        let event = Event::record(seq, record);
        let mut state = self.state.lock().unwrap();
        state.high = state.high.max(seq);
        state.events.push(event.clone());
        state.events.sort_by_key(|event| event.seq);
        event
    }

    fn insert_record(&self, record: Record) {
        self.state
            .lock()
            .unwrap()
            .records
            .insert(record.id.0, record);
    }

    fn push(&self, record: Record, seq: u64) -> Event {
        let event = self.push_event(&record, seq);
        self.insert_record(record);
        event
    }

    fn set_high(&self, high: u64) {
        self.state.lock().unwrap().high = high;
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
        Ok(Vec::new())
    }
}

#[derive(Clone, Copy)]
struct FixedClock(u32);

impl Clock for FixedClock {
    fn now(&self) -> u32 {
        self.0
    }
}

fn record(id: u32, victim: u64, attacker: u64, system: u64, ingested_at: u32) -> Record {
    let body = format!(
        "{{\"killmail_id\":{id},\"killmail_time\":\"2024-01-01T00:00:00Z\",\"solar_system_id\":{system},\"victim\":{{\"character_id\":{victim},\"corporation_id\":{victim},\"ship_type_id\":{victim}}},\"attackers\":[{{\"character_id\":{attacker},\"corporation_id\":{attacker},\"ship_type_id\":{attacker},\"final_blow\":true,\"damage_done\":7}}]}}"
    );
    Record {
        id: id.try_into().unwrap(),
        hash: Hash20([id as u8; 20]),
        fmt: 1,
        ingested_at,
        body: Bytes::from(body),
    }
}

fn config() -> Config {
    Config {
        max_conns: 100,
        max_conns_per_ip: 20,
        max_body_conns: 2,
        shards: 1,
        client_queue_frames: 4,
        heartbeat_secs: 1,
        max_lifetime_secs: 60,
        poll_interval_ms: 10_000,
        broadcast_capacity: 8,
        ..Config::default()
    }
}

fn make_service(store: MockStore, config: Config) -> StreamService {
    StreamService::new(Arc::new(store), config, Arc::new(FixedClock(1_800_000_000)))
}

async fn request(app: &Router, uri: &str, headers: &[(&str, &str)]) -> Response {
    let mut request = Request::builder().uri(uri);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    app.clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap()
}

async fn next(body: &mut Body) -> Bytes {
    body.frame()
        .await
        .expect("body frame")
        .expect("body frame result")
        .into_data()
        .expect("data frame")
}

async fn next_event(body: &mut Body) -> Bytes {
    loop {
        let frame = next(body).await;
        if frame.windows(6).any(|window| window == b"data: ") {
            return frame;
        }
    }
}

fn event_json(frame: &[u8]) -> serde_json::Value {
    let start = frame
        .windows(6)
        .position(|window| window == b"data: ")
        .expect("event data")
        + 6;
    let end = frame[start..]
        .windows(2)
        .position(|window| window == b"\n\n")
        .map(|offset| start + offset)
        .unwrap_or(frame.len());
    serde_json::from_slice(&frame[start..end]).unwrap()
}

#[tokio::test]
async fn reconnect_with_last_event_id_is_ordered_without_duplicates() {
    let store = MockStore::new();
    let service = make_service(store.clone(), config());
    let running = service.start();
    let app = router(service.clone());
    let mut first = request(&app, "/v1/stream", &[("x-real-ip", "192.0.2.1")])
        .await
        .into_body();
    assert_eq!(next(&mut first).await.len(), 2_048);

    let first_record = record(1, 10, 20, 300, 1_800_000_000);
    let second_record = record(2, 11, 21, 300, 1_800_000_000);
    let first_event = store.push(first_record, 1);
    let second_event = store.push(second_record, 2);
    service.publish(first_event).await.unwrap();
    service.publish(second_event).await.unwrap();
    assert_eq!(event_json(&next_event(&mut first).await)["seq"], 1);
    assert_eq!(event_json(&next_event(&mut first).await)["seq"], 2);
    drop(first);

    let mut resumed = request(
        &app,
        "/v1/stream",
        &[("last-event-id", "1"), ("x-real-ip", "192.0.2.2")],
    )
    .await
    .into_body();
    assert_eq!(next(&mut resumed).await.len(), 2_048);
    assert_eq!(event_json(&next_event(&mut resumed).await)["seq"], 2);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), next(&mut resumed))
            .await
            .is_err()
    );
    running.shutdown().await;
}

#[tokio::test]
async fn filters_use_role_and_match_brute_force() {
    for role in [Role::Any, Role::Victim, Role::Attacker] {
        for victim in [0, 10, 20] {
            for attacker in [0, 10, 20] {
                let extracted = kb_core::extract::EsiExtractor.extract(
                    &FormatInfo::new(1, "esi-killmail", None, FormatOrigin::Esi),
                    record(1, victim, attacker, 300, 1).body.as_ref(),
                    &Dims::default(),
                );
                // Zero is a valid test id but an absent ESI id is omitted.
                let view = FilterView::from_extracted(&extracted.unwrap());
                let filter = Filter {
                    character: vec![10],
                    role,
                    ..Filter::default()
                };
                let brute_force = match role {
                    Role::Any => victim == 10 || attacker == 10,
                    Role::Victim => victim == 10,
                    Role::Attacker => attacker == 10,
                };
                assert_eq!(
                    filter.matches(&view),
                    brute_force,
                    "role={role:?} victim={victim} attacker={attacker}"
                );
            }
        }
    }

    let store = MockStore::new();
    let service = make_service(store.clone(), config());
    let running = service.start();
    let app = router(service.clone());
    let mut body = request(
        &app,
        "/v1/stream?character=10&role=victim",
        &[("x-real-ip", "192.0.2.1")],
    )
    .await
    .into_body();
    next(&mut body).await;
    let event = store.push(record(1, 10, 20, 300, 1_800_000_000), 1);
    service.publish(event).await.unwrap();
    let event = store.push(record(2, 20, 10, 300, 1_800_000_000), 2);
    service.publish(event).await.unwrap();
    assert_eq!(event_json(&next_event(&mut body).await)["seq"], 1);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), next(&mut body))
            .await
            .is_err()
    );
    running.shutdown().await;
}

#[tokio::test]
async fn body_include_keeps_raw_json_and_summary_is_shared() {
    let store = MockStore::new();
    let service = make_service(store.clone(), config());
    let running = service.start();
    let app = router(service.clone());
    let mut body = request(
        &app,
        "/v1/stream?include=summary,body",
        &[("x-real-ip", "192.0.2.1")],
    )
    .await
    .into_body();
    next(&mut body).await;
    let event = store.push(record(1, 10, 20, 300, 1_800_000_000), 1);
    service.publish(event).await.unwrap();
    let frame = next_event(&mut body).await;
    let json = event_json(&frame);
    assert!(json["killmail"].is_object());
    assert_eq!(json["summary"]["killmail_id"], 1);
    assert!(String::from_utf8_lossy(&frame).contains("\"killmail\":{\"killmail_id\":1"));
    running.shutdown().await;
}

#[tokio::test]
async fn missing_body_is_retried_and_tail_replays_filtered_event() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    recorder.install().unwrap();

    let store = MockStore::new();
    let mut stream_config = config();
    stream_config.poll_interval_ms = 10;
    stream_config.heartbeat_secs = 60;
    let service = make_service(store.clone(), stream_config);
    let running = service.start();
    let app = router(service.clone());
    let mut body = request(
        &app,
        "/v1/stream?character=10&role=victim&include=summary",
        &[("x-real-ip", "192.0.2.1")],
    )
    .await
    .into_body();
    assert_eq!(next(&mut body).await.len(), 2_048);

    let record = record(1, 10, 20, 300, 1_800_000_000);
    store.push_event(&record, 1);
    assert!(
        tokio::time::timeout(Duration::from_millis(110), next_event(&mut body))
            .await
            .is_err(),
        "no filtered event is emitted before the body becomes visible"
    );
    store.insert_record(record);

    let json = event_json(
        &tokio::time::timeout(Duration::from_secs(1), next_event(&mut body))
            .await
            .expect("tail replays the event after the body appears"),
    );
    assert_eq!(json["seq"], 1);
    assert_eq!(json["summary"]["victim"]["character_id"], 10);
    let missing = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .find_map(|(key, _, _, value)| {
            if key.key().name() != "kb_stream_event_body_missing_total" {
                return None;
            }
            Some(match value {
                DebugValue::Counter(value) => value,
                other => panic!("unexpected metric value: {other:?}"),
            })
        })
        .unwrap_or(0);
    assert_eq!(missing, 1);
    running.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn heartbeat_and_max_lifetime_are_server_driven() {
    let store = MockStore::new();
    let mut stream_config = config();
    stream_config.heartbeat_secs = 1;
    stream_config.max_lifetime_secs = 3;
    let service = make_service(store, stream_config);
    let running = service.start();
    let app = router(service);
    let mut body = request(&app, "/v1/stream", &[("x-real-ip", "192.0.2.1")])
        .await
        .into_body();
    next(&mut body).await;
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(next(&mut body).await, HEARTBEAT);
    tokio::time::advance(Duration::from_secs(2)).await;
    let frame = next(&mut body).await;
    assert_eq!(frame, RETRY);
    running.shutdown().await;
}

#[tokio::test]
async fn per_ip_global_and_body_caps_are_independent() {
    let store = MockStore::new();
    let mut stream_config = config();
    stream_config.max_conns_per_ip = 2;
    stream_config.max_body_conns = 1;
    let service = make_service(store, stream_config);
    let running = service.start();
    let app = router(service.clone());
    let mut bodies = Vec::new();
    for _ in 0..2 {
        bodies.push(
            request(&app, "/v1/stream", &[("x-real-ip", "192.0.2.1")])
                .await
                .into_body(),
        );
    }
    let limited = request(&app, "/v1/stream", &[("x-real-ip", "192.0.2.1")]).await;
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(limited.headers().get("retry-after").unwrap(), "1");
    let other = request(
        &app,
        "/v1/stream?include=body",
        &[("x-forwarded-for", "192.0.2.2, 10.0.0.1")],
    )
    .await;
    assert_eq!(other.status(), StatusCode::OK);
    bodies.push(other.into_body());
    let body_limited = request(
        &app,
        "/v1/stream?include=body",
        &[("x-real-ip", "192.0.2.3")],
    )
    .await;
    assert_eq!(body_limited.status(), StatusCode::TOO_MANY_REQUESTS);
    drop(bodies);
    running.shutdown().await;

    let store = MockStore::new();
    let mut stream_config = config();
    stream_config.max_conns = 1;
    let global_service = make_service(store, stream_config);
    let running = global_service.start();
    let app = router(global_service);
    let first = request(&app, "/v1/stream", &[("x-real-ip", "192.0.2.1")])
        .await
        .into_body();
    let second = request(&app, "/v1/stream", &[("x-real-ip", "192.0.2.2")]).await;
    assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
    drop(first);
    running.shutdown().await;
}

#[tokio::test]
async fn old_since_is_gone_with_search_pointer() {
    let store = MockStore::new();
    store.push(record(1, 10, 20, 300, 1), 1);
    let mut stream_config = config();
    stream_config.max_since_age_hours = 1;
    let service = make_service(store, stream_config);
    let app = router(service);
    let response = request(&app, "/v1/stream?since=0", &[]).await;
    assert_eq!(response.status(), StatusCode::GONE);
    let json = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&json).unwrap()["error"],
        "gone"
    );
    assert!(String::from_utf8_lossy(&json).contains("/v1/search/killmails?after_id=0"));
}

#[tokio::test]
async fn feed_boundaries_and_ndjson_are_exact() {
    let store = MockStore::new();
    store.push(record(1, 10, 20, 300, 1_800_000_000), 1);
    store.push(record(2, 11, 21, 300, 1_800_000_000), 2);
    store.set_high(99);
    let service = make_service(store.clone(), config());
    let app = router(service);
    let response = request(&app, "/v1/feed/batches/0", &[]).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get("cache-control").unwrap(),
        "public, max-age=31536000, immutable"
    );
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let lines: Vec<&[u8]> = bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(lines[0]).unwrap()["seq"],
        1
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(lines[1]).unwrap()["killmail_hash"],
        Hash20([2; 20]).to_hex()
    );

    store.set_high(98);
    let response = request(&app, "/v1/feed/batches/0", &[]).await;
    assert_eq!(
        response.headers().get("cache-control").unwrap(),
        "public, max-age=1"
    );
    let response = request(&app, "/v1/feed/batches/100", &[]).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = request(&app, "/v1/feed/batches/1", &[]).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = request(&app, "/v1/feed/head", &[]).await;
    assert_eq!(
        response.headers().get("cache-control").unwrap(),
        "public, max-age=1"
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(
            &response.into_body().collect().await.unwrap().to_bytes()
        )
        .unwrap()["batch_size"],
        100
    );
}

#[tokio::test]
async fn slow_client_gets_lagged_and_can_resume() {
    let store = MockStore::new();
    let mut stream_config = config();
    stream_config.client_queue_frames = 1;
    let service = make_service(store.clone(), stream_config);
    let running = service.start();
    let app = router(service.clone());
    let mut body = request(&app, "/v1/stream", &[("x-real-ip", "192.0.2.1")])
        .await
        .into_body();
    next(&mut body).await;
    let mut events = Vec::new();
    for seq in 1..=3_u64 {
        let event = store.push(record(seq as u32, 10, 20, 300, 1_800_000_000), seq);
        events.push(service.inner.builder.build(event).await.unwrap());
    }
    for event in events {
        service.inner.broadcast.send(event).unwrap();
    }
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(event_json(&next_event(&mut body).await)["seq"], 1);
    let mut saw_lagged = false;
    for _ in 0..3 {
        let frame = next(&mut body).await;
        if String::from_utf8_lossy(&frame).contains("event: lagged") {
            saw_lagged = true;
            break;
        }
    }
    assert!(saw_lagged, "slow client did not receive lagged");
    running.shutdown().await;
}

#[tokio::test]
async fn burst_reader_drains_queue_between_broadcast_events() {
    let store = MockStore::new();
    let mut stream_config = config();
    stream_config.client_queue_frames = 1;
    stream_config.broadcast_capacity = 128;
    stream_config.heartbeat_secs = 60;
    let service = make_service(store.clone(), stream_config);
    let running = service.start();
    let app = router(service.clone());
    let mut body = request(&app, "/v1/stream", &[("x-real-ip", "192.0.2.1")])
        .await
        .into_body();
    next(&mut body).await;
    let reader = tokio::spawn(async move {
        let mut sequences = Vec::new();
        while sequences.len() < 64 {
            let frame = next(&mut body).await;
            if String::from_utf8_lossy(&frame).contains("event: lagged") {
                break;
            }
            if frame.windows(6).any(|window| window == b"data: ") {
                sequences.push(event_json(&frame)["seq"].as_u64().unwrap());
            }
        }
        sequences
    });
    let mut events = Vec::new();
    for seq in 1..=64_u64 {
        let event = store.push(record(seq as u32, 10, 20, 300, 1_800_000_000), seq);
        events.push(service.inner.builder.build(event).await.unwrap());
    }
    for event in events {
        service.inner.broadcast.send(event).unwrap();
    }
    let sequences = tokio::time::timeout(Duration::from_secs(2), reader)
        .await
        .expect("burst reader timed out")
        .expect("burst reader panicked");
    running.shutdown().await;
    assert_eq!(sequences, (1..=64_u64).collect::<Vec<_>>());
}

#[test]
fn client_ip_prefers_real_ip_and_uses_first_forwarded_hop() {
    let mut headers = HeaderMap::new();
    headers.insert("x-real-ip", "192.0.2.4".parse().unwrap());
    headers.insert("x-forwarded-for", "192.0.2.5, 10.0.0.1".parse().unwrap());
    assert_eq!(client_ip(&headers), Some("192.0.2.4".parse().unwrap()));
    headers.remove("x-real-ip");
    assert_eq!(client_ip(&headers), Some("192.0.2.5".parse().unwrap()));
}
