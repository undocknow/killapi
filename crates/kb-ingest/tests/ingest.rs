use axum::body::{Body, Bytes};
use axum::extract::{Path, State};
use axum::http::{HeaderValue, Request, StatusCode, header};
use axum::response::{IntoResponse as _, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use http_body_util::BodyExt as _;
use kb_core::http::{Client, ErrorBody, InternalAuth, Listeners, Transport, serve_all};
use kb_core::ids::Hash20;
use kb_core::store::{IoPool, LocalStore, StoreView};
use kb_ingest::api::{internal_router, public_router};
use kb_ingest::config::{Config, EsiConfig};
use kb_ingest::db::{Database, FailReason, Source, Terminal};
use kb_ingest::{Ingest, start};
use kb_store::service::{WriterHandle, router as store_router};
use kb_store::{Config as StoreConfig, ParsedFrame, Store};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::task::JoinHandle;
use tower::ServiceExt as _;

const FMT: &str = "esi-killmail;2020-01-01;esi";

#[derive(Clone, Debug)]
struct MockResponse {
    status: StatusCode,
    body: Option<Bytes>,
    headers: Vec<(&'static str, String)>,
    delay_ms: u64,
}

impl MockResponse {
    fn status(status: StatusCode) -> Self {
        Self {
            status,
            body: None,
            headers: Vec::new(),
            delay_ms: 0,
        }
    }

    fn header(mut self, name: &'static str, value: impl Into<String>) -> Self {
        self.headers.push((name, value.into()));
        self
    }

    fn body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = Some(body.into());
        self
    }

    fn delay(mut self, delay_ms: u64) -> Self {
        self.delay_ms = delay_ms;
        self
    }
}

#[derive(Default)]
struct EsiState {
    requests: Vec<(u32, String)>,
    responses: HashMap<u32, Vec<MockResponse>>,
    defaults: HashMap<u32, MockResponse>,
}

#[derive(Clone)]
struct EsiMock {
    state: Arc<Mutex<EsiState>>,
    base_url: String,
}

impl EsiMock {
    async fn new() -> (Self, JoinHandle<()>) {
        let state = Arc::new(Mutex::new(EsiState::default()));
        let app = Router::new()
            .route("/killmails/{id}/{hash}", get(esi_response))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (Self { state, base_url }, server)
    }

    fn set(&self, id: u32, responses: Vec<MockResponse>) {
        self.state.lock().unwrap().responses.insert(id, responses);
    }

    fn set_default(&self, id: u32, response: MockResponse) {
        self.state.lock().unwrap().defaults.insert(id, response);
    }

    fn requests(&self, id: u32) -> usize {
        self.state
            .lock()
            .unwrap()
            .requests
            .iter()
            .filter(|request| request.0 == id)
            .count()
    }

    fn requests_total(&self) -> usize {
        self.state.lock().unwrap().requests.len()
    }
}

async fn esi_response(
    State(state): State<Arc<Mutex<EsiState>>>,
    Path((id, hash)): Path<(u32, String)>,
) -> Response {
    let response = {
        let mut state = state.lock().unwrap();
        state.requests.push((id, hash));
        state
            .responses
            .get_mut(&id)
            .and_then(|responses| {
                if responses.is_empty() {
                    None
                } else {
                    Some(responses.remove(0))
                }
            })
            .or_else(|| state.defaults.get(&id).cloned())
    };
    let response = response.unwrap_or_else(|| MockResponse {
        status: StatusCode::OK,
        body: Some(format!(r#"{{"killmail_id":{id},"victim":{{"ship_type_id":587}}}}"#).into()),
        headers: Vec::new(),
        delay_ms: 0,
    });
    if response.delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(response.delay_ms)).await;
    }
    let mut http = Response::new(Body::from(response.body.unwrap_or_default()));
    *http.status_mut() = response.status;
    http.headers_mut().insert(
        "x-compatibility-date",
        HeaderValue::from_static("2020-01-01"),
    );
    http.headers_mut()
        .insert("x-ratelimit-remaining", HeaderValue::from_static("1000"));
    for (name, value) in response.headers {
        http.headers_mut()
            .insert(name, HeaderValue::from_str(&value).unwrap());
    }
    http
}

struct StoreFixture {
    writer: WriterHandle,
    writer_task: JoinHandle<()>,
    server: JoinHandle<()>,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    local: Arc<LocalStore>,
    url: String,
}

impl StoreFixture {
    async fn new(temp: &TempDir) -> Self {
        let socket = temp.path().join("store.sock");
        let config = StoreConfig {
            data_dir: temp.path().join("store-data"),
            listen: Listeners(vec![format!("unix:{}", socket.display()).parse().unwrap()]),
            min_free_bytes: 0,
            ..StoreConfig::default()
        };
        let store = Store::open(config.clone()).unwrap();
        let (writer, writer_task) = WriterHandle::start(store);
        let local = Arc::new(LocalStore::new(
            writer.reader().clone(),
            Arc::new(IoPool::new(2, 32).unwrap()),
        ));
        let app = store_router(writer.clone(), InternalAuth { token: None }, 0);
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            serve_all(&config.listen, app, async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        });
        let url = format!("unix:{}", socket.display());
        let client = Client::new(&url).unwrap();
        for _ in 0..100 {
            if client.get("/internal/v1/state").send().await.is_ok() {
                return Self {
                    writer,
                    writer_task,
                    server,
                    stop: Some(stop),
                    local,
                    url,
                };
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("store did not start");
    }

    fn append(&self, id: u32, hash: Hash20, body: Bytes) -> Vec<kb_store::AppendResult> {
        let runtime = tokio::runtime::Handle::current();
        let writer = self.writer.clone();
        tokio::task::block_in_place(|| {
            runtime
                .block_on(writer.append(vec![ParsedFrame {
                    id,
                    fmt_key: FMT.into(),
                    hash,
                    body,
                    invalid: None,
                }]))
                .unwrap()
        })
    }

    async fn stop(mut self) {
        self.writer.shutdown().await.unwrap();
        self.stop.take().unwrap().send(()).unwrap();
        let server = std::mem::replace(&mut self.server, tokio::spawn(async {}));
        let writer_task = std::mem::replace(&mut self.writer_task, tokio::spawn(async {}));
        server.await.unwrap();
        writer_task.await.unwrap();
    }
}

impl Drop for StoreFixture {
    fn drop(&mut self) {
        self.server.abort();
        self.writer_task.abort();
    }
}

struct Fixture {
    _temp: TempDir,
    store: StoreFixture,
    esi: EsiMock,
    esi_server: JoinHandle<()>,
    ingest: Arc<Ingest>,
}

impl Fixture {
    async fn new(mut esi: EsiConfig, max_pending: u64) -> Self {
        esi.user_agent = "kb-ingest-tests/1 contact@example.invalid".into();
        let temp = tempfile::tempdir().unwrap();
        let store = StoreFixture::new(&temp).await;
        let (esi_mock, esi_server) = EsiMock::new().await;
        let mut config = Config::default();
        config.store_url = store.url.clone();
        config.esi = esi;
        config.esi.base_url = esi_mock.base_url.clone();
        config.limits.max_pending = max_pending;
        let db = Database::open(&temp.path().join("ingest.sqlite3"), max_pending)
            .await
            .unwrap();
        let ingest = Ingest::new(config, db, store.local.clone()).unwrap();
        Self {
            _temp: temp,
            store,
            esi: esi_mock,
            esi_server,
            ingest,
        }
    }

    async fn stop(self) {
        self.ingest.database().close().await;
        self.esi_server.abort();
        self.store.stop().await;
    }
}

#[derive(Clone)]
struct AppendProxy {
    target: Client,
    failures: Arc<AtomicUsize>,
    hits: Arc<AtomicUsize>,
}

async fn append_proxy(State(proxy): State<AppendProxy>, body: Bytes) -> Response {
    proxy.hits.fetch_add(1, Ordering::Relaxed);
    if proxy.failures.load(Ordering::Relaxed) > 0 {
        proxy.failures.fetch_sub(1, Ordering::Relaxed);
        let mut response = (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "error": "unavailable", "message": "injected store outage"
            })),
        )
            .into_response();
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("60"));
        return response;
    }
    let upstream = proxy
        .target
        .post("/internal/v1/append")
        .body(body)
        .send()
        .await
        .unwrap();
    let status = upstream.status();
    let bytes = upstream.bytes().await.unwrap();
    let mut response = Response::new(Body::from(bytes));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

async fn failing_store_proxy(
    target: String,
    failures: usize,
) -> (String, Arc<AtomicUsize>, JoinHandle<()>) {
    let proxy = AppendProxy {
        target: Client::new(&target).unwrap(),
        failures: Arc::new(AtomicUsize::new(failures)),
        hits: Arc::new(AtomicUsize::new(0)),
    };
    let hits = proxy.hits.clone();
    let app = Router::new()
        .route("/internal/v1/append", post(append_proxy))
        .with_state(proxy);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (url, hits, task)
}

fn hash(id: u32) -> Hash20 {
    let mut bytes = [id as u8; 20];
    bytes[..4].copy_from_slice(&id.to_be_bytes());
    Hash20(bytes)
}

fn body(id: u32) -> Bytes {
    format!(r#"{{"killmail_id":{id},"victim":{{"ship_type_id":587}}}}"#).into()
}

fn pair(id: u32) -> Value {
    json!({"id": id, "hash": hash(id).to_hex()})
}

async fn call(app: &Router, request: Request<Body>) -> Response {
    app.clone().oneshot(request).await.unwrap()
}

async fn json_response(response: Response) -> Value {
    serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap()
}

fn json_request(method: &str, uri: &str, value: &Value) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(serde_json::to_vec(value).unwrap()))
        .unwrap()
}

fn internal_request(method: &str, uri: &str, value: &Value) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(uri)
        .extension(Transport::Unix)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(serde_json::to_vec(value).unwrap()))
        .unwrap()
}

async fn create_key(ingest: &Arc<Ingest>, name: &str, burst: u32) -> (String, String) {
    let response = call(
        &internal_router(ingest.clone(), InternalAuth { token: None }),
        internal_request(
            "POST",
            "/internal/v1/keys",
            &json!({
                "name": name,
                "rate_per_hour": 600,
                "burst": burst,
            }),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_response(response).await;
    (
        body["key"].as_str().unwrap().into(),
        body["key_hash"].as_str().unwrap().into(),
    )
}

async fn submit(ingest: &Arc<Ingest>, key: &str, items: Value) -> Response {
    let mut request = json_request("POST", "/v1/submissions", &json!({"killmails": items}));
    request.headers_mut().insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {key}")).unwrap(),
    );
    call(&public_router(ingest.clone()), request).await
}

async fn wait_until_label<F, Fut>(mut predicate: F, label: &str)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    for _ in 0..20_000 {
        if predicate().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{label} did not become true");
}

async fn wait_until<F, Fut>(predicate: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    wait_until_label(predicate, "condition").await;
}

async fn wait_stored(store: &Arc<LocalStore>, id: u32) {
    wait_until_label(
        || async { store.has(id).await.unwrap() },
        &format!("store {id}"),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bad_lane_one_pairs_are_fenced_and_peer_budget_is_independent() {
    let fixture = Fixture::new(
        EsiConfig {
            tokens_per_window: 100,
            untrusted_share: 0.2,
            peer_share: 0.22,
            max_inflight: 1,
            ..EsiConfig::default()
        },
        100,
    )
    .await;
    let (key, key_hash) = create_key(&fixture.ingest, "lane-one", 100).await;
    for id in 1_001..=1_006 {
        fixture
            .esi
            .set(id, vec![MockResponse::status(StatusCode::NOT_FOUND)]);
    }
    let response = submit(
        &fixture.ingest,
        &key,
        (1_001..=1_006).map(pair).collect::<Vec<_>>().into(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(json_response(response).await["accepted"], 6);
    let workers = start(&fixture.ingest).unwrap();
    wait_until(|| async {
        (1_001..=1_006)
            .map(|id| fixture.esi.requests(id))
            .sum::<usize>()
            == 4
    })
    .await;
    assert_eq!(fixture.ingest.database().depth().await.unwrap(), 2);
    assert_eq!(
        fixture
            .ingest
            .database()
            .key(
                &hex::decode(&key_hash)
                    .unwrap()
                    .as_slice()
                    .try_into()
                    .unwrap()
            )
            .await
            .unwrap()
            .unwrap()
            .bad_pairs(),
        4
    );

    fixture
        .ingest
        .database()
        .enqueue(
            2_001,
            hash(2_001),
            Source::R2z2,
            None,
            fixture.ingest.clock().now_ms(),
        )
        .await
        .unwrap();
    fixture.ingest.wake();
    wait_stored(&fixture.store.local, 2_001).await;
    assert_eq!(
        (1_001..=1_006)
            .map(|id| fixture.esi.requests(id))
            .sum::<usize>(),
        4
    );

    fixture
        .ingest
        .database()
        .ensure_peer("site-b")
        .await
        .unwrap();
    fixture
        .ingest
        .database()
        .enqueue(
            3_005,
            hash(3_005),
            Source::Peer,
            Some("site-b"),
            fixture.ingest.clock().now_ms(),
        )
        .await
        .unwrap();
    fixture.ingest.wake();
    wait_stored(&fixture.store.local, 3_005).await;

    for id in 3_001..=3_004 {
        fixture
            .esi
            .set(id, vec![MockResponse::status(StatusCode::NOT_FOUND)]);
        fixture
            .ingest
            .database()
            .enqueue(
                id,
                hash(id),
                Source::Peer,
                Some("site-b"),
                fixture.ingest.clock().now_ms(),
            )
            .await
            .unwrap();
    }
    fixture.ingest.wake();
    wait_until(|| async { (3_001..=3_004).all(|id| fixture.esi.requests(id) == 1) }).await;
    fixture
        .ingest
        .database()
        .enqueue(
            3_006,
            hash(3_006),
            Source::Peer,
            Some("site-b"),
            fixture.ingest.clock().now_ms(),
        )
        .await
        .unwrap();
    fixture
        .ingest
        .database()
        .enqueue(
            2_002,
            hash(2_002),
            Source::R2z2,
            None,
            fixture.ingest.clock().now_ms(),
        )
        .await
        .unwrap();
    fixture.ingest.wake();
    wait_stored(&fixture.store.local, 2_002).await;
    assert_eq!(fixture.esi.requests(3_006), 0);
    assert!(
        fixture
            .ingest
            .budget()
            .available(0, fixture.ingest.clock().now_ms())
            >= 60.0 - 46.0
    );

    workers.shutdown().await;
    fixture.stop().await;
}

#[tokio::test(flavor = "current_thread")]
async fn pauses_and_retries_resume_without_losing_attempt_accounting() {
    let fixture = Fixture::new(
        EsiConfig {
            tokens_per_window: 1_000,
            max_inflight: 1,
            ..EsiConfig::default()
        },
        100,
    )
    .await;
    let db = fixture.ingest.database();
    db.enqueue(
        4_001,
        hash(4_001),
        Source::R2z2,
        None,
        fixture.ingest.clock().now_ms(),
    )
    .await
    .unwrap();
    fixture.esi.set(
        4_001,
        vec![
            MockResponse::status(StatusCode::TOO_MANY_REQUESTS).header("retry-after", "30"),
            MockResponse::status(StatusCode::OK).body(body(4_001)),
        ],
    );
    db.enqueue(
        4_002,
        hash(4_002),
        Source::R2z2,
        None,
        fixture.ingest.clock().now_ms(),
    )
    .await
    .unwrap();
    fixture.esi.set(
        4_002,
        vec![
            MockResponse::status(StatusCode::from_u16(420).unwrap())
                .header("x-esi-error-limit-reset", "5"),
            MockResponse::status(StatusCode::OK).body(body(4_002)),
        ],
    );
    db.enqueue(
        4_003,
        hash(4_003),
        Source::R2z2,
        None,
        fixture.ingest.clock().now_ms(),
    )
    .await
    .unwrap();
    fixture.esi.set(
        4_003,
        vec![
            MockResponse::status(StatusCode::INTERNAL_SERVER_ERROR),
            MockResponse::status(StatusCode::BAD_GATEWAY),
            MockResponse::status(StatusCode::OK).body(body(4_003)),
        ],
    );
    db.enqueue(
        4_004,
        hash(4_004),
        Source::R2z2,
        None,
        fixture.ingest.clock().now_ms(),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE queue SET attempts = 23 WHERE id = 4004")
        .execute(db.pool())
        .await
        .unwrap();
    fixture.esi.set_default(
        4_004,
        MockResponse::status(StatusCode::INTERNAL_SERVER_ERROR),
    );
    tokio::time::pause();
    let workers = start(&fixture.ingest).unwrap();

    wait_until_label(
        || async { fixture.esi.requests(4_001) >= 1 },
        "requests 4001",
    )
    .await;
    assert_eq!(db.queue_item(4_001).await.unwrap().unwrap().attempts, 0);
    tokio::time::advance(Duration::from_secs(30)).await;
    wait_stored(&fixture.store.local, 4_001).await;
    wait_until_label(
        || async { fixture.esi.requests(4_002) >= 1 },
        "requests 4002",
    )
    .await;
    assert_eq!(db.queue_item(4_002).await.unwrap().unwrap().attempts, 0);
    tokio::time::advance(Duration::from_secs(6)).await;
    wait_stored(&fixture.store.local, 4_002).await;
    wait_until_label(
        || async { fixture.esi.requests(4_003) >= 1 },
        "requests 4003",
    )
    .await;
    assert_eq!(db.queue_item(4_003).await.unwrap().unwrap().attempts, 1);
    tokio::time::advance(Duration::from_secs(80)).await;
    wait_stored(&fixture.store.local, 4_003).await;
    assert_eq!(fixture.esi.requests(4_003), 3);
    wait_until_label(
        || async { db.failed_status(4_004).await.unwrap().is_some() },
        "failed 4004",
    )
    .await;
    let failed = db.failed_status(4_004).await.unwrap().unwrap();
    assert_eq!(failed.reason, FailReason::Upstream);
    assert_eq!(failed.attempts, 24);
    assert_eq!(fixture.esi.requests(4_004), 1);

    workers.shutdown().await;
    fixture.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn durable_restart_preserves_acknowledged_items_and_store_duplicates_succeed() {
    let fixture = Fixture::new(
        EsiConfig {
            max_inflight: 2,
            ..EsiConfig::default()
        },
        100,
    )
    .await;
    let old = fixture.ingest.clone();
    let now = old.clock().now_ms();
    for id in [6_001, 6_002, 6_003] {
        old.database()
            .enqueue(id, hash(id), Source::R2z2, None, now)
            .await
            .unwrap();
    }
    // Simulate kill -9 after the store ack but before SQLite resolution.
    assert_eq!(
        fixture.store.append(6_001, hash(6_001), body(6_001))[0].status,
        "stored"
    );
    old.database().close().await;
    let db = Database::open(&fixture._temp.path().join("ingest.sqlite3"), 100)
        .await
        .unwrap();
    assert_eq!(db.depth().await.unwrap(), 3);
    let ingest = Ingest::new(old.config().clone(), db, fixture.store.local.clone()).unwrap();
    fixture.esi.set(
        6_002,
        vec![
            MockResponse::status(StatusCode::OK)
                .body(body(6_002))
                .delay(200),
        ],
    );
    fixture.esi.set(
        6_003,
        vec![
            MockResponse::status(StatusCode::OK)
                .body(body(6_003))
                .delay(200),
        ],
    );
    let workers = start(&ingest).unwrap();
    wait_until(|| async { fixture.esi.requests(6_002) == 1 && fixture.esi.requests(6_003) == 1 })
        .await;
    assert_eq!(
        fixture.store.append(6_002, hash(6_002), body(6_002))[0].status,
        "stored"
    );
    assert_eq!(
        fixture.store.append(6_003, Hash20([0xee; 20]), body(6_003))[0].status,
        "stored"
    );
    for id in [6_001, 6_002, 6_003] {
        wait_until(|| async { ingest.database().queue_item(id).await.unwrap().is_none() }).await;
        wait_stored(&fixture.store.local, id).await;
    }
    assert_eq!(fixture.esi.requests(6_001), 0);
    assert_eq!(fixture.store.local.high_seq().await.unwrap(), 3);
    workers.shutdown().await;
    drop(old);
    fixture.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn key_quota_suspension_unsuspend_and_peer_suspension() {
    let fixture = Fixture::new(
        EsiConfig {
            tokens_per_window: 1_000,
            untrusted_share: 0.5,
            peer_share: 0.5,
            max_inflight: 1,
            ..EsiConfig::default()
        },
        200,
    )
    .await;
    let (quota_key, quota_hash) = create_key(&fixture.ingest, "quota", 2).await;
    let response = submit(
        &fixture.ingest,
        &quota_key,
        vec![pair(7_001), pair(7_002), pair(7_003)].into(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let quota_result = json_response(response).await;
    assert_eq!(quota_result["accepted"], 3);
    assert_eq!(quota_result["rejected"].as_array().unwrap().len(), 0);

    let (key, key_hash) = create_key(&fixture.ingest, "suspension", 100).await;
    for id in 8_001..=8_019 {
        fixture
            .esi
            .set(id, vec![MockResponse::status(StatusCode::NOT_FOUND)]);
    }
    fixture.esi.set(
        8_020,
        vec![MockResponse::status(StatusCode::OK).body(body(9_999))],
    );
    fixture
        .esi
        .set(8_021, vec![MockResponse::status(StatusCode::NOT_FOUND)]);
    let response = submit(
        &fixture.ingest,
        &key,
        (8_001..=8_021).map(pair).collect::<Vec<_>>().into(),
    )
    .await;
    assert_eq!(json_response(response).await["accepted"], 21);
    let workers = start(&fixture.ingest).unwrap();
    let binary_hash: [u8; 32] = hex::decode(&key_hash).unwrap().try_into().unwrap();
    wait_until(|| async {
        fixture
            .ingest
            .database()
            .key(&binary_hash)
            .await
            .unwrap()
            .unwrap()
            .suspended_until
            > 0
    })
    .await;
    let record = fixture
        .ingest
        .database()
        .key(&binary_hash)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.bad_pairs(), 20);
    let response = submit(&fixture.ingest, &key, vec![pair(8_022)].into()).await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let response = call(
        &internal_router(fixture.ingest.clone(), InternalAuth { token: None }),
        internal_request(
            "POST",
            &format!("/internal/v1/keys/{key_hash}/unsuspend"),
            &json!({}),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        fixture
            .ingest
            .database()
            .key(&binary_hash)
            .await
            .unwrap()
            .unwrap()
            .bad_pairs(),
        0
    );
    let response = submit(&fixture.ingest, &key, vec![pair(8_022)].into()).await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    wait_stored(&fixture.store.local, 8_022).await;

    fixture
        .ingest
        .database()
        .ensure_peer("bad-peer")
        .await
        .unwrap();
    for id in 8_101..=8_120 {
        fixture
            .esi
            .set(id, vec![MockResponse::status(StatusCode::NOT_FOUND)]);
        fixture
            .ingest
            .database()
            .enqueue(
                id,
                hash(id),
                Source::Peer,
                Some("bad-peer"),
                fixture.ingest.clock().now_ms(),
            )
            .await
            .unwrap();
    }
    fixture.ingest.wake();
    wait_until(|| async {
        fixture
            .ingest
            .database()
            .peer_suspended("bad-peer", fixture.ingest.clock().now_ms())
            .await
            .unwrap()
    })
    .await;
    let response = call(
        &internal_router(fixture.ingest.clone(), InternalAuth { token: None }),
        internal_request(
            "POST",
            "/internal/v1/enqueue",
            &json!({
                "source": "peer", "peer": "bad-peer", "items": [pair(8_121)]
            }),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    let response = call(
        &internal_router(fixture.ingest.clone(), InternalAuth { token: None }),
        internal_request(
            "DELETE",
            &format!("/internal/v1/keys/{quota_hash}"),
            &json!({}),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = submit(&fixture.ingest, &quota_key, vec![pair(7_004)].into()).await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    workers.shutdown().await;
    fixture.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_queue_and_internal_ip_quota_bypass() {
    let fixture = Fixture::new(EsiConfig::default(), 100).await;
    let (key, _) = create_key(&fixture.ingest, "internal", 1).await;
    let mut request = json_request(
        "POST",
        "/v1/submissions",
        &json!({
            "killmails": [pair(12_001), pair(12_002)]
        }),
    );
    request.headers_mut().insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {key}")).unwrap(),
    );
    request
        .headers_mut()
        .insert("x-real-ip", HeaderValue::from_static("192.168.1.20"));
    let response = call(&public_router(fixture.ingest.clone()), request).await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(json_response(response).await["accepted"], 2);
    let response = call(
        &public_router(fixture.ingest.clone()),
        json_request(
            "POST",
            "/v1/submissions",
            &json!({"killmails": [pair(12_003)]}),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let response = call(
        &public_router(fixture.ingest.clone()),
        Request::builder()
            .uri("/v1/queue")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        "public, max-age=5"
    );
    let status = json_response(response).await;
    assert_eq!(status["pending"], 3);
    assert_eq!(status["max_pending"], 100);
    assert!(status["esi"]["total"]["capacity"].as_f64().unwrap() > 0.0);
    fixture.stop().await;
}

#[tokio::test(flavor = "current_thread")]
async fn bulk_submission_enqueues_five_thousand_items() {
    let fixture = Fixture::new(EsiConfig::default(), 10_000).await;
    let (key, _) = create_key(&fixture.ingest, "bulk", 1).await;
    let items = (20_000..25_000).map(pair).collect::<Vec<_>>();
    let response = submit(&fixture.ingest, &key, items.into()).await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let result = json_response(response).await;
    assert_eq!(result["accepted"], 5000);
    assert_eq!(result["duplicate_pending"], 0);
    assert_eq!(fixture.ingest.database().depth().await.unwrap(), 5000);
    fixture.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn max_pending_overflow_is_429_while_lane_zero_proceeds() {
    let fixture = Fixture::new(
        EsiConfig {
            max_inflight: 1,
            ..EsiConfig::default()
        },
        1,
    )
    .await;
    let (key, _) = create_key(&fixture.ingest, "overflow", 10).await;
    fixture
        .ingest
        .database()
        .enqueue(
            9_001,
            hash(9_001),
            Source::R2z2,
            None,
            fixture.ingest.clock().now_ms(),
        )
        .await
        .unwrap();
    let response = submit(&fixture.ingest, &key, vec![pair(9_002)].into()).await;
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(response.headers()[header::RETRY_AFTER], "1");
    let error: ErrorBody =
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(error.error, "rate_limited");
    let workers = start(&fixture.ingest).unwrap();
    wait_stored(&fixture.store.local, 9_001).await;
    wait_until(|| async { fixture.ingest.database().depth().await.unwrap() == 0 }).await;
    let response = submit(&fixture.ingest, &key, vec![pair(9_002)].into()).await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    wait_stored(&fixture.store.local, 9_002).await;
    wait_until(|| async { fixture.ingest.database().depth().await.unwrap() == 0 }).await;
    assert_eq!(fixture.ingest.database().depth().await.unwrap(), 0);
    workers.shutdown().await;
    fixture.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn submission_validation_status_and_record_compatibility() {
    let fixture = Fixture::new(EsiConfig::default(), 100).await;
    let (key, _) = create_key(&fixture.ingest, "validation", 100).await;
    fixture.store.append(10_001, hash(10_001), body(10_001));
    let response = submit(
        &fixture.ingest,
        &key,
        vec![
            json!({"id": 0, "hash": hash(10_002).to_hex()}),
            json!({"id": 10_002, "hash": "bad"}),
            pair(10_001),
            pair(10_002),
            pair(10_002),
            pair(10_003),
        ]
        .into(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let result = json_response(response).await;
    assert_eq!(result["accepted"], 2);
    assert_eq!(result["known"], 1);
    assert_eq!(result["duplicate_pending"], 1);
    assert_eq!(result["rejected"][0]["reason"], "bad_id");
    assert_eq!(result["rejected"][1]["reason"], "bad_hash");

    fixture.esi.set(
        10_003,
        vec![MockResponse::status(StatusCode::OK).body(body(99))],
    );
    let workers = start(&fixture.ingest).unwrap();
    wait_stored(&fixture.store.local, 10_002).await;
    wait_until(|| async {
        fixture
            .ingest
            .database()
            .failed_status(10_003)
            .await
            .unwrap()
            .is_some()
    })
    .await;
    let record = fixture.store.local.get(10_002).await.unwrap().unwrap();
    assert_eq!(record.body, body(10_002));
    let format = fixture
        .store
        .local
        .format(record.fmt)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(format.fmt_key(), FMT);
    let response = call(
        &public_router(fixture.ingest.clone()),
        Request::builder()
            .uri("/v1/submissions/10003")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        "public, max-age=5"
    );
    let status = json_response(response).await;
    assert_eq!(status["state"], "failed");
    assert_eq!(status["reason"], "bad_body");
    let response = call(
        &public_router(fixture.ingest.clone()),
        Request::builder()
            .uri("/v1/submissions/10004")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(json_response(response).await["state"], "unknown");
    assert_eq!(fixture.esi.requests_total(), 2);
    workers.shutdown().await;
    fixture.stop().await;
}

#[tokio::test(flavor = "current_thread")]
async fn store_503_and_low_esi_remaining_pause_then_resume() {
    let fixture = Fixture::new(
        EsiConfig {
            max_inflight: 1,
            ..EsiConfig::default()
        },
        100,
    )
    .await;
    let (proxy_url, hits, proxy_task) = failing_store_proxy(fixture.store.url.clone(), 1).await;
    let old = fixture.ingest.clone();
    old.database().close().await;
    let mut config = old.config().clone();
    config.store_url = proxy_url;
    let db = Database::open(&fixture._temp.path().join("ingest.sqlite3"), 100)
        .await
        .unwrap();
    let ingest = Ingest::new(config, db, fixture.store.local.clone()).unwrap();
    ingest
        .database()
        .enqueue(
            11_001,
            hash(11_001),
            Source::R2z2,
            None,
            ingest.clock().now_ms(),
        )
        .await
        .unwrap();
    fixture.esi.set(
        11_001,
        vec![
            MockResponse::status(StatusCode::OK)
                .body(body(11_001))
                .header("x-ratelimit-remaining", "399"),
        ],
    );
    tokio::time::pause();
    let workers = start(&ingest).unwrap();
    wait_until(|| async { hits.load(Ordering::Relaxed) == 1 }).await;
    assert!(!fixture.store.local.has(11_001).await.unwrap());
    assert_eq!(
        ingest
            .database()
            .queue_item(11_001)
            .await
            .unwrap()
            .unwrap()
            .attempts,
        0
    );
    tokio::time::advance(Duration::from_secs(31)).await;
    wait_stored(&fixture.store.local, 11_001).await;
    assert_eq!(hits.load(Ordering::Relaxed), 2);
    assert_eq!(fixture.esi.requests(11_001), 2);
    assert_eq!(fixture.store.local.high_seq().await.unwrap(), 1);
    workers.shutdown().await;
    proxy_task.abort();
    fixture.stop().await;
}

#[tokio::test(flavor = "current_thread")]
async fn batch_resolve_preserves_claims_and_lane_counts() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(&temp.path().join("ingest.sqlite3"), 100)
        .await
        .unwrap();
    for id in [1, 2, 3] {
        db.enqueue(id, hash(id), Source::Gapfill, None, 0)
            .await
            .unwrap();
    }
    let first = db.claim_next(0, true, true, 1_000).await.unwrap().unwrap();
    let second = db.claim_next(0, true, true, 1_000).await.unwrap().unwrap();
    let third = db.claim_next(0, true, true, 1_000).await.unwrap().unwrap();
    let mut wrong_claim = second.clone();
    wrong_claim.claim += 1;

    let removed = db
        .resolve_batch(
            &[
                (&first, Terminal::Success, 0),
                (&wrong_claim, Terminal::Failed(FailReason::BadBody), 1),
                (&third, Terminal::Success, 0),
            ],
            1_000,
        )
        .await
        .unwrap();
    assert_eq!(removed, 2);
    assert_eq!(db.depth().await.unwrap(), 1);
    assert_eq!(db.lane_stats(1_000).await.unwrap()[2].depth, 1);
    assert!(db.failed_status(first.id_u32()).await.unwrap().is_none());
    assert!(db.failed_status(second.id_u32()).await.unwrap().is_none());
    assert!(db.failed_status(third.id_u32()).await.unwrap().is_none());
    db.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn enqueue_database_failure_is_internal_error_on_every_route() {
    let fixture = Fixture::new(EsiConfig::default(), 100).await;
    let internal = internal_router(fixture.ingest.clone(), InternalAuth { token: None });
    let public = public_router(fixture.ingest.clone());
    let war = json!({"source": "war_killmails", "items": [pair(1)]});
    for (queued, pending) in [(1, 0), (0, 1)] {
        let response = call(
            &internal,
            internal_request("POST", "/internal/v1/enqueue", &war),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = json_response(response).await;
        assert_eq!(body["queued"], queued);
        assert_eq!(body["pending"], pending);
    }

    sqlx::query("CREATE UNIQUE INDEX test_unique_hash ON queue (hash)")
        .execute(fixture.ingest.database().pool())
        .await
        .unwrap();
    let conflicting = json!({"id": 2, "hash": hash(1).to_hex()});
    let zkill = format!("/api/killmail/add/2/{}/", hash(1).to_hex());
    let responses = [
        call(
            &internal,
            internal_request(
                "POST",
                "/internal/v1/enqueue",
                &json!({"source": "war_killmails", "items": [conflicting]}),
            ),
        )
        .await,
        call(
            &public,
            json_request(
                "POST",
                "/v1/submissions",
                &json!({"killmails": [conflicting]}),
            ),
        )
        .await,
        call(&public, json_request("POST", &zkill, &json!({}))).await,
    ];
    for response in responses {
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = json_response(response).await;
        assert_eq!(body["error"], "internal");
        assert_eq!(body["message"], "ingest database error");
    }
    assert!(
        fixture
            .ingest
            .database()
            .queue_item(2)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(fixture.ingest.database().depth().await.unwrap(), 1);
    fixture.stop().await;
}
