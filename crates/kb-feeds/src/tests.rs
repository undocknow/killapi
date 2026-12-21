use crate::adapter::FeedAdapter;
use crate::config::{KillmailStreamConfig, R2z2Config, SocketkillConfig, WarKillmailsConfig};
use crate::enqueue::Enqueuer;
use crate::killmail_stream::KillmailStreamAdapter;
use crate::r2z2::{R2z2Adapter, R2z2State};
use crate::socketkill::SocketkillAdapter;
use crate::state::{load_json, save_json};
use crate::supervisor::{Supervisor, SupervisorSettings};
use crate::war_killmails::WarKillmailsAdapter;
use axum::extract::{Path as AxumPath, Query};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use kb_core::http::{Client as InternalClient, metrics_recorder};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

fn hash(id: u32) -> String {
    format!("{id:040x}")
}

fn enqueuer(url: &str) -> Arc<Enqueuer> {
    Arc::new(Enqueuer::new(
        InternalClient::new(url).unwrap(),
        "kb-feeds-tests/1",
    ))
}

struct Server {
    url: String,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl Server {
    async fn start(router: Router) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let cancel = CancellationToken::new();
        let server_cancel = cancel.clone();
        let task = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move { server_cancel.cancelled().await })
                .await
                .unwrap();
        });
        Self {
            url: format!("http://{address}"),
            cancel,
            task,
        }
    }

    async fn stop(self) {
        self.cancel.cancel();
        self.task.await.unwrap();
    }
}

#[derive(Debug, Deserialize)]
struct TestPair {
    id: u32,
    hash: String,
}

#[derive(Debug, Deserialize)]
struct TestEnqueue {
    source: String,
    items: Vec<TestPair>,
}

async fn ingest_server() -> (Server, Arc<Mutex<Vec<TestEnqueue>>>) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let state = requests.clone();
    let router = Router::new().route(
        "/internal/v1/enqueue",
        post(move |Json(request): Json<TestEnqueue>| {
            let state = state.clone();
            async move {
                let count = request.items.len();
                state.lock().unwrap().push(request);
                Json(json!({"queued": count, "known": 0, "pending": 0}))
            }
        }),
    );
    (Server::start(router).await, requests)
}

fn spawn_feed(feed: Arc<dyn FeedAdapter>, cancel: CancellationToken) -> JoinHandle<()> {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    tokio::spawn(async move {
        let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
        tokio::select! {
            _ = cancel.cancelled() => {}
            _ = feed.run(sender) => {}
        }
        feed.flush().await;
    })
}

async fn wait_for(condition: impl FnMut() -> bool) {
    wait_for_within(Duration::from_secs(5), condition).await;
}

async fn wait_for_within(limit: Duration, mut condition: impl FnMut() -> bool) {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    tokio::time::timeout(limit, async move {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("condition before timeout");
}

fn r2z2_config(url: &str) -> R2z2Config {
    R2z2Config {
        enabled: true,
        base_url: url.into(),
        idle_sleep_ms: 5,
        drain_sleep_ms: 1,
        max_rps: 1_000,
        gapfill_days: 7,
    }
}

#[tokio::test]
async fn r2z2_advances_persists_and_rereads_head() {
    let directory = tempfile::tempdir().unwrap();
    let state_path = directory.path().join("r2z2.json");
    save_json(
        &state_path,
        &R2z2State {
            next_sequence: 1,
            last_ok_at: 1,
        },
    )
    .unwrap();
    let (ingest, requests) = ingest_server().await;
    let sequence_requests = Arc::new(AtomicUsize::new(0));
    let sequence_count = sequence_requests.clone();
    let router = Router::new()
        .route(
            "/ephemeral/sequence.json",
            get(move || {
                let count = sequence_count.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Json(json!({"sequence": 3}))
                }
            }),
        )
        .route(
            "/ephemeral/{sequence}",
            get(|AxumPath(sequence): AxumPath<String>| async move {
                let sequence: u64 = sequence.strip_suffix(".json").unwrap().parse().unwrap();
                if sequence <= 2 {
                    Json(json!({"killmail_id": sequence, "hash": hash(sequence as u32), "esi": {"ignored": true}})).into_response()
                } else {
                    StatusCode::NOT_FOUND.into_response()
                }
            }),
        );
    let upstream = Server::start(router).await;
    let adapter = Arc::new(
        R2z2Adapter::new(
            r2z2_config(&upstream.url),
            reqwest::Client::new(),
            enqueuer(&ingest.url),
            state_path.clone(),
        )
        .unwrap(),
    );
    let cancel = CancellationToken::new();
    let task = spawn_feed(adapter.clone(), cancel.clone());
    wait_for(|| requests.lock().unwrap().len() >= 2).await;
    wait_for(|| sequence_requests.load(Ordering::SeqCst) >= 1).await;
    cancel.cancel();
    task.await.unwrap();
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert!(requests.iter().all(|request| request.source == "r2z2"));
    assert_eq!(
        requests
            .iter()
            .map(|request| request.items[0].id)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(adapter.state().await.unwrap().next_sequence, 3);
    let state: R2z2State = load_json(&state_path).unwrap().unwrap();
    assert_eq!(state.next_sequence, 3);
    drop(requests);
    upstream.stop().await;
    ingest.stop().await;
}

#[tokio::test]
async fn r2z2_expired_cursor_gapfills_in_chunks_and_jumps() {
    let directory = tempfile::tempdir().unwrap();
    let state_path = directory.path().join("r2z2.json");
    save_json(
        &state_path,
        &R2z2State {
            next_sequence: 1,
            last_ok_at: crate::adapter::unix_time() - 86_400,
        },
    )
    .unwrap();
    let (ingest, requests) = ingest_server().await;
    let history_requests = Arc::new(Mutex::new(Vec::<tokio::time::Instant>::new()));
    let history_count = history_requests.clone();
    let history: serde_json::Map<String, Value> = (1..=501)
        .map(|id| (id.to_string(), Value::String(hash(id))))
        .collect();
    let router = Router::new()
        .route(
            "/ephemeral/sequence.json",
            get(|| async { Json(json!({"sequence": 1_000})) }),
        )
        .route(
            "/ephemeral/{sequence}",
            get(|| async { StatusCode::NOT_FOUND }),
        )
        .route(
            "/history/{date}",
            get(move || {
                let count = history_count.clone();
                let history = history.clone();
                async move {
                    count.lock().unwrap().push(tokio::time::Instant::now());
                    Json(Value::Object(history))
                }
            }),
        );
    let upstream = Server::start(router).await;
    let mut adapter = R2z2Adapter::new(
        r2z2_config(&upstream.url),
        reqwest::Client::new(),
        enqueuer(&ingest.url),
        state_path.clone(),
    )
    .unwrap();
    adapter.set_test_timings(
        Duration::from_millis(20),
        Duration::from_millis(50),
        Duration::from_millis(100),
    );
    let adapter = Arc::new(adapter);
    let cancel = CancellationToken::new();
    let task = spawn_feed(adapter, cancel.clone());
    wait_for(|| requests.lock().unwrap().len() >= 4).await;
    cancel.cancel();
    task.await.unwrap();
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert!(requests.iter().all(|request| request.source == "gapfill"));
    assert_eq!(
        requests
            .iter()
            .map(|request| request.items.len())
            .collect::<Vec<_>>(),
        vec![500, 1, 500, 1]
    );
    let history_requests = history_requests.lock().unwrap();
    assert_eq!(history_requests.len(), 2);
    assert!(history_requests[1].duration_since(history_requests[0]) >= Duration::from_millis(1));
    drop(history_requests);
    let state: R2z2State = load_json(&state_path).unwrap().unwrap();
    assert_eq!(state.next_sequence, 1_000);
    drop(requests);
    upstream.stop().await;
    ingest.stop().await;
}

#[tokio::test]
async fn r2z2_stuck_cursor_also_gapfills() {
    let directory = tempfile::tempdir().unwrap();
    let state_path = directory.path().join("r2z2.json");
    save_json(
        &state_path,
        &R2z2State {
            next_sequence: 100,
            last_ok_at: crate::adapter::unix_time(),
        },
    )
    .unwrap();
    let (ingest, _requests) = ingest_server().await;
    let router = Router::new()
        .route(
            "/ephemeral/sequence.json",
            get(|| async { Json(json!({"sequence": 200})) }),
        )
        .route(
            "/ephemeral/{sequence}",
            get(|| async { StatusCode::NOT_FOUND }),
        )
        .route("/history/{date}", get(|| async { Json(json!({})) }));
    let upstream = Server::start(router).await;
    let mut adapter = R2z2Adapter::new(
        r2z2_config(&upstream.url),
        reqwest::Client::new(),
        enqueuer(&ingest.url),
        state_path.clone(),
    )
    .unwrap();
    adapter.set_test_timings(
        Duration::from_millis(20),
        Duration::from_millis(50),
        Duration::from_millis(100),
    );
    let adapter = Arc::new(adapter);
    let cancel = CancellationToken::new();
    let task = spawn_feed(adapter, cancel.clone());
    wait_for(|| {
        load_json::<R2z2State>(&state_path)
            .unwrap()
            .is_some_and(|state| state.next_sequence == 200)
    })
    .await;
    cancel.cancel();
    task.await.unwrap();
    upstream.stop().await;
    ingest.stop().await;
}

#[tokio::test]
async fn r2z2_forbidden_pauses_without_polling_storm() {
    let directory = tempfile::tempdir().unwrap();
    let state_path = directory.path().join("r2z2.json");
    save_json(
        &state_path,
        &R2z2State {
            next_sequence: 1,
            last_ok_at: 1,
        },
    )
    .unwrap();
    let (ingest, _requests) = ingest_server().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let handler_calls = calls.clone();
    let router = Router::new().route(
        "/ephemeral/{sequence}",
        get(move || {
            let calls = handler_calls.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                StatusCode::FORBIDDEN
            }
        }),
    );
    let upstream = Server::start(router).await;
    let mut adapter = R2z2Adapter::new(
        r2z2_config(&upstream.url),
        reqwest::Client::new(),
        enqueuer(&ingest.url),
        state_path,
    )
    .unwrap();
    adapter.set_test_timings(
        Duration::from_millis(20),
        Duration::from_millis(50),
        Duration::from_millis(200),
    );
    let adapter = Arc::new(adapter);
    let cancel = CancellationToken::new();
    let task = spawn_feed(adapter, cancel.clone());
    wait_for(|| calls.load(Ordering::SeqCst) == 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    wait_for(|| calls.load(Ordering::SeqCst) >= 2).await;
    cancel.cancel();
    task.await.unwrap();
    upstream.stop().await;
    ingest.stop().await;
}

#[tokio::test]
async fn war_killmails_enqueues_hash_fields_and_skips_missing_hashes() {
    let (ingest, requests) = ingest_server().await;
    let router = Router::new()
        .route("/latest/wars/", get(|| async { Json(json!([42])) }))
        .route(
            "/latest/wars/42/killmails/",
            get(|| async {
                Json(json!([
                    {"killmail_id": 11, "killmail_hash": hash(11)},
                    {"killmail_id": 12, "zkb": {"hash": hash(12)}},
                    {"killmail_id": 13}
                ]))
            }),
        );
    let upstream = Server::start(router).await;
    let directory = tempfile::tempdir().unwrap();
    let state_path = directory.path().join("war_killmails.json");
    let adapter: Arc<dyn FeedAdapter> = Arc::new(Arc::new(
        WarKillmailsAdapter::new(
            WarKillmailsConfig {
                enabled: true,
                base_url: upstream.url.clone(),
                war_ids: vec![42],
                poll_interval_secs: 1,
                request_timeout_secs: 2,
                request_interval_ms: 1,
            },
            reqwest::Client::new(),
            enqueuer(&ingest.url),
            state_path.clone(),
        )
        .unwrap(),
    ));
    let cancel = CancellationToken::new();
    let task = spawn_feed(adapter, cancel.clone());
    wait_for(|| !requests.lock().unwrap().is_empty()).await;
    wait_for(|| state_path.exists()).await;
    cancel.cancel();
    task.await.unwrap();
    let requests = requests.lock().unwrap();
    assert_eq!(requests[0].source, "war_killmails");
    assert_eq!(
        requests[0]
            .items
            .iter()
            .map(|item| item.id)
            .collect::<Vec<_>>(),
        vec![11, 12]
    );
    drop(requests);
    upstream.stop().await;
    ingest.stop().await;
}

#[tokio::test]
async fn killmail_stream_generates_resumes_and_skips_missing_hashes() {
    let directory = tempfile::tempdir().unwrap();
    let state_path = directory.path().join("killmail_stream.json");
    let (ingest, requests) = ingest_server().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let poll_calls = calls.clone();
    let router = Router::new().route(
        "/poll/{queue}",
        get(move |AxumPath(queue): AxumPath<String>| {
            let calls = poll_calls.clone();
            async move {
                assert_eq!(queue, "resume-queue");
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    Json(json!([]))
                } else {
                    Json(json!([
                        {"killmail_id": 1, "zkb": {"hash": hash(1)}},
                        {"killmail_id": 2, "zkb": {}},
                        {"killmail_id": 3, "zkb": null},
                        {"killmail_id": 4, "zkb": {"hash": hash(4)}}
                    ]))
                }
            }
        }),
    );
    let upstream = Server::start(router).await;
    let config = KillmailStreamConfig {
        enabled: true,
        base_url: upstream.url.clone(),
        queue_id: String::new(),
        poll_timeout_secs: 2,
    };
    let first = KillmailStreamAdapter::new(
        config.clone(),
        reqwest::Client::new(),
        enqueuer(&ingest.url),
        state_path.clone(),
    )
    .unwrap();
    assert_eq!(first.queue_id().len(), 48);
    let persisted = first.queue_id().to_owned();
    let second = KillmailStreamAdapter::new(
        config,
        reqwest::Client::new(),
        enqueuer(&ingest.url),
        state_path.clone(),
    )
    .unwrap();
    assert_eq!(second.queue_id(), persisted);
    let configured = KillmailStreamConfig {
        enabled: true,
        base_url: upstream.url.clone(),
        queue_id: "resume-queue".into(),
        poll_timeout_secs: 2,
    };
    let adapter = Arc::new(
        KillmailStreamAdapter::new(
            configured,
            reqwest::Client::new(),
            enqueuer(&ingest.url),
            state_path,
        )
        .unwrap(),
    );
    let metrics = metrics_recorder().unwrap();
    let cancel = CancellationToken::new();
    let task = spawn_feed(adapter, cancel.clone());
    wait_for(|| !requests.lock().unwrap().is_empty()).await;
    cancel.cancel();
    task.await.unwrap();
    let requests = requests.lock().unwrap();
    assert_eq!(requests[0].source, "killmail_stream");
    assert_eq!(
        requests[0]
            .items
            .iter()
            .map(|item| item.id)
            .collect::<Vec<_>>(),
        vec![1, 4]
    );
    assert!(metrics.render().contains("kb_feed_skipped_total"));
    assert!(metrics.render().contains("no_hash"));
    drop(requests);
    upstream.stop().await;
    ingest.stop().await;
}

#[tokio::test]
async fn socketkill_reconnects_answers_ping_and_extracts_raw_kill() {
    let (ingest, requests) = ingest_server().await;
    let handshakes = Arc::new(AtomicUsize::new(0));
    let packets = Arc::new(Mutex::new(Vec::<String>::new()));
    let origins = Arc::new(Mutex::new(Vec::<String>::new()));
    let get_handshakes = handshakes.clone();
    let get_origins = origins.clone();
    let post_packets = packets.clone();
    let post_origins = origins.clone();
    let router = Router::new().route(
        "/socket.io/",
        get(move |Query(query): Query<HashMap<String, String>>, headers: HeaderMap| {
            let handshakes = get_handshakes.clone();
            let origins = get_origins.clone();
            async move {
                origins.lock().unwrap().push(headers["origin"].to_str().unwrap().to_owned());
                assert_eq!(query["EIO"], "4");
                assert_eq!(query["transport"], "polling");
                match query.get("sid").map(String::as_str) {
                    None => {
                        let sid = handshakes.fetch_add(1, Ordering::SeqCst) + 1;
                        format!("0{{\"sid\":\"s{sid}\",\"pingInterval\":5000}}").into_response()
                    }
                    Some("s1") => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
                    Some("s2") => format!(
                        "2\x1e42[\"raw-kill\",{{\"id\":42,\"href\":\"https://socketkill.com/killmails/42/{}/\"}}]",
                        hash(42)
                    )
                    .into_response(),
                    _ => StatusCode::NOT_FOUND.into_response(),
                }
            }
        })
        .post(move |Query(query): Query<HashMap<String, String>>, headers: HeaderMap, body: String| {
            let packets = post_packets.clone();
            let origins = post_origins.clone();
            async move {
                origins.lock().unwrap().push(headers["origin"].to_str().unwrap().to_owned());
                assert!(query.contains_key("sid"));
                packets.lock().unwrap().push(body);
                "ok"
            }
        }),
    );
    let upstream = Server::start(router).await;
    let config = SocketkillConfig {
        enabled: true,
        base_url: upstream.url.clone(),
        origin: "https://socketkill.test".into(),
    };
    let mut adapter = SocketkillAdapter::new(config, reqwest::Client::new(), enqueuer(&ingest.url));
    adapter.set_test_backoff(Duration::from_millis(10), Duration::from_millis(20));
    let adapter = Arc::new(adapter);
    let cancel = CancellationToken::new();
    let task = spawn_feed(adapter, cancel.clone());
    wait_for(|| !requests.lock().unwrap().is_empty()).await;
    cancel.cancel();
    task.await.unwrap();
    assert!(handshakes.load(Ordering::SeqCst) >= 2);
    let packets = packets.lock().unwrap();
    assert!(packets.iter().any(|packet| packet == "40"));
    assert!(packets.iter().any(|packet| packet == "3"));
    assert!(
        origins
            .lock()
            .unwrap()
            .iter()
            .all(|origin| origin == "https://socketkill.test")
    );
    let requests = requests.lock().unwrap();
    assert_eq!(requests[0].source, "socketkill");
    assert_eq!(requests[0].items[0].id, 42);
    assert_eq!(requests[0].items[0].hash, hash(42));
    drop(requests);
    drop(packets);
    upstream.stop().await;
    ingest.stop().await;
}

#[tokio::test]
async fn failover_uses_one_source_probes_primary_and_fails_back() {
    let directory = tempfile::tempdir().unwrap();
    let (ingest, _requests) = ingest_server().await;
    let r2z2_healthy = Arc::new(AtomicBool::new(true));
    let r2z2_items = Arc::new(AtomicUsize::new(0));
    let r2z2_probes = Arc::new(AtomicUsize::new(0));
    let health = r2z2_healthy.clone();
    let probes = r2z2_probes.clone();
    let items = r2z2_items.clone();
    let item_health = r2z2_healthy.clone();
    let r2z2 = Server::start(
        Router::new()
            .route(
                "/ephemeral/sequence.json",
                get(move || {
                    let healthy = health.clone();
                    let probes = probes.clone();
                    async move {
                        probes.fetch_add(1, Ordering::SeqCst);
                        if healthy.load(Ordering::SeqCst) {
                            Json(json!({"sequence": 1})).into_response()
                        } else {
                            StatusCode::INTERNAL_SERVER_ERROR.into_response()
                        }
                    }
                }),
            )
            .route(
                "/ephemeral/{sequence}",
                get(move |AxumPath(sequence): AxumPath<String>| {
                    let healthy = item_health.clone();
                    let items = items.clone();
                    async move {
                        let sequence: u64 =
                            sequence.strip_suffix(".json").unwrap().parse().unwrap();
                        if healthy.load(Ordering::SeqCst) {
                            items.fetch_add(1, Ordering::SeqCst);
                            Json(json!({"killmail_id": sequence, "hash": hash(sequence as u32)}))
                                .into_response()
                        } else {
                            StatusCode::INTERNAL_SERVER_ERROR.into_response()
                        }
                    }
                }),
            ),
    )
    .await;
    let stream_calls = Arc::new(AtomicUsize::new(0));
    let stream_polls = stream_calls.clone();
    let stream = Server::start(Router::new().route(
        "/poll/{queue}",
        get(move || {
            let calls = stream_polls.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(20)).await;
                Json(json!([]))
            }
        }),
    ))
    .await;
    let socket_calls = Arc::new(AtomicUsize::new(0));
    let socket_handshakes = socket_calls.clone();
    let socket = Server::start(Router::new().route(
        "/socket.io/",
        get(move || {
            let calls = socket_handshakes.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                "0{\"sid\":\"standby\",\"pingInterval\":5000}"
            }
        }),
    ))
    .await;
    let enqueue = enqueuer(&ingest.url);
    let r2z2_adapter = Arc::new(
        R2z2Adapter::new(
            r2z2_config(&r2z2.url),
            reqwest::Client::new(),
            enqueue.clone(),
            directory.path().join("r2z2.json"),
        )
        .unwrap(),
    );
    let stream_adapter = Arc::new(
        KillmailStreamAdapter::new(
            KillmailStreamConfig {
                enabled: true,
                base_url: stream.url.clone(),
                queue_id: "failover".into(),
                poll_timeout_secs: 1,
            },
            reqwest::Client::new(),
            enqueue.clone(),
            directory.path().join("stream.json"),
        )
        .unwrap(),
    );
    let socket_adapter = Arc::new(SocketkillAdapter::new(
        SocketkillConfig {
            enabled: true,
            base_url: socket.url.clone(),
            origin: "https://socketkill.test".into(),
        },
        reqwest::Client::new(),
        enqueue,
    ));
    let feeds: Vec<Arc<dyn FeedAdapter>> = vec![r2z2_adapter, stream_adapter, socket_adapter];
    let supervisor = Supervisor::new(
        feeds,
        SupervisorSettings {
            dead_after_errors: Duration::from_millis(100),
            dead_after_silent: Duration::from_secs(5),
            probe_primary: Duration::from_millis(50),
            min_dwell: Duration::from_millis(400),
        },
    );
    let cancel = CancellationToken::new();
    let supervisor_cancel = cancel.clone();
    let task = tokio::spawn(async move { supervisor.run(supervisor_cancel).await });
    wait_for(|| r2z2_items.load(Ordering::SeqCst) >= 2).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(stream_calls.load(Ordering::SeqCst), 0);
    assert_eq!(socket_calls.load(Ordering::SeqCst), 0);

    r2z2_healthy.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(stream_calls.load(Ordering::SeqCst), 0);
    wait_for_within(Duration::from_millis(500), || {
        stream_calls.load(Ordering::SeqCst) > 0
    })
    .await;
    let old_item_calls = r2z2_items.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(r2z2_items.load(Ordering::SeqCst), old_item_calls);
    assert!(r2z2_probes.load(Ordering::SeqCst) > 0);
    assert_eq!(socket_calls.load(Ordering::SeqCst), 0);

    r2z2_healthy.store(true, Ordering::SeqCst);
    wait_for_within(Duration::from_millis(500), || {
        r2z2_items.load(Ordering::SeqCst) > old_item_calls
    })
    .await;
    let old_stream_calls = stream_calls.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(stream_calls.load(Ordering::SeqCst), old_stream_calls);
    assert_eq!(socket_calls.load(Ordering::SeqCst), 0);
    cancel.cancel();
    task.await.unwrap();
    r2z2.stop().await;
    stream.stop().await;
    socket.stop().await;
    ingest.stop().await;
}

#[tokio::test]
async fn silence_also_fails_over_and_disabled_sources_leave_no_tasks() {
    let directory = tempfile::tempdir().unwrap();
    let (ingest, _requests) = ingest_server().await;
    let r2z2 = Server::start(
        Router::new()
            .route(
                "/ephemeral/sequence.json",
                get(|| async { Json(json!({"sequence": 1})) }),
            )
            .route(
                "/ephemeral/{sequence}",
                get(|| async { StatusCode::NOT_FOUND }),
            ),
    )
    .await;
    let stream_calls = Arc::new(AtomicUsize::new(0));
    let polls = stream_calls.clone();
    let stream = Server::start(Router::new().route(
        "/poll/{queue}",
        get(move || {
            let polls = polls.clone();
            async move {
                polls.fetch_add(1, Ordering::SeqCst);
                Json(json!([]))
            }
        }),
    ))
    .await;
    let enqueue = enqueuer(&ingest.url);
    let feeds: Vec<Arc<dyn FeedAdapter>> = vec![
        Arc::new(
            R2z2Adapter::new(
                r2z2_config(&r2z2.url),
                reqwest::Client::new(),
                enqueue.clone(),
                directory.path().join("r2z2.json"),
            )
            .unwrap(),
        ),
        Arc::new(
            KillmailStreamAdapter::new(
                KillmailStreamConfig {
                    enabled: true,
                    base_url: stream.url.clone(),
                    queue_id: "silence".into(),
                    poll_timeout_secs: 1,
                },
                reqwest::Client::new(),
                enqueue,
                directory.path().join("stream.json"),
            )
            .unwrap(),
        ),
    ];
    let supervisor = Supervisor::new(
        feeds,
        SupervisorSettings {
            dead_after_errors: Duration::from_secs(5),
            dead_after_silent: Duration::from_millis(100),
            probe_primary: Duration::from_millis(50),
            min_dwell: Duration::ZERO,
        },
    );
    let cancel = CancellationToken::new();
    let supervisor_cancel = cancel.clone();
    let task = tokio::spawn(async move { supervisor.run(supervisor_cancel).await });
    wait_for_within(Duration::from_millis(500), || {
        stream_calls.load(Ordering::SeqCst) > 0
    })
    .await;
    cancel.cancel();
    task.await.unwrap();
    r2z2.stop().await;
    stream.stop().await;
    ingest.stop().await;

    let empty = Supervisor::new(
        Vec::new(),
        SupervisorSettings {
            dead_after_errors: Duration::from_secs(1),
            dead_after_silent: Duration::from_secs(1),
            probe_primary: Duration::from_secs(1),
            min_dwell: Duration::ZERO,
        },
    );
    assert!(empty.source_names().is_empty());
}

#[test]
fn configuration_requires_user_agent_and_known_unique_sources() {
    let mut config = crate::Config::default();
    assert!(config.validate().is_err());
    config.user_agent = "   ".into();
    assert!(config.validate().is_err());
    config.user_agent = "killapi/test contact@example.test".into();
    config.failover.order.push("r2z2".into());
    assert!(config.validate().is_err());
    config.failover.order = vec!["unknown".into()];
    assert!(config.validate().is_err());
}

#[test]
fn disabled_sources_are_removed_from_failover_order() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = crate::Config::default();
    config.data_dir = directory.path().to_owned();
    config.user_agent = "killapi/test contact@example.test".into();
    config.r2z2.enabled = false;
    config.socketkill.enabled = false;
    let feeds = crate::build_feeds(&config).unwrap();
    assert_eq!(
        feeds
            .iter()
            .map(|feed| feed.kind().as_str())
            .collect::<Vec<_>>(),
        vec!["killmail_stream"]
    );
}
