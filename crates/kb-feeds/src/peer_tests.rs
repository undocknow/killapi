use crate::config::PeerConfig;
use crate::enqueue::Enqueuer;
use crate::peer::PeerFollower;
use arrow_array::{ArrayRef, FixedSizeBinaryArray, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use axum::body::Body;
use axum::extract::Path as AxumPath;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use kb_core::http::{Client as InternalClient, InternalAuth};
use kb_core::ids::Hash20;
use kb_core::store::{EventKind, FormatOrigin, IoPool, LocalStore, Record, StoreView};
use kb_ingest::api::internal_router;
use kb_ingest::db::Database;
use kb_ingest::{Config as IngestConfig, Ingest};
use kb_store::service::{WriterHandle, router as store_router};
use kb_store::{Config as StoreConfig, ParsedFrame, Store};
use kb_testkit::EsiMock;
use parquet::arrow::ArrowWriter;
use serde_json::json;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

const FMT: &str = "esi-killmail;2020-01-01;esi";
const TEST_TOKEN: &str = "test-token";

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

struct TestStore {
    _temp: TempDir,
    writer: WriterHandle,
    writer_task: JoinHandle<()>,
    local: Arc<LocalStore>,
    server: Server,
    url: String,
}

impl TestStore {
    async fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let config = StoreConfig {
            data_dir: temp.path().join("data"),
            min_free_bytes: 0,
            group_commit_ms: 1,
            ..StoreConfig::default()
        };
        let store = Store::open(config).unwrap();
        let (writer, writer_task) = WriterHandle::start(store);
        let local = Arc::new(LocalStore::new(
            writer.reader().clone(),
            Arc::new(IoPool::new(2, 32).unwrap()),
        ));
        let server = Server::start(store_router(
            writer.clone(),
            InternalAuth {
                token: Some(TEST_TOKEN.into()),
            },
            0,
        ))
        .await;
        let url = server.url.clone();
        Self {
            _temp: temp,
            writer,
            writer_task,
            local,
            server,
            url,
        }
    }

    async fn append(&self, id: u32, hash: Hash20, body: Vec<u8>) {
        let result = self
            .writer
            .append(vec![ParsedFrame {
                id,
                fmt_key: FMT.into(),
                hash,
                body: body.into(),
                invalid: None,
            }])
            .await
            .unwrap();
        assert_eq!(result[0].status, "stored");
    }

    async fn stop(self) {
        self.writer.shutdown().await.unwrap();
        self.server.stop().await;
        self.writer_task.await.unwrap();
    }
}

async fn wait_for<Fut>(mut condition: impl FnMut() -> Fut)
where
    Fut: Future<Output = bool>,
{
    tokio::time::timeout(Duration::from_secs(10), async move {
        while !condition().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("condition before timeout");
}

fn dump_parquet(records: Vec<Record>) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("killmail_id", DataType::UInt32, false),
        Field::new("killmail_hash", DataType::FixedSizeBinary(20), false),
        Field::new("fmt", DataType::UInt16, false),
    ]));
    let ids = Arc::new(UInt32Array::from_iter_values(
        records.iter().map(|record| record.id.0),
    )) as ArrayRef;
    let hashes = Arc::new(
        FixedSizeBinaryArray::try_from_iter(records.iter().map(|record| record.hash.0.to_vec()))
            .unwrap(),
    ) as ArrayRef;
    let fmts = Arc::new(arrow_array::UInt16Array::from_iter_values(
        records.iter().map(|record| record.fmt),
    )) as ArrayRef;
    let batch = RecordBatch::try_new(schema.clone(), vec![ids, hashes, fmts]).unwrap();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    bytes
}

async fn peer_server(store: Arc<LocalStore>, store_id: Arc<Mutex<String>>) -> Server {
    let status_store = store.clone();
    let head_store = store.clone();
    let batches_store = store.clone();
    let manifest_store = store.clone();
    let shard_store = store;
    let status_id = store_id.clone();
    let app = Router::new()
        .route(
            "/v1/status",
            get(move || {
                let store = status_store.clone();
                let store_id = status_id.clone();
                async move {
                    let status = store.status().await.unwrap();
                    Json(json!({
                        "store_id": store_id.lock().unwrap().clone(),
                        "high_seq": status.high_seq,
                    }))
                }
            }),
        )
        .route(
            "/v1/feed/head",
            get(move || {
                let store = head_store.clone();
                async move {
                    let high_seq = store.high_seq().await.unwrap();
                    Json(json!({"seq": high_seq, "batch_size": 100}))
                }
            }),
        )
        .route(
            "/v1/feed/batches/{start}",
            get(move |AxumPath(start): AxumPath<u64>| {
                let store = batches_store.clone();
                async move {
                    let high_seq = store.high_seq().await.unwrap();
                    if start > high_seq {
                        return axum::http::StatusCode::NOT_FOUND.into_response();
                    }
                    let events = store.events_after(start.saturating_sub(1), 100).await.unwrap();
                    let mut output = String::new();
                    for event in events {
                        if event.seq < start || event.seq >= start + 100 || event.kind != EventKind::Record {
                            continue;
                        }
                        output.push_str(&serde_json::to_string(&json!({
                            "seq": event.seq,
                            "killmail_id": event.id,
                            "killmail_hash": event.hash.to_hex(),
                            "ingested_at": event.ingested_at,
                        })).unwrap());
                        output.push('\n');
                    }
                    (axum::http::StatusCode::OK, output).into_response()
                }
            }),
        )
        .route(
            "/v1/dump/manifest.json",
            get(move || {
                let store = manifest_store.clone();
                async move {
                    let snapshot = store.snapshot().unwrap();
                    let shards = snapshot
                        .manifest()
                        .packs
                        .iter()
                        .map(|pack| json!({
                            "pack": pack.n,
                            "gen": pack.generation,
                            "records": pack.records,
                            "url": format!("/v1/dump/ids/{:06}.{:04}.parquet", pack.n, pack.generation),
                        }))
                        .collect::<Vec<_>>();
                    Json(json!({"schema": 1, "shards": shards}))
                }
            }),
        )
        .route(
            "/v1/dump/ids/{name}",
            get(move |AxumPath(name): AxumPath<String>| {
                let store = shard_store.clone();
                async move {
                    let pack = name.split('.').next().unwrap().parse::<u32>().unwrap();
                    let records = store.iter_pack(pack).await.unwrap();
                    Body::from(dump_parquet(records)).into_response()
                }
            }),
        );
    Server::start(app).await
}

async fn ingest(
    store: &TestStore,
    esi_url: &str,
    temp: &TempDir,
) -> (Arc<Ingest>, Server, kb_ingest::Workers) {
    let mut config = IngestConfig::default();
    config.store_url = store.url.clone();
    config.esi.base_url = esi_url.into();
    config.esi.user_agent = "kb-feeds-peer-tests/1".into();
    config.esi.max_inflight = 2;
    config.esi.tokens_per_window = 1_800;
    config.limits.max_pending = 10_000;
    config.internal_token_env = "KB_FEEDS_TEST_TOKEN".into();
    let database = Database::open(&temp.path().join("ingest.sqlite3"), 10_000)
        .await
        .unwrap();
    let ingest = temp_env::with_var("KB_FEEDS_TEST_TOKEN", Some(TEST_TOKEN), || {
        Ingest::new(config, database, store.local.clone())
    })
    .unwrap();
    let server = Server::start(internal_router(
        ingest.clone(),
        InternalAuth {
            token: Some(TEST_TOKEN.into()),
        },
    ))
    .await;
    let workers = kb_ingest::start(&ingest).unwrap();
    (ingest, server, workers)
}

fn follower(peer_url: &str, ingest_url: &str, state_path: std::path::PathBuf) -> Arc<PeerFollower> {
    let enqueuer = Arc::new(Enqueuer::new(
        InternalClient::with_token(ingest_url, Some(TEST_TOKEN.into())).unwrap(),
        "kb-feeds-peer-tests/1",
    ));
    Arc::new(
        PeerFollower::new(
            PeerConfig {
                name: "site-a".into(),
                base_url: peer_url.into(),
            },
            Duration::from_secs(30),
            Duration::from_secs(3_600),
            8,
            reqwest::Client::new(),
            enqueuer,
            state_path,
        )
        .unwrap(),
    )
}

#[tokio::test]
async fn live_antientropy_and_store_reset_use_two_real_stores_and_one_esi() {
    let a = TestStore::new().await;
    let initial_store_id = a.local.status().await.unwrap().store_id;
    let store_id = Arc::new(Mutex::new(initial_store_id));
    let a_server = peer_server(a.local.clone(), store_id.clone()).await;
    let b = TestStore::new().await;
    let esi = EsiMock::new(42);
    let esi_server = Server::start(esi.router()).await;
    let ingest_temp = tempfile::tempdir().unwrap();
    let (ingest, ingest_server, workers) = ingest(&b, &esi_server.url, &ingest_temp).await;
    let follower = follower(
        &a_server.url,
        &ingest_server.url,
        ingest_temp.path().join("peer.json"),
    );

    // First run starts after the current head and never replays history live.
    follower.run_cycle().await.unwrap();
    assert_eq!(follower.state().await.next_seq, 1);

    let first = esi.insert(1);
    a.append(
        1,
        Hash20::from_hex(&first.hash).unwrap(),
        first.body.clone(),
    )
    .await;
    follower.run_cycle().await.unwrap();
    let b_local = b.local.clone();
    wait_for(|| {
        let b = b_local.clone();
        async move { b.has(1).await.unwrap() }
    })
    .await;
    assert_eq!(esi.request_count(), 1);
    let first_record = b.local.get(1).await.unwrap().unwrap();
    let format = b.local.format(first_record.fmt).await.unwrap().unwrap();
    assert_eq!(format.origin, FormatOrigin::Esi);
    assert_eq!(first_record.body, first.body);

    // This id is absent from the follower's live path but present in a sealed pack.
    let second = esi.insert(2);
    a.append(
        2,
        Hash20::from_hex(&second.hash).unwrap(),
        second.body.clone(),
    )
    .await;
    a.writer.seal_now().await.unwrap();
    let high = a.local.high_seq().await.unwrap();
    follower
        .update_state(|state| state.next_seq = high + 1)
        .await
        .unwrap();
    follower.anti_entropy().await.unwrap();
    wait_for(|| {
        let b = b.local.clone();
        async move { b.has(2).await.unwrap() }
    })
    .await;
    assert_eq!(esi.request_count(), 2);
    let second_record = b.local.get(2).await.unwrap().unwrap();
    assert_eq!(second_record.body, second.body);
    assert!(follower.state().await.shards.contains_key(&0));

    // An identity change discards both the live cursor and shard generations.
    *store_id.lock().unwrap() = "new-store".into();
    follower.refresh_store().await.unwrap();
    let state = follower.state().await;
    assert_eq!(state.next_seq, high + 1);
    assert_eq!(state.store_id, "new-store");
    assert!(state.shards.is_empty());

    workers.shutdown().await;
    follower.run_cycle().await.unwrap();
    ingest_server.stop().await;
    a_server.stop().await;
    esi_server.stop().await;
    b.stop().await;
    a.stop().await;
    drop(ingest);
}

#[tokio::test]
async fn twenty_bad_peer_hashes_suspend_the_peer() {
    let a = TestStore::new().await;
    let store_id = Arc::new(Mutex::new(a.local.status().await.unwrap().store_id));
    let a_server = peer_server(a.local.clone(), store_id).await;
    let b = TestStore::new().await;
    let esi = EsiMock::new(7);
    let esi_server = Server::start(esi.router()).await;
    let ingest_temp = tempfile::tempdir().unwrap();
    let (ingest, ingest_server, workers) = ingest(&b, &esi_server.url, &ingest_temp).await;
    let follower = follower(
        &a_server.url,
        &ingest_server.url,
        ingest_temp.path().join("peer.json"),
    );
    follower
        .update_state(|state| state.next_seq = 1)
        .await
        .unwrap();

    for id in 1..=20 {
        let kill = esi.insert(id);
        a.append(id, Hash20([0xab; 20]), kill.body).await;
    }
    follower.run_cycle().await.unwrap();
    let database = ingest.database().clone();
    wait_for(|| async {
        database
            .peer_suspended("site-a", ingest.clock().now_ms())
            .await
            .unwrap()
    })
    .await;
    assert_eq!(esi.request_count(), 20);
    assert!(!b.local.has(1).await.unwrap());

    workers.shutdown().await;
    ingest_server.stop().await;
    a_server.stop().await;
    esi_server.stop().await;
    b.stop().await;
    a.stop().await;
}

#[tokio::test]
async fn live_loop_retries_and_enqueues_peer_name_in_chunks() {
    // This small deterministic test also verifies that the independent source
    // uses peer lane 3 rather than the third-party failover sources.
    let requests = Arc::new(AtomicUsize::new(0));
    let seen = requests.clone();
    let app = Router::new().route(
        "/internal/v1/enqueue",
        post(move |Json(value): Json<serde_json::Value>| {
            let seen = seen.clone();
            async move {
                assert_eq!(value["source"], "peer");
                assert_eq!(value["peer"], "site-a");
                seen.fetch_add(value["items"].as_array().unwrap().len(), Ordering::SeqCst);
                Json(json!({"queued": 0, "known": 0, "pending": 0}))
            }
        }),
    );
    let ingest = Server::start(app).await;
    let a = TestStore::new().await;
    let store_id = Arc::new(Mutex::new(a.local.status().await.unwrap().store_id));
    let a_server = peer_server(a.local.clone(), store_id).await;
    let follower = follower(
        &a_server.url,
        &ingest.url,
        tempfile::tempdir().unwrap().path().join("peer.json"),
    );
    follower
        .update_state(|state| state.next_seq = 1)
        .await
        .unwrap();
    for id in 1..=501 {
        let hash = Hash20::from_hex(&format!("{id:040x}")).unwrap();
        a.append(id, hash, format!("{{\"killmail_id\":{id}}}").into_bytes())
            .await;
    }
    follower.run_cycle().await.unwrap();
    assert_eq!(requests.load(Ordering::SeqCst), 501);
    ingest.stop().await;
    a_server.stop().await;
    a.stop().await;
}
