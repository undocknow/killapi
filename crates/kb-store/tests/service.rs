use bytes::{Bytes, BytesMut};
use kb_core::http::{Client, ErrorBody, InternalAuth, Listeners, serve_all};
use kb_core::ids::Hash20;
use kb_core::store::{Record, RemoteStore, StoreView, encode_append_frame};
use kb_store::service::{WriterHandle, router};
use kb_store::{Config, Store};
use serde_json::Value;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const FMT: &str = "esi-killmail;;everef";

fn test_config(temp: &tempfile::TempDir) -> Config {
    Config {
        data_dir: temp.path().join("data"),
        packs_dir: Some(temp.path().join("packs")),
        events_dir: Some(temp.path().join("events")),
        journal_dir: Some(temp.path().join("journal")),
        listen: Listeners(vec![
            format!("unix:{}", temp.path().join("store.sock").display())
                .parse()
                .unwrap(),
        ]),
        metrics_listen: free_address(),
        min_free_bytes: 0,
        group_commit_ms: 20,
        ..Config::default()
    }
}

fn free_address() -> std::net::SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

fn frame(id: u32, tag: u8, body: &[u8]) -> Bytes {
    encode_append_frame(
        &Record::new(id, Hash20([tag; 20]), 1, Bytes::copy_from_slice(body)),
        FMT,
    )
    .unwrap()
}

fn append_batch(start: u32, count: usize, body_size: usize) -> Bytes {
    let body = vec![7; body_size];
    let mut bytes = BytesMut::new();
    for id in start..start + count as u32 {
        bytes.extend_from_slice(&frame(id, 1, &body));
    }
    bytes.freeze()
}

async fn append(client: &Client, values: Bytes) -> reqwest::Response {
    let response = client
        .post("/internal/v1/append")
        .body(values)
        .send()
        .await
        .unwrap();
    response
}

async fn wait_ready(client: &Client) {
    for _ in 0..100 {
        if let Ok(response) = client.get("/internal/v1/state").send().await {
            if response.status().is_success() {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("in-process store did not become ready");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_store_routes_and_append_validation() {
    let temp = tempfile::tempdir().unwrap();
    let mut config = test_config(&temp);
    let store = Store::open(config.clone()).unwrap();
    let (writer, writer_task) = WriterHandle::start(store);
    let app = router(writer.clone(), InternalAuth { token: None }, 0);
    let listeners = config.listen.clone();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        serve_all(&listeners, app, async {
            let _ = stop_rx.await;
        })
        .await
        .unwrap();
    });
    let base = format!("unix:{}", temp.path().join("store.sock").display());
    let client = Client::new(&base).unwrap();
    wait_ready(&client).await;

    let mut invalid = BytesMut::new();
    let mut zero_id = frame(55, 1, b"zero").to_vec();
    zero_id[..4].copy_from_slice(&0_u32.to_le_bytes());
    invalid.extend_from_slice(&zero_id);
    invalid.extend_from_slice(
        &encode_append_frame(
            &Record::new(56, Hash20([2; 20]), 1, Bytes::from_static(b"fmt")),
            "bad",
        )
        .unwrap(),
    );
    invalid.extend_from_slice(&frame(57, 3, &vec![7; 16 * 1024 * 1024 + 1]));
    let response = append(&client, invalid.freeze()).await;
    assert_eq!(response.status(), 200);
    let body: Value = response.json().await.unwrap();
    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0]["reason"], "id_out_of_range");
    assert_eq!(results[1]["reason"], "bad_fmt");
    assert_eq!(results[2]["reason"], "body_too_large");

    let mut bytes = BytesMut::new();
    bytes.extend_from_slice(&frame(0x30001, 1, b"one"));
    bytes.extend_from_slice(&frame(0x30101, 2, b"two"));
    let response = append(&client, bytes.freeze()).await;
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["results"][0]["seq"], 1);
    assert_eq!(body["results"][1]["seq"], 2);

    let remote = RemoteStore::new(&base).unwrap();
    assert!(remote.has(0x30001).await.unwrap());
    assert!(!remote.has(0x30002).await.unwrap());
    let first = remote.get(0x30001).await.unwrap().unwrap();
    assert_eq!(first.body, Bytes::from_static(b"one"));
    assert_eq!(first.hash, Hash20([1; 20]));
    assert_eq!(remote.get(0x30002).await.unwrap(), None);
    let batch = remote
        .get_many(&[0x30101, 0x30002, 0x30001, 0x30101])
        .await
        .unwrap();
    assert_eq!(batch.len(), 4);
    assert_eq!(batch[0].as_ref().unwrap().id.0, 0x30101);
    assert_eq!(batch[1], None);
    assert_eq!(batch[2].as_ref().unwrap().id.0, 0x30001);
    assert_eq!(batch[3].as_ref().unwrap().id.0, 0x30101);
    assert_eq!(remote.high_seq().await.unwrap(), 2);
    assert_eq!(remote.events_after(0, 1).await.unwrap().len(), 1);
    assert_eq!(remote.events_after(1, 10).await.unwrap().len(), 1);
    assert_eq!(remote.iter_pack(3).await.unwrap().len(), 2);
    assert_eq!(remote.iter_unsealed().await.unwrap().len(), 2);
    assert!(remote.state().await.unwrap().formats.len() >= 2);

    let mut replay = BytesMut::new();
    replay.extend_from_slice(&frame(0x30001, 1, b"new body ignored"));
    replay.extend_from_slice(&frame(0x30001, 8, b"conflict"));
    let body: Value = append(&client, replay.freeze()).await.json().await.unwrap();
    assert_eq!(body["results"][0]["status"], "duplicate");
    assert_eq!(body["results"][1]["status"], "conflict");
    assert_eq!(
        remote.get(0x30001).await.unwrap().unwrap().body,
        Bytes::from_static(b"one")
    );

    let mut too_many = BytesMut::new();
    for _ in 0..1001 {
        too_many.extend_from_slice(&frame(0x30001, 1, b""));
    }
    let response = append(&client, too_many.freeze()).await;
    assert_eq!(response.status(), 400);
    assert_eq!(
        response.json::<ErrorBody>().await.unwrap().error,
        "bad_request"
    );

    writer.seal_now().await.unwrap();
    assert_eq!(
        remote.get(0x30001).await.unwrap().unwrap().body,
        Bytes::from_static(b"one")
    );
    assert_eq!(remote.iter_pack(3).await.unwrap().len(), 2);
    assert!(remote.iter_unsealed().await.unwrap().is_empty());
    assert_eq!(remote.high_seq().await.unwrap(), 2);
    let cached_records = remote.state().await.unwrap().records;
    let response = append(&client, frame(0x30202, 1, b"cached state")).await;
    assert_eq!(response.status(), 200);
    assert_eq!(remote.state().await.unwrap().records, cached_records);

    writer.shutdown().await.unwrap();
    stop_tx.send(()).unwrap();
    server.await.unwrap();
    writer_task.await.unwrap();
    config.min_free_bytes = u64::MAX;
    drop(config);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn append_commits_empty_queue_without_waiting_for_full_group() {
    let temp = tempfile::tempdir().unwrap();
    let mut config = test_config(&temp);
    config.group_commit_ms = 1_000;
    let store = Store::open(config.clone()).unwrap();
    let (writer, writer_task) = WriterHandle::start(store);
    let app = router(writer.clone(), InternalAuth { token: None }, 0);
    let listeners = config.listen.clone();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        serve_all(&listeners, app, async {
            let _ = stop_rx.await;
        })
        .await
        .unwrap();
    });
    let base = format!("unix:{}", temp.path().join("store.sock").display());
    let client = Client::new(&base).unwrap();
    wait_ready(&client).await;

    for (start, count) in [(0x40001, 32), (0x50001, 1_000)] {
        let started = Instant::now();
        let response = append(&client, append_batch(start, count, 8 * 1024)).await;
        assert!(response.status().is_success());
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["results"].as_array().unwrap().len(), count);
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "{count}-frame append waited for the empty group queue: {:?}",
            started.elapsed()
        );
    }

    writer.shutdown().await.unwrap();
    stop_tx.send(()).unwrap();
    server.await.unwrap();
    writer_task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_continue_while_background_seal_builds() {
    let temp = tempfile::tempdir().unwrap();
    let config = test_config(&temp);
    let store = Store::open(config.clone()).unwrap();
    let (writer, writer_task) = WriterHandle::start(store);
    let app = router(writer.clone(), InternalAuth { token: None }, 0);
    let listeners = config.listen.clone();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        serve_all(&listeners, app, async {
            let _ = stop_rx.await;
        })
        .await
        .unwrap();
    });
    let base = format!("unix:{}", temp.path().join("store.sock").display());
    let client = Client::new(&base).unwrap();
    wait_ready(&client).await;

    let response = append(&client, append_batch(0x70001, 1_000, 8 * 1024)).await;
    assert!(response.status().is_success());
    response.bytes().await.unwrap();
    let seal = tokio::spawn({
        let writer = writer.clone();
        async move { writer.seal_now().await }
    });
    tokio::task::yield_now().await;
    let response = append(&client, append_batch(0x71001, 256, 8 * 1024)).await;
    assert!(response.status().is_success());
    response.bytes().await.unwrap();
    seal.await.unwrap().unwrap();

    let remote = RemoteStore::new(&base).unwrap();
    assert!(remote.has(0x70001).await.unwrap());
    assert!(remote.has(0x71001).await.unwrap());
    writer.shutdown().await.unwrap();
    stop_tx.send(()).unwrap();
    server.await.unwrap();
    writer_task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn state_and_events_remain_available_during_appends() {
    let temp = tempfile::tempdir().unwrap();
    let config = test_config(&temp);
    let store = Store::open(config.clone()).unwrap();
    let (writer, writer_task) = WriterHandle::start(store);
    let app = router(writer.clone(), InternalAuth { token: None }, 0);
    let listeners = config.listen.clone();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        serve_all(&listeners, app, async {
            let _ = stop_rx.await;
        })
        .await
        .unwrap();
    });
    let base = format!("unix:{}", temp.path().join("store.sock").display());
    let client = Client::new(&base).unwrap();
    wait_ready(&client).await;

    let writer_client = client.clone();
    let appends = tokio::spawn(async move {
        for batch in 0..16_u32 {
            let response = append(
                &writer_client,
                append_batch(0x60001 + batch * 256, 256, 8 * 1024),
            )
            .await;
            assert!(response.status().is_success());
            response.bytes().await.unwrap();
        }
    });
    for _ in 0..16 {
        let response = client.get("/internal/v1/state").send().await.unwrap();
        assert!(response.status().is_success());
        response.bytes().await.unwrap();
        let response = client
            .get("/internal/v1/events?after_seq=0&limit=1")
            .send()
            .await
            .unwrap();
        assert!(response.status().is_success());
        response.bytes().await.unwrap();
    }
    appends.await.unwrap();

    writer.shutdown().await.unwrap();
    stop_tx.send(()).unwrap();
    server.await.unwrap();
    writer_task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disk_fence_is_json_503() {
    let temp = tempfile::tempdir().unwrap();
    let config = test_config(&temp);
    let store = Store::open(config.clone()).unwrap();
    let (writer, writer_task) = WriterHandle::start(store);
    let app = router(writer.clone(), InternalAuth { token: None }, u64::MAX);
    let listeners = config.listen.clone();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        serve_all(&listeners, app, async {
            let _ = stop_rx.await;
        })
        .await
        .unwrap();
    });
    let client = Client::new(&format!(
        "unix:{}",
        temp.path().join("store.sock").display()
    ))
    .unwrap();
    wait_ready(&client).await;
    let response = append(&client, frame(0x30001, 1, b"one")).await;
    assert_eq!(response.status(), 503);
    assert_eq!(response.headers()[reqwest::header::RETRY_AFTER], "60");
    assert_eq!(
        response.json::<ErrorBody>().await.unwrap().error,
        "unavailable"
    );
    writer.shutdown().await.unwrap();
    stop_tx.send(()).unwrap();
    server.await.unwrap();
    writer_task.await.unwrap();
}

struct TestServer {
    child: Child,
    socket: PathBuf,
    tcp: std::net::SocketAddr,
    config: PathBuf,
}

impl TestServer {
    fn start(temp: &tempfile::TempDir, config: &Config) -> Self {
        let config_path = temp.path().join("store.toml");
        std::fs::write(&config_path, toml::to_string(config).unwrap()).unwrap();
        let socket = temp.path().join("store.sock");
        let tcp = free_address();
        let mut listeners = config.listen.0.clone();
        listeners.push(format!("tcp:{tcp}").parse().unwrap());
        let mut config = config.clone();
        config.listen = Listeners(listeners);
        std::fs::write(&config_path, toml::to_string(&config).unwrap()).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_kb-store"))
            .arg("--config")
            .arg(&config_path)
            .arg("serve")
            .env("KB_INTERNAL_TOKEN", "test-token")
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let mut server = Self {
            child,
            socket,
            tcp,
            config: config_path,
        };
        server.wait_ready();
        server
    }

    fn wait_ready(&mut self) {
        let client = Client::new(&format!("unix:{}", self.socket.display())).unwrap();
        let runtime = tokio::runtime::Handle::current();
        tokio::task::block_in_place(|| {
            runtime.block_on(async {
                for _ in 0..100 {
                    if let Ok(response) = client.get("/internal/v1/state").send().await {
                        if response.status().is_success() {
                            return;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                panic!("store server did not become ready");
            })
        });
    }

    fn restart(&mut self) {
        self.stop();
        self.child = Command::new(env!("CARGO_BIN_EXE_kb-store"))
            .arg("--config")
            .arg(&self.config)
            .arg("serve")
            .env("KB_INTERNAL_TOKEN", "test-token")
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        self.wait_ready();
    }

    fn stop(&mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subprocess_lock_tcp_auth_and_crash_recovery() {
    let temp = tempfile::tempdir().unwrap();
    let config = test_config(&temp);
    let mut server = TestServer::start(&temp, &config);

    let denied = reqwest::Client::new()
        .get(format!("http://{}/internal/v1/state", server.tcp))
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), 401);
    assert_eq!(
        denied.json::<ErrorBody>().await.unwrap().error,
        "unauthorized"
    );
    let allowed = reqwest::Client::new()
        .get(format!("http://{}/internal/v1/state", server.tcp))
        .bearer_auth("test-token")
        .send()
        .await
        .unwrap();
    assert_eq!(allowed.status(), 200);

    let locked = Command::new(env!("CARGO_BIN_EXE_kb-store"))
        .arg("--config")
        .arg(&server.config)
        .arg("seal-now")
        .env("KB_INTERNAL_TOKEN", "test-token")
        .output()
        .unwrap();
    assert_eq!(
        locked.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&locked.stderr)
    );

    let base = format!("unix:{}", server.socket.display());
    let client = Client::new(&base).unwrap();
    let acked: Value = append(&client, frame(0x40001, 7, &vec![9; 1024 * 1024]))
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(acked["results"][0]["status"], "stored");
    let acked_seq = acked["results"][0]["seq"].as_u64().unwrap();

    let second_client = client.clone();
    let second = tokio::spawn(async move {
        let response = second_client
            .post("/internal/v1/append")
            .body(frame(0x40002, 8, &vec![8; 8 * 1024 * 1024]))
            .send()
            .await
            .ok()?;
        response.json::<Value>().await.ok()
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    server.child.kill().unwrap();
    server.child.wait().unwrap();
    let second = second.await.unwrap();
    server.restart();

    let remote = RemoteStore::new(&base).unwrap();
    let first = remote
        .get(0x40001)
        .await
        .unwrap()
        .expect("acknowledged record survives kill -9");
    assert_eq!(first.body.len(), 1024 * 1024);
    assert_eq!(first.hash, Hash20([7; 20]));
    assert_eq!(remote.events_after(0, 10).await.unwrap()[0].seq, acked_seq);
    if let Some(response) = second {
        assert_eq!(response["results"][0]["status"], "stored");
        let second_record = remote
            .get(0x40002)
            .await
            .unwrap()
            .expect("second acknowledgement survives");
        assert_eq!(second_record.body.len(), 8 * 1024 * 1024);
    }
    if let Some(second_record) = remote.get(0x40002).await.unwrap() {
        assert_eq!(second_record.body, Bytes::from(vec![8; 8 * 1024 * 1024]));
    }
    let events = remote.events_after(0, 10).await.unwrap();
    assert!(events.windows(2).all(|pair| pair[0].seq + 1 == pair[1].seq));
    server.stop();
    let verified = Command::new(env!("CARGO_BIN_EXE_kb-store"))
        .arg("--config")
        .arg(&server.config)
        .arg("verify")
        .output()
        .unwrap();
    assert!(
        verified.status.success(),
        "{} {}",
        String::from_utf8_lossy(&verified.stdout),
        String::from_utf8_lossy(&verified.stderr)
    );
    let report: Value = serde_json::from_slice(&verified.stdout).unwrap();
    assert_eq!(report["ok"], true);
}
