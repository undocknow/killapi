use axum::Router;
use axum::body::Body;
use axum::http::{HeaderValue, Request, StatusCode, header};
use axum::response::Response;
use base64::Engine as _;
use bytes::Bytes;
use http_body_util::BodyExt as _;
use kb_api::router;
use kb_core::ids::Hash20;
use kb_core::store::{IoPool, LocalStore, Reader, ReaderOpts};
use kb_store::{Config as StoreConfig, ParsedFrame, Store};
use serde_json::{Value, json};
use std::sync::Arc;
use tempfile::TempDir;
use tower::ServiceExt as _;

const FMT: &str = "esi-killmail;2020-01-01;esi";

struct Fixture {
    _temp: TempDir,
    store: Store,
    local: Arc<LocalStore>,
}

impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let config = StoreConfig {
            data_dir: temp.path().join("data"),
            min_free_bytes: 0,
            ..StoreConfig::default()
        };
        let store = Store::open(config).unwrap();
        let pool = Arc::new(IoPool::new(2, 16).unwrap());
        let local = Arc::new(LocalStore::new(store.reader().clone(), pool));
        Self {
            _temp: temp,
            store,
            local,
        }
    }

    fn app(&self) -> Router {
        router(self.local.clone(), 500)
    }
}

fn append_many(store: &mut Store, records: impl IntoIterator<Item = (u32, u8, Bytes)>) {
    let frames = records
        .into_iter()
        .map(|(id, tag, body)| ParsedFrame {
            id,
            fmt_key: FMT.into(),
            hash: Hash20([tag; 20]),
            body,
            invalid: None,
        })
        .collect();
    let results = store.append_batch(vec![frames]).unwrap().remove(0);
    assert!(results.iter().all(|result| result.status == "stored"));
}

async fn call(app: &Router, request: Request<Body>) -> Response {
    app.clone().oneshot(request).await.unwrap()
}

fn request(method: &str, uri: &str) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(uri)
        .body(Body::empty())
        .unwrap()
}

async fn body(response: Response) -> Bytes {
    response.into_body().collect().await.unwrap().to_bytes()
}

#[tokio::test]
async fn get_hash_conditional_head_cors_and_error_matrix() {
    let mut fixture = Fixture::new();
    let id = 0x10001;
    let raw = Bytes::from_static(br#"{"killmail_id":65537,"value":5.0}"#);
    append_many(&mut fixture.store, [(id, 0xab, raw.clone())]);
    let app = fixture.app();
    let hash = Hash20([0xab; 20]).to_hex();

    let response = call(
        &app,
        Request::builder()
            .uri(format!("/v1/killmails/{id}"))
            .header(header::ORIGIN, "https://client.example")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    assert_eq!(response.headers()["x-killmail-hash"], hash.as_str());
    assert_eq!(
        response.headers()["x-killmail-format"],
        "esi-killmail; compat=2020-01-01; origin=esi"
    );
    assert_eq!(response.headers()[header::ETAG], format!("\"{hash}\""));
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        "public, max-age=31536000, immutable"
    );
    assert_eq!(response.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN], "*");
    assert_eq!(body(response).await, raw);

    let response = call(
        &app,
        Request::builder()
            .uri(format!("/v1/killmails/{id}"))
            .header(header::IF_NONE_MATCH, format!("\"{hash}\""))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(response.headers()[header::ETAG], format!("\"{hash}\""));
    assert!(body(response).await.is_empty());

    let upper = hash.to_uppercase();
    let response = call(&app, request("GET", &format!("/v1/killmails/{id}/{upper}"))).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(body(response).await, raw);

    let wrong = Hash20([0xac; 20]).to_hex();
    let response = call(&app, request("GET", &format!("/v1/killmails/{id}/{wrong}"))).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        "public, max-age=15"
    );
    let error: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(error["error"], "not_found");

    let response = call(
        &app,
        request("GET", &format!("/v1/killmails/{id}/not-a-hash")),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(error["error"], "bad_request");

    let response = call(&app, request("GET", &format!("/v1/killmails/{id}/hash"))).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CONTENT_TYPE], "text/plain");
    assert_eq!(response.headers()["x-killmail-hash"], hash.as_str());
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        "public, max-age=31536000, immutable"
    );
    assert_eq!(body(response).await, hash.as_bytes());

    let response = call(
        &app,
        Request::builder()
            .uri(format!("/v1/killmails/{id}/hash"))
            .header(header::IF_NONE_MATCH, format!("\"{hash}\""))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
    assert!(body(response).await.is_empty());

    for uri in [
        "/v1/killmails/0".to_owned(),
        "/v1/killmails/abc".to_owned(),
        "/v1/killmails/4294967296".to_owned(),
    ] {
        let response = call(&app, request("GET", &uri)).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{uri}");
        let error: Value = serde_json::from_slice(&body(response).await).unwrap();
        assert_eq!(error["error"], "bad_request");
    }

    let response = call(&app, request("GET", "/v1/killmails/999")).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        "public, max-age=15"
    );
    let error: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(error["error"], "not_found");

    for uri in [
        format!("/v1/killmails/{id}"),
        format!("/v1/killmails/{id}/{hash}"),
        format!("/v1/killmails/{id}/hash"),
    ] {
        let response = call(&app, request("HEAD", &uri)).await;
        assert_eq!(response.status(), StatusCode::OK, "{uri}");
        assert_eq!(response.headers()["x-killmail-hash"], hash.as_str());
        assert!(body(response).await.is_empty(), "{uri}");
    }

    let response = call(
        &app,
        Request::builder()
            .method("OPTIONS")
            .uri(format!("/v1/killmails/{id}"))
            .header(header::ORIGIN, "https://client.example")
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "GET")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN),
        Some(&HeaderValue::from_static("*")),
        "{:?}",
        response.headers()
    );
    assert!(
        response.headers()[header::ACCESS_CONTROL_ALLOW_METHODS]
            .to_str()
            .unwrap()
            .contains("*")
    );
}

#[tokio::test]
async fn status_reports_store_metadata_and_sealing_progress() {
    let mut fixture = Fixture::new();
    let app = fixture.app();

    let response = call(&app, request("GET", "/v1/status")).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        "public, max-age=5"
    );
    let empty: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(empty["records"], 0);
    assert_eq!(empty["max_id"], 0);
    assert_eq!(empty["high_seq"], 0);
    assert_eq!(empty["sealed_seq"], 0);
    assert_eq!(empty["newest_ingested_at"], 0);
    assert_eq!(empty["lag_seconds"], 0);
    assert!(empty["store_id"].as_str().is_some_and(|id| !id.is_empty()));
    assert_eq!(empty["formats"][0]["media_type"], "application/json");

    let id = 0x20042;
    append_many(
        &mut fixture.store,
        [(id, 7, Bytes::from_static(br#"{"killmail_id":131138}"#))],
    );
    let expected = fixture.store.reader().get(id).unwrap().unwrap();
    let manifest = fixture
        .store
        .reader()
        .try_snapshot()
        .unwrap()
        .manifest()
        .clone();
    let response = call(&app, request("GET", "/v1/status")).await;
    let status: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(status["store_id"], manifest.store_id);
    assert_eq!(status["manifest_version"], manifest.version);
    assert_eq!(status["records"], 1);
    assert_eq!(status["max_id"], id);
    assert_eq!(status["high_seq"], 1);
    assert_eq!(status["sealed_seq"], 0);
    assert_eq!(status["newest_ingested_at"], expected.ingested_at);
    assert!(status["lag_seconds"].as_u64().unwrap() <= 5);
    assert_eq!(status["formats"][0]["family"], "esi-killmail");

    fixture.store.seal_now().unwrap();
    let response = call(&app, request("GET", "/v1/status")).await;
    let status: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(status["records"], 1);
    assert_eq!(status["high_seq"], 1);
    assert_eq!(status["sealed_seq"], 1);
    assert_eq!(status["max_id"], id);
}

#[tokio::test]
async fn status_tracks_bulk_appends_without_rescanning_metadata() {
    let mut fixture = Fixture::new();
    let app = fixture.app();
    append_many(
        &mut fixture.store,
        (1..=1_000).map(|id| (id, 1, Bytes::from_static(b"body"))),
    );
    let response = call(&app, request("GET", "/v1/status")).await;
    let first: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(first["records"], 1_000);
    assert_eq!(first["max_id"], 1_000);
    assert_eq!(first["high_seq"], 1_000);
    let expected = fixture.store.reader().get(1_000).unwrap().unwrap();
    assert_eq!(first["newest_ingested_at"], expected.ingested_at);

    append_many(
        &mut fixture.store,
        (1_001..=2_000).map(|id| (id, 1, Bytes::from_static(b"body"))),
    );
    let response = call(&app, request("GET", "/v1/status")).await;
    let second: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(second["records"], 2_000);
    assert_eq!(second["max_id"], 2_000);
    assert_eq!(second["high_seq"], 2_000);
    let expected = fixture.store.reader().get(2_000).unwrap().unwrap();
    assert_eq!(second["newest_ingested_at"], expected.ingested_at);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batch_of_500_ids_spans_three_packs_and_loads_each_block_once() {
    let mut fixture = Fixture::new();
    let mut ids = Vec::with_capacity(500);
    let records = (0..500_u32)
        .map(|n| {
            let pack = 1 + n % 3;
            let slot = (n / 3) % 8;
            let low = n / 24;
            let id = (pack << 16) | (slot << 8) | low;
            ids.push(id);
            (
                id,
                (n % 251 + 1) as u8,
                Bytes::from(format!("{{\"killmail_id\":{id},\"sequence\":{n}}}")),
            )
        })
        .collect::<Vec<_>>();
    append_many(&mut fixture.store, records);
    fixture.store.seal_now().unwrap();
    let misses_before = fixture.store.reader().block_cache_misses();
    let app = fixture.app();

    let response = call(
        &app,
        Request::builder()
            .method("POST")
            .uri("/v1/killmails/batch")
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ORIGIN, "https://client.example")
            .body(Body::from(
                serde_json::to_vec(&json!({"ids": ids})).unwrap(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "application/x-ndjson"
    );
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    assert_eq!(
        response.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN),
        Some(&HeaderValue::from_static("*"))
    );
    let bytes = body(response).await;
    assert!(bytes.ends_with(b"\n"));
    let text = std::str::from_utf8(&bytes).unwrap();
    let lines = text.lines().collect::<Vec<_>>();
    assert_eq!(lines.len(), 500);
    let mut returned_ids = Vec::with_capacity(500);
    for line in lines {
        let value: Value = serde_json::from_str(line).unwrap();
        returned_ids.push(value["killmail_id"].as_u64().unwrap() as u32);
        assert_eq!(value["format"], FMT);
        assert!(value.get("killmail").is_some());
        assert!(value.get("killmail_b64").is_none());
    }
    ids.sort_unstable();
    assert_eq!(returned_ids, ids);
    assert_eq!(
        fixture.store.reader().block_cache_misses() - misses_before,
        24,
        "three packs times eight slots should decode 24 blocks, not 500"
    );
}

#[tokio::test]
async fn batch_preserves_raw_json_and_base64_encodes_edge_bodies() {
    let mut fixture = Fixture::new();
    let bodies = vec![
        (
            0x40001,
            1,
            Bytes::from_static(br#"{"killmail_id":262145,"n":5.0}"#),
        ),
        (
            0x40002,
            2,
            Bytes::from_static(b"{\n\"killmail_id\":262146}"),
        ),
        (0x40003, 3, Bytes::from_static(b"not-json")),
        (0x40004, 4, Bytes::from_static(b"[1, 2, 3]")),
        (0x40005, 5, Bytes::from_static(br#"{"s":"\n"}"#)),
        (0x40006, 6, Bytes::new()),
        (0x40007, 7, Bytes::from_static(b"{\"x\":1}\n")),
        (0x40008, 8, Bytes::from_static(&[0xff, 0x00, 0x0a])),
    ];
    append_many(
        &mut fixture.store,
        bodies
            .iter()
            .map(|(id, tag, body)| (*id, *tag, body.clone())),
    );
    let app = fixture.app();
    let mut requested = bodies.iter().map(|entry| entry.0).collect::<Vec<_>>();
    requested.reverse();
    requested.push(0x4ffff);
    requested.push(0x40001);

    let response = call(
        &app,
        Request::builder()
            .method("POST")
            .uri("/v1/killmails/batch")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                serde_json::to_vec(&json!({"ids": requested})).unwrap(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = body(response).await;
    let text = std::str::from_utf8(&bytes).unwrap();
    let lines = text.lines().collect::<Vec<_>>();
    assert_eq!(
        lines.len(),
        bodies.len(),
        "missing ids are omitted and duplicates coalesce"
    );
    for ((id, _, expected), line) in bodies.iter().zip(lines) {
        let value: Value = serde_json::from_str(line).unwrap();
        assert_eq!(value["killmail_id"], *id);
        let raw_json = !expected.contains(&b'\n')
            && serde_json::from_slice::<serde::de::IgnoredAny>(expected).is_ok();
        if raw_json {
            assert!(value.get("killmail_b64").is_none());
            let start = line.find("\"killmail\":").unwrap() + "\"killmail\":".len();
            assert_eq!(&line.as_bytes()[start..line.len() - 1], expected.as_ref());
        } else {
            assert!(value.get("killmail").is_none());
            let encoded = value["killmail_b64"].as_str().unwrap();
            assert_eq!(
                base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .unwrap()
                    .as_slice(),
                expected.as_ref()
            );
        }
    }

    let response = call(
        &app,
        Request::builder()
            .method("POST")
            .uri("/v1/killmails/batch")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{\"ids\":[0]}"))
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(error["error"], "bad_request");

    let response = call(
        &app,
        Request::builder()
            .method("POST")
            .uri("/v1/killmails/batch")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{bad"))
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(error["error"], "bad_request");

    let response = call(
        &app,
        Request::builder()
            .method("POST")
            .uri("/v1/killmails/batch")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{\"ids\":[]}"))
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(body(response).await.is_empty());

    let limited = router(fixture.local.clone(), 2);
    let response = call(
        &limited,
        Request::builder()
            .method("POST")
            .uri("/v1/killmails/batch")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{\"ids\":[1,2,3]}"))
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(error["error"], "bad_request");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_bounded_io_queue_returns_json_503_with_retry_after() {
    let mut fixture = Fixture::new();
    let id = 0x50001;
    append_many(
        &mut fixture.store,
        [(id, 9, Bytes::from_static(br#"{"killmail_id":327681}"#))],
    );
    fixture.store.seal_now().unwrap();

    // A fresh reader makes the GET a guaranteed cache miss and therefore an I/O-pool job.
    let reader = Arc::new(
        Reader::open(&fixture.store.reader().paths().root, ReaderOpts::default()).unwrap(),
    );
    let pool = Arc::new(IoPool::new(1, 1).unwrap());
    let local = Arc::new(LocalStore::new(reader, pool.clone()));
    let app = router(local, 500);

    let (started_tx, mut started_rx) = tokio::sync::mpsc::channel(1);
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let first_pool = pool.clone();
    let first = tokio::spawn(async move {
        first_pool
            .run(move || {
                started_tx.try_send(()).unwrap();
                release_rx.recv().unwrap();
                Ok(())
            })
            .await
    });
    started_rx.recv().await.unwrap();
    let second_pool = pool.clone();
    let second = tokio::spawn(async move { second_pool.run(|| Ok(())).await });
    while pool.queued() == 0 {
        tokio::task::yield_now().await;
    }

    let response = call(&app, request("GET", &format!("/v1/killmails/{id}"))).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()[header::RETRY_AFTER], "1");
    let error: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(error["error"], "unavailable");

    release_tx.send(()).unwrap();
    first.await.unwrap().unwrap();
    second.await.unwrap().unwrap();
}
