use arrow_array::{Array, FixedSizeBinaryArray, TimestampSecondArray, UInt16Array, UInt32Array};
use arrow_schema::{DataType, TimeUnit};
use async_trait::async_trait;
use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode, header},
    response::Response,
};
use bytes::Bytes;
use http_body_util::BodyExt as _;
use kb_api::router_with_dump;
use kb_core::{
    ids::Hash20,
    store::{Event, FormatInfo, IoPool, LocalStore, Record, RemoteState, StoreError, StoreView},
};
use kb_store::{Config as StoreConfig, ParsedFrame, Store};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tempfile::TempDir;
use tower::ServiceExt as _;

const FMT: &str = "esi-killmail;2020-01-01;esi";

struct Fixture {
    _temp: TempDir,
    store: Store,
    local: Arc<LocalStore>,
    dump_dir: PathBuf,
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
        let dump_dir = temp.path().join("dump");
        Self {
            _temp: temp,
            store,
            local,
            dump_dir,
        }
    }

    fn app(&self) -> Router {
        router_with_dump(self.local.clone(), 500, self.dump_dir.clone(), 1)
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

fn valid_body(id: u32) -> Bytes {
    Bytes::from(format!(
        "{{\"killmail_id\":{id},\"killmail_time\":\"2024-06-01T00:00:00Z\",\"solar_system_id\":30000142,\"victim\":{{\"ship_type_id\":587}}}}"
    ))
}

fn request(uri: &str) -> Request<Body> {
    Request::builder()
        .method("GET")
        .uri(uri)
        .body(Body::empty())
        .unwrap()
}

async fn call(app: &Router, request: Request<Body>) -> Response {
    app.clone().oneshot(request).await.unwrap()
}

async fn body(response: Response) -> Bytes {
    response.into_body().collect().await.unwrap().to_bytes()
}

#[tokio::test]
async fn dump_lists_sealed_packs_and_writes_expected_parquet() {
    let mut fixture = Fixture::new();
    let first = 0x10001;
    let second = 0x10002;
    append_many(
        &mut fixture.store,
        [
            (first, 0x11, valid_body(first)),
            (
                second,
                0x22,
                Bytes::from(format!("{{\"killmail_id\":{second}}}")),
            ),
        ],
    );
    let app = fixture.app();

    let response = call(&app, request("/v1/dump/manifest.json")).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        "public, max-age=60"
    );
    let manifest: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert!(manifest["shards"].as_array().unwrap().is_empty());
    assert!(
        manifest["store_id"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
    );
    assert_eq!(manifest["schema"], 1);

    fixture.store.seal_now().unwrap();
    let response = call(&app, request("/v1/dump/manifest.json")).await;
    let manifest: Value = serde_json::from_slice(&body(response).await).unwrap();
    let shards = manifest["shards"].as_array().unwrap();
    assert_eq!(shards.len(), 1);
    let shard = shards[0].clone();
    assert_eq!(shard["pack"], 1);
    assert_eq!(shard["gen"], 1);
    assert_eq!(shard["records"], 2);
    assert_eq!(shard["min_id"], first);
    assert_eq!(shard["max_id"], second);
    assert_eq!(shard["url"], "/v1/dump/ids/000001.0001.parquet");
    let url = shard["url"].as_str().unwrap();

    let response = call(&app, request(url)).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "application/vnd.apache.parquet"
    );
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        "public, max-age=31536000, immutable"
    );
    let parquet_bytes = body(response).await;
    let builder = ParquetRecordBatchReaderBuilder::try_new(parquet_bytes.clone()).unwrap();
    assert_eq!(builder.metadata().num_row_groups(), 1);
    let schema = builder.schema();
    assert_eq!(schema.field(0).data_type(), &DataType::UInt32);
    assert_eq!(schema.field(1).data_type(), &DataType::FixedSizeBinary(20));
    assert_eq!(schema.field(2).data_type(), &DataType::UInt16);
    assert_eq!(
        schema.field(3).data_type(),
        &DataType::Timestamp(TimeUnit::Second, Some("UTC".into()))
    );
    assert_eq!(schema.field(4).data_type(), &DataType::UInt32);
    let batches = builder
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    let expected = fixture.local.iter_pack(1).await.unwrap();
    assert_eq!(batch.num_rows(), expected.len());
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt32Array>()
        .unwrap();
    let hashes = batch
        .column(1)
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .unwrap();
    let fmts = batch
        .column(2)
        .as_any()
        .downcast_ref::<UInt16Array>()
        .unwrap();
    let times = batch
        .column(3)
        .as_any()
        .downcast_ref::<TimestampSecondArray>()
        .unwrap();
    let systems = batch
        .column(4)
        .as_any()
        .downcast_ref::<UInt32Array>()
        .unwrap();
    for (index, record) in expected.iter().enumerate() {
        assert_eq!(ids.value(index), record.id.0);
        assert_eq!(hashes.value(index), record.hash.0);
        assert_eq!(fmts.value(index), record.fmt);
    }
    assert_eq!(times.value(0), 1_717_200_000);
    assert_eq!(systems.value(0), 30_000_142);
    assert!(times.is_null(1));
    assert!(systems.is_null(1));

    let response = call(&app, request("/v1/dump/manifest.json")).await;
    let manifest: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(manifest["shards"][0]["bytes"], parquet_bytes.len() as u64);

    append_many(&mut fixture.store, [(0x10003, 0x33, valid_body(0x10003))]);
    fixture.store.seal_now().unwrap();
    let response = call(&app, request(url)).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[derive(Clone)]
struct CountingStore {
    inner: Arc<LocalStore>,
    iter_pack_calls: Arc<AtomicUsize>,
}

#[async_trait]
impl StoreView for CountingStore {
    async fn has(&self, id: u32) -> Result<bool, StoreError> {
        self.inner.has(id).await
    }

    async fn get(&self, id: u32) -> Result<Option<Record>, StoreError> {
        self.inner.get(id).await
    }

    async fn events_after(&self, seq: u64, limit: usize) -> Result<Vec<Event>, StoreError> {
        self.inner.events_after(seq, limit).await
    }

    async fn high_seq(&self) -> Result<u64, StoreError> {
        self.inner.high_seq().await
    }

    async fn status(&self) -> Result<RemoteState, StoreError> {
        self.inner.status().await
    }

    async fn format(&self, id: u16) -> Result<Option<FormatInfo>, StoreError> {
        self.inner.format(id).await
    }

    async fn iter_pack(&self, pack_no: u32) -> Result<Vec<Record>, StoreError> {
        self.iter_pack_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.iter_pack(pack_no).await
    }

    async fn iter_unsealed(&self) -> Result<Vec<Record>, StoreError> {
        self.inner.iter_unsealed().await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_first_requests_generate_a_shard_once() {
    let mut fixture = Fixture::new();
    let id = 0x20001;
    append_many(&mut fixture.store, [(id, 0x44, valid_body(id))]);
    fixture.store.seal_now().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let store = Arc::new(CountingStore {
        inner: fixture.local.clone(),
        iter_pack_calls: calls.clone(),
    });
    let app = router_with_dump(store, 500, fixture.dump_dir.clone(), 2);

    let mut handles = Vec::new();
    for _ in 0..12 {
        let app = app.clone();
        handles.push(tokio::spawn(async move {
            call(&app, request("/v1/dump/ids/000002.0001.parquet")).await
        }));
    }
    for handle in handles {
        let response = handle.await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CACHE_CONTROL],
            "public, max-age=31536000, immutable"
        );
        assert!(!body(response).await.is_empty());
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn dump_manifest_is_empty_for_empty_store() {
    let fixture = Fixture::new();
    let app = fixture.app();
    let response = call(&app, request("/v1/dump/manifest.json")).await;
    assert_eq!(response.status(), StatusCode::OK);
    let value: Value = serde_json::from_slice(&body(response).await).unwrap();
    assert_eq!(value["shards"], json!([]));
}
