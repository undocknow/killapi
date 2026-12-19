pub mod config;

mod dump;

pub use config::Config;

use axum::body::Body;
use axum::extract::{Path, RawQuery, Request, State};
use axum::middleware::{self, Next};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use base64::Engine as _;
use kb_core::http::{
    ApiError, CacheControl, metrics_recorder, open_cors, serve_all, serve_metrics, shutdown_signal,
};
use kb_core::ids::{Hash20, IdError, KillId};
use kb_core::store::{
    FormatInfo, LocalStore, ReaderOpts, Record, RemoteStore, StoreError, StoreView, now,
};
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

const HASH_HEADER: HeaderName = HeaderName::from_static("x-killmail-hash");
const FORMAT_HEADER: HeaderName = HeaderName::from_static("x-killmail-format");
const NDJSON_CONTENT_TYPE: &str = "application/x-ndjson";

#[derive(Clone)]
struct AppState {
    store: Arc<dyn StoreView>,
    max_batch_ids: usize,
    dump: dump::DumpState,
}

pub fn open_store(config: &Config) -> Result<Arc<dyn StoreView>, StoreError> {
    if let Some(path) = config.store_view.strip_prefix("file:") {
        let path = PathBuf::from(path);
        let store_dir = if path.join("MANIFEST.json").is_file() {
            path
        } else {
            path.join("store")
        };
        let opts = ReaderOpts {
            block_cache_bytes: config.block_cache_bytes,
            ..ReaderOpts::default()
        };
        Ok(Arc::new(LocalStore::open(
            &store_dir,
            opts,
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

pub fn router(store: Arc<dyn StoreView>, max_batch_ids: usize) -> Router {
    let config = Config::default();
    router_with_dump_state(
        store,
        max_batch_ids,
        dump::DumpState::new(config.dump_dir, config.dump_gen_concurrency),
    )
}

pub fn router_with_dump(
    store: Arc<dyn StoreView>,
    max_batch_ids: usize,
    dump_dir: PathBuf,
    dump_gen_concurrency: usize,
) -> Router {
    router_with_dump_state(
        store,
        max_batch_ids,
        dump::DumpState::new(dump_dir, dump_gen_concurrency),
    )
}

fn router_with_dump_state(
    store: Arc<dyn StoreView>,
    max_batch_ids: usize,
    dump: dump::DumpState,
) -> Router {
    let public_gets = Router::new()
        .route("/v1/killmails/{id}", get(killmail).options(cors_preflight))
        .route(
            "/v1/killmails/{id}/hash",
            get(killmail_hash).options(cors_preflight),
        )
        .route(
            "/v1/killmails/{id}/{hash}",
            get(killmail_with_hash).options(cors_preflight),
        )
        .route("/v1/status", get(public_status).options(cors_preflight))
        .route(
            "/v1/dump/manifest.json",
            get(dump::manifest).options(cors_preflight),
        )
        .route(
            "/v1/dump/ids/{filename}",
            get(dump::shard).options(cors_preflight),
        )
        .route_layer(open_cors());
    Router::new()
        .route("/v1/killmails/batch", get(batch_get).post(batch))
        .merge(public_gets)
        .fallback(|| async { ApiError::not_found("route not found") })
        .method_not_allowed_fallback(|| async {
            ApiError::new(
                StatusCode::METHOD_NOT_ALLOWED,
                "method_not_allowed",
                "method not allowed",
            )
        })
        .layer(tower_http::timeout::TimeoutLayer::with_status_code(
            StatusCode::REQUEST_TIMEOUT,
            std::time::Duration::from_millis(300),
        ))
        .layer(middleware::from_fn(slow_request))
        .layer(open_cors())
        .with_state(AppState {
            store,
            max_batch_ids,
            dump,
        })
}

async fn slow_request(request: Request, next: Next) -> Response {
    let method = request.method().clone();
    let uri = request.uri().clone();
    let started = Instant::now();
    let response = next.run(request).await;
    if response.status() == StatusCode::REQUEST_TIMEOUT {
        tracing::warn!(
            target: "kb_api::slow",
            method = %method,
            uri = %uri,
            elapsed_ms = started.elapsed().as_millis(),
            "slow request returned 408"
        );
    }
    response
}

async fn cors_preflight() -> StatusCode {
    StatusCode::OK
}

pub async fn serve(config: Config) -> anyhow::Result<()> {
    config.validate()?;
    let store = open_store(&config)?;
    let metrics = metrics_recorder()?;
    let metrics_task = tokio::spawn(serve_metrics(
        config.metrics_listen,
        metrics,
        shutdown_signal(),
    ));
    let dump = dump::DumpState::new(config.dump_dir, config.dump_gen_concurrency);
    let app = router_with_dump_state(store.clone(), config.max_batch_ids, dump.clone());
    let sweep_task = tokio::spawn(dump::sweep(dump, store));
    let serving = serve_all(&config.listen, app, shutdown_signal()).await;
    sweep_task.abort();
    let metrics_result = metrics_task.await;
    serving?;
    metrics_result??;
    Ok(())
}

async fn killmail(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    lookup_response(&state, &id, None, false, &headers).await
}

async fn killmail_with_hash(
    State(state): State<AppState>,
    Path((id, hash)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let expected =
        Hash20::from_hex(&hash).map_err(|error| ApiError::bad_request(error.to_string()))?;
    lookup_response(&state, &id, Some(expected), false, &headers).await
}

async fn killmail_hash(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    lookup_response(&state, &id, None, true, &headers).await
}

async fn lookup_response(
    state: &AppState,
    id: &str,
    expected_hash: Option<Hash20>,
    hash_only: bool,
    headers: &HeaderMap,
) -> Result<Response, ApiError> {
    let id = parse_id(id)?;
    let record = state
        .store
        .get(id.0)
        .await
        .map_err(api_store_error)?
        .ok_or_else(killmail_not_found)?;
    if expected_hash.is_some_and(|expected| expected != record.hash) {
        return Err(ApiError::not_found("killmail hash does not match")
            .with_cache_control(CacheControl::public(15)));
    }
    let format = state
        .store
        .format(record.fmt)
        .await
        .map_err(api_store_error)?
        .ok_or_else(|| ApiError::internal("record format is absent"))?;
    record_response(record, &format, hash_only, headers)
}

fn record_response(
    record: Record,
    format: &FormatInfo,
    hash_only: bool,
    request_headers: &HeaderMap,
) -> Result<Response, ApiError> {
    let hash = record.hash.to_hex();
    let etag = format!("\"{hash}\"");
    let not_modified = request_headers
        .get(header::IF_NONE_MATCH)
        .is_some_and(|value| value.as_bytes() == etag.as_bytes());
    let body = if not_modified {
        Body::empty()
    } else if hash_only {
        Body::from(hash.clone())
    } else {
        Body::from(record.body)
    };
    let mut response = Response::new(body);
    *response.status_mut() = if not_modified {
        StatusCode::NOT_MODIFIED
    } else {
        StatusCode::OK
    };
    let content_type = if hash_only {
        HeaderValue::from_static("text/plain")
    } else {
        HeaderValue::from_str(&format.media_type)
            .map_err(|_| ApiError::internal("record media type is not a valid header"))?
    };
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_TYPE, content_type);
    headers.insert(
        HASH_HEADER,
        HeaderValue::from_str(&hash).expect("hex hash is a valid header"),
    );
    headers.insert(
        FORMAT_HEADER,
        HeaderValue::from_str(&format.http_header())
            .map_err(|_| ApiError::internal("record format is not a valid header"))?,
    );
    headers.insert(
        header::ETAG,
        HeaderValue::from_str(&etag).expect("hex ETag is a valid header"),
    );
    headers.insert(
        header::CACHE_CONTROL,
        CacheControl::immutable().header_value(),
    );
    Ok(response)
}

fn parse_id(value: &str) -> Result<KillId, ApiError> {
    value.parse::<KillId>().map_err(|error| {
        if error == IdError::OutOfRange {
            metrics::counter!("kb_id_out_of_range_total").increment(1);
        }
        ApiError::bad_request(error.to_string())
    })
}

fn killmail_not_found() -> ApiError {
    ApiError::not_found("killmail is not present").with_cache_control(CacheControl::public(15))
}

fn api_store_error(error: StoreError) -> ApiError {
    match error {
        StoreError::Unavailable { retry_after } => {
            ApiError::unavailable("store I/O queue is unavailable", retry_after)
        }
        StoreError::PoolStopped => ApiError::unavailable("store I/O pool stopped", 1),
        StoreError::Remote {
            status: 0 | 503, ..
        } => ApiError::unavailable(error.to_string(), 1),
        StoreError::Io { .. } => ApiError::unavailable(error.to_string(), 1),
        _ => ApiError::internal(error.to_string()),
    }
}

#[derive(Debug, Deserialize)]
struct BatchRequest {
    ids: Vec<KillId>,
}

async fn batch_get(
    State(state): State<AppState>,
    RawQuery(query): RawQuery,
) -> Result<Response, ApiError> {
    let mut ids = Vec::new();
    for (key, values) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
        if key != "ids" {
            continue;
        }
        for value in values.split(',') {
            let value = value.trim();
            if !value.is_empty() {
                ids.push(parse_id(value)?);
            }
        }
    }
    batch_records(state, ids).await
}

async fn batch(
    State(state): State<AppState>,
    payload: Result<Json<BatchRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<Response, ApiError> {
    let Json(request) = payload.map_err(json_rejection)?;
    batch_records(state, request.ids).await
}

async fn batch_records(state: AppState, mut ids: Vec<KillId>) -> Result<Response, ApiError> {
    if ids.len() > state.max_batch_ids {
        return Err(ApiError::bad_request(format!(
            "at most {} ids are allowed",
            state.max_batch_ids
        )));
    }
    ids.sort_unstable();
    ids.dedup();

    let mut output = Vec::new();
    for id in ids {
        let Some(record) = state.store.get(id.0).await.map_err(api_store_error)? else {
            continue;
        };
        let format = state
            .store
            .format(record.fmt)
            .await
            .map_err(api_store_error)?
            .ok_or_else(|| ApiError::internal("record format is absent"))?;
        write!(
            output,
            "{{\"killmail_id\":{},\"killmail_hash\":\"{}\",\"format\":",
            record.id, record.hash
        )
        .expect("writing to Vec cannot fail");
        serde_json::to_writer(&mut output, &format.fmt_key())
            .expect("serializing a format key cannot fail");
        let raw_json = !record.body.contains(&b'\n')
            && serde_json::from_slice::<serde::de::IgnoredAny>(&record.body).is_ok();
        if raw_json {
            output.extend_from_slice(b",\"killmail\":");
            output.extend_from_slice(&record.body);
        } else {
            output.extend_from_slice(b",\"killmail_b64\":\"");
            output.extend_from_slice(
                base64::engine::general_purpose::STANDARD
                    .encode(&record.body)
                    .as_bytes(),
            );
            output.extend_from_slice(b"\"");
        }
        output.extend_from_slice(b"}\n");
    }

    let mut response = Body::from(output).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(NDJSON_CONTENT_TYPE),
    );
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        CacheControl::no_store().header_value(),
    );
    Ok(response)
}

fn json_rejection(rejection: axum::extract::rejection::JsonRejection) -> ApiError {
    if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
        ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
            rejection.body_text(),
        )
    } else {
        ApiError::bad_request(rejection.body_text())
    }
}

#[derive(Serialize)]
struct StatusResponse {
    store_id: String,
    manifest_version: u64,
    records: u64,
    max_id: u32,
    high_seq: u64,
    sealed_seq: u64,
    newest_ingested_at: u32,
    lag_seconds: u64,
    formats: Vec<FormatInfo>,
}

async fn public_status(State(state): State<AppState>) -> Result<Response, ApiError> {
    let status = state.store.status().await.map_err(api_store_error)?;
    let lag_seconds = if status.newest_ingested_at == 0 {
        0
    } else {
        u64::from(now().saturating_sub(status.newest_ingested_at))
    };
    let response = StatusResponse {
        store_id: status.store_id,
        manifest_version: status.manifest_version,
        records: status.records,
        max_id: status.max_id,
        high_seq: status.high_seq,
        sealed_seq: status.sealed_seq,
        newest_ingested_at: status.newest_ingested_at,
        lag_seconds,
        formats: status.formats,
    };
    let mut response = Json(response).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        CacheControl::public(5).header_value(),
    );
    Ok(response)
}
