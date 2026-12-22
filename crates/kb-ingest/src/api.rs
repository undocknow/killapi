use crate::db::{EnqueueError, EnqueueOutcome, Source};
use crate::service::Ingest;
use axum::body::to_bytes;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use base64::Engine as _;
use kb_core::http::{ApiError, CacheControl, InternalAuth, open_cors, require_internal};
use kb_core::ids::{Hash20, KillId};
use kb_core::store::StoreError;
use rand::Rng as _;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

pub fn public_router(ingest: Arc<Ingest>) -> Router {
    Router::new()
        .route("/v1/queue", get(queue_stats))
        .route("/v1/submissions", post(submit))
        .route("/v1/submissions/{id}", get(submission_status))
        .merge(crate::zkill::router(ingest.clone()))
        .fallback(|| async { ApiError::not_found("route not found") })
        .method_not_allowed_fallback(|| async {
            ApiError::new(
                StatusCode::METHOD_NOT_ALLOWED,
                "method_not_allowed",
                "method not allowed",
            )
        })
        .layer(open_cors())
        .with_state(ingest)
}

pub fn internal_router(ingest: Arc<Ingest>, auth: InternalAuth) -> Router {
    Router::new()
        .route("/internal/v1/enqueue", post(enqueue))
        .route("/internal/v1/keys", post(create_key).get(list_keys))
        .route("/internal/v1/keys/{hash}", delete(delete_key))
        .route("/internal/v1/keys/{hash}/unsuspend", post(unsuspend_key))
        .route("/internal/v1/queue", get(queue_stats))
        .fallback(|| async { ApiError::not_found("route not found") })
        .method_not_allowed_fallback(|| async {
            ApiError::new(
                StatusCode::METHOD_NOT_ALLOWED,
                "method_not_allowed",
                "method not allowed",
            )
        })
        .layer(middleware::from_fn_with_state(auth, require_internal))
        .with_state(ingest)
}

#[derive(Deserialize)]
struct SubmissionRequest {
    killmails: Vec<SubmissionItem>,
}

#[derive(Deserialize)]
struct SubmissionItem {
    #[serde(default)]
    id: Value,
    #[serde(default)]
    hash: Value,
}

#[derive(Serialize)]
struct Rejection {
    index: usize,
    reason: &'static str,
}

#[derive(Serialize)]
struct SubmissionResponse {
    accepted: usize,
    known: usize,
    duplicate_pending: usize,
    rejected: Vec<Rejection>,
}

async fn submit(
    State(ingest): State<Arc<Ingest>>,
    headers: HeaderMap,
    request: Request,
) -> Result<Response, ApiError> {
    let key_hash = bearer_key_hash(&headers).ok();
    let request: SubmissionRequest =
        json_body(request, ingest.config.limits.submit_max_body_bytes).await?;
    if request.killmails.len() > ingest.config.limits.submit_max_items {
        return Err(ApiError::bad_request(format!(
            "at most {} killmails are allowed",
            ingest.config.limits.submit_max_items
        )));
    }
    let principal = key_hash.map(hex::encode);
    let mut response = SubmissionResponse {
        accepted: 0,
        known: 0,
        duplicate_pending: 0,
        rejected: Vec::new(),
    };
    let mut pending = Vec::new();
    for (index, item) in request.killmails.into_iter().enumerate() {
        let Some(id) = parse_submission_id(&item.id) else {
            response.rejected.push(Rejection {
                index,
                reason: "bad_id",
            });
            continue;
        };
        let Some(hash) = item
            .hash
            .as_str()
            .and_then(|hash| Hash20::from_hex(hash).ok())
        else {
            response.rejected.push(Rejection {
                index,
                reason: "bad_hash",
            });
            continue;
        };
        if ingest.store.has(id).await.map_err(store_error)? {
            response.known += 1;
            continue;
        }
        pending.push((id, hash));
    }
    let outcomes = match ingest
        .db
        .enqueue_batch(
            &pending,
            Source::Submit,
            principal.as_deref(),
            ingest.now_ms(),
        )
        .await
    {
        Ok(outcomes) => outcomes,
        Err(EnqueueError::Full) => {
            return Err(ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                "ingest queue is full",
            )
            .with_retry_after(1));
        }
        Err(EnqueueError::Database(error)) => return Err(database_error(error)),
    };
    for outcome in outcomes {
        match outcome {
            EnqueueOutcome::Queued => {
                response.accepted += 1;
                metrics::counter!("kb_ingest_submissions_total", "result" => "accepted")
                    .increment(1);
            }
            EnqueueOutcome::Pending => response.duplicate_pending += 1,
        }
    }
    ingest.wake();
    Ok((StatusCode::ACCEPTED, Json(response)).into_response())
}

fn parse_submission_id(value: &Value) -> Option<u32> {
    let Some(id) = value.as_u64() else {
        if value.as_f64().is_some_and(|id| id > u32::MAX as f64) {
            metrics::counter!("kb_id_out_of_range_total").increment(1);
        }
        return None;
    };
    if id == 0 || id > u32::MAX as u64 {
        metrics::counter!("kb_id_out_of_range_total").increment(1);
        None
    } else {
        Some(id as u32)
    }
}

fn bearer_key_hash(headers: &HeaderMap) -> Result<[u8; 32], ApiError> {
    let value = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .and_then(|value| value.strip_prefix("kb_"))
        .filter(|value| value.len() == 43)
        .ok_or_else(unauthorized)?;
    let _decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(value)
        .ok()
        .filter(|decoded| decoded.len() == 32)
        .filter(|decoded| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(decoded) == value)
        .ok_or_else(unauthorized)?;
    let plaintext = format!("kb_{value}");
    Ok(Sha256::digest(plaintext.as_bytes()).into())
}

fn unauthorized() -> ApiError {
    ApiError::new(StatusCode::UNAUTHORIZED, "unauthorized", "invalid API key")
}

async fn json_body<T: serde::de::DeserializeOwned>(
    request: Request,
    limit: usize,
) -> Result<T, ApiError> {
    let body = to_bytes(request.into_body(), limit.saturating_add(1))
        .await
        .map_err(|_| payload_too_large(limit))?;
    if body.len() > limit {
        return Err(payload_too_large(limit));
    }
    serde_json::from_slice(&body)
        .map_err(|error| ApiError::bad_request(format!("invalid JSON: {error}")))
}

fn payload_too_large(limit: usize) -> ApiError {
    ApiError::new(
        StatusCode::PAYLOAD_TOO_LARGE,
        "payload_too_large",
        format!("request body exceeds {limit} bytes"),
    )
}

#[derive(Serialize)]
struct StatusResponse {
    id: u32,
    state: &'static str,
    attempts: u32,
    reason: Option<&'static str>,
}

async fn submission_status(
    State(ingest): State<Arc<Ingest>>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let id = parse_path_id(&id)?;
    let response = if ingest.store.has(id).await.map_err(store_error)? {
        StatusResponse {
            id,
            state: "stored",
            attempts: 0,
            reason: None,
        }
    } else if let Some(queue) = ingest.db.queue_status(id).await.map_err(database_error)? {
        StatusResponse {
            id,
            state: if queue.retrying { "retrying" } else { "queued" },
            attempts: queue.attempts,
            reason: None,
        }
    } else if let Some(failed) = ingest.db.failed_status(id).await.map_err(database_error)? {
        StatusResponse {
            id,
            state: "failed",
            attempts: failed.attempts,
            reason: Some(failed.reason.as_str()),
        }
    } else {
        StatusResponse {
            id,
            state: "unknown",
            attempts: 0,
            reason: None,
        }
    };
    let mut http = Json(response).into_response();
    http.headers_mut().insert(
        header::CACHE_CONTROL,
        CacheControl::public(5).header_value(),
    );
    Ok(http)
}

fn parse_path_id(value: &str) -> Result<u32, ApiError> {
    value.parse::<KillId>().map(|id| id.0).map_err(|error| {
        if error == kb_core::ids::IdError::OutOfRange {
            metrics::counter!("kb_id_out_of_range_total").increment(1);
        }
        ApiError::bad_request(error.to_string())
    })
}

#[derive(Deserialize)]
struct KillmailPair {
    id: KillId,
    hash: Hash20,
}

#[derive(Deserialize)]
struct EnqueueRequest {
    source: String,
    #[serde(default)]
    peer: Option<String>,
    items: Vec<KillmailPair>,
}

#[derive(Serialize)]
struct EnqueueResponse {
    queued: usize,
    known: usize,
    pending: usize,
}

async fn enqueue(
    State(ingest): State<Arc<Ingest>>,
    request: Request,
) -> Result<Response, ApiError> {
    let request: EnqueueRequest =
        json_body(request, ingest.config.limits.submit_max_body_bytes).await?;
    if request.items.len() > ingest.config.limits.submit_max_items {
        return Err(ApiError::bad_request("too many enqueue items"));
    }
    let source = Source::parse(&request.source)
        .ok_or_else(|| ApiError::bad_request("unknown enqueue source"))?;
    let principal = if source == Source::Peer {
        let name = request
            .peer
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .ok_or_else(|| ApiError::bad_request("peer name is required for peer source"))?;
        ingest.db.ensure_peer(name).await.map_err(database_error)?;
        if ingest
            .db
            .peer_suspended(name, ingest.now_ms())
            .await
            .map_err(database_error)?
        {
            return Err(ApiError::new(
                StatusCode::FORBIDDEN,
                "forbidden",
                "peer is suspended",
            ));
        }
        Some(name)
    } else {
        None
    };
    let mut response = EnqueueResponse {
        queued: 0,
        known: 0,
        pending: 0,
    };
    let mut pending = Vec::new();
    for item in request.items {
        if ingest.store.has(item.id.0).await.map_err(store_error)? {
            response.known += 1;
            continue;
        }
        pending.push((item.id.0, item.hash));
    }
    let outcomes = match ingest
        .db
        .enqueue_batch(&pending, source, principal, ingest.now_ms())
        .await
    {
        Ok(outcomes) => outcomes,
        Err(EnqueueError::Full) => {
            return Err(ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                "ingest queue is full",
            )
            .with_retry_after(1));
        }
        Err(EnqueueError::Database(error)) => return Err(database_error(error)),
    };
    for outcome in outcomes {
        match outcome {
            EnqueueOutcome::Queued => response.queued += 1,
            EnqueueOutcome::Pending => response.pending += 1,
        }
    }
    ingest.wake();
    Ok(Json(response).into_response())
}

#[derive(Deserialize)]
struct CreateKeyRequest {
    name: String,
    #[serde(default = "default_rate")]
    rate_per_hour: u32,
    #[serde(default = "default_burst")]
    burst: u32,
}

const fn default_rate() -> u32 {
    6000
}
const fn default_burst() -> u32 {
    5000
}

async fn create_key(
    State(ingest): State<Arc<Ingest>>,
    request: Request,
) -> Result<Response, ApiError> {
    let request: CreateKeyRequest =
        json_body(request, ingest.config.limits.submit_max_body_bytes).await?;
    if request.name.trim().is_empty() || request.rate_per_hour == 0 || request.burst == 0 {
        return Err(ApiError::bad_request(
            "key name, rate_per_hour and burst must be nonzero",
        ));
    }
    let mut raw = [0_u8; 32];
    rand::rng().fill(&mut raw);
    let key = format!(
        "kb_{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw)
    );
    let hash: [u8; 32] = Sha256::digest(key.as_bytes()).into();
    let record = ingest
        .db
        .create_key(
            hash,
            request.name.trim(),
            request.rate_per_hour,
            request.burst,
            ingest.now_ms(),
        )
        .await
        .map_err(database_error)?;
    Ok(Json(json!({
        "key": key,
        "key_hash": record.hash_hex(),
        "name": record.name,
        "rate_per_hour": record.rate_per_hour,
        "burst": record.burst,
    }))
    .into_response())
}

async fn list_keys(State(ingest): State<Arc<Ingest>>) -> Result<Response, ApiError> {
    let keys = ingest
        .db
        .list_keys()
        .await
        .map_err(database_error)?
        .into_iter()
        .map(crate::db::KeyInfo::from)
        .collect::<Vec<_>>();
    Ok(Json(json!({ "keys": keys })).into_response())
}

async fn delete_key(
    State(ingest): State<Arc<Ingest>>,
    Path(hash): Path<String>,
) -> Result<Response, ApiError> {
    let hash = parse_key_hash(&hash)?;
    if !ingest.db.delete_key(&hash).await.map_err(database_error)? {
        return Err(ApiError::not_found("API key not found"));
    }
    Ok(Json(json!({ "deleted": true, "key_hash": hex::encode(hash) })).into_response())
}

async fn unsuspend_key(
    State(ingest): State<Arc<Ingest>>,
    Path(hash): Path<String>,
) -> Result<Response, ApiError> {
    let hash = parse_key_hash(&hash)?;
    if !ingest
        .db
        .unsuspend_key(&hash)
        .await
        .map_err(database_error)?
    {
        return Err(ApiError::not_found("API key not found"));
    }
    let record = ingest
        .db
        .key(&hash)
        .await
        .map_err(database_error)?
        .ok_or_else(|| ApiError::not_found("API key not found"))?;
    Ok(Json(json!({
        "key_hash": record.hash_hex(),
        "suspended_until": record.suspended_until,
        "bad_pairs": record.bad_pairs(),
    }))
    .into_response())
}

fn parse_key_hash(value: &str) -> Result<[u8; 32], ApiError> {
    let bytes = hex::decode(value)
        .map_err(|_| ApiError::bad_request("key hash must be 64 hexadecimal characters"))?;
    bytes
        .try_into()
        .map_err(|_| ApiError::bad_request("key hash must be 64 hexadecimal characters"))
}

async fn queue_stats(State(ingest): State<Arc<Ingest>>) -> Result<Response, ApiError> {
    let now = ingest.now_ms();
    let cached = {
        let cache = ingest.queue_cache.lock().expect("queue stats cache");
        cache
            .as_ref()
            .filter(|(updated, _)| updated.elapsed() < Duration::from_secs(5))
            .map(|(_, lanes)| lanes.clone())
    };
    let lanes = if let Some(lanes) = cached {
        lanes
    } else {
        let lanes = Arc::new(ingest.db.lane_stats(now).await.map_err(database_error)?);
        let mut cache = ingest.queue_cache.lock().expect("queue stats cache");
        *cache = Some((Instant::now(), lanes.clone()));
        lanes
    };
    let pending = lanes.iter().map(|lane| lane.depth).sum::<u64>();
    let budget = ingest.budget.snapshot(now);
    let mut response = Json(json!({
        "pending": pending,
        "max_pending": ingest.config.limits.max_pending,
        "lanes": lanes,
        "esi": {
            "total": {"remaining": budget.total.remaining, "capacity": budget.total.capacity},
            "untrusted": {"remaining": budget.untrusted.remaining, "capacity": budget.untrusted.capacity},
            "peer": {"remaining": budget.peer.remaining, "capacity": budget.peer.capacity},
        }
    }))
    .into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        CacheControl::public(5).header_value(),
    );
    Ok(response)
}

pub(crate) fn database_error(error: sqlx::Error) -> ApiError {
    tracing::error!(%error, "ingest database request failed");
    ApiError::internal("ingest database error")
}

fn store_error(error: StoreError) -> ApiError {
    match error {
        StoreError::Unavailable { retry_after } => {
            ApiError::unavailable("store view is unavailable", retry_after)
        }
        StoreError::PoolStopped | StoreError::Io { .. } | StoreError::Remote { .. } => {
            ApiError::unavailable(error.to_string(), 1)
        }
        _ => ApiError::internal(error.to_string()),
    }
}
