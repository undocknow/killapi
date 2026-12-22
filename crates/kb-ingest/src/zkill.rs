use crate::db::{EnqueueError, EnqueueOutcome, Source};
use crate::service::Ingest;
use axum::{
    Json, Router,
    body::Body,
    extract::{Form, Path, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use kb_core::{
    compat::CompatBuilder,
    dims::Dims,
    http::ApiError,
    ids::{Hash20, KillId},
    store::StoreError,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Clone)]
struct ZkillState {
    ingest: Arc<Ingest>,
    compat: CompatBuilder,
}

/// Public zKillboard-compatible posting endpoints.
pub fn router(ingest: Arc<Ingest>) -> Router<Arc<Ingest>> {
    let dims =
        Dims::load(ingest.config().data_dir.join("sde").join("dims.json")).unwrap_or_default();
    let state = ZkillState {
        ingest,
        compat: CompatBuilder::new(Arc::new(dims)),
    };
    Router::new()
        .route("/api/killmail/add/{id}/{hash}", post(add))
        .route("/api/killmail/add/{id}/{hash}/", post(add))
        .route("/api/killmail/add/{id}/{hash}/{delay}", post(add_delayed))
        .route("/api/killmail/add/{id}/{hash}/{delay}/", post(add_delayed))
        .route("/post", post(post_form))
        .route("/post/", post(post_form))
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct PostForm {
    #[serde(default)]
    killmailurl: String,
    #[serde(default)]
    delay: Option<String>,
}

async fn add(
    State(state): State<ZkillState>,
    Path((id, hash)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    add_impl(state, &id, &hash, None).await
}

async fn add_delayed(
    State(state): State<ZkillState>,
    Path((id, hash, delay)): Path<(String, String, String)>,
) -> Result<Response, ApiError> {
    add_impl(state, &id, &hash, Some(&delay)).await
}

async fn add_impl(
    state: ZkillState,
    id: &str,
    hash: &str,
    delay: Option<&str>,
) -> Result<Response, ApiError> {
    let (id, hash) = match parse_pair(id, hash) {
        Ok(pair) => pair,
        Err(message) => return Ok(unprocessable(&message)),
    };
    let delay = parse_delay(delay);
    match submit(&state, id, hash, delay).await {
        Ok(submission) => {
            let mut body = json!({
                "status": "success",
                "new": submission.new,
                "delayed": submission.delayed,
                "delay": delay,
                "url": format!("https://zkillboard.com/kill/{id}/"),
                "package": submission.package,
            });
            if submission.delayed {
                // zKillboard omits package for delayed submissions. Keeping an
                // empty array is harmless for clients that always read it.
                body["package"] = Value::Array(Vec::new());
            }
            Ok(Json(body).into_response())
        }
        Err(error) => Err(error),
    }
}

struct Submission {
    known: bool,
    new: bool,
    delayed: bool,
    package: Vec<Value>,
}

async fn submit(
    state: &ZkillState,
    id: KillId,
    hash: Hash20,
    delay: u8,
) -> Result<Submission, ApiError> {
    let known = state.ingest.store.has(id.0).await.map_err(store_error)?;
    let mut new = false;
    if !known {
        let outcome = state
            .ingest
            .db
            .enqueue(id.0, hash, Source::Submit, None, state.ingest.now_ms())
            .await
            .map_err(|error| match error {
                EnqueueError::Full => ApiError::new(
                    StatusCode::TOO_MANY_REQUESTS,
                    "queue_full",
                    "ingest queue is full",
                ),
                // Logs the cause and keeps SQL details out of the public body.
                EnqueueError::Database(error) => crate::api::database_error(error),
            })?;
        new = outcome == EnqueueOutcome::Queued;
        if delay > 0 {
            let not_before = state.ingest.now_ms().saturating_add(delay_millis(delay));
            state
                .ingest
                .db
                .defer(id.0, not_before)
                .await
                .map_err(database_error)?
        } else {
            false
        };
        state.ingest.wake();
    }
    let package = if known {
        package(state, id.0).await?
    } else {
        Vec::new()
    };
    Ok(Submission {
        known,
        new,
        delayed: delay > 0 && !known,
        package,
    })
}

async fn package(state: &ZkillState, id: u32) -> Result<Vec<Value>, ApiError> {
    let Some(record) = state
        .compat
        .load(&state.ingest.store, id)
        .await
        .map_err(store_error)?
    else {
        return Ok(Vec::new());
    };
    let json = state.compat.zkill_json(&record).map_err(store_error)?;
    Ok(vec![json])
}

async fn post_form(
    State(state): State<ZkillState>,
    Form(form): Form<PostForm>,
) -> Result<Response, ApiError> {
    let Some((id, hash)) = parse_esi_url(&form.killmailurl) else {
        return Ok(page("Invalid killmail link."));
    };
    let delay = parse_delay(form.delay.as_deref());
    let submission = match submit(&state, id, hash, delay).await {
        Ok(submission) => submission,
        Err(error) => return Err(error),
    };
    if submission.delayed {
        return Ok(page(&format!(
            "Killmail accepted and queued with delay {delay}."
        )));
    }
    if submission.known || submission.new {
        return Ok((
            StatusCode::FOUND,
            [(header::LOCATION, format!("/kill/{}/", id.0))],
        )
            .into_response());
    }
    Ok(page("Killmail accepted and queued for processing."))
}

fn page(message: &str) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
        .body(Body::from(format!(
            "<!doctype html><html><body><p>{message}</p></body></html>"
        )))
        .expect("static response headers")
}

fn unprocessable(message: &str) -> Response {
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        Json(json!({ "status": "error", "error": message })),
    )
        .into_response()
}

fn parse_pair(id: &str, hash: &str) -> Result<(KillId, Hash20), String> {
    let id = id
        .parse::<KillId>()
        .map_err(|_| "Malformed id or hash".to_owned())?;
    let hash = Hash20::from_hex(hash).map_err(|_| "Malformed id or hash".to_owned())?;
    Ok((id, hash))
}

/// Invalid delays intentionally have zKillboard's forgiving default.
fn parse_delay(value: Option<&str>) -> u8 {
    value
        .and_then(|value| value.parse::<u8>().ok())
        .filter(|delay| *delay <= 5)
        .unwrap_or(0)
}

const fn delay_millis(delay: u8) -> i64 {
    match delay {
        1 => 3_600_000,
        2 => 3 * 3_600_000,
        3 => 8 * 3_600_000,
        4 => 24 * 3_600_000,
        5 => 72 * 3_600_000,
        _ => 0,
    }
}

fn parse_esi_url(value: &str) -> Option<(KillId, Hash20)> {
    let value = value.trim().split(['?', '#']).next().unwrap_or_default();
    let mut parts = value.split('/');
    let mut found = None;
    while let Some(part) = parts.next() {
        if part == "killmails" {
            let id = parts.next()?;
            let hash = parts.next()?;
            if parts.all(|part| part.is_empty()) {
                found = parse_pair(id, hash).ok();
            }
            break;
        }
    }
    found
}

fn store_error(error: StoreError) -> ApiError {
    match error {
        StoreError::Unavailable { retry_after } => {
            ApiError::unavailable("store I/O queue is unavailable", retry_after)
        }
        StoreError::PoolStopped => ApiError::unavailable("store I/O pool stopped", 1),
        StoreError::Remote {
            status: 0 | 503, ..
        }
        | StoreError::Io { .. } => ApiError::unavailable(error.to_string(), 1),
        _ => ApiError::internal(error.to_string()),
    }
}

fn database_error(error: sqlx::Error) -> ApiError {
    ApiError::internal(format!("ingest database: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delay_mapping_and_forgiving_values() {
        assert_eq!(parse_delay(None), 0);
        assert_eq!(parse_delay(Some("0")), 0);
        assert_eq!(parse_delay(Some("1")), 1);
        assert_eq!(parse_delay(Some("5")), 5);
        assert_eq!(parse_delay(Some("6")), 0);
        assert_eq!(parse_delay(Some("invalid")), 0);
        assert_eq!(delay_millis(0), 0);
        assert_eq!(delay_millis(1), 3_600_000);
        assert_eq!(delay_millis(2), 10_800_000);
        assert_eq!(delay_millis(3), 28_800_000);
        assert_eq!(delay_millis(4), 86_400_000);
        assert_eq!(delay_millis(5), 259_200_000);
    }

    #[test]
    fn parses_esi_and_crest_urls_without_accepting_bad_pairs() {
        let id = 138006538;
        let hash = "89e64654414cb55b11b19675a4a1fa8194e11ca9";
        for url in [
            format!("https://esi.evetech.net/killmails/{id}/{hash}/"),
            format!("https://esi.evetech.net/killmails/{id}/{hash}"),
            format!("http://public-crest.eveonline.com/killmails/{id}/{hash}/"),
            format!("https://esi.evetech.net/killmails/{id}/{hash}/?foo=bar"),
        ] {
            let parsed = parse_esi_url(&url).expect("valid ESI URL");
            assert_eq!(parsed.0.0, id);
            assert_eq!(parsed.1.to_hex(), hash);
        }
        assert!(parse_esi_url("https://esi.evetech.net/killmails/0/not-a-hash/").is_none());
        assert!(parse_esi_url("https://esi.evetech.net/not-killmails/1/hash/").is_none());
        assert!(parse_esi_url("https://esi.evetech.net/killmails/1/hash/extra/").is_none());
    }
}
