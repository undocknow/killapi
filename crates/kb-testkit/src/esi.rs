use crate::r#gen::{GeneratedKill, Generator, Pair};
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    collections::HashMap,
    str::FromStr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use time::{OffsetDateTime, format_description::well_known::Rfc2822};

#[derive(Clone, Debug)]
pub struct RateLimit {
    pub capacity: u32,
    pub window: Duration,
}

impl FromStr for RateLimit {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (capacity, window) = value.split_once('/').ok_or_else(|| {
            "rate limit must be <capacity>/<window>, for example 20/10s".to_owned()
        })?;
        let capacity = capacity
            .parse::<u32>()
            .map_err(|e| format!("invalid capacity: {e}"))?;
        if capacity == 0 {
            return Err("rate limit capacity must be greater than zero".into());
        }
        let window = parse_duration(window)?;
        if window.is_zero() {
            return Err("rate limit window must be greater than zero".into());
        }
        Ok(Self { capacity, window })
    }
}

fn parse_duration(value: &str) -> Result<Duration, String> {
    let (number, multiplier) = if let Some(number) = value.strip_suffix("ms") {
        (number, 0.001)
    } else if let Some(number) = value.strip_suffix('s') {
        (number, 1.0)
    } else if let Some(number) = value.strip_suffix('m') {
        (number, 60.0)
    } else {
        (value, 1.0)
    };
    let number = number
        .parse::<f64>()
        .map_err(|e| format!("invalid duration: {e}"))?;
    if !number.is_finite() || number < 0.0 {
        return Err("duration must be a finite non-negative number".into());
    }
    Ok(Duration::from_secs_f64(number * multiplier))
}

#[derive(Clone, Debug)]
pub struct EsiConfig {
    pub seed: u64,
    pub secret: String,
    pub compat_date: String,
    pub fail_rate: f64,
    pub rate_limit: Option<RateLimit>,
    pub error_limit_after: Option<u64>,
    pub page_size: usize,
    pub cache_secs: u64,
    pub default_character_id: u64,
    pub default_corporation_id: u64,
}

impl Default for EsiConfig {
    fn default() -> Self {
        Self {
            seed: 1,
            secret: crate::r#gen::DEFAULT_SECRET.into(),
            compat_date: "2020-01-01".into(),
            fail_rate: 0.0,
            rate_limit: None,
            error_limit_after: None,
            page_size: 100,
            cache_secs: 300,
            default_character_id: 42,
            default_corporation_id: 98_000_001,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum FeedKind {
    Character,
    Corporation,
}

struct RateState {
    remaining: u32,
    reset_at: Instant,
}

struct EsiState {
    kills: HashMap<u32, GeneratedKill>,
    feeds: HashMap<(FeedKind, u64), Vec<GeneratedKill>>,
    character_corporations: HashMap<u64, u64>,
    kill_requests: HashMap<u32, u64>,
    next_id: u32,
    requests: u64,
    errors: u64,
    error_reset_at: Instant,
    error_limit_after: Option<u64>,
    rate: Option<RateState>,
    failure_rng: rand::rngs::StdRng,
}

#[derive(Clone)]
pub struct EsiMock {
    config: EsiConfig,
    generator: Generator,
    state: Arc<Mutex<EsiState>>,
}

impl EsiMock {
    pub fn new(seed: u64) -> Self {
        Self::with_config(EsiConfig {
            seed,
            ..EsiConfig::default()
        })
    }

    pub fn with_config(config: EsiConfig) -> Self {
        assert!(
            (0.0..=1.0).contains(&config.fail_rate),
            "fail_rate must be between 0 and 1"
        );
        assert!(config.page_size > 0, "page_size must be greater than zero");
        let rate = config.rate_limit.as_ref().map(|limit| RateState {
            remaining: limit.capacity,
            reset_at: Instant::now() + limit.window,
        });
        Self {
            generator: Generator::with_secret(config.seed, config.secret.clone()),
            state: Arc::new(Mutex::new(EsiState {
                kills: HashMap::new(),
                feeds: HashMap::new(),
                character_corporations: HashMap::new(),
                kill_requests: HashMap::new(),
                next_id: 1,
                requests: 0,
                errors: 0,
                error_reset_at: Instant::now() + Duration::from_secs(60),
                error_limit_after: None,
                rate,
                failure_rng: rand::SeedableRng::seed_from_u64(config.seed ^ 0x4553_495F_4641_494C),
            })),
            config,
        }
    }

    pub fn config(&self) -> &EsiConfig {
        &self.config
    }

    pub fn hash(&self, id: u32) -> String {
        self.generator.hash(id)
    }

    pub fn pair(&self, id: u32) -> Pair {
        self.generator.pair(id)
    }

    /// Insert a kill and put it at the head of the default character and
    /// corporation recent feeds. Re-inserting an id replaces its body.
    pub fn insert(&self, id: u32) -> GeneratedKill {
        self.insert_for(
            id,
            Some(self.config.default_character_id),
            Some(self.config.default_corporation_id),
        )
    }

    pub fn insert_for(
        &self,
        id: u32,
        character_id: Option<u64>,
        corporation_id: Option<u64>,
    ) -> GeneratedKill {
        let kill = self.generator.kill(id);
        let mut state = self.state.lock().expect("ESI mock mutex poisoned");
        state.next_id = state.next_id.max(id.saturating_add(1));
        state.kills.insert(id, kill.clone());
        if let Some(character_id) = character_id {
            add_to_feed(&mut state, FeedKind::Character, character_id, kill.clone());
        }
        if let Some(corporation_id) = corporation_id {
            add_to_feed(
                &mut state,
                FeedKind::Corporation,
                corporation_id,
                kill.clone(),
            );
        }
        kill
    }

    /// Insert a body with a deliberately chosen hash, useful for bad-pair
    /// tests. The body is still returned only for that exact hash.
    pub fn insert_body(&self, id: u32, hash: impl Into<String>, body: Vec<u8>) -> GeneratedKill {
        let kill = GeneratedKill {
            id,
            hash: hash.into(),
            body,
        };
        let mut state = self.state.lock().expect("ESI mock mutex poisoned");
        state.next_id = state.next_id.max(id.saturating_add(1));
        state.kills.insert(id, kill.clone());
        kill
    }

    pub fn set_feed(&self, kind: FeedKind, entity_id: u64, ids: &[u32]) {
        let mut state = self.state.lock().expect("ESI mock mutex poisoned");
        let mut kills = Vec::with_capacity(ids.len());
        for &id in ids {
            let kill = state
                .kills
                .entry(id)
                .or_insert_with(|| self.generator.kill(id))
                .clone();
            kills.push(kill);
        }
        state.feeds.insert((kind, entity_id), kills);
    }

    pub fn clear_feed(&self, kind: FeedKind, entity_id: u64) {
        self.state
            .lock()
            .expect("ESI mock mutex poisoned")
            .feeds
            .remove(&(kind, entity_id));
    }

    pub fn set_character_corporation(&self, character_id: u64, corporation_id: u64) {
        self.state
            .lock()
            .expect("ESI mock mutex poisoned")
            .character_corporations
            .insert(character_id, corporation_id);
    }

    pub fn set_error_limit_after(&self, limit: Option<u64>) {
        // A zero limit is useful to force 420 immediately.
        self.state
            .lock()
            .expect("ESI mock mutex poisoned")
            .error_limit_after = limit;
    }

    pub fn request_count(&self) -> u64 {
        self.state.lock().expect("ESI mock mutex poisoned").requests
    }

    pub fn error_count(&self) -> u64 {
        self.state.lock().expect("ESI mock mutex poisoned").errors
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route("/killmails/{id}/{hash}", get(killmail))
            .route("/killmails/{id}/{hash}/", get(killmail))
            .route("/characters/{id}", get(character))
            .route("/characters/{id}/", get(character))
            .route("/characters/{id}/killmails/recent", get(character_recent))
            .route(
                "/corporations/{id}/killmails/recent",
                get(corporation_recent),
            )
            .route("/__control/kills", post(control_insert))
            .route("/__control/state", get(control_state))
            .with_state(self.clone())
    }

    fn respond(
        &self,
        group: &str,
        mut status: StatusCode,
        body: Vec<u8>,
        extra: &[(HeaderName, String)],
    ) -> Response {
        let mut state = self.state.lock().expect("ESI mock mutex poisoned");
        state.requests += 1;
        let now = Instant::now();
        if now >= state.error_reset_at {
            state.errors = 0;
        }
        if let Some(limit) = self.config.error_limit_after.or(state.error_limit_after) {
            if state.errors >= limit {
                status = StatusCode::from_u16(420).expect("valid status");
            }
        }
        if let Some(limit) = self.config.rate_limit.as_ref() {
            let rate = state.rate.as_mut().expect("rate state exists");
            if now >= rate.reset_at {
                rate.remaining = limit.capacity;
                rate.reset_at = now + limit.window;
            }
            if status != StatusCode::from_u16(420).unwrap() && rate.remaining == 0 {
                status = StatusCode::TOO_MANY_REQUESTS;
            } else if rate.remaining > 0 {
                rate.remaining -= 1;
            }
        }
        if status.is_success() && self.config.fail_rate > 0.0 {
            use rand::Rng as _;
            if state.failure_rng.random::<f64>() < self.config.fail_rate {
                status = StatusCode::INTERNAL_SERVER_ERROR;
            }
        }
        if status.is_client_error() || status.is_server_error() {
            state.errors = state.errors.saturating_add(1);
            if status == StatusCode::from_u16(420).unwrap() {
                state.error_reset_at = now + Duration::from_secs(60);
            }
        }
        let mut response = Response::new(Body::from(if status == StatusCode::NOT_MODIFIED {
            Vec::new()
        } else if status == StatusCode::INTERNAL_SERVER_ERROR {
            br#"{"error":"injected failure"}"#.to_vec()
        } else if status == StatusCode::TOO_MANY_REQUESTS {
            br#"{"error":"rate limited"}"#.to_vec()
        } else if status == StatusCode::from_u16(420).unwrap() {
            br#"{"error":"error limit reached"}"#.to_vec()
        } else {
            body
        }));
        *response.status_mut() = status;
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        response.headers_mut().insert(
            HeaderName::from_static("x-compatibility-date"),
            HeaderValue::from_str(&self.config.compat_date).expect("valid compatibility date"),
        );
        response.headers_mut().insert(
            HeaderName::from_static("x-ratelimit-group"),
            HeaderValue::from_str(group).expect("valid rate limit group"),
        );
        let (limit, remaining, reset) = if let Some(limit) = self.config.rate_limit.as_ref() {
            let remaining = state.rate.as_ref().map_or(0, |rate| rate.remaining);
            (limit.capacity, remaining, limit.window.as_secs())
        } else {
            (3_600, 3_600, 900)
        };
        response.headers_mut().insert(
            HeaderName::from_static("x-ratelimit-limit"),
            HeaderValue::from(limit),
        );
        response.headers_mut().insert(
            HeaderName::from_static("x-ratelimit-remaining"),
            HeaderValue::from(remaining),
        );
        response.headers_mut().insert(
            HeaderName::from_static("x-ratelimit-reset"),
            HeaderValue::from(reset),
        );
        response.headers_mut().insert(
            HeaderName::from_static("x-ratelimit-used"),
            HeaderValue::from(limit.saturating_sub(remaining)),
        );
        if status == StatusCode::TOO_MANY_REQUESTS {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        }
        if status == StatusCode::from_u16(420).unwrap() {
            response.headers_mut().insert(
                HeaderName::from_static("x-esi-error-limit-reset"),
                HeaderValue::from_static("60"),
            );
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("60"));
        }
        for (name, value) in extra {
            if let Ok(value) = HeaderValue::from_str(value) {
                response.headers_mut().insert(name.clone(), value);
            }
        }
        response
    }
}

fn add_to_feed(state: &mut EsiState, kind: FeedKind, entity: u64, kill: GeneratedKill) {
    let feed = state.feeds.entry((kind, entity)).or_default();
    feed.retain(|old| old.id != kill.id);
    feed.insert(0, kill);
}

async fn killmail(
    State(mock): State<EsiMock>,
    Path((id, supplied_hash)): Path<(String, String)>,
) -> Response {
    let Ok(id) = id.parse::<u32>() else {
        return mock.respond(
            "killmail",
            StatusCode::BAD_REQUEST,
            br#"{"error":"bad id"}"#.to_vec(),
            &[],
        );
    };
    if id == 0 {
        return mock.respond(
            "killmail",
            StatusCode::BAD_REQUEST,
            br#"{"error":"bad id"}"#.to_vec(),
            &[],
        );
    }
    mock.state
        .lock()
        .expect("ESI mock mutex poisoned")
        .kill_requests
        .entry(id)
        .and_modify(|count| *count += 1)
        .or_insert(1);
    let kill = {
        let mut state = mock.state.lock().expect("ESI mock mutex poisoned");
        state
            .kills
            .entry(id)
            .or_insert_with(|| mock.generator.kill(id))
            .clone()
    };
    if !supplied_hash.eq_ignore_ascii_case(&kill.hash) {
        return mock.respond(
            "killmail",
            StatusCode::NOT_FOUND,
            br#"{"error":"not found"}"#.to_vec(),
            &[],
        );
    }
    mock.respond(
        "killmail",
        StatusCode::OK,
        kill.body,
        &[
            (
                HeaderName::from_static("cache-control"),
                "public, max-age=2592000, immutable".into(),
            ),
            (
                HeaderName::from_static("etag"),
                format!("\"{}\"", kill.hash),
            ),
            (HeaderName::from_static("x-killmail-hash"), kill.hash),
        ],
    )
}

async fn character(State(mock): State<EsiMock>, Path(id): Path<u64>) -> Response {
    let corporation_id = mock
        .state
        .lock()
        .expect("ESI mock mutex poisoned")
        .character_corporations
        .get(&id)
        .copied()
        .unwrap_or(mock.config.default_corporation_id);
    mock.respond(
        "character",
        StatusCode::OK,
        serde_json::to_vec(&json!({
            "character_id": id,
            "corporation_id": corporation_id,
            "name": format!("Character {id}")
        }))
        .expect("character JSON"),
        &[],
    )
}

async fn character_recent(
    State(mock): State<EsiMock>,
    path: Path<u64>,
    query: Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    recent(mock, FeedKind::Character, path.0, query.0, headers).await
}

async fn corporation_recent(
    State(mock): State<EsiMock>,
    path: Path<u64>,
    query: Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    recent(mock, FeedKind::Corporation, path.0, query.0, headers).await
}

async fn recent(
    mock: EsiMock,
    kind: FeedKind,
    entity: u64,
    query: HashMap<String, String>,
    headers: HeaderMap,
) -> Response {
    let page = match query.get("page").map(|page| page.parse::<usize>()) {
        None => 1,
        Some(Ok(page)) if page > 0 => page,
        _ => {
            return mock.respond(
                match kind {
                    FeedKind::Character => "char-killmail",
                    FeedKind::Corporation => "corp-killmail",
                },
                StatusCode::BAD_REQUEST,
                br#"{"error":"bad page"}"#.to_vec(),
                &[],
            );
        }
    };
    let feed = mock
        .state
        .lock()
        .expect("ESI mock mutex poisoned")
        .feeds
        .get(&(kind, entity))
        .cloned()
        .unwrap_or_default();
    let pages = feed.len().div_ceil(mock.config.page_size).max(1);
    let start = (page - 1).saturating_mul(mock.config.page_size);
    let items: Vec<Pair> = feed
        .iter()
        .skip(start)
        .take(mock.config.page_size)
        .map(|kill| Pair {
            killmail_id: kill.id,
            killmail_hash: kill.hash.clone(),
        })
        .collect();
    let serialized = serde_json::to_vec(&items).expect("recent feed JSON");
    let etag = format!("\"{:x}\"", Sha256::digest(&serialized));
    let expires = http_date(
        OffsetDateTime::now_utc() + time::Duration::seconds(mock.config.cache_secs as i64),
    );
    let modified = http_date(OffsetDateTime::now_utc());
    let extra = vec![
        (
            HeaderName::from_static("cache-control"),
            format!("public, max-age={}", mock.config.cache_secs),
        ),
        (HeaderName::from_static("etag"), etag.clone()),
        (HeaderName::from_static("expires"), expires),
        (HeaderName::from_static("last-modified"), modified),
        (HeaderName::from_static("x-pages"), pages.to_string()),
    ];
    if headers
        .get(header::IF_NONE_MATCH)
        .and_then(|value| value.to_str().ok())
        == Some(etag.as_str())
    {
        return mock.respond(
            match kind {
                FeedKind::Character => "char-killmail",
                FeedKind::Corporation => "corp-killmail",
            },
            StatusCode::NOT_MODIFIED,
            Vec::new(),
            &extra,
        );
    }
    if page > pages {
        return mock.respond(
            match kind {
                FeedKind::Character => "char-killmail",
                FeedKind::Corporation => "corp-killmail",
            },
            StatusCode::NOT_FOUND,
            br#"{"error":"page not found"}"#.to_vec(),
            &extra,
        );
    }
    mock.respond(
        match kind {
            FeedKind::Character => "char-killmail",
            FeedKind::Corporation => "corp-killmail",
        },
        StatusCode::OK,
        serialized,
        &extra,
    )
}

#[derive(Debug, Deserialize)]
struct ControlRequest {
    id: Option<u32>,
    character_id: Option<u64>,
    corporation_id: Option<u64>,
    hash: Option<String>,
    body: Option<Value>,
    #[serde(default = "default_feed")]
    feed: bool,
}

fn default_feed() -> bool {
    true
}

async fn control_insert(
    State(mock): State<EsiMock>,
    Json(request): Json<ControlRequest>,
) -> Response {
    let id = request.id.unwrap_or_else(|| {
        let mut state = mock.state.lock().expect("ESI mock mutex poisoned");
        let id = state.next_id;
        state.next_id = state.next_id.saturating_add(1);
        id
    });
    let character_id = request
        .character_id
        .or(Some(mock.config.default_character_id));
    let corporation_id = request
        .corporation_id
        .or(Some(mock.config.default_corporation_id));
    let kill = if let Some(body) = request.body {
        let hash = request.hash.unwrap_or_else(|| mock.generator.hash(id));
        let kill = mock.insert_body(
            id,
            hash,
            serde_json::to_vec(&body).expect("control body is JSON"),
        );
        if request.feed {
            let mut state = mock.state.lock().expect("ESI mock mutex poisoned");
            if let Some(character_id) = character_id {
                add_to_feed(&mut state, FeedKind::Character, character_id, kill.clone());
            }
            if let Some(corporation_id) = corporation_id {
                add_to_feed(
                    &mut state,
                    FeedKind::Corporation,
                    corporation_id,
                    kill.clone(),
                );
            }
        }
        kill
    } else if request.feed {
        mock.insert_for(id, character_id, corporation_id)
    } else {
        let kill = mock.generator.kill(id);
        mock.state
            .lock()
            .expect("ESI mock mutex poisoned")
            .kills
            .insert(id, kill.clone());
        kill
    };
    Json(json!({"id": kill.id, "hash": kill.hash})).into_response()
}

async fn control_state(State(mock): State<EsiMock>) -> Json<Value> {
    let state = mock.state.lock().expect("ESI mock mutex poisoned");
    Json(json!({
        "requests": state.requests,
        "kill_requests": state.kill_requests,
    }))
}

fn http_date(value: OffsetDateTime) -> String {
    value
        .format(&Rfc2822)
        .expect("HTTP date formats")
        .replace("+0000", "GMT")
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use serde_json::Value;
    use tower::ServiceExt as _;

    async fn body(response: Response) -> Vec<u8> {
        to_bytes(response.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap()
            .to_vec()
    }

    #[tokio::test]
    async fn killmail_hash_and_failure_headers() {
        let mock = EsiMock::with_config(EsiConfig {
            fail_rate: 1.0,
            error_limit_after: Some(1),
            ..EsiConfig::default()
        });
        let app = mock.router();
        let hash = mock.hash(7);
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::get(format!("/killmails/7/{hash}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(response.headers()["x-compatibility-date"], "2020-01-01");
        let response = app
            .oneshot(
                axum::http::Request::get(format!("/killmails/7/{hash}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::from_u16(420).unwrap());
        assert_eq!(response.headers()["x-esi-error-limit-reset"], "60");
    }

    #[tokio::test]
    async fn recent_pages_etags_and_character_lookup() {
        let mock = EsiMock::new(3);
        for id in 1..=3 {
            mock.insert(id);
        }
        let app = mock.router();
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::get("/characters/42/killmails/recent?page=1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["x-pages"], "1");
        assert!(response.headers().contains_key("expires"));
        let etag = response.headers()["etag"].to_str().unwrap().to_owned();
        let pairs: Vec<Pair> = serde_json::from_slice(&body(response).await).unwrap();
        assert_eq!(
            pairs
                .iter()
                .map(|pair| pair.killmail_id)
                .collect::<Vec<_>>(),
            [3, 2, 1]
        );
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::get("/characters/42/killmails/recent")
                    .header("if-none-match", etag)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
        let response = app
            .oneshot(
                axum::http::Request::get("/characters/42/")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let value: Value = serde_json::from_slice(&body(response).await).unwrap();
        assert_eq!(value["corporation_id"], 98_000_001);
    }

    #[tokio::test]
    async fn rate_limit_returns_429_and_retry_after() {
        let mock = EsiMock::with_config(EsiConfig {
            rate_limit: Some(RateLimit {
                capacity: 1,
                window: Duration::from_secs(10),
            }),
            ..EsiConfig::default()
        });
        let app = mock.router();
        let hash = mock.hash(9);
        let first = app
            .clone()
            .oneshot(
                axum::http::Request::get(format!("/killmails/9/{hash}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        let second = app
            .oneshot(
                axum::http::Request::get(format!("/killmails/9/{hash}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(second.headers()["retry-after"], "1");
        assert_eq!(second.headers()["x-ratelimit-remaining"], "0");
    }

    #[test]
    fn rate_limit_syntax() {
        let limit: RateLimit = "20/10s".parse().unwrap();
        assert_eq!(limit.capacity, 20);
        assert_eq!(limit.window, Duration::from_secs(10));
    }
}
