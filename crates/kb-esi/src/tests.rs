use crate::api::SESSION_COOKIE;
use crate::config::Config;
use crate::crypto::{Session, SessionCodec, TokenCipher};
use crate::db::{AuthorizationInput, Database, DeleteOutcome, FeedKind};
use crate::poller::Poller;
use crate::service::{Esi, Secrets};
use async_trait::async_trait;
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, Request, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Form, Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use http_body_util::BodyExt as _;
use jsonwebtoken::jwk::{Jwk, JwkSet};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use kb_core::store::{Event, FormatInfo, Record, RemoteState, StoreError, StoreView};
use rsa::pkcs1::EncodeRsaPrivateKey as _;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, LazyLock, Mutex};
use tempfile::TempDir;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc2822;
use tokio::task::JoinHandle;
use tower::ServiceExt as _;

#[test]
fn encrypted_token_rotation_and_aad() {
    let old = [7_u8; 32];
    let new = [9_u8; 32];
    let old_cipher = TokenCipher::new(old, None).unwrap();
    let blob = old_cipher.encrypt(42, "refresh-token");
    assert!(!blob.windows(13).any(|window| window == b"refresh-token"));
    let rotated = TokenCipher::new(new, Some(old)).unwrap();
    assert_eq!(rotated.decrypt(42, &blob).unwrap(), "refresh-token");
    assert!(rotated.decrypt(43, &blob).is_err());
    let new_blob = rotated.encrypt(42, "new-token");
    assert_eq!(rotated.decrypt(42, &new_blob).unwrap(), "new-token");
    assert!(
        TokenCipher::new(new, None)
            .unwrap()
            .decrypt(42, &blob)
            .is_err()
    );
}

#[test]
fn session_hmac_and_expiry() {
    let codec = SessionCodec::new([3_u8; 32]);
    let session = Session {
        cid: 42,
        name: "Tester".into(),
        exp: 1_000,
    };
    let cookie = codec.encode(&session);
    assert_eq!(codec.decode(&cookie, 999), Some(session));
    assert_eq!(codec.decode(&cookie, 1_000), None);
    let mut tampered = cookie.into_bytes();
    let last = tampered.len() - 1;
    tampered[last] = if tampered[last] == b'A' { b'B' } else { b'A' };
    let tampered = String::from_utf8(tampered).unwrap();
    assert!(codec.decode(&tampered, 999).is_none());
}

#[test]
fn environment_keys_are_standard_base64() {
    let key = STANDARD.encode([11_u8; 32]);
    assert_eq!(
        crate::crypto::decode_key("TEST", &key).unwrap(),
        [11_u8; 32]
    );
    assert!(crate::crypto::decode_key("TEST", "short").is_err());
}

#[derive(Default)]
struct KnownStore {
    ids: Mutex<HashSet<u32>>,
}

#[async_trait]
impl StoreView for KnownStore {
    async fn has(&self, id: u32) -> Result<bool, StoreError> {
        Ok(self.ids.lock().unwrap().contains(&id))
    }
    async fn get(&self, _id: u32) -> Result<Option<Record>, StoreError> {
        Ok(None)
    }
    async fn events_after(&self, _seq: u64, _limit: usize) -> Result<Vec<Event>, StoreError> {
        Ok(Vec::new())
    }
    async fn high_seq(&self) -> Result<u64, StoreError> {
        Ok(0)
    }
    async fn status(&self) -> Result<RemoteState, StoreError> {
        Ok(RemoteState::default())
    }
    async fn format(&self, _id: u16) -> Result<Option<FormatInfo>, StoreError> {
        Ok(None)
    }
    async fn iter_pack(&self, _pack_no: u32) -> Result<Vec<Record>, StoreError> {
        Ok(Vec::new())
    }
    async fn iter_unsealed(&self) -> Result<Vec<Record>, StoreError> {
        Ok(Vec::new())
    }
}

struct TestKey {
    encoding: EncodingKey,
    jwks: JwkSet,
}

static TEST_KEY: LazyLock<TestKey> = LazyLock::new(|| {
    let private = rsa::RsaPrivateKey::new(&mut rsa::rand_core::OsRng, 2_048).unwrap();
    let der = private.to_pkcs1_der().unwrap();
    let encoding = EncodingKey::from_rsa_der(der.as_bytes());
    let mut jwk = Jwk::from_encoding_key(&encoding, Algorithm::RS256).unwrap();
    jwk.common.key_id = Some("test-key".into());
    TestKey {
        encoding,
        jwks: JwkSet { keys: vec![jwk] },
    }
});

fn test_key() -> &'static TestKey {
    &TEST_KEY
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ClaimMode {
    Valid,
    WrongAud,
    WrongIss,
    Expired,
    WrongSub,
    WrongScope,
}

#[derive(Clone)]
struct FeedResponse {
    status: StatusCode,
    body: Value,
    headers: Vec<(String, String)>,
}

impl FeedResponse {
    fn ok(body: Value) -> Self {
        Self {
            status: StatusCode::OK,
            body,
            headers: Vec::new(),
        }
    }

    fn status(status: StatusCode) -> Self {
        Self {
            status,
            body: Value::Null,
            headers: Vec::new(),
        }
    }

    fn header(mut self, name: &str, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

#[derive(Debug)]
struct FeedRequest {
    kind: String,
    entity: i64,
    page: u32,
    if_none_match: Option<String>,
}

struct MockState {
    mode: ClaimMode,
    expires_in: i64,
    invalid_grant: bool,
    current_kind: FeedKind,
    current_refresh: String,
    refresh_count: usize,
    refresh_requests: Vec<String>,
    corporation_id: i64,
    corporation_lookups: usize,
    feeds: HashMap<String, VecDeque<FeedResponse>>,
    feed_requests: Vec<FeedRequest>,
    enqueued: Vec<Value>,
}

impl MockState {
    fn new() -> Self {
        Self {
            mode: ClaimMode::Valid,
            expires_in: 3_600,
            invalid_grant: false,
            current_kind: FeedKind::Character,
            current_refresh: "refresh-1".into(),
            refresh_count: 0,
            refresh_requests: Vec::new(),
            corporation_id: 900,
            corporation_lookups: 0,
            feeds: HashMap::new(),
            feed_requests: Vec::new(),
            enqueued: Vec::new(),
        }
    }

    fn push_feed(&mut self, kind: FeedKind, entity: i64, page: u32, response: FeedResponse) {
        self.feeds
            .entry(format!("{}:{entity}:{page}", kind.as_str()))
            .or_default()
            .push_back(response);
    }
}

struct MockServer {
    url: String,
    state: Arc<Mutex<MockState>>,
    task: JoinHandle<()>,
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl MockServer {
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let state = Arc::new(Mutex::new(MockState::new()));
        let app = Router::new()
            .route("/.well-known/oauth-authorization-server", get(metadata))
            .route("/jwks", get(jwks))
            .route("/token", post(token))
            .route("/characters/{id}/", get(character))
            .route("/characters/{id}/killmails/recent", get(character_feed))
            .route("/corporations/{id}/killmails/recent", get(corporation_feed))
            .route("/internal/v1/enqueue", post(enqueue))
            .with_state((state.clone(), url.clone()));
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self { url, state, task }
    }
}

type MockExtractor = State<(Arc<Mutex<MockState>>, String)>;

async fn metadata(State((_, base)): MockExtractor) -> Json<Value> {
    Json(json!({
        "authorization_endpoint": format!("{base}/authorize"),
        "token_endpoint": format!("{base}/token"),
        "jwks_uri": format!("{base}/jwks")
    }))
}

async fn jwks() -> Json<JwkSet> {
    Json(test_key().jwks.clone())
}

fn access_token(state: &MockState, kind: FeedKind) -> String {
    let now = OffsetDateTime::now_utc().unix_timestamp();
    let mut audience = vec!["client".to_owned(), "EVE Online".to_owned()];
    let mut issuer = "https://login.eveonline.com";
    let mut subject = "CHARACTER:EVE:42";
    let mut exp = now + 3_600;
    let mut scope = kind.scope();
    match state.mode {
        ClaimMode::Valid => {}
        ClaimMode::WrongAud => audience[0] = "wrong-client".into(),
        ClaimMode::WrongIss => issuer = "https://issuer.invalid",
        ClaimMode::Expired => exp = now - 10,
        ClaimMode::WrongSub => subject = "CHARACTER:EVE:0042",
        ClaimMode::WrongScope => {
            scope = if kind == FeedKind::Character {
                FeedKind::Corporation.scope()
            } else {
                FeedKind::Character.scope()
            };
        }
    }
    let claims = json!({
        "iss": issuer,
        "aud": audience,
        "sub": subject,
        "scp": [scope],
        "exp": exp,
        "name": "Tester"
    });
    let mut header = Header::new(Algorithm::RS256);
    header.kid = Some("test-key".into());
    jsonwebtoken::encode(&header, &claims, &test_key().encoding).unwrap()
}

async fn token(
    State((state, _)): MockExtractor,
    Form(form): Form<HashMap<String, String>>,
) -> Response {
    let mut state = state.lock().unwrap();
    let grant = form.get("grant_type").map(String::as_str);
    if grant == Some("authorization_code") {
        let code = form.get("code").map(String::as_str).unwrap_or("");
        state.current_kind = match code {
            "code-character" => FeedKind::Character,
            "code-corporation" => FeedKind::Corporation,
            _ => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error":"invalid_grant"})),
                )
                    .into_response();
            }
        };
    } else if grant == Some("refresh_token") {
        let supplied = form.get("refresh_token").cloned().unwrap_or_default();
        state.refresh_requests.push(supplied.clone());
        if state.invalid_grant || supplied != state.current_refresh {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error":"invalid_grant"})),
            )
                .into_response();
        }
        state.refresh_count += 1;
        state.current_refresh = format!("refresh-{}", state.refresh_count + 1);
    } else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"unsupported_grant_type"})),
        )
            .into_response();
    }
    let kind = state.current_kind;
    let token = access_token(&state, kind);
    Json(json!({
        "access_token": token,
        "refresh_token": state.current_refresh,
        "expires_in": state.expires_in,
        "token_type": "Bearer"
    }))
    .into_response()
}

async fn character(State((state, _)): MockExtractor, Path(_id): Path<i64>) -> Json<Value> {
    let mut state = state.lock().unwrap();
    state.corporation_lookups += 1;
    Json(json!({"corporation_id": state.corporation_id}))
}

async fn character_feed(
    state: MockExtractor,
    Path(id): Path<i64>,
    query: Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    feed(state, FeedKind::Character, id, query, headers).await
}

async fn corporation_feed(
    state: MockExtractor,
    Path(id): Path<i64>,
    query: Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    feed(state, FeedKind::Corporation, id, query, headers).await
}

async fn feed(
    State((state, _)): MockExtractor,
    kind: FeedKind,
    entity: i64,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let page = query
        .get("page")
        .and_then(|page| page.parse().ok())
        .unwrap_or(1);
    let key = format!("{}:{entity}:{page}", kind.as_str());
    let response = {
        let mut state = state.lock().unwrap();
        state.feed_requests.push(FeedRequest {
            kind: kind.as_str().into(),
            entity,
            page,
            if_none_match: headers
                .get("if-none-match")
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned),
        });
        state
            .feeds
            .get_mut(&key)
            .and_then(VecDeque::pop_front)
            .unwrap_or_else(|| FeedResponse::ok(json!([])))
    };
    let mut http = Response::new(Body::from(response.body.to_string()));
    *http.status_mut() = response.status;
    for (name, value) in response.headers {
        http.headers_mut().insert(
            header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            header::HeaderValue::from_str(&value).unwrap(),
        );
    }
    http
}

async fn enqueue(State((state, _)): MockExtractor, Json(request): Json<Value>) -> Json<Value> {
    let count = request["items"].as_array().map_or(0, Vec::len);
    state.lock().unwrap().enqueued.push(request);
    Json(json!({"queued": count, "known": 0, "pending": 0}))
}

struct Fixture {
    _temp: TempDir,
    service: Arc<Esi>,
    db: Database,
    store: Arc<KnownStore>,
    mock: MockServer,
}

async fn fixture() -> Fixture {
    let mock = MockServer::start().await;
    let temp = tempfile::tempdir().unwrap();
    let mut config = Config::default();
    config.data_dir = temp.path().to_owned();
    config.ingest_url = mock.url.clone();
    config.store_view = format!("file:{}", temp.path().display());
    config.base_url = mock.url.clone();
    config.user_agent = "kb-esi-tests/1 contact@example.invalid".into();
    config.sso.client_id = "client".into();
    config.sso.redirect_uri = "https://killboard.invalid/auth/callback".into();
    config.sso.metadata_url = format!("{}/.well-known/oauth-authorization-server", mock.url);
    let db = Database::open(&config.database_path()).await.unwrap();
    let store = Arc::new(KnownStore::default());
    let secrets = Secrets {
        client_secret: Arc::from("secret"),
        session_key: [1_u8; 32],
        token_key: [2_u8; 32],
        previous_token_key: None,
    };
    let service = Esi::new(config, db.clone(), store.clone(), secrets).unwrap();
    Fixture {
        _temp: temp,
        service,
        db,
        store,
        mock,
    }
}

async fn request(
    fixture: &Fixture,
    method: &str,
    uri: &str,
    cookie: Option<&str>,
    csrf: bool,
) -> Response {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(cookie) = cookie {
        builder = builder.header(header::COOKIE, format!("{SESSION_COOKIE}={cookie}"));
    }
    if csrf {
        builder = builder.header("x-requested-with", "kb");
    }
    crate::api::router(fixture.service.clone())
        .oneshot(builder.body(Body::empty()).unwrap())
        .await
        .unwrap()
}

async fn login_state(fixture: &Fixture, kind: FeedKind) -> String {
    let response = request(
        fixture,
        "GET",
        &format!("/auth/login?kind={}", kind.as_str()),
        None,
        false,
    )
    .await;
    assert_eq!(response.status(), StatusCode::FOUND);
    let location = response.headers()[header::LOCATION].to_str().unwrap();
    let url = url::Url::parse(location).unwrap();
    let query: HashMap<_, _> = url.query_pairs().into_owned().collect();
    assert_eq!(query["scope"], kind.scope());
    assert_eq!(query["response_type"], "code");
    query["state"].clone()
}

async fn callback(fixture: &Fixture, kind: FeedKind) -> Response {
    let state = login_state(fixture, kind).await;
    request(
        fixture,
        "GET",
        &format!("/auth/callback?code=code-{}&state={state}", kind.as_str()),
        None,
        false,
    )
    .await
}

fn session_cookie(response: &Response) -> String {
    response.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .strip_prefix("kb_session=")
        .unwrap()
        .to_owned()
}

async fn full_login(fixture: &Fixture, kind: FeedKind) -> String {
    let response = callback(fixture, kind).await;
    assert_eq!(
        response.status(),
        StatusCode::SEE_OTHER,
        "{:?}",
        response.headers()
    );
    session_cookie(&response)
}

async fn body_json(response: Response) -> Value {
    let body = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&body).unwrap()
}

fn pairs(ids: &[u32]) -> Value {
    json!(
        ids.iter()
            .map(|id| json!({"killmail_id": id, "killmail_hash": format!("{id:040x}")}))
            .collect::<Vec<_>>()
    )
}

fn enqueued_ids(fixture: &Fixture) -> Vec<u32> {
    fixture
        .mock
        .state
        .lock()
        .unwrap()
        .enqueued
        .iter()
        .flat_map(|request| {
            request["items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|item| item["id"].as_u64().unwrap() as u32)
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn full_login_feed_pagination_has_filter_and_enqueue() {
    let fixture = fixture().await;
    fixture.store.ids.lock().unwrap().insert(2);
    fixture.mock.state.lock().unwrap().push_feed(
        FeedKind::Character,
        42,
        1,
        FeedResponse::ok(pairs(&[3, 2]))
            .header("x-pages", "2")
            .header("etag", "\"page-1\""),
    );
    fixture.mock.state.lock().unwrap().push_feed(
        FeedKind::Character,
        42,
        2,
        FeedResponse::ok(pairs(&[4, 5])).header("x-pages", "2"),
    );
    let cookie = full_login(&fixture, FeedKind::Character).await;
    let set_cookie = request(&fixture, "GET", "/auth/me", Some(&cookie), false).await;
    assert_eq!(set_cookie.status(), StatusCode::OK);
    assert!(
        Poller::new(fixture.service.clone())
            .poll_feed_now(FeedKind::Character, 42)
            .await
            .unwrap()
    );
    assert_eq!(enqueued_ids(&fixture), vec![3, 4, 5]);
    let state = fixture.mock.state.lock().unwrap();
    assert_eq!(state.feed_requests.len(), 2);
    assert_eq!(state.feed_requests[0].kind, "character");
    assert_eq!(state.feed_requests[0].page, 1);
    assert_eq!(state.feed_requests[1].page, 2);
    assert!(
        state
            .enqueued
            .iter()
            .all(|request| request["source"] == "esi_feed")
    );
    drop(state);
    let feed = fixture
        .db
        .feed(FeedKind::Character, 42)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(feed.status, "active");
    assert_eq!(feed.last_new_kills, 3);
    assert_eq!(feed.highest_seen_id, 5);
    assert_eq!(feed.etag.as_deref(), Some("\"page-1\""));
    let me = body_json(request(&fixture, "GET", "/auth/me", Some(&cookie), false).await).await;
    assert_eq!(me["character_id"], 42);
    assert_eq!(me["authorizations"][0]["kind"], "character");
    assert_eq!(me["authorizations"][0]["last_new_kills"], 3);
}

#[tokio::test]
async fn state_replay_cookie_attributes_tampering_and_logout_csrf() {
    let fixture = fixture().await;
    let state = login_state(&fixture, FeedKind::Character).await;
    let response = request(
        &fixture,
        "GET",
        &format!("/auth/callback?code=code-character&state={state}"),
        None,
        false,
    )
    .await;
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    let attributes = response.headers()[header::SET_COOKIE].to_str().unwrap();
    for expected in [
        "Path=/auth",
        "HttpOnly",
        "Secure",
        "SameSite=Lax",
        "Max-Age=3600",
    ] {
        assert!(attributes.contains(expected), "{attributes}");
    }
    let cookie = session_cookie(&response);
    let replay = request(
        &fixture,
        "GET",
        &format!("/auth/callback?code=code-character&state={state}"),
        None,
        false,
    )
    .await;
    assert_eq!(replay.status(), StatusCode::BAD_REQUEST);
    let mut tampered = cookie.clone().into_bytes();
    let last = tampered.len() - 1;
    tampered[last] = if tampered[last] == b'A' { b'B' } else { b'A' };
    let tampered = String::from_utf8(tampered).unwrap();
    assert_eq!(
        request(&fixture, "GET", "/auth/me", Some(&tampered), false)
            .await
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        request(&fixture, "POST", "/auth/logout", Some(&cookie), false)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    let logout = request(&fixture, "POST", "/auth/logout", Some(&cookie), true).await;
    assert_eq!(logout.status(), StatusCode::NO_CONTENT);
    assert!(
        logout.headers()[header::SET_COOKIE]
            .to_str()
            .unwrap()
            .contains("Max-Age=0")
    );
}

#[tokio::test]
async fn jwt_aud_issuer_exp_subject_and_distinct_scopes_are_validated() {
    for mode in [
        ClaimMode::WrongAud,
        ClaimMode::WrongIss,
        ClaimMode::Expired,
        ClaimMode::WrongSub,
        ClaimMode::WrongScope,
    ] {
        let fixture = fixture().await;
        fixture.mock.state.lock().unwrap().mode = mode;
        let response = callback(&fixture, FeedKind::Character).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{mode:?}");
        assert!(fixture.db.auth(42).await.unwrap().is_none(), "{mode:?}");
    }
    let fixture = fixture().await;
    fixture.mock.state.lock().unwrap().mode = ClaimMode::WrongScope;
    let response = callback(&fixture, FeedKind::Corporation).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn refresh_rotates_refresh_token_and_invalid_grant_needs_reauth() {
    let fixture = fixture().await;
    fixture.mock.state.lock().unwrap().expires_in = 1;
    full_login(&fixture, FeedKind::Character).await;
    let raw: Vec<u8> = sqlx::query_scalar("SELECT token_blob FROM auth WHERE character_id = 42")
        .fetch_one(fixture.db.pool())
        .await
        .unwrap();
    assert!(!raw.windows(9).any(|window| window == b"refresh-1"));
    assert_eq!(
        fixture.service.cipher().decrypt(42, &raw).unwrap(),
        "refresh-1"
    );
    Poller::new(fixture.service.clone())
        .poll_feed_now(FeedKind::Character, 42)
        .await
        .unwrap();
    let state = fixture.mock.state.lock().unwrap();
    assert_eq!(state.refresh_requests, vec!["refresh-1"]);
    drop(state);
    let rotated: Vec<u8> =
        sqlx::query_scalar("SELECT token_blob FROM auth WHERE character_id = 42")
            .fetch_one(fixture.db.pool())
            .await
            .unwrap();
    assert_eq!(
        fixture.service.cipher().decrypt(42, &rotated).unwrap(),
        "refresh-2"
    );
    assert!(!rotated.windows(9).any(|window| window == b"refresh-2"));
    fixture.mock.state.lock().unwrap().invalid_grant = true;
    fixture
        .db
        .update_access_token(42, "expired-access", crate::service::now(), None)
        .await
        .unwrap();
    Poller::new(fixture.service.clone())
        .poll_feed_now(FeedKind::Character, 42)
        .await
        .unwrap();
    let feed = fixture
        .db
        .feed(FeedKind::Character, 42)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(feed.status, "needs_reauth");
    assert_eq!(
        fixture.mock.state.lock().unwrap().refresh_requests,
        vec!["refresh-1", "refresh-2"]
    );
}

#[tokio::test]
async fn second_401_after_one_refresh_needs_reauth() {
    let fixture = fixture().await;
    full_login(&fixture, FeedKind::Character).await;
    fixture.mock.state.lock().unwrap().push_feed(
        FeedKind::Character,
        42,
        1,
        FeedResponse::status(StatusCode::UNAUTHORIZED),
    );
    fixture.mock.state.lock().unwrap().push_feed(
        FeedKind::Character,
        42,
        1,
        FeedResponse::status(StatusCode::UNAUTHORIZED),
    );
    Poller::new(fixture.service.clone())
        .poll_feed_now(FeedKind::Character, 42)
        .await
        .unwrap();
    let feed = fixture
        .db
        .feed(FeedKind::Character, 42)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(feed.status, "needs_reauth");
    let state = fixture.mock.state.lock().unwrap();
    assert_eq!(state.refresh_requests, vec!["refresh-1"]);
    assert_eq!(state.feed_requests.len(), 2);
}

#[tokio::test]
async fn corporation_forbidden_role_is_persisted() {
    let fixture = fixture().await;
    fixture.mock.state.lock().unwrap().push_feed(
        FeedKind::Corporation,
        900,
        1,
        FeedResponse::status(StatusCode::FORBIDDEN),
    );
    full_login(&fixture, FeedKind::Corporation).await;
    Poller::new(fixture.service.clone())
        .poll_feed_now(FeedKind::Corporation, 900)
        .await
        .unwrap();
    let feed = fixture
        .db
        .feed(FeedKind::Corporation, 900)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(feed.status, "forbidden_role");
}

#[tokio::test]
async fn etag_304_expires_and_rate_limit_schedule() {
    let fixture = fixture().await;
    let expires = OffsetDateTime::now_utc() + time::Duration::seconds(600);
    fixture.mock.state.lock().unwrap().push_feed(
        FeedKind::Character,
        42,
        1,
        FeedResponse::ok(pairs(&[8]))
            .header("etag", "\"v1\"")
            .header("expires", expires.format(&Rfc2822).unwrap())
            .header("x-ratelimit-remaining", "4")
            .header("x-ratelimit-reset", "700"),
    );
    full_login(&fixture, FeedKind::Character).await;
    let before = crate::service::now();
    Poller::new(fixture.service.clone())
        .poll_feed_now(FeedKind::Character, 42)
        .await
        .unwrap();
    let feed = fixture
        .db
        .feed(FeedKind::Character, 42)
        .await
        .unwrap()
        .unwrap();
    assert!(
        feed.next_poll_at >= before + 700 && feed.next_poll_at <= before + 735,
        "{} {before}",
        feed.next_poll_at
    );
    let later = OffsetDateTime::now_utc() + time::Duration::seconds(300);
    fixture.mock.state.lock().unwrap().push_feed(
        FeedKind::Character,
        42,
        1,
        FeedResponse::status(StatusCode::NOT_MODIFIED)
            .header("expires", later.format(&Rfc2822).unwrap()),
    );
    Poller::new(fixture.service.clone())
        .poll_feed_now(FeedKind::Character, 42)
        .await
        .unwrap();
    let feed = fixture
        .db
        .feed(FeedKind::Character, 42)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(feed.last_new_kills, 0);
    assert_eq!(feed.etag.as_deref(), Some("\"v1\""));
    assert!(feed.next_poll_at >= before + 300);
    assert_eq!(enqueued_ids(&fixture), vec![8]);
    let state = fixture.mock.state.lock().unwrap();
    assert_eq!(
        state.feed_requests[1].if_none_match.as_deref(),
        Some("\"v1\"")
    );
}

#[tokio::test]
async fn server_errors_backoff_and_429_honors_retry_after() {
    let fixture = fixture().await;
    full_login(&fixture, FeedKind::Character).await;
    fixture.mock.state.lock().unwrap().push_feed(
        FeedKind::Character,
        42,
        1,
        FeedResponse::status(StatusCode::INTERNAL_SERVER_ERROR),
    );
    let before = crate::service::now();
    Poller::new(fixture.service.clone())
        .poll_feed_now(FeedKind::Character, 42)
        .await
        .unwrap();
    let feed = fixture
        .db
        .feed(FeedKind::Character, 42)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(feed.failures, 1);
    assert!(feed.next_poll_at >= before + 60 && feed.next_poll_at <= before + 65);
    fixture.mock.state.lock().unwrap().push_feed(
        FeedKind::Character,
        42,
        1,
        FeedResponse::status(StatusCode::TOO_MANY_REQUESTS).header("retry-after", "77"),
    );
    Poller::new(fixture.service.clone())
        .poll_feed_now(FeedKind::Character, 42)
        .await
        .unwrap();
    let feed = fixture
        .db
        .feed(FeedKind::Character, 42)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(feed.failures, 1);
    assert_eq!(feed.status, "active");
    assert!(feed.next_poll_at >= before + 77);
}

#[tokio::test]
async fn corporation_daily_reresolution_moves_feed_and_resets_etag() {
    let fixture = fixture().await;
    fixture.mock.state.lock().unwrap().push_feed(
        FeedKind::Corporation,
        900,
        1,
        FeedResponse::ok(pairs(&[9])).header("etag", "\"old-corp\""),
    );
    full_login(&fixture, FeedKind::Corporation).await;
    Poller::new(fixture.service.clone())
        .poll_feed_now(FeedKind::Corporation, 900)
        .await
        .unwrap();
    fixture.mock.state.lock().unwrap().corporation_id = 901;
    fixture.mock.state.lock().unwrap().push_feed(
        FeedKind::Corporation,
        901,
        1,
        FeedResponse::status(StatusCode::NOT_MODIFIED),
    );
    sqlx::query("UPDATE auth SET corporation_resolved_at = 0 WHERE character_id = 42")
        .execute(fixture.db.pool())
        .await
        .unwrap();
    Poller::new(fixture.service.clone())
        .poll_feed_now(FeedKind::Corporation, 900)
        .await
        .unwrap();
    assert!(
        fixture
            .db
            .feed(FeedKind::Corporation, 900)
            .await
            .unwrap()
            .is_none()
    );
    let feed = fixture
        .db
        .feed(FeedKind::Corporation, 901)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(feed.etag, None);
    assert_eq!(feed.highest_seen_id, 0);
    let auth = fixture.db.auth(42).await.unwrap().unwrap();
    assert_eq!(auth.corporation_id, Some(901));
    let state = fixture.mock.state.lock().unwrap();
    assert_eq!(state.feed_requests.last().unwrap().entity, 901);
    assert_eq!(state.feed_requests.last().unwrap().if_none_match, None);
    assert!(state.corporation_lookups >= 2);
}

#[tokio::test]
async fn delete_requires_csrf_and_ownership_and_stops_polling() {
    let fixture = fixture().await;
    let cookie = full_login(&fixture, FeedKind::Character).await;
    let other = AuthorizationInput {
        character_id: 99,
        character_name: "Other".into(),
        token_blob: fixture.service.cipher().encrypt(99, "other-refresh"),
        scopes: FeedKind::Character.scope().into(),
        corporation_id: None,
        access_token: "other-access".into(),
        access_expires_at: crate::service::now() + 3_600,
        kind: FeedKind::Character,
        entity_id: 99,
    };
    fixture
        .db
        .authorize(&other, crate::service::now())
        .await
        .unwrap();
    assert_eq!(
        request(
            &fixture,
            "DELETE",
            "/auth/authorizations/character/42",
            Some(&cookie),
            false
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        request(
            &fixture,
            "DELETE",
            "/auth/authorizations/character/99",
            Some(&cookie),
            true
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    fixture
        .db
        .set_status(FeedKind::Character, 42, "disabled")
        .await
        .unwrap();
    assert!(
        !Poller::new(fixture.service.clone())
            .poll_feed_now(FeedKind::Character, 42)
            .await
            .unwrap()
    );
    assert!(fixture.mock.state.lock().unwrap().feed_requests.is_empty());
    assert_eq!(
        request(
            &fixture,
            "DELETE",
            "/auth/authorizations/character/42",
            Some(&cookie),
            true
        )
        .await
        .status(),
        StatusCode::NO_CONTENT
    );
    assert!(fixture.db.auth(42).await.unwrap().is_none());
    assert!(
        !Poller::new(fixture.service.clone())
            .poll_feed_now(FeedKind::Character, 42)
            .await
            .unwrap()
    );
    assert_eq!(
        fixture
            .db
            .delete_authorization(42, FeedKind::Character, 42)
            .await
            .unwrap(),
        DeleteOutcome::NotFound
    );
}
