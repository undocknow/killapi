use axum::{
    Json, Router,
    extract::{Form, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use jsonwebtoken::{
    Algorithm, EncodingKey, Header,
    jwk::{Jwk, JwkSet},
};
use rsa::pkcs1::EncodeRsaPrivateKey as _;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, LazyLock, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};
use url::Url;

#[derive(Clone, Debug)]
pub struct SsoConfig {
    pub base_url: String,
    pub client_id: String,
    pub client_secret: String,
    pub character_id: u64,
    pub character_name: String,
    pub corporation_id: u64,
    pub expires_in: u64,
}

impl SsoConfig {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
            client_id: "test-client".into(),
            client_secret: "test-secret".into(),
            character_id: 42,
            character_name: "Test Character".into(),
            corporation_id: 98_000_001,
            expires_in: 3_600,
        }
    }
}

struct TestKey {
    encoding: EncodingKey,
    jwks: JwkSet,
}

static TEST_KEY: LazyLock<TestKey> = LazyLock::new(|| {
    let private = rsa::RsaPrivateKey::new(&mut rsa::rand_core::OsRng, 2_048)
        .expect("generate SSO test RSA key");
    let der = private.to_pkcs1_der().expect("encode SSO test RSA key");
    let encoding = EncodingKey::from_rsa_der(der.as_bytes());
    let mut jwk = Jwk::from_encoding_key(&encoding, Algorithm::RS256).expect("SSO test JWK");
    jwk.common.key_id = Some("test-key".into());
    TestKey {
        encoding,
        jwks: JwkSet { keys: vec![jwk] },
    }
});

#[derive(Clone)]
struct AuthorizationCode {
    scope: Vec<String>,
    character_id: u64,
    name: String,
    redirect_uri: String,
}

#[derive(Clone)]
struct RefreshToken {
    scope: Vec<String>,
    character_id: u64,
    name: String,
}

struct SsoState {
    codes: HashMap<String, AuthorizationCode>,
    refresh: HashMap<String, RefreshToken>,
    counter: u64,
    invalid_grant: bool,
    expires_in: u64,
    character_id: u64,
    character_name: String,
}

#[derive(Clone)]
pub struct SsoMock {
    config: SsoConfig,
    state: Arc<Mutex<SsoState>>,
}

impl SsoMock {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self::with_config(SsoConfig::new(base_url))
    }

    pub fn with_config(config: SsoConfig) -> Self {
        let state = SsoState {
            codes: HashMap::new(),
            refresh: HashMap::new(),
            counter: 0,
            invalid_grant: false,
            expires_in: config.expires_in,
            character_id: config.character_id,
            character_name: config.character_name.clone(),
        };
        Self {
            config,
            state: Arc::new(Mutex::new(state)),
        }
    }

    pub fn config(&self) -> &SsoConfig {
        &self.config
    }

    pub fn set_invalid_grant(&self, invalid: bool) {
        self.state
            .lock()
            .expect("SSO mock mutex poisoned")
            .invalid_grant = invalid;
    }

    pub fn set_expires_in(&self, seconds: u64) {
        self.state
            .lock()
            .expect("SSO mock mutex poisoned")
            .expires_in = seconds.max(1);
    }

    pub fn set_character(&self, id: u64, name: impl Into<String>) {
        let mut state = self.state.lock().expect("SSO mock mutex poisoned");
        state.character_id = id;
        state.character_name = name.into();
    }

    pub fn issue_token(&self, scope: &str) -> String {
        let state = self.state.lock().expect("SSO mock mutex poisoned");
        access_token(
            self,
            &state,
            scope.split_whitespace().map(str::to_owned).collect(),
            state.character_id,
            state.character_name.clone(),
        )
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route("/.well-known/oauth-authorization-server", get(metadata))
            .route("/authorize", get(authorize))
            .route("/token", post(token))
            .route("/jwks", get(jwks))
            .with_state(self.clone())
    }

    fn base_url(&self) -> String {
        self.config.base_url.trim_end_matches('/').to_owned()
    }
}

#[derive(Debug, Deserialize)]
struct AuthorizeQuery {
    client_id: Option<String>,
    redirect_uri: Option<String>,
    response_type: Option<String>,
    scope: Option<String>,
    state: Option<String>,
}

async fn metadata(State(mock): State<SsoMock>) -> Json<Value> {
    let base = mock.base_url();
    Json(json!({
        "issuer": "https://login.eveonline.com",
        "authorization_endpoint": format!("{base}/authorize"),
        "token_endpoint": format!("{base}/token"),
        "jwks_uri": format!("{base}/jwks"),
        "response_types_supported": ["code"],
        "grant_types_supported": ["authorization_code", "refresh_token"],
        "scopes_supported": [
            "esi-killmails.read_killmails.v1",
            "esi-killmails.read_corporation_killmails.v1"
        ]
    }))
}

async fn authorize(State(mock): State<SsoMock>, Query(query): Query<AuthorizeQuery>) -> Response {
    let (Some(client_id), Some(redirect_uri), Some(response_type), Some(state)) = (
        query.client_id,
        query.redirect_uri,
        query.response_type,
        query.state,
    ) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid_request"})),
        )
            .into_response();
    };
    if client_id != mock.config.client_id || response_type != "code" {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid_client"})),
        )
            .into_response();
    }
    let scope = query
        .scope
        .unwrap_or_else(|| "esi-killmails.read_killmails.v1".into())
        .split_whitespace()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let code = {
        let mut state_guard = mock.state.lock().expect("SSO mock mutex poisoned");
        state_guard.counter += 1;
        let code = format!("code-{}", state_guard.counter);
        let character_id = state_guard.character_id;
        let name = state_guard.character_name.clone();
        state_guard.codes.insert(
            code.clone(),
            AuthorizationCode {
                scope,
                character_id,
                name,
                redirect_uri: redirect_uri.clone(),
            },
        );
        code
    };
    let mut url = match Url::parse(&redirect_uri) {
        Ok(url) => url,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error":"invalid_redirect_uri"})),
            )
                .into_response();
        }
    };
    url.query_pairs_mut()
        .append_pair("code", &code)
        .append_pair("state", &state);
    (StatusCode::FOUND, [(header::LOCATION, url.to_string())]).into_response()
}

async fn jwks() -> Json<JwkSet> {
    Json(TEST_KEY.jwks.clone())
}

#[derive(Debug, Serialize)]
struct TokenResponse {
    access_token: String,
    refresh_token: String,
    expires_in: u64,
    token_type: &'static str,
}

async fn token(
    State(mock): State<SsoMock>,
    headers: HeaderMap,
    Form(form): Form<HashMap<String, String>>,
) -> Response {
    if !valid_basic_auth(&mock, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error":"invalid_client"})),
        )
            .into_response();
    }
    match form.get("grant_type").map(String::as_str) {
        Some("authorization_code") => authorization_code(mock, &form),
        Some("refresh_token") => refresh(mock, &form),
        _ => (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"unsupported_grant_type"})),
        )
            .into_response(),
    }
}

fn authorization_code(mock: SsoMock, form: &HashMap<String, String>) -> Response {
    let Some(code) = form.get("code") else {
        return invalid_grant();
    };
    let mut state = mock.state.lock().expect("SSO mock mutex poisoned");
    let Some(grant) = state.codes.remove(code) else {
        return invalid_grant();
    };
    if form
        .get("redirect_uri")
        .is_some_and(|uri| uri != &grant.redirect_uri)
    {
        return invalid_grant();
    }
    token_response(
        &mock,
        &mut state,
        grant.scope,
        grant.character_id,
        grant.name,
    )
}

fn refresh(mock: SsoMock, form: &HashMap<String, String>) -> Response {
    let Some(token) = form.get("refresh_token") else {
        return invalid_grant();
    };
    let mut state = mock.state.lock().expect("SSO mock mutex poisoned");
    if state.invalid_grant {
        return invalid_grant();
    }
    let Some(grant) = state.refresh.remove(token) else {
        return invalid_grant();
    };
    token_response(
        &mock,
        &mut state,
        grant.scope,
        grant.character_id,
        grant.name,
    )
}

fn token_response(
    mock: &SsoMock,
    state: &mut SsoState,
    scope: Vec<String>,
    character_id: u64,
    name: String,
) -> Response {
    state.counter += 1;
    let refresh_token = format!("refresh-{}", state.counter);
    state.refresh.insert(
        refresh_token.clone(),
        RefreshToken {
            scope: scope.clone(),
            character_id,
            name: name.clone(),
        },
    );
    let token = access_token(mock, state, scope, character_id, name);
    let response = TokenResponse {
        access_token: token,
        refresh_token,
        expires_in: state.expires_in,
        token_type: "Bearer",
    };
    Json(response).into_response()
}

fn access_token(
    mock: &SsoMock,
    state: &SsoState,
    scope: Vec<String>,
    character_id: u64,
    name: String,
) -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock")
        .as_secs();
    let claims = json!({
        "iss": "https://login.eveonline.com",
        "aud": [mock.config.client_id.as_str(), "EVE Online"],
        "sub": format!("CHARACTER:EVE:{character_id}"),
        "scp": scope,
        "name": name,
        "iat": now,
        "nbf": now.saturating_sub(1),
        "exp": now.saturating_add(state.expires_in)
    });
    let header = Header {
        kid: Some("test-key".into()),
        ..Header::new(Algorithm::RS256)
    };
    jsonwebtoken::encode(&header, &claims, &TEST_KEY.encoding).expect("sign SSO test token")
}

fn valid_basic_auth(mock: &SsoMock, headers: &HeaderMap) -> bool {
    let Some(value) = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let Some(encoded) = value.strip_prefix("Basic ") else {
        return false;
    };
    let Ok(decoded) = STANDARD.decode(encoded) else {
        return false;
    };
    let expected = format!("{}:{}", mock.config.client_id, mock.config.client_secret);
    decoded == expected.as_bytes()
}

fn invalid_grant() -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({"error":"invalid_grant"})),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use jsonwebtoken::{DecodingKey, Validation, decode};
    use tower::ServiceExt as _;

    fn basic(config: &SsoConfig) -> String {
        format!(
            "Basic {}",
            STANDARD.encode(format!("{}:{}", config.client_id, config.client_secret))
        )
    }

    #[tokio::test]
    async fn authorization_code_refresh_and_jwks() {
        let mock = SsoMock::new("http://sso.test");
        let app = mock.router();
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::get("/authorize?client_id=test-client&redirect_uri=http%3A%2F%2Fclient.test%2Fcallback&response_type=code&scope=esi-killmails.read_killmails.v1&state=abc")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FOUND);
        let location = response.headers()[header::LOCATION].to_str().unwrap();
        let url = Url::parse(location).unwrap();
        let code = url
            .query_pairs()
            .find(|(key, _)| key == "code")
            .unwrap()
            .1
            .into_owned();
        assert_eq!(
            url.query_pairs().find(|(key, _)| key == "state").unwrap().1,
            "abc"
        );
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::post("/token")
                    .header(header::AUTHORIZATION, basic(mock.config()))
                    .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                    .body(Body::from(format!("grant_type=authorization_code&code={code}&redirect_uri=http%3A%2F%2Fclient.test%2Fcallback")))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let token: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
                .unwrap();
        let access = token["access_token"].as_str().unwrap();
        let key = DecodingKey::from_jwk(&TEST_KEY.jwks.keys[0]).unwrap();
        let mut validation = Validation::new(Algorithm::RS256);
        validation.validate_aud = false;
        let claims: Value = decode(access, &key, &validation).unwrap().claims;
        assert_eq!(claims["sub"], "CHARACTER:EVE:42");
        assert_eq!(claims["scp"][0], "esi-killmails.read_killmails.v1");
        let refresh_token = token["refresh_token"].as_str().unwrap();
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::post("/token")
                    .header(header::AUTHORIZATION, basic(mock.config()))
                    .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                    .body(Body::from(format!(
                        "grant_type=refresh_token&refresh_token={refresh_token}"
                    )))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let response = app
            .oneshot(
                axum::http::Request::post("/token")
                    .header(header::AUTHORIZATION, basic(mock.config()))
                    .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                    .body(Body::from(format!(
                        "grant_type=refresh_token&refresh_token={refresh_token}"
                    )))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
}
