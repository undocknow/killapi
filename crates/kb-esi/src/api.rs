use crate::crypto::Session;
use crate::db::{AuthorizationInput, DeleteOutcome, FeedKind};
use crate::service::{Esi, PendingState, now};
use crate::sso::ExchangeError;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use kb_core::http::{ApiError, CacheControl, open_cors};
use rand::RngCore as _;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use url::Url;

const STATE_TTL_SECS: i64 = 600;
pub const SESSION_COOKIE: &str = "kb_session";

pub fn router(service: Arc<Esi>) -> Router {
    Router::new()
        .route("/auth/login", get(login))
        .route("/auth/callback", get(callback))
        .route("/auth/me", get(me))
        .route("/auth/logout", post(logout))
        .route(
            "/auth/authorizations/{kind}/{entity_id}",
            delete(remove_authorization),
        )
        .layer(
            open_cors()
                .allow_credentials(true)
                .allow_origin(tower_http::cors::AllowOrigin::mirror_request())
                .allow_methods(tower_http::cors::AllowMethods::mirror_request())
                .allow_headers(tower_http::cors::AllowHeaders::mirror_request())
                .expose_headers([
                    header::CONTENT_TYPE,
                    header::CACHE_CONTROL,
                    header::LOCATION,
                    header::LINK,
                    header::RETRY_AFTER,
                    header::ETAG,
                ]),
        )
        .with_state(service)
}

#[derive(Deserialize)]
struct LoginQuery {
    #[serde(default)]
    kind: String,
}

async fn login(
    State(service): State<Arc<Esi>>,
    Query(query): Query<LoginQuery>,
) -> Result<Response, ApiError> {
    let kind = FeedKind::parse(&query.kind)
        .ok_or_else(|| ApiError::bad_request("kind must be character or corporation"))?;
    let metadata = service.sso.metadata().await.map_err(upstream)?;
    let mut random = [0_u8; 32];
    let state = loop {
        rand::rng().fill_bytes(&mut random);
        let state = URL_SAFE_NO_PAD.encode(random);
        let mut pending = service.pending_states.lock().expect("pending state mutex");
        pending.retain(|_, pending| pending.expires_at > now());
        if !pending.contains_key(&state) {
            pending.insert(
                state.clone(),
                PendingState {
                    kind,
                    expires_at: now() + STATE_TTL_SECS,
                },
            );
            break state;
        }
    };
    let mut location = Url::parse(&metadata.authorization_endpoint)
        .map_err(|_| upstream_message("invalid authorization endpoint"))?;
    location
        .query_pairs_mut()
        .append_pair("response_type", "code")
        .append_pair("client_id", &service.config.sso.client_id)
        .append_pair("redirect_uri", &service.config.sso.redirect_uri)
        .append_pair("scope", kind.scope())
        .append_pair("state", &state);
    let mut response = StatusCode::FOUND.into_response();
    response.headers_mut().insert(
        header::LOCATION,
        HeaderValue::from_str(location.as_str())
            .map_err(|_| upstream_message("invalid authorization endpoint"))?,
    );
    Ok(response)
}

#[derive(Deserialize)]
struct CallbackQuery {
    #[serde(default)]
    code: String,
    #[serde(default)]
    state: String,
}

async fn callback(
    State(service): State<Arc<Esi>>,
    Query(query): Query<CallbackQuery>,
) -> Result<Response, ApiError> {
    if query.code.is_empty() || query.state.is_empty() {
        return Err(ApiError::bad_request("code and state are required"));
    }
    let kind = {
        let mut pending = service.pending_states.lock().expect("pending state mutex");
        match pending.remove(&query.state) {
            Some(state) if state.expires_at > now() => state.kind,
            _ => return Err(ApiError::bad_request("invalid or expired state")),
        }
    };
    let token = service
        .sso
        .exchange_code(&query.code)
        .await
        .map_err(exchange_error)?;
    let refresh_token = token
        .refresh_token
        .as_deref()
        .filter(|token| !token.is_empty())
        .ok_or_else(|| ApiError::bad_request("token response has no refresh token"))?;
    let identity = service
        .sso
        .validate_access_token(&token.access_token, kind)
        .await
        .map_err(|error| {
            tracing::warn!(%error, "invalid SSO access token");
            ApiError::bad_request("invalid SSO access token")
        })?;
    let corporation_id = if kind == FeedKind::Corporation {
        Some(
            service
                .corporation_id(identity.character_id)
                .await
                .map_err(upstream)?,
        )
    } else {
        None
    };
    let input = AuthorizationInput {
        character_id: identity.character_id,
        character_name: identity.name.clone(),
        token_blob: service.cipher.encrypt(identity.character_id, refresh_token),
        scopes: identity.scopes.join(" "),
        corporation_id,
        access_token: token.access_token,
        access_expires_at: now().saturating_add(token.expires_in),
        kind,
        entity_id: corporation_id.unwrap_or(identity.character_id),
    };
    let _refresh_guard = service.refresh_lock.lock().await;
    service
        .db
        .authorize(&input, now())
        .await
        .map_err(database)?;
    drop(_refresh_guard);
    service.wake();
    let session = service
        .sessions
        .issue(identity.character_id, &identity.name, now());
    let mut response = StatusCode::SEE_OTHER.into_response();
    response
        .headers_mut()
        .insert(header::LOCATION, HeaderValue::from_static("/auth/me"));
    response.headers_mut().insert(
        header::SET_COOKIE,
        HeaderValue::from_str(&crate::crypto::cookie(SESSION_COOKIE, &session, 3_600))
            .expect("session cookie is an ASCII header value"),
    );
    Ok(response)
}

#[derive(Serialize)]
struct MeResponse {
    character_id: i64,
    name: String,
    authorizations: Vec<AuthorizationView>,
}

#[derive(Serialize)]
struct AuthorizationView {
    kind: FeedKind,
    entity_id: i64,
    status: String,
    last_poll_at: Option<i64>,
    last_new_kills: i64,
}

async fn me(State(service): State<Arc<Esi>>, headers: HeaderMap) -> Result<Response, ApiError> {
    let session = session(&service, &headers)?;
    let authorizations = service
        .db
        .authorizations(session.cid)
        .await
        .map_err(database)?
        .into_iter()
        .map(|feed| AuthorizationView {
            kind: feed.kind(),
            entity_id: feed.entity_id,
            status: feed.status,
            last_poll_at: feed.last_poll_at,
            last_new_kills: feed.last_new_kills,
        })
        .collect();
    let mut response = Json(MeResponse {
        character_id: session.cid,
        name: session.name,
        authorizations,
    })
    .into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        CacheControl::no_store().header_value(),
    );
    Ok(response)
}

async fn logout(State(service): State<Arc<Esi>>, headers: HeaderMap) -> Result<Response, ApiError> {
    require_csrf(&headers)?;
    let _ = session(&service, &headers)?;
    let mut response = StatusCode::NO_CONTENT.into_response();
    response.headers_mut().insert(
        header::SET_COOKIE,
        HeaderValue::from_static(
            "kb_session=; Path=/auth; HttpOnly; Secure; SameSite=Lax; Max-Age=0",
        ),
    );
    Ok(response)
}

async fn remove_authorization(
    State(service): State<Arc<Esi>>,
    Path((kind, entity_id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    require_csrf(&headers)?;
    let session = session(&service, &headers)?;
    let kind = FeedKind::parse(&kind)
        .ok_or_else(|| ApiError::bad_request("kind must be character or corporation"))?;
    let entity_id = entity_id
        .parse::<i64>()
        .ok()
        .filter(|id| *id > 0)
        .ok_or_else(|| ApiError::bad_request("entity_id must be a positive integer"))?;
    match service
        .db
        .delete_authorization(session.cid, kind, entity_id)
        .await
        .map_err(database)?
    {
        DeleteOutcome::Deleted => {
            service.wake();
            Ok(StatusCode::NO_CONTENT.into_response())
        }
        DeleteOutcome::NotFound => Err(ApiError::not_found("authorization not found")),
        DeleteOutcome::Forbidden => Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            "authorization belongs to another character",
        )),
    }
}

fn session(service: &Esi, headers: &HeaderMap) -> Result<Session, ApiError> {
    let value = headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .find_map(|(name, value)| (name == SESSION_COOKIE).then_some(value))
        .ok_or_else(unauthorized)?;
    service
        .sessions
        .decode(value, now())
        .ok_or_else(unauthorized)
}

fn require_csrf(headers: &HeaderMap) -> Result<(), ApiError> {
    if headers
        .get("x-requested-with")
        .and_then(|value| value.to_str().ok())
        == Some("kb")
    {
        Ok(())
    } else {
        Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            "X-Requested-With: kb is required",
        ))
    }
}

fn unauthorized() -> ApiError {
    ApiError::new(
        StatusCode::UNAUTHORIZED,
        "unauthorized",
        "invalid or expired session",
    )
}

fn database(error: sqlx::Error) -> ApiError {
    tracing::error!(%error, "ESI database operation failed");
    ApiError::internal("database operation failed")
}

fn exchange_error(error: ExchangeError) -> ApiError {
    match error {
        ExchangeError::InvalidGrant => ApiError::bad_request("authorization code was rejected"),
        ExchangeError::Upstream(message) => {
            tracing::warn!(%message, "SSO token exchange failed");
            ApiError::unavailable("SSO token exchange failed", 5)
        }
    }
}

fn upstream(error: anyhow::Error) -> ApiError {
    tracing::warn!(%error, "upstream request failed");
    ApiError::unavailable("upstream request failed", 5)
}

fn upstream_message(message: &'static str) -> ApiError {
    ApiError::unavailable(message, 5)
}
