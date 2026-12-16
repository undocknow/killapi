use crate::{
    config::Config,
    etl::{Etl, SearchStatus, open_store},
    search::{PathFilter, RawSearchParams, SearchParams, execute},
};
use axum::{
    Router,
    body::Body,
    extract::{Path, Query, State},
    http::{HeaderValue, Method, StatusCode, header},
    response::Response,
    routing::{get, options},
};
use kb_core::{
    compat::CompatBuilder,
    dims::Dims,
    http::{ApiError, CacheControl, metrics_recorder, serve_all, serve_metrics, shutdown_signal},
    store::StoreView,
};
use std::sync::Arc;
use tower_http::cors::{Any, CorsLayer};

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) etl: Arc<Etl>,
    pub(crate) store: Arc<dyn StoreView>,
    pub(crate) compat: CompatBuilder,
    pub(crate) max_limit: usize,
}

fn compatibility_cors() -> CorsLayer {
    CorsLayer::new()
        .allow_origin(Any)
        .allow_methods([Method::GET, Method::HEAD, Method::POST, Method::OPTIONS])
        .allow_headers([
            header::CONTENT_TYPE,
            header::ACCEPT,
            header::AUTHORIZATION,
            header::HeaderName::from_static("last-event-id"),
        ])
        .expose_headers([
            header::CONTENT_TYPE,
            header::CONTENT_LENGTH,
            header::ETAG,
            header::LINK,
            header::RETRY_AFTER,
            header::HeaderName::from_static("x-killmail-hash"),
            header::HeaderName::from_static("x-killmail-format"),
        ])
}

pub fn router(etl: Arc<Etl>, max_limit: usize) -> Router {
    let public = Router::new()
        .route("/v1/search/killmails", get(search).options(cors_preflight))
        .route("/v1/search/status", get(status).options(cors_preflight))
        .route(
            "/v1/characters/{id}/killmails",
            get(character).options(cors_preflight),
        )
        .route(
            "/v1/corporations/{id}/killmails",
            get(corporation).options(cors_preflight),
        )
        .route(
            "/v1/alliances/{id}/killmails",
            get(alliance).options(cors_preflight),
        )
        .route(
            "/v1/ship-types/{id}/killmails",
            get(ship_type).options(cors_preflight),
        )
        .route(
            "/v1/systems/{id}/killmails",
            get(system).options(cors_preflight),
        )
        .route(
            "/v1/constellations/{id}/killmails",
            get(constellation).options(cors_preflight),
        )
        .route(
            "/v1/regions/{id}/killmails",
            get(region).options(cors_preflight),
        )
        .route_layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods([Method::GET, Method::HEAD]),
        );
    let api_options = Router::new()
        .route("/api", options(cors_preflight))
        .route("/api/{*modifiers}", options(cors_preflight));
    let store = etl.store();
    let compat = CompatBuilder::new(etl.dims());
    Router::new()
        .merge(public)
        .merge(api_options)
        .merge(crate::zkill::routes())
        .merge(crate::evekill::routes())
        .merge(crate::socketkill::routes())
        .fallback(|| async { ApiError::not_found("route not found") })
        .method_not_allowed_fallback(|| async {
            ApiError::new(
                StatusCode::METHOD_NOT_ALLOWED,
                "method_not_allowed",
                "method not allowed",
            )
        })
        .layer(compatibility_cors())
        .with_state(AppState {
            etl,
            store,
            compat,
            max_limit,
        })
}

async fn cors_preflight() -> StatusCode {
    StatusCode::OK
}

async fn search(
    State(state): State<AppState>,
    query: Result<Query<RawSearchParams>, axum::extract::rejection::QueryRejection>,
) -> Result<Response, ApiError> {
    run_search(state, query, None).await
}

async fn run_search(
    state: AppState,
    query: Result<Query<RawSearchParams>, axum::extract::rejection::QueryRejection>,
    path: Option<PathFilter>,
) -> Result<Response, ApiError> {
    let Query(raw) = query.map_err(|error| ApiError::bad_request(error.to_string()))?;
    let params = SearchParams::from_raw(raw, path, state.max_limit)
        .map_err(|error| ApiError::bad_request(error.message))?;
    let searcher = state.etl.reader.searcher();
    let days = state.etl.day_index.read().expect("day index lock");
    let response = execute(&searcher, &state.etl.fields, &days, &params)
        .map_err(|error| ApiError::internal(error.to_string()))?;
    Ok(json_response(response, CacheControl::public(15)))
}

fn json_response<T: serde::Serialize>(value: T, cache: CacheControl) -> Response {
    let mut response = Response::new(Body::from(
        serde_json::to_vec(&value).expect("summary JSON"),
    ));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, cache.header_value());
    response
}

async fn status(State(state): State<AppState>) -> Result<Response, ApiError> {
    let status: SearchStatus = state
        .etl
        .status()
        .await
        .map_err(|error| ApiError::internal(error.to_string()))?;
    Ok(json_response(status, CacheControl::public(5)))
}

fn path_id(value: &str) -> Result<u64, ApiError> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(ApiError::bad_request("invalid path id"));
    }
    value
        .parse::<u64>()
        .map_err(|_| ApiError::bad_request("invalid path id"))
}

async fn character(
    State(state): State<AppState>,
    Path(id): Path<String>,
    query: Result<Query<RawSearchParams>, axum::extract::rejection::QueryRejection>,
) -> Result<Response, ApiError> {
    run_search(state, query, Some(PathFilter::Character(path_id(&id)?))).await
}
async fn corporation(
    State(state): State<AppState>,
    Path(id): Path<String>,
    query: Result<Query<RawSearchParams>, axum::extract::rejection::QueryRejection>,
) -> Result<Response, ApiError> {
    run_search(state, query, Some(PathFilter::Corporation(path_id(&id)?))).await
}
async fn alliance(
    State(state): State<AppState>,
    Path(id): Path<String>,
    query: Result<Query<RawSearchParams>, axum::extract::rejection::QueryRejection>,
) -> Result<Response, ApiError> {
    run_search(state, query, Some(PathFilter::Alliance(path_id(&id)?))).await
}
async fn ship_type(
    State(state): State<AppState>,
    Path(id): Path<String>,
    query: Result<Query<RawSearchParams>, axum::extract::rejection::QueryRejection>,
) -> Result<Response, ApiError> {
    run_search(state, query, Some(PathFilter::ShipType(path_id(&id)?))).await
}
async fn system(
    State(state): State<AppState>,
    Path(id): Path<String>,
    query: Result<Query<RawSearchParams>, axum::extract::rejection::QueryRejection>,
) -> Result<Response, ApiError> {
    run_search(state, query, Some(PathFilter::System(path_id(&id)?))).await
}
async fn constellation(
    State(state): State<AppState>,
    Path(id): Path<String>,
    query: Result<Query<RawSearchParams>, axum::extract::rejection::QueryRejection>,
) -> Result<Response, ApiError> {
    run_search(state, query, Some(PathFilter::Constellation(path_id(&id)?))).await
}
async fn region(
    State(state): State<AppState>,
    Path(id): Path<String>,
    query: Result<Query<RawSearchParams>, axum::extract::rejection::QueryRejection>,
) -> Result<Response, ApiError> {
    run_search(state, query, Some(PathFilter::Region(path_id(&id)?))).await
}

pub fn load_dims(config: &Config) -> anyhow::Result<Arc<Dims>> {
    let path = config.data_dir.join("sde").join("dims.json");
    match Dims::load(&path) {
        Ok(dims) => Ok(Arc::new(dims)),
        Err(kb_core::dims::DimsError::Open { source, .. })
            if source.kind() == std::io::ErrorKind::NotFound =>
        {
            Ok(Arc::new(Dims::default()))
        }
        Err(error) => Err(error.into()),
    }
}

pub async fn serve(config: Config) -> anyhow::Result<()> {
    config.validate()?;
    let store = open_store(&config)?;
    let dims = load_dims(&config)?;
    let etl = Etl::open(config.clone(), store, dims)?;
    let metrics = metrics_recorder()?;
    let metrics_task = tokio::spawn(serve_metrics(
        config.metrics_listen,
        metrics,
        shutdown_signal(),
    ));
    let etl_task = tokio::spawn(etl.clone().run(shutdown_signal()));
    let app = router(etl, config.max_limit);
    let serving = serve_all(&config.listen, app, shutdown_signal()).await;
    if serving.is_err() {
        etl_task.abort();
        metrics_task.abort();
    }
    let etl_result = etl_task.await;
    let metrics_result = metrics_task.await;
    serving?;
    match etl_result {
        Ok(result) => result?,
        Err(error) if error.is_cancelled() => {}
        Err(error) => return Err(error.into()),
    }
    metrics_result??;
    Ok(())
}
