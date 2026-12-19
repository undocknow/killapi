use crate::{
    config::Config,
    etl::{Etl, SearchStatus, open_store},
    search::{PathFilter, RawSearchParams, SearchParams, execute},
};
use axum::{
    Router,
    body::Body,
    extract::{Path, Query, Request, State},
    http::{HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::Response,
    routing::{get, options},
};
use kb_core::{
    compat::CompatBuilder,
    dims::Dims,
    http::{
        ApiError, CacheControl, metrics_recorder, open_cors, serve_all, serve_metrics,
        shutdown_signal,
    },
    prices::PriceHistory,
    store::StoreView,
};
use std::{
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) etl: Arc<Etl>,
    pub(crate) store: Arc<dyn StoreView>,
    pub(crate) compat: CompatBuilder,
    pub(crate) max_limit: usize,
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
        .route_layer(open_cors());
    let api_options = Router::new()
        .route("/api", options(cors_preflight))
        .route("/api/{*modifiers}", options(cors_preflight));
    let store = etl.store();
    let compat = CompatBuilder::with_prices(etl.dims(), etl.price_history());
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
        .layer(tower_http::timeout::TimeoutLayer::with_status_code(
            StatusCode::REQUEST_TIMEOUT,
            Duration::from_millis(250),
        ))
        .layer(middleware::from_fn(slow_request))
        .layer(open_cors())
        .with_state(AppState {
            etl,
            store,
            compat,
            max_limit,
        })
}

async fn slow_request(request: Request, next: Next) -> Response {
    let method = request.method().clone();
    let uri = request.uri().clone();
    let started = Instant::now();
    let response = next.run(request).await;
    if response.status() == StatusCode::REQUEST_TIMEOUT {
        tracing::warn!(
            target: "kb_index::slow",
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
    let days = state.etl.day_snapshot();
    let fields = state.etl.fields;
    let response = tokio::task::spawn_blocking(move || execute(&searcher, &fields, &days, &params))
        .await
        .map_err(|error| ApiError::internal(error.to_string()))?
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

fn spawn_price_refresh(history: PriceHistory) -> tokio::task::JoinHandle<()> {
    let base_url = std::env::var("KB_MARKET_PRICE_SOURCE")
        .unwrap_or_else(|_| "https://esi.evetech.net/latest".to_owned());
    tokio::spawn(async move {
        let client = match reqwest::Client::builder()
            .user_agent("killapi/0.0.0")
            .timeout(Duration::from_secs(60))
            .build()
        {
            Ok(client) => client,
            Err(error) => {
                tracing::warn!(%error, "price history client initialization failed");
                return;
            }
        };
        let mut interval = tokio::time::interval(Duration::from_secs(3_600));
        loop {
            interval.tick().await;
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as u32;
            match history
                .download_market_prices(&client, &base_url, now)
                .await
            {
                Ok(count) => tracing::info!(count, "refreshed live ESI market prices"),
                Err(error) => tracing::warn!(%error, "live ESI market price refresh failed"),
            }
        }
    })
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
    let price_task = spawn_price_refresh(etl.price_history());
    let metrics = metrics_recorder()?;
    let metrics_task = tokio::spawn(serve_metrics(
        config.metrics_listen,
        metrics,
        shutdown_signal(),
    ));
    let etl_task = tokio::spawn(etl.clone().run(shutdown_signal()));
    let app = router(etl, config.max_limit);
    let serving = serve_all(&config.listen, app, shutdown_signal()).await;
    price_task.abort();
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
