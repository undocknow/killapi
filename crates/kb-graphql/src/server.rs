use crate::{
    config::Config,
    model::{GraphqlSchema, build_schema},
};
use async_graphql::Request;
use async_graphql_axum::{GraphQLRequest, rejection::GraphQLRejection};
use axum::{
    Router,
    body::Body,
    extract::State,
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    response::Response,
    routing::get,
};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use kb_core::http::{
    ApiError, CacheControl, metrics_recorder, open_cors, serve_all, serve_metrics, shutdown_signal,
};
use kb_core::store::{LocalStore, ReaderOpts, RemoteStore, StoreError, StoreView};
use moka::sync::Cache;
use serde_json::Value as JsonValue;
use std::{
    collections::BTreeMap, convert::Infallible, hash::Hash, path::PathBuf, sync::Arc,
    time::Duration,
};

const QUERY_DEADLINE: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
struct CacheKey {
    query: String,
    operation_name: Option<String>,
    variables: String,
}

impl CacheKey {
    fn new(request: &mut Request) -> Self {
        let query = match request.parsed_query() {
            Ok(document) => serde_json::to_value(document)
                .map(|mut value| {
                    normalize_json(&mut value);
                    value.to_string()
                })
                .unwrap_or_else(|_| request.query.clone()),
            Err(_) => request.query.clone(),
        };
        let mut variables = serde_json::to_value(&request.variables).unwrap_or(JsonValue::Null);
        normalize_json(&mut variables);
        Self {
            query,
            operation_name: request.operation_name.clone(),
            variables: variables.to_string(),
        }
    }
}

fn normalize_json(value: &mut JsonValue) {
    match value {
        JsonValue::Object(object) => {
            object.remove("pos");
            let old = std::mem::take(object);
            let sorted = old.into_iter().collect::<BTreeMap<_, _>>();
            for (key, mut value) in sorted {
                normalize_json(&mut value);
                object.insert(key, value);
            }
        }
        JsonValue::Array(values) => values.iter_mut().for_each(normalize_json),
        _ => {}
    }
}

#[derive(Clone)]
struct AppState {
    schema: GraphqlSchema,
    cache: Cache<CacheKey, Arc<JsonValue>>,
    cache_ttl_secs: u64,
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

pub fn router(schema: GraphqlSchema, cache_ttl_secs: u64) -> Router {
    let cache = Cache::builder()
        .max_capacity(10_000)
        .time_to_live(Duration::from_secs(cache_ttl_secs))
        .build();
    let public = Router::new()
        .route(
            "/graphql",
            get(graphql).post(graphql).options(cors_preflight),
        )
        .route(
            "/graphql/stream",
            get(graphql_stream)
                .post(graphql_stream)
                .options(cors_preflight),
        )
        .route_layer(open_cors());
    public
        .fallback(|| async {
            ApiError::not_found("route not found").with_cache_control(CacheControl::no_store())
        })
        .method_not_allowed_fallback(|| async {
            ApiError::new(
                StatusCode::METHOD_NOT_ALLOWED,
                "method_not_allowed",
                "method not allowed",
            )
            .with_cache_control(CacheControl::no_store())
        })
        .layer(open_cors())
        .with_state(AppState {
            schema,
            cache,
            cache_ttl_secs,
        })
}

async fn cors_preflight() -> StatusCode {
    StatusCode::OK
}

async fn graphql_stream(
    State(state): State<AppState>,
    request: Result<GraphQLRequest, GraphQLRejection>,
) -> Result<Response, ApiError> {
    let request = request.map_err(|error| {
        ApiError::bad_request(error.0.to_string()).with_cache_control(CacheControl::no_store())
    })?;
    Ok(stream_response(state, request.into_inner()))
}

fn stream_response(state: AppState, request: Request) -> Response {
    let stream = state.schema.execute_stream(request).map(|response| {
        let payload = serde_json::to_string(&response)
            .unwrap_or_else(|error| format!("{{\"errors\":[{{\"message\":\"{error}\"}}]}}"));
        Ok::<Bytes, Infallible>(Bytes::from(format!("event: next\ndata: {payload}\n\n")))
    });
    let stream = stream.chain(stream::once(async {
        Ok(Bytes::from_static(b"event: complete\ndata: {}\n\n"))
    }));
    let mut response = Response::new(Body::from_stream(stream));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream"),
    );
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        CacheControl::no_store().header_value(),
    );
    response
        .headers_mut()
        .insert("x-accel-buffering", HeaderValue::from_static("no"));
    response
}

async fn graphql(
    State(state): State<AppState>,
    method: Method,
    headers: HeaderMap,
    request: Result<GraphQLRequest, GraphQLRejection>,
) -> Result<Response, ApiError> {
    let request = request.map_err(|error| {
        ApiError::bad_request(error.0.to_string()).with_cache_control(CacheControl::no_store())
    })?;
    let request = request.into_inner();
    if headers
        .get(header::ACCEPT)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("text/event-stream"))
    {
        return Ok(stream_response(state, request));
    }
    let mut request = request;
    let key = CacheKey::new(&mut request);
    let cached = state.cache.get(&key);
    let (value, errors) = if let Some(value) = cached {
        metrics::counter!("kb_graphql_cache_hits_total").increment(1);
        ((*value).clone(), false)
    } else {
        metrics::counter!("kb_graphql_queries_total").increment(1);
        let response = tokio::time::timeout(QUERY_DEADLINE, state.schema.execute(request))
            .await
            .map_err(|_| {
                metrics::counter!("kb_graphql_timeouts_total").increment(1);
                ApiError::new(
                    StatusCode::GATEWAY_TIMEOUT,
                    "deadline_exceeded",
                    "GraphQL query exceeded the 5s deadline",
                )
                .with_cache_control(CacheControl::no_store())
            })?;
        let errors = !response.errors.is_empty();
        if errors {
            metrics::counter!("kb_graphql_query_errors_total").increment(1);
        }
        let value = serde_json::to_value(response).map_err(|error| {
            ApiError::internal(error.to_string()).with_cache_control(CacheControl::no_store())
        })?;
        if !errors {
            state.cache.insert(key, Arc::new(value.clone()));
        }
        (value, errors)
    };
    let cache_control = if errors || method == Method::POST {
        CacheControl::no_store()
    } else {
        CacheControl::public(state.cache_ttl_secs).with("stale-while-revalidate=120")
    };
    let body = serde_json::to_vec(&value).map_err(|error| {
        ApiError::internal(error.to_string()).with_cache_control(CacheControl::no_store())
    })?;
    let mut response = Response::new(Body::from(body));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/graphql-response+json"),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, cache_control.header_value());
    Ok(response)
}

pub async fn serve(config: Config) -> anyhow::Result<()> {
    config.validate()?;
    let store = open_store(&config)?;
    let password = std::env::var(&config.clickhouse_password_env).unwrap_or_default();
    let client = clickhouse::Client::default()
        .with_url(&config.clickhouse_url)
        .with_user(&config.clickhouse_user)
        .with_password(password);
    let schema = build_schema(client, store, config.max_window_days);
    let metrics = metrics_recorder()?;
    let metrics_task = tokio::spawn(serve_metrics(
        config.metrics_listen,
        metrics,
        shutdown_signal(),
    ));
    let serving = serve_all(
        &config.listen,
        router(schema, config.cache_ttl_secs),
        shutdown_signal(),
    )
    .await;
    if serving.is_err() {
        metrics_task.abort();
    }
    let metrics_result = metrics_task.await;
    serving?;
    metrics_result??;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_graphql::Variables;

    #[test]
    fn cache_key_normalizes_ast_positions_and_variable_order() {
        let mut first = Request::new("query Q($x: Int) { killmails(first: $x) { items { id } } }")
            .variables(Variables::from_json(serde_json::json!({"x": 50, "y": 1})));
        let mut second =
            Request::new("query Q($x: Int) {\n killmails(first: $x) { items { id } }\n}")
                .variables(Variables::from_json(serde_json::json!({"y": 1, "x": 50})));
        assert_eq!(CacheKey::new(&mut first), CacheKey::new(&mut second));
    }
}
