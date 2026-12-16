use axum::{
    Extension, Json, Router,
    body::Body,
    extract::{Request, State},
    http::{HeaderValue, Method, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::get,
};
use futures_util::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use serde::{Deserialize, Deserializer, Serialize};
use socket2::{Domain, Protocol, Socket, Type};
use std::{
    fmt,
    future::Future,
    net::SocketAddr,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    str::FromStr,
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::{TcpListener, UnixListener},
    task::JoinHandle,
};
use tower_http::{
    cors::{AllowHeaders, CorsLayer},
    request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer},
};

pub fn open_cors() -> CorsLayer {
    CorsLayer::permissive()
        .allow_headers(AllowHeaders::mirror_request())
        .max_age(Duration::from_secs(3600))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ListenSpec {
    Unix(PathBuf),
    Tcp(SocketAddr),
}

impl FromStr for ListenSpec {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if let Some(path) = value.strip_prefix("unix:") {
            if path.is_empty() {
                return Err("unix listener path is empty".into());
            }
            Ok(Self::Unix(PathBuf::from(path)))
        } else if let Some(addr) = value.strip_prefix("tcp:") {
            addr.parse()
                .map(Self::Tcp)
                .map_err(|e| format!("invalid TCP listener {addr}: {e}"))
        } else {
            Err(format!(
                "listener must start with unix: or tcp:, got {value}"
            ))
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Listeners(pub Vec<ListenSpec>);

impl<'de> Deserialize<'de> for Listeners {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum OneOrMany {
            One(String),
            Many(Vec<String>),
        }
        let entries = match OneOrMany::deserialize(deserializer)? {
            OneOrMany::One(value) => vec![value],
            OneOrMany::Many(values) => values,
        };
        entries
            .iter()
            .map(|entry| entry.parse().map_err(serde::de::Error::custom))
            .collect::<Result<Vec<_>, _>>()
            .map(Self)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Transport {
    Unix,
    Tcp,
}

#[derive(Clone)]
pub struct InternalAuth {
    pub token: Option<Arc<str>>,
}

impl InternalAuth {
    pub fn from_env(variable: &str, listeners: &Listeners) -> anyhow::Result<Self> {
        let token = std::env::var(variable)
            .ok()
            .filter(|value| !value.is_empty())
            .map(Arc::from);
        if listeners
            .0
            .iter()
            .any(|listener| matches!(listener, ListenSpec::Tcp(_)))
            && token.is_none()
        {
            anyhow::bail!("{variable} must be set when an internal TCP listener is configured");
        }
        Ok(Self { token })
    }
}

pub async fn require_internal(
    State(auth): State<InternalAuth>,
    request: Request,
    next: Next,
) -> Response {
    if request.extensions().get::<Transport>() == Some(&Transport::Unix) {
        return next.run(request).await;
    }
    let expected = auth.token.as_deref().map(|token| format!("Bearer {token}"));
    let supplied = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok());
    if expected.is_some() && supplied == expected.as_deref() {
        next.run(request).await
    } else {
        ApiError::new(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "invalid internal bearer token",
        )
        .into_response()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ErrorBody {
    pub error: String,
    pub message: String,
}

#[derive(Clone, Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub body: ErrorBody,
    pub retry_after: Option<u64>,
    pub cache_control: Option<CacheControl>,
}

impl ApiError {
    pub fn new(status: StatusCode, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            status,
            body: ErrorBody {
                error: code.into(),
                message: message.into(),
            },
            retry_after: None,
            cache_control: None,
        }
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "bad_request", message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "not_found", message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "internal", message)
    }

    pub fn unavailable(message: impl Into<String>, retry_after: u64) -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, "unavailable", message)
            .with_retry_after(retry_after)
    }

    pub fn with_retry_after(mut self, seconds: u64) -> Self {
        self.retry_after = Some(seconds);
        self
    }

    pub fn with_cache_control(mut self, cache_control: CacheControl) -> Self {
        self.cache_control = Some(cache_control);
        self
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut response = (self.status, Json(self.body)).into_response();
        if let Some(seconds) = self.retry_after {
            if let Ok(value) = HeaderValue::from_str(&seconds.to_string()) {
                response.headers_mut().insert(header::RETRY_AFTER, value);
            }
        }
        if let Some(cache_control) = self.cache_control {
            response
                .headers_mut()
                .insert(header::CACHE_CONTROL, cache_control.header_value());
        }
        response
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CacheControl(String);

impl CacheControl {
    pub fn public(max_age: u64) -> Self {
        Self(format!("public, max-age={max_age}"))
    }

    pub fn immutable() -> Self {
        Self::public(31_536_000).with("immutable")
    }

    pub fn no_store() -> Self {
        Self("no-store".into())
    }

    pub fn with(mut self, directive: &str) -> Self {
        self.0.push_str(", ");
        self.0.push_str(directive);
        self
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn header_value(&self) -> HeaderValue {
        HeaderValue::from_str(&self.0).expect("Cache-Control directives are valid header values")
    }
}

impl fmt::Display for CacheControl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

fn bind_tcp(addr: SocketAddr) -> anyhow::Result<TcpListener> {
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&addr.into())?;
    socket.listen(65_535)?;
    let listener: std::net::TcpListener = socket.into();
    Ok(TcpListener::from_std(listener)?)
}

pub async fn serve_all<F>(listeners: &Listeners, app: Router, shutdown: F) -> anyhow::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    if listeners.0.is_empty() {
        anyhow::bail!("at least one listener is required");
    }
    let shutdown: BoxFuture<'static, ()> = shutdown.boxed();
    let shutdown = shutdown.shared();
    let app = app
        .fallback(|| async { ApiError::not_found("route not found") })
        .layer(PropagateRequestIdLayer::x_request_id())
        .layer(SetRequestIdLayer::x_request_id(MakeRequestUuid));
    let mut tasks = FuturesUnordered::<JoinHandle<anyhow::Result<()>>>::new();
    for listener in &listeners.0 {
        let app = app.clone();
        let shutdown = shutdown.clone();
        match listener {
            ListenSpec::Tcp(addr) => {
                let bound = bind_tcp(*addr)?;
                tasks.push(tokio::spawn(async move {
                    axum::serve(
                        bound,
                        app.layer(Extension(Transport::Tcp)).into_make_service(),
                    )
                    .with_graceful_shutdown(shutdown)
                    .await?;
                    Ok(())
                }));
            }
            ListenSpec::Unix(path) => {
                prepare_unix_socket(path)?;
                let bound = UnixListener::bind(path)?;
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o660))?;
                tasks.push(tokio::spawn(async move {
                    axum::serve(
                        bound,
                        app.layer(Extension(Transport::Unix)).into_make_service(),
                    )
                    .with_graceful_shutdown(shutdown)
                    .await?;
                    Ok(())
                }));
            }
        }
    }
    while let Some(result) = tasks.next().await {
        result??;
    }
    Ok(())
}

fn prepare_unix_socket(path: &Path) -> anyhow::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

pub async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

pub fn metrics_recorder() -> anyhow::Result<PrometheusHandle> {
    PrometheusBuilder::new()
        .install_recorder()
        .map_err(Into::into)
}

pub async fn serve_metrics<F>(
    addr: SocketAddr,
    handle: PrometheusHandle,
    shutdown: F,
) -> anyhow::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind(addr).await?;
    let app = Router::new().route(
        "/metrics",
        get(move || {
            let handle = handle.clone();
            async move { handle.render() }
        }),
    );
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown)
        .await?;
    Ok(())
}

#[derive(Clone)]
pub enum Client {
    Http {
        client: reqwest::Client,
        base_url: Arc<str>,
        token: Option<Arc<str>>,
    },
    Unix {
        client: reqwest::Client,
        token: Option<Arc<str>>,
    },
}

impl Client {
    pub fn new(base_url: &str) -> anyhow::Result<Self> {
        Self::with_token(base_url, None)
    }

    pub fn with_token(base_url: &str, token: Option<Arc<str>>) -> anyhow::Result<Self> {
        let builder = reqwest::Client::builder().timeout(Duration::from_secs(60));
        if let Some(path) = base_url.strip_prefix("unix:") {
            Ok(Self::Unix {
                client: builder.unix_socket(path).build()?,
                token,
            })
        } else if base_url.starts_with("http://") || base_url.starts_with("https://") {
            Ok(Self::Http {
                client: builder.build()?,
                base_url: Arc::from(base_url.trim_end_matches('/')),
                token,
            })
        } else {
            anyhow::bail!("peer URL must start with unix:, http://, or https://")
        }
    }

    pub fn request(&self, method: Method, path: &str) -> reqwest::RequestBuilder {
        let builder = match self {
            Self::Http {
                client, base_url, ..
            } => client.request(method, format!("{base_url}{path}")),
            Self::Unix { client, .. } => client.request(method, format!("http://localhost{path}")),
        };
        match self {
            Self::Http {
                token: Some(token), ..
            }
            | Self::Unix {
                token: Some(token), ..
            } => builder.bearer_auth(token),
            _ => builder,
        }
    }

    pub fn get(&self, path: &str) -> reqwest::RequestBuilder {
        self.request(Method::GET, path)
    }

    pub fn post(&self, path: &str) -> reqwest::RequestBuilder {
        self.request(Method::POST, path)
    }
}

pub fn response_body(response: &Response) -> &Body {
    response.body()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listener_forms_parse() {
        let one: Listeners = toml::from_str::<Config>("listen = 'unix:/run/killapi/x.sock'")
            .unwrap()
            .listen;
        assert_eq!(one.0, vec![ListenSpec::Unix("/run/killapi/x.sock".into())]);
        let many: Listeners =
            toml::from_str::<Config>("listen = ['tcp:127.0.0.1:8081', 'unix:x.sock']")
                .unwrap()
                .listen;
        assert_eq!(many.0.len(), 2);
        assert!("tcp:bad".parse::<ListenSpec>().is_err());
        assert!("/run/missing-prefix.sock".parse::<ListenSpec>().is_err());
    }

    #[derive(Deserialize)]
    struct Config {
        listen: Listeners,
    }

    #[test]
    fn cache_control_and_errors() {
        assert_eq!(
            CacheControl::immutable().as_str(),
            "public, max-age=31536000, immutable"
        );
        let response = ApiError::unavailable("full", 60).into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[header::RETRY_AFTER], "60");
    }
}
