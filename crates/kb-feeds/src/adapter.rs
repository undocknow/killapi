use async_trait::async_trait;
use reqwest::{RequestBuilder, Response, StatusCode};
use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SourceKind {
    R2z2,
    KillmailStream,
    Socketkill,
    WarKillmails,
}

impl SourceKind {
    pub(crate) fn parse(value: &str) -> Option<Self> {
        match value {
            "r2z2" => Some(Self::R2z2),
            "killmail_stream" => Some(Self::KillmailStream),
            "socketkill" => Some(Self::Socketkill),
            "war_killmails" => Some(Self::WarKillmails),
            _ => None,
        }
    }

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::R2z2 => "r2z2",
            Self::KillmailStream => "killmail_stream",
            Self::Socketkill => "socketkill",
            Self::WarKillmails => "war_killmails",
        }
    }
}

#[derive(Debug)]
pub(crate) struct FeedError {
    pub(crate) kind: &'static str,
    message: String,
}

impl FeedError {
    pub(crate) fn new(kind: &'static str, message: impl fmt::Display) -> Self {
        Self {
            kind,
            message: message.to_string(),
        }
    }

    pub(crate) fn status(status: StatusCode) -> Self {
        let kind = match status {
            StatusCode::FORBIDDEN => "http_403",
            StatusCode::NOT_FOUND => "http_404",
            StatusCode::TOO_MANY_REQUESTS => "http_429",
            status if status.is_server_error() => "http_5xx",
            _ => "http",
        };
        Self::new(kind, format_args!("upstream returned HTTP {status}"))
    }
}

impl fmt::Display for FeedError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.message.fmt(formatter)
    }
}

pub(crate) enum Activity {
    Success,
    Items(usize),
    Error,
    Ended,
}

pub(crate) type ActivitySink = mpsc::UnboundedSender<Activity>;

#[async_trait]
pub(crate) trait FeedAdapter: Send + Sync {
    fn kind(&self) -> SourceKind;
    async fn run(&self, activity: ActivitySink);
    async fn probe(&self) -> Result<usize, FeedError>;
    async fn flush(&self) {}
}

pub(crate) fn unix_time() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub(crate) fn record_success(source: SourceKind) {
    metrics::gauge!("kb_feed_last_success_timestamp_seconds", "source" => source.as_str())
        .set(unix_time() as f64);
}

pub(crate) fn note_success(activity: &ActivitySink, source: SourceKind) {
    record_success(source);
    let _ = activity.send(Activity::Success);
}

pub(crate) fn record_items(source: SourceKind, count: usize) {
    metrics::counter!("kb_feed_items_total", "source" => source.as_str()).increment(count as u64);
}

pub(crate) fn note_items(activity: &ActivitySink, source: SourceKind, count: usize) {
    record_items(source, count);
    let _ = activity.send(Activity::Items(count));
}

pub(crate) fn record_error(source: SourceKind, error: &FeedError) {
    metrics::counter!("kb_feed_errors_total", "source" => source.as_str(), "kind" => error.kind)
        .increment(1);
    tracing::warn!(source = source.as_str(), kind = error.kind, %error, "feed request failed");
}

pub(crate) fn note_error(activity: &ActivitySink, source: SourceKind, error: FeedError) {
    record_error(source, &error);
    let _ = activity.send(Activity::Error);
}

pub(crate) fn note_skipped(reason: &'static str) {
    metrics::counter!("kb_feed_skipped_total", "reason" => reason).increment(1);
}

pub(crate) async fn send(
    request: RequestBuilder,
    timeout: Duration,
) -> Result<Response, FeedError> {
    request.timeout(timeout).send().await.map_err(|error| {
        let kind = if error.is_timeout() {
            "timeout"
        } else {
            "connect"
        };
        FeedError::new(kind, error)
    })
}

pub(crate) async fn bounded_body(
    mut response: Response,
    maximum: usize,
) -> Result<Vec<u8>, FeedError> {
    if response
        .content_length()
        .is_some_and(|length| length > maximum as u64)
    {
        return Err(FeedError::new(
            "body_too_large",
            format_args!("response body exceeds {maximum} bytes"),
        ));
    }
    let mut body =
        Vec::with_capacity(response.content_length().unwrap_or(0).min(maximum as u64) as usize);
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| FeedError::new("http", error))?
    {
        if body.len().saturating_add(chunk.len()) > maximum {
            return Err(FeedError::new(
                "body_too_large",
                format_args!("response body exceeds {maximum} bytes"),
            ));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}
