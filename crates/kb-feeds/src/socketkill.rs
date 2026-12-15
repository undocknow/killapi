use crate::adapter::{
    ActivitySink, FeedAdapter, FeedError, SourceKind, bounded_body, note_error, note_items,
    note_success, record_error, record_success, send,
};
use crate::config::SocketkillConfig;
use crate::enqueue::{Enqueuer, Pair};
use async_trait::async_trait;
use kb_core::ids::{Hash20, KillId};
use regex::Regex;
use reqwest::header::{CONTENT_TYPE, ORIGIN};
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use std::str::FromStr as _;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

const MAX_HANDSHAKE_BYTES: usize = 64 * 1024;
const MAX_PAYLOAD_BYTES: usize = 2 * 1024 * 1024;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const POLL_TIMEOUT: Duration = Duration::from_secs(35);
const INITIAL_BACKOFF: Duration = Duration::from_secs(2);
const MAX_BACKOFF: Duration = Duration::from_secs(60);
static HREF: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"/killmails/(\d+)/([0-9a-f]{40})/").expect("killmail href regular expression")
});

#[derive(Deserialize)]
struct Handshake {
    sid: String,
}

#[derive(Deserialize)]
struct RawKill {
    id: KillId,
    href: String,
}

pub(crate) struct SocketkillAdapter {
    config: SocketkillConfig,
    client: Client,
    enqueuer: Arc<Enqueuer>,
    initial_backoff: Duration,
    maximum_backoff: Duration,
}

impl SocketkillAdapter {
    pub(crate) fn new(config: SocketkillConfig, client: Client, enqueuer: Arc<Enqueuer>) -> Self {
        Self {
            config,
            client,
            enqueuer,
            initial_backoff: INITIAL_BACKOFF,
            maximum_backoff: MAX_BACKOFF,
        }
    }

    fn endpoint(&self) -> String {
        format!("{}/socket.io/", self.config.base_url.trim_end_matches('/'))
    }

    fn request(&self, method: reqwest::Method, sid: Option<&str>) -> reqwest::RequestBuilder {
        let mut url = reqwest::Url::parse(&self.endpoint()).expect("validated socketkill base URL");
        {
            let mut query = url.query_pairs_mut();
            query
                .append_pair("EIO", "4")
                .append_pair("transport", "polling");
            if let Some(sid) = sid {
                query.append_pair("sid", sid);
            }
        }
        self.client
            .request(method, url)
            .header(ORIGIN, &self.config.origin)
    }

    async fn handshake(&self) -> Result<String, FeedError> {
        let response = send(self.request(reqwest::Method::GET, None), HANDSHAKE_TIMEOUT).await?;
        let status = response.status();
        let body = bounded_body(response, MAX_HANDSHAKE_BYTES).await?;
        if !status.is_success() {
            return Err(FeedError::status(status));
        }
        let payload = body
            .strip_prefix(b"0")
            .ok_or_else(|| FeedError::new("decode", "missing Engine.IO open packet"))?;
        let handshake: Handshake =
            serde_json::from_slice(payload).map_err(|error| FeedError::new("decode", error))?;
        if handshake.sid.is_empty() {
            return Err(FeedError::new("decode", "empty Engine.IO session ID"));
        }
        Ok(handshake.sid)
    }

    async fn post_packet(&self, sid: &str, packet: &'static str) -> Result<(), FeedError> {
        let response = send(
            self.request(reqwest::Method::POST, Some(sid))
                .header(CONTENT_TYPE, "text/plain; charset=utf-8")
                .body(packet),
            HANDSHAKE_TIMEOUT,
        )
        .await?;
        let status = response.status();
        let _ = bounded_body(response, MAX_HANDSHAKE_BYTES).await?;
        if !status.is_success() {
            return Err(FeedError::status(status));
        }
        Ok(())
    }

    async fn raw_kill(
        &self,
        value: serde_json::Value,
        activity: &ActivitySink,
    ) -> Result<(), FeedError> {
        let raw: RawKill =
            serde_json::from_value(value).map_err(|error| FeedError::new("decode", error))?;
        let captures = HREF
            .captures(&raw.href)
            .ok_or_else(|| FeedError::new("decode", "raw-kill href has no killmail hash"))?;
        let href_id =
            KillId::from_str(&captures[1]).map_err(|error| FeedError::new("decode", error))?;
        if href_id != raw.id {
            return Err(FeedError::new("decode", "raw-kill id and href id differ"));
        }
        let hash =
            Hash20::from_hex(&captures[2]).map_err(|error| FeedError::new("decode", error))?;
        self.enqueuer
            .enqueue("socketkill", &[Pair { id: raw.id, hash }])
            .await?;
        note_items(activity, SourceKind::Socketkill, 1);
        Ok(())
    }

    async fn session(&self, activity: &ActivitySink) -> Result<(), FeedError> {
        let sid = self.handshake().await?;
        note_success(activity, SourceKind::Socketkill);
        self.post_packet(&sid, "40").await?;
        note_success(activity, SourceKind::Socketkill);
        loop {
            let response =
                send(self.request(reqwest::Method::GET, Some(&sid)), POLL_TIMEOUT).await?;
            let status = response.status();
            let body = bounded_body(response, MAX_PAYLOAD_BYTES).await?;
            if status == StatusCode::NOT_FOUND {
                return Ok(());
            }
            if !status.is_success() {
                return Err(FeedError::status(status));
            }
            note_success(activity, SourceKind::Socketkill);
            let payload =
                std::str::from_utf8(&body).map_err(|error| FeedError::new("decode", error))?;
            for packet in payload.split('\x1e') {
                if packet == "1" {
                    return Ok(());
                }
                if packet == "2" {
                    self.post_packet(&sid, "3").await?;
                    note_success(activity, SourceKind::Socketkill);
                    continue;
                }
                let Some(event) = packet.strip_prefix("42") else {
                    continue;
                };
                let mut event: Vec<serde_json::Value> =
                    serde_json::from_str(event).map_err(|error| FeedError::new("decode", error))?;
                if event.first().and_then(serde_json::Value::as_str) == Some("raw-kill") {
                    let value = event
                        .get_mut(1)
                        .ok_or_else(|| FeedError::new("decode", "raw-kill has no payload"))?;
                    self.raw_kill(value.take(), activity).await?;
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn set_test_backoff(&mut self, initial: Duration, maximum: Duration) {
        self.initial_backoff = initial;
        self.maximum_backoff = maximum;
    }
}

#[async_trait]
impl FeedAdapter for SocketkillAdapter {
    fn kind(&self) -> SourceKind {
        SourceKind::Socketkill
    }

    async fn run(&self, activity: ActivitySink) {
        let mut backoff = self.initial_backoff;
        loop {
            match self.session(&activity).await {
                Ok(()) => {
                    backoff = self.initial_backoff;
                    tokio::time::sleep(backoff).await;
                }
                Err(error) => {
                    note_error(&activity, SourceKind::Socketkill, error);
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(self.maximum_backoff);
                }
            }
        }
    }

    async fn probe(&self) -> Result<usize, FeedError> {
        match self.handshake().await {
            Ok(_) => {
                record_success(SourceKind::Socketkill);
                Ok(0)
            }
            Err(error) => {
                record_error(SourceKind::Socketkill, &error);
                Err(error)
            }
        }
    }
}
