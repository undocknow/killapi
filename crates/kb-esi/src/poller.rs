use crate::db::{ClaimedFeed, FeedKind, PollSuccess, Schedule};
use crate::service::{Esi, now};
use crate::sso::ExchangeError;
use kb_core::ids::{Hash20, KillId};
use rand::Rng as _;
use reqwest::header::{HeaderMap, RETRY_AFTER};
use serde::{Deserialize, Serialize};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc2822;
use tokio::sync::{Mutex, mpsc};
use tokio_util::sync::CancellationToken;

const DAY_SECS: i64 = 86_400;
const RATE_LIMIT_WINDOW_SECS: i64 = 900;
const MAX_ENQUEUE_ITEMS: usize = 500;

#[derive(Clone)]
pub struct Poller {
    service: Arc<Esi>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct HeapEntry(Schedule);

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.0.next_poll_at, self.0.kind as i64, self.0.entity_id).cmp(&(
            other.0.next_poll_at,
            other.0.kind as i64,
            other.0.entity_id,
        ))
    }
}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Poller {
    pub fn new(service: Arc<Esi>) -> Self {
        Self { service }
    }

    pub async fn run(self, cancel: CancellationToken) -> anyhow::Result<()> {
        let concurrency = self.service.config.feeds.concurrency;
        let (sender, receiver) = mpsc::channel::<ClaimedFeed>(concurrency.saturating_mul(2).max(1));
        let receiver = Arc::new(Mutex::new(receiver));
        let mut workers = tokio::task::JoinSet::new();
        for _ in 0..concurrency {
            let service = self.service.clone();
            let receiver = receiver.clone();
            let cancel = cancel.clone();
            workers.spawn(async move {
                loop {
                    let claimed = tokio::select! {
                        _ = cancel.cancelled() => {
                            receiver.lock().await.recv().await
                        }
                        claimed = async { receiver.lock().await.recv().await } => claimed,
                    };
                    let Some(claimed) = claimed else { break };
                    process_claimed(&service, claimed).await;
                }
            });
        }
        let result = self.scheduler(sender, cancel).await;
        while let Some(worker) = workers.join_next().await {
            worker?;
        }
        result
    }

    async fn scheduler(
        &self,
        sender: mpsc::Sender<ClaimedFeed>,
        cancel: CancellationToken,
    ) -> anyhow::Result<()> {
        let mut heap = BinaryHeap::<Reverse<HeapEntry>>::new();
        let mut pending = HashMap::<(FeedKind, i64), i64>::new();
        loop {
            for schedule in self.service.db.schedules().await? {
                let key = (schedule.kind, schedule.entity_id);
                if pending.get(&key) != Some(&schedule.next_poll_at) {
                    pending.insert(key, schedule.next_poll_at);
                    heap.push(Reverse(HeapEntry(schedule)));
                }
            }
            while heap
                .peek()
                .is_some_and(|entry| entry.0.0.next_poll_at <= now())
            {
                let Reverse(HeapEntry(schedule)) = heap.pop().expect("peeked heap entry");
                let key = (schedule.kind, schedule.entity_id);
                if pending.get(&key) != Some(&schedule.next_poll_at) {
                    continue;
                }
                pending.remove(&key);
                let Some(claimed) = self.service.db.claim_feed(schedule, now()).await? else {
                    continue;
                };
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    result = sender.send(claimed) => result?,
                }
            }
            if cancel.is_cancelled() && sender.is_closed() {
                break;
            }
            let until = heap
                .peek()
                .map(|entry| (entry.0.0.next_poll_at - now()).max(0) as u64)
                .unwrap_or(1);
            let sleep = tokio::time::sleep(Duration::from_secs(until.clamp(1, 5)));
            tokio::pin!(sleep);
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = self.service.notify.notified() => {}
                _ = &mut sleep => {}
            }
        }
        drop(sender);
        Ok(())
    }

    /// Poll one active feed immediately. Used by tests and administrative smoke checks.
    pub async fn poll_feed_now(&self, kind: FeedKind, entity_id: i64) -> anyhow::Result<bool> {
        let timestamp = now();
        self.service
            .db
            .force_due(kind, entity_id, timestamp)
            .await?;
        let Some(feed) = self.service.db.feed(kind, entity_id).await? else {
            return Ok(false);
        };
        let schedule = Schedule {
            kind,
            entity_id,
            next_poll_at: feed.next_poll_at,
        };
        let Some(claimed) = self.service.db.claim_feed(schedule, timestamp).await? else {
            return Ok(false);
        };
        process_claimed(&self.service, claimed).await;
        Ok(true)
    }
}

async fn process_claimed(service: &Arc<Esi>, claimed: ClaimedFeed) {
    let result = poll(service, claimed).await;
    let database = &service.db;
    let update = match result {
        PollResult::Success(success) => database.complete_success(&success).await,
        PollResult::Failure {
            kind,
            entity_id,
            next_poll_at,
            failures,
            status,
            polled_at,
        } => {
            database
                .complete_failure(kind, entity_id, next_poll_at, failures, status, polled_at)
                .await
        }
    };
    if let Err(error) = update {
        tracing::error!(%error, "persist ESI feed poll result");
    }
    service.wake();
}

enum PollResult {
    Success(PollSuccess),
    Failure {
        kind: FeedKind,
        entity_id: i64,
        next_poll_at: i64,
        failures: i64,
        status: &'static str,
        polled_at: i64,
    },
}

async fn poll(service: &Arc<Esi>, mut claimed: ClaimedFeed) -> PollResult {
    let started = now();
    let kind = claimed.feed.kind();
    if kind == FeedKind::Corporation
        && claimed
            .auth
            .corporation_resolved_at
            .saturating_add(DAY_SECS)
            <= started
    {
        match service.corporation_id(claimed.feed.character_id).await {
            Ok(corporation_id) => {
                match service
                    .db
                    .update_corporation(&claimed.feed, corporation_id, started)
                    .await
                {
                    Ok(changed) => {
                        if changed {
                            claimed.feed.entity_id = corporation_id;
                            claimed.feed.etag = None;
                            claimed.feed.last_modified = None;
                            claimed.feed.highest_seen_id = 0;
                        }
                        claimed.auth.corporation_id = Some(corporation_id);
                        claimed.auth.corporation_resolved_at = started;
                    }
                    Err(error) => return upstream_failure(&claimed.feed, error.into(), started),
                }
            }
            Err(error) => return upstream_failure(&claimed.feed, error, started),
        }
    }

    let mut used_token: Option<String> = None;
    for attempt in 0..2 {
        let access_token =
            match ensure_access_token(service, &claimed, used_token.as_deref(), attempt == 1).await
            {
                Ok(token) => token,
                Err(AuthError::InvalidGrant) => {
                    return terminal_failure(&claimed.feed, "needs_reauth", started);
                }
                Err(AuthError::Upstream(error)) => {
                    return upstream_failure(&claimed.feed, error, started);
                }
            };
        used_token = Some(access_token.clone());
        match fetch_feed(service, &claimed.feed, &access_token).await {
            Ok(mut success) => {
                success.polled_at = now();
                success.kind = kind;
                success.entity_id = claimed.feed.entity_id;
                metrics::counter!("kb_esi_polls_total", "kind" => kind.as_str(), "outcome" => "success").increment(1);
                return PollResult::Success(success);
            }
            Err(FetchError::Unauthorized) if attempt == 0 => continue,
            Err(FetchError::Unauthorized) => {
                if let Err(error) = service
                    .db
                    .mark_needs_reauth(claimed.feed.character_id, now())
                    .await
                {
                    return upstream_failure(&claimed.feed, error.into(), started);
                }
                return terminal_failure(&claimed.feed, "needs_reauth", started);
            }
            Err(FetchError::Forbidden) => {
                let status = if kind == FeedKind::Corporation {
                    "forbidden_role"
                } else {
                    "needs_reauth"
                };
                return terminal_failure(&claimed.feed, status, started);
            }
            Err(FetchError::RetryAfter(delay)) => {
                return PollResult::Failure {
                    kind,
                    entity_id: claimed.feed.entity_id,
                    next_poll_at: now().saturating_add(delay.max(1)),
                    failures: claimed.feed.failures,
                    status: "active",
                    polled_at: now(),
                };
            }
            Err(FetchError::Upstream(error)) => {
                return upstream_failure(&claimed.feed, error, started);
            }
        }
    }
    unreachable!("two token attempts always return")
}

async fn ensure_access_token(
    service: &Arc<Esi>,
    claimed: &ClaimedFeed,
    used_token: Option<&str>,
    force: bool,
) -> Result<String, AuthError> {
    if !force
        && claimed.auth.access_expires_at > now() + 60
        && !claimed.auth.access_token.is_empty()
    {
        return Ok(claimed.auth.access_token.clone());
    }
    let _guard = service.refresh_lock.lock().await;
    let auth = service
        .db
        .auth(claimed.feed.character_id)
        .await
        .map_err(AuthError::from)?
        .ok_or_else(|| AuthError::Upstream(anyhow::anyhow!("authorization was deleted")))?;
    if auth.access_expires_at > now() + 60
        && !auth.access_token.is_empty()
        && (!force || used_token != Some(auth.access_token.as_str()))
    {
        return Ok(auth.access_token);
    }
    let refresh_token = service
        .cipher
        .decrypt(auth.character_id, &auth.token_blob)
        .map_err(AuthError::from)?;
    let response = match service.sso.refresh(&refresh_token).await {
        Ok(response) => response,
        Err(ExchangeError::InvalidGrant) => {
            service
                .db
                .mark_needs_reauth(auth.character_id, now())
                .await
                .map_err(AuthError::from)?;
            metrics::counter!("kb_esi_refresh_total", "outcome" => "invalid_grant").increment(1);
            return Err(AuthError::InvalidGrant);
        }
        Err(ExchangeError::Upstream(message)) => {
            return Err(AuthError::Upstream(anyhow::anyhow!(message)));
        }
    };
    let new_blob = response
        .refresh_token
        .as_deref()
        .filter(|token| !token.is_empty())
        .map(|token| service.cipher.encrypt(auth.character_id, token));
    service
        .db
        .update_access_token(
            auth.character_id,
            &response.access_token,
            now().saturating_add(response.expires_in),
            new_blob.as_deref(),
        )
        .await
        .map_err(AuthError::from)?;
    metrics::counter!("kb_esi_refresh_total", "outcome" => "success").increment(1);
    Ok(response.access_token)
}

enum AuthError {
    InvalidGrant,
    Upstream(anyhow::Error),
}

impl From<sqlx::Error> for AuthError {
    fn from(value: sqlx::Error) -> Self {
        Self::Upstream(value.into())
    }
}

impl From<anyhow::Error> for AuthError {
    fn from(value: anyhow::Error) -> Self {
        Self::Upstream(value)
    }
}

#[derive(Deserialize)]
struct EsiPair {
    killmail_id: KillId,
    killmail_hash: Hash20,
}

#[derive(Serialize)]
struct Pair {
    id: KillId,
    hash: Hash20,
}

#[derive(Serialize)]
struct EnqueueRequest<'a> {
    source: &'static str,
    items: &'a [Pair],
}

async fn fetch_feed(
    service: &Arc<Esi>,
    feed: &crate::db::FeedRow,
    access_token: &str,
) -> Result<PollSuccess, FetchError> {
    let kind = feed.kind();
    let first_authorization = feed.highest_seen_id == 0;
    let mut highest_seen_id = feed.highest_seen_id;
    let mut last_new_kills = 0_i64;
    let mut seen = HashSet::new();
    let mut etag = feed.etag.clone();
    let mut last_modified = feed.last_modified.clone();
    let mut next_poll_at = now().saturating_add(service.config.feeds.min_poll_secs);
    for page in 1..=service.config.feeds.max_pages_per_cycle {
        let path = match kind {
            FeedKind::Character => format!(
                "/characters/{}/killmails/recent?page={page}",
                feed.entity_id
            ),
            FeedKind::Corporation => format!(
                "/corporations/{}/killmails/recent?page={page}",
                feed.entity_id
            ),
        };
        let url = format!("{}{}", service.config.base_url.trim_end_matches('/'), path);
        let mut request = service
            .http
            .get(url)
            .bearer_auth(access_token)
            .header("X-Compatibility-Date", &service.config.compat_date);
        if page == 1 {
            if let Some(value) = &feed.etag {
                request = request.header("If-None-Match", value);
            }
            if let Some(value) = &feed.last_modified {
                request = request.header("If-Modified-Since", value);
            }
        }
        let response = request
            .send()
            .await
            .map_err(|error| FetchError::Upstream(error.into()))?;
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = response
            .bytes()
            .await
            .map_err(|error| FetchError::Upstream(error.into()))?;
        if status == reqwest::StatusCode::NOT_MODIFIED {
            next_poll_at = schedule(&headers, service.config.feeds.min_poll_secs);
            return Ok(PollSuccess {
                kind,
                entity_id: feed.entity_id,
                next_poll_at,
                highest_seen_id,
                last_new_kills: 0,
                etag,
                last_modified,
                polled_at: now(),
            });
        }
        if status == reqwest::StatusCode::UNAUTHORIZED {
            return Err(FetchError::Unauthorized);
        }
        if status == reqwest::StatusCode::FORBIDDEN {
            return Err(FetchError::Forbidden);
        }
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            return Err(FetchError::RetryAfter(
                header_seconds(&headers, RETRY_AFTER.as_str()).unwrap_or(60),
            ));
        }
        if status.as_u16() == 420 {
            return Err(FetchError::RetryAfter(
                header_seconds(&headers, "x-esi-error-limit-reset").unwrap_or(60),
            ));
        }
        if !status.is_success() {
            return Err(FetchError::Upstream(anyhow::anyhow!(
                "ESI feed returned HTTP {status}"
            )));
        }
        if page == 1 {
            etag = header_text(&headers, "etag");
            last_modified = header_text(&headers, "last-modified");
        }
        let pages = header_text(&headers, "x-pages")
            .and_then(|value| value.parse::<u32>().ok())
            .unwrap_or(1);
        let pairs: Vec<EsiPair> = serde_json::from_slice(&bytes).map_err(|error| {
            FetchError::Upstream(anyhow::anyhow!("invalid ESI feed JSON: {error}"))
        })?;
        let mut unknown = Vec::new();
        let mut oldest_unknown = false;
        for pair in pairs {
            highest_seen_id = highest_seen_id.max(pair.killmail_id.0 as i64);
            if !seen.insert(pair.killmail_id.0) {
                continue;
            }
            let known = service
                .store
                .has(pair.killmail_id.0)
                .await
                .map_err(|error| FetchError::Upstream(anyhow::anyhow!(error)))?;
            if !known {
                oldest_unknown = true;
                unknown.push(Pair {
                    id: pair.killmail_id,
                    hash: pair.killmail_hash,
                });
            } else {
                oldest_unknown = false;
            }
        }
        enqueue(service, &unknown).await?;
        last_new_kills = last_new_kills.saturating_add(unknown.len() as i64);
        if page == 1 {
            next_poll_at = schedule(&headers, service.config.feeds.min_poll_secs);
        }
        if page >= pages || !(first_authorization || oldest_unknown) {
            break;
        }
    }
    Ok(PollSuccess {
        kind,
        entity_id: feed.entity_id,
        next_poll_at,
        highest_seen_id,
        last_new_kills,
        etag,
        last_modified,
        polled_at: now(),
    })
}

async fn enqueue(service: &Arc<Esi>, items: &[Pair]) -> Result<(), FetchError> {
    for chunk in items.chunks(MAX_ENQUEUE_ITEMS) {
        let response = service
            .ingest
            .post("/internal/v1/enqueue")
            .header(
                reqwest::header::USER_AGENT,
                service.config.user_agent.trim(),
            )
            .json(&EnqueueRequest {
                source: "esi_feed",
                items: chunk,
            })
            .send()
            .await
            .map_err(|error| FetchError::Upstream(error.into()))?;
        let status = response.status();
        if !status.is_success() {
            return Err(FetchError::Upstream(anyhow::anyhow!(
                "ingest enqueue returned HTTP {status}"
            )));
        }
    }
    metrics::counter!("kb_esi_enqueued_total").increment(items.len() as u64);
    Ok(())
}

enum FetchError {
    Unauthorized,
    Forbidden,
    RetryAfter(i64),
    Upstream(anyhow::Error),
}

impl From<anyhow::Error> for FetchError {
    fn from(value: anyhow::Error) -> Self {
        Self::Upstream(value)
    }
}

fn upstream_failure(feed: &crate::db::FeedRow, error: anyhow::Error, polled_at: i64) -> PollResult {
    tracing::warn!(kind = feed.kind().as_str(), entity_id = feed.entity_id, %error, "ESI feed poll failed");
    let failures = feed.failures.saturating_add(1);
    let shift = feed.failures.clamp(0, 10) as u32;
    PollResult::Failure {
        kind: feed.kind(),
        entity_id: feed.entity_id,
        next_poll_at: now().saturating_add((60_i64.saturating_mul(1_i64 << shift)).min(900)),
        failures,
        status: "active",
        polled_at,
    }
}

fn terminal_failure(feed: &crate::db::FeedRow, status: &'static str, polled_at: i64) -> PollResult {
    metrics::counter!("kb_esi_polls_total", "kind" => feed.kind().as_str(), "outcome" => status)
        .increment(1);
    PollResult::Failure {
        kind: feed.kind(),
        entity_id: feed.entity_id,
        next_poll_at: now().saturating_add(300),
        failures: 0,
        status,
        polled_at,
    }
}

fn schedule(headers: &HeaderMap, min_poll_secs: i64) -> i64 {
    let timestamp = now();
    let expires = header_text(headers, "expires")
        .and_then(|value| OffsetDateTime::parse(&value, &Rfc2822).ok())
        .map(|value| value.unix_timestamp());
    let mut next = timestamp.saturating_add(min_poll_secs);
    if let Some(expires) = expires {
        next = next.max(expires);
    }
    next = next.saturating_add(rand::rng().random_range(0..=30));
    if header_text(headers, "x-ratelimit-remaining")
        .and_then(|value| value.parse::<i64>().ok())
        .is_some_and(|remaining| remaining < 8)
    {
        if let Some(reset) = header_seconds(headers, "x-ratelimit-reset") {
            let reset_at = if reset > timestamp {
                reset
            } else {
                timestamp.saturating_add(reset)
            };
            next = next.max(reset_at.saturating_add(1));
        } else {
            next = next.max(timestamp.saturating_add(RATE_LIMIT_WINDOW_SECS));
        }
    }
    next
}

fn header_text(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

fn header_seconds(headers: &HeaderMap, name: &str) -> Option<i64> {
    header_text(headers, name)?.parse().ok()
}
