use crate::db::{FailReason, QueueItem, Terminal};
use crate::service::Ingest;
use anyhow::Context;
use axum::http::{HeaderName, StatusCode, header};
use bytes::{Bytes, BytesMut};
use kb_core::store::{MAX_BODY_BYTES, Record, encode_append_frame};
use rand::Rng as _;
use serde::Deserialize;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

const COMPATIBILITY_DATE: HeaderName = HeaderName::from_static("x-compatibility-date");
const RATELIMIT_REMAINING: HeaderName = HeaderName::from_static("x-ratelimit-remaining");
const ERROR_LIMIT_RESET: HeaderName = HeaderName::from_static("x-esi-error-limit-reset");
const MAX_APPEND_ITEMS: usize = 256;
const MAX_APPEND_BYTES: usize = 32 * 1024 * 1024;
const LEASE_MS: i64 = 120_000;
const STORE_REQUEUE_MS: i64 = 30_000;

pub(crate) struct Accepted {
    item: QueueItem,
    frame: Bytes,
    done: oneshot::Sender<()>,
}

pub struct Workers {
    cancel: CancellationToken,
    batch_cancel: CancellationToken,
    tasks: Vec<JoinHandle<()>>,
    batch_task: Option<JoinHandle<()>>,
    sweep_task: Option<JoinHandle<()>>,
}

impl Workers {
    pub async fn shutdown(mut self) {
        self.cancel.cancel();
        for task in std::mem::take(&mut self.tasks) {
            if let Err(error) = task.await {
                tracing::error!(%error, "ingest worker join");
            }
        }
        self.batch_cancel.cancel();
        if let Err(error) = self.batch_task.take().expect("batch task").await {
            tracing::error!(%error, "ingest batcher join");
        }
        if let Err(error) = self.sweep_task.take().expect("sweep task").await {
            tracing::error!(%error, "ingest sweeper join");
        }
    }
}

impl Drop for Workers {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.batch_cancel.cancel();
    }
}

pub fn start(ingest: &Arc<Ingest>) -> anyhow::Result<Workers> {
    let receiver = ingest
        .accepted_rx
        .lock()
        .expect("append receiver lock")
        .take()
        .context("ingest workers already started")?;
    let cancel = CancellationToken::new();
    let batch_cancel = CancellationToken::new();
    let batch_task = tokio::spawn(run_batcher(ingest.clone(), receiver, batch_cancel.clone()));
    let mut tasks = Vec::with_capacity(ingest.config.esi.max_inflight);
    for _ in 0..ingest.config.esi.max_inflight {
        tasks.push(tokio::spawn(run_worker(
            ingest.clone(),
            cancel.child_token(),
        )));
    }
    let sweep_ingest = ingest.clone();
    let sweep_cancel = cancel.child_token();
    let sweep_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(3_600));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = sweep_cancel.cancelled() => break,
                _ = interval.tick() => {
                    if let Err(error) = sweep_ingest.db.sweep_failed(sweep_ingest.now_ms()).await {
                        tracing::error!(%error, "sweep failed rows");
                    }
                }
            }
        }
    });
    Ok(Workers {
        cancel,
        batch_cancel,
        tasks,
        batch_task: Some(batch_task),
        sweep_task: Some(sweep_task),
    })
}

async fn run_worker(ingest: Arc<Ingest>, cancel: CancellationToken) {
    loop {
        let notified = ingest.notify.notified();
        if cancel.is_cancelled() {
            break;
        }
        let now = ingest.now_ms();
        let paused_until = ingest.paused_until_ms.load(Ordering::Relaxed);
        if paused_until > now {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = notified => {},
                _ = tokio::time::sleep(Duration::from_millis((paused_until - now).min(1_000) as u64)) => {},
            }
            continue;
        }
        let lane_one = ingest.budget.lane_available(1, now);
        let lane_three = ingest.budget.lane_available(3, now);
        let item = match ingest
            .db
            .claim_next(now, lane_one, lane_three, LEASE_MS)
            .await
        {
            Ok(item) => item,
            Err(error) => {
                tracing::error!(%error, "claim ingest queue item");
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {},
                }
                continue;
            }
        };
        let Some(item) = item else {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = notified => {},
                _ = tokio::time::sleep(Duration::from_millis(100)) => {},
            }
            continue;
        };
        process_item(&ingest, item).await;
    }
}

async fn process_item(ingest: &Arc<Ingest>, item: QueueItem) {
    let id = item.id_u32();
    match ingest.store.has(id).await {
        Ok(true) => {
            resolve(ingest, &item, Terminal::Success, item.attempts as u32).await;
            return;
        }
        Ok(false) => {}
        Err(error) => {
            tracing::warn!(%error, id, "check store before ESI fetch");
            release(ingest, &item, ingest.now_ms() + 1_000, item.attempts as u32).await;
            return;
        }
    }
    if !ingest.budget.acquire(item.lane, ingest.now_ms()) {
        release(ingest, &item, item.not_before_ms, item.attempts as u32).await;
        return;
    }
    let hash = item.hash20();
    let url = format!(
        "{}/killmails/{id}/{}",
        ingest.config.esi.base_url.trim_end_matches('/'),
        hash.to_hex()
    );
    metrics::counter!("kb_ingest_esi_requests_total", "lane" => item.lane.to_string()).increment(1);
    let response = ingest
        .esi
        .get(url)
        .header(header::USER_AGENT, &ingest.config.esi.user_agent)
        .header(COMPATIBILITY_DATE, &ingest.config.esi.compat_date)
        .header(header::ACCEPT, "application/json")
        .header(header::ACCEPT_ENCODING, "gzip")
        .send()
        .await;
    let response = match response {
        Ok(response) => response,
        Err(error) => {
            tracing::warn!(%error, id, "ESI request failed");
            ingest.budget.settle(item.lane, true, ingest.now_ms());
            retry_upstream(ingest, item).await;
            return;
        }
    };
    let status = response.status();
    metrics::counter!("kb_ingest_esi_responses_total", "status" => status.as_u16().to_string())
        .increment(1);
    ingest
        .budget
        .settle(item.lane, status.is_success(), ingest.now_ms());
    if response
        .headers()
        .get(RATELIMIT_REMAINING)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .is_some_and(|remaining| remaining < 400)
    {
        let now = ingest.now_ms();
        ingest.budget.zero_total(now);
        pause(ingest, now + 30_000);
    }
    if status == StatusCode::TOO_MANY_REQUESTS {
        let seconds = response
            .headers()
            .get(header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(1);
        pause(
            ingest,
            ingest
                .now_ms()
                .saturating_add((seconds as i64).saturating_mul(1_000)),
        );
        release(ingest, &item, ingest.now_ms(), item.attempts as u32).await;
        return;
    }
    if status.as_u16() == 420 {
        let seconds = response
            .headers()
            .get(ERROR_LIMIT_RESET)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(60)
            .saturating_add(1);
        pause(
            ingest,
            ingest
                .now_ms()
                .saturating_add((seconds as i64).saturating_mul(1_000)),
        );
        release(ingest, &item, ingest.now_ms(), item.attempts as u32).await;
        return;
    }
    if status == StatusCode::NOT_FOUND || status == StatusCode::UNPROCESSABLE_ENTITY {
        metrics::counter!("kb_ingest_bad_pair_total").increment(1);
        resolve(
            ingest,
            &item,
            Terminal::Failed(FailReason::BadPair),
            item.attempts as u32,
        )
        .await;
        return;
    }
    if status != StatusCode::OK {
        retry_upstream(ingest, item).await;
        return;
    }

    let compatibility = response
        .headers()
        .get(COMPATIBILITY_DATE)
        .map(|value| value.to_str().map(str::to_owned))
        .transpose();
    let body = match response.bytes().await {
        Ok(body) => body,
        Err(error) => {
            tracing::warn!(%error, id, "read ESI response body");
            retry_upstream(ingest, item).await;
            return;
        }
    };
    let compatibility = match compatibility {
        Ok(compatibility) => compatibility.unwrap_or_default(),
        Err(error) => {
            tracing::warn!(%error, id, "invalid ESI compatibility header");
            resolve(
                ingest,
                &item,
                Terminal::Failed(FailReason::BadBody),
                item.attempts as u32,
            )
            .await;
            return;
        }
    };
    if body.len() > MAX_BODY_BYTES || body_killmail_id(&body) != Some(id as u64) {
        metrics::counter!("kb_ingest_bad_body_total").increment(1);
        resolve(
            ingest,
            &item,
            Terminal::Failed(FailReason::BadBody),
            item.attempts as u32,
        )
        .await;
        return;
    }
    let fmt_key = format!("esi-killmail;{compatibility};esi");
    let frame = match encode_append_frame(&Record::new(id, hash, 1, body), &fmt_key) {
        Ok(frame) => frame,
        Err(error) => {
            tracing::warn!(%error, id, "encode store append frame");
            metrics::counter!("kb_ingest_bad_body_total").increment(1);
            resolve(
                ingest,
                &item,
                Terminal::Failed(FailReason::BadBody),
                item.attempts as u32,
            )
            .await;
            return;
        }
    };
    let (done, finished) = oneshot::channel();
    if ingest
        .accepted_tx
        .send(Accepted {
            item: item.clone(),
            frame,
            done,
        })
        .await
        .is_err()
    {
        release(
            ingest,
            &item,
            ingest.now_ms() + STORE_REQUEUE_MS,
            item.attempts as u32,
        )
        .await;
        return;
    }
    if finished.await.is_err() {
        tracing::warn!(id, "store batcher stopped before acknowledgement");
    }
}

#[derive(Deserialize)]
struct KillmailId {
    killmail_id: u64,
}

fn body_killmail_id(body: &[u8]) -> Option<u64> {
    serde_json::from_slice::<KillmailId>(body)
        .ok()
        .map(|body| body.killmail_id)
}

async fn retry_upstream(ingest: &Arc<Ingest>, item: QueueItem) {
    let attempts = (item.attempts as u32).saturating_add(1);
    if attempts >= 24 {
        metrics::counter!("kb_ingest_upstream_total").increment(1);
        resolve(
            ingest,
            &item,
            Terminal::Failed(FailReason::Upstream),
            attempts,
        )
        .await;
    } else {
        let jitter = rand::rng().random_range(0.8..=1.2);
        let delay = backoff_ms(attempts, jitter);
        release(
            ingest,
            &item,
            ingest.now_ms().saturating_add(delay),
            attempts,
        )
        .await;
    }
}

fn backoff_ms(attempts: u32, jitter: f64) -> i64 {
    let exponent = attempts.min(10);
    let base = 10_000_u64.saturating_mul(1_u64 << exponent).min(600_000);
    (base as f64 * jitter).round() as i64
}

fn pause(ingest: &Ingest, until_ms: i64) {
    ingest
        .paused_until_ms
        .fetch_max(until_ms, Ordering::Relaxed);
    ingest.wake();
}

async fn release(ingest: &Ingest, item: &QueueItem, not_before_ms: i64, attempts: u32) {
    if let Err(error) = ingest.db.release(item, not_before_ms, attempts).await {
        tracing::error!(%error, id = item.id, "release queue item");
    }
    ingest.wake();
}

async fn resolve(ingest: &Ingest, item: &QueueItem, terminal: Terminal, attempts: u32) {
    if let Err(error) = ingest
        .db
        .resolve(item, terminal, ingest.now_ms(), attempts)
        .await
    {
        tracing::error!(%error, id = item.id, "resolve queue item");
    }
    ingest.wake();
}

#[derive(Deserialize)]
struct AppendResponse {
    results: Vec<AppendResult>,
}

#[derive(Deserialize)]
struct AppendResult {
    status: String,
}

async fn run_batcher(
    ingest: Arc<Ingest>,
    mut receiver: tokio::sync::mpsc::Receiver<Accepted>,
    cancel: CancellationToken,
) {
    let mut deferred = VecDeque::new();
    let mut channel_open = true;
    loop {
        let mut batch = Vec::new();
        let mut bytes = 0_usize;
        let mut deadline = None;
        while batch.len() < MAX_APPEND_ITEMS {
            let next = if let Some(next) = deferred.pop_front() {
                Some(next)
            } else if !channel_open {
                None
            } else if cancel.is_cancelled() {
                match receiver.try_recv() {
                    Ok(next) => Some(next),
                    Err(tokio::sync::mpsc::error::TryRecvError::Empty) => None,
                    Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                        channel_open = false;
                        None
                    }
                }
            } else if batch.is_empty() {
                tokio::select! {
                    _ = cancel.cancelled() => continue,
                    next = receiver.recv() => {
                        if next.is_none() { channel_open = false; }
                        next
                    }
                }
            } else {
                let sleep = tokio::time::sleep_until(
                    deadline.expect("nonempty batch has a collection deadline"),
                );
                tokio::pin!(sleep);
                tokio::select! {
                    _ = cancel.cancelled() => None,
                    _ = &mut sleep => None,
                    next = receiver.recv() => {
                        if next.is_none() { channel_open = false; }
                        next
                    }
                }
            };
            let Some(next) = next else {
                break;
            };
            if !batch.is_empty()
                && (bytes + next.frame.len() > MAX_APPEND_BYTES || batch.len() == MAX_APPEND_ITEMS)
            {
                deferred.push_front(next);
                break;
            }
            bytes += next.frame.len();
            batch.push(next);
            if deadline.is_none() {
                deadline = Some(tokio::time::Instant::now() + Duration::from_millis(50));
            }
        }
        if batch.is_empty() {
            if cancel.is_cancelled() || !channel_open {
                break;
            }
            continue;
        }
        flush_batch(&ingest, batch).await;
        if cancel.is_cancelled() && deferred.is_empty() && receiver.is_empty() {
            break;
        }
    }
}

async fn flush_batch(ingest: &Arc<Ingest>, batch: Vec<Accepted>) {
    let mut frames = BytesMut::new();
    for accepted in &batch {
        frames.extend_from_slice(&accepted.frame);
    }
    let response = ingest
        .store_client
        .post("/internal/v1/append")
        .body(frames.freeze())
        .send()
        .await;
    let results = match response {
        Ok(response) if response.status().is_success() => {
            match response.json::<AppendResponse>().await {
                Ok(response) if response.results.len() == batch.len() => Some(response.results),
                Ok(_) => None,
                Err(error) => {
                    tracing::warn!(%error, "decode store append response");
                    None
                }
            }
        }
        Ok(response) => {
            if response.status() != StatusCode::SERVICE_UNAVAILABLE {
                tracing::warn!(status = %response.status(), "store append failed");
            }
            None
        }
        Err(error) => {
            tracing::warn!(%error, "store append request failed");
            None
        }
    };
    match results {
        Some(results) => {
            let mut resolved = Vec::with_capacity(batch.len());
            for (accepted, result) in batch.iter().zip(results) {
                let terminal = match result.status.as_str() {
                    "stored" | "duplicate" | "conflict" => Terminal::Success,
                    "invalid" => Terminal::Failed(FailReason::BadBody),
                    _ => {
                        release(
                            ingest,
                            &accepted.item,
                            ingest.now_ms() + STORE_REQUEUE_MS,
                            accepted.item.attempts as u32,
                        )
                        .await;
                        continue;
                    }
                };
                metrics::counter!("kb_ingest_store_appends_total", "result" => result.status)
                    .increment(1);
                resolved.push((&accepted.item, terminal, accepted.item.attempts as u32));
            }
            if let Err(error) = ingest.db.resolve_batch(&resolved, ingest.now_ms()).await {
                tracing::warn!(%error, "resolve store append batch");
            }
            for accepted in batch {
                let _ = accepted.done.send(());
            }
        }
        None => {
            for accepted in batch {
                release(
                    ingest,
                    &accepted.item,
                    ingest.now_ms() + STORE_REQUEUE_MS,
                    accepted.item.attempts as u32,
                )
                .await;
                let _ = accepted.done.send(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_only_the_killmail_id_field() {
        assert_eq!(
            body_killmail_id(br#"{"killmail_id":42,"unexpected":{"anything":true}}"#),
            Some(42)
        );
        assert_eq!(body_killmail_id(br#"{"killmail_id":42.0}"#), None);
        assert_eq!(body_killmail_id(br#"{"killmail_id":43}"#), Some(43));
        assert_eq!(body_killmail_id(br#"{"victim":{}}"#), None);
        assert_eq!(body_killmail_id(b"not json"), None);
    }

    #[test]
    fn bounded_exponential_backoff() {
        assert_eq!(backoff_ms(1, 1.0), 20_000);
        assert_eq!(backoff_ms(2, 1.0), 40_000);
        assert_eq!(backoff_ms(24, 1.0), 600_000);
        assert_eq!(backoff_ms(1, 0.8), 16_000);
        assert_eq!(backoff_ms(1, 1.2), 24_000);
    }
}
