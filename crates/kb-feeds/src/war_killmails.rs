use crate::adapter::{
    ActivitySink, FeedAdapter, FeedError, SourceKind, bounded_body, note_error, note_items,
    note_skipped, note_success, record_error, record_success, send,
};
use crate::config::WarKillmailsConfig;
use crate::enqueue::{Enqueuer, Pair};
use crate::state::{load_json, save_json};
use async_trait::async_trait;
use httpdate::HttpDate;
use kb_core::ids::{Hash20, KillId};
use reqwest::{
    Client, StatusCode,
    header::{ETAG, EXPIRES, IF_MODIFIED_SINCE, IF_NONE_MATCH},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::sync::Mutex;

fn expires_after(headers: &reqwest::header::HeaderMap) -> u64 {
    headers
        .get(EXPIRES)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<HttpDate>().ok())
        .map(|value| std::time::SystemTime::from(value))
        .and_then(|value| value.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |value| value.as_secs())
}

const MAX_PAGE_BYTES: usize = 8 * 1024 * 1024;
const MAX_PAGES: u32 = 10_000;

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
struct WarCursor {
    pages: u32,
    etags: BTreeMap<u32, String>,
    modified: BTreeMap<u32, String>,
    not_before: u64,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
struct WarState {
    directory_etag: Option<String>,
    directory_modified: Option<String>,
    directory: Vec<u64>,
    directory_not_before: u64,
    rate_limit_not_before: u64,
    wars: BTreeMap<u64, WarCursor>,
}

struct WarDirectory {
    ids: BTreeSet<u64>,
    etag: Option<String>,
    modified: Option<String>,
    not_before: u64,
}

#[derive(Deserialize)]
struct WarKillmail {
    killmail_id: KillId,
    #[serde(default)]
    killmail_hash: Option<Hash20>,
    #[serde(default)]
    zkb: Option<Zkb>,
}

#[derive(Deserialize)]
struct Zkb {
    #[serde(default)]
    hash: Option<Hash20>,
}

struct FetchedWar {
    pairs: Vec<Pair>,
    skipped: usize,
    cursor: WarCursor,
}

pub(crate) struct WarKillmailsAdapter {
    config: WarKillmailsConfig,
    client: Client,
    enqueuer: Arc<Enqueuer>,
    state_path: PathBuf,
    state: Mutex<WarState>,
    next_request: Mutex<tokio::time::Instant>,
}

impl WarKillmailsAdapter {
    pub(crate) fn new(
        config: WarKillmailsConfig,
        client: Client,
        enqueuer: Arc<Enqueuer>,
        state_path: PathBuf,
    ) -> anyhow::Result<Self> {
        let state = load_json(&state_path)?.unwrap_or_default();
        Ok(Self {
            config,
            client,
            enqueuer,
            state_path,
            state: Mutex::new(state),
            next_request: Mutex::new(tokio::time::Instant::now()),
        })
    }

    async fn pace(&self) {
        let next = {
            let mut next = self.next_request.lock().await;
            let now = tokio::time::Instant::now();
            let scheduled = (*next).max(now);
            *next = scheduled + Duration::from_millis(self.config.request_interval_ms);
            scheduled
        };
        tokio::time::sleep_until(next).await;
    }

    async fn request_page(
        &self,
        war_id: u64,
        page: u32,
        etag: Option<&str>,
    ) -> Result<reqwest::Response, FeedError> {
        let wait_until = self.state.lock().await.rate_limit_not_before;
        let now = crate::adapter::unix_time();
        if wait_until > now {
            tokio::time::sleep(Duration::from_secs(wait_until - now)).await;
        }
        self.pace().await;
        let url = format!(
            "{}/latest/wars/{war_id}/killmails/?datasource=tranquility&page={page}",
            self.config.base_url.trim_end_matches('/')
        );
        let mut request = self.client.get(url);
        if let Some(etag) = etag {
            request = request.header(IF_NONE_MATCH, etag);
        }
        let modified = self
            .state
            .lock()
            .await
            .wars
            .get(&war_id)
            .and_then(|war| war.modified.get(&page))
            .cloned();
        if let Some(modified) = modified {
            request = request.header(IF_MODIFIED_SINCE, modified);
        }
        let response = send(
            request,
            Duration::from_secs(self.config.request_timeout_secs),
        )
        .await?;
        if response.status() == StatusCode::TOO_MANY_REQUESTS
            || response.status() == StatusCode::IM_A_TEAPOT
        {
            let headers = response.headers();
            let reset = headers
                .get("retry-after")
                .or_else(|| headers.get("x-esi-error-limit-reset"))
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(60);
            let until = crate::adapter::unix_time().saturating_add(reset);
            let mut state = self.state.lock().await;
            state.rate_limit_not_before = state.rate_limit_not_before.max(until);
        }
        Ok(response)
    }

    async fn fetch_directory(&self) -> Result<WarDirectory, FeedError> {
        let previous = self.state.lock().await;
        if previous.directory_not_before > crate::adapter::unix_time() {
            let directory = WarDirectory {
                ids: previous.directory.iter().copied().collect(),
                etag: previous.directory_etag.clone(),
                modified: previous.directory_modified.clone(),
                not_before: previous.directory_not_before,
            };
            drop(previous);
            return Ok(directory);
        }
        let wait_until = previous.rate_limit_not_before;
        drop(previous);
        if wait_until > crate::adapter::unix_time() {
            tokio::time::sleep(Duration::from_secs(
                wait_until - crate::adapter::unix_time(),
            ))
            .await;
        }
        self.pace().await;
        let previous = self.state.lock().await;
        let url = format!(
            "{}/latest/wars/?datasource=tranquility",
            self.config.base_url.trim_end_matches('/')
        );
        let mut request = self.client.get(url);
        if let Some(etag) = &previous.directory_etag {
            request = request.header(IF_NONE_MATCH, etag);
        }
        if let Some(modified) = &previous.directory_modified {
            request = request.header(IF_MODIFIED_SINCE, modified);
        }
        let response = send(
            request,
            Duration::from_secs(self.config.request_timeout_secs),
        )
        .await?;
        let status = response.status();
        if status == StatusCode::NOT_MODIFIED {
            let etag = previous.directory_etag.clone();
            let modified = previous.directory_modified.clone();
            let not_before = expires_after(response.headers()).max(previous.directory_not_before);
            let ids = previous.directory.iter().copied().collect::<BTreeSet<_>>();
            drop(previous);
            return Ok(WarDirectory {
                ids,
                etag,
                modified,
                not_before,
            });
        }
        if !status.is_success() {
            return Err(FeedError::status(status));
        }
        let etag = response
            .headers()
            .get(ETAG)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let modified = response
            .headers()
            .get("last-modified")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let not_before = expires_after(response.headers());
        let body = bounded_body(response, MAX_PAGE_BYTES).await?;
        let directory: Vec<u64> =
            serde_json::from_slice(&body).map_err(|error| FeedError::new("decode", error))?;
        let ids = directory
            .into_iter()
            .chain(previous.directory.iter().copied())
            .chain(self.config.war_ids.iter().copied())
            .filter(|id| *id > 0)
            .collect::<BTreeSet<_>>();
        drop(previous);
        Ok(WarDirectory {
            ids,
            etag,
            modified,
            not_before,
        })
    }

    async fn save_directory(&self, directory: WarDirectory) -> Result<(), FeedError> {
        let snapshot = {
            let mut state = self.state.lock().await;
            state.directory_etag = directory.etag;
            state.directory_modified = directory.modified;
            state.directory_not_before = directory.not_before;
            state.directory = directory.ids.into_iter().collect();
            state.clone()
        };
        save_json(&self.state_path, &snapshot).map_err(|error| FeedError::new("state", error))
    }

    async fn fetch_war(&self, war_id: u64) -> Result<FetchedWar, FeedError> {
        let previous = self
            .state
            .lock()
            .await
            .wars
            .get(&war_id)
            .cloned()
            .unwrap_or_default();
        let mut cursor = previous;
        if cursor.not_before > crate::adapter::unix_time() {
            return Ok(FetchedWar {
                pairs: Vec::new(),
                skipped: 0,
                cursor,
            });
        }
        if cursor.pages == 0 {
            cursor.pages = 1;
        }
        let mut pairs = Vec::new();
        let mut skipped = 0;
        let mut page = 1;
        while page <= cursor.pages {
            let etag = cursor.etags.get(&page).cloned();
            let response = self.request_page(war_id, page, etag.as_deref()).await?;
            let status = response.status();
            if status == StatusCode::NOT_MODIFIED {
                cursor.not_before = cursor.not_before.max(expires_after(response.headers()));
                page += 1;
                continue;
            }
            if !status.is_success() {
                return Err(FeedError::status(status));
            }
            if page == 1 {
                let pages = response
                    .headers()
                    .get("x-pages")
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.parse::<u32>().ok())
                    .unwrap_or(1)
                    .clamp(1, MAX_PAGES);
                cursor.pages = pages;
            }
            let etag = response
                .headers()
                .get("etag")
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);
            let modified = response
                .headers()
                .get("last-modified")
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);
            cursor.not_before = cursor.not_before.max(expires_after(response.headers()));
            let body = bounded_body(response, MAX_PAGE_BYTES).await?;
            let records: Vec<WarKillmail> =
                serde_json::from_slice(&body).map_err(|error| FeedError::new("decode", error))?;
            for record in records {
                let hash = record
                    .killmail_hash
                    .or_else(|| record.zkb.and_then(|zkb| zkb.hash));
                if let Some(hash) = hash {
                    pairs.push(Pair {
                        id: record.killmail_id,
                        hash,
                    });
                } else {
                    skipped += 1;
                }
            }
            if let Some(etag) = etag {
                cursor.etags.insert(page, etag);
            } else {
                cursor.etags.remove(&page);
            }
            if let Some(modified) = modified {
                cursor.modified.insert(page, modified);
            } else {
                cursor.modified.remove(&page);
            }
            page += 1;
        }
        cursor.etags.retain(|page, _| *page <= cursor.pages);
        Ok(FetchedWar {
            pairs,
            skipped,
            cursor,
        })
    }

    async fn save_cursor(&self, war_id: u64, cursor: WarCursor) -> Result<(), FeedError> {
        let snapshot = {
            let mut state = self.state.lock().await;
            state.wars.insert(war_id, cursor);
            state.clone()
        };
        save_json(&self.state_path, &snapshot).map_err(|error| FeedError::new("state", error))
    }

    async fn poll_war(&self, war_id: u64) -> Result<usize, FeedError> {
        let fetched = self.fetch_war(war_id).await?;
        for _ in 0..fetched.skipped {
            note_skipped("no_hash");
        }
        let count = fetched.pairs.len();
        if !fetched.pairs.is_empty() {
            self.enqueuer
                .enqueue("war_killmails", &fetched.pairs)
                .await?;
        }
        self.save_cursor(war_id, fetched.cursor).await?;
        Ok(count)
    }
}

#[async_trait]
impl FeedAdapter for Arc<WarKillmailsAdapter> {
    fn kind(&self) -> SourceKind {
        SourceKind::WarKillmails
    }

    async fn run(&self, activity: ActivitySink) {
        let interval = Duration::from_secs(self.config.poll_interval_secs);
        loop {
            let mut had_error = false;
            match self.fetch_directory().await {
                Ok(directory) => {
                    if let Err(error) = self.save_directory(directory).await {
                        note_error(&activity, SourceKind::WarKillmails, error);
                        had_error = true;
                    }
                    note_success(&activity, SourceKind::WarKillmails);
                }
                Err(error) => {
                    note_error(&activity, SourceKind::WarKillmails, error);
                    had_error = true;
                }
            }
            let war_ids = {
                let state = self.state.lock().await;
                let mut ids = state.directory.clone();
                ids.extend(self.config.war_ids.iter().copied());
                ids
            };
            tracing::info!(wars = war_ids.len(), "poll ESI war killmails");
            let mut tasks = tokio::task::JoinSet::new();
            for war_id in war_ids {
                let adapter = self.clone();
                tasks.spawn(async move { (war_id, adapter.poll_war(war_id).await) });
                while tasks.len() >= 16 {
                    if let Some(result) = tasks.join_next().await {
                        match result {
                            Ok((_war_id, Ok(count))) => {
                                note_success(&activity, SourceKind::WarKillmails);
                                note_items(&activity, SourceKind::WarKillmails, count);
                            }
                            Ok((_war_id, Err(error))) => {
                                note_error(&activity, SourceKind::WarKillmails, error);
                                had_error = true;
                            }
                            Err(error) => {
                                note_error(
                                    &activity,
                                    SourceKind::WarKillmails,
                                    FeedError::new("task", error),
                                );
                                had_error = true;
                            }
                        }
                    }
                }
            }
            while let Some(result) = tasks.join_next().await {
                match result {
                    Ok((_war_id, Ok(count))) => {
                        note_success(&activity, SourceKind::WarKillmails);
                        note_items(&activity, SourceKind::WarKillmails, count);
                    }
                    Ok((_war_id, Err(error))) => {
                        note_error(&activity, SourceKind::WarKillmails, error);
                        had_error = true;
                    }
                    Err(error) => {
                        note_error(
                            &activity,
                            SourceKind::WarKillmails,
                            FeedError::new("task", error),
                        );
                        had_error = true;
                    }
                }
            }
            tokio::time::sleep(if had_error {
                interval.min(Duration::from_secs(30))
            } else {
                interval
            })
            .await;
        }
    }

    async fn probe(&self) -> Result<usize, FeedError> {
        let Some(war_id) = self.config.war_ids.first().copied() else {
            return match self.fetch_directory().await {
                Ok(_) => {
                    record_success(SourceKind::WarKillmails);
                    Ok(0)
                }
                Err(error) => Err(error),
            };
        };
        match self.request_page(war_id, 1, None).await {
            Ok(response) if response.status().is_success() => {
                record_success(SourceKind::WarKillmails);
                Ok(0)
            }
            Ok(response) => {
                let error = FeedError::status(response.status());
                record_error(SourceKind::WarKillmails, &error);
                Err(error)
            }
            Err(error) => {
                record_error(SourceKind::WarKillmails, &error);
                Err(error)
            }
        }
    }
}
