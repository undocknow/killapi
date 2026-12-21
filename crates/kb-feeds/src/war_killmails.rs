use crate::adapter::{
    ActivitySink, FeedAdapter, FeedError, SourceKind, bounded_body, note_error, note_items,
    note_skipped, note_success, record_error, record_success, send,
};
use crate::config::WarKillmailsConfig;
use crate::enqueue::{Enqueuer, Pair};
use crate::state::{load_json, save_json};
use async_trait::async_trait;
use kb_core::ids::{Hash20, KillId};
use reqwest::{Client, StatusCode, header::IF_NONE_MATCH};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::Mutex;

const MAX_PAGE_BYTES: usize = 8 * 1024 * 1024;
const MAX_PAGES: u32 = 10_000;

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
struct WarCursor {
    pages: u32,
    etags: BTreeMap<u32, String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
struct WarState {
    wars: BTreeMap<u64, WarCursor>,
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
        })
    }

    async fn request_page(
        &self,
        war_id: u64,
        page: u32,
        etag: Option<&str>,
    ) -> Result<reqwest::Response, FeedError> {
        let url = format!(
            "{}/latest/wars/{war_id}/killmails/?datasource=tranquility&page={page}",
            self.config.base_url.trim_end_matches('/')
        );
        let mut request = self.client.get(url);
        if let Some(etag) = etag {
            request = request.header(IF_NONE_MATCH, etag);
        }
        send(
            request,
            Duration::from_secs(self.config.request_timeout_secs),
        )
        .await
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
            let body = bounded_body(response, MAX_PAGE_BYTES).await?;
            let records: Vec<WarKillmail> =
                serde_json::from_slice(&body).map_err(|error| FeedError::new("decode", error))?;
            for record in records {
                let hash = record.killmail_hash.or_else(|| {
                    record
                        .zkb
                        .and_then(|zkb| zkb.hash)
                });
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
        save_json(&self.state_path, &snapshot)
            .map_err(|error| FeedError::new("state", error))
    }
}

#[async_trait]
impl FeedAdapter for WarKillmailsAdapter {
    fn kind(&self) -> SourceKind {
        SourceKind::WarKillmails
    }

    async fn run(&self, activity: ActivitySink) {
        let interval = Duration::from_secs(self.config.poll_interval_secs);
        loop {
            let mut had_error = false;
            for war_id in &self.config.war_ids {
                match self.fetch_war(*war_id).await {
                    Ok(fetched) => {
                        for _ in 0..fetched.skipped {
                            note_skipped("no_hash");
                        }
                        if !fetched.pairs.is_empty() {
                            match self.enqueuer.enqueue("war_killmails", &fetched.pairs).await {
                                Ok(()) => {
                                    note_items(&activity, SourceKind::WarKillmails, fetched.pairs.len());
                                }
                                Err(error) => {
                                    note_error(&activity, SourceKind::WarKillmails, error);
                                    had_error = true;
                                    continue;
                                }
                            }
                        }
                        note_success(&activity, SourceKind::WarKillmails);
                        if let Err(error) = self.save_cursor(*war_id, fetched.cursor).await {
                            note_error(&activity, SourceKind::WarKillmails, error);
                            had_error = true;
                        }
                    }
                    Err(error) => {
                        note_error(&activity, SourceKind::WarKillmails, error);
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
            return Ok(0);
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
