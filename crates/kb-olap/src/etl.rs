use crate::{
    config::Config,
    grouping::{
        MonthlyBatch, SequencedRows, bulk_token, follow_token, group_by_month, replay_token,
        unsealed_token,
    },
    rows::{self, CountRow, RecordRows, SeqRow},
    schema::apply_schema,
    sql::{self, Table, TableSet},
};
use anyhow::{Context, Result, anyhow};
use futures_util::{FutureExt, future::join_all};
use kb_core::{
    dims::{Dims, DimsError},
    extract::{EXTRACTOR_VERSION, ExtractError, ExtractorRegistry, Quarantine},
    http::{metrics_recorder, serve_metrics, shutdown_signal},
    prices::PriceHistory,
    store::{
        EventKind, FormatInfo, LocalStore, ReaderOpts, Record, RemoteStore, StoreError, StoreView,
    },
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{fs, path::PathBuf, sync::Arc, time::Duration};
use tokio::time::sleep;

const BULK_CHUNK_BYTES: usize = 16 * 1024 * 1024;

pub struct OpenedStore {
    pub view: Arc<dyn StoreView>,
    pub local: Option<Arc<LocalStore>>,
}

pub fn open_store(config: &Config) -> Result<OpenedStore, StoreError> {
    if let Some(path) = config.store_view.strip_prefix("file:") {
        let path = PathBuf::from(path);
        let store_dir = if path.join("MANIFEST.json").is_file() {
            path
        } else {
            path.join("store")
        };
        let store = Arc::new(LocalStore::open(
            &store_dir,
            ReaderOpts {
                block_cache_bytes: config.block_cache_bytes,
                ..ReaderOpts::default()
            },
            config.io_threads,
            config.io_queue,
        )?);
        Ok(OpenedStore {
            view: store.clone(),
            local: Some(store),
        })
    } else {
        let token = std::env::var(&config.internal_token_env)
            .ok()
            .filter(|token| !token.is_empty())
            .map(Arc::from);
        Ok(OpenedStore {
            view: Arc::new(RemoteStore::with_token(&config.store_view, token)?),
            local: None,
        })
    }
}

pub fn load_dims(config: &Config) -> Result<Arc<Dims>> {
    let path = config.data_dir.join("sde").join("dims.json");
    match Dims::load(&path) {
        Ok(dims) => Ok(Arc::new(dims)),
        Err(DimsError::Open { source, .. }) if source.kind() == std::io::ErrorKind::NotFound => {
            Ok(Arc::new(Dims::default()))
        }
        Err(error) => Err(error.into()),
    }
}

pub struct Etl {
    pub config: Config,
    pub store: OpenedStore,
    pub client: clickhouse::Client,
    pub dims: Arc<Dims>,
    pub prices: PriceHistory,
    pub registry: ExtractorRegistry,
    pub quarantine: Quarantine,
    pub tables: TableSet,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ReplayStats {
    pub requested: usize,
    pub duplicate_ids: usize,
    pub found_raw: u64,
    pub missing_raw: u64,
    pub extracted: u64,
    pub extract_failed: u64,
    pub already_present: u64,
    pub would_insert_kills: u64,
    pub would_insert_attackers: u64,
    pub would_insert_items: u64,
    pub inserted_kills: u64,
    pub inserted_attackers: u64,
    pub inserted_items: u64,
}

#[derive(Clone, Debug)]
pub enum TokenKind {
    Bulk {
        pack: u32,
        generation: u32,
        after_id: Option<u32>,
    },
    Unsealed {
        after_id: Option<u32>,
    },
    Follow,
    Replay {
        digest: String,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PackSpec {
    pack: u32,
    generation: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct BulkState {
    s0: u64,
    target: String,
    packs: Vec<PackSpec>,
    next_pack: usize,
    unsealed_done: bool,
}

impl Etl {
    pub fn new(
        config: Config,
        store: OpenedStore,
        client: clickhouse::Client,
        dims: Arc<Dims>,
    ) -> Result<Arc<Self>> {
        let quarantine = Quarantine::for_tier(&config.data_dir, "olap")?;
        let prices = PriceHistory::new(config.data_dir.join("prices"));
        Ok(Arc::new(Self {
            config,
            store,
            client,
            dims,
            prices,
            registry: ExtractorRegistry::new(),
            quarantine,
            tables: TableSet::default(),
        }))
    }

    pub async fn open(config: Config) -> Result<Arc<Self>> {
        config.validate()?;
        let store = open_store(&config)?;
        let client = clickhouse::Client::default()
            .with_url(&config.clickhouse_url)
            .with_user(&config.clickhouse_user)
            .with_password(std::env::var(&config.clickhouse_password_env).unwrap_or_default());
        apply_schema(&client).await?;
        Self::new(config.clone(), store, client, load_dims(&config)?)
    }

    fn state_path(&self) -> PathBuf {
        self.config.data_dir.join("olap").join("bulk-state.json")
    }

    fn load_state(&self, s0: u64, tables: &TableSet) -> Result<Option<BulkState>> {
        let path = self.state_path();
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let state: BulkState = serde_json::from_slice(&bytes).context("decode olap bulk state")?;
        if state.s0 == s0 && state.target == tables.kills {
            Ok(Some(state))
        } else {
            Ok(None)
        }
    }

    fn save_state(&self, state: &BulkState) -> Result<()> {
        let path = self.state_path();
        fs::create_dir_all(path.parent().expect("olap state has a parent"))?;
        let temporary = path.with_extension("json.tmp");
        fs::write(&temporary, serde_json::to_vec(state)?)?;
        fs::rename(temporary, &path)?;
        Ok(())
    }

    fn clear_state(&self) -> Result<()> {
        match fs::remove_file(self.state_path()) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Replay an explicit ID list through the normal extractor, batch grouping
    /// and deduplicated inserts without touching the online cursor or bulk
    /// state. Only rows missing from kb.kills are inserted. Dry-run reports
    /// what would be written and never appends to the quarantine log.
    pub async fn replay_ids(&self, ids: &[u32], dry_run: bool) -> Result<ReplayStats> {
        let mut stats = ReplayStats::default();
        let mut unique: Vec<u32> = ids.to_vec();
        unique.sort_unstable();
        unique.dedup();
        stats.requested = ids.len();
        stats.duplicate_ids = ids.len() - unique.len();
        let mut sequenced = Vec::new();
        for id in &unique {
            let Some(record) = self.store.view.get(*id).await? else {
                stats.missing_raw += 1;
                continue;
            };
            stats.found_raw += 1;
            // Replay is historical, not a live event: never let a killmail
            // ID (which is much larger than the current event sequence) move
            // the daemon cursor forward.
            let seq = 0;
            match self.prepare_record_inner(seq, record, !dry_run).await? {
                Some(rows) => {
                    stats.extracted += 1;
                    sequenced.push(SequencedRows { seq, rows });
                }
                None => {
                    stats.extract_failed += 1;
                }
            }
        }
        let mut groups = group_by_month(sequenced);
        let tables = &self.tables;
        for group in groups.values_mut() {
            let ids: Vec<u32> = group.records.keys().copied().collect();
            let existing =
                sql::existing_ids(&self.client, &tables.kills, group.bucket, &ids).await?;
            stats.already_present += existing.len() as u64;
            for id in existing {
                group.records.remove(&id);
            }
            group.set_seq(0);
            // Token only the actual IDs inserted after the anti-join, so a
            // retry after a partial table write remains deterministic even if
            // the input file changes.
            let mut digest = Sha256::new();
            digest.update(EXTRACTOR_VERSION.to_be_bytes());
            for id in group.records.keys() {
                digest.update(id.to_be_bytes());
            }
            let digest = digest.finalize()[..8]
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            let token = TokenKind::Replay { digest };
            let attackers = group.attackers().count();
            let items = group.items().count();
            let kills = group.kills().count();
            if dry_run {
                stats.would_insert_kills += kills as u64;
                stats.would_insert_attackers += attackers as u64;
                stats.would_insert_items += items as u64;
            } else {
                self.insert_batch(group, tables, &token, None).await?;
                stats.inserted_kills += kills as u64;
                stats.inserted_attackers += attackers as u64;
                stats.inserted_items += items as u64;
            }
        }
        Ok(stats)
    }

    pub async fn cursor(&self, tables: &TableSet) -> Result<u64> {
        let query = format!("SELECT max(seq) AS seq FROM {}", tables.kills);
        Ok(self
            .client
            .query_raw(&query)
            .fetch_one::<SeqRow>()
            .await?
            .seq)
    }

    pub async fn count(&self, table: &str) -> Result<u64> {
        let query = format!("SELECT count() AS count FROM {table}");
        Ok(self
            .client
            .query_raw(&query)
            .fetch_one::<CountRow>()
            .await?
            .count)
    }

    pub async fn bulk(&self, tables: &TableSet) -> Result<u64> {
        let local_snapshot = match &self.store.local {
            Some(store) => Some(store.snapshot()?),
            None => None,
        };
        let s0 = match &local_snapshot {
            Some(snapshot) => snapshot.high_seq(),
            None => self.store.view.high_seq().await?,
        };
        let packs = if let Some(snapshot) = &local_snapshot {
            snapshot
                .manifest()
                .packs
                .iter()
                .map(|pack| PackSpec {
                    pack: pack.n,
                    generation: pack.generation,
                })
                .collect::<Vec<_>>()
        } else {
            let status = self.store.view.status().await?;
            if status.max_id == 0 {
                Vec::new()
            } else {
                (0..=status.max_id >> 16)
                    .map(|pack| PackSpec {
                        pack,
                        generation: 0,
                    })
                    .collect()
            }
        };
        let mut state = self.load_state(s0, tables)?.unwrap_or(BulkState {
            s0,
            target: tables.kills.clone(),
            packs,
            next_pack: 0,
            unsealed_done: false,
        });
        self.save_state(&state)?;
        while state.next_pack < state.packs.len() {
            let end = (state.next_pack + self.config.bulk_concurrency).min(state.packs.len());
            let tasks = state.packs[state.next_pack..end].iter().map(|pack| {
                let pack = pack.clone();
                async move {
                    let mut after_id = None;
                    loop {
                        let chunk = match self
                            .store
                            .view
                            .pack_chunk(pack.pack, after_id, BULK_CHUNK_BYTES)
                            .await
                        {
                            Ok(chunk) => chunk,
                            Err(StoreError::Remote { status: 404, .. }) => break,
                            Err(error) => return Err(error.into()),
                        };
                        let next_id = chunk.next_id;
                        self.process_records(
                            chunk.records.into_iter().map(|record| (s0, record)),
                            tables,
                            TokenKind::Bulk {
                                pack: pack.pack,
                                generation: pack.generation,
                                after_id,
                            },
                            None,
                        )
                        .await?;
                        let Some(next_id) = next_id else {
                            break;
                        };
                        after_id = Some(next_id);
                    }
                    Ok::<(), anyhow::Error>(())
                }
            });
            for result in join_all(tasks).await {
                result?;
            }
            state.next_pack = end;
            self.save_state(&state)?;
        }
        if !state.unsealed_done {
            let mut after_id = None;
            loop {
                let chunk = self
                    .store
                    .view
                    .unsealed_chunk(after_id, BULK_CHUNK_BYTES)
                    .await?;
                let next_id = chunk.next_id;
                self.process_records(
                    chunk.records.into_iter().map(|record| (s0, record)),
                    tables,
                    TokenKind::Unsealed { after_id },
                    None,
                )
                .await?;
                let Some(next_id) = next_id else {
                    break;
                };
                after_id = Some(next_id);
            }
            state.unsealed_done = true;
            self.save_state(&state)?;
        }
        self.clear_state()?;
        Ok(s0)
    }

    async fn prepare_record(&self, seq: u64, record: Record) -> Result<Option<RecordRows>> {
        self.prepare_record_inner(seq, record, true).await
    }

    async fn prepare_record_inner(
        &self,
        seq: u64,
        record: Record,
        quarantine: bool,
    ) -> Result<Option<RecordRows>> {
        let format = match self.store.view.format(record.fmt).await? {
            Some(format) => format,
            None => FormatInfo::new(
                record.fmt,
                "unknown",
                None,
                kb_core::store::FormatOrigin::Esi,
            ),
        };
        match rows::extract_record_with_prices(
            &record,
            &format,
            &self.registry,
            &self.dims,
            &self.prices,
            seq,
            self.config.items,
        ) {
            Ok(rows) => Ok(Some(rows)),
            Err(error) => {
                if quarantine {
                    self.quarantine
                        .append(&format, u64::from(record.id.0), error)?;
                }
                metrics::counter!("kb_olap_extract_errors_total", "fmt" => format.fmt_key(), "reason" => error.reason).increment(1);
                Ok(None)
            }
        }
    }

    async fn process_records(
        &self,
        records: impl IntoIterator<Item = (u64, Record)>,
        tables: &TableSet,
        token: TokenKind,
        crash_after: Option<Table>,
    ) -> Result<()> {
        let mut sequenced = Vec::new();
        for (seq, record) in records {
            if let Some(rows) = self.prepare_record(seq, record).await? {
                sequenced.push(SequencedRows { seq, rows });
            }
        }
        let mut groups = group_by_month(sequenced);
        for group in groups.values_mut() {
            self.insert_batch(group, tables, &token, crash_after)
                .await?;
        }
        Ok(())
    }

    pub async fn insert_batch(
        &self,
        batch: &mut MonthlyBatch,
        tables: &TableSet,
        token: &TokenKind,
        crash_after: Option<Table>,
    ) -> Result<()> {
        let ids: Vec<u32> = batch.records.keys().copied().collect();
        let existing = sql::existing_ids(&self.client, &tables.kills, batch.bucket, &ids).await?;
        for id in existing {
            batch.records.remove(&id);
        }
        let attackers: Vec<_> = batch.attackers().cloned().collect();
        let items: Vec<_> = batch.items().cloned().collect();
        let kills: Vec<_> = batch.kills().cloned().collect();
        for table in [Table::Attackers, Table::Items, Table::Kills] {
            let token = match token {
                TokenKind::Bulk {
                    pack,
                    generation,
                    after_id,
                } => {
                    let token = bulk_token(EXTRACTOR_VERSION, *pack, *generation, batch.bucket.key);
                    after_id.map_or(token.clone(), |after_id| {
                        format!("{token}-after-{after_id}")
                    })
                }
                TokenKind::Unsealed { after_id } => {
                    let token = unsealed_token(EXTRACTOR_VERSION, batch.bucket.key);
                    after_id.map_or(token.clone(), |after_id| {
                        format!("{token}-after-{after_id}")
                    })
                }
                TokenKind::Follow => follow_token(
                    EXTRACTOR_VERSION,
                    batch.seq_lo,
                    batch.seq_hi,
                    batch.bucket.key,
                    table.as_str(),
                ),
                TokenKind::Replay { digest } => {
                    replay_token(EXTRACTOR_VERSION, digest, batch.bucket.key, table.as_str())
                }
            };
            match table {
                Table::Attackers => {
                    sql::insert_rows(&self.client, tables.table(table), &attackers, &token).await?
                }
                Table::Items => {
                    sql::insert_rows(&self.client, tables.table(table), &items, &token).await?
                }
                Table::Kills => {
                    sql::insert_rows(&self.client, tables.table(table), &kills, &token).await?
                }
            }
            let row_count = match table {
                Table::Attackers => attackers.len(),
                Table::Items => items.len(),
                Table::Kills => kills.len(),
            };
            metrics::counter!("kb_olap_rows_total", "table" => table.as_str())
                .increment(row_count as u64);
            if crash_after == Some(table) {
                return Err(anyhow!("injected crash after {}", table.as_str()));
            }
        }
        Ok(())
    }

    pub async fn follow_once(
        &self,
        cursor: u64,
        tables: &TableSet,
        crash_after: Option<Table>,
    ) -> Result<Option<u64>> {
        let events = self
            .store
            .view
            .events_after(cursor, self.config.batch_events)
            .await?;
        let mut records = Vec::new();
        let mut last = cursor;
        for event in events {
            match event.kind {
                EventKind::Record => {
                    let Some(record) = self.store.view.get(event.id).await? else {
                        // Match the local reader's journal polling: an event
                        // can be visible one tick before its body is indexed.
                        metrics::counter!("kb_olap_event_body_missing_total").increment(1);
                        break;
                    };
                    records.push((event.seq, record));
                }
                EventKind::PackRef => {
                    if !records.is_empty() {
                        self.process_records(
                            std::mem::take(&mut records),
                            tables,
                            TokenKind::Follow,
                            crash_after,
                        )
                        .await?;
                    }
                    let mut after_id = None;
                    loop {
                        let chunk = self
                            .store
                            .view
                            .pack_chunk(event.id, after_id, BULK_CHUNK_BYTES)
                            .await?;
                        let next_id = chunk.next_id;
                        self.process_records(
                            chunk.records.into_iter().map(|record| (event.seq, record)),
                            tables,
                            TokenKind::Follow,
                            crash_after,
                        )
                        .await?;
                        let Some(next_id) = next_id else {
                            break;
                        };
                        after_id = Some(next_id);
                    }
                }
            }
            last = event.seq;
        }
        self.process_records(records, tables, TokenKind::Follow, crash_after)
            .await?;
        if last == cursor {
            Ok(None)
        } else {
            Ok(Some(last))
        }
    }

    pub async fn follow_from(&self, mut cursor: u64, tables: &TableSet) -> Result<u64> {
        while let Some(next) = self.follow_once(cursor, tables, None).await? {
            cursor = next;
        }
        Ok(cursor)
    }

    async fn update_lag(&self, cursor: u64) -> Result<()> {
        let high = self.store.view.high_seq().await?;
        metrics::gauge!("kb_olap_lag_events").set(high.saturating_sub(cursor) as f64);
        Ok(())
    }

    pub async fn run(self: Arc<Self>) -> Result<()> {
        let mut shutdown = shutdown_signal().boxed();
        let mut backoff = Duration::from_secs(1);
        let (mut cursor, mut needs_bulk) = loop {
            let result = async {
                let cursor = self.cursor(&self.tables).await?;
                let needs_bulk =
                    self.count(&self.tables.kills).await? == 0 || self.state_path().exists();
                Ok::<(u64, bool), anyhow::Error>((cursor, needs_bulk))
            }
            .await;
            match result {
                Ok(state) => break state,
                Err(error) => {
                    metrics::counter!("kb_olap_errors_total").increment(1);
                    tracing::warn!(%error, "olap startup failed; retrying");
                    tokio::select! {
                        _ = &mut shutdown => return Ok(()),
                        _ = sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(60));
                }
            }
        };
        loop {
            let result = if needs_bulk {
                match self.bulk(&self.tables).await {
                    Ok(_) => {
                        needs_bulk = false;
                        self.cursor(&self.tables).await.map(|next| {
                            cursor = next;
                        })
                    }
                    Err(error) => Err(error),
                }
            } else {
                match self.follow_once(cursor, &self.tables, None).await {
                    Ok(next) => {
                        if let Some(next) = next {
                            cursor = next;
                        }
                        Ok(())
                    }
                    Err(error) => Err(error),
                }
            };
            if let Err(error) = result {
                metrics::counter!("kb_olap_errors_total").increment(1);
                tracing::warn!(%error, "olap step failed; retrying");
                tokio::select! {
                    _ = &mut shutdown => return Ok(()),
                    _ = sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(Duration::from_secs(60));
                continue;
            }
            backoff = Duration::from_secs(1);
            if let Err(error) = self.update_lag(cursor).await {
                tracing::warn!(%error, "olap lag probe failed");
            }
            tokio::select! {
                _ = &mut shutdown => return Ok(()),
                _ = sleep(Duration::from_millis(self.config.batch_ms)) => {}
            }
        }
    }

    pub async fn rebuild(&self) -> Result<()> {
        let next = TableSet::new("kb", true);
        for table in [Table::Attackers, Table::Items, Table::Kills] {
            let name = next.table(table);
            self.client
                .query_raw(&format!("DROP TABLE IF EXISTS {name}"))
                .execute()
                .await?;
            let current = self.tables.table(table);
            self.client
                .query_raw(&format!("CREATE TABLE {name} AS {current}"))
                .execute()
                .await?;
        }
        let s0 = self.bulk(&next).await?;
        let mut cursor = self.cursor(&next).await?;
        if cursor == 0 {
            cursor = s0;
        }
        loop {
            let high = self.store.view.high_seq().await?;
            if cursor >= high {
                break;
            }
            cursor = self
                .follow_once(cursor, &next, None)
                .await?
                .ok_or_else(|| anyhow!("store cursor did not advance"))?;
        }
        for table in [Table::Attackers, Table::Items, Table::Kills] {
            self.client
                .query_raw(&format!(
                    "EXCHANGE TABLES {} AND {}",
                    self.tables.table(table),
                    next.table(table)
                ))
                .execute()
                .await?;
        }
        if self.config.rebuild_grace_secs > 0 {
            sleep(Duration::from_secs(self.config.rebuild_grace_secs)).await;
        }
        for table in [Table::Attackers, Table::Items, Table::Kills] {
            self.client
                .query_raw(&format!("DROP TABLE IF EXISTS {}", next.table(table)))
                .execute()
                .await?;
        }
        Ok(())
    }
}

pub async fn serve(config: Config) -> Result<()> {
    let etl = Etl::open(config).await?;
    let metrics = metrics_recorder()?;
    let metrics_task = tokio::spawn(serve_metrics(
        etl.config.metrics_listen,
        metrics,
        shutdown_signal(),
    ));
    let etl_task = tokio::spawn(etl.clone().run());
    let result = etl_task.await?;
    metrics_task.abort();
    result
}

pub fn dims_path(config: &Config) -> PathBuf {
    config.data_dir.join("sde").join("dims.json")
}

pub fn load_dims_from_disk(config: &Config) -> Result<Dims> {
    Ok(Dims::load(dims_path(config))?)
}

pub fn extract_error(reason: &'static str) -> ExtractError {
    ExtractError::new(reason)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grouping::month_bucket;
    use async_trait::async_trait;
    use bytes::Bytes;
    use kb_core::{
        ids::Hash20,
        store::{Event, RemoteState},
    };
    use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
    use std::sync::Mutex;

    #[derive(Clone)]
    struct DelayedStore {
        event: Event,
        record: Arc<Mutex<Option<Record>>>,
    }

    #[async_trait]
    impl StoreView for DelayedStore {
        async fn has(&self, id: u32) -> Result<bool, StoreError> {
            Ok(self
                .record
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|record| record.id.0 == id))
        }

        async fn get(&self, id: u32) -> Result<Option<Record>, StoreError> {
            Ok(self
                .record
                .lock()
                .unwrap()
                .as_ref()
                .filter(|record| record.id.0 == id)
                .cloned())
        }

        async fn events_after(&self, seq: u64, limit: usize) -> Result<Vec<Event>, StoreError> {
            Ok((limit > 0 && self.event.seq > seq)
                .then(|| vec![self.event.clone()])
                .unwrap_or_default())
        }

        async fn high_seq(&self) -> Result<u64, StoreError> {
            Ok(self.event.seq)
        }

        async fn status(&self) -> Result<RemoteState, StoreError> {
            Ok(RemoteState {
                high_seq: self.event.seq,
                ..RemoteState::default()
            })
        }

        async fn format(&self, id: u16) -> Result<Option<FormatInfo>, StoreError> {
            Ok((id == 1).then(|| {
                FormatInfo::new(
                    1,
                    "esi-killmail",
                    Some("2020-01-01".into()),
                    kb_core::store::FormatOrigin::Esi,
                )
            }))
        }

        async fn iter_pack(&self, _pack_no: u32) -> Result<Vec<Record>, StoreError> {
            Ok(Vec::new())
        }

        async fn iter_unsealed(&self) -> Result<Vec<Record>, StoreError> {
            Ok(Vec::new())
        }
    }

    #[derive(clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct EmptyId {
        #[allow(dead_code)]
        killmail_id: u32,
    }

    fn missing_count(snapshotter: &Snapshotter) -> u64 {
        snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .find_map(|(key, _, _, value)| {
                if key.key().name() != "kb_olap_event_body_missing_total" {
                    return None;
                }
                Some(match value {
                    DebugValue::Counter(value) => value,
                    other => panic!("unexpected metric value: {other:?}"),
                })
            })
            .unwrap_or(0)
    }

    #[tokio::test]
    async fn missing_body_keeps_cursor_until_body_appears() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        recorder.install().unwrap();

        let record = Record::new(
            1,
            Hash20([1; 20]),
            1,
            Bytes::from_static(
                br#"{"killmail_id":1,"killmail_time":"2024-01-01T00:00:00Z","solar_system_id":300,"victim":{"character_id":10,"ship_type_id":11},"attackers":[{"character_id":20,"ship_type_id":21,"final_blow":true}]}"#,
            ),
        );
        let store = DelayedStore {
            event: Event::record(1, &record),
            record: Arc::new(Mutex::new(None)),
        };
        let temp = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.data_dir = temp.path().to_owned();
        let mock = clickhouse::test::Mock::new();
        let client = clickhouse::Client::default().with_mock(&mock);
        let etl = Etl::new(
            config,
            OpenedStore {
                view: Arc::new(store.clone()),
                local: None,
            },
            client,
            Arc::new(Dims::default()),
        )
        .unwrap();

        assert_eq!(etl.follow_once(0, &etl.tables, None).await.unwrap(), None);
        assert_eq!(missing_count(&snapshotter), 1);

        *store.record.lock().unwrap() = Some(record);
        mock.add(clickhouse::test::handlers::provide(Vec::<EmptyId>::new()));
        let attackers = mock.add(clickhouse::test::handlers::record::<crate::rows::AttackerRow>());
        let kills = mock.add(clickhouse::test::handlers::record::<crate::rows::KillRow>());
        assert_eq!(
            etl.follow_once(0, &etl.tables, None).await.unwrap(),
            Some(1)
        );
        assert_eq!(missing_count(&snapshotter), 0);
        let attackers: Vec<_> = attackers.collect().await;
        assert_eq!(attackers.len(), 1);
        let kills: Vec<_> = kills.collect().await;
        assert_eq!(kills.len(), 1);
        assert_eq!(kills[0].seq, 1);
    }

    #[test]
    fn month_bounds_are_valid_for_epoch_and_leap_year() {
        assert_eq!(month_bucket(0).key, 197001);
        assert_eq!(month_bucket(1_583_020_800).key, 202003); // 2020-03-01
        assert_eq!(month_bucket(1_583_020_800).start, 1_583_020_800);
    }

    #[test]
    fn default_config_is_bounded() {
        let config = Config::default();
        assert!(config.bulk_concurrency <= 4);
        assert!(config.items);
    }
}
