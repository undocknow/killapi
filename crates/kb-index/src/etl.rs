use crate::{
    config::Config,
    day_index::{DayIndex, IdWindow},
    schema::{self, Fields},
};
use anyhow::{Context, Result};
use kb_core::{
    compat::{Space, make_zkb},
    dims::Dims,
    extract::{BAD_VALUE, EXTRACTOR_VERSION, ExtractError, ExtractorRegistry, Quarantine},
    prices::PriceHistory,
    store::{
        EventKind, FormatInfo, LocalStore, ReaderOpts, Record, RemoteStore, StoreError, StoreView,
    },
};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    fs,
    future::Future,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, AtomicU32, Ordering},
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};
use tantivy::{
    Index, IndexReader, IndexWriter, ReloadPolicy, Term, collector::Count, query::TermQuery,
    schema::TantivyDocument,
};
use tokio::sync::Mutex;

const PACK_CHUNK_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Phase {
    #[default]
    Bulk,
    Follow,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CommitPayload {
    pub phase: Phase,
    #[serde(default)]
    pub next_pack: u32,
    #[serde(default)]
    pub cursor_seq: u64,
    pub extractor: u16,
}

fn resolve_bulk_state(payload: Option<&CommitPayload>, max_pack: u32) -> (Phase, u32, bool) {
    match payload {
        None => (Phase::Bulk, 0, false),
        Some(payload) if payload.phase == Phase::Bulk => (Phase::Bulk, payload.next_pack, false),
        Some(payload) => {
            let complete = payload.next_pack > max_pack;
            (
                if complete { Phase::Follow } else { Phase::Bulk },
                payload.next_pack,
                complete,
            )
        }
    }
}

impl CommitPayload {
    fn bulk(next_pack: u32, cursor_seq: u64) -> Self {
        Self {
            phase: Phase::Bulk,
            next_pack,
            cursor_seq,
            extractor: EXTRACTOR_VERSION,
        }
    }

    fn follow(cursor_seq: u64) -> Self {
        Self {
            phase: Phase::Follow,
            next_pack: 0,
            cursor_seq,
            extractor: EXTRACTOR_VERSION,
        }
    }

    fn live(cursor_seq: u64, next_pack: u32, complete: bool) -> Self {
        Self {
            phase: if complete { Phase::Follow } else { Phase::Bulk },
            next_pack,
            cursor_seq,
            extractor: EXTRACTOR_VERSION,
        }
    }
}

pub struct Etl {
    pub index: Index,
    pub reader: IndexReader,
    pub fields: Fields,
    pub index_dir: PathBuf,
    pub day_index: RwLock<DayIndex>,
    price_history: PriceHistory,
    store: Arc<dyn StoreView>,
    dims: Arc<Dims>,
    registry: ExtractorRegistry,
    quarantine: Quarantine,
    config: Config,
    writer: Mutex<IndexWriter<TantivyDocument>>,
    rebuild_pool: rayon::ThreadPool,
    bulk_next_pack: AtomicU32,
    bulk_complete: AtomicBool,
}

impl Etl {
    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn store(&self) -> Arc<dyn StoreView> {
        Arc::clone(&self.store)
    }

    pub fn price_history(&self) -> PriceHistory {
        self.price_history.clone()
    }

    pub fn dims(&self) -> Arc<Dims> {
        Arc::clone(&self.dims)
    }

    pub async fn open(
        config: Config,
        store: Arc<dyn StoreView>,
        dims: Arc<Dims>,
    ) -> Result<Arc<Self>> {
        config.validate()?;
        let root = config.index_root();
        fs::create_dir_all(&root).with_context(|| format!("create {}", root.display()))?;
        let version_dir = root.join(format!("v{EXTRACTOR_VERSION}"));
        let current = root.join("CURRENT");
        let current_target = fs::read_link(&current).ok().map(|target| {
            if target.is_absolute() {
                target
            } else {
                root.join(target)
            }
        });
        let candidate = current_target
            .filter(|path| path.join("meta.json").is_file())
            .unwrap_or(version_dir);
        let (mut index, mut fields, mut index_dir) = if candidate.join("meta.json").is_file() {
            let (index, fields) = schema::open_in_dir(&candidate)
                .with_context(|| format!("open index {}", candidate.display()))?;
            (index, fields, candidate)
        } else {
            let (index, fields) = schema::create_in_dir(&candidate)
                .with_context(|| format!("create index {}", candidate.display()))?;
            (index, fields, candidate)
        };
        let existing_payload = read_payload(&index)?;
        if existing_payload
            .as_ref()
            .is_some_and(|payload| payload.extractor != EXTRACTOR_VERSION)
        {
            let rebuild_dir = root.join(format!("v{EXTRACTOR_VERSION}.rebuild"));
            let (new_index, new_fields) = if rebuild_dir.join("meta.json").is_file() {
                schema::open_in_dir(&rebuild_dir)?
            } else {
                schema::create_in_dir(&rebuild_dir)?
            };
            index = new_index;
            fields = new_fields;
            index_dir = rebuild_dir;
        }
        point_current(&root, &index_dir)?;
        let day_index = DayIndex::load(&DayIndex::path(&index_dir))?;
        let stored = read_payload(&index)?;
        let store_state = store.status().await?;
        let max_pack = store_state.max_id >> 16;
        let (phase, next_pack, bulk_complete) = resolve_bulk_state(stored.as_ref(), max_pack);
        let (threads, heap) = if phase == Phase::Bulk {
            (config.rebuild_threads, config.rebuild_heap_bytes)
        } else {
            (config.writer_threads, config.writer_heap_bytes)
        };
        let writer = index.writer_with_num_threads(threads, heap)?;
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::OnCommitWithDelay)
            .try_into()?;
        let mut day_index = day_index;
        if !day_index.hours_ready() {
            day_index.rebuild_hours(&reader.searcher())?;
        }
        let quarantine = Quarantine::for_tier(&config.data_dir, "index")?;
        let rebuild_pool = rayon::ThreadPoolBuilder::new()
            .num_threads(config.rebuild_threads)
            .build()
            .context("create rebuild thread pool")?;
        Ok(Arc::new(Self {
            index,
            reader,
            fields,
            index_dir,
            day_index: RwLock::new(day_index),
            price_history: PriceHistory::new(config.data_dir.join("prices")),
            store,
            dims,
            registry: ExtractorRegistry::new(),
            quarantine,
            config,
            writer: Mutex::new(writer),
            rebuild_pool,
            bulk_next_pack: AtomicU32::new(next_pack),
            bulk_complete: AtomicBool::new(bulk_complete),
        }))
    }

    pub fn payload(&self) -> Result<Option<CommitPayload>> {
        read_payload(&self.index)
    }

    pub fn day_snapshot(&self) -> DayIndex {
        self.day_index.read().expect("day index lock").clone()
    }

    pub fn docs(&self) -> u64 {
        self.reader.searcher().num_docs()
    }

    pub fn segments(&self) -> usize {
        self.reader.searcher().segment_readers().len()
    }

    pub async fn status(&self) -> Result<SearchStatus> {
        let payload = self.payload()?.unwrap_or_else(|| CommitPayload::follow(0));
        let state = self.store.status().await?;
        let bulk_complete = self.bulk_complete.load(Ordering::Relaxed);
        Ok(SearchStatus {
            extractor: EXTRACTOR_VERSION,
            docs: self.docs(),
            cursor_seq: payload.cursor_seq,
            lag_events: state.high_seq.saturating_sub(payload.cursor_seq),
            segments: self.segments(),
            phase: if bulk_complete {
                Phase::Follow
            } else {
                Phase::Bulk
            },
            next_pack: self.bulk_next_pack.load(Ordering::Relaxed),
            max_pack: state.max_id >> 16,
            bulk_complete,
        })
    }

    /// Process one resumable bulk chunk. The returned bool is true once the
    /// follow-phase commit has been written. It is public to make crash tests
    /// deterministic: dropping after one chunk models kill -9.
    pub async fn bulk_chunk(&self, pack_limit: usize) -> Result<bool> {
        let old = self.payload()?;
        if old
            .as_ref()
            .is_some_and(|payload| payload.phase == Phase::Follow)
            && self.bulk_complete.load(Ordering::Relaxed)
        {
            return Ok(true);
        }
        self.bulk_complete.store(false, Ordering::Relaxed);
        let snapshot_high = match old.as_ref() {
            Some(payload) => payload.cursor_seq,
            None => self.store.high_seq().await?,
        };
        let mut next_pack = old.as_ref().map_or(0, |payload| payload.next_pack);
        self.bulk_next_pack.store(next_pack, Ordering::Relaxed);
        let state = self.store.status().await?;
        let max_pack = state.max_id >> 16;
        let mut formats = state
            .formats
            .into_iter()
            .map(|format| (format.id, format))
            .collect::<HashMap<_, _>>();
        let mut processed = 0;
        while next_pack <= max_pack && processed < pack_limit {
            let mut after_id = None;
            loop {
                let chunk = self
                    .store
                    .pack_chunk(next_pack, after_id, PACK_CHUNK_BYTES)
                    .await?;
                let next_id = chunk.next_id;
                self.add_bulk_records(chunk.records, &mut formats).await?;
                if next_id.is_none() || next_id == Some(u32::MAX) {
                    break;
                }
                after_id = next_id;
            }
            next_pack = next_pack.saturating_add(1);
            processed += 1;
            if next_pack == u32::MAX {
                break;
            }
        }
        let finished = next_pack > max_pack || next_pack == u32::MAX;
        let payload = if finished {
            CommitPayload::live(snapshot_high, next_pack, true)
        } else {
            CommitPayload::bulk(next_pack, snapshot_high)
        };
        self.bulk_next_pack.store(next_pack, Ordering::Relaxed);
        self.commit(&payload).await?;
        if finished {
            self.bulk_complete.store(true, Ordering::Relaxed);
        }
        Ok(finished)
    }

    pub async fn bulk(&self) -> Result<()> {
        while !self.bulk_chunk(100).await? {}
        Ok(())
    }

    async fn add_bulk_records(
        &self,
        records: Vec<Record>,
        formats: &mut HashMap<u16, FormatInfo>,
    ) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        for record in &records {
            if !formats.contains_key(&record.fmt) {
                if let Some(format) = self.store.format(record.fmt).await? {
                    formats.insert(format.id, format);
                }
            }
        }
        let registry = self.registry.clone();
        let dims = self.dims.clone();
        let fields = self.fields;
        let prices = self.price_history.clone();
        let results = self.rebuild_pool.install(|| {
            records
                .par_iter()
                .map(|record| {
                    let Some(format) = formats.get(&record.fmt) else {
                        return Err((
                            record.clone(),
                            None,
                            ExtractError::new(kb_core::extract::NO_EXTRACTOR),
                        ));
                    };
                    prepare_record(record, format, &registry, &dims, &prices, &fields)
                        .map_err(|error| (record.clone(), Some(format.clone()), error))
                })
                .collect::<Vec<_>>()
        });
        let writer = self.writer.lock().await;
        for result in results {
            match result {
                Ok(Some(prepared)) => {
                    writer.delete_term(Term::from_field_u64(fields.kid, u64::from(prepared.id)));
                    writer.add_document(prepared.document)?;
                    self.day_index
                        .write()
                        .expect("day index lock")
                        .widen(prepared.id, prepared.time);
                }
                Ok(None) => {}
                Err((record, format, error)) => {
                    self.note_extract_error(&record, format.as_ref(), error)?;
                }
            }
        }
        drop(writer);
        Ok(())
    }

    fn note_extract_error(
        &self,
        record: &Record,
        format: Option<&FormatInfo>,
        error: ExtractError,
    ) -> Result<()> {
        let fallback;
        let format = match format {
            Some(format) => format,
            None => {
                fallback = FormatInfo::new(
                    record.fmt,
                    "unknown",
                    None,
                    kb_core::store::FormatOrigin::Esi,
                );
                &fallback
            }
        };
        self.quarantine
            .append(format, u64::from(record.id.0), error)?;
        Ok(())
    }

    async fn commit(&self, payload: &CommitPayload) -> Result<()> {
        // The file is deliberately widened and durable before the Tantivy
        // commit. A crash can therefore only make the bounds too wide.
        let result: Result<()> = async {
            self.day_index
                .read()
                .expect("day index lock")
                .save(&DayIndex::path(&self.index_dir))?;
            let encoded = serde_json::to_string(payload)?;
            let mut writer = self.writer.lock().await;
            let mut prepared = writer.prepare_commit()?;
            prepared.set_payload(&encoded);
            prepared.commit()?;
            drop(writer);
            self.reader.reload()?;
            Ok(())
        }
        .await;
        if result.is_err() {
            self.writer.lock().await.rollback()?;
        }
        result
    }

    async fn contains_committed(&self, id: u32) -> Result<bool> {
        let query = TermQuery::new(
            Term::from_field_u64(self.fields.kid, u64::from(id)),
            schema::BASIC,
        );
        Ok(self.reader.searcher().search(&query, &Count)? != 0)
    }

    async fn add_follow_record(&self, record: Record, pending: &mut HashSet<u32>) -> Result<bool> {
        let id = record.id.0;
        if pending.contains(&id) || self.contains_committed(id).await? {
            return Ok(false);
        }
        let Some(format) = self.store.format(record.fmt).await? else {
            self.note_extract_error(
                &record,
                None,
                ExtractError::new(kb_core::extract::NO_EXTRACTOR),
            )?;
            return Ok(false);
        };
        match prepare_record(
            &record,
            &format,
            &self.registry,
            &self.dims,
            &self.price_history,
            &self.fields,
        ) {
            Ok(Some(prepared)) => {
                let writer = self.writer.lock().await;
                writer.add_document(prepared.document)?;
                drop(writer);
                self.day_index
                    .write()
                    .expect("day index lock")
                    .widen(prepared.id, prepared.time);
                pending.insert(id);
                Ok(true)
            }
            Ok(None) => Ok(false),
            Err(error) => {
                self.note_extract_error(&record, Some(&format), error)?;
                Ok(false)
            }
        }
    }

    async fn follow_tick(
        &self,
        pending: &mut HashSet<u32>,
        cursor: &mut u64,
        committed_cursor: &mut u64,
        last_commit: &mut Instant,
        force_commit: bool,
    ) -> Result<usize> {
        let events = self.store.events_after(*cursor, 1_000).await?;
        let count = events.len();
        for event in events {
            match event.kind {
                EventKind::Record => {
                    let Some(record) = self.store.get(event.id).await? else {
                        // A local reader can see the event before its journal
                        // tail; do not advance past that record permanently.
                        metrics::counter!("kb_index_event_body_missing_total").increment(1);
                        break;
                    };
                    self.add_follow_record(record, pending).await?;
                }
                EventKind::PackRef => {
                    let mut after_id = None;
                    loop {
                        let chunk = self
                            .store
                            .pack_chunk(event.id, after_id, PACK_CHUNK_BYTES)
                            .await?;
                        let next_id = chunk.next_id;
                        for record in chunk.records {
                            self.add_follow_record(record, pending).await?;
                        }
                        if next_id.is_none() || next_id == Some(u32::MAX) {
                            break;
                        }
                        after_id = next_id;
                    }
                }
            }
            *cursor = event.seq;
        }
        let due = force_commit
            || pending.len() >= self.config.commit_every_docs
            || (*cursor != *committed_cursor
                && last_commit.elapsed() >= Duration::from_millis(self.config.commit_every_ms));
        if due {
            let payload = CommitPayload::live(
                *cursor,
                self.bulk_next_pack.load(Ordering::Relaxed),
                self.bulk_complete.load(Ordering::Relaxed),
            );
            self.commit(&payload).await?;
            *committed_cursor = *cursor;
            *last_commit = Instant::now();
            pending.clear();
        }
        Ok(count)
    }

    /// Replay one batch beginning at a caller-supplied cursor and commit it.
    pub async fn follow_from(&self, cursor_start: u64) -> Result<usize> {
        let mut cursor = cursor_start;
        let mut committed = cursor_start;
        let mut pending = HashSet::new();
        let mut last = Instant::now();
        self.follow_tick(&mut pending, &mut cursor, &mut committed, &mut last, true)
            .await
    }

    /// Run one follow batch and commit it. Useful for embedders and replay tests.
    pub async fn follow_once(&self) -> Result<usize> {
        let cursor_start = self.payload()?.map_or(0, |payload| payload.cursor_seq);
        self.follow_from(cursor_start).await
    }

    pub async fn run<F>(self: Arc<Self>, shutdown: F) -> Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        tokio::pin!(shutdown);
        let start = self.payload()?.map_or(0, |payload| payload.cursor_seq);
        let bulk = self.clone();
        let mut bulk_task = tokio::spawn(async move {
            loop {
                match bulk.bulk().await {
                    Ok(()) => break,
                    Err(error) => {
                        tracing::error!(%error, "index bulk scan");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        });
        let mut cursor = start;
        let mut committed = start;
        let mut pending = HashSet::new();
        let mut last_commit = Instant::now();
        let mut bulk_done = false;
        loop {
            let mut idle = false;
            let tick = self.follow_tick(
                &mut pending,
                &mut cursor,
                &mut committed,
                &mut last_commit,
                false,
            );
            tokio::select! {
                _ = &mut shutdown => break,
                result = &mut bulk_task, if !bulk_done => {
                    result.context("index bulk task")?;
                    bulk_done = true;
                }
                result = tick => {
                    match result {
                        Ok(count) => idle = count == 0,
                        Err(error) => {
                            tracing::error!(%error, "index follow batch");
                            tokio::select! {
                                _ = &mut shutdown => break,
                                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                            }
                        }
                    }
                }
            }
            if idle || cursor == committed {
                tokio::select! {
                    _ = &mut shutdown => break,
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                }
            }
        }
        if !bulk_task.is_finished() {
            bulk_task.abort();
        }
        if cursor != committed || !pending.is_empty() {
            self.commit(&CommitPayload::live(
                cursor,
                self.bulk_next_pack.load(Ordering::Relaxed),
                self.bulk_complete.load(Ordering::Relaxed),
            ))
            .await?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct SearchStatus {
    pub extractor: u16,
    pub docs: u64,
    pub cursor_seq: u64,
    pub lag_events: u64,
    pub segments: usize,
    pub phase: Phase,
    pub next_pack: u32,
    pub max_pack: u32,
    pub bulk_complete: bool,
}

struct Prepared {
    document: TantivyDocument,
    id: u32,
    time: u32,
}

fn prepare_record(
    record: &Record,
    format: &FormatInfo,
    registry: &ExtractorRegistry,
    dims: &Dims,
    prices: &PriceHistory,
    fields: &Fields,
) -> std::result::Result<Option<Prepared>, ExtractError> {
    let extracted = registry.extract(format, &record.body, dims)?;
    if extracted.id != u64::from(record.id.0) {
        return Err(ExtractError::new(BAD_VALUE));
    }
    let zkb = make_zkb(
        dims,
        prices,
        record,
        &extracted,
        Space::classify(dims, extracted.system, extracted.region),
    );
    Ok(Some(Prepared {
        document: schema::document(
            &extracted,
            &record.hash,
            record.fmt,
            zkb.total_value,
            fields,
        ),
        id: record.id.0,
        time: extracted.time,
    }))
}

fn read_payload(index: &Index) -> Result<Option<CommitPayload>> {
    let Some(payload) = index.load_metas()?.payload else {
        return Ok(None);
    };
    Ok(Some(
        serde_json::from_str(&payload).context("decode index commit payload")?,
    ))
}

fn point_current(root: &Path, target: &Path) -> Result<()> {
    let current = root.join("CURRENT");
    let name = target.file_name().context("index directory has no name")?;
    let temporary = root.join(format!(".CURRENT.{}.tmp", std::process::id()));
    let _ = fs::remove_file(&temporary);
    std::os::unix::fs::symlink(name, &temporary)?;
    if current.is_dir() && !fs::symlink_metadata(&current)?.file_type().is_symlink() {
        fs::remove_dir(&current)?;
    }
    fs::rename(&temporary, &current)?;
    fs::File::open(root)?.sync_all()?;
    Ok(())
}

pub fn open_store(config: &Config) -> std::result::Result<Arc<dyn StoreView>, StoreError> {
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

// Kept public for callers that want to share the exact conservative window
// calculation without constructing a query.
pub fn id_window(days: &DayIndex, from: Option<u32>, to: Option<u32>) -> IdWindow {
    days.id_window(from, to)
}
