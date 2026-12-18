use crate::config::Config;
use bytes::Bytes;
use kb_core::ids::Hash20;
use kb_core::store::{
    Event, EventMeta, EventWriter, FILE_HEADER_BYTES, FormatInfo, FormatOrigin, FormatRegistry,
    JournalMeta, JournalRecord, JournalWriter, MAX_BODY_BYTES, Manifest, PackBuild, PackBuilder,
    PackHandle, PackMeta, Reader, ReaderOpts, Record, StoreError, StorePaths, decode_append_frame,
    now, parse_fmt_key, recover_event_file_with_metadata, scan_journal,
};
use rayon::prelude::*;
use rustix::fs::{FlockOperation, flock};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime};

pub const MAX_APPEND_FRAMES: usize = 1_000;
pub const MAX_APPEND_BYTES: usize = 32 * 1024 * 1024;
const SEAL_BATCH_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct ParsedFrame {
    pub id: u32,
    pub fmt_key: String,
    pub hash: Hash20,
    pub body: Bytes,
    pub invalid: Option<&'static str>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AppendResult {
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl AppendResult {
    fn simple(status: &str) -> Self {
        Self {
            status: status.into(),
            seq: None,
            reason: None,
        }
    }

    fn invalid(reason: &str) -> Self {
        Self {
            status: "invalid".into(),
            seq: None,
            reason: Some(reason.into()),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ImportSummary {
    pub frames: u64,
    pub stored: u64,
    pub duplicates: u64,
    pub conflicts: u64,
    pub packs_written: u64,
    pub pack_refs: u64,
    pub unchanged: bool,
}

pub struct Store {
    config: Config,
    paths: StorePaths,
    _lock: File,
    manifest: Manifest,
    formats: Arc<RwLock<FormatRegistry>>,
    journal: JournalWriter,
    events: EventWriter,
    reader: Arc<Reader>,
    pool: Arc<rayon::ThreadPool>,
    seal: Option<SealPlan>,
}

pub(crate) struct SealBuilder {
    pool: Arc<rayon::ThreadPool>,
    paths: StorePaths,
    manifest: Manifest,
}

impl SealBuilder {
    pub(crate) fn build(&self, journals: Vec<JournalMeta>) -> Result<SealResult, StoreError> {
        let mut groups = BTreeMap::new();
        let mut sealed_files = Vec::with_capacity(journals.len());
        let mut sealed_seq = self.manifest.sealed_seq;
        for meta in journals {
            let path = journal_path(&self.paths, meta.first_seq);
            let scan = scan_journal(&path)?;
            if scan.error.is_some()
                || scan.valid_len
                    != fs::metadata(&path)
                        .map_err(|e| StoreError::io_at(&path, e))?
                        .len()
            {
                return Err(scan.error.unwrap_or_else(|| {
                    StoreError::integrity("closed journal has a partial tail")
                }));
            }
            let file = File::open(&path).map_err(|e| StoreError::io_at(&path, e))?;
            for entry in &scan.entries {
                let value = entry.read(&file, &path)?;
                groups
                    .entry(entry.id.0 >> 16)
                    .or_insert_with(Vec::new)
                    .push(value.record);
            }
            sealed_seq = sealed_seq.max(
                scan.entries
                    .last()
                    .map_or(meta.first_seq.saturating_sub(1), |entry| entry.seq),
            );
            sealed_files.push((meta.first_seq, path));
        }
        let builds = self.build_groups(groups)?;
        Ok(SealResult {
            builds,
            sealed_files,
            sealed_seq,
        })
    }

    fn build_groups(
        &self,
        groups: BTreeMap<u32, Vec<Record>>,
    ) -> Result<Vec<PackBuild>, StoreError> {
        let manifest = &self.manifest;
        let paths = &self.paths;
        self.pool.install(|| {
            groups
                .into_par_iter()
                .map(|(pack_no, records)| {
                    let old = manifest
                        .packs
                        .iter()
                        .find(|meta| meta.n == pack_no)
                        .map(|meta| PackHandle::open(&paths.pack(meta.n, meta.generation)))
                        .transpose()?;
                    let generation = old.as_ref().map_or(1, |old| old.generation() + 1);
                    PackBuilder::new(pack_no, generation).merge(old.as_ref(), records, &paths.packs)
                })
                .collect::<Result<Vec<_>, StoreError>>()
        })
    }
}

#[derive(Clone)]
pub(crate) struct SealBatch {
    pub(crate) journals: Vec<JournalMeta>,
}

pub(crate) struct SealResult {
    pub(crate) builds: Vec<PackBuild>,
    pub(crate) sealed_files: Vec<(u64, PathBuf)>,
    pub(crate) sealed_seq: u64,
}

struct SealPlan {
    candidates: VecDeque<JournalMeta>,
    building: BTreeSet<u64>,
    pending: Option<SealBatch>,
    complete: bool,
}

pub(crate) enum SealStep {
    Build(SealBatch),
    Finish,
    Idle,
}

impl Store {
    pub fn open(config: Config) -> Result<Self, StoreError> {
        config
            .validate()
            .map_err(|error| StoreError::invalid(error.to_string()))?;
        let paths = config.paths();
        paths.ensure()?;
        fs::create_dir_all(paths.packs.join(".tmp"))
            .map_err(|e| StoreError::io_at(&paths.packs, e))?;
        let lock_path = paths.root.join("LOCK");
        let lock = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&lock_path)
            .map_err(|e| StoreError::io_at(&lock_path, e))?;
        flock(&lock, FlockOperation::NonBlockingLockExclusive).map_err(|error| {
            StoreError::io_at(
                &lock_path,
                std::io::Error::from_raw_os_error(error.raw_os_error()),
            )
        })?;

        let manifest_path = paths.manifest();
        let (mut manifest, registry) = if manifest_path.exists() {
            let manifest = Manifest::load(&paths.root)?;
            let registry = if paths.formats().exists() {
                FormatRegistry::load(&paths.formats())?
            } else {
                FormatRegistry::new(manifest.formats.clone())?
            };
            (manifest, registry)
        } else {
            let format = FormatInfo::new(
                1,
                "esi-killmail",
                Some("2020-01-01".into()),
                FormatOrigin::Esi,
            );
            let registry = FormatRegistry::new(vec![format])?;
            let manifest = Manifest::new(registry.formats().to_vec());
            (manifest, registry)
        };
        if registry.formats().len() < manifest.formats.len()
            || manifest
                .formats
                .iter()
                .zip(registry.formats())
                .any(|(left, right)| left != right)
        {
            return Err(StoreError::integrity(
                "formats.json is not an append-only extension of the manifest formats",
            ));
        }
        registry.commit(&paths.formats())?;
        manifest.formats = registry.formats().to_vec();

        let old_event_meta: HashMap<u64, EventMeta> = manifest
            .events
            .iter()
            .map(|meta| (meta.first_seq, meta.clone()))
            .collect();
        let mut event_metas = Vec::new();
        let event_files = numbered_files(&paths.events, "e-", ".kev")?;
        let mut expected_event_seq = None;
        for (index, (first_seq, path)) in event_files.iter().enumerate() {
            let closed = index + 1 != event_files.len();
            let expected = old_event_meta
                .get(first_seq)
                .filter(|meta| meta.closed)
                .map(|meta| (meta.first_seq, meta.size));
            let scan = recover_event_file_with_metadata(path, closed, expected)
                .map_err(|error| closed_file_error(path, closed, error))?;
            if scan.first_seq != *first_seq
                || expected_event_seq.is_some_and(|expected| expected != scan.first_seq)
            {
                return Err(StoreError::integrity(format!(
                    "event sequence gap at {}",
                    path.display()
                )));
            }
            expected_event_seq = Some(scan.next_seq);
            event_metas.push(EventMeta {
                first_seq: scan.first_seq,
                size: scan.valid_len,
                closed,
                sha256: if closed {
                    old_event_meta
                        .get(first_seq)
                        .filter(|meta| meta.closed && meta.size == scan.valid_len)
                        .and_then(|meta| meta.sha256.clone())
                        .map_or_else(
                            || kb_core::store::file_sha256(path).map(Some),
                            |hash| Ok(Some(hash)),
                        )?
                } else {
                    None
                },
            });
        }
        let mut events = if let Some((_, path)) = event_files.last() {
            EventWriter::open(path, EventWriter::DEFAULT_ROLL_BYTES)?
        } else {
            EventWriter::create(&paths.events, 1)?
        };

        let old_journal_meta: HashMap<u64, JournalMeta> = manifest
            .journals
            .iter()
            .map(|meta| (meta.first_seq, meta.clone()))
            .collect();
        let journal_files = numbered_files(&paths.journal, "j-", ".kjl")?;
        let mut journal_metas = Vec::new();
        for (index, (first_seq, path)) in journal_files.iter().enumerate() {
            let closed = index + 1 != journal_files.len();
            let sealed = old_journal_meta
                .get(first_seq)
                .filter(|meta| meta.sealed)
                .map(|meta| (meta.first_seq, meta.size));
            let scan = kb_core::store::recover_journal_file_with_metadata(path, closed, sealed)
                .map_err(|error| closed_file_error(path, closed, error))?;
            if scan.first_seq != *first_seq {
                return Err(StoreError::integrity(
                    "journal filename and header first_seq differ",
                ));
            }
            journal_metas.push(JournalMeta {
                first_seq: scan.first_seq,
                size: scan.valid_len,
                closed,
                sealed: old_journal_meta
                    .get(first_seq)
                    .is_some_and(|meta| meta.sealed),
                sha256: if closed {
                    old_journal_meta
                        .get(first_seq)
                        .filter(|meta| meta.sealed && meta.size == scan.valid_len)
                        .and_then(|meta| meta.sha256.clone())
                        .map_or_else(
                            || kb_core::store::file_sha256(path).map(Some),
                            |hash| Ok(Some(hash)),
                        )?
                } else {
                    None
                },
            });
        }
        let journal = if let Some((_, path)) = journal_files.last() {
            JournalWriter::open(path, now(), config.journal_roll_bytes)?
        } else {
            JournalWriter::create_with_roll(
                &paths.journal,
                events.next_seq(),
                now(),
                config.journal_roll_bytes,
            )?
        };

        // Journal fsync precedes acknowledgement, while event fsync may lag by one second.
        // Re-emit exactly the durable journal suffix missing from the event tail.
        let mut missing = Vec::new();
        for (first_seq, path) in &journal_files {
            if events.next_seq() > manifest.sealed_seq
                && old_journal_meta
                    .get(first_seq)
                    .is_some_and(|meta| meta.sealed)
            {
                continue;
            }
            let scan = scan_journal(path)?;
            for entry in scan.entries {
                if entry.seq >= events.next_seq() {
                    if entry.seq != events.next_seq() + missing.len() as u64 {
                        return Err(StoreError::integrity(format!(
                            "journal sequence {} cannot follow event sequence {}",
                            entry.seq,
                            events.next_seq() + missing.len() as u64
                        )));
                    }
                    missing.push(Event {
                        seq: entry.seq,
                        kind: kb_core::store::EventKind::Record,
                        fmt: entry.fmt,
                        id: entry.id.0,
                        aux: 0,
                        hash: entry.hash,
                        ingested_at: entry.ingested_at,
                    });
                }
            }
        }
        events.append_group(&missing, true)?;

        let previous = manifest.clone();
        manifest.journals = journal_metas;
        manifest.events = event_metas;
        sync_file_metadata(&paths, &mut manifest, &journal, &events)?;
        manifest.high_seq = events.next_seq().saturating_sub(1);
        if manifest.sealed_seq > manifest.high_seq {
            return Err(StoreError::integrity(
                "sealed_seq exceeds recovered high_seq",
            ));
        }
        if !manifest_path.exists() || manifest != previous {
            manifest.version = if manifest_path.exists() {
                previous.version + 1
            } else {
                1
            };
            manifest.generated_at = now();
            manifest.commit(&paths.root)?;
        }
        cleanup_unreferenced_packs(&paths, &manifest, 3_600)?;

        let reader = Arc::new(Reader::open_with_paths(
            paths.clone(),
            ReaderOpts {
                block_cache_bytes: config.block_cache_bytes,
                ..ReaderOpts::default()
            },
        )?);
        let pool = rayon::ThreadPoolBuilder::new()
            .build()
            .map_err(|error| StoreError::invalid(format!("initialize rayon pool: {error}")))?;
        Ok(Self {
            config,
            paths,
            _lock: lock,
            manifest,
            formats: Arc::new(RwLock::new(registry)),
            journal,
            events,
            reader,
            pool: Arc::new(pool),
            seal: None,
        })
    }

    pub fn reader(&self) -> &Arc<Reader> {
        &self.reader
    }

    pub fn formats(&self) -> Vec<FormatInfo> {
        self.formats
            .read()
            .expect("format registry lock")
            .formats()
            .to_vec()
    }

    pub fn format_registry(&self) -> Arc<RwLock<FormatRegistry>> {
        self.formats.clone()
    }

    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    pub fn paths(&self) -> &StorePaths {
        &self.paths
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn high_seq(&self) -> u64 {
        self.events.next_seq().saturating_sub(1)
    }

    pub fn unsealed_bytes(&self) -> u64 {
        self.manifest
            .journals
            .iter()
            .filter(|meta| !meta.sealed)
            .map(|meta| meta.size)
            .sum()
    }

    pub fn free_bytes(&self) -> Result<u64, StoreError> {
        let mut minimum = u64::MAX;
        for path in [&self.paths.journal, &self.paths.events, &self.paths.packs] {
            let stats = rustix::fs::statvfs(path).map_err(|error| {
                StoreError::io_at(
                    path,
                    std::io::Error::from_raw_os_error(error.raw_os_error()),
                )
            })?;
            let bytes =
                (stats.f_bavail as u128 * stats.f_frsize as u128).min(u64::MAX as u128) as u64;
            minimum = minimum.min(bytes);
        }
        Ok(minimum)
    }

    fn persist_changes(&mut self) -> Result<(), StoreError> {
        sync_file_metadata(&self.paths, &mut self.manifest, &self.journal, &self.events)?;
        let previous_packs = self.manifest.packs.clone();
        let mut next = self.manifest.clone();
        next.high_seq = self.high_seq();
        next.version = self.manifest.version + 1;
        next.generated_at = now();
        next.commit(&self.paths.root)?;
        self.manifest = next;
        for old in previous_packs {
            if self
                .manifest
                .packs
                .iter()
                .any(|new| new.n == old.n && new.generation != old.generation)
            {
                let path = self.paths.pack(old.n, old.generation);
                File::open(&path)
                    .and_then(|file| file.set_modified(SystemTime::now()))
                    .map_err(|error| StoreError::io_at(&path, error))?;
            }
        }
        Ok(())
    }

    fn intern_format(&mut self, key: &str) -> Result<u16, StoreError> {
        let (id, changed) = {
            let mut registry = self.formats.write().expect("format registry lock");
            let before = registry.formats().len();
            let id = registry.intern(key)?;
            (id, registry.formats().len() != before)
        };
        if changed {
            self.formats
                .read()
                .expect("format registry lock")
                .commit(&self.paths.formats())?;
            self.manifest.formats = self.formats();
            self.persist_changes()?;
        }
        Ok(id)
    }

    pub fn append_batch(
        &mut self,
        batches: Vec<Vec<ParsedFrame>>,
    ) -> Result<Vec<Vec<AppendResult>>, StoreError> {
        self.reader.refresh_now()?;
        let mut output = Vec::with_capacity(batches.len());
        let mut known = HashMap::<u32, Hash20>::new();
        let mut stored = Vec::<Record>::new();
        let mut next_seq = self.events.next_seq();
        for frames in batches {
            let mut results = Vec::with_capacity(frames.len());
            for frame in frames {
                if let Some(reason) = frame.invalid {
                    results.push(AppendResult::invalid(reason));
                    metrics::counter!("kb_store_append_total", "status" => "invalid").increment(1);
                    continue;
                }
                let fmt = self.intern_format(&frame.fmt_key)?;
                let existing = match known.get(&frame.id) {
                    Some(hash) => Some(*hash),
                    None => {
                        let record = self.reader.get_current(frame.id)?;
                        if let Some(record) = &record {
                            known.insert(frame.id, record.hash);
                        }
                        record.map(|record| record.hash)
                    }
                };
                if let Some(hash) = existing {
                    let conflict = hash != frame.hash;
                    results.push(AppendResult::simple(if conflict {
                        "conflict"
                    } else {
                        "duplicate"
                    }));
                    metrics::counter!("kb_store_append_total", "status" => if conflict { "conflict" } else { "duplicate" }).increment(1);
                    if conflict {
                        metrics::counter!("kb_store_conflicts_total").increment(1);
                    }
                    continue;
                }
                let record = Record {
                    id: kb_core::ids::KillId::try_from(frame.id)
                        .map_err(|error| StoreError::invalid(error.to_string()))?,
                    hash: frame.hash,
                    fmt,
                    ingested_at: now(),
                    body: frame.body,
                };
                known.insert(frame.id, frame.hash);
                results.push(AppendResult {
                    status: "stored".into(),
                    seq: Some(next_seq),
                    reason: None,
                });
                stored.push(record);
                next_seq += 1;
                metrics::counter!("kb_store_append_total", "status" => "stored").increment(1);
            }
            output.push(results);
        }
        if stored.is_empty() {
            return Ok(output);
        }
        let first_seq = self.events.next_seq();
        let old_files = (self.journal.first_seq(), self.events.first_seq());
        if self.journal.next_seq() != first_seq {
            self.journal.roll(first_seq, now())?;
        }
        let journal_records: Vec<JournalRecord> = stored
            .iter()
            .enumerate()
            .map(|(index, record)| JournalRecord {
                seq: first_seq + index as u64,
                flags: 0,
                record: record.clone(),
            })
            .collect();
        let events: Vec<Event> = journal_records
            .iter()
            .map(|value| Event::record(value.seq, &value.record))
            .collect();
        let journal_entries = self.journal.append_group(&journal_records, now(), true)?;
        self.events.append_group(&events, false)?;
        sync_file_metadata(&self.paths, &mut self.manifest, &self.journal, &self.events)?;
        if old_files != (self.journal.first_seq(), self.events.first_seq()) {
            self.persist_changes()?;
        }
        self.manifest.high_seq = self.high_seq();
        if old_files != (self.journal.first_seq(), self.events.first_seq())
            || !self.reader.apply_appended(
                &journal_entries,
                self.journal.len(),
                self.events.len(),
                self.events.next_seq(),
            )
        {
            self.reader.refresh_now()?;
        }
        Ok(output)
    }

    pub fn sync_events(&mut self) -> Result<(), StoreError> {
        self.events.append_group(&[], true)
    }

    pub fn seal_now(&mut self) -> Result<(), StoreError> {
        self.seal(true)
    }

    pub fn seal_scheduled(&mut self, force_close: bool) -> Result<(), StoreError> {
        self.start_seal(force_close)
    }

    pub(crate) fn seal_builder(&self) -> SealBuilder {
        SealBuilder {
            pool: self.pool.clone(),
            paths: self.paths.clone(),
            manifest: self.manifest.clone(),
        }
    }

    pub(crate) fn seal_in_progress(&self) -> bool {
        self.seal.is_some()
    }

    pub(crate) fn start_seal(&mut self, force_close: bool) -> Result<(), StoreError> {
        self.close_seal_journal(force_close)?;
        if let Some(plan) = self.seal.as_mut() {
            for meta in self
                .manifest
                .journals
                .iter()
                .filter(|meta| meta.closed && !meta.sealed)
            {
                if !plan
                    .candidates
                    .iter()
                    .any(|pending| pending.first_seq == meta.first_seq)
                    && !plan.building.contains(&meta.first_seq)
                {
                    plan.candidates.push_back(meta.clone());
                }
            }
            plan.complete = false;
        } else {
            let candidates = self
                .manifest
                .journals
                .iter()
                .filter(|meta| meta.closed && !meta.sealed)
                .cloned()
                .collect();
            self.seal = Some(SealPlan {
                candidates,
                building: BTreeSet::new(),
                pending: None,
                complete: false,
            });
        }
        Ok(())
    }

    pub(crate) fn next_seal_step(&mut self) -> Result<SealStep, StoreError> {
        let Some(plan) = self.seal.as_mut() else {
            return Ok(SealStep::Idle);
        };
        if let Some(batch) = plan.pending.take() {
            return Ok(SealStep::Build(batch));
        }
        if plan.complete {
            return Ok(SealStep::Finish);
        }
        if plan.candidates.is_empty() {
            if plan.building.is_empty() {
                plan.complete = true;
                return Ok(SealStep::Finish);
            }
            return Ok(SealStep::Idle);
        }
        let mut journals = Vec::new();
        let mut bytes = 0_u64;
        while let Some(meta) = plan.candidates.front() {
            if !journals.is_empty() && bytes.saturating_add(meta.size) > SEAL_BATCH_BYTES {
                break;
            }
            let meta = plan.candidates.pop_front().expect("seal candidate");
            bytes = bytes.saturating_add(meta.size);
            plan.building.insert(meta.first_seq);
            journals.push(meta);
        }
        Ok(SealStep::Build(SealBatch { journals }))
    }

    pub(crate) fn commit_seal_batch(
        &mut self,
        builds: Vec<PackBuild>,
        sealed_files: &[(u64, PathBuf)],
        sealed_seq: u64,
    ) -> Result<(), StoreError> {
        for build in builds {
            replace_pack_meta(&mut self.manifest, build.meta);
        }
        self.manifest.sealed_seq = self.manifest.sealed_seq.max(sealed_seq);
        for (first_seq, _) in sealed_files {
            if let Some(current) = self
                .manifest
                .journals
                .iter_mut()
                .find(|item| item.first_seq == *first_seq)
            {
                current.sealed = true;
            }
        }
        if !sealed_files.is_empty() {
            self.persist_changes()?;
        }
        for (_, path) in sealed_files {
            File::open(path)
                .and_then(|file| file.set_modified(SystemTime::now()))
                .map_err(|e| StoreError::io_at(path, e))?;
            metrics::counter!("kb_store_sealed_journals_total").increment(1);
        }
        if let Some(plan) = self.seal.as_mut() {
            for (first_seq, _) in sealed_files {
                plan.building.remove(first_seq);
            }
        }
        Ok(())
    }

    pub(crate) fn retry_seal_batch(&mut self, batch: SealBatch) {
        if let Some(plan) = self.seal.as_mut() {
            plan.pending = Some(batch);
        }
    }

    pub(crate) fn finish_seal(&mut self) -> Result<(), StoreError> {
        self.seal = None;
        self.reader.refresh_now()?;
        self.collect_garbage()
    }

    fn seal(&mut self, force_close: bool) -> Result<(), StoreError> {
        self.start_seal(force_close)?;
        loop {
            match self.next_seal_step()? {
                SealStep::Build(batch) => {
                    let result = self.seal_builder().build(batch.journals)?;
                    self.commit_seal_batch(result.builds, &result.sealed_files, result.sealed_seq)?;
                }
                SealStep::Finish => {
                    self.finish_seal()?;
                    break;
                }
                SealStep::Idle => {}
            }
        }
        Ok(())
    }

    fn close_seal_journal(&mut self, force_close: bool) -> Result<(), StoreError> {
        let current_day = now() as u64 / 86_400;
        if self.journal.len() > FILE_HEADER_BYTES as u64
            && (force_close || self.journal.utc_day() < current_day)
        {
            self.journal.roll(self.events.next_seq(), now())?;
            self.persist_changes()?;
            self.reader.refresh_now()?;
        }
        Ok(())
    }

    fn collect_garbage(&mut self) -> Result<(), StoreError> {
        let current: std::collections::HashSet<PathBuf> = self
            .manifest
            .packs
            .iter()
            .map(|meta| self.paths.pack(meta.n, meta.generation))
            .collect();
        let grace = Duration::from_secs(self.config.pack_gc_grace_secs);
        for path in pack_files(&self.paths.packs)? {
            if current.contains(&path) {
                continue;
            }
            if modified_age(&path)? >= grace {
                fs::remove_file(&path).map_err(|e| StoreError::io_at(&path, e))?;
            }
        }
        let retention =
            Duration::from_secs(self.config.journal_retention_hours.saturating_mul(3_600));
        let mut changed = false;
        let mut retained = Vec::with_capacity(self.manifest.journals.len());
        for meta in self.manifest.journals.clone() {
            if meta.closed && meta.sealed {
                let path = journal_path(&self.paths, meta.first_seq);
                if modified_age(&path)? >= retention {
                    match fs::remove_file(&path) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(StoreError::io_at(&path, error)),
                    }
                    changed = true;
                    continue;
                }
            }
            retained.push(meta);
        }
        self.manifest.journals = retained;
        if changed {
            self.persist_changes()?;
            self.reader.refresh_now()?;
            sync_dir(&self.paths.journal)?;
        }
        sync_dir(&self.paths.packs)?;
        Ok(())
    }

    pub fn import<R: Read>(&mut self, input: R) -> Result<ImportSummary, StoreError> {
        let mut input = std::io::BufReader::new(input);
        let mut pending = BTreeMap::<u32, BTreeMap<u32, Record>>::new();
        let mut summary = ImportSummary {
            frames: 0,
            stored: 0,
            duplicates: 0,
            conflicts: 0,
            packs_written: 0,
            pack_refs: 0,
            unchanged: true,
        };
        loop {
            let Some(frame) = read_import_frame(&mut input)? else {
                break;
            };
            summary.frames += 1;
            if let Some(reason) = frame.invalid {
                return Err(StoreError::invalid(format!(
                    "invalid import frame {}: {reason}",
                    summary.frames
                )));
            }
            let fmt = self.intern_format(&frame.fmt_key)?;
            if let Some(existing) = self.reader.get(frame.id)? {
                if existing.hash == frame.hash {
                    summary.duplicates += 1;
                } else {
                    summary.conflicts += 1;
                }
                continue;
            }
            let pack_no = frame.id >> 16;
            let duplicate = pending
                .get(&pack_no)
                .and_then(|records| records.get(&frame.id))
                .cloned();
            if let Some(existing) = duplicate {
                if existing.hash == frame.hash {
                    summary.duplicates += 1;
                } else {
                    summary.conflicts += 1;
                }
                continue;
            }
            let record = Record {
                id: kb_core::ids::KillId::try_from(frame.id)
                    .map_err(|error| StoreError::invalid(error.to_string()))?,
                hash: frame.hash,
                fmt,
                ingested_at: now(),
                body: frame.body,
            };
            pending
                .entry(pack_no)
                .or_default()
                .insert(record.id.0, record);
            if pending.len() > 4 {
                let pack_no = *pending.keys().next().expect("nonempty builders");
                let records = pending.remove(&pack_no).expect("selected builder");
                self.flush_import_pack(pack_no, records, &mut summary)?;
            }
        }
        let builders = std::mem::take(&mut pending);
        for (pack_no, records) in builders {
            self.flush_import_pack(pack_no, records, &mut summary)?;
        }
        summary.unchanged =
            summary.stored == 0 && summary.pack_refs == 0 && summary.packs_written == 0;
        Ok(summary)
    }

    fn flush_import_pack(
        &mut self,
        pack_no: u32,
        records: BTreeMap<u32, Record>,
        summary: &mut ImportSummary,
    ) -> Result<(), StoreError> {
        let mut groups = BTreeMap::new();
        summary.stored += records.len() as u64;
        groups.insert(pack_no, records.into_values().collect::<Vec<_>>());
        let builds = self.seal_builder().build_groups(groups)?;
        let first_seq = self.events.next_seq();
        let pack_refs: Vec<Event> = builds
            .iter()
            .enumerate()
            .map(|(index, build)| {
                Event::pack_ref(
                    first_seq + index as u64,
                    build.meta.n,
                    build.meta.generation,
                )
            })
            .collect();
        // The event precedes the manifest commit. If import dies between them, replaying
        // the input rebuilds the same generation and emits the same reference again.
        self.events.append_group(&pack_refs, true)?;
        for build in builds {
            summary.packs_written += 1;
            replace_pack_meta(&mut self.manifest, build.meta);
        }
        summary.pack_refs += pack_refs.len() as u64;
        self.persist_changes()?;
        self.reader.refresh_now()?;
        Ok(())
    }
}

pub fn decode_append_frames(bytes: &Bytes) -> Result<Vec<ParsedFrame>, String> {
    let mut frames = Vec::new();
    let mut offset = 0_usize;
    while offset < bytes.len() {
        if bytes.len() - offset < 29 {
            return Err(format!("short append frame at byte {offset}"));
        }
        let id = u32::from_le_bytes(bytes[offset..offset + 4].try_into().expect("four bytes"));
        let fmt_len = bytes[offset + 4] as usize;
        let fixed_end = offset
            .checked_add(4 + 1 + fmt_len + 20 + 4)
            .ok_or_else(|| "frame length overflow".to_string())?;
        if fixed_end > bytes.len() {
            return Err(format!("short append frame format at byte {offset}"));
        }
        let fmt_start = offset + 5;
        let fmt_key = match std::str::from_utf8(&bytes[fmt_start..fmt_start + fmt_len]) {
            Ok(key) => key.to_owned(),
            Err(_) => String::new(),
        };
        let hash_start = fmt_start + fmt_len;
        let mut hash = [0_u8; 20];
        hash.copy_from_slice(&bytes[hash_start..hash_start + 20]);
        let body_len = u32::from_le_bytes(
            bytes[hash_start + 20..hash_start + 24]
                .try_into()
                .expect("four bytes"),
        ) as usize;
        let end = fixed_end
            .checked_add(body_len)
            .ok_or_else(|| "frame length overflow".to_string())?;
        if end > bytes.len() {
            return Err(format!("short append frame body at byte {offset}"));
        }
        let fmt_valid = !fmt_key.is_empty() && parse_fmt_key(&fmt_key).is_ok();
        let invalid = if id == 0 {
            Some("id_out_of_range")
        } else if body_len > MAX_BODY_BYTES {
            Some("body_too_large")
        } else if !fmt_valid {
            Some("bad_fmt")
        } else {
            None
        };
        // Validate the ordinary path through the shared core decoder too.
        if invalid.is_none() {
            decode_append_frame(&bytes[offset..end]).map_err(|error| error.to_string())?;
        }
        frames.push(ParsedFrame {
            id,
            fmt_key,
            hash: Hash20(hash),
            body: bytes.slice(fixed_end..end),
            invalid,
        });
        offset = end;
        if frames.len() > MAX_APPEND_FRAMES {
            return Err("append contains more than 1000 frames".into());
        }
    }
    Ok(frames)
}

fn read_import_frame(input: &mut impl Read) -> Result<Option<ParsedFrame>, StoreError> {
    let mut prefix = [0_u8; 5];
    let read = input.read(&mut prefix[..1]).map_err(StoreError::from)?;
    if read == 0 {
        return Ok(None);
    }
    input
        .read_exact(&mut prefix[1..])
        .map_err(StoreError::from)?;
    decode_import_tail(input, prefix).map(Some)
}

fn decode_import_tail(input: &mut impl Read, prefix: [u8; 5]) -> Result<ParsedFrame, StoreError> {
    let id = u32::from_le_bytes(prefix[..4].try_into().expect("four bytes"));
    let fmt_len = prefix[4] as usize;
    let mut tail = vec![0_u8; fmt_len + 24];
    input.read_exact(&mut tail).map_err(StoreError::from)?;
    let fmt_key = std::str::from_utf8(&tail[..fmt_len])
        .unwrap_or("")
        .to_owned();
    let mut hash = [0_u8; 20];
    hash.copy_from_slice(&tail[fmt_len..fmt_len + 20]);
    let body_len = u32::from_le_bytes(
        tail[fmt_len + 20..fmt_len + 24]
            .try_into()
            .expect("four bytes"),
    ) as usize;
    if body_len > MAX_BODY_BYTES {
        return Err(StoreError::invalid("import body exceeds 16 MiB"));
    }
    let mut body = vec![0_u8; body_len];
    input.read_exact(&mut body).map_err(StoreError::from)?;
    let invalid = if id == 0 {
        Some("id_out_of_range")
    } else if !fmt_key.is_empty() && parse_fmt_key(&fmt_key).is_ok() {
        None
    } else {
        Some("bad_fmt")
    };
    Ok(ParsedFrame {
        id,
        fmt_key,
        hash: Hash20(hash),
        body: Bytes::from(body),
        invalid,
    })
}

fn sync_file_metadata(
    paths: &StorePaths,
    manifest: &mut Manifest,
    journal: &JournalWriter,
    events: &EventWriter,
) -> Result<(), StoreError> {
    let old_journals: HashMap<u64, JournalMeta> = manifest
        .journals
        .iter()
        .map(|meta| (meta.first_seq, meta.clone()))
        .collect();
    let mut journals = Vec::new();
    for (first_seq, path) in numbered_files(&paths.journal, "j-", ".kjl")? {
        let old = old_journals.get(&first_seq);
        if first_seq == journal.first_seq() {
            let mut meta = journal.meta(false, false)?;
            meta.sealed = old.is_some_and(|old| old.sealed);
            journals.push(meta);
        } else {
            let size = fs::metadata(&path)
                .map_err(|e| StoreError::io_at(&path, e))?
                .len();
            let sha256 = old
                .and_then(|old| old.sha256.clone())
                .filter(|_| old.is_some_and(|old| old.size == size))
                .map(Ok)
                .unwrap_or_else(|| kb_core::store::file_sha256(&path))?;
            journals.push(JournalMeta {
                first_seq,
                size,
                closed: true,
                sealed: old.is_some_and(|old| old.sealed),
                sha256: Some(sha256),
            });
        }
    }
    manifest.journals = journals;

    let old_events: HashMap<u64, EventMeta> = manifest
        .events
        .iter()
        .map(|meta| (meta.first_seq, meta.clone()))
        .collect();
    let mut event_metas = Vec::new();
    for (first_seq, path) in numbered_files(&paths.events, "e-", ".kev")? {
        if first_seq == events.first_seq() {
            event_metas.push(events.meta(false)?);
        } else {
            let size = fs::metadata(&path)
                .map_err(|e| StoreError::io_at(&path, e))?
                .len();
            let old = old_events.get(&first_seq);
            let sha256 = old
                .and_then(|old| old.sha256.clone())
                .filter(|_| old.is_some_and(|old| old.size == size))
                .map(Ok)
                .unwrap_or_else(|| kb_core::store::file_sha256(&path))?;
            event_metas.push(EventMeta {
                first_seq,
                size,
                closed: true,
                sha256: Some(sha256),
            });
        }
    }
    manifest.events = event_metas;
    Ok(())
}

fn replace_pack_meta(manifest: &mut Manifest, meta: PackMeta) {
    manifest.packs.retain(|old| old.n != meta.n);
    manifest.packs.push(meta);
    manifest.packs.sort_by_key(|meta| meta.n);
}

fn numbered_files(
    dir: &Path,
    prefix: &str,
    suffix: &str,
) -> Result<Vec<(u64, PathBuf)>, StoreError> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir).map_err(|e| StoreError::io_at(dir, e))? {
        let entry = entry.map_err(|e| StoreError::io_at(dir, e))?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(hex) = name
            .strip_prefix(prefix)
            .and_then(|name| name.strip_suffix(suffix))
        else {
            continue;
        };
        if hex.len() != 16 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            continue;
        }
        let first_seq =
            u64::from_str_radix(hex, 16).map_err(|error| StoreError::invalid(error.to_string()))?;
        files.push((first_seq, entry.path()));
    }
    files.sort_by_key(|(first_seq, _)| *first_seq);
    Ok(files)
}

fn pack_files(dir: &Path) -> Result<Vec<PathBuf>, StoreError> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir).map_err(|e| StoreError::io_at(dir, e))? {
        let entry = entry.map_err(|e| StoreError::io_at(dir, e))?;
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.ends_with(".kmp"))
        {
            files.push(entry.path());
        }
    }
    Ok(files)
}

fn cleanup_unreferenced_packs(
    paths: &StorePaths,
    manifest: &Manifest,
    age_secs: u64,
) -> Result<(), StoreError> {
    let current: std::collections::HashSet<PathBuf> = manifest
        .packs
        .iter()
        .map(|meta| paths.pack(meta.n, meta.generation))
        .collect();
    for path in pack_files(&paths.packs)? {
        if !current.contains(&path) && modified_age(&path)? >= Duration::from_secs(age_secs) {
            fs::remove_file(&path).map_err(|e| StoreError::io_at(&path, e))?;
        }
    }
    Ok(())
}

fn modified_age(path: &Path) -> Result<Duration, StoreError> {
    let modified = fs::metadata(path)
        .map_err(|e| StoreError::io_at(path, e))?
        .modified()
        .map_err(|e| StoreError::io_at(path, e))?;
    Ok(SystemTime::now()
        .duration_since(modified)
        .unwrap_or_default())
}

fn journal_path(paths: &StorePaths, first_seq: u64) -> PathBuf {
    paths.journal.join(format!("j-{first_seq:016x}.kjl"))
}

fn closed_file_error(path: &Path, closed: bool, error: StoreError) -> StoreError {
    if closed {
        StoreError::integrity(format!(
            "invalid closed file {}: {error}; restore it from backup or re-run kb-admin backfill and kb-store import for that pack",
            path.display()
        ))
    } else {
        error
    }
}

fn sync_dir(path: &Path) -> Result<(), StoreError> {
    File::open(path)
        .and_then(|dir| dir.sync_all())
        .map_err(|e| StoreError::io_at(path, e))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BytesMut;

    #[test]
    fn append_frames_preserve_order_and_per_frame_errors() {
        let record = Record::new(42, Hash20([1; 20]), 1, Bytes::from_static(b"body"));
        let good = kb_core::store::encode_append_frame(&record, "esi-killmail;;everef").unwrap();
        let mut bytes = BytesMut::from(good.as_ref());
        bytes.extend_from_slice(&good);
        let frames = decode_append_frames(&bytes.freeze()).unwrap();
        assert_eq!(frames.len(), 2);
        assert!(frames.iter().all(|frame| frame.invalid.is_none()));
        assert_eq!(frames[0].body, Bytes::from_static(b"body"));
    }
}
