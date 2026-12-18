use super::{
    EVENT_RECORD_BYTES, Event, EventMeta, FILE_HEADER_BYTES, FormatInfo, JournalEntry, JournalMeta,
    Manifest, PackHandle, Record, RecordChunk, StoreError, StorePaths,
    journal::{read_record_at, scan_journal_file},
};
use arc_swap::ArcSwap;
use moka::sync::Cache;
use parking_lot::{Mutex, RwLock};
use std::{
    collections::HashMap,
    fs::{self, File, Metadata},
    os::unix::fs::{FileExt, MetadataExt},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct BlockKey {
    pack: u32,
    generation: u32,
    slot: u8,
}

#[derive(Clone, Debug)]
pub struct ReaderOpts {
    pub block_cache_bytes: u64,
    pub manifest_poll: Duration,
    pub journal_poll: Duration,
}

impl Default for ReaderOpts {
    fn default() -> Self {
        Self {
            block_cache_bytes: 256 * 1024 * 1024,
            manifest_poll: Duration::from_secs(1),
            journal_poll: Duration::from_millis(200),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Fingerprint {
    inode: u64,
    mtime: i64,
    mtime_nsec: i64,
    size: u64,
}

impl From<&Metadata> for Fingerprint {
    fn from(metadata: &Metadata) -> Self {
        Self {
            inode: metadata.ino(),
            mtime: metadata.mtime(),
            mtime_nsec: metadata.mtime_nsec(),
            size: metadata.size(),
        }
    }
}

#[derive(Debug)]
struct JournalFile {
    meta: JournalMeta,
    path: PathBuf,
}

#[derive(Debug)]
struct EventFile {
    meta: EventMeta,
    path: PathBuf,
}

#[derive(Clone, Copy, Debug)]
struct HeadLocation {
    file: u32,
    offset: u64,
    len: u32,
    seq: u64,
    id: u32,
}

#[derive(Clone, Copy, Debug)]
struct TailState {
    journal_index: Option<usize>,
    journal_scanned: u64,
    journal_next_seq: u64,
    event_index: Option<usize>,
    event_scanned: u64,
    event_next_seq: u64,
}

#[derive(Debug)]
pub struct Snapshot {
    manifest: Manifest,
    fingerprint: Fingerprint,
    packs: HashMap<u32, Arc<PackHandle>>,
    journals: Vec<Arc<JournalFile>>,
    events: Vec<Arc<EventFile>>,
    head: RwLock<HashMap<u32, HeadLocation>>,
    tail: Mutex<TailState>,
    high_seq: AtomicU64,
    max_unsealed_id: AtomicU32,
    newest_ingested_at: AtomicU32,
    block_cache: Cache<BlockKey, Arc<super::Block>>,
    block_cache_misses: Arc<AtomicU64>,
}

impl Snapshot {
    fn load(
        paths: &StorePaths,
        manifest: Manifest,
        fingerprint: Fingerprint,
        block_cache: Cache<BlockKey, Arc<super::Block>>,
        block_cache_misses: Arc<AtomicU64>,
        previous: Option<&Snapshot>,
    ) -> Result<Arc<Self>, StoreError> {
        let reuse = previous.is_some_and(|previous| {
            previous.manifest.journals.len() <= manifest.journals.len()
                && previous.manifest.events.len() <= manifest.events.len()
                && previous
                    .manifest
                    .journals
                    .iter()
                    .zip(&manifest.journals)
                    .all(|(old, new)| old.first_seq == new.first_seq)
                && previous
                    .manifest
                    .events
                    .iter()
                    .zip(&manifest.events)
                    .all(|(old, new)| old.first_seq == new.first_seq)
        });
        let previous = previous.filter(|_| reuse);
        let mut packs = HashMap::with_capacity(manifest.packs.len());
        for meta in &manifest.packs {
            let handle = if let Some(handle) = previous
                .and_then(|previous| previous.packs.get(&meta.n))
                .filter(|handle| {
                    handle.pack_no() == meta.n && handle.generation() == meta.generation
                }) {
                handle.clone()
            } else {
                Arc::new(PackHandle::open(&paths.pack(meta.n, meta.generation))?)
            };
            if handle.pack_no() != meta.n
                || handle.generation() != meta.generation
                || handle.file_len() != meta.size
                || handle.records() != meta.records
                || handle.min_id() != meta.min_id
                || handle.max_id() != meta.max_id
            {
                return Err(StoreError::integrity(format!(
                    "pack {} generation {} does not match manifest",
                    meta.n, meta.generation
                )));
            }
            packs.insert(meta.n, handle);
        }

        let mut journals = Vec::with_capacity(manifest.journals.len());
        let (mut head, mut high_seq, mut tail) = if let Some(previous) = previous {
            let previous_tail = previous.tail.lock();
            let mut head = previous.head.read().clone();
            head.retain(|_, location| location.seq > manifest.sealed_seq);
            (
                head,
                previous.high_seq().max(manifest.high_seq),
                *previous_tail,
            )
        } else {
            (
                HashMap::new(),
                manifest.high_seq,
                TailState {
                    journal_index: None,
                    journal_scanned: FILE_HEADER_BYTES as u64,
                    journal_next_seq: 0,
                    event_index: None,
                    event_scanned: FILE_HEADER_BYTES as u64,
                    event_next_seq: 0,
                },
            )
        };
        for (index, meta) in manifest.journals.iter().enumerate() {
            let path = paths.journal.join(format!("j-{:016x}.kjl", meta.first_seq));
            let previous_meta = previous.and_then(|previous| previous.manifest.journals.get(index));
            let same_file = previous_meta
                .is_some_and(|old| old.first_seq == meta.first_seq && old.size == meta.size);
            let skip_scan = (same_file && (meta.closed || previous_meta == Some(meta)))
                || (meta.sealed && meta.closed);
            let scan_start = if tail.journal_index == Some(index) {
                tail.journal_scanned
            } else {
                FILE_HEADER_BYTES as u64
            };
            // Closed journals are immutable. Avoid opening and stating every
            // unchanged file on every manifest refresh.
            let file = if skip_scan {
                None
            } else {
                Some(File::open(&path).map_err(|e| StoreError::io_at(&path, e))?)
            };
            let file_len = file
                .as_ref()
                .map(|file| file.metadata().map_err(|e| StoreError::io_at(&path, e)))
                .transpose()?
                .map_or(meta.size, |metadata| metadata.len());
            let scan = if let Some(file) = file.as_ref() {
                Some(scan_journal_file(file, &path, scan_start)?)
            } else {
                None
            };
            if let Some(scan) = &scan {
                if scan.first_seq != meta.first_seq {
                    return Err(StoreError::integrity(
                        "journal header first_seq differs from manifest",
                    ));
                }
                if meta.closed
                    && (scan.error.is_some() || scan.valid_len != file_len || file_len != meta.size)
                {
                    return Err(scan.error.clone().unwrap_or_else(|| {
                        StoreError::integrity("closed journal has a short tail")
                    }));
                }
                for entry in &scan.entries {
                    high_seq = high_seq.max(entry.seq);
                    if !meta.sealed && entry.seq > manifest.sealed_seq {
                        insert_head(&mut head, index, entry);
                    }
                }
            }
            if !meta.closed && index + 1 != manifest.journals.len() {
                return Err(StoreError::integrity(
                    "only the highest journal may be active",
                ));
            }
            if !meta.closed {
                tail.journal_index = Some(index);
                tail.journal_scanned = scan
                    .as_ref()
                    .map_or(tail.journal_scanned, |scan| scan.valid_len);
                tail.journal_next_seq = scan
                    .as_ref()
                    .and_then(|scan| scan.entries.last())
                    .map_or(tail.journal_next_seq.max(meta.first_seq), |entry| {
                        entry.seq + 1
                    });
            }
            journals.push(Arc::new(JournalFile {
                meta: meta.clone(),
                path,
            }));
        }

        let mut events = Vec::with_capacity(manifest.events.len());
        let mut expected_event_seq = None;
        for (index, meta) in manifest.events.iter().enumerate() {
            if expected_event_seq.is_some_and(|expected| expected != meta.first_seq) {
                return Err(StoreError::integrity(
                    "manifest event files have a sequence gap",
                ));
            }
            let path = paths.events.join(format!("e-{:016x}.kev", meta.first_seq));
            let same_file = previous
                .and_then(|previous| previous.events.get(index))
                .is_some_and(|old| {
                    old.meta.first_seq == meta.first_seq && old.meta.size == meta.size
                });
            let file_len = if same_file && meta.closed {
                meta.size
            } else {
                fs::metadata(&path)
                    .map_err(|e| StoreError::io_at(&path, e))?
                    .len()
            };
            let scan = if same_file && meta.closed {
                if meta.size < FILE_HEADER_BYTES as u64
                    || (meta.size - FILE_HEADER_BYTES as u64) % EVENT_RECORD_BYTES as u64 != 0
                {
                    return Err(StoreError::integrity(
                        "closed event file has a partial record",
                    ));
                }
                let records = (meta.size - FILE_HEADER_BYTES as u64) / EVENT_RECORD_BYTES as u64;
                super::EventScan {
                    first_seq: meta.first_seq,
                    valid_len: meta.size,
                    records,
                    next_seq: meta.first_seq + records,
                    error: None,
                }
            } else {
                let file = File::open(&path).map_err(|e| StoreError::io_at(&path, e))?;
                let file_len = file
                    .metadata()
                    .map_err(|e| StoreError::io_at(&path, e))?
                    .len();
                if meta.closed {
                    let first_seq = super::event::read_header(&file, &path)?;
                    if file_len < FILE_HEADER_BYTES as u64
                        || (file_len - FILE_HEADER_BYTES as u64) % EVENT_RECORD_BYTES as u64 != 0
                    {
                        return Err(StoreError::integrity(
                            "closed event file has a partial record",
                        ));
                    }
                    let records = (file_len - FILE_HEADER_BYTES as u64) / EVENT_RECORD_BYTES as u64;
                    super::EventScan {
                        first_seq,
                        valid_len: file_len,
                        records,
                        next_seq: first_seq + records,
                        error: None,
                    }
                } else {
                    super::scan_events(&path)?
                }
            };
            if scan.first_seq != meta.first_seq {
                return Err(StoreError::integrity(
                    "event header first_seq differs from manifest",
                ));
            }
            if meta.closed
                && (scan.error.is_some() || scan.valid_len != file_len || file_len != meta.size)
            {
                return Err(scan.error.unwrap_or_else(|| {
                    StoreError::integrity("closed event file has a short tail")
                }));
            }
            if !meta.closed && index + 1 != manifest.events.len() {
                return Err(StoreError::integrity(
                    "only the highest event file may be active",
                ));
            }
            if scan.records != 0 {
                high_seq = high_seq.max(scan.next_seq - 1);
            }
            if !meta.closed {
                tail.event_index = Some(index);
                tail.event_scanned = scan.valid_len;
                tail.event_next_seq = scan.next_seq;
            }
            events.push(Arc::new(EventFile {
                meta: meta.clone(),
                path,
            }));
            expected_event_seq = Some(scan.next_seq);
        }

        let max_unsealed_id = head.keys().max().copied().unwrap_or(0);
        let snapshot = Arc::new(Self {
            manifest,
            fingerprint,
            packs,
            journals,
            events,
            head: RwLock::new(head),
            tail: Mutex::new(tail),
            high_seq: AtomicU64::new(high_seq),
            max_unsealed_id: AtomicU32::new(max_unsealed_id),
            newest_ingested_at: AtomicU32::new(0),
            block_cache,
            block_cache_misses,
        });
        let newest_ingested_at = snapshot.newest_ingested_at()?;
        snapshot
            .newest_ingested_at
            .store(newest_ingested_at, Ordering::Release);
        Ok(snapshot)
    }

    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    pub fn formats(&self) -> &[FormatInfo] {
        &self.manifest.formats
    }

    pub fn pack(&self, pack_no: u32) -> Option<&Arc<PackHandle>> {
        self.packs.get(&pack_no)
    }

    pub fn has(&self, id: u32) -> bool {
        self.packs.get(&(id >> 16)).is_some_and(|pack| pack.has(id))
            || self.head.read().contains_key(&id)
    }

    pub fn high_seq(&self) -> u64 {
        self.high_seq.load(Ordering::Acquire)
    }

    pub fn sealed_seq(&self) -> u64 {
        self.manifest.sealed_seq
    }

    pub fn unsealed_records(&self) -> usize {
        self.head.read().len()
    }

    pub fn state(&self) -> Result<super::RemoteState, StoreError> {
        // Reader::try_snapshot applies the normal polling refresh; the writer refreshes after each append group.
        let (records, max_id, unsealed_records) = {
            let head = self.head.read();
            let sealed_records = self
                .manifest
                .packs
                .iter()
                .map(|pack| u64::from(pack.records))
                .sum::<u64>();
            let max_sealed = self
                .manifest
                .packs
                .iter()
                .map(|pack| pack.max_id)
                .max()
                .unwrap_or(0);
            let max_unsealed = self.max_unsealed_id.load(Ordering::Acquire);
            (
                sealed_records + head.len() as u64,
                max_sealed.max(max_unsealed),
                head.len() as u64,
            )
        };
        let newest_ingested_at = self.newest_ingested_at.load(Ordering::Acquire);
        Ok(super::RemoteState {
            store_id: self.manifest.store_id.clone(),
            high_seq: self.high_seq(),
            sealed_seq: self.sealed_seq(),
            manifest_version: self.manifest.version,
            records,
            max_id,
            newest_ingested_at,
            unsealed_records,
            free_bytes: 0,
            formats: self.manifest.formats.clone(),
            packs: self.manifest.packs.clone(),
        })
    }

    fn newest_ingested_at(&self) -> Result<u32, StoreError> {
        let mut upper = self.high_seq();
        while upper != 0 {
            let first = upper.saturating_sub(255).max(1);
            let events = self.events_after(first - 1, (upper - first + 1) as usize)?;
            if let Some(event) = events
                .iter()
                .rev()
                .find(|event| event.kind == super::EventKind::Record)
            {
                return Ok(event.ingested_at);
            }
            upper = first - 1;
        }
        Ok(0)
    }

    pub fn cached_get(&self, id: u32) -> Option<Record> {
        let pack = self.packs.get(&(id >> 16))?;
        if !pack.has(id) {
            return None;
        }
        let key = BlockKey {
            pack: pack.pack_no(),
            generation: pack.generation(),
            slot: ((id >> 8) & 0xff) as u8,
        };
        self.block_cache.get(&key).and_then(|block| block.get(id))
    }

    pub fn get_current(&self, id: u32) -> Result<Option<Record>, StoreError> {
        if let Some(pack) = self.packs.get(&(id >> 16)).filter(|pack| pack.has(id)) {
            let slot = ((id >> 8) & 0xff) as usize;
            let key = BlockKey {
                pack: pack.pack_no(),
                generation: pack.generation(),
                slot: slot as u8,
            };
            let block = self
                .block_cache
                .try_get_with(key, || {
                    self.block_cache_misses.fetch_add(1, Ordering::Relaxed);
                    metrics::counter!("kb_store_block_cache_misses_total").increment(1);
                    pack.load_block(slot)
                })
                .map_err(|error: Arc<StoreError>| (*error).clone())?;
            return block
                .get(id)
                .map(Some)
                .ok_or_else(|| StoreError::integrity("pack bitmap set but block lacks id"));
        }
        if let Some(location) = self.head.read().get(&id).copied() {
            return self.read_head(id, location).map(Some);
        }
        Ok(None)
    }

    pub fn get(&self, id: u32) -> Result<Option<Record>, StoreError> {
        if let Some(record) = self.get_current(id)? {
            return Ok(Some(record));
        }
        // Event files are read directly and can be newer than the 200 ms journal poll.
        self.refresh_tail()?;
        self.get_current(id)
    }

    fn read_head(&self, id: u32, location: HeadLocation) -> Result<Record, StoreError> {
        let journal = self
            .journals
            .get(location.file as usize)
            .ok_or_else(|| StoreError::integrity("head index journal is absent"))?;
        let file = File::open(&journal.path).map_err(|e| StoreError::io_at(&journal.path, e))?;
        let value = read_record_at(&file, &journal.path, location.offset)?;
        if value.seq != location.seq || value.record.id.0 != id {
            return Err(StoreError::integrity(
                "head index points to a different journal record",
            ));
        }
        let expected_len =
            8 + super::JOURNAL_PAYLOAD_HEADER_BYTES as u32 + value.record.body.len() as u32;
        if expected_len != location.len {
            return Err(StoreError::integrity("head index journal length mismatch"));
        }
        Ok(value.record)
    }

    pub fn iter_pack(self: &Arc<Self>, pack_no: u32) -> Result<super::PackRecordIter, StoreError> {
        self.packs
            .get(&pack_no)
            .map(|pack| pack.iter())
            .ok_or_else(|| StoreError::invalid(format!("pack {pack_no} is not present")))
    }

    pub fn pack_and_unsealed(self: &Arc<Self>, pack_no: u32) -> Result<Vec<Record>, StoreError> {
        self.pack_chunk(pack_no, None, usize::MAX)
            .map(|chunk| chunk.records)
    }

    pub fn pack_chunk(
        &self,
        pack_no: u32,
        after_id: Option<u32>,
        max_bytes: usize,
    ) -> Result<RecordChunk, StoreError> {
        let mut locations: Vec<_> = self
            .head
            .read()
            .values()
            .filter(|location| {
                location.id >> 16 == pack_no && after_id.is_none_or(|after| location.id > after)
            })
            .copied()
            .collect();
        locations.sort_by_key(|location| location.id);
        let mut locations = locations.into_iter().peekable();
        let mut pack_iter = self.packs.get(&pack_no).map(|pack| pack.iter());
        let mut pack_record = pack_iter
            .as_mut()
            .and_then(|iter| iter.next())
            .transpose()?;
        let mut records = Vec::new();
        let mut bytes = 0_usize;
        let mut stopped = false;
        loop {
            let head_id = locations.peek().map(|location| location.id);
            let take_pack = match (&pack_record, head_id) {
                (Some(record), Some(head_id)) => record.id.0 <= head_id,
                (Some(_), None) => true,
                _ => false,
            };
            let record = if take_pack {
                let record = pack_record.take().expect("pack record selected");
                if head_id == Some(record.id.0) {
                    locations.next();
                }
                pack_record = pack_iter
                    .as_mut()
                    .and_then(|iter| iter.next())
                    .transpose()?;
                record
            } else if let Some(location) = locations.next() {
                self.read_head(location.id, location)?
            } else {
                break;
            };
            if after_id.is_some_and(|after| record.id.0 <= after) {
                continue;
            }
            bytes = bytes.saturating_add(record.body.len());
            records.push(record);
            if bytes >= max_bytes {
                stopped = true;
                break;
            }
        }
        let next_id = if stopped {
            records
                .last()
                .and_then(|record| (record.id.0 != u32::MAX).then_some(record.id.0))
        } else {
            None
        };
        Ok(RecordChunk { records, next_id })
    }

    pub fn unsealed_chunk(
        &self,
        after_id: Option<u32>,
        max_bytes: usize,
    ) -> Result<RecordChunk, StoreError> {
        let mut locations: Vec<_> = self
            .head
            .read()
            .values()
            .filter(|location| after_id.is_none_or(|after| location.id > after))
            .copied()
            .collect();
        locations.sort_by_key(|location| location.id);
        let mut records = Vec::new();
        let mut bytes = 0_usize;
        let mut next_id = None;
        let mut locations = locations.into_iter().peekable();
        while let Some(location) = locations.next() {
            let record = self.read_head(location.id, location)?;
            bytes = bytes.saturating_add(record.body.len());
            let id = record.id.0;
            records.push(record);
            if bytes >= max_bytes {
                next_id = (locations.peek().is_some() && id != u32::MAX).then_some(id);
                break;
            }
        }
        Ok(RecordChunk { records, next_id })
    }

    pub fn iter_unsealed(self: &Arc<Self>) -> UnsealedIter {
        let mut locations: Vec<_> = self.head.read().values().copied().collect();
        locations.sort_by_key(|location| location.seq);
        UnsealedIter {
            snapshot: self.clone(),
            locations: locations.into_iter(),
        }
    }

    pub fn events_after(&self, after_seq: u64, limit: usize) -> Result<Vec<Event>, StoreError> {
        if limit == 0 || after_seq == u64::MAX || self.events.is_empty() {
            return Ok(Vec::new());
        }
        let wanted = after_seq + 1;
        let start = match self
            .events
            .partition_point(|file| file.meta.first_seq <= wanted)
        {
            0 => 0,
            index => index - 1,
        };
        let mut output = Vec::with_capacity(limit.min(5_000));
        let mut active_tail = false;
        for (file_index, event_file) in self.events.iter().enumerate().skip(start) {
            if output.len() == limit || active_tail {
                break;
            }
            let first_seq = event_file.meta.first_seq;
            if first_seq > wanted && !output.is_empty() {
                // Continue normally: the next file starts at the next sequence.
            }
            let start_seq = wanted.max(first_seq);
            let index = start_seq - first_seq;
            let offset = FILE_HEADER_BYTES as u64 + index * EVENT_RECORD_BYTES as u64;
            let file =
                File::open(&event_file.path).map_err(|e| StoreError::io_at(&event_file.path, e))?;
            let file_len = file
                .metadata()
                .map_err(|e| StoreError::io_at(&event_file.path, e))?
                .len();
            if offset >= file_len {
                continue;
            }
            let available = ((file_len - offset) / EVENT_RECORD_BYTES as u64) as usize;
            let count = available.min(limit - output.len());
            let mut bytes = vec![0_u8; count * EVENT_RECORD_BYTES];
            file.read_exact_at(&mut bytes, offset)
                .map_err(|e| StoreError::io_at(&event_file.path, e))?;
            for (record_index, chunk) in bytes.chunks_exact(EVENT_RECORD_BYTES).enumerate() {
                match Event::decode(chunk) {
                    Ok(event) if event.seq == start_seq + record_index as u64 => {
                        self.high_seq.fetch_max(event.seq, Ordering::AcqRel);
                        output.push(event);
                    }
                    Ok(_) => {
                        if event_file.meta.closed {
                            return Err(StoreError::integrity("event sequence discontinuity"));
                        }
                        active_tail = true;
                        break;
                    }
                    Err(error) => {
                        if event_file.meta.closed {
                            return Err(error);
                        }
                        active_tail = true;
                        break;
                    }
                }
            }
            if file_index + 1 < self.events.len() && output.len() < limit {
                let next_first = self.events[file_index + 1].meta.first_seq;
                if output
                    .last()
                    .is_some_and(|event| event.seq + 1 != next_first)
                    && event_file.meta.closed
                {
                    return Err(StoreError::integrity("event files have a sequence gap"));
                }
            }
        }
        Ok(output)
    }

    fn refresh_tail(&self) -> Result<(), StoreError> {
        let mut tail = self.tail.lock();
        if let Some(index) = tail.journal_index {
            let journal = &self.journals[index];
            let file =
                File::open(&journal.path).map_err(|e| StoreError::io_at(&journal.path, e))?;
            let scan = scan_journal_file(&file, &journal.path, tail.journal_scanned)?;
            if let Some(first) = scan.entries.first() {
                if first.seq != tail.journal_next_seq {
                    return Err(StoreError::integrity(
                        "active journal tail sequence discontinuity",
                    ));
                }
            }
            if !scan.entries.is_empty() {
                let mut head = self.head.write();
                for entry in &scan.entries {
                    if !journal.meta.sealed && entry.seq > self.manifest.sealed_seq {
                        insert_head(&mut head, index, entry);
                        self.max_unsealed_id.fetch_max(entry.id.0, Ordering::AcqRel);
                    }
                    self.high_seq.fetch_max(entry.seq, Ordering::AcqRel);
                }
                tail.journal_next_seq = scan.entries.last().expect("nonempty").seq + 1;
            }
            tail.journal_scanned = scan.valid_len;
        }
        if let Some(index) = tail.event_index {
            let event_file = &self.events[index];
            let file =
                File::open(&event_file.path).map_err(|e| StoreError::io_at(&event_file.path, e))?;
            let file_len = file
                .metadata()
                .map_err(|e| StoreError::io_at(&event_file.path, e))?
                .len();
            let complete =
                (file_len.saturating_sub(tail.event_scanned)) / EVENT_RECORD_BYTES as u64;
            let mut offset = tail.event_scanned;
            for record_index in 0..complete {
                let mut bytes = [0_u8; EVENT_RECORD_BYTES];
                file.read_exact_at(&mut bytes, offset)
                    .map_err(|e| StoreError::io_at(&event_file.path, e))?;
                match Event::decode(&bytes) {
                    Ok(event) if event.seq == tail.event_next_seq + record_index => {
                        if event.kind == super::EventKind::Record {
                            self.newest_ingested_at
                                .store(event.ingested_at, Ordering::Release);
                        }
                        self.high_seq.fetch_max(event.seq, Ordering::AcqRel);
                        offset += EVENT_RECORD_BYTES as u64;
                    }
                    Ok(_) | Err(_) => break,
                }
            }
            tail.event_scanned = offset;
            tail.event_next_seq = event_file.meta.first_seq
                + (offset - FILE_HEADER_BYTES as u64) / EVENT_RECORD_BYTES as u64;
        }
        Ok(())
    }
}

fn insert_head(head: &mut HashMap<u32, HeadLocation>, file: usize, entry: &JournalEntry) {
    let location = HeadLocation {
        file: file as u32,
        offset: entry.offset,
        len: entry.len,
        seq: entry.seq,
        id: entry.id.0,
    };
    match head.entry(entry.id.0) {
        std::collections::hash_map::Entry::Vacant(slot) => {
            slot.insert(location);
        }
        std::collections::hash_map::Entry::Occupied(mut slot) => {
            // A first-write-wins conflict must remain visible even though its
            // later duplicate still contributes a journal sequence and event.
            if location.seq < slot.get().seq {
                slot.insert(location);
            }
        }
    }
}

pub struct UnsealedIter {
    snapshot: Arc<Snapshot>,
    locations: std::vec::IntoIter<HeadLocation>,
}

impl Iterator for UnsealedIter {
    type Item = Result<Record, StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        let location = self.locations.next()?;
        Some(self.snapshot.read_head(location.id, location))
    }
}

pub struct Reader {
    paths: StorePaths,
    current: ArcSwap<Snapshot>,
    block_cache: Cache<BlockKey, Arc<super::Block>>,
    block_cache_misses: Arc<AtomicU64>,
    opts: ReaderOpts,
    refresh: Mutex<RefreshState>,
}

#[derive(Debug)]
struct RefreshState {
    last_manifest: Instant,
    last_tail: Instant,
}

impl Reader {
    pub fn paths(&self) -> &StorePaths {
        &self.paths
    }

    pub fn block_cache_misses(&self) -> u64 {
        self.block_cache_misses.load(Ordering::Relaxed)
    }

    pub fn open(dir: &Path, opts: ReaderOpts) -> Result<Self, StoreError> {
        Self::open_with_paths(StorePaths::new(dir), opts)
    }

    pub fn open_with_paths(paths: StorePaths, opts: ReaderOpts) -> Result<Self, StoreError> {
        let manifest = Manifest::load(&paths.root)?;
        let metadata =
            fs::metadata(paths.manifest()).map_err(|e| StoreError::io_at(paths.manifest(), e))?;
        let block_cache = Cache::builder()
            .max_capacity(opts.block_cache_bytes)
            .weigher(|_, block: &Arc<super::Block>| block.weight().min(u32::MAX as u64) as u32)
            .build();
        let block_cache_misses = Arc::new(AtomicU64::new(0));
        let snapshot = Snapshot::load(
            &paths,
            manifest,
            Fingerprint::from(&metadata),
            block_cache.clone(),
            block_cache_misses.clone(),
            None,
        )?;
        let now = Instant::now();
        Ok(Self {
            paths,
            current: ArcSwap::from(snapshot),
            block_cache,
            block_cache_misses,
            opts,
            refresh: Mutex::new(RefreshState {
                last_manifest: now,
                last_tail: now,
            }),
        })
    }

    pub fn refresh(&self) -> Result<(), StoreError> {
        self.refresh_inner(false)
    }

    pub fn refresh_now(&self) -> Result<(), StoreError> {
        self.refresh_inner(true)
    }

    fn refresh_inner(&self, force: bool) -> Result<(), StoreError> {
        let now = Instant::now();
        let mut state = self.refresh.lock();
        if force || now.duration_since(state.last_manifest) >= self.opts.manifest_poll {
            state.last_manifest = now;
            let path = self.paths.manifest();
            let metadata = fs::metadata(&path).map_err(|e| StoreError::io_at(&path, e))?;
            let fingerprint = Fingerprint::from(&metadata);
            let current = self.current.load();
            if fingerprint != current.fingerprint {
                let manifest = Manifest::load(&self.paths.root)?;
                let snapshot = Snapshot::load(
                    &self.paths,
                    manifest,
                    fingerprint,
                    self.block_cache.clone(),
                    self.block_cache_misses.clone(),
                    Some(current.as_ref()),
                )?;
                self.current.store(snapshot);
            }
        }
        if force || now.duration_since(state.last_tail) >= self.opts.journal_poll {
            state.last_tail = now;
            self.current.load().refresh_tail()?;
        }
        Ok(())
    }

    pub fn snapshot(&self) -> Arc<Snapshot> {
        let _ = self.refresh();
        self.current.load_full()
    }

    pub fn try_snapshot(&self) -> Result<Arc<Snapshot>, StoreError> {
        self.refresh()?;
        Ok(self.current.load_full())
    }

    pub fn has(&self, id: u32) -> bool {
        let _ = self.refresh();
        self.current.load().has(id)
    }

    pub fn get_current(&self, id: u32) -> Result<Option<Record>, StoreError> {
        self.current.load().get_current(id)
    }

    /// Apply a non-rolling append without rereading the files just written by the store writer.
    pub fn apply_appended(
        &self,
        entries: &[JournalEntry],
        journal_len: u64,
        event_len: u64,
        next_seq: u64,
    ) -> bool {
        let _refresh = self.refresh.lock();
        let snapshot = self.current.load();
        let mut tail = snapshot.tail.lock();
        let journal_index = tail.journal_index;
        let event_index = tail.event_index;
        if let Some(index) = journal_index {
            let mut head = snapshot.head.write();
            for entry in entries {
                if !snapshot.journals[index].meta.sealed && entry.seq > snapshot.manifest.sealed_seq
                {
                    insert_head(&mut head, index, entry);
                    snapshot
                        .max_unsealed_id
                        .fetch_max(entry.id.0, Ordering::AcqRel);
                }
                snapshot.high_seq.fetch_max(entry.seq, Ordering::AcqRel);
            }
            tail.journal_scanned = journal_len;
        }
        if event_index.is_some() {
            tail.event_scanned = event_len;
            tail.event_next_seq = next_seq;
        }
        if let Some(last) = entries.last() {
            tail.journal_next_seq = last.seq + 1;
            snapshot
                .newest_ingested_at
                .store(last.ingested_at, Ordering::Release);
        }
        journal_index.is_some() && event_index.is_some()
    }

    pub fn get(&self, id: u32) -> Result<Option<Record>, StoreError> {
        self.refresh()?;
        self.current.load().get(id)
    }

    pub fn high_seq(&self) -> u64 {
        let _ = self.refresh();
        self.current.load().high_seq()
    }

    pub fn events_after(&self, seq: u64, limit: usize) -> Result<Vec<Event>, StoreError> {
        self.refresh()?;
        self.current.load().events_after(seq, limit)
    }

    pub fn iter_pack(self: &Arc<Self>, pack_no: u32) -> Result<super::PackRecordIter, StoreError> {
        self.refresh()?;
        self.current.load().iter_pack(pack_no)
    }

    pub fn iter_unsealed(self: &Arc<Self>) -> Result<UnsealedIter, StoreError> {
        self.refresh()?;
        Ok(self.current.load_full().iter_unsealed())
    }
}
