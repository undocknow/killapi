use super::{
    FILE_HEADER_BYTES, PACK_BITMAP_BYTES, PACK_FOOTER_BYTES, PACK_SLOTS, PACK_TABLE_BYTES,
    PackMeta, Record, StoreError, file_sha256, manifest::sync_dir, put_u16, put_u32, read_u16,
    read_u32, read_u64,
};
use crate::ids::{Hash20, KillId};
use bytes::{Bytes, BytesMut};
use rayon::prelude::*;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, btree_map::Entry},
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use xxhash_rust::xxh3::xxh3_64;

const HEADER_MAGIC: &[u8; 4] = b"KMP1";
const FOOTER_MAGIC: &[u8; 4] = b"KMPF";
const VERSION: u16 = 1;
// Fast enough for sustained ingest; zstd 19 serializes seal batches for too long.
const DEFAULT_ZSTD_LEVEL: i32 = 3;
static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy, Debug, Default)]
pub struct RawBlockEntry {
    pub offset: u32,
    pub len: u32,
    pub count: u16,
    pub reserved: u16,
}

#[derive(Clone, Debug)]
pub struct BlockEntry {
    pub id: KillId,
    pub fmt: u16,
    pub hash: Hash20,
    body_offset: usize,
    body_len: usize,
}

#[derive(Clone, Debug)]
pub struct Block {
    data: Bytes,
    entries: Box<[BlockEntry]>,
}

impl Block {
    pub fn encode(records: &[Record]) -> Result<Bytes, StoreError> {
        if records.len() > PACK_SLOTS {
            return Err(StoreError::invalid(
                "a pack block holds at most 256 records",
            ));
        }
        if records.windows(2).any(|pair| pair[0].id >= pair[1].id) {
            return Err(StoreError::invalid("block ids are not strictly ascending"));
        }
        if let Some(first) = records.first() {
            let block_base = first.id.0 & !0xff;
            if records
                .iter()
                .any(|record| record.id.0 & !0xff != block_base)
            {
                return Err(StoreError::invalid("block records cross a 256-id slot"));
            }
        }
        let count = records.len();
        let column_bytes = count
            .checked_mul(27)
            .and_then(|n| n.checked_add(2))
            .ok_or_else(|| StoreError::invalid("block column length overflow"))?;
        let body_bytes = records.iter().try_fold(0_usize, |sum, record| {
            if record.body.len() > u32::MAX as usize {
                return Err(StoreError::invalid("block body exceeds u32"));
            }
            sum.checked_add(record.body.len())
                .ok_or_else(|| StoreError::invalid("block body length overflow"))
        })?;
        let mut out = BytesMut::with_capacity(column_bytes + body_bytes);
        out.extend_from_slice(&(count as u16).to_le_bytes());
        for record in records {
            out.extend_from_slice(&[(record.id.0 & 0xff) as u8]);
        }
        for record in records {
            if record.fmt == 0 {
                return Err(StoreError::invalid("record format id is zero"));
            }
            out.extend_from_slice(&record.fmt.to_le_bytes());
        }
        for record in records {
            out.extend_from_slice(&(record.body.len() as u32).to_le_bytes());
        }
        for record in records {
            out.extend_from_slice(&record.hash.0);
        }
        for record in records {
            out.extend_from_slice(&record.body);
        }
        Ok(out.freeze())
    }

    pub fn decode(pack_no: u32, slot: usize, data: Bytes) -> Result<Self, StoreError> {
        if slot >= PACK_SLOTS || pack_no > u16::MAX as u32 || data.len() < 2 {
            return Err(StoreError::integrity("invalid block slot or short block"));
        }
        let count = read_u16(&data, 0) as usize;
        if count > PACK_SLOTS {
            return Err(StoreError::integrity("block count exceeds 256"));
        }
        let ids = 2_usize;
        let fmts = ids
            .checked_add(count)
            .ok_or_else(|| StoreError::integrity("block offset overflow"))?;
        let lens = fmts
            .checked_add(count * 2)
            .ok_or_else(|| StoreError::integrity("block offset overflow"))?;
        let hashes = lens
            .checked_add(count * 4)
            .ok_or_else(|| StoreError::integrity("block offset overflow"))?;
        let bodies = hashes
            .checked_add(count * 20)
            .ok_or_else(|| StoreError::integrity("block offset overflow"))?;
        if bodies > data.len() {
            return Err(StoreError::integrity("truncated block columns"));
        }
        let base = (pack_no << 16) | ((slot as u32) << 8);
        let mut entries = Vec::with_capacity(count);
        let mut body_offset = bodies;
        let mut previous = None;
        for index in 0..count {
            let low = data[ids + index];
            if previous.is_some_and(|previous| low <= previous) {
                return Err(StoreError::integrity(
                    "block ids are not strictly ascending",
                ));
            }
            previous = Some(low);
            let id_number = base | low as u32;
            let id =
                KillId::try_from(id_number).map_err(|e| StoreError::integrity(e.to_string()))?;
            let fmt = read_u16(&data, fmts + index * 2);
            if fmt == 0 {
                return Err(StoreError::integrity("block record format id is zero"));
            }
            let body_len = read_u32(&data, lens + index * 4) as usize;
            let end = body_offset
                .checked_add(body_len)
                .ok_or_else(|| StoreError::integrity("block body offset overflow"))?;
            if end > data.len() {
                return Err(StoreError::integrity("truncated block body"));
            }
            let mut hash = [0_u8; 20];
            hash.copy_from_slice(&data[hashes + index * 20..hashes + (index + 1) * 20]);
            entries.push(BlockEntry {
                id,
                fmt,
                hash: Hash20(hash),
                body_offset,
                body_len,
            });
            body_offset = end;
        }
        if body_offset != data.len() {
            return Err(StoreError::integrity("trailing bytes in decoded block"));
        }
        Ok(Self {
            data,
            entries: entries.into_boxed_slice(),
        })
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn weight(&self) -> u64 {
        (self.data.len() + self.entries.len() * size_of::<BlockEntry>()) as u64
    }

    pub fn get(&self, id: u32) -> Option<Record> {
        self.entries
            .iter()
            .position(|entry| entry.id.0 == id)
            .map(|index| self.record_at(index))
    }

    fn record_at(&self, index: usize) -> Record {
        let entry = &self.entries[index];
        Record {
            id: entry.id,
            hash: entry.hash,
            fmt: entry.fmt,
            ingested_at: 0,
            body: self
                .data
                .slice(entry.body_offset..entry.body_offset + entry.body_len),
        }
    }

    pub fn records(&self) -> impl Iterator<Item = Record> + '_ {
        (0..self.entries.len()).map(|index| self.record_at(index))
    }
}

fn compress_block(data: &[u8], level: i32) -> Result<Vec<u8>, StoreError> {
    let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), level)?;
    encoder.window_log(20)?;
    encoder.include_checksum(true)?;
    encoder.include_contentsize(true)?;
    encoder.set_pledged_src_size(Some(data.len() as u64))?;
    encoder.write_all(data)?;
    encoder.finish().map_err(StoreError::from)
}

fn decompress_block(data: &[u8]) -> Result<Bytes, StoreError> {
    let decoder = zstd::stream::read::Decoder::new(data)
        .map_err(|error| StoreError::integrity(format!("invalid zstd frame: {error}")))?;
    let mut decoder = decoder.take(u32::MAX as u64 + 1);
    let mut decoded = Vec::new();
    decoder
        .read_to_end(&mut decoded)
        .map_err(|error| StoreError::integrity(format!("invalid zstd block: {error}")))?;
    if decoded.len() > u32::MAX as usize {
        return Err(StoreError::integrity("decompressed block exceeds 4 GiB"));
    }
    Ok(Bytes::from(decoded))
}

#[derive(Clone, Debug)]
pub struct PackHandle {
    path: Arc<PathBuf>,
    pack_no: u32,
    generation: u32,
    records: u32,
    min_id: u32,
    max_id: u32,
    file_len: u64,
    bitmap: Arc<[u8; PACK_BITMAP_BYTES]>,
    table: Arc<[RawBlockEntry; PACK_SLOTS]>,
}

impl PackHandle {
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        let file = File::open(path).map_err(|e| StoreError::io_at(path, e))?;
        let file_len = file
            .metadata()
            .map_err(|e| StoreError::io_at(path, e))?
            .len();
        if file_len
            < (FILE_HEADER_BYTES + PACK_BITMAP_BYTES + PACK_TABLE_BYTES + PACK_FOOTER_BYTES) as u64
            || file_len > u32::MAX as u64
        {
            return Err(StoreError::integrity(format!(
                "invalid pack file length {file_len}"
            )));
        }
        let mut header = [0_u8; FILE_HEADER_BYTES];
        file.read_exact_at(&mut header, 0)
            .map_err(|e| StoreError::io_at(path, e))?;
        if &header[..4] != HEADER_MAGIC
            || read_u16(&header, 4) != VERSION
            || read_u16(&header, 6) != 0
        {
            return Err(StoreError::integrity("invalid pack header"));
        }
        let mut footer = [0_u8; PACK_FOOTER_BYTES];
        file.read_exact_at(&mut footer, file_len - PACK_FOOTER_BYTES as u64)
            .map_err(|e| StoreError::io_at(path, e))?;
        if &footer[..4] != FOOTER_MAGIC
            || read_u16(&footer, 4) != VERSION
            || footer[7] != 0
            || footer[44..].iter().any(|byte| *byte != 0)
        {
            return Err(StoreError::integrity("invalid pack footer"));
        }
        let pack_no = read_u32(&footer, 8);
        let generation = read_u32(&footer, 12);
        if pack_no > u16::MAX as u32 {
            return Err(StoreError::integrity(
                "pack number exceeds the u32 id space",
            ));
        }
        if read_u32(&header, 8) != pack_no || read_u32(&header, 12) != generation {
            return Err(StoreError::integrity(
                "pack header/footer identity mismatch",
            ));
        }
        let bitmap_off = read_u32(&footer, 28);
        let table_off = read_u32(&footer, 32);
        if bitmap_off < FILE_HEADER_BYTES as u32
            || table_off != bitmap_off + PACK_BITMAP_BYTES as u32
            || table_off as u64 + PACK_TABLE_BYTES as u64 != file_len - PACK_FOOTER_BYTES as u64
        {
            return Err(StoreError::integrity("invalid pack metadata offsets"));
        }
        let mut metadata = vec![0_u8; PACK_BITMAP_BYTES + PACK_TABLE_BYTES];
        file.read_exact_at(&mut metadata, bitmap_off as u64)
            .map_err(|e| StoreError::io_at(path, e))?;
        if xxh3_64(&metadata) != read_u64(&footer, 36) {
            return Err(StoreError::integrity("pack bitmap/table xxh3 mismatch"));
        }
        let mut bitmap = [0_u8; PACK_BITMAP_BYTES];
        bitmap.copy_from_slice(&metadata[..PACK_BITMAP_BYTES]);
        let mut table = [RawBlockEntry::default(); PACK_SLOTS];
        let mut cursor = FILE_HEADER_BYTES as u64;
        let mut records = 0_u32;
        for (slot, entry) in table.iter_mut().enumerate() {
            let at = PACK_BITMAP_BYTES + slot * 12;
            *entry = RawBlockEntry {
                offset: read_u32(&metadata, at),
                len: read_u32(&metadata, at + 4),
                count: read_u16(&metadata, at + 8),
                reserved: read_u16(&metadata, at + 10),
            };
            if entry.reserved != 0 {
                return Err(StoreError::integrity(
                    "pack table reserved field is nonzero",
                ));
            }
            let bitmap_count = bitmap[slot * 32..(slot + 1) * 32]
                .iter()
                .map(|byte| byte.count_ones())
                .sum::<u32>();
            if entry.len == 0 {
                if entry.count != 0 || bitmap_count != 0 {
                    return Err(StoreError::integrity("empty pack slot has records"));
                }
            } else {
                if entry.offset as u64 != cursor
                    || entry.count == 0
                    || bitmap_count != entry.count as u32
                {
                    return Err(StoreError::integrity(
                        "pack table/bitmap count or offset mismatch",
                    ));
                }
                let end = cursor
                    .checked_add(entry.len as u64)
                    .ok_or_else(|| StoreError::integrity("pack block overflow"))?;
                if end > bitmap_off as u64 {
                    return Err(StoreError::integrity("pack block overlaps metadata"));
                }
                cursor = end;
                records = records
                    .checked_add(entry.count as u32)
                    .ok_or_else(|| StoreError::integrity("pack record overflow"))?;
            }
        }
        if cursor != bitmap_off as u64 || records != read_u32(&footer, 16) {
            return Err(StoreError::integrity(
                "pack blocks or footer record count mismatch",
            ));
        }
        let min_id = read_u32(&footer, 20);
        let max_id = read_u32(&footer, 24);
        let (actual_min, actual_max) = bitmap_bounds(pack_no, &bitmap);
        if (min_id, max_id) != (actual_min, actual_max) {
            return Err(StoreError::integrity("pack footer id bounds mismatch"));
        }
        Ok(Self {
            path: Arc::new(path.into()),
            pack_no,
            generation,
            records,
            min_id,
            max_id,
            file_len,
            bitmap: Arc::new(bitmap),
            table: Arc::new(table),
        })
    }

    pub const fn pack_no(&self) -> u32 {
        self.pack_no
    }
    pub const fn generation(&self) -> u32 {
        self.generation
    }
    pub const fn records(&self) -> u32 {
        self.records
    }
    pub const fn file_len(&self) -> u64 {
        self.file_len
    }
    pub const fn min_id(&self) -> u32 {
        self.min_id
    }
    pub const fn max_id(&self) -> u32 {
        self.max_id
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    pub fn bitmap(&self) -> &[u8; PACK_BITMAP_BYTES] {
        &self.bitmap
    }
    pub fn table(&self) -> &[RawBlockEntry; PACK_SLOTS] {
        &self.table
    }

    pub fn has(&self, id: u32) -> bool {
        if id >> 16 != self.pack_no {
            return false;
        }
        let bit = (id & 0xffff) as usize;
        self.bitmap[bit / 8] & (1 << (bit % 8)) != 0
    }

    pub fn compressed_block(&self, slot: usize) -> Result<Bytes, StoreError> {
        let entry = self
            .table
            .get(slot)
            .ok_or_else(|| StoreError::invalid("invalid block slot"))?;
        if entry.len == 0 {
            return Ok(Bytes::new());
        }
        let mut bytes = vec![0_u8; entry.len as usize];
        let file = File::open(&*self.path).map_err(|e| StoreError::io_at(&*self.path, e))?;
        file.read_exact_at(&mut bytes, entry.offset as u64)
            .map_err(|e| StoreError::io_at(&*self.path, e))?;
        Ok(Bytes::from(bytes))
    }

    pub fn load_block(&self, slot: usize) -> Result<Arc<Block>, StoreError> {
        let compressed = self.compressed_block(slot)?;
        if compressed.is_empty() {
            return Ok(Arc::new(Block {
                data: Bytes::from_static(&[0, 0]),
                entries: Box::new([]),
            }));
        }
        let decoded = decompress_block(&compressed)?;
        Ok(Arc::new(Block::decode(self.pack_no, slot, decoded)?))
    }

    pub fn iter(self: &Arc<Self>) -> RecordIter {
        RecordIter {
            handle: self.clone(),
            slot: 0,
            block: None,
            index: 0,
            failed: false,
        }
    }

    pub fn verify_sha256(&self, expected: &str) -> Result<(), StoreError> {
        let actual = file_sha256(&self.path)?;
        if actual != expected {
            return Err(StoreError::integrity(format!(
                "pack SHA-256 mismatch: {actual} != {expected}"
            )));
        }
        Ok(())
    }
}

fn bitmap_bounds(pack_no: u32, bitmap: &[u8; PACK_BITMAP_BYTES]) -> (u32, u32) {
    let first = bitmap.iter().position(|byte| *byte != 0);
    let Some(first_byte) = first else {
        return (0, 0);
    };
    let last_byte = bitmap
        .iter()
        .rposition(|byte| *byte != 0)
        .expect("nonempty bitmap");
    let low_first = first_byte * 8 + bitmap[first_byte].trailing_zeros() as usize;
    let low_last = last_byte * 8 + (7 - bitmap[last_byte].leading_zeros() as usize);
    (
        (pack_no << 16) | low_first as u32,
        (pack_no << 16) | low_last as u32,
    )
}

pub struct RecordIter {
    handle: Arc<PackHandle>,
    slot: usize,
    block: Option<Arc<Block>>,
    index: usize,
    failed: bool,
}

impl Iterator for RecordIter {
    type Item = Result<Record, StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        loop {
            if let Some(block) = &self.block {
                if self.index < block.len() {
                    let record = block.record_at(self.index);
                    self.index += 1;
                    return Some(Ok(record));
                }
                self.block = None;
            }
            if self.slot == PACK_SLOTS {
                return None;
            }
            let slot = self.slot;
            self.slot += 1;
            if self.handle.table[slot].len == 0 {
                continue;
            }
            match self.handle.load_block(slot) {
                Ok(block) => {
                    self.index = 0;
                    self.block = Some(block);
                }
                Err(error) => {
                    self.failed = true;
                    return Some(Err(error));
                }
            }
        }
    }
}

pub struct PackBuilder {
    pack_no: u32,
    generation: u32,
    zstd_level: i32,
}

pub struct PackBuild {
    pub path: PathBuf,
    pub meta: PackMeta,
    pub handle: PackHandle,
}

impl PackBuilder {
    pub fn new(pack_no: u32, generation: u32) -> Self {
        Self {
            pack_no,
            generation,
            zstd_level: DEFAULT_ZSTD_LEVEL,
        }
    }

    pub fn with_zstd_level(mut self, level: i32) -> Self {
        self.zstd_level = level;
        self
    }

    pub fn merge<I>(
        &self,
        old: Option<&PackHandle>,
        new_records: I,
        packs_dir: &Path,
    ) -> Result<PackBuild, StoreError>
    where
        I: IntoIterator<Item = Record>,
    {
        if self.pack_no > u16::MAX as u32 || !(1..=22).contains(&self.zstd_level) {
            return Err(StoreError::invalid("invalid pack number or zstd level"));
        }
        if let Some(old) = old {
            if old.pack_no != self.pack_no {
                return Err(StoreError::invalid("old pack number differs from builder"));
            }
        }
        let mut touched: BTreeMap<usize, BTreeMap<u8, Record>> = BTreeMap::new();
        for record in new_records {
            if record.id.0 >> 16 != self.pack_no {
                return Err(StoreError::invalid(format!(
                    "record {} is outside pack {}",
                    record.id, self.pack_no
                )));
            }
            let slot = ((record.id.0 >> 8) & 0xff) as usize;
            let low = (record.id.0 & 0xff) as u8;
            match touched.entry(slot).or_default().entry(low) {
                Entry::Vacant(entry) => {
                    entry.insert(record);
                }
                Entry::Occupied(entry) => {
                    if entry.get().hash != record.hash {
                        metrics::counter!("kb_store_conflicts_total").increment(1);
                    }
                }
            }
        }

        fs::create_dir_all(packs_dir.join(".tmp")).map_err(|e| StoreError::io_at(packs_dir, e))?;
        let final_path = packs_dir.join(format!("{:06}.{:04}.kmp", self.pack_no, self.generation));
        let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let temp_path = packs_dir.join(".tmp").join(format!(
            "{:06}.{:04}.{}.{}.tmp",
            self.pack_no,
            self.generation,
            std::process::id(),
            sequence
        ));
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&temp_path)
            .map_err(|e| StoreError::io_at(&temp_path, e))?;
        let result = self.write_pack(file, old, &touched);
        let writer = match result {
            Ok(value) => value,
            Err(error) => {
                let _ = fs::remove_file(&temp_path);
                return Err(error);
            }
        };
        let size = writer.position;
        let sha256 = hex::encode(writer.hasher.clone().finalize());
        writer
            .file
            .sync_all()
            .map_err(|e| StoreError::io_at(&temp_path, e))?;
        drop(writer.file);
        fs::rename(&temp_path, &final_path).map_err(|e| StoreError::io_at(&final_path, e))?;
        sync_dir(packs_dir)?;
        let handle = PackHandle::open(&final_path)?;
        let records = handle.records;
        let meta = PackMeta {
            n: self.pack_no,
            generation: self.generation,
            size,
            records,
            min_id: handle.min_id,
            max_id: handle.max_id,
            sha256: Some(sha256),
        };
        Ok(PackBuild {
            path: final_path,
            meta,
            handle,
        })
    }

    fn write_pack(
        &self,
        file: File,
        old: Option<&PackHandle>,
        touched: &BTreeMap<usize, BTreeMap<u8, Record>>,
    ) -> Result<HashFile, StoreError> {
        let mut writer = HashFile::new(file);
        let mut header = Vec::with_capacity(FILE_HEADER_BYTES);
        header.extend_from_slice(HEADER_MAGIC);
        put_u16(&mut header, VERSION);
        put_u16(&mut header, 0);
        put_u32(&mut header, self.pack_no);
        put_u32(&mut header, self.generation);
        writer.write_all(&header)?;

        let mut table = [RawBlockEntry::default(); PACK_SLOTS];
        let mut bitmap = [0_u8; PACK_BITMAP_BYTES];
        let blocks = touched
            .par_iter()
            .map(|(slot, new_records)| {
                let mut merged = BTreeMap::new();
                if let Some(old) = old.filter(|old| old.table[*slot].len != 0) {
                    for record in old.load_block(*slot)?.records() {
                        merged.insert((record.id.0 & 0xff) as u8, record);
                    }
                }
                for (low, new) in new_records {
                    match merged.entry(*low) {
                        Entry::Vacant(entry) => {
                            entry.insert(new.clone());
                        }
                        Entry::Occupied(entry) => {
                            if entry.get().hash != new.hash {
                                metrics::counter!("kb_store_conflicts_total").increment(1);
                            }
                        }
                    }
                }
                let records: Vec<Record> = merged.into_values().collect();
                let encoded = Block::encode(&records)?;
                let compressed = compress_block(&encoded, self.zstd_level)?;
                Ok::<_, StoreError>((*slot, compressed, records))
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        let mut blocks = blocks.into_iter().peekable();
        for slot in 0..PACK_SLOTS {
            let offset = writer.checked_u32()?;
            if blocks.peek().is_some_and(|(index, _, _)| *index == slot) {
                let (_, compressed, records) = blocks.next().expect("touched block");
                writer.write_all(&compressed)?;
                table[slot] = RawBlockEntry {
                    offset,
                    len: u32::try_from(compressed.len())
                        .map_err(|_| StoreError::invalid("compressed block exceeds u32"))?,
                    count: records.len() as u16,
                    reserved: 0,
                };
                for record in records {
                    let bit = (record.id.0 & 0xffff) as usize;
                    bitmap[bit / 8] |= 1 << (bit % 8);
                }
            } else if let Some(old) = old {
                let old_entry = old.table[slot];
                if old_entry.len != 0 {
                    let raw = old.compressed_block(slot)?;
                    writer.write_all(&raw)?;
                    table[slot] = RawBlockEntry {
                        offset,
                        ..old_entry
                    };
                    bitmap[slot * 32..(slot + 1) * 32]
                        .copy_from_slice(&old.bitmap[slot * 32..(slot + 1) * 32]);
                } else {
                    table[slot].offset = offset;
                }
            } else {
                table[slot].offset = offset;
            }
        }
        let bitmap_off = writer.checked_u32()?;
        writer.write_all(&bitmap)?;
        let table_off = writer.checked_u32()?;
        let mut table_bytes = Vec::with_capacity(PACK_TABLE_BYTES);
        for entry in table {
            put_u32(&mut table_bytes, entry.offset);
            put_u32(&mut table_bytes, entry.len);
            put_u16(&mut table_bytes, entry.count);
            put_u16(&mut table_bytes, 0);
        }
        writer.write_all(&table_bytes)?;
        let records = table.iter().map(|entry| entry.count as u32).sum();
        let (min_id, max_id) = bitmap_bounds(self.pack_no, &bitmap);
        let mut footer = Vec::with_capacity(PACK_FOOTER_BYTES);
        footer.extend_from_slice(FOOTER_MAGIC);
        put_u16(&mut footer, VERSION);
        footer.push(self.zstd_level as u8);
        footer.push(0);
        put_u32(&mut footer, self.pack_no);
        put_u32(&mut footer, self.generation);
        put_u32(&mut footer, records);
        put_u32(&mut footer, min_id);
        put_u32(&mut footer, max_id);
        put_u32(&mut footer, bitmap_off);
        put_u32(&mut footer, table_off);
        let mut metadata = Vec::with_capacity(PACK_BITMAP_BYTES + PACK_TABLE_BYTES);
        metadata.extend_from_slice(&bitmap);
        metadata.extend_from_slice(&table_bytes);
        footer.extend_from_slice(&xxh3_64(&metadata).to_le_bytes());
        footer.resize(PACK_FOOTER_BYTES, 0);
        writer.write_all(&footer)?;
        Ok(writer)
    }
}

struct HashFile {
    file: File,
    hasher: Sha256,
    position: u64,
}

impl HashFile {
    fn new(file: File) -> Self {
        Self {
            file,
            hasher: Sha256::new(),
            position: 0,
        }
    }

    fn checked_u32(&self) -> Result<u32, StoreError> {
        u32::try_from(self.position).map_err(|_| StoreError::invalid("pack exceeds 4 GiB - 1"))
    }

    fn write_all(&mut self, bytes: &[u8]) -> Result<(), StoreError> {
        let end = self
            .position
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| StoreError::invalid("pack length overflow"))?;
        if end > u32::MAX as u64 {
            return Err(StoreError::invalid("pack exceeds 4 GiB - 1"));
        }
        self.file.write_all(bytes)?;
        self.hasher.update(bytes);
        self.position = end;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(id: u32, byte: u8, body: Bytes) -> Record {
        Record {
            id: KillId(id),
            hash: Hash20([byte; 20]),
            fmt: 1,
            ingested_at: 0,
            body,
        }
    }

    #[test]
    fn block_round_trips_empty_one_full_and_large_body() {
        for count in [0_usize, 1, 256] {
            let records: Vec<_> = (0..count)
                .map(|index| {
                    record(
                        0x123400 + index as u32,
                        index as u8,
                        Bytes::from(vec![index as u8; index * 3]),
                    )
                })
                .collect();
            let encoded = Block::encode(&records).unwrap();
            let decoded = Block::decode(0x12, 0x34, encoded).unwrap();
            assert_eq!(decoded.len(), count);
            let actual: Vec<_> = decoded.records().collect();
            assert_eq!(actual, records);
            for expected in &records {
                assert_eq!(decoded.get(expected.id.0).as_ref(), Some(expected));
            }
        }
        let large = record(0x123456, 8, Bytes::from(vec![7; 5 * 1024 * 1024]));
        let decoded = Block::decode(0x12, 0x34, Block::encode(&[large.clone()]).unwrap()).unwrap();
        assert_eq!(decoded.get(large.id.0), Some(large));
    }

    #[test]
    fn merge_copies_untouched_frames_verbatim() {
        let temp = tempfile::tempdir().unwrap();
        let old = PackBuilder::new(1, 1)
            .with_zstd_level(3)
            .merge(
                None,
                [
                    record(0x10001, 1, Bytes::from_static(b"one")),
                    record(0x10201, 2, Bytes::from_static(b"two")),
                ],
                temp.path(),
            )
            .unwrap();
        let new = PackBuilder::new(1, 2)
            .with_zstd_level(3)
            .merge(
                Some(&old.handle),
                [record(0x10101, 3, Bytes::from_static(b"straggler"))],
                temp.path(),
            )
            .unwrap();
        assert_eq!(
            old.handle.compressed_block(0).unwrap(),
            new.handle.compressed_block(0).unwrap()
        );
        assert_eq!(
            old.handle.compressed_block(2).unwrap(),
            new.handle.compressed_block(2).unwrap()
        );
        assert_ne!(
            old.handle.compressed_block(1).unwrap(),
            new.handle.compressed_block(1).unwrap()
        );
        assert!(new.handle.has(0x10001));
        assert!(new.handle.has(0x10101));
        assert!(new.handle.has(0x10201));
    }
}
