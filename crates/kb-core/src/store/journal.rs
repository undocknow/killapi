use super::{
    FILE_HEADER_BYTES, JOURNAL_PAYLOAD_HEADER_BYTES, JournalMeta, Record, StoreError, file_sha256,
    put_u16, put_u32, put_u64, read_u16, read_u32, read_u64,
};
use crate::ids::{Hash20, KillId};
use bytes::Bytes;
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
};

const MAGIC: &[u8; 4] = b"KMJL";
const VERSION: u16 = 1;
pub const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_JOURNAL_PAYLOAD_BYTES: u32 = (MAX_BODY_BYTES + JOURNAL_PAYLOAD_HEADER_BYTES) as u32;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JournalRecord {
    pub seq: u64,
    pub flags: u16,
    pub record: Record,
}

impl JournalRecord {
    pub fn encode(&self) -> Result<Vec<u8>, StoreError> {
        encode_record(self)
    }
}

#[derive(Clone, Debug)]
pub struct JournalEntry {
    pub seq: u64,
    pub id: KillId,
    pub fmt: u16,
    pub hash: Hash20,
    pub ingested_at: u32,
    pub offset: u64,
    pub len: u32,
}

impl JournalEntry {
    pub fn read(&self, file: &File, path: &Path) -> Result<JournalRecord, StoreError> {
        let record = read_record_at(file, path, self.offset)?;
        if record.seq != self.seq || record.record.id != self.id {
            return Err(StoreError::integrity(
                "journal entry points to a different record",
            ));
        }
        Ok(record)
    }

    pub fn from_record(offset: u64, value: &JournalRecord) -> Self {
        Self {
            seq: value.seq,
            id: value.record.id,
            fmt: value.record.fmt,
            hash: value.record.hash,
            ingested_at: value.record.ingested_at,
            offset,
            len: (8 + JOURNAL_PAYLOAD_HEADER_BYTES + value.record.body.len()) as u32,
        }
    }
}

#[derive(Clone, Debug)]
pub struct JournalScan {
    pub first_seq: u64,
    pub valid_len: u64,
    pub entries: Vec<JournalEntry>,
    pub next_seq: u64,
    pub error: Option<StoreError>,
}

fn write_header(file: &mut File, first_seq: u64) -> Result<(), StoreError> {
    let mut header = Vec::with_capacity(FILE_HEADER_BYTES);
    header.extend_from_slice(MAGIC);
    put_u16(&mut header, VERSION);
    put_u16(&mut header, 0);
    put_u64(&mut header, first_seq);
    file.write_all(&header)?;
    Ok(())
}

pub(crate) fn read_header(file: &File, path: &Path) -> Result<u64, StoreError> {
    let mut header = [0_u8; FILE_HEADER_BYTES];
    file.read_exact_at(&mut header, 0)
        .map_err(|e| StoreError::io_at(path, e))?;
    if &header[..4] != MAGIC || read_u16(&header, 4) != VERSION || read_u16(&header, 6) != 0 {
        return Err(StoreError::integrity(format!(
            "invalid journal header in {}",
            path.display()
        )));
    }
    Ok(read_u64(&header, 8))
}

pub(crate) fn encode_record(value: &JournalRecord) -> Result<Vec<u8>, StoreError> {
    if value.record.body.len() > MAX_BODY_BYTES {
        return Err(StoreError::invalid("journal body exceeds 16 MiB"));
    }
    let payload_len = u32::try_from(JOURNAL_PAYLOAD_HEADER_BYTES + value.record.body.len())
        .map_err(|_| StoreError::invalid("journal payload exceeds u32"))?;
    let mut payload = Vec::with_capacity(payload_len as usize);
    put_u64(&mut payload, value.seq);
    put_u32(&mut payload, value.record.id.0);
    put_u16(&mut payload, value.record.fmt);
    put_u16(&mut payload, value.flags);
    payload.extend_from_slice(&value.record.hash.0);
    put_u32(&mut payload, value.record.ingested_at);
    payload.extend_from_slice(&value.record.body);
    let crc = crc32c::crc32c(&payload);
    let mut out = Vec::with_capacity(payload.len() + 8);
    put_u32(&mut out, payload_len);
    put_u32(&mut out, crc);
    out.extend_from_slice(&payload);
    Ok(out)
}

pub(crate) fn decode_payload(payload: &[u8]) -> Result<JournalRecord, StoreError> {
    if payload.len() < JOURNAL_PAYLOAD_HEADER_BYTES {
        return Err(StoreError::integrity("short journal payload"));
    }
    let mut hash = [0_u8; 20];
    hash.copy_from_slice(&payload[16..36]);
    let id =
        KillId::try_from(read_u32(payload, 8)).map_err(|e| StoreError::integrity(e.to_string()))?;
    let fmt = read_u16(payload, 12);
    if fmt == 0 {
        return Err(StoreError::integrity("journal record has format id zero"));
    }
    Ok(JournalRecord {
        seq: read_u64(payload, 0),
        flags: read_u16(payload, 14),
        record: Record {
            id,
            hash: Hash20(hash),
            fmt,
            ingested_at: read_u32(payload, 36),
            body: Bytes::copy_from_slice(&payload[JOURNAL_PAYLOAD_HEADER_BYTES..]),
        },
    })
}

pub(crate) fn read_record_at(
    file: &File,
    path: &Path,
    offset: u64,
) -> Result<JournalRecord, StoreError> {
    let mut prefix = [0_u8; 8];
    file.read_exact_at(&mut prefix, offset)
        .map_err(|e| StoreError::io_at(path, e))?;
    let payload_len = read_u32(&prefix, 0) as usize;
    if !(JOURNAL_PAYLOAD_HEADER_BYTES..=MAX_JOURNAL_PAYLOAD_BYTES as usize).contains(&payload_len) {
        return Err(StoreError::integrity(format!(
            "invalid journal payload length {payload_len}"
        )));
    }
    let mut payload = vec![0_u8; payload_len];
    file.read_exact_at(&mut payload, offset + 8)
        .map_err(|e| StoreError::io_at(path, e))?;
    let expected = read_u32(&prefix, 4);
    let actual = crc32c::crc32c(&payload);
    if expected != actual {
        return Err(StoreError::integrity(format!(
            "journal CRC mismatch at {offset}"
        )));
    }
    decode_payload(&payload)
}

pub fn scan_journal(path: &Path) -> Result<JournalScan, StoreError> {
    let file = File::open(path).map_err(|e| StoreError::io_at(path, e))?;
    scan_journal_file(&file, path, FILE_HEADER_BYTES as u64)
}

pub(crate) fn scan_journal_file(
    file: &File,
    path: &Path,
    start: u64,
) -> Result<JournalScan, StoreError> {
    let first_seq = read_header(file, path)?;
    let file_len = file
        .metadata()
        .map_err(|e| StoreError::io_at(path, e))?
        .len();
    let mut offset = start.max(FILE_HEADER_BYTES as u64);
    let mut entries = Vec::new();
    let mut next_seq = first_seq;
    let mut error = None;
    while offset < file_len {
        if file_len - offset < 8 {
            break;
        }
        let mut prefix = [0_u8; 8];
        file.read_exact_at(&mut prefix, offset)
            .map_err(|e| StoreError::io_at(path, e))?;
        let payload_len = read_u32(&prefix, 0) as u64;
        if !(JOURNAL_PAYLOAD_HEADER_BYTES as u64..=MAX_JOURNAL_PAYLOAD_BYTES as u64)
            .contains(&payload_len)
        {
            error = Some(StoreError::integrity(format!(
                "invalid journal payload length {payload_len} at {offset}"
            )));
            break;
        }
        let total = 8 + payload_len;
        if total > file_len - offset {
            break;
        }
        let record = match read_record_at(file, path, offset) {
            Ok(record) => record,
            Err(e) => {
                error = Some(e);
                break;
            }
        };
        if entries
            .last()
            .is_some_and(|last: &JournalEntry| record.seq != last.seq + 1)
            || (entries.is_empty() && offset == FILE_HEADER_BYTES as u64 && record.seq != first_seq)
        {
            error = Some(StoreError::integrity(format!(
                "journal sequence discontinuity at {offset}"
            )));
            break;
        }
        next_seq = record.seq + 1;
        entries.push(JournalEntry::from_record(offset, &record));
        offset += total;
    }
    Ok(JournalScan {
        first_seq,
        valid_len: offset,
        entries,
        next_seq,
        error,
    })
}

pub fn recover_journal_file(path: &Path, closed: bool) -> Result<JournalScan, StoreError> {
    recover_journal_file_with_metadata(path, closed, None)
}

pub fn recover_journal_file_with_metadata(
    path: &Path,
    closed: bool,
    expected: Option<(u64, u64)>,
) -> Result<JournalScan, StoreError> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(|e| StoreError::io_at(path, e))?;
    let file_len = file
        .metadata()
        .map_err(|e| StoreError::io_at(path, e))?
        .len();
    if closed && let Some((_, expected_size)) = expected {
        if file_len != expected_size {
            return Err(StoreError::integrity(format!(
                "closed journal file size mismatch: {}",
                path.display()
            )));
        }
        let header = read_header(&file, path)?;
        return Ok(JournalScan {
            first_seq: header,
            valid_len: file_len,
            entries: Vec::new(),
            next_seq: header,
            error: None,
        });
    }
    let scan = scan_journal_file(&file, path, FILE_HEADER_BYTES as u64)?;
    if closed && (scan.error.is_some() || scan.valid_len != file_len) {
        return Err(scan.error.unwrap_or_else(|| {
            StoreError::integrity(format!("short closed journal file {}", path.display()))
        }));
    }
    if !closed {
        file.set_len(scan.valid_len)
            .map_err(|e| StoreError::io_at(path, e))?;
        file.sync_data().map_err(|e| StoreError::io_at(path, e))?;
    }
    Ok(scan)
}

pub struct JournalWriter {
    dir: PathBuf,
    path: PathBuf,
    file: File,
    first_seq: u64,
    next_seq: u64,
    len: u64,
    roll_bytes: u64,
    utc_day: u64,
}

impl JournalWriter {
    pub const DEFAULT_ROLL_BYTES: u64 = 64 * 1024 * 1024;

    pub fn create(dir: &Path, first_seq: u64, now: u32) -> Result<Self, StoreError> {
        Self::create_with_roll(dir, first_seq, now, Self::DEFAULT_ROLL_BYTES)
    }

    pub fn create_with_roll(
        dir: &Path,
        first_seq: u64,
        now: u32,
        roll_bytes: u64,
    ) -> Result<Self, StoreError> {
        fs::create_dir_all(dir).map_err(|e| StoreError::io_at(dir, e))?;
        let path = dir.join(format!("j-{first_seq:016x}.kjl"));
        let mut file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|e| StoreError::io_at(&path, e))?;
        write_header(&mut file, first_seq)?;
        file.sync_data().map_err(|e| StoreError::io_at(&path, e))?;
        Ok(Self {
            dir: dir.into(),
            path,
            file,
            first_seq,
            next_seq: first_seq,
            len: 16,
            roll_bytes,
            utc_day: now as u64 / 86_400,
        })
    }

    pub fn open(path: &Path, now: u32, roll_bytes: u64) -> Result<Self, StoreError> {
        let scan = recover_journal_file(path, false)?;
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .open(path)
            .map_err(|e| StoreError::io_at(path, e))?;
        Ok(Self {
            dir: path.parent().unwrap_or_else(|| Path::new(".")).into(),
            path: path.into(),
            file,
            first_seq: scan.first_seq,
            next_seq: scan.next_seq,
            len: scan.valid_len,
            roll_bytes,
            utc_day: now as u64 / 86_400,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
    pub const fn first_seq(&self) -> u64 {
        self.first_seq
    }
    pub const fn next_seq(&self) -> u64 {
        self.next_seq
    }
    pub const fn len(&self) -> u64 {
        self.len
    }
    pub const fn utc_day(&self) -> u64 {
        self.utc_day
    }

    pub fn roll(&mut self, first_seq: u64, now: u32) -> Result<JournalMeta, StoreError> {
        self.file
            .sync_data()
            .map_err(|e| StoreError::io_at(&self.path, e))?;
        let old = self.meta(true, false)?;
        let new = Self::create_with_roll(&self.dir, first_seq, now, self.roll_bytes)?;
        *self = new;
        Ok(old)
    }

    pub fn append_group(
        &mut self,
        records: &[JournalRecord],
        now: u32,
        sync: bool,
    ) -> Result<Vec<JournalEntry>, StoreError> {
        if records.is_empty() {
            if sync {
                self.file
                    .sync_data()
                    .map_err(|e| StoreError::io_at(&self.path, e))?;
            }
            return Ok(Vec::new());
        }
        if records[0].seq != self.next_seq {
            return Err(StoreError::invalid(format!(
                "expected journal seq {}, got {}",
                self.next_seq, records[0].seq
            )));
        }
        let mut bytes = Vec::new();
        for (index, record) in records.iter().enumerate() {
            if record.seq != self.next_seq + index as u64 {
                return Err(StoreError::invalid(
                    "journal group sequences are not contiguous",
                ));
            }
            bytes.extend_from_slice(&encode_record(record)?);
        }
        let day = now as u64 / 86_400;
        if self.len > FILE_HEADER_BYTES as u64
            && (day != self.utc_day || self.len + bytes.len() as u64 > self.roll_bytes)
        {
            self.roll(self.next_seq, now)?;
        }
        let mut offset = self.len;
        let mut entries = Vec::with_capacity(records.len());
        for record in records {
            let entry = JournalEntry::from_record(offset, record);
            offset += u64::from(entry.len);
            entries.push(entry);
        }
        self.file
            .write_all(&bytes)
            .map_err(|e| StoreError::io_at(&self.path, e))?;
        self.file
            .flush()
            .map_err(|e| StoreError::io_at(&self.path, e))?;
        if sync {
            self.file
                .sync_data()
                .map_err(|e| StoreError::io_at(&self.path, e))?;
        }
        self.len += bytes.len() as u64;
        self.next_seq += records.len() as u64;
        self.utc_day = day;
        Ok(entries)
    }

    pub fn meta(&self, closed: bool, sealed: bool) -> Result<JournalMeta, StoreError> {
        Ok(JournalMeta {
            first_seq: self.first_seq,
            size: self.len,
            closed,
            sealed,
            sha256: if closed {
                Some(file_sha256(&self.path)?)
            } else {
                None
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payload_layout_round_trip() {
        let value = JournalRecord {
            seq: 9,
            flags: 0,
            record: Record {
                id: KillId(0x1234),
                hash: Hash20([3; 20]),
                fmt: 1,
                ingested_at: 77,
                body: Bytes::from_static(b"opaque"),
            },
        };
        let encoded = encode_record(&value).unwrap();
        let crc = crc32c::crc32c(&encoded[8..]);
        assert_eq!(read_u32(&encoded, 4), crc);
        assert_eq!(decode_payload(&encoded[8..]).unwrap(), value);
    }
}
