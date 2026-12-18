use super::{
    EVENT_RECORD_BYTES, EventMeta, FILE_HEADER_BYTES, StoreError, file_sha256, put_u16, put_u64,
    read_u16, read_u32, read_u64,
};
use crate::ids::Hash20;
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
};

const MAGIC: &[u8; 4] = b"KMEV";
const VERSION: u16 = 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[repr(u8)]
pub enum EventKind {
    Record = 1,
    PackRef = 2,
}

impl EventKind {
    fn from_byte(value: u8) -> Result<Self, StoreError> {
        match value {
            1 => Ok(Self::Record),
            2 => Ok(Self::PackRef),
            _ => Err(StoreError::integrity(format!("unknown event kind {value}"))),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub seq: u64,
    pub kind: EventKind,
    pub fmt: u16,
    pub id: u32,
    pub aux: u32,
    pub hash: Hash20,
    pub ingested_at: u32,
}

impl Event {
    pub fn record(seq: u64, record: &super::Record) -> Self {
        Self {
            seq,
            kind: EventKind::Record,
            fmt: record.fmt,
            id: record.id.0,
            aux: 0,
            hash: record.hash,
            ingested_at: record.ingested_at,
        }
    }

    pub const fn pack_ref(seq: u64, pack_no: u32, generation: u32) -> Self {
        Self {
            seq,
            kind: EventKind::PackRef,
            fmt: 0,
            id: pack_no,
            aux: generation,
            hash: Hash20::zero(),
            ingested_at: 0,
        }
    }

    pub fn encode(&self) -> [u8; EVENT_RECORD_BYTES] {
        let mut out = [0_u8; EVENT_RECORD_BYTES];
        out[0..8].copy_from_slice(&self.seq.to_le_bytes());
        out[8] = self.kind as u8;
        out[9] = 0;
        out[10..12].copy_from_slice(&self.fmt.to_le_bytes());
        out[12..16].copy_from_slice(&self.id.to_le_bytes());
        out[16..20].copy_from_slice(&self.aux.to_le_bytes());
        out[20..40].copy_from_slice(&self.hash.0);
        out[40..44].copy_from_slice(&self.ingested_at.to_le_bytes());
        let crc = crc32c::crc32c(&out[..44]);
        out[44..48].copy_from_slice(&crc.to_le_bytes());
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, StoreError> {
        if bytes.len() != EVENT_RECORD_BYTES {
            return Err(StoreError::integrity(
                "event record must be exactly 48 bytes",
            ));
        }
        let expected = read_u32(bytes, 44);
        let actual = crc32c::crc32c(&bytes[..44]);
        if expected != actual {
            return Err(StoreError::integrity(format!(
                "event CRC mismatch: {expected:08x} != {actual:08x}"
            )));
        }
        if bytes[9] != 0 {
            return Err(StoreError::integrity("event reserved byte is nonzero"));
        }
        let mut hash = [0_u8; 20];
        hash.copy_from_slice(&bytes[20..40]);
        let event = Self {
            seq: read_u64(bytes, 0),
            kind: EventKind::from_byte(bytes[8])?,
            fmt: read_u16(bytes, 10),
            id: read_u32(bytes, 12),
            aux: read_u32(bytes, 16),
            hash: Hash20(hash),
            ingested_at: read_u32(bytes, 40),
        };
        match event.kind {
            EventKind::Record if event.id == 0 || event.fmt == 0 || event.aux != 0 => {
                return Err(StoreError::integrity("invalid RECORD event fields"));
            }
            EventKind::PackRef
                if event.fmt != 0 || event.hash != Hash20::zero() || event.ingested_at != 0 =>
            {
                return Err(StoreError::integrity("invalid PACKREF event fields"));
            }
            _ => {}
        }
        Ok(event)
    }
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
            "invalid event header in {}",
            path.display()
        )));
    }
    Ok(read_u64(&header, 8))
}

#[derive(Clone, Debug)]
pub struct EventScan {
    pub first_seq: u64,
    pub valid_len: u64,
    pub records: u64,
    pub next_seq: u64,
    pub error: Option<StoreError>,
}

pub fn scan_events(path: &Path) -> Result<EventScan, StoreError> {
    let file = File::open(path).map_err(|e| StoreError::io_at(path, e))?;
    scan_events_file(&file, path)
}

fn scan_events_file(file: &File, path: &Path) -> Result<EventScan, StoreError> {
    let first_seq = read_header(file, path)?;
    let file_len = file
        .metadata()
        .map_err(|e| StoreError::io_at(path, e))?
        .len();
    let complete = (file_len.saturating_sub(FILE_HEADER_BYTES as u64)) / EVENT_RECORD_BYTES as u64;
    let mut valid_len = FILE_HEADER_BYTES as u64;
    let mut records = 0_u64;
    let mut error = None;
    for index in 0..complete {
        let offset = FILE_HEADER_BYTES as u64 + index * EVENT_RECORD_BYTES as u64;
        let mut bytes = [0_u8; EVENT_RECORD_BYTES];
        file.read_exact_at(&mut bytes, offset)
            .map_err(|e| StoreError::io_at(path, e))?;
        match Event::decode(&bytes) {
            Ok(event) if event.seq == first_seq + index => {
                records += 1;
                valid_len = offset + EVENT_RECORD_BYTES as u64;
            }
            Ok(event) => {
                error = Some(StoreError::integrity(format!(
                    "event sequence discontinuity at {offset}: expected {}, got {}",
                    first_seq + index,
                    event.seq
                )));
                break;
            }
            Err(e) => {
                error = Some(e);
                break;
            }
        }
    }
    if error.is_none() && valid_len < file_len && file_len - valid_len < EVENT_RECORD_BYTES as u64 {
        // A short active tail is normal. Closed-file callers turn it into an error.
    }
    Ok(EventScan {
        first_seq,
        valid_len,
        records,
        next_seq: first_seq + records,
        error,
    })
}

pub fn recover_event_file(path: &Path, closed: bool) -> Result<EventScan, StoreError> {
    recover_event_file_with_metadata(path, closed, None)
}

pub fn recover_event_file_with_metadata(
    path: &Path,
    closed: bool,
    expected: Option<(u64, u64)>,
) -> Result<EventScan, StoreError> {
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
                "closed event file size mismatch: {}",
                path.display()
            )));
        }
        let first_seq = read_header(&file, path)?;
        if file_len < FILE_HEADER_BYTES as u64
            || (file_len - FILE_HEADER_BYTES as u64) % EVENT_RECORD_BYTES as u64 != 0
        {
            return Err(StoreError::integrity(
                "closed event file has a partial record",
            ));
        }
        let records = (file_len - FILE_HEADER_BYTES as u64) / EVENT_RECORD_BYTES as u64;
        return Ok(EventScan {
            first_seq,
            valid_len: file_len,
            records,
            next_seq: first_seq + records,
            error: None,
        });
    }
    let scan = scan_events_file(&file, path)?;
    if closed && (scan.error.is_some() || scan.valid_len != file_len) {
        return Err(scan.error.unwrap_or_else(|| {
            StoreError::integrity(format!("short closed event file {}", path.display()))
        }));
    }
    if !closed {
        file.set_len(scan.valid_len)
            .map_err(|e| StoreError::io_at(path, e))?;
        file.sync_data().map_err(|e| StoreError::io_at(path, e))?;
    }
    Ok(scan)
}

pub struct EventWriter {
    dir: PathBuf,
    path: PathBuf,
    file: File,
    first_seq: u64,
    next_seq: u64,
    len: u64,
    roll_bytes: u64,
}

impl EventWriter {
    pub const DEFAULT_ROLL_BYTES: u64 = 16 * 1024 * 1024;

    pub fn create(dir: &Path, first_seq: u64) -> Result<Self, StoreError> {
        Self::create_with_roll(dir, first_seq, Self::DEFAULT_ROLL_BYTES)
    }

    pub fn create_with_roll(
        dir: &Path,
        first_seq: u64,
        roll_bytes: u64,
    ) -> Result<Self, StoreError> {
        fs::create_dir_all(dir).map_err(|e| StoreError::io_at(dir, e))?;
        let path = dir.join(format!("e-{first_seq:016x}.kev"));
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
        })
    }

    pub fn open(path: &Path, roll_bytes: u64) -> Result<Self, StoreError> {
        let scan = recover_event_file(path, false)?;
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

    pub fn roll(&mut self, first_seq: u64) -> Result<EventMeta, StoreError> {
        self.file
            .sync_data()
            .map_err(|e| StoreError::io_at(&self.path, e))?;
        let old = self.meta(true)?;
        let new = Self::create_with_roll(&self.dir, first_seq, self.roll_bytes)?;
        *self = new;
        Ok(old)
    }

    pub fn append_group(&mut self, events: &[Event], sync: bool) -> Result<(), StoreError> {
        if events.is_empty() {
            if sync {
                self.file
                    .sync_data()
                    .map_err(|e| StoreError::io_at(&self.path, e))?;
            }
            return Ok(());
        }
        if events[0].seq != self.next_seq {
            return Err(StoreError::invalid(format!(
                "expected event seq {}, got {}",
                self.next_seq, events[0].seq
            )));
        }
        let bytes_len = events
            .len()
            .checked_mul(EVENT_RECORD_BYTES)
            .ok_or_else(|| StoreError::invalid("event group length overflow"))?
            as u64;
        if self.len > FILE_HEADER_BYTES as u64 && self.len + bytes_len > self.roll_bytes {
            self.roll(self.next_seq)?;
        }
        let mut bytes = Vec::with_capacity(events.len() * EVENT_RECORD_BYTES);
        for (index, event) in events.iter().enumerate() {
            if event.seq != self.next_seq + index as u64 {
                return Err(StoreError::invalid(
                    "event group sequences are not contiguous",
                ));
            }
            bytes.extend_from_slice(&event.encode());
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
        self.len += bytes_len;
        self.next_seq += events.len() as u64;
        Ok(())
    }

    pub fn meta(&self, closed: bool) -> Result<EventMeta, StoreError> {
        Ok(EventMeta {
            first_seq: self.first_seq,
            size: self.len,
            closed,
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
    use crate::store::Record;

    #[test]
    fn event_layout_and_crc() {
        let record = Record::new(123, Hash20([9; 20]), 2, b"body".as_slice());
        let event = Event::record(77, &record);
        let encoded = event.encode();
        assert_eq!(encoded.len(), 48);
        assert_eq!(Event::decode(&encoded).unwrap(), event);
        let mut damaged = encoded;
        damaged[12] ^= 1;
        assert!(Event::decode(&damaged).is_err());
    }
}
