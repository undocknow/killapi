mod event;
mod format;
mod io_pool;
mod journal;
mod manifest;
mod pack;
mod reader;
mod view;

pub use event::{
    Event, EventKind, EventScan, EventWriter, recover_event_file, recover_event_file_with_metadata,
    scan_events,
};
pub use format::{
    FormatInfo, FormatOrigin, FormatRegistry, decode_append_frame, encode_append_frame,
    parse_fmt_key,
};
pub use io_pool::IoPool;
pub use journal::{
    JournalEntry, JournalRecord, JournalScan, JournalWriter, MAX_BODY_BYTES, recover_journal_file,
    recover_journal_file_with_metadata, scan_journal,
};
pub use manifest::{EventMeta, JournalMeta, Manifest, PackMeta, StorePaths, now};
pub use pack::{
    Block, BlockEntry, PackBuild, PackBuilder, PackHandle, RawBlockEntry,
    RecordIter as PackRecordIter,
};
pub use reader::{Reader, ReaderOpts, Snapshot, UnsealedIter};
pub use view::{LocalStore, RecordChunk, RemoteState, RemoteStore, StoreView};

use crate::ids::{Hash20, KillId};
use bytes::Bytes;
use std::{io, path::PathBuf, sync::Arc};
use thiserror::Error;

pub const EVENT_RECORD_BYTES: usize = 48;
pub const FILE_HEADER_BYTES: usize = 16;
pub const JOURNAL_PAYLOAD_HEADER_BYTES: usize = 40;
pub const PACK_BITMAP_BYTES: usize = 8_192;
pub const PACK_TABLE_BYTES: usize = 3_072;
pub const PACK_FOOTER_BYTES: usize = 64;
pub const PACK_SLOTS: usize = 256;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record {
    pub id: KillId,
    pub hash: Hash20,
    pub fmt: u16,
    pub ingested_at: u32,
    pub body: Bytes,
}

impl Record {
    pub fn new(id: u32, hash: Hash20, fmt: u16, body: impl Into<Bytes>) -> Self {
        Self {
            id: KillId::try_from(id).expect("store record ids are nonzero"),
            hash,
            fmt,
            ingested_at: 0,
            body: body.into(),
        }
    }
}

#[derive(Clone, Debug, Error)]
pub enum StoreError {
    #[error("I/O error{path}: {source}", path = .path.as_ref().map(|p| format!(" at {}", p.display())).unwrap_or_default())]
    Io {
        path: Option<Arc<PathBuf>>,
        #[source]
        source: Arc<io::Error>,
    },
    #[error("invalid store data: {0}")]
    Invalid(String),
    #[error("store integrity error: {0}")]
    Integrity(String),
    #[error("store I/O queue unavailable; retry after {retry_after}s")]
    Unavailable { retry_after: u64 },
    #[error("remote store returned HTTP {status}: {message}")]
    Remote { status: u16, message: String },
    #[error("store I/O pool stopped")]
    PoolStopped,
}

impl StoreError {
    pub fn io(error: io::Error) -> Self {
        Self::Io {
            path: None,
            source: Arc::new(error),
        }
    }

    pub fn io_at(path: impl Into<PathBuf>, error: io::Error) -> Self {
        Self::Io {
            path: Some(Arc::new(path.into())),
            source: Arc::new(error),
        }
    }

    pub fn integrity(message: impl Into<String>) -> Self {
        Self::Integrity(message.into())
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::Invalid(message.into())
    }
}

impl From<io::Error> for StoreError {
    fn from(value: io::Error) -> Self {
        Self::io(value)
    }
}

impl From<serde_json::Error> for StoreError {
    fn from(value: serde_json::Error) -> Self {
        Self::Invalid(value.to_string())
    }
}

pub(crate) fn read_u16(bytes: &[u8], offset: usize) -> u16 {
    u16::from_le_bytes(bytes[offset..offset + 2].try_into().expect("validated u16"))
}

pub(crate) fn read_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(bytes[offset..offset + 4].try_into().expect("validated u32"))
}

pub(crate) fn read_u64(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().expect("validated u64"))
}

pub(crate) fn put_u16(out: &mut Vec<u8>, value: u16) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub fn file_sha256(path: &std::path::Path) -> Result<String, StoreError> {
    use sha2::{Digest, Sha256};
    use std::io::Read;

    let mut file = std::fs::File::open(path).map_err(|e| StoreError::io_at(path, e))?;
    let mut hash = Sha256::new();
    let mut buffer = [0_u8; 128 * 1024];
    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|e| StoreError::io_at(path, e))?;
        if read == 0 {
            break;
        }
        hash.update(&buffer[..read]);
    }
    Ok(hex::encode(hash.finalize()))
}
