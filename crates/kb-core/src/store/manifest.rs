use super::{FormatInfo, StoreError};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug)]
pub struct StorePaths {
    pub root: PathBuf,
    pub packs: PathBuf,
    pub events: PathBuf,
    pub journal: PathBuf,
    pub tmp: PathBuf,
}

impl StorePaths {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        let root = root.into();
        Self::with_directories(
            root.clone(),
            root.join("packs"),
            root.join("events"),
            root.join("journal"),
        )
    }

    pub fn with_directories(
        root: impl Into<PathBuf>,
        packs: impl Into<PathBuf>,
        events: impl Into<PathBuf>,
        journal: impl Into<PathBuf>,
    ) -> Self {
        let root = root.into();
        Self {
            packs: packs.into(),
            events: events.into(),
            journal: journal.into(),
            tmp: root.join("tmp"),
            root,
        }
    }

    pub fn manifest(&self) -> PathBuf {
        self.root.join("MANIFEST.json")
    }

    pub fn formats(&self) -> PathBuf {
        self.root.join("formats.json")
    }

    pub fn ensure(&self) -> Result<(), StoreError> {
        for path in [
            &self.root,
            &self.packs,
            &self.events,
            &self.journal,
            &self.tmp,
        ] {
            fs::create_dir_all(path).map_err(|e| StoreError::io_at(path, e))?;
        }
        Ok(())
    }

    pub fn pack(&self, pack_no: u32, generation: u32) -> PathBuf {
        self.packs.join(format!("{pack_no:06}.{generation:04}.kmp"))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PackMeta {
    pub n: u32,
    #[serde(rename = "gen")]
    pub generation: u32,
    pub size: u64,
    pub records: u32,
    pub min_id: u32,
    pub max_id: u32,
    #[serde(default)]
    pub sha256: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct JournalMeta {
    pub first_seq: u64,
    pub size: u64,
    pub closed: bool,
    pub sealed: bool,
    #[serde(default)]
    pub sha256: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct EventMeta {
    pub first_seq: u64,
    pub size: u64,
    pub closed: bool,
    #[serde(default)]
    pub sha256: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Manifest {
    pub format: u16,
    pub store_id: String,
    pub version: u64,
    pub generated_at: u32,
    pub id_shift: u8,
    pub block_shift: u8,
    pub high_seq: u64,
    pub sealed_seq: u64,
    #[serde(default)]
    pub packs: Vec<PackMeta>,
    #[serde(default)]
    pub journals: Vec<JournalMeta>,
    #[serde(default)]
    pub events: Vec<EventMeta>,
    #[serde(default)]
    pub formats: Vec<FormatInfo>,
}

impl Manifest {
    pub fn new(formats: Vec<FormatInfo>) -> Self {
        Self {
            format: 1,
            store_id: uuid::Uuid::new_v4().to_string(),
            version: 1,
            generated_at: now(),
            id_shift: 16,
            block_shift: 8,
            high_seq: 0,
            sealed_seq: 0,
            packs: Vec::new(),
            journals: Vec::new(),
            events: Vec::new(),
            formats,
        }
    }

    pub fn load(root: &Path) -> Result<Self, StoreError> {
        let path = StorePaths::new(root).manifest();
        let bytes = fs::read(&path).map_err(|e| StoreError::io_at(&path, e))?;
        let manifest: Self = serde_json::from_slice(&bytes)?;
        manifest.validate()?;
        Ok(manifest)
    }

    pub fn validate(&self) -> Result<(), StoreError> {
        if self.format != 1 || self.id_shift != 16 || self.block_shift != 8 {
            return Err(StoreError::invalid("unsupported manifest format or shifts"));
        }
        if self.sealed_seq > self.high_seq {
            return Err(StoreError::invalid("sealed_seq exceeds high_seq"));
        }
        super::FormatRegistry::new(self.formats.clone())?;
        let mut previous_pack = None;
        for pack in &self.packs {
            if previous_pack.is_some_and(|n| pack.n <= n) {
                return Err(StoreError::invalid(
                    "manifest packs are not strictly ordered",
                ));
            }
            previous_pack = Some(pack.n);
            if pack.records == 0 && (pack.min_id != 0 || pack.max_id != 0) {
                return Err(StoreError::invalid("empty pack has nonzero id bounds"));
            }
            if pack.records > 0 && (pack.min_id == 0 || pack.min_id > pack.max_id) {
                return Err(StoreError::invalid("invalid pack id bounds"));
            }
        }
        Ok(())
    }

    /// Atomically replaces MANIFEST.json, including file and directory fsyncs.
    pub fn commit(&self, root: &Path) -> Result<(), StoreError> {
        self.validate()?;
        atomic_write(
            &StorePaths::new(root).manifest(),
            &serde_json::to_vec_pretty(self)?,
        )
    }
}

pub fn now() -> u32 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as u32
}

pub(crate) fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    let parent = path
        .parent()
        .ok_or_else(|| StoreError::invalid("atomic write path has no parent"))?;
    fs::create_dir_all(parent).map_err(|e| StoreError::io_at(parent, e))?;
    loop {
        let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("manifest");
        let tmp = parent.join(format!(".{name}.{}.{}.tmp", std::process::id(), sequence));
        match OpenOptions::new().create_new(true).write(true).open(&tmp) {
            Ok(mut file) => {
                let result = (|| {
                    file.write_all(bytes)
                        .map_err(|e| StoreError::io_at(&tmp, e))?;
                    file.sync_all().map_err(|e| StoreError::io_at(&tmp, e))?;
                    fs::rename(&tmp, path).map_err(|e| StoreError::io_at(path, e))?;
                    sync_dir(parent)?;
                    Ok(())
                })();
                if result.is_err() {
                    let _ = fs::remove_file(&tmp);
                }
                return result;
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(StoreError::io_at(&tmp, error)),
        }
    }
}

pub(crate) fn sync_dir(path: &Path) -> Result<(), StoreError> {
    File::open(path)
        .and_then(|dir| dir.sync_all())
        .map_err(|e| StoreError::io_at(path, e))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_commit_is_atomic_and_loadable() {
        let temp = tempfile::tempdir().unwrap();
        let paths = StorePaths::new(temp.path());
        paths.ensure().unwrap();
        let mut manifest = Manifest::new(vec![FormatInfo::new(
            1,
            "esi-killmail",
            Some("2020-01-01".into()),
            super::super::FormatOrigin::Esi,
        )]);
        manifest.commit(temp.path()).unwrap();
        let inode_1 = std::os::unix::fs::MetadataExt::ino(&fs::metadata(paths.manifest()).unwrap());
        manifest.version += 1;
        manifest.high_seq = 8;
        manifest.commit(temp.path()).unwrap();
        let loaded = Manifest::load(temp.path()).unwrap();
        assert_eq!(loaded.version, 2);
        assert_eq!(loaded.high_seq, 8);
        let inode_2 = std::os::unix::fs::MetadataExt::ino(&fs::metadata(paths.manifest()).unwrap());
        assert_ne!(inode_1, inode_2);
    }
}
