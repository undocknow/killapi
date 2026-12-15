use anyhow::Context as _;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::fs::{File, OpenOptions};
use std::io::Write as _;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

pub(crate) fn load_json<T: DeserializeOwned>(path: &Path) -> anyhow::Result<Option<T>> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).with_context(|| format!("read state {}", path.display())),
    };
    serde_json::from_slice(&bytes)
        .map(Some)
        .with_context(|| format!("parse state {}", path.display()))
}

pub(crate) fn save_json<T: Serialize>(path: &Path, value: &T) -> anyhow::Result<()> {
    let bytes = serde_json::to_vec(value)?;
    let parent = path.parent().context("state path has no parent")?;
    std::fs::create_dir_all(parent)?;
    let sequence = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let temporary = parent.join(format!(
        ".{}.{}.{}.tmp",
        std::process::id(),
        sequence,
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("state")
    ));
    let result = (|| -> anyhow::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        std::fs::rename(&temporary, path)?;
        File::open(parent)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    result.with_context(|| format!("write state {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_writes_are_complete_json() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("state.json");
        save_json(&path, &serde_json::json!({"next_sequence": 42})).unwrap();
        save_json(&path, &serde_json::json!({"next_sequence": 43})).unwrap();
        let value: serde_json::Value = load_json(&path).unwrap().unwrap();
        assert_eq!(value["next_sequence"], 43);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
    }
}
