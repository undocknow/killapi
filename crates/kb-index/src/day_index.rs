use anyhow::{Context, Result};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};

/// UTC midnight at the first day represented by the killboard corpus.
pub const DAY_EPOCH: u32 = 1_196_812_800; // 2007-12-05T00:00:00Z
const DAY_SECONDS: i64 = 86_400;
const EMPTY: DayRange = DayRange {
    min_id: 0,
    max_id: 0,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DayRange {
    pub min_id: u32,
    pub max_id: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IdWindow {
    pub lo: u64,
    pub hi: u64,
    pub empty: bool,
}

#[derive(Clone, Debug, Default)]
pub struct DayIndex {
    days: Vec<DayRange>,
}

impl DayIndex {
    pub fn load(path: &Path) -> Result<Self> {
        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self::default());
            }
            Err(error) => return Err(error).with_context(|| format!("read {}", path.display())),
        };
        anyhow::ensure!(bytes.len() % 8 == 0, "day index has a partial entry");
        let days = bytes
            .chunks_exact(8)
            .map(|entry| DayRange {
                min_id: u32::from_le_bytes(entry[0..4].try_into().expect("four bytes")),
                max_id: u32::from_le_bytes(entry[4..8].try_into().expect("four bytes")),
            })
            .collect();
        Ok(Self { days })
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent)?;
        let mut bytes = Vec::with_capacity(self.days.len() * 8);
        for day in &self.days {
            bytes.extend_from_slice(&day.min_id.to_le_bytes());
            bytes.extend_from_slice(&day.max_id.to_le_bytes());
        }
        let temporary = path.with_extension(format!("bin.{}.tmp", std::process::id()));
        {
            let mut file = fs::File::create(&temporary)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
        }
        fs::rename(&temporary, path)?;
        let directory = fs::File::open(parent)?;
        directory.sync_all()?;
        Ok(())
    }

    pub fn widen(&mut self, id: u32, time: u32) {
        let day = day_offset(time).max(0);
        let Ok(day) = usize::try_from(day) else {
            return;
        };
        if self.days.len() <= day {
            self.days.resize(day + 1, EMPTY);
        }
        let entry = &mut self.days[day];
        if entry.min_id == 0 || id < entry.min_id {
            entry.min_id = id;
        }
        if id > entry.max_id {
            entry.max_id = id;
        }
    }

    pub fn path(index_dir: &Path) -> PathBuf {
        index_dir.join("day_index.bin")
    }

    /// Return conservative id bounds for the exact time window. A day with no
    /// entry is simply skipped; the executor still checks every FAST timestamp.
    pub fn id_window(&self, from: Option<u32>, to: Option<u32>) -> IdWindow {
        if from.is_none() && to.is_none() || self.days.is_empty() {
            return IdWindow {
                lo: 0,
                hi: u64::from(u32::MAX),
                empty: false,
            };
        }
        let first_day = from.map(day_offset);
        let last_day = to.map(|timestamp| {
            let day = day_offset(timestamp);
            if i64::from(timestamp) % DAY_SECONDS == 0 {
                day - 1
            } else {
                day
            }
        });
        let mut lo = u32::MAX;
        let mut hi = 0_u32;
        let mut found = false;
        for (index, entry) in self.days.iter().enumerate() {
            if entry.min_id == 0 {
                continue;
            }
            let day = index as i64;
            let pre_epoch_day = index == 0 && last_day.is_some_and(|last| last < 0);
            if first_day.is_some_and(|first| day < first)
                || (last_day.is_some_and(|last| day > last) && !pre_epoch_day)
            {
                continue;
            }
            found = true;
            lo = lo.min(entry.min_id);
            hi = hi.max(entry.max_id);
        }
        IdWindow {
            lo: u64::from(lo),
            hi: u64::from(hi),
            empty: !found,
        }
    }
}

fn day_offset(timestamp: u32) -> i64 {
    (i64::from(timestamp) - i64::from(DAY_EPOCH)).div_euclid(DAY_SECONDS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn widens_and_bounds_exclusive_midnight() {
        let mut index = DayIndex::default();
        let day = DAY_EPOCH;
        index.widen(100, day + 1);
        index.widen(20, day + 86_401);
        let window = index.id_window(Some(day), Some(day + 86_400));
        assert_eq!((window.lo, window.hi, window.empty), (100, 100, false));
        let window = index.id_window(Some(day), Some(day + 172_800));
        assert_eq!((window.lo, window.hi, window.empty), (20, 100, false));
    }
}
