use anyhow::{Context, Result};
use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
};
use tantivy::Searcher;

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
    hours: BTreeMap<u32, DayRange>,
    hours_ready: bool,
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
        let hours = match fs::read(Self::hours_path(path)) {
            Ok(bytes) => {
                anyhow::ensure!(bytes.len() % 12 == 0, "hour index has a partial entry");
                let mut hours = BTreeMap::new();
                for entry in bytes.chunks_exact(12) {
                    let hour = u32::from_le_bytes(entry[0..4].try_into().expect("four bytes"));
                    let range = DayRange {
                        min_id: u32::from_le_bytes(entry[4..8].try_into().expect("four bytes")),
                        max_id: u32::from_le_bytes(entry[8..12].try_into().expect("four bytes")),
                    };
                    hours.insert(hour, range);
                }
                Some(hours)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error).with_context(|| format!("read hour index")),
        };
        let hours_ready = hours.is_some();
        Ok(Self {
            days,
            hours: hours.unwrap_or_default(),
            hours_ready,
        })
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
        if self.hours_ready {
            let mut bytes = Vec::with_capacity(self.hours.len() * 12);
            for (hour, range) in &self.hours {
                bytes.extend_from_slice(&hour.to_le_bytes());
                bytes.extend_from_slice(&range.min_id.to_le_bytes());
                bytes.extend_from_slice(&range.max_id.to_le_bytes());
            }
            let hours_path = Self::hours_path(path);
            let temporary =
                hours_path.with_extension(format!("hours.bin.{}.tmp", std::process::id()));
            {
                let mut file = fs::File::create(&temporary)?;
                file.write_all(&bytes)?;
                file.sync_all()?;
            }
            fs::rename(&temporary, hours_path)?;
        }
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
        let hour = time / 3_600;
        let hour_entry = self.hours.entry(hour).or_insert(EMPTY);
        if hour_entry.min_id == 0 || id < hour_entry.min_id {
            hour_entry.min_id = id;
        }
        if id > hour_entry.max_id {
            hour_entry.max_id = id;
        }
    }

    pub fn hours_ready(&self) -> bool {
        self.hours_ready
    }

    pub fn rebuild_hours(&mut self, searcher: &Searcher) -> Result<()> {
        self.hours.clear();
        self.hours_ready = false;
        for segment in searcher.segment_readers() {
            let ids = segment.fast_fields().u64("kid")?;
            let times = segment.fast_fields().u64("time")?;
            for doc in 0..segment.max_doc() {
                if segment
                    .alive_bitset()
                    .is_some_and(|alive| !alive.is_alive(doc))
                {
                    continue;
                }
                let id = u32::try_from(ids.first(doc).unwrap_or(0)).unwrap_or(0);
                let time = times.first(doc).unwrap_or(0) as u32;
                self.widen(id, time);
            }
        }
        self.hours_ready = true;
        Ok(())
    }

    pub fn path(index_dir: &Path) -> PathBuf {
        index_dir.join("day_index.bin")
    }

    fn hours_path(path: &Path) -> PathBuf {
        path.with_extension("hours.bin")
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
        if self.hours_ready {
            let mut lo = u32::MAX;
            let mut hi = 0_u32;
            let mut found = false;
            for (hour, entry) in &self.hours {
                let hour_start = u64::from(*hour) * 3_600;
                let hour_end = hour_start + 3_599;
                if from.is_some_and(|from| hour_end < u64::from(from))
                    || to.is_some_and(|to| hour_start >= u64::from(to))
                {
                    continue;
                }
                found = true;
                lo = lo.min(entry.min_id);
                hi = hi.max(entry.max_id);
            }
            return IdWindow {
                lo: u64::from(lo),
                hi: u64::from(hi),
                empty: !found,
            };
        }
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

    #[test]
    fn hours_narrow_recent_windows() {
        let mut index = DayIndex::default();
        index.widen(100, DAY_EPOCH + 3_600);
        index.widen(200, DAY_EPOCH + 7_200);
        index.widen(300, DAY_EPOCH + 10_800);
        index.hours_ready = true;
        let window = index.id_window(Some(DAY_EPOCH + 3_601), Some(DAY_EPOCH + 10_800));
        assert_eq!((window.lo, window.hi, window.empty), (100, 200, false));
        let window = index.id_window(Some(DAY_EPOCH + 14_400), None);
        assert!(window.empty);
    }
}
