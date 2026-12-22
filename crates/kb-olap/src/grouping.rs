use crate::rows::{AttackerRow, ItemRow, KillRow, RecordRows};
use std::collections::BTreeMap;

/// A month bucket is identified by YYYYMM, matching toYYYYMM(killmail_time).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct MonthBucket {
    pub key: u32,
    pub start: u32,
    pub end: u32,
}

// Howard Hinnant's civil calendar algorithms, with days relative to 1970-01-01.
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = year - i64::from(month <= 2);
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = year - era * 400;
    let month = i64::from(month);
    let day_of_year = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + i64::from(day) - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146097 + day_of_era - 719468
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let days = days + 719468;
    let era = if days >= 0 { days } else { days - 146096 } / 146097;
    let day_of_era = days - era * 146097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36524 - day_of_era / 146096) / 365;
    let year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    (year + i64::from(month <= 2), month as u32, day as u32)
}

pub fn month_bucket(timestamp: u32) -> MonthBucket {
    let (year, month, _) = civil_from_days(i64::from(timestamp) / 86_400);
    let (next_year, next_month) = if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    };
    let start = days_from_civil(year, month, 1) * 86_400;
    let end = days_from_civil(next_year, next_month, 1) * 86_400;
    MonthBucket {
        key: (year as u32) * 100 + month,
        start: u32::try_from(start).expect("ESI dates fit u32"),
        end: u32::try_from(end).expect("ESI dates fit u32"),
    }
}

#[derive(Clone, Debug)]
pub struct SequencedRows {
    pub seq: u64,
    pub rows: RecordRows,
}

#[derive(Clone, Debug)]
pub struct MonthlyBatch {
    pub bucket: MonthBucket,
    pub seq_lo: u64,
    pub seq_hi: u64,
    pub records: BTreeMap<u32, RecordRows>,
}

impl MonthlyBatch {
    fn new(bucket: MonthBucket, seq: u64) -> Self {
        Self {
            bucket,
            seq_lo: seq,
            seq_hi: seq,
            records: BTreeMap::new(),
        }
    }

    pub fn kills(&self) -> impl Iterator<Item = &KillRow> {
        self.records.values().map(|rows| &rows.kill)
    }

    pub fn attackers(&self) -> impl Iterator<Item = &AttackerRow> {
        self.records.values().flat_map(|rows| rows.attackers.iter())
    }

    pub fn items(&self) -> impl Iterator<Item = &ItemRow> {
        self.records.values().flat_map(|rows| rows.items.iter())
    }

    pub fn set_seq(&mut self, seq: u64) {
        self.seq_lo = seq;
        self.seq_hi = seq;
        for rows in self.records.values_mut() {
            rows.kill.seq = seq;
        }
    }
}

/// Group a contiguous event batch by its killmail month and de-duplicate ids
/// within the batch. Keeping the first row mirrors the store's first-write-wins
/// conflict behavior and keeps retries byte-for-byte deterministic.
pub fn group_by_month(
    rows: impl IntoIterator<Item = SequencedRows>,
) -> BTreeMap<u32, MonthlyBatch> {
    let mut groups = BTreeMap::new();
    for sequenced in rows {
        let bucket = month_bucket(sequenced.rows.kill.killmail_time);
        let group = groups
            .entry(bucket.key)
            .or_insert_with(|| MonthlyBatch::new(bucket, sequenced.seq));
        group.seq_lo = group.seq_lo.min(sequenced.seq);
        group.seq_hi = group.seq_hi.max(sequenced.seq);
        group
            .records
            .entry(sequenced.rows.kill.killmail_id)
            .or_insert(sequenced.rows);
    }
    groups
}

pub fn follow_token(
    extractor_version: u16,
    seq_lo: u64,
    seq_hi: u64,
    month: u32,
    table: &str,
) -> String {
    format!("ev{extractor_version}-{seq_lo}-{seq_hi}-{month}-{table}")
}

pub fn bulk_token(extractor_version: u16, pack: u32, generation: u32, month: u32) -> String {
    format!("bulk-v{extractor_version}-{pack}-{generation}-{month}")
}

pub fn replay_token(extractor_version: u16, digest: &str, month: u32, table: &str) -> String {
    format!("replay-v{extractor_version}-{digest}-{month}-{table}")
}

pub fn unsealed_token(extractor_version: u16, month: u32) -> String {
    format!("bulk-v{extractor_version}-unsealed-{month}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use kb_core::{
        extract::ExtractorRegistry,
        ids::Hash20,
        store::{FormatInfo, FormatOrigin, Record},
    };

    fn rows(id: u32, timestamp: u32) -> SequencedRows {
        let generated = kb_testkit::Generator::new(3).kill(id);
        let format = FormatInfo::new(1, "esi-killmail", None, FormatOrigin::Esi);
        let record = Record::new(
            id,
            Hash20::from_hex(&generated.hash).unwrap(),
            1,
            generated.body,
        );
        let mut rows = crate::rows::extract_record(
            &record,
            &format,
            &ExtractorRegistry::new(),
            &Default::default(),
            id as u64,
            true,
        )
        .unwrap();
        rows.kill.killmail_time = timestamp;
        for attacker in &mut rows.attackers {
            attacker.killmail_time = timestamp;
        }
        for item in &mut rows.items {
            item.killmail_time = timestamp;
        }
        SequencedRows {
            seq: id as u64,
            rows,
        }
    }

    #[test]
    fn month_boundaries_and_groups_are_deterministic() {
        let jan = month_bucket(1_704_067_200); // 2024-01-01
        let feb = month_bucket(1_706_745_600); // 2024-02-01
        assert_eq!(jan.key, 202401);
        assert_eq!(jan.end, feb.start);
        let groups = group_by_month(vec![
            rows(1, 1_704_067_200),
            rows(2, 1_706_745_600),
            rows(1, 1_704_067_200),
        ]);
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[&202401].records.len(), 1);
        assert_eq!(groups[&202401].seq_lo, 1);
        assert_eq!(groups[&202401].seq_hi, 1);
        assert_eq!(
            follow_token(1, 3, 9, 202401, "kills"),
            "ev1-3-9-202401-kills"
        );
        assert_eq!(bulk_token(1, 4, 7, 202401), "bulk-v1-4-7-202401");
    }
}
