use kb_core::ids::Hash20;
use serde::Serialize;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{FromRow, SqlitePool};
use std::path::Path;
use std::str::FromStr;
use std::sync::{
    Arc,
    atomic::{AtomicI64, AtomicU64, Ordering},
};
use std::time::Duration;

const OUTCOME_MASK: i64 = (1_i64 << 50) - 1;
static NEXT_CLAIM: AtomicI64 = AtomicI64::new(1);

#[derive(Clone)]
pub struct Database {
    pool: SqlitePool,
    max_pending: u64,
    stats: Arc<QueueStats>,
}

struct QueueStats {
    depths: [AtomicU64; 4],
}

impl QueueStats {
    async fn load(pool: &SqlitePool) -> sqlx::Result<Self> {
        let rows =
            sqlx::query_as::<_, (i64, i64)>("SELECT lane, COUNT(*) FROM queue GROUP BY lane")
                .fetch_all(pool)
                .await?;
        let mut depths = [0_u64; 4];
        for (lane, depth) in rows {
            depths[lane as usize] = depth as u64;
        }
        Ok(Self {
            depths: std::array::from_fn(|lane| AtomicU64::new(depths[lane])),
        })
    }

    fn depth(&self) -> u64 {
        self.depths
            .iter()
            .map(|depth| depth.load(Ordering::Relaxed))
            .sum()
    }

    fn adjust(&self, lane: i64, delta: i64) {
        if delta >= 0 {
            self.depths[lane as usize].fetch_add(delta as u64, Ordering::Relaxed);
        } else {
            self.depths[lane as usize].fetch_sub((-delta) as u64, Ordering::Relaxed);
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(i64)]
pub enum Source {
    R2z2 = 1,
    KillmailStream = 2,
    Socketkill = 3,
    EsiFeed = 4,
    Submit = 5,
    Gapfill = 6,
    Peer = 7,
    WarKillmails = 8,
}

impl Source {
    pub const fn lane(self) -> i64 {
        match self {
            Self::R2z2
            | Self::KillmailStream
            | Self::Socketkill
            | Self::EsiFeed
            | Self::WarKillmails => 0,
            Self::Submit => 1,
            Self::Gapfill => 2,
            Self::Peer => 3,
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "r2z2" => Self::R2z2,
            "killmail_stream" => Self::KillmailStream,
            "socketkill" => Self::Socketkill,
            "esi_feed" => Self::EsiFeed,
            "submit" => Self::Submit,
            "gapfill" => Self::Gapfill,
            "peer" => Self::Peer,
            "war_killmails" => Self::WarKillmails,
            _ => return None,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(i64)]
pub enum FailReason {
    BadPair = 1,
    Upstream = 2,
    BadBody = 3,
}

impl FailReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BadPair => "bad_pair",
            Self::Upstream => "upstream",
            Self::BadBody => "bad_body",
        }
    }

    pub fn from_i64(value: i64) -> Option<Self> {
        match value {
            1 => Some(Self::BadPair),
            2 => Some(Self::Upstream),
            3 => Some(Self::BadBody),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Terminal {
    Success,
    Failed(FailReason),
}

#[derive(Clone, Debug, FromRow)]
pub struct QueueItem {
    pub id: i64,
    pub lane: i64,
    pub not_before_ms: i64,
    pub hash: Vec<u8>,
    pub attempts: i64,
    pub source: i64,
    pub principal: Option<String>,
    pub enqueued_at_ms: i64,
    pub lease_until_ms: i64,
    pub claim: i64,
}

impl QueueItem {
    pub fn id_u32(&self) -> u32 {
        self.id as u32
    }

    pub fn hash20(&self) -> Hash20 {
        Hash20(
            self.hash
                .as_slice()
                .try_into()
                .expect("migration enforces 20-byte hashes"),
        )
    }
}

#[derive(Clone, Debug, FromRow)]
pub struct KeyRecord {
    pub key_hash: Vec<u8>,
    pub name: String,
    pub rate_per_hour: i64,
    pub burst: i64,
    pub created_at: i64,
    pub suspended_until: i64,
    pub recent_outcomes: i64,
    pub quota_tokens: f64,
    pub quota_updated_ms: i64,
}

impl KeyRecord {
    pub fn hash_hex(&self) -> String {
        hex::encode(&self.key_hash)
    }

    pub fn bad_pairs(&self) -> u32 {
        (self.recent_outcomes as u64).count_ones()
    }
}

#[derive(Debug, Serialize)]
pub struct KeyInfo {
    pub key_hash: String,
    pub name: String,
    pub rate_per_hour: i64,
    pub burst: i64,
    pub created_at: i64,
    pub suspended_until: i64,
    pub bad_pairs: u32,
}

impl From<KeyRecord> for KeyInfo {
    fn from(value: KeyRecord) -> Self {
        let bad_pairs = value.bad_pairs();
        Self {
            key_hash: value.hash_hex(),
            name: value.name,
            rate_per_hour: value.rate_per_hour,
            burst: value.burst,
            created_at: value.created_at,
            suspended_until: value.suspended_until,
            bad_pairs,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EnqueueOutcome {
    Queued,
    Pending,
}

#[derive(Debug)]
pub enum EnqueueError {
    Full,
    Database(sqlx::Error),
}

impl From<sqlx::Error> for EnqueueError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyError {
    NotFound,
    Suspended,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct QueueStatus {
    pub attempts: u32,
    pub retrying: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct FailedStatus {
    pub reason: FailReason,
    pub attempts: u32,
}

#[derive(Debug, Serialize)]
pub struct LaneStats {
    pub lane: u8,
    pub depth: u64,
    pub oldest_age_seconds: Option<u64>,
}

impl Database {
    pub async fn open(path: &Path, max_pending: u64) -> anyhow::Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let options = SqliteConnectOptions::from_str(&format!("sqlite://{}", path.display()))?
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Full)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(30));
        let pool = SqlitePoolOptions::new()
            .max_connections(16)
            // Paused clocks can advance 200 seconds while the SQLite blocking
            // worker and test/worker tasks share pooled connections.
            .acquire_timeout(Duration::from_secs(300))
            .connect_with(options)
            .await?;
        sqlx::migrate!("./migrations").run(&pool).await?;
        sqlx::query("UPDATE queue SET lease_until_ms = 0, claim = 0")
            .execute(&pool)
            .await?;
        let stats = Arc::new(QueueStats::load(&pool).await?);
        Ok(Self {
            pool,
            max_pending,
            stats,
        })
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    pub async fn close(&self) {
        self.pool.close().await;
    }

    pub async fn enqueue(
        &self,
        id: u32,
        hash: Hash20,
        source: Source,
        principal: Option<&str>,
        now_ms: i64,
    ) -> Result<EnqueueOutcome, EnqueueError> {
        Ok(self
            .enqueue_batch(&[(id, hash)], source, principal, now_ms)
            .await?[0])
    }

    pub async fn enqueue_batch(
        &self,
        items: &[(u32, Hash20)],
        source: Source,
        principal: Option<&str>,
        now_ms: i64,
    ) -> Result<Vec<EnqueueOutcome>, EnqueueError> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let outcomes = match self
            .insert_batch(&mut tx, items, source, principal, now_ms)
            .await
        {
            Ok(outcomes) => outcomes,
            Err(error) => {
                if let Err(rollback) = tx.rollback().await {
                    tracing::error!(error = %rollback, "enqueue rollback failed");
                }
                return Err(error);
            }
        };
        let queued = outcomes
            .iter()
            .filter(|outcome| matches!(outcome, EnqueueOutcome::Queued))
            .count() as i64;
        tx.commit().await?;
        self.stats.adjust(source.lane(), queued);
        Ok(outcomes)
    }

    async fn insert_batch(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        items: &[(u32, Hash20)],
        source: Source,
        principal: Option<&str>,
        now_ms: i64,
    ) -> Result<Vec<EnqueueOutcome>, EnqueueError> {
        let mut remaining = (self.max_pending as i64 - self.stats.depth() as i64).max(0);
        let mut outcomes = Vec::with_capacity(items.len());
        for (id, hash) in items {
            // Only a duplicate id means pending; other violations must surface.
            let inserted = sqlx::query(
                "INSERT INTO queue (id, lane, not_before_ms, hash, attempts, source, principal, enqueued_at_ms)
                 VALUES (?, ?, ?, ?, 0, ?, ?, ?)
                 ON CONFLICT(id) DO NOTHING",
            )
            .bind(*id as i64)
            .bind(source.lane())
            .bind(now_ms)
            .bind(hash.0.as_slice())
            .bind(source as i64)
            .bind(principal)
            .bind(now_ms)
            .execute(&mut **tx)
            .await?;
            if inserted.rows_affected() == 0 {
                outcomes.push(EnqueueOutcome::Pending);
                continue;
            }
            if remaining == 0 {
                return Err(EnqueueError::Full);
            }
            remaining -= 1;
            sqlx::query("DELETE FROM failed WHERE id = ?")
                .bind(*id as i64)
                .execute(&mut **tx)
                .await?;
            outcomes.push(EnqueueOutcome::Queued);
        }
        Ok(outcomes)
    }

    pub async fn create_key(
        &self,
        key_hash: [u8; 32],
        name: &str,
        rate_per_hour: u32,
        burst: u32,
        now_ms: i64,
    ) -> Result<KeyRecord, sqlx::Error> {
        sqlx::query_as::<_, KeyRecord>(
            "INSERT INTO api_keys
             (key_hash, name, rate_per_hour, burst, created_at, suspended_until, recent_outcomes, quota_tokens, quota_updated_ms)
             VALUES (?, ?, ?, ?, ?, 0, 0, ?, ?)
             RETURNING *",
        )
        .bind(key_hash.as_slice())
        .bind(name)
        .bind(rate_per_hour as i64)
        .bind(burst as i64)
        .bind(now_ms / 1_000)
        .bind(burst as f64)
        .bind(now_ms)
        .fetch_one(&self.pool)
        .await
    }

    pub async fn key(&self, key_hash: &[u8; 32]) -> Result<Option<KeyRecord>, sqlx::Error> {
        sqlx::query_as::<_, KeyRecord>("SELECT * FROM api_keys WHERE key_hash = ?")
            .bind(key_hash.as_slice())
            .fetch_optional(&self.pool)
            .await
    }

    pub async fn key_checked(
        &self,
        key_hash: &[u8; 32],
        now_ms: i64,
    ) -> Result<KeyRecord, KeyError> {
        let key = self
            .key(key_hash)
            .await
            .expect("load API key")
            .ok_or(KeyError::NotFound)?;
        if key.suspended_until > now_ms / 1_000 {
            Err(KeyError::Suspended)
        } else {
            Ok(key)
        }
    }

    pub async fn consume_quota(&self, key_hash: &[u8; 32], now_ms: i64) -> Result<bool, KeyError> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .expect("SQLite transaction");
        let key = sqlx::query_as::<_, KeyRecord>("SELECT * FROM api_keys WHERE key_hash = ?")
            .bind(key_hash.as_slice())
            .fetch_optional(&mut *tx)
            .await
            .expect("load API key")
            .ok_or(KeyError::NotFound)?;
        if key.suspended_until > now_ms / 1_000 {
            return Err(KeyError::Suspended);
        }
        let elapsed_ms = now_ms.saturating_sub(key.quota_updated_ms).max(0) as f64;
        let refill = elapsed_ms * key.rate_per_hour as f64 / 3_600_000.0;
        let tokens = (key.quota_tokens + refill).min(key.burst as f64);
        let allowed = tokens >= 1.0;
        let tokens = if allowed { tokens - 1.0 } else { tokens };
        sqlx::query(
            "UPDATE api_keys SET quota_tokens = ?, quota_updated_ms = ? WHERE key_hash = ?",
        )
        .bind(tokens)
        .bind(now_ms)
        .bind(key_hash.as_slice())
        .execute(&mut *tx)
        .await
        .expect("update API key quota");
        tx.commit().await.expect("commit quota");
        Ok(allowed)
    }

    pub async fn list_keys(&self) -> Result<Vec<KeyRecord>, sqlx::Error> {
        sqlx::query_as::<_, KeyRecord>("SELECT * FROM api_keys ORDER BY created_at, key_hash")
            .fetch_all(&self.pool)
            .await
    }

    pub async fn delete_key(&self, hash: &[u8; 32]) -> Result<bool, sqlx::Error> {
        Ok(sqlx::query("DELETE FROM api_keys WHERE key_hash = ?")
            .bind(hash.as_slice())
            .execute(&self.pool)
            .await?
            .rows_affected()
            == 1)
    }

    pub async fn unsuspend_key(&self, hash: &[u8; 32]) -> Result<bool, sqlx::Error> {
        Ok(sqlx::query(
            "UPDATE api_keys SET suspended_until = 0, recent_outcomes = 0 WHERE key_hash = ?",
        )
        .bind(hash.as_slice())
        .execute(&self.pool)
        .await?
        .rows_affected()
            == 1)
    }

    pub async fn ensure_peer(&self, name: &str) -> Result<(), sqlx::Error> {
        sqlx::query("INSERT INTO peers (name) VALUES (?) ON CONFLICT(name) DO NOTHING")
            .bind(name)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn peer_suspended(&self, name: &str, now_ms: i64) -> Result<bool, sqlx::Error> {
        Ok(
            sqlx::query_scalar::<_, i64>("SELECT suspended_until FROM peers WHERE name = ?")
                .bind(name)
                .fetch_optional(&self.pool)
                .await?
                .is_some_and(|until| until > now_ms / 1_000),
        )
    }

    pub async fn claim_next(
        &self,
        now_ms: i64,
        lane_one: bool,
        lane_three: bool,
        lease_ms: i64,
    ) -> Result<Option<QueueItem>, sqlx::Error> {
        let mut lanes: Vec<i64> = if lane_one && lane_three {
            vec![0, 1, 3, 2]
        } else if lane_one {
            vec![0, 1, 2]
        } else if lane_three {
            vec![0, 3, 2]
        } else {
            vec![0, 2]
        };
        let claim = NEXT_CLAIM.fetch_add(1, Ordering::Relaxed);
        let start = (claim as usize) % lanes.len();
        lanes.rotate_left(start);
        let placeholders = vec!["?"; lanes.len()].join(",");
        let sql = format!(
            "UPDATE queue SET lease_until_ms = ?, claim = ?
             WHERE id = (
               SELECT id FROM queue
               WHERE lane IN ({placeholders}) AND not_before_ms <= ? AND lease_until_ms <= ?
               ORDER BY not_before_ms, id LIMIT 1
             ) AND lease_until_ms <= ?
             RETURNING *"
        );
        let mut query = sqlx::query_as::<_, QueueItem>(sqlx::AssertSqlSafe(sql))
            .bind(now_ms.saturating_add(lease_ms))
            .bind(claim);
        for lane in lanes {
            query = query.bind(lane);
        }
        query
            .bind(now_ms)
            .bind(now_ms)
            .bind(now_ms)
            .fetch_optional(&self.pool)
            .await
    }

    pub async fn defer(&self, id: u32, not_before_ms: i64) -> Result<bool, sqlx::Error> {
        Ok(
            sqlx::query("UPDATE queue SET not_before_ms = ? WHERE id = ? AND lease_until_ms = 0")
                .bind(not_before_ms)
                .bind(id)
                .execute(&self.pool)
                .await?
                .rows_affected()
                == 1,
        )
    }

    pub async fn release(
        &self,
        item: &QueueItem,
        not_before_ms: i64,
        attempts: u32,
    ) -> Result<bool, sqlx::Error> {
        Ok(sqlx::query(
            "UPDATE queue SET not_before_ms = ?, attempts = ?, lease_until_ms = 0, claim = 0
             WHERE id = ? AND claim = ?",
        )
        .bind(not_before_ms)
        .bind(attempts as i64)
        .bind(item.id)
        .bind(item.claim)
        .execute(&self.pool)
        .await?
        .rows_affected()
            == 1)
    }

    pub async fn resolve(
        &self,
        item: &QueueItem,
        terminal: Terminal,
        now_ms: i64,
        attempts: u32,
    ) -> Result<bool, sqlx::Error> {
        Ok(self
            .resolve_batch(&[(item, terminal, attempts)], now_ms)
            .await?
            == 1)
    }

    pub async fn resolve_batch(
        &self,
        items: &[(&QueueItem, Terminal, u32)],
        now_ms: i64,
    ) -> Result<usize, sqlx::Error> {
        if items.is_empty() {
            return Ok(0);
        }
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let mut removed = 0_usize;
        let mut lanes = [0_i64; 4];
        for (item, terminal, attempts) in items {
            let deleted = sqlx::query("DELETE FROM queue WHERE id = ? AND claim = ?")
                .bind(item.id)
                .bind(item.claim)
                .execute(&mut *tx)
                .await?
                .rows_affected();
            if deleted == 0 {
                continue;
            }
            match *terminal {
                Terminal::Success => {
                    sqlx::query("DELETE FROM failed WHERE id = ?")
                        .bind(item.id)
                        .execute(&mut *tx)
                        .await?;
                }
                Terminal::Failed(reason) => {
                    sqlx::query(
                        "INSERT INTO failed (id, reason, at, attempts) VALUES (?, ?, ?, ?)
                         ON CONFLICT(id) DO UPDATE SET reason = excluded.reason, at = excluded.at, attempts = excluded.attempts",
                    )
                    .bind(item.id)
                    .bind(reason as i64)
                    .bind(now_ms / 1_000)
                    .bind(*attempts as i64)
                    .execute(&mut *tx)
                    .await?;
                }
            }
            if let Some(principal) = item.principal.as_deref() {
                let bad = matches!(*terminal, Terminal::Failed(FailReason::BadPair));
                match item.lane {
                    1 => update_api_ring(&mut tx, principal, bad, now_ms).await?,
                    3 => update_peer_ring(&mut tx, principal, bad, now_ms).await?,
                    _ => {}
                }
            }
            lanes[item.lane as usize] += 1;
            removed += 1;
        }
        tx.commit().await?;
        for (lane, count) in lanes.into_iter().enumerate() {
            if count > 0 {
                self.stats.adjust(lane as i64, -count);
            }
        }
        Ok(removed)
    }

    pub async fn queue_status(&self, id: u32) -> Result<Option<QueueStatus>, sqlx::Error> {
        Ok(
            sqlx::query_as::<_, (i64,)>("SELECT attempts FROM queue WHERE id = ?")
                .bind(id as i64)
                .fetch_optional(&self.pool)
                .await?
                .map(|(attempts,)| QueueStatus {
                    attempts: attempts as u32,
                    retrying: attempts > 0,
                }),
        )
    }

    pub async fn failed_status(&self, id: u32) -> Result<Option<FailedStatus>, sqlx::Error> {
        Ok(
            sqlx::query_as::<_, (i64, i64)>("SELECT reason, attempts FROM failed WHERE id = ?")
                .bind(id as i64)
                .fetch_optional(&self.pool)
                .await?
                .and_then(|(reason, attempts)| {
                    FailReason::from_i64(reason).map(|reason| FailedStatus {
                        reason,
                        attempts: attempts as u32,
                    })
                }),
        )
    }

    pub async fn queue_item(&self, id: u32) -> Result<Option<QueueItem>, sqlx::Error> {
        sqlx::query_as::<_, QueueItem>("SELECT * FROM queue WHERE id = ?")
            .bind(id as i64)
            .fetch_optional(&self.pool)
            .await
    }

    pub async fn depth(&self) -> Result<u64, sqlx::Error> {
        Ok(self.stats.depth())
    }

    pub async fn lane_stats(&self, now_ms: i64) -> Result<Vec<LaneStats>, sqlx::Error> {
        let mut stats = Vec::with_capacity(4);
        for lane in 0..4 {
            let oldest = sqlx::query_scalar::<_, Option<i64>>(
                "SELECT MIN(enqueued_at_ms) FROM queue WHERE lane = ?",
            )
            .bind(lane)
            .fetch_one(&self.pool)
            .await?;
            stats.push(LaneStats {
                lane: lane as u8,
                depth: self.stats.depths[lane as usize].load(Ordering::Relaxed),
                oldest_age_seconds: oldest
                    .map(|oldest| now_ms.saturating_sub(oldest).max(0) as u64 / 1_000),
            });
        }
        Ok(stats)
    }

    pub async fn sweep_failed(&self, now_ms: i64) -> Result<u64, sqlx::Error> {
        Ok(sqlx::query("DELETE FROM failed WHERE at < ?")
            .bind(now_ms / 1_000 - 7 * 86_400)
            .execute(&self.pool)
            .await?
            .rows_affected())
    }
}

async fn update_api_ring(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    principal: &str,
    bad: bool,
    now_ms: i64,
) -> Result<(), sqlx::Error> {
    let Some(hash) = decode_hash_hex(principal) else {
        return Ok(());
    };
    let recent =
        sqlx::query_scalar::<_, i64>("SELECT recent_outcomes FROM api_keys WHERE key_hash = ?")
            .bind(hash.as_slice())
            .fetch_optional(&mut **tx)
            .await?;
    if let Some(recent) = recent {
        let ring = shift_ring(recent, bad);
        let suspend = ring.count_ones() >= 20;
        sqlx::query(
            "UPDATE api_keys SET recent_outcomes = ?, suspended_until = CASE WHEN ? THEN ? ELSE suspended_until END
             WHERE key_hash = ?",
        )
        .bind(ring as i64)
        .bind(suspend)
        .bind(if suspend { now_ms / 1_000 + 86_400 } else { 0 })
        .bind(hash.as_slice())
        .execute(&mut **tx)
        .await?;
        if suspend {
            metrics::counter!("kb_ingest_suspensions_total", "kind" => "api_key").increment(1);
        }
    }
    Ok(())
}

async fn update_peer_ring(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    principal: &str,
    bad: bool,
    now_ms: i64,
) -> Result<(), sqlx::Error> {
    let recent = sqlx::query_scalar::<_, i64>("SELECT recent_outcomes FROM peers WHERE name = ?")
        .bind(principal)
        .fetch_optional(&mut **tx)
        .await?;
    if let Some(recent) = recent {
        let ring = shift_ring(recent, bad);
        let suspend = ring.count_ones() >= 20;
        sqlx::query(
            "UPDATE peers SET recent_outcomes = ?, suspended_until = CASE WHEN ? THEN ? ELSE suspended_until END
             WHERE name = ?",
        )
        .bind(ring as i64)
        .bind(suspend)
        .bind(if suspend { now_ms / 1_000 + 86_400 } else { 0 })
        .bind(principal)
        .execute(&mut **tx)
        .await?;
        if suspend {
            metrics::counter!("kb_ingest_suspensions_total", "kind" => "peer").increment(1);
        }
    }
    Ok(())
}

fn shift_ring(recent: i64, bad: bool) -> u64 {
    (((recent as u64) << 1) | u64::from(bad)) & OUTCOME_MASK as u64
}

fn decode_hash_hex(value: &str) -> Option<[u8; 32]> {
    let bytes = hex::decode(value).ok()?;
    bytes.try_into().ok()
}

#[cfg(test)]
mod tests {
    use super::shift_ring;

    #[test]
    fn outcome_ring_is_exactly_fifty_bits() {
        let mut ring = 0;
        for _ in 0..49 {
            ring = shift_ring(ring as i64, true);
        }
        assert_eq!(ring.count_ones(), 49);
        ring = shift_ring(ring as i64, false);
        assert_eq!(ring.count_ones(), 49);
        ring = shift_ring(ring as i64, false);
        assert_eq!(ring.count_ones(), 48);
        assert_eq!(ring >> 50, 0);
    }
}
