use serde::Serialize;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{FromRow, SqlitePool};
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(i64)]
pub enum FeedKind {
    Character = 1,
    Corporation = 2,
}

impl FeedKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Character => "character",
            Self::Corporation => "corporation",
        }
    }

    pub const fn scope(self) -> &'static str {
        match self {
            Self::Character => "esi-killmails.read_killmails.v1",
            Self::Corporation => "esi-killmails.read_corporation_killmails.v1",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "character" => Some(Self::Character),
            "corporation" => Some(Self::Corporation),
            _ => None,
        }
    }

    pub const fn from_i64(value: i64) -> Option<Self> {
        match value {
            1 => Some(Self::Character),
            2 => Some(Self::Corporation),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct AuthorizationInput {
    pub character_id: i64,
    pub character_name: String,
    pub token_blob: Vec<u8>,
    pub scopes: String,
    pub corporation_id: Option<i64>,
    pub access_token: String,
    pub access_expires_at: i64,
    pub kind: FeedKind,
    pub entity_id: i64,
}

#[derive(Clone, Debug, FromRow)]
pub struct AuthRow {
    pub character_id: i64,
    pub token_blob: Vec<u8>,
    pub scopes: String,
    pub corporation_id: Option<i64>,
    pub added_at: i64,
    pub access_token: String,
    pub access_expires_at: i64,
    pub character_name: String,
    pub corporation_resolved_at: i64,
}

#[derive(Clone, Debug, FromRow)]
pub struct FeedRow {
    pub kind: i64,
    pub entity_id: i64,
    pub character_id: i64,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub next_poll_at: i64,
    pub highest_seen_id: i64,
    pub failures: i64,
    pub status: String,
    pub last_new_kills: i64,
    pub last_poll_at: Option<i64>,
    pub leased: i64,
}

impl FeedRow {
    pub fn kind(&self) -> FeedKind {
        FeedKind::from_i64(self.kind).expect("feed kind constrained by SQLite")
    }
}

#[derive(Clone, Debug)]
pub struct ClaimedFeed {
    pub feed: FeedRow,
    pub auth: AuthRow,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Schedule {
    pub kind: FeedKind,
    pub entity_id: i64,
    pub next_poll_at: i64,
}

#[derive(Clone, Debug)]
pub struct PollSuccess {
    pub kind: FeedKind,
    pub entity_id: i64,
    pub next_poll_at: i64,
    pub highest_seen_id: i64,
    pub last_new_kills: i64,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub polled_at: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeleteOutcome {
    Deleted,
    NotFound,
    Forbidden,
}

#[derive(Clone)]
pub struct Database {
    pool: SqlitePool,
}

impl Database {
    pub async fn open(path: &Path) -> anyhow::Result<Self> {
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
            .max_connections(1)
            .connect_with(options)
            .await?;
        sqlx::migrate!("./migrations").run(&pool).await?;
        // Leases are in-memory scheduling state; a restart makes every active feed eligible.
        sqlx::query("UPDATE feed SET leased = 0")
            .execute(&pool)
            .await?;
        Ok(Self { pool })
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    pub async fn close(&self) {
        self.pool.close().await;
    }

    pub async fn authorize(&self, input: &AuthorizationInput, now: i64) -> Result<(), sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO auth (character_id, token_blob, scopes, corporation_id, added_at,
                               access_token, access_expires_at, character_name, corporation_resolved_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(character_id) DO UPDATE SET
               token_blob=excluded.token_blob, scopes=excluded.scopes,
               corporation_id=excluded.corporation_id,
               access_token=excluded.access_token, access_expires_at=excluded.access_expires_at,
               character_name=excluded.character_name,
               corporation_resolved_at=excluded.corporation_resolved_at",
        )
        .bind(input.character_id)
        .bind(&input.token_blob)
        .bind(&input.scopes)
        .bind(input.corporation_id)
        .bind(now)
        .bind(&input.access_token)
        .bind(input.access_expires_at)
        .bind(&input.character_name)
        .bind(if input.kind == FeedKind::Corporation { now } else { 0 })
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO feed (kind, entity_id, character_id, next_poll_at, status)
             VALUES (?, ?, ?, ?, 'active')
             ON CONFLICT(kind, entity_id) DO UPDATE SET
               character_id=excluded.character_id, etag=NULL, last_modified=NULL,
               next_poll_at=excluded.next_poll_at, highest_seen_id=0, failures=0,
               status='active', last_new_kills=0, leased=0",
        )
        .bind(input.kind as i64)
        .bind(input.entity_id)
        .bind(input.character_id)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tx.commit().await
    }

    pub async fn feed(
        &self,
        kind: FeedKind,
        entity_id: i64,
    ) -> Result<Option<FeedRow>, sqlx::Error> {
        sqlx::query_as::<_, FeedRow>("SELECT * FROM feed WHERE kind = ? AND entity_id = ?")
            .bind(kind as i64)
            .bind(entity_id)
            .fetch_optional(&self.pool)
            .await
    }

    pub async fn authorizations(&self, character_id: i64) -> Result<Vec<FeedRow>, sqlx::Error> {
        sqlx::query_as::<_, FeedRow>(
            "SELECT * FROM feed WHERE character_id = ? ORDER BY kind, entity_id",
        )
        .bind(character_id)
        .fetch_all(&self.pool)
        .await
    }

    pub async fn delete_authorization(
        &self,
        character_id: i64,
        kind: FeedKind,
        entity_id: i64,
    ) -> Result<DeleteOutcome, sqlx::Error> {
        let owner = sqlx::query_scalar::<_, i64>(
            "SELECT character_id FROM feed WHERE kind = ? AND entity_id = ?",
        )
        .bind(kind as i64)
        .bind(entity_id)
        .fetch_optional(&self.pool)
        .await?;
        let Some(owner) = owner else {
            return Ok(DeleteOutcome::NotFound);
        };
        if owner != character_id {
            return Ok(DeleteOutcome::Forbidden);
        }
        // One auth row owns the refresh token; cascading removes every feed authorized by it.
        sqlx::query("DELETE FROM auth WHERE character_id = ?")
            .bind(character_id)
            .execute(&self.pool)
            .await?;
        Ok(DeleteOutcome::Deleted)
    }

    pub async fn schedules(&self) -> Result<Vec<Schedule>, sqlx::Error> {
        let rows = sqlx::query_as::<_, (i64, i64, i64)>(
            "SELECT kind, entity_id, next_poll_at FROM feed WHERE status = 'active' AND leased = 0",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(kind, entity_id, next_poll_at)| Schedule {
                kind: FeedKind::from_i64(kind).expect("feed kind constrained by SQLite"),
                entity_id,
                next_poll_at,
            })
            .collect())
    }

    pub async fn claim_feed(
        &self,
        schedule: Schedule,
        now: i64,
    ) -> Result<Option<ClaimedFeed>, sqlx::Error> {
        let changed = sqlx::query(
            "UPDATE feed SET leased = 1
             WHERE kind = ? AND entity_id = ? AND status = 'active' AND leased = 0
               AND next_poll_at = ? AND next_poll_at <= ?",
        )
        .bind(schedule.kind as i64)
        .bind(schedule.entity_id)
        .bind(schedule.next_poll_at)
        .bind(now)
        .execute(&self.pool)
        .await?
        .rows_affected();
        if changed == 0 {
            return Ok(None);
        }
        let feed = self
            .feed(schedule.kind, schedule.entity_id)
            .await?
            .expect("claimed feed exists");
        let auth = self
            .auth(feed.character_id)
            .await?
            .expect("feed foreign key guarantees auth");
        Ok(Some(ClaimedFeed { feed, auth }))
    }

    pub async fn auth(&self, character_id: i64) -> Result<Option<AuthRow>, sqlx::Error> {
        sqlx::query_as::<_, AuthRow>("SELECT * FROM auth WHERE character_id = ?")
            .bind(character_id)
            .fetch_optional(&self.pool)
            .await
    }

    pub async fn update_access_token(
        &self,
        character_id: i64,
        access_token: &str,
        expires_at: i64,
        token_blob: Option<&[u8]>,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE auth SET access_token = ?, access_expires_at = ?,
               token_blob = COALESCE(?, token_blob) WHERE character_id = ?",
        )
        .bind(access_token)
        .bind(expires_at)
        .bind(token_blob)
        .bind(character_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn mark_needs_reauth(&self, character_id: i64, now: i64) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE feed SET status = 'needs_reauth', leased = 0, next_poll_at = ?, last_poll_at = ?
             WHERE character_id = ? AND status != 'disabled'",
        )
        .bind(now)
        .bind(now)
        .bind(character_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn update_corporation(
        &self,
        claimed: &FeedRow,
        corporation_id: i64,
        now: i64,
    ) -> Result<bool, sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        let previous = sqlx::query_scalar::<_, Option<i64>>(
            "SELECT corporation_id FROM auth WHERE character_id = ?",
        )
        .bind(claimed.character_id)
        .fetch_one(&mut *tx)
        .await?;
        let changed = previous != Some(corporation_id);
        sqlx::query(
            "UPDATE auth SET corporation_id = ?, corporation_resolved_at = ? WHERE character_id = ?",
        )
        .bind(corporation_id)
        .bind(now)
        .bind(claimed.character_id)
        .execute(&mut *tx)
        .await?;
        if changed {
            sqlx::query(
                "UPDATE feed SET entity_id = ?, etag = NULL, last_modified = NULL, highest_seen_id = 0
                 WHERE kind = 2 AND entity_id = ? AND character_id = ?",
            )
            .bind(corporation_id)
            .bind(claimed.entity_id)
            .bind(claimed.character_id)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(changed)
    }

    pub async fn complete_success(&self, success: &PollSuccess) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE feed SET next_poll_at = ?, highest_seen_id = ?, failures = 0,
               status = 'active', last_new_kills = ?, last_poll_at = ?, etag = ?,
               last_modified = ?, leased = 0
             WHERE kind = ? AND entity_id = ? AND status = 'active' AND leased = 1",
        )
        .bind(success.next_poll_at)
        .bind(success.highest_seen_id)
        .bind(success.last_new_kills)
        .bind(success.polled_at)
        .bind(&success.etag)
        .bind(&success.last_modified)
        .bind(success.kind as i64)
        .bind(success.entity_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn complete_failure(
        &self,
        kind: FeedKind,
        entity_id: i64,
        next_poll_at: i64,
        failures: i64,
        status: &str,
        now: i64,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE feed SET next_poll_at = ?, failures = ?, status = ?, last_new_kills = 0,
               last_poll_at = ?, leased = 0
             WHERE kind = ? AND entity_id = ? AND status = 'active' AND leased = 1",
        )
        .bind(next_poll_at)
        .bind(failures)
        .bind(status)
        .bind(now)
        .bind(kind as i64)
        .bind(entity_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn force_due(
        &self,
        kind: FeedKind,
        entity_id: i64,
        now: i64,
    ) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE feed SET next_poll_at = ? WHERE kind = ? AND entity_id = ?")
            .bind(now)
            .bind(kind as i64)
            .bind(entity_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn set_status(
        &self,
        kind: FeedKind,
        entity_id: i64,
        status: &str,
    ) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE feed SET status = ? WHERE kind = ? AND entity_id = ?")
            .bind(status)
            .bind(kind as i64)
            .bind(entity_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}
