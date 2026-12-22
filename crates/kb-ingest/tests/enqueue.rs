use kb_core::ids::Hash20;
use kb_ingest::db::{Database, EnqueueError, EnqueueOutcome, Source};
use sqlx::SqlitePool;
use sqlx::sqlite::SqliteConnectOptions;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

type Row = (
    i64,
    i64,
    i64,
    Vec<u8>,
    i64,
    i64,
    Option<String>,
    i64,
    i64,
    i64,
);

const ROWS: &str = "SELECT id, lane, not_before_ms, hash, attempts, source, principal,
    enqueued_at_ms, lease_until_ms, claim FROM queue ORDER BY id";
const INDEXES: &str = "SELECT name, sql FROM sqlite_schema
    WHERE type = 'index' AND tbl_name = 'queue' ORDER BY name";
const TABLE: &str = "SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = 'queue'";
const COLUMNS: &str =
    "SELECT name, type, \"notnull\", dflt_value, pk FROM pragma_table_info('queue') ORDER BY cid";

type Column = (String, String, i64, Option<String>, i64);

fn hash(byte: u8) -> Hash20 {
    Hash20([byte; 20])
}

fn db_path(temp: &TempDir) -> PathBuf {
    temp.path().join("ingest.sqlite3")
}

async fn raw_pool(path: &Path) -> SqlitePool {
    SqlitePool::connect_with(
        SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true),
    )
    .await
    .unwrap()
}

/// Everything after the table name, so a rename does not matter.
fn definition(sql: &str) -> &str {
    &sql[sql.find('(').unwrap()..]
}

#[tokio::test]
async fn migration_from_version_two_preserves_queue_and_admits_war_source() {
    let temp = tempfile::tempdir().unwrap();
    let path = db_path(&temp);
    let pool = raw_pool(&path).await;
    let migrator = sqlx::migrate!("./migrations");
    migrator.run_to(2, &pool).await.unwrap();
    for source in 1_i64..=7 {
        sqlx::query("INSERT INTO queue VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
            .bind(source * 10)
            .bind(source % 4)
            .bind(1_000 + source)
            .bind(vec![source as u8; 20])
            .bind(source - 1)
            .bind(source)
            .bind((source % 2 == 0).then(|| format!("principal-{source}")))
            .bind(2_000 + source)
            .bind(3_000 + source)
            .bind(4_000 + source)
            .execute(&pool)
            .await
            .unwrap();
    }
    sqlx::query("INSERT INTO failed (id, reason, at, attempts) VALUES (99, 2, 5, 3)")
        .execute(&pool)
        .await
        .unwrap();
    let rows: Vec<Row> = sqlx::query_as(ROWS).fetch_all(&pool).await.unwrap();
    let indexes: Vec<(String, String)> = sqlx::query_as(INDEXES).fetch_all(&pool).await.unwrap();
    let columns: Vec<Column> = sqlx::query_as(COLUMNS).fetch_all(&pool).await.unwrap();
    let table: String = sqlx::query_scalar(TABLE).fetch_one(&pool).await.unwrap();
    assert_eq!(rows.len(), 7);
    assert_eq!(
        indexes
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["queue_due", "queue_enqueued", "queue_lease"]
    );

    // Compare before Database::open, which deliberately clears leases.
    migrator.run(&pool).await.unwrap();
    let new_rows: Vec<Row> = sqlx::query_as(ROWS).fetch_all(&pool).await.unwrap();
    let new_indexes: Vec<(String, String)> =
        sqlx::query_as(INDEXES).fetch_all(&pool).await.unwrap();
    let new_columns: Vec<Column> = sqlx::query_as(COLUMNS).fetch_all(&pool).await.unwrap();
    let new_table: String = sqlx::query_scalar(TABLE).fetch_one(&pool).await.unwrap();
    assert_eq!(new_rows, rows);
    assert_eq!(new_indexes, indexes);
    assert_eq!(new_columns, columns);
    assert_eq!(
        definition(&new_table),
        definition(&table).replace("source BETWEEN 1 AND 7", "source BETWEEN 1 AND 8")
    );
    for source in [0_i64, 9] {
        assert!(
            sqlx::query(
                "INSERT INTO queue (id, lane, not_before_ms, hash, source, enqueued_at_ms)
                 VALUES (500, 0, 0, zeroblob(20), ?, 0)",
            )
            .bind(source)
            .execute(&pool)
            .await
            .is_err()
        );
    }
    pool.close().await;

    let db = Database::open(&path, 100).await.unwrap();
    assert_eq!(db.depth().await.unwrap(), 7);
    assert_eq!(db.failed_status(99).await.unwrap().unwrap().attempts, 3);
    assert_eq!(
        db.enqueue(80, hash(8), Source::WarKillmails, None, 0)
            .await
            .unwrap(),
        EnqueueOutcome::Queued
    );
    db.close().await;
}

#[tokio::test]
async fn fresh_war_killmail_is_queued_in_lane_zero_then_pending() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(&db_path(&temp), 100).await.unwrap();
    assert_eq!(
        db.enqueue(1, hash(1), Source::WarKillmails, None, 7)
            .await
            .unwrap(),
        EnqueueOutcome::Queued
    );
    let item = db.queue_item(1).await.unwrap().unwrap();
    assert_eq!((item.source, item.lane), (8, 0));
    assert_eq!(
        db.enqueue(1, hash(1), Source::WarKillmails, None, 8)
            .await
            .unwrap(),
        EnqueueOutcome::Pending
    );
    assert_eq!(db.queue_item(1).await.unwrap().unwrap().enqueued_at_ms, 7);
    assert_eq!(db.depth().await.unwrap(), 1);
    assert_eq!(db.lane_stats(8).await.unwrap()[0].depth, 1);
    db.close().await;
}

#[tokio::test]
async fn non_id_conflict_rolls_back_the_whole_batch() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(&db_path(&temp), 100).await.unwrap();
    sqlx::query("CREATE UNIQUE INDEX test_unique_hash ON queue (hash)")
        .execute(db.pool())
        .await
        .unwrap();
    sqlx::query("INSERT INTO failed (id, reason, at, attempts) VALUES (1, 2, 5, 3)")
        .execute(db.pool())
        .await
        .unwrap();
    let error = db
        .enqueue_batch(&[(1, hash(1)), (2, hash(1))], Source::R2z2, None, 0)
        .await
        .unwrap_err();
    let EnqueueError::Database(error) = error else {
        panic!("expected a database error, got {error:?}");
    };
    assert!(error.as_database_error().unwrap().is_unique_violation());
    assert!(db.queue_item(1).await.unwrap().is_none());
    assert!(db.queue_item(2).await.unwrap().is_none());
    assert!(db.failed_status(1).await.unwrap().is_some());
    assert_eq!(db.depth().await.unwrap(), 0);

    // The connection and write lock are usable again.
    assert_eq!(
        db.enqueue_batch(&[(1, hash(1)), (2, hash(2))], Source::R2z2, None, 0)
            .await
            .unwrap(),
        [EnqueueOutcome::Queued; 2]
    );
    assert!(db.failed_status(1).await.unwrap().is_none());
    assert_eq!(db.depth().await.unwrap(), 2);
    db.close().await;
}

#[tokio::test]
async fn full_queue_still_reports_full_and_rolls_back() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(&db_path(&temp), 1).await.unwrap();
    assert!(matches!(
        db.enqueue_batch(&[(1, hash(1)), (2, hash(2))], Source::R2z2, None, 0)
            .await,
        Err(EnqueueError::Full)
    ));
    assert_eq!(db.depth().await.unwrap(), 0);
    assert!(db.queue_item(1).await.unwrap().is_none());
    db.close().await;
}
