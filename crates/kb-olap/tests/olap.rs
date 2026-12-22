use kb_core::{
    dims::Dims,
    extract::ExtractorRegistry,
    ids::Hash20,
    store::{
        Event, EventWriter, FormatInfo, FormatOrigin, FormatRegistry, JournalRecord, JournalWriter,
        LocalStore, Manifest, PackBuilder, ReaderOpts, Record, StorePaths,
    },
};
use kb_olap::{
    config::Config,
    etl::{Etl, OpenedStore},
    rows,
    schema::apply_schema,
    sql::Table,
};
use std::{sync::Arc, time::Duration};
use tempfile::TempDir;

fn format() -> FormatInfo {
    FormatInfo::new(
        1,
        "esi-killmail",
        Some("2020-01-01".into()),
        FormatOrigin::Esi,
    )
}

fn store_fixture() -> (TempDir, OpenedStore, Vec<Record>) {
    store_fixture_with_count(10)
}

fn store_fixture_with_count(count: u32) -> (TempDir, OpenedStore, Vec<Record>) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("store");
    let paths = StorePaths::new(&root);
    paths.ensure().unwrap();
    let mut manifest = Manifest::new(vec![format()]);
    FormatRegistry::new(manifest.formats.clone())
        .unwrap()
        .commit(&paths.formats())
        .unwrap();
    let generator = kb_testkit::Generator::new(42);
    let records: Vec<_> = (1..=count)
        .map(|id| {
            let generated = generator.kill(id);
            Record::new(
                id,
                Hash20::from_hex(&generated.hash).unwrap(),
                1,
                generated.body,
            )
        })
        .collect();
    let split = (count / 2) as usize;
    let built = PackBuilder::new(0, 1)
        .with_zstd_level(1)
        .merge(None, records[..split].iter().cloned(), &paths.packs)
        .unwrap();
    manifest.packs.push(built.meta.clone());
    let journal_values: Vec<_> = records[split..]
        .iter()
        .enumerate()
        .map(|(index, record)| JournalRecord {
            seq: index as u64 + split as u64 + 1,
            flags: 0,
            record: record.clone(),
        })
        .collect();
    let mut journal = JournalWriter::create(&paths.journal, split as u64 + 1, 0).unwrap();
    journal.append_group(&journal_values, 0, true).unwrap();
    let mut events = EventWriter::create(&paths.events, 1).unwrap();
    let event_values: Vec<_> = (1..=split as u64)
        .map(|seq| Event::pack_ref(seq, 0, 1))
        .chain(
            journal_values
                .iter()
                .map(|value| Event::record(value.seq, &value.record)),
        )
        .collect();
    events.append_group(&event_values, true).unwrap();
    manifest.high_seq = u64::from(count);
    manifest.sealed_seq = split as u64;
    manifest.journals.push(journal.meta(false, false).unwrap());
    manifest.events.push(events.meta(false).unwrap());
    manifest.commit(&root).unwrap();
    let local = Arc::new(
        LocalStore::open(
            &root,
            ReaderOpts {
                block_cache_bytes: 16 * 1024 * 1024,
                manifest_poll: Duration::from_millis(1),
                journal_poll: Duration::from_millis(1),
            },
            2,
            64,
        )
        .unwrap(),
    );
    (
        temp,
        OpenedStore {
            view: local.clone(),
            local: Some(local),
        },
        records,
    )
}

fn config(temp: &TempDir, root: &std::path::Path) -> Config {
    let mut config = Config::default();
    config.data_dir = temp.path().join("data");
    config.store_view = format!("file:{}", root.display());
    config.batch_ms = 1;
    config.rebuild_grace_secs = 0;
    config
}

fn test_client() -> Option<clickhouse::Client> {
    let url = std::env::var("KB_TEST_CLICKHOUSE_URL").ok()?;
    Some(
        clickhouse::Client::default()
            .with_url(url)
            .with_user(
                std::env::var("KB_TEST_CLICKHOUSE_USER").unwrap_or_else(|_| "default".into()),
            )
            .with_password(std::env::var("KB_TEST_CLICKHOUSE_PASSWORD").unwrap_or_default()),
    )
}

async fn reset(client: &clickhouse::Client) {
    for dictionary in ["system_names", "type_names"] {
        client
            .query_raw(&format!("DROP DICTIONARY IF EXISTS kb.{dictionary}"))
            .execute()
            .await
            .unwrap();
    }
    for table in [
        "kills_next",
        "attackers_next",
        "items_next",
        "kills",
        "attackers",
        "items",
        "dim_system",
        "dim_constellation",
        "dim_region",
        "dim_type",
        "dim_group",
        "dim_category",
    ] {
        client
            .query_raw(&format!("DROP TABLE IF EXISTS kb.{table}"))
            .execute()
            .await
            .unwrap();
    }
    apply_schema(client).await.unwrap();
}

static CH_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn counts(etl: &Etl) -> (u64, u64, u64) {
    (
        etl.count(&etl.tables.kills).await.unwrap(),
        etl.count(&etl.tables.attackers).await.unwrap(),
        etl.count(&etl.tables.items).await.unwrap(),
    )
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct SeqRow {
    seq: u64,
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct NameRow {
    name: String,
}

#[tokio::test]
async fn generated_counts_replay_crash_and_rebuild() {
    let Some(client) = test_client() else {
        eprintln!("KB_TEST_CLICKHOUSE_URL is unset; skipping ClickHouse integration test");
        return;
    };
    let _guard = CH_TEST_LOCK.lock().await;
    reset(&client).await;
    let (temp, store, records) = store_fixture();
    let root = temp.path().join("store");
    let config = config(&temp, &root);
    let etl = Etl::new(config, store, client, Arc::new(Dims::default())).unwrap();
    let registry = ExtractorRegistry::new();
    let expected = records.iter().fold(
        (0_u64, 0_u64, 0_u64),
        |(kills, attackers, items), record| {
            let extracted =
                rows::extract_record(record, &format(), &registry, &Dims::default(), 0, true)
                    .unwrap();
            (
                kills + 1,
                attackers + extracted.attackers.len() as u64,
                items + extracted.items.len() as u64,
            )
        },
    );

    let s0 = etl.bulk(&etl.tables).await.unwrap();
    assert_eq!(s0, 10);
    assert_eq!(etl.follow_from(s0, &etl.tables).await.unwrap(), 10);
    assert_eq!(counts(&etl).await, expected);

    let cursor = etl.follow_from(0, &etl.tables).await.unwrap();
    assert_eq!(cursor, 10);
    assert_eq!(
        counts(&etl).await,
        expected,
        "replaying events must insert zero rows"
    );

    for table in ["kills", "attackers", "items"] {
        etl.client
            .query_raw(&format!("TRUNCATE TABLE kb.{table}"))
            .execute()
            .await
            .unwrap();
    }
    etl.follow_once(0, &etl.tables, Some(Table::Attackers))
        .await
        .unwrap_err();
    assert_eq!(etl.count("kb.kills").await.unwrap(), 0);
    assert_eq!(etl.count("kb.attackers").await.unwrap(), expected.1);
    assert_eq!(etl.follow_from(0, &etl.tables).await.unwrap(), 10);
    assert_eq!(
        counts(&etl).await,
        expected,
        "crash between attackers and kills must replay exactly"
    );

    etl.rebuild().await.unwrap();
    assert_eq!(counts(&etl).await, expected);

    let mut dims = Dims::new(1);
    dims.systems
        .insert(30_000_000, (1, 2, "Test System".into()));
    dims.types.insert(42, (3, "Test Type".into()));
    kb_olap::dims::load_dims(&etl.client, &dims).await.unwrap();
    let system = etl
        .client
        .query_raw("SELECT dictGet('kb.system_names', 'name', toUInt64(30000000)) AS name")
        .fetch_one::<NameRow>()
        .await
        .unwrap();
    let ship = etl
        .client
        .query_raw("SELECT dictGet('kb.type_names', 'name', toUInt64(42)) AS name")
        .fetch_one::<NameRow>()
        .await
        .unwrap();
    assert_eq!(system.name, "Test System");
    assert_eq!(ship.name, "Test Type");
}

#[tokio::test]
async fn large_month_anti_join_crosses_chunk_and_form_limits() {
    let Some(client) = test_client() else {
        eprintln!("KB_TEST_CLICKHOUSE_URL is unset; skipping ClickHouse integration test");
        return;
    };
    let _guard = CH_TEST_LOCK.lock().await;
    reset(&client).await;
    let (temp, store, records) = store_fixture_with_count(3_000);
    let root = temp.path().join("store");
    let chunk = store
        .view
        .pack_chunk(0, None, 16 * 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(chunk.records.len(), records.len());
    let etl = Etl::new(
        config(&temp, &root),
        store,
        client,
        Arc::new(Dims::default()),
    )
    .unwrap();
    assert_eq!(etl.bulk(&etl.tables).await.unwrap(), 3_000);
    assert_eq!(etl.count("kb.kills").await.unwrap(), records.len() as u64);
    assert_eq!(etl.follow_from(0, &etl.tables).await.unwrap(), 3_000);
    assert_eq!(etl.count("kb.kills").await.unwrap(), records.len() as u64);
}

#[tokio::test]
async fn replay_ids_is_idempotent_and_does_not_move_cursor() {
    let Some(client) = test_client() else {
        eprintln!("KB_TEST_CLICKHOUSE_URL is unset; skipping ClickHouse integration test");
        return;
    };
    let _guard = CH_TEST_LOCK.lock().await;
    reset(&client).await;
    let (temp, store, records) = store_fixture();
    let root = temp.path().join("store");
    let config = config(&temp, &root);
    let etl = Etl::new(config, store, client, Arc::new(Dims::default())).unwrap();

    // Simulate a high live cursor before replay. No replay ID is allowed to
    // raise it, and replayed rows themselves remain at seq=0.
    etl.client
        .query_raw("INSERT INTO kb.kills (killmail_id, killmail_time, victim_ship_type_id, seq) VALUES (4294967295, '1970-01-01 00:00:00', 0, 50000000000)")
        .execute()
        .await
        .unwrap();
    let cursor_before = etl.cursor(&etl.tables).await.unwrap();
    assert_eq!(cursor_before, 50_000_000_000);
    let dry = etl.replay_ids(&[1, 2, 1], true).await.unwrap();
    assert_eq!(dry.requested, 3);
    assert_eq!(dry.duplicate_ids, 1);
    assert_eq!(dry.found_raw, 2);
    assert_eq!(dry.extracted, 2);
    assert_eq!(dry.would_insert_kills, 2);
    assert_eq!(
        etl.count("kb.kills").await.unwrap(),
        1,
        "dry run must not insert"
    );

    let ids: Vec<u32> = records.iter().map(|record| record.id.0).collect();
    let stats = etl.replay_ids(&ids, false).await.unwrap();
    assert_eq!(
        etl.cursor(&etl.tables).await.unwrap(),
        cursor_before,
        "replay must not turn killmail IDs into a high event cursor"
    );
    assert_eq!(stats.found_raw, 10);
    assert_eq!(stats.extract_failed, 0);
    assert_eq!(stats.inserted_kills, 10);
    let first_counts = counts(&etl).await;
    let stats = etl.replay_ids(&ids, false).await.unwrap();
    assert_eq!(stats.already_present, 10);
    assert_eq!(stats.inserted_kills, 0);
    assert_eq!(stats.inserted_attackers, 0);
    assert_eq!(stats.inserted_items, 0);
    assert_eq!(
        counts(&etl).await,
        first_counts,
        "replay must be idempotent"
    );
    assert_eq!(etl.cursor(&etl.tables).await.unwrap(), cursor_before);
    let seqs = etl
        .client
        .query_raw("SELECT DISTINCT seq FROM kb.kills WHERE killmail_id != 4294967295")
        .fetch_all::<SeqRow>()
        .await
        .unwrap();
    assert_eq!(seqs.len(), 1);
    assert_eq!(seqs[0].seq, 0);

    let missing = etl.replay_ids(&[999999], false).await.unwrap();
    assert_eq!(missing.missing_raw, 1);
}
