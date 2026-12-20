use axum::{
    body::to_bytes,
    http::{Request, StatusCode},
};
use bytes::Bytes;
use kb_core::{
    dims::Dims,
    extract::{Extracted, ExtractorRegistry},
    http::Listeners,
    ids::Hash20,
    store::{
        Event, EventWriter, FormatInfo, FormatOrigin, FormatRegistry, JournalRecord, JournalWriter,
        LocalStore, Manifest, PackBuilder, Record, StorePaths, StoreView,
    },
    summary::KillmailSummary,
};
use kb_index::{
    Analytics,
    config::Config,
    day_index::DayIndex,
    etl::Etl,
    schema,
    search::{Role, SearchOrder, SearchParams, execute},
};
use rand::{Rng, SeedableRng, rngs::StdRng};
use serde_json::Value;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tantivy::ReloadPolicy;
use tempfile::TempDir;
use tower::ServiceExt;

fn format() -> FormatInfo {
    FormatInfo::new(
        1,
        "esi-killmail",
        Some("2020-01-01".into()),
        FormatOrigin::Esi,
    )
}

fn record(id: u32, body: Vec<u8>) -> Record {
    let generator = kb_testkit::Generator::new(42);
    Record::new(
        id,
        Hash20::from_hex(&generator.hash(id)).unwrap(),
        1,
        Bytes::from(body),
    )
}

fn store_with_records(records: Vec<Record>) -> (TempDir, Arc<dyn StoreView>) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("store");
    let paths = StorePaths::new(&root);
    paths.ensure().unwrap();
    let mut manifest = Manifest::new(vec![format()]);
    FormatRegistry::new(manifest.formats.clone())
        .unwrap()
        .commit(&paths.formats())
        .unwrap();
    let mut journal = JournalWriter::create(&paths.journal, 1, 0).unwrap();
    let mut events = EventWriter::create(&paths.events, 1).unwrap();
    let values: Vec<_> = records
        .into_iter()
        .enumerate()
        .map(|(index, record)| JournalRecord {
            seq: index as u64 + 1,
            flags: 0,
            record,
        })
        .collect();
    journal.append_group(&values, 0, true).unwrap();
    let event_values: Vec<_> = values
        .iter()
        .map(|value| Event::record(value.seq, &value.record))
        .collect();
    events.append_group(&event_values, true).unwrap();
    manifest.high_seq = values.len() as u64;
    manifest.journals.push(journal.meta(false, false).unwrap());
    manifest.events.push(events.meta(false).unwrap());
    manifest.commit(&root).unwrap();
    let store = LocalStore::open(
        &root,
        kb_core::store::ReaderOpts {
            block_cache_bytes: 16 * 1024 * 1024,
            manifest_poll: Duration::from_millis(1),
            journal_poll: Duration::from_millis(1),
        },
        2,
        64,
    )
    .unwrap();
    (temp, Arc::new(store))
}

fn config(temp: &TempDir, store_root: &std::path::Path) -> Config {
    let mut config = Config::default();
    config.data_dir = temp.path().join("data");
    config.store_view = format!("file:{}", store_root.display());
    config.listen = Listeners(vec!["unix:/tmp/kb-index-test.sock".parse().unwrap()]);
    config.writer_heap_bytes = 64 * 1024 * 1024;
    config.rebuild_heap_bytes = 64 * 1024 * 1024;
    config.writer_threads = 1;
    config.rebuild_threads = 2;
    config.commit_every_ms = 1;
    config.commit_every_docs = 100;
    config.clickhouse_url = String::new();
    config
}

fn generated(id: u32) -> (Record, Extracted) {
    let record = record(id, kb_testkit::Generator::new(42).body(id));
    let extracted = ExtractorRegistry::new()
        .extract(&format(), &record.body, &Dims::default())
        .unwrap();
    (record, extracted)
}

fn role_matches(
    victim: Option<u64>,
    attackers: impl Iterator<Item = Option<u64>>,
    values: &[u64],
    role: Role,
) -> bool {
    if values.is_empty() {
        return true;
    }
    match role {
        Role::Any => {
            victim.is_some_and(|id| values.contains(&id))
                || attackers.flatten().any(|id| values.contains(&id))
        }
        Role::Victim => victim.is_some_and(|id| values.contains(&id)),
        Role::Attacker => attackers.flatten().any(|id| values.contains(&id)),
    }
}

fn brute_matches(extracted: &Extracted, params: &SearchParams) -> bool {
    let victim = &extracted.victim;
    let attackers = extracted.attackers.iter();
    role_matches(
        victim.character,
        attackers.map(|a| a.character),
        &params.character,
        params.role,
    ) && role_matches(
        victim.corporation,
        extracted.attackers.iter().map(|a| a.corporation),
        &params.corporation,
        params.role,
    ) && role_matches(
        victim.alliance,
        extracted.attackers.iter().map(|a| a.alliance),
        &params.alliance,
        params.role,
    ) && role_matches(
        victim.faction,
        extracted.attackers.iter().map(|a| a.faction),
        &params.faction,
        params.role,
    ) && role_matches(
        Some(victim.ship_type),
        extracted.attackers.iter().map(|a| a.ship_type),
        &params.ship_type,
        params.role,
    ) && (params.weapon_type.is_empty()
        || extracted
            .attackers
            .iter()
            .filter_map(|a| a.weapon_type)
            .any(|id| params.weapon_type.contains(&id)))
        && (params.ship_group.is_empty()
            || params.ship_group.contains(&u64::from(victim.ship_group)))
        && (params.system.is_empty() || params.system.contains(&extracted.system))
        && (params.constellation.is_empty()
            || params
                .constellation
                .contains(&u64::from(extracted.constellation)))
        && (params.region.is_empty() || params.region.contains(&u64::from(extracted.region)))
        && (params.war.is_empty() || extracted.war.is_some_and(|id| params.war.contains(&id)))
        && params.from.is_none_or(|from| extracted.time >= from)
        && params.to.is_none_or(|to| extracted.time < to)
}

fn brute_ids(expected: &[Extracted], params: &SearchParams) -> Vec<u64> {
    let mut ids: Vec<_> = expected
        .iter()
        .filter(|kill| brute_matches(kill, params))
        .map(|kill| kill.id)
        .collect();
    ids.sort_unstable();
    match params.order {
        SearchOrder::Asc => {
            if let Some(after) = params.after_id {
                ids.retain(|id| *id > after);
            }
        }
        SearchOrder::Desc => {
            ids.reverse();
            if let Some(before) = params.before_id {
                ids.retain(|id| *id < before);
            }
        }
    }
    ids
}

#[test]
fn property_corpus_matches_brute_force_and_pages_without_duplicates() {
    let temp = tempfile::tempdir().unwrap();
    let (index, fields) = schema::create_in_dir(temp.path()).unwrap();
    let mut writer = index.writer_with_num_threads(1, 128 * 1024 * 1024).unwrap();
    let mut days = DayIndex::default();
    let mut expected = Vec::with_capacity(20_000);
    for id in 1..=20_000 {
        let (record, extracted) = generated(id);
        days.widen(id, extracted.time);
        writer
            .add_document(schema::document(
                &extracted,
                &record.hash,
                record.fmt,
                42.0,
                &fields,
            ))
            .unwrap();
        expected.push(extracted);
        if id % 2_000 == 0 {
            writer.commit().unwrap();
        }
    }
    writer.commit().unwrap();
    drop(writer);
    let reader = index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()
        .unwrap();
    reader.reload().unwrap();
    let searcher = reader.searcher();
    let mut rng = StdRng::seed_from_u64(0x5eed);
    for case in 0..40 {
        let base = &expected[rng.random_range(0..expected.len())];
        let mut params = SearchParams {
            role: match rng.random_range(0..3) {
                0 => Role::Any,
                1 => Role::Victim,
                _ => Role::Attacker,
            },
            order: if rng.random_bool(0.5) {
                SearchOrder::Asc
            } else {
                SearchOrder::Desc
            },
            limit: rng.random_range(1..40),
            ..Default::default()
        };
        match rng.random_range(0..8) {
            0 => {
                let id = match params.role {
                    Role::Victim => base.victim.character,
                    Role::Attacker => base.attackers.first().and_then(|a| a.character),
                    Role::Any => base
                        .victim
                        .character
                        .or_else(|| base.attackers.first().and_then(|a| a.character)),
                };
                if let Some(id) = id {
                    params.character = vec![id];
                } else {
                    params.system = vec![base.system];
                }
            }
            1 => {
                params.corporation = vec![base.victim.corporation.unwrap_or(1)];
                params.role = Role::Victim;
            }
            2 => {
                params.ship_type = vec![base.victim.ship_type];
                params.role = Role::Victim;
            }
            3 => {
                params.weapon_type = vec![
                    base.attackers
                        .iter()
                        .find_map(|a| a.weapon_type)
                        .unwrap_or(1),
                ];
            }
            4 => {
                params.ship_group = vec![u64::from(base.victim.ship_group)];
            }
            5 => {
                params.system = vec![base.system];
            }
            6 => {
                params.region = vec![u64::from(base.region)];
            }
            _ => {
                if let Some(war) = base.war {
                    params.war = vec![war];
                } else {
                    params.ship_type = vec![base.victim.ship_type];
                    params.role = Role::Victim;
                }
            }
        }
        if case % 2 == 0 {
            params.from = Some(base.time.saturating_sub(20_000));
            params.to = Some(base.time.saturating_add(20_000));
        }
        let mut seen = std::collections::HashSet::new();
        for _page in 0..12 {
            let expected_ids = brute_ids(&expected, &params);
            let response = execute(&searcher, &fields, &days, &params).unwrap();
            let actual_ids: Vec<_> = response.items.iter().map(|item| item.killmail_id).collect();
            assert_eq!(
                actual_ids,
                expected_ids
                    .iter()
                    .take(params.limit)
                    .copied()
                    .collect::<Vec<_>>(),
                "case {case}"
            );
            assert!(
                actual_ids.iter().all(|id| seen.insert(*id)),
                "duplicate page id in case {case}"
            );
            let expected_next = if expected_ids.len() > params.limit {
                expected_ids.get(params.limit - 1).copied()
            } else {
                None
            };
            assert_eq!(response.next, expected_next, "case {case}");
            let Some(next) = response.next else {
                break;
            };
            match params.order {
                SearchOrder::Desc => params.before_id = Some(next),
                SearchOrder::Asc => params.after_id = Some(next),
            }
        }
    }
}

#[tokio::test]
async fn follow_replay_quarantine_and_drop_resume() {
    let mut records: Vec<_> = (1..=6).map(|id| generated(id).0).collect();
    let mut missing: Value = serde_json::from_slice(&records[0].body).unwrap();
    missing["victim"]
        .as_object_mut()
        .unwrap()
        .remove("ship_type_id");
    records[0].body = Bytes::from(serde_json::to_vec(&missing).unwrap());
    let (temp, store) = store_with_records(records);
    let config = config(&temp, &temp.path().join("store"));
    let etl = Etl::open(config.clone(), store.clone(), Arc::new(Dims::default()))
        .await
        .unwrap();
    etl.bulk().await.unwrap();
    assert_eq!(etl.docs(), 5);
    etl.follow_from(0).await.unwrap();
    etl.follow_from(0).await.unwrap();
    assert_eq!(etl.docs(), 5);
    let quarantine = std::fs::read_to_string(config.data_dir.join("index/quarantine.log")).unwrap();
    assert!(quarantine.contains("1\tmissing_required"));
    drop(etl);

    let records = (0..=105)
        .map(|pack| generated((pack << 16) | 1).0)
        .collect();
    let (temp2, store2) = store_with_records(records);
    let config2 = self::config(&temp2, &temp2.path().join("store"));
    let etl = Etl::open(config2.clone(), store2.clone(), Arc::new(Dims::default()))
        .await
        .unwrap();
    assert!(!etl.bulk_chunk(100).await.unwrap());
    assert_eq!(etl.docs(), 100);
    assert_eq!(etl.payload().unwrap().unwrap().next_pack, 100);
    drop(etl);
    let resumed = Etl::open(config2, store2, Arc::new(Dims::default()))
        .await
        .unwrap();
    resumed.bulk().await.unwrap();
    assert_eq!(resumed.docs(), 106);
    assert_eq!(
        resumed.payload().unwrap().unwrap().phase,
        kb_index::Phase::Follow
    );
}

fn replace_payload(index: &tantivy::Index, payload: &Value) {
    let mut writer: tantivy::IndexWriter<tantivy::schema::TantivyDocument> =
        index.writer_with_num_threads(1, 64 * 1024 * 1024).unwrap();
    let mut commit = writer.prepare_commit().unwrap();
    commit.set_payload(&serde_json::to_string(payload).unwrap());
    commit.commit().unwrap();
}

#[tokio::test]
async fn live_progress_does_not_mark_bulk_complete() {
    let records = (0..=105)
        .map(|pack| generated((pack << 16) | 1).0)
        .collect();
    let (temp, store) = store_with_records(records);
    let config = self::config(&temp, &temp.path().join("store"));
    let etl = Etl::open(config.clone(), store.clone(), Arc::new(Dims::default()))
        .await
        .unwrap();
    assert!(!etl.bulk_chunk(100).await.unwrap());
    etl.follow_from(0).await.unwrap();
    let payload = etl.payload().unwrap().unwrap();
    assert_eq!(payload.phase, kb_index::Phase::Bulk);
    assert_eq!(payload.next_pack, 100);
    let status = etl.status().await.unwrap();
    assert_eq!(status.phase, kb_index::Phase::Bulk);
    assert_eq!(status.next_pack, 100);
    assert_eq!(status.max_pack, 105);
    assert!(!status.bulk_complete);
    assert_eq!(status.docs, 106);
    drop(etl);

    let resumed = Etl::open(config, store, Arc::new(Dims::default()))
        .await
        .unwrap();
    resumed.bulk().await.unwrap();
    assert_eq!(resumed.docs(), 106);
    assert_eq!(resumed.payload().unwrap().unwrap().next_pack, 106);
    assert_eq!(
        resumed.payload().unwrap().unwrap().phase,
        kb_index::Phase::Follow
    );
    let status = resumed.status().await.unwrap();
    assert_eq!(status.phase, kb_index::Phase::Follow);
    assert_eq!(status.next_pack, 106);
    assert_eq!(status.max_pack, 105);
    assert_eq!(status.docs, 106);
    assert!(status.bulk_complete);
}

#[tokio::test]
async fn stale_follow_payload_resumes_bulk_and_restart_is_stable() {
    let records: Vec<_> = (0..=105)
        .map(|pack| generated((pack << 16) | 1).0)
        .collect();
    let (temp, store) = store_with_records(records);
    let config = self::config(&temp, &temp.path().join("store"));
    let etl = Etl::open(config.clone(), store.clone(), Arc::new(Dims::default()))
        .await
        .unwrap();
    assert!(!etl.bulk_chunk(100).await.unwrap());
    assert_eq!(etl.docs(), 100);
    let cursor = etl.payload().unwrap().unwrap().cursor_seq;
    let index = etl.index.clone();
    drop(etl);
    replace_payload(
        &index,
        &serde_json::json!({
            "phase": "follow",
            "next_pack": 100,
            "cursor_seq": cursor,
            "extractor": kb_core::extract::EXTRACTOR_VERSION,
        }),
    );

    let resumed = Etl::open(config.clone(), store.clone(), Arc::new(Dims::default()))
        .await
        .unwrap();
    let status = resumed.status().await.unwrap();
    assert_eq!(status.phase, kb_index::Phase::Bulk);
    assert_eq!(status.next_pack, 100);
    assert_eq!(status.max_pack, 105);
    assert_eq!(status.docs, 100);
    assert!(!status.bulk_complete);

    resumed.bulk().await.unwrap();
    assert_eq!(resumed.docs(), 106);
    let payload = resumed.payload().unwrap().unwrap();
    assert_eq!(payload.phase, kb_index::Phase::Follow);
    assert_eq!(payload.next_pack, 106);
    let status = resumed.status().await.unwrap();
    assert_eq!(status.phase, kb_index::Phase::Follow);
    assert_eq!(status.next_pack, 106);
    assert_eq!(status.max_pack, 105);
    assert!(status.bulk_complete);
    drop(resumed);

    let reopened = Etl::open(config, store, Arc::new(Dims::default()))
        .await
        .unwrap();
    assert!(reopened.bulk_chunk(1).await.unwrap());
    assert_eq!(reopened.docs(), 106);
    assert_eq!(reopened.payload().unwrap().unwrap().next_pack, 106);
    assert_eq!(
        reopened.payload().unwrap().unwrap().phase,
        kb_index::Phase::Follow
    );
}

#[tokio::test]
async fn complete_follow_payload_does_not_repeat_bulk_scan() {
    let records: Vec<_> = (1..=5).map(|id| generated(id).0).collect();
    let (temp, store) = store_with_records(records);
    let config = self::config(&temp, &temp.path().join("store"));
    let etl = Etl::open(config.clone(), store.clone(), Arc::new(Dims::default()))
        .await
        .unwrap();
    etl.bulk().await.unwrap();
    let status = etl.status().await.unwrap();
    assert_eq!(status.phase, kb_index::Phase::Follow);
    assert_eq!(status.next_pack, 1);
    assert_eq!(status.max_pack, 0);
    assert_eq!(status.docs, 5);
    assert!(status.bulk_complete);
    drop(etl);

    let reopened = Etl::open(config, store, Arc::new(Dims::default()))
        .await
        .unwrap();
    assert!(reopened.bulk_chunk(1).await.unwrap());
    assert_eq!(reopened.docs(), 5);
    let status = reopened.status().await.unwrap();
    assert_eq!(status.phase, kb_index::Phase::Follow);
    assert_eq!(status.next_pack, 1);
    assert!(status.bulk_complete);
}

#[tokio::test]
async fn follow_payload_at_zero_dedupes_existing_docs() {
    let records: Vec<_> = (1..=5).map(|id| generated(id).0).collect();
    let (temp, store) = store_with_records(records);
    let config = self::config(&temp, &temp.path().join("store"));
    let etl = Etl::open(config.clone(), store.clone(), Arc::new(Dims::default()))
        .await
        .unwrap();
    etl.bulk().await.unwrap();
    let cursor = etl.payload().unwrap().unwrap().cursor_seq;
    let index = etl.index.clone();
    drop(etl);
    replace_payload(
        &index,
        &serde_json::json!({
            "phase": "follow",
            "next_pack": 0,
            "cursor_seq": cursor,
            "extractor": kb_core::extract::EXTRACTOR_VERSION,
        }),
    );

    let resumed = Etl::open(config, store, Arc::new(Dims::default()))
        .await
        .unwrap();
    assert_eq!(resumed.status().await.unwrap().phase, kb_index::Phase::Bulk);
    assert!(resumed.bulk_chunk(1).await.unwrap());
    assert_eq!(resumed.docs(), 5);
    let payload = resumed.payload().unwrap().unwrap();
    assert_eq!(payload.phase, kb_index::Phase::Follow);
    assert_eq!(payload.next_pack, 1);
}

#[tokio::test]
async fn follow_continues_after_bulk_completion() {
    let (temp, store) = store_with_records(vec![generated(1).0]);
    let paths = StorePaths::new(temp.path().join("store"));
    let config = self::config(&temp, &temp.path().join("store"));
    let etl = Etl::open(config, store, Arc::new(Dims::default()))
        .await
        .unwrap();
    let (shutdown, signal) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(etl.clone().run(async {
        let _ = signal.await;
    }));
    tokio::time::sleep(Duration::from_millis(10)).await;
    let record = generated(2).0;
    let mut journal = JournalWriter::open(
        &paths.journal.join("j-0000000000000001.kjl"),
        0,
        JournalWriter::DEFAULT_ROLL_BYTES,
    )
    .unwrap();
    journal
        .append_group(
            &[JournalRecord {
                seq: 2,
                flags: 0,
                record: record.clone(),
            }],
            0,
            true,
        )
        .unwrap();
    let mut events = EventWriter::open(
        &paths.events.join("e-0000000000000001.kev"),
        EventWriter::DEFAULT_ROLL_BYTES,
    )
    .unwrap();
    events
        .append_group(&[Event::record(2, &record)], true)
        .unwrap();
    for _ in 0..100 {
        if etl.docs() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(etl.docs(), 2);
    shutdown.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn routes_return_summary_json_and_aliases_override_query() {
    let records: Vec<_> = (1..=5).map(|id| generated(id).0).collect();
    let victim_character = ExtractorRegistry::new()
        .extract(&format(), &records[0].body, &Dims::default())
        .unwrap()
        .victim
        .character
        .unwrap();
    let (temp, store) = store_with_records(records);
    let config = config(&temp, &temp.path().join("store"));
    let etl = Etl::open(config, store, Arc::new(Dims::default()))
        .await
        .unwrap();
    etl.bulk().await.unwrap();
    let app = kb_index::router(etl, 200);
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/search/status")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let status: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(status["docs"], 5);
    assert_eq!(status["phase"], "follow");
    assert_eq!(status["next_pack"], 1);
    assert_eq!(status["max_pack"], 0);
    assert_eq!(status["bulk_complete"], true);
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/search/killmails?limit=2")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["cache-control"], "public, max-age=15");
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(body["items"].as_array().unwrap().len(), 2);
    assert!(body["next"].is_number());
    let first: KillmailSummary = serde_json::from_value(body["items"][0].clone()).unwrap();
    assert_eq!(first.killmail_hash.len(), 40);
    assert_eq!(
        first.killmail_hash,
        kb_testkit::Generator::new(42).hash(first.killmail_id as u32)
    );
    let uri = format!(
        "/v1/characters/{victim_character}/killmails?character=999999&role=victim&limit=50"
    );
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(uri)
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert!(
        body["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item["victim"]["character_id"] == victim_character
                || item["final_blow"]["character_id"] == victim_character)
    );
    let list = (0..51)
        .map(|id| id.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let response = app
        .oneshot(
            Request::builder()
                .uri(format!("/v1/search/killmails?character={list}"))
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn evekill_list_filters_apply_to_compat_route() {
    let pairs: Vec<_> = (1..=5).map(generated).collect();
    let first = &pairs[0].1;
    let character = first.victim.character.unwrap();
    let ship_type = first.victim.ship_type;
    let system = first.system;
    let item_type = first.items[0].item_type.unwrap();
    let records = pairs.iter().map(|(record, _)| record.clone()).collect();
    let (temp, store) = store_with_records(records);
    let etl = Etl::open(
        config(&temp, &temp.path().join("store")),
        store,
        Arc::new(Dims::default()),
    )
    .await
    .unwrap();
    etl.bulk().await.unwrap();
    let app = kb_index::router(etl, 200);
    let base_query =
        format!("character={character}&ship_type={ship_type}&system={system}&limit=50");
    let query = format!("{base_query}&item_type={item_type}");
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/killmails?{query}"))
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert!(!body["data"].as_array().unwrap().is_empty());
    let response = app
        .oneshot(
            Request::builder()
                .uri(format!("/api/killmails?{base_query}&item_type=999999"))
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert!(body["data"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn packref_replay_is_idempotent() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("store");
    let paths = StorePaths::new(&root);
    paths.ensure().unwrap();
    let mut manifest = Manifest::new(vec![format()]);
    FormatRegistry::new(manifest.formats.clone())
        .unwrap()
        .commit(&paths.formats())
        .unwrap();
    let records: Vec<_> = (1..=5).map(|id| generated(id).0).collect();
    let built = PackBuilder::new(0, 1)
        .with_zstd_level(1)
        .merge(None, records, &paths.packs)
        .unwrap();
    manifest.packs.push(built.meta.clone());
    let mut events = EventWriter::create(&paths.events, 1).unwrap();
    events
        .append_group(&[Event::pack_ref(1, 0, 1)], true)
        .unwrap();
    manifest.high_seq = 1;
    manifest.sealed_seq = 1;
    manifest.events.push(events.meta(false).unwrap());
    manifest.commit(&root).unwrap();
    let store =
        Arc::new(LocalStore::open(&root, kb_core::store::ReaderOpts::default(), 2, 64).unwrap());
    let config = config(&temp, &root);
    let etl = Etl::open(config, store, Arc::new(Dims::default()))
        .await
        .unwrap();
    etl.bulk().await.unwrap();
    assert_eq!(etl.docs(), 5);
    etl.follow_from(0).await.unwrap();
    etl.follow_from(0).await.unwrap();
    assert_eq!(etl.docs(), 5);
}

#[tokio::test]
async fn compatibility_cors_covers_lists_and_preflight() {
    let (temp, store) = store_with_records(Vec::new());
    let etl = Etl::open(
        config(&temp, &temp.path().join("store")),
        store,
        Arc::new(Dims::default()),
    )
    .await
    .unwrap();
    let (analytics, _) = mock_clickhouse(empty_clickhouse_body).await;
    let app = kb_index::server::router_with_analytics(etl, 100, Some(analytics));

    for path in ["/api/killmails?limit=1", "/api/topk", "/api/top10"] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(path)
                    .header("Origin", "https://killboard.pages.dev")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        assert_eq!(
            response
                .headers()
                .get("access-control-allow-origin")
                .unwrap(),
            "*",
            "{path}"
        );
        assert_eq!(
            response
                .headers()
                .get("access-control-expose-headers")
                .unwrap(),
            "*",
            "{path}"
        );
    }

    let preflight = app
        .clone()
        .oneshot(
            Request::builder()
                .method("OPTIONS")
                .uri("/api/killmails/search")
                .header("Origin", "https://killboard.pages.dev")
                .header("Access-Control-Request-Method", "POST")
                .header("Access-Control-Request-Headers", "content-type")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(preflight.status().is_success(), "{:?}", preflight.headers());
    assert_eq!(
        preflight
            .headers()
            .get("access-control-allow-origin")
            .unwrap(),
        "*"
    );
    assert_eq!(
        preflight
            .headers()
            .get("access-control-allow-methods")
            .unwrap(),
        "*"
    );
    assert_eq!(
        preflight
            .headers()
            .get("access-control-allow-headers")
            .unwrap(),
        "content-type"
    );

    let custom = app
        .clone()
        .oneshot(
            Request::builder()
                .method("OPTIONS")
                .uri("/api/killmails/search")
                .header("Origin", "https://another.example")
                .header("Access-Control-Request-Method", "PATCH")
                .header(
                    "Access-Control-Request-Headers",
                    "x-killboard-test,x-custom",
                )
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(custom.status().is_success());
    assert_eq!(
        custom.headers().get("access-control-allow-origin").unwrap(),
        "*"
    );
    assert_eq!(
        custom
            .headers()
            .get("access-control-allow-methods")
            .unwrap(),
        "*"
    );
    assert_eq!(
        custom
            .headers()
            .get("access-control-allow-headers")
            .unwrap(),
        "x-killboard-test,x-custom"
    );
}

async fn mock_clickhouse(
    handler: impl Fn(&str) -> String + Send + Sync + 'static,
) -> (Arc<Analytics>, Arc<Mutex<Vec<String>>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&bodies);
    let handler = Arc::new(handler);
    let app = axum::Router::new().fallback(move |request: axum::extract::Request| {
        let bodies = Arc::clone(&captured);
        let handler = Arc::clone(&handler);
        async move {
            let body = to_bytes(request.into_body(), 16 * 1024 * 1024)
                .await
                .unwrap();
            let sql = String::from_utf8_lossy(&body).into_owned();
            bodies.lock().unwrap().push(sql.clone());
            axum::response::Response::builder()
                .status(StatusCode::OK)
                .body(axum::body::Body::from(handler(&sql)))
                .unwrap()
        }
    });
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (
        Arc::new(Analytics::from_url(format!("http://{addr}"))),
        bodies,
    )
}

fn empty_clickhouse_body(sql: &str) -> String {
    if sql.contains("toUnixTimestamp(max(k.killmail_time)) AS latest") {
        return r#"{"total":0,"latest":0}"#.to_owned();
    }
    String::new()
}

fn aggregate_clickhouse_body(sql: &str) -> String {
    if sql.contains("SELECT toUnixTimestamp(max(killmail_time)) AS latest FROM kb.kills") {
        return r#"{"latest":1700000000}"#.to_owned();
    }
    if sql.contains("toUnixTimestamp(max(k.killmail_time)) AS latest")
        && sql.contains("count() AS total")
    {
        return r#"{"total":42,"latest":1700000000}"#.to_owned();
    }
    if sql.contains("countIf(is_kill) AS ships_destroyed") {
        return r#"{"ships_destroyed":3,"ships_lost":1,"isk_destroyed":300.5,"isk_lost":50.0,"latest":1700000000}"#.to_owned();
    }
    if sql.contains("AS killmail_id") && sql.contains("LIMIT 10") {
        return [r#"{"killmail_id":9}"#, r#"{"killmail_id":8}"#].join("\n");
    }
    if sql.contains("'characterID' AS kind") {
        return [
            r#"{"kind":"characterID","id":20}"#,
            r#"{"kind":"characterID","id":10}"#,
            r#"{"kind":"characterID","id":20}"#,
            r#"{"kind":"corporationID","id":300}"#,
            r#"{"kind":"allianceID","id":400}"#,
            r#"{"kind":"factionID","id":500}"#,
            r#"{"kind":"shipTypeID","id":600}"#,
            r#"{"kind":"groupID","id":700}"#,
        ]
        .join("\n");
    }
    if sql.contains("SELECT count() AS count FROM kb.kills") {
        return r#"{"count":96700000}"#.to_owned();
    }
    if sql.contains("SELECT count() AS total FROM kb.kills AS k") {
        return r#"{"total":7}"#.to_owned();
    }
    if sql.contains("AS day, count() AS count") {
        return [r#"{"day":19723,"count":2}"#, r#"{"day":19722,"count":1}"#].join("\n");
    }
    String::new()
}

#[tokio::test]
async fn aggregate_routes_use_clickhouse_and_preserve_shapes() {
    let (temp, store) = store_with_records(Vec::new());
    let etl = Etl::open(
        config(&temp, &temp.path().join("store")),
        store,
        Arc::new(Dims::default()),
    )
    .await
    .unwrap();
    let (analytics, requests) = mock_clickhouse(aggregate_clickhouse_body).await;
    let app = kb_index::server::router_with_analytics(etl, 100, Some(analytics));

    let response = app
        .clone()
        .oneshot(
            Request::get("/v1/search/status")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let status: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(status["clickhouse"]["latest"], "2023-11-14T22:13:20.000Z");
    assert!(status["clickhouse"]["lagSeconds"].is_number());

    let response = app
        .clone()
        .oneshot(
            Request::get("/api/stats/character/42/kills/")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(body["shipsDestroyed"], 3);
    assert_eq!(body["shipsLost"], 1);
    assert_eq!(body["pointsDestroyed"], 3);
    assert_eq!(body["pointsLost"], 1);
    assert_eq!(body["iskDestroyed"], 300.5);
    assert_eq!(body["iskLost"], 50.0);
    assert_eq!(body["topIskKillIDs"], serde_json::json!([9, 8]));
    assert_eq!(body["dataThrough"], "2023-11-14T22:13:20.000Z");

    let response = app
        .clone()
        .oneshot(
            Request::get("/api/recentactivity/")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(body["characterID"], serde_json::json!([10, 20]));
    assert_eq!(body["corporationID"], serde_json::json!([300]));
    assert_eq!(body["allianceID"], serde_json::json!([400]));
    assert_eq!(body["factionID"], serde_json::json!([500]));
    assert_eq!(body["shipTypeID"], serde_json::json!([600]));
    assert_eq!(body["groupID"], serde_json::json!([700]));

    let response = app
        .clone()
        .oneshot(
            Request::get("/api/killmails/count")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["link"],
        "</api/schemas/killmails-count-response.json>; rel=\"describedBy\""
    );
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(body["count"], 96_700_000);

    let response = app
        .clone()
        .oneshot(
            Request::get("/api/search?page=1")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(body["total"], 7);
    assert_eq!(body["page"], 1);
    assert_eq!(body["hasMore"], true);
    assert_eq!(body["hasPrev"], false);

    let response = app
        .clone()
        .oneshot(
            Request::get("/api/history?year=2023")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(body["data"].as_array().unwrap().len(), 2);
    assert_eq!(body["data"][0]["date"], "2024-01-01");
    assert_eq!(body["data"][0]["count"], 2);

    let captured = requests.lock().unwrap();
    assert!(
        captured
            .iter()
            .any(|body| body.contains("countIf(is_kill)"))
    );
    assert!(
        captured
            .iter()
            .any(|body| body.contains("FROM kb.attackers AS a"))
    );
    assert!(captured.iter().any(|body| body.contains("FROM kb.kills")));
    assert!(
        captured
            .iter()
            .filter(|body| body.contains("countIf(is_kill)"))
            .all(|body| body.contains("{p0:UInt64}"))
    );
}

#[tokio::test]
async fn aggregate_routes_report_unconfigured_clickhouse() {
    let (temp, store) = store_with_records(Vec::new());
    let etl = Etl::open(
        config(&temp, &temp.path().join("store")),
        store,
        Arc::new(Dims::default()),
    )
    .await
    .unwrap();
    let app = kb_index::server::router_with_analytics(etl, 100, None);
    for path in [
        "/api/topk",
        "/api/stats/character/42/kills/",
        "/api/recentactivity/",
        "/api/killmails/count",
        "/api/search?page=1",
    ] {
        let response = app
            .clone()
            .oneshot(Request::get(path).body(axum::body::Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE, "{path}");
        let body: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(body["error"], "unavailable", "{path}");
        assert!(
            body["message"].as_str().unwrap().contains("ClickHouse"),
            "{path}"
        );
    }
}
