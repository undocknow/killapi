use bytes::Bytes;
use kb_core::{
    ids::{Hash20, KillId},
    store::{
        Event, EventWriter, FormatInfo, FormatOrigin, FormatRegistry, JournalRecord, JournalWriter,
        LocalStore, Manifest, PackBuilder, Reader, ReaderOpts, Record, StoreError, StorePaths,
        StoreView, recover_event_file, recover_journal_file, scan_journal,
    },
};
use proptest::{collection::vec, prelude::*};
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    io::Write,
    sync::mpsc,
    time::{Duration, Instant},
};

fn format() -> FormatInfo {
    FormatInfo::new(
        1,
        "esi-killmail",
        Some("2020-01-01".into()),
        FormatOrigin::Esi,
    )
}

fn initialize(root: &std::path::Path) -> (StorePaths, Manifest) {
    let paths = StorePaths::new(root);
    paths.ensure().unwrap();
    let manifest = Manifest::new(vec![format()]);
    FormatRegistry::new(manifest.formats.clone())
        .unwrap()
        .commit(&paths.formats())
        .unwrap();
    manifest.commit(root).unwrap();
    (paths, manifest)
}

fn record(id: u32, tag: u8) -> Record {
    Record {
        id: KillId::try_from(id).unwrap(),
        hash: Hash20([tag; 20]),
        fmt: 1,
        ingested_at: 0,
        body: Bytes::from(format!("opaque:{id}:{tag}:{}", "x".repeat(tag as usize))),
    }
}

fn journal_record(seq: u64, id: u32) -> JournalRecord {
    let mut record = record(id, seq as u8);
    record.body = Bytes::from(vec![seq as u8; 100 + seq as usize % 7]);
    JournalRecord {
        seq,
        flags: 0,
        record,
    }
}

fn reader_opts() -> ReaderOpts {
    ReaderOpts {
        block_cache_bytes: 1024 * 1024,
        manifest_poll: Duration::from_millis(5),
        journal_poll: Duration::from_millis(5),
    }
}

fn model_id(index: u32) -> u32 {
    let pack = index % 2 + 1;
    let local = index / 2;
    (pack << 16) | ((local / 4) << 8) | ((local % 4) * 37 + 1)
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 12,
        failure_persistence: None,
        ..ProptestConfig::default()
    })]
    #[test]
    fn pack_merges_match_a_first_write_wins_model(
        operations in vec(vec((0_u32..24, 0_u8..12), 1..6), 1..9)
    ) {
        let temp = tempfile::tempdir().unwrap();
        let (paths, mut manifest) = initialize(temp.path());
        let reader = Reader::open(temp.path(), reader_opts()).unwrap();
        let ids: Vec<u32> = (0..24).map(model_id).collect();
        let mut model = HashMap::<u32, Record>::new();
        let mut handles = HashMap::<u32, kb_core::store::PackHandle>::new();
        let mut all_input = Vec::new();

        for (operation, batch) in operations.iter().enumerate() {
            let mut by_pack = BTreeMap::<u32, Vec<Record>>::new();
            for (index, tag) in batch {
                let record = record(ids[*index as usize], *tag);
                model.entry(record.id.0).or_insert_with(|| record.clone());
                by_pack.entry(record.id.0 >> 16).or_default().push(record.clone());
                all_input.push(record);
            }
            for (pack_no, records) in by_pack {
                let old = handles.get(&pack_no);
                let generation = old.map_or(1, |old| old.generation() + 1);
                let built = PackBuilder::new(pack_no, generation)
                    .with_zstd_level(1)
                    .merge(old, records, &paths.packs)
                    .unwrap();
                manifest.packs.retain(|pack| pack.n != pack_no);
                manifest.packs.push(built.meta.clone());
                manifest.packs.sort_by_key(|pack| pack.n);
                handles.insert(pack_no, built.handle);
            }
            manifest.version = operation as u64 + 2;
            manifest.commit(temp.path()).unwrap();
            reader.refresh_now().unwrap();
            for id in &ids {
                prop_assert_eq!(reader.has(*id), model.contains_key(id));
                prop_assert_eq!(reader.get(*id).unwrap(), model.get(id).cloned());
            }
        }

        // Replaying every input, including conflicts and stragglers, changes no logical record.
        let mut by_pack = BTreeMap::<u32, Vec<Record>>::new();
        for record in all_input {
            by_pack.entry(record.id.0 >> 16).or_default().push(record);
        }
        for (pack_no, records) in by_pack {
            let old = handles.get(&pack_no);
            let built = PackBuilder::new(pack_no, old.unwrap().generation() + 1)
                .with_zstd_level(1)
                .merge(old, records, &paths.packs)
                .unwrap();
            manifest.packs.retain(|pack| pack.n != pack_no);
            manifest.packs.push(built.meta.clone());
            handles.insert(pack_no, built.handle);
        }
        manifest.packs.sort_by_key(|pack| pack.n);
        manifest.version += 1;
        manifest.commit(temp.path()).unwrap();
        reader.refresh_now().unwrap();
        for id in ids {
            prop_assert_eq!(reader.get(id).unwrap(), model.get(&id).cloned());
        }
    }
}

#[test]
fn crash_truncation_keeps_exact_complete_prefixes() {
    let temp = tempfile::tempdir().unwrap();
    let (paths, _) = initialize(temp.path());
    let mut journal = JournalWriter::create(&paths.journal, 1, 0).unwrap();
    let journal_records: Vec<_> = (1..=3)
        .map(|seq| journal_record(seq, 1_000 + seq as u32))
        .collect();
    journal.append_group(&journal_records, 0, true).unwrap();
    let journal_path = journal.path().to_owned();
    let journal_bytes = fs::read(&journal_path).unwrap();
    let original_entries = scan_journal(&journal_path).unwrap().entries;
    for cut in 16..=journal_bytes.len() {
        fs::write(&journal_path, &journal_bytes[..cut]).unwrap();
        let scan = recover_journal_file(&journal_path, false).unwrap();
        let expected: Vec<_> = original_entries
            .iter()
            .take_while(|entry| entry.offset + entry.len as u64 <= cut as u64)
            .map(|entry| entry.seq)
            .collect();
        assert_eq!(
            scan.entries
                .iter()
                .map(|entry| entry.seq)
                .collect::<Vec<_>>(),
            expected,
            "journal cut {cut}"
        );
        let expected_len = original_entries
            .get(expected.len())
            .map_or(journal_bytes.len() as u64, |entry| entry.offset);
        assert_eq!(
            fs::metadata(&journal_path).unwrap().len(),
            expected_len,
            "journal cut {cut}"
        );
    }

    fs::write(&journal_path, &journal_bytes).unwrap();
    let mut event = EventWriter::create_with_roll(&paths.events, 1, 16 * 1024 * 1024).unwrap();
    let events: Vec<_> = journal_records
        .iter()
        .map(|value| Event::record(value.seq, &value.record))
        .collect();
    event.append_group(&events, true).unwrap();
    let event_path = event.path().to_owned();
    let event_bytes = fs::read(&event_path).unwrap();
    for cut in 16..=event_bytes.len() {
        fs::write(&event_path, &event_bytes[..cut]).unwrap();
        let scan = recover_event_file(&event_path, false).unwrap();
        let complete = (cut - 16) / 48;
        assert_eq!(scan.records as usize, complete, "event cut {cut}");
        assert_eq!(scan.next_seq, 1 + complete as u64);
        assert_eq!(
            fs::metadata(&event_path).unwrap().len(),
            16 + complete as u64 * 48
        );
    }

    // An invalid record in a closed file is fatal rather than silently truncated.
    fs::write(&event_path, &event_bytes).unwrap();
    let mut damaged = event_bytes.clone();
    damaged[20] ^= 1;
    fs::write(&event_path, damaged).unwrap();
    assert!(recover_event_file(&event_path, true).is_err());
}

#[test]
fn closed_file_corruption_is_an_integrity_error_never_wrong_data() {
    let temp = tempfile::tempdir().unwrap();
    let (paths, mut manifest) = initialize(temp.path());
    let mut journal = JournalWriter::create(&paths.journal, 1, 0).unwrap();
    let values: Vec<_> = (1..=3)
        .map(|seq| journal_record(seq, 2_000 + seq as u32))
        .collect();
    journal.append_group(&values, 0, true).unwrap();
    let journal_path = journal.path().to_owned();
    manifest.high_seq = 3;
    manifest.journals.push(journal.meta(true, false).unwrap());
    manifest.commit(temp.path()).unwrap();
    let reader = Reader::open(temp.path(), reader_opts()).unwrap();
    assert!(reader.has(2_003));
    let original_journal = fs::read(&journal_path).unwrap();
    let mut bytes = original_journal.clone();
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(&journal_path, bytes).unwrap();
    assert!(matches!(reader.get(2_003), Err(StoreError::Integrity(_))));
    fs::write(&journal_path, original_journal).unwrap();

    let packed = PackBuilder::new(2, 1)
        .with_zstd_level(3)
        .merge(None, [record(0x20077, 9)], &paths.packs)
        .unwrap();
    manifest.packs.push(packed.meta.clone());
    manifest.commit(temp.path()).unwrap();
    let pack_reader = Reader::open(temp.path(), reader_opts()).unwrap();
    assert!(pack_reader.has(0x20077));
    let entry = packed.handle.table()[0];
    let mut pack_bytes = fs::read(&packed.path).unwrap();
    let checksum_byte = entry.offset as usize + entry.len as usize - 1;
    pack_bytes[checksum_byte] ^= 1;
    fs::write(&packed.path, pack_bytes).unwrap();
    assert!(matches!(
        pack_reader.get(0x20077),
        Err(StoreError::Integrity(_))
    ));
}

#[test]
fn live_tail_never_exposes_partial_records() {
    const COUNT: u64 = 30;
    let temp = tempfile::tempdir().unwrap();
    let (paths, mut manifest) = initialize(temp.path());
    let mut journal = JournalWriter::create(&paths.journal, 1, 0).unwrap();
    let mut events = EventWriter::create(&paths.events, 1).unwrap();
    manifest.journals.push(journal.meta(false, false).unwrap());
    manifest.events.push(events.meta(false).unwrap());
    manifest.commit(temp.path()).unwrap();
    let reader = Reader::open(temp.path(), reader_opts()).unwrap();
    let journal_path = journal.path().to_owned();
    let (half_tx, half_rx) = mpsc::channel();
    let (continue_tx, continue_rx) = mpsc::channel();

    let writer = std::thread::spawn(move || -> Result<(), StoreError> {
        for seq in 1..=COUNT {
            let value = journal_record(seq, 10_000 + seq as u32);
            if seq % 5 == 0 {
                let encoded = value.encode().unwrap();
                let mut file = fs::OpenOptions::new()
                    .append(true)
                    .open(&journal_path)
                    .unwrap();
                file.write_all(&encoded[..encoded.len() / 2]).unwrap();
                file.sync_data().unwrap();
                half_tx.send(seq).unwrap();
                continue_rx.recv().unwrap();
            }
            journal.append_group(&[value.clone()], 0, true)?;
            events.append_group(&[Event::record(seq, &value.record)], true)?;
        }
        Ok(())
    });

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut next_seq = 1;
    while next_seq <= COUNT && Instant::now() < deadline {
        while let Ok(seq) = half_rx.try_recv() {
            let id = 10_000 + seq as u32;
            reader.refresh_now().unwrap();
            assert!(
                !reader.has(id),
                "partial journal record {seq} became visible"
            );
            assert_eq!(reader.get(id).unwrap(), None);
            continue_tx.send(seq).unwrap();
        }
        for event in reader.events_after(next_seq - 1, 8).unwrap() {
            assert_eq!(event.seq, next_seq);
            let stored = reader
                .get(event.id)
                .unwrap()
                .expect("journaled before event");
            assert_eq!(
                stored.body,
                vec![event.seq as u8; 100 + event.seq as usize % 7].as_slice()
            );
            assert_eq!(stored.hash, event.hash);
            next_seq += 1;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    writer.join().unwrap().unwrap();
    reader.refresh_now().unwrap();
    while next_seq <= COUNT {
        let batch = reader.events_after(next_seq - 1, 8).unwrap();
        assert!(!batch.is_empty());
        for event in batch {
            assert_eq!(event.seq, next_seq);
            assert!(reader.get(event.id).unwrap().is_some());
            next_seq += 1;
        }
    }
    assert_eq!(reader.high_seq(), COUNT);
    let unsealed: Vec<_> = std::sync::Arc::new(reader)
        .iter_unsealed()
        .unwrap()
        .collect();
    assert_eq!(unsealed.len(), COUNT as usize);
    assert!(unsealed.into_iter().all(|record| record.is_ok()));
}

#[test]
fn reader_prefers_packs_and_pages_across_event_files() {
    let temp = tempfile::tempdir().unwrap();
    let (paths, mut manifest) = initialize(temp.path());
    let packed_record = record(0x30001, 1);
    let packed = PackBuilder::new(3, 1)
        .with_zstd_level(3)
        .merge(None, [packed_record.clone()], &paths.packs)
        .unwrap();
    manifest.packs.push(packed.meta);

    let mut journal_record = journal_record(1, 0x30001);
    journal_record.record.hash = Hash20([2; 20]);
    let journal_body = journal_record.record.clone();
    let mut journal = JournalWriter::create(&paths.journal, 1, 0).unwrap();
    journal.append_group(&[journal_record], 0, true).unwrap();
    manifest.journals.push(journal.meta(false, false).unwrap());

    let mut events = EventWriter::create_with_roll(&paths.events, 1, 100).unwrap();
    events
        .append_group(&[Event::record(1, &packed_record)], true)
        .unwrap();
    let closed = events.meta(true).unwrap();
    events.roll(2).unwrap();
    events
        .append_group(
            &[Event::record(2, &journal_body), Event::pack_ref(3, 3, 1)],
            true,
        )
        .unwrap();
    manifest.events.push(closed);
    manifest.events.push(events.meta(false).unwrap());
    manifest.high_seq = 3;
    manifest.commit(temp.path()).unwrap();

    let reader = std::sync::Arc::new(Reader::open(temp.path(), reader_opts()).unwrap());
    assert_eq!(reader.get(0x30001).unwrap(), Some(packed_record.clone()));
    let pack_records: Vec<_> = reader
        .iter_pack(3)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(pack_records, [packed_record.clone()]);
    let unsealed: Vec<_> = reader
        .iter_unsealed()
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(unsealed, [journal_body.clone()]);
    assert_eq!(
        reader.snapshot().pack_and_unsealed(3).unwrap(),
        [packed_record.clone()]
    );

    let first_page = reader.events_after(0, 2).unwrap();
    assert_eq!(
        first_page.iter().map(|event| event.seq).collect::<Vec<_>>(),
        [1, 2]
    );
    let second_page = reader.events_after(2, 2).unwrap();
    assert_eq!(second_page, [Event::pack_ref(3, 3, 1)]);
    assert_eq!(reader.high_seq(), 3);
}

#[tokio::test]
async fn local_store_chunks_are_bounded_sorted_and_pack_preferred() {
    let temp = tempfile::tempdir().unwrap();
    let (paths, mut manifest) = initialize(temp.path());
    let packed_records = [record(0x30001, 1), record(0x30003, 3)];
    let packed = PackBuilder::new(3, 1)
        .with_zstd_level(3)
        .merge(None, packed_records.clone(), &paths.packs)
        .unwrap();
    manifest.packs.push(packed.meta);

    let mut duplicate = journal_record(1, 0x30003);
    duplicate.record.hash = Hash20([2; 20]);
    let journal = JournalWriter::create(&paths.journal, 1, 0).unwrap();
    let mut journal = journal;
    journal
        .append_group(
            &[
                duplicate,
                journal_record(2, 0x30002),
                journal_record(3, 0x30004),
            ],
            0,
            true,
        )
        .unwrap();
    manifest.journals.push(journal.meta(false, false).unwrap());
    manifest.high_seq = 3;
    manifest.commit(temp.path()).unwrap();

    let store = LocalStore::open(temp.path(), reader_opts(), 2, 64).unwrap();
    let mut after_id = None;
    let mut ids = Vec::new();
    loop {
        let chunk = store.pack_chunk(3, after_id, 1).await.unwrap();
        assert!(chunk.records.len() <= 1);
        ids.extend(chunk.records.iter().map(|record| record.id.0));
        let Some(next_id) = chunk.next_id else {
            break;
        };
        after_id = Some(next_id);
    }
    assert_eq!(ids, [0x30001, 0x30002, 0x30003, 0x30004]);
    assert_eq!(
        store.get(0x30003).await.unwrap().unwrap().body,
        packed_records[1].body
    );

    let after = store
        .pack_chunk(3, Some(0x30002), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        after
            .records
            .iter()
            .map(|record| record.id.0)
            .collect::<Vec<_>>(),
        [0x30003, 0x30004]
    );
    assert_eq!(after.next_id, None);
    assert!(
        store
            .pack_chunk(3, Some(0x30004), 1)
            .await
            .unwrap()
            .records
            .is_empty()
    );
    assert!(
        store
            .pack_chunk(0, None, 1)
            .await
            .unwrap()
            .records
            .is_empty()
    );

    let mut after_id = None;
    let mut unsealed_ids = Vec::new();
    loop {
        let chunk = store.unsealed_chunk(after_id, 1).await.unwrap();
        assert!(chunk.records.len() <= 1);
        unsealed_ids.extend(chunk.records.iter().map(|record| record.id.0));
        let Some(next_id) = chunk.next_id else {
            break;
        };
        after_id = Some(next_id);
    }
    assert_eq!(unsealed_ids, [0x30002, 0x30003, 0x30004]);

    let max_temp = tempfile::tempdir().unwrap();
    let (max_paths, mut max_manifest) = initialize(max_temp.path());
    let max_record = record(u32::MAX, 7);
    let max_pack = PackBuilder::new(0xffff, 1)
        .with_zstd_level(3)
        .merge(None, [max_record.clone()], &max_paths.packs)
        .unwrap();
    max_manifest.packs.push(max_pack.meta);
    max_manifest.commit(max_temp.path()).unwrap();
    let max_store = LocalStore::open(max_temp.path(), reader_opts(), 2, 64).unwrap();
    let max_chunk = max_store.pack_chunk(0xffff, None, 1).await.unwrap();
    assert_eq!(max_chunk.records, [max_record]);
    assert_eq!(max_chunk.next_id, None);
    assert!(
        max_store
            .pack_chunk(0xffff, Some(u32::MAX), 1)
            .await
            .unwrap()
            .records
            .is_empty()
    );
}

#[test]
fn writer_group_commit_and_roll_are_recoverable() {
    let temp = tempfile::tempdir().unwrap();
    let (paths, _) = initialize(temp.path());
    let mut journal = JournalWriter::create_with_roll(&paths.journal, 1, 0, 128).unwrap();
    let mut journal_paths = vec![journal.path().to_owned()];
    for seq in 1..=3 {
        journal
            .append_group(&[journal_record(seq, 20_000 + seq as u32)], 0, true)
            .unwrap();
        if journal.path() != journal_paths.last().unwrap() {
            journal_paths.push(journal.path().to_owned());
        }
    }
    assert!(journal_paths.len() > 1);
    let recovered: Vec<_> = journal_paths
        .iter()
        .flat_map(|path| {
            recover_journal_file(path, false)
                .unwrap()
                .entries
                .into_iter()
                .map(|entry| entry.seq)
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(recovered, [1, 2, 3]);

    let mut events = EventWriter::create_with_roll(&paths.events, 1, 100).unwrap();
    let mut event_paths = vec![events.path().to_owned()];
    for seq in 1..=3 {
        let value = journal_record(seq, 20_000 + seq as u32);
        events
            .append_group(&[Event::record(seq, &value.record)], true)
            .unwrap();
        if events.path() != event_paths.last().unwrap() {
            event_paths.push(events.path().to_owned());
        }
    }
    assert!(event_paths.len() > 1);
    let recovered: Vec<_> = event_paths
        .iter()
        .flat_map(|path| {
            let scan = recover_event_file(path, false).unwrap();
            (scan.first_seq..scan.next_seq).collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(recovered, [1, 2, 3]);
}
