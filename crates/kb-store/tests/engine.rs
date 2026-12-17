use bytes::{Bytes, BytesMut};
use kb_core::ids::Hash20;
use kb_core::store::{EventKind, IoPool, LocalStore, Record, StoreView, encode_append_frame};
use kb_store::{Config, ParsedFrame, Store, decode_append_frames, verify};
use std::fs;

const FMT: &str = "esi-killmail;;everef";

fn config(temp: &tempfile::TempDir) -> Config {
    Config {
        data_dir: temp.path().join("data"),
        packs_dir: Some(temp.path().join("bulk/packs")),
        events_dir: Some(temp.path().join("bulk/events")),
        journal_dir: Some(temp.path().join("fast/journal")),
        min_free_bytes: 0,
        pack_gc_grace_secs: 600,
        journal_retention_hours: 72,
        ..Config::default()
    }
}

fn frame(id: u32, tag: u8, body: &[u8]) -> Bytes {
    let record = Record::new(id, Hash20([tag; 20]), 1, Bytes::copy_from_slice(body));
    encode_append_frame(&record, FMT).unwrap()
}

fn frames(values: &[(u32, u8, &[u8])]) -> Vec<ParsedFrame> {
    let mut bytes = BytesMut::new();
    for (id, tag, body) in values {
        bytes.extend_from_slice(&frame(*id, *tag, body));
    }
    decode_append_frames(&bytes.freeze()).unwrap()
}

#[test]
fn append_get_seal_and_straggler_merge() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::open(config(&temp)).unwrap();
    let first = frames(&[(0x10001, 1, b"one"), (0x10201, 2, b"two")]);
    let result = store.append_batch(vec![first]).unwrap().remove(0);
    assert_eq!(
        result
            .iter()
            .map(|item| item.status.as_str())
            .collect::<Vec<_>>(),
        ["stored", "stored"]
    );
    assert_eq!(result[0].seq, Some(1));
    assert_eq!(result[1].seq, Some(2));
    assert_eq!(
        store.reader().get(0x10001).unwrap().unwrap().body,
        Bytes::from_static(b"one")
    );
    assert_eq!(
        store.reader().get(0x10201).unwrap().unwrap().body,
        Bytes::from_static(b"two")
    );

    let mut outcomes = frames(&[
        (0x10001, 1, b"ignored"),
        (0x10001, 9, b"conflict"),
        (0x10003, 3, b"three"),
    ]);
    outcomes.push(ParsedFrame {
        id: 0,
        fmt_key: FMT.into(),
        hash: Hash20([0; 20]),
        body: Bytes::new(),
        invalid: Some("id_out_of_range"),
    });
    outcomes.push(ParsedFrame {
        id: 99,
        fmt_key: "bad".into(),
        hash: Hash20([0; 20]),
        body: Bytes::new(),
        invalid: Some("bad_fmt"),
    });
    let result = store.append_batch(vec![outcomes]).unwrap().remove(0);
    assert_eq!(
        result
            .iter()
            .map(|item| item.status.as_str())
            .collect::<Vec<_>>(),
        ["duplicate", "conflict", "stored", "invalid", "invalid"]
    );
    assert_eq!(result[2].seq, Some(3));
    assert_eq!(result[3].reason.as_deref(), Some("id_out_of_range"));
    assert_eq!(result[4].reason.as_deref(), Some("bad_fmt"));

    store.seal_now().unwrap();
    assert_eq!(
        store.reader().get(0x10001).unwrap().unwrap().body,
        Bytes::from_static(b"one")
    );
    assert_eq!(
        store.reader().get(0x10003).unwrap().unwrap().body,
        Bytes::from_static(b"three")
    );
    let snapshot = store.reader().try_snapshot().unwrap();
    let old = snapshot.pack(1).unwrap().clone();
    let old_block_zero = old.compressed_block(0).unwrap();
    let old_block_two = old.compressed_block(2).unwrap();
    assert_eq!(old.generation(), 1);

    let straggler = store
        .append_batch(vec![frames(&[(0x10101, 4, b"straggler")])])
        .unwrap()
        .remove(0);
    assert_eq!(straggler[0].seq, Some(4));
    assert_eq!(
        store.reader().get(0x10101).unwrap().unwrap().body,
        Bytes::from_static(b"straggler")
    );
    store.seal_now().unwrap();
    let snapshot = store.reader().try_snapshot().unwrap();
    let new = snapshot.pack(1).unwrap();
    assert_eq!(new.generation(), 2);
    assert_eq!(new.compressed_block(0).unwrap(), old_block_zero);
    assert_eq!(new.compressed_block(2).unwrap(), old_block_two);
    assert_ne!(
        new.compressed_block(1).unwrap(),
        old.compressed_block(1).unwrap()
    );
    assert_eq!(
        store.reader().get(0x10101).unwrap().unwrap().body,
        Bytes::from_static(b"straggler")
    );
    assert_eq!(store.high_seq(), 4, "sealing emits no events");
    let report = verify(&store);
    assert!(report.ok, "{:?}", report.errors);

    drop(store);
    let reopened = Store::open(config(&temp)).unwrap();
    assert_eq!(
        reopened.reader().get(0x10001).unwrap().unwrap().body,
        Bytes::from_static(b"one")
    );
    assert_eq!(
        reopened.reader().get(0x10101).unwrap().unwrap().body,
        Bytes::from_static(b"straggler")
    );
    assert!(reopened.reader().get(0x10002).unwrap().is_none());
}

#[test]
fn recovery_reemits_durable_journal_event_suffix() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::open(config(&temp)).unwrap();
    store
        .append_batch(vec![frames(&[(0x20001, 1, b"one"), (0x20002, 2, b"two")])])
        .unwrap();
    let event_path = store.paths().events.join("e-0000000000000001.kev");
    store.sync_events().unwrap();
    drop(store);
    let length = fs::metadata(&event_path).unwrap().len();
    let file = fs::OpenOptions::new()
        .write(true)
        .open(&event_path)
        .unwrap();
    file.set_len(length - 48).unwrap();
    file.sync_data().unwrap();

    let store = Store::open(config(&temp)).unwrap();
    let events = store.reader().events_after(0, 10).unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].seq, 2);
    assert_eq!(events[1].id, 0x20002);
    assert_eq!(
        store.reader().get(0x20002).unwrap().unwrap().body,
        Bytes::from_static(b"two")
    );
    assert!(verify(&store).ok);
}

#[test]
fn arbitrary_order_import_is_bounded_and_idempotent() {
    let temp = tempfile::tempdir().unwrap();
    let mut input = BytesMut::new();
    let ids = [
        0x50001, 0x10001, 0x70001, 0x20001, 0x60001, 0x30001, 0x50002, 0x10002, 0x70002, 0x20002,
        0x60002, 0x30002,
    ];
    for (index, id) in ids.iter().enumerate() {
        input.extend_from_slice(&frame(
            *id,
            (index + 1) as u8,
            format!("body-{id}").as_bytes(),
        ));
    }
    // A same-hash duplicate and a first-write-wins conflict exercise import replay within one stream.
    input.extend_from_slice(&frame(ids[0], 1, b"duplicate"));
    input.extend_from_slice(&frame(ids[0], 99, b"conflict"));
    let input = input.freeze();

    let mut store = Store::open(config(&temp)).unwrap();
    let first = store.import(input.as_ref()).unwrap();
    assert_eq!(first.frames, 14);
    assert_eq!(first.stored, 12);
    assert_eq!(first.duplicates, 1);
    assert_eq!(first.conflicts, 1);
    assert_eq!(
        first.packs_written, 8,
        "four bounded builders flush low packs and later arrivals create a new generation"
    );
    assert_eq!(first.pack_refs, 8);
    let events = store.reader().events_after(0, 100).unwrap();
    assert_eq!(events.len(), 8);
    assert!(events.iter().all(|event| event.kind == EventKind::PackRef));
    assert!(events.windows(2).all(|pair| pair[0].seq + 1 == pair[1].seq));
    for (index, id) in ids.iter().enumerate() {
        let record = store.reader().get(*id).unwrap().unwrap();
        assert_eq!(record.hash, Hash20([(index + 1) as u8; 20]));
        assert_eq!(record.body, Bytes::from(format!("body-{id}")));
    }
    assert!(verify(&store).ok);
    let manifest_after_first = fs::read(store.paths().manifest()).unwrap();
    drop(store);

    let mut store = Store::open(config(&temp)).unwrap();
    let second = store.import(input.as_ref()).unwrap();
    assert!(second.unchanged, "{second:?}");
    assert_eq!(second.packs_written, 0);
    assert_eq!(second.pack_refs, 0);
    assert_eq!(second.duplicates, 13);
    assert_eq!(second.conflicts, 1);
    assert_eq!(
        fs::read(store.paths().manifest()).unwrap(),
        manifest_after_first
    );
    assert!(verify(&store).ok);
}

#[test]
fn seal_combines_multiple_closed_journals() {
    let temp = tempfile::tempdir().unwrap();
    let mut config = config(&temp);
    config.journal_roll_bytes = 256;
    let mut store = Store::open(config).unwrap();
    for id in 0x10001..=0x1000c {
        store
            .append_batch(vec![frames(&[(id, 1, b"body")])])
            .unwrap();
    }
    store.seal_now().unwrap();

    let snapshot = store.reader().try_snapshot().unwrap();
    let closed = snapshot
        .manifest()
        .journals
        .iter()
        .filter(|meta| meta.closed)
        .count();
    assert!(closed > 1);
    assert!(
        snapshot
            .manifest()
            .journals
            .iter()
            .filter(|meta| meta.closed)
            .all(|meta| meta.sealed)
    );
    assert_eq!(store.high_seq(), 12);
    for id in 0x10001..=0x1000c {
        assert_eq!(
            store.reader().get(id).unwrap().unwrap().body,
            Bytes::from_static(b"body")
        );
    }
    assert!(verify(&store).ok);
}

#[test]
fn seal_batches_large_unsealed_groups() {
    let temp = tempfile::tempdir().unwrap();
    let mut config = config(&temp);
    config.journal_roll_bytes = 8 * 1024 * 1024;
    let mut store = Store::open(config).unwrap();
    let body = Bytes::from(vec![7; 2 * 1024 * 1024]);
    for id in 0x10001..=0x10046 {
        store.append_batch(vec![frames(&[(id, 1, &body)])]).unwrap();
    }
    store.seal_now().unwrap();

    let snapshot = store.reader().try_snapshot().unwrap();
    assert!(
        snapshot
            .manifest()
            .journals
            .iter()
            .filter(|meta| meta.closed)
            .all(|meta| meta.sealed)
    );
    assert_eq!(store.high_seq(), 70);
    for id in 0x10001..=0x10046 {
        assert_eq!(store.reader().get(id).unwrap().unwrap().body, body);
    }
    assert!(verify(&store).ok);
}

#[tokio::test]
async fn first_roll_persists_manifest_for_independent_reader() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::open(config(&temp)).unwrap();
    store.import(frame(1, 1, b"seed").as_ref()).unwrap();
    store
        .append_batch(vec![frames(&[(0x10002, 2, b"new")])])
        .unwrap();

    let reader = std::sync::Arc::new(
        kb_core::store::Reader::open_with_paths(
            store.paths().clone(),
            kb_core::store::ReaderOpts::default(),
        )
        .unwrap(),
    );
    assert_eq!(
        reader.get(0x10002).unwrap().unwrap().body,
        Bytes::from_static(b"new")
    );
    let local = LocalStore::new(reader, std::sync::Arc::new(IoPool::new(1, 4).unwrap()));
    assert_eq!(
        local.get(0x10002).await.unwrap().unwrap().body,
        Bytes::from_static(b"new")
    );
}

#[test]
fn concurrent_roll_and_get_preserves_acknowledged_ids() {
    let temp = tempfile::tempdir().unwrap();
    let mut config = config(&temp);
    config.journal_roll_bytes = 256;
    let mut store = Store::open(config).unwrap();
    let reader = store.reader().clone();
    let acknowledged = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let workers: Vec<_> = (0..4)
        .map(|_| {
            let reader = reader.clone();
            let acknowledged = acknowledged.clone();
            let stop = stop.clone();
            std::thread::spawn(move || {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let ids = acknowledged.lock().unwrap().clone();
                    for id in ids {
                        assert!(
                            reader.get(id).unwrap().is_some(),
                            "missing acknowledged id {id}"
                        );
                        assert!(reader.has(id), "acknowledged id {id} was not visible");
                    }
                    std::thread::yield_now();
                }
            })
        })
        .collect();

    for id in 0x10001..=0x10100 {
        store
            .append_batch(vec![frames(&[(id, 1, b"body")])])
            .unwrap();
        acknowledged.lock().unwrap().push(id);
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for worker in workers {
        worker.join().unwrap();
    }
    for id in acknowledged.lock().unwrap().iter() {
        assert!(reader.get(*id).unwrap().is_some());
        assert!(reader.has(*id));
    }
}
