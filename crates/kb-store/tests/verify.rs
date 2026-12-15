use bytes::Bytes;
use kb_core::ids::Hash20;
use kb_core::store::{PackHandle, Record, encode_append_frame};
use kb_store::{Config, Store, decode_append_frames};
use serde_json::Value;
use std::process::Command;

#[test]
fn verify_reports_corruption_and_nonzero_exit() {
    let temp = tempfile::tempdir().unwrap();
    let config = Config {
        data_dir: temp.path().join("data"),
        min_free_bytes: 0,
        journal_retention_hours: 72,
        ..Config::default()
    };
    let config_path = temp.path().join("store.toml");
    std::fs::write(&config_path, toml::to_string(&config).unwrap()).unwrap();
    let mut store = Store::open(config).unwrap();
    let record = Record::new(0x80001, Hash20([4; 20]), 1, Bytes::from(vec![7; 4096]));
    let frame = encode_append_frame(&record, "esi-killmail;;everef").unwrap();
    store
        .append_batch(vec![decode_append_frames(&frame).unwrap()])
        .unwrap();
    store.seal_now().unwrap();
    let pack_path = store.paths().pack(8, 1);
    drop(store);

    let pack = PackHandle::open(&pack_path).unwrap();
    let entry = pack.table()[0];
    let mut bytes = std::fs::read(&pack_path).unwrap();
    bytes[entry.offset as usize + entry.len as usize - 1] ^= 1;
    std::fs::write(&pack_path, bytes).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_kb-store"))
        .arg("--config")
        .arg(&config_path)
        .arg("verify")
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["ok"], false);
    assert!(report["errors"].as_array().unwrap().len() >= 2);
}

#[test]
fn sealing_collects_old_generations_and_retained_journals() {
    let temp = tempfile::tempdir().unwrap();
    let config = Config {
        data_dir: temp.path().join("data"),
        min_free_bytes: 0,
        pack_gc_grace_secs: 0,
        journal_retention_hours: 0,
        ..Config::default()
    };
    let mut store = Store::open(config).unwrap();
    for (id, tag) in [(0x90001, 1), (0x90101, 2)] {
        let record = Record::new(id, Hash20([tag; 20]), 1, Bytes::from_static(b"body"));
        let frame = encode_append_frame(&record, "esi-killmail;;everef").unwrap();
        store
            .append_batch(vec![decode_append_frames(&frame).unwrap()])
            .unwrap();
        store.seal_now().unwrap();
    }
    assert!(!store.paths().pack(9, 1).exists());
    assert!(store.paths().pack(9, 2).exists());
    assert!(store.manifest().journals.iter().all(|meta| !meta.closed));
    assert!(store.reader().get(0x90001).unwrap().is_some());
    assert!(store.reader().get(0x90101).unwrap().is_some());
    assert!(kb_store::verify(&store).ok);
}
