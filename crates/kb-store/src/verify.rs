use crate::engine::Store;
use kb_core::store::{PackHandle, StoreError, file_sha256, scan_events, scan_journal};
use serde::Serialize;
use std::fs;

#[derive(Clone, Debug, Serialize)]
pub struct VerifyReport {
    pub ok: bool,
    pub store_id: Option<String>,
    pub manifest_version: Option<u64>,
    pub packs_checked: u64,
    pub records_checked: u64,
    pub journals_checked: u64,
    pub events_checked: u64,
    pub closed_files_checked: u64,
    pub errors: Vec<String>,
}

impl VerifyReport {
    pub fn open_error(error: &StoreError) -> Self {
        Self {
            ok: false,
            store_id: None,
            manifest_version: None,
            packs_checked: 0,
            records_checked: 0,
            journals_checked: 0,
            events_checked: 0,
            closed_files_checked: 0,
            errors: vec![error.to_string()],
        }
    }
}

pub fn verify(store: &Store) -> VerifyReport {
    let manifest = store.manifest();
    let paths = store.paths();
    let mut report = VerifyReport {
        ok: false,
        store_id: Some(manifest.store_id.clone()),
        manifest_version: Some(manifest.version),
        packs_checked: 0,
        records_checked: 0,
        journals_checked: 0,
        events_checked: 0,
        closed_files_checked: 0,
        errors: Vec::new(),
    };
    for meta in &manifest.packs {
        let path = paths.pack(meta.n, meta.generation);
        report.packs_checked += 1;
        report.closed_files_checked += 1;
        match PackHandle::open(&path) {
            Ok(pack) => {
                if pack.file_len() != meta.size
                    || pack.records() != meta.records
                    || pack.min_id() != meta.min_id
                    || pack.max_id() != meta.max_id
                {
                    report.errors.push(format!(
                        "pack {} generation {} metadata differs from manifest",
                        meta.n, meta.generation
                    ));
                }
                match &meta.sha256 {
                    Some(expected) => {
                        if let Err(error) = pack.verify_sha256(expected) {
                            report.errors.push(format!("{}: {error}", path.display()));
                        }
                    }
                    None => report
                        .errors
                        .push(format!("{}: sealed pack has no SHA-256", path.display())),
                }
                for slot in 0..kb_core::store::PACK_SLOTS {
                    match pack.load_block(slot) {
                        Ok(block) => report.records_checked += block.len() as u64,
                        Err(error) => report
                            .errors
                            .push(format!("{} slot {slot}: {error}", path.display())),
                    }
                }
            }
            Err(error) => report.errors.push(format!("{}: {error}", path.display())),
        }
    }
    for meta in &manifest.journals {
        let path = paths.journal.join(format!("j-{:016x}.kjl", meta.first_seq));
        report.journals_checked += 1;
        if meta.closed {
            report.closed_files_checked += 1;
            check_hash(&path, meta.size, meta.sha256.as_deref(), &mut report);
        }
        match scan_journal(&path) {
            Ok(scan) => {
                if let Some(error) = scan.error {
                    report.errors.push(format!("{}: {error}", path.display()));
                }
                if meta.closed && scan.valid_len != meta.size {
                    report.errors.push(format!(
                        "{}: closed journal length differs from manifest",
                        path.display()
                    ));
                }
                report.records_checked += scan.entries.len() as u64;
            }
            Err(error) => report.errors.push(format!("{}: {error}", path.display())),
        }
    }
    let mut expected_event_seq = None;
    for meta in &manifest.events {
        let path = paths.events.join(format!("e-{:016x}.kev", meta.first_seq));
        if meta.closed {
            report.closed_files_checked += 1;
            check_hash(&path, meta.size, meta.sha256.as_deref(), &mut report);
        }
        match scan_events(&path) {
            Ok(scan) => {
                if expected_event_seq.is_some_and(|expected| expected != scan.first_seq) {
                    report
                        .errors
                        .push(format!("{}: event sequence gap", path.display()));
                }
                expected_event_seq = Some(scan.next_seq);
                if let Some(error) = scan.error {
                    report.errors.push(format!("{}: {error}", path.display()));
                }
                if meta.closed && scan.valid_len != meta.size {
                    report.errors.push(format!(
                        "{}: closed event length differs from manifest",
                        path.display()
                    ));
                }
                report.events_checked += scan.records;
            }
            Err(error) => report.errors.push(format!("{}: {error}", path.display())),
        }
    }
    report.ok = report.errors.is_empty();
    report
}

fn check_hash(
    path: &std::path::Path,
    size: u64,
    expected: Option<&str>,
    report: &mut VerifyReport,
) {
    match fs::metadata(path) {
        Ok(metadata) if metadata.len() == size => {}
        Ok(metadata) => report.errors.push(format!(
            "{}: size {} differs from manifest {size}",
            path.display(),
            metadata.len()
        )),
        Err(error) => {
            report.errors.push(format!("{}: {error}", path.display()));
            return;
        }
    }
    match expected {
        Some(expected) => match file_sha256(path) {
            Ok(actual) if actual == expected => {}
            Ok(actual) => report.errors.push(format!(
                "{}: SHA-256 {actual} differs from manifest {expected}",
                path.display()
            )),
            Err(error) => report.errors.push(format!("{}: {error}", path.display())),
        },
        None => report
            .errors
            .push(format!("{}: closed file has no SHA-256", path.display())),
    }
}
