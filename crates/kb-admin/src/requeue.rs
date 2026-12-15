use anyhow::{Context, Result, bail};
use kb_core::extract::quarantine_path;
use std::{
    collections::BTreeSet,
    fs::File,
    io::{BufRead as _, BufReader},
    path::PathBuf,
};

#[derive(Clone, Debug)]
pub struct RequeueOptions {
    pub data_dir: PathBuf,
    pub tier: String,
}

/// Read a tier's quarantine log and return each valid killmail id once, in
/// first-seen order. The caller writes this stream to the rebuilt tier's input.
pub fn run(options: RequeueOptions) -> Result<Vec<u64>> {
    let path = quarantine_path(&options.data_dir, &options.tier);
    let file = match File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error).with_context(|| format!("open {}", path.display())),
    };
    let mut seen = BTreeSet::new();
    let mut ids = Vec::new();
    for (index, line) in BufReader::new(file).lines().enumerate() {
        let line = line.with_context(|| format!("read {} line {}", path.display(), index + 1))?;
        if line.is_empty() {
            continue;
        }
        let line = line.strip_suffix('\r').unwrap_or(&line);
        let Some((id, reason)) = line.split_once('\t') else {
            bail!("{} line {} is missing a tab", path.display(), index + 1);
        };
        if reason.is_empty() {
            bail!("{} line {} has an empty reason", path.display(), index + 1);
        }
        let id = id
            .parse::<u64>()
            .with_context(|| format!("{} line {} has an invalid id", path.display(), index + 1))?;
        if seen.insert(id) {
            ids.push(id);
        }
    }
    Ok(ids)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replays_unique_ids_and_validates_entries() {
        let temp = tempfile::tempdir().unwrap();
        let path = quarantine_path(temp.path(), "index");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"42\tmissing_required\n7\tbad_json\n42\tbad_value\n").unwrap();
        let ids = run(RequeueOptions {
            data_dir: temp.path().to_owned(),
            tier: "index".into(),
        })
        .unwrap();
        assert_eq!(ids, [42, 7]);

        std::fs::write(&path, b"not-a-number\tbad_json\n").unwrap();
        assert!(
            run(RequeueOptions {
                data_dir: temp.path().to_owned(),
                tier: "index".into(),
            })
            .is_err()
        );
    }

    #[test]
    fn absent_log_has_nothing_to_replay() {
        let temp = tempfile::tempdir().unwrap();
        assert!(
            run(RequeueOptions {
                data_dir: temp.path().to_owned(),
                tier: "olap".into(),
            })
            .unwrap()
            .is_empty()
        );
    }
}
