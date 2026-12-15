use crate::net::{atomic_write, body_bytes, client, ensure_success, get_with_retry};
use anyhow::{Context, Result, bail};
use kb_core::store::MAX_BODY_BYTES;
use serde_json::value::RawValue;
use std::{
    io::{Cursor, Read},
    path::PathBuf,
};

const MAX_ARCHIVE_BYTES: usize = 512 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct FixtureOptions {
    pub base_url: String,
    pub date: String,
    pub out: PathBuf,
    pub limit: usize,
    pub user_agent: String,
}

fn extract_archive<R: Read>(reader: R, limit: usize) -> Result<Vec<Box<RawValue>>> {
    let decoder = bzip2::read::MultiBzDecoder::new(reader);
    let mut archive = tar::Archive::new(decoder);
    let mut records = Vec::with_capacity(limit);
    for entry in archive.entries().context("read tar entries")? {
        if records.len() == limit {
            break;
        }
        let mut entry = entry.context("read tar entry")?;
        if !entry.header().entry_type().is_file() {
            continue;
        }
        let path = entry.path().context("read tar member path")?.into_owned();
        let Some(id) = crate::backfill::archive_filename_id(&path) else {
            continue;
        };
        if entry.size() > MAX_BODY_BYTES as u64 {
            bail!("{} exceeds {MAX_BODY_BYTES} bytes", path.display());
        }
        let mut body = Vec::with_capacity(entry.size() as usize);
        entry
            .read_to_end(&mut body)
            .with_context(|| format!("read {}", path.display()))?;
        let (_, body) = crate::backfill::reserialize_everef(&body, id)
            .with_context(|| format!("decode {}", path.display()))?;
        records.push(serde_json::from_slice(&body)?);
    }
    Ok(records)
}

pub async fn run(options: FixtureOptions) -> Result<serde_json::Value> {
    if !(1..=20).contains(&options.limit) {
        bail!("--limit must be in 1..=20");
    }
    let date = time::Date::parse(
        &options.date,
        time::macros::format_description!("[year]-[month]-[day]"),
    )?;
    let date = date
        .format(time::macros::format_description!("[year]-[month]-[day]"))
        .expect("valid date");
    let year = date.get(0..4).context("invalid year")?;
    let base_url = options.base_url.trim_end_matches('/');
    let url = format!("{base_url}/killmails/{year}/killmails-{date}.tar.bz2");
    let http = client(&options.user_agent)?;
    let response = get_with_retry(|| http.get(&url))
        .await
        .with_context(|| format!("download EVE Ref fixture day {date}"))?;
    let archive = body_bytes(ensure_success(response).await?, MAX_ARCHIVE_BYTES).await?;
    let limit = options.limit;
    let records =
        tokio::task::spawn_blocking(move || extract_archive(Cursor::new(archive), limit)).await??;
    let mut json = serde_json::to_vec_pretty(&records)?;
    json.push(b'\n');
    atomic_write(&options.out, &json)?;
    Ok(serde_json::json!({
        "date": date,
        "records": records.len(),
        "source": url,
        "path": options.out,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write as _;

    #[test]
    fn extracts_real_archive_members_without_wrapper_keys() {
        let mut tar_bytes = Vec::new();
        {
            let mut builder = tar::Builder::new(&mut tar_bytes);
            let body = br#"{"killmail_id":42,"killmail_time":"2008-01-01T00:00:00Z","solar_system_id":30000142,"victim":{"ship_type_id":587},"attackers":[],"killmail_hash":"0001020304050607080900010203040506070809","http_last_modified":"yesterday"}"#;
            let mut header = tar::Header::new_gnu();
            header.set_size(body.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder
                .append_data(&mut header, "killmails/42.json", &body[..])
                .unwrap();
            builder.finish().unwrap();
        }
        let mut compressed = bzip2::write::BzEncoder::new(Vec::new(), bzip2::Compression::best());
        compressed.write_all(&tar_bytes).unwrap();
        let compressed = compressed.finish().unwrap();
        let records = extract_archive(Cursor::new(compressed), 20).unwrap();
        assert_eq!(records.len(), 1);
        let value: serde_json::Value = serde_json::from_str(records[0].get()).unwrap();
        assert_eq!(value["killmail_id"], 42);
        assert!(value.get("killmail_hash").is_none());
        assert!(value.get("http_last_modified").is_none());
    }
}
