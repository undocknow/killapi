use crate::net::{atomic_write, body_bytes, client, ensure_success, get_with_retry};
use anyhow::{Context, Result, bail};
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use kb_core::{
    ids::Hash20,
    store::{MAX_BODY_BYTES, Record, encode_append_frame},
};
use reqwest::{StatusCode, header};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;
use std::{
    collections::BTreeMap,
    fs,
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::{sync::mpsc, task::JoinHandle};
use tokio_util::io::{StreamReader, SyncIoBridge};

pub const EVEREF_FMT: &str = "esi-killmail;;everef";
const TOTALS_LIMIT: usize = 4 * 1024 * 1024;
const FRAME_QUEUE: usize = 16;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct DayState {
    count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
}

#[derive(Clone, Debug, Default)]
struct BackfillState {
    days: BTreeMap<String, DayState>,
}

#[derive(Clone, Debug)]
struct DayOutcome {
    day: String,
    count: u64,
    etag: Option<String>,
    records: u64,
}

#[derive(Clone, Debug)]
pub struct BackfillOptions {
    pub base_url: String,
    pub from: String,
    pub to: String,
    pub concurrency: usize,
    pub state: PathBuf,
    pub user_agent: String,
}

fn load_state(path: &Path) -> Result<BackfillState> {
    if !path.exists() {
        return Ok(BackfillState::default());
    }
    let bytes = fs::read(path).with_context(|| format!("read {}", path.display()))?;
    let root: serde_json::Value =
        serde_json::from_slice(&bytes).with_context(|| format!("decode {}", path.display()))?;
    let object = root
        .as_object()
        .context("backfill state must be a JSON object")?;
    let source = object
        .get("days")
        .and_then(serde_json::Value::as_object)
        .unwrap_or(object);
    let mut state = BackfillState::default();
    for (day, value) in source {
        if day == "etags" || day.len() != 8 || !day.bytes().all(|byte| byte.is_ascii_digit()) {
            continue;
        }
        let day_state = match value {
            serde_json::Value::Number(count) => DayState {
                count: count
                    .as_u64()
                    .context("backfill day count is not unsigned")?,
                etag: None,
            },
            serde_json::Value::Object(value) => DayState {
                count: value
                    .get("count")
                    .and_then(serde_json::Value::as_u64)
                    .context("backfill day count is missing")?,
                etag: value
                    .get("etag")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned),
            },
            _ => bail!("invalid backfill state for {day}"),
        };
        state.days.insert(day.clone(), day_state);
    }
    if let Some(etags) = object.get("etags").and_then(serde_json::Value::as_object) {
        for (day, etag) in etags {
            if let Some(day_state) = state.days.get_mut(day) {
                day_state.etag = Some(
                    etag.as_str()
                        .context("backfill etag is not a string")?
                        .to_owned(),
                );
            }
        }
    }
    Ok(state)
}

fn save_state(path: &Path, state: &BackfillState) -> Result<()> {
    let mut root = serde_json::Map::new();
    let mut etags = serde_json::Map::new();
    for (day, day_state) in &state.days {
        root.insert(day.clone(), serde_json::Value::from(day_state.count));
        if let Some(etag) = &day_state.etag {
            etags.insert(day.clone(), serde_json::Value::from(etag.clone()));
        }
    }
    if !etags.is_empty() {
        root.insert("etags".into(), serde_json::Value::Object(etags));
    }
    atomic_write(
        path,
        &serde_json::to_vec_pretty(&serde_json::Value::Object(root))?,
    )
}

fn parse_day(value: &str) -> Result<time::Date> {
    let format = time::macros::format_description!("[year]-[month]-[day]");
    Ok(time::Date::parse(value, &format)?)
}

fn compact_day(day: time::Date) -> String {
    day.format(time::macros::format_description!("[year][month][day]"))
        .expect("valid date")
}

fn dashed_day(day: time::Date) -> String {
    day.format(time::macros::format_description!("[year]-[month]-[day]"))
        .expect("valid date")
}

fn days(from: &str, to: &str) -> Result<Vec<time::Date>> {
    let start = parse_day(from)?;
    let end = parse_day(to)?;
    if start > end {
        bail!("--from must not be after --to")
    }
    let mut result = Vec::new();
    let mut current = start;
    loop {
        result.push(current);
        if current == end {
            break;
        }
        current = current.next_day().context("date range overflow")?;
    }
    Ok(result)
}

struct RawObject(Vec<(String, Box<RawValue>)>);

impl<'de> Deserialize<'de> for RawObject {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = RawObject;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a killmail JSON object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<RawObject, A::Error> {
                let mut fields = Vec::new();
                while let Some((key, value)) = map.next_entry::<String, Box<RawValue>>()? {
                    fields.push((key, value));
                }
                Ok(RawObject(fields))
            }
        }
        deserializer.deserialize_map(Visitor)
    }
}

/// Strip EVE Ref's wrapper keys without passing other values through Value.
pub fn reserialize_everef(body: &[u8], filename_id: u32) -> Result<(Hash20, Bytes)> {
    let object: RawObject = serde_json::from_slice(body).context("parse EVE Ref killmail")?;
    let mut id = None;
    let mut hash = None;
    let mut output = Vec::with_capacity(body.len());
    output.push(b'{');
    let mut first = true;
    for (key, value) in object.0 {
        match key.as_str() {
            "killmail_id" => {
                let parsed: u64 =
                    serde_json::from_str(value.get()).context("killmail_id is not an integer")?;
                if id.replace(parsed).is_some() {
                    bail!("duplicate killmail_id")
                }
            }
            "killmail_hash" => {
                let parsed: String =
                    serde_json::from_str(value.get()).context("killmail_hash is not a string")?;
                let parsed = Hash20::from_hex(&parsed).context("invalid killmail_hash")?;
                if hash.replace(parsed).is_some() {
                    bail!("duplicate killmail_hash")
                }
            }
            _ => {}
        }
        if key == "killmail_hash" || key == "http_last_modified" {
            continue;
        }
        if !first {
            output.push(b',');
        }
        first = false;
        serde_json::to_writer(&mut output, &key)?;
        output.push(b':');
        output.extend_from_slice(value.get().as_bytes());
    }
    output.push(b'}');
    let id = id.context("killmail_id is missing")?;
    if id != u64::from(filename_id) {
        bail!("killmail_id {id} does not match archive filename id {filename_id}");
    }
    Ok((
        hash.context("killmail_hash is missing")?,
        Bytes::from(output),
    ))
}

pub(crate) fn archive_filename_id(path: &Path) -> Option<u32> {
    let text = path.to_str()?.strip_prefix("./").unwrap_or(path.to_str()?);
    let name = text.strip_prefix("killmails/")?.strip_suffix(".json")?;
    if name.is_empty() || name.contains('/') || !name.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    name.parse::<u32>().ok().filter(|id| *id != 0)
}

fn extract_archive<R: Read>(reader: R, sender: mpsc::Sender<Bytes>) -> Result<u64> {
    let decoder = bzip2::read::MultiBzDecoder::new(reader);
    let mut archive = tar::Archive::new(decoder);
    let mut records = 0_u64;
    for entry in archive.entries().context("read tar entries")? {
        let mut entry = entry.context("read tar entry")?;
        if !entry.header().entry_type().is_file() {
            continue;
        }
        let path = entry.path().context("read tar member path")?.into_owned();
        let Some(id) = archive_filename_id(&path) else {
            continue;
        };
        let size = entry.size();
        if size > MAX_BODY_BYTES as u64 {
            bail!("{} exceeds {MAX_BODY_BYTES} bytes", path.display())
        }
        let mut body = Vec::with_capacity(size as usize);
        entry
            .read_to_end(&mut body)
            .with_context(|| format!("read {}", path.display()))?;
        if body.len() > MAX_BODY_BYTES {
            bail!("{} exceeds {MAX_BODY_BYTES} bytes", path.display())
        }
        let (hash, body) =
            reserialize_everef(&body, id).with_context(|| format!("decode {}", path.display()))?;
        let frame = encode_append_frame(&Record::new(id, hash, 0, body), EVEREF_FMT)?;
        sender
            .blocking_send(frame)
            .context("stdout frame writer stopped")?;
        records += 1;
    }
    Ok(records)
}

async fn download_day(
    http: reqwest::Client,
    base_url: Arc<str>,
    day: time::Date,
    count: u64,
    previous: Option<DayState>,
    sender: mpsc::Sender<Bytes>,
) -> Result<DayOutcome> {
    let dashed = dashed_day(day);
    let compact = compact_day(day);
    let year = dashed.get(0..4).context("invalid year")?;
    let url = format!("{base_url}/killmails/{year}/killmails-{dashed}.tar.bz2");
    let etag = previous.as_ref().and_then(|state| state.etag.clone());
    let request_etag = etag.clone();
    let response = get_with_retry(|| {
        let request = http.get(&url);
        if let Some(etag) = &request_etag {
            request.header(header::IF_NONE_MATCH, etag)
        } else {
            request
        }
    })
    .await
    .with_context(|| format!("download {dashed}"))?;
    if response.status() == StatusCode::NOT_MODIFIED {
        return Ok(DayOutcome {
            day: compact,
            count,
            etag,
            records: 0,
        });
    }
    let response = ensure_success(response).await?;
    let response_etag = response
        .headers()
        .get(header::ETAG)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let stream = response.bytes_stream().map_err(std::io::Error::other);
    let reader = StreamReader::new(stream);
    let records =
        tokio::task::spawn_blocking(move || extract_archive(SyncIoBridge::new(reader), sender))
            .await??;
    Ok(DayOutcome {
        day: compact,
        count,
        etag: response_etag,
        records,
    })
}

pub async fn run(options: BackfillOptions) -> Result<()> {
    if !(1..=4).contains(&options.concurrency) {
        bail!("--concurrency must be in 1..=4")
    }
    let http = client(&options.user_agent)?;
    let base_url: Arc<str> = Arc::from(options.base_url.trim_end_matches('/'));
    let totals_url = format!("{base_url}/killmails/totals.json");
    let response = get_with_retry(|| http.get(&totals_url))
        .await
        .context("download EVE Ref totals")?;
    let totals: BTreeMap<String, u64> =
        serde_json::from_slice(&body_bytes(ensure_success(response).await?, TOTALS_LIMIT).await?)?;
    let mut state = load_state(&options.state)?;
    let selected: Vec<_> = days(&options.from, &options.to)?
        .into_iter()
        .filter_map(|day| {
            let key = compact_day(day);
            let count = totals.get(&key).copied().unwrap_or(0);
            let previous = state.days.get(&key).cloned();
            (count > 0 && previous.as_ref().is_none_or(|old| old.count != count))
                .then_some((day, count, previous))
        })
        .collect();
    if selected.is_empty() {
        return Ok(());
    }

    let (sender, mut receiver) = mpsc::channel::<Bytes>(FRAME_QUEUE);
    let writer: JoinHandle<Result<u64>> = tokio::task::spawn_blocking(move || {
        let stdout = std::io::stdout();
        let mut output = std::io::BufWriter::new(stdout.lock());
        let mut written = 0_u64;
        while let Some(frame) = receiver.blocking_recv() {
            output.write_all(&frame)?;
            written += 1;
        }
        output.flush()?;
        Ok(written)
    });
    let concurrency = options.concurrency;
    let result = {
        let sender_for_work = sender.clone();
        let work = stream::iter(selected.into_iter().map(move |(day, count, previous)| {
            let http = http.clone();
            let base_url = base_url.clone();
            let sender = sender_for_work.clone();
            async move { download_day(http, base_url, day, count, previous, sender).await }
        }))
        .buffer_unordered(concurrency);
        futures_util::pin_mut!(work);
        let mut result = Ok(());
        while let Some(outcome) = work.next().await {
            match outcome {
                Ok(outcome) => {
                    tracing::info!(day = %outcome.day, records = outcome.records, "backfilled EVE Ref day");
                    state.days.insert(
                        outcome.day.clone(),
                        DayState {
                            count: outcome.count,
                            etag: outcome.etag,
                        },
                    );
                    if let Err(error) = save_state(&options.state, &state) {
                        result = Err(error);
                        break;
                    }
                }
                Err(error) => {
                    result = Err(error);
                    break;
                }
            }
        }
        result
    };
    drop(sender);
    let written = writer.await.context("stdout writer task")??;
    result?;
    tracing::info!(frames = written, "backfill complete");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use kb_core::store::decode_append_frame;
    use std::io::Cursor;

    #[test]
    fn raw_reserialization_preserves_order_and_number_bytes() {
        let input = br#"{"killmail_id":42,"victim":{"damage":5.0, "nested":[1, 2.00]},"killmail_hash":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA","http_last_modified":"yesterday","killmail_time":"2024-01-01T00:00:00Z"}"#;
        let (hash, body) = reserialize_everef(input, 42).unwrap();
        assert_eq!(hash.to_hex(), "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        assert_eq!(&body[..], br#"{"killmail_id":42,"victim":{"damage":5.0, "nested":[1, 2.00]},"killmail_time":"2024-01-01T00:00:00Z"}"#);
    }

    #[test]
    fn tar_bz2_becomes_exact_append_frames() {
        let body = br#"{"killmail_id":42,"killmail_hash":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","x":5.0,"http_last_modified":"x"}"#;
        let mut tar = tar::Builder::new(Vec::new());
        let mut header = tar::Header::new_gnu();
        header.set_size(body.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        tar.append_data(&mut header, "killmails/42.json", &body[..])
            .unwrap();
        let tar = tar.into_inner().unwrap();
        let mut encoder = bzip2::write::BzEncoder::new(Vec::new(), bzip2::Compression::default());
        encoder.write_all(&tar).unwrap();
        let compressed = encoder.finish().unwrap();
        let (sender, mut receiver) = mpsc::channel(2);
        let worker = std::thread::spawn(move || extract_archive(Cursor::new(compressed), sender));
        let frame = receiver.blocking_recv().unwrap();
        assert!(receiver.blocking_recv().is_none());
        assert_eq!(worker.join().unwrap().unwrap(), 1);
        let (record, fmt, used) = decode_append_frame(&frame).unwrap();
        assert_eq!(used, frame.len());
        assert_eq!(fmt, EVEREF_FMT);
        assert_eq!(record.id.0, 42);
        assert_eq!(
            record.hash.to_hex(),
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
        );
        assert_eq!(&record.body[..], br#"{"killmail_id":42,"x":5.0}"#);
    }
}
