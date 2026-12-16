use crate::net::{atomic_write, body_bytes, client, ensure_success, get_with_retry};
use anyhow::{Context, Result, bail};
use bytes::{Bytes, BytesMut};
use futures_util::{StreamExt, TryStreamExt, stream};
use kb_core::{
    http::Client,
    ids::Hash20,
    store::{MAX_BODY_BYTES, Record, encode_append_frame},
};
use kb_store::{
    AppendResult,
    engine::{MAX_APPEND_BYTES, MAX_APPEND_FRAMES},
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
    time::Duration,
};
use tokio::{sync::mpsc, task::JoinHandle};
use tokio_util::io::{StreamReader, SyncIoBridge};

pub const EVEREF_FMT: &str = "esi-killmail;;everef";
const TOTALS_LIMIT: usize = 4 * 1024 * 1024;
const FRAME_QUEUE: usize = 16;
const APPEND_RESPONSE_LIMIT: usize = 1024 * 1024;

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
    pub store_url: Option<String>,
    pub internal_token_env: String,
}

#[derive(Serialize, Deserialize)]
struct AppendResponse {
    results: Vec<AppendResult>,
}

enum FrameWriter {
    Stdout(std::io::BufWriter<std::io::Stdout>),
    Store {
        client: Client,
        user_agent: String,
        batch: BytesMut,
        frames: usize,
    },
}

impl FrameWriter {
    fn stdout() -> Self {
        Self::Stdout(std::io::BufWriter::new(std::io::stdout()))
    }

    fn store(client: Client, user_agent: String) -> Self {
        Self::Store {
            client,
            user_agent,
            batch: BytesMut::new(),
            frames: 0,
        }
    }

    async fn write(&mut self, frame: Bytes) -> Result<()> {
        match self {
            Self::Stdout(output) => output.write_all(&frame)?,
            Self::Store {
                client,
                user_agent,
                batch,
                frames,
            } => {
                if frame.len() > MAX_APPEND_BYTES {
                    bail!("frame exceeds {MAX_APPEND_BYTES} bytes")
                }
                if *frames == MAX_APPEND_FRAMES
                    || (!batch.is_empty() && batch.len() + frame.len() > MAX_APPEND_BYTES)
                {
                    flush_store(client, user_agent, batch, frames).await?;
                }
                batch.extend_from_slice(&frame);
                *frames += 1;
            }
        }
        Ok(())
    }

    async fn finish(&mut self) -> Result<()> {
        match self {
            Self::Stdout(output) => output.flush()?,
            Self::Store {
                client,
                user_agent,
                batch,
                frames,
            } => flush_store(client, user_agent, batch, frames).await?,
        }
        Ok(())
    }
}

async fn flush_store(
    client: &Client,
    user_agent: &str,
    batch: &mut BytesMut,
    frames: &mut usize,
) -> Result<()> {
    let frame_count = *frames;
    if frame_count == 0 {
        return Ok(());
    }
    let body = batch.split().freeze();
    *frames = 0;
    let response = get_with_retry(|| {
        client
            .post("/internal/v1/append")
            .header(header::USER_AGENT, user_agent)
            .body(body.clone())
            .timeout(Duration::from_secs(300))
    })
    .await
    .context("post store append")?;
    let response = ensure_success(response).await?;
    let response: AppendResponse = serde_json::from_slice(
        &body_bytes(response, APPEND_RESPONSE_LIMIT)
            .await
            .context("read store append response")?,
    )
    .context("decode store append response")?;
    if response.results.len() != frame_count {
        bail!(
            "store returned {} results for {frame_count} frames",
            response.results.len()
        )
    }
    for (index, result) in response.results.into_iter().enumerate() {
        match result.status.as_str() {
            "stored" | "duplicate" | "conflict" => {}
            "invalid" => bail!(
                "store rejected frame {index}: {}",
                result.reason.as_deref().unwrap_or("invalid frame")
            ),
            status => bail!("store returned unknown status {status} for frame {index}"),
        }
    }
    Ok(())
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

    let output = match options.store_url.as_deref() {
        Some(store_url) => {
            let token = std::env::var(&options.internal_token_env)
                .ok()
                .filter(|token| !token.is_empty())
                .map(Arc::from);
            let client = Client::with_token(store_url, token)
                .with_context(|| format!("create store client for {store_url}"))?;
            FrameWriter::store(client, options.user_agent.clone())
        }
        None => FrameWriter::stdout(),
    };
    let (sender, mut receiver) = mpsc::channel::<Bytes>(FRAME_QUEUE);
    let writer: JoinHandle<Result<u64>> = tokio::spawn(async move {
        let mut output = output;
        let mut written = 0_u64;
        while let Some(frame) = receiver.recv().await {
            output.write(frame).await?;
            written += 1;
        }
        output.finish().await?;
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
    let written = writer.await.context("frame writer task")??;
    result?;
    save_state(&options.state, &state)?;
    tracing::info!(frames = written, "backfill complete");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use kb_core::{
        http::{InternalAuth, Listeners, serve_all},
        store::{RemoteStore, StoreView, decode_append_frame},
    };
    use kb_store::{
        Config, Store,
        service::{WriterHandle, router},
    };
    use std::{io::Cursor, time::Duration};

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

    async fn wait_store_ready(client: &Client) {
        for _ in 0..100 {
            if let Ok(response) = client.get("/internal/v1/state").send().await
                && response.status().is_success()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("in-process store did not become ready");
    }

    fn live_frame(id: u32, body: Bytes) -> Bytes {
        encode_append_frame(
            &Record::new(id, Hash20([id as u8; 20]), 0, body),
            EVEREF_FMT,
        )
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn live_store_writer_batches_full_killmail_frames() {
        let temp = tempfile::tempdir().unwrap();
        let socket = temp.path().join("store.sock");
        let config = Config {
            data_dir: temp.path().join("data"),
            packs_dir: Some(temp.path().join("packs")),
            events_dir: Some(temp.path().join("events")),
            journal_dir: Some(temp.path().join("journal")),
            listen: Listeners(vec![format!("unix:{}", socket.display()).parse().unwrap()]),
            min_free_bytes: 0,
            group_commit_ms: 20,
            ..Config::default()
        };
        let store = Store::open(config.clone()).unwrap();
        let (writer, _writer_task) = WriterHandle::start(store);
        let app = router(writer.clone(), InternalAuth { token: None }, 0);
        let listeners = config.listen.clone();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            serve_all(&listeners, app, async {
                let _ = stop_rx.await;
            })
            .await
            .unwrap();
        });
        let base = format!("unix:{}", socket.display());
        let client = Client::new(&base).unwrap();
        wait_store_ready(&client).await;

        let mut output = FrameWriter::store(client, "backfill-test".to_owned());
        for id in 1..=1_001 {
            output
                .write(live_frame(id, Bytes::from_static(b"small")))
                .await
                .unwrap();
        }
        for id in 2_001..=2_003 {
            output
                .write(live_frame(id, Bytes::from(vec![7; 12 * 1024 * 1024])))
                .await
                .unwrap();
        }
        output.finish().await.unwrap();

        let remote = RemoteStore::new(&base).unwrap();
        assert_eq!(remote.high_seq().await.unwrap(), 1_004);
        assert_eq!(
            remote.get(1).await.unwrap().unwrap().body,
            Bytes::from_static(b"small")
        );
        assert_eq!(
            remote.get(2_003).await.unwrap().unwrap().body.len(),
            12 * 1024 * 1024
        );

        writer.shutdown().await.unwrap();
        stop_tx.send(()).unwrap();
        server.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn live_store_retries_transient_append_failure() {
        use axum::{
            Json, Router,
            extract::State,
            http::StatusCode,
            response::{IntoResponse, Response},
            routing::{get, post},
        };
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Clone)]
        struct Flaky {
            calls: Arc<AtomicUsize>,
        }

        async fn append(State(state): State<Flaky>) -> Response {
            if state.calls.fetch_add(1, Ordering::Relaxed) == 0 {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            Json(AppendResponse {
                results: vec![AppendResult {
                    status: "stored".into(),
                    seq: Some(1),
                    reason: None,
                }],
            })
            .into_response()
        }

        let address = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route("/internal/v1/append", post(append))
            .route("/internal/v1/state", get(|| async { StatusCode::OK }))
            .with_state(Flaky {
                calls: calls.clone(),
            });
        let listeners = Listeners(vec![format!("tcp:{address}").parse().unwrap()]);
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            serve_all(&listeners, app, async {
                let _ = stop_rx.await;
            })
            .await
            .unwrap();
        });
        let client = Client::new(&format!("http://{address}")).unwrap();
        wait_store_ready(&client).await;

        let mut output = FrameWriter::store(client, "retry-test".to_owned());
        output
            .write(live_frame(1, Bytes::from_static(b"body")))
            .await
            .unwrap();
        output.finish().await.unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 2);

        stop_tx.send(()).unwrap();
        server.await.unwrap();
    }
}
