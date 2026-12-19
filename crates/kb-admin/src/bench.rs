use anyhow::{Context, Result, bail};
use bytes::{Bytes, BytesMut};
use futures_util::{Stream, StreamExt, stream::FuturesUnordered};
use kb_core::{
    http::Client,
    store::{Reader, ReaderOpts},
};
use rand::{Rng, seq::SliceRandom};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    io,
    net::Ipv4Addr,
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpStream, UnixStream},
    sync::Notify,
};

#[derive(Clone, Debug)]
pub struct LookupOptions {
    pub data_dir: PathBuf,
    pub n: usize,
    pub block_cache_bytes: u64,
    pub present: bool,
}

#[derive(Debug, Serialize)]
struct Measurement {
    n: usize,
    found: u64,
    p50_ms: f64,
    p99_ms: f64,
    ops_per_sec: f64,
}

fn percentile(sorted: &[Duration], numerator: usize) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let index = (sorted.len() * numerator)
        .div_ceil(100)
        .saturating_sub(1)
        .min(sorted.len() - 1);
    sorted[index].as_secs_f64() * 1000.0
}

fn measure(reader: &Reader, ids: &[u32]) -> Result<Measurement> {
    let mut samples = Vec::with_capacity(ids.len());
    let mut found = 0_u64;
    let start = Instant::now();
    for &id in ids {
        let before = Instant::now();
        if reader.get(id)?.is_some() {
            found += 1;
        }
        samples.push(before.elapsed());
    }
    let elapsed = start.elapsed().as_secs_f64();
    samples.sort_unstable();
    Ok(Measurement {
        n: ids.len(),
        found,
        p50_ms: percentile(&samples, 50),
        p99_ms: percentile(&samples, 99),
        ops_per_sec: if elapsed > 0.0 {
            ids.len() as f64 / elapsed
        } else {
            0.0
        },
    })
}

pub fn run(options: LookupOptions) -> Result<serde_json::Value> {
    if options.n == 0 {
        bail!("--n must be nonzero")
    }
    let root = if options.data_dir.join("MANIFEST.json").is_file() {
        options.data_dir.clone()
    } else {
        options.data_dir.join("store")
    };
    let reader = Arc::new(
        Reader::open(
            &root,
            ReaderOpts {
                block_cache_bytes: options.block_cache_bytes,
                ..ReaderOpts::default()
            },
        )
        .with_context(|| format!("open store {}", root.display()))?,
    );
    let state = reader.snapshot().state()?;
    if state.max_id == 0 {
        bail!("store contains no killmail ids")
    }
    let mut rng = rand::rng();
    let mut ids: Vec<u32> = if options.present {
        Vec::with_capacity(options.n.min(100_000))
    } else {
        (0..options.n)
            .map(|_| rng.random_range(1..=state.max_id))
            .collect()
    };
    if options.present {
        let mut seen = 0_u64;
        let mut sample = |id: u32, ids: &mut Vec<u32>, rng: &mut rand::rngs::ThreadRng| {
            seen += 1;
            if ids.len() < options.n {
                ids.push(id);
            } else {
                let slot = rng.random_range(0..seen);
                if slot < options.n as u64 {
                    ids[slot as usize] = id;
                }
            }
        };
        for pack in reader.snapshot().manifest().packs.clone() {
            for record in reader.iter_pack(pack.n)? {
                sample(record?.id.0, &mut ids, &mut rng);
            }
        }
        for record in reader.iter_unsealed()? {
            sample(record?.id.0, &mut ids, &mut rng);
        }
        if ids.is_empty() {
            bail!("store contains no present records")
        }
        ids.shuffle(&mut rng);
    }
    // A fresh Reader gives the cold pass a cold block cache; the second pass reuses it.
    let cold = measure(&reader, &ids)?;
    let warm = measure(&reader, &ids)?;
    Ok(serde_json::json!({"store": root, "present": options.present, "cold": cold, "warm": warm}))
}

#[derive(Clone, Debug)]
pub struct SseOptions {
    pub url: String,
    pub conns: usize,
    pub events: usize,
    pub pid: Option<u32>,
    pub rss_mb: u64,
    pub max_event_latency_ms: u64,
    pub heartbeat_timeout_secs: u64,
    pub start_file: Option<PathBuf>,
}

#[derive(Debug, Serialize)]
struct SseReport {
    conns: usize,
    events_per_connection: usize,
    connected: usize,
    failed: usize,
    heartbeat_connections: usize,
    max_event_latency_ms: f64,
    p99_event_latency_ms: f64,
    rss_bytes: Option<u64>,
    rss_limit_bytes: u64,
    rss_within_threshold: Option<bool>,
    ok: bool,
    failure_buckets: BTreeMap<&'static str, usize>,
    representative_errors: BTreeMap<&'static str, String>,
    errors: Vec<String>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum FailureKind {
    ConnectTimeout,
    ConnectRefused,
    Http429,
    BeforeFirstEvent,
    Lagged,
    ReadTimeout,
    Other,
}

impl FailureKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::ConnectTimeout => "connect_timeout",
            Self::ConnectRefused => "connect_refused",
            Self::Http429 => "http_429",
            Self::BeforeFirstEvent => "before_first_event",
            Self::Lagged => "lagged",
            Self::ReadTimeout => "read_timeout",
            Self::Other => "other",
        }
    }
}

#[derive(Debug)]
struct ConnectionFailure {
    kind: FailureKind,
    message: String,
    heartbeats: usize,
    max_event_latency_ms: f64,
}

impl ConnectionFailure {
    fn new(index: usize, kind: FailureKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: format!("connection {index}: {}", message.into()),
            heartbeats: 0,
            max_event_latency_ms: 0.0,
        }
    }
}

#[derive(Debug)]
struct SseConnection {
    heartbeats: usize,
    max_event_latency_ms: f64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum SseEvent {
    #[default]
    None,
    Killmail,
    Lagged,
    Other,
}

#[derive(Default)]
struct SseBlock {
    event: SseEvent,
    data: Bytes,
    heartbeat: bool,
}

fn parse_sse_block(bytes: Bytes) -> SseBlock {
    let mut block = SseBlock::default();
    for line in bytes.split(|byte| *byte == b'\n') {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if line == b": hb" {
            block.heartbeat = true;
        } else if let Some(value) = line.strip_prefix(b"event:") {
            let value = value.strip_prefix(b" ").unwrap_or(value);
            block.event = match value {
                b"killmail" => SseEvent::Killmail,
                b"lagged" => SseEvent::Lagged,
                _ => SseEvent::Other,
            };
        } else if let Some(value) = line.strip_prefix(b"data:") {
            let value = value.strip_prefix(b" ").unwrap_or(value);
            let value_start = value.as_ptr() as usize - bytes.as_ptr() as usize;
            if block.data.is_empty() {
                block.data = bytes.slice(value_start..value_start + value.len());
            } else {
                let mut joined = BytesMut::from(&block.data[..]);
                joined.extend_from_slice(b"\n");
                joined.extend_from_slice(value);
                block.data = joined.freeze();
            }
        }
    }
    block
}

fn take_sse_block(buffer: &mut BytesMut) -> Option<SseBlock> {
    let position = buffer
        .as_ref()
        .windows(2)
        .position(|window| window == b"\n\n")?;
    let block = buffer.split_to(position + 2).freeze();
    Some(parse_sse_block(block))
}

enum SseReadError {
    Io(io::Error),
    Reqwest(reqwest::Error),
}

impl SseReadError {
    fn is_timeout(&self) -> bool {
        match self {
            Self::Io(error) => error.kind() == io::ErrorKind::TimedOut,
            Self::Reqwest(error) => error.is_timeout(),
        }
    }
}

struct HttpBody<S> {
    stream: S,
    raw: BytesMut,
    chunked: bool,
    eof: bool,
}

impl<S: AsyncRead + Unpin> HttpBody<S> {
    fn new(stream: S) -> Self {
        Self {
            stream,
            raw: BytesMut::with_capacity(4_096),
            chunked: false,
            eof: false,
        }
    }

    async fn read_more(&mut self) -> Result<bool, io::Error> {
        let count = self.stream.read_buf(&mut self.raw).await?;
        if count == 0 {
            self.eof = true;
            Ok(false)
        } else {
            Ok(true)
        }
    }

    async fn read_headers(&mut self) -> Result<u16, io::Error> {
        loop {
            if let Some(position) = self.raw.windows(4).position(|window| window == b"\r\n\r\n") {
                let headers = self.raw.split_to(position + 4);
                let text = String::from_utf8_lossy(&headers);
                let status = text
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .and_then(|value| value.parse::<u16>().ok())
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "invalid HTTP status")
                    })?;
                self.chunked = text
                    .lines()
                    .any(|line| line.eq_ignore_ascii_case("transfer-encoding: chunked"));
                return Ok(status);
            }
            if self.raw.len() > 65_536 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "HTTP headers are too large",
                ));
            }
            if !self.read_more().await? {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "HTTP headers ended early",
                ));
            }
        }
    }

    async fn next_chunk(&mut self) -> Result<Option<Bytes>, io::Error> {
        if !self.chunked {
            if self.raw.is_empty() && !self.read_more().await? {
                return Ok(None);
            }
            if self.raw.is_empty() {
                return Ok(None);
            }
            return Ok(Some(self.raw.split_to(self.raw.len()).freeze()));
        }
        loop {
            if let Some(position) = self.raw.windows(2).position(|window| window == b"\r\n") {
                let line = self.raw.split_to(position + 2);
                let size = std::str::from_utf8(&line[..position])
                    .ok()
                    .and_then(|line| line.split(';').next())
                    .and_then(|line| usize::from_str_radix(line, 16).ok())
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "invalid HTTP chunk size")
                    })?;
                if size == 0 {
                    self.eof = true;
                    return Ok(None);
                }
                while self.raw.len() < size + 2 {
                    if !self.read_more().await? {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "HTTP chunk ended early",
                        ));
                    }
                }
                let chunk = self.raw.split_to(size).freeze();
                let end = self.raw.split_to(2);
                if &end[..] != b"\r\n" {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid HTTP chunk ending",
                    ));
                }
                return Ok(Some(chunk));
            }
            if !self.read_more().await? {
                return Ok(None);
            }
        }
    }
}

enum SseReader {
    Http(HttpBody<Box<dyn AsyncRead + Unpin + Send>>),
    Reqwest(Pin<Box<dyn Stream<Item = Result<Bytes, reqwest::Error>> + Send>>),
}

impl SseReader {
    async fn next_chunk(&mut self) -> Result<Option<Bytes>, SseReadError> {
        match self {
            Self::Http(body) => body.next_chunk().await.map_err(SseReadError::Io),
            Self::Reqwest(stream) => match stream.next().await {
                Some(chunk) => chunk.map(Some).map_err(SseReadError::Reqwest),
                None => Ok(None),
            },
        }
    }

    async fn connect(
        client: &Client,
        url: &str,
        ip: Ipv4Addr,
        index: usize,
    ) -> Result<(Self, u16), ConnectionFailure> {
        if let Some(path) = url.strip_prefix("unix:") {
            let stream = match UnixStream::connect(path).await {
                Ok(stream) => stream,
                Err(error) => {
                    let kind = if error.kind() == io::ErrorKind::ConnectionRefused {
                        FailureKind::ConnectRefused
                    } else {
                        FailureKind::Other
                    };
                    return Err(ConnectionFailure::new(index, kind, format!("{error:?}")));
                }
            };
            return connect_http(stream, ip, index).await;
        }
        if let Some(address) = url.strip_prefix("http://") {
            let stream = match TcpStream::connect(address.trim_end_matches('/')).await {
                Ok(stream) => stream,
                Err(error) => {
                    let kind = if error.kind() == io::ErrorKind::ConnectionRefused {
                        FailureKind::ConnectRefused
                    } else {
                        FailureKind::Other
                    };
                    return Err(ConnectionFailure::new(index, kind, format!("{error:?}")));
                }
            };
            return connect_http(stream, ip, index).await;
        }
        let response = client
            .get("/v1/stream")
            .header("accept", "text/event-stream")
            .header("x-real-ip", ip.to_string())
            .send()
            .await
            .map_err(|error| send_failure(index, error))?;
        let status = response.status().as_u16();
        Ok((Self::Reqwest(Box::pin(response.bytes_stream())), status))
    }
}

async fn connect_http<S>(
    mut stream: S,
    ip: Ipv4Addr,
    index: usize,
) -> Result<(SseReader, u16), ConnectionFailure>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let request = format!(
        "GET /v1/stream HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\nX-Real-IP: {ip}\r\nConnection: close\r\n\r\n"
    );
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|error| ConnectionFailure::new(index, FailureKind::Other, error.to_string()))?;
    let mut body = HttpBody::new(Box::new(stream) as Box<dyn AsyncRead + Unpin + Send>);
    let status = body
        .read_headers()
        .await
        .map_err(|error| ConnectionFailure::new(index, FailureKind::Other, error.to_string()))?;
    Ok((SseReader::Http(body), status))
}

async fn next_sse_block(
    stream: &mut SseReader,
    buffer: &mut BytesMut,
) -> Result<Option<SseBlock>, SseReadError> {
    loop {
        if let Some(block) = take_sse_block(buffer) {
            return Ok(Some(block));
        }
        match stream.next_chunk().await? {
            Some(chunk) => buffer.extend_from_slice(&chunk),
            None if buffer.is_empty() => return Ok(None),
            None => {
                let block = parse_sse_block(std::mem::take(buffer).freeze());
                return Ok(Some(block));
            }
        }
    }
}

fn send_failure(index: usize, error: reqwest::Error) -> ConnectionFailure {
    let kind = if error.is_timeout() {
        FailureKind::ConnectTimeout
    } else if error.is_connect() {
        FailureKind::ConnectRefused
    } else {
        FailureKind::Other
    };
    ConnectionFailure::new(index, kind, format!("{error:?}"))
}

fn read_failure(index: usize, events: usize, error: SseReadError) -> ConnectionFailure {
    let kind = if error.is_timeout() {
        FailureKind::ReadTimeout
    } else if events == 0 {
        FailureKind::BeforeFirstEvent
    } else {
        FailureKind::Other
    };
    let message = match error {
        SseReadError::Io(error) => format!("{error:?}"),
        SseReadError::Reqwest(error) => format!("{error:?}"),
    };
    ConnectionFailure::new(index, kind, message)
}

fn parse_event_seq(data: &[u8]) -> Option<u64> {
    let data = data.strip_prefix(b"{\"seq\":")?;
    let mut seq = 0_u64;
    let mut digits = 0_usize;
    for byte in data {
        if byte.is_ascii_digit() {
            seq = seq.checked_mul(10)?.checked_add(u64::from(byte - b'0'))?;
            digits += 1;
        } else {
            return (digits > 0 && (*byte == b',' || *byte == b'}')).then_some(seq);
        }
    }
    None
}

fn mark_ready(ready: &AtomicUsize, ready_notify: &Notify) {
    ready.fetch_add(1, Ordering::Relaxed);
    ready_notify.notify_one();
}

async fn run_sse_connection(
    client: Client,
    index: usize,
    options: &SseOptions,
    ready: Arc<AtomicUsize>,
    ready_notify: Arc<Notify>,
    start: Arc<Notify>,
    start_time: Arc<OnceLock<Instant>>,
) -> Result<SseConnection, ConnectionFailure> {
    let ip = Ipv4Addr::from(0x0a00_0001_u32 + index as u32);
    // Spread 100 connections per 100 ms while keeping all connections open for the run.
    tokio::time::sleep(Duration::from_millis((index / 100) as u64 * 100)).await;
    let (mut stream, status) = match SseReader::connect(&client, &options.url, ip, index).await {
        Ok(stream) => stream,
        Err(error) => {
            mark_ready(&ready, &ready_notify);
            return Err(error);
        }
    };
    if status != 200 {
        let kind = if status == reqwest::StatusCode::TOO_MANY_REQUESTS.as_u16() {
            FailureKind::Http429
        } else {
            FailureKind::Other
        };
        mark_ready(&ready, &ready_notify);
        return Err(ConnectionFailure::new(
            index,
            kind,
            format!("HTTP {status}"),
        ));
    }
    mark_ready(&ready, &ready_notify);
    start.notified().await;
    let start_time = start_time.get().copied().unwrap_or_else(Instant::now);
    let mut buffer = BytesMut::with_capacity(4_096);
    let mut events = 0_usize;
    let mut heartbeats = 0_usize;
    let mut last_seq = None;
    let mut last_event = start_time;
    let mut max_event_latency_ms = 0.0_f64;
    let mut latency_failure = None;
    while events < options.events || heartbeats == 0 {
        let block = if let Some(block) = take_sse_block(&mut buffer) {
            Some(block)
        } else {
            match tokio::time::timeout(
                Duration::from_secs(options.heartbeat_timeout_secs),
                next_sse_block(&mut stream, &mut buffer),
            )
            .await
            {
                Ok(result) => result.map_err(|error| read_failure(index, events, error))?,
                Err(_) => {
                    return Err(ConnectionFailure::new(
                        index,
                        FailureKind::ReadTimeout,
                        "timed out waiting for SSE",
                    ));
                }
            }
        };
        let Some(block) = block else {
            let kind = if events == 0 {
                FailureKind::BeforeFirstEvent
            } else {
                FailureKind::Other
            };
            return Err(ConnectionFailure::new(
                index,
                kind,
                format!("closed after {events} events"),
            ));
        };
        if block.heartbeat {
            heartbeats += 1;
            continue;
        }
        if block.event == SseEvent::Lagged {
            return Err(ConnectionFailure::new(
                index,
                FailureKind::Lagged,
                "server sent event: lagged",
            ));
        }
        if block.event != SseEvent::Killmail {
            continue;
        }
        let seq = parse_event_seq(&block.data).ok_or_else(|| {
            ConnectionFailure::new(index, FailureKind::Other, "event has no valid seq")
        })?;
        if last_seq.is_some_and(|previous| seq <= previous) {
            return Err(ConnectionFailure::new(
                index,
                FailureKind::Other,
                format!("duplicate or out-of-order seq {seq}"),
            ));
        }
        last_seq = Some(seq);
        events += 1;
        let now = Instant::now();
        let latency = now.duration_since(last_event).as_secs_f64() * 1000.0;
        max_event_latency_ms = max_event_latency_ms.max(latency);
        last_event = now;
        if latency > options.max_event_latency_ms as f64 && latency_failure.is_none() {
            latency_failure = Some(ConnectionFailure::new(
                index,
                FailureKind::Other,
                format!(
                    "event {events} latency {latency:.3} ms exceeded {} ms",
                    options.max_event_latency_ms
                ),
            ));
        }
    }
    if let Some(mut failure) = latency_failure {
        failure.heartbeats = heartbeats;
        failure.max_event_latency_ms = max_event_latency_ms;
        Err(failure)
    } else {
        Ok(SseConnection {
            heartbeats,
            max_event_latency_ms,
        })
    }
}

fn read_rss(pid: u32) -> Result<u64> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status"))
        .with_context(|| format!("read RSS for pid {pid}"))?;
    let line = status
        .lines()
        .find(|line| line.starts_with("VmRSS:"))
        .context("VmRSS is absent")?;
    let kib = line
        .split_whitespace()
        .nth(1)
        .context("VmRSS value is absent")?
        .parse::<u64>()?;
    Ok(kib * 1024)
}

pub async fn run_sse(options: SseOptions) -> Result<serde_json::Value> {
    if options.conns == 0 || options.events == 0 {
        bail!("--conns and --events must be nonzero");
    }
    if options.heartbeat_timeout_secs == 0 {
        bail!("--heartbeat-timeout-secs must be nonzero");
    }
    let client = Client::new(&options.url)?;
    let options = Arc::new(options);
    let ready = Arc::new(AtomicUsize::new(0));
    let ready_notify = Arc::new(Notify::new());
    let start = Arc::new(Notify::new());
    let start_time = Arc::new(OnceLock::new());
    let mut tasks = FuturesUnordered::new();
    for index in 0..options.conns {
        let client = client.clone();
        let options = Arc::clone(&options);
        let ready = Arc::clone(&ready);
        let ready_notify = Arc::clone(&ready_notify);
        let start = Arc::clone(&start);
        let start_time = Arc::clone(&start_time);
        tasks.push(tokio::spawn(async move {
            run_sse_connection(
                client,
                index,
                &options,
                ready,
                ready_notify,
                start,
                start_time,
            )
            .await
        }));
    }
    let coordinator = tokio::spawn({
        let ready = Arc::clone(&ready);
        let ready_notify = Arc::clone(&ready_notify);
        let start = Arc::clone(&start);
        let start_time = Arc::clone(&start_time);
        let start_file = options.start_file.clone();
        let conns = options.conns;
        async move {
            while ready.load(Ordering::Acquire) < conns {
                ready_notify.notified().await;
            }
            let _ = start_time.set(Instant::now());
            let result = if let Some(path) = start_file {
                std::fs::write(path, b"start").map_err(|error| error.to_string())
            } else {
                Ok(())
            };
            start.notify_waiters();
            result
        }
    });
    let mut connected = 0_usize;
    let mut heartbeat_connections = 0_usize;
    let mut failed = 0_usize;
    let mut max_event_latency_ms = 0.0_f64;
    let mut max_latencies = Vec::with_capacity(options.conns);
    let mut errors = Vec::new();
    let mut failure_buckets = BTreeMap::new();
    let mut representative_errors = BTreeMap::new();
    while let Some(result) = tasks.next().await {
        match result {
            Ok(Ok(connection)) => {
                connected += 1;
                heartbeat_connections += usize::from(connection.heartbeats > 0);
                max_event_latency_ms = max_event_latency_ms.max(connection.max_event_latency_ms);
                max_latencies.push(Duration::from_secs_f64(
                    connection.max_event_latency_ms / 1000.0,
                ));
            }
            Ok(Err(error)) => {
                failed += 1;
                heartbeat_connections += usize::from(error.heartbeats > 0);
                max_event_latency_ms = max_event_latency_ms.max(error.max_event_latency_ms);
                max_latencies.push(Duration::from_secs_f64(error.max_event_latency_ms / 1000.0));
                let kind = error.kind.as_str();
                *failure_buckets.entry(kind).or_insert(0) += 1;
                representative_errors
                    .entry(kind)
                    .or_insert_with(|| error.message.clone());
                if errors.len() < 20 {
                    errors.push(error.message);
                }
            }
            Err(error) => {
                failed += 1;
                *failure_buckets
                    .entry(FailureKind::Other.as_str())
                    .or_insert(0) += 1;
                representative_errors
                    .entry(FailureKind::Other.as_str())
                    .or_insert_with(|| error.to_string());
                if errors.len() < 20 {
                    errors.push(error.to_string());
                }
            }
        }
    }
    coordinator
        .await
        .context("benchmark coordinator")?
        .map_err(|error| anyhow::anyhow!(error))?;
    max_latencies.sort_unstable();
    let p99_event_latency_ms = percentile(&max_latencies, 99);
    let rss_bytes = options.pid.map(read_rss).transpose()?;
    let rss_limit_bytes = options.rss_mb * 1024 * 1024;
    let rss_within_threshold = rss_bytes.map(|rss| rss <= rss_limit_bytes);
    let ok = failed == 0
        && connected == options.conns
        && heartbeat_connections == options.conns
        && rss_within_threshold.unwrap_or(true);
    Ok(serde_json::json!(SseReport {
        conns: options.conns,
        events_per_connection: options.events,
        connected,
        failed,
        heartbeat_connections,
        max_event_latency_ms,
        p99_event_latency_ms,
        rss_bytes,
        rss_limit_bytes,
        rss_within_threshold,
        ok,
        failure_buckets,
        representative_errors,
        errors,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sse_parser_handles_comments_data_and_crlf() {
        let block = parse_sse_block(Bytes::from_static(b": hb\n\n"));
        assert!(block.heartbeat);
        let block = parse_sse_block(Bytes::from_static(
            b"event: killmail\r\ndata: {\"seq\":7}\r\n",
        ));
        assert_eq!(block.event, SseEvent::Killmail);
        assert_eq!(&block.data[..], b"{\"seq\":7}");
        assert_eq!(parse_event_seq(&block.data), Some(7));
        assert_eq!(
            parse_event_seq(b"{\"seq\":18446744073709551615}"),
            Some(u64::MAX)
        );
        assert_eq!(parse_event_seq(b"{\"seq\":18446744073709551616}"), None);
    }

    #[test]
    fn percentiles_use_actual_samples() {
        let samples = [
            Duration::from_micros(1),
            Duration::from_micros(2),
            Duration::from_micros(100),
        ];
        assert_eq!(percentile(&samples, 50), 0.002);
        assert_eq!(percentile(&samples, 99), 0.1);
        assert_eq!(percentile(&[], 50), 0.0);
    }
}
