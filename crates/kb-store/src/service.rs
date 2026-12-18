use crate::config::{Config, next_seal_epoch};
use crate::engine::{
    AppendResult, MAX_APPEND_BYTES, ParsedFrame, SealBatch, SealResult, SealStep, Store,
    decode_append_frames,
};
use axum::body::{Body, to_bytes};
use axum::extract::{Path, Query, Request, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::{Bytes, BytesMut};
use kb_core::http::{
    ApiError, InternalAuth, require_internal, serve_all, serve_metrics, shutdown_signal,
};
use kb_core::store::{FormatRegistry, Reader, RemoteState, StoreError, encode_append_frame, now};
use serde::Deserialize;
use std::collections::VecDeque;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

const EVENT_CONTENT_TYPE: &str = "application/octet-stream";

enum Command {
    Append {
        frames: Vec<ParsedFrame>,
        reply: oneshot::Sender<Result<Vec<AppendResult>, StoreError>>,
    },
    Seal {
        reply: oneshot::Sender<Result<(), StoreError>>,
    },
    Shutdown {
        reply: oneshot::Sender<Result<(), StoreError>>,
    },
}

#[derive(Clone)]
pub struct WriterHandle {
    sender: mpsc::Sender<Command>,
    reader: Arc<Reader>,
    formats: Arc<RwLock<FormatRegistry>>,
}

impl WriterHandle {
    pub fn start(store: Store) -> (Self, JoinHandle<()>) {
        let (sender, receiver) = mpsc::channel(256);
        let handle = Self {
            sender,
            reader: store.reader().clone(),
            formats: store.format_registry(),
        };
        let task = tokio::spawn(run_writer(store, receiver));
        (handle, task)
    }

    pub fn reader(&self) -> &Arc<Reader> {
        &self.reader
    }

    pub async fn append(&self, frames: Vec<ParsedFrame>) -> Result<Vec<AppendResult>, StoreError> {
        let (reply, response) = oneshot::channel();
        self.sender
            .send(Command::Append { frames, reply })
            .await
            .map_err(|_| StoreError::Unavailable { retry_after: 1 })?;
        response
            .await
            .map_err(|_| StoreError::Unavailable { retry_after: 1 })?
    }

    pub async fn seal_now(&self) -> Result<(), StoreError> {
        let (reply, response) = oneshot::channel();
        self.sender
            .send(Command::Seal { reply })
            .await
            .map_err(|_| StoreError::Unavailable { retry_after: 1 })?;
        response
            .await
            .map_err(|_| StoreError::Unavailable { retry_after: 1 })?
    }

    pub async fn shutdown(&self) -> Result<(), StoreError> {
        let (reply, response) = oneshot::channel();
        self.sender
            .send(Command::Shutdown { reply })
            .await
            .map_err(|_| StoreError::Unavailable { retry_after: 1 })?;
        response
            .await
            .map_err(|_| StoreError::Unavailable { retry_after: 1 })?
    }
}

fn run_blocking<R>(operation: impl FnOnce() -> R) -> R {
    if matches!(
        tokio::runtime::Handle::current().runtime_flavor(),
        tokio::runtime::RuntimeFlavor::MultiThread
    ) {
        tokio::task::block_in_place(operation)
    } else {
        operation()
    }
}

struct SealJob {
    batch: SealBatch,
    task: JoinHandle<Result<SealResult, StoreError>>,
}

enum SealProgress {
    Job(SealJob),
    Finished,
    Idle,
}

fn advance_seal(store: &mut Store) -> Result<SealProgress, StoreError> {
    match store.next_seal_step()? {
        SealStep::Build(batch) => {
            let builder = store.seal_builder();
            let journals = batch.journals.clone();
            let task = tokio::task::spawn_blocking(move || builder.build(journals));
            Ok(SealProgress::Job(SealJob { batch, task }))
        }
        SealStep::Finish => {
            store.finish_seal()?;
            Ok(SealProgress::Finished)
        }
        SealStep::Idle => Ok(SealProgress::Idle),
    }
}

async fn drive_seal(
    store: &mut Store,
    job: &mut Option<SealJob>,
    waiters: &mut Vec<oneshot::Sender<Result<(), StoreError>>>,
) -> Result<(), StoreError> {
    if job.as_ref().is_some_and(|job| job.task.is_finished()) {
        let active = job.take().expect("finished seal job");
        let result = active
            .task
            .await
            .map_err(|error| StoreError::invalid(format!("seal task: {error}")));
        match result {
            Ok(Ok(result)) => {
                if let Err(error) =
                    store.commit_seal_batch(result.builds, &result.sealed_files, result.sealed_seq)
                {
                    store.retry_seal_batch(active.batch);
                    return Err(error);
                }
            }
            Ok(Err(error)) => {
                store.retry_seal_batch(active.batch);
                return Err(error);
            }
            Err(error) => {
                store.retry_seal_batch(active.batch);
                return Err(error);
            }
        }
    }
    while job.is_none() && store.seal_in_progress() {
        match advance_seal(store)? {
            SealProgress::Job(next) => *job = Some(next),
            SealProgress::Finished | SealProgress::Idle => break,
        }
    }
    if !store.seal_in_progress() {
        for reply in waiters.drain(..) {
            let _ = reply.send(Ok(()));
        }
    }
    Ok(())
}

fn report_seal_error(
    store: &Store,
    waiters: &mut Vec<oneshot::Sender<Result<(), StoreError>>>,
    error: &StoreError,
) {
    if store.seal_in_progress() {
        tracing::error!(%error, "background seal failed; retrying");
    } else {
        for reply in waiters.drain(..) {
            let _ = reply.send(Err(error.clone()));
        }
    }
}

async fn run_writer(mut store: Store, mut receiver: mpsc::Receiver<Command>) {
    if let Err(error) = store.seal_scheduled(false) {
        tracing::error!(%error, "startup sealing failed");
    }
    let group_delay = Duration::from_millis(store_config_group_ms(&store));
    let group_max = store_config_group_max(&store);
    let seal_at = store_config_seal_at(&store).to_owned();
    let seal_bytes = store_config_seal_bytes(&store);
    let mut next_seal = next_seal_epoch(now(), &seal_at).expect("validated seal time");
    let mut last_event_sync = tokio::time::Instant::now();
    let mut tick = tokio::time::interval(Duration::from_millis(200));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut deferred = VecDeque::new();
    let mut seal_job = None;
    let mut seal_waiters = Vec::new();
    let mut shutdown: Option<oneshot::Sender<Result<(), StoreError>>> = None;
    loop {
        if shutdown.is_some() && seal_job.is_none() && !store.seal_in_progress() {
            let result = store.sync_events();
            if let Some(reply) = shutdown.take() {
                let _ = reply.send(result);
            }
            break;
        }
        let command = if let Some(command) = deferred.pop_front() {
            Some(command)
        } else {
            tokio::select! {
                command = receiver.recv() => command,
                _ = tick.tick() => {
                    if let Err(error) = run_blocking(|| maintenance(&mut store, &seal_at, &mut next_seal, seal_bytes, &mut last_event_sync)) {
                        tracing::error!(%error, "store maintenance failed");
                    }
                    if let Err(error) = drive_seal(&mut store, &mut seal_job, &mut seal_waiters).await {
                        report_seal_error(&store, &mut seal_waiters, &error);
                    }
                    continue;
                }
            }
        };
        let Some(command) = command else {
            if seal_job.is_some() || store.seal_in_progress() {
                if let Err(error) = drive_seal(&mut store, &mut seal_job, &mut seal_waiters).await {
                    report_seal_error(&store, &mut seal_waiters, &error);
                }
                continue;
            }
            if let Err(error) = store.sync_events() {
                tracing::error!(%error, "final event sync failed");
            }
            break;
        };
        match command {
            Command::Append { frames, reply } => {
                let mut replies = vec![reply];
                let mut batches = vec![frames];
                let mut count = batches[0].len();
                let deadline = tokio::time::Instant::now() + group_delay;
                // A small append should not pay the full group delay when no peer is queued.
                while count < group_max && !receiver.is_empty() {
                    tokio::select! {
                        command = receiver.recv() => {
                            match command {
                                Some(Command::Append { frames, reply }) => {
                                    count += frames.len();
                                    batches.push(frames);
                                    replies.push(reply);
                                }
                                Some(command) => deferred.push_back(command),
                                None => break,
                            }
                        }
                        _ = tokio::time::sleep_until(deadline) => break,
                    }
                    if tokio::time::Instant::now() >= deadline {
                        break;
                    }
                }
                match run_blocking(|| store.append_batch(batches)) {
                    Ok(results) => {
                        for (reply, result) in replies.into_iter().zip(results) {
                            let _ = reply.send(Ok(result));
                        }
                    }
                    Err(error) => {
                        for reply in replies {
                            let _ = reply.send(Err(error.clone()));
                        }
                    }
                }
            }
            Command::Seal { reply } => match store.start_seal(true) {
                Ok(()) => seal_waiters.push(reply),
                Err(error) => {
                    let _ = reply.send(Err(error));
                }
            },
            Command::Shutdown { reply } => shutdown = Some(reply),
        }
        if let Err(error) = drive_seal(&mut store, &mut seal_job, &mut seal_waiters).await {
            report_seal_error(&store, &mut seal_waiters, &error);
        }
    }
}

fn maintenance(
    store: &mut Store,
    seal_at: &str,
    next_seal: &mut u64,
    seal_bytes: u64,
    last_event_sync: &mut tokio::time::Instant,
) -> Result<(), StoreError> {
    if last_event_sync.elapsed() >= Duration::from_secs(1) {
        store.sync_events()?;
        *last_event_sync = tokio::time::Instant::now();
    }
    let size_triggered = store.unsealed_bytes() > seal_bytes && !store.seal_in_progress();
    if size_triggered || now() as u64 >= *next_seal {
        store.seal_scheduled(size_triggered)?;
        *next_seal = next_seal_epoch(now(), seal_at)
            .map_err(|error| StoreError::invalid(error.to_string()))?;
    }
    Ok(())
}

// Accessors keep the writer task independent of public engine internals.
fn store_config_group_ms(store: &Store) -> u64 {
    store.config().group_commit_ms
}
fn store_config_group_max(store: &Store) -> usize {
    store.config().group_commit_max
}
fn store_config_seal_at(store: &Store) -> &str {
    &store.config().seal_at_utc
}
fn store_config_seal_bytes(store: &Store) -> u64 {
    store.config().seal_unsealed_bytes
}

#[derive(Clone)]
struct AppState {
    writer: WriterHandle,
    min_free_bytes: u64,
}

async fn store_io<T>(
    operation: impl FnOnce() -> Result<T, StoreError> + Send + 'static,
) -> Result<T, ApiError>
where
    T: Send + 'static,
{
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(|error| ApiError::internal(format!("store I/O task: {error}")))?
        .map_err(api_store_error)
}

#[derive(Deserialize)]
struct EventsQuery {
    #[serde(default)]
    after_seq: u64,
    #[serde(default = "default_event_limit")]
    limit: usize,
}

fn default_event_limit() -> usize {
    5_000
}

#[derive(Deserialize)]
struct PackFramesQuery {
    after_id: Option<u32>,
    max_bytes: Option<usize>,
}

#[derive(serde::Serialize)]
struct AppendResponse {
    results: Vec<AppendResult>,
}

pub fn router(writer: WriterHandle, auth: InternalAuth, min_free_bytes: u64) -> Router {
    let app_state = AppState {
        writer,
        min_free_bytes,
    };
    Router::new()
        .route("/internal/v1/formats", get(formats))
        .route("/internal/v1/state", get(state))
        .route("/internal/v1/events", get(events))
        .route("/internal/v1/records", post(records))
        .route("/internal/v1/records/{id}", get(record).head(record_head))
        .route("/internal/v1/packs/{pack}/frames", get(pack_frames))
        .route("/internal/v1/append", post(append))
        .layer(middleware::from_fn_with_state(auth, require_internal))
        .with_state(app_state)
}

async fn formats(State(state): State<AppState>) -> Json<Vec<kb_core::store::FormatInfo>> {
    Json(
        state
            .writer
            .formats
            .read()
            .expect("format registry lock")
            .formats()
            .to_vec(),
    )
}

async fn state(State(state): State<AppState>) -> Result<Json<RemoteState>, ApiError> {
    let reader = state.writer.reader.clone();
    let formats = state
        .writer
        .formats
        .read()
        .expect("format registry lock")
        .formats()
        .to_vec();
    let (mut remote, free) = store_io(move || {
        let snapshot = reader.try_snapshot()?;
        let free = free_bytes(&state)?;
        Ok((snapshot.state()?, free))
    })
    .await?;
    remote.free_bytes = free;
    remote.formats = formats;
    Ok(Json(remote))
}

async fn events(
    State(state): State<AppState>,
    Query(query): Query<EventsQuery>,
) -> Result<Response, ApiError> {
    let limit = query.limit.min(5_000);
    let reader = state.writer.reader.clone();
    let events = store_io(move || reader.events_after(query.after_seq, limit)).await?;
    let mut bytes = BytesMut::with_capacity(events.len() * kb_core::store::EVENT_RECORD_BYTES);
    for event in events {
        bytes.extend_from_slice(&event.encode());
    }
    Ok(with_content_type(bytes.freeze(), EVENT_CONTENT_TYPE))
}

async fn records(
    State(state): State<AppState>,
    Json(ids): Json<Vec<u32>>,
) -> Result<Response, ApiError> {
    if ids.len() > 2_000 {
        return Err(ApiError::bad_request("at most 2000 record ids per batch"));
    }
    let reader = state.writer.reader.clone();
    let formats = state.writer.formats.clone();
    let bytes = store_io(move || {
        let registry = formats.read().expect("format registry lock");
        let mut bytes = BytesMut::new();
        for id in ids {
            let Some(record) = reader.get(id)? else {
                continue;
            };
            let format = registry
                .get(record.fmt)
                .ok_or_else(|| StoreError::invalid("record format is absent"))?;
            bytes.extend_from_slice(&encode_append_frame(&record, &format.fmt_key())?);
        }
        Ok(bytes.freeze())
    })
    .await?;
    Ok(with_content_type(bytes, EVENT_CONTENT_TYPE))
}

async fn record(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let reader = state.writer.reader.clone();
    let record = store_io(move || reader.get(id))
        .await?
        .ok_or_else(|| ApiError::not_found("killmail is not present"))?;
    let fmt_key = {
        let registry = state.writer.formats.read().expect("format registry lock");
        registry
            .get(record.fmt)
            .ok_or_else(|| ApiError::internal("record format is absent"))?
            .fmt_key()
    };
    let frame = encode_append_frame(&record, &fmt_key).map_err(api_store_error)?;
    Ok(with_content_type(frame, EVENT_CONTENT_TYPE))
}

async fn record_head(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let reader = state.writer.reader.clone();
    let exists = store_io(move || {
        let snapshot = reader.try_snapshot()?;
        Ok(snapshot.has(id))
    })
    .await?;
    if exists {
        Ok(StatusCode::OK.into_response())
    } else {
        Err(ApiError::not_found("killmail is not present"))
    }
}

async fn pack_frames(
    State(state): State<AppState>,
    Path(pack): Path<String>,
    Query(query): Query<PackFramesQuery>,
) -> Result<Response, ApiError> {
    let pack_no = pack
        .parse::<u32>()
        .map_err(|_| ApiError::bad_request("invalid pack number"))?;
    let reader = state.writer.reader.clone();
    let formats = state.writer.formats.clone();
    let bytes = store_io(move || {
        let snapshot = reader.try_snapshot()?;
        let chunk = snapshot.pack_chunk(
            pack_no,
            query.after_id,
            query.max_bytes.unwrap_or(usize::MAX),
        )?;
        let registry = formats.read().expect("format registry lock");
        let mut bytes = BytesMut::new();
        for record in chunk.records {
            let format = registry
                .get(record.fmt)
                .ok_or_else(|| StoreError::invalid("record format is absent"))?;
            bytes.extend_from_slice(&encode_append_frame(&record, &format.fmt_key())?);
        }
        Ok(bytes.freeze())
    })
    .await?;
    Ok(with_content_type(bytes, EVENT_CONTENT_TYPE))
}

async fn append(State(state): State<AppState>, request: Request) -> Result<Response, ApiError> {
    let body = to_bytes(request.into_body(), MAX_APPEND_BYTES + 1)
        .await
        .map_err(|_| {
            ApiError::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "payload_too_large",
                "append body exceeds 32 MiB",
            )
        })?;
    if body.len() > MAX_APPEND_BYTES {
        return Err(ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
            "append body exceeds 32 MiB",
        ));
    }
    if free_bytes(&state).map_err(api_store_error)? < state.min_free_bytes {
        return Err(ApiError::unavailable(
            "store free space is below min_free_bytes",
            60,
        ));
    }
    let frames = tokio::task::spawn_blocking(move || decode_append_frames(&body))
        .await
        .map_err(|error| ApiError::internal(format!("append decode task: {error}")))?
        .map_err(ApiError::bad_request)?;
    let results = state.writer.append(frames).await.map_err(api_store_error)?;
    Ok(Json(AppendResponse { results }).into_response())
}

fn free_bytes(state: &AppState) -> Result<u64, StoreError> {
    // The writer owns no mutable state for statvfs; any store path is sufficient.
    let paths = state.writer.reader.paths();
    let mut minimum = u64::MAX;
    for path in [&paths.journal, &paths.events, &paths.packs] {
        let stats = rustix::fs::statvfs(path).map_err(|error| {
            StoreError::io_at(
                path,
                std::io::Error::from_raw_os_error(error.raw_os_error()),
            )
        })?;
        minimum = minimum
            .min((stats.f_bavail as u128 * stats.f_frsize as u128).min(u64::MAX as u128) as u64);
    }
    Ok(minimum)
}

fn parse_id(value: &str) -> Result<u32, ApiError> {
    value
        .parse::<kb_core::ids::KillId>()
        .map(|id| id.0)
        .map_err(|error| ApiError::bad_request(error.to_string()))
}

fn with_content_type(bytes: Bytes, content_type: &'static str) -> Response {
    let mut response = Body::from(bytes).into_response();
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    response
}

fn api_store_error(error: StoreError) -> ApiError {
    match error {
        StoreError::Unavailable { retry_after } => {
            ApiError::unavailable("store I/O queue is full", retry_after)
        }
        StoreError::Invalid(message) => ApiError::bad_request(message),
        StoreError::Remote { .. } => ApiError::internal(error.to_string()),
        _ => ApiError::unavailable(error.to_string(), 1),
    }
}

pub async fn serve(config: Config, store: Store) -> anyhow::Result<()> {
    let auth = InternalAuth::from_env(&config.internal_token_env, &config.listen)?;
    let min_free_bytes = config.min_free_bytes;
    let metrics = kb_core::http::metrics_recorder()?;
    let metrics_task = tokio::spawn(serve_metrics(
        config.metrics_listen,
        metrics,
        shutdown_signal(),
    ));
    let (writer, writer_task) = WriterHandle::start(store);
    let app = router(writer.clone(), auth, min_free_bytes);
    let serving = serve_all(&config.listen, app, shutdown_signal()).await;
    let shutdown = writer.shutdown().await;
    let writer_result = writer_task.await;
    let metrics_result = metrics_task.await;
    serving?;
    shutdown?;
    writer_result?;
    metrics_result??;
    Ok(())
}
