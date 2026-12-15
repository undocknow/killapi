use crate::{AppState, api_store_error};
use arrow_array::{
    ArrayRef, FixedSizeBinaryArray, RecordBatch, TimestampSecondArray, UInt16Array, UInt32Array,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use axum::{
    body::Body,
    extract::{Path, State},
    http::{HeaderValue, header},
    response::{IntoResponse, Response},
    Json,
};
use futures_util::future::{BoxFuture, FutureExt, Shared};
use kb_core::{
    dims::Dims,
    extract::ExtractorRegistry,
    http::{ApiError, CacheControl},
    store::{FormatInfo, PackMeta, StoreError, StoreView, now},
};
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
};
use serde::Serialize;
use std::{
    collections::HashMap,
    fs::{self, File},
    path::{Path as FsPath, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{sync::Semaphore, time::timeout};

const PARQUET_CONTENT_TYPE: &str = "application/vnd.apache.parquet";
const PACK_CHUNK_BYTES: usize = 16 * 1024 * 1024;
const GENERATION_WAIT: Duration = Duration::from_secs(30);
const SWEEP_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);
static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

type DumpResult = Result<Arc<ShardFile>, DumpError>;
type DumpJob = Shared<BoxFuture<'static, DumpResult>>;

#[derive(Clone)]
pub struct DumpState {
    root: Arc<PathBuf>,
    jobs: Arc<Mutex<HashMap<(u32, u32), DumpJob>>>,
    semaphore: Arc<Semaphore>,
}

#[derive(Clone, Debug)]
struct ShardFile {
    path: PathBuf,
}

#[derive(Clone, Debug)]
enum DumpError {
    Store(StoreError),
    Message(String),
    Timeout,
}

impl DumpState {
    pub fn new(root: PathBuf, concurrency: usize) -> Self {
        Self {
            root: Arc::new(root),
            jobs: Arc::new(Mutex::new(HashMap::new())),
            semaphore: Arc::new(Semaphore::new(concurrency.max(1))),
        }
    }

    fn ids_dir(&self) -> PathBuf {
        self.root.join("ids")
    }

    fn shard_path(&self, pack: u32, generation: u32) -> PathBuf {
        self.ids_dir().join(shard_filename(pack, generation))
    }

    async fn get_or_generate(
        &self,
        store: Arc<dyn StoreView>,
        pack: PackMeta,
        formats: Vec<FormatInfo>,
    ) -> DumpResult {
        let key = (pack.n, pack.generation);
        let job = {
            let mut jobs = self.jobs.lock().expect("dump jobs lock");
            if let Some(job) = jobs.get(&key) {
                job.clone()
            } else {
                let state = self.clone();
                let job = async move { state.generate(store, pack, formats).await }
                    .boxed()
                    .shared();
                // Keep generation alive when the request that started it reaches its wait limit.
                tokio::spawn(job.clone());
                jobs.insert(key, job.clone());
                job
            }
        };
        timeout(GENERATION_WAIT, job)
            .await
            .map_err(|_| DumpError::Timeout)?
    }

    async fn generate(
        &self,
        store: Arc<dyn StoreView>,
        pack: PackMeta,
        formats: Vec<FormatInfo>,
    ) -> DumpResult {
        let _permit = self
            .semaphore
            .acquire()
            .await
            .map_err(|error| DumpError::Message(format!("dump generation semaphore: {error}")))?;
        let path = self.shard_path(pack.n, pack.generation);
        if path.is_file() {
            return Ok(Arc::new(ShardFile { path }));
        }
        let mut records = Vec::new();
        let mut after_id = None;
        loop {
            let chunk = store
                .pack_chunk(pack.n, after_id, PACK_CHUNK_BYTES)
                .await
                .map_err(DumpError::Store)?;
            let next_id = chunk.next_id;
            records.extend(chunk.records);
            if next_id.is_none() || next_id == Some(u32::MAX) {
                break;
            }
            after_id = next_id;
        }
        let output = path.clone();
        tokio::task::spawn_blocking(move || write_parquet(&output, records, formats))
            .await
            .map_err(|error| DumpError::Message(format!("dump generation task: {error}")))?
            .map(Arc::new)
    }
}

#[derive(Serialize)]
struct DumpManifest {
    store_id: String,
    generated_at: u32,
    schema: u16,
    shards: Vec<DumpShard>,
}

#[derive(Serialize)]
struct DumpShard {
    pack: u32,
    r#gen: u32,
    records: u32,
    min_id: u32,
    max_id: u32,
    bytes: u64,
    url: String,
}

pub async fn manifest(State(state): State<AppState>) -> Result<Response, ApiError> {
    let status = state.store.status().await.map_err(api_store_error)?;
    let shards = status
        .packs
        .iter()
        .map(|pack| {
            let bytes = fs::metadata(state.dump.shard_path(pack.n, pack.generation))
                .map(|metadata| metadata.len())
                .unwrap_or(0);
            DumpShard {
                pack: pack.n,
                r#gen: pack.generation,
                records: pack.records,
                min_id: pack.min_id,
                max_id: pack.max_id,
                bytes,
                url: format!(
                    "/v1/dump/ids/{}",
                    shard_filename(pack.n, pack.generation)
                ),
            }
        })
        .collect();
    let manifest = DumpManifest {
        store_id: status.store_id,
        generated_at: now(),
        schema: 1,
        shards,
    };
    let mut response = Json(manifest).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        CacheControl::public(60).header_value(),
    );
    Ok(response)
}

pub async fn shard(
    State(state): State<AppState>,
    Path(filename): Path<String>,
) -> Result<Response, ApiError> {
    let (pack, generation) = parse_shard_filename(&filename)
        .ok_or_else(|| ApiError::bad_request("invalid dump shard name"))?;
    let status = state.store.status().await.map_err(api_store_error)?;
    let Some(current) = status.packs.iter().find(|candidate| candidate.n == pack) else {
        return Err(ApiError::not_found("dump pack is not sealed"));
    };
    if current.generation != generation {
        return Err(ApiError::not_found("dump shard generation is not current"));
    }
    let shard = state
        .dump
        .get_or_generate(state.store.clone(), current.clone(), status.formats)
        .await
        .map_err(dump_error)?;
    let bytes = tokio::fs::read(&shard.path).await.map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            ApiError::not_found("dump shard is not present")
        } else {
            ApiError::internal(format!("read dump shard: {error}"))
        }
    })?;
    let mut response = Response::new(Body::from(bytes));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(PARQUET_CONTENT_TYPE),
    );
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        CacheControl::immutable().header_value(),
    );
    Ok(response)
}

fn dump_error(error: DumpError) -> ApiError {
    match error {
        DumpError::Store(error) => api_store_error(error),
        DumpError::Message(message) => ApiError::internal(message),
        DumpError::Timeout => {
            ApiError::unavailable("dump shard generation is still running", 5)
        }
    }
}

fn shard_filename(pack: u32, generation: u32) -> String {
    format!("{pack:06}.{generation:04}.parquet")
}

fn parse_shard_filename(filename: &str) -> Option<(u32, u32)> {
    let stem = filename.strip_suffix(".parquet")?;
    let (pack, generation) = stem.split_once('.')?;
    if generation.contains('.') || pack.is_empty() || generation.is_empty() {
        return None;
    }
    let pack = pack.parse::<u32>().ok()?;
    let generation = generation.parse::<u32>().ok()?;
    (filename == shard_filename(pack, generation)).then_some((pack, generation))
}

fn write_parquet(
    path: &FsPath,
    records: Vec<kb_core::store::Record>,
    formats: Vec<FormatInfo>,
) -> Result<ShardFile, DumpError> {
    let parent = path
        .parent()
        .ok_or_else(|| DumpError::Message("dump shard has no parent directory".into()))?;
    fs::create_dir_all(parent)
        .map_err(|error| DumpError::Message(format!("create dump directory: {error}")))?;
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("shard.parquet");
    let temporary = parent.join(format!(
        ".{name}.{}.{}.tmp",
        std::process::id(),
        TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ));
    let result = write_parquet_file(&temporary, records, formats).and_then(|()| {
        fs::rename(&temporary, path)
            .map_err(|error| DumpError::Message(format!("rename dump shard: {error}")))?;
        File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| DumpError::Message(format!("sync dump directory: {error}")))?;
        Ok(ShardFile {
            path: path.to_path_buf(),
        })
    });
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

fn write_parquet_file(
    path: &FsPath,
    records: Vec<kb_core::store::Record>,
    formats: Vec<FormatInfo>,
) -> Result<(), DumpError> {
    let row_count = records.len();
    let mut records = records;
    records.sort_unstable_by_key(|record| record.id.0);
    let formats = formats
        .into_iter()
        .map(|format| (format.id, format))
        .collect::<HashMap<_, _>>();
    let registry = ExtractorRegistry::new();
    let dims = Dims::default();
    let mut ids = Vec::with_capacity(row_count);
    let mut hashes = Vec::with_capacity(row_count);
    let mut fmts = Vec::with_capacity(row_count);
    let mut times = Vec::with_capacity(row_count);
    let mut systems = Vec::with_capacity(row_count);
    for record in records {
        let extracted = formats
            .get(&record.fmt)
            .and_then(|format| registry.extract(format, &record.body, &dims).ok());
        ids.push(record.id.0);
        hashes.push(record.hash.0);
        fmts.push(record.fmt);
        times.push(extracted.as_ref().map(|value| i64::from(value.time)));
        systems.push(
            extracted
                .as_ref()
                .and_then(|value| u32::try_from(value.system).ok()),
        );
    }

    let schema = Arc::new(Schema::new(vec![
        Field::new("killmail_id", DataType::UInt32, false),
        Field::new("killmail_hash", DataType::FixedSizeBinary(20), false),
        Field::new("fmt", DataType::UInt16, false),
        Field::new(
            "killmail_time",
            DataType::Timestamp(TimeUnit::Second, Some("UTC".into())),
            true,
        ),
        Field::new("solar_system_id", DataType::UInt32, true),
    ]));
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(UInt32Array::from(ids)),
        Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                hashes.into_iter().map(Some),
                20,
            )
                .map_err(|error| DumpError::Message(format!("build dump hashes: {error}")))?,
        ),
        Arc::new(UInt16Array::from(fmts)),
        Arc::new(TimestampSecondArray::from(times).with_timezone("UTC")),
        Arc::new(UInt32Array::from(systems)),
    ];
    let batch = RecordBatch::try_new(schema.clone(), arrays)
        .map_err(|error| DumpError::Message(format!("build dump record batch: {error}")))?;
    let zstd = ZstdLevel::try_new(3)
        .map_err(|error| DumpError::Message(format!("configure dump compression: {error}")))?;
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(zstd))
        .set_max_row_group_size(row_count.max(1))
        .build();
    let file = File::create(path)
        .map_err(|error| DumpError::Message(format!("create dump shard: {error}")))?;
    let mut writer = ArrowWriter::try_new(file, schema, Some(properties))
        .map_err(|error| DumpError::Message(format!("create dump writer: {error}")))?;
    writer
        .write(&batch)
        .map_err(|error| DumpError::Message(format!("write dump shard: {error}")))?;
    writer
        .close()
        .map_err(|error| DumpError::Message(format!("finish dump shard: {error}")))?;
    File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(|error| DumpError::Message(format!("sync dump shard: {error}")))?;
    Ok(())
}

pub async fn sweep(state: DumpState, store: Arc<dyn StoreView>) {
    let mut interval = tokio::time::interval(SWEEP_INTERVAL);
    loop {
        interval.tick().await;
        if let Err(error) = sweep_once(&state, &store).await {
            tracing::warn!(%error, "sweep stale dump shards");
        }
    }
}

async fn sweep_once(state: &DumpState, store: &Arc<dyn StoreView>) -> Result<(), StoreError> {
    let status = store.status().await?;
    let current = status
        .packs
        .iter()
        .map(|pack| (pack.n, pack.generation))
        .collect::<HashMap<_, _>>();
    let mut entries = match tokio::fs::read_dir(state.ids_dir()).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(StoreError::io(error)),
    };
    while let Some(entry) = entries.next_entry().await.map_err(StoreError::io)? {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some((pack, generation)) = parse_shard_filename(name) else {
            continue;
        };
        if current.get(&pack) != Some(&generation) {
            tokio::fs::remove_file(entry.path())
                .await
                .map_err(StoreError::io)?;
        }
    }
    Ok(())
}
