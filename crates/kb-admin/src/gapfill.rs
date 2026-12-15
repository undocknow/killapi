use crate::net::{body_bytes, client, ensure_success, get_with_retry};
use anyhow::{Context, Result, bail};
use arrow_array::{Array, FixedSizeBinaryArray, UInt32Array};
use kb_core::{
    http::Client,
    ids::{Hash20, KillId},
    store::{LocalStore, ReaderOpts, RemoteStore, StoreView},
};
use reqwest::header::USER_AGENT;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::Serialize;
use std::{collections::BTreeMap, path::PathBuf, str::FromStr, sync::Arc, time::Duration};

const HISTORY_LIMIT: usize = 128 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct GapfillOptions {
    pub base_url: String,
    pub ingest_url: String,
    pub store_view: String,
    pub internal_token_env: String,
    pub from: String,
    pub to: String,
    pub user_agent: String,
}

#[derive(Clone, Debug)]
pub struct PeerGapfillOptions {
    pub base_url: String,
    pub ingest_url: String,
    pub store_view: String,
    pub internal_token_env: String,
    pub from_pack: u32,
    pub to_pack: u32,
    pub user_agent: String,
}

#[derive(Debug, serde::Deserialize)]
struct PeerManifest {
    #[serde(default)]
    schema: u32,
    shards: Vec<PeerShard>,
}

#[derive(Debug, serde::Deserialize)]
struct PeerShard {
    pack: u32,
    r#gen: u32,
    url: String,
}

#[derive(Debug, Serialize)]
struct Pair {
    id: KillId,
    hash: Hash20,
}

#[derive(Debug, Serialize)]
struct Enqueue<'a> {
    source: &'static str,
    items: &'a [Pair],
}

#[derive(Debug, Default, serde::Deserialize)]
struct EnqueueResult {
    #[serde(default)]
    queued: u64,
    #[serde(default)]
    known: u64,
    #[serde(default)]
    pending: u64,
}

pub fn open_store_view(spec: &str, token: Option<Arc<str>>) -> Result<Arc<dyn StoreView>> {
    if let Some(path) = spec.strip_prefix("file:") {
        let path = PathBuf::from(path);
        let root = if path.join("MANIFEST.json").is_file() {
            path
        } else {
            path.join("store")
        };
        Ok(Arc::new(LocalStore::open(
            &root,
            ReaderOpts::default(),
            2,
            64,
        )?))
    } else {
        Ok(Arc::new(RemoteStore::with_token(spec, token)?))
    }
}

fn day(value: &str) -> Result<time::Date> {
    Ok(time::Date::parse(
        value,
        time::macros::format_description!("[year][month][day]"),
    )?)
}

fn days(from: &str, to: &str) -> Result<Vec<String>> {
    let start = day(from)?;
    let end = day(to)?;
    if start > end {
        bail!("--from must not be after --to")
    }
    let mut result = Vec::new();
    let mut current = start;
    loop {
        result.push(current.format(time::macros::format_description!("[year][month][day]"))?);
        if current == end {
            break;
        }
        current = current.next_day().context("date range overflow")?;
    }
    Ok(result)
}

async fn flush(
    client: &Client,
    user_agent: &str,
    items: &mut Vec<Pair>,
    totals: &mut EnqueueResult,
) -> Result<()> {
    if items.is_empty() {
        return Ok(());
    }
    let response = client
        .post("/internal/v1/enqueue")
        .header(USER_AGENT, user_agent)
        .json(&Enqueue {
            source: "gapfill",
            items,
        })
        .send()
        .await?;
    let response = ensure_success(response).await?;
    let result: EnqueueResult = serde_json::from_slice(&body_bytes(response, 1024 * 1024).await?)?;
    totals.queued += result.queued;
    totals.known += result.known;
    totals.pending += result.pending;
    items.clear();
    Ok(())
}

pub async fn run(options: GapfillOptions) -> Result<serde_json::Value> {
    let http = client(&options.user_agent)?;
    let token = std::env::var(&options.internal_token_env)
        .ok()
        .filter(|token| !token.is_empty())
        .map(Arc::from);
    let store = open_store_view(&options.store_view, token.clone())?;
    let ingest = Client::with_token(&options.ingest_url, token)?;
    let base_url = options.base_url.trim_end_matches('/');
    let dates = days(&options.from, &options.to)?;
    let mut totals = EnqueueResult::default();
    let mut stored = 0_u64;
    let mut missing = 0_u64;
    for (index, date) in dates.iter().enumerate() {
        if index != 0 {
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        let url = format!("{base_url}/history/{date}.json");
        let response = get_with_retry(|| http.get(&url))
            .await
            .with_context(|| format!("download R2Z2 history {date}"))?;
        let history: BTreeMap<String, String> = serde_json::from_slice(
            &body_bytes(ensure_success(response).await?, HISTORY_LIMIT).await?,
        )?;
        let mut batch = Vec::with_capacity(500);
        for (id, hash) in history {
            let id = KillId::from_str(&id).with_context(|| format!("invalid R2Z2 id {id}"))?;
            let hash = Hash20::from_hex(&hash).with_context(|| format!("invalid hash for {id}"))?;
            if store.has(id.0).await? {
                stored += 1;
                continue;
            }
            missing += 1;
            batch.push(Pair { id, hash });
            if batch.len() == 500 {
                flush(&ingest, &options.user_agent, &mut batch, &mut totals).await?;
            }
        }
        flush(&ingest, &options.user_agent, &mut batch, &mut totals).await?;
    }
    Ok(serde_json::json!({
        "days": dates.len(), "stored": stored, "missing": missing,
        "queued": totals.queued, "known": totals.known, "pending": totals.pending,
    }))
}

fn parquet_pairs(bytes: &[u8]) -> Result<Vec<Pair>> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))?;
    let projection = ProjectionMask::leaves(
        builder.metadata().file_metadata().schema_descr(),
        [0, 1],
    );
    let reader = builder.with_projection(projection).build()?;
    let mut pairs = Vec::new();
    for batch in reader {
        let batch = batch?;
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .context("killmail_id is not UINT32")?;
        let hashes = batch
            .column(1)
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .context("killmail_hash is not FIXED_LEN_BYTE_ARRAY(20)")?;
        if hashes.value_length() != 20 {
            bail!("killmail_hash has length {}", hashes.value_length());
        }
        for row in 0..batch.num_rows() {
            if ids.is_null(row) || hashes.is_null(row) {
                bail!("id and hash columns must not be null");
            }
            let mut hash = [0_u8; 20];
            hash.copy_from_slice(hashes.value(row));
            pairs.push(Pair {
                id: KillId::try_from(ids.value(row))?,
                hash: Hash20(hash),
            });
        }
    }
    Ok(pairs)
}

pub async fn run_peer(options: PeerGapfillOptions) -> Result<serde_json::Value> {
    if options.from_pack > options.to_pack {
        bail!("--from-pack must not be after --to-pack");
    }
    let http = client(&options.user_agent)?;
    let token = std::env::var(&options.internal_token_env)
        .ok()
        .filter(|token| !token.is_empty())
        .map(Arc::from);
    let store = open_store_view(&options.store_view, token.clone())?;
    let ingest = Client::with_token(&options.ingest_url, token)?;
    let base_url = options.base_url.trim_end_matches('/');
    let manifest_url = format!("{base_url}/v1/dump/manifest.json");
    let manifest: PeerManifest = serde_json::from_slice(
        &body_bytes(
            ensure_success(get_with_retry(|| http.get(&manifest_url)).await?).await?,
            HISTORY_LIMIT,
        )
        .await?,
    )?;
    if manifest.schema != 1 {
        bail!("unsupported dump schema {}", manifest.schema);
    }
    let mut shards = manifest.shards;
    shards.sort_by_key(|shard| shard.pack);
    let mut totals = EnqueueResult::default();
    let mut stored = 0_u64;
    let mut missing = 0_u64;
    let mut records = 0_u64;
    let mut packs = 0_u64;
    let mut generations = BTreeMap::new();
    for shard in shards
        .into_iter()
        .filter(|shard| shard.pack >= options.from_pack && shard.pack <= options.to_pack)
    {
        let url = if shard.url.starts_with("http://") || shard.url.starts_with("https://") {
            shard.url
        } else {
            format!("{base_url}/{}", shard.url.trim_start_matches('/'))
        };
        let bytes = body_bytes(
            ensure_success(get_with_retry(|| http.get(&url)).await?).await?,
            HISTORY_LIMIT,
        )
        .await?;
        let pairs = parquet_pairs(&bytes)?;
        packs += 1;
        generations.insert(shard.pack, shard.r#gen);
        records += pairs.len() as u64;
        let mut batch = Vec::with_capacity(500);
        for pair in pairs {
            if store.has(pair.id.0).await? {
                stored += 1;
                continue;
            }
            missing += 1;
            batch.push(pair);
            if batch.len() == 500 {
                flush(&ingest, &options.user_agent, &mut batch, &mut totals).await?;
            }
        }
        flush(&ingest, &options.user_agent, &mut batch, &mut totals).await?;
    }
    Ok(serde_json::json!({
        "packs": packs, "records": records, "stored": stored, "missing": missing,
        "generations": generations, "queued": totals.queued, "known": totals.known, "pending": totals.pending,
    }))
}
