use crate::{
    etl::Etl,
    search::{SearchOrder, SearchParams, execute},
};
use futures_util::{StreamExt, TryStreamExt};
use kb_core::{
    compat::{CompatBuilder, CompatRecord},
    http::ApiError,
    store::{StoreError, StoreView},
    summary::KillmailSummary,
};
use std::sync::Arc;

pub(crate) async fn execute_search(
    etl: &Etl,
    params: &SearchParams,
) -> Result<crate::search::SearchResponse, ApiError> {
    let searcher = etl.reader.searcher();
    let days = etl.day_snapshot();
    let fields = etl.fields;
    let params = params.clone();
    tokio::task::spawn_blocking(move || execute(&searcher, &fields, &days, &params))
        .await
        .map_err(|error| ApiError::internal(error.to_string()))?
        .map_err(|error| ApiError::internal(error.to_string()))
}

async fn load_records(
    store: &Arc<dyn StoreView>,
    builder: &CompatBuilder,
    summaries: Vec<KillmailSummary>,
) -> Result<Vec<CompatRecord>, ApiError> {
    let ids = summaries
        .iter()
        .filter_map(|summary| u32::try_from(summary.killmail_id).ok())
        .collect::<Vec<_>>();
    let records = store.get_many(&ids).await.map_err(store_error)?;
    let mut formats = std::collections::HashMap::new();
    for record in records.iter().flatten() {
        if !formats.contains_key(&record.fmt) {
            let format = store.format(record.fmt).await.map_err(store_error)?;
            formats.insert(record.fmt, format);
        }
    }
    let output = futures_util::stream::iter(records.into_iter().filter_map(|record| {
        record.map(|record| {
            let format = formats.get(&record.fmt).cloned().flatten();
            let builder = builder.clone();
            async move {
                tokio::task::spawn_blocking(move || builder.build_with_format_cache(record, format))
                    .await
                    .map_err(|error| ApiError::internal(error.to_string()))?
                    .map_err(store_error)
            }
        })
    }))
    .buffered(16)
    .try_collect::<Vec<_>>()
    .await?;
    Ok(output)
}

/// Read a cursor-paginated sequence of indexed records, optionally stopping
/// after a number of post-filter matches. Provider filters that are not in
/// Tantivy are applied after the same store/extractor representation used by
/// every other compatibility route.
pub(crate) async fn scan(
    etl: &Etl,
    store: &Arc<dyn StoreView>,
    builder: &CompatBuilder,
    mut params: SearchParams,
    take: Option<usize>,
    predicate: impl Fn(&CompatRecord) -> bool,
) -> Result<Vec<CompatRecord>, ApiError> {
    let mut output = Vec::new();
    params.limit = take.map_or(params.limit, |take| take.max(1).min(200));
    loop {
        let response = execute_search(etl, &params).await?;
        let next = response.next;
        for record in load_records(store, builder, response.items).await? {
            if predicate(&record) {
                output.push(record);
                if take.is_some_and(|take| output.len() >= take) {
                    return Ok(output);
                }
            }
        }
        let Some(next) = next else { break };
        match params.order {
            SearchOrder::Desc => params.before_id = Some(next),
            SearchOrder::Asc => params.after_id = Some(next),
        }
    }
    Ok(output)
}

/// Read at most `limit` records from the first cursor page query. Unlike
/// `scan`, this never follows `next`, so callers get a hard record cap.
pub(crate) async fn scan_head(
    etl: &Etl,
    store: &Arc<dyn StoreView>,
    builder: &CompatBuilder,
    mut params: SearchParams,
    limit: usize,
) -> Result<(Vec<CompatRecord>, bool), ApiError> {
    params.limit = limit.saturating_add(1).max(1);
    let response = execute_search(etl, &params).await?;
    let next = response.next;
    let mut records = load_records(store, builder, response.items).await?;
    let truncated = next.is_some() || records.len() > limit;
    records.truncate(limit);
    Ok((records, truncated))
}

pub(crate) async fn count(
    etl: &Etl,
    store: &Arc<dyn StoreView>,
    builder: &CompatBuilder,
    mut params: SearchParams,
    predicate: impl Fn(&CompatRecord) -> bool,
) -> Result<usize, ApiError> {
    let mut count = 0;
    params.limit = 200;
    loop {
        let response = execute_search(etl, &params).await?;
        let next = response.next;
        for record in load_records(store, builder, response.items).await? {
            if predicate(&record) {
                count += 1;
            }
        }
        let Some(next) = next else { break };
        match params.order {
            SearchOrder::Desc => params.before_id = Some(next),
            SearchOrder::Asc => params.after_id = Some(next),
        }
    }
    Ok(count)
}

pub(crate) fn store_error(error: StoreError) -> ApiError {
    match error {
        StoreError::Unavailable { retry_after } => {
            ApiError::unavailable("store I/O queue is unavailable", retry_after)
        }
        StoreError::PoolStopped => ApiError::unavailable("store I/O pool stopped", 1),
        StoreError::Remote {
            status: 0 | 503, ..
        }
        | StoreError::Io { .. } => ApiError::unavailable(error.to_string(), 1),
        _ => ApiError::internal(error.to_string()),
    }
}
