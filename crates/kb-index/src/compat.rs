use crate::{
    etl::Etl,
    search::{SearchOrder, SearchParams, execute},
};
use kb_core::{
    compat::{CompatBuilder, CompatRecord},
    http::ApiError,
    store::{StoreError, StoreView},
};
use std::sync::Arc;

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
    params.limit = 200;
    loop {
        let response = {
            let searcher = etl.reader.searcher();
            let days = etl.day_index.read().expect("day index lock");
            execute(&searcher, &etl.fields, &days, &params)
                .map_err(|error| ApiError::internal(error.to_string()))?
        };
        let next = response.next;
        for summary in response.items {
            let Ok(id) = u32::try_from(summary.killmail_id) else {
                continue;
            };
            let Some(record) = builder.load(store, id).await.map_err(store_error)? else {
                continue;
            };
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
        let response = {
            let searcher = etl.reader.searcher();
            let days = etl.day_index.read().expect("day index lock");
            execute(&searcher, &etl.fields, &days, &params)
                .map_err(|error| ApiError::internal(error.to_string()))?
        };
        let next = response.next;
        for summary in response.items {
            let Ok(id) = u32::try_from(summary.killmail_id) else {
                continue;
            };
            let Some(record) = builder.load(store, id).await.map_err(store_error)? else {
                continue;
            };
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
