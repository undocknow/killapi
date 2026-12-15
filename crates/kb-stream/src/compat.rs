use crate::StreamService;
use kb_core::{
    compat::{CompatBuilder, CompatRecord},
    http::ApiError,
    store::{Event, StoreError, StoreView},
};
use std::{collections::HashMap, sync::Arc};

pub(crate) async fn record(
    service: &StreamService,
    event: &Event,
) -> Result<Option<CompatRecord>, ApiError> {
    service
        .inner
        .compat
        .load(&service.inner.store, event.id)
        .await
        .map_err(store_error)
}

pub(crate) async fn for_each_record(
    store: &Arc<dyn StoreView>,
    builder: &CompatBuilder,
    mut visit: impl FnMut(CompatRecord) -> Result<(), ApiError>,
) -> Result<(), ApiError> {
    let status = store.status().await.map_err(store_error)?;
    let mut formats = HashMap::new();
    for pack in status.packs {
        visit_records(
            store,
            builder,
            store.iter_pack(pack.n).await.map_err(store_error)?,
            &mut formats,
            &mut visit,
        )
        .await?;
    }
    visit_records(
        store,
        builder,
        store.iter_unsealed().await.map_err(store_error)?,
        &mut formats,
        &mut visit,
    )
    .await
}

async fn visit_records(
    store: &Arc<dyn StoreView>,
    builder: &CompatBuilder,
    records: Vec<kb_core::store::Record>,
    formats: &mut HashMap<u16, kb_core::store::FormatInfo>,
    visit: &mut impl FnMut(CompatRecord) -> Result<(), ApiError>,
) -> Result<(), ApiError> {
    for record in records {
        let format = match formats.get(&record.fmt) {
            Some(format) => format.clone(),
            None => {
                let format = store
                    .format(record.fmt)
                    .await
                    .map_err(store_error)?
                    .ok_or_else(|| ApiError::internal("record format is absent"))?;
                formats.insert(record.fmt, format.clone());
                format
            }
        };
        if let Ok(record) = builder.build(record, format) {
            visit(record)?;
        }
    }
    Ok(())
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
