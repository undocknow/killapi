use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Query},
    http::StatusCode,
    response::IntoResponse,
    routing::get,
};
use bytes::Bytes;
use kb_core::{
    ids::{Hash20, KillId},
    store::{
        Event, FormatInfo, FormatOrigin, Record, RemoteState, RemoteStore, StoreView,
        encode_append_frame,
    },
};
use serde::Deserialize;
use std::{convert::Infallible, sync::Arc};

#[derive(Deserialize)]
struct EventQuery {
    after_seq: u64,
    limit: usize,
}

#[tokio::test]
async fn remote_store_uses_step_three_wire_formats() {
    let format = Arc::new(FormatInfo::new(
        1,
        "esi-killmail",
        Some("2020-01-01".into()),
        FormatOrigin::Esi,
    ));
    let record = Record {
        id: KillId(30_001),
        hash: Hash20([4; 20]),
        fmt: 1,
        ingested_at: 0,
        body: Bytes::from_static(b"{\"killmail_id\":30001}"),
    };
    let frame = encode_append_frame(&record, &format.fmt_key()).unwrap();
    let first = Event {
        seq: 1,
        ingested_at: 123,
        ..Event::record(1, &record)
    };
    let mut second_record = record.clone();
    second_record.id = KillId(30_002);
    let second = Event {
        seq: 2,
        ingested_at: 123,
        ..Event::record(2, &second_record)
    };
    let all_events = Arc::new(vec![first, second]);

    let formats = format.clone();
    let state = RemoteState {
        high_seq: 2,
        sealed_seq: 0,
        manifest_version: 7,
        unsealed_records: 2,
        free_bytes: 1_000,
        formats: vec![(*format).clone()],
        ..RemoteState::default()
    };
    let record_frame = frame.clone();
    let record_route = move |Path(id): Path<u32>| {
        let frame = record_frame.clone();
        async move {
            if id == 30_001 {
                (StatusCode::OK, frame).into_response()
            } else {
                StatusCode::NOT_FOUND.into_response()
            }
        }
    };
    let events = all_events.clone();
    let app = Router::new()
        .route(
            "/internal/v1/formats",
            get(move || {
                let formats = formats.clone();
                async move { Json(vec![(*formats).clone()]) }
            }),
        )
        .route(
            "/internal/v1/state",
            get(move || {
                let state = state.clone();
                async move { Json(state) }
            }),
        )
        .route(
            "/internal/v1/records/{id}",
            get(record_route.clone()).head(record_route),
        )
        .route(
            "/internal/v1/events",
            get(move |Query(query): Query<EventQuery>| {
                let events = events.clone();
                async move {
                    let mut bytes = Vec::new();
                    for event in events
                        .iter()
                        .filter(|event| event.seq > query.after_seq)
                        .take(query.limit)
                    {
                        bytes.extend_from_slice(&event.encode());
                    }
                    (StatusCode::OK, bytes)
                }
            }),
        )
        .route(
            "/internal/v1/packs/{pack}/frames",
            get(move || {
                let frame = frame.clone();
                async move { (StatusCode::OK, frame) }
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let store = RemoteStore::new(&format!("http://{address}")).unwrap();

    assert!(store.has(30_001).await.unwrap());
    assert!(!store.has(30_002).await.unwrap());
    assert_eq!(store.get(30_001).await.unwrap(), Some(record.clone()));
    assert_eq!(store.get(30_002).await.unwrap(), None);
    assert_eq!(store.high_seq().await.unwrap(), 2);
    assert_eq!(
        store.events_after(0, 1).await.unwrap(),
        vec![all_events[0].clone()]
    );
    assert_eq!(
        store.events_after(1, 10).await.unwrap(),
        vec![all_events[1].clone()]
    );
    assert!(store.events_after(2, 10).await.unwrap().is_empty());
    assert_eq!(store.iter_pack(0).await.unwrap(), vec![record.clone()]);
    let mut unsealed_expected = record;
    unsealed_expected.ingested_at = 123;
    // The second event's record is absent and is therefore omitted by the unsealed scan.
    assert_eq!(
        store.iter_unsealed().await.unwrap(),
        vec![unsealed_expected.clone()]
    );
    let unsealed_chunk = store.unsealed_chunk(None, 1).await.unwrap();
    assert_eq!(unsealed_chunk.records, vec![unsealed_expected]);
    assert_eq!(unsealed_chunk.next_id, Some(30_001));
    assert!(
        store
            .unsealed_chunk(Some(30_001), 1)
            .await
            .unwrap()
            .records
            .is_empty()
    );
    assert_eq!(store.formats().len(), 1);
    server.abort();
}

#[tokio::test]
async fn remote_pack_chunks_stream_frames_and_honor_cursors() {
    let format = Arc::new(FormatInfo::new(
        1,
        "esi-killmail",
        Some("2020-01-01".into()),
        FormatOrigin::Esi,
    ));
    let records = vec![
        Record::new(100, Hash20([1; 20]), 1, Bytes::from(vec![1; 1_024])),
        Record::new(101, Hash20([2; 20]), 1, Bytes::from(vec![2; 2_048])),
    ];
    let mut wire = Vec::new();
    for record in &records {
        wire.extend_from_slice(&encode_append_frame(record, &format.fmt_key()).unwrap());
    }
    let chunks: Vec<_> = wire.chunks(7).map(Bytes::copy_from_slice).collect();
    let formats = format.clone();
    let app = Router::new()
        .route(
            "/internal/v1/formats",
            get(move || {
                let formats = formats.clone();
                async move { Json(vec![(*formats).clone()]) }
            }),
        )
        .route(
            "/internal/v1/packs/{pack}/frames",
            get(move || {
                let chunks = chunks.clone();
                async move {
                    Body::from_stream(tokio_stream::iter(
                        chunks.into_iter().map(Ok::<_, Infallible>),
                    ))
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let store = RemoteStore::new(&format!("http://{address}")).unwrap();

    let first = store.pack_chunk(0, None, 1).await.unwrap();
    assert_eq!(first.records, [records[0].clone()]);
    assert_eq!(first.next_id, Some(100));
    let second = store.pack_chunk(0, Some(100), 1).await.unwrap();
    assert_eq!(second.records, [records[1].clone()]);
    assert_eq!(second.next_id, Some(101));
    assert!(
        store
            .pack_chunk(0, Some(101), 1)
            .await
            .unwrap()
            .records
            .is_empty()
    );
    assert_eq!(store.iter_pack(0).await.unwrap(), records);
    server.abort();
}
