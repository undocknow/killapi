use crate::{StreamService, compat};
use axum::{
    Router,
    body::Body,
    extract::{Query, State as AxumState},
    http::{HeaderValue, StatusCode, header},
    response::Response,
    routing::get,
};
use kb_core::{compat::CompatRecord, dims::Dims, store::Event};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use tokio::{
    sync::Notify,
    time::{Duration, Instant, sleep_until},
};

const PING_INTERVAL: Duration = Duration::from_secs(25);
const SESSION_TTL: Duration = Duration::from_secs(60);
const MAX_SESSIONS: usize = 100_000;
const MAX_SESSION_PACKETS: usize = 1_024;
const SEPARATOR: char = '\u{1e}';

#[derive(Clone, Default)]
pub struct State {
    inner: Arc<Inner>,
}

#[derive(Default)]
struct Inner {
    sessions: Mutex<HashMap<String, Arc<Session>>>,
    next_sid: AtomicU64,
}

struct Session {
    queue: Mutex<VecDeque<String>>,
    notify: Notify,
    closed: AtomicBool,
    touched: Mutex<Instant>,
}

impl Session {
    fn touch(&self) {
        *self.touched.lock().expect("SocketKill session timestamp") = Instant::now();
    }

    fn send(&self, packet: String) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let mut queue = self.queue.lock().expect("SocketKill session queue");
        if queue.len() >= MAX_SESSION_PACKETS {
            queue.pop_front();
        }
        queue.push_back(packet);
        self.notify.notify_one();
    }

    fn drain(&self) -> String {
        let mut queue = self.queue.lock().expect("SocketKill session queue");
        let Some(first) = queue.pop_front() else {
            return String::new();
        };
        let mut packets = first;
        for packet in queue.drain(..) {
            packets.push(SEPARATOR);
            packets.push_str(&packet);
        }
        packets
    }
}

impl State {
    fn open(&self) -> (String, Arc<Session>) {
        let sid = format!(
            "{:020x}",
            self.inner.next_sid.fetch_add(1, Ordering::Relaxed)
        );
        let session = Arc::new(Session {
            queue: Mutex::new(VecDeque::new()),
            notify: Notify::new(),
            closed: AtomicBool::new(false),
            touched: Mutex::new(Instant::now()),
        });
        let mut sessions = self.inner.sessions.lock().expect("SocketKill sessions");
        let now = Instant::now();
        sessions.retain(|_, session| {
            !session.closed.load(Ordering::Acquire)
                && now.duration_since(
                    *session
                        .touched
                        .lock()
                        .expect("SocketKill session timestamp"),
                ) < SESSION_TTL
        });
        if sessions.len() >= MAX_SESSIONS {
            let oldest = sessions
                .iter()
                .min_by_key(|(_, session)| {
                    *session
                        .touched
                        .lock()
                        .expect("SocketKill session timestamp")
                })
                .map(|(sid, _)| sid.clone());
            if let Some(oldest) = oldest {
                sessions.remove(&oldest);
            }
        }
        sessions.insert(sid.clone(), Arc::clone(&session));
        (sid, session)
    }

    fn get(&self, sid: &str) -> Option<Arc<Session>> {
        let session = self
            .inner
            .sessions
            .lock()
            .expect("SocketKill sessions")
            .get(sid)
            .cloned();
        if let Some(session) = &session {
            session.touch();
        }
        session
    }

    fn close(&self, sid: &str) {
        if let Some(session) = self
            .inner
            .sessions
            .lock()
            .expect("SocketKill sessions")
            .remove(sid)
        {
            session.closed.store(true, Ordering::Release);
            session.notify.notify_waiters();
        }
    }

    fn broadcast(&self, packet: String) {
        let sessions = self
            .inner
            .sessions
            .lock()
            .expect("SocketKill sessions")
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for session in sessions {
            session.send(packet.clone());
        }
    }
}

pub(crate) fn routes() -> Router<StreamService> {
    Router::new()
        .route("/socket.io", get(poll).post(post))
        .route("/socket.io/", get(poll).post(post))
}

#[derive(Deserialize)]
struct EngineQuery {
    #[serde(rename = "EIO")]
    eio: Option<String>,
    transport: Option<String>,
    sid: Option<String>,
}

fn text(body: String) -> Response {
    let mut response = Response::new(Body::from(body));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=UTF-8"),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn engine_error(code: u8, message: &str) -> Response {
    let mut response = text(json!({"code": code, "message": message}).to_string());
    *response.status_mut() = StatusCode::BAD_REQUEST;
    response
}

fn validate(query: &EngineQuery) -> Option<Response> {
    (query.eio.as_deref() != Some("4") || query.transport.as_deref() != Some("polling"))
        .then(|| engine_error(0, "Transport unknown"))
}

async fn poll(
    AxumState(service): AxumState<StreamService>,
    Query(query): Query<EngineQuery>,
) -> Response {
    if let Some(error) = validate(&query) {
        return error;
    }
    let Some(sid) = query.sid else {
        let (sid, _) = service.inner.socket.open();
        return text(format!(
            "0{}",
            json!({
                "sid": sid, "upgrades": [], "pingInterval": 25_000,
                "pingTimeout": 20_000, "maxPayload": 1_000_000,
            })
        ));
    };
    let Some(session) = service.inner.socket.get(&sid) else {
        return engine_error(1, "Session ID unknown");
    };
    let deadline = Instant::now() + PING_INTERVAL;
    loop {
        let notified = session.notify.notified();
        let packets = session.drain();
        if !packets.is_empty() {
            return text(packets);
        }
        if session.closed.load(Ordering::Acquire) {
            return text("1".into());
        }
        tokio::select! {
            _ = notified => {}
            _ = sleep_until(deadline) => return text("2".into()),
        }
    }
}

async fn post(
    AxumState(service): AxumState<StreamService>,
    Query(query): Query<EngineQuery>,
    body: String,
) -> Response {
    if let Some(error) = validate(&query) {
        return error;
    }
    let Some(sid) = query.sid else {
        return engine_error(1, "Session ID unknown");
    };
    let Some(session) = service.inner.socket.get(&sid) else {
        return engine_error(1, "Session ID unknown");
    };
    for packet in body.split(SEPARATOR) {
        match packet {
            "40" | "40," => session.send(format!("40{}", json!({"sid": sid}))),
            "41" | "41," => session.send("41".into()),
            "1" => service.inner.socket.close(&sid),
            "2" => session.send("3".into()),
            "3" => {}
            _ => {}
        }
    }
    text("ok".into())
}

#[derive(Debug)]
pub(crate) struct PublishError {
    pub body: kb_core::http::ErrorBody,
}

impl std::fmt::Display for PublishError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.body.message)
    }
}

impl From<kb_core::http::ApiError> for PublishError {
    fn from(error: kb_core::http::ApiError) -> Self {
        Self { body: error.body }
    }
}

/// Publish one real store event to the Engine.IO sessions. The native stream
/// calls this from its existing event path, after the record has been committed.
pub(crate) async fn publish(service: &StreamService, event: &Event) -> Result<(), PublishError> {
    if event.kind != kb_core::store::EventKind::Record {
        return Ok(());
    }
    let Some(record) = service
        .inner
        .compat
        .load(&service.inner.store, event.id)
        .await
        .map_err(compat::store_error)?
    else {
        return Ok(());
    };
    let kill = raw_kill(&record, service.inner.compat.dims());
    let packet = format!("42{}", json!(["raw-kill", kill]));
    service.inner.socket.broadcast(packet);
    Ok(())
}

fn raw_kill(record: &CompatRecord, dims: &Dims) -> Value {
    let e = &record.extracted;
    let hash = record.record.hash.to_hex();
    let system = u32::try_from(e.system).ok().and_then(|id| dims.system(id));
    let region = dims.region_name(e.region);
    let ship = u32::try_from(e.victim.ship_type)
        .ok()
        .and_then(|id| dims.type_info(id))
        .map(|info| info.name);
    let article = ship
        .and_then(|name| name.chars().next())
        .filter(|c| c.is_ascii_alphabetic())
        .map(|c| {
            if "aeiou".contains(c.to_ascii_lowercase()) {
                "an"
            } else {
                "a"
            }
        })
        .unwrap_or("a");
    let location = match (system.map(|system| system.name), region) {
        (Some(system), Some(region)) => format!("{system} · {region}"),
        (Some(system), None) => system.to_owned(),
        (None, Some(region)) => region.to_owned(),
        (None, None) => "Unknown".to_owned(),
    };
    let weapons = e
        .attackers
        .iter()
        .filter_map(|a| a.weapon_type)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let final_blow = e.final_blow.as_ref();
    let image = |kind: &str, id: Option<u64>, size: u16| {
        id.map(|id| format!("https://images.evetech.net/{kind}/{id}/logo?size={size}"))
    };
    json!({
        "id": e.id, "killID": e.id, "killmailHash": hash,
        "href": format!("https://esi.evetech.net/latest/killmails/{}/{hash}/", e.id),
        "zkillUrl": record.zkb.href,
        "shipImageUrl": format!("https://images.evetech.net/types/{}/render?size=128", e.victim.ship_type),
        "corpImageUrl": image("corporations", e.victim.corporation, 64),
        "allianceImageUrl": image("alliances", e.victim.alliance, 64),
        "victimName": Value::Null, "victimID": e.victim.character,
        "corpName": Value::Null, "corpID": e.victim.corporation,
        "allianceName": Value::Null, "allianceID": e.victim.alliance,
        "finalBlowName": Value::Null, "finalBlowCorp": Value::Null, "finalBlowAlliance": Value::Null,
        "finalBlowCharacterID": final_blow.and_then(|a| a.character),
        "finalBlowCorporationID": final_blow.and_then(|a| a.corporation),
        "finalBlowAllianceID": final_blow.and_then(|a| a.alliance),
        "ship": ship, "article": article, "val": record.zkb.total_value,
        "system": system.map(|system| system.name), "systemId": e.system,
        "region": region, "regionID": e.region, "locationLabel": location,
        "space": record.space().socket_name(), "attackerCount": record.zkb.attacker_count,
        "weaponTypeIDs": weapons, "isTriglavian": e.region == 10_000_070,
        "killmailTime": kb_core::compat::rfc3339_millis(e.time),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use axum::http::{Method, Request};
    use bytes::Bytes;
    use http_body_util::BodyExt;
    use kb_core::{
        ids::Hash20,
        store::{FormatInfo, FormatOrigin, Record, RemoteState, StoreError, StoreView},
    };
    use tower::ServiceExt;

    #[derive(Clone)]
    struct MockStore {
        record: Record,
        format: FormatInfo,
    }

    #[async_trait]
    impl StoreView for MockStore {
        async fn has(&self, id: u32) -> Result<bool, StoreError> {
            Ok(id == self.record.id.0)
        }
        async fn get(&self, id: u32) -> Result<Option<Record>, StoreError> {
            Ok((id == self.record.id.0).then(|| self.record.clone()))
        }
        async fn events_after(&self, seq: u64, _limit: usize) -> Result<Vec<Event>, StoreError> {
            Ok((seq == 0)
                .then(|| Event::record(1, &self.record))
                .into_iter()
                .collect())
        }
        async fn high_seq(&self) -> Result<u64, StoreError> {
            Ok(1)
        }
        async fn status(&self) -> Result<RemoteState, StoreError> {
            Ok(RemoteState::default())
        }
        async fn format(&self, id: u16) -> Result<Option<FormatInfo>, StoreError> {
            Ok((id == 1).then(|| self.format.clone()))
        }
        async fn iter_pack(&self, _pack_no: u32) -> Result<Vec<Record>, StoreError> {
            Ok(Vec::new())
        }
        async fn iter_unsealed(&self) -> Result<Vec<Record>, StoreError> {
            Ok(Vec::new())
        }
    }

    fn service() -> (StreamService, Record) {
        let body = br#"{"killmail_id":123,"killmail_time":"2024-01-01T00:00:00Z","solar_system_id":30000142,"victim":{"character_id":90,"corporation_id":91,"alliance_id":92,"ship_type_id":587,"damage_taken":10,"items":[{"flag":27,"item_type_id":120,"quantity_dropped":1}]},"attackers":[{"character_id":80,"corporation_id":81,"ship_type_id":588,"weapon_type_id":120,"damage_done":10,"final_blow":true}]}"#;
        let record = Record {
            id: 123.try_into().unwrap(),
            hash: Hash20([0xab; 20]),
            fmt: 1,
            ingested_at: 0,
            body: Bytes::from_static(body),
        };
        let store = MockStore {
            record: record.clone(),
            format: FormatInfo::new(
                1,
                "esi-killmail",
                Some("2024-01-01".into()),
                FormatOrigin::Esi,
            ),
        };
        let service = StreamService::new(
            Arc::new(store),
            crate::Config::default(),
            Arc::new(crate::SystemClock),
        );
        (service, record)
    }

    async fn request(app: Router, method: Method, uri: &str, body: &str) -> Response {
        app.oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::from(body.to_owned()))
                .unwrap(),
        )
        .await
        .unwrap()
    }

    async fn body(response: Response) -> (StatusCode, String) {
        (
            response.status(),
            String::from_utf8(
                response
                    .into_body()
                    .collect()
                    .await
                    .unwrap()
                    .to_bytes()
                    .to_vec(),
            )
            .unwrap(),
        )
    }

    async fn connect(app: Router) -> (Router, String) {
        let response = request(
            app.clone(),
            Method::GET,
            "/socket.io/?EIO=4&transport=polling",
            "",
        )
        .await;
        let (status, open) = body(response).await;
        assert_eq!(status, StatusCode::OK);
        assert!(open.starts_with('0'));
        let handshake: Value = serde_json::from_str(&open[1..]).unwrap();
        assert_eq!(handshake["upgrades"], json!([]));
        let sid = handshake["sid"].as_str().unwrap().to_owned();
        let uri = format!("/socket.io/?EIO=4&transport=polling&sid={sid}");
        assert_eq!(
            body(request(app.clone(), Method::POST, &uri, "40").await)
                .await
                .1,
            "ok"
        );
        (app, sid)
    }

    #[tokio::test]
    async fn polling_connect_events_separator_and_close() {
        let (service, record) = service();
        let (app, sid) = connect(super::routes().with_state(service.clone())).await;
        let base = format!("/socket.io/?EIO=4&transport=polling&sid={sid}");
        let (status, connected) = body(request(app.clone(), Method::GET, &base, "").await).await;
        assert_eq!(status, StatusCode::OK);
        assert!(connected.starts_with("40{"));
        let event = Event::record(1, &record);
        publish(&service, &event).await.unwrap();
        publish(&service, &event).await.unwrap();
        let (_, packets) = body(request(app.clone(), Method::GET, &base, "").await).await;
        assert_eq!(packets.matches(SEPARATOR).count(), 1);
        let mut packets = packets.split(SEPARATOR);
        for packet in packets.by_ref().take(2) {
            let event: Value = serde_json::from_str(&packet[2..]).unwrap();
            assert_eq!(event[0], "raw-kill");
            assert_eq!(event[1]["id"], 123);
            assert!(
                event[1]["href"]
                    .as_str()
                    .unwrap()
                    .contains(&record.hash.to_hex())
            );
            assert!(packet.starts_with("42"));
        }
        assert_eq!(
            body(request(app.clone(), Method::POST, &base, "1").await)
                .await
                .1,
            "ok"
        );
        let (status, error) = body(request(app, Method::GET, &base, "").await).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(serde_json::from_str::<Value>(&error).unwrap()["code"], 1);
    }

    #[tokio::test(start_paused = true)]
    async fn idle_poll_pings_and_unknown_sid_is_json() {
        let (service, _) = service();
        let app = super::routes().with_state(service);
        let (_, sid) = connect(app.clone()).await;
        let uri = format!("/socket.io/?EIO=4&transport=polling&sid={sid}");
        let (_, connected) = body(request(app.clone(), Method::GET, &uri, "").await).await;
        assert!(connected.starts_with("40"));
        let (_, ping) = body(request(app.clone(), Method::GET, &uri, "").await).await;
        assert_eq!(ping, "2");
        let (status, error) = body(
            request(
                app,
                Method::GET,
                "/socket.io/?EIO=4&transport=polling&sid=unknown",
                "",
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            serde_json::from_str::<Value>(&error).unwrap()["message"],
            "Session ID unknown"
        );
    }
}
