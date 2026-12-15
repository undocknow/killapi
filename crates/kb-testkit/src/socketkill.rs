use crate::r#gen::{GeneratedKill, Generator};
use axum::{
    Json, Router,
    body::Body,
    extract::{Query, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Notify;

#[derive(Clone, Debug)]
pub struct SocketConfig {
    pub seed: u64,
    pub secret: String,
    pub ping_interval: Duration,
    pub ping_timeout: Duration,
    pub poll_timeout: Duration,
}

impl Default for SocketConfig {
    fn default() -> Self {
        Self {
            seed: 1,
            secret: crate::r#gen::DEFAULT_SECRET.into(),
            ping_interval: Duration::from_secs(5),
            ping_timeout: Duration::from_secs(3),
            poll_timeout: Duration::from_secs(35),
        }
    }
}

struct Session {
    pending: VecDeque<String>,
}

struct SocketState {
    events: VecDeque<Value>,
    sessions: HashMap<String, Session>,
    next_id: u32,
    next_session: u64,
    requests: u64,
}

#[derive(Clone)]
pub struct SocketkillMock {
    config: SocketConfig,
    generator: Generator,
    state: Arc<Mutex<SocketState>>,
    notify: Arc<Notify>,
}

impl SocketkillMock {
    pub fn new(seed: u64) -> Self {
        Self::with_config(SocketConfig {
            seed,
            ..SocketConfig::default()
        })
    }

    pub fn with_config(config: SocketConfig) -> Self {
        Self {
            generator: Generator::with_secret(config.seed, config.secret.clone()),
            config,
            state: Arc::new(Mutex::new(SocketState {
                events: VecDeque::new(),
                sessions: HashMap::new(),
                next_id: 1,
                next_session: 0,
                requests: 0,
            })),
            notify: Arc::new(Notify::new()),
        }
    }

    pub fn push(&self, id: u32) -> GeneratedKill {
        let kill = self.generator.kill(id);
        let event = json!({
            "id": kill.id,
            "href": format!("https://esi.evetech.net/killmails/{}/{}/", kill.id, kill.hash)
        });
        let mut state = self.state.lock().expect("socketkill mock mutex poisoned");
        state.next_id = state.next_id.max(id.saturating_add(1));
        state.events.push_back(event);
        drop(state);
        self.notify.notify_waiters();
        kill
    }

    pub fn queued(&self) -> usize {
        self.state
            .lock()
            .expect("socketkill mock mutex poisoned")
            .events
            .len()
    }

    pub fn request_count(&self) -> u64 {
        self.state
            .lock()
            .expect("socketkill mock mutex poisoned")
            .requests
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route("/socket.io/", get(handshake_or_poll).post(post_packet))
            .route("/__control/kills", post(control_insert))
            .with_state(self.clone())
    }

    fn new_session(&self) -> String {
        let mut state = self.state.lock().expect("socketkill mock mutex poisoned");
        state.requests += 1;
        state.next_session += 1;
        let sid = format!("test-sid-{}", state.next_session);
        state.sessions.insert(
            sid.clone(),
            Session {
                pending: VecDeque::from(["40".into()]),
            },
        );
        sid
    }

    async fn poll(&self, sid: &str) -> Option<String> {
        let notified = self.notify.notified();
        let immediate = {
            let mut state = self.state.lock().expect("socketkill mock mutex poisoned");
            state.requests += 1;
            if !state.sessions.contains_key(sid) {
                return None;
            }
            take_packet(&mut state, sid)
        };
        if let Some(packet) = immediate {
            return Some(packet);
        }
        let wait = self.config.ping_interval.min(self.config.poll_timeout);
        let _ = tokio::time::timeout(wait, notified).await;
        let mut state = self.state.lock().expect("socketkill mock mutex poisoned");
        if !state.sessions.contains_key(sid) {
            return None;
        }
        Some(take_packet(&mut state, sid).unwrap_or_else(|| "2".into()))
    }
}

fn take_packet(state: &mut SocketState, sid: &str) -> Option<String> {
    let session = state.sessions.get_mut(sid)?;
    if let Some(packet) = session.pending.pop_front() {
        return Some(packet);
    }
    state.events.pop_front().map(|event| {
        let packet = json!(["raw-kill", event]);
        format!("42{packet}")
    })
}

#[derive(Debug, Deserialize)]
struct SocketQuery {
    sid: Option<String>,
    #[serde(rename = "EIO")]
    _eio: Option<String>,
    #[serde(rename = "transport")]
    _transport: Option<String>,
}

#[axum::debug_handler]
async fn handshake_or_poll(
    State(mock): State<SocketkillMock>,
    Query(query): Query<SocketQuery>,
) -> Response {
    match query.sid {
        None => {
            let sid = mock.new_session();
            let payload = json!({
                "sid": sid,
                "upgrades": [],
                "pingInterval": mock.config.ping_interval.as_millis(),
                "pingTimeout": mock.config.ping_timeout.as_millis()
            });
            text_response(StatusCode::OK, format!("0{payload}"))
        }
        Some(sid) => match mock.poll(&sid).await {
            Some(payload) => text_response(StatusCode::OK, payload),
            None => text_response(StatusCode::NOT_FOUND, "unknown session"),
        },
    }
}

async fn post_packet(
    State(mock): State<SocketkillMock>,
    Query(query): Query<SocketQuery>,
    body: String,
) -> Response {
    let Some(sid) = query.sid else {
        return text_response(StatusCode::BAD_REQUEST, "missing sid");
    };
    let mut state = mock.state.lock().expect("socketkill mock mutex poisoned");
    state.requests += 1;
    if !state.sessions.contains_key(&sid) {
        return text_response(StatusCode::NOT_FOUND, "unknown session");
    }
    // Socket.IO connect (40), Engine.IO pong (3), and any additional packet
    // are accepted. The client never needs to wait for a response payload.
    if body == "1" {
        state.sessions.remove(&sid);
    }
    text_response(StatusCode::OK, "ok")
}

fn text_response(status: StatusCode, body: impl Into<Body>) -> Response {
    let mut response = (status, body.into()).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}

#[derive(Debug, Deserialize)]
struct ControlRequest {
    id: Option<u32>,
}

async fn control_insert(
    State(mock): State<SocketkillMock>,
    Json(request): Json<ControlRequest>,
) -> Response {
    let id = request.id.unwrap_or_else(|| {
        let mut state = mock.state.lock().expect("socketkill mock mutex poisoned");
        let id = state.next_id;
        state.next_id = state.next_id.saturating_add(1);
        id
    });
    let kill = mock.push(id);
    Json(json!({"id": kill.id, "hash": kill.hash})).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use tower::ServiceExt as _;

    async fn body(response: Response) -> String {
        String::from_utf8(
            to_bytes(response.into_body(), 2 * 1024 * 1024)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn handshake_pong_and_raw_kill() {
        let mock = SocketkillMock::with_config(SocketConfig {
            ping_interval: Duration::from_millis(5),
            poll_timeout: Duration::from_secs(1),
            ..SocketConfig::default()
        });
        let app = mock.router();
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::get("/socket.io/?EIO=4&transport=polling")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let payload = body(response).await;
        let handshake: Value = serde_json::from_str(&payload[1..]).unwrap();
        let sid = handshake["sid"].as_str().unwrap().to_owned();
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::post(format!("/socket.io/?EIO=4&transport=polling&sid={sid}"))
                    .body(Body::from("40"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(body(response).await, "ok");
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::get(format!("/socket.io/?EIO=4&transport=polling&sid={sid}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(body(response).await, "40");
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::get(format!("/socket.io/?EIO=4&transport=polling&sid={sid}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(body(response).await, "2");
        let kill = mock.push(8);
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::get(format!("/socket.io/?EIO=4&transport=polling&sid={sid}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let payload = body(response).await;
        assert!(payload.starts_with("42"));
        assert!(payload.contains(&kill.hash));
        assert!(payload.contains("raw-kill"));
        let response = app
            .oneshot(
                axum::http::Request::post(format!("/socket.io/?EIO=4&transport=polling&sid={sid}"))
                    .body(Body::from("3"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(body(response).await, "ok");
    }
}
