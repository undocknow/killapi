use crate::r#gen::{GeneratedKill, Generator};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

#[derive(Clone, Debug)]
pub struct R2z2Config {
    pub seed: u64,
    pub secret: String,
}

impl Default for R2z2Config {
    fn default() -> Self {
        Self {
            seed: 1,
            secret: crate::r#gen::DEFAULT_SECRET.into(),
        }
    }
}

struct R2z2State {
    ephemeral: BTreeMap<u64, GeneratedKill>,
    history: BTreeMap<String, BTreeMap<u32, String>>,
    head: u64,
    next_id: u32,
    banned: bool,
    requests: u64,
}

#[derive(Clone)]
pub struct R2z2Mock {
    generator: Generator,
    state: Arc<Mutex<R2z2State>>,
}

impl R2z2Mock {
    pub fn new(seed: u64) -> Self {
        Self::with_config(R2z2Config {
            seed,
            ..R2z2Config::default()
        })
    }

    pub fn with_config(config: R2z2Config) -> Self {
        Self {
            generator: Generator::with_secret(config.seed, config.secret),
            state: Arc::new(Mutex::new(R2z2State {
                ephemeral: BTreeMap::new(),
                history: BTreeMap::new(),
                head: 0,
                next_id: 1,
                banned: false,
                requests: 0,
            })),
        }
    }

    pub fn push(&self, id: u32) -> (u64, GeneratedKill) {
        let mut state = self.state.lock().expect("R2Z2 mock mutex poisoned");
        let sequence = state.head.saturating_add(1);
        self.push_at_locked(&mut state, sequence, id)
    }

    pub fn push_at(&self, sequence: u64, id: u32) -> GeneratedKill {
        let mut state = self.state.lock().expect("R2Z2 mock mutex poisoned");
        self.push_at_locked(&mut state, sequence, id).1
    }

    fn push_at_locked(
        &self,
        state: &mut R2z2State,
        sequence: u64,
        id: u32,
    ) -> (u64, GeneratedKill) {
        let kill = self.generator.kill(id);
        state.next_id = state.next_id.max(id.saturating_add(1));
        state.ephemeral.insert(sequence, kill.clone());
        state.head = state.head.max(sequence);
        (sequence, kill)
    }

    pub fn push_history(&self, date: impl Into<String>, id: u32) -> GeneratedKill {
        let kill = self.generator.kill(id);
        let mut state = self.state.lock().expect("R2Z2 mock mutex poisoned");
        state.next_id = state.next_id.max(id.saturating_add(1));
        state
            .history
            .entry(date.into())
            .or_default()
            .insert(id, kill.hash.clone());
        kill
    }

    pub fn set_banned(&self, banned: bool) {
        self.state.lock().expect("R2Z2 mock mutex poisoned").banned = banned;
    }

    pub fn head(&self) -> u64 {
        self.state.lock().expect("R2Z2 mock mutex poisoned").head
    }

    pub fn request_count(&self) -> u64 {
        self.state
            .lock()
            .expect("R2Z2 mock mutex poisoned")
            .requests
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route("/ephemeral/sequence.json", get(sequence))
            .route("/ephemeral/{sequence}", get(ephemeral))
            .route("/history/totals.json", get(history_totals))
            .route("/history/{date}", get(history))
            .route("/__control/kills", post(control_insert))
            .with_state(self.clone())
    }

    fn check_request(&self, headers: &HeaderMap) -> Option<Response> {
        let mut state = self.state.lock().expect("R2Z2 mock mutex poisoned");
        state.requests += 1;
        if state.banned
            || headers
                .get(header::USER_AGENT)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value.trim().is_empty())
        {
            return Some((StatusCode::FORBIDDEN, Json(json!({"error":"banned"}))).into_response());
        }
        None
    }
}

async fn sequence(State(mock): State<R2z2Mock>, headers: HeaderMap) -> Response {
    if let Some(response) = mock.check_request(&headers) {
        return response;
    }
    let head = mock.state.lock().expect("R2Z2 mock mutex poisoned").head;
    Json(json!({"sequence": head})).into_response()
}

async fn ephemeral(
    State(mock): State<R2z2Mock>,
    Path(sequence): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Some(response) = mock.check_request(&headers) {
        return response;
    }
    let Some(sequence) = sequence
        .strip_suffix(".json")
        .and_then(|value| value.parse::<u64>().ok())
    else {
        return (StatusCode::NOT_FOUND, Json(json!({"error":"not_found"}))).into_response();
    };
    let kill = mock
        .state
        .lock()
        .expect("R2Z2 mock mutex poisoned")
        .ephemeral
        .get(&sequence)
        .cloned();
    let Some(kill) = kill else {
        return (StatusCode::NOT_FOUND, Json(json!({"error":"not_found"}))).into_response();
    };
    let body = crate::r#gen::body_value(&kill.body);
    Json(json!({
        "killmail_id": kill.id,
        "hash": kill.hash,
        "esi": body,
        "zkb": {"hash": kill.hash},
        "uploaded_at": "2020-01-01T00:00:00Z",
        "sequence_id": sequence
    }))
    .into_response()
}

async fn history(
    State(mock): State<R2z2Mock>,
    Path(date): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Some(response) = mock.check_request(&headers) {
        return response;
    }
    let Some(date) = date.strip_suffix(".json") else {
        return (StatusCode::NOT_FOUND, Json(json!({"error":"not_found"}))).into_response();
    };
    let state = mock.state.lock().expect("R2Z2 mock mutex poisoned");
    let object = state.history.get(date).map(|values| {
        values
            .iter()
            .map(|(id, hash)| (id.to_string(), Value::from(hash.clone())))
            .collect::<serde_json::Map<_, _>>()
    });
    Json(object.unwrap_or_default()).into_response()
}

async fn history_totals(State(mock): State<R2z2Mock>, headers: HeaderMap) -> Response {
    if let Some(response) = mock.check_request(&headers) {
        return response;
    }
    let state = mock.state.lock().expect("R2Z2 mock mutex poisoned");
    let totals = state
        .history
        .iter()
        .map(|(date, values)| (date.clone(), values.len()))
        .collect::<BTreeMap<_, _>>();
    Json(totals).into_response()
}

#[derive(Debug, Deserialize)]
struct ControlRequest {
    id: Option<u32>,
    sequence: Option<u64>,
    date: Option<String>,
}

async fn control_insert(
    State(mock): State<R2z2Mock>,
    Json(request): Json<ControlRequest>,
) -> Response {
    let id = request.id.unwrap_or_else(|| {
        let mut state = mock.state.lock().expect("R2Z2 mock mutex poisoned");
        let id = state.next_id;
        state.next_id = state.next_id.saturating_add(1);
        id
    });
    if let Some(date) = request.date {
        let kill = mock.push_history(date, id);
        return Json(json!({"id": kill.id, "hash": kill.hash})).into_response();
    }
    let (sequence, kill) = match request.sequence {
        Some(sequence) => (sequence, mock.push_at(sequence, id)),
        None => mock.push(id),
    };
    Json(json!({"sequence": sequence, "id": kill.id, "hash": kill.hash})).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use tower::ServiceExt as _;

    async fn body(response: Response) -> Vec<u8> {
        to_bytes(response.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap()
            .to_vec()
    }

    #[tokio::test]
    async fn ephemeral_advances_and_head_is_not_found() {
        let mock = R2z2Mock::new(9);
        let (first, kill) = mock.push(11);
        mock.push(12);
        let app = mock.router();
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::get("/ephemeral/sequence.json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let value: Value = serde_json::from_slice(&body(response).await).unwrap();
        assert_eq!(value["sequence"], 2);
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::get(format!("/ephemeral/{first}.json"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let value: Value = serde_json::from_slice(&body(response).await).unwrap();
        assert_eq!(value["killmail_id"], 11);
        assert_eq!(value["hash"], kill.hash);
        let response = app
            .oneshot(
                axum::http::Request::get("/ephemeral/3.json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn history_is_id_hash_object() {
        let mock = R2z2Mock::new(1);
        let kill = mock.push_history("20240101", 99);
        let response = mock
            .router()
            .oneshot(
                axum::http::Request::get("/history/20240101.json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let value: Value = serde_json::from_slice(&body(response).await).unwrap();
        assert_eq!(value["99"], kill.hash);
    }
}
