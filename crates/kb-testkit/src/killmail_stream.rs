use crate::r#gen::{GeneratedKill, Generator};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Notify;

#[derive(Clone, Debug)]
pub struct StreamConfig {
    pub seed: u64,
    pub secret: String,
    pub poll_timeout: Duration,
    pub max_items: usize,
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            seed: 1,
            secret: crate::r#gen::DEFAULT_SECRET.into(),
            poll_timeout: Duration::from_secs(60),
            max_items: 100,
        }
    }
}

struct StreamState {
    queue: VecDeque<Value>,
    next_id: u32,
    requests: u64,
}

#[derive(Clone)]
pub struct KillmailStreamMock {
    config: StreamConfig,
    generator: Generator,
    state: Arc<Mutex<StreamState>>,
    notify: Arc<Notify>,
}

impl KillmailStreamMock {
    pub fn new(seed: u64) -> Self {
        Self::with_config(StreamConfig {
            seed,
            ..StreamConfig::default()
        })
    }

    pub fn with_config(config: StreamConfig) -> Self {
        assert!(config.max_items > 0, "max_items must be greater than zero");
        Self {
            generator: Generator::with_secret(config.seed, config.secret.clone()),
            config,
            state: Arc::new(Mutex::new(StreamState {
                queue: VecDeque::new(),
                next_id: 1,
                requests: 0,
            })),
            notify: Arc::new(Notify::new()),
        }
    }

    pub fn push(&self, id: u32) -> GeneratedKill {
        self.push_with_hash(id, self.generator.hash(id))
    }

    pub fn push_with_hash(&self, id: u32, hash: impl Into<String>) -> GeneratedKill {
        let kill = GeneratedKill {
            id,
            hash: hash.into(),
            body: self.generator.body(id),
        };
        let value = self.value_for(&kill, true);
        let mut state = self.state.lock().expect("stream mock mutex poisoned");
        state.next_id = state.next_id.max(id.saturating_add(1));
        state.queue.push_back(value);
        drop(state);
        self.notify.notify_waiters();
        kill
    }

    /// Push a record whose zkb object has no hash, exercising skipped-item
    /// handling in consumers of killmail.stream.
    pub fn push_without_hash(&self, id: u32) -> GeneratedKill {
        let kill = GeneratedKill {
            id,
            hash: self.generator.hash(id),
            body: self.generator.body(id),
        };
        let value = self.value_for(&kill, false);
        let mut state = self.state.lock().expect("stream mock mutex poisoned");
        state.next_id = state.next_id.max(id.saturating_add(1));
        state.queue.push_back(value);
        drop(state);
        self.notify.notify_waiters();
        kill
    }

    fn value_for(&self, kill: &GeneratedKill, include_hash: bool) -> Value {
        let mut value = crate::r#gen::body_value(&kill.body);
        value["killmail_hash"] = Value::from(kill.hash.clone());
        value["zkb"] = if include_hash {
            json!({"hash": kill.hash})
        } else {
            json!({})
        };
        value
    }

    pub fn queued(&self) -> usize {
        self.state
            .lock()
            .expect("stream mock mutex poisoned")
            .queue
            .len()
    }

    pub fn request_count(&self) -> u64 {
        self.state
            .lock()
            .expect("stream mock mutex poisoned")
            .requests
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route("/poll/{queue}", get(poll))
            .route("/__control/kills", post(control_insert))
            .with_state(self.clone())
    }

    async fn take(&self) -> Vec<Value> {
        let notified = self.notify.notified();
        let has_items = {
            let mut state = self.state.lock().expect("stream mock mutex poisoned");
            state.requests += 1;
            !state.queue.is_empty()
        };
        if !has_items {
            let _ = tokio::time::timeout(self.config.poll_timeout, notified).await;
        }
        let mut state = self.state.lock().expect("stream mock mutex poisoned");
        let count = self.config.max_items.min(state.queue.len());
        state.queue.drain(..count).collect()
    }
}

#[derive(Debug, Deserialize)]
struct PollQuery {
    stream: Option<String>,
}

#[axum::debug_handler]
async fn poll(
    State(mock): State<KillmailStreamMock>,
    Path(_queue): Path<String>,
    Query(query): Query<PollQuery>,
) -> Response {
    let mut values = mock.take().await;
    if query.stream.as_deref() == Some("fast") {
        for value in &mut values {
            if let Some(zkb) = value.get_mut("zkb").and_then(Value::as_object_mut) {
                zkb.remove("hash");
            }
        }
    }
    Json(values).into_response()
}

#[derive(Debug, Deserialize)]
struct ControlRequest {
    id: Option<u32>,
    #[serde(default = "default_hash")]
    hash: bool,
}

fn default_hash() -> bool {
    true
}

async fn control_insert(
    State(mock): State<KillmailStreamMock>,
    Json(request): Json<ControlRequest>,
) -> Response {
    let id = request.id.unwrap_or_else(|| {
        let mut state = mock.state.lock().expect("stream mock mutex poisoned");
        let id = state.next_id;
        state.next_id = state.next_id.saturating_add(1);
        id
    });
    let kill = if request.hash {
        mock.push(id)
    } else {
        mock.push_without_hash(id)
    };
    Json(json!({"id": kill.id, "hash": kill.hash})).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{Body, to_bytes},
        http::StatusCode,
    };
    use tower::ServiceExt as _;

    #[tokio::test]
    async fn long_poll_returns_hashes_and_skippable_records() {
        let mock = KillmailStreamMock::with_config(StreamConfig {
            poll_timeout: Duration::from_millis(10),
            ..StreamConfig::default()
        });
        mock.push(1);
        mock.push_without_hash(2);
        let app = mock.router();
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::get("/poll/test-queue")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let values: Vec<Value> = serde_json::from_slice(
            &to_bytes(response.into_body(), 2 * 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(values.len(), 2);
        assert_eq!(
            values[0]["zkb"]["hash"],
            crate::r#gen::hash(1, crate::r#gen::DEFAULT_SECRET)
        );
        assert!(values[1]["zkb"].get("hash").is_none());
        mock.push(3);
        let response = app
            .oneshot(
                axum::http::Request::get("/poll/test-queue")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let values: Vec<Value> = serde_json::from_slice(
            &to_bytes(response.into_body(), 2 * 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(values.len(), 1);
    }

    #[tokio::test]
    async fn empty_poll_is_bounded() {
        let mock = KillmailStreamMock::with_config(StreamConfig {
            poll_timeout: Duration::from_millis(5),
            ..StreamConfig::default()
        });
        let response = mock
            .router()
            .oneshot(
                axum::http::Request::get("/poll/q")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }
}
