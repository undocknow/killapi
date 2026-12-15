use crate::adapter::{FeedError, bounded_body};
use kb_core::http::Client;
use kb_core::ids::{Hash20, KillId};
use reqwest::header::USER_AGENT;
use serde::Serialize;
use std::sync::Arc;
use std::time::Duration;

const MAX_ENQUEUE_ITEMS: usize = 500;
const MAX_RESPONSE_BYTES: usize = 64 * 1024;
const ENQUEUE_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub(crate) struct Pair {
    pub(crate) id: KillId,
    pub(crate) hash: Hash20,
}

#[derive(Serialize)]
struct EnqueueRequest<'a> {
    source: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    peer: Option<&'a str>,
    items: &'a [Pair],
}

#[derive(Clone)]
pub(crate) struct Enqueuer {
    client: Client,
    user_agent: Arc<str>,
}

impl Enqueuer {
    pub(crate) fn new(client: Client, user_agent: &str) -> Self {
        Self {
            client,
            user_agent: Arc::from(user_agent),
        }
    }

    pub(crate) async fn enqueue(
        &self,
        source: &'static str,
        items: &[Pair],
    ) -> Result<(), FeedError> {
        self.enqueue_with_peer(source, None, items).await
    }

    pub(crate) async fn enqueue_peer(
        &self,
        peer: &str,
        items: &[Pair],
    ) -> Result<(), FeedError> {
        self.enqueue_with_peer("peer", Some(peer), items).await
    }

    async fn enqueue_with_peer(
        &self,
        source: &'static str,
        peer: Option<&str>,
        items: &[Pair],
    ) -> Result<(), FeedError> {
        for chunk in items.chunks(MAX_ENQUEUE_ITEMS) {
            let response = self
                .client
                .post("/internal/v1/enqueue")
                .header(USER_AGENT, self.user_agent.as_ref())
                .json(&EnqueueRequest {
                    source,
                    peer,
                    items: chunk,
                })
                .timeout(ENQUEUE_TIMEOUT)
                .send()
                .await
                .map_err(|error| FeedError::new("enqueue", error))?;
            let status = response.status();
            let body = bounded_body(response, MAX_RESPONSE_BYTES)
                .await
                .map_err(|error| FeedError::new("enqueue", error))?;
            if !status.is_success() {
                return Err(FeedError::new(
                    "enqueue",
                    format_args!(
                        "ingest returned HTTP {status}: {}",
                        String::from_utf8_lossy(&body)
                    ),
                ));
            }
        }
        Ok(())
    }
}
