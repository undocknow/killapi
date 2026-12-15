use crate::net::{body_bytes, ensure_success};
use anyhow::Result;
use kb_core::http::Client;
use reqwest::{Method, RequestBuilder};
use serde_json::{Value, json};
use std::sync::Arc;

async fn json_response(request: RequestBuilder) -> Result<Value> {
    let response = ensure_success(request.send().await?).await?;
    Ok(serde_json::from_slice(
        &body_bytes(response, 4 * 1024 * 1024).await?,
    )?)
}

fn client(url: &str, token_env: &str) -> Result<Client> {
    let token = std::env::var(token_env)
        .ok()
        .filter(|token| !token.is_empty())
        .map(Arc::from);
    Ok(Client::with_token(url, token)?)
}

pub async fn create(
    url: &str,
    token_env: &str,
    name: &str,
    rate_per_hour: u32,
    burst: u32,
) -> Result<Value> {
    json_response(
        client(url, token_env)?
            .post("/internal/v1/keys")
            .json(&json!({
                "name": name, "rate_per_hour": rate_per_hour, "burst": burst,
            })),
    )
    .await
}

pub async fn list(url: &str, token_env: &str) -> Result<Value> {
    json_response(client(url, token_env)?.get("/internal/v1/keys")).await
}

pub async fn revoke(url: &str, token_env: &str, hash: &str) -> Result<Value> {
    json_response(
        client(url, token_env)?.request(Method::DELETE, &format!("/internal/v1/keys/{hash}")),
    )
    .await
}

pub async fn unsuspend(url: &str, token_env: &str, hash: &str) -> Result<Value> {
    json_response(client(url, token_env)?.post(&format!("/internal/v1/keys/{hash}/unsuspend")))
        .await
}
