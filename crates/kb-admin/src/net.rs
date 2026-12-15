use anyhow::{Context, Result, bail};
use reqwest::{RequestBuilder, Response, StatusCode, header};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, SystemTime},
};
use tokio::io::AsyncWriteExt;

static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);
const MAX_ATTEMPTS: usize = 8;

pub fn client(user_agent: &str) -> Result<reqwest::Client> {
    if user_agent.trim().is_empty() {
        bail!("--user-agent (or KB_USER_AGENT) is required and must not be blank");
    }
    Ok(reqwest::Client::builder()
        .user_agent(user_agent)
        .connect_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(120))
        .build()?)
}

/// GET with bounded retries. Retry-After takes precedence over exponential backoff.
pub async fn get_with_retry<F>(mut request: F) -> Result<Response>
where
    F: FnMut() -> RequestBuilder,
{
    let mut attempt = 0_usize;
    loop {
        attempt += 1;
        let result = request().send().await;
        let retry_after = result.as_ref().ok().and_then(retry_delay);
        let retryable = match &result {
            Ok(response) => {
                response.status() == StatusCode::TOO_MANY_REQUESTS
                    || response.status().is_server_error()
            }
            Err(error) => error.is_timeout() || error.is_connect() || error.is_request(),
        };
        if !retryable || attempt == MAX_ATTEMPTS {
            return result.context("HTTP GET failed");
        }
        let delay =
            retry_after.unwrap_or_else(|| Duration::from_millis(250 * (1_u64 << (attempt - 1))));
        tokio::time::sleep(delay.min(Duration::from_secs(300))).await;
    }
}

fn retry_delay(response: &Response) -> Option<Duration> {
    let value = response
        .headers()
        .get(header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim();
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let at = httpdate::parse_http_date(value).ok()?;
    Some(at.duration_since(SystemTime::now()).unwrap_or_default())
}

pub async fn body_bytes(response: Response, limit: usize) -> Result<Vec<u8>> {
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        bail!("HTTP response exceeds {limit} bytes");
    }
    let mut response = response;
    let mut body =
        Vec::with_capacity(response.content_length().unwrap_or(0).min(limit as u64) as usize);
    while let Some(chunk) = response.chunk().await? {
        if body.len().saturating_add(chunk.len()) > limit {
            bail!("HTTP response exceeds {limit} bytes");
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

pub async fn ensure_success(response: Response) -> Result<Response> {
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    let body = body_bytes(response, 1024 * 1024).await?;
    bail!("HTTP {status}: {}", String::from_utf8_lossy(&body))
}

pub async fn download_to_file(response: Response, path: &Path, limit: u64) -> Result<u64> {
    if response
        .content_length()
        .is_some_and(|length| length > limit)
    {
        bail!("download exceeds {limit} bytes");
    }
    let mut response = response;
    let mut file = tokio::fs::File::create(path)
        .await
        .with_context(|| format!("create {}", path.display()))?;
    let mut written = 0_u64;
    while let Some(chunk) = response.chunk().await? {
        written = written
            .checked_add(chunk.len() as u64)
            .context("download length overflow")?;
        if written > limit {
            bail!("download exceeds {limit} bytes");
        }
        file.write_all(&chunk).await?;
    }
    file.sync_all().await?;
    Ok(written)
}

pub fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("state");
    let temporary: PathBuf = (0..100)
        .map(|_| {
            let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
            parent.join(format!(".{name}.{}.{}.tmp", std::process::id(), sequence))
        })
        .find(|candidate| !candidate.exists())
        .context("allocate temporary file name")?;
    let result = (|| -> Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        File::open(parent)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result.with_context(|| format!("atomically write {}", path.display()))
}
