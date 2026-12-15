use crate::config::SsoConfig;
use crate::db::FeedKind;
use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use reqwest::StatusCode;
use serde::Deserialize;
use std::sync::Arc;
use std::time::{Duration, Instant};

const CACHE_TTL: Duration = Duration::from_secs(3_600);

#[derive(Clone, Debug, Deserialize)]
pub struct Metadata {
    pub authorization_endpoint: String,
    pub token_endpoint: String,
    pub jwks_uri: String,
}

#[derive(Clone)]
struct CachedMetadata {
    fetched: Instant,
    value: Arc<Metadata>,
}

#[derive(Clone)]
struct CachedJwks {
    fetched: Instant,
    value: Arc<JwkSet>,
}

pub struct SsoClient {
    config: SsoConfig,
    secret: Arc<str>,
    http: reqwest::Client,
    metadata: tokio::sync::Mutex<Option<CachedMetadata>>,
    jwks: tokio::sync::Mutex<Option<CachedJwks>>,
}

#[derive(Debug)]
pub enum ExchangeError {
    InvalidGrant,
    Upstream(String),
}

impl std::fmt::Display for ExchangeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidGrant => f.write_str("invalid_grant"),
            Self::Upstream(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for ExchangeError {}

#[derive(Clone, Debug, Deserialize)]
pub struct TokenResponse {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub expires_in: i64,
}

#[derive(Clone, Debug)]
pub struct Identity {
    pub character_id: i64,
    pub name: String,
    pub scopes: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct Claims {
    #[allow(dead_code)]
    iss: String,
    aud: Audience,
    sub: String,
    scp: Scopes,
    #[allow(dead_code)]
    exp: u64,
    name: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum Audience {
    One(String),
    Many(Vec<String>),
}

impl Audience {
    fn contains(&self, expected: &str) -> bool {
        match self {
            Self::One(value) => value == expected,
            Self::Many(values) => values.iter().any(|value| value == expected),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum Scopes {
    Text(String),
    List(Vec<String>),
}

impl Scopes {
    fn values(&self) -> Vec<String> {
        match self {
            Self::Text(value) => value.split_whitespace().map(str::to_owned).collect(),
            Self::List(values) => values.clone(),
        }
    }

    fn contains(&self, expected: &str) -> bool {
        match self {
            Self::Text(value) => value.split_whitespace().any(|scope| scope == expected),
            Self::List(values) => values.iter().any(|scope| scope == expected),
        }
    }
}

impl SsoClient {
    pub fn new(config: SsoConfig, secret: Arc<str>, http: reqwest::Client) -> Self {
        Self {
            config,
            secret,
            http,
            metadata: tokio::sync::Mutex::new(None),
            jwks: tokio::sync::Mutex::new(None),
        }
    }

    pub async fn metadata(&self) -> anyhow::Result<Arc<Metadata>> {
        let mut cache = self.metadata.lock().await;
        if let Some(cached) = cache
            .as_ref()
            .filter(|cached| cached.fetched.elapsed() < CACHE_TTL)
        {
            return Ok(cached.value.clone());
        }
        let metadata: Metadata = get_json(&self.http, &self.config.metadata_url).await?;
        let metadata = Arc::new(metadata);
        *cache = Some(CachedMetadata {
            fetched: Instant::now(),
            value: metadata.clone(),
        });
        Ok(metadata)
    }

    pub async fn exchange_code(&self, code: &str) -> Result<TokenResponse, ExchangeError> {
        let metadata = self
            .metadata()
            .await
            .map_err(|error| ExchangeError::Upstream(error.to_string()))?;
        self.exchange(
            &metadata.token_endpoint,
            &[
                ("grant_type", "authorization_code"),
                ("code", code),
                ("redirect_uri", self.config.redirect_uri.as_str()),
            ],
        )
        .await
    }

    pub async fn refresh(&self, refresh_token: &str) -> Result<TokenResponse, ExchangeError> {
        let metadata = self
            .metadata()
            .await
            .map_err(|error| ExchangeError::Upstream(error.to_string()))?;
        self.exchange(
            &metadata.token_endpoint,
            &[
                ("grant_type", "refresh_token"),
                ("refresh_token", refresh_token),
            ],
        )
        .await
    }

    async fn exchange(
        &self,
        endpoint: &str,
        form: &[(&str, &str)],
    ) -> Result<TokenResponse, ExchangeError> {
        let form = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(form.iter().copied())
            .finish();
        let response = self
            .http
            .post(endpoint)
            .basic_auth(&self.config.client_id, Some(self.secret.as_ref()))
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(form)
            .send()
            .await
            .map_err(|error| {
                ExchangeError::Upstream(format!("token endpoint request failed: {error}"))
            })?;
        let status = response.status();
        let bytes = response.bytes().await.map_err(|error| {
            ExchangeError::Upstream(format!("token endpoint body failed: {error}"))
        })?;
        if !status.is_success() {
            let error = serde_json::from_slice::<serde_json::Value>(&bytes)
                .ok()
                .and_then(|body| body.get("error")?.as_str().map(str::to_owned));
            if status == StatusCode::BAD_REQUEST && error.as_deref() == Some("invalid_grant") {
                return Err(ExchangeError::InvalidGrant);
            }
            return Err(ExchangeError::Upstream(format!(
                "token endpoint returned HTTP {status}"
            )));
        }
        let token: TokenResponse = serde_json::from_slice(&bytes)
            .map_err(|_| ExchangeError::Upstream("token endpoint returned invalid JSON".into()))?;
        if token.access_token.is_empty() || token.expires_in <= 0 {
            return Err(ExchangeError::Upstream(
                "token endpoint returned an invalid token response".into(),
            ));
        }
        Ok(token)
    }

    pub async fn validate_access_token(
        &self,
        token: &str,
        kind: FeedKind,
    ) -> anyhow::Result<Identity> {
        let header = decode_header(token)?;
        let kid = header
            .kid
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("JWT header has no kid"))?;
        let metadata = self.metadata().await?;
        let jwks = self.jwks(&metadata.jwks_uri, Some(kid)).await?;
        let jwk = jwks
            .find(kid)
            .ok_or_else(|| anyhow::anyhow!("JWT kid is absent from JWKS"))?;
        let key = DecodingKey::from_jwk(jwk)?;
        let mut validation = Validation::new(Algorithm::RS256);
        validation.leeway = 0;
        validation.validate_nbf = true;
        validation.validate_aud = false; // Both required audience values are checked below.
        validation.set_issuer(&["https://login.eveonline.com", "login.eveonline.com"]);
        validation.set_required_spec_claims(&["exp", "iss", "aud", "sub"]);
        let claims = decode::<Claims>(token, &key, &validation)?.claims;
        anyhow::ensure!(
            claims.aud.contains(&self.config.client_id),
            "JWT audience has no client id"
        );
        anyhow::ensure!(
            claims.aud.contains("EVE Online"),
            "JWT audience has no EVE Online"
        );
        let character_id = parse_subject(&claims.sub)?;
        anyhow::ensure!(
            claims.scp.contains(kind.scope()),
            "JWT lacks the authorization kind's scope"
        );
        let name = claims
            .name
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| format!("Character {character_id}"));
        Ok(Identity {
            character_id,
            name,
            scopes: claims.scp.values(),
        })
    }

    async fn jwks(&self, uri: &str, wanted_kid: Option<&str>) -> anyhow::Result<Arc<JwkSet>> {
        let mut cache = self.jwks.lock().await;
        if let Some(cached) = cache.as_ref().filter(|cached| {
            cached.fetched.elapsed() < CACHE_TTL
                && wanted_kid.is_none_or(|kid| cached.value.find(kid).is_some())
        }) {
            return Ok(cached.value.clone());
        }
        let jwks: JwkSet = get_json(&self.http, uri).await?;
        let jwks = Arc::new(jwks);
        *cache = Some(CachedJwks {
            fetched: Instant::now(),
            value: jwks.clone(),
        });
        Ok(jwks)
    }
}

async fn get_json<T: serde::de::DeserializeOwned>(
    client: &reqwest::Client,
    url: &str,
) -> anyhow::Result<T> {
    let response = client.get(url).send().await?;
    let status = response.status();
    let bytes = response.bytes().await?;
    anyhow::ensure!(
        status.is_success(),
        "SSO metadata endpoint returned HTTP {status}"
    );
    Ok(serde_json::from_slice(&bytes)?)
}

fn parse_subject(subject: &str) -> anyhow::Result<i64> {
    let id = subject
        .strip_prefix("CHARACTER:EVE:")
        .ok_or_else(|| anyhow::anyhow!("JWT subject is not an EVE character"))?;
    anyhow::ensure!(
        !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_digit()),
        "JWT character id is not decimal"
    );
    let id = id.parse::<i64>()?;
    anyhow::ensure!(
        id > 0 && subject == format!("CHARACTER:EVE:{id}"),
        "JWT character id is not canonical"
    );
    Ok(id)
}

#[cfg(test)]
mod tests {
    use super::parse_subject;

    #[test]
    fn subject_is_exact() {
        assert_eq!(parse_subject("CHARACTER:EVE:42").unwrap(), 42);
        for invalid in [
            "CHARACTER:EVE:0",
            "CHARACTER:EVE:042",
            "CHARACTER:EVE:-1",
            "character:EVE:42",
            "CHARACTER:EVE:42x",
            "CHARACTER:EVE:",
        ] {
            assert!(parse_subject(invalid).is_err(), "{invalid}");
        }
    }
}
