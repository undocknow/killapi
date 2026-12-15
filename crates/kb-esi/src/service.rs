use crate::config::Config;
use crate::crypto::{SessionCodec, TokenCipher, decode_key};
use crate::db::{Database, FeedKind};
use crate::sso::SsoClient;
use kb_core::http::Client;
use kb_core::store::{LocalStore, ReaderOpts, RemoteStore, StoreError, StoreView};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;

#[derive(Clone)]
pub struct Secrets {
    pub client_secret: Arc<str>,
    pub session_key: [u8; 32],
    pub token_key: [u8; 32],
    pub previous_token_key: Option<[u8; 32]>,
}

impl Secrets {
    pub fn from_env() -> anyhow::Result<Self> {
        let client_secret = std::env::var("KB_SSO_CLIENT_SECRET")
            .map_err(|_| anyhow::anyhow!("KB_SSO_CLIENT_SECRET must be set"))?;
        let session_key = env_key("KB_SESSION_KEY")?;
        let token_key = env_key("KB_TOKEN_KEY")?;
        let previous_token_key = std::env::var("KB_TOKEN_KEY_PREV")
            .ok()
            .filter(|value| !value.is_empty())
            .map(|value| decode_key("KB_TOKEN_KEY_PREV", &value))
            .transpose()?;
        anyhow::ensure!(
            !client_secret.is_empty(),
            "KB_SSO_CLIENT_SECRET must not be empty"
        );
        Ok(Self {
            client_secret: Arc::from(client_secret),
            session_key,
            token_key,
            previous_token_key,
        })
    }
}

fn env_key(variable: &str) -> anyhow::Result<[u8; 32]> {
    let value = std::env::var(variable).map_err(|_| anyhow::anyhow!("{variable} must be set"))?;
    decode_key(variable, &value)
}

pub(crate) struct PendingState {
    pub(crate) kind: FeedKind,
    pub(crate) expires_at: i64,
}

pub struct Esi {
    pub(crate) config: Arc<Config>,
    pub(crate) db: Database,
    pub(crate) store: Arc<dyn StoreView>,
    pub(crate) ingest: Client,
    pub(crate) http: reqwest::Client,
    pub(crate) sso: SsoClient,
    pub(crate) sessions: SessionCodec,
    pub(crate) cipher: TokenCipher,
    pub(crate) pending_states: Mutex<HashMap<String, PendingState>>,
    pub(crate) refresh_lock: tokio::sync::Mutex<()>,
    pub(crate) notify: Arc<Notify>,
}

impl Esi {
    pub async fn open(config: Config) -> anyhow::Result<Arc<Self>> {
        config.validate()?;
        let secrets = Secrets::from_env()?;
        let store = open_store_view(&config)?;
        let db = Database::open(&config.database_path()).await?;
        Self::new(config, db, store, secrets)
    }

    pub fn new(
        config: Config,
        db: Database,
        store: Arc<dyn StoreView>,
        secrets: Secrets,
    ) -> anyhow::Result<Arc<Self>> {
        config.validate()?;
        let internal_token = std::env::var(&config.internal_token_env)
            .ok()
            .filter(|value| !value.is_empty())
            .map(Arc::<str>::from);
        let ingest = Client::with_token(&config.ingest_url, internal_token)?;
        let http = reqwest::Client::builder()
            .user_agent(config.user_agent.trim())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(config.request_timeout_secs))
            .build()?;
        let sso = SsoClient::new(
            config.sso.clone(),
            secrets.client_secret.clone(),
            http.clone(),
        );
        let sessions = SessionCodec::new(secrets.session_key);
        let cipher = TokenCipher::new(secrets.token_key, secrets.previous_token_key)?;
        Ok(Arc::new(Self {
            config: Arc::new(config),
            db,
            store,
            ingest,
            http,
            sso,
            sessions,
            cipher,
            pending_states: Mutex::new(HashMap::new()),
            refresh_lock: tokio::sync::Mutex::new(()),
            notify: Arc::new(Notify::new()),
        }))
    }

    pub fn database(&self) -> &Database {
        &self.db
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn cipher(&self) -> &TokenCipher {
        &self.cipher
    }

    pub fn sessions(&self) -> &SessionCodec {
        &self.sessions
    }

    pub fn wake(&self) {
        self.notify.notify_waiters();
    }

    pub async fn corporation_id(&self, character_id: i64) -> anyhow::Result<i64> {
        #[derive(serde::Deserialize)]
        struct Character {
            corporation_id: i64,
        }
        let url = format!(
            "{}/characters/{character_id}/",
            self.config.base_url.trim_end_matches('/')
        );
        let response = self
            .http
            .get(url)
            .header("X-Compatibility-Date", &self.config.compat_date)
            .send()
            .await?;
        let status = response.status();
        let bytes = response.bytes().await?;
        anyhow::ensure!(
            status.is_success(),
            "character lookup returned HTTP {status}"
        );
        let character: Character = serde_json::from_slice(&bytes)?;
        anyhow::ensure!(
            character.corporation_id > 0,
            "character lookup returned an invalid corporation id"
        );
        Ok(character.corporation_id)
    }
}

pub fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .min(i64::MAX as u64) as i64
}

fn open_store_view(config: &Config) -> Result<Arc<dyn StoreView>, StoreError> {
    if let Some(path) = config.store_view.strip_prefix("file:") {
        let path = PathBuf::from(path);
        let store_dir = if path.join("MANIFEST.json").is_file() {
            path
        } else {
            path.join("store")
        };
        Ok(Arc::new(LocalStore::open(
            &store_dir,
            ReaderOpts::default(),
            2,
            64,
        )?))
    } else {
        let token = std::env::var(&config.internal_token_env)
            .ok()
            .filter(|value| !value.is_empty())
            .map(Arc::<str>::from);
        Ok(Arc::new(RemoteStore::with_token(
            &config.store_view,
            token,
        )?))
    }
}
