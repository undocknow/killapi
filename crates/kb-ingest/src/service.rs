use crate::budget::TokenBuckets;
use crate::config::Config;
use crate::db::{Database, LaneStats};
use crate::worker::Accepted;
use kb_core::http::{Client, InternalAuth};
use kb_core::store::{LocalStore, ReaderOpts, RemoteStore, StoreError, StoreView};
use std::path::PathBuf;
use std::sync::atomic::AtomicI64;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{Notify, mpsc};

#[derive(Clone, Copy, Debug)]
pub struct Clock {
    epoch_ms: i64,
    started: tokio::time::Instant,
}

impl Clock {
    pub fn new() -> Self {
        let epoch_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(i64::MAX as u128) as i64;
        Self {
            epoch_ms,
            started: tokio::time::Instant::now(),
        }
    }

    pub fn now_ms(self) -> i64 {
        self.epoch_ms
            .saturating_add(self.started.elapsed().as_millis().min(i64::MAX as u128) as i64)
    }
}

pub struct Ingest {
    pub(crate) config: Arc<Config>,
    pub(crate) db: Database,
    pub(crate) store: Arc<dyn StoreView>,
    pub(crate) store_client: Client,
    pub(crate) esi: reqwest::Client,
    pub(crate) budget: TokenBuckets,
    pub(crate) clock: Clock,
    pub(crate) paused_until_ms: AtomicI64,
    pub(crate) notify: Notify,
    pub(crate) accepted_tx: mpsc::Sender<Accepted>,
    pub(crate) accepted_rx: Mutex<Option<mpsc::Receiver<Accepted>>>,
    pub(crate) queue_cache: Mutex<Option<(Instant, Arc<Vec<LaneStats>>)>>,
}

impl Ingest {
    pub async fn open(config: Config) -> anyhow::Result<Arc<Self>> {
        config.validate()?;
        let store = open_store_view(&config)?;
        let db = Database::open(&config.database_path(), config.limits.max_pending).await?;
        Self::new(config, db, store)
    }

    pub fn new(
        config: Config,
        db: Database,
        store: Arc<dyn StoreView>,
    ) -> anyhow::Result<Arc<Self>> {
        let token = internal_token(&config);
        let store_client = Client::with_token(&config.store_url, token)?;
        let esi = reqwest::Client::builder()
            .timeout(Duration::from_secs(config.esi.request_timeout_secs))
            .build()?;
        let clock = Clock::new();
        let budget = TokenBuckets::new(&config.esi, clock.now_ms());
        let (accepted_tx, accepted_rx) = mpsc::channel(256);
        Ok(Arc::new(Self {
            config: Arc::new(config),
            db,
            store,
            store_client,
            esi,
            budget,
            clock,
            paused_until_ms: AtomicI64::new(0),
            notify: Notify::new(),
            accepted_tx,
            accepted_rx: Mutex::new(Some(accepted_rx)),
            queue_cache: Mutex::new(None),
        }))
    }

    pub fn database(&self) -> &Database {
        &self.db
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn budget(&self) -> &TokenBuckets {
        &self.budget
    }

    pub fn clock(&self) -> Clock {
        self.clock
    }

    pub fn store_view(&self) -> &Arc<dyn StoreView> {
        &self.store
    }

    pub fn internal_auth(&self) -> anyhow::Result<InternalAuth> {
        InternalAuth::from_env(
            &self.config.internal_token_env,
            &self.config.internal_listen,
        )
    }

    pub(crate) fn now_ms(&self) -> i64 {
        self.clock.now_ms()
    }

    pub fn wake(&self) {
        self.notify.notify_waiters();
    }
}

pub fn internal_token(config: &Config) -> Option<Arc<str>> {
    std::env::var(&config.internal_token_env)
        .ok()
        .filter(|token| !token.is_empty())
        .map(Arc::from)
}

pub fn open_store_view(config: &Config) -> Result<Arc<dyn StoreView>, StoreError> {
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
        Ok(Arc::new(RemoteStore::with_token(
            &config.store_view,
            internal_token(config),
        )?))
    }
}
