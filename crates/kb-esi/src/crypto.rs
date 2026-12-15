use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use hmac::{Hmac, Mac};
use rand::RngCore as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;

const NONCE_BYTES: usize = 24;
const TAG_BYTES: usize = 16;

#[derive(Clone)]
pub struct TokenCipher {
    current: KeySlot,
    previous: Option<KeySlot>,
}

#[derive(Clone)]
struct KeySlot {
    id: u8,
    key: Arc<[u8; 32]>,
}

impl TokenCipher {
    pub fn new(current: [u8; 32], previous: Option<[u8; 32]>) -> anyhow::Result<Self> {
        let current = KeySlot::new(current);
        let previous = previous.map(KeySlot::new);
        if let Some(previous) = &previous {
            anyhow::ensure!(
                previous.id != current.id,
                "current and previous token keys have the same key id"
            );
        }
        Ok(Self { current, previous })
    }

    pub fn encrypt(&self, character_id: i64, plaintext: &str) -> Vec<u8> {
        let cipher = XChaCha20Poly1305::new(self.current.key.as_ref().into());
        let mut nonce = [0_u8; NONCE_BYTES];
        rand::rng().fill_bytes(&mut nonce);
        let ciphertext = cipher
            .encrypt(
                &XNonce::try_from(&nonce[..]).expect("24-byte nonce"),
                Payload {
                    msg: plaintext.as_bytes(),
                    aad: &character_id.to_be_bytes(),
                },
            )
            .expect("XChaCha20-Poly1305 encryption cannot fail with a 32-byte key");
        let mut stored = Vec::with_capacity(1 + NONCE_BYTES + ciphertext.len());
        stored.push(self.current.id);
        stored.extend_from_slice(&nonce);
        stored.extend_from_slice(&ciphertext);
        stored
    }

    pub fn decrypt(&self, character_id: i64, stored: &[u8]) -> anyhow::Result<String> {
        anyhow::ensure!(
            stored.len() >= 1 + NONCE_BYTES + TAG_BYTES,
            "encrypted refresh token is truncated"
        );
        let slot = if self.current.id == stored[0] {
            &self.current
        } else {
            self.previous
                .as_ref()
                .filter(|slot| slot.id == stored[0])
                .ok_or_else(|| anyhow::anyhow!("unknown token key id"))?
        };
        let cipher = XChaCha20Poly1305::new(slot.key.as_ref().into());
        let plaintext = cipher
            .decrypt(
                &XNonce::try_from(&stored[1..1 + NONCE_BYTES]).expect("24-byte nonce"),
                Payload {
                    msg: &stored[1 + NONCE_BYTES..],
                    aad: &character_id.to_be_bytes(),
                },
            )
            .map_err(|_| anyhow::anyhow!("refresh token authentication failed"))?;
        String::from_utf8(plaintext).map_err(Into::into)
    }
}

impl KeySlot {
    fn new(key: [u8; 32]) -> Self {
        // A fingerprint-derived id keeps old blobs decryptable across any number of rotations.
        let id = Sha256::digest(key)[0];
        Self {
            id,
            key: Arc::new(key),
        }
    }
}

#[derive(Clone)]
pub struct SessionCodec {
    key: Arc<[u8; 32]>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Session {
    pub cid: i64,
    pub name: String,
    pub exp: i64,
}

impl SessionCodec {
    pub fn new(key: [u8; 32]) -> Self {
        Self { key: Arc::new(key) }
    }

    pub fn issue(&self, character_id: i64, name: &str, now: i64) -> String {
        let session = Session {
            cid: character_id,
            name: name.to_owned(),
            exp: now + 3_600,
        };
        self.encode(&session)
    }

    pub fn encode(&self, session: &Session) -> String {
        let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(session).expect("session JSON"));
        let signature = self.sign(payload.as_bytes());
        format!("{payload}.{}", URL_SAFE_NO_PAD.encode(signature))
    }

    pub fn decode(&self, cookie: &str, now: i64) -> Option<Session> {
        let (payload, supplied) = cookie.split_once('.')?;
        if supplied.contains('.') || payload.is_empty() {
            return None;
        }
        let supplied = URL_SAFE_NO_PAD.decode(supplied).ok()?;
        let mut mac =
            Hmac::<Sha256>::new_from_slice(self.key.as_ref()).expect("HMAC accepts a 32-byte key");
        mac.update(payload.as_bytes());
        mac.verify_slice(&supplied).ok()?;
        let bytes = URL_SAFE_NO_PAD.decode(payload).ok()?;
        let session: Session = serde_json::from_slice(&bytes).ok()?;
        if session.cid <= 0
            || session.exp <= now
            || session.exp > now + 3_600
            || session.name.is_empty()
        {
            return None;
        }
        Some(session)
    }

    fn sign(&self, payload: &[u8]) -> Vec<u8> {
        let mut mac =
            Hmac::<Sha256>::new_from_slice(self.key.as_ref()).expect("HMAC accepts a 32-byte key");
        mac.update(payload);
        mac.finalize().into_bytes().to_vec()
    }
}

pub fn cookie(name: &str, value: &str, max_age: i64) -> String {
    format!("{name}={value}; Path=/auth; HttpOnly; Secure; SameSite=Lax; Max-Age={max_age}")
}

pub fn decode_key(variable: &str, value: &str) -> anyhow::Result<[u8; 32]> {
    let bytes = STANDARD
        .decode(value)
        .map_err(|error| anyhow::anyhow!("{variable} is not valid base64: {error}"))?;
    bytes
        .try_into()
        .map_err(|_| anyhow::anyhow!("{variable} must decode to exactly 32 bytes"))
}
