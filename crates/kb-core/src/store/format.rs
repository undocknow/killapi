use super::{Record, StoreError, read_u32};
use crate::ids::{Hash20, KillId};
use bytes::{Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, fs, path::Path};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FormatOrigin {
    Esi,
    Everef,
}

impl FormatOrigin {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Esi => "esi",
            Self::Everef => "everef",
        }
    }

    pub fn parse(value: &str) -> Result<Self, StoreError> {
        match value {
            "esi" => Ok(Self::Esi),
            "everef" => Ok(Self::Everef),
            _ => Err(StoreError::invalid(format!(
                "unknown format origin {value:?}"
            ))),
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct FormatInfo {
    pub id: u16,
    pub family: String,
    #[serde(default)]
    pub compat: Option<String>,
    pub origin: FormatOrigin,
    pub media_type: String,
}

impl FormatInfo {
    pub fn new(
        id: u16,
        family: impl Into<String>,
        compat: Option<String>,
        origin: FormatOrigin,
    ) -> Self {
        Self {
            id,
            family: family.into(),
            compat,
            origin,
            media_type: "application/json".into(),
        }
    }

    pub fn fmt_key(&self) -> String {
        format!(
            "{};{};{}",
            self.family,
            self.compat.as_deref().unwrap_or(""),
            self.origin.as_str()
        )
    }

    pub fn http_header(&self) -> String {
        format!(
            "{}; compat={}; origin={}",
            self.family,
            self.compat.as_deref().unwrap_or(""),
            self.origin.as_str()
        )
    }

    pub fn from_fmt_key(id: u16, key: &str) -> Result<Self, StoreError> {
        let (family, compat, origin) = parse_fmt_key(key)?;
        Ok(Self::new(id, family, compat, origin))
    }
}

pub fn parse_fmt_key(key: &str) -> Result<(&str, Option<String>, FormatOrigin), StoreError> {
    let mut parts = key.split(';');
    let family = parts.next().unwrap_or_default();
    let compat = parts
        .next()
        .ok_or_else(|| StoreError::invalid("format key needs three fields"))?;
    let origin = parts
        .next()
        .ok_or_else(|| StoreError::invalid("format key needs three fields"))?;
    if parts.next().is_some() || family.is_empty() || family.len() > 255 || key.len() > 255 {
        return Err(StoreError::invalid("invalid format key"));
    }
    if family.bytes().any(|b| b.is_ascii_control() || b == b';') {
        return Err(StoreError::invalid("invalid format family"));
    }
    Ok((
        family,
        (!compat.is_empty()).then(|| compat.to_owned()),
        FormatOrigin::parse(origin)?,
    ))
}

#[derive(Clone, Debug, Default)]
pub struct FormatRegistry {
    formats: Vec<FormatInfo>,
    by_key: HashMap<(String, Option<String>, FormatOrigin), u16>,
}

impl FormatRegistry {
    pub fn new(formats: Vec<FormatInfo>) -> Result<Self, StoreError> {
        let mut registry = Self::default();
        for (index, format) in formats.into_iter().enumerate() {
            let expected =
                u16::try_from(index + 1).map_err(|_| StoreError::invalid("too many formats"))?;
            if format.id != expected {
                return Err(StoreError::invalid(format!(
                    "format id {} is not its 1-based position {expected}",
                    format.id
                )));
            }
            registry.insert(format)?;
        }
        Ok(registry)
    }

    pub fn formats(&self) -> &[FormatInfo] {
        &self.formats
    }

    pub fn get(&self, id: u16) -> Option<&FormatInfo> {
        id.checked_sub(1)
            .and_then(|index| self.formats.get(index as usize))
    }

    pub fn by_fmt_key(&self, key: &str) -> Result<Option<&FormatInfo>, StoreError> {
        let (family, compat, origin) = parse_fmt_key(key)?;
        Ok(self
            .by_key
            .get(&(family.to_owned(), compat, origin))
            .and_then(|id| self.get(*id)))
    }

    pub fn intern(&mut self, key: &str) -> Result<u16, StoreError> {
        let (family, compat, origin) = parse_fmt_key(key)?;
        let map_key = (family.to_owned(), compat.clone(), origin);
        if let Some(id) = self.by_key.get(&map_key) {
            return Ok(*id);
        }
        let id = u16::try_from(self.formats.len() + 1)
            .map_err(|_| StoreError::invalid("format registry exhausted u16 ids"))?;
        self.insert(FormatInfo::new(id, family, compat, origin))?;
        Ok(id)
    }

    fn insert(&mut self, format: FormatInfo) -> Result<(), StoreError> {
        let key = (format.family.clone(), format.compat.clone(), format.origin);
        if let Some(existing) = self.by_key.insert(key, format.id) {
            if existing != format.id {
                return Err(StoreError::invalid(
                    "duplicate format key with different ids",
                ));
            }
        }
        self.formats.push(format);
        Ok(())
    }

    pub fn load(path: &Path) -> Result<Self, StoreError> {
        let bytes = fs::read(path).map_err(|e| StoreError::io_at(path, e))?;
        Self::new(serde_json::from_slice(&bytes)?)
    }

    pub fn commit(&self, path: &Path) -> Result<(), StoreError> {
        super::manifest::atomic_write(path, &serde_json::to_vec_pretty(&self.formats)?)
    }
}

pub fn encode_append_frame(record: &Record, fmt_key: &str) -> Result<Bytes, StoreError> {
    if fmt_key.len() > u8::MAX as usize {
        return Err(StoreError::invalid("format key exceeds 255 bytes"));
    }
    let body_len =
        u32::try_from(record.body.len()).map_err(|_| StoreError::invalid("body exceeds u32"))?;
    let mut out = BytesMut::with_capacity(4 + 1 + fmt_key.len() + 20 + 4 + record.body.len());
    out.extend_from_slice(&record.id.0.to_le_bytes());
    out.extend_from_slice(&[fmt_key.len() as u8]);
    out.extend_from_slice(fmt_key.as_bytes());
    out.extend_from_slice(&record.hash.0);
    out.extend_from_slice(&body_len.to_le_bytes());
    out.extend_from_slice(&record.body);
    Ok(out.freeze())
}

/// Decodes one Step 3 append frame and returns it with the number of bytes consumed.
pub fn decode_append_frame(bytes: &[u8]) -> Result<(Record, String, usize), StoreError> {
    if bytes.len() < 4 + 1 + 20 + 4 {
        return Err(StoreError::invalid("short append frame"));
    }
    let id =
        KillId::try_from(read_u32(bytes, 0)).map_err(|e| StoreError::invalid(e.to_string()))?;
    let fmt_len = bytes[4] as usize;
    let fixed_end = 4 + 1 + fmt_len + 20 + 4;
    if bytes.len() < fixed_end {
        return Err(StoreError::invalid("short append frame format"));
    }
    let fmt_key = std::str::from_utf8(&bytes[5..5 + fmt_len])
        .map_err(|e| StoreError::invalid(format!("format key is not UTF-8: {e}")))?
        .to_owned();
    parse_fmt_key(&fmt_key)?;
    let hash_start = 5 + fmt_len;
    let mut hash = [0_u8; 20];
    hash.copy_from_slice(&bytes[hash_start..hash_start + 20]);
    let body_len = read_u32(bytes, hash_start + 20) as usize;
    let end = fixed_end
        .checked_add(body_len)
        .ok_or_else(|| StoreError::invalid("frame length overflow"))?;
    if bytes.len() < end {
        return Err(StoreError::invalid("short append frame body"));
    }
    Ok((
        Record {
            id,
            hash: Hash20(hash),
            fmt: 0,
            ingested_at: 0,
            body: Bytes::copy_from_slice(&bytes[fixed_end..end]),
        },
        fmt_key,
        end,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_and_frame_round_trip() {
        let mut registry = FormatRegistry::default();
        let id = registry.intern("esi-killmail;2020-01-01;esi").unwrap();
        assert_eq!(id, 1);
        assert_eq!(registry.intern("esi-killmail;2020-01-01;esi").unwrap(), 1);
        let everef = registry.intern("esi-killmail;;everef").unwrap();
        assert_eq!(everef, 2);
        assert_eq!(registry.get(2).unwrap().fmt_key(), "esi-killmail;;everef");

        let record = Record::new(42, Hash20([7; 20]), id, Bytes::from_static(b"{\"x\":1}"));
        let frame = encode_append_frame(&record, &registry.get(id).unwrap().fmt_key()).unwrap();
        let (decoded, key, used) = decode_append_frame(&frame).unwrap();
        assert_eq!(used, frame.len());
        assert_eq!(decoded.id, record.id);
        assert_eq!(decoded.hash, record.hash);
        assert_eq!(decoded.body, record.body);
        assert_eq!(key, "esi-killmail;2020-01-01;esi");
        assert!(
            registry
                .by_fmt_key("esi-killmail;;everef")
                .unwrap()
                .is_some()
        );
    }
}
