use crate::{dims::Dims, store::FormatInfo, time::parse_esi_time};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    io::{self, Write as _},
    path::{Path, PathBuf},
    sync::Arc,
};
use thiserror::Error;

pub const EXTRACTOR_VERSION: u16 = 2;
pub const ESI_KILLMAIL_FAMILY: &str = "esi-killmail";

pub const NO_EXTRACTOR: &str = "no_extractor";
pub const MISSING_REQUIRED: &str = "missing_required";
pub const BAD_VALUE: &str = "bad_value";
pub const BAD_JSON: &str = "bad_json";

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
#[error("{reason}")]
pub struct ExtractError {
    pub reason: &'static str,
}

impl ExtractError {
    pub const fn new(reason: &'static str) -> Self {
        Self { reason }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Extracted {
    pub id: u64,
    pub time: u32,
    pub system: u64,
    pub constellation: u32,
    pub region: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub war: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub moon: Option<u64>,
    pub victim: Victim,
    pub attackers: Vec<Attacker>,
    pub items: Vec<Item>,
    pub attackers_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub final_blow: Option<Attacker>,
    pub npc_only: bool,
    pub solo: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Victim {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub character: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub corporation: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub alliance: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub faction: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub damage_taken: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub position: Option<Position>,
    pub ship_type: u64,
    pub ship_group: u32,
    pub ship_category: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Position {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub x: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub y: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub z: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Attacker {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub character: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub corporation: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub alliance: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub faction: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ship_type: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub weapon_type: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub damage_done: Option<i64>,
    pub final_blow: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub security_status: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Item {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flag: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub item_type: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quantity_destroyed: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quantity_dropped: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub singleton: Option<u8>,
    pub depth: u8,
}

pub trait Extractor: Send + Sync {
    fn family(&self) -> &str;

    fn extract(
        &self,
        fmt: &FormatInfo,
        body: &[u8],
        dims: &Dims,
    ) -> Result<Extracted, ExtractError>;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct EsiExtractor;

impl Extractor for EsiExtractor {
    fn family(&self) -> &str {
        ESI_KILLMAIL_FAMILY
    }

    fn extract(
        &self,
        _fmt: &FormatInfo,
        body: &[u8],
        dims: &Dims,
    ) -> Result<Extracted, ExtractError> {
        extract_esi(body, dims)
    }
}

#[derive(Clone)]
pub struct ExtractorRegistry {
    by_family: HashMap<String, Arc<dyn Extractor>>,
}

impl Default for ExtractorRegistry {
    fn default() -> Self {
        let mut registry = Self {
            by_family: HashMap::new(),
        };
        registry.register(EsiExtractor);
        registry
    }
}

impl ExtractorRegistry {
    /// Construct a registry with all built-in extractors registered.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register or replace the extractor for its declared family.
    pub fn register<E: Extractor + 'static>(&mut self, extractor: E) {
        self.register_arc(Arc::new(extractor));
    }

    pub fn register_arc(&mut self, extractor: Arc<dyn Extractor>) {
        self.by_family
            .insert(extractor.family().to_owned(), extractor);
    }

    pub fn extractor(&self, family: &str) -> Option<&Arc<dyn Extractor>> {
        self.by_family.get(family)
    }

    pub fn extract(
        &self,
        fmt: &FormatInfo,
        body: &[u8],
        dims: &Dims,
    ) -> Result<Extracted, ExtractError> {
        self.extractor(&fmt.family)
            .ok_or(ExtractError::new(NO_EXTRACTOR))?
            .extract(fmt, body, dims)
    }
}

#[derive(Debug, Deserialize)]
struct RawKillmail {
    killmail_id: Option<u64>,
    killmail_time: Option<String>,
    solar_system_id: Option<u64>,
    moon_id: Option<u64>,
    war_id: Option<u64>,
    victim: Option<RawVictim>,
    attackers: Option<Vec<RawAttacker>>,
}

#[derive(Debug, Deserialize)]
struct RawVictim {
    character_id: Option<u64>,
    corporation_id: Option<u64>,
    alliance_id: Option<u64>,
    faction_id: Option<u64>,
    damage_taken: Option<u64>,
    position: Option<RawPosition>,
    ship_type_id: Option<u64>,
    items: Option<Vec<RawItem>>,
}

#[derive(Debug, Deserialize)]
struct RawPosition {
    x: Option<f64>,
    y: Option<f64>,
    z: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct RawAttacker {
    character_id: Option<u64>,
    corporation_id: Option<u64>,
    alliance_id: Option<u64>,
    faction_id: Option<u64>,
    ship_type_id: Option<u64>,
    weapon_type_id: Option<u64>,
    damage_done: Option<i64>,
    final_blow: Option<bool>,
    security_status: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct RawItem {
    flag: Option<u64>,
    item_type_id: Option<u64>,
    quantity_destroyed: Option<u64>,
    quantity_dropped: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_singleton")]
    singleton: Option<u8>,
    items: Option<Vec<RawItem>>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum SingletonValue {
    Bool(bool),
    Number(u64),
}

fn deserialize_singleton<'de, D>(deserializer: D) -> Result<Option<u8>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<SingletonValue>::deserialize(deserializer)?
        .map(|value| match value {
            SingletonValue::Bool(value) => Ok(u8::from(value)),
            SingletonValue::Number(value) => u8::try_from(value)
                .map_err(|_| serde::de::Error::custom("singleton must fit in u8")),
        })
        .transpose()
}

fn bad_json_or_value(error: serde_json::Error) -> ExtractError {
    let reason = match error.classify() {
        serde_json::error::Category::Data => BAD_VALUE,
        _ => BAD_JSON,
    };
    ExtractError::new(reason)
}

fn dim_id(id: u64) -> Option<u32> {
    u32::try_from(id).ok()
}

fn extract_esi(body: &[u8], dims: &Dims) -> Result<Extracted, ExtractError> {
    let raw: RawKillmail = serde_json::from_slice(body).map_err(bad_json_or_value)?;
    let missing = || ExtractError::new(MISSING_REQUIRED);
    let id = raw.killmail_id.ok_or_else(missing)?;
    let time = raw.killmail_time.ok_or_else(missing)?;
    let system = raw.solar_system_id.ok_or_else(missing)?;
    let victim = raw.victim.ok_or_else(missing)?;
    let ship_type = victim.ship_type_id.ok_or_else(missing)?;
    let time = parse_esi_time(&time).ok_or(ExtractError::new(BAD_VALUE))?;

    let (constellation, region) = dim_id(system)
        .map(|system| dims.geography(system))
        .unwrap_or((0, 0));
    let (ship_group, ship_category) = dim_id(ship_type)
        .map(|ship| dims.type_hierarchy(ship))
        .unwrap_or((0, 0));

    let mut items = Vec::new();
    flatten_items(victim.items, 0, &mut items)?;
    let attackers: Vec<Attacker> = raw
        .attackers
        .unwrap_or_default()
        .into_iter()
        .map(|attacker| Attacker {
            character: attacker.character_id,
            corporation: attacker.corporation_id,
            alliance: attacker.alliance_id,
            faction: attacker.faction_id,
            ship_type: attacker.ship_type_id,
            weapon_type: attacker.weapon_type_id,
            damage_done: attacker.damage_done,
            final_blow: attacker.final_blow.unwrap_or(false),
            security_status: attacker.security_status,
        })
        .collect();
    let final_blow = attackers
        .iter()
        .find(|attacker| attacker.final_blow)
        .cloned();
    let npc_only = attackers
        .iter()
        .all(|attacker| attacker.character.is_none());
    let attackers_count = attackers.len();
    let solo = attackers_count == 1 && !npc_only;

    Ok(Extracted {
        id,
        time,
        system,
        constellation,
        region,
        war: raw.war_id,
        moon: raw.moon_id,
        victim: Victim {
            character: victim.character_id,
            corporation: victim.corporation_id,
            alliance: victim.alliance_id,
            faction: victim.faction_id,
            damage_taken: victim.damage_taken,
            position: victim.position.map(|position| Position {
                x: position.x,
                y: position.y,
                z: position.z,
            }),
            ship_type,
            ship_group,
            ship_category,
        },
        attackers,
        items,
        attackers_count,
        final_blow,
        npc_only,
        solo,
    })
}

fn flatten_items(
    items: Option<Vec<RawItem>>,
    depth: u8,
    output: &mut Vec<Item>,
) -> Result<(), ExtractError> {
    for item in items.unwrap_or_default() {
        output.push(Item {
            flag: item.flag,
            item_type: item.item_type_id,
            quantity_destroyed: item.quantity_destroyed,
            quantity_dropped: item.quantity_dropped,
            singleton: item.singleton,
            depth,
        });
        let child_depth = depth.checked_add(1).ok_or(ExtractError::new(BAD_VALUE))?;
        flatten_items(item.items, child_depth, output)?;
    }
    Ok(())
}

pub fn quarantine_path(data_dir: &Path, tier: &str) -> PathBuf {
    data_dir.join(tier).join("quarantine.log")
}

/// An append-only quarantine log. Clones share one writer lock; independent
/// instances still use O_APPEND, and every entry is issued as one write.
#[derive(Clone, Debug)]
pub struct Quarantine {
    path: Arc<PathBuf>,
    file: Arc<Mutex<File>>,
}

impl Quarantine {
    pub fn for_tier(data_dir: &Path, tier: &str) -> io::Result<Self> {
        Self::open(quarantine_path(data_dir, tier))
    }

    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        std::fs::create_dir_all(parent)?;
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            path: Arc::new(path.to_owned()),
            file: Arc::new(Mutex::new(file)),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn append(&self, fmt: &FormatInfo, id: u64, error: ExtractError) -> io::Result<()> {
        metrics::counter!(
            "kb_extract_errors_total",
            "fmt" => fmt.fmt_key(),
            "reason" => error.reason,
        )
        .increment(1);
        let line = format!("{id}\t{}\n", error.reason);
        self.file.lock().write_all(line.as_bytes())
    }
}

#[cfg(test)]
mod tests;
