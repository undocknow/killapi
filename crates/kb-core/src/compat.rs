use crate::{
    dims::Dims,
    extract::{ExtractError, Extracted, ExtractorRegistry},
    prices::{PriceHistory, is_fitted_flag, value_item},
    store::{FormatInfo, Record, StoreError, StoreView},
    time::rfc3339,
};
use serde::Serialize;
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

#[derive(Clone)]
pub struct CompatBuilder {
    dims: Arc<Dims>,
    extractors: ExtractorRegistry,
    formats: Arc<Mutex<HashMap<u16, FormatInfo>>>,
    prices: PriceHistory,
}

#[derive(Clone, Debug)]
pub struct CompatRecord {
    pub record: Record,
    pub format: FormatInfo,
    pub extracted: Extracted,
    pub zkb: Zkb,
    space: Space,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Zkb {
    #[serde(rename = "locationID", skip_serializing_if = "Option::is_none")]
    pub location_id: Option<u64>,
    pub hash: String,
    pub fitted_value: f64,
    pub dropped_value: f64,
    pub destroyed_value: f64,
    pub total_value: f64,
    pub total_droppable_value: f64,
    pub attacker_count: usize,
    pub points: u32,
    pub npc: bool,
    pub solo: bool,
    pub awox: bool,
    pub labels: Vec<String>,
    pub href: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Space {
    Highsec,
    Lowsec,
    Nullsec,
    WSpace,
    Abyssal,
    Pochven,
}

impl Space {
    pub fn classify(dims: &Dims, system_id: u64, region_id: u32) -> Self {
        match region_id {
            10000070 => return Self::Pochven,
            11000001..=11000033 => return Self::WSpace,
            12000001..=12000005 => return Self::Abyssal,
            _ => {}
        }
        let security = u32::try_from(system_id)
            .ok()
            .and_then(|id| dims.security(id))
            .unwrap_or(0.0);
        if security >= 0.45 {
            Self::Highsec
        } else if security > 0.0 {
            Self::Lowsec
        } else {
            Self::Nullsec
        }
    }

    pub const fn zkb_label(self) -> &'static str {
        match self {
            Self::Highsec => "loc:highsec",
            Self::Lowsec => "loc:lowsec",
            Self::Nullsec => "loc:nullsec",
            Self::WSpace => "loc:w-space",
            Self::Abyssal => "loc:abyssal",
            Self::Pochven => "loc:pochven",
        }
    }

    pub const fn socket_name(self) -> &'static str {
        match self {
            Self::Highsec => "high",
            Self::Lowsec => "low",
            Self::Nullsec => "null",
            Self::WSpace => "wh",
            Self::Abyssal => "abyssal",
            Self::Pochven => "pochven",
        }
    }
}

impl CompatBuilder {
    pub fn new(dims: Arc<Dims>) -> Self {
        Self::with_prices(dims, PriceHistory::new("/var/lib/killapi/prices"))
    }

    pub fn with_prices(dims: Arc<Dims>, prices: PriceHistory) -> Self {
        Self {
            dims,
            extractors: ExtractorRegistry::new(),
            formats: Arc::new(Mutex::new(HashMap::new())),
            prices,
        }
    }

    pub fn dims(&self) -> &Arc<Dims> {
        &self.dims
    }

    pub fn prices(&self) -> &PriceHistory {
        &self.prices
    }

    pub async fn load(
        &self,
        store: &Arc<dyn StoreView>,
        id: u32,
    ) -> Result<Option<CompatRecord>, StoreError> {
        let Some(record) = store.get(id).await? else {
            return Ok(None);
        };
        let format = if let Some(format) = self
            .formats
            .lock()
            .expect("format cache lock")
            .get(&record.fmt)
            .cloned()
        {
            format
        } else {
            let format = store.format(record.fmt).await?.ok_or_else(|| {
                StoreError::integrity(format!("record format {} is absent", record.fmt))
            })?;
            self.formats
                .lock()
                .expect("format cache lock")
                .insert(record.fmt, format.clone());
            format
        };
        self.build(record, format)
            .map(Some)
            .map_err(|error| StoreError::invalid(format!("extract killmail {id}: {error}")))
    }

    pub fn build_with_format_cache(
        &self,
        record: Record,
        format: Option<FormatInfo>,
    ) -> Result<CompatRecord, StoreError> {
        let format = format.ok_or_else(|| {
            StoreError::integrity(format!("record format {} is absent", record.fmt))
        })?;
        let id = record.id.0;
        self.build(record, format)
            .map_err(|error| StoreError::invalid(format!("extract killmail {id}: {error}")))
    }

    pub fn build(&self, record: Record, format: FormatInfo) -> Result<CompatRecord, ExtractError> {
        let extracted = self.extractors.extract(&format, &record.body, &self.dims)?;
        let space = Space::classify(&self.dims, extracted.system, extracted.region);
        let zkb = make_zkb(&self.dims, &self.prices, &record, &extracted, space);
        Ok(CompatRecord {
            record,
            format,
            extracted,
            zkb,
            space,
        })
    }

    pub fn raw_json(&self, record: &CompatRecord) -> Result<Value, StoreError> {
        Ok(serde_json::from_slice(&record.record.body)?)
    }

    pub fn zkill_json(&self, record: &CompatRecord) -> Result<Value, StoreError> {
        let mut value = self.raw_json(record)?;
        let object = value
            .as_object_mut()
            .ok_or_else(|| StoreError::invalid("killmail body must be a JSON object"))?;
        object.insert("zkb".into(), serde_json::to_value(&record.zkb)?);
        Ok(value)
    }

    pub fn eve_esi_json(&self, record: &CompatRecord) -> Result<Value, StoreError> {
        let mut value = self.raw_json(record)?;
        let object = value
            .as_object_mut()
            .ok_or_else(|| StoreError::invalid("killmail body must be a JSON object"))?;
        object.insert("killmail_hash".into(), record.record.hash.to_hex().into());
        object.insert(
            "killmail_time".into(),
            rfc3339_millis(record.extracted.time).into(),
        );
        object.insert("zkb".into(), serde_json::to_value(&record.zkb)?);
        if let Ok(system_id) = u32::try_from(record.extracted.system) {
            object.insert(
                "solar_system_name".into(),
                self.dims
                    .system(system_id)
                    .map_or(Value::Null, |system| system.name.into()),
            );
            object.insert(
                "solar_system_security".into(),
                serde_json::to_value(self.dims.security(system_id))?,
            );
            if let Some(system) = self.dims.system(system_id) {
                object.insert("region_id".into(), system.region_id.into());
                object.insert(
                    "region_name".into(),
                    self.dims
                        .region_name(system.region_id)
                        .map_or(Value::Null, |name| name.into()),
                );
            }
        }
        if let Some(victim) = object.get_mut("victim").and_then(Value::as_object_mut) {
            let group_id = record.extracted.victim.ship_group;
            if group_id != 0 {
                victim.insert("ship_group_id".into(), group_id.into());
                victim.insert(
                    "ship_group_name".into(),
                    self.dims
                        .group(group_id)
                        .map_or(Value::Null, |group| group.name.into()),
                );
            }
        }
        Ok(value)
    }
}

impl CompatRecord {
    pub fn space(&self) -> Space {
        self.space
    }
}

fn same_id(left: Option<u64>, right: Option<u64>) -> bool {
    left.is_some() && left == right
}

fn is_capital_group(group_id: u32) -> bool {
    matches!(group_id, 547 | 485 | 1538 | 883 | 659 | 30 | 4594)
}

fn is_ship_type_in_group(dims: &Dims, ship_type: Option<u64>, group_id: u32) -> bool {
    ship_type
        .and_then(|id| u32::try_from(id).ok())
        .is_some_and(|id| dims.type_hierarchy(id).0 == group_id)
}

fn attacker_has_group(dims: &Dims, extracted: &Extracted, group_id: u32) -> bool {
    extracted
        .attackers
        .iter()
        .any(|attacker| is_ship_type_in_group(dims, attacker.ship_type, group_id))
}

pub fn make_zkb(
    dims: &Dims,
    prices: &PriceHistory,
    record: &Record,
    extracted: &Extracted,
    space: Space,
) -> Zkb {
    let ship_value = prices.price_or_default(Some(extracted.victim.ship_type), extracted.time);
    let mut fitted_value = 0.0;
    let mut dropped_value = 0.0;
    let mut destroyed_value = 0.0;
    let mut total_droppable_value = 0.0;
    for item in &extracted.items {
        let quantity = item.quantity_dropped.unwrap_or(0) + item.quantity_destroyed.unwrap_or(0);
        let value = value_item(
            prices,
            extracted.time,
            item.item_type,
            item.singleton,
            quantity,
        );
        if is_fitted_flag(item.flag) {
            fitted_value += value;
        }
        dropped_value += value_item(
            prices,
            extracted.time,
            item.item_type,
            item.singleton,
            item.quantity_dropped.unwrap_or(0),
        );
        destroyed_value += value_item(
            prices,
            extracted.time,
            item.item_type,
            item.singleton,
            item.quantity_destroyed.unwrap_or(0),
        );
        total_droppable_value += value;
    }
    let final_blow = extracted.final_blow.as_ref();
    let awox = final_blow
        .is_some_and(|attacker| same_id(attacker.corporation, extracted.victim.corporation));
    let alliance_awox =
        final_blow.is_some_and(|attacker| same_id(attacker.alliance, extracted.victim.alliance));
    let faction_awox =
        final_blow.is_some_and(|attacker| same_id(attacker.faction, extracted.victim.faction));
    let victim_capital = is_capital_group(extracted.victim.ship_group);
    let capital_involved = victim_capital
        || extracted.attackers.iter().any(|attacker| {
            attacker
                .ship_type
                .and_then(|id| u32::try_from(id).ok())
                .is_some_and(|id| is_capital_group(dims.type_hierarchy(id).0))
        });
    let super_involved =
        extracted.victim.ship_group == 659 || attacker_has_group(dims, extracted, 659);
    let titan_involved =
        extracted.victim.ship_group == 30 || attacker_has_group(dims, extracted, 30);

    let solo = extracted
        .attackers
        .iter()
        .filter(|attacker| attacker.character.is_some())
        .count()
        == 1
        && !matches!(extracted.victim.ship_group, 29 | 237)
        && !matches!(extracted.victim.ship_type, 670..=674);
    let mut labels = Vec::with_capacity(16);
    labels.push(space.zkb_label().to_owned());
    labels.push(format!("cat:{}", extracted.victim.ship_category));
    labels.push(if extracted.npc_only { "npc" } else { "pvp" }.to_owned());
    if solo {
        labels.push("solo".into());
    }
    if space == Space::Highsec && !extracted.npc_only && !solo && extracted.attackers_count > 1 {
        labels.push("ganked".into());
    }
    if alliance_awox {
        labels.push("a:awox".into());
    }
    if faction_awox {
        labels.push("f:awox".into());
    }
    match extracted.attackers_count {
        0 => {}
        1 if !solo => labels.push("#:1".into()),
        2..=4 => labels.push("#:2+".into()),
        5..=9 => labels.push("#:5+".into()),
        10..=24 => labels.push("#:10+".into()),
        25..=49 => labels.push("#:25+".into()),
        50..=99 => labels.push("#:50+".into()),
        100..=999 => labels.push("#:100+".into()),
        _ => labels.push("#:1000+".into()),
    }
    if victim_capital {
        labels.push("capital".into());
    }
    if capital_involved {
        labels.push("capinv".into());
    }
    if super_involved {
        labels.push("super".into());
    }
    if titan_involved {
        labels.push("titan".into());
    }
    labels.push("isk:under1b".into());
    let hour = (extracted.time % 86_400) / 3_600;
    labels.push(
        match hour {
            8..=13 => "tz:au",
            14..=16 => "tz:ru",
            17..=21 => "tz:eu",
            22..=23 | 0..=3 => "tz:use",
            _ => "tz:usw",
        }
        .into(),
    );

    Zkb {
        location_id: extracted.moon,
        hash: record.hash.to_hex(),
        fitted_value,
        dropped_value,
        destroyed_value: ship_value + destroyed_value,
        total_value: ship_value + dropped_value + destroyed_value,
        total_droppable_value,
        attacker_count: extracted.attackers_count,
        points: 1,
        npc: extracted.npc_only,
        solo,
        awox,
        labels,
        href: format!("https://zkillboard.com/kill/{}/", record.id.0),
    }
}

/// The class names used by EVE-KILL's killmail type filters.
pub fn ship_class(group_id: u32) -> Option<&'static str> {
    match group_id {
        25 | 324 | 830 | 831 | 834 | 893 | 1283 | 1527 => Some("frigates"),
        420 | 1305 | 1534 => Some("destroyers"),
        26 | 358 | 832 | 833 | 906 | 894 | 963 | 1972 => Some("cruisers"),
        419 | 1201 | 540 => Some("battlecruisers"),
        27 | 898 | 900 => Some("battleships"),
        547 | 485 | 1538 | 883 | 659 | 30 | 4594 => Some("capitals"),
        513 | 902 => Some("freighters"),
        _ => None,
    }
}

pub fn slot_name(flag: impl Into<Option<u64>>) -> &'static str {
    match flag.into().unwrap_or(0) {
        27..=34 => "high",
        19..=26 => "mid",
        11..=18 => "low",
        92..=99 => "rig",
        125..=132 => "subsystem",
        159..=163 => "fighter",
        164..=165 => "service",
        5 => "cargo",
        87 => "drone",
        88 => "booster",
        89 => "implant",
        90 => "ship_maintenance_bay",
        133 => "fuel",
        155 => "fleet",
        158 => "fighter_bay",
        134..=151 => "specialized",
        _ => "other",
    }
}

pub fn format_isk(value: f64) -> String {
    if value <= 0.0 {
        return "0".into();
    }
    let (scaled, suffix) = if value >= 1e12 {
        (value / 1e12, "T")
    } else if value >= 1e9 {
        (value / 1e9, "B")
    } else if value >= 1e6 {
        (value / 1e6, "M")
    } else if value >= 1e3 {
        (value / 1e3, "K")
    } else {
        return value.round().to_string();
    };
    format!("{scaled:.2}{suffix}")
}

pub fn rfc3339_millis(timestamp: u32) -> String {
    let mut value = rfc3339(timestamp);
    value.pop();
    value.push_str(".000Z");
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        extract::ESI_KILLMAIL_FAMILY,
        ids::Hash20,
        store::{FormatOrigin, Record},
    };
    use serde_json::json;

    fn dims() -> Dims {
        let mut dims = Dims::new(1);
        dims.systems.insert(30000142, (1, 10000002, "Jita".into()));
        dims.security.insert(30000142, 0.95);
        dims.types.insert(587, (25, "Rifter".into()));
        dims.types.insert(30, (30, "Titan".into()));
        dims.groups.insert(25, (6, "Frigate".into()));
        dims.groups.insert(30, (6, "Titan".into()));
        dims
    }

    fn record() -> CompatRecord {
        let body = json!({
            "killmail_id": 42,
            "killmail_time": "2020-01-02T03:04:05Z",
            "solar_system_id": 30000142,
            "moon_id": 60003760,
            "victim": {
                "corporation_id": 100,
                "alliance_id": 200,
                "faction_id": 300,
                "ship_type_id": 587
            },
            "attackers": [{
                "character_id": 7,
                "corporation_id": 100,
                "alliance_id": 200,
                "faction_id": 300,
                "ship_type_id": 30,
                "final_blow": true
            }]
        });
        let builder = CompatBuilder::new(Arc::new(dims()));
        builder
            .build(
                Record::new(42, Hash20([1; 20]), 1, serde_json::to_vec(&body).unwrap()),
                FormatInfo::new(1, ESI_KILLMAIL_FAMILY, None, FormatOrigin::Esi),
            )
            .unwrap()
    }

    #[test]
    fn metadata_is_local_and_provider_json_has_expected_names() {
        let record = record();
        assert_eq!(record.zkb.location_id, Some(60003760));
        assert_eq!(record.zkb.hash, "0101010101010101010101010101010101010101");
        assert_eq!(record.zkb.total_value, 0.01);
        assert_eq!(record.zkb.attacker_count, 1);
        assert_eq!(record.zkb.points, 1);
        assert!(record.zkb.npc == false);
        assert!(record.zkb.solo);
        assert!(record.zkb.awox);
        assert!(record.zkb.labels.contains(&"loc:highsec".into()));
        assert!(record.zkb.labels.contains(&"capinv".into()));
        assert!(record.zkb.labels.contains(&"titan".into()));
        assert_eq!(record.zkb.href, "https://zkillboard.com/kill/42/");
        let zkill = CompatBuilder::new(Arc::new(dims()))
            .zkill_json(&record)
            .unwrap();
        assert_eq!(zkill["zkb"]["locationID"], 60003760);
        assert_eq!(zkill["zkb"]["totalValue"], 0.01);
        assert!(zkill.get("killmail_hash").is_none());
        let esi = CompatBuilder::new(Arc::new(dims()))
            .eve_esi_json(&record)
            .unwrap();
        assert_eq!(esi["killmail_hash"], record.zkb.hash);
        assert_eq!(esi["killmail_time"], "2020-01-02T03:04:05.000Z");
        assert_eq!(esi["zkb"]["totalValue"], record.zkb.total_value);
        assert_eq!(esi["zkb"]["attackerCount"], 1);
        assert_eq!(esi["solar_system_name"], "Jita");
        assert_eq!(esi["region_id"], 10000002);
        assert_eq!(esi["solar_system_security"], 0.95);
        assert_eq!(esi["victim"]["ship_group_id"], 25);
        assert_eq!(esi["victim"]["ship_group_name"], "Frigate");
    }

    #[test]
    fn historical_prices_value_ship_and_items() {
        let directory = tempfile::tempdir().unwrap();
        let history = crate::prices::PriceHistory::new(directory.path());
        let mut prices = std::collections::BTreeMap::new();
        prices.insert(587, 100.0);
        prices.insert(34, 2.5);
        prices.insert(35, 99.0);
        history.write_day("2020-01-01", &prices).unwrap();
        let body = json!({
            "killmail_id": 43,
            "killmail_time": "2020-01-02T03:04:05Z",
            "solar_system_id": 30000142,
            "victim": {
                "ship_type_id": 587,
                "items": [
                    {"flag": 27, "item_type_id": 34, "quantity_destroyed": 2, "quantity_dropped": 3},
                    {"flag": 5, "item_type_id": 35, "quantity_dropped": 10, "singleton": 2}
                ]
            },
            "attackers": [{"character_id": 7, "final_blow": true}]
        });
        let builder = CompatBuilder::with_prices(Arc::new(dims()), history);
        let record = builder
            .build(
                Record::new(43, Hash20([1; 20]), 1, serde_json::to_vec(&body).unwrap()),
                FormatInfo::new(1, ESI_KILLMAIL_FAMILY, None, FormatOrigin::Esi),
            )
            .unwrap();
        assert_eq!(record.zkb.fitted_value, 12.5);
        assert_eq!(record.zkb.dropped_value, 7.6);
        assert_eq!(record.zkb.destroyed_value, 105.0);
        assert_eq!(record.zkb.total_value, 112.6);
        assert_eq!(record.zkb.total_droppable_value, 12.6);
    }

    #[test]
    fn space_covers_security_and_special_regions() {
        let mut dims = Dims::new(1);
        dims.security.insert(1, 0.45);
        dims.security.insert(2, 0.44);
        dims.security.insert(3, 0.0);
        for (id, region, expected) in [
            (1, 0, Space::Highsec),
            (2, 0, Space::Lowsec),
            (3, 0, Space::Nullsec),
            (4, 11000001, Space::WSpace),
            (5, 12000001, Space::Abyssal),
            (6, 10000070, Space::Pochven),
        ] {
            assert_eq!(Space::classify(&dims, id, region), expected);
        }
        assert_eq!(Space::WSpace.zkb_label(), "loc:w-space");
        assert_eq!(Space::WSpace.socket_name(), "wh");
    }

    #[test]
    fn slots_and_formatting_match_provider_contracts() {
        for (flag, expected) in [
            (27, "high"),
            (19, "mid"),
            (11, "low"),
            (92, "rig"),
            (125, "subsystem"),
            (159, "fighter"),
            (164, "service"),
            (5, "cargo"),
            (87, "drone"),
            (88, "booster"),
            (89, "implant"),
            (90, "ship_maintenance_bay"),
            (133, "fuel"),
            (155, "fleet"),
            (158, "fighter_bay"),
            (134, "specialized"),
            (0, "other"),
        ] {
            assert_eq!(slot_name(flag), expected);
        }
        assert_eq!(slot_name(Some(27_u64)), "high");
        assert_eq!(slot_name(None), "other");
        assert_eq!(format_isk(0.01), "0");
        assert_eq!(format_isk(1_000.0), "1.00K");
        assert_eq!(format_isk(1_000_000.0), "1.00M");
        assert_eq!(format_isk(1_000_000_000.0), "1.00B");
        assert_eq!(format_isk(1_000_000_000_000.0), "1.00T");
        assert_eq!(rfc3339_millis(0), "1970-01-01T00:00:00.000Z");
    }
}
