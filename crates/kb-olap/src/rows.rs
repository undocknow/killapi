use clickhouse::Row;
use kb_core::{
    compat::{Space, make_zkb},
    dims::Dims,
    extract::{BAD_VALUE, ExtractError, Extracted, ExtractorRegistry},
    prices::PriceHistory,
    store::{FormatInfo, Record},
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, Row)]
pub struct KillRow {
    pub killmail_id: u32,
    pub killmail_time: u32,
    pub solar_system_id: u32,
    pub constellation_id: u32,
    pub region_id: u32,
    pub war_id: u32,
    pub victim_character_id: u64,
    pub victim_corporation_id: u64,
    pub victim_alliance_id: u64,
    pub victim_faction_id: u32,
    pub victim_ship_type_id: u32,
    pub victim_ship_group_id: u32,
    pub victim_ship_category_id: u32,
    pub damage_taken: i64,
    pub attackers_count: u16,
    pub npc_only: u8,
    pub solo: u8,
    pub fb_character_id: u64,
    pub fb_corporation_id: u64,
    pub fb_alliance_id: u64,
    pub fb_faction_id: u32,
    pub fb_ship_type_id: u32,
    pub fb_weapon_type_id: u32,
    pub pos_x: Option<f64>,
    pub pos_y: Option<f64>,
    pub pos_z: Option<f64>,
    pub items_count: u32,
    pub value_total: Option<f64>,
    pub fmt: u16,
    pub extractor_version: u16,
    pub seq: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, Row)]
pub struct AttackerRow {
    pub killmail_id: u32,
    pub killmail_time: u32,
    pub character_id: u64,
    pub corporation_id: u64,
    pub alliance_id: u64,
    pub faction_id: u32,
    pub ship_type_id: u32,
    pub weapon_type_id: u32,
    pub damage_done: i64,
    pub final_blow: u8,
    pub security_status: f32,
}

#[derive(Clone, Debug, Serialize, Deserialize, Row)]
pub struct ItemRow {
    pub killmail_id: u32,
    pub killmail_time: u32,
    pub flag: u16,
    pub item_type_id: u32,
    pub quantity_destroyed: u64,
    pub quantity_dropped: u64,
    pub singleton: u8,
    pub depth: u8,
}

#[derive(Clone, Debug)]
pub struct RecordRows {
    pub kill: KillRow,
    pub attackers: Vec<AttackerRow>,
    pub items: Vec<ItemRow>,
}

#[derive(Clone, Debug, Deserialize, Row)]
pub struct IdRow {
    pub killmail_id: u32,
}

#[derive(Clone, Debug, Deserialize, Row)]
pub struct SeqRow {
    pub seq: u64,
}

#[derive(Clone, Debug, Deserialize, Row)]
pub struct CountRow {
    pub count: u64,
}

fn id32(value: Option<u64>) -> u32 {
    value
        .and_then(|value| u32::try_from(value).ok())
        .unwrap_or(0)
}

fn id64(value: Option<u64>) -> u64 {
    value.unwrap_or(0)
}

fn damage(value: Option<i64>) -> i64 {
    value.unwrap_or(0)
}

pub fn rows_for_extracted(
    record: &Record,
    extracted: &Extracted,
    seq: u64,
    include_items: bool,
    value_total: Option<f64>,
) -> Result<RecordRows, ExtractError> {
    if extracted.id != u64::from(record.id.0) {
        return Err(ExtractError::new(BAD_VALUE));
    }
    let victim = &extracted.victim;
    let final_blow = extracted.final_blow.as_ref();
    let position = victim.position;
    let kill = KillRow {
        killmail_id: record.id.0,
        killmail_time: extracted.time,
        solar_system_id: id32(Some(extracted.system)),
        constellation_id: extracted.constellation,
        region_id: extracted.region,
        war_id: id32(extracted.war),
        victim_character_id: id64(victim.character),
        victim_corporation_id: id64(victim.corporation),
        victim_alliance_id: id64(victim.alliance),
        victim_faction_id: id32(victim.faction),
        victim_ship_type_id: id32(Some(victim.ship_type)),
        victim_ship_group_id: victim.ship_group,
        victim_ship_category_id: victim.ship_category,
        damage_taken: damage(victim.damage_taken),
        attackers_count: u16::try_from(extracted.attackers_count).unwrap_or(u16::MAX),
        npc_only: u8::from(extracted.npc_only),
        solo: u8::from(extracted.solo),
        fb_character_id: final_blow.map_or(0, |attacker| id64(attacker.character)),
        fb_corporation_id: final_blow.map_or(0, |attacker| id64(attacker.corporation)),
        fb_alliance_id: final_blow.map_or(0, |attacker| id64(attacker.alliance)),
        fb_faction_id: final_blow.map_or(0, |attacker| id32(attacker.faction)),
        fb_ship_type_id: final_blow.map_or(0, |attacker| id32(attacker.ship_type)),
        fb_weapon_type_id: final_blow.map_or(0, |attacker| id32(attacker.weapon_type)),
        pos_x: position.and_then(|position| position.x),
        pos_y: position.and_then(|position| position.y),
        pos_z: position.and_then(|position| position.z),
        items_count: u32::try_from(extracted.items.len()).unwrap_or(u32::MAX),
        value_total,
        fmt: record.fmt,
        extractor_version: kb_core::extract::EXTRACTOR_VERSION,
        seq,
    };
    let attackers = extracted
        .attackers
        .iter()
        .map(|attacker| AttackerRow {
            killmail_id: record.id.0,
            killmail_time: extracted.time,
            character_id: id64(attacker.character),
            corporation_id: id64(attacker.corporation),
            alliance_id: id64(attacker.alliance),
            faction_id: id32(attacker.faction),
            ship_type_id: id32(attacker.ship_type),
            weapon_type_id: id32(attacker.weapon_type),
            damage_done: attacker.damage_done.unwrap_or(0),
            final_blow: u8::from(attacker.final_blow),
            security_status: attacker.security_status.unwrap_or(0.0) as f32,
        })
        .collect();
    let items = if include_items {
        extracted
            .items
            .iter()
            .map(|item| ItemRow {
                killmail_id: record.id.0,
                killmail_time: extracted.time,
                flag: u16::try_from(item.flag.unwrap_or(0)).unwrap_or(u16::MAX),
                item_type_id: id32(item.item_type),
                quantity_destroyed: item.quantity_destroyed.unwrap_or(0),
                quantity_dropped: item.quantity_dropped.unwrap_or(0),
                singleton: item.singleton.unwrap_or(0),
                depth: item.depth,
            })
            .collect()
    } else {
        Vec::new()
    };
    Ok(RecordRows {
        kill,
        attackers,
        items,
    })
}

pub fn extract_record(
    record: &Record,
    format: &FormatInfo,
    registry: &ExtractorRegistry,
    dims: &Dims,
    seq: u64,
    include_items: bool,
) -> Result<RecordRows, ExtractError> {
    let prices = PriceHistory::new("/nonexistent");
    extract_record_with_prices(record, format, registry, dims, &prices, seq, include_items)
}

pub fn extract_record_with_prices(
    record: &Record,
    format: &FormatInfo,
    registry: &ExtractorRegistry,
    dims: &Dims,
    prices: &PriceHistory,
    seq: u64,
    include_items: bool,
) -> Result<RecordRows, ExtractError> {
    let extracted = registry.extract(format, &record.body, dims)?;
    let space = Space::classify(dims, extracted.system, extracted.region);
    let value_total = make_zkb(dims, prices, record, &extracted, space).total_value;
    rows_for_extracted(record, &extracted, seq, include_items, Some(value_total))
}

#[cfg(test)]
mod tests {
    use super::*;
    use kb_core::{
        extract::ExtractorRegistry,
        ids::Hash20,
        store::{FormatInfo, FormatOrigin},
    };

    #[test]
    fn rows_preserve_absent_ids_and_item_toggle() {
        let generated = kb_testkit::Generator::new(7).kill(42);
        let format = FormatInfo::new(1, "esi-killmail", None, FormatOrigin::Esi);
        let record = Record::new(
            42,
            Hash20::from_hex(&generated.hash).unwrap(),
            1,
            generated.body,
        );
        let registry = ExtractorRegistry::new();
        let rows = extract_record(&record, &format, &registry, &Dims::default(), 9, false).unwrap();
        assert_eq!(rows.kill.killmail_id, 42);
        assert_eq!(rows.kill.seq, 9);
        assert!(rows.kill.value_total.is_some());
        assert!(rows.items.is_empty());
        assert_eq!(rows.attackers.len(), rows.kill.attackers_count as usize);
    }

    #[test]
    fn negative_victim_damage_is_preserved() {
        let body = serde_json::to_vec(&serde_json::json!({
            "killmail_id": 42,
            "killmail_time": "2020-01-02T03:04:05Z",
            "solar_system_id": 30000142,
            "victim": {"ship_type_id": 587, "damage_taken": -12469},
            "attackers": [{"damage_done": 10, "final_blow": true}]
        }))
        .unwrap();
        let format = FormatInfo::new(1, "esi-killmail", None, FormatOrigin::Esi);
        let record = Record::new(42, Hash20::from_hex(&"11".repeat(20)).unwrap(), 1, body);
        let registry = ExtractorRegistry::new();
        let rows = extract_record(&record, &format, &registry, &Dims::default(), 9, false).unwrap();
        assert_eq!(rows.kill.damage_taken, -12469);
    }
    #[test]
    fn negative_attacker_damage_is_preserved() {
        let body = serde_json::to_vec(&serde_json::json!({
            "killmail_id": 42,
            "killmail_time": "2020-01-02T03:04:05Z",
            "solar_system_id": 30000142,
            "victim": {"ship_type_id": 587},
            "attackers": [{"damage_done": -544, "final_blow": true}]
        }))
        .unwrap();
        let format = FormatInfo::new(1, "esi-killmail", None, FormatOrigin::Esi);
        let record = Record::new(42, Hash20::from_hex(&"11".repeat(20)).unwrap(), 1, body);
        let registry = ExtractorRegistry::new();
        let rows = extract_record(&record, &format, &registry, &Dims::default(), 9, false).unwrap();
        assert_eq!(rows.attackers[0].damage_done, -544);
    }
}
