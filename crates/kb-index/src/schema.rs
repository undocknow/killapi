use kb_core::{extract::Extracted, ids::Hash20};
use std::collections::BTreeSet;
use tantivy::{
    Index, IndexSettings, IndexSortByField, Order,
    schema::{Field, IndexRecordOption, NumericOptions, Schema, SchemaBuilder, TantivyDocument},
};

/// All fields are kept in one place so ETL and the query planner cannot drift.
#[derive(Clone, Copy, Debug)]
pub struct Fields {
    pub kid: Field,
    pub time: Field,
    pub system: Field,
    pub constellation: Field,
    pub region: Field,
    pub war: Field,
    pub v_char: Field,
    pub v_corp: Field,
    pub v_alli: Field,
    pub v_fac: Field,
    pub v_ship: Field,
    pub v_group: Field,
    pub total_value: Field,
    pub a_char: Field,
    pub a_corp: Field,
    pub a_alli: Field,
    pub a_fac: Field,
    pub a_ship: Field,
    pub a_weapon: Field,
    pub damage_taken: Field,
    pub fb_char: Field,
    pub fb_corp: Field,
    pub fb_alli: Field,
    pub fb_fac: Field,
    pub fb_ship: Field,
    pub fb_weapon: Field,
    pub fb_present: Field,
    pub n_att: Field,
    pub flags: Field,
    pub fmt: Field,
    pub hash0: Field,
    pub hash1: Field,
    pub hash2: Field,
}

fn indexed() -> NumericOptions {
    NumericOptions::default().set_indexed()
}

fn fast() -> NumericOptions {
    NumericOptions::default().set_fast()
}

fn indexed_fast() -> NumericOptions {
    indexed().set_fast()
}

fn add_u64(builder: &mut SchemaBuilder, name: &str, options: NumericOptions) -> Field {
    builder.add_u64_field(name, options)
}

pub fn schema() -> (Schema, Fields) {
    let mut b = Schema::builder();
    let kid = add_u64(&mut b, "kid", indexed_fast());
    let time = add_u64(&mut b, "time", fast());
    let system = add_u64(&mut b, "system", indexed_fast());
    let constellation = add_u64(&mut b, "constellation", indexed_fast());
    let region = add_u64(&mut b, "region", indexed_fast());
    let war = add_u64(&mut b, "war", indexed_fast());
    let v_char = add_u64(&mut b, "v_char", indexed_fast());
    let v_corp = add_u64(&mut b, "v_corp", indexed_fast());
    let v_alli = add_u64(&mut b, "v_alli", indexed_fast());
    let v_fac = add_u64(&mut b, "v_fac", indexed_fast());
    let v_ship = add_u64(&mut b, "v_ship", indexed_fast());
    let v_group = add_u64(&mut b, "v_group", indexed_fast());
    let total_value = add_u64(&mut b, "total_value", fast());
    let a_char = add_u64(&mut b, "a_char", indexed());
    let a_corp = add_u64(&mut b, "a_corp", indexed());
    let a_alli = add_u64(&mut b, "a_alli", indexed());
    let a_fac = add_u64(&mut b, "a_fac", indexed());
    let a_ship = add_u64(&mut b, "a_ship", indexed());
    let a_weapon = add_u64(&mut b, "a_weapon", indexed());
    let damage_taken = add_u64(&mut b, "damage_taken", fast());
    let fb_char = add_u64(&mut b, "fb_char", fast());
    let fb_corp = add_u64(&mut b, "fb_corp", fast());
    let fb_alli = add_u64(&mut b, "fb_alli", fast());
    let fb_fac = add_u64(&mut b, "fb_fac", fast());
    let fb_ship = add_u64(&mut b, "fb_ship", fast());
    let fb_weapon = add_u64(&mut b, "fb_weapon", fast());
    // A final-blow attacker can legally have no optional ids; retain that fact.
    let fb_present = add_u64(&mut b, "fb_present", fast());
    let n_att = add_u64(&mut b, "n_att", fast());
    let flags = add_u64(&mut b, "flags", fast());
    let fmt = add_u64(&mut b, "fmt", fast());
    let hash0 = add_u64(&mut b, "hash0", fast());
    let hash1 = add_u64(&mut b, "hash1", fast());
    let hash2 = add_u64(&mut b, "hash2", fast());
    let fields = Fields {
        kid,
        time,
        system,
        constellation,
        region,
        war,
        v_char,
        v_corp,
        v_alli,
        v_fac,
        v_ship,
        v_group,
        total_value,
        a_char,
        a_corp,
        a_alli,
        a_fac,
        a_ship,
        a_weapon,
        damage_taken,
        fb_char,
        fb_corp,
        fb_alli,
        fb_fac,
        fb_ship,
        fb_weapon,
        fb_present,
        n_att,
        flags,
        fmt,
        hash0,
        hash1,
        hash2,
    };
    (b.build(), fields)
}

pub fn index_settings() -> IndexSettings {
    IndexSettings {
        sort_by_field: Some(IndexSortByField {
            field: "kid".into(),
            order: Order::Desc,
        }),
        ..IndexSettings::default()
    }
}

pub fn create_in_dir(path: &std::path::Path) -> tantivy::Result<(Index, Fields)> {
    std::fs::create_dir_all(path)?;
    let (schema, fields) = schema();
    let index = Index::builder()
        .schema(schema)
        .settings(index_settings())
        .create_in_dir(path)?;
    Ok((index, fields))
}

pub fn open_in_dir(path: &std::path::Path) -> tantivy::Result<(Index, Fields)> {
    let index = Index::open_in_dir(path)?;
    let (_, fields) = schema();
    // Resolve fields from the opened schema, rather than relying on numeric ids
    // if a future schema adds a field in a different position.
    let actual = index.schema();
    let resolve = |field: Field| {
        if (field.field_id() as usize) < actual.num_fields() {
            actual
                .get_field(actual.get_field_name(field))
                .unwrap_or(field)
        } else {
            field
        }
    };
    let f = Fields {
        kid: resolve(fields.kid),
        time: resolve(fields.time),
        system: resolve(fields.system),
        constellation: resolve(fields.constellation),
        region: resolve(fields.region),
        war: resolve(fields.war),
        v_char: resolve(fields.v_char),
        v_corp: resolve(fields.v_corp),
        v_alli: resolve(fields.v_alli),
        v_fac: resolve(fields.v_fac),
        v_ship: resolve(fields.v_ship),
        v_group: resolve(fields.v_group),
        total_value: resolve(fields.total_value),
        a_char: resolve(fields.a_char),
        a_corp: resolve(fields.a_corp),
        a_alli: resolve(fields.a_alli),
        a_fac: resolve(fields.a_fac),
        a_ship: resolve(fields.a_ship),
        a_weapon: resolve(fields.a_weapon),
        damage_taken: resolve(fields.damage_taken),
        fb_char: resolve(fields.fb_char),
        fb_corp: resolve(fields.fb_corp),
        fb_alli: resolve(fields.fb_alli),
        fb_fac: resolve(fields.fb_fac),
        fb_ship: resolve(fields.fb_ship),
        fb_weapon: resolve(fields.fb_weapon),
        fb_present: resolve(fields.fb_present),
        n_att: resolve(fields.n_att),
        flags: resolve(fields.flags),
        fmt: resolve(fields.fmt),
        hash0: resolve(fields.hash0),
        hash1: resolve(fields.hash1),
        hash2: resolve(fields.hash2),
    };
    Ok((index, f))
}

pub fn hash_columns(hash: &Hash20) -> (u64, u64, u32) {
    (
        u64::from_be_bytes(hash.0[0..8].try_into().expect("eight hash bytes")),
        u64::from_be_bytes(hash.0[8..16].try_into().expect("eight hash bytes")),
        u32::from_be_bytes(hash.0[16..20].try_into().expect("four hash bytes")),
    )
}

pub fn hash_from_columns(hash0: u64, hash1: u64, hash2: u64) -> Hash20 {
    let mut bytes = [0_u8; 20];
    bytes[0..8].copy_from_slice(&hash0.to_be_bytes());
    bytes[8..16].copy_from_slice(&hash1.to_be_bytes());
    bytes[16..20].copy_from_slice(&(hash2 as u32).to_be_bytes());
    Hash20(bytes)
}

pub fn document(
    extracted: &Extracted,
    hash: &Hash20,
    fmt: u16,
    total_value: f64,
    fields: &Fields,
) -> TantivyDocument {
    let mut doc = TantivyDocument::default();
    let mut add = |field: Field, value: u64| doc.add_u64(field, value);
    add(fields.kid, extracted.id);
    add(fields.time, u64::from(extracted.time));
    add(fields.system, extracted.system);
    add(fields.constellation, u64::from(extracted.constellation));
    add(fields.region, u64::from(extracted.region));
    if let Some(war) = extracted.war {
        add(fields.war, war);
    }
    let victim = &extracted.victim;
    for (field, value) in [
        (fields.v_char, victim.character),
        (fields.v_corp, victim.corporation),
        (fields.v_alli, victim.alliance),
        (fields.v_fac, victim.faction),
    ] {
        if let Some(value) = value {
            add(field, value);
        }
    }
    add(fields.v_ship, victim.ship_type);
    add(fields.v_group, u64::from(victim.ship_group));
    add(fields.total_value, total_value.to_bits());
    // Tantivy stores u64 here; a negative damage_taken is skipped instead of
    // being wrapped, while the JSON view keeps the original signed value.
    if let Some(value) = victim
        .damage_taken
        .and_then(|value| u64::try_from(value).ok())
    {
        add(fields.damage_taken, value);
    }

    // Terms are de-duplicated within each kill, while retaining separate roles.
    let mut chars = BTreeSet::new();
    let mut corps = BTreeSet::new();
    let mut alliances = BTreeSet::new();
    let mut factions = BTreeSet::new();
    let mut ships = BTreeSet::new();
    let mut weapons = BTreeSet::new();
    for attacker in &extracted.attackers {
        chars.extend(attacker.character);
        corps.extend(attacker.corporation);
        alliances.extend(attacker.alliance);
        factions.extend(attacker.faction);
        ships.extend(attacker.ship_type);
        weapons.extend(attacker.weapon_type);
    }
    for (field, values) in [
        (fields.a_char, chars),
        (fields.a_corp, corps),
        (fields.a_alli, alliances),
        (fields.a_fac, factions),
        (fields.a_ship, ships),
        (fields.a_weapon, weapons),
    ] {
        for value in values {
            add(field, value);
        }
    }
    if let Some(final_blow) = &extracted.final_blow {
        add(fields.fb_present, 1);
        for (field, value) in [
            (fields.fb_char, final_blow.character),
            (fields.fb_corp, final_blow.corporation),
            (fields.fb_alli, final_blow.alliance),
            (fields.fb_fac, final_blow.faction),
            (fields.fb_ship, final_blow.ship_type),
            (fields.fb_weapon, final_blow.weapon_type),
        ] {
            if let Some(value) = value {
                add(field, value);
            }
        }
    }
    add(fields.n_att, extracted.attackers_count as u64);
    add(
        fields.flags,
        u64::from(extracted.npc_only) | (u64::from(extracted.solo) << 1),
    );
    add(fields.fmt, u64::from(fmt));
    let (hash0, hash1, hash2) = hash_columns(hash);
    add(fields.hash0, hash0);
    add(fields.hash1, hash1);
    add(fields.hash2, u64::from(hash2));
    doc
}

pub const BASIC: IndexRecordOption = IndexRecordOption::Basic;

#[cfg(test)]
mod tests {
    use super::*;
    use kb_core::extract::ExtractorRegistry;
    use kb_core::store::{FormatInfo, FormatOrigin};
    use tantivy::schema::Value;

    fn extract(body: serde_json::Value) -> (Extracted, Hash20) {
        let format = FormatInfo::new(
            1,
            "esi-killmail",
            Some("2020-01-01".into()),
            FormatOrigin::Esi,
        );
        let extracted = ExtractorRegistry::new()
            .extract(
                &format,
                &serde_json::to_vec(&body).unwrap(),
                &Default::default(),
            )
            .unwrap();
        (extracted, Hash20([0; 20]))
    }

    #[test]
    fn negative_damage_skips_fast_field_and_keeps_signed_summary() {
        let (extracted, hash) = extract(serde_json::json!({
            "killmail_id": 42,
            "killmail_time": "2020-01-02T03:04:05Z",
            "solar_system_id": 30000142,
            "victim": {"ship_type_id": 587, "damage_taken": -12469},
            "attackers": []
        }));
        assert_eq!(extracted.victim.damage_taken, Some(-12469));
        let (_, fields) = schema();
        let doc = document(&extracted, &hash, 1, 0.0, &fields);
        assert!(doc.get_first(fields.damage_taken).is_none());
    }

    #[test]
    fn nonnegative_damage_is_stored() {
        let (extracted, hash) = extract(serde_json::json!({
            "killmail_id": 42,
            "killmail_time": "2020-01-02T03:04:05Z",
            "solar_system_id": 30000142,
            "victim": {"ship_type_id": 587, "damage_taken": 12469},
            "attackers": []
        }));
        let (_, fields) = schema();
        let doc = document(&extracted, &hash, 1, 0.0, &fields);
        assert_eq!(
            doc.get_first(fields.damage_taken).and_then(|v| v.as_u64()),
            Some(12469)
        );
    }
}
