use super::*;
use crate::store::FormatOrigin;
use kb_testkit::Generator;
use serde_json::{Map, Value, json};

fn fmt() -> FormatInfo {
    FormatInfo::new(
        1,
        ESI_KILLMAIL_FAMILY,
        Some("2020-01-01".into()),
        FormatOrigin::Esi,
    )
}

fn dimensions() -> Dims {
    let mut dims = Dims::new(1);
    dims.systems
        .insert(30_000_142, (20_000_020, 10_000_002, "Jita".into()));
    dims.types.insert(587, (25, "Rifter".into()));
    dims.groups.insert(25, (6, "Frigate".into()));
    dims
}

fn extract_value(value: &Value, dims: &Dims) -> Extracted {
    let body = serde_json::to_vec(value).unwrap();
    ExtractorRegistry::new()
        .extract(&fmt(), &body, dims)
        .unwrap()
}

fn optional_u64(object: &Map<String, Value>, key: &str) -> Option<u64> {
    object.get(key).and_then(Value::as_u64)
}

fn optional_i64(object: &Map<String, Value>, key: &str) -> Option<i64> {
    object.get(key).and_then(Value::as_i64)
}

fn optional_f64(object: &Map<String, Value>, key: &str) -> Option<f64> {
    object.get(key).and_then(Value::as_f64)
}

fn singleton(value: Option<&Value>) -> Option<u8> {
    match value? {
        Value::Bool(value) => Some(u8::from(*value)),
        Value::Number(value) => value.as_u64().map(|value| value as u8),
        _ => None,
    }
}

fn assert_flattened_items(raw: Option<&Value>, depth: u8, output: &[Item], index: &mut usize) {
    let empty = Vec::new();
    let items = raw.and_then(Value::as_array).unwrap_or(&empty);
    for raw in items {
        let raw = raw.as_object().unwrap();
        let item = &output[*index];
        *index += 1;
        assert_eq!(item.flag, optional_u64(raw, "flag"));
        assert_eq!(item.item_type, optional_u64(raw, "item_type_id"));
        assert_eq!(
            item.quantity_destroyed,
            optional_u64(raw, "quantity_destroyed")
        );
        assert_eq!(item.quantity_dropped, optional_u64(raw, "quantity_dropped"));
        assert_eq!(item.singleton, singleton(raw.get("singleton")));
        assert_eq!(item.depth, depth);
        assert_flattened_items(raw.get("items"), depth + 1, output, index);
    }
}

fn assert_matches(raw: &Value, extracted: &Extracted, dims: &Dims) {
    let root = raw.as_object().unwrap();
    assert_eq!(extracted.id, root["killmail_id"].as_u64().unwrap());
    assert_eq!(
        extracted.time,
        parse_esi_time(root["killmail_time"].as_str().unwrap()).unwrap()
    );
    let system = root["solar_system_id"].as_u64().unwrap();
    assert_eq!(extracted.system, system);
    let expected_geography = dim_id(system)
        .map(|system| dims.geography(system))
        .unwrap_or((0, 0));
    assert_eq!(
        (extracted.constellation, extracted.region),
        expected_geography
    );
    assert_eq!(extracted.moon, optional_u64(root, "moon_id"));
    assert_eq!(extracted.war, optional_u64(root, "war_id"));

    let victim = root["victim"].as_object().unwrap();
    assert_eq!(
        extracted.victim.character,
        optional_u64(victim, "character_id")
    );
    assert_eq!(
        extracted.victim.corporation,
        optional_u64(victim, "corporation_id")
    );
    assert_eq!(
        extracted.victim.alliance,
        optional_u64(victim, "alliance_id")
    );
    assert_eq!(extracted.victim.faction, optional_u64(victim, "faction_id"));
    assert_eq!(
        extracted.victim.damage_taken,
        optional_u64(victim, "damage_taken")
    );
    let ship_type = victim["ship_type_id"].as_u64().unwrap();
    assert_eq!(extracted.victim.ship_type, ship_type);
    let expected_hierarchy = dim_id(ship_type)
        .map(|ship| dims.type_hierarchy(ship))
        .unwrap_or((0, 0));
    assert_eq!(
        (extracted.victim.ship_group, extracted.victim.ship_category),
        expected_hierarchy
    );
    match victim.get("position").and_then(Value::as_object) {
        Some(position) => {
            let position_out = extracted.victim.position.as_ref().unwrap();
            assert_eq!(position_out.x, optional_f64(position, "x"));
            assert_eq!(position_out.y, optional_f64(position, "y"));
            assert_eq!(position_out.z, optional_f64(position, "z"));
        }
        None => assert_eq!(extracted.victim.position, None),
    }

    let empty_attackers = Vec::new();
    let attackers = root
        .get("attackers")
        .and_then(Value::as_array)
        .unwrap_or(&empty_attackers);
    assert_eq!(extracted.attackers_count, attackers.len());
    assert_eq!(extracted.attackers.len(), attackers.len());
    for (raw, output) in attackers.iter().zip(&extracted.attackers) {
        let raw = raw.as_object().unwrap();
        assert_eq!(output.character, optional_u64(raw, "character_id"));
        assert_eq!(output.corporation, optional_u64(raw, "corporation_id"));
        assert_eq!(output.alliance, optional_u64(raw, "alliance_id"));
        assert_eq!(output.faction, optional_u64(raw, "faction_id"));
        assert_eq!(output.ship_type, optional_u64(raw, "ship_type_id"));
        assert_eq!(output.weapon_type, optional_u64(raw, "weapon_type_id"));
        assert_eq!(output.damage_done, optional_i64(raw, "damage_done"));
        assert_eq!(
            output.final_blow,
            raw.get("final_blow")
                .and_then(Value::as_bool)
                .unwrap_or(false)
        );
        assert_eq!(output.security_status, optional_f64(raw, "security_status"));
    }
    let expected_final_blow = attackers.iter().position(|attacker| {
        attacker
            .get("final_blow")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    });
    match expected_final_blow {
        Some(index) => assert_eq!(
            extracted.final_blow.as_ref(),
            extracted.attackers.get(index)
        ),
        None => assert_eq!(extracted.final_blow, None),
    }
    let npc_only = attackers.iter().all(|attacker| {
        attacker
            .get("character_id")
            .and_then(Value::as_u64)
            .is_none()
    });
    assert_eq!(extracted.npc_only, npc_only);
    assert_eq!(extracted.solo, attackers.len() == 1 && !npc_only);

    assert_flattened_items(victim.get("items"), 0, &extracted.items, &mut 0);
}

fn minimal() -> Value {
    json!({
        "killmail_id": 42,
        "killmail_time": "2020-01-02T03:04:05Z",
        "solar_system_id": 30_000_142,
        "victim": {"ship_type_id": 587},
        "attackers": []
    })
}

#[test]
fn generator_golden_extraction_preserves_every_field() {
    let generator = Generator::new(0x5eed);
    let dims = Dims::default();
    for id in 1..=512 {
        let body = generator.body(id);
        let raw: Value = serde_json::from_slice(&body).unwrap();
        let extracted = ExtractorRegistry::new()
            .extract(&fmt(), &body, &dims)
            .unwrap();
        assert_matches(&raw, &extracted, &dims);
    }
}

#[test]
fn exhaustive_root_and_victim_optional_combinations() {
    let root_fields = [("moon_id", json!(4001)), ("war_id", json!(5001))];
    let victim_values = [
        ("character_id", json!(1001)),
        ("corporation_id", json!(1002)),
        ("alliance_id", json!(1003)),
        ("faction_id", json!(1004)),
        ("damage_taken", json!(12345)),
        ("position", json!({"x": 1.5, "y": -2.5, "z": 3.5})),
        ("items", json!([{"flag": 5, "item_type_id": 600}])),
    ];
    let dims = dimensions();
    for mask in 0..(1 << (root_fields.len() + victim_values.len())) {
        let mut value = minimal();
        let root = value.as_object_mut().unwrap();
        for (bit, (key, field)) in root_fields.iter().enumerate() {
            if mask & (1 << bit) != 0 {
                root.insert((*key).into(), field.clone());
            }
        }
        let victim = root["victim"].as_object_mut().unwrap();
        for (bit, (key, field)) in victim_values.iter().enumerate() {
            if mask & (1 << (bit + root_fields.len())) != 0 {
                victim.insert((*key).into(), field.clone());
            }
        }
        let extracted = extract_value(&value, &dims);
        assert_matches(&value, &extracted, &dims);
    }
}

#[test]
fn exhaustive_attacker_optional_combinations() {
    let fields = [
        ("character_id", json!(1001)),
        ("corporation_id", json!(1002)),
        ("alliance_id", json!(1003)),
        ("faction_id", json!(1004)),
        ("ship_type_id", json!(2001)),
        ("weapon_type_id", json!(2002)),
        ("damage_done", json!(998)),
        ("final_blow", json!(true)),
        ("security_status", json!(-0.25)),
    ];
    let dims = dimensions();
    for mask in 0..(1 << fields.len()) {
        let mut value = minimal();
        let attacker = value.as_object_mut().unwrap()["attackers"]
            .as_array_mut()
            .unwrap();
        attacker.push(Value::Object(Map::new()));
        for (bit, (key, field)) in fields.iter().enumerate() {
            if mask & (1 << bit) != 0 {
                attacker[0]
                    .as_object_mut()
                    .unwrap()
                    .insert((*key).into(), field.clone());
            }
        }
        let extracted = extract_value(&value, &dims);
        assert_matches(&value, &extracted, &dims);
    }
}

#[test]
fn exhaustive_item_optional_combinations_and_preorder() {
    let fields = [
        ("flag", json!(87)),
        ("item_type_id", json!(3001)),
        ("quantity_destroyed", json!(2)),
        ("quantity_dropped", json!(3)),
        ("singleton", json!(2)),
        (
            "items",
            json!([{"flag": 88}, {"item_type_id": 3002, "items": [{"flag": 89}]}]),
        ),
    ];
    let dims = dimensions();
    for mask in 0..(1 << fields.len()) {
        let mut value = minimal();
        let mut item = Map::new();
        for (bit, (key, field)) in fields.iter().enumerate() {
            if mask & (1 << bit) != 0 {
                item.insert((*key).into(), field.clone());
            }
        }
        value.as_object_mut().unwrap()["victim"]
            .as_object_mut()
            .unwrap()
            .insert("items".into(), json!([item]));
        let extracted = extract_value(&value, &dims);
        assert_matches(&value, &extracted, &dims);
        if !extracted.items.is_empty() {
            let depths: Vec<u8> = extracted.items.iter().map(|item| item.depth).collect();
            let mut sorted = depths.clone();
            sorted.sort_unstable();
            assert_eq!(sorted.first(), Some(&0));
        }
    }

    let mut value = minimal();
    value["victim"]["items"] = json!([
        {"flag": 1, "singleton": true, "items": [{"flag": 2, "singleton": false}]},
        {"flag": 3, "singleton": 2}
    ]);
    let extracted = extract_value(&value, &dims);
    assert_eq!(
        extracted
            .items
            .iter()
            .map(|item| (item.flag, item.singleton, item.depth))
            .collect::<Vec<_>>(),
        [
            (Some(1), Some(1), 0),
            (Some(2), Some(0), 1),
            (Some(3), Some(2), 0),
        ]
    );
}

#[test]
fn real_era_fixtures_extract_offline_for_both_origins() {
    let fixtures: [(&str, &[u8]); 3] = [
        (
            "2008",
            include_bytes!("../../fixtures/extract/everef-2008-01-01.json"),
        ),
        (
            "2016",
            include_bytes!("../../fixtures/extract/everef-2016-01-01.json"),
        ),
        (
            "2026",
            include_bytes!("../../fixtures/extract/everef-2026-01-01.json"),
        ),
    ];
    let dims = dimensions();
    for (era, bytes) in fixtures {
        let records: Vec<Box<serde_json::value::RawValue>> = serde_json::from_slice(bytes).unwrap();
        assert!(!records.is_empty(), "{era}");
        assert!(records.len() <= 20, "{era}");
        for record in records {
            let raw: Value = serde_json::from_str(record.get()).unwrap();
            for origin in [FormatOrigin::Esi, FormatOrigin::Everef] {
                let format = FormatInfo::new(
                    1,
                    ESI_KILLMAIL_FAMILY,
                    Some("ignored-compat-date".into()),
                    origin,
                );
                let extracted = ExtractorRegistry::new()
                    .extract(&format, record.get().as_bytes(), &dims)
                    .unwrap_or_else(|error| panic!("{era} {}: {error}", raw["killmail_id"]));
                assert_matches(&raw, &extracted, &dims);
                assert_eq!(
                    crate::time::rfc3339(extracted.time),
                    raw["killmail_time"].as_str().unwrap()
                );
            }
        }
    }
}

#[test]
fn unknown_fields_are_ignored_at_every_level() {
    let mut value = minimal();
    value["future_root"] = json!({"anything": [1, 2, 3]});
    value["victim"]["future_victim"] = json!(true);
    value["victim"]["items"] = json!([{"future_item": null, "items": [{"future_nested": "x"}]}]);
    value["attackers"] = json!([{"future_attacker": 9, "final_blow": true}]);
    let extracted = extract_value(&value, &Dims::default());
    assert_matches(&value, &extracted, &Dims::default());
}

#[test]
fn negative_attacker_damage_is_preserved() {
    let mut value = minimal();
    value["attackers"] = json!([{"damage_done": -544, "final_blow": true}]);
    let extracted = extract_value(&value, &Dims::default());
    assert_eq!(extracted.attackers[0].damage_done, Some(-544));
    assert_matches(&value, &extracted, &Dims::default());
}

#[test]
fn dimensions_and_large_ids_use_zero_for_unknown_hierarchy() {
    let dims = dimensions();
    let extracted = extract_value(&minimal(), &dims);
    assert_eq!(
        (extracted.constellation, extracted.region),
        (20_000_020, 10_000_002)
    );
    assert_eq!(
        (extracted.victim.ship_group, extracted.victim.ship_category),
        (25, 6)
    );

    let mut value = minimal();
    value["solar_system_id"] = json!(u64::from(u32::MAX) + 1);
    value["victim"]["ship_type_id"] = json!(u64::MAX);
    let extracted = extract_value(&value, &dims);
    assert_eq!(extracted.system, u64::from(u32::MAX) + 1);
    assert_eq!((extracted.constellation, extracted.region), (0, 0));
    assert_eq!(extracted.victim.ship_type, u64::MAX);
    assert_eq!(
        (extracted.victim.ship_group, extracted.victim.ship_category),
        (0, 0)
    );
}

#[test]
fn final_blow_npc_only_and_solo_follow_attacker_order() {
    let dims = Dims::default();
    let mut value = minimal();
    value["attackers"] = json!([
        {"corporation_id": 1, "final_blow": true},
        {"character_id": 2, "final_blow": true}
    ]);
    let extracted = extract_value(&value, &dims);
    assert_eq!(extracted.final_blow.unwrap().corporation, Some(1));
    assert!(!extracted.npc_only);
    assert!(!extracted.solo);

    value["attackers"] = json!([{"character_id": 2}]);
    let extracted = extract_value(&value, &dims);
    assert!(extracted.solo);
    assert!(!extracted.npc_only);

    for attackers in [json!([]), json!(null), json!([{"corporation_id": 1}])] {
        value["attackers"] = attackers;
        let extracted = extract_value(&value, &dims);
        assert!(extracted.npc_only);
        assert!(!extracted.solo);
    }
    value.as_object_mut().unwrap().remove("attackers");
    assert!(extract_value(&value, &dims).npc_only);
}

#[test]
fn missing_required_fields_and_malformed_values_have_distinct_reasons() {
    let registry = ExtractorRegistry::new();
    let dims = Dims::default();
    for (pointer, remove_ship) in [
        ("/killmail_id", false),
        ("/killmail_time", false),
        ("/solar_system_id", false),
        ("/victim", false),
        ("/victim/ship_type_id", true),
    ] {
        let mut value = minimal();
        if remove_ship {
            value["victim"]
                .as_object_mut()
                .unwrap()
                .remove("ship_type_id");
        } else {
            let mut parts = pointer.trim_start_matches('/').split('/');
            let first = parts.next().unwrap();
            if let Some(second) = parts.next() {
                value[first].as_object_mut().unwrap().remove(second);
            } else {
                value.as_object_mut().unwrap().remove(first);
            }
        }
        let error = registry
            .extract(&fmt(), &serde_json::to_vec(&value).unwrap(), &dims)
            .unwrap_err();
        assert_eq!(error.reason, MISSING_REQUIRED, "{pointer}");
    }

    for body in [b"".as_slice(), b"{", b"[", b"{\"killmail_id\":}"] {
        let error = registry.extract(&fmt(), body, &dims).unwrap_err();
        assert_eq!(
            error.reason,
            BAD_JSON,
            "{:?}",
            String::from_utf8_lossy(body)
        );
    }

    let malformed = [
        json!({"killmail_id": -1}),
        json!({"killmail_time": 42}),
        json!({"killmail_time": "2020-02-30T00:00:00Z"}),
        json!({"solar_system_id": "30000142"}),
        json!({"moon_id": -1}),
        json!({"victim": {"ship_type_id": 1.5}}),
        json!({"victim": {"ship_type_id": 587, "position": {"x": "west"}}}),
        json!({"victim": {"ship_type_id": 587, "items": {}}}),
        json!({"attackers": {}}),
        json!({"attackers": [{"character_id": -1}]}),
        json!({"attackers": [{"final_blow": 1}]}),
        json!({"attackers": [{"security_status": "low"}]}),
        json!({"victim": {"ship_type_id": 587, "items": [{"singleton": 256}]}}),
        json!({"victim": {"ship_type_id": 587, "items": [{"items": {}}]}}),
    ];
    for patch in malformed {
        let mut value = minimal();
        merge(value.as_object_mut().unwrap(), patch.as_object().unwrap());
        let error = registry
            .extract(&fmt(), &serde_json::to_vec(&value).unwrap(), &dims)
            .unwrap_err();
        assert_eq!(error.reason, BAD_VALUE, "{patch}");
    }

    let other = FormatInfo::new(9, "future-killmail", None, FormatOrigin::Esi);
    assert_eq!(
        registry
            .extract(&other, b"not json", &dims)
            .unwrap_err()
            .reason,
        NO_EXTRACTOR
    );
}

fn merge(target: &mut Map<String, Value>, patch: &Map<String, Value>) {
    for (key, value) in patch {
        if key == "victim" && target.get(key).is_some_and(Value::is_object) && value.is_object() {
            merge(
                target.get_mut(key).unwrap().as_object_mut().unwrap(),
                value.as_object().unwrap(),
            );
        } else {
            target.insert(key.clone(), value.clone());
        }
    }
}

#[test]
fn compat_and_origin_do_not_change_output() {
    let body = serde_json::to_vec(&minimal()).unwrap();
    let dims = dimensions();
    let registry = ExtractorRegistry::new();
    let expected = registry.extract(&fmt(), &body, &dims).unwrap();
    for origin in [FormatOrigin::Esi, FormatOrigin::Everef] {
        for compat in [None, Some("2008-01-01".into()), Some("2099-01-01".into())] {
            let format = FormatInfo::new(1, ESI_KILLMAIL_FAMILY, compat, origin);
            assert_eq!(registry.extract(&format, &body, &dims).unwrap(), expected);
        }
    }
}

#[test]
fn serialization_keeps_absent_optional_fields_absent() {
    let extracted = extract_value(&minimal(), &Dims::default());
    let value = serde_json::to_value(extracted).unwrap();
    assert!(value.get("war").is_none());
    assert!(value.get("moon").is_none());
    assert!(value.get("final_blow").is_none());
    assert!(value["victim"].get("character").is_none());
    assert!(value["victim"].get("damage_taken").is_none());
    assert_eq!(EXTRACTOR_VERSION, 2);
}

#[test]
fn quarantine_appends_whole_lines_from_concurrent_writers() {
    let temp = tempfile::tempdir().unwrap();
    let quarantine = Quarantine::for_tier(temp.path(), "index").unwrap();
    let format = fmt();
    let mut threads = Vec::new();
    for worker in 0..8_u64 {
        // Independent handles exercise O_APPEND as well as the shared clone lock.
        let writer = if worker % 2 == 0 {
            quarantine.clone()
        } else {
            Quarantine::open(quarantine.path()).unwrap()
        };
        let format = format.clone();
        threads.push(std::thread::spawn(move || {
            for offset in 0..25_u64 {
                let reason = if offset % 2 == 0 {
                    BAD_JSON
                } else {
                    MISSING_REQUIRED
                };
                writer
                    .append(&format, worker * 100 + offset, ExtractError::new(reason))
                    .unwrap();
            }
        }));
    }
    for thread in threads {
        thread.join().unwrap();
    }
    let contents = std::fs::read_to_string(quarantine.path()).unwrap();
    let lines: Vec<&str> = contents.lines().collect();
    assert_eq!(lines.len(), 200);
    let mut ids = std::collections::BTreeSet::new();
    for line in lines {
        let (id, reason) = line.split_once('\t').unwrap();
        ids.insert(id.parse::<u64>().unwrap());
        assert!(matches!(reason, BAD_JSON | MISSING_REQUIRED));
    }
    assert_eq!(ids.len(), 200);
}
