use rand::{Rng as _, SeedableRng as _, rngs::StdRng};
use serde_json::{Map, Number, Value};
use sha1::{Digest as _, Sha1};

pub const DEFAULT_SECRET: &str = "kb-testkit";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GeneratedKill {
    pub id: u32,
    pub hash: String,
    pub body: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Pair {
    pub killmail_id: u32,
    pub killmail_hash: String,
}

#[derive(Clone, Debug)]
pub struct Generator {
    pub seed: u64,
    pub secret: String,
}

impl Generator {
    pub fn new(seed: u64) -> Self {
        Self {
            seed,
            secret: DEFAULT_SECRET.into(),
        }
    }

    pub fn with_secret(seed: u64, secret: impl Into<String>) -> Self {
        Self {
            seed,
            secret: secret.into(),
        }
    }

    pub fn hash(&self, id: u32) -> String {
        hash(id, &self.secret)
    }

    pub fn pair(&self, id: u32) -> Pair {
        Pair {
            killmail_id: id,
            killmail_hash: self.hash(id),
        }
    }

    pub fn kill(&self, id: u32) -> GeneratedKill {
        GeneratedKill {
            id,
            hash: self.hash(id),
            body: self.body(id),
        }
    }

    pub fn body(&self, id: u32) -> Vec<u8> {
        let mut rng =
            StdRng::seed_from_u64(self.seed ^ u64::from(id).wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let mut attackers = Vec::new();
        // A Pareto-like distribution gives mostly small gangs and occasional
        // very large fights without making the generated body unbounded.
        let tail = (1.0 / (1.0 - rng.random::<f64>()).powf(0.75)).floor() as usize;
        let attacker_count = tail.clamp(1, 96);
        for _ in 0..attacker_count {
            let mut attacker = Map::new();
            if rng.random_bool(0.65) {
                attacker.insert("alliance_id".into(), number(&mut rng));
            }
            if rng.random_bool(0.85) {
                attacker.insert("character_id".into(), number(&mut rng));
            }
            attacker.insert("corporation_id".into(), number(&mut rng));
            attacker.insert(
                "damage_done".into(),
                Value::from(rng.random_range(1..100_000_u64)),
            );
            if rng.random_bool(0.15) {
                attacker.insert(
                    "faction_id".into(),
                    Value::from(rng.random_range(1..500_000_u64)),
                );
            }
            attacker.insert("final_blow".into(), Value::from(attackers.is_empty()));
            attacker.insert(
                "security_status".into(),
                if rng.random_bool(0.5) {
                    Value::Number(Number::from_f64(5.0).expect("finite float"))
                } else {
                    Value::Number(Number::from_f64(-0.1).expect("finite float"))
                },
            );
            if rng.random_bool(0.9) {
                attacker.insert(
                    "ship_type_id".into(),
                    Value::from(rng.random_range(1..100_000_u64)),
                );
            }
            attacker.insert(
                "weapon_type_id".into(),
                Value::from(rng.random_range(1..100_000_u64)),
            );
            attackers.push(Value::Object(attacker));
        }

        let mut victim = Map::new();
        if rng.random_bool(0.65) {
            victim.insert("alliance_id".into(), number(&mut rng));
        }
        if rng.random_bool(0.85) {
            victim.insert("character_id".into(), number(&mut rng));
        }
        victim.insert("corporation_id".into(), number(&mut rng));
        victim.insert(
            "damage_taken".into(),
            Value::from(rng.random_range(1..10_000_000_u64)),
        );
        if rng.random_bool(0.15) {
            victim.insert(
                "faction_id".into(),
                Value::from(rng.random_range(1..500_000_u64)),
            );
        }
        if rng.random_bool(0.7) {
            let mut items = Vec::new();
            for _ in 0..rng.random_range(1..5_usize) {
                items.push(item(&mut rng, 0));
            }
            victim.insert("items".into(), Value::Array(items));
        }
        if rng.random_bool(0.75) {
            let mut position = Map::new();
            position.insert("x".into(), float(&mut rng));
            position.insert("y".into(), float(&mut rng));
            position.insert("z".into(), float(&mut rng));
            victim.insert("position".into(), Value::Object(position));
        }
        victim.insert(
            "ship_type_id".into(),
            Value::from(rng.random_range(1..100_000_u64)),
        );

        let mut root = Map::new();
        root.insert("attackers".into(), Value::Array(attackers));
        root.insert("killmail_id".into(), Value::from(id));
        root.insert(
            "killmail_time".into(),
            Value::from(kb_core::time::rfc3339(1_500_000_000 + id % 100_000_000)),
        );
        if rng.random_bool(0.2) {
            root.insert(
                "moon_id".into(),
                Value::from(rng.random_range(1..100_000_u64)),
            );
        }
        root.insert(
            "solar_system_id".into(),
            Value::from(rng.random_range(30_000_000..30_100_000_u64)),
        );
        root.insert("victim".into(), Value::Object(victim));
        if rng.random_bool(0.2) {
            root.insert(
                "war_id".into(),
                Value::from(rng.random_range(1..100_000_u64)),
            );
        }
        serde_json::to_vec(&Value::Object(root)).expect("generated JSON is serializable")
    }
}

pub fn hash(id: u32, secret: &str) -> String {
    let digest = Sha1::digest(format!("{id}:{secret}").as_bytes());
    hex::encode(digest)
}

pub fn body_value(body: &[u8]) -> Value {
    serde_json::from_slice(body).expect("generated killmail body is valid JSON")
}

fn number(rng: &mut StdRng) -> Value {
    Value::from(rng.random_range(1..2_000_000_000_u64))
}

fn float(rng: &mut StdRng) -> Value {
    Value::Number(Number::from_f64(rng.random_range(-1000.0..1000.0)).expect("finite float"))
}

fn item(rng: &mut StdRng, depth: usize) -> Value {
    let mut object = Map::new();
    object.insert("flag".into(), Value::from(rng.random_range(1..200_u64)));
    object.insert(
        "item_type_id".into(),
        Value::from(rng.random_range(1..100_000_u64)),
    );
    if depth < 2 && rng.random_bool(0.35) {
        let mut nested = Vec::new();
        for _ in 0..rng.random_range(1..4_usize) {
            nested.push(item(rng, depth + 1));
        }
        object.insert("items".into(), Value::Array(nested));
    }
    object.insert(
        "quantity_destroyed".into(),
        Value::from(rng.random_range(0..10_u64)),
    );
    object.insert(
        "quantity_dropped".into(),
        Value::from(rng.random_range(0..10_u64)),
    );
    object.insert("singleton".into(), Value::from(rng.random_bool(0.2)));
    Value::Object(object)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_compact_json_and_computable_hash() {
        let generator = Generator::new(42);
        let first = generator.kill(123);
        let second = generator.kill(123);
        assert_eq!(first, second);
        assert_eq!(first.hash, hash(123, DEFAULT_SECRET));
        assert_eq!(first.hash.len(), 40);
        assert!(first.hash.bytes().all(|b| b.is_ascii_hexdigit()));
        assert!(!first.body.contains(&b'\n'));
        assert!(!first.body.contains(&b' '));
        assert_eq!(first.body.first(), Some(&b'{'));
        let float_marker = b"security_status\":5.0";
        assert!(
            first
                .body
                .windows(float_marker.len())
                .any(|window| window == float_marker)
        );
        let value: Value = serde_json::from_slice(&first.body).unwrap();
        assert_eq!(value["killmail_id"], 123);
        assert!(value["victim"]["ship_type_id"].is_u64());
        assert!(value["attackers"].as_array().unwrap().len() >= 1);
    }

    #[test]
    fn attackers_have_a_heavy_tail_and_items_can_nest() {
        let generator = Generator::new(7);
        let mut maximum = 0;
        let mut nested = false;
        let mut optional = false;
        for id in 1..=500 {
            let value = body_value(&generator.body(id));
            maximum = maximum.max(value["attackers"].as_array().unwrap().len());
            optional |= value.get("moon_id").is_some() && value.get("war_id").is_some();
            if let Some(items) = value["victim"]["items"].as_array() {
                nested |= items.iter().any(|item| item.get("items").is_some());
            }
        }
        assert!(maximum > 10, "maximum attacker count: {maximum}");
        assert!(optional);
        assert!(nested);
    }
}
