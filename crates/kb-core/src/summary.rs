use crate::{
    extract::{Attacker, Extracted},
    ids::Hash20,
    time::rfc3339,
};
use serde::{Deserialize, Serialize};

/// The schema-independent summary shared by the search and stream APIs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KillmailSummary {
    pub killmail_id: u64,
    pub killmail_hash: String,
    pub killmail_time: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_value: Option<f64>,
    pub ship_group: u32,
    pub solar_system_id: u64,
    pub constellation_id: u32,
    pub region_id: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub war_id: Option<u64>,
    pub victim: VictimSummary,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub final_blow: Option<AttackerSummary>,
    pub attackers_count: usize,
    pub npc_only: bool,
    pub solo: bool,
    pub format_id: u16,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct VictimSummary {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub character_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub corporation_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub alliance_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub faction_id: Option<u64>,
    pub ship_type_id: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub damage_taken: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AttackerSummary {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub character_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub corporation_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub alliance_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub faction_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ship_type_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub weapon_type_id: Option<u64>,
}

impl KillmailSummary {
    pub fn from_extracted(extracted: &Extracted, hash: Hash20, format_id: u16) -> Self {
        Self {
            killmail_id: extracted.id,
            killmail_hash: hash.to_hex(),
            killmail_time: rfc3339(extracted.time),
            total_value: None,
            ship_group: extracted.victim.ship_group,
            solar_system_id: extracted.system,
            constellation_id: extracted.constellation,
            region_id: extracted.region,
            war_id: extracted.war,
            victim: VictimSummary {
                character_id: extracted.victim.character,
                corporation_id: extracted.victim.corporation,
                alliance_id: extracted.victim.alliance,
                faction_id: extracted.victim.faction,
                ship_type_id: extracted.victim.ship_type,
                damage_taken: extracted.victim.damage_taken,
            },
            final_blow: extracted.final_blow.as_ref().map(AttackerSummary::from),
            attackers_count: extracted.attackers_count,
            npc_only: extracted.npc_only,
            solo: extracted.solo,
            format_id,
        }
    }
}

impl From<&Attacker> for AttackerSummary {
    fn from(attacker: &Attacker) -> Self {
        Self {
            character_id: attacker.character,
            corporation_id: attacker.corporation,
            alliance_id: attacker.alliance,
            faction_id: attacker.faction,
            ship_type_id: attacker.ship_type,
            weapon_type_id: attacker.weapon_type,
        }
    }
}
