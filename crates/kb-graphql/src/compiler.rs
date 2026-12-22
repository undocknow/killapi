use crate::model::{
    DateTime, EntityFilter, KillmailFilter, Order, Role, StatDimension, StatMetric,
};
use async_graphql::{Error, Result};
use serde::Serialize;

const SECONDS_PER_DAY: u64 = 86_400;
const MAX_PAGE_SIZE: i32 = 1_000;
const DEFAULT_LOOKBACK_DAYS: u64 = 7;

#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub enum SqlValue {
    U16(u16),
    U32(u32),
    U64(u64),
    String(String),
    U32Array(Vec<u32>),
    U64Array(Vec<u64>),
}

#[derive(Clone, Debug)]
pub struct SqlParam {
    pub name: String,
    pub value: SqlValue,
}

#[derive(Clone, Debug, Default)]
pub struct CompiledQuery {
    pub sql: String,
    pub params: Vec<SqlParam>,
}

#[derive(Clone, Debug, Default)]
struct SqlBuilder {
    params: Vec<SqlParam>,
}

impl SqlBuilder {
    fn param(&mut self, value: SqlValue, ty: &str) -> String {
        let name = format!("p{}", self.params.len());
        self.params.push(SqlParam {
            name: name.clone(),
            value,
        });
        format!("{{{name}:{ty}}}")
    }

    fn u32(&mut self, value: u32) -> String {
        self.param(SqlValue::U32(value), "UInt32")
    }

    fn u16(&mut self, value: u16) -> String {
        self.param(SqlValue::U16(value), "UInt16")
    }

    fn array_u64(&mut self, values: Vec<u64>) -> String {
        self.param(SqlValue::U64Array(values), "Array(UInt64)")
    }

    fn array_u32(&mut self, values: Vec<u32>) -> String {
        self.param(SqlValue::U32Array(values), "Array(UInt32)")
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Base {
    Kills,
    Attackers,
}

struct FilterBuilder {
    sql: SqlBuilder,
    conditions: Vec<String>,
    time_from: Option<String>,
    time_to: Option<String>,
    max_window_days: u64,
}

impl FilterBuilder {
    fn new(_base: Base, max_window_days: u64) -> Self {
        Self {
            sql: SqlBuilder::default(),
            conditions: Vec::new(),
            time_from: None,
            time_to: None,
            max_window_days,
        }
    }

    fn add_filter(&mut self, filter: Option<&KillmailFilter>) -> Result<()> {
        let Some(filter) = filter else { return Ok(()) };
        validate_filter(filter, self.max_window_days)?;
        if let Some(time) = &filter.time {
            let from = self
                .sql
                .param(SqlValue::String(clickhouse_time(time.from)), "DateTime");
            let to = self
                .sql
                .param(SqlValue::String(clickhouse_time(time.to)), "DateTime");
            self.conditions
                .push(format!("k.killmail_time >= toDateTime({from}, 'UTC')"));
            self.conditions
                .push(format!("k.killmail_time < toDateTime({to}, 'UTC')"));
            self.time_from = Some(from);
            self.time_to = Some(to);
        }

        if let Some(values) = &filter.system {
            let condition = self.array_condition("k.solar_system_id", values)?;
            self.conditions.push(condition);
        }
        if let Some(values) = &filter.constellation {
            let condition = self.array_condition("k.constellation_id", values)?;
            self.conditions.push(condition);
        }
        if let Some(values) = &filter.region {
            let condition = self.array_condition("k.region_id", values)?;
            self.conditions.push(condition);
        }
        if let Some(values) = &filter.ship_type {
            let condition = self.array_condition("k.victim_ship_type_id", values)?;
            self.conditions.push(condition);
        }
        if let Some(values) = &filter.ship_group {
            let condition = self.array_condition("k.victim_ship_group_id", values)?;
            self.conditions.push(condition);
        }
        if let Some(values) = &filter.ship_category {
            let condition = self.array_condition("k.victim_ship_category_id", values)?;
            self.conditions.push(condition);
        }
        if let Some(war) = filter.war {
            let value = self.sql.u32(nonnegative(war, "war")?);
            self.conditions.push(format!("k.war_id = {value}"));
        }
        if let Some(solo) = filter.solo {
            let value = self.sql.u32(u32::from(solo));
            self.conditions.push(format!("k.solo = {value}"));
        }
        if let Some(npc_only) = filter.npc_only {
            let value = self.sql.u32(u32::from(npc_only));
            self.conditions.push(format!("k.npc_only = {value}"));
        }
        if let Some(min) = filter.min_attackers {
            let value = self.sql.u16(attacker_bound(min, "minAttackers")?);
            self.conditions
                .push(format!("k.attackers_count >= {value}"));
        }
        if let Some(max) = filter.max_attackers {
            let value = self.sql.u16(attacker_bound(max, "maxAttackers")?);
            self.conditions
                .push(format!("k.attackers_count <= {value}"));
        }
        if let (Some(min), Some(max)) = (filter.min_attackers, filter.max_attackers) {
            if min > max {
                return Err(Error::new("minAttackers must not exceed maxAttackers"));
            }
        }

        if let Some(victim) = &filter.victim {
            let conditions = self.entity_conditions(victim, Side::Victim)?;
            self.conditions.extend(conditions);
        }
        if let Some(attacker) = &filter.attacker {
            if let Some(condition) = self.attacker_subquery(attacker)? {
                self.conditions.push(condition);
            }
        }
        if let Some(involved) = &filter.involved {
            self.add_involved(involved)?;
        }
        Ok(())
    }

    fn array_condition(&mut self, column: &str, values: &[i32]) -> Result<String> {
        let values = values
            .iter()
            .map(|value| nonnegative(*value, "id"))
            .collect::<Result<Vec<_>>>()?;
        let array = self.sql.array_u32(values);
        Ok(format!("has({array}, {column})"))
    }

    fn entity_conditions(&mut self, entity: &EntityFilter, side: Side) -> Result<Vec<String>> {
        let mut conditions = Vec::new();
        if let Some(values) = &entity.character {
            let column = side.column("character");
            conditions.push(self.array_u64_condition(column, values)?);
        }
        if let Some(values) = &entity.corporation {
            let column = side.column("corporation");
            conditions.push(self.array_u64_condition(column, values)?);
        }
        if let Some(values) = &entity.alliance {
            let column = side.column("alliance");
            conditions.push(self.array_u64_condition(column, values)?);
        }
        if let Some(values) = &entity.faction {
            let column = side.column("faction");
            conditions.push(self.array_condition(column, values)?);
        }
        if let Some(values) = &entity.ship_type {
            let column = side.column("ship");
            conditions.push(self.array_condition(column, values)?);
        }
        if let Some(values) = &entity.weapon_type {
            let column = side.column("weapon");
            conditions.push(self.array_condition(column, values)?);
        }
        Ok(conditions)
    }

    fn array_u64_condition(
        &mut self,
        column: &str,
        values: &[crate::model::Long],
    ) -> Result<String> {
        let values = values
            .iter()
            .map(|value| {
                u64::try_from(value.0).map_err(|_| Error::new("id must be a nonnegative integer"))
            })
            .collect::<Result<Vec<_>>>()?;
        let array = self.sql.array_u64(values);
        Ok(format!("has({array}, {column})"))
    }

    fn attacker_subquery(&mut self, entity: &EntityFilter) -> Result<Option<String>> {
        let conditions = self.entity_conditions(entity, Side::Attacker)?;
        if conditions.is_empty() {
            return Ok(None);
        }
        let mut conditions = conditions;
        if let (Some(from), Some(to)) = (&self.time_from, &self.time_to) {
            conditions.push(format!("a.killmail_time >= toDateTime({from}, 'UTC')"));
            conditions.push(format!("a.killmail_time < toDateTime({to}, 'UTC')"));
        }
        Ok(Some(format!(
            "k.killmail_id IN (SELECT a.killmail_id FROM kb.attackers AS a WHERE {})",
            conditions.join(" AND ")
        )))
    }

    fn add_involved(&mut self, entity: &EntityFilter) -> Result<()> {
        let victim = self.entity_conditions(entity, Side::Victim)?;
        let attacker = self.entity_conditions(entity, Side::Attacker)?;
        if victim.is_empty() && attacker.is_empty() {
            return Ok(());
        }
        let mut conditions = Vec::new();
        // EntityFilter fields are ANDed, while the victim/attacker side of
        // each field is ORed. This keeps involved:{character,corporation}
        // useful for both a victim and an attacker with those ids.
        let field_count = victim.len().max(attacker.len());
        for index in 0..field_count {
            let v = victim.get(index);
            let a = attacker.get(index);
            let condition = match (v, a) {
                (Some(v), Some(a)) => {
                    let mut sub_conditions = vec![a.clone()];
                    if let (Some(from), Some(to)) = (&self.time_from, &self.time_to) {
                        sub_conditions
                            .push(format!("a.killmail_time >= toDateTime({from}, 'UTC')"));
                        sub_conditions.push(format!("a.killmail_time < toDateTime({to}, 'UTC')"));
                    }
                    format!(
                        "({v} OR k.killmail_id IN (SELECT a.killmail_id FROM kb.attackers AS a WHERE {}))",
                        sub_conditions.join(" AND ")
                    )
                }
                (Some(v), None) => v.clone(),
                (None, Some(a)) => {
                    let mut sub_conditions = vec![a.clone()];
                    if let (Some(from), Some(to)) = (&self.time_from, &self.time_to) {
                        sub_conditions
                            .push(format!("a.killmail_time >= toDateTime({from}, 'UTC')"));
                        sub_conditions.push(format!("a.killmail_time < toDateTime({to}, 'UTC')"));
                    }
                    format!(
                        "k.killmail_id IN (SELECT a.killmail_id FROM kb.attackers AS a WHERE {})",
                        sub_conditions.join(" AND ")
                    )
                }
                (None, None) => continue,
            };
            conditions.push(condition);
        }
        self.conditions.extend(conditions);
        Ok(())
    }

    fn where_clause(&self) -> String {
        if self.conditions.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", self.conditions.join(" AND "))
        }
    }

    fn finish(self) -> CompiledQuery {
        CompiledQuery {
            sql: String::new(),
            params: self.sql.params,
        }
    }
}

#[derive(Clone, Copy)]
enum Side {
    Victim,
    Attacker,
}

impl Side {
    fn column(self, field: &str) -> &'static str {
        match (self, field) {
            (Side::Victim, "character") => "k.victim_character_id",
            (Side::Victim, "corporation") => "k.victim_corporation_id",
            (Side::Victim, "alliance") => "k.victim_alliance_id",
            (Side::Victim, "faction") => "k.victim_faction_id",
            (Side::Victim, "ship") => "k.victim_ship_type_id",
            // A victim's weapon is the final-blow weapon in the denormalized
            // kills table. The attacker table remains authoritative for S2/S3.
            (Side::Victim, "weapon") => "k.fb_weapon_type_id",
            (Side::Attacker, "character") => "a.character_id",
            (Side::Attacker, "corporation") => "a.corporation_id",
            (Side::Attacker, "alliance") => "a.alliance_id",
            (Side::Attacker, "faction") => "a.faction_id",
            (Side::Attacker, "ship") => "a.ship_type_id",
            (Side::Attacker, "weapon") => "a.weapon_type_id",
            _ => unreachable!("all entity fields are covered"),
        }
    }
}

fn validate_filter(filter: &KillmailFilter, max_window_days: u64) -> Result<()> {
    if let Some(time) = &filter.time {
        if time.to.0 < time.from.0 {
            return Err(Error::new("time.to must not be before time.from"));
        }
        let window = u64::from(time.to.0 - time.from.0);
        if window > max_window_days.saturating_mul(SECONDS_PER_DAY) {
            return Err(Error::new(format!(
                "time window exceeds {max_window_days} days"
            )));
        }
    }
    Ok(())
}

fn nonnegative(value: i32, field: &str) -> Result<u32> {
    u32::try_from(value).map_err(|_| Error::new(format!("{field} must be nonnegative")))
}

fn attacker_bound(value: i32, field: &str) -> Result<u16> {
    u16::try_from(value).map_err(|_| Error::new(format!("{field} must be between 0 and 65535")))
}

fn clickhouse_time(time: DateTime) -> String {
    let value = kb_core::time::rfc3339(time.0);
    value.strip_suffix('Z').unwrap_or(&value).replace('T', " ")
}

fn required_time(filter: &KillmailFilter) -> Result<()> {
    if filter.time.is_none() {
        Err(Error::new("time is required for stats and top"))
    } else {
        Ok(())
    }
}

fn page_size(first: i32) -> Result<u32> {
    if !(1..=MAX_PAGE_SIZE).contains(&first) {
        Err(Error::new(format!(
            "first must be between 1 and {MAX_PAGE_SIZE}"
        )))
    } else {
        Ok(first as u32)
    }
}

fn validate_group_by(group_by: &[StatDimension]) -> Result<()> {
    if group_by.len() > 3 {
        Err(Error::new("groupBy must contain at most 3 dimensions"))
    } else {
        Ok(())
    }
}

fn requires_attacker(dimensions: &[StatDimension], metrics: &[StatMetric]) -> bool {
    dimensions.iter().any(|dimension| dimension.is_attacker())
        || metrics.iter().any(|metric| {
            matches!(
                metric,
                StatMetric::UniqueAttackerCharacters | StatMetric::DamageDone
            )
        })
}

fn base_from(base: Base) -> &'static str {
    match base {
        Base::Kills => "FROM kb.kills AS k",
        Base::Attackers => {
            "FROM kb.attackers AS a INNER JOIN kb.kills AS k ON a.killmail_id = k.killmail_id AND a.killmail_time = k.killmail_time"
        }
    }
}

const KILL_SELECT: &str = "k.killmail_id, toUnixTimestamp(k.killmail_time) AS killmail_time, k.solar_system_id, k.constellation_id, k.region_id, k.war_id, k.victim_character_id, k.victim_corporation_id, k.victim_alliance_id, k.victim_faction_id, k.victim_ship_type_id, k.victim_ship_group_id, k.victim_ship_category_id, k.damage_taken, k.attackers_count, k.npc_only, k.solo, k.fb_character_id, k.fb_corporation_id, k.fb_alliance_id, k.fb_faction_id, k.fb_ship_type_id, k.fb_weapon_type_id";

pub fn compile_killmail(id: i32) -> Result<CompiledQuery> {
    let mut sql = SqlBuilder::default();
    let id = sql.u32(nonnegative(id, "id")?);
    let mut result = CompiledQuery {
        sql: format!("SELECT {KILL_SELECT} FROM kb.kills AS k WHERE k.killmail_id = {id} LIMIT 1"),
        params: sql.params,
    };
    result.sql.push_str(" FORMAT JSONEachRow");
    Ok(result)
}

pub fn compile_killmails(
    filter: Option<&KillmailFilter>,
    first: i32,
    after: Option<i32>,
    order: Order,
    max_window_days: u64,
) -> Result<CompiledQuery> {
    let first = page_size(first)?;
    let mut builder = FilterBuilder::new(Base::Kills, max_window_days);
    builder.add_filter(filter)?;
    if after.is_none() && filter.is_none() {
        // The table is ordered by (time, id), not by id alone. Keep the
        // first page in the newest partition range; cursor pages use the
        // exact cursor time below and can still reach the complete history.
        builder.conditions.push(format!(
            "k.killmail_time >= (SELECT max(killmail_time) FROM kb.kills) - INTERVAL {DEFAULT_LOOKBACK_DAYS} DAY"
        ));
    }
    if let Some(after) = after {
        let value = builder.sql.u32(nonnegative(after, "after")?);
        let operator = match order {
            Order::Desc => "<",
            Order::Asc => ">",
        };
        builder.conditions.push(format!(
            "(k.killmail_time, k.killmail_id) {operator} (SELECT (k.killmail_time, k.killmail_id) FROM kb.kills AS k WHERE k.killmail_id = {value} LIMIT 1)"
        ));
    }
    let limit = builder.sql.u32(first + 1);
    let direction = match order {
        Order::Desc => "DESC",
        Order::Asc => "ASC",
    };
    let where_clause = builder.where_clause();
    let mut result = builder.finish();
    result.sql = format!(
        "SELECT {KILL_SELECT} FROM kb.kills AS k {where_clause} ORDER BY k.killmail_time {direction}, k.killmail_id {direction} LIMIT {limit} FORMAT JSONEachRow"
    );
    Ok(result)
}

pub fn compile_stats(
    filter: &KillmailFilter,
    group_by: &[StatDimension],
    metrics: &[StatMetric],
    first: i32,
    max_window_days: u64,
) -> Result<CompiledQuery> {
    required_time(filter)?;
    validate_group_by(group_by)?;
    let first = page_size(first)?;
    let base = if requires_attacker(group_by, metrics) {
        Base::Attackers
    } else {
        Base::Kills
    };
    let mut builder = FilterBuilder::new(base, max_window_days);
    builder.add_filter(Some(filter))?;
    let mut select = Vec::new();
    for (index, dimension) in group_by.iter().enumerate() {
        select.push(format!("{} AS key{index}", dimension.key_expression(base)));
    }
    for (index, metric) in metrics.iter().enumerate() {
        select.push(format!(
            "toFloat64({}) AS value{index}",
            metric.expression(base)
        ));
    }
    if select.is_empty() {
        select.push("1 AS dummy".into());
    }
    let limit = builder.sql.u32(first);
    let where_clause = builder.where_clause();
    let mut sql = format!(
        "SELECT {} {} {where_clause}",
        select.join(", "),
        base_from(base)
    );
    if !group_by.is_empty() {
        sql.push_str(&format!(
            " GROUP BY {}",
            (0..group_by.len())
                .map(|index| format!("key{index}"))
                .collect::<Vec<_>>()
                .join(", ")
        ));
        sql.push_str(" ORDER BY key0 ASC");
    }
    sql.push_str(&format!(" LIMIT {limit} FORMAT JSONEachRow"));
    let mut result = builder.finish();
    result.sql = sql;
    Ok(result)
}

pub fn compile_top(
    filter: &KillmailFilter,
    entity: StatDimension,
    role: Role,
    first: i32,
    max_window_days: u64,
) -> Result<CompiledQuery> {
    required_time(filter)?;
    let first = page_size(first)?;
    let base = if entity.is_attacker() || (role == Role::Attacker && !entity.is_victim()) {
        Base::Attackers
    } else {
        Base::Kills
    };
    let mut builder = FilterBuilder::new(base, max_window_days);
    builder.add_filter(Some(filter))?;
    let id = entity.id_expression(base);
    let name = entity.name_expression(base);
    let value = if base == Base::Attackers {
        "sum(a.damage_done)"
    } else {
        "sum(k.damage_taken)"
    };
    let limit = builder.sql.u32(first);
    let where_clause = builder.where_clause();
    let mut result = builder.finish();
    result.sql = format!(
        "SELECT {id} AS id, {name} AS name, uniqExact(k.killmail_id) AS kills, toFloat64({value}) AS value {} {where_clause} GROUP BY id ORDER BY value DESC, id ASC LIMIT {limit} FORMAT JSONEachRow",
        base_from(base)
    );
    Ok(result)
}

pub fn compile_status() -> CompiledQuery {
    CompiledQuery {
        sql: "SELECT max(seq) AS cursor, count() AS kills, max(extractor_version) AS extractor_version FROM kb.kills FORMAT JSONEachRow".to_owned(),
        params: Vec::new(),
    }
}

impl StatDimension {
    fn is_attacker(self) -> bool {
        matches!(
            self,
            Self::AttackerCharacter
                | Self::AttackerCorporation
                | Self::AttackerAlliance
                | Self::AttackerShipType
                | Self::AttackerWeaponType
        )
    }

    fn is_victim(self) -> bool {
        matches!(
            self,
            Self::VictimCharacter
                | Self::VictimCorporation
                | Self::VictimAlliance
                | Self::VictimShipType
                | Self::VictimShipGroup
                | Self::VictimShipCategory
        )
    }

    fn key_expression(self, base: Base) -> String {
        match self {
            Self::Day => "formatDateTime(toStartOfDay(k.killmail_time), '%F')".to_owned(),
            Self::Week => "formatDateTime(toStartOfWeek(k.killmail_time, 1), '%F')".to_owned(),
            Self::Month => "formatDateTime(toStartOfMonth(k.killmail_time), '%Y-%m')".to_owned(),
            Self::Year => "formatDateTime(toStartOfYear(k.killmail_time), '%Y')".to_owned(),
            Self::System => "toString(k.solar_system_id)".to_owned(),
            Self::Constellation => "toString(k.constellation_id)".to_owned(),
            Self::Region => "toString(k.region_id)".to_owned(),
            Self::VictimCharacter => "toString(k.victim_character_id)".to_owned(),
            Self::VictimCorporation => "toString(k.victim_corporation_id)".to_owned(),
            Self::VictimAlliance => "toString(k.victim_alliance_id)".to_owned(),
            Self::VictimShipType => "toString(k.victim_ship_type_id)".to_owned(),
            Self::VictimShipGroup => "toString(k.victim_ship_group_id)".to_owned(),
            Self::VictimShipCategory => "toString(k.victim_ship_category_id)".to_owned(),
            Self::AttackerCharacter => "toString(a.character_id)".to_owned(),
            Self::AttackerCorporation => "toString(a.corporation_id)".to_owned(),
            Self::AttackerAlliance => "toString(a.alliance_id)".to_owned(),
            Self::AttackerShipType => "toString(a.ship_type_id)".to_owned(),
            Self::AttackerWeaponType => "toString(a.weapon_type_id)".to_owned(),
        }
        .replace("a.", if base == Base::Kills { "k." } else { "a." })
    }

    fn id_expression(self, base: Base) -> String {
        match self {
            Self::Day => "toUInt64(toUnixTimestamp(toStartOfDay(k.killmail_time)))".to_owned(),
            Self::Week => "toUInt64(toUnixTimestamp(toStartOfWeek(k.killmail_time, 1)))".to_owned(),
            Self::Month => "toUInt64(toUnixTimestamp(toStartOfMonth(k.killmail_time)))".to_owned(),
            Self::Year => "toUInt64(toUnixTimestamp(toStartOfYear(k.killmail_time)))".to_owned(),
            Self::System => "toUInt64(k.solar_system_id)".to_owned(),
            Self::Constellation => "toUInt64(k.constellation_id)".to_owned(),
            Self::Region => "toUInt64(k.region_id)".to_owned(),
            Self::VictimCharacter => "toUInt64(k.victim_character_id)".to_owned(),
            Self::VictimCorporation => "toUInt64(k.victim_corporation_id)".to_owned(),
            Self::VictimAlliance => "toUInt64(k.victim_alliance_id)".to_owned(),
            Self::VictimShipType => "toUInt64(k.victim_ship_type_id)".to_owned(),
            Self::VictimShipGroup => "toUInt64(k.victim_ship_group_id)".to_owned(),
            Self::VictimShipCategory => "toUInt64(k.victim_ship_category_id)".to_owned(),
            Self::AttackerCharacter => "toUInt64(a.character_id)".to_owned(),
            Self::AttackerCorporation => "toUInt64(a.corporation_id)".to_owned(),
            Self::AttackerAlliance => "toUInt64(a.alliance_id)".to_owned(),
            Self::AttackerShipType => "toUInt64(a.ship_type_id)".to_owned(),
            Self::AttackerWeaponType => "toUInt64(a.weapon_type_id)".to_owned(),
        }
        .replace("a.", if base == Base::Kills { "k." } else { "a." })
    }

    fn name_expression(self, base: Base) -> String {
        match self {
            Self::System => {
                "dictGet('kb.system_names', 'name', toUInt64(k.solar_system_id))".to_owned()
            }
            Self::VictimShipType | Self::AttackerShipType => {
                let id = self.id_expression(base);
                format!("dictGet('kb.type_names', 'name', {id})")
            }
            _ => "CAST(NULL, 'Nullable(String)')".to_owned(),
        }
    }
}

impl StatMetric {
    fn expression(self, base: Base) -> String {
        match self {
            Self::Kills => "uniqExact(k.killmail_id)".to_owned(),
            Self::DamageTaken => "sum(k.damage_taken)".to_owned(),
            Self::AttackersAvg => "avg(k.attackers_count)".to_owned(),
            Self::AttackersMax => "max(k.attackers_count)".to_owned(),
            Self::SoloKills => "sum(k.solo)".to_owned(),
            Self::NpcKills => "sum(k.npc_only)".to_owned(),
            Self::UniqueVictimCharacters => {
                "uniqExactIf(k.victim_character_id, k.victim_character_id != 0)".to_owned()
            }
            Self::UniqueAttackerCharacters => {
                "uniqExactIf(a.character_id, a.character_id != 0)".to_owned()
            }
            Self::DamageDone => "sum(a.damage_done)".to_owned(),
        }
        .replace("a.", if base == Base::Kills { "k." } else { "a." })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{EntityFilter, Long, TimeRange};

    fn time() -> Option<TimeRange> {
        Some(TimeRange {
            from: DateTime(1_700_000_000),
            to: DateTime(1_700_100_000),
        })
    }

    #[test]
    fn s1_uses_only_kills_and_bound_parameters() {
        let filter = KillmailFilter {
            time: time(),
            system: Some(vec![30_000_142]),
            victim: Some(EntityFilter {
                character: Some(vec![Long(42)]),
                ..Default::default()
            }),
            ..Default::default()
        };
        let query = compile_killmails(Some(&filter), 50, Some(99), Order::Desc, 366).unwrap();
        assert!(query.sql.contains("FROM kb.kills AS k"));
        assert!(!query.sql.contains("kb.attackers"));
        assert!(
            query
                .sql
                .contains("has({p2:Array(UInt32)}, k.solar_system_id)")
        );
        assert!(query.sql.contains("(k.killmail_time, k.killmail_id) <"));
        assert!(
            query
                .sql
                .contains("ORDER BY k.killmail_time DESC, k.killmail_id DESC")
        );
        assert!(query.params.iter().all(|param| !param.name.contains(';')));
        assert!(!query.sql.contains("42"));
    }

    #[test]
    fn default_page_uses_recent_partition_window() {
        let query = compile_killmails(None, 10, None, Order::Desc, 366).unwrap();
        assert!(query.sql.contains(
            "k.killmail_time >= (SELECT max(killmail_time) FROM kb.kills) - INTERVAL 7 DAY"
        ));
        assert!(
            query
                .sql
                .contains("ORDER BY k.killmail_time DESC, k.killmail_id DESC")
        );

        let filter = KillmailFilter {
            system: Some(vec![30_000_142]),
            ..Default::default()
        };
        let query = compile_killmails(Some(&filter), 10, None, Order::Desc, 366).unwrap();
        assert!(!query.sql.contains("INTERVAL 7 DAY"));
        assert!(query.sql.contains("k.solar_system_id"));
    }

    #[test]
    fn s2_compiles_attacker_and_involved_semi_joins() {
        let filter = KillmailFilter {
            time: time(),
            attacker: Some(EntityFilter {
                ship_type: Some(vec![17]),
                ..Default::default()
            }),
            involved: Some(EntityFilter {
                character: Some(vec![Long(9)]),
                ..Default::default()
            }),
            ..Default::default()
        };
        let query = compile_killmails(Some(&filter), 50, None, Order::Asc, 366).unwrap();
        assert!(
            query
                .sql
                .matches("k.killmail_id IN (SELECT a.killmail_id FROM kb.attackers AS a")
                .count()
                >= 2
        );
        assert!(query.sql.contains("a.ship_type_id"));
        assert!(query.sql.contains("a.character_id"));
        assert!(
            query
                .sql
                .contains("ORDER BY k.killmail_time ASC, k.killmail_id ASC")
        );
    }

    #[test]
    fn s3_compiles_attacker_dimensions_and_metrics() {
        let filter = KillmailFilter {
            time: time(),
            ..Default::default()
        };
        let query = compile_stats(
            &filter,
            &[StatDimension::AttackerCharacter],
            &[StatMetric::Kills, StatMetric::DamageDone],
            100,
            366,
        )
        .unwrap();
        assert!(
            query
                .sql
                .contains("FROM kb.attackers AS a INNER JOIN kb.kills AS k")
        );
        assert!(query.sql.contains("toString(a.character_id) AS key0"));
        assert!(query.sql.contains("sum(a.damage_done)"));
        assert!(query.sql.contains("uniqExact(k.killmail_id)"));
    }

    #[test]
    fn top_uses_dictionary_names_and_bounded_limit() {
        let filter = KillmailFilter {
            time: time(),
            ..Default::default()
        };
        let query = compile_top(
            &filter,
            StatDimension::AttackerShipType,
            Role::Attacker,
            25,
            366,
        )
        .unwrap();
        assert!(query.sql.contains("dictGet('kb.type_names', 'name'"));
        assert!(query.sql.contains("LIMIT {p2:UInt32}"));
        assert!(query.sql.contains("ORDER BY value DESC, id ASC"));
    }

    #[test]
    fn negative_long_id_is_rejected_not_clamped() {
        let filter = KillmailFilter {
            time: time(),
            victim: Some(EntityFilter {
                character: Some(vec![Long(-5)]),
                ..Default::default()
            }),
            ..Default::default()
        };
        let error = compile_killmails(Some(&filter), 50, Some(99), Order::Desc, 366).unwrap_err();
        assert!(error.message.contains("nonnegative"), "{:?}", error);
    }
    #[test]
    fn validations_cover_windows_grouping_and_first() {
        let mut filter = KillmailFilter {
            time: time(),
            ..Default::default()
        };
        filter.time.as_mut().unwrap().to =
            DateTime(filter.time.as_ref().unwrap().from.0 + 400 * 86_400);
        assert!(
            compile_stats(
                &filter,
                &[StatDimension::Day],
                &[StatMetric::Kills],
                100,
                366
            )
            .is_err()
        );
        assert!(
            compile_stats(
                &filter,
                &[
                    StatDimension::Day,
                    StatDimension::Region,
                    StatDimension::System,
                    StatDimension::Year
                ],
                &[StatMetric::Kills],
                100,
                366
            )
            .is_err()
        );
        assert!(
            compile_stats(
                &filter,
                &[StatDimension::Day],
                &[StatMetric::Kills],
                5_000,
                366
            )
            .is_err()
        );
        assert!(compile_killmails(Some(&filter), 5_000, None, Order::Desc, 366).is_err());
        assert!(
            compile_stats(
                &KillmailFilter::default(),
                &[StatDimension::Day],
                &[StatMetric::Kills],
                100,
                366
            )
            .is_err()
        );
    }
}
