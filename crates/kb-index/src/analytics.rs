use crate::Config;
use kb_core::{dims::Dims, http::ApiError, time::rfc3339};
use serde::Serialize;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Display,
    time::Duration,
};
use tokio::time::timeout;

const DEFAULT_CLICKHOUSE_TIMEOUT_MS: u64 = 5_000;
const QUERY_RETRY_SECONDS: u64 = 5;

#[derive(Clone)]
pub struct Analytics {
    client: clickhouse::Client,
    timeout: Duration,
}

impl Analytics {
    /// Construct a client for tests or embedders without reading config/env.
    pub fn from_url(url: impl Into<String>) -> Self {
        Self::from_url_with_timeout(url, DEFAULT_CLICKHOUSE_TIMEOUT_MS)
    }

    pub fn from_url_with_timeout(url: impl Into<String>, timeout_ms: u64) -> Self {
        let timeout = Duration::from_millis(timeout_ms.max(1));
        let client = clickhouse::Client::default()
            .with_url(url)
            .with_setting("max_execution_time", timeout.as_secs().max(1).to_string());
        Self { client, timeout }
    }

    pub(crate) fn from_config(config: &Config) -> Option<std::sync::Arc<Self>> {
        let url = config.clickhouse_url.trim();
        if url.is_empty() {
            return None;
        }
        let timeout = Duration::from_millis(config.clickhouse_timeout_ms.max(1));
        let password = std::env::var(&config.clickhouse_password_env).unwrap_or_default();
        let client = clickhouse::Client::default()
            .with_url(url)
            .with_user(&config.clickhouse_user)
            .with_password(password)
            .with_setting("max_execution_time", timeout.as_secs().max(1).to_string());
        Some(std::sync::Arc::new(Self { client, timeout }))
    }

    async fn rows(&self, query: &Query) -> Result<Vec<Value>, ApiError> {
        let mut request = self.client.query(&query.sql);
        for param in &query.params {
            request = request.param(&param.name, &param.value);
        }
        let mut cursor = request.fetch_bytes("JSONEachRow").map_err(ch_error)?;
        let body = timeout(self.timeout, cursor.collect())
            .await
            .map_err(|_| {
                ApiError::unavailable("ClickHouse aggregate query timed out", QUERY_RETRY_SECONDS)
            })?
            .map_err(ch_error)?;
        let mut rows = Vec::new();
        for line in body.split(|byte| *byte == b'\n') {
            if line.is_empty() {
                continue;
            }
            rows.push(serde_json::from_slice(line).map_err(|error| {
                ApiError::unavailable(
                    format!("ClickHouse aggregate response decode failed: {error}"),
                    QUERY_RETRY_SECONDS,
                )
            })?);
        }
        Ok(rows)
    }

    pub(crate) async fn topk(&self, from: u32, to: u32, k: usize) -> Result<TopkData, ApiError> {
        let queries = topk_queries(from, to, k as u32);
        let totals = self.rows(&queries.totals).await?;
        let total_row = totals
            .first()
            .ok_or_else(|| invalid_response("topk totals"))?;
        let total = field_u64(total_row, "total")?;
        let latest = field_u64(total_row, "latest")?.min(u64::from(u32::MAX)) as u32;
        let mut lists = BTreeMap::new();
        for query in [&queries.victim, &queries.attacker] {
            for row in self.rows(query).await? {
                let list = field_str(&row, "list")?.to_owned();
                let id = field_u64(&row, "entity_id")?;
                let hits = field_u64(&row, "hits")?;
                lists.entry(list).or_insert_with(Vec::new).push((id, hits));
            }
        }
        let top_value = self
            .rows(&queries.top_value)
            .await?
            .into_iter()
            .map(|row| {
                Ok(TopValueRow {
                    kill_id: field_u64(&row, "killID")?,
                    value: field_f64(&row, "value")?,
                    ship_id: field_u64(&row, "shipID")?,
                    ship_group_id: field_u64(&row, "shipGroupID")?,
                    system_id: field_u64(&row, "systemID")?,
                    time: field_u64(&row, "time")?.min(u64::from(u32::MAX)) as u32,
                })
            })
            .collect::<Result<Vec<_>, ApiError>>()?;
        Ok(TopkData {
            lists,
            top_value,
            total,
            latest,
        })
    }

    pub(crate) async fn stats(&self, scope: StatsScope) -> Result<StatsData, ApiError> {
        let queries = stats_queries(scope);
        let rows = self.rows(&queries.aggregate).await?;
        let row = rows
            .first()
            .ok_or_else(|| invalid_response("stats aggregate"))?;
        let ships_destroyed = field_u64(row, "ships_destroyed")?;
        let ships_lost = field_u64(row, "ships_lost")?;
        let isk_destroyed = field_f64(row, "isk_destroyed")?;
        let isk_lost = field_f64(row, "isk_lost")?;
        let latest = field_u64(row, "latest")?.min(u64::from(u32::MAX)) as u32;
        let top_ids = self
            .rows(&queries.top)
            .await?
            .into_iter()
            .map(|row| field_u64(&row, "killmail_id"))
            .collect::<Result<Vec<_>, ApiError>>()?;
        Ok(StatsData {
            ships_destroyed,
            ships_lost,
            isk_destroyed,
            isk_lost,
            latest,
            top_ids,
        })
    }

    pub(crate) async fn recent_activity(
        &self,
        from: u32,
        to: u32,
    ) -> Result<RecentActivity, ApiError> {
        let query = recent_activity_query(from, to);
        let mut result = RecentActivity::default();
        for row in self.rows(&query).await? {
            let kind = field_str(&row, "kind")?;
            let id = field_u64(&row, "id")?;
            let target = match kind {
                "characterID" => &mut result.characters,
                "corporationID" => &mut result.corporations,
                "allianceID" => &mut result.alliances,
                "factionID" => &mut result.factions,
                "shipTypeID" => &mut result.ships,
                "groupID" => &mut result.groups,
                _ => return Err(invalid_response("recentactivity kind")),
            };
            target.insert(id);
        }
        Ok(result)
    }

    pub(crate) async fn socket_search_count(
        &self,
        filter: &SocketCountFilter<'_>,
    ) -> Result<u64, ApiError> {
        let query = socket_count_query(filter);
        let rows = self.rows(&query).await?;
        let row = rows
            .first()
            .ok_or_else(|| invalid_response("search count"))?;
        field_u64(row, "total")
    }

    pub(crate) async fn killmail_count(&self) -> Result<u64, ApiError> {
        let rows = self.rows(&killmail_count_query()).await?;
        let row = rows
            .first()
            .ok_or_else(|| invalid_response("killmail count"))?;
        field_u64(row, "count")
    }

    pub(crate) async fn latest(&self) -> Result<u32, ApiError> {
        let rows = self
            .rows(&Query {
                sql: "SELECT toUnixTimestamp(max(killmail_time)) AS latest FROM kb.kills"
                    .to_owned(),
                params: Vec::new(),
            })
            .await?;
        let row = rows.first().ok_or_else(|| invalid_response("latest"))?;
        Ok(field_u64(row, "latest")?.min(u64::from(u32::MAX)) as u32)
    }

    pub(crate) async fn history_counts(
        &self,
        from: Option<u32>,
        to: Option<u32>,
    ) -> Result<Vec<(u32, u64)>, ApiError> {
        let rows = self.rows(&history_counts_query(from, to)).await?;
        rows.into_iter()
            .map(|row| {
                let day = field_u64(&row, "day")?.min(u64::from(u32::MAX)) as u32;
                let count = field_u64(&row, "count")?;
                Ok((day, count))
            })
            .collect()
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct TopkData {
    pub(crate) lists: BTreeMap<String, Vec<(u64, u64)>>,
    pub(crate) top_value: Vec<TopValueRow>,
    pub(crate) total: u64,
    pub(crate) latest: u32,
}

#[derive(Clone, Debug)]
pub(crate) struct TopValueRow {
    pub(crate) kill_id: u64,
    pub(crate) value: f64,
    pub(crate) ship_id: u64,
    pub(crate) ship_group_id: u64,
    pub(crate) system_id: u64,
    pub(crate) time: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StatsScope {
    Character(u64),
    Corporation(u64),
    Alliance(u64),
    Faction(u64),
    ShipType(u64),
    Group(u64),
    System(u64),
    Constellation(u64),
    Region(u64),
}

#[derive(Clone, Debug)]
pub(crate) struct StatsData {
    pub(crate) ships_destroyed: u64,
    pub(crate) ships_lost: u64,
    pub(crate) isk_destroyed: f64,
    pub(crate) isk_lost: f64,
    pub(crate) latest: u32,
    pub(crate) top_ids: Vec<u64>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct RecentActivity {
    pub(crate) characters: BTreeSet<u64>,
    pub(crate) corporations: BTreeSet<u64>,
    pub(crate) alliances: BTreeSet<u64>,
    pub(crate) factions: BTreeSet<u64>,
    pub(crate) ships: BTreeSet<u64>,
    pub(crate) groups: BTreeSet<u64>,
}

pub(crate) struct SocketCountFilter<'a> {
    pub(crate) victim_character: &'a [u64],
    pub(crate) victim_corporation: &'a [u64],
    pub(crate) victim_alliance: &'a [u64],
    pub(crate) attacker_generic: &'a [u64],
    pub(crate) attacker_corporation: &'a [u64],
    pub(crate) attacker_alliance: &'a [u64],
    pub(crate) ship_type: &'a [u64],
    pub(crate) ship_group: &'a [u64],
    pub(crate) system: &'a [u64],
    pub(crate) region: &'a [u64],
    pub(crate) spaces: &'a [&'static str],
    pub(crate) min_value: Option<f64>,
    pub(crate) max_value: Option<f64>,
    pub(crate) min_attackers: Option<usize>,
    pub(crate) max_attackers: Option<usize>,
    pub(crate) solo: Option<bool>,
    pub(crate) from: Option<u32>,
    pub(crate) dims: &'a Dims,
}

#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub(crate) enum SqlValue {
    U32(u32),
    U64(u64),
    String(String),
    F64(f64),
    U32Array(Vec<u32>),
    U64Array(Vec<u64>),
}

#[derive(Clone, Debug)]
pub(crate) struct SqlParam {
    pub(crate) name: String,
    pub(crate) value: SqlValue,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Query {
    pub(crate) sql: String,
    pub(crate) params: Vec<SqlParam>,
}

#[derive(Default)]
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

    fn u64(&mut self, value: u64) -> String {
        self.param(SqlValue::U64(value), "UInt64")
    }

    fn string(&mut self, value: String, ty: &str) -> String {
        self.param(SqlValue::String(value), ty)
    }

    fn f64(&mut self, value: f64) -> String {
        self.param(SqlValue::F64(value), "Float64")
    }

    fn array_u32(&mut self, value: Vec<u32>) -> String {
        self.param(SqlValue::U32Array(value), "Array(UInt32)")
    }

    fn array_u64(&mut self, value: Vec<u64>) -> String {
        self.param(SqlValue::U64Array(value), "Array(UInt64)")
    }

    fn finish(self, sql: String) -> Query {
        Query {
            sql,
            params: self.params,
        }
    }
}

fn clickhouse_time(timestamp: u32) -> String {
    let value = rfc3339(timestamp);
    value.strip_suffix('Z').unwrap_or(&value).replace('T', " ")
}

fn time_filter(builder: &mut SqlBuilder, column: &str, from: u32, to: u32) -> String {
    let from = builder.string(clickhouse_time(from), "DateTime");
    let to = builder.string(clickhouse_time(to), "DateTime");
    format!("{column} >= toDateTime({from}, 'UTC') AND {column} < toDateTime({to}, 'UTC')")
}

pub(crate) struct TopkQueries {
    pub(crate) totals: Query,
    pub(crate) victim: Query,
    pub(crate) attacker: Query,
    pub(crate) top_value: Query,
}

pub(crate) fn topk_queries(from: u32, to: u32, k: u32) -> TopkQueries {
    let mut builder = SqlBuilder::default();
    let window = time_filter(&mut builder, "k.killmail_time", from, to);

    let totals_sql = format!(
        "SELECT count() AS total, toUnixTimestamp(max(k.killmail_time)) AS latest FROM kb.kills AS k WHERE {window}"
    );
    let totals = builder_copy(&builder).finish(totals_sql);
    let limit = builder.u32(k);

    let victim_lists = [
        ("ships", "k.victim_ship_type_id", None),
        ("shipGroups", "k.victim_ship_group_id", None),
        ("systems", "k.solar_system_id", None),
        ("regions", "k.region_id", None),
        (
            "victimCharacter",
            "k.victim_character_id",
            Some("k.victim_character_id != 0"),
        ),
        (
            "victimCorp",
            "k.victim_corporation_id",
            Some("k.victim_corporation_id != 0"),
        ),
        (
            "victimAlliance",
            "k.victim_alliance_id",
            Some("k.victim_alliance_id != 0"),
        ),
        (
            "victimFaction",
            "k.victim_faction_id",
            Some("k.victim_faction_id != 0"),
        ),
        (
            "finalBlowWeapon",
            "k.fb_weapon_type_id",
            Some("k.fb_weapon_type_id != 0"),
        ),
    ];
    let mut victim_parts = Vec::with_capacity(victim_lists.len());
    for (list, column, extra) in victim_lists {
        let filter = extra.map_or_else(|| window.clone(), |extra| format!("{window} AND {extra}"));
        victim_parts.push(format!(
            "SELECT '{list}' AS list, {column} AS entity_id, count() AS hits \
             FROM kb.kills AS k WHERE {filter} GROUP BY {column}"
        ));
    }
    let victim_sql = format!(
        "SELECT list, entity_id, hits FROM ({}) ORDER BY list ASC, hits DESC, entity_id ASC LIMIT {limit} BY list",
        victim_parts.join(" UNION ALL ")
    );
    let victim = builder_copy(&builder).finish(victim_sql);

    let attacker_join = "FROM kb.attackers AS a INNER JOIN kb.kills AS k \
        ON a.killmail_id = k.killmail_id AND a.killmail_time = k.killmail_time";
    let attacker_lists = [
        ("killerCharacter", "a.character_id"),
        ("killerShip", "a.ship_type_id"),
        ("killerCorp", "a.corporation_id"),
        ("killerAlliance", "a.alliance_id"),
        ("killerFaction", "a.faction_id"),
    ];
    let mut attacker_parts = Vec::with_capacity(attacker_lists.len());
    for (list, column) in attacker_lists {
        attacker_parts.push(format!(
            "SELECT '{list}' AS list, {column} AS entity_id, count() AS hits \
             {attacker_join} WHERE {window} AND {column} != 0 GROUP BY {column}"
        ));
    }
    let attacker_sql = format!(
        "SELECT list, entity_id, hits FROM ({}) ORDER BY list ASC, hits DESC, entity_id ASC LIMIT {limit} BY list",
        attacker_parts.join(" UNION ALL ")
    );
    let attacker = builder_copy(&builder).finish(attacker_sql);

    let top_value_sql = format!(
        "SELECT k.killmail_id AS killID, coalesce(k.value_total, 0.0) AS value, \
         k.victim_ship_type_id AS shipID, k.victim_ship_group_id AS shipGroupID, \
         k.solar_system_id AS systemID, toUnixTimestamp(k.killmail_time) AS time \
         FROM kb.kills AS k WHERE {window} ORDER BY value DESC, killID DESC LIMIT {limit}"
    );
    let top_value = builder.finish(top_value_sql);

    TopkQueries {
        totals,
        victim,
        attacker,
        top_value,
    }
}

fn builder_copy(builder: &SqlBuilder) -> SqlBuilder {
    SqlBuilder {
        params: builder.params.clone(),
    }
}

pub(crate) struct StatsQueries {
    pub(crate) aggregate: Query,
    pub(crate) top: Query,
}

pub(crate) fn stats_queries(scope: StatsScope) -> StatsQueries {
    let mut builder = SqlBuilder::default();
    let geo = match scope {
        StatsScope::System(_) => Some("solar_system_id"),
        StatsScope::Constellation(_) => Some("constellation_id"),
        StatsScope::Region(_) => Some("region_id"),
        _ => None,
    };
    if let Some(column) = geo {
        let id = match scope {
            StatsScope::System(id) | StatsScope::Constellation(id) | StatsScope::Region(id) => id,
            _ => unreachable!(),
        };
        let id = builder.u64(id);
        let condition = format!("toUInt64(k.{column}) = {id}");
        let aggregate = format!(
            "SELECT count() AS ships_destroyed, count() AS ships_lost, \
             sum(coalesce(k.value_total, 0.0)) AS isk_destroyed, \
             sum(coalesce(k.value_total, 0.0)) AS isk_lost, \
             toUnixTimestamp(max(k.killmail_time)) AS latest \
             FROM kb.kills AS k WHERE {condition}"
        );
        let top = format!(
            "SELECT k.killmail_id AS killmail_id FROM kb.kills AS k WHERE {condition} \
             ORDER BY coalesce(k.value_total, 0.0) DESC, k.killmail_id DESC LIMIT 10"
        );
        return StatsQueries {
            aggregate: builder_copy(&builder).finish(aggregate),
            top: builder.finish(top),
        };
    }

    let (id, victim_column, attacker_join, attacker_column) = match scope {
        StatsScope::Character(id) => (id, "victim_character_id", "", "a.character_id"),
        StatsScope::Corporation(id) => (id, "victim_corporation_id", "", "a.corporation_id"),
        StatsScope::Alliance(id) => (id, "victim_alliance_id", "", "a.alliance_id"),
        StatsScope::Faction(id) => (id, "victim_faction_id", "", "a.faction_id"),
        StatsScope::ShipType(id) => (id, "victim_ship_type_id", "", "a.ship_type_id"),
        StatsScope::Group(id) => (
            id,
            "victim_ship_group_id",
            " INNER JOIN kb.dim_type AS dt ON dt.id = a.ship_type_id",
            "dt.group_id",
        ),
        StatsScope::System(_) | StatsScope::Constellation(_) | StatsScope::Region(_) => {
            unreachable!()
        }
    };
    let id = builder.u64(id);
    let victim_condition = format!("toUInt64(k.{victim_column}) = {id}");
    let attacker_subquery = format!(
        "SELECT DISTINCT a.killmail_id AS killmail_id, a.killmail_time AS killmail_time, \
         toUInt8(1) AS matched FROM kb.attackers AS a{attacker_join} \
         WHERE toUInt64({attacker_column}) = {id}"
    );
    let aggregate = format!(
        "SELECT countIf(is_kill) AS ships_destroyed, countIf(is_loss) AS ships_lost, \
         sumIf(value_total, is_kill) AS isk_destroyed, sumIf(value_total, is_loss) AS isk_lost, \
         toUnixTimestamp(max(killmail_time)) AS latest FROM ( \
         SELECT coalesce(k.value_total, 0.0) AS value_total, k.killmail_time AS killmail_time, \
         a.matched = 1 AS is_kill, {victim_condition} AS is_loss \
         FROM kb.kills AS k LEFT JOIN ({attacker_subquery}) AS a \
         ON a.killmail_id = k.killmail_id AND a.killmail_time = k.killmail_time \
         WHERE {victim_condition} OR a.matched = 1) SETTINGS join_use_nulls = 0"
    );
    let top = format!(
        "SELECT k.killmail_id AS killmail_id FROM kb.kills AS k \
         LEFT JOIN ({attacker_subquery}) AS a \
         ON a.killmail_id = k.killmail_id AND a.killmail_time = k.killmail_time \
         WHERE {victim_condition} OR a.matched = 1 \
         ORDER BY coalesce(k.value_total, 0.0) DESC, k.killmail_id DESC LIMIT 10 \
         SETTINGS join_use_nulls = 0"
    );
    StatsQueries {
        aggregate: builder_copy(&builder).finish(aggregate),
        top: builder.finish(top),
    }
}

pub(crate) fn recent_activity_query(from: u32, to: u32) -> Query {
    let mut builder = SqlBuilder::default();
    let window = time_filter(&mut builder, "k.killmail_time", from, to);
    let attacker_join = "FROM kb.attackers AS a INNER JOIN kb.kills AS k \
        ON a.killmail_id = k.killmail_id AND a.killmail_time = k.killmail_time";
    let mut parts = Vec::new();
    for (kind, victim_column, attacker_column, attacker_extra_join) in [
        ("characterID", "victim_character_id", "a.character_id", ""),
        (
            "corporationID",
            "victim_corporation_id",
            "a.corporation_id",
            "",
        ),
        ("allianceID", "victim_alliance_id", "a.alliance_id", ""),
        ("factionID", "victim_faction_id", "a.faction_id", ""),
        ("shipTypeID", "victim_ship_type_id", "a.ship_type_id", ""),
        (
            "groupID",
            "victim_ship_group_id",
            "dt.group_id",
            " INNER JOIN kb.dim_type AS dt ON dt.id = a.ship_type_id",
        ),
    ] {
        parts.push(format!(
            "SELECT DISTINCT '{kind}' AS kind, toUInt64(k.{victim_column}) AS id \
             FROM kb.kills AS k WHERE {window} AND k.{victim_column} != 0"
        ));
        parts.push(format!(
            "SELECT DISTINCT '{kind}' AS kind, toUInt64({attacker_column}) AS id \
             {attacker_join}{attacker_extra_join} WHERE {window} AND {attacker_column} != 0"
        ));
    }
    builder.finish(parts.join(" UNION ALL "))
}

pub(crate) fn socket_count_query(filter: &SocketCountFilter<'_>) -> Query {
    let mut builder = SqlBuilder::default();
    let mut conditions = Vec::new();
    if let Some(from) = filter.from {
        let from = builder.string(clickhouse_time(from), "DateTime");
        conditions.push(format!("k.killmail_time >= toDateTime({from}, 'UTC')"));
    }
    for (values, column) in [
        (filter.victim_character, "k.victim_character_id"),
        (filter.victim_corporation, "k.victim_corporation_id"),
        (filter.victim_alliance, "k.victim_alliance_id"),
    ] {
        if !values.is_empty() {
            let array = builder.array_u64(values.to_vec());
            conditions.push(format!("{column} IN {array}"));
        }
    }
    if !filter.ship_type.is_empty() {
        let array = builder.array_u64(filter.ship_type.to_vec());
        conditions.push(format!("toUInt64(k.victim_ship_type_id) IN {array}"));
    }
    if !filter.ship_group.is_empty() {
        let array = builder.array_u64(filter.ship_group.to_vec());
        conditions.push(format!("toUInt64(k.victim_ship_group_id) IN {array}"));
    }
    if !filter.system.is_empty() {
        let array = builder.array_u64(filter.system.to_vec());
        conditions.push(format!("toUInt64(k.solar_system_id) IN {array}"));
    }
    if !filter.region.is_empty() {
        let array = builder.array_u64(filter.region.to_vec());
        conditions.push(format!("toUInt64(k.region_id) IN {array}"));
    }
    if !filter.spaces.is_empty() {
        let mut space_conditions = Vec::new();
        let special = "(k.region_id NOT BETWEEN 11000001 AND 11000033 \
            AND k.region_id NOT BETWEEN 12000001 AND 12000005 AND k.region_id != 10000070)";
        let high = filter
            .dims
            .systems
            .keys()
            .copied()
            .filter(|id| filter.dims.security(*id).unwrap_or(0.0) >= 0.45)
            .collect::<Vec<_>>();
        let low = filter
            .dims
            .systems
            .keys()
            .copied()
            .filter(|id| {
                let security = filter.dims.security(*id).unwrap_or(0.0);
                security > 0.0 && security < 0.45
            })
            .collect::<Vec<_>>();
        for space in filter.spaces {
            match *space {
                "high" if !high.is_empty() => {
                    let values = builder.array_u32(high.clone());
                    space_conditions.push(format!("({special} AND k.solar_system_id IN {values})"));
                }
                "low" if !low.is_empty() => {
                    let values = builder.array_u32(low.clone());
                    space_conditions.push(format!("({special} AND k.solar_system_id IN {values})"));
                }
                "high" | "low" => {}
                "null" => {
                    let mut condition = special.to_owned();
                    if !high.is_empty() {
                        let values = builder.array_u32(high.clone());
                        condition.push_str(&format!(" AND k.solar_system_id NOT IN {values}"));
                    }
                    if !low.is_empty() {
                        let values = builder.array_u32(low.clone());
                        condition.push_str(&format!(" AND k.solar_system_id NOT IN {values}"));
                    }
                    space_conditions.push(format!("({condition})"));
                }
                "wh" => {
                    space_conditions.push("(k.region_id BETWEEN 11000001 AND 11000033)".to_owned())
                }
                "abyssal" => {
                    space_conditions.push("(k.region_id BETWEEN 12000001 AND 12000005)".to_owned())
                }
                "pochven" => space_conditions.push("(k.region_id = 10000070)".to_owned()),
                _ => {}
            }
        }
        if space_conditions.is_empty() {
            conditions.push("0".to_owned());
        } else {
            conditions.push(format!("({})", space_conditions.join(" OR ")));
        }
    }
    if let Some(min) = filter.min_value {
        let value = builder.f64(min);
        conditions.push(format!("coalesce(k.value_total, 0.0) >= {value}"));
    }
    if let Some(max) = filter.max_value {
        let value = builder.f64(max);
        conditions.push(format!("coalesce(k.value_total, 0.0) <= {value}"));
    }
    if let Some(min) = filter.min_attackers {
        let value = builder.u64(min as u64);
        conditions.push(format!("toUInt64(k.attackers_count) >= {value}"));
    }
    if let Some(max) = filter.max_attackers {
        let value = builder.u64(max as u64);
        conditions.push(format!("toUInt64(k.attackers_count) <= {value}"));
    }
    if let Some(solo) = filter.solo {
        let value = builder.u32(u32::from(solo));
        conditions.push(format!("k.solo = {value}"));
    }

    let attacker_generic = !filter.attacker_generic.is_empty();
    let attacker_corporation = !filter.attacker_corporation.is_empty();
    let attacker_alliance = !filter.attacker_alliance.is_empty();
    let attacker_join = if attacker_generic || attacker_corporation || attacker_alliance {
        let mut flags = Vec::new();
        let mut matchers = Vec::new();
        if attacker_generic {
            let array = builder.array_u64(filter.attacker_generic.to_vec());
            matchers.push(format!(
                "(a.character_id IN {array} OR a.corporation_id IN {array} OR a.alliance_id IN {array})"
            ));
            flags.push("max(if(character_id IN {a} OR corporation_id IN {a} OR alliance_id IN {a}, 1, 0)) AS generic_match"
                .replace("{a}", &array));
        }
        if attacker_corporation {
            let array = builder.array_u64(filter.attacker_corporation.to_vec());
            matchers.push(format!("a.corporation_id IN {array}"));
            flags.push(format!(
                "max(if(corporation_id IN {array}, 1, 0)) AS corporation_match"
            ));
        }
        if attacker_alliance {
            let array = builder.array_u64(filter.attacker_alliance.to_vec());
            matchers.push(format!("a.alliance_id IN {array}"));
            flags.push(format!(
                "max(if(alliance_id IN {array}, 1, 0)) AS alliance_match"
            ));
        }
        let mut subquery = format!(
            "SELECT killmail_id, killmail_time, {} FROM kb.attackers AS a WHERE ({})",
            flags.join(", "),
            matchers.join(" OR ")
        );
        if let Some(from) = filter.from {
            let from = builder.string(clickhouse_time(from), "DateTime");
            subquery.push_str(&format!(
                " AND a.killmail_time >= toDateTime({from}, 'UTC')"
            ));
        }
        subquery.push_str(" GROUP BY killmail_id, killmail_time");
        if attacker_generic {
            conditions.push("a.generic_match = 1".to_owned());
        }
        if attacker_corporation {
            conditions.push("a.corporation_match = 1".to_owned());
        }
        if attacker_alliance {
            conditions.push("a.alliance_match = 1".to_owned());
        }
        format!(
            " LEFT JOIN ({subquery}) AS a ON a.killmail_id = k.killmail_id \
             AND a.killmail_time = k.killmail_time"
        )
    } else {
        String::new()
    };
    let where_clause = if conditions.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conditions.join(" AND "))
    };
    let settings = if attacker_join.is_empty() {
        ""
    } else {
        " SETTINGS join_use_nulls = 0"
    };
    let sql = format!(
        "SELECT count() AS total FROM kb.kills AS k{attacker_join}{where_clause}{settings}"
    );
    builder.finish(sql)
}

pub(crate) fn killmail_count_query() -> Query {
    Query {
        sql: "SELECT count() AS count FROM kb.kills".to_owned(),
        params: Vec::new(),
    }
}

pub(crate) fn history_counts_query(from: Option<u32>, to: Option<u32>) -> Query {
    let mut builder = SqlBuilder::default();
    let mut conditions = Vec::new();
    if let Some(from) = from {
        let from = builder.string(clickhouse_time(from), "DateTime");
        conditions.push(format!("k.killmail_time >= toDateTime({from}, 'UTC')"));
    }
    if let Some(to) = to {
        let to = builder.string(clickhouse_time(to), "DateTime");
        conditions.push(format!("k.killmail_time < toDateTime({to}, 'UTC')"));
    }
    let where_clause = if conditions.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conditions.join(" AND "))
    };
    let sql = format!(
        "SELECT intDiv(toUnixTimestamp(toStartOfDay(k.killmail_time, 'UTC')), 86400) AS day, \
         count() AS count FROM kb.kills AS k{where_clause} GROUP BY day ORDER BY day DESC"
    );
    builder.finish(sql)
}

fn field<'a>(row: &'a Value, name: &str) -> Result<&'a Value, ApiError> {
    row.get(name).ok_or_else(|| invalid_response(name))
}

fn field_u64(row: &Value, name: &str) -> Result<u64, ApiError> {
    match field(row, name)? {
        Value::Number(value) => value
            .as_u64()
            .or_else(|| {
                value
                    .as_f64()
                    .filter(|value| *value >= 0.0)
                    .map(|value| value as u64)
            })
            .ok_or_else(|| invalid_response(name)),
        Value::String(value) => value.parse::<u64>().map_err(|_| invalid_response(name)),
        _ => Err(invalid_response(name)),
    }
}

fn field_f64(row: &Value, name: &str) -> Result<f64, ApiError> {
    match field(row, name)? {
        Value::Number(value) => value.as_f64().ok_or_else(|| invalid_response(name)),
        Value::String(value) => value.parse::<f64>().map_err(|_| invalid_response(name)),
        Value::Null => Ok(0.0),
        _ => Err(invalid_response(name)),
    }
}

fn field_str<'a>(row: &'a Value, name: &str) -> Result<&'a str, ApiError> {
    field(row, name)?
        .as_str()
        .ok_or_else(|| invalid_response(name))
}

fn invalid_response(field: &str) -> ApiError {
    ApiError::unavailable(
        format!("ClickHouse returned an invalid aggregate response ({field})"),
        QUERY_RETRY_SECONDS,
    )
}

fn ch_error(error: impl Display) -> ApiError {
    ApiError::unavailable(
        format!("ClickHouse aggregate query failed: {error}"),
        QUERY_RETRY_SECONDS,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use kb_core::dims::Dims;

    fn param_names(query: &Query) -> Vec<&str> {
        query
            .params
            .iter()
            .map(|param| param.name.as_str())
            .collect()
    }

    #[test]
    fn topk_queries_bind_window_and_k_and_cover_all_lists() {
        let queries = topk_queries(1_700_000_000, 1_700_604_800, 25);
        assert!(queries.totals.sql.contains("count() AS total"));
        assert!(
            queries
                .totals
                .sql
                .contains("toDateTime({p0:DateTime}, 'UTC')")
        );
        assert_eq!(param_names(&queries.totals), vec!["p0", "p1"]);
        assert_eq!(
            queries.totals.params[0].value.serialize_for_test(),
            "2023-11-14 22:13:20"
        );
        assert_eq!(param_names(&queries.victim), vec!["p0", "p1", "p2"]);
        assert!(queries.victim.sql.contains("'ships' AS list"));
        assert!(queries.victim.sql.contains("'shipGroups' AS list"));
        assert!(queries.victim.sql.contains("'systems' AS list"));
        assert!(queries.victim.sql.contains("'regions' AS list"));
        assert!(queries.victim.sql.contains("'victimCharacter' AS list"));
        assert!(queries.victim.sql.contains("'victimCorp' AS list"));
        assert!(queries.victim.sql.contains("'victimAlliance' AS list"));
        assert!(queries.victim.sql.contains("'victimFaction' AS list"));
        assert!(queries.victim.sql.contains("'finalBlowWeapon' AS list"));
        assert!(queries.victim.sql.contains("LIMIT {p2:UInt32} BY list"));
        assert!(
            queries
                .victim
                .sql
                .contains("ORDER BY list ASC, hits DESC, entity_id ASC")
        );
        assert!(!queries.victim.sql.contains("100000"));
        assert!(queries.attacker.sql.contains("'killerCharacter' AS list"));
        assert!(queries.attacker.sql.contains("'killerShip' AS list"));
        assert!(queries.attacker.sql.contains("'killerCorp' AS list"));
        assert!(queries.attacker.sql.contains("'killerAlliance' AS list"));
        assert!(queries.attacker.sql.contains("'killerFaction' AS list"));
        assert!(
            queries
                .attacker
                .sql
                .contains("a.killmail_id = k.killmail_id AND a.killmail_time = k.killmail_time")
        );
        assert!(queries.top_value.sql.contains("AS killID"));
        assert!(
            queries
                .top_value
                .sql
                .contains("ORDER BY value DESC, killID DESC LIMIT {p2:UInt32}")
        );
        assert_eq!(queries.top_value.params[2].value.serialize_for_test(), "25");
    }

    #[test]
    fn stats_queries_join_attackers_on_both_keys_and_collapse_group_dims() {
        let character = stats_queries(StatsScope::Character(42));
        assert!(
            character
                .aggregate
                .sql
                .contains("a.killmail_id = k.killmail_id AND a.killmail_time = k.killmail_time")
        );
        assert!(
            character
                .aggregate
                .sql
                .contains("SETTINGS join_use_nulls = 0")
        );
        assert!(
            character
                .aggregate
                .sql
                .contains("countIf(is_kill) AS ships_destroyed")
        );
        assert!(
            character
                .aggregate
                .sql
                .contains("sumIf(value_total, is_kill) AS isk_destroyed")
        );
        assert!(character.top.sql.contains("LIMIT 10"));
        assert!(
            character
                .aggregate
                .sql
                .contains("toUInt64(k.victim_character_id) = {p0:UInt64}")
        );
        assert!(
            character
                .aggregate
                .sql
                .contains("toUInt64(a.character_id) = {p0:UInt64}")
        );

        let group = stats_queries(StatsScope::Group(25));
        assert!(
            group
                .aggregate
                .sql
                .contains("INNER JOIN kb.dim_type AS dt ON dt.id = a.ship_type_id")
        );
        assert!(
            group
                .aggregate
                .sql
                .contains("toUInt64(dt.group_id) = {p0:UInt64}")
        );

        let system = stats_queries(StatsScope::System(30000142));
        assert!(system.aggregate.sql.contains("count() AS ships_destroyed"));
        assert!(!system.aggregate.sql.contains("JOIN kb.attackers"));
        assert!(
            system.top.sql.contains(
                "ORDER BY coalesce(k.value_total, 0.0) DESC, k.killmail_id DESC LIMIT 10"
            )
        );
    }

    #[test]
    fn socket_count_query_binds_all_filters_and_role_conflicts() {
        let mut dims = Dims::default();
        dims.systems.insert(30000142, (1, 10000002, "Jita".into()));
        dims.security.insert(30000142, 0.85);
        let filter = SocketCountFilter {
            victim_character: &[90],
            victim_corporation: &[],
            victim_alliance: &[],
            attacker_generic: &[80],
            attacker_corporation: &[81],
            attacker_alliance: &[82],
            ship_type: &[587],
            ship_group: &[25],
            system: &[],
            region: &[],
            spaces: &["high"],
            min_value: Some(1.0),
            max_value: Some(1000.0),
            min_attackers: Some(1),
            max_attackers: Some(5),
            solo: Some(true),
            from: Some(1_700_000_000),
            dims: &dims,
        };
        let query = socket_count_query(&filter);
        assert!(query.sql.contains("LEFT JOIN"));
        assert!(query.sql.contains("a.killmail_id = k.killmail_id"));
        assert!(query.sql.contains("a.killmail_time = k.killmail_time"));
        assert!(query.sql.contains("a.generic_match = 1"));
        assert!(query.sql.contains("a.corporation_match = 1"));
        assert!(query.sql.contains("a.alliance_match = 1"));
        assert!(query.sql.contains("k.victim_character_id IN {"));
        assert!(query.sql.contains("k.victim_ship_type_id"));
        assert!(query.sql.contains("k.solo = {"));
        assert!(query.sql.contains("SETTINGS join_use_nulls = 0"));
        assert!(!query.sql.contains("['90']"));
        assert!(!query.sql.contains("80)"));
    }

    #[test]
    fn recent_activity_and_history_queries_are_bounded() {
        let activity = recent_activity_query(1_700_000_000, 1_700_604_800);
        assert_eq!(activity.sql.matches("SELECT DISTINCT").count(), 12);
        assert_eq!(activity.sql.matches("UNION ALL").count(), 11);
        assert!(activity.sql.contains("INNER JOIN kb.kills AS k"));
        assert!(
            activity
                .sql
                .contains("a.killmail_id = k.killmail_id AND a.killmail_time = k.killmail_time")
        );
        assert!(
            activity
                .sql
                .contains("INNER JOIN kb.dim_type AS dt ON dt.id = a.ship_type_id")
        );
        assert_eq!(param_names(&activity), vec!["p0", "p1"]);

        let history = history_counts_query(Some(1_700_000_000), Some(1_700_604_800));
        assert!(history.sql.contains("toStartOfDay(k.killmail_time, 'UTC')"));
        assert!(history.sql.contains("GROUP BY day ORDER BY day DESC"));
        assert_eq!(param_names(&history), vec!["p0", "p1"]);
        let all = history_counts_query(None, None);
        assert!(!all.sql.contains("WHERE"));
        assert!(all.params.is_empty());
    }

    #[test]
    fn quoted_clickhouse_u64_fields_are_parsed() {
        let row = serde_json::json!({"total": "42"});
        assert_eq!(field_u64(&row, "total").unwrap(), 42);
        assert_eq!(
            field_f64(&serde_json::json!({"value": "1.5"}), "value").unwrap(),
            1.5
        );
        assert_eq!(
            field_f64(&serde_json::json!({"value": null}), "value").unwrap(),
            0.0
        );
    }
}

#[cfg(test)]
impl SqlValue {
    fn serialize_for_test(&self) -> String {
        match self {
            SqlValue::U32(value) => value.to_string(),
            SqlValue::U64(value) => value.to_string(),
            SqlValue::String(value) => value.clone(),
            SqlValue::F64(value) => value.to_string(),
            SqlValue::U32Array(value) => format!("{value:?}"),
            SqlValue::U64Array(value) => format!("{value:?}"),
        }
    }
}
