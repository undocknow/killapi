use crate::compiler::{
    CompiledQuery, compile_killmail, compile_killmails, compile_stats, compile_status, compile_top,
};
use async_graphql::{
    EmptyMutation, Enum, Error, InputObject, InputValueError, InputValueResult, Number, Object,
    Result, Scalar, ScalarType, Schema, SimpleObject, Subscription, Value,
};
use clickhouse::Client;
use kb_core::ids::Hash20;
use kb_core::store::{EventKind, Record, StoreView};
use kb_core::time::{parse_esi_time, rfc3339};
use serde::{Deserialize, Deserializer};
use serde_json::Value as JsonValue;
use std::{sync::Arc, time::Duration};
use tokio::sync::OnceCell;

pub type GraphqlSchema = Schema<QueryRoot, EmptyMutation, SubscriptionRoot>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DateTime(pub u32);

#[Scalar(
    name = "DateTime",
    specified_by_url = "https://datatracker.ietf.org/doc/html/rfc3339"
)]
impl ScalarType for DateTime {
    fn parse(value: Value) -> InputValueResult<Self> {
        match &value {
            Value::String(value) => parse_esi_time(value)
                .map(Self)
                .ok_or_else(|| InputValueError::custom("DateTime must be YYYY-MM-DDTHH:MM:SSZ")),
            _ => Err(InputValueError::expected_type(value)),
        }
    }

    fn to_value(&self) -> Value {
        Value::String(rfc3339(self.0))
    }
}

/// GraphQL Long carries i64 so signed ESI values (negative victim
/// damage_taken) survive the scalar unchanged. Identifiers and counters
/// remain nonnegative in practice.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Long(pub i64);

#[Scalar(name = "Long")]
impl ScalarType for Long {
    fn parse(value: Value) -> InputValueResult<Self> {
        match &value {
            Value::Number(value) => value
                .as_i64()
                .map(Self)
                .ok_or_else(|| InputValueError::custom("Long must be a 64-bit signed integer")),
            Value::String(value) => value
                .parse::<i64>()
                .map(Self)
                .map_err(|_| InputValueError::custom("Long must be a 64-bit signed integer")),
            _ => Err(InputValueError::expected_type(value)),
        }
    }

    fn to_value(&self) -> Value {
        Value::Number(Number::from(self.0))
    }
}

#[derive(Clone, Copy, Debug, Enum, Eq, PartialEq)]
pub enum Order {
    Desc,
    Asc,
}

#[derive(Clone, Copy, Debug, Enum, Eq, PartialEq)]
pub enum Role {
    Any,
    Victim,
    Attacker,
}

#[derive(Clone, Debug, InputObject)]
#[graphql(rename_fields = "camelCase")]
pub struct TimeRange {
    pub from: DateTime,
    pub to: DateTime,
}

#[derive(Clone, Debug, Default, InputObject)]
#[graphql(rename_fields = "camelCase")]
pub struct EntityFilter {
    pub character: Option<Vec<Long>>,
    pub corporation: Option<Vec<Long>>,
    pub alliance: Option<Vec<Long>>,
    pub faction: Option<Vec<i32>>,
    pub ship_type: Option<Vec<i32>>,
    pub weapon_type: Option<Vec<i32>>,
}

#[derive(Clone, Debug, Default, InputObject)]
#[graphql(rename_fields = "camelCase")]
pub struct KillmailFilter {
    pub time: Option<TimeRange>,
    pub victim: Option<EntityFilter>,
    pub attacker: Option<EntityFilter>,
    pub involved: Option<EntityFilter>,
    pub system: Option<Vec<i32>>,
    pub constellation: Option<Vec<i32>>,
    pub region: Option<Vec<i32>>,
    pub ship_type: Option<Vec<i32>>,
    pub ship_group: Option<Vec<i32>>,
    pub ship_category: Option<Vec<i32>>,
    pub war: Option<i32>,
    pub solo: Option<bool>,
    pub npc_only: Option<bool>,
    pub min_attackers: Option<i32>,
    pub max_attackers: Option<i32>,
}

#[derive(Clone, Copy, Debug, Enum, Eq, PartialEq)]
pub enum StatDimension {
    Day,
    Week,
    Month,
    Year,
    System,
    Constellation,
    Region,
    VictimCharacter,
    VictimCorporation,
    VictimAlliance,
    VictimShipType,
    VictimShipGroup,
    VictimShipCategory,
    AttackerCharacter,
    AttackerCorporation,
    AttackerAlliance,
    AttackerShipType,
    AttackerWeaponType,
}

#[derive(Clone, Copy, Debug, Enum, Eq, PartialEq)]
pub enum StatMetric {
    Kills,
    DamageTaken,
    AttackersAvg,
    AttackersMax,
    SoloKills,
    NpcKills,
    UniqueVictimCharacters,
    UniqueAttackerCharacters,
    DamageDone,
}

#[derive(Clone, Debug, SimpleObject)]
#[graphql(rename_fields = "camelCase")]
pub struct Victim {
    pub character_id: Option<Long>,
    pub corporation_id: Option<Long>,
    pub alliance_id: Option<Long>,
    pub faction_id: Option<i32>,
    pub ship_type_id: i32,
    pub ship_group_id: Option<i32>,
    pub ship_category_id: Option<i32>,
    pub damage_taken: Long,
}

#[derive(Clone, Debug, SimpleObject)]
#[graphql(rename_fields = "camelCase")]
pub struct Attacker {
    pub character_id: Option<Long>,
    pub corporation_id: Option<Long>,
    pub alliance_id: Option<Long>,
    pub faction_id: Option<i32>,
    pub ship_type_id: Option<i32>,
    pub weapon_type_id: Option<i32>,
    pub damage_done: Option<Long>,
    pub final_blow: bool,
    pub security_status: Option<f64>,
}

#[derive(Clone, Debug, SimpleObject)]
#[graphql(rename_fields = "camelCase")]
pub struct StatRow {
    pub keys: Vec<String>,
    pub values: Vec<f64>,
}

#[derive(Clone, Debug, SimpleObject)]
#[graphql(rename_fields = "camelCase")]
pub struct TopRow {
    pub id: Long,
    pub name: Option<String>,
    pub kills: Long,
    pub value: f64,
}

#[derive(Clone, Debug, SimpleObject)]
#[graphql(rename_fields = "camelCase")]
pub struct OlapStatus {
    pub lag_events: Long,
    pub kills: Long,
    pub extractor_version: i32,
}

fn clickhouse_i64<'de, D>(deserializer: D) -> std::result::Result<i64, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Integer {
        Signed(i64),
        Unsigned(u64),
        String(String),
    }
    match Integer::deserialize(deserializer)? {
        Integer::Signed(value) => Ok(value),
        Integer::Unsigned(value) => i64::try_from(value).map_err(serde::de::Error::custom),
        Integer::String(value) => value.parse().map_err(serde::de::Error::custom),
    }
}

#[derive(Clone, Debug, Deserialize)]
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
    #[serde(deserialize_with = "clickhouse_i64")]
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
}

#[derive(Clone)]
pub struct Killmail {
    pub row: KillRow,
    store: Arc<dyn StoreView>,
    record: Arc<OnceCell<Option<Record>>>,
    record_hash: Option<Hash20>,
}

#[derive(Clone, Debug, SimpleObject)]
#[graphql(rename_fields = "camelCase")]
pub struct SubscriptionKillmail {
    pub id: i32,
    pub hash: String,
    pub time: DateTime,
    pub system_id: Option<i32>,
    pub raw: String,
}

#[derive(Clone, Deserialize)]
struct RawSubscriptionKillmail {
    killmail_time: Option<String>,
    solar_system_id: Option<u32>,
}

fn subscription_killmail(record: Record) -> Result<SubscriptionKillmail> {
    let raw: RawSubscriptionKillmail =
        serde_json::from_slice(&record.body).map_err(|error| Error::new(error.to_string()))?;
    let time = raw
        .killmail_time
        .as_deref()
        .and_then(parse_esi_time)
        .unwrap_or(record.ingested_at);
    Ok(SubscriptionKillmail {
        id: graph_int(record.id.0, "killmail id")?,
        hash: record.hash.to_hex(),
        time: DateTime(time),
        system_id: raw.solar_system_id.map(|id| id as i32),
        raw: String::from_utf8(record.body.to_vec())
            .map_err(|error| Error::new(error.to_string()))?,
    })
}

#[derive(Clone)]
pub struct SubscriptionRoot {
    store: Arc<dyn StoreView>,
}

impl SubscriptionRoot {
    pub fn new(store: Arc<dyn StoreView>) -> Self {
        Self { store }
    }
}

#[Subscription]
impl SubscriptionRoot {
    async fn killmail(
        &self,
        after: Option<Long>,
    ) -> Result<impl futures_util::Stream<Item = Result<SubscriptionKillmail>>> {
        let store = self.store.clone();
        let mut cursor = after.map_or(Ok(0_u64), |value| {
            u64::try_from(value.0).map_err(|_| Error::new("after must be a nonnegative integer"))
        })?;
        Ok(async_stream::stream! {
            loop {
                let events = store
                    .events_after(cursor, 256)
                    .await
                    .map_err(|error| Error::new(error.to_string()))?;
                if events.is_empty() {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    continue;
                }
                for event in events {
                    cursor = event.seq;
                    if event.kind != EventKind::Record {
                        continue;
                    }
                    if let Some(record) = store
                        .get(event.id)
                        .await
                        .map_err(|error| Error::new(error.to_string()))?
                    {
                        yield subscription_killmail(record);
                    }
                }
            }
        })
    }
}

impl Killmail {
    fn new(row: KillRow, store: Arc<dyn StoreView>) -> Self {
        Self {
            row,
            store,
            record: Arc::new(OnceCell::new()),
            record_hash: None,
        }
    }

    fn with_record(row: KillRow, store: Arc<dyn StoreView>, record: Option<Record>) -> Self {
        let mut item = Self::new(row, store);
        item.record_hash = record.as_ref().map(|record| record.hash);
        item.record.set(record).expect("new killmail record cache");
        item
    }

    async fn store_record(&self) -> Result<Option<Record>> {
        self.record
            .get_or_try_init(|| async {
                self.store
                    .get(self.row.killmail_id)
                    .await
                    .map_err(|error| Error::new(error.to_string()))
            })
            .await
            .cloned()
    }
}

impl std::fmt::Debug for Killmail {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Killmail")
            .field("row", &self.row)
            .finish()
    }
}

#[Object(rename_fields = "camelCase")]
impl Killmail {
    async fn id(&self) -> Result<i32> {
        i32::try_from(self.row.killmail_id)
            .map_err(|_| Error::new("killmail id exceeds GraphQL Int"))
    }

    async fn hash(&self) -> Result<String> {
        if let Some(hash) = self.record_hash {
            return Ok(hash.to_hex());
        }
        self.store_record()
            .await?
            .map(|record| record.hash.to_hex())
            .ok_or_else(|| Error::new("killmail body is not present in the store"))
    }

    async fn time(&self) -> DateTime {
        DateTime(self.row.killmail_time)
    }

    async fn system_id(&self) -> Result<i32> {
        graph_int(self.row.solar_system_id, "system id")
    }

    async fn constellation_id(&self) -> Result<i32> {
        graph_int(self.row.constellation_id, "constellation id")
    }

    async fn region_id(&self) -> Result<i32> {
        graph_int(self.row.region_id, "region id")
    }

    async fn victim(&self) -> Victim {
        Victim {
            character_id: nonzero_long(self.row.victim_character_id),
            corporation_id: nonzero_long(self.row.victim_corporation_id),
            alliance_id: nonzero_long(self.row.victim_alliance_id),
            faction_id: nonzero_int(self.row.victim_faction_id),
            ship_type_id: self.row.victim_ship_type_id as i32,
            ship_group_id: nonzero_int(self.row.victim_ship_group_id),
            ship_category_id: nonzero_int(self.row.victim_ship_category_id),
            damage_taken: Long(self.row.damage_taken),
        }
    }

    async fn final_blow(&self) -> Option<Attacker> {
        let row = &self.row;
        if row.fb_character_id == 0
            && row.fb_corporation_id == 0
            && row.fb_alliance_id == 0
            && row.fb_faction_id == 0
            && row.fb_ship_type_id == 0
            && row.fb_weapon_type_id == 0
        {
            return None;
        }
        Some(Attacker {
            character_id: nonzero_long(row.fb_character_id),
            corporation_id: nonzero_long(row.fb_corporation_id),
            alliance_id: nonzero_long(row.fb_alliance_id),
            faction_id: nonzero_int(row.fb_faction_id),
            ship_type_id: nonzero_int(row.fb_ship_type_id),
            weapon_type_id: nonzero_int(row.fb_weapon_type_id),
            damage_done: None,
            final_blow: true,
            security_status: None,
        })
    }

    async fn attackers_count(&self) -> i32 {
        i32::from(self.row.attackers_count)
    }

    async fn raw(&self) -> Result<Option<String>> {
        let Some(record) = self.store_record().await? else {
            return Ok(None);
        };
        String::from_utf8(record.body.to_vec())
            .map(Some)
            .map_err(|error| Error::new(format!("killmail body is not UTF-8: {error}")))
    }
}

#[derive(Clone, Debug, SimpleObject)]
#[graphql(rename_fields = "camelCase")]
pub struct KillmailPage {
    pub items: Vec<Killmail>,
    pub next: Option<i32>,
}

#[derive(Clone)]
pub struct QueryRoot {
    pub client: Client,
    pub store: Arc<dyn StoreView>,
    pub max_window_days: u64,
}

impl QueryRoot {
    pub fn new(client: Client, store: Arc<dyn StoreView>, max_window_days: u64) -> Self {
        Self {
            client,
            store,
            max_window_days,
        }
    }

    async fn rows(&self, query: CompiledQuery) -> Result<Vec<JsonValue>> {
        fetch_json(&self.client, &query).await
    }
}

#[Object(name = "Query", rename_fields = "camelCase")]
impl QueryRoot {
    async fn killmail(&self, id: i32) -> Result<Option<Killmail>> {
        let query = compile_killmail(id)?;
        let mut rows = self.rows(query).await?;
        let Some(row) = rows.pop() else {
            return Ok(None);
        };
        let row = serde_json::from_value(row).map_err(json_error)?;
        Ok(Some(Killmail::new(row, self.store.clone())))
    }

    async fn killmails(
        &self,
        filter: Option<KillmailFilter>,
        #[graphql(default_with = "Some(50)")] first: Option<i32>,
        after: Option<i32>,
        #[graphql(default_with = "Some(Order::Desc)")] order: Option<Order>,
    ) -> Result<KillmailPage> {
        let first = first.unwrap_or(50);
        let order = order.unwrap_or(Order::Desc);
        let query = compile_killmails(filter.as_ref(), first, after, order, self.max_window_days)?;
        let rows = self.rows(query).await?;
        let ids = rows
            .iter()
            .map(|row| {
                row.get("killmail_id")
                    .and_then(JsonValue::as_u64)
                    .and_then(|id| u32::try_from(id).ok())
                    .ok_or_else(|| Error::new("ClickHouse returned an invalid killmail_id"))
            })
            .collect::<Result<Vec<_>>>()?;
        let records = self
            .store
            .get_many(&ids)
            .await
            .map_err(|error| Error::new(error.to_string()))?;
        let mut items = rows
            .into_iter()
            .zip(records)
            .map(|(row, record)| {
                serde_json::from_value(row)
                    .map(|row| Killmail::with_record(row, self.store.clone(), record))
            })
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(json_error)?;
        let has_more = items.len() > first as usize;
        items.truncate(first as usize);
        let next = if has_more {
            items.last().map(|item| item.row.killmail_id as i32)
        } else {
            None
        };
        Ok(KillmailPage { items, next })
    }

    async fn stats(
        &self,
        filter: KillmailFilter,
        group_by: Vec<StatDimension>,
        metrics: Vec<StatMetric>,
        #[graphql(default_with = "Some(100)")] first: Option<i32>,
    ) -> Result<Vec<StatRow>> {
        let query = compile_stats(
            &filter,
            &group_by,
            &metrics,
            first.unwrap_or(100),
            self.max_window_days,
        )?;
        let rows = self.rows(query).await?;
        rows.into_iter()
            .map(|row| {
                let mut keys = Vec::with_capacity(group_by.len());
                for index in 0..group_by.len() {
                    let key = row
                        .get(format!("key{index}"))
                        .and_then(JsonValue::as_str)
                        .ok_or_else(|| Error::new("ClickHouse returned a non-string stats key"))?;
                    keys.push(key.to_owned());
                }
                let mut values = Vec::with_capacity(metrics.len());
                for index in 0..metrics.len() {
                    values.push(json_f64(row.get(format!("value{index}")))?);
                }
                Ok(StatRow { keys, values })
            })
            .collect()
    }

    async fn top(
        &self,
        filter: KillmailFilter,
        entity: StatDimension,
        #[graphql(default_with = "Some(Role::Attacker)")] role: Option<Role>,
        #[graphql(default_with = "Some(25)")] first: Option<i32>,
    ) -> Result<Vec<TopRow>> {
        let query = compile_top(
            &filter,
            entity,
            role.unwrap_or(Role::Attacker),
            first.unwrap_or(25),
            self.max_window_days,
        )?;
        let rows = self.rows(query).await?;
        rows.into_iter()
            .map(|row| {
                Ok(TopRow {
                    id: Long(json_i64(row.get("id"))?),
                    name: row
                        .get("name")
                        .and_then(JsonValue::as_str)
                        .map(str::to_owned),
                    kills: Long(json_i64(row.get("kills"))?),
                    value: json_f64(row.get("value"))?,
                })
            })
            .collect()
    }

    async fn olap_status(&self) -> Result<OlapStatus> {
        let rows = self.rows(compile_status()).await?;
        let row = rows
            .first()
            .ok_or_else(|| Error::new("ClickHouse returned no status row"))?;
        let cursor = json_u64(row.get("cursor"))?;
        let high_seq = self
            .store
            .high_seq()
            .await
            .map_err(|error| Error::new(error.to_string()))?;
        Ok(OlapStatus {
            lag_events: Long(high_seq.saturating_sub(cursor) as i64),
            kills: Long(json_i64(row.get("kills"))?),
            extractor_version: json_u64(row.get("extractor_version"))? as i32,
        })
    }
}

pub fn build_schema(
    client: Client,
    store: Arc<dyn StoreView>,
    max_window_days: u64,
) -> GraphqlSchema {
    Schema::build(
        QueryRoot::new(client, store.clone(), max_window_days),
        EmptyMutation,
        SubscriptionRoot::new(store),
    )
    .limit_depth(20)
    .limit_complexity(1_000)
    .extension(AliasLimit)
    .finish()
}

fn graph_int(value: u32, field: &str) -> Result<i32> {
    i32::try_from(value).map_err(|_| Error::new(format!("{field} exceeds GraphQL Int")))
}

fn nonzero_long(value: u64) -> Option<Long> {
    (value != 0).then_some(Long(value as i64))
}

fn nonzero_int(value: u32) -> Option<i32> {
    (value != 0).then_some(value as i32)
}

fn json_error(error: serde_json::Error) -> Error {
    Error::new(format!("invalid ClickHouse response: {error}"))
}

fn json_i64(value: Option<&JsonValue>) -> Result<i64> {
    let Some(value) = value else {
        return Ok(0);
    };
    value
        .as_i64()
        .or_else(|| value.as_u64().and_then(|value| i64::try_from(value).ok()))
        .or_else(|| value.as_str().and_then(|value| value.parse::<i64>().ok()))
        .ok_or_else(|| {
            Error::new(format!(
                "ClickHouse returned invalid signed integer: {value}"
            ))
        })
}

fn json_u64(value: Option<&JsonValue>) -> Result<u64> {
    match value {
        Some(JsonValue::Number(value)) => value
            .as_u64()
            .ok_or_else(|| Error::new("ClickHouse returned an invalid UInt64")),
        Some(JsonValue::String(value)) => value
            .parse()
            .map_err(|_| Error::new("ClickHouse returned an invalid UInt64")),
        Some(JsonValue::Null) => Ok(0),
        _ => Err(Error::new("ClickHouse returned an invalid UInt64")),
    }
}

fn json_f64(value: Option<&JsonValue>) -> Result<f64> {
    match value {
        Some(JsonValue::Number(value)) => value
            .as_f64()
            .ok_or_else(|| Error::new("ClickHouse returned an invalid Float64")),
        Some(JsonValue::String(value)) => value
            .parse()
            .map_err(|_| Error::new("ClickHouse returned an invalid Float64")),
        Some(JsonValue::Null) => Ok(0.0),
        _ => Err(Error::new("ClickHouse returned an invalid Float64")),
    }
}

pub async fn fetch_json(client: &Client, query: &CompiledQuery) -> Result<Vec<JsonValue>> {
    let mut request = client.query(&query.sql);
    for param in &query.params {
        request = request.param(&param.name, &param.value);
    }
    let mut cursor = request
        .fetch_bytes("JSONEachRow")
        .map_err(|error| Error::new(error.to_string()))?;
    let body = cursor
        .collect()
        .await
        .map_err(|error| Error::new(error.to_string()))?;
    let mut rows = Vec::new();
    for line in body.split(|byte| *byte == b'\n') {
        if line.is_empty() {
            continue;
        }
        rows.push(serde_json::from_slice(line).map_err(json_error)?);
    }
    Ok(rows)
}

struct AliasLimit;

impl async_graphql::extensions::ExtensionFactory for AliasLimit {
    fn create(&self) -> Arc<dyn async_graphql::extensions::Extension> {
        Arc::new(Self)
    }
}

#[async_trait::async_trait]
impl async_graphql::extensions::Extension for AliasLimit {
    async fn parse_query(
        &self,
        ctx: &async_graphql::extensions::ExtensionContext<'_>,
        query: &str,
        variables: &async_graphql::Variables,
        next: async_graphql::extensions::NextParseQuery<'_>,
    ) -> async_graphql::ServerResult<async_graphql::parser::types::ExecutableDocument> {
        let document = next.run(ctx, query, variables).await?;
        let mut aliases = 0;
        for (_, operation) in document.operations.iter() {
            aliases += count_aliases(&operation.node.selection_set.node);
        }
        for fragment in document.fragments.values() {
            aliases += count_aliases(&fragment.node.selection_set.node);
        }
        if aliases > 20 {
            return Err(async_graphql::ServerError::new(
                "query exceeds 20 aliases",
                None,
            ));
        }
        Ok(document)
    }
}

fn count_aliases(selection_set: &async_graphql::parser::types::SelectionSet) -> usize {
    selection_set
        .items
        .iter()
        .map(|selection| match &selection.node {
            async_graphql::parser::types::Selection::Field(field) => {
                usize::from(field.node.alias.is_some())
                    + count_aliases(&field.node.selection_set.node)
            }
            async_graphql::parser::types::Selection::FragmentSpread(_) => 0,
            async_graphql::parser::types::Selection::InlineFragment(fragment) => {
                count_aliases(&fragment.node.selection_set.node)
            }
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;
    use kb_core::store::{Event, FormatInfo, Record, RemoteState, StoreError};

    #[derive(Clone)]
    struct SubscriptionStore {
        record: Record,
    }

    #[async_trait::async_trait]
    impl StoreView for SubscriptionStore {
        async fn has(&self, _id: u32) -> std::result::Result<bool, StoreError> {
            Ok(true)
        }
        async fn get(&self, _id: u32) -> std::result::Result<Option<Record>, StoreError> {
            Ok(Some(self.record.clone()))
        }
        async fn events_after(
            &self,
            seq: u64,
            _limit: usize,
        ) -> std::result::Result<Vec<Event>, StoreError> {
            Ok(if seq == 0 {
                vec![Event {
                    seq: 1,
                    kind: EventKind::Record,
                    fmt: 1,
                    id: 1001,
                    aux: 0,
                    hash: self.record.hash,
                    ingested_at: self.record.ingested_at,
                }]
            } else {
                Vec::new()
            })
        }
        async fn high_seq(&self) -> std::result::Result<u64, StoreError> {
            Ok(1)
        }
        async fn status(&self) -> std::result::Result<RemoteState, StoreError> {
            Ok(RemoteState::default())
        }
        async fn format(&self, _id: u16) -> std::result::Result<Option<FormatInfo>, StoreError> {
            Ok(None)
        }
        async fn iter_pack(&self, _pack_no: u32) -> std::result::Result<Vec<Record>, StoreError> {
            Ok(Vec::new())
        }
        async fn iter_unsealed(&self) -> std::result::Result<Vec<Record>, StoreError> {
            Ok(Vec::new())
        }
    }

    struct EmptyStore;

    #[async_trait::async_trait]
    impl StoreView for EmptyStore {
        async fn has(&self, _id: u32) -> std::result::Result<bool, StoreError> {
            Ok(false)
        }
        async fn get(&self, _id: u32) -> std::result::Result<Option<Record>, StoreError> {
            Ok(None)
        }
        async fn events_after(
            &self,
            _seq: u64,
            _limit: usize,
        ) -> std::result::Result<Vec<Event>, StoreError> {
            Ok(Vec::new())
        }
        async fn high_seq(&self) -> std::result::Result<u64, StoreError> {
            Ok(0)
        }
        async fn status(&self) -> std::result::Result<RemoteState, StoreError> {
            Ok(RemoteState::default())
        }
        async fn format(&self, _id: u16) -> std::result::Result<Option<FormatInfo>, StoreError> {
            Ok(None)
        }
        async fn iter_pack(&self, _pack_no: u32) -> std::result::Result<Vec<Record>, StoreError> {
            Ok(Vec::new())
        }
        async fn iter_unsealed(&self) -> std::result::Result<Vec<Record>, StoreError> {
            Ok(Vec::new())
        }
    }

    fn test_schema() -> GraphqlSchema {
        build_schema(Client::default(), Arc::new(EmptyStore), 366)
    }

    #[test]
    fn negative_damage_taken_decodes_from_clickhouse_json() {
        let row: KillRow = serde_json::from_value(serde_json::json!({
            "killmail_id": 42,
            "killmail_time": 0,
            "solar_system_id": 30000142,
            "constellation_id": 0,
            "region_id": 0,
            "war_id": 0,
            "victim_character_id": 0,
            "victim_corporation_id": 0,
            "victim_alliance_id": 0,
            "victim_faction_id": 0,
            "victim_ship_type_id": 587,
            "victim_ship_group_id": 0,
            "victim_ship_category_id": 0,
            "damage_taken": "-12469",
            "attackers_count": 1,
            "npc_only": 0,
            "solo": 0,
            "fb_character_id": 0,
            "fb_corporation_id": 0,
            "fb_alliance_id": 0,
            "fb_faction_id": 0,
            "fb_ship_type_id": 0,
            "fb_weapon_type_id": 0
        }))
        .unwrap();
        assert_eq!(row.damage_taken, -12469);
        let killmail = Killmail::new(row, Arc::new(EmptyStore));
        assert_eq!(killmail.row.damage_taken, -12469);
    }

    #[test]
    fn scalars_use_stable_utc_and_u64_json_numbers() {
        let date = DateTime::parse(Value::String("2024-01-01T00:00:00Z".into())).unwrap();
        assert_eq!(
            date.to_value(),
            Value::String("2024-01-01T00:00:00Z".into())
        );
        assert!(DateTime::parse(Value::String("2024-01-01".into())).is_err());
        assert_eq!(
            Long::parse(Value::String("9007199254740993".into()))
                .unwrap()
                .0,
            9_007_199_254_740_993
        );
        assert_eq!(
            Long(9_007_199_254_740_993)
                .to_value()
                .into_json()
                .unwrap()
                .as_i64(),
            Some(9_007_199_254_740_993)
        );
    }

    #[tokio::test]
    async fn subscription_streams_raw_store_records() {
        let record = Record::new(
            1001,
            kb_core::ids::Hash20::from_hex("0123456789abcdef0123456789abcdef01234567").unwrap(),
            1,
            serde_json::to_vec(&serde_json::json!({
                "killmail_id": 1001,
                "killmail_time": "2024-01-01T00:00:00Z",
                "solar_system_id": 30000142,
                "victim": {"ship_type_id": 587, "damage_taken": 1000},
                "attackers": []
            }))
            .unwrap(),
        );
        let schema = build_schema(
            Client::default(),
            Arc::new(SubscriptionStore { record }),
            366,
        );
        assert!(schema.sdl().contains("type Subscription"));
        let mut stream = schema
            .execute_stream("subscription { killmail(after: 0) { id hash time systemId raw } }");
        let response = stream.next().await.expect("one subscription event");
        assert!(response.errors.is_empty(), "{:?}", response.errors);
        let data = serde_json::to_string(&response.data).unwrap();
        assert!(data.contains("1001"), "{data}");
        assert!(data.contains("2024-01-01T00:00:00Z"), "{data}");
    }

    #[tokio::test]
    async fn schema_exposes_introspection_and_rejects_limits() {
        let schema = test_schema();
        let introspection = schema.execute("{ __schema { queryType { name } } }").await;
        assert!(
            introspection.errors.is_empty(),
            "{:?}",
            introspection.errors
        );
        assert!(schema.sdl().contains("scalar DateTime"));
        assert!(schema.sdl().contains("scalar Long"));
        assert!(schema.sdl().contains("input KillmailFilter"));
        assert!(schema.sdl().contains("order: Order = DESC"));

        let window = r#"query { stats(filter: {time: {from: "2024-01-01T00:00:00Z", to: "2025-02-05T00:00:00Z"}}, groupBy: [DAY], metrics: [KILLS]) { keys values } }"#;
        assert!(!schema.execute(window).await.errors.is_empty());
        let first = "{ killmails(first: 5000) { items { id } next } }";
        assert!(!schema.execute(first).await.errors.is_empty());
        let nested = "ofType { ".repeat(13);
        let closing = " }".repeat(13);
        let depth =
            format!("{{ __schema {{ types {{ fields {{ type {{ {nested}name{closing} }} }} }} }}");

        assert!(!schema.execute(depth).await.errors.is_empty());
        let aliases = (0..21)
            .map(|index| format!("a{index}: olapStatus {{ kills }}"))
            .collect::<Vec<_>>()
            .join(" ");
        assert!(
            !schema
                .execute(format!("{{ {aliases} }}"))
                .await
                .errors
                .is_empty()
        );
    }
}
