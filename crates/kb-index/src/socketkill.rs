use crate::{
    compat::{count, scan},
    evekill,
    search::{Role, SearchParams},
    server::AppState,
};
use axum::{
    Json, Router,
    extract::{Path, Query, Request, State},
    response::{IntoResponse, Response},
    routing::get,
};
use kb_core::{
    compat::{CompatRecord, format_isk, rfc3339_millis, slot_name},
    http::ApiError,
    ids::KillId,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::{
    collections::BTreeMap,
    str::FromStr,
    time::{SystemTime, UNIX_EPOCH},
};

const PAGE_SIZE: usize = 50;
const TOP10_LIMIT: usize = 100_000;
const HOUR: u32 = 3_600;
const MONTH: u32 = 30 * 86_400;

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/search", get(search))
        .route("/api/filter-source", get(filter_source))
        .route("/api/top10", get(top10))
        .route("/api/entity/{kind}/{id}", get(entity))
        .route("/api/kill/{id}", get(kill))
        .route("/kill/{id}", get(kill))
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SearchQuery {
    q: Option<String>,
    r#type: Option<String>,
    limit: Option<usize>,
    ship_group: Option<String>,
    ship_type: Option<String>,
    system: Option<String>,
    region: Option<String>,
    space: Option<String>,
    victim: Option<String>,
    victim_corp: Option<String>,
    victim_alliance: Option<String>,
    attacker: Option<String>,
    attacker_corp: Option<String>,
    attacker_alliance: Option<String>,
    value: Option<f64>,
    min_value: Option<f64>,
    max_value: Option<f64>,
    min_attackers: Option<usize>,
    max_attackers: Option<usize>,
    solo: Option<bool>,
    page: Option<usize>,
    window: Option<String>,
}

async fn search(
    State(state): State<AppState>,
    Query(query): Query<SearchQuery>,
    request: Request,
) -> Result<Response, ApiError> {
    if query.q.is_some() {
        return evekill::universal_search(
            State(state),
            Query(evekill::SearchQuery {
                q: query.q,
                r#type: query.r#type,
                limit: query.limit,
            }),
            request,
        )
        .await;
    }
    Ok(Json(socket_search(&state, query).await?).into_response())
}

fn ids(value: Option<&str>, name: &str) -> Result<Vec<u64>, ApiError> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    if value.is_empty() {
        return Err(ApiError::bad_request(format!("{name} must not be empty")));
    }
    value
        .split(',')
        .map(|id| {
            if id.is_empty() || !id.bytes().all(|b| b.is_ascii_digit()) {
                return Err(ApiError::bad_request(format!("invalid {name} id {id:?}")));
            }
            id.parse::<u64>()
                .map_err(|_| ApiError::bad_request(format!("invalid {name} id {id:?}")))
        })
        .collect()
}

fn duration(value: Option<&str>) -> Result<Option<u32>, ApiError> {
    let Some(value) = value else { return Ok(None) };
    let split = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    let (number, unit) = value.split_at(split);
    let amount = number
        .parse::<u64>()
        .ok()
        .filter(|n| *n > 0)
        .ok_or_else(|| ApiError::bad_request("window must be a positive duration"))?;
    let seconds = match unit {
        "h" => amount.checked_mul(u64::from(HOUR)),
        "d" => amount.checked_mul(86_400),
        "w" => amount.checked_mul(7 * 86_400),
        _ => None,
    }
    .and_then(|seconds| u32::try_from(seconds).ok())
    .ok_or_else(|| ApiError::bad_request("window must use h, d, or w and fit in u32 seconds"))?;
    Ok(Some(seconds))
}

fn now() -> u32 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .min(u64::from(u32::MAX)) as u32
}

fn valid_number(value: Option<f64>, name: &str) -> Result<Option<f64>, ApiError> {
    value
        .map(|value| {
            if value.is_finite() && value >= 0.0 {
                Ok(value)
            } else {
                Err(ApiError::bad_request(format!(
                    "{name} must be a finite non-negative number"
                )))
            }
        })
        .transpose()
}

fn space_filter(value: Option<&str>) -> Result<Vec<&'static str>, ApiError> {
    value
        .map(|value| {
            value
                .split(',')
                .map(|space| match space {
                    "high" => Ok("high"),
                    "low" => Ok("low"),
                    "null" => Ok("null"),
                    "wh" => Ok("wh"),
                    "abyssal" => Ok("abyssal"),
                    "pochven" => Ok("pochven"),
                    _ => Err(ApiError::bad_request(format!("invalid space {space:?}"))),
                })
                .collect()
        })
        .transpose()
        .map(Option::unwrap_or_default)
}

fn contains(haystack: &[u64], needle: Option<u64>) -> bool {
    haystack.is_empty() || needle.is_some_and(|id| haystack.contains(&id))
}

async fn socket_search(state: &AppState, query: SearchQuery) -> Result<Value, ApiError> {
    let page = query.page.unwrap_or(1);
    if page == 0 {
        return Err(ApiError::bad_request("page must be at least 1"));
    }
    let offset = (page - 1)
        .checked_mul(PAGE_SIZE)
        .ok_or_else(|| ApiError::bad_request("page is too large"))?;
    let min_value = valid_number(query.min_value.or(query.value), "minValue")?;
    let max_value = valid_number(query.max_value, "maxValue")?;
    if min_value.zip(max_value).is_some_and(|(min, max)| min > max) {
        return Err(ApiError::bad_request("minValue must not exceed maxValue"));
    }
    if query
        .min_attackers
        .zip(query.max_attackers)
        .is_some_and(|(min, max)| min > max)
    {
        return Err(ApiError::bad_request(
            "minAttackers must not exceed maxAttackers",
        ));
    }
    let victim = ids(query.victim.as_deref(), "victim")?;
    let victim_corp = ids(query.victim_corp.as_deref(), "victimCorp")?;
    let victim_alliance = ids(query.victim_alliance.as_deref(), "victimAlliance")?;
    let attacker = ids(query.attacker.as_deref(), "attacker")?;
    let attacker_corp = ids(query.attacker_corp.as_deref(), "attackerCorp")?;
    let attacker_alliance = ids(query.attacker_alliance.as_deref(), "attackerAlliance")?;
    let spaces = space_filter(query.space.as_deref())?;
    let mut params = SearchParams {
        character: victim.clone(),
        corporation: victim_corp.clone(),
        alliance: victim_alliance.clone(),
        ship_type: ids(query.ship_type.as_deref(), "shipType")?,
        ship_group: ids(query.ship_group.as_deref(), "shipGroup")?,
        system: ids(query.system.as_deref(), "system")?,
        region: ids(query.region.as_deref(), "region")?,
        role: Role::Victim,
        from: duration(query.window.as_deref())?.map(|window| now().saturating_sub(window)),
        limit: PAGE_SIZE,
        ..SearchParams::default()
    };
    if !victim.is_empty() && !attacker.is_empty() {
        params.character.clear();
    }
    let predicate = |record: &CompatRecord| {
        let e = &record.extracted;
        let any_attacker = |wanted: &[u64], kind: u8| {
            wanted.is_empty()
                || e.attackers.iter().any(|a| {
                    let id = match kind {
                        0 => a.character,
                        1 => a.corporation,
                        _ => a.alliance,
                    };
                    id.is_some_and(|id| wanted.contains(&id))
                })
        };
        let generic_attacker = attacker.is_empty()
            || e.attackers.iter().any(|a| {
                [a.character, a.corporation, a.alliance]
                    .into_iter()
                    .flatten()
                    .any(|id| attacker.contains(&id))
            });
        generic_attacker
            && any_attacker(&attacker_corp, 1)
            && any_attacker(&attacker_alliance, 2)
            && contains(&victim, e.victim.character)
            && contains(&victim_corp, e.victim.corporation)
            && contains(&victim_alliance, e.victim.alliance)
            && (spaces.is_empty() || spaces.contains(&record.space().socket_name()))
            && min_value.is_none_or(|min| record.zkb.total_value >= min)
            && max_value.is_none_or(|max| record.zkb.total_value <= max)
            && query
                .min_attackers
                .is_none_or(|min| record.zkb.attacker_count >= min)
            && query
                .max_attackers
                .is_none_or(|max| record.zkb.attacker_count <= max)
            && query.solo.is_none_or(|solo| e.solo == solo)
    };
    let total = count(
        &state.etl,
        &state.store,
        &state.compat,
        params.clone(),
        &predicate,
    )
    .await?;
    let records = scan(
        &state.etl,
        &state.store,
        &state.compat,
        params,
        Some(offset.saturating_add(PAGE_SIZE + 1)),
        &predicate,
    )
    .await?;
    let kills = records
        .into_iter()
        .skip(offset)
        .take(PAGE_SIZE)
        .map(search_kill)
        .collect::<Vec<_>>();
    Ok(json!({
        "kills": kills,
        "total": total,
        "page": page,
        "pageSize": PAGE_SIZE,
        "hasMore": offset.saturating_add(kills.len()) < total,
        "hasPrev": page > 1,
    }))
}

fn search_kill(record: CompatRecord) -> Value {
    let e = &record.extracted;
    let final_blow = e.final_blow.as_ref();
    json!({
        "killID": e.id,
        "killmailHash": record.record.hash.to_hex(),
        "hash": record.record.hash.to_hex(),
        "time": rfc3339_millis(e.time),
        "systemID": e.system,
        "regionID": e.region,
        "space": record.space().socket_name(),
        "shipID": e.victim.ship_type,
        "shipGroupID": e.victim.ship_group,
        "victimID": e.victim.character,
        "victimName": Value::Null,
        "victimCorpID": e.victim.corporation,
        "victimAllianceID": e.victim.alliance,
        "corpName": Value::Null,
        "allianceName": Value::Null,
        "allianceTicker": Value::Null,
        "totalValue": record.zkb.total_value,
        "attackerCount": record.zkb.attacker_count,
        "solo": e.solo,
        "finalBlowWeaponID": final_blow.and_then(|attacker| attacker.weapon_type),
        "finalBlowShipID": final_blow.and_then(|attacker| attacker.ship_type),
        "finalBlowCorpID": final_blow.and_then(|attacker| attacker.corporation),
        "finalBlowAllianceID": final_blow.and_then(|attacker| attacker.alliance),
        "finalBlowIsNpc": final_blow.is_some_and(|attacker| attacker.character.is_none()),
    })
}

async fn filter_source(State(state): State<AppState>) -> Json<Value> {
    let dims = state.compat.dims();
    let systems = dims
        .systems
        .iter()
        .map(|(id, (constellation, region, name))| {
            let (x, y, z) = dims
                .coordinates(*id)
                .map_or((None, None, None), |(x, y, z)| (Some(x), Some(y), Some(z)));
            (
                id.to_string(),
                json!({"name": name, "constellationID": constellation, "regionID": region,
            "security": dims.security(*id), "x": x, "y": y, "z": z}),
            )
        })
        .collect::<Map<_, _>>();
    let regions = dims
        .regions
        .iter()
        .map(|(id, name)| (id.to_string(), json!({"name": name})))
        .collect::<Map<_, _>>();
    let groups = dims
        .groups
        .iter()
        .map(|(id, (category, name))| {
            (
                id.to_string(),
                json!({"name": name, "categoryID": category}),
            )
        })
        .collect::<Map<_, _>>();
    let mut ships = Map::new();
    let mut items = Map::new();
    for (id, (group, name)) in &dims.types {
        let item = json!({"name": name, "groupID": group});
        if dims
            .group(*group)
            .is_some_and(|group| group.category_id == 6)
        {
            ships.insert(id.to_string(), item.clone());
        } else {
            items.insert(id.to_string(), item);
        }
    }
    Json(json!({
        "buildNumber": dims.build,
        "syncedAt": rfc3339_millis(dims.generated_at.min(u64::from(u32::MAX)) as u32),
        "systems": systems,
        "regions": regions,
        "groups": groups,
        "ships": ships,
        "items": items,
    }))
}

#[derive(Default)]
struct Aggregate {
    ships: BTreeMap<u64, usize>,
    groups: BTreeMap<u64, usize>,
    systems: BTreeMap<u64, usize>,
    regions: BTreeMap<u64, usize>,
    victim_characters: BTreeMap<u64, usize>,
    victim_corps: BTreeMap<u64, usize>,
    victim_alliances: BTreeMap<u64, usize>,
    victim_factions: BTreeMap<u64, usize>,
    weapons: BTreeMap<u64, usize>,
    killer_characters: BTreeMap<u64, usize>,
    killer_ships: BTreeMap<u64, usize>,
    killer_corps: BTreeMap<u64, usize>,
    killer_alliances: BTreeMap<u64, usize>,
    killer_factions: BTreeMap<u64, usize>,
}

fn bump<K: Ord>(map: &mut BTreeMap<K, usize>, key: Option<K>) {
    if let Some(key) = key {
        *map.entry(key).or_default() += 1;
    }
}

fn ranked(map: BTreeMap<u64, usize>) -> Vec<Value> {
    let mut entries = map.into_iter().collect::<Vec<_>>();
    entries.sort_by_key(|(id, count)| (std::cmp::Reverse(*count), *id));
    entries
        .into_iter()
        .take(10)
        .map(|(id, count)| json!({"id": id, "count": count, "name": Value::Null}))
        .collect()
}

#[derive(Default, Deserialize)]
struct TopQuery {
    day: Option<String>,
}

async fn top10(
    State(state): State<AppState>,
    Query(query): Query<TopQuery>,
) -> Result<Json<Value>, ApiError> {
    let day = query
        .day
        .as_deref()
        .map(|day| {
            kb_core::time::parse_esi_time(&format!("{day}T00:00:00Z"))
                .ok_or_else(|| ApiError::bad_request("day must be a UTC YYYY-MM-DD date"))
        })
        .transpose()?;
    let params = SearchParams {
        from: Some(day.unwrap_or_else(|| now().saturating_sub(7 * 86_400))),
        to: day.map(|day| day.saturating_add(86_400)),
        limit: TOP10_LIMIT,
        ..SearchParams::default()
    };
    let records = scan(
        &state.etl,
        &state.store,
        &state.compat,
        params,
        None,
        |_| true,
    )
    .await?;
    Ok(Json(top10_records(records, state.compat.dims())))
}

fn top10_records(records: Vec<CompatRecord>, dims: &kb_core::dims::Dims) -> Value {
    let mut aggregate = Aggregate::default();
    let mut valuable = Vec::with_capacity(records.len());
    for record in &records {
        let e = &record.extracted;
        bump(&mut aggregate.ships, Some(e.victim.ship_type));
        bump(&mut aggregate.groups, Some(u64::from(e.victim.ship_group)));
        bump(&mut aggregate.systems, Some(e.system));
        bump(&mut aggregate.regions, Some(u64::from(e.region)));
        bump(&mut aggregate.victim_characters, e.victim.character);
        bump(&mut aggregate.victim_corps, e.victim.corporation);
        bump(&mut aggregate.victim_alliances, e.victim.alliance);
        bump(&mut aggregate.victim_factions, e.victim.faction);
        for attacker in &e.attackers {
            bump(&mut aggregate.killer_characters, attacker.character);
            bump(&mut aggregate.killer_ships, attacker.ship_type);
            bump(&mut aggregate.killer_corps, attacker.corporation);
            bump(&mut aggregate.killer_alliances, attacker.alliance);
            bump(&mut aggregate.killer_factions, attacker.faction);
        }
        if let Some(final_blow) = &e.final_blow {
            bump(&mut aggregate.weapons, final_blow.weapon_type);
        }
        valuable.push(record);
    }
    valuable.sort_by(|a, b| {
        b.zkb
            .total_value
            .total_cmp(&a.zkb.total_value)
            .then_with(|| b.extracted.id.cmp(&a.extracted.id))
    });
    let top_value = valuable
        .into_iter()
        .take(10)
        .map(|record| {
            let ship_name = u32::try_from(record.extracted.victim.ship_type)
                .ok()
                .and_then(|id| dims.type_info(id))
                .map(|info| info.name);
            json!({
                "killID": record.extracted.id, "value": record.zkb.total_value,
                "shipID": record.extracted.victim.ship_type, "shipName": ship_name, "victimName": Value::Null,
                "systemID": record.extracted.system, "time": rfc3339_millis(record.extracted.time),
            })
        })
        .collect::<Vec<_>>();
    json!({
        "window": "7d",
        "generatedAt": rfc3339_millis(now()),
        "sampleSize": records.len(), "topValue": top_value,
        "ships": ranked(aggregate.ships), "shipGroups": ranked(aggregate.groups),
        "systems": ranked(aggregate.systems), "regions": ranked(aggregate.regions),
        "victimCharacter": ranked(aggregate.victim_characters),
        "victimCorp": ranked(aggregate.victim_corps), "victimAlliance": ranked(aggregate.victim_alliances),
        "victimFaction": ranked(aggregate.victim_factions),
        "finalBlowWeapon": ranked(aggregate.weapons),
        "killerCharacter": ranked(aggregate.killer_characters),
        "killerShip": ranked(aggregate.killer_ships),
        "killerCorp": ranked(aggregate.killer_corps), "killerAlliance": ranked(aggregate.killer_alliances),
        "killerFaction": ranked(aggregate.killer_factions),
    })
}

async fn entity(
    State(state): State<AppState>,
    Path((kind, id)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    let id = id
        .parse::<u64>()
        .ok()
        .filter(|id| *id > 0)
        .ok_or_else(|| ApiError::bad_request("invalid entity id"))?;
    let mut params = SearchParams {
        from: Some(now().saturating_sub(MONTH)),
        limit: PAGE_SIZE,
        ..SearchParams::default()
    };
    match kind.as_str() {
        "pilot" => params.character = vec![id],
        "corp" => params.corporation = vec![id],
        "alliance" => params.alliance = vec![id],
        _ => {
            return Err(ApiError::not_found(
                "entity type must be pilot, corp, or alliance",
            ));
        }
    }
    let records = scan(
        &state.etl,
        &state.store,
        &state.compat,
        params,
        None,
        |_| true,
    )
    .await?;
    let events = records.into_iter().map(|record| {
        let e = &record.extracted;
        let is_loss = match kind.as_str() {
            "pilot" => e.victim.character == Some(id),
            "corp" => e.victim.corporation == Some(id),
            _ => e.victim.alliance == Some(id),
        };
        let dims = state.compat.dims();
        let system = u32::try_from(e.system).ok().and_then(|id| dims.system(id));
        json!({
            "killID": e.id, "isLoss": is_loss, "time": rfc3339_millis(e.time),
            "totalValue": record.zkb.total_value, "attackerCount": record.zkb.attacker_count,
            "shipTypeID": e.victim.ship_type, "shipName": u32::try_from(e.victim.ship_type).ok().and_then(|id| dims.type_info(id)).map(|info| info.name),
            "systemID": e.system, "systemName": system.map(|system| system.name),
            "regionID": e.region, "regionName": dims.region_name(e.region),
            "space": record.space().socket_name(),
        })
    }).collect::<Vec<_>>();
    Ok(Json(
        json!({"identity": Value::Null, "identityStatus": 404, "windowDays": 30, "events": events}),
    ))
}

async fn kill(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let id = KillId::from_str(&id).map_err(|error| ApiError::bad_request(error.to_string()))?;
    let record = state
        .compat
        .load(&state.store, id.0)
        .await
        .map_err(crate::compat::store_error)?
        .ok_or_else(|| ApiError::not_found("kill not found"))?;
    Ok(Json(kill_detail(&record, state.compat.dims())))
}

fn attacker_json(
    attacker: &kb_core::extract::Attacker,
    dims: &kb_core::dims::Dims,
    damage_taken: Option<u64>,
    final_blow: bool,
) -> Value {
    let type_name = |id: Option<u64>| {
        id.and_then(|id| u32::try_from(id).ok())
            .and_then(|id| dims.type_info(id))
            .map(|info| info.name)
    };
    let damage_percent = attacker
        .damage_done
        .zip(damage_taken)
        .filter(|(_, total)| *total > 0)
        .map(|(damage, total)| (damage as f64 / total as f64 * 10_000.0).round() / 100.0);
    json!({
        "name": Value::Null, "characterID": attacker.character,
        "corporationID": attacker.corporation, "corp": Value::Null,
        "allianceID": attacker.alliance, "alliance": Value::Null,
        "shipTypeID": attacker.ship_type, "ship": type_name(attacker.ship_type),
        "weaponTypeID": attacker.weapon_type, "weapon": type_name(attacker.weapon_type),
        "damage": attacker.damage_done, "damagePercent": damage_percent.unwrap_or(0.0),
        "finalBlow": final_blow,
    })
}

fn kill_detail(record: &CompatRecord, dims: &kb_core::dims::Dims) -> Value {
    let e = &record.extracted;
    let system = u32::try_from(e.system).ok().and_then(|id| dims.system(id));
    let victim_ship = u32::try_from(e.victim.ship_type)
        .ok()
        .and_then(|id| dims.type_info(id))
        .map(|info| info.name);
    let attackers = e
        .attackers
        .iter()
        .map(|a| attacker_json(a, dims, e.victim.damage_taken, a.final_blow))
        .collect::<Vec<_>>();
    let final_blow = e
        .final_blow
        .as_ref()
        .map(|a| attacker_json(a, dims, e.victim.damage_taken, true));
    let mut groups = BTreeMap::<String, Vec<Value>>::new();
    for item in &e.items {
        let Some(item_type) = item.item_type else {
            continue;
        };
        let name = u32::try_from(item_type)
            .ok()
            .and_then(|id| dims.type_info(id))
            .map(|info| info.name);
        let dropped = item.quantity_dropped.unwrap_or(0);
        let destroyed = item.quantity_destroyed.unwrap_or(0);
        let unit_value = 0.01;
        let stack_value = unit_value * (dropped + destroyed) as f64;
        groups
            .entry(slot_name(item.flag).to_owned())
            .or_default()
            .push(json!({
                "typeID": item_type, "name": name, "dropped": dropped, "destroyed": destroyed,
                "value": unit_value, "formattedValue": format_isk(stack_value), "flag": item.flag,
                "singleton": item.singleton, "_nested": item.depth > 0,
            }));
    }
    let system = json!({
        "id": e.system, "name": system.map(|system| system.name),
        "region": dims.region_name(e.region), "regionID": e.region,
        "security": u32::try_from(e.system).ok().and_then(|id| dims.security(id)),
    });
    json!({
        "killID": e.id, "killmailHash": record.record.hash.to_hex(), "killmailTime": rfc3339_millis(e.time),
        "href": record.zkb.href, "system": system,
        "victim": {
            "name": Value::Null, "characterID": e.victim.character,
            "corporationID": e.victim.corporation, "corp": Value::Null,
            "allianceID": e.victim.alliance, "alliance": Value::Null,
            "shipTypeID": e.victim.ship_type, "ship": victim_ship, "damageTaken": e.victim.damage_taken,
        },
        "finalBlow": final_blow, "attackers": attackers, "attackerCount": record.zkb.attacker_count,
        "droppedValue": format_isk(record.zkb.dropped_value), "destroyedValue": format_isk(record.zkb.destroyed_value),
        "fittedValue": format_isk(record.zkb.fitted_value), "totalValue": format_isk(record.zkb.total_value),
        "items": {"groups": groups.clone()}, "slots": groups,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use kb_core::{
        dims::Dims,
        ids::Hash20,
        store::{Event, FormatInfo, FormatOrigin, Record, RemoteState, StoreError, StoreView},
    };
    use std::{future::Future, pin::Pin, sync::Arc};
    use tower::ServiceExt;

    type StoreFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, StoreError>> + Send + 'a>>;

    #[derive(Clone)]
    struct MockStore {
        records: Vec<Record>,
    }

    impl StoreView for MockStore {
        fn has<'a, 'async_trait>(&'a self, id: u32) -> StoreFuture<'async_trait, bool>
        where
            'a: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move { Ok(self.records.iter().any(|record| record.id.0 == id)) })
        }
        fn get<'a, 'async_trait>(&'a self, id: u32) -> StoreFuture<'async_trait, Option<Record>>
        where
            'a: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                Ok(self
                    .records
                    .iter()
                    .find(|record| record.id.0 == id)
                    .cloned())
            })
        }
        fn events_after<'a, 'async_trait>(
            &'a self,
            seq: u64,
            limit: usize,
        ) -> StoreFuture<'async_trait, Vec<Event>>
        where
            'a: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                Ok(self
                    .records
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| (*index as u64 + 1) > seq)
                    .take(limit)
                    .map(|(index, record)| Event::record(index as u64 + 1, record))
                    .collect())
            })
        }
        fn high_seq<'a, 'async_trait>(&'a self) -> StoreFuture<'async_trait, u64>
        where
            'a: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move { Ok(self.records.len() as u64) })
        }
        fn status<'a, 'async_trait>(&'a self) -> StoreFuture<'async_trait, RemoteState>
        where
            'a: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                Ok(RemoteState {
                    high_seq: self.records.len() as u64,
                    max_id: self.records.iter().map(|r| r.id.0).max().unwrap_or(0),
                    ..RemoteState::default()
                })
            })
        }
        fn format<'a, 'async_trait>(
            &'a self,
            id: u16,
        ) -> StoreFuture<'async_trait, Option<FormatInfo>>
        where
            'a: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                Ok((id == 1).then(|| {
                    FormatInfo::new(
                        1,
                        "esi-killmail",
                        Some("2024-01-01".into()),
                        FormatOrigin::Esi,
                    )
                }))
            })
        }
        fn iter_pack<'a, 'async_trait>(
            &'a self,
            _pack_no: u32,
        ) -> StoreFuture<'async_trait, Vec<Record>>
        where
            'a: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move { Ok(Vec::new()) })
        }
        fn iter_unsealed<'a, 'async_trait>(&'a self) -> StoreFuture<'async_trait, Vec<Record>>
        where
            'a: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move { Ok(self.records.clone()) })
        }
    }

    fn dims() -> Dims {
        let mut dims = Dims::new(7);
        dims.generated_at = 1_700_000_000;
        dims.systems.insert(30000142, (1, 10000002, "Jita".into()));
        dims.regions.insert(10000002, "The Forge".into());
        dims.security.insert(30000142, 0.85);
        dims.coordinates.insert(30000142, (1.0, 2.0, 3.0));
        dims.types.insert(587, (25, "Rifter".into()));
        dims.types.insert(588, (25, "Rifter".into()));
        dims.types.insert(120, (100, "Laser".into()));
        dims.groups.insert(25, (6, "Frigate".into()));
        dims.groups.insert(100, (9, "Weapon".into()));
        dims
    }

    fn record(id: u32) -> Record {
        let body = serde_json::json!({
            "killmail_id": id,
            "killmail_time": kb_core::time::rfc3339(now().saturating_sub(id)),
            "solar_system_id": 30000142,
            "victim": {"character_id": 90, "corporation_id": 91, "alliance_id": 92, "ship_type_id": 587, "damage_taken": 10,
                "items": [{"flag": 27, "item_type_id": 120, "quantity_dropped": 1, "quantity_destroyed": 2}]},
            "attackers": [{"character_id": 80, "corporation_id": 81, "alliance_id": 82, "ship_type_id": 588, "weapon_type_id": 120, "damage_done": 10, "final_blow": true}]
        });
        Record {
            id: id.try_into().unwrap(),
            hash: Hash20([id as u8; 20]),
            fmt: 1,
            ingested_at: now(),
            body: serde_json::to_vec(&body).unwrap().into(),
        }
    }

    async fn state(count: u32) -> (AppState, tempfile::TempDir) {
        let temp = tempfile::tempdir().unwrap();
        let store: Arc<dyn StoreView> = Arc::new(MockStore {
            records: (1..=count).map(record).collect(),
        });
        let config = crate::Config {
            data_dir: temp.path().to_owned(),
            writer_threads: 1,
            rebuild_threads: 1,
            writer_heap_bytes: 16 * 1024 * 1024,
            rebuild_heap_bytes: 16 * 1024 * 1024,
            commit_every_docs: 1,
            ..Default::default()
        };
        let etl = crate::Etl::open(config, Arc::clone(&store), Arc::new(dims())).unwrap();
        etl.follow_from(0).await.unwrap();
        let compat = kb_core::compat::CompatBuilder::new(etl.dims());
        (
            AppState {
                etl,
                store,
                compat,
                max_limit: 200,
            },
            temp,
        )
    }

    async fn response(app: Router, uri: &str) -> (StatusCode, Value) {
        let response = app
            .oneshot(Request::get(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024 * 1024)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn search_pages_filters_and_entity_shape() {
        let (state, _temp) = state(60).await;
        let app = routes().with_state(state);
        let (status, first) = response(
            app.clone(),
            "/api/search?page=1&minValue=0.01&attacker=80&solo=true",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(first["total"], 60);
        assert_eq!(first["kills"].as_array().unwrap().len(), 50);
        assert_eq!(first["hasMore"], true);
        assert_eq!(first["hasPrev"], false);
        let (_, second) =
            response(app.clone(), "/api/search?page=2&victimCorp=91&space=high").await;
        assert_eq!(second["kills"].as_array().unwrap().len(), 10);
        assert_eq!(second["hasMore"], false);
        assert_eq!(second["hasPrev"], true);
        assert_eq!(second["kills"][0]["victimName"], Value::Null);
        let (status, entity) = response(app, "/api/entity/pilot/90").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(entity["identity"], Value::Null);
        assert_eq!(entity["windowDays"], 30);
        assert_eq!(entity["events"].as_array().unwrap().len(), 60);
        assert_eq!(entity["events"][0]["isLoss"], true);
    }

    #[tokio::test]
    async fn filter_source_top10_and_detail_have_provider_shapes() {
        let (state, _temp) = state(2).await;
        let app = routes().with_state(state);
        let (_, filters) = response(app.clone(), "/api/filter-source").await;
        assert_eq!(filters["buildNumber"], 7);
        assert_eq!(filters["systems"]["30000142"]["name"], "Jita");
        assert_eq!(filters["systems"]["30000142"]["x"], 1.0);
        assert_eq!(filters["ships"]["587"]["name"], "Rifter");
        assert_eq!(filters["items"]["120"]["name"], "Laser");
        let (_, top) = response(app.clone(), "/api/top10").await;
        assert_eq!(top["window"], "7d");
        assert_eq!(top["sampleSize"], 2);
        assert_eq!(top["topValue"].as_array().unwrap().len(), 2);
        assert_eq!(top["killerCharacter"][0]["count"], 2);
        assert_eq!(top["topValue"][0]["shipName"], "Rifter");
        assert_eq!(top["ships"][0]["count"], 2);
        let (status, detail) = response(app, "/api/kill/1").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(detail["victim"]["ship"], "Rifter");
        assert_eq!(detail["system"]["name"], "Jita");
        assert_eq!(detail["attackers"][0]["finalBlow"], true);
        assert_eq!(detail["attackers"][0]["damagePercent"], 100.0);
        assert_eq!(detail["items"]["groups"]["high"][0]["name"], "Laser");
        assert_eq!(detail["items"]["groups"]["high"][0]["dropped"], 1);
        assert_eq!(detail["victim"]["name"], Value::Null);
        assert!(detail["totalValue"].is_string());
        assert!(detail["killmailHash"].as_str().unwrap().len() == 40);
    }
}
