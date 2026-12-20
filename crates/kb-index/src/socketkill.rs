use crate::{
    analytics::SocketCountFilter,
    compat::scan,
    evekill,
    search::{Role, SearchParams},
    server::AppState,
};
use axum::{
    Json, Router,
    extract::{Path, Query, Request, State},
    http::header,
    response::{IntoResponse, Response},
    routing::get,
};
use kb_core::{
    compat::{CompatRecord, format_isk, rfc3339_millis, slot_name},
    http::{ApiError, CacheControl},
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
const TOP_DEFAULT_K: usize = 10;
const TOP_LIST_KEYS: &[&str] = &[
    "ships",
    "shipGroups",
    "systems",
    "regions",
    "victimCharacter",
    "victimCorp",
    "victimAlliance",
    "victimFaction",
    "finalBlowWeapon",
    "killerCharacter",
    "killerShip",
    "killerCorp",
    "killerAlliance",
    "killerFaction",
];
const TOP_MAX_K: usize = 100;
const HOUR: u32 = 3_600;
const DAY: u32 = 86_400;
const MONTH: u32 = 30 * DAY;
const TOP_PERIODS: &[(&str, u32)] = &[
    ("1h", HOUR),
    ("1d", DAY),
    ("7d", 7 * DAY),
    ("14d", 14 * DAY),
    ("30d", MONTH),
];
const TOP_DEFAULT_PERIOD: (&str, u32) = ("7d", 7 * DAY);

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/search", get(search))
        .route("/api/filter-source", get(filter_source))
        .route("/api/topk", get(topk))
        .route("/api/top10", get(topk))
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
    let ship_type = ids(query.ship_type.as_deref(), "shipType")?;
    let ship_group = ids(query.ship_group.as_deref(), "shipGroup")?;
    let system = ids(query.system.as_deref(), "system")?;
    let region = ids(query.region.as_deref(), "region")?;
    let spaces = space_filter(query.space.as_deref())?;
    let window_from = duration(query.window.as_deref())?;
    let from = window_from.map(|window| now().saturating_sub(window));
    let mut params = SearchParams {
        character: victim.clone(),
        corporation: victim_corp.clone(),
        alliance: victim_alliance.clone(),
        ship_type: ship_type.clone(),
        ship_group: ship_group.clone(),
        system: system.clone(),
        region: region.clone(),
        role: Role::Victim,
        from,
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
    let total = state
        .analytics()?
        .socket_search_count(&SocketCountFilter {
            victim_character: &victim,
            victim_corporation: &victim_corp,
            victim_alliance: &victim_alliance,
            attacker_generic: &attacker,
            attacker_corporation: &attacker_corp,
            attacker_alliance: &attacker_alliance,
            ship_type: &ship_type,
            ship_group: &ship_group,
            system: &system,
            region: &region,
            spaces: &spaces,
            min_value,
            max_value,
            min_attackers: query.min_attackers,
            max_attackers: query.max_attackers,
            solo: query.solo,
            from,
            dims: state.compat.dims().as_ref(),
        })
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
        "hasMore": (offset as u64).saturating_add(kills.len() as u64) < total,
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

fn ranked_rows(mut rows: Vec<(u64, u64)>, k: usize) -> Vec<Value> {
    rows.sort_by_key(|(id, count)| (std::cmp::Reverse(*count), *id));
    rows.truncate(k);
    rows.into_iter()
        .map(|(id, count)| json!({"id": id, "count": count, "name": Value::Null}))
        .collect()
}

#[derive(Default, Deserialize)]
struct TopQuery {
    #[serde(alias = "window")]
    period: Option<String>,
    day: Option<String>,
    k: Option<String>,
}

fn resolve_k(value: Option<&str>) -> Result<usize, ApiError> {
    const ERROR: &str = "k must be an integer between 1 and 100";
    let Some(value) = value else {
        return Ok(TOP_DEFAULT_K);
    };
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ApiError::bad_request(ERROR));
    }
    let k = value
        .parse::<usize>()
        .map_err(|_| ApiError::bad_request(ERROR))?;
    if k == 0 || k > TOP_MAX_K {
        return Err(ApiError::bad_request(ERROR));
    }
    Ok(k)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct TopWindow {
    label: &'static str,
    from: u32,
    to: u32,
}

fn resolve_top_window(query: &TopQuery, anchor: u32) -> Result<TopWindow, ApiError> {
    if let Some(day) = query.day.as_deref() {
        if query.period.is_some() {
            return Err(ApiError::bad_request("day cannot be combined with period"));
        }
        let from = kb_core::time::parse_esi_time(&format!("{day}T00:00:00Z"))
            .ok_or_else(|| ApiError::bad_request("day must be a UTC YYYY-MM-DD date"))?;
        return Ok(TopWindow {
            label: "1d",
            from,
            to: from.saturating_add(DAY),
        });
    }
    let (label, seconds) = match query.period.as_deref() {
        Some(period) => TOP_PERIODS
            .iter()
            .copied()
            .find(|(label, _)| *label == period)
            .ok_or_else(|| ApiError::bad_request("period must be one of 1h, 1d, 7d, 14d, 30d"))?,
        None => TOP_DEFAULT_PERIOD,
    };
    Ok(TopWindow {
        label,
        from: anchor.saturating_sub(seconds),
        to: anchor,
    })
}

async fn top_window(
    state: &AppState,
    query: &TopQuery,
    anchor: u32,
    k: usize,
) -> Result<Value, ApiError> {
    let window = resolve_top_window(query, anchor)?;
    let cache_key = format!("{}:{}:{}", window.label, window.from, k);
    if let Some((key, created, value)) = state.topk_cache.lock().await.as_ref() {
        if key == &cache_key && created.elapsed().as_secs() < 30 {
            return Ok(value.clone());
        }
    }
    let _permit = state
        .ranking_scan
        .acquire()
        .await
        .map_err(|_| ApiError::internal("ranking scan gate closed"))?;
    let data = state.analytics()?.topk(window.from, window.to, k).await?;
    let dims = state.compat.dims();
    let top_value = data
        .top_value
        .into_iter()
        .take(k)
        .map(|row| {
            let ship_id = u32::try_from(row.ship_id).ok();
            let ship_name = ship_id
                .and_then(|id| dims.type_info(id))
                .map(|info| info.name);
            let group_id = u32::try_from(row.ship_group_id).ok();
            let group = group_id.and_then(|id| dims.group(id));
            json!({
                "killID": row.kill_id, "value": row.value,
                "shipID": row.ship_id, "shipName": ship_name, "victimName": Value::Null,
                "shipGroupID": row.ship_group_id,
                "shipGroupName": group.map(|group| group.name),
                "category": group.and_then(|group| dims.category_name(group.category_id)),
                "isStructure": group.map(|group| group.category_id == 65),
                "victimCorporationName": Value::Null,
                "systemID": row.system_id, "time": rfc3339_millis(row.time),
            })
        })
        .collect::<Vec<_>>();
    let mut body = Map::new();
    body.insert("window".into(), json!(window.label));
    body.insert("from".into(), json!(rfc3339_millis(window.from)));
    body.insert("to".into(), json!(rfc3339_millis(window.to)));
    body.insert("generatedAt".into(), json!(rfc3339_millis(anchor)));
    body.insert(
        "dataThrough".into(),
        if data.latest == 0 {
            Value::Null
        } else {
            json!(rfc3339_millis(data.latest))
        },
    );
    body.insert("k".into(), json!(k));
    body.insert("sampleSize".into(), json!(data.total));
    body.insert("truncated".into(), json!(false));
    body.insert("topValue".into(), Value::Array(top_value));
    for key in TOP_LIST_KEYS {
        let rows = data.lists.get(*key).cloned().unwrap_or_default();
        body.insert((*key).into(), Value::Array(ranked_rows(rows, k)));
    }
    let value = Value::Object(body);
    *state.topk_cache.lock().await = Some((cache_key, std::time::Instant::now(), value.clone()));
    Ok(value)
}

async fn topk(
    State(state): State<AppState>,
    Query(query): Query<TopQuery>,
) -> Result<Response, ApiError> {
    let k = resolve_k(query.k.as_deref())?;
    let anchor = now() / 15 * 15;
    let value = top_window(&state, &query, anchor, k).await?;
    let mut response = Json(value).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        CacheControl::public(60).header_value(),
    );
    Ok(response)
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
    use crate::Analytics;
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use kb_core::{
        dims::Dims,
        ids::Hash20,
        store::{Event, FormatInfo, FormatOrigin, Record, RemoteState, StoreError, StoreView},
    };
    use std::{
        future::Future,
        pin::Pin,
        sync::{Arc, Mutex},
    };
    use tower::ServiceExt;

    async fn mock_clickhouse(
        handler: impl Fn(&str) -> String + Send + Sync + 'static,
    ) -> (Arc<Analytics>, Arc<Mutex<Vec<String>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let bodies = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&bodies);
        let handler = Arc::new(handler);
        let handler_clone = Arc::clone(&handler);
        let app = Router::new().fallback(move |request: axum::extract::Request| {
            let bodies = Arc::clone(&captured);
            let handler = Arc::clone(&handler_clone);
            async move {
                let body = axum::body::to_bytes(request.into_body(), 16 * 1024 * 1024)
                    .await
                    .unwrap();
                let sql = String::from_utf8_lossy(&body).into_owned();
                bodies.lock().unwrap().push(sql.clone());
                axum::response::Response::builder()
                    .status(StatusCode::OK)
                    .body(Body::from(handler(&sql)))
                    .unwrap()
            }
        });
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (
            Arc::new(Analytics::from_url(format!("http://{addr}"))),
            bodies,
        )
    }

    fn default_clickhouse_body(sql: &str) -> String {
        if sql.contains("UNION ALL") && sql.contains("ARRAY JOIN") {
            return [
                r#"{"list":"__totals","total":4,"latest":1700000000}"#,
                r#"{"list":"ships","entity_id":587,"hits":4}"#,
                r#"{"list":"ships","entity_id":588,"hits":3}"#,
                r#"{"list":"ships","entity_id":589,"hits":2}"#,
                r#"{"list":"ships","entity_id":590,"hits":1}"#,
                r#"{"list":"shipGroups","entity_id":25,"hits":4}"#,
                r#"{"list":"systems","entity_id":30000142,"hits":4}"#,
                r#"{"list":"regions","entity_id":10000002,"hits":4}"#,
                r#"{"list":"victimCharacter","entity_id":10,"hits":2}"#,
                r#"{"list":"victimCharacter","entity_id":11,"hits":1}"#,
                r#"{"list":"victimCharacter","entity_id":12,"hits":1}"#,
                r#"{"list":"victimCharacter","entity_id":13,"hits":1}"#,
                r#"{"list":"victimCorp","entity_id":1,"hits":4}"#,
                r#"{"list":"victimAlliance","entity_id":1,"hits":4}"#,
                r#"{"list":"victimFaction","entity_id":1,"hits":4}"#,
                r#"{"list":"finalBlowWeapon","entity_id":1,"hits":4}"#,
                r#"{"list":"killerCharacter","entity_id":100,"hits":3}"#,
                r#"{"list":"killerCharacter","entity_id":101,"hits":1}"#,
                r#"{"list":"killerCharacter","entity_id":102,"hits":1}"#,
                r#"{"list":"killerCharacter","entity_id":103,"hits":1}"#,
                r#"{"list":"killerShip","entity_id":588,"hits":4}"#,
                r#"{"list":"killerCorp","entity_id":1,"hits":4}"#,
                r#"{"list":"killerAlliance","entity_id":1,"hits":4}"#,
                r#"{"list":"killerFaction","entity_id":1,"hits":4}"#,
                r#"{"killID":4,"value":100.0,"shipID":587,"shipGroupID":25,"systemID":30000142,"time":1700000000}"#,
                r#"{"killID":3,"value":50.0,"shipID":587,"shipGroupID":25,"systemID":30000142,"time":1700000000}"#,
                r#"{"killID":2,"value":50.0,"shipID":587,"shipGroupID":25,"systemID":30000142,"time":1700000000}"#,
                r#"{"killID":1,"value":10.0,"shipID":587,"shipGroupID":25,"systemID":30000142,"time":1700000000}"#,
            ]
            .join("\n");
        }
        if sql.contains("toUnixTimestamp(max(k.killmail_time)) AS latest")
            && sql.contains("count() AS total")
        {
            return r#"{"list":"__totals","total":4,"latest":1700000000}"#.to_owned();
        }
        if sql.contains("ARRAY JOIN") && sql.contains("kb.kills AS k") && sql.contains("kb.attackers AS a") {
            return [
                r#"{"list":"ships","entity_id":587,"hits":4}"#,
                r#"{"list":"ships","entity_id":588,"hits":3}"#,
                r#"{"list":"ships","entity_id":589,"hits":2}"#,
                r#"{"list":"ships","entity_id":590,"hits":1}"#,
                r#"{"list":"shipGroups","entity_id":25,"hits":4}"#,
                r#"{"list":"systems","entity_id":30000142,"hits":4}"#,
                r#"{"list":"regions","entity_id":10000002,"hits":4}"#,
                r#"{"list":"victimCharacter","entity_id":10,"hits":2}"#,
                r#"{"list":"victimCharacter","entity_id":11,"hits":1}"#,
                r#"{"list":"victimCharacter","entity_id":12,"hits":1}"#,
                r#"{"list":"victimCharacter","entity_id":13,"hits":1}"#,
                r#"{"list":"victimCorp","entity_id":1,"hits":4}"#,
                r#"{"list":"victimAlliance","entity_id":1,"hits":4}"#,
                r#"{"list":"victimFaction","entity_id":1,"hits":4}"#,
                r#"{"list":"finalBlowWeapon","entity_id":1,"hits":4}"#,
            ]
            .join("\n");
        }
        if sql.contains("ARRAY JOIN") && sql.contains("kb.attackers AS a") {
            return [
                r#"{"list":"killerCharacter","entity_id":100,"hits":3}"#,
                r#"{"list":"killerCharacter","entity_id":101,"hits":1}"#,
                r#"{"list":"killerCharacter","entity_id":102,"hits":1}"#,
                r#"{"list":"killerCharacter","entity_id":103,"hits":1}"#,
                r#"{"list":"killerShip","entity_id":588,"hits":4}"#,
                r#"{"list":"killerCorp","entity_id":1,"hits":4}"#,
                r#"{"list":"killerAlliance","entity_id":1,"hits":4}"#,
                r#"{"list":"killerFaction","entity_id":1,"hits":4}"#,
            ]
            .join("\n");
        }
        if sql.contains("a.character_id AS entity_id") {
            return [
                r#"{"entity_id":100,"hits":3}"#,
                r#"{"entity_id":101,"hits":1}"#,
                r#"{"entity_id":102,"hits":1}"#,
                r#"{"entity_id":103,"hits":1}"#,
            ]
            .join("\n");
        }
        if sql.contains("a.ship_type_id AS entity_id") {
            return r#"{"entity_id":588,"hits":4}"#.to_owned();
        }
        if sql.contains("k.victim_ship_type_id AS entity_id") {
            return [
                r#"{"entity_id":587,"hits":4}"#,
                r#"{"entity_id":588,"hits":3}"#,
                r#"{"entity_id":589,"hits":2}"#,
                r#"{"entity_id":590,"hits":1}"#,
            ]
            .join("\n");
        }
        if sql.contains("k.victim_ship_group_id AS entity_id") {
            return r#"{"entity_id":25,"hits":4}"#.to_owned();
        }
        if sql.contains("k.solar_system_id AS entity_id") {
            return r#"{"entity_id":30000142,"hits":4}"#.to_owned();
        }
        if sql.contains("k.region_id AS entity_id") {
            return r#"{"entity_id":10000002,"hits":4}"#.to_owned();
        }
        if sql.contains("k.victim_character_id AS entity_id") {
            return [
                r#"{"entity_id":10,"hits":2}"#,
                r#"{"entity_id":11,"hits":1}"#,
                r#"{"entity_id":12,"hits":1}"#,
                r#"{"entity_id":13,"hits":1}"#,
            ]
            .join("\n");
        }
        if sql.contains("k.victim_corporation_id AS entity_id")
            || sql.contains("k.victim_alliance_id AS entity_id")
            || sql.contains("k.victim_faction_id AS entity_id")
            || sql.contains("k.fb_weapon_type_id AS entity_id")
        {
            return r#"{"entity_id":1,"hits":4}"#.to_owned();
        }
        if sql.contains("SELECT count() AS total FROM kb.kills AS k") {
            return r#"{"total":60}"#.to_owned();
        }
        if sql.contains("AS killID") {
            return [
                r#"{"killID":4,"value":100.0,"shipID":587,"shipGroupID":25,"systemID":30000142,"time":1700000000}"#,
                r#"{"killID":3,"value":50.0,"shipID":587,"shipGroupID":25,"systemID":30000142,"time":1700000000}"#,
                r#"{"killID":2,"value":50.0,"shipID":587,"shipGroupID":25,"systemID":30000142,"time":1700000000}"#,
                r#"{"killID":1,"value":10.0,"shipID":587,"shipGroupID":25,"systemID":30000142,"time":1700000000}"#,
            ]
            .join("\n");
        }
        String::new()
    }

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
        dims.categories.insert(6, "Ship".into());
        dims
    }

    fn record(id: u32) -> Record {
        record_at(id, now().saturating_sub(id))
    }

    fn record_at(id: u32, time: u32) -> Record {
        let body = serde_json::json!({
            "killmail_id": id,
            "killmail_time": kb_core::time::rfc3339(time),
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

    fn record_entities(id: u32, time: u32) -> Record {
        let mut record = record_at(id, time);
        let mut body: Value = serde_json::from_slice(&record.body).unwrap();
        body["victim"]["character_id"] = json!(90 + id);
        body["victim"]["corporation_id"] = json!(91 + id);
        body["victim"]["alliance_id"] = json!(92 + id);
        body["attackers"][0]["character_id"] = json!(80 + id);
        body["attackers"][0]["corporation_id"] = json!(81 + id);
        body["attackers"][0]["alliance_id"] = json!(82 + id);
        record.body = serde_json::to_vec(&body).unwrap().into();
        record
    }

    async fn state(count: u32) -> (AppState, tempfile::TempDir) {
        state_records((1..=count).map(record).collect()).await
    }

    async fn state_records(records: Vec<Record>) -> (AppState, tempfile::TempDir) {
        let temp = tempfile::tempdir().unwrap();
        let store: Arc<dyn StoreView> = Arc::new(MockStore { records });
        let config = crate::Config {
            data_dir: temp.path().to_owned(),
            writer_threads: 1,
            rebuild_threads: 1,
            writer_heap_bytes: 16 * 1024 * 1024,
            rebuild_heap_bytes: 16 * 1024 * 1024,
            commit_every_docs: 1,
            ..Default::default()
        };
        let etl = crate::Etl::open(config, Arc::clone(&store), Arc::new(dims()))
            .await
            .unwrap();
        etl.follow_from(0).await.unwrap();
        let compat = kb_core::compat::CompatBuilder::new(etl.dims());
        let (analytics, _bodies) = mock_clickhouse(default_clickhouse_body).await;
        (
            AppState {
                etl,
                store,
                compat,
                max_limit: 200,
                ranking_scan: Arc::new(tokio::sync::Semaphore::new(1)),
                topk_cache: Arc::new(tokio::sync::Mutex::new(None)),
                analytics: Some(analytics),
            },
            temp,
        )
    }

    fn meta_time(value: &Value) -> u32 {
        let text = value.as_str().unwrap();
        assert!(text.ends_with(".000Z"), "{text}");
        kb_core::time::parse_esi_time(&format!("{}Z", &text[..19])).unwrap()
    }

    async fn response_with_headers(
        app: Router,
        uri: &str,
    ) -> (StatusCode, axum::http::HeaderMap, Value) {
        let response = app
            .oneshot(Request::get(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024 * 1024)
            .await
            .unwrap();
        (status, headers, serde_json::from_slice(&bytes).unwrap())
    }

    async fn response(app: Router, uri: &str) -> (StatusCode, Value) {
        let (status, _headers, value) = response_with_headers(app, uri).await;
        (status, value)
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
        assert_eq!(top["k"], 10);
        assert_eq!(meta_time(&top["to"]) - meta_time(&top["from"]), 7 * DAY);
        assert_eq!(top["sampleSize"], 4);
        assert_eq!(top["truncated"], false);
        assert_eq!(top["topValue"].as_array().unwrap().len(), 4);
        assert_eq!(top["killerCharacter"][0]["count"], 3);
        assert_eq!(top["topValue"][0]["shipName"], "Rifter");
        assert_eq!(top["topValue"][0]["shipGroupName"], "Frigate");
        assert_eq!(top["topValue"][0]["category"], "Ship");
        assert_eq!(top["topValue"][0]["isStructure"], false);
        assert_eq!(top["ships"][0]["count"], 4);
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

    #[test]
    fn top_window_defaults_periods_and_legacy_day_are_explicit() {
        let anchor = 1_800_000_000;
        let default = resolve_top_window(&TopQuery::default(), anchor).unwrap();
        assert_eq!(
            default,
            TopWindow {
                label: "7d",
                from: anchor - 7 * DAY,
                to: anchor,
            }
        );
        for (label, seconds) in TOP_PERIODS {
            let window = resolve_top_window(
                &TopQuery {
                    period: Some((*label).into()),
                    ..TopQuery::default()
                },
                anchor,
            )
            .unwrap();
            assert_eq!(
                window,
                TopWindow {
                    label,
                    from: anchor - *seconds,
                    to: anchor,
                }
            );
        }
        let day = resolve_top_window(
            &TopQuery {
                day: Some("2026-01-02".into()),
                ..TopQuery::default()
            },
            anchor,
        )
        .unwrap();
        let start = kb_core::time::parse_esi_time("2026-01-02T00:00:00Z").unwrap();
        assert_eq!(
            day,
            TopWindow {
                label: "1d",
                from: start,
                to: start + DAY,
            }
        );
        for query in [
            TopQuery {
                period: Some("2d".into()),
                ..TopQuery::default()
            },
            TopQuery {
                period: Some("7d".into()),
                day: Some("2026-01-02".into()),
                ..TopQuery::default()
            },
            TopQuery {
                day: Some("2026-02-30".into()),
                ..TopQuery::default()
            },
        ] {
            assert!(resolve_top_window(&query, anchor).is_err());
        }
    }

    #[tokio::test]
    async fn top10_explicit_windows_and_metadata() {
        let base = now();
        let historical = kb_core::time::parse_esi_time("2026-01-02T12:00:00Z").unwrap();
        let (state, _temp) = state_records(vec![
            record_at(1, base.saturating_sub(30)),
            record_at(2, base.saturating_sub(2 * HOUR)),
            record_at(3, base.saturating_sub(8 * DAY)),
            record_at(4, historical),
        ])
        .await;
        let app = routes().with_state(state);

        let (status, default) = response(app.clone(), "/api/top10").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(default["window"], "7d");
        assert_eq!(
            meta_time(&default["to"]) - meta_time(&default["from"]),
            7 * DAY
        );
        assert_eq!(default["sampleSize"], 4);
        assert_eq!(default["truncated"], false);

        let (status, hour) = response(app.clone(), "/api/top10?period=1h").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(hour["window"], "1h");
        assert_eq!(meta_time(&hour["to"]) - meta_time(&hour["from"]), HOUR);

        let (status, alias) = response(app.clone(), "/api/top10?window=7d").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(alias["window"], "7d");

        let (status, month) = response(app.clone(), "/api/top10?period=30d").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(month["window"], "30d");
        assert_eq!(
            meta_time(&month["to"]) - meta_time(&month["from"]),
            30 * DAY
        );

        let (status, day) = response(app.clone(), "/api/top10?day=2026-01-02").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(day["window"], "1d");
        assert_eq!(meta_time(&day["from"]), historical - 12 * HOUR);
        assert_eq!(meta_time(&day["to"]) - meta_time(&day["from"]), DAY);

        let (status, topk) = response(app.clone(), "/api/topk?k=1&period=30d").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(topk["window"], "30d");
        assert_eq!(topk["k"], 1);
        assert_eq!(topk["sampleSize"], 4);
        assert_eq!(topk["topValue"].as_array().unwrap().len(), 1);

        let (status, error) = response(app.clone(), "/api/top10?period=90d").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(error["error"], "bad_request");

        let (status, error) = response(app.clone(), "/api/top10?period=7d&day=2026-01-02").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(error["error"], "bad_request");
    }

    #[tokio::test]
    async fn top10_rankings_are_deterministic_for_ties_and_values() {
        let (state, _temp) = state(4).await;
        let anchor = now();
        let forward = top_window(&state, &TopQuery::default(), anchor, 10)
            .await
            .unwrap();
        let reversed = top_window(&state, &TopQuery::default(), anchor, 10)
            .await
            .unwrap();
        let capped = top_window(&state, &TopQuery::default(), anchor, 2)
            .await
            .unwrap();

        assert_eq!(forward, reversed);
        assert_eq!(forward["window"], "7d");
        assert_eq!(forward["k"], 10);
        assert_eq!(forward["sampleSize"], 4);
        assert_eq!(forward["truncated"], false);
        assert_eq!(meta_time(&forward["dataThrough"]), 1_700_000_000);
        let ids = |list: &Value| {
            list.as_array()
                .unwrap()
                .iter()
                .map(|entry| entry["id"].as_u64().unwrap())
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&forward["killerCharacter"]), vec![100, 101, 102, 103]);
        assert_eq!(ids(&forward["victimCharacter"]), vec![10, 11, 12, 13]);
        let valuable = forward["topValue"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["killID"].as_u64().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(valuable, vec![4, 3, 2, 1]);
        assert_eq!(forward["topValue"][0]["category"], "Ship");
        assert_eq!(forward["topValue"][0]["isStructure"], false);
        assert_eq!(forward["topValue"][0]["shipGroupName"], "Frigate");
        assert_eq!(capped["k"], 2);
        assert_eq!(capped["topValue"].as_array().unwrap().len(), 2);
        assert_eq!(ids(&capped["killerCharacter"]), vec![100, 101]);
        assert_eq!(ids(&capped["victimCharacter"]), vec![10, 11]);
        let capped_valuable = capped["topValue"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["killID"].as_u64().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(capped_valuable, vec![4, 3]);
    }

    #[tokio::test]
    async fn topk_uses_clickhouse_aggregate_metadata() {
        let base = now();
        let (state, _temp) = state_records(vec![record_at(1, base.saturating_sub(3))]).await;
        let first = top_window(&state, &TopQuery::default(), base, 10)
            .await
            .unwrap();
        let second = top_window(&state, &TopQuery::default(), base, 10)
            .await
            .unwrap();
        assert_eq!(first, second);
        assert_eq!(first["window"], "7d");
        assert_eq!(meta_time(&first["to"]) - meta_time(&first["from"]), 7 * DAY);
        assert_eq!(first["sampleSize"], 4);
        assert_eq!(first["truncated"], false);
        assert_eq!(first["killerCharacter"][0]["count"], 3);
    }

    #[test]
    fn top_k_validation_defaults_and_bounds() {
        assert_eq!(resolve_k(None).unwrap(), 10);
        assert_eq!(resolve_k(Some("1")).unwrap(), 1);
        assert_eq!(resolve_k(Some("100")).unwrap(), 100);
        for bad in ["", "0", "101", "-1", "abc", "1.5"] {
            assert!(resolve_k(Some(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn ranked_rows_caps_and_breaks_ties_by_id() {
        let rows = ranked_rows(vec![(3, 2), (1, 2), (2, 3), (4, 1)], 2);
        assert_eq!(rows[0]["id"], 2);
        assert_eq!(rows[0]["count"], 3);
        assert_eq!(rows[1]["id"], 1);
        assert_eq!(rows[1]["count"], 2);
        assert_eq!(rows.len(), 2);
    }

    #[tokio::test]
    async fn topk_route_defaults_alias_caps_and_rejects_invalid_k() {
        let base = now();
        let (state, _temp) = state_records(
            (1..=4)
                .map(|id| record_entities(id, base.saturating_sub(id)))
                .collect(),
        )
        .await;
        let app = routes().with_state(state);
        let lists = [
            "ships",
            "shipGroups",
            "systems",
            "regions",
            "victimCharacter",
            "victimCorp",
            "victimAlliance",
            "victimFaction",
            "finalBlowWeapon",
            "killerCharacter",
            "killerShip",
            "killerCorp",
            "killerAlliance",
            "killerFaction",
        ];

        let (status, default) = response(app.clone(), "/api/topk").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(default["k"], 10);
        assert_eq!(default["sampleSize"], 4);
        assert_eq!(default["topValue"].as_array().unwrap().len(), 4);

        let (status, alias_headers, alias) = response_with_headers(app.clone(), "/api/top10").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            alias_headers.get(header::CACHE_CONTROL).unwrap(),
            "public, max-age=60"
        );
        assert_eq!(alias["k"], 10);
        assert_eq!(alias["topValue"], default["topValue"]);
        assert_eq!(alias["victimCharacter"], default["victimCharacter"]);
        assert_eq!(alias["killerCharacter"], default["killerCharacter"]);

        let (status, headers, k2) = response_with_headers(app.clone(), "/api/topk?k=2").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            headers.get(header::CACHE_CONTROL).unwrap(),
            "public, max-age=60"
        );
        assert_eq!(k2["k"], 2);
        assert_eq!(k2["window"], "7d");
        assert_eq!(k2["topValue"].as_array().unwrap().len(), 2);
        let valuable = k2["topValue"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["killID"].as_u64().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(valuable, vec![4, 3]);
        assert_eq!(k2["victimCharacter"].as_array().unwrap().len(), 2);
        assert_eq!(k2["killerCharacter"].as_array().unwrap().len(), 2);
        for key in lists {
            assert!(k2[key].as_array().unwrap().len() <= 2, "{key} exceeded k");
        }

        let (status, alias_k1) = response(app.clone(), "/api/top10?k=1").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(alias_k1["k"], 1);
        assert_eq!(alias_k1["topValue"].as_array().unwrap().len(), 1);
        for key in lists {
            assert!(
                alias_k1[key].as_array().unwrap().len() <= 1,
                "{key} exceeded k"
            );
        }

        let (status, max) = response(app.clone(), "/api/topk?k=100").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(max["k"], 100);
        assert_eq!(max["topValue"].as_array().unwrap().len(), 4);

        for uri in [
            "/api/topk?k=0",
            "/api/topk?k=101",
            "/api/topk?k=abc",
            "/api/topk?k=",
            "/api/top10?k=-1",
        ] {
            let (status, error) = response(app.clone(), uri).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
            assert_eq!(error["error"], "bad_request", "{uri}");
        }
    }

    #[tokio::test]
    async fn ranking_scan_gate_serializes_scans() {
        let (state, _temp) = state(1).await;
        let permit = state.ranking_scan.clone().acquire_owned().await.unwrap();
        let query = TopQuery::default();
        let waiting = top_window(&state, &query, now(), 10);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), waiting)
                .await
                .is_err()
        );
        drop(permit);
        let result = top_window(&state, &query, now(), 10).await.unwrap();
        assert_eq!(result["k"], 10);
    }
}
