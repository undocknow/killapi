use crate::{
    compat::{scan, store_error},
    search::{RawSearchParams, Role, SearchOrder, SearchParams},
    server::AppState,
};
use axum::{
    Json, Router,
    body::Body,
    extract::{
        Path, Query, Request, State,
        rejection::{JsonRejection, QueryRejection},
    },
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::Response,
    routing::{get, post},
};
use kb_core::{
    compat::{CompatRecord, Space, rfc3339_millis, ship_class, slot_name},
    dims::Dims,
    http::ApiError,
    store::EventKind,
    summary::KillmailSummary,
    time::parse_esi_time,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api", get(metadata))
        .route("/api/health", get(health))
        .route("/api/killmails/count", get(killmail_count))
        .route("/api/killmails", get(killmails))
        .route("/api/killmails/search", post(killmail_search))
        .route("/api/killmails/{id}", get(killmail_detail))
        .route("/api/killmails/{id}/fitting", get(killmail_fitting))
        .route("/api/killmails/{id}/eft", get(killmail_eft))
        .route("/api/killmails/{id}/esi", get(killmail_esi))
        .route("/api/killmails/{id}/exists", get(killmail_exists))
        .route("/api/killmails/{id}/siblings", get(killmail_siblings))
        .route("/api/killmails/{id}/editor-fit", get(killmail_editor_fit))
        .route("/api/history", get(history))
        .route("/api/history/latest", get(history_latest))
        .route("/api/history/{date}", get(history_date))
        .route("/api/history/{date}/", get(history_date))
        .route("/api/characters/{id}/kills", get(character_kills))
        .route("/api/characters/{id}/losses", get(character_losses))
        .route("/api/corporations/{id}/kills", get(corporation_kills))
        .route("/api/corporations/{id}/losses", get(corporation_losses))
        .route("/api/alliances/{id}/kills", get(alliance_kills))
        .route("/api/alliances/{id}/losses", get(alliance_losses))
        .route("/api/sde/systems/{id}/kills", get(system_kills))
        .route("/api/sde/regions/{id}/kills", get(region_kills))
        .route(
            "/api/sde/constellations/{id}/kills",
            get(constellation_kills),
        )
        .route("/api/resolve", post(resolve))
        .route("/api/sde/systems", get(sde_systems))
        .route("/api/sde/systems/{id}", get(sde_system))
        .route("/api/sde/regions", get(sde_regions))
        .route("/api/sde/regions/{id}", get(sde_region))
        .route("/api/sde/constellations", get(sde_constellations))
        .route("/api/sde/constellations/{id}", get(sde_constellation))
        .route("/api/sde/types", get(sde_types))
        .route("/api/sde/types/{id}", get(sde_type))
        .route("/api/sde/groups", get(sde_groups))
        .route("/api/sde/groups/{id}", get(sde_group))
        .route("/api/sde/categories", get(sde_categories))
        .route("/api/sde/categories/{id}", get(sde_category))
}

fn api_error(status: StatusCode, message: impl Into<String>) -> ApiError {
    let message = message.into();
    ApiError::new(status, message.clone(), message)
}

fn bad_request(message: impl Into<String>) -> ApiError {
    api_error(StatusCode::BAD_REQUEST, message)
}

fn not_found(message: impl Into<String>) -> ApiError {
    api_error(StatusCode::NOT_FOUND, message)
}

fn request_from_headers(headers: &HeaderMap) -> Request {
    let mut request = Request::new(Body::empty());
    *request.headers_mut() = headers.clone();
    request
}

fn request_origin(request: &Request) -> String {
    let first = |name: &str| {
        request
            .headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(',').next())
            .map(str::trim)
            .filter(|value| !value.is_empty())
    };
    let scheme = first("x-forwarded-proto").unwrap_or("http");
    let host = first("x-forwarded-host")
        .or_else(|| first(header::HOST.as_str()))
        .unwrap_or("localhost");
    format!("{scheme}://{host}")
}

fn json_response(value: Value) -> Response {
    let mut response = Response::new(Body::from(
        serde_json::to_vec(&value).expect("EVE-KILL JSON response"),
    ));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

fn schema_response(request: &Request, name: &str, mut value: Value) -> Response {
    let path = format!("/api/schemas/{name}.json");
    let object = value
        .as_object_mut()
        .expect("schema-linked EVE-KILL responses are objects");
    object.insert(
        "$schema".into(),
        format!("{}{path}", request_origin(request)).into(),
    );
    let mut response = json_response(value);
    response.headers_mut().insert(
        header::LINK,
        HeaderValue::from_str(&format!("<{path}>; rel=\"describedBy\""))
            .expect("schema Link header"),
    );
    response
}

async fn metadata(request: Request) -> Response {
    let endpoint = |method: &str, path: &str, summary: &str| json!({"method": method, "path": path, "summary": summary});
    json_response(json!({
        "name": "EVE-Kill API",
        "version": "1.0.0",
        "description": "Public read-only EVE-KILL-compatible killmail API.",
        "baseUrl": format!("{}/api", request_origin(&request)),
        "categories": [
            {
                "key": "health", "label": "Health",
                "endpoints": [endpoint("GET", "/health", "Process liveness check")]
            },
            {
                "key": "killmails", "label": "Killmails",
                "endpoints": [
                    endpoint("GET", "/killmails/count", "Killmail count"),
                    endpoint("GET", "/killmails", "Filtered killmail list"),
                    endpoint("GET", "/killmails/:killmailId", "Full killmail detail"),
                    endpoint("GET", "/killmails/:killmailId/fitting", "Fitting grouped by slot"),
                    endpoint("GET", "/killmails/:killmailId/eft", "EFT plain-text fit"),
                    endpoint("GET", "/killmails/:killmailId/esi", "ESI-compatible killmail"),
                    endpoint("GET", "/killmails/:killmailId/exists", "Check whether a killmail exists"),
                    endpoint("GET", "/killmails/:killmailId/siblings", "Related losses for the same victim"),
                    endpoint("GET", "/killmails/:killmailId/editor-fit", "UI-ready fitting"),
                    endpoint("POST", "/killmails/search", "Bulk killmail search")
                ]
            },
            {
                "key": "history", "label": "History",
                "endpoints": [
                    endpoint("GET", "/history", "Daily killmail counts"),
                    endpoint("GET", "/history/latest", "Latest 10,000 killmail IDs and hashes"),
                    endpoint("GET", "/history/:date", "Killmail IDs and hashes for a UTC date")
                ]
            },
            {
                "key": "characters", "label": "Characters",
                "endpoints": [
                    endpoint("GET", "/characters/:characterId/kills", "Character kills"),
                    endpoint("GET", "/characters/:characterId/losses", "Character losses")
                ]
            },
            {
                "key": "corporations", "label": "Corporations",
                "endpoints": [
                    endpoint("GET", "/corporations/:corporationId/kills", "Corporation kills"),
                    endpoint("GET", "/corporations/:corporationId/losses", "Corporation losses")
                ]
            },
            {
                "key": "alliances", "label": "Alliances",
                "endpoints": [
                    endpoint("GET", "/alliances/:allianceId/kills", "Alliance kills"),
                    endpoint("GET", "/alliances/:allianceId/losses", "Alliance losses")
                ]
            },
            {
                "key": "search", "label": "Search",
                "endpoints": [
                    endpoint("GET", "/search", "Universal entity search"),
                    endpoint("POST", "/resolve", "Batch name to ID resolver")
                ]
            },
            {
                "key": "sde", "label": "SDE (Static Data Export)",
                "endpoints": [
                    endpoint("GET", "/sde/systems", "Paginated solar system list"),
                    endpoint("GET", "/sde/systems/:systemId", "Solar system detail"),
                    endpoint("GET", "/sde/systems/:systemId/kills", "Kills in a solar system"),
                    endpoint("GET", "/sde/regions", "All regions"),
                    endpoint("GET", "/sde/regions/:regionId", "Region detail"),
                    endpoint("GET", "/sde/regions/:regionId/kills", "Kills in a region"),
                    endpoint("GET", "/sde/constellations", "All constellations"),
                    endpoint("GET", "/sde/constellations/:constellationId", "Constellation detail"),
                    endpoint("GET", "/sde/constellations/:constellationId/kills", "Kills in a constellation"),
                    endpoint("GET", "/sde/types", "Paginated item type list"),
                    endpoint("GET", "/sde/types/:typeId", "Item type detail"),
                    endpoint("GET", "/sde/groups", "Paginated inventory group list"),
                    endpoint("GET", "/sde/groups/:groupId", "Inventory group detail"),
                    endpoint("GET", "/sde/categories", "All inventory categories"),
                    endpoint("GET", "/sde/categories/:categoryId", "Inventory category detail")
                ]
            }
        ]
    }))
}

async fn health(State(state): State<AppState>, request: Request) -> Response {
    let _ = state;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let timestamp = rfc3339_millis(now.as_secs().min(u64::from(u32::MAX)) as u32);
    let timestamp = format!(
        "{}.{:03}Z",
        timestamp.strip_suffix(".000Z").unwrap_or(&timestamp),
        now.subsec_millis()
    );
    let mut response = schema_response(
        &request,
        "health-response",
        json!({"ok": true, "timestamp": timestamp}),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn killmail_count(
    State(state): State<AppState>,
    request: Request,
) -> Result<Response, ApiError> {
    let count = state.analytics()?.killmail_count().await?;
    Ok(schema_response(
        &request,
        "killmails-count-response",
        json!({"count": count}),
    ))
}

#[derive(Clone, Debug, Default, Deserialize)]
struct ListQuery {
    #[serde(rename = "type")]
    kind: Option<String>,
    limit: Option<String>,
    after: Option<String>,
    before: Option<String>,
    #[serde(rename = "victimFactions")]
    victim_factions: Option<String>,
    #[serde(alias = "character_id")]
    character: Option<String>,
    #[serde(alias = "corporation_id")]
    corporation: Option<String>,
    #[serde(alias = "alliance_id")]
    alliance: Option<String>,
    #[serde(alias = "faction_id")]
    faction: Option<String>,
    #[serde(alias = "ship_type_id")]
    ship_type: Option<String>,
    #[serde(alias = "ship_group_id")]
    ship_group: Option<String>,
    #[serde(alias = "system_id")]
    system: Option<String>,
    #[serde(alias = "constellation_id")]
    constellation: Option<String>,
    #[serde(alias = "region_id")]
    region: Option<String>,

    item_type: Option<String>,
    role: Option<String>,
    from: Option<String>,
    to: Option<String>,
}

#[derive(Clone, Copy)]
struct Page {
    limit: usize,
    after: Option<u64>,
    before: Option<u64>,
    order: SearchOrder,
}

fn numeric(raw: Option<&str>, fallback: f64) -> f64 {
    let Some(raw) = raw.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return fallback;
    };
    raw.parse::<f64>()
        .ok()
        .filter(|value| value.is_finite() && *value != 0.0)
        .unwrap_or(fallback)
}

fn positive_cursor(raw: Option<&str>) -> Option<u64> {
    let value = numeric(raw, 0.0);
    (value.is_finite() && value > 0.0).then(|| value.floor() as u64)
}

impl Page {
    fn from_query(query: &ListQuery) -> Self {
        let limit = numeric(query.limit.as_deref(), 50.0)
            .floor()
            .clamp(10.0, 100.0) as usize;
        let before = positive_cursor(query.before.as_deref());
        let after = before
            .is_none()
            .then(|| positive_cursor(query.after.as_deref()))
            .flatten();
        let order = if before.is_none() && after.is_some() {
            SearchOrder::Asc
        } else {
            SearchOrder::Desc
        };
        Self {
            limit,
            after,
            before,
            order,
        }
    }
}

struct RecordPage {
    records: Vec<CompatRecord>,
    has_more: bool,
    cursor: Option<u64>,
}

struct IndexedPage {
    records: Vec<KillmailSummary>,
    has_more: bool,
    cursor: Option<u64>,
}

async fn indexed_page_records(
    state: &AppState,
    mut params: SearchParams,
    page: Page,
) -> Result<IndexedPage, ApiError> {
    params.order = page.order;
    params.after_id = page.after;
    params.before_id = page.before;
    params.limit = page.limit;
    let response = crate::compat::execute_search(&state.etl, &params).await?;
    let has_more = response.next.is_some();
    let cursor = response.items.last().map(|record| record.killmail_id);
    Ok(IndexedPage {
        records: response.items,
        has_more,
        cursor,
    })
}

async fn page_records(
    state: &AppState,
    mut params: SearchParams,
    page: Page,
    predicate: impl Fn(&CompatRecord) -> bool,
) -> Result<RecordPage, ApiError> {
    params.order = page.order;
    params.after_id = page.after;
    params.before_id = page.before;
    params.limit = page.limit;
    let mut records = scan(
        &state.etl,
        &state.store,
        &state.compat,
        params,
        Some(page.limit + 1),
        predicate,
    )
    .await?;
    let has_more = records.len() > page.limit;
    records.truncate(page.limit);
    let cursor = records.last().map(|record| u64::from(record.record.id.0));
    Ok(RecordPage {
        records,
        has_more,
        cursor,
    })
}

fn page_envelope(data: Vec<Value>, has_more: bool, cursor: Option<u64>) -> Value {
    json!({
        "data": data,
        "pagination": {"hasMore": has_more, "cursor": cursor}
    })
}

fn parse_id(raw: &str) -> Result<u32, ApiError> {
    let value = raw.trim().parse::<f64>().ok().filter(|value| {
        value.is_finite()
            && *value > 0.0
            && value.trunc() == *value
            && *value <= f64::from(u32::MAX)
    });
    value
        .map(|value| value as u32)
        .ok_or_else(|| bad_request("Invalid ID"))
}

fn u32_id(value: u64) -> Option<u32> {
    u32::try_from(value).ok()
}

fn nonzero32(value: u32) -> Option<u32> {
    (value != 0).then_some(value)
}

fn type_name(dims: &Dims, id: Option<u64>) -> Option<&str> {
    id.and_then(u32_id)
        .and_then(|id| dims.type_info(id))
        .map(|info| info.name)
}

fn summary_from_index(dims: &Dims, summary: &KillmailSummary) -> Value {
    let time = parse_esi_time(&summary.killmail_time).unwrap_or(0);
    let ship_type = u32_id(summary.victim.ship_type_id);
    let ship_group = nonzero32(summary.ship_group);
    let system_id = u32_id(summary.solar_system_id);
    let final_blow = summary.final_blow.as_ref();
    json!({
        "killmail_id": summary.killmail_id,
        "killmail_hash": summary.killmail_hash,
        "killmail_time": rfc3339_millis(time),
        "total_value": summary.total_value,
        "attacker_count": summary.attackers_count,
        "is_npc": summary.npc_only,
        "is_solo": summary.solo,
        "ship_type_id": summary.victim.ship_type_id,
        "ship_name": ship_type.and_then(|id| dims.type_info(id)).map(|info| info.name),
        "ship_group_id": ship_group,
        "ship_group_name": ship_group.and_then(|id| dims.group(id)).map(|group| group.name),
        "ship_market_path": null,
        "meta_group_id": ship_type.and_then(|id| dims.meta_group(id)),
        "victim_character_id": summary.victim.character_id,
        "victim_character_name": null,
        "victim_corporation_id": summary.victim.corporation_id,
        "victim_corporation_name": null,
        "victim_alliance_id": summary.victim.alliance_id,
        "victim_alliance_name": null,
        "victim_faction_id": summary.victim.faction_id,
        "final_blow_character_id": final_blow.and_then(|attacker| attacker.character_id),
        "final_blow_character_name": null,
        "final_blow_corporation_id": final_blow.and_then(|attacker| attacker.corporation_id),
        "final_blow_corporation_name": null,
        "final_blow_alliance_id": final_blow.and_then(|attacker| attacker.alliance_id),
        "final_blow_alliance_name": null,
        "final_blow_ship_type_id": final_blow.and_then(|attacker| attacker.ship_type_id),
        "final_blow_ship_name": final_blow.and_then(|attacker| type_name(dims, attacker.ship_type_id)),
        "solar_system_id": summary.solar_system_id,
        "solar_system_name": system_id.and_then(|id| dims.system(id)).map(|system| system.name),
        "solar_system_security": system_id.and_then(|id| dims.security(id)),
        "constellation_id": nonzero32(summary.constellation_id),
        "constellation_name": dims.constellation(summary.constellation_id).map(|(_, name)| name),
        "region_id": nonzero32(summary.region_id),
        "region_name": dims.region_name(summary.region_id),
    })
}

fn summary_value(dims: &Dims, record: &CompatRecord) -> Value {
    let extracted = &record.extracted;
    let victim = &extracted.victim;
    let final_blow = extracted.final_blow.as_ref();
    let system_id = u32_id(extracted.system);
    let ship_type = u32_id(victim.ship_type);
    let ship_group = nonzero32(victim.ship_group);
    json!({
        "killmail_id": record.record.id.0,
        "killmail_hash": record.record.hash.to_hex(),
        "killmail_time": rfc3339_millis(extracted.time),
        "total_value": record.zkb.total_value,
        "attacker_count": extracted.attackers_count,
        "is_npc": record.zkb.npc,
        "is_solo": record.zkb.solo,
        "ship_type_id": victim.ship_type,
        "ship_name": ship_type.and_then(|id| dims.type_info(id)).map(|info| info.name),
        "ship_group_id": ship_group,
        "ship_group_name": ship_group.and_then(|id| dims.group(id)).map(|group| group.name),
        "ship_market_path": null,
        "meta_group_id": ship_type.and_then(|id| dims.meta_group(id)),
        "victim_character_id": victim.character,
        "victim_character_name": null,
        "victim_corporation_id": victim.corporation,
        "victim_corporation_name": null,
        "victim_alliance_id": victim.alliance,
        "victim_alliance_name": null,
        "victim_faction_id": victim.faction,
        "final_blow_character_id": final_blow.and_then(|attacker| attacker.character),
        "final_blow_character_name": null,
        "final_blow_corporation_id": final_blow.and_then(|attacker| attacker.corporation),
        "final_blow_corporation_name": null,
        "final_blow_alliance_id": final_blow.and_then(|attacker| attacker.alliance),
        "final_blow_alliance_name": null,
        "final_blow_ship_type_id": final_blow.and_then(|attacker| attacker.ship_type),
        "final_blow_ship_name": final_blow.and_then(|attacker| type_name(dims, attacker.ship_type)),
        "solar_system_id": extracted.system,
        "solar_system_name": system_id.and_then(|id| dims.system(id)).map(|system| system.name),
        "solar_system_security": system_id.and_then(|id| dims.security(id)),
        "constellation_id": nonzero32(extracted.constellation),
        "constellation_name": dims.constellation(extracted.constellation).map(|(_, name)| name),
        "region_id": nonzero32(extracted.region),
        "region_name": dims.region_name(extracted.region),
    })
}

fn matches_type(dims: &Dims, kind: &str, record: &CompatRecord) -> bool {
    let extracted = &record.extracted;
    let group = extracted.victim.ship_group;
    let meta = u32_id(extracted.victim.ship_type).and_then(|id| dims.meta_group(id));
    match kind {
        "highsec" => record.space() == Space::Highsec,
        "lowsec" => record.space() == Space::Lowsec,
        "nullsec" => {
            u32_id(extracted.system)
                .and_then(|id| dims.security(id))
                .unwrap_or(0.0)
                <= 0.0
                && extracted.region < 11000000
        }
        "wspace" => record.space() == Space::WSpace,
        "abyssal" => record.space() == Space::Abyssal,
        "pochven" => record.space() == Space::Pochven,
        "solo" => extracted.solo,
        "npc" => extracted.npc_only,
        "big" => record.zkb.total_value >= 1_000_000_000.0,
        "5b" => record.zkb.total_value >= 5_000_000_000.0,
        "10b" => record.zkb.total_value >= 10_000_000_000.0,
        "frigates" | "destroyers" | "cruisers" | "battlecruisers" | "battleships" | "capitals"
        | "freighters" => ship_class(group) == Some(kind),
        "supercarriers" => group == 659,
        "titans" => group == 30,
        "citadels" | "citadel" => extracted.victim.ship_category == 65,
        "t1" => {
            dims.type_info(u32_id(extracted.victim.ship_type).unwrap_or(0))
                .is_some()
                && meta.unwrap_or(1) == 1
        }
        "t2" => meta == Some(2),
        "t3" => meta == Some(14),
        "faction" => meta == Some(4),
        _ => true,
    }
}

fn faction_filter(raw: Option<&str>) -> Vec<u64> {
    let mut output = Vec::new();
    for value in raw.unwrap_or_default().split(',') {
        let value = value.trim();
        if value.is_empty() {
            continue;
        }
        if let Ok(id) = value.parse::<f64>()
            && id.is_finite()
            && id > 0.0
            && id <= u64::MAX as f64
        {
            let id = id.floor() as u64;
            if !output.contains(&id) {
                output.push(id);
            }
        }
    }
    output
}

fn item_type_filter(raw: Option<&str>) -> Result<Vec<u64>, ApiError> {
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    raw.split(',')
        .map(|value| parse_id(value).map(u64::from))
        .collect()
}

fn item_type_matches(record: &CompatRecord, item_types: &[u64]) -> bool {
    item_types.is_empty()
        || record
            .extracted
            .items
            .iter()
            .any(|item| item.item_type.is_some_and(|id| item_types.contains(&id)))
}

async fn killmails(
    State(state): State<AppState>,
    query: Result<Query<ListQuery>, QueryRejection>,
    request: Request,
) -> Result<Response, ApiError> {
    let Query(query) = query.map_err(|error| bad_request(error.to_string()))?;
    let page = Page::from_query(&query);
    let kind = query.kind.as_deref().unwrap_or("latest").to_owned();
    let factions = faction_filter(query.victim_factions.as_deref());
    let item_types = item_type_filter(query.item_type.as_deref())?;
    let mut params = SearchParams::from_raw(
        RawSearchParams {
            character: query.character.clone(),
            corporation: query.corporation.clone(),
            alliance: query.alliance.clone(),
            faction: query.faction.clone(),
            ship_type: query.ship_type.clone(),
            ship_group: query.ship_group.clone(),
            system: query.system.clone(),
            constellation: query.constellation.clone(),
            region: query.region.clone(),
            role: query.role.clone(),
            from: query.from.clone(),
            to: query.to.clone(),
            limit: Some(page.limit),
            ..Default::default()
        },
        None,
        state.max_limit,
    )
    .map_err(|error| bad_request(error.message))?;
    if !factions.is_empty() {
        params.faction = factions;
        params.role = Role::Victim;
    }
    if kind == "latest" && item_types.is_empty() {
        let records = indexed_page_records(&state, params, page).await?;
        let data = records
            .records
            .iter()
            .map(|record| summary_from_index(state.compat.dims(), record))
            .collect();
        return Ok(schema_response(
            &request,
            "killmails-response",
            page_envelope(data, records.has_more, records.cursor),
        ));
    }
    let records = page_records(&state, params, page, |record| {
        matches_type(state.compat.dims(), &kind, record) && item_type_matches(record, &item_types)
    })
    .await?;
    let data = records
        .records
        .iter()
        .map(|record| summary_value(state.compat.dims(), record))
        .collect();
    Ok(schema_response(
        &request,
        "killmails-response",
        page_envelope(data, records.has_more, records.cursor),
    ))
}

async fn load_record(state: &AppState, id: u32) -> Result<Option<CompatRecord>, ApiError> {
    state
        .compat
        .load(&state.store, id)
        .await
        .map_err(store_error)
}

async fn sibling_records(
    state: &AppState,
    record: &CompatRecord,
) -> Result<Vec<CompatRecord>, ApiError> {
    let Some(character) = record.extracted.victim.character else {
        return Ok(Vec::new());
    };
    let id = record.record.id.0;
    let ship_type = record.extracted.victim.ship_type;
    let mut params = SearchParams {
        character: vec![character],
        system: vec![record.extracted.system],
        role: Role::Victim,
        from: Some(record.extracted.time.saturating_sub(3_600)),
        to: Some(record.extracted.time.saturating_add(3_601)),
        order: SearchOrder::Desc,
        ..Default::default()
    };
    params.limit = 200;
    let mut records = scan(
        &state.etl,
        &state.store,
        &state.compat,
        params,
        None,
        |candidate| {
            candidate.record.id.0 != id && candidate.extracted.victim.ship_type != ship_type
        },
    )
    .await?;
    records.sort_by(|left, right| {
        right
            .extracted
            .time
            .cmp(&left.extracted.time)
            .then_with(|| right.record.id.0.cmp(&left.record.id.0))
    });
    records.truncate(10);
    Ok(records)
}

fn sibling_value(dims: &Dims, record: &CompatRecord) -> Value {
    json!({
        "killmail_id": record.record.id.0,
        "ship_type_id": record.extracted.victim.ship_type,
        "ship_group_id": nonzero32(record.extracted.victim.ship_group),
        "ship_name": type_name(dims, Some(record.extracted.victim.ship_type)),
        "total_value": record.zkb.total_value,
        "killmail_time": rfc3339_millis(record.extracted.time),
    })
}

fn parent_indexes(record: &CompatRecord) -> (Vec<Option<usize>>, Vec<bool>) {
    let mut parents = Vec::with_capacity(record.extracted.items.len());
    let mut stack = Vec::<usize>::new();
    let mut containers = vec![false; record.extracted.items.len()];
    for (index, item) in record.extracted.items.iter().enumerate() {
        let depth = usize::from(item.depth);
        let parent = (depth > 0).then(|| stack.get(depth - 1).copied()).flatten();
        if let Some(parent) = parent {
            containers[parent] = true;
        }
        if stack.len() <= depth {
            stack.resize(depth + 1, 0);
        }
        stack[depth] = index;
        stack.truncate(depth + 1);
        parents.push(parent);
    }
    (parents, containers)
}

async fn detail_value(state: &AppState, record: &CompatRecord) -> Result<Value, ApiError> {
    let dims = state.compat.dims();
    let extracted = &record.extracted;
    let victim = &extracted.victim;
    let system_id = u32_id(extracted.system);
    let ship_type = u32_id(victim.ship_type);
    let ship_group = nonzero32(victim.ship_group);
    let position = victim.position.as_ref();
    let mut attackers = extracted.attackers.iter().collect::<Vec<_>>();
    attackers.sort_by(|left, right| {
        right
            .damage_done
            .unwrap_or(0)
            .cmp(&left.damage_done.unwrap_or(0))
    });
    let attackers = attackers
        .into_iter()
        .map(|attacker| {
            let ship_type = attacker.ship_type.and_then(u32_id);
            let (_, category) = ship_type.map_or((0, 0), |id| dims.type_hierarchy(id));
            json!({
                "character_id": attacker.character,
                "character_name": null,
                "corporation_id": attacker.corporation,
                "corporation_name": null,
                "corporation_ticker": null,
                "alliance_id": attacker.alliance,
                "alliance_name": null,
                "alliance_ticker": null,
                "faction_id": attacker.faction,
                "faction_name": null,
                "ship_type_id": attacker.ship_type,
                "ship_name": ship_type.and_then(|id| dims.type_info(id)).map(|info| info.name),
                "ship_category_id": nonzero32(category),
                "weapon_type_id": attacker.weapon_type,
                "weapon_name": type_name(dims, attacker.weapon_type),
                "damage_done": attacker.damage_done.unwrap_or(0),
                "final_blow": attacker.final_blow,
                "security_status": attacker.security_status,
            })
        })
        .collect::<Vec<_>>();
    let (parents, containers) = parent_indexes(record);
    let items = extracted
        .items
        .iter()
        .enumerate()
        .map(|(index, item)| {
            let type_id = item.item_type.unwrap_or(0);
            let dropped = item.quantity_dropped.unwrap_or(0);
            let destroyed = item.quantity_destroyed.unwrap_or(0);
            let quantity = dropped + destroyed;
            let (group_id, category_id) = u32_id(type_id)
                .map_or((0, 0), |id| dims.type_hierarchy(id));
            json!({
                "item_index": index,
                "type_id": type_id,
                "type_name": type_name(dims, item.item_type),
                "group_id": nonzero32(group_id),
                "category_id": nonzero32(category_id),
                "flag_id": item.flag,
                "flag_name": null,
                "quantity_dropped": dropped,
                "quantity_destroyed": destroyed,
                "singleton": item.singleton.unwrap_or(0),
                "parent_index": parents[index],
                "is_container": containers[index],
                "slot": if item.depth > 0 { "container_item" } else { slot_name(item.flag.unwrap_or(0)) },
                "price": if item.singleton == Some(2) {
                    0.01
                } else {
                    state.compat.prices().price_or_default(item.item_type, extracted.time)
                },
                "total_value": if item.singleton == Some(2) {
                    0.01
                } else {
                    state.compat.prices().price_or_default(item.item_type, extracted.time)
                } * quantity as f64,
            })
        })
        .collect::<Vec<_>>();
    let siblings = sibling_records(state, record)
        .await?
        .iter()
        .map(|sibling| sibling_value(dims, sibling))
        .collect::<Vec<_>>();
    let total_damage = extracted.attackers.iter().fold(0_i64, |total, attacker| {
        total.saturating_add(attacker.damage_done.unwrap_or(0))
    });
    Ok(json!({
        "killmail_id": record.record.id.0,
        "killmail_hash": record.record.hash.to_hex(),
        "killmail_time": rfc3339_millis(extracted.time),
        "victim": {
            "character_id": victim.character,
            "character_name": null,
            "corporation_id": victim.corporation,
            "corporation_name": null,
            "corporation_ticker": null,
            "corporation_palette": null,
            "alliance_id": victim.alliance,
            "alliance_name": null,
            "alliance_ticker": null,
            "faction_id": victim.faction,
            "faction_name": null,
            "ship_type_id": victim.ship_type,
            "ship_name": ship_type.and_then(|id| dims.type_info(id)).map(|info| info.name),
            "ship_group_id": ship_group,
            "ship_group_name": ship_group.and_then(|id| dims.group(id)).map(|group| group.name),
            "ship_market_path": null,
            "damage_taken": victim.damage_taken.unwrap_or(0),
            "ship_price": state.compat.prices().price_or_default(Some(victim.ship_type), extracted.time),
        },
        "solar_system_id": extracted.system,
        "solar_system_name": system_id.and_then(|id| dims.system(id)).map(|system| system.name),
        "solar_system_security": system_id.and_then(|id| dims.security(id)),
        "constellation_id": nonzero32(extracted.constellation),
        "constellation_name": dims.constellation(extracted.constellation).map(|(_, name)| name),
        "region_id": nonzero32(extracted.region),
        "region_name": dims.region_name(extracted.region),
        "position_x": position.and_then(|position| position.x),
        "position_y": position.and_then(|position| position.y),
        "position_z": position.and_then(|position| position.z),
        "location": null,
        "total_value": record.zkb.total_value,
        "fitted_value": record.zkb.fitted_value,
        "dropped_value": record.zkb.dropped_value,
        "destroyed_value": record.zkb.destroyed_value,
        "points": record.zkb.points,
        "attacker_count": extracted.attackers_count,
        "is_npc": record.zkb.npc,
        "is_solo": record.zkb.solo,
        "total_damage": total_damage,
        "attackers": attackers,
        "items": items,
        "siblings": siblings,
    }))
}

async fn killmail_detail(
    State(state): State<AppState>,
    Path(id): Path<String>,
    request: Request,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let record = load_record(&state, id)
        .await?
        .ok_or_else(|| not_found("Killmail not found"))?;
    let value = detail_value(&state, &record).await?;
    Ok(schema_response(&request, "killmail-response", value))
}

async fn killmail_esi(
    State(state): State<AppState>,
    Path(id): Path<String>,
    request: Request,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let record = load_record(&state, id)
        .await?
        .ok_or_else(|| not_found("Killmail not found"))?;
    let value = state.compat.eve_esi_json(&record).map_err(store_error)?;
    Ok(schema_response(&request, "killmail-esi-response", value))
}

#[derive(Clone)]
struct FittingItem {
    type_id: u64,
    name: Option<String>,
    quantity: u64,
}

fn fitting_items(dims: &Dims, record: &CompatRecord) -> BTreeMap<&'static str, Vec<FittingItem>> {
    let mut slots = BTreeMap::<&'static str, Vec<FittingItem>>::new();
    for item in &record.extracted.items {
        if item.depth != 0 {
            continue;
        }
        let Some(type_id) = item.item_type else {
            continue;
        };
        let Some(flag) = item.flag else { continue };
        let quantity = item.quantity_dropped.unwrap_or(0) + item.quantity_destroyed.unwrap_or(0);
        if quantity == 0 {
            continue;
        }
        let slot = slot_name(flag);
        let items = slots.entry(slot).or_default();
        if let Some(existing) = items.iter_mut().find(|item| item.type_id == type_id) {
            existing.quantity += quantity;
        } else {
            items.push(FittingItem {
                type_id,
                name: type_name(dims, Some(type_id)).map(str::to_owned),
                quantity,
            });
        }
    }
    slots
}

fn fitting_value(dims: &Dims, record: &CompatRecord) -> Value {
    let slots = fitting_items(dims, record);
    let mut value = Map::new();
    value.insert("killmail_id".into(), record.record.id.0.into());
    value.insert(
        "ship".into(),
        json!({
            "type_id": record.extracted.victim.ship_type,
            "name": type_name(dims, Some(record.extracted.victim.ship_type)),
        }),
    );
    for (slot, items) in slots {
        value.insert(
            slot.into(),
            items
                .into_iter()
                .map(|item| {
                    json!({"type_id": item.type_id, "name": item.name, "quantity": item.quantity})
                })
                .collect(),
        );
    }
    Value::Object(value)
}

async fn killmail_fitting(
    State(state): State<AppState>,
    Path(id): Path<String>,
    request: Request,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let record = load_record(&state, id)
        .await?
        .ok_or_else(|| not_found("Killmail not found"))?;
    Ok(schema_response(
        &request,
        "killmail-fitting-response",
        fitting_value(state.compat.dims(), &record),
    ))
}

fn eft_text(dims: &Dims, record: &CompatRecord) -> String {
    let slots = fitting_items(dims, record);
    let ship = type_name(dims, Some(record.extracted.victim.ship_type)).unwrap_or("Unknown");
    let mut lines = vec![format!("[{ship}, Killmail #{}]", record.record.id.0)];
    for slot in ["subsystem", "high", "mid", "low", "rig", "service"] {
        let Some(items) = slots.get(slot) else {
            continue;
        };
        lines.push(String::new());
        for item in items {
            if dims.type_hierarchy(item.type_id as u32).1 == 8 {
                continue;
            }
            for _ in 0..item.quantity {
                lines.push(item.name.as_deref().unwrap_or("Unknown").to_owned());
            }
        }
    }
    for slot in [
        "drone",
        "fighter",
        "cargo",
        "implant",
        "booster",
        "fuel",
        "fleet",
        "ship_maintenance_bay",
        "fighter_bay",
        "specialized",
        "other",
    ] {
        let Some(items) = slots.get(slot) else {
            continue;
        };
        lines.push(String::new());
        lines.push(String::new());
        for item in items {
            let name = item.name.as_deref().unwrap_or("Unknown");
            lines.push(if item.quantity > 1 {
                format!("{name} x{}", item.quantity)
            } else {
                name.to_owned()
            });
        }
    }
    lines.join("\n")
}

async fn killmail_eft(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let record = load_record(&state, id)
        .await?
        .ok_or_else(|| not_found("Killmail not found"))?;
    let mut response = Response::new(Body::from(eft_text(state.compat.dims(), &record)));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    Ok(response)
}

async fn killmail_exists(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let id = parse_id(&id).map_err(|_| bad_request("Invalid killmail id"))?;
    let exists = state.store.has(id).await.map_err(store_error)?;
    Ok(json_response(json!({"exists": exists})))
}

async fn killmail_siblings(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let id = parse_id(&id).map_err(|_| bad_request("Invalid killmail id"))?;
    let siblings = match load_record(&state, id).await? {
        Some(record) => sibling_records(&state, &record)
            .await?
            .iter()
            .map(|record| sibling_value(state.compat.dims(), record))
            .collect(),
        None => Vec::new(),
    };
    Ok(json_response(json!({"siblings": siblings})))
}

fn editor_slot_group(flag: u64) -> Option<u64> {
    match flag {
        27..=34 => Some(1),
        19..=26 => Some(2),
        11..=18 => Some(3),
        92..=99 => Some(4),
        125..=132 => Some(5),
        87 => Some(6),
        _ => None,
    }
}

fn editor_fit_value(dims: &Dims, record: &CompatRecord) -> Value {
    let mut charges = BTreeMap::new();
    let mut drones = BTreeMap::<u64, (Option<String>, u64)>::new();
    let mut modules = Vec::<(u64, u64, u64, Option<String>, Option<u64>)>::new();
    for item in &record.extracted.items {
        if item.depth != 0 {
            continue;
        }
        let (Some(flag), Some(type_id)) = (item.flag, item.item_type) else {
            continue;
        };
        let Some(type_info) = u32_id(type_id).and_then(|id| dims.type_info(id)) else {
            continue;
        };
        let Some(group) = dims.group(type_info.group_id) else {
            continue;
        };
        if group.category_id == 8 {
            charges.insert(flag, type_id);
        }
        if flag == 87 && group.category_id == 18 {
            let drone = drones
                .entry(type_id)
                .or_insert((Some(type_info.name.to_owned()), 0));
            drone.1 += item.quantity_dropped.unwrap_or(0) + item.quantity_destroyed.unwrap_or(0);
            continue;
        }
        if matches!(group.category_id, 7 | 32)
            && let Some(slot) = editor_slot_group(flag)
        {
            modules.push((slot, flag, type_id, Some(type_info.name.to_owned()), None));
        }
    }
    for module in &mut modules {
        module.4 = charges.get(&module.1).copied();
    }
    modules.sort_by(|left, right| {
        left.0
            .cmp(&right.0)
            .then_with(|| left.2.cmp(&right.2))
            .then_with(|| left.4.unwrap_or(0).cmp(&right.4.unwrap_or(0)))
    });
    let mut current_slot = 0;
    let mut ordinal = 0_u64;
    let modules = modules
        .into_iter()
        .map(|(slot, _, type_id, name, charge_type_id)| {
            if slot != current_slot {
                current_slot = slot;
                ordinal = 0;
            }
            let value = json!({
                "slot_group": slot, "ordinal": ordinal, "type_id": type_id,
                "name": name, "charge_type_id": charge_type_id,
            });
            ordinal += 1;
            value
        })
        .collect::<Vec<_>>();
    let drones = drones
        .into_iter()
        .map(|(type_id, (name, quantity))| {
            json!({"type_id": type_id, "name": name, "quantity": quantity})
        })
        .collect::<Vec<_>>();
    json!({
        "shipTypeId": record.extracted.victim.ship_type,
        "name": type_name(dims, Some(record.extracted.victim.ship_type)).unwrap_or("Killmail Fit"),
        "modules": modules,
        "drones": drones,
    })
}

async fn killmail_editor_fit(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let id = parse_id(&id).map_err(|_| bad_request("Invalid killmail id"))?;
    let record = load_record(&state, id)
        .await?
        .ok_or_else(|| not_found("Killmail not found"))?;
    Ok(json_response(editor_fit_value(
        state.compat.dims(),
        &record,
    )))
}

#[derive(Debug, Default, Deserialize)]
struct KillmailSearchBody {
    from: Option<Value>,
    to: Option<Value>,
    limit: Option<Value>,
    after: Option<Value>,
    system_ids: Option<Value>,
    constellation_ids: Option<Value>,
    region_ids: Option<Value>,
    character_ids: Option<Value>,
    corporation_ids: Option<Value>,
    alliance_ids: Option<Value>,
}

fn json_number(value: &Value) -> Option<f64> {
    let value = match value {
        Value::Number(number) => number.as_f64(),
        Value::String(value) => value.trim().parse::<f64>().ok(),
        Value::Bool(value) => Some(if *value { 1.0 } else { 0.0 }),
        Value::Null => Some(0.0),
        _ => None,
    }?;
    value.is_finite().then_some(value)
}

fn search_timestamp(value: Option<&Value>, field: &str) -> Result<u32, ApiError> {
    let Some(value) = value else {
        return Err(bad_request(format!("{field} is required")));
    };
    let Some(raw) = value.as_str() else {
        return Err(bad_request(format!("{field} must be a string")));
    };
    let mut raw = raw.trim().to_owned();
    if raw.len() == 10 {
        raw.push_str("T00:00:00Z");
    } else if raw.len() == 19 {
        raw.push('Z');
    } else if raw.len() == 19 && raw.as_bytes().get(10) == Some(&b' ') {
        raw.replace_range(10..11, "T");
        raw.push('Z');
    }
    if raw.as_bytes().get(10) == Some(&b' ') {
        raw.replace_range(10..11, "T");
    }
    let zone = raw
        .char_indices()
        .skip(19)
        .find(|(_, character)| matches!(character, 'Z' | '+' | '-'))
        .map(|(index, _)| index);
    let Some(zone) = zone else {
        return Err(bad_request(format!(
            "{field} is not a valid ISO8601 timestamp"
        )));
    };
    let base = raw[..19].to_owned();
    let fraction = &raw[19..zone];
    if !fraction.is_empty()
        && (!fraction.starts_with('.')
            || fraction[1..].is_empty()
            || !fraction[1..].bytes().all(|byte| byte.is_ascii_digit()))
    {
        return Err(bad_request(format!(
            "{field} is not a valid ISO8601 timestamp"
        )));
    }
    let Some(base_seconds) = parse_esi_time(&format!("{base}Z")) else {
        return Err(bad_request(format!(
            "{field} is not a valid ISO8601 timestamp"
        )));
    };
    let suffix = &raw[zone..];
    let seconds = if suffix == "Z" {
        i64::from(base_seconds)
    } else if suffix.len() == 6 {
        let sign = if suffix.starts_with('+') {
            1_i64
        } else {
            -1_i64
        };
        let Ok(hours) = suffix[1..3].parse::<i64>() else {
            return Err(bad_request(format!(
                "{field} is not a valid ISO8601 timestamp"
            )));
        };
        let Ok(minutes) = suffix[4..6].parse::<i64>() else {
            return Err(bad_request(format!(
                "{field} is not a valid ISO8601 timestamp"
            )));
        };
        if suffix.as_bytes()[3] != b':' || hours > 23 || minutes > 59 {
            return Err(bad_request(format!(
                "{field} is not a valid ISO8601 timestamp"
            )));
        }
        i64::from(base_seconds) - sign * (hours * 3_600 + minutes * 60)
    } else {
        return Err(bad_request(format!(
            "{field} is not a valid ISO8601 timestamp"
        )));
    };
    u32::try_from(seconds)
        .map_err(|_| bad_request(format!("{field} is not a valid ISO8601 timestamp")))
}

fn search_ids(value: Option<&Value>, field: &str) -> Result<Vec<u64>, ApiError> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return Ok(Vec::new());
    };
    let Some(values) = value.as_array() else {
        return Err(bad_request(format!("{field} must be an array")));
    };
    if values.len() > 15 {
        return Err(bad_request(format!("{field} exceeds 15 entries")));
    }
    let mut output = Vec::with_capacity(values.len());
    for value in values {
        let Some(number) = json_number(value) else {
            return Err(bad_request(format!("{field} contains invalid id: {value}")));
        };
        if number <= 0.0 || number.trunc() != number {
            return Err(bad_request(format!("{field} contains invalid id: {value}")));
        }
        let id = number as u64;
        if !output.contains(&id) {
            output.push(id);
        }
    }
    Ok(output)
}

#[axum::debug_handler]
async fn killmail_search(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<KillmailSearchBody>, JsonRejection>,
) -> Result<Response, ApiError> {
    let request = request_from_headers(&headers);
    let Json(body) = body.map_err(|_| bad_request("Invalid JSON body"))?;
    if body.from.is_none() || body.to.is_none() {
        return Err(bad_request("from and to are required"));
    }
    let from = search_timestamp(body.from.as_ref(), "from")?;
    let to = search_timestamp(body.to.as_ref(), "to")?;
    if from >= to {
        return Err(bad_request("from must be before to"));
    }
    if u64::from(to) - u64::from(from) > 7 * 86_400 {
        return Err(bad_request("Time window cannot exceed 7 days"));
    }
    let limit = body
        .limit
        .as_ref()
        .and_then(json_number)
        .filter(|limit| *limit > 0.0)
        .map_or(100, |limit| limit.floor().min(100.0) as usize);
    let after = match body.after.as_ref().filter(|value| !value.is_null()) {
        Some(value) => {
            let number = json_number(value)
                .filter(|number| *number > 0.0 && number.trunc() == *number)
                .ok_or_else(|| bad_request("after must be a positive integer"))?;
            Some(number as u64)
        }
        None => None,
    };
    let system_ids = search_ids(body.system_ids.as_ref(), "system_ids")?;
    let constellation_ids = search_ids(body.constellation_ids.as_ref(), "constellation_ids")?;
    let region_ids = search_ids(body.region_ids.as_ref(), "region_ids")?;
    let character_ids = search_ids(body.character_ids.as_ref(), "character_ids")?;
    let corporation_ids = search_ids(body.corporation_ids.as_ref(), "corporation_ids")?;
    let alliance_ids = search_ids(body.alliance_ids.as_ref(), "alliance_ids")?;
    let active = [
        &system_ids,
        &constellation_ids,
        &region_ids,
        &character_ids,
        &corporation_ids,
        &alliance_ids,
    ]
    .into_iter()
    .filter(|ids| !ids.is_empty())
    .count();
    if active > 3 {
        return Err(bad_request(
            "Cannot combine more than 3 filter categories per request",
        ));
    }
    let page = Page {
        limit: limit.max(1),
        after: None,
        before: after,
        order: SearchOrder::Desc,
    };
    let params = SearchParams {
        from: Some(from),
        to: Some(to),
        system: system_ids,
        constellation: constellation_ids,
        region: region_ids,
        character: character_ids,
        corporation: corporation_ids,
        alliance: alliance_ids,
        ..Default::default()
    };
    let records = page_records(&state, params, page, |_| true).await?;
    let data = records
        .records
        .iter()
        .map(|record| state.compat.eve_esi_json(record).map_err(store_error))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(schema_response(
        &request,
        "killmail-search-response",
        page_envelope(data, records.has_more, records.cursor),
    ))
}

#[derive(Clone, Copy)]
enum EntityKind {
    Character,
    Corporation,
    Alliance,
}

async fn entity_killmails(
    state: AppState,
    id: String,
    query: Result<Query<ListQuery>, QueryRejection>,
    request: Request,
    kind: EntityKind,
    role: Role,
    schema: &str,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let Query(query) = query.map_err(|error| bad_request(error.to_string()))?;
    let page = Page::from_query(&query);
    let mut params = SearchParams {
        role,
        ..Default::default()
    };
    match kind {
        EntityKind::Character => params.character = vec![u64::from(id)],
        EntityKind::Corporation => params.corporation = vec![u64::from(id)],
        EntityKind::Alliance => params.alliance = vec![u64::from(id)],
    }
    let records = page_records(&state, params, page, |_| true).await?;
    let data = records
        .records
        .iter()
        .map(|record| state.compat.eve_esi_json(record).map_err(store_error))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(schema_response(
        &request,
        schema,
        page_envelope(data, records.has_more, records.cursor),
    ))
}

macro_rules! entity_route {
    ($name:ident, $kind:expr, $role:expr, $schema:literal) => {
        async fn $name(
            State(state): State<AppState>,
            Path(id): Path<String>,
            query: Result<Query<ListQuery>, QueryRejection>,
            request: Request,
        ) -> Result<Response, ApiError> {
            entity_killmails(state, id, query, request, $kind, $role, $schema).await
        }
    };
}

entity_route!(
    character_kills,
    EntityKind::Character,
    Role::Attacker,
    "character-kills-response"
);
entity_route!(
    character_losses,
    EntityKind::Character,
    Role::Victim,
    "character-losses-response"
);
entity_route!(
    corporation_kills,
    EntityKind::Corporation,
    Role::Attacker,
    "corporation-kills-response"
);
entity_route!(
    corporation_losses,
    EntityKind::Corporation,
    Role::Victim,
    "corporation-losses-response"
);
entity_route!(
    alliance_kills,
    EntityKind::Alliance,
    Role::Attacker,
    "alliance-kills-response"
);
entity_route!(
    alliance_losses,
    EntityKind::Alliance,
    Role::Victim,
    "alliance-losses-response"
);

async fn location_kills(
    state: AppState,
    id: String,
    query: Result<Query<ListQuery>, QueryRejection>,
    request: Request,
    path: Option<crate::search::PathFilter>,
    schema: &str,
) -> Result<Response, ApiError> {
    let id = u64::from(parse_id(&id)?);
    let Query(query) = query.map_err(|error| bad_request(error.to_string()))?;
    let page = Page::from_query(&query);
    let mut params = SearchParams::default();
    match path {
        Some(crate::search::PathFilter::System(_)) => params.system = vec![id],
        Some(crate::search::PathFilter::Region(_)) => params.region = vec![id],
        Some(crate::search::PathFilter::Constellation(_)) => params.constellation = vec![id],
        _ => unreachable!("location kill routes have a location filter"),
    }
    let records = page_records(&state, params, page, |_| true).await?;
    let data = records
        .records
        .iter()
        .map(|record| summary_value(state.compat.dims(), record))
        .collect();
    Ok(schema_response(
        &request,
        schema,
        page_envelope(data, records.has_more, records.cursor),
    ))
}

macro_rules! location_route {
    ($name:ident, $filter:expr, $schema:literal) => {
        async fn $name(
            State(state): State<AppState>,
            Path(id): Path<String>,
            query: Result<Query<ListQuery>, QueryRejection>,
            request: Request,
        ) -> Result<Response, ApiError> {
            location_kills(state, id, query, request, Some($filter(0)), $schema).await
        }
    };
}

location_route!(
    system_kills,
    crate::search::PathFilter::System,
    "sde-system-kills-response"
);
location_route!(
    region_kills,
    crate::search::PathFilter::Region,
    "sde-region-kills-response"
);
location_route!(
    constellation_kills,
    crate::search::PathFilter::Constellation,
    "sde-constellation-kills-response"
);

async fn history(
    State(state): State<AppState>,
    query: Result<Query<HistoryQuery>, QueryRejection>,
    request: Request,
) -> Result<Response, ApiError> {
    let Query(query) = query.map_err(|error| bad_request(error.to_string()))?;
    let current_year = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .min(u64::from(u32::MAX)) as u32;
    let current_year = rfc3339_millis(current_year)[0..4]
        .parse::<u32>()
        .expect("current year");
    let year = query
        .year
        .as_deref()
        .and_then(|year| year.parse::<u32>().ok())
        .unwrap_or(current_year);
    let bounds = (|| {
        let start = parse_esi_time(&format!("{year:04}-01-01T00:00:00Z"))?;
        let end = parse_esi_time(&format!("{:04}-01-01T00:00:00Z", year + 1))?;
        Some((start, end))
    })();
    let counts = state
        .analytics()?
        .history_counts(bounds.map(|(start, _)| start), bounds.map(|(_, end)| end))
        .await?;
    let data: Vec<Value> = counts
        .into_iter()
        .map(|(day, count)| {
            let timestamp = rfc3339_millis(day.saturating_mul(86_400));
            json!({"date": &timestamp[..10], "count": count})
        })
        .collect();
    Ok(schema_response(
        &request,
        "history-response",
        json!({"data": data}),
    ))
}

#[derive(Default, Deserialize)]
struct HistoryQuery {
    year: Option<String>,
}

async fn history_latest(
    State(state): State<AppState>,
    request: Request,
) -> Result<Response, ApiError> {
    let high = state.store.high_seq().await.map_err(store_error)?;
    let mut after = high;
    let mut events = Vec::new();
    while events.len() < 10_000 {
        let start = after.saturating_sub(10_000);
        let limit = usize::try_from(after - start).unwrap_or(10_000);
        let batch = state
            .store
            .events_after(start, limit)
            .await
            .map_err(store_error)?;
        if batch.is_empty() {
            break;
        }
        events.extend(
            batch
                .into_iter()
                .filter(|event| event.kind == EventKind::Record),
        );
        after = start;
        if start == 0 {
            break;
        }
    }
    events.sort_by_key(|event| event.seq);
    if events.len() > 10_000 {
        events.drain(..events.len() - 10_000);
    }
    let mut data = Map::new();
    for event in events {
        if let Some(record) = load_record(&state, event.id).await? {
            data.insert(event.id.to_string(), record.record.hash.to_hex().into());
        }
    }
    Ok(schema_response(
        &request,
        "history-latest-response",
        json!({"data": data}),
    ))
}

async fn history_date(
    State(state): State<AppState>,
    Path(date): Path<String>,
    request: Request,
) -> Result<Response, ApiError> {
    let compact = date.strip_suffix(".json").unwrap_or(&date);
    if compact.len() == 8 && compact.bytes().all(|byte| byte.is_ascii_digit()) {
        return crate::zkill::history(State(state), Path(format!("{compact}.json"))).await;
    }
    let start =
        parse_date(&date).ok_or_else(|| bad_request("Invalid date format, use YYYY-MM-DD"))?;
    let end = start
        .checked_add(86_400)
        .ok_or_else(|| bad_request("Invalid date format, use YYYY-MM-DD"))?;
    let params = SearchParams {
        from: Some(start),
        to: Some(end),
        order: SearchOrder::Asc,
        ..Default::default()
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
    let mut data = Map::new();
    for record in records {
        data.insert(
            record.record.id.0.to_string(),
            record.record.hash.to_hex().into(),
        );
    }
    Ok(schema_response(
        &request,
        "history-date-response",
        json!({"data": data}),
    ))
}

fn parse_date(date: &str) -> Option<u32> {
    if date.len() != 10 {
        return None;
    }
    parse_esi_time(&format!("{date}T00:00:00Z"))
}

#[derive(Debug, Deserialize)]
struct ResolveBody {
    names: Vec<String>,
    #[serde(rename = "type")]
    kind: Option<String>,
}

fn resolve_name(dims: &Dims, kind: &str, name: &str) -> Option<(u64, String)> {
    let matches = |candidate: &str| candidate.eq_ignore_ascii_case(name);
    match kind {
        "system" => dims.systems.iter().find_map(|(id, (_, _, system))| {
            matches(system).then_some((u64::from(*id), system.clone()))
        }),
        "region" => dims
            .regions
            .iter()
            .find_map(|(id, region)| matches(region).then_some((u64::from(*id), region.clone()))),
        "constellation" => dims
            .constellations
            .iter()
            .find_map(|(id, (_, constellation))| {
                matches(constellation).then_some((u64::from(*id), constellation.clone()))
            }),
        "ship" | "item" => dims.types.iter().find_map(|(id, (group, item))| {
            let category = dims.group(*group).map_or(0, |group| group.category_id);
            (matches(item) && (kind == "item" || category == 6))
                .then_some((u64::from(*id), item.clone()))
        }),
        "character" | "corporation" | "alliance" | "faction" => None,
        _ => None,
    }
}

#[axum::debug_handler]
async fn resolve(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<ResolveBody>, JsonRejection>,
) -> Result<Response, ApiError> {
    let request = request_from_headers(&headers);
    let Json(body) = body.map_err(|_| bad_request("Invalid JSON body"))?;
    if body.names.is_empty() {
        return Err(bad_request("Missing names array"));
    }
    if body.names.len() > 100 {
        return Err(bad_request("Maximum 100 names per request"));
    }
    let kind = body.kind.as_deref().unwrap_or("character");
    if !matches!(
        kind,
        "character"
            | "corporation"
            | "alliance"
            | "system"
            | "region"
            | "constellation"
            | "faction"
            | "ship"
            | "item"
    ) {
        return Err(bad_request(
            "type must be character, corporation, alliance, system, region, constellation, faction, ship, or item",
        ));
    }
    let mut resolved = 0;
    let results = body
        .names
        .iter()
        .map(|name| {
            let found = resolve_name(state.compat.dims(), kind, name);
            if found.is_some() {
                resolved += 1;
            }
            json!({
                "name": name,
                "id": found.as_ref().map(|(id, _)| *id),
                "resolved_name": found.map(|(_, name)| name),
            })
        })
        .collect::<Vec<_>>();
    Ok(schema_response(
        &request,
        "resolve-response",
        json!({
            "type": kind,
            "results": results,
            "resolved": resolved,
            "unresolved": body.names.len() - resolved,
        }),
    ))
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct SearchQuery {
    pub q: Option<String>,
    pub r#type: Option<String>,
    pub limit: Option<usize>,
}

struct UniversalHit<'a> {
    id: u64,
    name: &'a str,
    kind: &'static str,
    score: u8,
}

fn search_score(name: &str, query: &str) -> Option<u8> {
    let name = name.to_lowercase();
    if name == query {
        Some(0)
    } else if name.starts_with(query) {
        Some(1)
    } else if query.chars().count() >= 3 && name.contains(query) {
        Some(2)
    } else {
        None
    }
}

fn search_type_rank(kind: &str) -> u8 {
    match kind {
        "ship" | "shipgroup" | "item" | "group" => 1,
        "region" | "constellation" => 2,
        "system" => 3,
        "faction" => 4,
        "alliance" => 5,
        "corporation" => 6,
        "character" => 7,
        _ => 99,
    }
}

pub(crate) async fn universal_search(
    State(state): State<AppState>,
    Query(query): Query<SearchQuery>,
    request: Request,
) -> Result<Response, ApiError> {
    let start = Instant::now();
    let raw = query.q.as_deref().unwrap_or_default().trim();
    if raw.is_empty() {
        return Err(bad_request("Missing ?q= parameter"));
    }
    let query_lower = raw.to_lowercase();
    let limit = query.limit.unwrap_or(25).clamp(1, 50);
    let types = query
        .r#type
        .as_deref()
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|kind| !kind.is_empty())
        .collect::<BTreeSet<_>>();
    let wants = |kind: &str| types.is_empty() || types.contains(kind);
    let dims = state.compat.dims();
    let mut hits = Vec::<UniversalHit<'_>>::new();
    if wants("ship") || wants("item") {
        for (id, (group_id, name)) in &dims.types {
            let Some(score) = search_score(name, &query_lower) else {
                continue;
            };
            let category = dims.group(*group_id).map_or(0, |group| group.category_id);
            let kind = if category == 6 { "ship" } else { "item" };
            if wants(kind) {
                hits.push(UniversalHit {
                    id: u64::from(*id),
                    name,
                    kind,
                    score,
                });
            }
        }
    }
    if wants("group") || wants("shipgroup") {
        for (id, (category_id, name)) in &dims.groups {
            let Some(score) = search_score(name, &query_lower) else {
                continue;
            };
            let kind = if *category_id == 6 {
                "shipgroup"
            } else {
                "group"
            };
            if (kind == "shipgroup" || *category_id == 7) && wants(kind) {
                hits.push(UniversalHit {
                    id: u64::from(*id),
                    name,
                    kind,
                    score,
                });
            }
        }
    }
    if wants("system") {
        for (id, (_, _, name)) in &dims.systems {
            if let Some(score) = search_score(name, &query_lower) {
                hits.push(UniversalHit {
                    id: u64::from(*id),
                    name,
                    kind: "system",
                    score,
                });
            }
        }
    }
    if wants("region") {
        for (id, name) in &dims.regions {
            if let Some(score) = search_score(name, &query_lower) {
                hits.push(UniversalHit {
                    id: u64::from(*id),
                    name,
                    kind: "region",
                    score,
                });
            }
        }
    }
    if wants("constellation") {
        for (id, (_, name)) in &dims.constellations {
            if let Some(score) = search_score(name, &query_lower) {
                hits.push(UniversalHit {
                    id: u64::from(*id),
                    name,
                    kind: "constellation",
                    score,
                });
            }
        }
    }
    hits.sort_by(|left, right| {
        left.score
            .cmp(&right.score)
            .then_with(|| search_type_rank(left.kind).cmp(&search_type_rank(right.kind)))
            .then_with(|| left.name.cmp(right.name))
            .then_with(|| left.id.cmp(&right.id))
    });
    hits.truncate(limit);
    let mut counts = BTreeMap::<&str, usize>::new();
    let data = hits
        .into_iter()
        .map(|hit| {
            *counts.entry(hit.kind).or_default() += 1;
            json!({
                "id": format!("{}_{}", hit.kind, hit.id),
                "name": hit.name,
                "ticker": null,
                "type": hit.kind,
            })
        })
        .collect::<Vec<_>>();
    Ok(schema_response(
        &request,
        "search-response",
        json!({
            "hits": data,
            "query": raw,
            "processingTimeMs": start.elapsed().as_millis() as u64,
            "total": counts.values().sum::<usize>(),
            "entityCounts": counts,
        }),
    ))
}

#[derive(Default, Deserialize)]
struct SdeQuery {
    region_id: Option<u32>,
    constellation_id: Option<u32>,
    group_id: Option<u32>,
    category_id: Option<u32>,
    name: Option<String>,
    after: Option<u32>,
    limit: Option<String>,
    #[serde(rename = "published")]
    _published: Option<String>,
}

fn sde_limit(query: &SdeQuery) -> usize {
    numeric(query.limit.as_deref(), 50.0)
        .floor()
        .clamp(1.0, 100.0) as usize
}

fn static_page(mut rows: Vec<(u64, Value)>, limit: usize) -> Value {
    let has_more = rows.len() > limit;
    rows.truncate(limit);
    let cursor = rows.last().map(|(id, _)| *id);
    page_envelope(
        rows.into_iter().map(|(_, value)| value).collect(),
        has_more,
        cursor,
    )
}

fn system_value(dims: &Dims, id: u32) -> Value {
    let system = dims
        .system(id)
        .expect("system value requires an existing system");
    json!({
        "solar_system_id": id,
        "system_name": system.name,
        "constellation_id": system.constellation_id,
        "constellation_name": dims.constellation(system.constellation_id).map(|(_, name)| name),
        "region_id": system.region_id,
        "region_name": dims.region_name(system.region_id),
        "security": dims.security(id).unwrap_or(0.0),
        "security_class": null,
    })
}

async fn sde_systems(
    State(state): State<AppState>,
    query: Result<Query<SdeQuery>, QueryRejection>,
    request: Request,
) -> Result<Response, ApiError> {
    let Query(query) = query.map_err(|error| bad_request(error.to_string()))?;
    let dims = state.compat.dims();
    let prefix = query
        .name
        .as_deref()
        .unwrap_or_default()
        .trim()
        .to_lowercase();
    let rows = dims
        .systems
        .keys()
        .filter(|id| query.after.is_none_or(|after| **id > after))
        .filter(|id| {
            query.region_id.is_none_or(|region| {
                region == 0
                    || dims
                        .system(**id)
                        .is_some_and(|system| system.region_id == region)
            })
        })
        .filter(|id| {
            query.constellation_id.is_none_or(|constellation| {
                constellation == 0
                    || dims
                        .system(**id)
                        .is_some_and(|system| system.constellation_id == constellation)
            })
        })
        .filter(|id| {
            prefix.is_empty()
                || dims
                    .system(**id)
                    .is_some_and(|system| system.name.to_lowercase().starts_with(&prefix))
        })
        .take(sde_limit(&query) + 1)
        .map(|id| (u64::from(*id), system_value(dims, *id)))
        .collect();
    Ok(schema_response(
        &request,
        "sde-systems-response",
        static_page(rows, sde_limit(&query)),
    ))
}

async fn sde_system(
    State(state): State<AppState>,
    Path(id): Path<String>,
    request: Request,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let dims = state.compat.dims();
    if dims.system(id).is_none() {
        return Err(not_found("Solar system not found"));
    }
    Ok(schema_response(
        &request,
        "sde-system-response",
        system_value(dims, id),
    ))
}

fn region_value(dims: &Dims, id: u32) -> Value {
    json!({
        "region_id": id,
        "name": dims.region_name(id),
        "description": null,
        "faction_id": null,
        "faction_name": null,
    })
}

async fn sde_regions(State(state): State<AppState>, request: Request) -> Response {
    let dims = state.compat.dims();
    let mut rows = dims.regions.iter().collect::<Vec<_>>();
    rows.sort_by(|left, right| left.1.cmp(right.1).then_with(|| left.0.cmp(right.0)));
    let data = rows
        .into_iter()
        .map(|(id, _)| region_value(dims, *id))
        .collect::<Vec<_>>();
    schema_response(&request, "sde-regions-response", json!({"data": data}))
}

async fn sde_region(
    State(state): State<AppState>,
    Path(id): Path<String>,
    request: Request,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let dims = state.compat.dims();
    if dims.region_name(id).is_none() {
        return Err(not_found("Region not found"));
    }
    Ok(schema_response(
        &request,
        "sde-region-response",
        region_value(dims, id),
    ))
}

fn constellation_value(dims: &Dims, id: u32) -> Value {
    let (region, name) = dims.constellation(id).expect("constellation exists");
    json!({
        "constellation_id": id,
        "constellation_name": name,
        "region_id": region,
        "region_name": dims.region_name(region),
        "faction_id": null,
    })
}

async fn sde_constellations(
    State(state): State<AppState>,
    query: Result<Query<SdeQuery>, QueryRejection>,
    request: Request,
) -> Result<Response, ApiError> {
    let Query(query) = query.map_err(|error| bad_request(error.to_string()))?;
    let dims = state.compat.dims();
    let mut rows = dims
        .constellations
        .iter()
        .filter(|(_, (region, _))| {
            query
                .region_id
                .is_none_or(|wanted| wanted == 0 || wanted == *region)
        })
        .collect::<Vec<_>>();
    rows.sort_by(|left, right| left.1.1.cmp(&right.1.1).then_with(|| left.0.cmp(right.0)));
    let data = rows
        .into_iter()
        .map(|(id, _)| constellation_value(dims, *id))
        .collect::<Vec<_>>();
    Ok(schema_response(
        &request,
        "sde-constellations-response",
        json!({"data": data}),
    ))
}

async fn sde_constellation(
    State(state): State<AppState>,
    Path(id): Path<String>,
    request: Request,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let dims = state.compat.dims();
    if dims.constellation(id).is_none() {
        return Err(not_found("Constellation not found"));
    }
    Ok(schema_response(
        &request,
        "sde-constellation-response",
        constellation_value(dims, id),
    ))
}

fn type_value(dims: &Dims, id: u32) -> Value {
    let info = dims.type_info(id).expect("type exists");
    let group = dims.group(info.group_id);
    let category = group.map_or(0, |group| group.category_id);
    json!({
        "type_id": id,
        "name": info.name,
        "description": null,
        "group_id": info.group_id,
        "group_name": group.map(|group| group.name),
        "category_id": category,
        "category_name": dims.category_name(category),
        "meta_group_id": dims.meta_group(id),
        "market_group_id": null,
        "mass": null,
        "volume": null,
        "capacity": null,
        "base_price": null,
        "published": dims.is_published(id),
    })
}

async fn sde_types(
    State(state): State<AppState>,
    query: Result<Query<SdeQuery>, QueryRejection>,
    request: Request,
) -> Result<Response, ApiError> {
    let Query(query) = query.map_err(|error| bad_request(error.to_string()))?;
    let dims = state.compat.dims();
    let prefix = query
        .name
        .as_deref()
        .unwrap_or_default()
        .trim()
        .to_lowercase();
    let rows = dims
        .types
        .keys()
        .filter(|id| query.after.is_none_or(|after| **id > after))
        .filter(|id| {
            query.group_id.is_none_or(|group| {
                group == 0
                    || dims
                        .type_info(**id)
                        .is_some_and(|info| info.group_id == group)
            })
        })
        .filter(|id| {
            query
                .category_id
                .is_none_or(|category| category == 0 || dims.type_hierarchy(**id).1 == category)
        })
        .filter(|id| {
            prefix.is_empty()
                || dims
                    .type_info(**id)
                    .is_some_and(|info| info.name.to_lowercase().starts_with(&prefix))
        })
        .take(sde_limit(&query) + 1)
        .map(|id| (u64::from(*id), type_value(dims, *id)))
        .collect();
    Ok(schema_response(
        &request,
        "sde-types-response",
        static_page(rows, sde_limit(&query)),
    ))
}

async fn sde_type(
    State(state): State<AppState>,
    Path(id): Path<String>,
    request: Request,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let dims = state.compat.dims();
    if dims.type_info(id).is_none() {
        return Err(not_found("Type not found"));
    }
    Ok(schema_response(
        &request,
        "sde-type-response",
        type_value(dims, id),
    ))
}

fn group_value(dims: &Dims, id: u32) -> Value {
    let group = dims.group(id).expect("group exists");
    json!({
        "group_id": id,
        "name": group.name,
        "category_id": group.category_id,
        "category_name": dims.category_name(group.category_id),
        "published": dims.is_published(id),
        "icon_id": null,
    })
}

async fn sde_groups(
    State(state): State<AppState>,
    query: Result<Query<SdeQuery>, QueryRejection>,
    request: Request,
) -> Result<Response, ApiError> {
    let Query(query) = query.map_err(|error| bad_request(error.to_string()))?;
    let dims = state.compat.dims();
    let rows = dims
        .groups
        .keys()
        .filter(|id| query.after.is_none_or(|after| **id > after))
        .filter(|id| {
            query.category_id.is_none_or(|category| {
                category == 0
                    || dims
                        .group(**id)
                        .is_some_and(|group| group.category_id == category)
            })
        })
        .take(sde_limit(&query) + 1)
        .map(|id| (u64::from(*id), group_value(dims, *id)))
        .collect();
    Ok(schema_response(
        &request,
        "sde-groups-response",
        static_page(rows, sde_limit(&query)),
    ))
}

async fn sde_group(
    State(state): State<AppState>,
    Path(id): Path<String>,
    request: Request,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let dims = state.compat.dims();
    if dims.group(id).is_none() {
        return Err(not_found("Group not found"));
    }
    Ok(schema_response(
        &request,
        "sde-group-response",
        group_value(dims, id),
    ))
}

fn category_value(dims: &Dims, id: u32) -> Value {
    json!({"category_id": id, "name": dims.category_name(id), "published": true})
}

async fn sde_categories(State(state): State<AppState>, request: Request) -> Response {
    let dims = state.compat.dims();
    let mut rows = dims.categories.iter().collect::<Vec<_>>();
    rows.sort_by(|left, right| left.1.cmp(right.1).then_with(|| left.0.cmp(right.0)));
    let data = rows
        .into_iter()
        .map(|(id, _)| category_value(dims, *id))
        .collect::<Vec<_>>();
    schema_response(&request, "sde-categories-response", json!({"data": data}))
}

async fn sde_category(
    State(state): State<AppState>,
    Path(id): Path<String>,
    request: Request,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let dims = state.compat.dims();
    if dims.category_name(id).is_none() {
        return Err(not_found("Category not found"));
    }
    Ok(schema_response(
        &request,
        "sde-category-response",
        category_value(dims, id),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use kb_core::{
        compat::CompatBuilder,
        extract::ESI_KILLMAIL_FAMILY,
        ids::Hash20,
        store::{FormatInfo, FormatOrigin, Record},
    };
    use std::sync::Arc;

    fn test_dims() -> Dims {
        let mut dims = Dims::new(1);
        dims.systems.insert(30000142, (1, 10000002, "Jita".into()));
        dims.security.insert(30000142, 0.9);
        dims.constellations.insert(1, (10000002, "Kimotoro".into()));
        dims.regions.insert(10000002, "The Forge".into());
        for (id, group, name) in [
            (587, 25, "Rifter"),
            (30, 30, "Titan"),
            (100, 7, "Module"),
            (101, 8, "Charge"),
            (102, 18, "Drone"),
        ] {
            dims.types.insert(id, (group, name.into()));
        }
        for (id, category, name) in [
            (25, 6, "Frigate"),
            (30, 6, "Titan"),
            (7, 7, "Module"),
            (8, 8, "Charge"),
            (18, 18, "Drone"),
        ] {
            dims.groups.insert(id, (category, name.into()));
        }
        dims.categories.insert(6, "Ship".into());
        dims.meta_groups.insert(587, 2);
        dims
    }

    fn test_record() -> CompatRecord {
        let body = json!({
            "killmail_id": 42,
            "killmail_time": "2020-01-02T03:04:05Z",
            "solar_system_id": 30000142,
            "victim": {
                "character_id": 7,
                "corporation_id": 8,
                "ship_type_id": 587,
                "damage_taken": 100,
                "items": [
                    {"item_type_id": 100, "flag": 27, "quantity_dropped": 1},
                    {"item_type_id": 101, "flag": 27, "quantity_destroyed": 1},
                    {"item_type_id": 102, "flag": 87, "quantity_destroyed": 2}
                ]
            },
            "attackers": [{"character_id": 9, "ship_type_id": 30, "damage_done": 100, "final_blow": true}]
        });
        CompatBuilder::new(Arc::new(test_dims()))
            .build(
                Record::new(42, Hash20([1; 20]), 1, serde_json::to_vec(&body).unwrap()),
                FormatInfo::new(1, ESI_KILLMAIL_FAMILY, None, FormatOrigin::Esi),
            )
            .unwrap()
    }

    #[test]
    fn summary_emits_required_nullable_fields_and_dimension_names() {
        let dims = test_dims();
        let record = test_record();
        let value = summary_value(&dims, &record);
        assert_eq!(value["ship_name"], "Rifter");
        assert_eq!(value["ship_group_name"], "Frigate");
        assert_eq!(value["solar_system_name"], "Jita");
        assert_eq!(value["constellation_name"], "Kimotoro");
        assert_eq!(value["region_name"], "The Forge");
        assert_eq!(value["final_blow_ship_name"], "Titan");
        assert_eq!(value["meta_group_id"], 2);
        for field in [
            "ship_market_path",
            "victim_character_name",
            "victim_corporation_name",
            "victim_alliance_name",
            "final_blow_character_name",
            "final_blow_corporation_name",
            "final_blow_alliance_name",
        ] {
            assert!(value.get(field).is_some_and(Value::is_null), "{field}");
        }
        assert_eq!(value["killmail_time"], "2020-01-02T03:04:05.000Z");
    }

    #[test]
    fn fitting_and_editor_fit_use_real_items_and_charges() {
        let dims = test_dims();
        let record = test_record();
        let fitting = fitting_value(&dims, &record);
        assert_eq!(fitting["high"].as_array().unwrap().len(), 2);
        assert_eq!(fitting["drone"][0]["quantity"], 2);
        let editor = editor_fit_value(&dims, &record);
        assert_eq!(editor["shipTypeId"], 587);
        assert_eq!(editor["modules"][0]["charge_type_id"], 101);
        assert_eq!(editor["drones"][0]["type_id"], 102);
        let eft = eft_text(&dims, &record);
        assert!(eft.starts_with("[Rifter, Killmail #42]"));
        assert!(!eft.contains("Charge"));
    }

    #[test]
    fn pagination_clamps_and_before_takes_precedence() {
        let query = ListQuery {
            limit: Some("1".into()),
            after: Some("42".into()),
            before: Some("40".into()),
            ..Default::default()
        };
        let page = Page::from_query(&query);
        assert_eq!(page.limit, 10);
        assert_eq!(page.after, None);
        assert_eq!(page.before, Some(40));
        assert_eq!(page.order, SearchOrder::Desc);
        let query = ListQuery {
            limit: Some("1000".into()),
            ..Default::default()
        };
        assert_eq!(Page::from_query(&query).limit, 100);
        assert_eq!(
            Page::from_query(&ListQuery::default()).order,
            SearchOrder::Desc
        );
        let query = ListQuery {
            after: Some("40".into()),
            ..Default::default()
        };
        assert_eq!(Page::from_query(&query).order, SearchOrder::Asc);
    }

    #[test]
    fn item_type_filter_matches_killmail_items() {
        let record = test_record();
        assert!(item_type_matches(&record, &[100]));
        assert!(item_type_matches(&record, &[101, 102]));
        assert!(!item_type_matches(&record, &[103]));
        assert!(item_type_matches(&record, &[]));
        assert_eq!(item_type_filter(Some("100,102")).unwrap(), vec![100, 102]);
        assert!(item_type_filter(Some("invalid")).is_err());
    }

    #[test]
    fn timestamps_and_nested_items_are_preserved() {
        assert_eq!(
            search_timestamp(Some(&json!("2020-01-02T04:04:05+01:00")), "from").unwrap(),
            parse_esi_time("2020-01-02T03:04:05Z").unwrap()
        );
        assert_eq!(
            parse_date("2020-02-29"),
            parse_esi_time("2020-02-29T00:00:00Z")
        );
        assert_eq!(parse_date("2019-02-29"), None);
        let record = test_record();
        let (parents, containers) = parent_indexes(&record);
        assert_eq!(parents, vec![None, None, None]);
        assert_eq!(containers, vec![false, false, false]);
    }
}
