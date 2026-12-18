use crate::{
    compat::{scan, store_error},
    search::{Role as SearchRole, SearchParams},
    server::AppState,
};
use axum::{
    Router,
    body::Body,
    extract::{Path, RawQuery, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use kb_core::{
    compat::{CompatRecord, Space as CompatSpace},
    http::{ApiError, CacheControl, open_cors},
    time::{parse_esi_time, rfc3339},
};
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

const PAGE_SIZE: usize = 200;
const WITHHOLD_SECONDS: u32 = 300;
const MAX_PAST_SECONDS: u32 = 604_800;

/// zKillboard's read-only HTTP compatibility surface. The parent supplies
/// AppState; keeping this router stateful also makes the module usable alone.
pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/", get(search_root))
        .route("/api/{*modifiers}", get(search))
        .route("/api/stats/{kind}/{id}/", get(stats_redirect))
        .route("/api/stats/{kind}/{id}/{sort}/", get(stats))
        .route("/api/prices/{type_id}/", get(prices))
        .route("/api/prices/date/{date}/", get(prices_date))
        .route("/api/version/", get(version))
        .route("/api/recentactivity/", get(recent_activity))
        .route("/api/supers/", get(supers))
        .route("/api/related/{system}/{time}/", get(related))
        .route("/api/character-title/{id}/", get(character_title))
        .route("/api/history/raw/{date}", get(history_raw))
        .route("/api/history/raw/{date}/", get(history_raw))
        .route("/cache/bypass/healthcheck", get(health))
        .route("/cache/bypass/healthcheck/", get(health))
        .layer(open_cors())
}

async fn search_root(State(state): State<AppState>, query: RawQuery) -> Result<Response, ApiError> {
    search_impl(state, String::new(), query).await
}

async fn search(
    State(state): State<AppState>,
    Path(modifiers): Path<String>,
    query: RawQuery,
) -> Result<Response, ApiError> {
    search_impl(state, modifiers, query).await
}

async fn search_impl(
    state: AppState,
    modifiers: String,
    RawQuery(query): RawQuery,
) -> Result<Response, ApiError> {
    if query.as_deref().is_some_and(|query| !query.is_empty()) {
        return Ok(Response::builder()
            .status(StatusCode::FORBIDDEN)
            .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(Body::from(
                "403 Forbidden - Do not include a query string to evade cache",
            ))
            .expect("static response"));
    }
    let now = now_seconds();
    let spec = match QuerySpec::parse(&modifiers, now) {
        Ok(spec) => spec,
        Err(error) => return Ok(error_response(error)),
    };
    let pretty = spec.pretty;
    let page = spec.page;
    let predicate = |record: &CompatRecord| {
        if record.extracted.time > spec.now.saturating_sub(WITHHOLD_SECONDS) {
            return false;
        }
        if !spec.space_matches(record) {
            return false;
        }
        if !spec.entities.iter().all(|entity| {
            entity_matches(
                record,
                entity,
                spec.role,
                state.compat.dims(),
                spec.final_blow,
            )
        }) {
            return false;
        }
        if spec.solo && !record.zkb.solo {
            return false;
        }
        if spec.ganked
            && !(record.space() == CompatSpace::Highsec
                && !record.extracted.npc_only
                && !record.zkb.solo
                && record.extracted.attackers_count > 1)
        {
            return false;
        }
        if spec.awox.is_some_and(|value| value != record.zkb.awox) {
            return false;
        }
        if spec.npc.is_some_and(|value| value != record.zkb.npc) {
            return false;
        }
        if spec
            .label
            .as_deref()
            .is_some_and(|label| !record.zkb.labels.iter().any(|item| item == label))
        {
            return false;
        }
        if spec
            .min_isk
            .is_some_and(|value| record.zkb.total_value < value)
        {
            return false;
        }
        if spec
            .past_from
            .is_some_and(|from| record.extracted.time < from)
        {
            return false;
        }
        if spec
            .time_from
            .is_some_and(|from| record.extracted.time < from)
            || spec.time_to.is_some_and(|to| record.extracted.time >= to)
        {
            return false;
        }
        true
    };

    let mut records = if let Some(id) = spec.kill_id {
        state
            .compat
            .load(&state.store, id)
            .await
            .map_err(store_error)?
            .filter(|record| predicate(record))
            .into_iter()
            .collect::<Vec<_>>()
    } else {
        scan(
            &state.etl,
            &state.store,
            &state.compat,
            spec.params.clone(),
            Some(page.saturating_mul(PAGE_SIZE)),
            predicate,
        )
        .await?
    };
    let start = page.saturating_sub(1).saturating_mul(PAGE_SIZE);
    let mut values = Vec::with_capacity(PAGE_SIZE.min(records.len()));
    for record in records.drain(start.min(records.len())..) {
        if values.len() == PAGE_SIZE {
            break;
        }
        values.push(state.compat.zkill_json(&record).map_err(store_error)?);
    }
    Ok(json_response(
        Value::Array(values),
        pretty,
        CacheControl::public(3600),
    ))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Role {
    Any,
    Kills,
    Losses,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum EntityKind {
    Character,
    Corporation,
    Alliance,
    Faction,
    ShipType,
    Group,
    System,
    Constellation,
    Region,
    Location,
    War,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Entity {
    kind: EntityKind,
    id: u64,
}

#[derive(Clone, Debug)]
struct QuerySpec {
    params: SearchParams,
    role: Role,
    entities: Vec<Entity>,
    space: Option<Space>,
    solo: bool,
    ganked: bool,
    awox: Option<bool>,
    npc: Option<bool>,
    label: Option<String>,
    min_isk: Option<f64>,
    past_from: Option<u32>,
    year: Option<u32>,
    month: Option<u32>,
    time_from: Option<u32>,
    time_to: Option<u32>,
    page: usize,
    final_blow: bool,
    pretty: bool,
    kill_id: Option<u32>,
    now: u32,
}

impl QuerySpec {
    fn parse(input: &str, now: u32) -> Result<Self, String> {
        let mut spec = Self {
            params: SearchParams::default(),
            role: Role::Any,
            entities: Vec::new(),
            space: None,
            solo: false,
            ganked: false,
            awox: None,
            npc: None,
            label: None,
            min_isk: None,
            past_from: None,
            year: None,
            month: None,
            time_from: None,
            time_to: None,
            page: 1,
            final_blow: false,
            pretty: false,
            kill_id: None,
            now,
        };
        let input = input.trim_matches('/');
        if input.is_empty() {
            return Ok(spec);
        }
        let mut parts = input.split('/');
        while let Some(key) = parts.next() {
            match key {
                "" => return Err("Please remove the double slash // from the call".into()),
                "kills" => spec.role = Role::Kills,
                "losses" => spec.role = Role::Losses,
                "highsec" => spec.space = Some(Space::Highsec),
                "lowsec" => spec.space = Some(Space::Lowsec),
                "nullsec" => spec.space = Some(Space::Nullsec),
                "w-space" => spec.space = Some(Space::Wspace),
                "abyssal" => spec.space = Some(Space::Abyssal),
                "solo" => spec.solo = true,
                "ganked" => spec.ganked = true,
                "pretty" => spec.pretty = true,
                "finalblow-only" => {
                    require_entity(&spec)?;
                    spec.final_blow = true;
                }
                "awox" | "npc" => {
                    let value = next_value(&mut parts, key)?;
                    let value = match value {
                        "0" => false,
                        "1" => true,
                        _ => {
                            return Err(format!(
                                "Only values of 0 or 1 allowed with the {key} filter"
                            ));
                        }
                    };
                    if key == "awox" {
                        spec.awox = Some(value);
                    } else {
                        spec.npc = Some(value);
                    }
                }
                "label" => {
                    let label = next_value(&mut parts, key)?;
                    if !label.is_empty() && label != "all" {
                        spec.label = Some(label.to_owned());
                    }
                }
                "iskValue" => {
                    let value = next_value(&mut parts, key)?;
                    let value = parse_id(value)?;
                    if value % 500_000_000 != 0 {
                        return Err(format!("{value} is not a valid multiple of 5b ISK"));
                    }
                    spec.min_isk = Some(value as f64);
                }
                "pastSeconds" => {
                    require_entity(&spec)?;
                    let value = next_value(&mut parts, key)?;
                    let value = parse_id(value)?;
                    if value > MAX_PAST_SECONDS as u64 {
                        return Err("pastSeconds is limited to a max of 7 days".into());
                    }
                    if value % 3600 != 0 {
                        return Err(format!("{value} is not a valid entry for {key}"));
                    }
                    spec.past_from = Some(now.saturating_sub(value as u32));
                }
                "year" => {
                    require_entity(&spec)?;
                    let value = next_value(&mut parts, key)?;
                    let year = parse_id(value)?;
                    if year < 2007 || year > current_year(now) as u64 {
                        return Err(format!("{value} is not a valid entry for {key}"));
                    }
                    spec.year = Some(year as u32);
                }
                "month" => {
                    require_entity(&spec)?;
                    let value = next_value(&mut parts, key)?;
                    let month = parse_id(value)?;
                    if !(1..=12).contains(&month) {
                        return Err(format!("{value} is not a valid entry for {key}"));
                    }
                    spec.month = Some(month as u32);
                }
                "page" => {
                    require_entity(&spec)?;
                    let value = next_value(&mut parts, key)?;
                    let page = parse_id(value)?;
                    if page > 100 {
                        return Err("page value > 100 not allowed".into());
                    }
                    spec.page = page as usize;
                }
                "killID" => {
                    let value = next_value(&mut parts, key)?;
                    if spec.kill_id.is_some() {
                        return Err("duplicate key".into());
                    }
                    spec.kill_id = Some(
                        u32::try_from(parse_id(value)?)
                            .map_err(|_| format!("{value} is not a valid entry for {key}"))?,
                    );
                }
                "character" | "characterID" | "corporation" | "corporationID" | "alliance"
                | "allianceID" | "faction" | "factionID" | "ship" | "shipID" | "shipTypeID"
                | "group" | "groupID" | "system" | "systemID" | "solarSystemID"
                | "constellation" | "constellationID" | "region" | "regionID" | "location"
                | "locationID" | "warID" => {
                    let value = next_value(&mut parts, key)?;
                    if value.contains(',') {
                        return Err("Due to exccessive abuse, multiple values separated by commas are no longer supported".into());
                    }
                    let id = parse_id(value)?;
                    let kind = match key {
                        "character" | "characterID" => EntityKind::Character,
                        "corporation" | "corporationID" => EntityKind::Corporation,
                        "alliance" | "allianceID" => EntityKind::Alliance,
                        "faction" | "factionID" => EntityKind::Faction,
                        "ship" | "shipID" | "shipTypeID" => EntityKind::ShipType,
                        "group" | "groupID" => EntityKind::Group,
                        "system" | "systemID" | "solarSystemID" => EntityKind::System,
                        "constellation" | "constellationID" => EntityKind::Constellation,
                        "region" | "regionID" => EntityKind::Region,
                        "location" | "locationID" => EntityKind::Location,
                        "warID" => EntityKind::War,
                        _ => unreachable!(),
                    };
                    spec.entities.push(Entity { kind, id });
                    add_entity_to_params(&mut spec.params, kind, id);
                }
                "zkbOnly" | "no-attackers" | "no-items" | "asc" | "desc" | "json" => {
                    return Err(format!("{key} has been permanently disabled."));
                }
                "xml" => {
                    return Err(
                        "xml formatting has been deprecated and is no longer supported".into(),
                    );
                }
                "orderDirection" => {
                    return Err(
                        "orderDirection is no longer supported - sort it yourself :)".into(),
                    );
                }
                "limit" => {
                    let _ = next_value(&mut parts, key)?;
                    return Err("Due to abuse of the limit parameter to avoid caches the ability to modify limit has been revoked for all users".into());
                }
                "startTime" | "endTime" => {
                    let _ = next_value(&mut parts, key)?;
                    return Err(
                        "startTime/endTime no longer supported in api because of abuse".into(),
                    );
                }
                "beforeKillID" | "afterKillID" => {
                    let _ = next_value(&mut parts, key)?;
                    return Err(format!(
                        "{key} has been permanently disabled - please use page, RedisQ, the websocket, or the history endpoint instead."
                    ));
                }
                "top" | "topalltime" | "stats" | "daily" | "ranks" | "trophies" | "scanalyzer"
                | "wars" | "supers" | "corpstats" | "sov" | "reset" | "nolimit" | "api" => {}
                other => return Err(format!("{other} is an invalid parameter")),
            }
        }
        if spec.year.is_some() || spec.month.is_some() {
            let year = spec.year.unwrap_or_else(|| current_year(now));
            let month = spec.month.unwrap_or(1);
            spec.time_from = Some(month_start(year, month)?);
            spec.time_to = Some(next_month(year, spec.month.unwrap_or(12))?);
        }
        spec.params.role = match spec.role {
            Role::Any => SearchRole::Any,
            Role::Kills => SearchRole::Attacker,
            Role::Losses => SearchRole::Victim,
        };
        if spec.role != Role::Losses
            && spec
                .entities
                .iter()
                .any(|entity| entity.kind == EntityKind::Group)
        {
            // Native ship_group is victim-only; post-filtering also checks
            // attacker groups for kills and unrestricted involvement.
            spec.params.ship_group.clear();
        }
        let cutoff = spec.now.saturating_sub(WITHHOLD_SECONDS);
        spec.params.to = Some(cutoff.saturating_add(1));
        if let Some(from) = spec.past_from {
            spec.params.from = Some(from);
        }
        if let Some(from) = spec.time_from {
            spec.params.from = Some(spec.params.from.map_or(from, |old| old.max(from)));
        }
        if let Some(to) = spec.time_to {
            spec.params.to = Some(spec.params.to.map_or(to, |old| old.min(to)));
        }
        Ok(spec)
    }

    fn space_matches(&self, record: &CompatRecord) -> bool {
        let Some(space) = self.space else { return true };
        match space {
            Space::Highsec => record.space() == CompatSpace::Highsec,
            Space::Lowsec => record.space() == CompatSpace::Lowsec,
            Space::Nullsec => record.space() == CompatSpace::Nullsec,
            Space::Wspace => record.space() == CompatSpace::WSpace,
            Space::Abyssal => record.space() == CompatSpace::Abyssal,
        }
    }
}

fn next_value<'a>(parts: &mut impl Iterator<Item = &'a str>, key: &str) -> Result<&'a str, String> {
    parts
        .next()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| format!("{key} requires a value"))
}

fn require_entity(spec: &QuerySpec) -> Result<(), String> {
    if spec.entities.is_empty() {
        Err("Please provide an entity filter first.".into())
    } else {
        Ok(())
    }
}

fn parse_id(value: &str) -> Result<u64, String> {
    if value.starts_with('0') {
        return Err("Do not prefix values with 0".into());
    }
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(format!("{value} is not an integer"));
    }
    value
        .parse::<u64>()
        .map_err(|_| format!("{value} is not an integer"))
}

fn add_entity_to_params(params: &mut SearchParams, kind: EntityKind, id: u64) {
    match kind {
        EntityKind::Character => params.character.push(id),
        EntityKind::Corporation => params.corporation.push(id),
        EntityKind::Alliance => params.alliance.push(id),
        EntityKind::Faction => params.faction.push(id),
        EntityKind::ShipType => params.ship_type.push(id),
        EntityKind::Group => params.ship_group.push(id),
        EntityKind::System => params.system.push(id),
        EntityKind::Constellation => params.constellation.push(id),
        EntityKind::Region => params.region.push(id),
        EntityKind::Location => {}
        EntityKind::War => params.war.push(id),
    }
}

fn entity_matches(
    record: &CompatRecord,
    entity: &Entity,
    role: Role,
    dims: &Arc<kb_core::dims::Dims>,
    final_blow: bool,
) -> bool {
    let attacker = || {
        record.extracted.attackers.iter().any(|attacker| {
            (!final_blow || attacker.final_blow)
                && match entity.kind {
                    EntityKind::Character => attacker.character == Some(entity.id),
                    EntityKind::Corporation => attacker.corporation == Some(entity.id),
                    EntityKind::Alliance => attacker.alliance == Some(entity.id),
                    EntityKind::Faction => attacker.faction == Some(entity.id),
                    EntityKind::ShipType => attacker.ship_type == Some(entity.id),
                    EntityKind::Group => attacker.ship_type.is_some_and(|ship| {
                        u32::try_from(ship)
                            .ok()
                            .is_some_and(|ship| u64::from(dims.type_hierarchy(ship).0) == entity.id)
                    }),
                    _ => false,
                }
        })
    };
    let victim = || match entity.kind {
        EntityKind::Character => record.extracted.victim.character == Some(entity.id),
        EntityKind::Corporation => record.extracted.victim.corporation == Some(entity.id),
        EntityKind::Alliance => record.extracted.victim.alliance == Some(entity.id),
        EntityKind::Faction => record.extracted.victim.faction == Some(entity.id),
        EntityKind::ShipType => record.extracted.victim.ship_type == entity.id,
        EntityKind::Group => u64::from(record.extracted.victim.ship_group) == entity.id,
        EntityKind::System
        | EntityKind::Constellation
        | EntityKind::Region
        | EntityKind::Location
        | EntityKind::War => false,
    };
    let geography = match entity.kind {
        EntityKind::System => record.extracted.system == entity.id,
        EntityKind::Constellation => u64::from(record.extracted.constellation) == entity.id,
        EntityKind::Region => u64::from(record.extracted.region) == entity.id,
        EntityKind::Location => record.zkb.location_id == Some(entity.id),
        EntityKind::War => record.extracted.war == Some(entity.id),
        _ => false,
    };
    match role {
        Role::Any => geography || attacker() || victim(),
        Role::Kills => geography || attacker(),
        Role::Losses => geography || victim(),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Space {
    Highsec,
    Lowsec,
    Nullsec,
    Wspace,
    Abyssal,
}

fn month_start(year: u32, month: u32) -> Result<u32, String> {
    parse_esi_time(&format!("{year:04}-{month:02}-01T00:00:00Z"))
        .ok_or_else(|| format!("{year:04}-{month:02} is not a valid date"))
}

fn next_month(year: u32, month: u32) -> Result<u32, String> {
    if month == 12 {
        month_start(year + 1, 1)
    } else {
        month_start(year, month + 1)
    }
}

fn current_year(now: u32) -> u32 {
    rfc3339(now)[0..4].parse().expect("year from RFC3339")
}

fn now_seconds() -> u32 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| u32::try_from(duration.as_secs()).ok())
        .unwrap_or(u32::MAX)
}

fn error_response(message: impl Into<String>) -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "application/json; charset=utf-8"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        serde_json::to_string(&json!({ "error": message.into() })).expect("error JSON"),
    )
        .into_response()
}

fn json_response(value: Value, pretty: bool, cache: CacheControl) -> Response {
    let body = if pretty {
        serde_json::to_string_pretty(&value)
    } else {
        serde_json::to_string(&value)
    }
    .expect("JSON value is serializable");
    let mut response = (StatusCode::OK, body).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/json; charset=utf-8"),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, cache.header_value());
    response
}

async fn stats_redirect(
    State(_state): State<AppState>,
    Path((kind, id)): Path<(String, String)>,
) -> Response {
    (
        StatusCode::FOUND,
        [(header::LOCATION, format!("/api/stats/{kind}/{id}/kills/"))],
    )
        .into_response()
}

async fn stats(
    State(state): State<AppState>,
    Path((kind, id, sort)): Path<(String, String, String)>,
) -> Result<Response, ApiError> {
    let Some(entity_kind) = parse_entity_kind(&kind) else {
        return Ok(error_response(format!("{kind} is an invalid entity type")));
    };
    let id = match parse_id(&id) {
        Ok(id) => id,
        Err(error) => return Ok(error_response(error)),
    };
    if sort != "kills" && sort != "isk" {
        return Ok(error_response("sort must be kills or isk"));
    }
    let entity = Entity {
        kind: entity_kind,
        id,
    };
    let mut params = SearchParams::default();
    add_entity_to_params(&mut params, entity_kind, id);
    let records = scan(
        &state.etl,
        &state.store,
        &state.compat,
        params,
        None,
        |record| entity_matches(record, &entity, Role::Any, state.compat.dims(), false),
    )
    .await?;
    let mut destroyed = 0_u64;
    let mut lost = 0_u64;
    let mut isk_destroyed = 0.0_f64;
    let mut isk_lost = 0.0_f64;
    let mut points_destroyed = 0_u64;
    let mut points_lost = 0_u64;
    let mut top = Vec::<(u64, f64, u32)>::new();
    for record in &records {
        let is_kill = entity_matches(record, &entity, Role::Kills, state.compat.dims(), false);
        let is_loss = entity_matches(record, &entity, Role::Losses, state.compat.dims(), false);
        if is_kill {
            destroyed += 1;
            isk_destroyed += record.zkb.total_value;
            points_destroyed += u64::from(record.zkb.points);
        }
        if is_loss {
            lost += 1;
            isk_lost += record.zkb.total_value;
            points_lost += u64::from(record.zkb.points);
        }
        if is_kill || is_loss {
            top.push((
                record.extracted.id,
                record.zkb.total_value,
                record.record.ingested_at,
            ));
        }
    }
    top.sort_by(|left, right| {
        right
            .1
            .total_cmp(&left.1)
            .then_with(|| right.0.cmp(&left.0))
    });
    let top_isk = top
        .iter()
        .take(10)
        .map(|(id, _, _)| *id)
        .collect::<Vec<_>>();
    let mut info = json!({ "type": kind, "id": id });
    let name = match entity_kind {
        EntityKind::System => u32::try_from(id)
            .ok()
            .and_then(|id| state.compat.dims().system(id).map(|system| system.name)),
        EntityKind::Region => u32::try_from(id)
            .ok()
            .and_then(|id| state.compat.dims().region_name(id)),
        EntityKind::ShipType => u32::try_from(id)
            .ok()
            .and_then(|id| state.compat.dims().type_info(id).map(|ship| ship.name)),
        EntityKind::Group => u32::try_from(id)
            .ok()
            .and_then(|id| state.compat.dims().group(id).map(|group| group.name)),
        _ => None,
    };
    if let Some(name) = name {
        info["name"] = json!(name);
    }
    Ok(json_response(
        json!({
            "type": kind,
            "id": id,
            "shipsDestroyed": destroyed,
            "shipsLost": lost,
            "iskDestroyed": isk_destroyed,
            "iskLost": isk_lost,
            "pointsDestroyed": points_destroyed,
            "pointsLost": points_lost,
            "rankings": {},
            "activepvp": {},
            "groups": {},
            "info": info,
            "topLists": [],
            "topAllTime": [],
            "topListsSort": sort,
            "topIskKillIDs": top_isk,
        }),
        false,
        CacheControl::public(600),
    ))
}

fn parse_entity_kind(kind: &str) -> Option<EntityKind> {
    Some(match kind {
        "character" | "characterID" => EntityKind::Character,
        "corporation" | "corporationID" => EntityKind::Corporation,
        "alliance" | "allianceID" => EntityKind::Alliance,
        "faction" | "factionID" => EntityKind::Faction,
        "ship" | "shipID" | "shipTypeID" => EntityKind::ShipType,
        "group" | "groupID" => EntityKind::Group,
        "system" | "systemID" | "solarSystemID" => EntityKind::System,
        "constellation" | "constellationID" => EntityKind::Constellation,
        "region" | "regionID" => EntityKind::Region,
        _ => return None,
    })
}

async fn prices(State(state): State<AppState>, Path(type_id): Path<String>) -> Response {
    let id = match parse_id(&type_id) {
        Ok(id) => id,
        Err(error) => return error_response(error),
    };
    let mut values = Map::new();
    for date in state.compat.prices().dates().unwrap_or_default() {
        if let Some(price) = state.compat.prices().price_for_date(id, &date) {
            values.insert(date, json!(price));
        }
    }
    values.insert(
        "currentPrice".into(),
        json!(
            state
                .compat
                .prices()
                .current_price(id, now_seconds())
                .unwrap_or(0.01)
        ),
    );
    json_response(Value::Object(values), false, CacheControl::public(3600))
}

async fn prices_date(State(state): State<AppState>, Path(date): Path<String>) -> Response {
    let now = now_seconds();
    if parse_date(&date).is_none_or(|(start, _)| start > now) {
        return error_response("date is not a valid UTC date");
    }
    let prices = state
        .compat
        .prices()
        .load_day(&date)
        .ok()
        .flatten()
        .unwrap_or_default();
    let values = prices
        .into_iter()
        .map(|(id, price)| (id.to_string(), json!(price)))
        .collect();
    json_response(Value::Object(values), false, CacheControl::public(28_800))
}

async fn version() -> Response {
    json_response(
        json!({ "version": env!("CARGO_PKG_VERSION") }),
        false,
        CacheControl::public(3600),
    )
}

async fn recent_activity(State(state): State<AppState>) -> Result<Response, ApiError> {
    let now = now_seconds();
    let params = SearchParams {
        from: Some(now.saturating_sub(90 * 86_400)),
        to: Some(now.saturating_sub(WITHHOLD_SECONDS).saturating_add(1)),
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
    let mut characters = BTreeSet::new();
    let mut corporations = BTreeSet::new();
    let mut alliances = BTreeSet::new();
    let mut factions = BTreeSet::new();
    let mut ships = BTreeSet::new();
    let mut groups = BTreeSet::new();
    for record in &records {
        let victim = &record.extracted.victim;
        for (target, value) in [
            (&mut characters, victim.character),
            (&mut corporations, victim.corporation),
            (&mut alliances, victim.alliance),
            (&mut factions, victim.faction),
        ] {
            if let Some(value) = value.filter(|value| *value != 0) {
                target.insert(value);
            }
        }
        ships.insert(victim.ship_type);
        if victim.ship_group != 0 {
            groups.insert(u64::from(victim.ship_group));
        }
        for attacker in &record.extracted.attackers {
            for (target, value) in [
                (&mut characters, attacker.character),
                (&mut corporations, attacker.corporation),
                (&mut alliances, attacker.alliance),
                (&mut factions, attacker.faction),
            ] {
                if let Some(value) = value.filter(|value| *value != 0) {
                    target.insert(value);
                }
            }
            if let Some(ship) = attacker.ship_type {
                ships.insert(ship);
                if let Ok(ship) = u32::try_from(ship) {
                    let group = state.compat.dims().type_hierarchy(ship).0;
                    if group != 0 {
                        groups.insert(u64::from(group));
                    }
                }
            }
        }
    }
    Ok(json_response(
        json!({
            "characterID": characters,
            "corporationID": corporations,
            "allianceID": alliances,
            "factionID": factions,
            "shipTypeID": ships,
            "groupID": groups,
        }),
        false,
        CacheControl::public(600),
    ))
}

async fn supers() -> Response {
    json_response(
        json!({
            "titans": { "title": "Titans", "data": [] },
            "supercarriers": { "title": "Supercarriers", "data": [] },
        }),
        false,
        CacheControl::public(600),
    )
}

fn related_person(
    ship_type: Option<u64>,
    character: Option<u64>,
    corporation: Option<u64>,
    alliance: Option<u64>,
    is_victim: bool,
    final_blow: bool,
    dims: &kb_core::dims::Dims,
) -> Value {
    let ship_type = ship_type.and_then(|id| u32::try_from(id).ok());
    json!({
        "shipTypeID": ship_type,
        "characterID": character,
        "corporationID": corporation,
        "allianceID": alliance,
        "groupID": ship_type.map(|id| dims.type_hierarchy(id).0),
        "isVictim": is_victim,
        "finalBlow": final_blow,
        "shipName": ship_type.and_then(|id| dims.type_info(id)).map(|info| info.name),
        "groupName": ship_type.and_then(|id| dims.group(dims.type_hierarchy(id).0)).map(|group| group.name),
        "characterName": null,
        "corporationName": null,
        "allianceName": null,
    })
}

fn related_involved(record: &CompatRecord, dims: &kb_core::dims::Dims) -> Vec<Value> {
    let mut involved = Vec::with_capacity(record.extracted.attackers.len() + 1);
    involved.push(related_person(
        Some(record.extracted.victim.ship_type),
        record.extracted.victim.character,
        record.extracted.victim.corporation,
        record.extracted.victim.alliance,
        true,
        false,
        dims,
    ));
    for attacker in &record.extracted.attackers {
        involved.push(related_person(
            attacker.ship_type,
            attacker.character,
            attacker.corporation,
            attacker.alliance,
            false,
            attacker.final_blow,
            dims,
        ));
    }
    involved
}

async fn related(
    State(state): State<AppState>,
    Path((system, time)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    let system_id = match parse_id(&system) {
        Ok(id) => id,
        Err(error) => return Ok(error_response(error)),
    };
    let timestamp = match parse_related_time(&time) {
        Some(timestamp) => timestamp,
        None => return Ok(error_response("time must be YYYYMMDDHHMM with minutes 00")),
    };
    let mut params = SearchParams::default();
    params.system.push(system_id);
    params.from = Some(timestamp.saturating_sub(3600));
    params.to = Some(timestamp.saturating_add(7200));
    let records = scan(
        &state.etl,
        &state.store,
        &state.compat,
        params,
        None,
        |_| true,
    )
    .await?;
    let total_isk = records
        .iter()
        .map(|record| record.zkb.total_value)
        .sum::<f64>();
    let total_dropped = records
        .iter()
        .map(|record| record.zkb.dropped_value)
        .sum::<f64>();
    let total_points = records.iter().map(|record| record.zkb.points).sum::<u32>();
    let list = records
        .iter()
        .flat_map(|record| related_involved(record, state.compat.dims()))
        .collect::<Vec<_>>();
    let pilot_count = list.len();
    let kills = records
        .iter()
        .map(|record| {
            let victim = related_person(
                Some(record.extracted.victim.ship_type),
                record.extracted.victim.character,
                record.extracted.victim.corporation,
                record.extracted.victim.alliance,
                true,
                false,
                state.compat.dims(),
            );
            let final_blow = record.extracted.final_blow.as_ref().map(|attacker| {
                related_person(
                    attacker.ship_type,
                    attacker.character,
                    attacker.corporation,
                    attacker.alliance,
                    false,
                    true,
                    state.compat.dims(),
                )
            });
            (
                record.extracted.id.to_string(),
                json!({
                    "killID": record.extracted.id,
                    "labels": record.zkb.labels,
                    "zkb": record.zkb,
                    "victim": victim,
                    "finalBlow": final_blow,
                    "involved": related_involved(record, state.compat.dims()),
                }),
            )
        })
        .collect::<Map<_, _>>();
    let system_u32 = u32::try_from(system_id).ok();
    let system_name =
        system_u32.and_then(|id| state.compat.dims().system(id).map(|system| system.name));
    let region_name = system_u32.and_then(|id| {
        state
            .compat
            .dims()
            .system(id)
            .and_then(|system| state.compat.dims().region_name(system.region_id))
    });
    let selected_name = system_name.map_or(Value::Null, |name| json!(name));
    let mut selected = Map::new();
    selected.insert(system.clone(), selected_name);
    let pretty_time = |timestamp: u32| {
        rfc3339(timestamp)
            .replace('T', " ")
            .trim_end_matches('Z')
            .to_owned()
    };
    let team_a = json!({
        "list": list,
        "kills": kills,
        "totals": {
            "total_price": total_isk,
            "totalShips": records.len(),
            "total_points": total_points,
            "total_dropped": total_dropped,
            "pilotCount": pilot_count,
        },
        "entities": {},
    });
    let team_b = json!({"list": [], "kills": {}, "totals": {}, "entities": {}});
    Ok(json_response(
        json!({
            "summary": {
                "teamA": team_a,
                "teamB": team_b,
                "excluded": [],
            },
            "systemID": system_id,
            "systemName": system_name,
            "regionName": region_name,
            "time": pretty_time(timestamp),
            "exHours": 1,
            "solarSystemID": system_id,
            "relatedTime": time.parse::<u64>().unwrap_or(0),
            "options": "[]",
            "unixtime": timestamp,
            "complete": true,
            "selectedSystems": selected,
            "adjacentSystems": {},
            "startTime": pretty_time(timestamp.saturating_sub(3600)),
            "endTime": pretty_time(timestamp.saturating_add(7200)),
        }),
        true,
        CacheControl::public(600),
    ))
}

fn parse_related_time(value: &str) -> Option<u32> {
    if value.len() != 12 || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    if !value.ends_with("00") {
        return None;
    }
    parse_esi_time(&format!(
        "{}-{}-{}T{}:{}:00Z",
        &value[0..4],
        &value[4..6],
        &value[6..8],
        &value[8..10],
        &value[10..12]
    ))
}

async fn character_title(Path(id): Path<String>) -> Response {
    let id = id.to_ascii_lowercase();
    let valid = id.len() == 36
        && id.bytes().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => byte.is_ascii_hexdigit(),
        });
    if !valid {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(json!({ "error": "Character title not found" })),
        )
            .into_response();
    }
    // Character titles are not part of the compact dimensions file. Never
    // invent a name when the SDE lookup is unavailable.
    (
        StatusCode::NOT_FOUND,
        axum::Json(json!({ "error": "Character title not found" })),
    )
        .into_response()
}

pub(crate) async fn history(
    State(state): State<AppState>,
    Path(date): Path<String>,
) -> Result<Response, ApiError> {
    if !date.ends_with(".json") {
        return Ok((
            StatusCode::FOUND,
            [(header::LOCATION, format!("/api/history/{date}.json"))],
        )
            .into_response());
    }
    let date = date.trim_end_matches(".json");
    let records = history_records(&state, date).await?;
    let mut result = BTreeMap::new();
    for record in records {
        result.insert(record.extracted.id.to_string(), record.record.hash.to_hex());
    }
    Ok(json_response(
        serde_json::to_value(result).expect("history map"),
        false,
        CacheControl::public(86_400),
    ))
}

async fn history_raw(
    State(state): State<AppState>,
    Path(date): Path<String>,
) -> Result<Response, ApiError> {
    let records = history_records(&state, date.trim_end_matches(".json")).await?;
    let mut result = Map::new();
    for record in records {
        result.insert(
            record.extracted.id.to_string(),
            state.compat.raw_json(&record).map_err(store_error)?,
        );
    }
    Ok(json_response(
        Value::Object(result),
        false,
        CacheControl::public(86_400),
    ))
}

async fn history_records(state: &AppState, date: &str) -> Result<Vec<CompatRecord>, ApiError> {
    let Some((start, end)) = parse_date(date) else {
        return Ok(Vec::new());
    };
    let params = SearchParams {
        from: Some(start),
        to: Some(end),
        ..Default::default()
    };
    scan(
        &state.etl,
        &state.store,
        &state.compat,
        params,
        None,
        |_| true,
    )
    .await
}

fn parse_date(value: &str) -> Option<(u32, u32)> {
    let value = value.strip_suffix(".json").unwrap_or(value);
    let formatted = match value.len() {
        8 if value.bytes().all(|byte| byte.is_ascii_digit()) => format!(
            "{}-{}-{}T00:00:00Z",
            &value[0..4],
            &value[4..6],
            &value[6..8]
        ),
        10 if value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte == b'-') =>
        {
            format!("{value}T00:00:00Z")
        }
        _ => return None,
    };
    let start = parse_esi_time(&formatted)?;
    Some((start, start.checked_add(86_400)?))
}

async fn health(State(state): State<AppState>) -> Response {
    let store = state.store.status().await;
    let index = state.etl.status().await;
    let store_ok = store.is_ok();
    let index_ok = index.is_ok();
    let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown".into());
    let store_error = store.err().map(|error| error.to_string());
    let index_error = index.err().map(|error| error.to_string());
    json_response(
        json!({
            "host": host,
            "systemActive": store_ok && index_ok,
            "redis": store_ok,
            "redis-error": store_error,
            "mongo": store_ok,
            "mongo-error": store_error,
            "isMongoPrimary": store_ok,
            "store": store_ok,
            "index": index_ok,
            "index-error": index_error,
        }),
        false,
        CacheControl::no_store(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_common_modifiers_and_aliases() {
        let spec = QuerySpec::parse(
            "losses/character/123/w-space/solo/ganked/awox/0/npc/1/label/loc:pochven/iskValue/500000000/pastSeconds/3600/page/2/finalblow-only/pretty",
            2_000_000_000,
        )
        .unwrap();
        assert_eq!(spec.role, Role::Losses);
        assert_eq!(spec.space, Some(Space::Wspace));
        assert!(spec.solo && spec.ganked && spec.final_blow && spec.pretty);
        assert_eq!(spec.awox, Some(false));
        assert_eq!(spec.npc, Some(true));
        assert_eq!(spec.min_isk, Some(500_000_000.0));
        assert_eq!(spec.page, 2);
        assert_eq!(
            spec.entities,
            vec![Entity {
                kind: EntityKind::Character,
                id: 123
            }]
        );
        assert_eq!(spec.params.role, SearchRole::Victim);
        assert_eq!(spec.past_from, Some(2_000_000_000 - 3600));
    }

    #[test]
    fn validates_legacy_disabled_modifiers_and_ranges() {
        for path in [
            "characterID/123/asc",
            "characterID/123/no-items",
            "characterID/123/limit/50",
            "characterID/123/startTime/202001010000",
            "characterID/123/beforeKillID/5",
            "characterID/123/zkbOnly",
        ] {
            assert!(QuerySpec::parse(path, 2_000_000_000).is_err(), "{path}");
        }
        assert!(QuerySpec::parse("characterID/123/page/101", 2_000_000_000).is_err());
        assert!(QuerySpec::parse("characterID/123/pastSeconds/7200/", 2_000_000_000).is_ok());
        assert!(QuerySpec::parse("characterID/123/pastSeconds/604801", 2_000_000_000).is_err());
        assert!(QuerySpec::parse("characterID/123/pastSeconds/3601", 2_000_000_000).is_err());
        assert!(QuerySpec::parse("characterID/123/iskValue/1", 2_000_000_000).is_err());
        assert!(QuerySpec::parse("characterID/123/page/2", 2_000_000_000).is_ok());
        assert!(QuerySpec::parse("finalblow-only", 2_000_000_000).is_err());
    }

    #[test]
    fn parses_month_and_history_dates() {
        let spec = QuerySpec::parse("characterID/123/year/2020/month/2", 2_000_000_000).unwrap();
        assert_eq!(spec.params.from, parse_esi_time("2020-02-01T00:00:00Z"));
        assert_eq!(spec.params.to, parse_esi_time("2020-03-01T00:00:00Z"));
        assert_eq!(
            parse_date("20200131"),
            Some((
                parse_esi_time("2020-01-31T00:00:00Z").unwrap(),
                parse_esi_time("2020-02-01T00:00:00Z").unwrap(),
            ))
        );
        assert!(parse_date("2020-02-29").is_some());
        assert!(parse_date("2019-02-29").is_none());
    }

    #[test]
    fn parses_related_time_and_date_order() {
        assert_eq!(
            parse_related_time("202510311800"),
            parse_esi_time("2025-10-31T18:00:00Z")
        );
        assert!(parse_related_time("202510311801").is_none());
        let spec = QuerySpec::parse("characterID/123/month/2/year/2020", 2_000_000_000).unwrap();
        assert_eq!(spec.params.from, parse_esi_time("2020-02-01T00:00:00Z"));
        assert_eq!(spec.params.to, parse_esi_time("2020-03-01T00:00:00Z"));
    }
}
