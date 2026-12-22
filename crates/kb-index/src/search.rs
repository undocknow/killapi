use crate::{
    day_index::{DayIndex, IdWindow},
    schema::{BASIC, Fields},
};
use kb_core::{
    summary::{AttackerSummary, KillmailSummary, VictimSummary},
    time::{parse_esi_time, rfc3339},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashSet, VecDeque},
    fmt,
    ops::Bound,
};
use tantivy::{
    DocAddress, DocId, SegmentReader, TERMINATED, Term,
    collector::{Collector, SegmentCollector},
    fastfield::Column,
    query::{AllQuery, BooleanQuery, Occur, Query, RangeQuery, TermQuery, Weight},
    schema::Field,
};

const MAX_LIST_VALUES: usize = 50;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Role {
    #[default]
    Any,
    Victim,
    Attacker,
}

impl Role {
    fn parse(value: Option<&str>) -> Result<Self, SearchError> {
        match value.unwrap_or("any") {
            "any" => Ok(Self::Any),
            "victim" => Ok(Self::Victim),
            "attacker" => Ok(Self::Attacker),
            other => Err(SearchError::new(format!("invalid role {other:?}"))),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum SearchOrder {
    Asc,
    #[default]
    Desc,
}

impl SearchOrder {
    fn parse(value: Option<&str>) -> Result<Self, SearchError> {
        match value.unwrap_or("desc") {
            "asc" => Ok(Self::Asc),
            "desc" => Ok(Self::Desc),
            other => Err(SearchError::new(format!("invalid order {other:?}"))),
        }
    }
}

#[derive(Clone, Debug)]
pub struct SearchParams {
    pub character: Vec<u64>,
    pub corporation: Vec<u64>,
    pub alliance: Vec<u64>,
    pub faction: Vec<u64>,
    pub ship_type: Vec<u64>,
    pub weapon_type: Vec<u64>,
    pub ship_group: Vec<u64>,
    pub system: Vec<u64>,
    pub constellation: Vec<u64>,
    pub region: Vec<u64>,
    pub war: Vec<u64>,
    pub role: Role,
    pub from: Option<u32>,
    pub to: Option<u32>,
    pub order: SearchOrder,
    pub before_id: Option<u64>,
    pub after_id: Option<u64>,
    pub limit: usize,
}

impl Default for SearchParams {
    fn default() -> Self {
        Self {
            character: Vec::new(),
            corporation: Vec::new(),
            alliance: Vec::new(),
            faction: Vec::new(),
            ship_type: Vec::new(),
            weapon_type: Vec::new(),
            ship_group: Vec::new(),
            system: Vec::new(),
            constellation: Vec::new(),
            region: Vec::new(),
            war: Vec::new(),
            role: Role::Any,
            from: None,
            to: None,
            order: SearchOrder::Desc,
            before_id: None,
            after_id: None,
            limit: 50,
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct RawSearchParams {
    #[serde(alias = "character_id")]
    pub character: Option<String>,
    #[serde(alias = "corporation_id")]
    pub corporation: Option<String>,
    #[serde(alias = "alliance_id")]
    pub alliance: Option<String>,
    #[serde(alias = "faction_id")]
    pub faction: Option<String>,
    #[serde(alias = "ship_type_id")]
    pub ship_type: Option<String>,
    pub weapon_type: Option<String>,
    #[serde(alias = "ship_group_id")]
    pub ship_group: Option<String>,
    #[serde(alias = "system_id")]
    pub system: Option<String>,
    #[serde(alias = "constellation_id")]
    pub constellation: Option<String>,
    #[serde(alias = "region_id")]
    pub region: Option<String>,
    pub war: Option<String>,
    pub role: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub order: Option<String>,
    pub before_id: Option<String>,
    pub after_id: Option<String>,
    pub limit: Option<usize>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PathFilter {
    Character(u64),
    Corporation(u64),
    Alliance(u64),
    ShipType(u64),
    System(u64),
    Constellation(u64),
    Region(u64),
}

impl PathFilter {
    fn apply(self, raw: &mut RawSearchParams) {
        match self {
            Self::Character(id) => raw.character = Some(id.to_string()),
            Self::Corporation(id) => raw.corporation = Some(id.to_string()),
            Self::Alliance(id) => raw.alliance = Some(id.to_string()),
            Self::ShipType(id) => raw.ship_type = Some(id.to_string()),
            Self::System(id) => raw.system = Some(id.to_string()),
            Self::Constellation(id) => raw.constellation = Some(id.to_string()),
            Self::Region(id) => raw.region = Some(id.to_string()),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SearchError {
    pub message: String,
}

impl SearchError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for SearchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SearchError {}

impl SearchParams {
    pub fn from_raw(
        mut raw: RawSearchParams,
        path: Option<PathFilter>,
        max_limit: usize,
    ) -> Result<Self, SearchError> {
        if let Some(path) = path {
            path.apply(&mut raw);
        }
        let limit = raw.limit.unwrap_or(50);
        if limit == 0 || limit > max_limit {
            return Err(SearchError::new(format!(
                "limit must be in 1..={max_limit}"
            )));
        }
        let from = raw.from.as_deref().map(parse_time).transpose()?;
        let to = raw.to.as_deref().map(parse_time).transpose()?;
        let before_id = raw.before_id.as_deref().map(parse_id).transpose()?;
        let after_id = raw.after_id.as_deref().map(parse_id).transpose()?;
        Ok(Self {
            character: parse_list(raw.character.as_deref(), "character")?,
            corporation: parse_list(raw.corporation.as_deref(), "corporation")?,
            alliance: parse_list(raw.alliance.as_deref(), "alliance")?,
            faction: parse_list(raw.faction.as_deref(), "faction")?,
            ship_type: parse_list(raw.ship_type.as_deref(), "ship_type")?,
            weapon_type: parse_list(raw.weapon_type.as_deref(), "weapon_type")?,
            ship_group: parse_list(raw.ship_group.as_deref(), "ship_group")?,
            system: parse_list(raw.system.as_deref(), "system")?,
            constellation: parse_list(raw.constellation.as_deref(), "constellation")?,
            region: parse_list(raw.region.as_deref(), "region")?,
            war: parse_list(raw.war.as_deref(), "war")?,
            role: Role::parse(raw.role.as_deref())?,
            from,
            to,
            order: SearchOrder::parse(raw.order.as_deref())?,
            before_id,
            after_id,
            limit,
        })
    }
}

fn parse_id(value: &str) -> Result<u64, SearchError> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(SearchError::new(format!("invalid id {value:?}")));
    }
    value
        .parse::<u64>()
        .map_err(|_| SearchError::new(format!("invalid id {value:?}")))
}

fn parse_list(value: Option<&str>, name: &str) -> Result<Vec<u64>, SearchError> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    if value.is_empty() {
        return Err(SearchError::new(format!("{name} must not be empty")));
    }
    let values = value.split(',').collect::<Vec<_>>();
    if values.len() > MAX_LIST_VALUES {
        return Err(SearchError::new(format!(
            "{name} accepts at most {MAX_LIST_VALUES} values"
        )));
    }
    let mut output = Vec::with_capacity(values.len());
    for value in values {
        let id = parse_id(value)
            .map_err(|error| SearchError::new(format!("{name}: {}", error.message)))?;
        if !output.contains(&id) {
            output.push(id);
        }
    }
    Ok(output)
}

fn parse_time(value: &str) -> Result<u32, SearchError> {
    let parsed = if value.len() == 10 {
        parse_esi_time(&format!("{value}T00:00:00Z"))
    } else {
        let without_zone = value
            .strip_suffix('Z')
            .or_else(|| value.strip_suffix("+00:00"));
        let Some(without_zone) = without_zone else {
            return Err(SearchError::new(format!("invalid UTC date/time {value:?}")));
        };
        let (seconds, fraction) = without_zone
            .split_once('.')
            .map_or((without_zone, None), |(seconds, fraction)| {
                (seconds, Some(fraction))
            });
        if fraction.is_some_and(|fraction| {
            fraction.is_empty() || !fraction.bytes().all(|byte| byte.is_ascii_digit())
        }) {
            None
        } else {
            parse_esi_time(&format!("{seconds}Z"))
        }
    };
    parsed.ok_or_else(|| SearchError::new(format!("invalid UTC date/time {value:?}")))
}

#[derive(Clone, Debug, Serialize)]
pub struct SearchResponse {
    pub items: Vec<KillmailSummary>,
    pub next: Option<u64>,
}

struct PlannedQuery {
    query: Box<dyn Query>,
    window: IdWindow,
}

fn or_terms(field: Field, values: &[u64]) -> Option<Box<dyn Query>> {
    if values.is_empty() {
        return None;
    }
    let clauses = values
        .iter()
        .map(|value| {
            (
                Occur::Should,
                Box::new(TermQuery::new(Term::from_field_u64(field, *value), BASIC))
                    as Box<dyn Query>,
            )
        })
        .collect();
    Some(Box::new(BooleanQuery::new(clauses)))
}

fn add_role_clause(
    clauses: &mut Vec<(Occur, Box<dyn Query>)>,
    victim: Field,
    attacker: Field,
    values: &[u64],
    role: Role,
) {
    let Some(victim_query) = or_terms(victim, values) else {
        return;
    };
    let attacker_query = or_terms(attacker, values).expect("nonempty values");
    let query: Box<dyn Query> = match role {
        Role::Victim => victim_query,
        Role::Attacker => attacker_query,
        Role::Any => Box::new(BooleanQuery::new(vec![
            (Occur::Should, victim_query),
            (Occur::Should, attacker_query),
        ])),
    };
    clauses.push((Occur::Must, query));
}

fn plan(fields: &Fields, days: &DayIndex, params: &SearchParams) -> PlannedQuery {
    let mut window = days.id_window(params.from, params.to);
    match params.order {
        SearchOrder::Desc => {
            if let Some(before) = params.before_id {
                if before == 0 {
                    window.empty = true;
                } else {
                    window.hi = window.hi.min(before - 1);
                }
            }
        }
        SearchOrder::Asc => {
            if let Some(after) = params.after_id {
                if after == u64::MAX {
                    window.empty = true;
                } else {
                    window.lo = window.lo.max(after + 1);
                }
            }
        }
    }
    if window.lo > window.hi {
        window.empty = true;
    }
    let mut clauses: Vec<(Occur, Box<dyn Query>)> = Vec::new();
    add_role_clause(
        &mut clauses,
        fields.v_char,
        fields.a_char,
        &params.character,
        params.role,
    );
    add_role_clause(
        &mut clauses,
        fields.v_corp,
        fields.a_corp,
        &params.corporation,
        params.role,
    );
    add_role_clause(
        &mut clauses,
        fields.v_alli,
        fields.a_alli,
        &params.alliance,
        params.role,
    );
    add_role_clause(
        &mut clauses,
        fields.v_fac,
        fields.a_fac,
        &params.faction,
        params.role,
    );
    add_role_clause(
        &mut clauses,
        fields.v_ship,
        fields.a_ship,
        &params.ship_type,
        params.role,
    );
    for (field, values) in [
        (fields.a_weapon, &params.weapon_type),
        (fields.v_group, &params.ship_group),
        (fields.system, &params.system),
        (fields.constellation, &params.constellation),
        (fields.region, &params.region),
        (fields.war, &params.war),
    ] {
        if let Some(query) = or_terms(field, values) {
            clauses.push((Occur::Must, query));
        }
    }
    if window.lo != 0 || window.hi != u64::from(u32::MAX) {
        let lower = if window.lo == 0 {
            Bound::Unbounded
        } else {
            Bound::Included(Term::from_field_u64(fields.kid, window.lo))
        };
        let upper = if window.hi == u64::from(u32::MAX) {
            Bound::Unbounded
        } else {
            Bound::Included(Term::from_field_u64(fields.kid, window.hi))
        };
        clauses.push((Occur::Must, Box::new(RangeQuery::new(lower, upper))));
    }
    let query: Box<dyn Query> = if clauses.is_empty() {
        Box::new(AllQuery)
    } else {
        Box::new(BooleanQuery::new(clauses))
    };
    PlannedQuery { query, window }
}

pub fn execute(
    searcher: &tantivy::Searcher,
    fields: &Fields,
    days: &DayIndex,
    params: &SearchParams,
) -> tantivy::Result<SearchResponse> {
    if params.limit == 0 {
        return Ok(SearchResponse {
            items: Vec::new(),
            next: None,
        });
    }
    let planned = plan(fields, days, params);
    if planned.window.empty {
        return Ok(SearchResponse {
            items: Vec::new(),
            next: None,
        });
    }
    let collector = SortedCollector {
        limit: params.limit + 1,
        order: params.order,
        window: planned.window,
        from: params.from,
        to: params.to,
    };
    let mut found = searcher.search(planned.query.as_ref(), &collector)?;
    let has_next = found.len() > params.limit;
    found.truncate(params.limit);
    let mut items = Vec::with_capacity(found.len());
    for (kid, address) in found {
        let segment = searcher
            .segment_readers()
            .get(address.segment_ord as usize)
            .ok_or_else(|| {
                tantivy::TantivyError::InvalidArgument("invalid segment address".into())
            })?;
        items.push(read_summary(segment, address.doc_id, kid)?);
    }
    let next = has_next
        .then(|| items.last().map(|item| item.killmail_id))
        .flatten();
    Ok(SearchResponse { items, next })
}

fn required(segment: &SegmentReader, field: &str, doc: DocId) -> tantivy::Result<u64> {
    Ok(segment.fast_fields().u64(field)?.first(doc).unwrap_or(0))
}

fn optional(segment: &SegmentReader, field: &str, doc: DocId) -> tantivy::Result<Option<u64>> {
    Ok(segment
        .fast_fields()
        .column_opt::<u64>(field)?
        .and_then(|column| column.first(doc)))
}

fn read_summary(segment: &SegmentReader, doc: DocId, kid: u64) -> tantivy::Result<KillmailSummary> {
    let time = required(segment, "time", doc)? as u32;
    let flags = required(segment, "flags", doc)?;
    let fb_values = [
        optional(segment, "fb_char", doc)?,
        optional(segment, "fb_corp", doc)?,
        optional(segment, "fb_alli", doc)?,
        optional(segment, "fb_fac", doc)?,
        optional(segment, "fb_ship", doc)?,
        optional(segment, "fb_weapon", doc)?,
    ];
    let final_blow = if optional(segment, "fb_present", doc)?.unwrap_or(0) != 0
        || fb_values.iter().any(Option::is_some)
    {
        Some(AttackerSummary {
            character_id: fb_values[0],
            corporation_id: fb_values[1],
            alliance_id: fb_values[2],
            faction_id: fb_values[3],
            ship_type_id: fb_values[4],
            weapon_type_id: fb_values[5],
        })
    } else {
        None
    };
    let hash0 = required(segment, "hash0", doc)?;
    let hash1 = required(segment, "hash1", doc)?;
    let hash2 = required(segment, "hash2", doc)?;
    Ok(KillmailSummary {
        killmail_id: kid,
        killmail_hash: crate::schema::hash_from_columns(hash0, hash1, hash2).to_hex(),
        killmail_time: rfc3339(time),
        total_value: Some(f64::from_bits(required(segment, "total_value", doc)?)),
        ship_group: required(segment, "v_group", doc)? as u32,
        solar_system_id: required(segment, "system", doc)?,
        constellation_id: optional(segment, "constellation", doc)?.unwrap_or(0) as u32,
        region_id: optional(segment, "region", doc)?.unwrap_or(0) as u32,
        war_id: optional(segment, "war", doc)?,
        victim: VictimSummary {
            character_id: optional(segment, "v_char", doc)?,
            corporation_id: optional(segment, "v_corp", doc)?,
            alliance_id: optional(segment, "v_alli", doc)?,
            faction_id: optional(segment, "v_fac", doc)?,
            ship_type_id: required(segment, "v_ship", doc)?,
            damage_taken: optional(segment, "damage_taken", doc)?.map(|value| value as i64),
        },
        final_blow,
        attackers_count: required(segment, "n_att", doc)? as usize,
        npc_only: flags & 1 != 0,
        solo: flags & 2 != 0,
        format_id: required(segment, "fmt", doc)? as u16,
    })
}

/// A segment collector for an index sorted by descending `kid`. Descending
/// searches stop after limit+1 documents; ascending searches retain a bounded
/// tail while walking the segment backwards in kid order.
struct SortedCollector {
    limit: usize,
    order: SearchOrder,
    window: IdWindow,
    from: Option<u32>,
    to: Option<u32>,
}

struct SortedSegmentCollector {
    segment_ord: u32,
    limit: usize,
    order: SearchOrder,
    start: DocId,
    end: DocId,
    kid: Column<u64>,
    time: Column<u64>,
    from: Option<u32>,
    to: Option<u32>,
    docs: VecDeque<(u64, DocAddress)>,
}

impl SortedSegmentCollector {
    fn push(&mut self, doc: DocId) {
        if doc < self.start || doc >= self.end {
            return;
        }
        if self.from.is_some() || self.to.is_some() {
            let timestamp = self.time.first(doc).unwrap_or(0) as u32;
            if self.from.is_some_and(|from| timestamp < from)
                || self.to.is_some_and(|to| timestamp >= to)
            {
                return;
            }
        }
        let kid = self.kid.first(doc).unwrap_or(0);
        let address = DocAddress::new(self.segment_ord, doc);
        match self.order {
            SearchOrder::Desc => {
                if self.docs.len() < self.limit {
                    self.docs.push_back((kid, address));
                }
            }
            SearchOrder::Asc => {
                if self.docs.len() == self.limit {
                    self.docs.pop_front();
                }
                self.docs.push_back((kid, address));
            }
        }
    }
}

impl SegmentCollector for SortedSegmentCollector {
    type Fruit = Vec<(u64, DocAddress)>;

    fn collect(&mut self, doc: DocId, _score: f32) {
        self.push(doc);
    }

    fn harvest(self) -> Self::Fruit {
        match self.order {
            SearchOrder::Desc => self.docs.into_iter().collect(),
            SearchOrder::Asc => self.docs.into_iter().rev().collect(),
        }
    }
}

impl Collector for SortedCollector {
    type Fruit = Vec<(u64, DocAddress)>;
    type Child = SortedSegmentCollector;

    fn for_segment(
        &self,
        segment_ord: u32,
        segment: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        let kid = segment.fast_fields().u64("kid")?;
        let time = segment.fast_fields().u64("time")?;
        let max_doc = segment.max_doc();
        let mut left = 0;
        let mut right = max_doc;
        while left < right {
            let middle = left + (right - left) / 2;
            if kid.first(middle).unwrap_or(0) <= self.window.hi {
                right = middle;
            } else {
                left = middle + 1;
            }
        }
        let start = left;
        right = max_doc;
        while left < right {
            let middle = left + (right - left) / 2;
            if kid.first(middle).unwrap_or(0) >= self.window.lo {
                left = middle + 1;
            } else {
                right = middle;
            }
        }
        Ok(SortedSegmentCollector {
            segment_ord,
            limit: self.limit,
            order: self.order,
            start,
            end: left,
            kid,
            time,
            from: self.from,
            to: self.to,
            docs: VecDeque::with_capacity(self.limit),
        })
    }

    fn collect_segment(
        &self,
        weight: &dyn Weight,
        segment_ord: u32,
        reader: &SegmentReader,
    ) -> tantivy::Result<<Self::Child as SegmentCollector>::Fruit> {
        let mut child = self.for_segment(segment_ord, reader)?;
        let mut scorer = weight.scorer(reader, 1.0)?;
        if scorer.doc() < child.start {
            scorer.seek(child.start);
        }
        let mut doc = scorer.doc();
        while doc != TERMINATED && doc < child.end {
            if reader
                .alive_bitset()
                .is_none_or(|alive| alive.is_alive(doc))
            {
                child.push(doc);
                if child.order == SearchOrder::Desc && child.docs.len() == child.limit {
                    break;
                }
            }
            doc = scorer.advance();
        }
        Ok(child.harvest())
    }

    fn requires_scoring(&self) -> bool {
        false
    }

    fn merge_fruits(&self, fruits: Vec<Vec<(u64, DocAddress)>>) -> tantivy::Result<Self::Fruit> {
        let mut docs = fruits.into_iter().flatten().collect::<Vec<_>>();
        docs.sort_by(|left, right| {
            let ordering = match self.order {
                SearchOrder::Asc => left.0.cmp(&right.0),
                SearchOrder::Desc => right.0.cmp(&left.0),
            };
            ordering.then_with(|| left.1.cmp(&right.1))
        });
        let mut seen = HashSet::with_capacity(docs.len());
        docs.retain(|(kid, _)| seen.insert(*kid));
        docs.truncate(self.limit);
        Ok(docs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_dates_and_caps_lists() {
        let raw = RawSearchParams {
            character: Some(
                (0..50)
                    .map(|id| id.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            from: Some("2024-01-01".into()),
            to: Some("2024-01-02T00:00:00Z".into()),
            ..Default::default()
        };
        let params = SearchParams::from_raw(raw, None, 200).unwrap();
        assert_eq!(params.character.len(), 50);
        assert_eq!(params.from, Some(1_704_067_200));
        assert_eq!(params.to, Some(1_704_153_600));
    }
}
