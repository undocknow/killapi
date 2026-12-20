# Provider-compatible APIs

killapi exposes host-replacement-compatible HTTP APIs for zKillboard, EVE-KILL, killmail.stream, and SocketKill. Existing `/v1` routes are unchanged. Only actual WebSocket endpoints are outside this compatibility layer; HTTP long polling and SSE are included.

All responses are produced from the local raw store, Tantivy index, event log, and SDE dimensions. No compatibility request requires an upstream API call.

## Shared data behavior

- Raw ESI bodies and 20-byte hashes come from the store.
- `zkb` metadata is derived locally. Values use the daily zKillboard-compatible price history in `data_dir/prices`; killmails use `killmail_time - 3601` as their pricing date. Missing dates/items use `0.01`; points use `1`; labels, NPC/solo/awox state, and location are derived from ESI/SDE fields. `locationID` is present when ESI supplies a moon/location ID.
- Character, corporation, alliance, and faction names are `null` when not present in the local data. SDE system, region, constellation, type, group, and category names are populated when available in `dims.json`.
- Auxiliary EVE-KILL entity, battle, war, coalition, fitting-history, and complete SDE endpoints are not implied by the killmail compatibility surface. zKillboard statistics contain locally computed counts and empty aggregates where no corresponding local aggregate exists.
- Provider-specific validation envelopes are preserved: zKillboard commonly returns HTTP 200 `{"error":"..."}`, EVE-KILL adds `$schema` and `Link: describedBy`, killmail.stream uses `{"code":400,"error":"..."}`, and Socket.IO uses Engine.IO error objects.
- `GET /v1/search/status` includes `phase`, `next_pack`, `max_pack`, and `bulk_complete` in addition to the existing document, cursor, lag, and segment fields. On startup, persisted `follow` state with `next_pack <= max_pack` resumes bulk from `next_pack`; existing killmail IDs are deduplicated. Completion persists `follow` with `next_pack = max_pack + 1`, and later restarts skip completed bulk. When ClickHouse is configured it also reports `clickhouse.latest`/`clickhouse.lagSeconds` or `clickhouse.error`.
- Aggregate-only compatibility routes (`/api/topk`, `/api/top10`, `/api/stats/...`, `/api/recentactivity/`, `/api/killmails/count`, SocketKill `/api/search` total, EVE-KILL `/api/history` day counts) query ClickHouse `kb.kills`/`kb.attackers`/dimension tables instead of scanning raw store bodies. They use parameterized SQL, bounded windows/limits, and a bounded ClickHouse timeout (`clickhouse_timeout_ms`, default 25s). If ClickHouse is disabled or unavailable they return 503 `unavailable`. ClickHouse can lag live ingestion; topk/stats expose `dataThrough`, and `/v1/search/status` reports ClickHouse freshness. `kb.kills.value_total` supplies ISK values and must be populated by kb-olap.

## zKillboard

### Query and metadata

- `GET /api/{modifiers}/` — path-modifier killmail search, including `kills`, `losses`, entity IDs and aliases, space, `solo`, `ganked`, `awox`, `npc`, `label`, `iskValue`, `pastSeconds`, `year`/`month`, `page`, `finalblow-only`, and `pretty`.
- `GET /api/killID/{id}/` — one-element ESI-plus-`zkb` array.
- `GET /api/stats/{entityType}/{id}/{kills|isk}/` — ClickHouse entity aggregates for counts, ISK values, points (local zKill-compatible points are 1 per killmail, so points equal kill/loss counts), and top-value IDs; response keeps existing keys and adds `dataThrough`.
- `GET /api/prices/{typeID}/` and `/api/prices/date/{YYYY-MM-DD}/` — daily price history and `currentPrice`, using `0.01` for missing entries.
- `GET /api/version/`, `/api/recentactivity/`, `/api/supers/`, `/api/character-title/{uuid}/`. `/api/recentactivity/` uses ClickHouse DISTINCT/group-dimension expansion over the same 90-day withholding window and returns the same sorted ID arrays.
- `GET /api/related/{systemID}/{time}/` — related battle report. The report uses one `teamA` for all records and an empty `teamB`; it does not yet perform full battle clustering.
- `GET /cache/bypass/healthcheck/` — local store health response.
- `GET /api/history/{YYYYMMDD}/`, `/api/history/{YYYYMMDD}.json`, `/api/history/raw/{YYYYMMDD}.json` — UTC daily ID/hash and raw archives.

Queries return up to 200 records per page, newest first, with the provider's five-minute publication withholding. Legacy disabled modifiers and query-string behavior are retained where applicable.

### R2Z2

- `GET /ephemeral/sequence.json`
- `GET /ephemeral/{sequence}.json`
- `GET /history/totals.json`
- `GET /history/{YYYYMMDD}.json`
- `GET /history/raw/{YYYYMMDD}.json`

Sequences are killapi store-event sequences, not zKillboard's global sequence numbers. Future or absent sequence files return 404. Daily archives use UTC killmail dates.

### Submission

- `POST /api/killmail/add/{killID}/{hash}/[{delay}/]`
- `POST /post/` with `killmailurl` and optional `delay` form fields.

Delay values follow zKillboard: `0` immediate, `1` one hour, `2` three hours, `3` eight hours, `4` one day, `5` three days. Submissions enter the durable ingest queue without an API key.

## EVE-KILL

The base is `/api`, without a version segment. `GET /api` returns the local metadata document.

### Killmails and history

- `GET /api/health`
- `GET /api/killmails/count` — ClickHouse `count()` over `kb.kills` with the existing schema/Link response headers; returns 503 `unavailable` if ClickHouse is unavailable.
- `GET /api/killmails?type=...&limit=...&after=...&before=...`
- `GET /api/killmails/{id}`
- `GET /api/killmails/{id}/fitting`
- `GET /api/killmails/{id}/eft`
- `GET /api/killmails/{id}/esi`
- `GET /api/killmails/{id}/exists`
- `GET /api/killmails/{id}/siblings`
- `GET /api/killmails/{id}/editor-fit`
- `POST /api/killmails/search`
- `GET /api/history`, `/api/history/latest`, `/api/history/{date}`

List limits clamp to 10–100. Uncursored lists return newest-first, intentionally differing from the Go reference's ascending default. `after` walks ascending by killmail ID; `before` walks descending and takes precedence. Search filters support the documented time window, entity/location lists, and three-category limit. History uses UTC dates and the latest 10,000 records.

Supported list types include `latest`, security bands, `wspace`, `abyssal`, `pochven`, `solo`, `npc`, `big`, `5b`, `10b`, ship classes, `capitals`, `supercarriers`, `titans`, `freighters`, `citadels`, `t1`, `t2`, `t3`, and `faction`.

### Entity and SDE kill lists

- `/api/characters/{id}/kills|losses`
- `/api/corporations/{id}/kills|losses`
- `/api/alliances/{id}/kills|losses`
- `/api/sde/systems/{id}/kills`
- `/api/sde/regions/{id}/kills`
- `/api/sde/constellations/{id}/kills`

`GET /api/search?q=...` performs the EVE-KILL universal search over local SDE names. `POST /api/resolve` resolves supported local names. SDE list/detail routes cover systems, regions, constellations, types, groups, and categories.

### Feed

- `GET /api/feed` — feed description and topics.
- `GET /api/feed/poll?after=...&limit=...` — sequence cursor pages; `after=0` returns the head without replaying records.
- `GET /api/feed/status`
- `GET /api/feed/stream?topics=...` — SSE with `Last-Event-ID` or `lastEventId`, replay, live delivery, heartbeat, and topic filters.

Feed records contain the ESI body and hash with the store sequence. Poll URLs use the provider-compatible `/feed/poll` relative form.

## killmail.stream

- `GET /poll/{queueID}` — up to 100 records, default 60-second long poll. `stream=full` includes `zkb`; `stream=fast` omits it. Responses are bare arrays.
- `GET /listen.php?queueID=...` — RedisQ-compatible zero/one package, default 10-second long poll. Empty responses are `{"package":null}`; packages contain `killID`, the raw ESI `killmail`, and `zkb`.

Queue IDs are 1–128 bytes. Full and fast positions are independent. Positions are held in memory for 24 hours and reseed at the current event head after expiry or service restart. At most 100,000 cursors are retained, with the oldest cursor evicted when the cap is reached. `ttw=0` disables waiting. The actual `/websocket/{queueID}` route is not required by this layer.

## SocketKill

### REST

- `GET /api/search` — fixed 50-record pages with ship/system/region/space/entity/value/attacker/solo/window filters. Without `q`, this is SocketKill search; with `q`, it is EVE-KILL universal search. The SocketKill `total` is a ClickHouse count over the equivalent filters; page records remain Tantivy/raw-store pages.
- `GET /api/filter-source` — local SDE snapshot with systems, regions, groups, ships, and items.
- `GET /api/topk` — fixed-window ClickHouse rankings for the requested `k`. `k` is an integer from 1 to 100 and defaults to 10; invalid `k` returns 400 `bad_request`. Every ranked list and `topValue` contains at most `k` entries, and the response includes `k`. The default is a rolling seven-day window (`window: "7d"`) anchored to server time; callers can pass `period=1h|1d|7d|14d|30d` (optional alias `window`) to select another bounded window. Legacy `day=YYYY-MM-DD` selects one UTC day (`window: "1d"`) and cannot be combined with `period`. The response includes `window`, `from`, `to` (half-open UTC range), `generatedAt`, `dataThrough`, `k`, `sampleSize` (total kills in the window), `truncated: false`, the ranked lists, and `topValue`. All lists are aggregate SQL over `kb.kills` and `kb.attackers` joined on `killmail_id` and `killmail_time`; there is no 100,000-record raw scan. Rankings depend only on the requested window, never on any kill-list filter, page, or date control. `topValue` entries include `shipGroupName`, `category`, and `isStructure` from local SDE dimensions and `value` from `kb.kills.value_total`. `victimName` and `victimCorporationName` are currently `null` because local dimensions store IDs only for characters and player corporations; resolve those IDs through the client's existing name-resolution path.
- `GET /api/top10` — backward-compatible alias for `/api/topk` with the same `period`, `window`, `day`, and `k` parameters; default `k` is 10. Both ranking routes log requests slower than 10 seconds via `kb_index::slow` instead of returning 408; ClickHouse query timeout is bounded by `clickhouse_timeout_ms`. Successful ranking responses carry `Cache-Control: public, max-age=60`, and one ranking query batch runs at a time per process; concurrent cold requests for the same window and `k` share the in-process result. If ClickHouse is disabled or unavailable the route returns 503 `unavailable`.
- `GET /api/entity/{pilot|corp|alliance}/{id}` — 30-day events. Identity is `null` with `identityStatus:404` when no local entity identity is available.
- `GET /api/kill/{id}` — detailed killmail, formatted values, item slots, victim, final blow, attackers, and system data.

SocketKill search uses `pageSize:50`, `total`, `hasMore`, and `hasPrev`. Unresolved names are `null` rather than fabricated strings.

### Engine.IO HTTP polling

`GET` and `POST /socket.io/` support `EIO=4&transport=polling`: handshake, namespace connection, ping/pong, record separators, `raw-kill` events, and close. A raw event includes the kill ID and an ESI URL containing its hash. Unknown sessions return HTTP 400 with `{"code":1,"message":"Session ID unknown"}`. Socket.IO sessions are capped at 100,000, with 60-second idle expiry and oldest-session eviction at capacity.

Only the actual WebSocket upgrade is excluded; no WebSocket transport is required.

## Examples

```sh
curl "$BASE_URL/api/killID/123456789/"
curl "$BASE_URL/api/killmails/123456789/esi"
curl "$BASE_URL/api/feed/poll?after=0&limit=100"
curl -N "$BASE_URL/api/feed/stream?topics=solo,highsec"
curl "$BASE_URL/poll/my-queue?stream=fast&ttw=0"
curl "$BASE_URL/listen.php?queueID=my-queue&ttw=0"
curl "$BASE_URL/api/search?system=30000142&window=1h"
curl "$BASE_URL/socket.io/?EIO=4&transport=polling"
```
