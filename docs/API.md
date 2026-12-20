# HTTP and GraphQL API

This reference describes the public routes exposed by the supplied nginx configuration. REST API routes are versioned under `/v1`; `/graphql` and `/auth` are unversioned. Internal service APIs are listed separately at the end.

Examples use:

```sh
BASE_URL='https://killapi.example.com'
```

Killmail, search, event, dump, and GraphQL read endpoints require no authentication; `/auth/me` uses a session cookie. REST identifiers are JSON numbers unless noted otherwise. REST errors use:

```json
{
  "error": "not_found",
  "message": "killmail is not present"
}
```

Common error codes include `bad_request`, `unauthorized`, `forbidden`, `not_found`, `method_not_allowed`, `payload_too_large`, `rate_limited`, `gone`, `unavailable`, and `internal`. Retryable 429 and 503 responses can include `Retry-After`. GraphQL uses standard GraphQL `data`/`errors` responses instead of the REST error envelope.

The supplied nginx layer also applies per-client-IP request and connection limits. See [Operations](OPERATIONS.md#origin-lockdown-and-nginx) for the edge limits and cache rules.

## Raw killmails

| Method and path | Behavior |
|---|---|
| `GET /v1/killmails/{id}` | Return the stored body with its registered media type |
| `GET /v1/killmails/{id}/hash` | Return the 40-character hexadecimal hash as `text/plain` |
| `GET /v1/killmails/{id}/{hash}` | Return the body only when the supplied hash matches; otherwise 404 |
| `POST /v1/killmails/batch` | Return multiple records as NDJSON |

```sh
KILLMAIL_ID='123456789'
KILLMAIL_HASH='0123456789abcdef0123456789abcdef01234567'

curl -i "$BASE_URL/v1/killmails/$KILLMAIL_ID"
curl "$BASE_URL/v1/killmails/$KILLMAIL_ID/hash"
curl "$BASE_URL/v1/killmails/$KILLMAIL_ID/$KILLMAIL_HASH"
```

Replace the example pair with a real ESI killmail ID/hash pair. Successful record responses include:

- `X-Killmail-Hash`: the 40-character hexadecimal hash.
- `X-Killmail-Format`: the registered format family, compatibility date, and origin.
- `ETag`: the quoted hash.
- `Cache-Control: public, max-age=31536000, immutable`.

Send the quoted hash in `If-None-Match` to receive 304 when the record is unchanged. An unknown ID and a hash mismatch return 404; unknown IDs have a 15-second negative-cache lifetime.

### Batch reads

```sh
curl "$BASE_URL/v1/killmails/batch" \
  -H 'content-type: application/json' \
  --data '{"ids":[123456789,123456790]}'
```

The request accepts at most `max_batch_ids` IDs (500 in the supplied configuration). IDs are sorted and deduplicated. Missing IDs are omitted rather than represented by placeholders.

The response is `application/x-ndjson`, one object per found record:

```json
{"killmail_id":123456789,"killmail_hash":"0123456789abcdef0123456789abcdef01234567","format":"esi-killmail;2020-01-01;esi","killmail":{"killmail_id":123456789}}
```

A single-line valid JSON body is embedded as `killmail`; other bodies are standard-base64 encoded in `killmail_b64`. Batch responses are `no-store`.

### Store status

`GET /v1/status` returns store identity and progress:

```text
store_id, manifest_version, records, max_id, high_seq, sealed_seq,
newest_ingested_at, lag_seconds, formats
```

The response is cacheable for five seconds. `high_seq` is the raw event-log cursor used by the stream/feed APIs, not a killmail ID.

`GET /v1/queue` returns the ingest queue depth and ESI token budget:

```json
{
  "pending": 12,
  "max_pending": 5000000,
  "lanes": [{"lane": 0, "depth": 0, "oldest_age_seconds": null}],
  "esi": {"total": {"remaining": 1800, "capacity": 1800}}
}
```

`pending` is the number of killmails waiting in the ingest queue. `lanes` includes all four lanes, including empty ones; `oldest_age_seconds` is null for an empty lane. The `esi` object reports total, untrusted, and peer token budgets. This endpoint is public and uses the same permissive CORS policy as submissions.

## Search

### Routes

- `GET /v1/search/killmails`
- `GET /v1/characters/{id}/killmails`
- `GET /v1/corporations/{id}/killmails`
- `GET /v1/alliances/{id}/killmails`
- `GET /v1/ship-types/{id}/killmails`
- `GET /v1/systems/{id}/killmails`
- `GET /v1/constellations/{id}/killmails`
- `GET /v1/regions/{id}/killmails`

A shortcut route sets the corresponding filter to its path ID and otherwise accepts the same query parameters.

### Query parameters

| Parameter | Meaning |
|---|---|
| `character`, `corporation`, `alliance`, `faction` | Comma-separated entity IDs; `role` controls victim/attacker matching |
| `ship_type` | Comma-separated ship type IDs, matched according to `role` |
| `weapon_type` | Comma-separated attacker weapon type IDs |
| `ship_group` | Comma-separated victim ship group IDs |
| `system`, `constellation`, `region` | Comma-separated location IDs |
| `war` | Comma-separated war IDs |
| `role` | `any` (default), `victim`, or `attacker` |
| `from`, `to` | `YYYY-MM-DD` or a UTC date-time ending in `Z` or `+00:00` |
| `order` | `desc` (default) or `asc`, by killmail ID |
| `before_id` | Descending-page cursor; return IDs below this value |
| `after_id` | Ascending-page cursor; return IDs above this value |
| `limit` | 1–200 in the supplied configuration; default 50 |

Each comma-separated parameter accepts at most 50 values. Values within one parameter are ORed; different filters are ANDed. `from` and `to` filter killmail time, while the cursor parameters filter killmail IDs.

```sh
curl "$BASE_URL/v1/search/killmails?character=42&limit=50&order=desc"
curl "$BASE_URL/v1/regions/10000002/killmails?from=2026-01-01&to=2026-01-02"
```

The response is:

```json
{
  "items": [
    {
      "killmail_id": 123456789,
      "killmail_hash": "0123456789abcdef0123456789abcdef01234567",
      "killmail_time": "2026-01-01T12:00:00Z",
      "solar_system_id": 30000142,
      "constellation_id": 20000020,
      "region_id": 10000002,
      "victim": {
        "character_id": 42,
        "ship_type_id": 587
      },
      "attackers_count": 1,
      "npc_only": false,
      "solo": true,
      "format_id": 1
    }
  ],
  "next": 123456789
}
```

Optional summary fields are omitted when absent. `next` is the last killmail ID when another page exists and `null` otherwise. Continue a descending query with `before_id=<next>` and an ascending query with `after_id=<next>`, retaining all original filters and ordering:

```sh
curl "$BASE_URL/v1/search/killmails?character=42&limit=50&order=desc&before_id=$NEXT"
```

Search responses are cacheable for 15 seconds. `GET /v1/search/status` reports `extractor`, `docs`, `cursor_seq`, `lag_events`, `segments`, `phase`, `next_pack`, `max_pack`, and `bulk_complete`; use `lag_events` to distinguish raw-store freshness from index freshness. `phase` is `bulk` while the historical bulk scan is incomplete and `follow` once it is complete; `next_pack` is the persisted bulk cursor, `max_pack` is the highest currently stored pack (`max_id >> 16`), and `bulk_complete` is the effective completion state. On startup, a persisted `follow` payload with `next_pack <= max_pack` is treated as an interrupted bulk and resumed from `next_pack`; existing documents are replaced by killmail ID rather than duplicated. Resumed completion writes `follow` with `next_pack = max_pack + 1`, so later restarts skip bulk unless new packs remain. When ClickHouse is configured, the response also includes `clickhouse.latest` (the newest `kb.kills` timestamp), `clickhouse.lagSeconds` (server time minus that timestamp), or `clickhouse.error` if the freshness query fails.

## Server-sent events

`GET /v1/stream` returns `text/event-stream; charset=utf-8`.

```sh
curl -N --no-buffer "$BASE_URL/v1/stream?since=0&include=summary,body"
```

Each killmail frame has an event ID equal to its store sequence:

```text
id: 101
event: killmail
data: {"seq":101,"killmail_id":123456789,"killmail_hash":"...","format":"...","ingested_at":1767259200}
```

### Stream parameters

| Parameter | Meaning |
|---|---|
| `since` | Resume after this event sequence; `since=0` replays retained events. Without `since` or `Last-Event-ID`, start at the current head |
| `include` | `summary`, `body`, or `summary,body`; adds `summary` and/or the raw JSON `killmail` to event data |
| `role` | `any` (default), `victim`, or `attacker` for entity filters |
| `character`, `corporation`, `alliance`, `faction`, `ship_type` | Comma-separated entity filters, at most 100 IDs each |
| `system`, `constellation`, `region` | Comma-separated location filters, at most 100 IDs each |

If `since` is absent, the standard SSE `Last-Event-ID` header supplies the resume cursor. Different filters are ANDed. Resume retention is 168 hours in the supplied configuration; an older cursor returns 410 `gone`, and a cursor ahead of the log returns 400.

The stream sends an initial comment pad, a `retry: 3000` hint, and `: hb` heartbeats every 15 seconds. Connections close after 3,300 seconds in the supplied configuration; clients should reconnect with their last event ID. A slow client can receive `event: lagged`; reconnect with the ID on that frame to replay missed events. Do not treat `lagged` as a killmail.

For high-volume consumers, prefer feed batches so CDN caching absorbs traffic.

## Event feed batches

`GET /v1/feed/head` returns:

```json
{
  "seq": 101,
  "batch_size": 100
}
```

`GET /v1/feed/batches/{start}` returns NDJSON event objects. `start` must be a multiple of 100, starting at zero:

```sh
curl "$BASE_URL/v1/feed/batches/0"
curl "$BASE_URL/v1/feed/batches/100"
```

The requested range is by **store sequence**, not by the number of NDJSON lines. Non-record store events do not produce output lines. A future start returns 404; a non-multiple returns 400. Complete batches are immutable; the head and incomplete batches have short cache lifetimes. Event objects have the same base fields as SSE data: `seq`, `killmail_id`, `killmail_hash`, `format`, and `ingested_at`.

## Fixed-window rankings

`GET /api/topk` returns rankings and the most valuable kills for a server-selected rolling window, capped at `k` entries per list. It is independent of any kill-list page, filter, or date selection. `GET /api/top10` is a backward-compatible alias with the same parameters and default `k=10`.

| Parameter | Meaning |
|---|---|
| `k` | Number of entries per ranked list and in `topValue`, integer `1`–`100`. Default `10` |
| `period` | Fixed rolling window: `1h`, `1d`, `7d`, `14d`, or `30d`. Default `7d`. `window` is accepted as an alias |
| `day` | Legacy single UTC day `YYYY-MM-DD`, returned with `window: "1d"`. Cannot be combined with `period` |

The window metadata is a half-open UTC range: kills with `from <= time < to` are included, and `to` is the server anchor time for rolling periods (or the next UTC midnight for `day`). Rankings are aggregate queries over ClickHouse `kb.kills` and `kb.attackers` (joined on `killmail_id` and `killmail_time`), sorted by count descending with entity ID ascending as the tie-break; `topValue` sorts by `value_total` descending with killmail ID descending as the tie-break. All list queries are bounded by `k`; `sampleSize` is the total killmail count in the fixed window, and `truncated` remains `false` because the ClickHouse aggregate covers the full window rather than a 100,000-record sample. Every ranked list and `topValue` is limited to `k` entries, and the response includes the effective `k`. If ClickHouse is unconfigured or unavailable, the endpoint returns 503 `unavailable` rather than falling back to a raw-store scan.

Response fields include `window`, `from`, `to`, `generatedAt`, `dataThrough`, `k`, `sampleSize`, `truncated`, `topValue`, and the `ships`, `shipGroups`, `systems`, `regions`, `victimCharacter`, `victimCorp`, `victimAlliance`, `victimFaction`, `finalBlowWeapon`, `killerCharacter`, `killerShip`, `killerCorp`, `killerAlliance`, and `killerFaction` lists. `dataThrough` is the newest `killmail_time` included in the window (`null` if empty); ClickHouse can lag live ingestion, so compare `dataThrough` with `generatedAt`. `topValue` entries include `killID`, `value`, `shipID`, `shipName`, `victimName`, `shipGroupID`, `shipGroupName`, `category`, `isStructure`, `victimCorporationName`, `systemID`, and `time`. `shipGroupName`, `category`, and `isStructure` come from local SDE dimensions; `victimName` and `victimCorporationName` remain `null` because the local index stores character and player-corporation IDs without names. `value` depends on populated `kb.kills.value_total` in ClickHouse.

```sh
curl "$BASE_URL/api/topk"
curl "$BASE_URL/api/topk?k=25&period=7d"
curl "$BASE_URL/api/topk?k=5&day=2026-01-02"
curl "$BASE_URL/api/top10"
```

An unsupported `period`, a combined `period` and `day`, or an invalid `k` (non-integer, `0`, or above `100`) returns 400 `bad_request`. Ranking requests have a 10-second server timeout (other `kb-index` routes keep the 250ms timeout); a request that exceeds the budget returns 408 without a partial payload, and ClickHouse queries have their own bounded timeout (`clickhouse_timeout_ms`, default 5 seconds). Successful ranking responses carry `Cache-Control: public, max-age=60`; only one ranking query batch runs at a time per `kb-index` process, with concurrent requests waiting for the active batch or timing out.

Other aggregate-only compatibility endpoints use ClickHouse queries with the same bounded query timeout: `GET /api/stats/{kind}/{id}/{sort}/`, `GET /api/recentactivity/`, `GET /api/history` (EVE-KILL daily counts), `GET /api/killmails/count`, and the SocketKill `total` count for `/api/search`. Stats responses keep their existing keys and add `dataThrough`; points equal kill/loss counts because local zKill-compatible points are 1 per killmail. `/api/search` still uses Tantivy/raw-store pages for the individual page records. These routes return 503 `unavailable` if ClickHouse is not configured or fails.

## GraphQL

`GET` and `POST /graphql` expose a read-only query schema. POST accepts the usual JSON `query` and optional `variables` fields. GET responses are cached briefly; POST and error responses are `no-store`.

```sh
curl "$BASE_URL/graphql" \
  -H 'content-type: application/json' \
  --data '{"query":"{ killmails(first: 10) { items { id hash time systemId victim { characterId shipTypeId } } next } }"}'
```

Top-level query fields:

| Field | Purpose |
|---|---|
| `killmail(id)` | One OLAP killmail, with optional raw-store `hash` and `raw` fields |
| `killmails(filter, first, after, order)` | Filtered killmail page; default `first: 50`, default order `DESC` |
| `stats(filter, groupBy, metrics, first)` | Dynamic aggregate rows with parallel `keys` and `values` arrays |
| `top(filter, entity, role, first)` | Ranked entities; default role `ATTACKER`, default `first: 25` |
| `olapStatus` | `lagEvents`, `kills`, and `extractorVersion` |

For `killmails`, `next` is a killmail-ID cursor to pass as `after`; its interpretation follows `order`. `first` must be 1–1000. `raw` is a string containing the original body, not an embedded JSON object.

`KillmailFilter` supports time, victim, attacker, involved entities, location, victim ship/group/category, war, solo/NPC flags, and attacker-count bounds. `stats` and `top` require `filter.time`; time windows are limited to 366 days in the supplied configuration. `groupBy` accepts at most three dimensions. For example:

```sh
curl "$BASE_URL/graphql" \
  -H 'content-type: application/json' \
  --data '{"query":"{ stats(filter: {time: {from: \"2026-01-01T00:00:00Z\", to: \"2026-01-02T00:00:00Z\"}}, groupBy: [DAY], metrics: [KILLS, DAMAGE_TAKEN]) { keys values } }"}'
```

Queries are limited to depth 6, complexity 1,000, and 20 aliases. Unfiltered first pages use the latest seven-day window; filtered pages without a time range retain full-history semantics. Cursor pages use `(killmail_time, killmail_id)` ordering and the `killmail_id` lookup index. GraphQL reads ClickHouse, so its data can lag the raw store; check `olapStatus` when freshness matters. Introspection is available through the same endpoint for the complete enum and input-field schema.

## Parquet ID dumps

`GET /v1/dump/manifest.json` describes shards generated from sealed raw-store packs:

```json
{
  "store_id": "...",
  "generated_at": 1767259200,
  "schema": 1,
  "shards": [
    {
      "pack": 1,
      "gen": 0,
      "records": 256,
      "min_id": 1,
      "max_id": 123456789,
      "bytes": 12345,
      "url": "/v1/dump/ids/000001.0000.parquet"
    }
  ]
}
```

Fetch the relative `url` against the same base URL. `GET /v1/dump/ids/{filename}` returns `application/vnd.apache.parquet`; shard names include their generation and responses are immutable. The Zstandard-compressed schema contains `killmail_id`, `killmail_hash`, `fmt`, `killmail_time`, and `solar_system_id`. These are ID/index dumps, not complete raw killmail bodies.

Only sealed packs appear. A shard is generated on demand; if generation exceeds the 30-second request wait, the API returns 503 with `Retry-After: 5` and generation continues. A stale generation returns 404. The manifest is cacheable for 60 seconds.

## Submissions

Public submissions require an API key. Create one through `kb-admin`, which uses the internal ingest listener:

```sh
kb-admin key create --name my-client --rate-per-hour 6000 --burst 5000
```

The returned plaintext `key` is shown once and has the form `kb_` followed by 43 base64url characters. Store only the plaintext needed by the client; the service stores its SHA-256 hash.

Submit one or more real ESI ID/hash pairs:

```sh
curl -X POST "$BASE_URL/v1/submissions" \
  -H "Authorization: Bearer $API_KEY" \
  -H 'content-type: application/json' \
  --data '{"killmails":[{"id":123456789,"hash":"0123456789abcdef0123456789abcdef01234567"}]}'
```

A 202 response reports per-request outcomes:

```json
{
  "accepted": 1,
  "known": 0,
  "duplicate_pending": 0,
  "rejected": []
}
```

- `accepted`: newly queued pairs.
- `known`: bodies already present in the raw store.
- `duplicate_pending`: pairs already queued.
- `rejected`: objects with an input `index` and `reason` (`bad_id`, `bad_hash`, or the legacy `quota` value).

The supplied configuration allows 5,000 items and 1,048,576 request-body bytes per submission. Pending items in one request are inserted in one SQLite transaction, avoiding one commit per killmail. API keys are optional in the current open-ingest mode; a valid Bearer key is used only to identify the source. Missing, malformed, suspended, and deleted keys are accepted. Per-key quotas are not enforced; `rate_per_hour` and `burst` remain key metadata. Anonymous submissions use lane 1 and its untrusted ESI budget, and do not advance per-key bad-pair rings. An oversized body returns 413, and a full ingest queue returns 429 with `Retry-After: 1`. Nginx's request-rate limit is independent.

Poll `GET /v1/submissions/{id}` to inspect an ID:

```json
{
  "id": 123456789,
  "state": "queued",
  "attempts": 0,
  "reason": null
}
```

States are `stored`, `queued`, `retrying`, `failed`, and `unknown`. Terminal failure reasons are `bad_pair`, `upstream`, and `bad_body`. Status responses are cacheable for five seconds; use the raw killmail endpoint after the state becomes `stored`.

## EVE SSO and authorized feeds

| Method and path | Behavior |
|---|---|
| `GET /auth/login?kind=character` | Redirect to EVE SSO for a character killmail feed |
| `GET /auth/login?kind=corporation` | Redirect to EVE SSO for a corporation killmail feed |
| `GET /auth/callback?code=...&state=...` | Complete login; normally called by EVE SSO |
| `GET /auth/me` | Return the session character and its feed authorizations |
| `POST /auth/logout` | Clear the session; returns 204 |
| `DELETE /auth/authorizations/{kind}/{entity_id}` | Remove a character or corporation authorization; returns 204 |

```sh
curl -L -c cookies.txt -b cookies.txt \
  "$BASE_URL/auth/login?kind=character"
```

The callback creates a one-hour `kb_session` cookie with `Path=/auth`, `HttpOnly`, `Secure`, and `SameSite=Lax`. `/auth/me` requires that cookie and returns `character_id`, `name`, and `authorizations`. Logout and authorization deletion also require:

```text
X-Requested-With: kb
```

Corporation feeds require the appropriate in-game Director access. Feed polling is asynchronous; a successful SSO login authorizes collection but does not imply that historical killmails have already reached the raw store.

## Internal APIs

Internal routes are not proxied by the supplied public nginx configuration. Requests over Unix sockets use filesystem permissions. Requests over TCP require:

```text
Authorization: Bearer $KB_INTERNAL_TOKEN
```

### Ingest administration

| Method and path | Behavior |
|---|---|
| `POST /internal/v1/enqueue` | Enqueue `{source, peer?, items:[{id,hash}]}`; returns `{queued,known,pending}` |
| `POST /internal/v1/keys` | Create an API key from `{name,rate_per_hour,burst}` |
| `GET /internal/v1/keys` | List hashed keys and quota state |
| `DELETE /internal/v1/keys/{hash}` | Revoke a key by its SHA-256 hex hash |
| `POST /internal/v1/keys/{hash}/unsuspend` | Clear a key suspension |
| `GET /internal/v1/queue` | Return pending count, queue capacity, and per-lane depth/age |

Valid enqueue sources are `r2z2`, `killmail_stream`, `socketkill`, `esi_feed`, `submit`, `gapfill`, and `peer`.

### Store service

| Method and path | Behavior |
|---|---|
| `GET /internal/v1/formats` | List registered raw formats |
| `GET /internal/v1/state` | Return store state, progress, free space, formats, and sealed packs |
| `GET /internal/v1/events?after_seq=...&limit=...` | Read binary event records; maximum 5,000 per request |
| `GET` or `HEAD /internal/v1/records/{id}` | Read one binary append frame |
| `GET /internal/v1/packs/{pack}/frames?after_id=...&max_bytes=...` | Read append frames from a sealed pack |
| `POST /internal/v1/append` | Append a batch of binary frames and return per-record results |

Only `kb-ingest`, maintenance jobs, and remote store readers normally need these endpoints. They are operational interfaces rather than the stable public client API.
