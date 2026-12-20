# Operations

## Installation and service layout

### Price history

`kb-index` refreshes ESI `/markets/prices/` once per hour and writes `data_dir/prices/{YYYY-MM-DD}.json`. Set `KB_MARKET_PRICE_SOURCE` to use an ESI-compatible mirror. zKillboard daily snapshots are used only for historical backfill: `kb-index prices --from YYYY-MM-DD --to YYYY-MM-DD` writes the requested snapshots without calling ESI for current prices. The file is shared by the index, ingest, and stream builders. The directory must be writable by the `killapi` user and included in the index service's `ReadWritePaths`.

When anonymous submissions dominate lane 1, `esi.untrusted_share = 0.8` lets them use most of the shared ESI budget while `peer_share = 0.2` remains reserved for authenticated peers. This changes the sub-budget allocation, not the total ESI token limit.

The only public listener is nginx. The application services listen on Unix sockets under `/run/killapi`; their Prometheus listeners are on `127.0.0.1:9101` through `127.0.0.1:9109`. ClickHouse is bound to `127.0.0.1:8123` and `127.0.0.1:9000` by the supplied Compose file. Do not expose the metrics, store, or ClickHouse ports through the public firewall.

Install the release binaries as `/usr/local/bin/kb-*`, copy `config/*.toml` to `/etc/killapi/`, and set every nonblank `user_agent` value to the application name, version, and an operator contact. Copy the deployment files as follows:

- `deploy/nginx/main/nginx.conf` -> `/etc/nginx/nginx.conf`.
- `deploy/nginx/killapi.conf` and `deploy/nginx/cloudflare-ips.conf` -> `/etc/nginx/conf.d/`.
- `portal/` -> `/usr/share/killapi/portal/`; nginx serves its static files at `/` and `/assets/`.
- `scripts/update-cloudflare-ips.sh` -> `/usr/local/bin/killapi-update-cloudflare-ips`.
- `deploy/clickhouse/` -> `/etc/killapi/clickhouse/`.
- `deploy/systemd/*` -> `/etc/systemd/system/`.

Create the `killapi` user and group, the state directories, and the HDD bulk directories before starting the units. The store needs `/var/lib/killapi/store`, `/srv/killapi/bulk/packs`, and `/srv/killapi/bulk/events`; other writable directories are `/var/lib/killapi/{ingest,esi,feeds,index,olap,dump,sde,docker}` and `/srv/killapi/bulk/clickhouse`. All must be owned by `killapi:killapi`. Nginx needs `/var/log/nginx` and `/var/cache/nginx` writable by that user. `/run/killapi` is created and preserved by the service units.

Put all secrets in `/etc/killapi/secrets.env`, mode `0600`, owned by `killapi:killapi`. Do not put them on command lines, in TOML, or in the unit files:

```sh
KB_INTERNAL_TOKEN='<random internal bearer token>'
KB_USER_AGENT='killapi/1.0 (operator contact)'
KB_SSO_CLIENT_SECRET='<EVE SSO secret>'
KB_SESSION_KEY='<32 bytes, base64>'
KB_TOKEN_KEY='<32 bytes, base64>'
KB_TOKEN_KEY_PREV='<previous 32-byte base64 key, when rotating>'
KB_CH_ETL_PASSWORD='<ClickHouse ETL password>'
KB_CH_API_PASSWORD='<ClickHouse GraphQL/kb-index read password>'
```

`kb-index` reads ClickHouse through its `clickhouse_url`, `clickhouse_user`, `clickhouse_password_env` (`KB_CH_API_PASSWORD`), and `clickhouse_timeout_ms` settings in `index.toml`. Set `clickhouse_url = ""` to disable ClickHouse; aggregate routes then return 503 instead of falling back to raw scans. The supplied `config/index.toml` enables `kb_graphql` on `http://127.0.0.1:8123` with a 5-second query timeout.

`KB_USER_AGENT` is used by the one-shot `kb-admin` jobs. The other jobs use their own `user_agent` TOML setting. `KB_TOKEN_KEY_PREV` is optional. After installation:

```sh
systemctl daemon-reload
systemctl enable --now kb-clickhouse kb-store kb-api kb-ingest kb-esi kb-feeds kb-stream kb-index kb-olap kb-graphql kb-nginx
systemctl enable --now kb-admin-schema-watch.timer kb-admin-dims.timer kb-cloudflare-ips.timer
```

`kb-clickhouse.service` runs the supplied Compose deployment with a 4 GiB container limit. It is not necessary to run `docker compose up` separately. The service environment is read from the same environment file; passwords are never Docker command-line arguments.

## Cloudflare configuration

Use a proxied DNS record and the following six rules in this order. The Cache Rules are needed because Cloudflare does not cache JSON by default. "Respect origin" means the Edge TTL setting respects the origin `Cache-Control` header.

1. **Cache Rule — killmail KV:** expression `/v1/killmails/*`, method GET; eligible for cache, Edge TTL = respect origin. The one-year immutable responses and the 15-second unknown-id responses are intentional.
2. **Cache Rule — event feed:** `/v1/feed/*`; eligible for cache, Edge TTL = respect origin. Completed batches are immutable; the head and incomplete batches are short-lived.
3. **Cache Rule — search and GraphQL:** `/v1/search/*`, `/v1/characters/*`, `/v1/corporations/*`, `/v1/alliances/*`, `/v1/ship-types/*`, `/v1/systems/*`, `/v1/constellations/*`, `/v1/regions/*`, and `/graphql` with method GET; eligible for cache, Edge TTL = respect origin. GraphQL POST remains `no-store`.
4. **Cache Rule — bypass dynamic endpoints:** `/v1/stream`, `/auth/*`, and `/v1/submissions*`; bypass cache. SSE must not be cached, and SSO cookies and submission responses must not be shared.
5. **Origin lockdown:** allow only Cloudflare IPv4/IPv6 ranges at the origin firewall, or use Authenticated Origin Pulls. A Cloudflare Tunnel is an alternative; test `curl -N` through it before choosing it because some `cloudflared` versions have buffered SSE.
6. **Cache Rule — dump:** `/v1/dump/*`; eligible for cache, Edge TTL = respect origin. Parquet shard names contain their generation and are immutable; `manifest.json` has a 60-second cache lifetime.

Keep the rules within the Free plan's Cache Rules allowance. The rules do not replace the origin firewall: a direct client can otherwise supply a forged `CF-Connecting-IP` header and evade the per-IP limits.

## Origin lockdown and nginx

The firewall should permit public TCP 80/443 only from the ranges in `deploy/nginx/cloudflare-ips.conf`, and deny all other public access to the application ports. Use TLS at the origin when Cloudflare's Full (strict) mode is selected; the supplied server listens on HTTP 80 and can be put behind the site's origin TLS configuration. The Cloudflare service refreshes the ranges daily and reloads nginx after `nginx -t` succeeds.

`real_ip_header CF-Connecting-IP` and `real_ip_recursive on` are applied only to the generated Cloudflare ranges. `/v1/queue` is proxied to `kb-ingest` with the KV rate zone and returns `Cache-Control: public, max-age=5`; lane statistics are also memoized in-process for five seconds. Shared caches such as Cloudflare can honor the header, while direct nginx requests use the in-process cache. The rate zones are per real client IP: submissions 600 requests/minute, auth 20/minute, GraphQL 30/minute, search 600/minute, KV and feed 3,000/minute, and dump 60/minute. The SSE connection limit is 20 per client IP. Private, loopback, link-local, carrier-grade NAT, unique-local IPv6, and link-local IPv6 addresses use an empty nginx limit key and bypass these limits. Submission bodies are limited to 1 MiB; all other bodies to 64 KiB. Check both `nginx -t` and a real request after changing the range file.

For `/v1/stream`, nginx uses HTTP/1.1, an empty `Connection` header, `proxy_buffering off`, no gzip, no request buffering, and a 3,700-second read timeout. The service's 15-second heartbeat and 3,300-second maximum connection lifetime are shorter than Cloudflare's proxy timeouts. Do not add a response cache or gzip rule that overrides this location.

## Provider-compatible routes

The compatibility layer adds `/api`, `/poll/*`, `/listen.php`, `/socket.io/*`, `/ephemeral/*`, `/history/*`, `/post/*`, and `/cache/bypass/healthcheck/` to the public nginx surface. `/api/feed/*`, archive and polling routes go to `kb-stream`; `/api/killmail/add/*`, `/api/killmail/post`, and `/post/*` go to `kb-ingest`; other `/api/*` routes go to `kb-index`. `/cache/*` also goes to `kb-index`.

Use these Cloudflare behaviors in addition to the native rules:

- Cache compatible GET query/read routes (`/api/killID/*`, `/api/kills/*`, `/api/losses/*`, `/api/killmails/*`, `/api/history/*`, `/ephemeral/*`, `/history/*`, `/api/prices/*`, `/api/filter-source`, `/api/topk`, `/api/top10`, `/api/entity/*`, `/api/kill/*`, and `/api/search`) with **respect origin**. Their response cache headers determine freshness. Do not cache POST bodies or submission responses.
- Bypass `/api/feed/stream`, `/socket.io/*`, `/poll/*`, `/listen.php`, `/post/*`, and `/api/killmail/add/*`. Long-poll responses must not be shared between clients. `/api/feed/stream` uses the same buffering and heartbeat requirements as `/v1/stream`; Socket.IO and killmail.stream polls use shorter 20–75 second proxy read timeouts.
- Keep the origin lockdown and per-IP limits on these routes. The compatibility APIs use the existing search, key-value, submission, and stream zones. `/api/feed/stream` and `/socket.io/*` count toward the stream connection limit.

### Aggregate query budget

`kb-index` logs requests slower than 250ms for ordinary routes and slower than 10 seconds for `/api/topk` and `/api/top10`; it does not abort them with 408. Ranking requests run aggregate SQL over ClickHouse `kb.kills` and `kb.attackers` (join on `killmail_id` and `killmail_time`) with a full fixed `[from, to)` window; they no longer scan Tantivy or load raw store bodies, and there is no 100,000-record truncation. `sampleSize` is the full window count and `truncated` stays `false` for response compatibility. ClickHouse queries have a separate `clickhouse_timeout_ms` bound (default 25 seconds) and ranking responses carry `dataThrough` (newest matching `killmail_time`) beside `generatedAt`.

The same ClickHouse backend serves `/api/stats/{kind}/{id}/{sort}/`, `/api/recentactivity/`, `/api/history` daily counts, `/api/killmails/count`, and the SocketKill `/api/search` `total` count. Search page records remain Tantivy/raw-store reads. All aggregate SQL is parameterized, windows/limits are bounded, and a disabled or failing ClickHouse returns a clear 503 `unavailable` rather than a raw-store 408 fallback. ClickHouse freshness is surfaced as `dataThrough` on topk/stats and as `clickhouse.latest`/`clickhouse.lagSeconds` on `/v1/search/status`; operators should compare these with `generatedAt`/current time because `kb-olap` can lag live ingest.

Ranking responses carry `Cache-Control: public, max-age=60` so Cloudflare and nginx can cache them with respect-origin semantics. A one-permit in-process semaphore serializes ranking query batches per `kb-index` process, and concurrent cold requests for the same window and `k` share the in-process result. Requests slower than the route threshold are logged by `slow_request` without being aborted; a ClickHouse query timeout/failure returns 503. If latency still exceeds the edge budget, cache or shorten `clickhouse_timeout_ms`; no 100k raw scan remains.

`kb-olap` now computes `kb.kills.value_total` from `data_dir/prices`; topk `topValue` and stats ISK totals depend on that column. Existing ClickHouse rows written before this change have `value_total = NULL` and require an OLAP backfill/rebuild (re-ingest or rebuild `kb.kills`) for correct ISK values. Attacker group rankings and recentactivity group expansion also depend on `kb.dim_type` being populated by the normal dimension sync (`dim_type.group_id`); keep dims in sync with `kb-admin dims`.

Provider response formats and unsupported auxiliary endpoints are documented in `docs/COMPATIBILITY.md`.

## Health checks and alerts

Scrape the localhost metrics listeners and alert on both service health and data freshness. At minimum, configure the following:

| Signal | Alert condition and response |
|---|---|
| Process and restart health | Alert on a failed unit, repeated `Restart=on-failure` transitions, or `up == 0` for any service. Check `journalctl -u <unit>` before restarting blindly. |
| R2Z2 freshness | Alert when `time() - kb_feed_last_success_timestamp_seconds{source="r2z2"} > 900` while authorized ESI character/corporation feeds are still producing kills. Inspect `kb_feed_errors_total{source="r2z2"}` and logs for a 403 ban, blank/invalid User-Agent, upstream failure, or expired cursor. Failover is automatic; do not run all three sources continuously. |
| Feed errors | Alert on a sustained increase in `kb_feed_errors_total` or `kb_feed_skipped_total`, and on `kb_esi_polls_total{outcome="needs_reauth"}` or `forbidden_role`. Reauthorize the affected character or restore the Director role. |
| Ingestion | Alert on rising `kb_ingest_upstream_total`, `kb_ingest_bad_pair_total`, `kb_ingest_bad_body_total`, `kb_ingest_suspensions_total`, or a persistently full queue from `/internal/v1/queue`. Check ESI rate-limit pauses before increasing the token budget. |
| Store | Alert on a `kb_store_conflicts_total` increase, a failed `kb-store verify`, and free space below the configured `min_free_bytes` (5 GiB in the supplied config). Keep the HDD bulk filesystem and the SSD/journal filesystem separate in capacity checks. |
| Derived tiers | Alert on `kb_olap_lag_events` remaining above its normal baseline, `kb_olap_errors_total` increasing, `/v1/search/status` `clickhouse.lagSeconds` exceeding the normal OLAP lag, ClickHouse aggregate 503s, and a growing `/v1/search/status` `lag_events`. Also monitor `kb_extract_errors_total` and the index/OLAP quarantine logs. |
| SSE | Alert on `kb_stream_connections` near the configured cap, `kb_stream_lagged_total`, `kb_stream_queue_full_total`, `kb_stream_broadcast_lagged_total`, and `kb_stream_rejected_global_total` or `kb_stream_rejected_per_ip_total`. A full client queue is a slow client, not a reason to raise the unbounded buffer. |
| GraphQL | Alert on `kb_graphql_query_errors_total` and ClickHouse health. A query timeout should be addressed with the time window or query shape, not by removing the ClickHouse read limits. |
| Schema drift | Alert on the textfile gauge `kb_schema_watch_changed == 1` in `/var/lib/killapi/schema-watch.prom`. The schema-watch service exits 3 on a detected change; that is a successful watch with an operator decision required, not a failed timer. |
| Memory and file descriptors | Alert on RSS approaching each unit's `MemoryMax`, especially `kb-stream`, and on file descriptors approaching 262,144 for stream/nginx or 65,536 for the other services. |

A normal alert response is to inspect the raw store first, then the feed and ingest queues, and finally the derived tier. The store is the source of truth; rebuilding an index or OLAP table does not repair raw data.

## Backup and recovery

Back up the raw store, operational state, and the deployment configuration. The Tantivy index and ClickHouse tables are rebuildable and can be backed up for faster recovery, but they are not the primary copy.

### Raw store

For a consistent file-level backup, stop the public consumers and then the store:

```sh
systemctl stop kb-nginx kb-esi kb-feeds kb-graphql kb-index kb-olap kb-stream kb-api kb-ingest
systemctl stop kb-store
kb-store verify --config /etc/killapi/store.toml
```

Copy `/var/lib/killapi/store/` (including `MANIFEST.json`, `formats.json`, and the journal) and `/srv/killapi/bulk/packs/` and `/srv/killapi/bulk/events/` with `rsync -a` or an equivalent snapshot. Preserve the same filesystem layout when restoring. The manifest and all packs/events it references must be from the same backup. Do not copy only the newest pack or only the manifest.

Restore into an empty store layout, restore ownership to `killapi:killapi`, and run:

```sh
kb-store verify --config /etc/killapi/store.toml
```

Start `kb-store` only after verification exits 0. Startup truncates an incomplete active journal/event tail and recovers its complete prefix; a corrupt closed file is a hard integrity error and must be restored from backup or re-imported. Start the API, ingest, stream, index, OLAP, feeds, ESI, GraphQL, and nginx services after the store is healthy.

### Operational state

Back up `/var/lib/killapi/ingest/ingest.sqlite3` and `/var/lib/killapi/esi/esi.sqlite3` with SQLite's online backup command while the service is running, or stop the service and copy the database and its WAL files. Also back up `/var/lib/killapi/feeds/*.json`, `/var/lib/killapi/schema-watch.json`, `/var/lib/killapi/sde/dims.json`, and `/etc/killapi/` (including the environment file, stored separately with appropriate permissions). The SQLite databases are not interchangeable: each belongs to its own service.

For a SQLite online backup, use `sqlite3 /var/lib/killapi/ingest/ingest.sqlite3 '.backup "/backup/ingest.sqlite3"'` and the corresponding command for `esi.sqlite3`. Restore the database while its owning service is stopped.

### Rebuildable tiers

ClickHouse data is on `/srv/killapi/bulk/clickhouse`; stop the container and take a filesystem snapshot or use a ClickHouse backup tool. Keep `deploy/clickhouse/schema.sql` and the user/config XML with the backup. To reconstruct the warehouse instead, start ClickHouse, apply the schema, and run `kb-olap --config /etc/killapi/olap.toml rebuild` after the raw store is healthy.

To rebuild the simple-criteria index, stop `kb-index`, run `systemctl start kb-index-rebuild`, and start `kb-index` when the one-shot service completes. The rebuild unit has a 2,500 MiB cap and uses the actual `kb-index rebuild` subcommand. After an extractor fix, replay `kb-admin requeue-quarantine index` and `kb-admin requeue-quarantine olap` as appropriate.

If a site was down for a long time, use R2Z2 gap-fill and the normal feed cursor before resorting to a full backfill. The raw store remains usable while ClickHouse or Tantivy is rebuilt.

`kb-index` compares its persisted commit payload with store coverage at startup. A persisted `phase: follow` is not trusted alone: if `next_pack <= max_pack` (`max_id >> 16`), startup treats the bulk as interrupted and resumes from `next_pack` instead of entering follow-only mode. Bulk document additions replace any existing killmail ID, so resuming into a partially indexed directory does not create duplicate documents. Completion writes `phase: follow` with `next_pack = max_pack + 1`; subsequent restarts skip completed bulk scanning.

Check `/v1/search/status` for `phase`, `next_pack`, `max_pack`, `bulk_complete`, and `docs` when investigating missing search results or a large raw-store/index gap. `lag_events` can remain zero while an incomplete bulk is resumed because live following advances the cursor; use `bulk_complete` and `next_pack` versus `max_pack` to detect that state.

## SSE scale and incident response

The stream service is configured for 50,000 connections, 20 per client IP, four shards, 64 queued frames per client, and a 3,300-second maximum lifetime. The supplied 20,000-connection/50-events-per-second gate passed with maximum event latency 510.604 ms and 495.9 MB RSS; the unit's 1,500 MiB cap leaves room for the 50,000-connection target. Keep `LimitNOFILE=262144` and nginx `worker_connections 65535`; lowering either can look like an application timeout.

Use the following checks after a deployment and during a suspected buffering incident:

```sh
curl -N --no-buffer https://<zone>/v1/stream
curl -N --no-buffer 'https://<zone>/v1/stream?since=<last-sequence>'
```

The first bytes should be the comment pad, followed by `: hb` comments every 15 seconds even when no kills arrive. A reconnect with `Last-Event-ID` must resume without gaps or duplicates. A `lagged` event means the client should reconnect with that ID; it is not a lost store event. Test through Cloudflare, not only directly against the origin.

For more than 50,000 connections, run additional `kb-stream` instances with distinct listeners and add their sockets to `upstream kb_stream`. They are stateless: each follows the event log and clients resume using `Last-Event-ID`. Add instances before increasing the per-host memory cap. Use `/v1/feed/head` and `/v1/feed/batches/{start}` for bulk consumers so Cloudflare absorbs the traffic. If using a tunnel, verify that `curl -N` receives both heartbeats and the first kill promptly; if not, move the SSE endpoint to the direct nginx origin.

## Scheduled maintenance

- `kb-store` seals journals internally; no separate seal timer is required. Pack builds use zstd level 3 and 64 MiB journal batches so sustained backfills do not spend most of their time in level-19 compression. The production block cache is 128 MiB; keep the 600 MiB store memory cap in mind when increasing it.
- `kb-admin-schema-watch.timer` runs daily and records the ESI schema hash. Review a changed report before changing `esi.compat_date`; every record retains its effective compatibility date.
- `kb-admin-dims.timer` runs weekly, reads the official `https://sde.evetech.net/tranquility/latest/` release metadata and FlatBuffers tables conditionally, and then runs `kb-olap dims load`. Geography and ship-group dimensions are as of the SDE at load time; universe item/map APIs are not used for these dimensions.
- `kb-cloudflare-ips.timer` runs daily, atomically updates the trusted ranges, validates nginx, and reloads it.

After a unit or configuration change, run `systemd-analyze verify /etc/systemd/system/kb-*.service /etc/systemd/system/kb-*.timer`, `nginx -t`, and `systemctl daemon-reload`. Do not start a second store process against the same directory: its exclusive `LOCK` is intentional.
