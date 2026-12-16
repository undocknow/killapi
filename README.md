# killapi

A self-hostable EVE Online killmail archive and query service. killapi collects killmail ID/hash pairs, fetches the original bodies from EVE ESI, stores them in a durable raw store, and exposes them through REST, SSE, GraphQL, and Parquet interfaces.

## Features

- **Durable raw storage:** one writer, immutable records, an event log, sealed packs, and integrity verification.
- **Resilient collection:** supervised failover across R2Z2, killmail.stream, and SocketKill; authenticated character and corporation ESI feeds; public API submissions; EVERef backfills.
- **Independent sites:** peer following and dump-based anti-entropy discover missing ID/hash pairs without sharing store files.
- **Several consumption models:** raw key-value reads, NDJSON batches, filtered search, resumable SSE, sequence-based feed batches, GraphQL analytics, and Parquet ID dumps.
- **Rebuildable derived tiers:** Tantivy search and ClickHouse OLAP follow the raw store and can be reconstructed after a failure or extractor change.
- **Production deployment:** Unix-socket services behind nginx, Prometheus metrics, systemd units, Cloudflare configuration, and an operations runbook.

## Architecture

```mermaid
flowchart LR
    R2Z2[R2Z2] --> Feeds[kb-feeds]
    KMS[killmail.stream] --> Feeds
    SK[SocketKill] --> Feeds
    Peers[Peer sites] --> Feeds
    Feeds --> Ingest[kb-ingest]
    EsiFeeds[kb-esi authorized feeds] --> Ingest
    Submit[API submissions] --> Ingest
    Ingest -->|fetch killmail bodies| ESI[(EVE ESI)]
    Ingest -->|append| Store[(kb-store\nraw packs, journal, event log)]
    Store --> API[kb-api]
    Store --> Stream[kb-stream]
    Store --> Index[kb-index Tantivy]
    Store --> OLAP[kb-olap]
    OLAP --> CH[(ClickHouse)]
    CH --> GraphQL[kb-graphql]
    Store -->|raw bodies| GraphQL
    API --> Edge[nginx]
    Stream --> Edge
    Index --> Edge
    GraphQL --> Edge
    Ingest --> Edge
    EsiFeeds --> Edge
    Edge --> Clients[Public clients]
```

`kb-store` is the source of truth and the only store writer. Search, OLAP, and GraphQL are derived, eventually consistent views; rebuilding them does not change raw records. A peer discovers records through another site's feed and dumps, then fetches the bodies from ESI through its own ingest queue.

### Workspace components

| Binary | Responsibility | Sample metrics listener |
|---|---|---:|
| `kb-store` | Sole raw-store writer, internal read/append API, sealing, import, and verification | `127.0.0.1:9101` |
| `kb-api` | Raw killmail reads, batch reads, store status, and Parquet ID dumps | `127.0.0.1:9102` |
| `kb-ingest` | Durable work queue, submission API keys, ESI retrieval, and store appends | `127.0.0.1:9103` |
| `kb-esi` | EVE SSO sessions and authorized character/corporation feed polling | `127.0.0.1:9104` |
| `kb-feeds` | Upstream source failover, peer following, and anti-entropy | `127.0.0.1:9105` |
| `kb-stream` | Filtered SSE, resume/replay, and NDJSON event-feed batches | `127.0.0.1:9106` |
| `kb-index` | Tantivy simple-criteria search index and search API | `127.0.0.1:9107` |
| `kb-olap` | ClickHouse ETL, dimension loading, and rebuilds | `127.0.0.1:9108` |
| `kb-graphql` | Read-only GraphQL queries over ClickHouse with raw-store lookups | `127.0.0.1:9109` |
| `kb-admin` | Backfill, gap-fill, key management, dimensions, schema watch, fixtures, and benchmarks | — |
| `kb-mock` | Deterministic ESI, SSO, R2Z2, killmail.stream, and SocketKill test servers | — |

`kb-core` contains shared storage, extraction, summary, ID, time, and HTTP code. `kb-testkit` supplies fixtures and protocol mocks. In production, only nginx is publicly exposed; application and metrics listeners remain on Unix sockets or loopback.

## Quick start

### Prerequisites

- Linux and Rust **1.99 or newer**; the workspace uses Rust edition 2024.
- Standard C build tools, including `cc` and `pkg-config`.
- For the end-to-end harness: a running Docker daemon, Bash, curl, Python 3, and `sha1sum`. `jq` is recommended; the script supplies a limited Python fallback.
- ClickHouse for the OLAP and GraphQL services. The supplied deployment uses Docker; the end-to-end harness starts its own container when the image is available.

### Build and test

```sh
cargo build --workspace --bins
cargo test --workspace
./scripts/e2e.sh
```

`cargo test --workspace` runs the crate unit and integration tests. ClickHouse-backed tests skip when `KB_TEST_CLICKHOUSE_URL` is not set.

The end-to-end script builds all binaries, starts real services against deterministic upstream mocks, creates temporary Unix sockets and state directories, and runs nginx in Docker. It exercises submissions, source ingestion, search pagination, SSE replay, peer anti-entropy, dumps, schema drift, and—when ClickHouse is available—OLAP and GraphQL. All mutable state is under a temporary directory that is removed on exit. A successful run ends with `all assertions passed`; `ClickHouse=0` means the optional ClickHouse checks were skipped.

### Run services from the sample configuration

The files in `config/` target `/var/lib/killapi`, `/srv/killapi/bulk`, and `/run/killapi`. For an unprivileged development instance, adjust those paths and the metrics ports first. Set each configured `user_agent` to an application name/version and operator contact; ingest, feeds, and ESI require a nonblank value.

Start the store before its readers and before ingest:

```sh
export KB_INTERNAL_TOKEN='<random internal bearer token>'

target/debug/kb-store --config config/store.toml serve
target/debug/kb-ingest --config config/ingest.toml
target/debug/kb-api --config config/api.toml
```

Each service runs in the foreground, so use separate terminals or a process supervisor. Start `kb-stream`, `kb-index`, and the other required services with their corresponding `--config` files. `kb-olap` and `kb-graphql` also need ClickHouse and their password environment variables. `kb-esi` needs the SSO settings below. Production startup order and nginx wiring are in [Operations](docs/OPERATIONS.md).

Most service binaries default to `/etc/killapi/<service>.toml`; `--config` overrides that path. `kb-store` requires a subcommand, while `kb-index` and `kb-olap` default to `serve` when no subcommand is given.

## Configuration

Sample TOML files live in [`config/`](config/). Listener values accept `unix:/path/to.sock` or `tcp:127.0.0.1:PORT`. A `store_view` can read local store files with `file:` or use a remote store endpoint. Internal TCP listeners require `KB_INTERNAL_TOKEN`; Unix-socket internal requests rely on socket filesystem permissions.

Keep secrets in the environment rather than TOML or command lines:

| Variable | Used for |
|---|---|
| `KB_INTERNAL_TOKEN` | Bearer authentication for internal TCP APIs and remote store reads |
| `KB_USER_AGENT` | `kb-admin` network jobs; the long-running services use their TOML `user_agent` values |
| `KB_SSO_CLIENT_SECRET` | EVE SSO token exchange in `kb-esi` |
| `KB_SESSION_KEY` | Base64-encoded 32-byte key for signed browser sessions |
| `KB_TOKEN_KEY` | Base64-encoded 32-byte key for encrypted ESI refresh tokens |
| `KB_TOKEN_KEY_PREV` | Optional previous token key during rotation |
| `KB_CH_ETL_PASSWORD` | ClickHouse `kb_etl` user in `kb-olap` |
| `KB_CH_API_PASSWORD` | ClickHouse `kb_graphql` user in `kb-graphql` |

Services emit JSON logs controlled by `RUST_LOG`. Each `metrics_listen` exposes Prometheus text at `GET /metrics`; these are separate loopback listeners, not nginx routes.

## API overview

Killmail, search, event, dump, and GraphQL read APIs are unauthenticated. Set a base URL for the examples:

```sh
BASE_URL='https://killapi.example.com'
KILLMAIL_ID='123456789'
```

Fetch the original body and its hash:

```sh
curl -i "$BASE_URL/v1/killmails/$KILLMAIL_ID"
curl "$BASE_URL/v1/killmails/$KILLMAIL_ID/hash"
```

Search summaries and open a resumable stream:

```sh
curl "$BASE_URL/v1/search/killmails?character=42&limit=50&order=desc"
curl -N --no-buffer "$BASE_URL/v1/stream?since=0&include=summary"
```

Query the OLAP tier:

```sh
curl "$BASE_URL/graphql" \
  -H 'content-type: application/json' \
  --data '{"query":"{ killmails(first: 10) { items { id hash time } next } }"}'
```

Main public surfaces:

| Surface | Endpoints |
|---|---|
| Raw records | `GET /v1/killmails/{id}`, `GET /v1/killmails/{id}/hash`, `GET /v1/killmails/{id}/{hash}`, `POST /v1/killmails/batch` |
| Health/status | `GET /v1/status`, `GET /v1/search/status`, GraphQL `olapStatus` |
| Search | `GET /v1/search/killmails` plus character, corporation, alliance, ship-type, system, constellation, and region shortcuts |
| Live/bulk events | `GET /v1/stream`, `GET /v1/feed/head`, `GET /v1/feed/batches/{start}` |
| Analytics | `GET` or `POST /graphql` |
| Dumps | `GET /v1/dump/manifest.json`, `GET /v1/dump/ids/{filename}` |
| Submissions | `POST /v1/submissions`, `GET /v1/submissions/{id}` |
| EVE authorization | `/auth/login`, `/auth/callback`, `/auth/me`, `/auth/logout`, `/auth/authorizations/...` |

See the [API reference](docs/API.md) for parameters, response formats, pagination, filters, caching, and examples.

Public read, submission, stream, and provider routes use permissive CORS for browser clients. SSO routes mirror the request origin and allow credentials.

## Provider-compatible APIs

The public edge also exposes host-replacement-compatible zKillboard, EVE-KILL, killmail.stream, and SocketKill routes. These include zKillboard modifiers/R2Z2/submissions, EVE-KILL killmail/history/feed APIs, killmail.stream full/fast long polling and RedisQ, and SocketKill REST plus Engine.IO HTTP polling. Actual WebSocket upgrades are optional; native `/v1` behavior is unchanged.

The static [web portal](portal/index.html) at `/` includes the API explorer, live health cards, request workbench, killmail lookup, and live stream demo with Native SSE, EVE-KILL SSE, killmail.stream full/fast, RedisQ, and Socket.IO HTTP polling. It uses same-origin requests and needs no build step.

See [Provider compatibility](docs/COMPATIBILITY.md) for the complete route inventory, examples, and locally available metadata versus nullable enrichment fields.

## Data lifecycle and consistency

1. A feed, authorized ESI poller, peer, or public submission supplies an ID/hash pair.
2. `kb-ingest` persists the work item, fetches the body from ESI, and appends it through `kb-store`.
3. The raw record becomes available through `kb-api` and its store event becomes available to `kb-stream` and derived tiers.
4. `kb-index` and `kb-olap` extract their own representations. Records with unsupported or drifting schemas remain in the raw store and are quarantined in the affected derived tier.
5. Sealed store packs appear in the Parquet dump manifest. Dumps contain ID/index metadata, not complete raw bodies; use the raw or batch API to retrieve bodies.

An EVEREF backfill bypasses the ESI queue: `kb-admin backfill everef` reads each complete killmail body from the archive and writes `kb-store` append frames directly. By default it writes frames to stdout for `kb-store import` on a stopped store. With `--store-url unix:/run/killapi/store.sock` (or an HTTP URL), it batches frames to the running store's `/internal/v1/append` endpoint instead, using `--internal-token-env` for the bearer token. Neither mode enqueues an ID/hash pair or calls ESI, so ESI rate limits and token budgets do not apply.

The store directory has an exclusive writer lock. Do not run two `kb-store` processes against the same directory. Back up the raw store and operational SQLite/state files; Tantivy and ClickHouse can be rebuilt, but they are not substitutes for the raw backup.

## Administration

Common one-shot commands:

```sh
kb-store --config /etc/killapi/store.toml verify
kb-store --config /etc/killapi/store.toml seal-now
kb-index --config /etc/killapi/index.toml rebuild
kb-olap --config /etc/killapi/olap.toml rebuild
kb-olap --config /etc/killapi/olap.toml dims load

kb-admin key create --name my-client --rate-per-hour 6000 --burst 5000
kb-admin key list
kb-admin backfill everef --from 2026-01-01 --to 2026-01-02
kb-admin gapfill r2z2 --from 2026-01-01 --to 2026-01-02
kb-admin requeue-quarantine index
kb-admin requeue-quarantine olap
```

`kb-admin` network commands require `--user-agent` or `KB_USER_AGENT`. Its default ingest endpoint is `unix:/run/killapi/ingest-internal.sock`; override it with `--ingest-url` when necessary. An EVERef backfill writes append frames to stdout, so pipe it to `kb-store import` when importing directly into a stopped store. See `kb-admin --help` and the command-specific help for all options.

## Development

Run the project checks before submitting a change:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
./scripts/e2e.sh
```

Use `kb-mock` and `kb-testkit` for deterministic upstream behavior. Exercise public behavior through the service routers and keep raw-format compatibility explicit when changing extractors. Update the sample configuration, deployment files, and documentation when user-visible behavior changes.

For installation, Cloudflare and nginx rules, alerts, backups, recovery, SSE scaling, and scheduled maintenance, read [docs/OPERATIONS.md](docs/OPERATIONS.md). Deployment assets are under [`deploy/`](deploy/), and the full-stack development harness is [`scripts/e2e.sh`](scripts/e2e.sh).
