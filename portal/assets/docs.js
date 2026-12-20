window.KILLAPI_DOCS = {
  native: [
    {
      id: "native-status", method: "GET", path: "/v1/status", title: "Store status",
      description: "Raw-store health, record count, sequence, and ingestion lag.",
      auth: "None", response: "Store status JSON"
    },
    {
      id: "native-queue", method: "GET", path: "/v1/queue", title: "Ingest queue",
      description: "Read pending killmails, per-lane queue depth, and ESI token budgets.",
      auth: "None", response: "Queue status JSON"
    },
    {
      id: "native-kill", method: "GET", path: "/v1/killmails/{id}", title: "Raw killmail",
      description: "Retrieve the original ESI killmail body by its numeric ID.",
      auth: "None", response: "Original ESI JSON",
      params: [["id", "Numeric killmail ID."]]
    },
    {
      id: "native-hash", method: "GET", path: "/v1/killmails/{id}/hash", title: "Killmail hash",
      description: "Retrieve the ESI hash for a killmail without downloading its body.",
      auth: "None", response: "Plain text hash", params: [["id", "Numeric killmail ID."]]
    },
    {
      id: "native-batch", method: "GET", path: "/v1/killmails/batch?ids=1001,1002", title: "Batch killmails",
      description: "Fetch up to 500 raw records in NDJSON order. GET supports comma-separated or repeated ids; POST remains compatible.",
      auth: "None", response: "NDJSON", body: '{"ids":[1001,1002]}',
      params: [["ids", "Up to 500 numeric IDs, comma-separated or repeated."]]

    },
    {
      id: "native-search", method: "GET", path: "/v1/search/killmails?character=42&limit=50", title: "Search killmails",
      description: "Cursor-paginated summaries filtered by entity, location, time, or involvement.",
      auth: "None", response: "Search summary JSON",
      params: [["character", "Character ID; can be repeated."], ["limit", "Maximum page size."], ["order", "desc or asc."]]
    },
    {
      id: "native-search-status", method: "GET", path: "/v1/search/status", title: "Search status",
      description: "Inspect the Tantivy index and its ingestion lag.", auth: "None", response: "Search status JSON"
    },
    {
      id: "native-stream", method: "GET", path: "/v1/stream?since=0&include=summary", title: "Native SSE",
      description: "Resumable native SSE feed with summaries and Last-Event-ID support.",
      auth: "None", response: "text/event-stream"
    },
    {
      id: "native-feed-head", method: "GET", path: "/v1/feed/head", title: "Feed head",
      description: "Read the current store event sequence before starting a replay.",
      auth: "None", response: "Sequence JSON"
    },
    {
      id: "native-feed-batch", method: "GET", path: "/v1/feed/batches/{start}", title: "Feed batches",
      description: "Replay a store event batch from a cursor.", auth: "None", response: "Event batch JSON"
    },
    {
      id: "native-dump", method: "GET", path: "/v1/dump/manifest.json", title: "Dump manifest",
      description: "List available ZSTD Parquet shards for bulk ID/index metadata.",
      auth: "None", response: "Dump manifest JSON"
    },
    {
      id: "native-submissions", method: "POST", path: "/v1/submissions", title: "Submit killmails",
      description: "Submit up to 5,000 ID/hash pairs for asynchronous ESI ingestion. API key is optional in the current open mode; no per-key quota is enforced.",
      auth: "Optional Bearer API key", response: "202 accepted JSON", body: '{"killmails":[{"id":1001,"hash":"0123456789abcdef0123456789abcdef01234567"}]}',
      params: [["killmails", "Array of ID/hash pairs."]]
    },
    {
      id: "native-submission-status", method: "GET", path: "/v1/submissions/{id}", title: "Submission status",
      description: "Poll a submission until its body is stored or its failure is known.",
      auth: "None", response: "Submission state JSON"
    },
    {
      id: "native-graphql", method: "POST", path: "/graphql", title: "GraphQL analytics",
      description: "Query killmails and OLAP aggregates with introspection. Subscriptions use text/event-stream on the same endpoint, with next/complete events.",
      auth: "None", response: "GraphQL JSON or text/event-stream", body: '{"query":"{ killmails(first: 10) { items { id hash time } next } }"}'
    },
    {
      id: "native-auth", method: "GET", path: "/auth/login?kind=killmails", title: "EVE SSO login",
      description: "Start EVE SSO authorization for the configured ingestion scope.",
      auth: "Browser session", response: "Redirect to EVE SSO"
    }
  ],
  zkill: [
    {
      id: "zkill-query", method: "GET", path: "/api/kills/systemID/30000142/page/1/", title: "zKillboard query",
      description: "Use zKillboard’s slash-separated modifiers and return ESI objects with zkb metadata.",
      auth: "None", response: "ESI + zkb array",
      params: [["kills|losses", "Involvement side."], ["systemID", "Solar system ID."], ["page", "Page 1–100; at most 200 records."]]
    },
    {
      id: "zkill-killid", method: "GET", path: "/api/killID/{id}/", title: "zKillboard kill",
      description: "Retrieve one ESI body and its zKillboard-compatible metadata.",
      auth: "None", response: "One-element ESI + zkb array"
    },
    {
      id: "zkill-stats", method: "GET", path: "/api/stats/shipTypeID/587/kills/", title: "zKillboard statistics",
      description: "Entity and type statistics with kills, losses, and values when available.",
      auth: "None", response: "Statistics JSON"
    },
    {
      id: "zkill-prices", method: "GET", path: "/api/prices/{typeID}/", title: "zKillboard prices",
      description: "Read the available item price history; unpriced items are represented by the local compatibility metadata.",
      auth: "None", response: "Price JSON"
    },
    {
      id: "zkill-related", method: "GET", path: "/api/related/30000142/202510311800/", title: "Related battle report",
      description: "A related report with one teamA and an empty teamB; full battle clustering is not performed.",
      auth: "None", response: "Related report JSON"
    },
    {
      id: "zkill-post", method: "POST", path: "/post/", title: "Submit to zKillboard",
      description: "Submit an ID/hash pair through the zKillboard-compatible ingestion endpoint.",
      auth: "None", response: "Submission JSON", body: '{"id":1001,"hash":"0123456789abcdef0123456789abcdef01234567"}'
    },
    {
      id: "zkill-r2z2", method: "GET", path: "/ephemeral/{sequence}.json", title: "R2Z2 event",
      description: "Fetch the ESI body and hash for an R2Z2 store sequence.",
      auth: "None", response: "R2Z2 JSON"
    },
    {
      id: "zkill-r2z2-head", method: "GET", path: "/ephemeral/sequence.json", title: "R2Z2 head",
      description: "Get the current R2Z2-compatible event sequence.", auth: "None", response: "Sequence JSON"
    },
    {
      id: "zkill-history", method: "GET", path: "/history/{YYYYMMDD}.json", title: "zKillboard history",
      description: "Read daily killmail maps; raw arrays are available under /history/raw/{YYYYMMDD}.json.",
      auth: "None", response: "History JSON"
    }
  ],
  evekill: [
    {
      id: "evekill-list", method: "GET", path: "/api/killmails?limit=10", title: "EVE-KILL killmails",
      description: "List newest-first summaries with nullable SDE enrichment and cursor pagination. `before` descends and `after` ascends.",
      auth: "None", response: "Paginated killmail summaries",
      params: [["limit", "10–100; values outside the range are clamped."], ["before", "Exclusive killmail ID cursor."], ["after", "Exclusive killmail ID cursor."]]
    },
    {
      id: "evekill-kill", method: "GET", path: "/api/killmails/{id}", title: "EVE-KILL killmail",
      description: "Read a complete EVE-KILL summary and detail envelope.",
      auth: "None", response: "EVE-KILL killmail JSON"
    },
    {
      id: "evekill-esi", method: "GET", path: "/api/killmails/{id}/esi", title: "EVE-KILL ESI",
      description: "Retrieve the raw ESI-format body through the EVE-KILL compatibility route.",
      auth: "None", response: "Original ESI JSON"
    },
    {
      id: "evekill-fit", method: "GET", path: "/api/killmails/{id}/fitting", title: "EVE-KILL fitting",
      description: "Inspect fitted modules and slot groups derived from the killmail.",
      auth: "None", response: "Fitting JSON"
    },
    {
      id: "evekill-search", method: "POST", path: "/api/killmails/search", title: "EVE-KILL bulk search",
      description: "Filter records by a bounded time range and return schema-linked results.",
      auth: "None", response: "Search envelope", body: '{"from":"2026-12-09","to":"2026-12-11","limit":10}',
      params: [["from", "Inclusive date/time lower bound."], ["to", "Exclusive date/time upper bound."], ["limit", "Result limit."]]
    },
    {
      id: "evekill-history", method: "GET", path: "/api/history", title: "EVE-KILL history",
      description: "Read daily counts for the current year or a selected year.",
      auth: "None", response: "Schema-linked history JSON"
    },
    {
      id: "evekill-entity", method: "GET", path: "/api/characters/{id}/kills", title: "Entity kills",
      description: "List character, corporation, or alliance kills and losses.",
      auth: "None", response: "Entity kill list JSON"
    },
    {
      id: "evekill-sde", method: "GET", path: "/api/sde/types", title: "SDE types",
      description: "Read compact SDE type metadata and published/unpublished filters.",
      auth: "None", response: "SDE type list"
    },
    {
      id: "evekill-feed", method: "GET", path: "/api/feed", title: "EVE-KILL feed",
      description: "Discover the feed status, polling, and streaming URLs.",
      auth: "None", response: "Feed discovery JSON"
    },
    {
      id: "evekill-feed-status", method: "GET", path: "/api/feed/status", title: "Feed status",
      description: "Read the latest store sequence, number of clients, and topic capacity.",
      auth: "None", response: "Feed status JSON"
    },
    {
      id: "evekill-feed-poll", method: "GET", path: "/api/feed/poll?after=0&limit=10", title: "EVE-KILL feed poll",
      description: "Poll records after a store cursor, with next and last pagination links.",
      auth: "None", response: "Schema-linked feed envelope"
    },
    {
      id: "evekill-universal", method: "GET", path: "/api/search?q=character", title: "Universal search",
      description: "Search character, corporation, alliance, or type names.",
      auth: "None", response: "Universal search results"
    }
  ],
  stream: [
    {
      id: "stream-kms", method: "GET", path: "/poll/demo-queue?stream=full&ttw=0", title: "killmail.stream poll",
      description: "Long-poll full or fast ESI records with an independent queue cursor.",
      auth: "None", response: "Array of ESI records"
    },
    {
      id: "stream-listen", method: "GET", path: "/listen.php?queueID=demo-queue&ttw=0", title: "RedisQ listen",
      description: "Receive a zero/one RedisQ package containing the raw ESI killmail and zkb metadata.",
      auth: "None", response: "RedisQ package JSON"
    },
    {
      id: "stream-feed", method: "GET", path: "/api/feed/stream?topics=all", title: "EVE-KILL SSE",
      description: "Stream live events with optional topic filters and Last-Event-ID replay.",
      auth: "None", response: "text/event-stream"
    },
    {
      id: "stream-native", method: "GET", path: "/v1/stream?since=0&include=summary", title: "Native SSE",
      description: "Native stream with summary and body inclusion options.",
      auth: "None", response: "text/event-stream"
    }
  ],
  socket: [
    {
      id: "socket-search", method: "GET", path: "/api/search?system=30000142&window=1h", title: "SocketKill search",
      description: "Search live events with fixed 50-row pages and exact totals.",
      auth: "None", response: "SocketKill search JSON"
    },
    {
      id: "socket-filter", method: "GET", path: "/api/filter-source", title: "SocketKill filter source",
      description: "Read system, region, ship, and ship-group choices for the browser.",
      auth: "None", response: "Filter source JSON"
    },
    {
      id: "socket-top", method: "GET", path: "/api/topk?period=7d&k=10", title: "SocketKill top K",
      description: "Read fixed-window rankings capped at k (1-100, default 10); period=1h|1d|7d|14d|30d or legacy day=YYYY-MM-DD.",
      auth: "None", response: "Top K JSON"
    },
    {
      id: "socket-top10", method: "GET", path: "/api/top10?period=7d", title: "SocketKill top 10 alias",
      description: "Backward-compatible alias for /api/topk with default k=10.",
      auth: "None", response: "Top K JSON"
    },
    {
      id: "socket-entity", method: "GET", path: "/api/entity/pilot/42", title: "SocketKill entity",
      description: "Read a 30-day pilot, corporation, or alliance activity feed.",
      auth: "None", response: "Entity activity JSON"
    },
    {
      id: "socket-kill", method: "GET", path: "/api/kill/{id}", title: "SocketKill kill",
      description: "Read detailed SocketKill formatting, including slot and victim metadata.",
      auth: "None", response: "SocketKill detail JSON"
    },
    {
      id: "socket-io", method: "GET", path: "/socket.io/?EIO=4&transport=polling", title: "Engine.IO HTTP",
      description: "Start Engine.IO HTTP polling, then exchange Socket.IO packets and raw-kill events.",
      auth: "None", response: "Engine.IO text"
    }
  ]
};
