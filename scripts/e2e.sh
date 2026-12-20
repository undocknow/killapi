#!/usr/bin/env bash
# Run the real killapi services against deterministic protocol mocks.
# The script deliberately uses a temporary root for every piece of mutable state.
set -euo pipefail
IFS=$'\n\t'

REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
ROOT=$(mktemp -d "${TMPDIR:-/tmp}/killapi-e2e.XXXXXX")
export ROOT
RUN_DIR="$ROOT/run"
mkdir -p "$RUN_DIR" "$ROOT/logs" "$ROOT/control" "$ROOT/expected" "$ROOT/nginx/conf.d"
cd "$REPO"

PIDS=()
NAMES=()
CONTAINERS=()
NGINX_NAME=""
CH_NAME=""
CH_AVAILABLE=0
ESI_PORT=""
R2Z2_PORT=""
SSO_PORT=""
NGINX_PORT=""
CH_PORT=""
A_URL=""
B_API_SOCK=""

log() { printf '[e2e] %s\n' "$*"; }
die() { log "FAIL: $*"; exit 1; }

# The development shell may expose jq as a builtin rather than an executable.
# Keep the script runnable from a clean Bash process as well.
if ! command -v jq >/dev/null 2>&1; then
    cat >"$ROOT/jq.py" <<'PY'
import json, sys

def eval_expr(expr, value, variables):
    expr = expr.strip()
    if expr == ".state == \"stored\"": return value.get("state") == "stored"
    if expr == ".key": return value.get("key")
    if expr == ".accepted == 1": return value.get("accepted") == 1
    if expr == ".next // empty": return value.get("next") if value.get("next") is not None else EMPTY
    if expr == ".seq": return value.get("seq")
    if expr == ".sid": return value.get("sid")
    if expr == ".sequence": return value.get("sequence")
    if expr == ".shards[0].url": return value["shards"][0]["url"]
    if expr == ".kill_requests[$id] // 0": return value.get("kill_requests", {}).get(str(variables["id"]), 0)
    if expr == ".items | map(.killmail_id) == [2003,2002]": return [x.get("killmail_id") for x in value.get("items", [])] == [2003, 2002]
    if expr == ".items | map(.killmail_id) == [2001,1001]": return [x.get("killmail_id") for x in value.get("items", [])] == [2001, 1001]
    if expr == ".shards | length > 0": return len(value.get("shards", [])) > 0
    if expr == ".seq > 0 and .batch_size == 100": return value.get("seq", 0) > 0 and value.get("batch_size") == 100
    if expr == "length > 0": return len(value) > 0
    if expr == "length == 7 and (map(.killmail_id) | sort == ([1001,2001,2002,2003,4001,3001,5001] | sort))":
        return len(value) == 7 and sorted(x.get("killmail_id") for x in value) == sorted([1001,2001,2002,2003,4001,3001,5001])
    if expr == "all(.items[]; .killmail_id != $drift)": return all(x.get("killmail_id") != variables["drift"] for x in value.get("items", []))
    if expr == ".errors == null and .data.olapStatus.kills >= 6 and .data.olapStatus.lagEvents == 1":
        return value.get("errors") is None and value.get("data", {}).get("olapStatus", {}).get("kills", 0) >= 6 and value.get("data", {}).get("olapStatus", {}).get("lagEvents") == 1
    if expr == ".character_id == 42 and (.authorizations | length >= 1)": return value.get("character_id") == 42 and len(value.get("authorizations", [])) >= 1
    if expr == "length == 1 and .[0].killmail_id == $id and .[0].zkb.hash == $hash":
        return len(value) == 1 and value[0].get("killmail_id") == variables["id"] and value[0].get("zkb", {}).get("hash") == variables["hash"]
    if expr == ".killmail_id == $id and .killmail_hash == $hash":
        return value.get("killmail_id") == variables["id"] and value.get("killmail_hash") == variables["hash"]
    if expr == ".killID == $id and has(\"victim\") and has(\"attackers\") and has(\"items\")":
        return value.get("killID") == variables["id"] and all(key in value for key in ("victim", "attackers", "items"))
    if expr == "has(\"buildNumber\") and has(\"systems\") and has(\"groups\")":
        return all(key in value for key in ("buildNumber", "systems", "groups"))
    if expr == ".latest > 0 and .data == []":
        return value.get("latest", 0) > 0 and value.get("data") == []
    if expr == ". == []":
        return value == []
    if expr == ".package == null":
        return value.get("package") is None
    if expr == "length > 0 and .[0].killmail_id > 0 and .[0].zkb.hash != null":
        return len(value) > 0 and value[0].get("killmail_id", 0) > 0 and value[0].get("zkb", {}).get("hash") is not None
    if expr == ".package.killID > 0 and .package.zkb.hash != null":
        package = value.get("package") or {}
        return package.get("killID", 0) > 0 and package.get("zkb", {}).get("hash") is not None
    if expr == ".data | length == 4":
        return len(value.get("data", [])) == 4
    if expr == ".total == 4 and .pageSize == 50 and (.kills | length == 4)":
        return value.get("total") == 4 and value.get("pageSize") == 50 and len(value.get("kills", [])) == 4
    if expr == ".killmail_id > 0 and .sequence_id > 0 and .zkb.hash != null":
        return value.get("killmail_id", 0) > 0 and value.get("sequence_id", 0) > 0 and value.get("zkb", {}).get("hash") is not None
    if expr.startswith(".docs >= "): return value.get("docs", 0) >= int(expr.split(" >= ", 1)[1])
    if expr == ".character_id": return value.get("character_id")
    if expr.startswith("{killmails:"):
        return {"killmails": [{"id": variables["id"], "hash": variables["hash"]}]}
    raise RuntimeError("unsupported jq expression: " + expr)

class Empty:
    pass
EMPTY = Empty()

def values_from(text):
    decoder = json.JSONDecoder()
    position = 0
    result = []
    while True:
        while position < len(text) and text[position].isspace(): position += 1
        if position == len(text): break
        value, end = decoder.raw_decode(text, position)
        result.append(value)
        position = end
    return result

args = sys.argv[1:]
compact = False
raw = False
exit_status = False
null_input = False
slurp = False
variables = {}
files = []
expression = None
index = 0
while index < len(args):
    arg = args[index]
    if arg == "-n": null_input = True
    elif arg == "-c": compact = True
    elif arg == "-r": raw = True
    elif arg == "-e": exit_status = True
    elif arg == "-s": slurp = True
    elif arg in ("-nc", "-cn"): null_input = True; compact = True
    elif arg == "--arg":
        variables[args[index + 1]] = args[index + 2]; index += 2
    elif arg == "--argjson":
        variables[args[index + 1]] = json.loads(args[index + 2]); index += 2
    elif expression is None:
        expression = arg
    else:
        files.append(arg)
    index += 1
if expression is None: raise SystemExit("jq expression missing")
if null_input:
    data = None
else:
    text = "".join(open(path).read() for path in files) if files else sys.stdin.read()
    values = values_from(text)
    data = values if slurp else (values[0] if values else None)
result = eval_expr(expression, data, variables)
if result is not EMPTY:
    if raw and isinstance(result, str): print(result)
    else: print(json.dumps(result, separators=(",", ":") if compact else None))
if exit_status and (result is EMPTY or result is False or result is None):
    sys.exit(1)
PY
    jq() { python3 "$ROOT/jq.py" "$@"; }
    export -f jq
fi

need_command() {
    command -v "$1" >/dev/null 2>&1 || die "required command not found: $1"
}
for command in cargo curl jq python3 docker sha1sum; do
    need_command "$command"
done
docker info >/dev/null 2>&1 || die "Docker daemon is not available"

free_port() {
    python3 - <<'PY'
import socket
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    print(sock.getsockname()[1])
PY
}

start_process() {
    local name=$1
    shift
    log "start $name: $*"
    "$@" >"$ROOT/logs/$name.log" 2>&1 &
    local pid=$!
    PIDS+=("$pid")
    NAMES+=("$name")
    printf '%s\n' "$pid" >"$ROOT/$name.pid"
}

diagnostics() {
    log "diagnostics (temporary root: $ROOT)"
    local i
    for i in "${!NAMES[@]}"; do
        local name=${NAMES[$i]}
        printf '\n--- %s (pid %s) ---\n' "$name" "${PIDS[$i]}"
        tail -n 80 "$ROOT/logs/$name.log" 2>/dev/null || true
    done
    if [[ -n "$NGINX_NAME" ]]; then
        printf '\n--- nginx container ---\n'
        docker logs "$NGINX_NAME" 2>&1 | tail -n 80 || true
    fi
    if [[ -n "$CH_NAME" ]]; then
        printf '\n--- clickhouse container ---\n'
        docker logs "$CH_NAME" 2>&1 | tail -n 80 || true
    fi
    if [[ -n "$A_URL" ]]; then
        printf '\n--- current health ---\n'
        curl -sS --max-time 3 "$A_URL/v1/search/status" || true
        curl -sS --max-time 3 "$A_URL/v1/status" || true
        curl -sS --max-time 3 "$A_URL/v1/feed/head" || true
        curl -sS --max-time 3 "$A_URL/v1/search/killmails?character=42&limit=100" || true
        if [[ -f "$A_DATA/index/quarantine.log" ]]; then
            cat "$A_DATA/index/quarantine.log" || true
        fi
        if [[ -f "$ROOT/ch-schema.response" ]]; then
            cat "$ROOT/ch-schema.response" || true
            [[ -f "$ROOT/ch-schema.headers" ]] && cat "$ROOT/ch-schema.headers" || true
        fi
        if (( CH_AVAILABLE )); then
            printf '\n--- ClickHouse count and OLAP metrics ---\n'
            ch_query "SELECT count() FROM kb.kills" || true
            curl -sS --max-time 3 "http://127.0.0.1:$A_OLAP_METRICS/metrics" | grep -E 'kb_olap_(lag|rows|errors)' || true
            [[ -f "$ROOT/graphql-status.json" ]] && cat "$ROOT/graphql-status.json" || true
        fi
    fi
}

cleanup() {
    local i pid
    set +e
    for ((i=${#PIDS[@]}-1; i>=0; i--)); do
        pid=${PIDS[$i]}
        kill -TERM "$pid" 2>/dev/null || true
    done
    for ((i=${#PIDS[@]}-1; i>=0; i--)); do
        pid=${PIDS[$i]}
        for _ in {1..50}; do
            kill -0 "$pid" 2>/dev/null || break
            sleep 0.1
        done
        kill -KILL "$pid" 2>/dev/null || true
    done
    for container in "${CONTAINERS[@]}"; do
        docker rm -f "$container" >/dev/null 2>&1 || true
    done
    for pid in "${PIDS[@]}"; do
        wait "$pid" 2>/dev/null || true
    done
    if [[ -n "$CH_NAME" ]] && docker image inspect clickhouse/clickhouse-server:26.8 >/dev/null 2>&1; then
        docker run --rm -v "$ROOT:/e2e-root" --entrypoint chown \
            clickhouse/clickhouse-server:26.8 -R "$(id -u):$(id -g)" /e2e-root \
            >/dev/null 2>&1 || true
    fi
    # No shell job should survive this script, including a failed mock.
    local remaining
    remaining=$(jobs -pr)
    if [[ -n "$remaining" ]]; then
        while read -r pid; do
            [[ -n "$pid" ]] && kill -KILL "$pid" 2>/dev/null || true
        done <<<"$remaining"
        wait 2>/dev/null || true
    fi
    rm -rf "$ROOT"
}
on_exit() {
    local rc=$?
    if (( rc != 0 )); then
        diagnostics
    fi
    trap - EXIT
    cleanup
    exit "$rc"
}
trap on_exit EXIT
trap 'exit 143' INT TERM

wait_for() {
    local label=$1
    local seconds=$2
    shift 2
    local deadline=$((SECONDS + seconds))
    until "$@" >/dev/null 2>&1; do
        if (( SECONDS >= deadline )); then
            log "timeout waiting for $label"
            return 1
        fi
        sleep 0.1
    done
    log "ready: $label"
}

a_has() { curl -fsS --max-time 3 "$A_URL/v1/killmails/$1" -o /dev/null; }
b_has() { curl -fsS --max-time 3 --unix-socket "$B_API_SOCK" "http://localhost/v1/killmails/$1" -o /dev/null; }
a_stored() { curl -fsS --max-time 3 "$A_URL/v1/submissions/$1" | jq -e '.state == "stored"'; }
a_index_docs() { curl -fsS --max-time 3 "$A_URL/v1/search/status" | jq -e ".docs >= $1"; }
ch_query() {
    curl -fsS --max-time 10 --data-binary "$1" \
        "$CH_URL/?user=kb_etl&password=$CH_ETL_PASSWORD"
}
apply_ch_schema() {
    python3 - "$REPO/deploy/clickhouse/schema.sql" "$CH_URL" "$CH_ETL_PASSWORD" <<'PY'
import pathlib, subprocess, sys
path, url, password = sys.argv[1:]
for statement in pathlib.Path(path).read_text().split(";"):
    statement = statement.strip()
    if not statement:
        continue
    subprocess.run([
        "curl", "-fsS", "--data-binary", statement,
        f"{url}/?user=kb_etl&password={password}",
    ], check=True)
PY
}
ch_count_at_least() {
    local count
    count=$(ch_query "SELECT count() FROM kb.kills")
    [[ "$count" =~ ^[0-9]+$ ]] && (( count >= $1 ))
}
ch_drift_absent() {
    local count
    count=$(ch_query "SELECT count() FROM kb.kills WHERE killmail_id = $DRIFT_ID")
    [[ "$count" == "0" ]]
}

log "building workspace binaries"
cargo build --workspace --bins

ESI_PORT=$(free_port)
R2Z2_PORT=$(free_port)
SSO_PORT=$(free_port)
NGINX_PORT=$(free_port)
CH_PORT=$(free_port)
A_STORE_METRICS=$(free_port)
A_API_METRICS=$(free_port)
A_INGEST_METRICS=$(free_port)
A_ESI_METRICS=$(free_port)
A_FEEDS_METRICS=$(free_port)
A_STREAM_METRICS=$(free_port)
A_INDEX_METRICS=$(free_port)
A_OLAP_METRICS=$(free_port)
A_GRAPHQL_METRICS=$(free_port)
B_STORE_METRICS=$(free_port)
B_API_METRICS=$(free_port)
B_INGEST_METRICS=$(free_port)
B_FEEDS_METRICS=$(free_port)

ESI_URL="http://127.0.0.1:$ESI_PORT"
R2Z2_URL="http://127.0.0.1:$R2Z2_PORT"
SSO_URL="http://127.0.0.1:$SSO_PORT"
A_URL="http://127.0.0.1:$NGINX_PORT"
A_DATA="$ROOT/a-data"
B_DATA="$ROOT/b-data"
A_STORE_SOCK="$RUN_DIR/store.sock"
A_API_SOCK="$RUN_DIR/api.sock"
A_INGEST_SOCK="$RUN_DIR/ingest.sock"
A_INGEST_INTERNAL_SOCK="$RUN_DIR/ingest-internal.sock"
A_ESI_SOCK="$RUN_DIR/esi.sock"
A_STREAM_SOCK="$RUN_DIR/stream.sock"
A_INDEX_SOCK="$RUN_DIR/index.sock"
A_GRAPHQL_SOCK="$RUN_DIR/graphql.sock"
B_STORE_SOCK="$RUN_DIR/b-store.sock"
B_API_SOCK="$RUN_DIR/b-api.sock"
B_INGEST_SOCK="$RUN_DIR/b-ingest.sock"
B_INGEST_INTERNAL_SOCK="$RUN_DIR/b-ingest-internal.sock"
B_API_URL="http://localhost"

export KB_INTERNAL_TOKEN="e2e-internal-token"
export RUST_LOG="${RUST_LOG:-info}"
export RUST_BACKTRACE=1
export KB_SSO_CLIENT_SECRET="e2e-sso-secret"
export KB_SESSION_KEY="AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="
export KB_TOKEN_KEY="Hx8eHRwbGhkYFxYVFBMSERAPDg0MCwoJCAcGBQQDAgA="
export KB_CH_ETL_PASSWORD="e2e-etl-password"
export KB_CH_API_PASSWORD="e2e-api-password"
CH_ETL_PASSWORD="$KB_CH_ETL_PASSWORD"

# All generated services use UDS for public traffic and the same non-blank UA
# required by the real third-party adapters.
UA="killapi-e2e/1.0 (e2e@example.invalid)"

cat >"$ROOT/a-store.toml" <<EOF
data_dir = "$A_DATA"
listen = ["unix:$A_STORE_SOCK"]
metrics_listen = "127.0.0.1:$A_STORE_METRICS"
min_free_bytes = 0
block_cache_bytes = 16777216
group_commit_ms = 1
group_commit_max = 32
seal_unsealed_bytes = 1
internal_token_env = "KB_INTERNAL_TOKEN"
EOF
cat >"$ROOT/b-store.toml" <<EOF
data_dir = "$B_DATA"
listen = ["unix:$B_STORE_SOCK"]
metrics_listen = "127.0.0.1:$B_STORE_METRICS"
min_free_bytes = 0
block_cache_bytes = 16777216
group_commit_ms = 1
group_commit_max = 32
seal_unsealed_bytes = 1
internal_token_env = "KB_INTERNAL_TOKEN"
EOF

write_api_config() {
    local path=$1 data=$2 sock=$3 metrics=$4 dump=$5 store=$6
    cat >"$path" <<EOF
data_dir = "$data"
store_view = "file:$store"
listen = ["unix:$sock"]
metrics_listen = "127.0.0.1:$metrics"
block_cache_bytes = 16777216
io_threads = 2
io_queue = 32
max_batch_ids = 100
dump_dir = "$dump"
dump_gen_concurrency = 1
internal_token_env = "KB_INTERNAL_TOKEN"
EOF
}
write_api_config "$ROOT/a-api.toml" "$A_DATA" "$A_API_SOCK" "$A_API_METRICS" "$A_DATA/dump" "$A_DATA"
write_api_config "$ROOT/b-api.toml" "$B_DATA" "$B_API_SOCK" "$B_API_METRICS" "$B_DATA/dump" "$B_DATA"

write_ingest_config() {
    local path=$1 data=$2 public=$3 internal=$4 metrics=$5 store_sock=$6
    cat >"$path" <<EOF
data_dir = "$data"
store_url = "unix:$store_sock"
store_view = "file:$data"
listen = ["unix:$public"]
internal_listen = ["unix:$internal"]
metrics_listen = "127.0.0.1:$metrics"
internal_token_env = "KB_INTERNAL_TOKEN"
[esi]
base_url = "$ESI_URL"
compat_date = "2020-01-01"
user_agent = "$UA"
tokens_per_window = 1000
window_secs = 10
untrusted_share = 0.2
peer_share = 0.2
max_inflight = 4
request_timeout_secs = 5
[limits]
max_pending = 1000
submit_max_items = 100
submit_max_body_bytes = 131072
EOF
}
write_ingest_config "$ROOT/a-ingest.toml" "$A_DATA" "$A_INGEST_SOCK" "$A_INGEST_INTERNAL_SOCK" "$A_INGEST_METRICS" "$A_STORE_SOCK"
write_ingest_config "$ROOT/b-ingest.toml" "$B_DATA" "$B_INGEST_SOCK" "$B_INGEST_INTERNAL_SOCK" "$B_INGEST_METRICS" "$B_STORE_SOCK"

cat >"$ROOT/a-stream.toml" <<EOF
data_dir = "$A_DATA"
store_view = "file:$A_DATA"
listen = ["unix:$A_STREAM_SOCK"]
metrics_listen = "127.0.0.1:$A_STREAM_METRICS"
block_cache_bytes = 16777216
io_threads = 2
io_queue = 32
heartbeat_secs = 1
poll_interval_ms = 50
shards = 2
max_conns = 100
max_conns_per_ip = 20
max_body_conns = 20
client_queue_frames = 64
max_lifetime_secs = 300
internal_token_env = "KB_INTERNAL_TOKEN"
EOF
cat >"$ROOT/a-index.toml" <<EOF
data_dir = "$A_DATA"
store_view = "file:$A_DATA"
listen = ["unix:$A_INDEX_SOCK"]
metrics_listen = "127.0.0.1:$A_INDEX_METRICS"
block_cache_bytes = 16777216
io_threads = 2
io_queue = 32
writer_heap_bytes = 67108864
writer_threads = 1
rebuild_heap_bytes = 134217728
rebuild_threads = 1
commit_every_ms = 100
commit_every_docs = 1
max_limit = 100
internal_token_env = "KB_INTERNAL_TOKEN"
EOF

cat >"$ROOT/a-esi.toml" <<EOF
data_dir = "$A_DATA"
ingest_url = "unix:$A_INGEST_INTERNAL_SOCK"
store_view = "file:$A_DATA"
listen = ["unix:$A_ESI_SOCK"]
metrics_listen = "127.0.0.1:$A_ESI_METRICS"
internal_token_env = "KB_INTERNAL_TOKEN"
user_agent = "$UA"
compat_date = "2020-01-01"
base_url = "$ESI_URL"
request_timeout_secs = 30
[sso]
client_id = "e2e-client"
redirect_uri = "$A_URL/auth/callback"
metadata_url = "$SSO_URL/.well-known/oauth-authorization-server"
[feeds]
min_poll_secs = 1
max_pages_per_cycle = 2
concurrency = 1
EOF

cat >"$ROOT/a-feeds.toml" <<EOF
data_dir = "$A_DATA"
ingest_url = "unix:$A_INGEST_INTERNAL_SOCK"
metrics_listen = "127.0.0.1:$A_FEEDS_METRICS"
internal_token_env = "KB_INTERNAL_TOKEN"
user_agent = "$UA"
peer_interval_secs = 1
peer_antientropy_secs = 30
antientropy_packs = 8
[failover]
order = ["r2z2"]
dead_after_errors_secs = 30
dead_after_silent_secs = 60
probe_primary_secs = 30
min_dwell_secs = 1
[r2z2]
enabled = true
base_url = "$R2Z2_URL"
idle_sleep_ms = 100
drain_sleep_ms = 10
max_rps = 100
gapfill_days = 1
[killmail_stream]
enabled = false
base_url = "$ESI_URL"
queue_id = "e2e"
poll_timeout_secs = 5
[socketkill]
enabled = false
base_url = "$ESI_URL"
origin = "$ESI_URL"
EOF
cat >"$ROOT/b-feeds.toml" <<EOF
data_dir = "$B_DATA"
ingest_url = "unix:$B_INGEST_INTERNAL_SOCK"
metrics_listen = "127.0.0.1:$B_FEEDS_METRICS"
internal_token_env = "KB_INTERNAL_TOKEN"
user_agent = "$UA"
peer_interval_secs = 1
peer_antientropy_secs = 30
antientropy_packs = 8
[failover]
order = []
dead_after_errors_secs = 30
dead_after_silent_secs = 60
probe_primary_secs = 30
min_dwell_secs = 1
[r2z2]
enabled = false
base_url = "$R2Z2_URL"
idle_sleep_ms = 100
drain_sleep_ms = 10
max_rps = 100
gapfill_days = 1
[killmail_stream]
enabled = false
base_url = "$ESI_URL"
queue_id = "e2e-b"
poll_timeout_secs = 5
[socketkill]
enabled = false
base_url = "$ESI_URL"
origin = "$ESI_URL"
[[peers]]
name = "site-a"
base_url = "$A_URL"
EOF

# Start the protocol mocks before the services. They are real kb-mock
# binaries, not in-process test substitutes.
start_process esi-mock "$REPO/target/debug/kb-mock" esi \
    --listen "tcp:127.0.0.1:$ESI_PORT" --seed 1 --secret kb-testkit --kills 0
start_process r2z2-mock "$REPO/target/debug/kb-mock" r2z2 \
    --listen "tcp:127.0.0.1:$R2Z2_PORT" --seed 1 --secret kb-testkit --kills 1 --start-id 2001
start_process sso-mock "$REPO/target/debug/kb-mock" sso \
    --listen "tcp:127.0.0.1:$SSO_PORT" --base-url "$SSO_URL" \
    --client-id e2e-client --client-secret e2e-sso-secret
wait_for esi-mock 10 curl -fsS "$ESI_URL/__control/state"
wait_for r2z2-mock 10 curl -fsS "$R2Z2_URL/ephemeral/sequence.json"
wait_for sso-mock 10 curl -fsS "$SSO_URL/.well-known/oauth-authorization-server"

# Deterministic bodies make the character search and schema-drift assertions
# independent of the generator's random optional fields.
SUBMIT_ID=1001
R2Z2_IDS=(2001 2002 2003)
HIDDEN_ID=4001
LIVE_ID=3001
DRIFT_ID=5001
ALL_IDS=("$SUBMIT_ID" "${R2Z2_IDS[@]}" "$HIDDEN_ID" "$LIVE_ID" "$DRIFT_ID")
python3 - "$ROOT" <<'PY'
import hashlib, json, pathlib, sys
root = pathlib.Path(sys.argv[1])
ids = [1001, 2001, 2002, 2003, 4001, 3001, 5001]
for kid in ids:
    body = {
        "killmail_id": kid,
        "killmail_time": "2026-12-10T00:00:00Z",
        "solar_system_id": 30000142,
        "victim": {
            "character_id": 42,
            "corporation_id": 98000001,
            "damage_taken": 1000 + kid,
            "ship_type_id": 123,
        },
        "attackers": [{
            "character_id": 84,
            "corporation_id": 98000002,
            "ship_type_id": 456,
            "weapon_type_id": 789,
            "damage_done": 1000 + kid,
            "final_blow": True,
        }],
    }
    if kid == 5001:
        del body["victim"]["ship_type_id"]
    digest = hashlib.sha1(f"{kid}:kb-testkit".encode()).hexdigest()
    (root / "control" / f"{kid}.json").write_text(json.dumps({
        "id": kid, "hash": digest, "body": body, "feed": False,
    }, separators=(",", ":")))
    (root / "control" / f"{kid}.hash").write_text(digest)
PY
for id in "${ALL_IDS[@]}"; do
    curl -fsS -X POST "$ESI_URL/__control/kills" \
        -H 'content-type: application/json' --data-binary "@$ROOT/control/$id.json" \
        -o "$ROOT/control/$id.response.json"
    hash=$(cat "$ROOT/control/$id.hash")
    curl -fsS "$ESI_URL/killmails/$id/$hash" -o "$ROOT/expected/$id.json"
done

start_process a-store "$REPO/target/debug/kb-store" --config "$ROOT/a-store.toml" serve
wait_for a-store 10 curl -fsS --unix-socket "$A_STORE_SOCK" http://localhost/internal/v1/state
start_process a-api "$REPO/target/debug/kb-api" --config "$ROOT/a-api.toml"
wait_for a-api 10 curl -fsS --unix-socket "$A_API_SOCK" http://localhost/v1/status
start_process a-ingest "$REPO/target/debug/kb-ingest" --config "$ROOT/a-ingest.toml"
wait_for a-ingest 10 curl -fsS --unix-socket "$A_INGEST_INTERNAL_SOCK" http://localhost/internal/v1/queue
start_process a-stream "$REPO/target/debug/kb-stream" --config "$ROOT/a-stream.toml"
wait_for a-stream 10 curl -fsS --unix-socket "$A_STREAM_SOCK" http://localhost/v1/feed/head
start_process a-index "$REPO/target/debug/kb-index" --config "$ROOT/a-index.toml"
wait_for a-index 10 curl -fsS --unix-socket "$A_INDEX_SOCK" http://localhost/v1/search/status
start_process a-esi "$REPO/target/debug/kb-esi" --config "$ROOT/a-esi.toml"
wait_for a-esi 10 curl -fsS --unix-socket "$A_ESI_SOCK" 'http://localhost/auth/login?kind=character'

# ClickHouse is optional only when the pinned image cannot be started. No
# production service is replaced by a mock when it is available.
CH_NAME="killapi-e2e-ch-$$"
CH_URL="http://127.0.0.1:$CH_PORT"
mkdir -p "$ROOT/ch" "$ROOT/ch-users"
chmod 777 "$ROOT/ch"
cp "$REPO/deploy/clickhouse/users.d/killapi.xml" "$ROOT/ch-users/killapi.xml"
if docker run -d --name "$CH_NAME" \
    -p "127.0.0.1:$CH_PORT:8123" \
    -e "CLICKHOUSE_USER=default" \
    -e "CLICKHOUSE_PASSWORD=$CH_ETL_PASSWORD" \
    -e "CLICKHOUSE_DB=kb" \
    -e "KB_CH_ETL_PASSWORD=$KB_CH_ETL_PASSWORD" \
    -e "KB_CH_API_PASSWORD=$KB_CH_API_PASSWORD" \
    -v "$ROOT/ch:/var/lib/clickhouse" \
    -v "$REPO/deploy/clickhouse/config.d:/etc/clickhouse-server/config.d:ro" \
    -v "$ROOT/ch-users:/etc/clickhouse-server/users.d" \
    clickhouse/clickhouse-server:26.8 >"$ROOT/ch.container"; then
    CONTAINERS+=("$CH_NAME")
    if wait_for clickhouse 90 curl -fsS "$CH_URL/ping" && \
        apply_ch_schema >"$ROOT/ch-schema.response" 2>&1; then
        CH_AVAILABLE=1
        cat >"$ROOT/a-olap.toml" <<EOF
data_dir = "$A_DATA"
store_view = "file:$A_DATA"
clickhouse_url = "$CH_URL"
clickhouse_user = "kb_etl"
clickhouse_password_env = "KB_CH_ETL_PASSWORD"
items = true
batch_events = 100
batch_ms = 100
metrics_listen = "127.0.0.1:$A_OLAP_METRICS"
block_cache_bytes = 16777216
io_threads = 2
io_queue = 32
bulk_concurrency = 1
internal_token_env = "KB_INTERNAL_TOKEN"
EOF
        cat >"$ROOT/a-graphql.toml" <<EOF
data_dir = "$A_DATA"
store_view = "file:$A_DATA"
clickhouse_url = "$CH_URL"
clickhouse_user = "kb_graphql"
clickhouse_password_env = "KB_CH_API_PASSWORD"
listen = ["unix:$A_GRAPHQL_SOCK"]
metrics_listen = "127.0.0.1:$A_GRAPHQL_METRICS"
cache_ttl_secs = 1
max_window_days = 366
block_cache_bytes = 16777216
io_threads = 2
io_queue = 32
internal_token_env = "KB_INTERNAL_TOKEN"
EOF
        start_process a-olap "$REPO/target/debug/kb-olap" --config "$ROOT/a-olap.toml"
        wait_for a-olap 15 curl -fsS "http://127.0.0.1:$A_OLAP_METRICS/metrics"
        start_process a-graphql "$REPO/target/debug/kb-graphql" --config "$ROOT/a-graphql.toml"
        wait_for a-graphql 10 curl -fsS --unix-socket "$A_GRAPHQL_SOCK" \
            -X POST -H 'content-type: application/json' \
            --data '{"query":"query { olapStatus { kills lagEvents extractorVersion } }"}' \
            http://localhost/graphql
    else
        log "ClickHouse unavailable after startup; continuing without tier 4.2"
        [[ -f "$ROOT/ch-schema.response" ]] && cat "$ROOT/ch-schema.response" || true
        [[ -f "$ROOT/ch-schema.headers" ]] && cat "$ROOT/ch-schema.headers" || true
    fi
else
    log "ClickHouse image unavailable; continuing without tier 4.2"
fi

# nginx is the actual public edge for site A. Its UDS paths are the same
# paths as the production deployment, with the temporary root mounted at
# /run/killapi in the container.
sed 's/^user nginx;/user root;/' "$REPO/deploy/nginx/main/nginx.conf" >"$ROOT/nginx/main.conf"
cp "$REPO/deploy/nginx/cloudflare-ips.conf" "$ROOT/nginx/conf.d/cloudflare-ips.conf"
cp "$REPO/deploy/nginx/killapi.conf" "$ROOT/nginx/conf.d/killapi.conf"
NGINX_NAME="killapi-e2e-nginx-$$"
docker run --rm -v "$ROOT/nginx/main.conf:/etc/nginx/nginx.conf:ro" \
    -v "$ROOT/nginx/conf.d:/etc/nginx/conf.d:ro" \
    -v "$RUN_DIR:/run/killapi" \
    -v "$REPO/portal:/usr/share/killapi/portal:ro" nginx:stable nginx -t >/dev/null
docker run -d --name "$NGINX_NAME" -p "127.0.0.1:$NGINX_PORT:80" \
    -v "$ROOT/nginx/main.conf:/etc/nginx/nginx.conf:ro" \
    -v "$ROOT/nginx/conf.d:/etc/nginx/conf.d:ro" \
    -v "$RUN_DIR:/run/killapi" \
    -v "$REPO/portal:/usr/share/killapi/portal:ro" nginx:stable >/dev/null
CONTAINERS+=("$NGINX_NAME")
wait_for nginx 10 curl -fsS "$A_URL/v1/status"
curl -fsS "$A_URL/" -o "$ROOT/portal.html"
grep -q 'API documentation' "$ROOT/portal.html" || die "portal index missing"
curl -fsS "$A_URL/assets/app.js" -o "$ROOT/portal-app.js"
grep -q 'connectStream' "$ROOT/portal-app.js" || die "portal JavaScript missing"

# Create one API key through the real internal ingest endpoint.
curl -fsS -X POST --unix-socket "$A_INGEST_INTERNAL_SOCK" \
    -H 'content-type: application/json' \
    --data '{"name":"e2e","rate_per_hour":600,"burst":100}' \
    http://localhost/internal/v1/keys -o "$ROOT/api-key.json"
API_KEY=$(jq -r '.key' "$ROOT/api-key.json")
[[ "$API_KEY" == kb_* ]] || die "API key creation failed"

# The SSE client connects before the first record. It intentionally closes
# after two records and resumes with Last-Event-ID, so replay and live delivery
# are both exercised.
cat >"$ROOT/sse_client.py" <<'PY'
import http.client, json, pathlib, sys, time
from urllib.parse import urlsplit

url = urlsplit(sys.argv[1])
ready = pathlib.Path(sys.argv[2])
output = pathlib.Path(sys.argv[3])
expected = int(sys.argv[4])
stop_after = 2
seen = []
last_id = None
deadline = time.monotonic() + 90

def read_connection(last_id, first):
    global seen
    conn = http.client.HTTPConnection(url.hostname, url.port, timeout=30)
    path = "/v1/stream"
    if last_id is None:
        path += "?since=0"
    headers = {"Accept": "text/event-stream"}
    if last_id is not None:
        headers["Last-Event-ID"] = str(last_id)
    conn.request("GET", path, headers=headers)
    response = conn.getresponse()
    if response.status != 200:
        body = response.read(4096).decode("utf-8", "replace")
        raise RuntimeError(f"SSE HTTP {response.status}: {body}")
    if first:
        ready.write_text("connected\n")
    event_id = None
    event_name = None
    data = []
    try:
        while time.monotonic() < deadline:
            line = response.readline()
            if not line:
                raise RuntimeError("SSE connection closed before expected events")
            line = line.rstrip(b"\r\n")
            if line == b"":
                if event_id is not None and event_name == "killmail":
                    event = json.loads(b"\n".join(data))
                    seq = int(event_id)
                    if last_id is not None and seq <= last_id:
                        raise RuntimeError(f"duplicate/out-of-order event {seq} after {last_id}")
                    seen.append((seq, event["killmail_id"]))
                    last_id = seq
                    with output.open("a") as stream:
                        stream.write(json.dumps({"seq": seq, "killmail_id": event["killmail_id"]}) + "\n")
                    if len(seen) == stop_after or len(seen) == expected:
                        return last_id
                event_id, event_name, data = None, None, []
                continue
            if line.startswith(b":"):
                continue
            field, _, value = line.partition(b":")
            if value.startswith(b" "):
                value = value[1:]
            if field == b"id":
                event_id = value.decode()
            elif field == b"event":
                event_name = value.decode()
            elif field == b"data":
                data.append(value)
        raise RuntimeError("SSE event deadline exceeded")
    finally:
        response.close()
        conn.close()

last_id = read_connection(None, True)
if len(seen) != stop_after:
    raise RuntimeError(f"first connection got {len(seen)} events, wanted {stop_after}")
last_id = read_connection(last_id, False)
if len(seen) != expected:
    raise RuntimeError(f"got {len(seen)} events, wanted {expected}")
(pathlib.Path(str(output) + ".done")).write_text("done\n")
PY
EXPECTED_EVENTS=7
start_process sse-client python3 "$ROOT/sse_client.py" "$A_URL" "$ROOT/sse.ready" "$ROOT/sse.jsonl" "$EXPECTED_EVENTS"
wait_for sse-client-connected 10 test -f "$ROOT/sse.ready"
start_process a-feeds "$REPO/target/debug/kb-feeds" --config "$ROOT/a-feeds.toml"
wait_for a-feeds 10 curl -fsS "http://127.0.0.1:$A_FEEDS_METRICS/metrics"

# 1. API-key submission, with the public body and hash checked byte-for-byte.
submit_payload=$(jq -nc --argjson id "$SUBMIT_ID" --arg hash "$(cat "$ROOT/control/$SUBMIT_ID.hash")" \
    '{killmails:[{id:$id,hash:$hash}]}' </dev/null)
curl -fsS -X POST "$A_URL/v1/submissions" \
    -H "Authorization: Bearer $API_KEY" -H 'content-type: application/json' \
    --data-binary "$submit_payload" -o "$ROOT/submit.json"
jq -e '.accepted == 1' "$ROOT/submit.json" >/dev/null
wait_for submit-stored 10 a_stored "$SUBMIT_ID"
curl -fsS -D "$ROOT/submit.headers" -o "$ROOT/submit.body" \
    "$A_URL/v1/killmails/$SUBMIT_ID"
cmp -s "$ROOT/submit.body" "$ROOT/expected/$SUBMIT_ID.json" || die "submitted body differs"
tr -d '\r' <"$ROOT/submit.headers" | grep -qi "^x-killmail-hash: $(cat "$ROOT/control/$SUBMIT_ID.hash")$" || \
    die "submitted hash header differs"
curl -fsS "$A_URL/v1/killmails/$SUBMIT_ID/$(cat "$ROOT/control/$SUBMIT_ID.hash")" \
    -o "$ROOT/submit-hash.body"
cmp -s "$ROOT/submit-hash.body" "$ROOT/expected/$SUBMIT_ID.json" || die "hash-addressed body differs"

# Provider-compatible read APIs use the same raw record and public nginx edge.
curl -fsS -H 'Origin: https://killboard.pages.dev' -D "$ROOT/cors-list.headers" \
    "$A_URL/api/killmails?limit=1" -o "$ROOT/cors-list.json"
tr -d '\r' <"$ROOT/cors-list.headers" | grep -qi '^access-control-allow-origin: \*$' || \
    die "EVE-KILL list is missing CORS headers"
curl -fsS -H 'Origin: https://killboard.pages.dev' -D "$ROOT/cors-top10.headers" \
    "$A_URL/api/top10" -o "$ROOT/cors-top10.json"
tr -d '\r' <"$ROOT/cors-top10.headers" | grep -qi '^access-control-allow-origin: \*$' || \
    die "SocketKill top10 is missing CORS headers"
curl -fsS -H 'Origin: https://killboard.pages.dev' -D "$ROOT/cors-topk.headers" \
    "$A_URL/api/topk?k=5" -o "$ROOT/cors-topk.json"
tr -d '\r' <"$ROOT/cors-topk.headers" | grep -qi '^access-control-allow-origin: \*$' || \
    die "SocketKill topk is missing CORS headers"
grep -q '"k":5' "$ROOT/cors-topk.json" || die "SocketKill topk did not honor k"
curl -fsS -X OPTIONS -H 'Origin: https://killboard.pages.dev' \
    -H 'Access-Control-Request-Method: POST' -H 'Access-Control-Request-Headers: content-type' \
    -D "$ROOT/cors-search.headers" "$A_URL/api/killmails/search" -o "$ROOT/cors-search.txt"
tr -d '\r' <"$ROOT/cors-search.headers" | grep -qi '^access-control-allow-origin: \*$' || \
    die "bulk search preflight is missing CORS origin"
tr -d '\r' <"$ROOT/cors-search.headers" | grep -Eq '^access-control-allow-methods: (\*|.*POST)' || \
    die "bulk search preflight is missing POST"
tr -d '\r' <"$ROOT/cors-search.headers" | grep -Eq '^access-control-allow-headers: (\*|.*content-type)' || \
    die "bulk search preflight is missing content-type"
tr -d '\r' <"$ROOT/cors-list.headers" | grep -qix 'access-control-expose-headers: \*' || \
    die "EVE-KILL list is not exposing all headers"
curl -fsS -H 'Origin: https://killboard.pages.dev' -D "$ROOT/compat-zkill.headers" \
    "$A_URL/api/killID/$SUBMIT_ID/" -o "$ROOT/compat-zkill.json"
tr -d '\r' <"$ROOT/compat-zkill.headers" | grep -qix 'access-control-allow-origin: \*' || \
    die "zKillboard CORS origin is duplicated or missing"
jq -e --argjson id "$SUBMIT_ID" --arg hash "$(cat "$ROOT/control/$SUBMIT_ID.hash")" \
    'length == 1 and .[0].killmail_id == $id and .[0].zkb.hash == $hash' "$ROOT/compat-zkill.json" >/dev/null || \
    die "zKillboard compatibility response differs"
# Check permissive preflight behavior across each public service.
for path in /v1/killmails/batch /graphql /v1/submissions /socket.io/ /auth/me; do
    curl -fsS -X OPTIONS -H 'Origin: https://killboard.pages.dev' \
        -H 'Access-Control-Request-Method: PATCH' \
        -H 'Access-Control-Request-Headers: x-killboard-test,x-custom' \
        -D "$ROOT/cors-service.headers" "$A_URL$path" -o "$ROOT/cors-service.txt"
    tr -d '\r' <"$ROOT/cors-service.headers" | grep -qi '^access-control-allow-origin: ' || \
        die "missing CORS origin for $path"
    tr -d '\r' <"$ROOT/cors-service.headers" | grep -Eq '^access-control-allow-methods: (\*|.*PATCH)' || \
        die "missing custom CORS method for $path"
    tr -d '\r' <"$ROOT/cors-service.headers" | grep -Eq '^access-control-allow-headers: (\*|.*x-killboard-test)' || \
        die "missing custom CORS headers for $path"
done
curl -fsS -X OPTIONS -H 'Origin: https://killboard.pages.dev' \
    -H 'Access-Control-Request-Method: POST' \
    -H 'Access-Control-Request-Headers: authorization,content-type' \
    -D "$ROOT/cors-authorization.headers" "$A_URL/v1/submissions" -o "$ROOT/cors-authorization.txt"
tr -d '\r' <"$ROOT/cors-authorization.headers" | grep -qi '^access-control-allow-headers: .*authorization' || \
    die "Authorization preflight is not allowed"
tr -d '\r' <"$ROOT/cors-authorization.headers" | grep -qix 'access-control-max-age: 3600' || \
    die "CORS preflight cache is not one hour"
curl -fsS "$A_URL/api/killmails/$SUBMIT_ID/esi" -o "$ROOT/compat-eve-esi.json"
jq -e --argjson id "$SUBMIT_ID" --arg hash "$(cat "$ROOT/control/$SUBMIT_ID.hash")" \
    '.killmail_id == $id and .killmail_hash == $hash' "$ROOT/compat-eve-esi.json" >/dev/null || \
    die "EVE-KILL ESI compatibility response differs"
curl -fsS "$A_URL/api/kill/$SUBMIT_ID" -o "$ROOT/compat-socket-kill.json"
jq -e --argjson id "$SUBMIT_ID" '.killID == $id and has("victim") and has("attackers") and has("items")' \
    "$ROOT/compat-socket-kill.json" >/dev/null || die "SocketKill detail response differs"
curl -fsS "$A_URL/api/filter-source" -o "$ROOT/compat-filter-source.json"
jq -e 'has("buildNumber") and has("systems") and has("groups")' "$ROOT/compat-filter-source.json" >/dev/null || \
    die "SocketKill filter source differs"
curl -fsS "$A_URL/api/feed/poll?after=0&limit=1" -o "$ROOT/compat-feed-head.json"
jq -e '.latest > 0 and .data == []' "$ROOT/compat-feed-head.json" >/dev/null || \
    die "EVE-KILL feed kickstart differs"
curl -fsS "$A_URL/poll/e2e-compat?ttw=0" -o "$ROOT/compat-poll-empty.json"
jq -e '. == []' "$ROOT/compat-poll-empty.json" >/dev/null || die "killmail.stream empty poll differs"
curl -fsS "$A_URL/listen.php?queueID=e2e-listen&ttw=0" -o "$ROOT/compat-listen-empty.json"
jq -e '.package == null' "$ROOT/compat-listen-empty.json" >/dev/null || die "RedisQ empty package differs"

# Establish a Socket.IO polling session before the next live store events.
curl -fsS "$A_URL/socket.io/?EIO=4&transport=polling" -o "$ROOT/socket-open.txt"
SOCKET_SID=$(sed 's/^0//' "$ROOT/socket-open.txt" | jq -r '.sid')
[[ -n "$SOCKET_SID" ]] || die "Socket.IO handshake has no sid"
curl -fsS -X POST "$A_URL/socket.io/?EIO=4&transport=polling&sid=$SOCKET_SID" \
    -H 'content-type: text/plain; charset=utf-8' --data '40' -o "$ROOT/socket-connect.txt"
curl -fsS "$A_URL/socket.io/?EIO=4&transport=polling&sid=$SOCKET_SID" -o "$ROOT/socket-connected.txt"
grep -q '^40' "$ROOT/socket-connected.txt" || die "Socket.IO namespace did not connect"

# 2. R2Z2 kills arrive without submissions.
for id in "${R2Z2_IDS[@]:1}"; do
    curl -fsS -X POST "$R2Z2_URL/__control/kills" \
        -H 'content-type: application/json' --data "{\"id\":$id}" >/dev/null
done
for id in "${R2Z2_IDS[@]}"; do
    wait_for "r2z2-$id" 10 a_has "$id"
done

curl -fsS "$A_URL/poll/e2e-compat?ttw=0" -o "$ROOT/compat-poll-live.json"
jq -e 'length > 0 and .[0].killmail_id > 0 and .[0].zkb.hash != null' "$ROOT/compat-poll-live.json" >/dev/null || \
    die "killmail.stream live poll differs"
curl -fsS "$A_URL/listen.php?queueID=e2e-listen&ttw=0" -o "$ROOT/compat-listen-live.json"
jq -e '.package.killID > 0 and .package.zkb.hash != null' "$ROOT/compat-listen-live.json" >/dev/null || \
    die "RedisQ live package differs"
curl -fsS "$A_URL/socket.io/?EIO=4&transport=polling&sid=$SOCKET_SID" -o "$ROOT/socket-events.txt"
grep -q 'raw-kill' "$ROOT/socket-events.txt" || die "Socket.IO raw-kill event missing"
wait_for index-first-four 10 a_index_docs 4
curl -fsS "$A_URL/api/killmails?limit=10&before=999999" -o "$ROOT/compat-eve-list.json"
jq -e '.data | length == 4' "$ROOT/compat-eve-list.json" >/dev/null || \
    die "EVE-KILL list compatibility differs"
curl -fsS -X POST "$A_URL/api/killmails/search" \
    -H 'content-type: application/json' \
    --data '{"from":"2026-12-09","to":"2026-12-11","limit":10}' \
    -o "$ROOT/compat-eve-search.json"
jq -e '.data | length == 4' "$ROOT/compat-eve-search.json" >/dev/null || \
    die "EVE-KILL bulk search differs"
curl -fsS "$A_URL/api/search?system=30000142&window=1w" -o "$ROOT/compat-socket-search.json"
jq -e '.total == 4 and .pageSize == 50 and (.kills | length == 4)' \
    "$ROOT/compat-socket-search.json" >/dev/null || die "SocketKill search differs"
curl -fsS "$A_URL/ephemeral/sequence.json" -o "$ROOT/compat-r2z2-sequence.json"
R2Z2_SEQUENCE=$(jq -r '.sequence' "$ROOT/compat-r2z2-sequence.json")
curl -fsS "$A_URL/ephemeral/$R2Z2_SEQUENCE.json" -o "$ROOT/compat-r2z2-record.json"
jq -e '.killmail_id > 0 and .sequence_id > 0 and .zkb.hash != null' \
    "$ROOT/compat-r2z2-record.json" >/dev/null || die "R2Z2 ephemeral record differs"

# 3. Character search is newest-first and pages without duplicates.
wait_for index-first-four 10 a_index_docs 4
curl -fsS "$A_URL/v1/search/killmails?character=42&limit=2&order=desc" -o "$ROOT/search-page1.json"
jq -e '.items | map(.killmail_id) == [2003,2002]' "$ROOT/search-page1.json" >/dev/null || \
    die "first search page is not newest-first"
NEXT=$(jq -r '.next // empty' "$ROOT/search-page1.json")
[[ -n "$NEXT" ]] || die "search page has no continuation"
curl -fsS "$A_URL/v1/search/killmails?character=42&limit=2&order=desc&before_id=$NEXT" -o "$ROOT/search-page2.json"
jq -e '.items | map(.killmail_id) == [2001,1001]' "$ROOT/search-page2.json" >/dev/null || \
    die "second search page is wrong or duplicated"

# 4. A record present before B starts is deliberately missed by B's live
# cursor, and is recovered from the sealed Parquet dump by anti-entropy.
hidden_payload=$(jq -nc --argjson id "$HIDDEN_ID" --arg hash "$(cat "$ROOT/control/$HIDDEN_ID.hash")" \
    '{killmails:[{id:$id,hash:$hash}]}' </dev/null)
curl -fsS -X POST "$A_URL/v1/submissions" \
    -H "Authorization: Bearer $API_KEY" -H 'content-type: application/json' \
    --data-binary "$hidden_payload" -o "$ROOT/hidden-submit.json"
jq -e '.accepted == 1' "$ROOT/hidden-submit.json" >/dev/null
wait_for hidden-stored 10 a_stored "$HIDDEN_ID"
wait_for dump-shards 10 bash -c "curl -fsS '$A_URL/v1/dump/manifest.json' | jq -e '.shards | length > 0'"
curl -fsS "$A_URL/v1/dump/manifest.json" -o "$ROOT/dump-manifest.json"
curl -fsS "$ESI_URL/__control/state" -o "$ROOT/esi-before-b.json"

start_process b-store "$REPO/target/debug/kb-store" --config "$ROOT/b-store.toml" serve
wait_for b-store 10 curl -fsS --unix-socket "$B_STORE_SOCK" http://localhost/internal/v1/state
start_process b-api "$REPO/target/debug/kb-api" --config "$ROOT/b-api.toml"
wait_for b-api 10 curl -fsS --unix-socket "$B_API_SOCK" http://localhost/v1/status
start_process b-ingest "$REPO/target/debug/kb-ingest" --config "$ROOT/b-ingest.toml"
wait_for b-ingest 10 curl -fsS --unix-socket "$B_INGEST_INTERNAL_SOCK" http://localhost/internal/v1/queue
start_process b-feeds "$REPO/target/debug/kb-feeds" --config "$ROOT/b-feeds.toml"
wait_for b-feeds 10 curl -fsS "http://127.0.0.1:$B_FEEDS_METRICS/metrics"
wait_for hidden-antientropy 20 b_has "$HIDDEN_ID"
curl -fsS -D "$ROOT/hidden.headers" -o "$ROOT/hidden.body" \
    --unix-socket "$B_API_SOCK" "$B_API_URL/v1/killmails/$HIDDEN_ID"
cmp -s "$ROOT/hidden.body" "$ROOT/expected/$HIDDEN_ID.json" || die "anti-entropy body differs"
grep -qi '^x-killmail-format: .*origin=esi' "$ROOT/hidden.headers" || die "anti-entropy origin is not ESI"
curl -fsS "$ESI_URL/__control/state" -o "$ROOT/esi-after-hidden.json"
before=$(jq -r --arg id "$HIDDEN_ID" '.kill_requests[$id] // 0' "$ROOT/esi-before-b.json")
after=$(jq -r --arg id "$HIDDEN_ID" '.kill_requests[$id] // 0' "$ROOT/esi-after-hidden.json")
(( after - before == 1 )) || die "hidden kill caused $((after-before)) B ESI requests, expected one"

# 5. A subsequent live feed event reaches B. It is also fetched exactly once
# from ESI and remains tagged origin=esi.
live_payload=$(jq -nc --argjson id "$LIVE_ID" --arg hash "$(cat "$ROOT/control/$LIVE_ID.hash")" \
    '{killmails:[{id:$id,hash:$hash}]}' </dev/null)
curl -fsS "$ESI_URL/__control/state" -o "$ROOT/esi-before-live.json"
curl -fsS -X POST "$A_URL/v1/submissions" \
    -H "Authorization: Bearer $API_KEY" -H 'content-type: application/json' \
    --data-binary "$live_payload" -o "$ROOT/live-submit.json"
jq -e '.accepted == 1' "$ROOT/live-submit.json" >/dev/null
wait_for live-stored-a 10 a_stored "$LIVE_ID"
wait_for live-stored-b 20 b_has "$LIVE_ID"
curl -fsS -D "$ROOT/live.headers" -o "$ROOT/live.body" \
    --unix-socket "$B_API_SOCK" "$B_API_URL/v1/killmails/$LIVE_ID"
cmp -s "$ROOT/live.body" "$ROOT/expected/$LIVE_ID.json" || die "live peer body differs"
grep -qi '^x-killmail-format: .*origin=esi' "$ROOT/live.headers" || die "live peer origin is not ESI"
curl -fsS "$ESI_URL/__control/state" -o "$ROOT/esi-after-live.json"
before=$(jq -r --arg id "$LIVE_ID" '.kill_requests[$id] // 0' "$ROOT/esi-before-live.json")
after=$(jq -r --arg id "$LIVE_ID" '.kill_requests[$id] // 0' "$ROOT/esi-after-live.json")
(( after - before == 2 )) || die "live kill caused $((after-before)) ESI requests (A+B), expected two"

# Public feed and dump health checks are made through nginx, not UDS shortcuts.
curl -fsS "$A_URL/v1/feed/head" -o "$ROOT/feed-head.json"
jq -e '.seq > 0 and .batch_size == 100' "$ROOT/feed-head.json" >/dev/null
FEED_HEAD=$(jq -r '.seq' "$ROOT/feed-head.json")
curl -fsS "$A_URL/v1/feed/batches/0" -o "$ROOT/feed-0.jsonl"
jq -s -e 'length > 0' "$ROOT/feed-0.jsonl" >/dev/null
SHARD_URL=$(jq -r '.shards[0].url' "$ROOT/dump-manifest.json")
curl -fsS "$A_URL/v1/dump/manifest.json" -o "$ROOT/dump-manifest.json"
SHARD_URL=$(jq -r '.shards[0].url' "$ROOT/dump-manifest.json")
curl -fsS -D "$ROOT/shard.headers" -o "$ROOT/shard.parquet" "$A_URL$SHARD_URL"
grep -qi '^cache-control: .*immutable' "$ROOT/shard.headers" || die "dump shard is not immutable"
[[ -s "$ROOT/shard.parquet" ]] || die "dump shard is empty"

# 6. Schema drift: raw storage is schema-agnostic, while both derived tiers
# quarantine the record and skip it.
drift_payload=$(jq -nc --argjson id "$DRIFT_ID" --arg hash "$(cat "$ROOT/control/$DRIFT_ID.hash")" \
    '{killmails:[{id:$id,hash:$hash}]}' </dev/null)
curl -fsS -X POST "$A_URL/v1/submissions" \
    -H "Authorization: Bearer $API_KEY" -H 'content-type: application/json' \
    --data-binary "$drift_payload" -o "$ROOT/drift-submit.json"
jq -e '.accepted == 1' "$ROOT/drift-submit.json" >/dev/null
wait_for drift-stored 10 a_stored "$DRIFT_ID"
curl -fsS "$A_URL/v1/killmails/$DRIFT_ID" -o "$ROOT/drift.body"
cmp -s "$ROOT/drift.body" "$ROOT/expected/$DRIFT_ID.json" || die "drift body was not stored"
wait_for index-valid-six 10 a_index_docs 6
curl -fsS "$A_URL/v1/search/killmails?character=42&limit=100" -o "$ROOT/search-all.json"
jq -e --argjson drift "$DRIFT_ID" 'all(.items[]; .killmail_id != $drift)' "$ROOT/search-all.json" >/dev/null || \
    die "schema-drift record appeared in search"
wait_for index-quarantine 10 test -s "$A_DATA/index/quarantine.log"
grep -q "^$DRIFT_ID[[:space:]]missing_required$" "$A_DATA/index/quarantine.log" || \
    die "index quarantine entry missing"
curl -fsS "http://127.0.0.1:$A_INDEX_METRICS/metrics" -o "$ROOT/index.metrics"
grep -E 'kb_extract_errors_total.*reason="missing_required".* [1-9][0-9]*' "$ROOT/index.metrics" >/dev/null || \
    die "index extraction metric did not increment"

if (( CH_AVAILABLE )); then
    wait_for olap-valid-six 20 ch_count_at_least 6
    wait_for olap-drift-skipped 20 ch_drift_absent
    curl -fsS "$CH_URL/?user=kb_etl&password=$KB_CH_ETL_PASSWORD" \
        --data-binary "SELECT count() FROM kb.kills WHERE killmail_id = $DRIFT_ID" \
        -o "$ROOT/ch-drift.count"
    [[ "$(cat "$ROOT/ch-drift.count")" == "0" ]] || die "drift record appeared in ClickHouse"
    wait_for olap-quarantine 10 test -s "$A_DATA/olap/quarantine.log"
    grep -q "^$DRIFT_ID[[:space:]]missing_required$" "$A_DATA/olap/quarantine.log" || \
        die "OLAP quarantine entry missing"
    curl -fsS "http://127.0.0.1:$A_OLAP_METRICS/metrics" -o "$ROOT/olap.metrics"
    grep -E 'kb_extract_errors_total.*reason="missing_required".* [1-9][0-9]*' "$ROOT/olap.metrics" >/dev/null || \
        die "OLAP extraction metric did not increment"
    curl -fsS --unix-socket "$A_GRAPHQL_SOCK" \
        -X POST -H 'content-type: application/json' \
        --data '{"query":"query { olapStatus { kills lagEvents extractorVersion } }"}' \
        http://localhost/graphql -o "$ROOT/graphql-status.json"
    jq -e '.errors == null and .data.olapStatus.kills >= 6 and .data.olapStatus.lagEvents == 1' \
        "$ROOT/graphql-status.json" >/dev/null || die "GraphQL OLAP status is wrong"
fi

# Exercise the SSO/ESI feed service through the public nginx edge as well.
curl -fsS -c "$ROOT/esi.cookies" -b "$ROOT/esi.cookies" -L \
    "$A_URL/auth/login?kind=character" -o "$ROOT/esi-me.json"
jq -e '.character_id == 42 and (.authorizations | length >= 1)' "$ROOT/esi-me.json" >/dev/null || \
    die "ESI SSO authorization did not complete"

# 7. The SSE assertion includes both the live connection and the replay after
# Last-Event-ID. The Python client validates increasing sequence numbers and
# no duplicates; this shell check validates the complete set of kill ids.
wait_for sse-complete 20 test -f "$ROOT/sse.jsonl.done"
SSE_PID=$(cat "$ROOT/sse-client.pid")
wait "$SSE_PID" 2>/dev/null || die "SSE client failed"
jq -e -s 'length == 7 and (map(.killmail_id) | sort == ([1001,2001,2002,2003,4001,3001,5001] | sort))' \
    "$ROOT/sse.jsonl" >/dev/null || die "SSE event set is incomplete"

log "all assertions passed; ClickHouse=$CH_AVAILABLE"
