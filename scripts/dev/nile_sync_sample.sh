#!/usr/bin/env bash
#
# Emit one JSONL sample for a long-running Nile sync/soak datadir.
#
# This is a measurement helper, not a node launcher. It is safe to run from
# cron/systemd while gtron is live because the default path reads only HTTP and
# filesystem sizes. Use --offline-db-check only when the node is stopped or the
# datadir can be opened by gtron db utilities.
set -euo pipefail

BASEDIR="$(cd "$(dirname "$0")/../.." && pwd)"
GTRON="${GTRON:-$BASEDIR/build/bin/gtron}"
SNAPSHOT_PROFILE_SCRIPT="$BASEDIR/scripts/dev/snapshot_manifest_profile.py"
DATADIR="${DATADIR:-}"
HTTP="http://127.0.0.1:8091"
JSONRPC="http://127.0.0.1:8546"
OUTPUT=""
NETWORK="nile"
MODE="unknown"
LABEL="nile-sync"
START_UNIX=0
STAGE_STATUS_FILE=""
STAGE_STATUS_RPC=0
FREEZER_STATUS_RPC=0
SYNC_LOG_FILE=""
PID_FILE=""
DEBUG_METRICS_URL=""
STORAGE_ALERT_PROMETHEUS_FILE=""
PROMETHEUS_OUTPUT=""
EVENT_LOG_INDEX_STATS=0
OFFLINE_DB_CHECK=0
STRICT_OFFLINE_DB_CHECK=0
ARCHIVE_API_PROBE=0
ARCHIVE_API_BLOCK=-1
ARCHIVE_API_ADDRESS="0x410000000000000000000000000000000000000000"
ARCHIVE_API_STORAGE_SLOT="0x0"
ARCHIVE_API_CALL_DATA=""
ARCHIVE_API_TRACE_TRANSACTION=0
ARCHIVE_API_TRACE_BLOCK=0
ARCHIVE_API_EXPECTED_BALANCE=""
ARCHIVE_API_EXPECTED_CODE=""
ARCHIVE_API_EXPECTED_STORAGE=""
ARCHIVE_API_FIXTURE_FILE=""
ARCHIVE_API_TIMEOUT=15

usage() {
  cat <<'EOF'
Usage: scripts/dev/nile_sync_sample.sh --datadir DIR [options]

Options:
  --datadir DIR              gtron datadir to size and optionally inspect
  --http URL                 gtron HTTP base URL (default: http://127.0.0.1:8091)
  --jsonrpc URL              gtron JSON-RPC URL for optional archive API probes
                              (default: http://127.0.0.1:8546)
  --output FILE              Append JSONL row to FILE; stdout is always printed
  --gtron PATH               gtron binary for optional offline db checks
  --network NAME             Network label (default: nile)
  --mode MODE                Prune/storage mode label when known
  --label LABEL              Free-form sample label (default: nile-sync)
  --start-unix SECONDS       Sync start unix timestamp; emits elapsed/blocksPerSecond
  --stage-status-file FILE   Parse a captured `gtron db stage-status` output file
  --stage-status-rpc         Query gtron_stageStatus through --jsonrpc and emit stage* fields
  --freezer-status-rpc       Query gtron_freezerStatus through --jsonrpc and emit freezerRpc* fields
  --sync-log-file FILE       Parse latest `Imported chain segment` log fields
  --pid-file FILE            Read gtron pid and emit process RSS/CPU/uptime/FD stats
  --debug-metrics-url URL    Fetch optional /debug/metrics JSON into the sample row
  --event-log-index-stats    Run gtron snapshot event-log-index-stats and emit eventLogIndex* counters
  --offline-db-check         Also run gtron db storage-alerts against DATADIR
  --storage-alert-prometheus-file FILE
                              Write storage-alerts Prometheus metrics when offline DB check runs
  --prometheus-output FILE    Write current sync/sample Prometheus metrics for scrape jobs
  --strict-offline-db-check  Fail when offline db check reports critical issues
  --archive-api-probe        Probe historical JSON-RPC archive APIs and emit archiveApi* fields
  --archive-api-block N      Historical block for archive API probe (default: height-1)
  --archive-api-address HEX  0x41-prefixed TRON address for account/contract probes
  --archive-api-storage-slot HEX
                              Storage slot for eth_getStorageAt probe (default: 0x0)
  --archive-api-call-data HEX
                              Include eth_call, debug_traceCall, and eth_estimateGas with this calldata against archive-api-address
  --archive-api-trace-transaction
                              Include debug_traceTransaction when archive-api-block has a transaction
  --archive-api-trace-block
                              Include debug_traceBlockByNumber/Hash for archive-api-block
  --archive-api-expected-balance HEX
                              Expected eth_getBalance value for archive-api-address at the probe block
  --archive-api-expected-code HEX
                              Expected eth_getCode value for archive-api-address at the probe block
  --archive-api-expected-storage HEX
                              Expected eth_getStorageAt value for archive-api-address/storage-slot at the probe block
  --archive-api-fixture-file FILE
                              Load archiveApi* block/address/storage-slot/expected values from archive_state_fixture_capture.py JSON output
  --archive-api-timeout SECONDS
                              Per-method archive JSON-RPC timeout (default: 15)
  -h, --help                 Show this help

Examples:
  scripts/dev/nile_sync_sample.sh \
    --datadir /data/gtron/nile/datadir \
    --http http://127.0.0.1:8091 \
    --output /data/gtron/nile/sync-samples.jsonl

  # When the node is stopped:
  scripts/dev/nile_sync_sample.sh --datadir /data/gtron/nile/datadir --offline-db-check
EOF
}

die() {
  echo "error: $*" >&2
  exit 1
}

load_archive_api_fixture_file() {
  local file="$1"
  [ -r "$file" ] || die "--archive-api-fixture-file is not readable: $file"
  local values
  if ! values="$(python3 - "$file" <<'PY'
import json
import sys
from pathlib import Path

path = Path(sys.argv[1])

def fail(message):
    print(f"error: invalid archive API fixture {path}: {message}", file=sys.stderr)
    raise SystemExit(1)

try:
    data = json.loads(path.read_text(encoding="utf-8"))
except Exception as exc:
    fail(f"cannot read JSON: {exc}")
if not isinstance(data, dict):
    fail("top-level value must be an object")

def parse_block(value):
    if isinstance(value, bool):
        fail("archiveApiBlock must be a non-negative integer")
    if isinstance(value, int):
        block = value
    elif isinstance(value, str):
        try:
            block = int(value, 16) if value.lower().startswith("0x") else int(value, 10)
        except ValueError:
            fail("archiveApiBlock must be a non-negative integer")
    else:
        fail("archiveApiBlock must be a non-negative integer")
    if block < 0:
        fail("archiveApiBlock must be non-negative")
    return block

def is_hex(value, allow_empty):
    return (
        isinstance(value, str)
        and value.startswith("0x")
        and (allow_empty or value != "0x")
        and all(ch in "0123456789abcdefABCDEF" for ch in value[2:])
    )

block = parse_block(data.get("archiveApiBlock"))
address = data.get("archiveApiAddress")
slot = data.get("archiveApiStorageSlot")
balance = data.get("archiveApiExpectedBalance")
code = data.get("archiveApiExpectedCode")
storage = data.get("archiveApiExpectedStorage")
if not is_hex(address, False):
    fail("archiveApiAddress must be a non-empty 0x hex string")
if not is_hex(slot, False):
    fail("archiveApiStorageSlot must be a non-empty 0x hex string")
if not is_hex(balance, False):
    fail("archiveApiExpectedBalance must be a non-empty 0x hex quantity")
if not is_hex(code, True):
    fail("archiveApiExpectedCode must be a 0x hex string")
if not is_hex(storage, False):
    fail("archiveApiExpectedStorage must be a non-empty 0x hex quantity")
print(block)
print(address)
print(slot)
print(balance)
print(code)
print(storage)
PY
)"; then
    die "failed to load --archive-api-fixture-file: $file"
  fi
  ARCHIVE_API_PROBE=1
  ARCHIVE_API_FIXTURE_FILE="$file"
  ARCHIVE_API_BLOCK="$(printf '%s\n' "$values" | sed -n '1p')"
  ARCHIVE_API_ADDRESS="$(printf '%s\n' "$values" | sed -n '2p')"
  ARCHIVE_API_STORAGE_SLOT="$(printf '%s\n' "$values" | sed -n '3p')"
  ARCHIVE_API_EXPECTED_BALANCE="$(printf '%s\n' "$values" | sed -n '4p')"
  ARCHIVE_API_EXPECTED_CODE="$(printf '%s\n' "$values" | sed -n '5p')"
  ARCHIVE_API_EXPECTED_STORAGE="$(printf '%s\n' "$values" | sed -n '6p')"
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --datadir) DATADIR="${2:?}"; shift 2 ;;
    --http) HTTP="${2:?}"; shift 2 ;;
    --jsonrpc) JSONRPC="${2:?}"; shift 2 ;;
    --output) OUTPUT="${2:?}"; shift 2 ;;
    --gtron) GTRON="${2:?}"; shift 2 ;;
    --network) NETWORK="${2:?}"; shift 2 ;;
    --mode) MODE="${2:?}"; shift 2 ;;
    --label) LABEL="${2:?}"; shift 2 ;;
    --start-unix) START_UNIX="${2:?}"; shift 2 ;;
    --stage-status-file) STAGE_STATUS_FILE="${2:?}"; shift 2 ;;
    --stage-status-rpc) STAGE_STATUS_RPC=1; shift ;;
    --freezer-status-rpc) FREEZER_STATUS_RPC=1; shift ;;
    --sync-log-file) SYNC_LOG_FILE="${2:?}"; shift 2 ;;
    --pid-file) PID_FILE="${2:?}"; shift 2 ;;
    --debug-metrics-url) DEBUG_METRICS_URL="${2:?}"; shift 2 ;;
    --event-log-index-stats) EVENT_LOG_INDEX_STATS=1; shift ;;
    --storage-alert-prometheus-file) STORAGE_ALERT_PROMETHEUS_FILE="${2:?}"; shift 2 ;;
    --prometheus-output) PROMETHEUS_OUTPUT="${2:?}"; shift 2 ;;
    --offline-db-check) OFFLINE_DB_CHECK=1; shift ;;
    --strict-offline-db-check) OFFLINE_DB_CHECK=1; STRICT_OFFLINE_DB_CHECK=1; shift ;;
    --archive-api-probe) ARCHIVE_API_PROBE=1; shift ;;
    --archive-api-block) ARCHIVE_API_BLOCK="${2:?}"; shift 2 ;;
    --archive-api-address) ARCHIVE_API_ADDRESS="${2:?}"; shift 2 ;;
    --archive-api-storage-slot) ARCHIVE_API_STORAGE_SLOT="${2:?}"; shift 2 ;;
    --archive-api-call-data) ARCHIVE_API_CALL_DATA="${2:?}"; shift 2 ;;
    --archive-api-trace-transaction) ARCHIVE_API_TRACE_TRANSACTION=1; shift ;;
    --archive-api-trace-block) ARCHIVE_API_TRACE_BLOCK=1; shift ;;
    --archive-api-expected-balance) ARCHIVE_API_EXPECTED_BALANCE="${2:?}"; shift 2 ;;
    --archive-api-expected-code) ARCHIVE_API_EXPECTED_CODE="${2:?}"; shift 2 ;;
    --archive-api-expected-storage) ARCHIVE_API_EXPECTED_STORAGE="${2:?}"; shift 2 ;;
    --archive-api-fixture-file) load_archive_api_fixture_file "${2:?}"; shift 2 ;;
    --archive-api-timeout) ARCHIVE_API_TIMEOUT="${2:?}"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) die "unknown option: $1" ;;
  esac
done

[ -n "$DATADIR" ] || die "--datadir is required"
case "$START_UNIX" in
  ''|*[!0-9]*) die "--start-unix must be a non-negative integer" ;;
esac
case "$ARCHIVE_API_TIMEOUT" in
  ''|*[!0-9]*) die "--archive-api-timeout must be a positive integer" ;;
  0) die "--archive-api-timeout must be a positive integer" ;;
esac
if [ -n "$OUTPUT" ]; then
  mkdir -p "$(dirname "$OUTPUT")"
fi
if [ -n "$STAGE_STATUS_FILE" ] && [ ! -r "$STAGE_STATUS_FILE" ]; then
  die "--stage-status-file is not readable: $STAGE_STATUS_FILE"
fi
if [ -n "$SYNC_LOG_FILE" ] && [ ! -r "$SYNC_LOG_FILE" ]; then
  die "--sync-log-file is not readable: $SYNC_LOG_FILE"
fi

size_bytes() {
  local path="$1"
  if [ ! -e "$path" ]; then
    echo 0
    return
  fi
  du -sk "$path" | awk '{print $1 * 1024}'
}

file_count() {
  local path="$1"
  if [ ! -e "$path" ]; then
    echo 0
    return
  fi
  find "$path" -type f | wc -l | tr -d ' '
}

http_get() {
  local path="$1"
  local out="$2"
  curl -sf --max-time 5 "$HTTP$path" >"$out"
}

tmpdir="$(mktemp -d)"
cleanup() {
  rm -rf "$tmpdir"
}
trap cleanup EXIT

nowblock_json="$tmpdir/getnowblock.json"
nodeinfo_json="$tmpdir/getnodeinfo.json"
nodes_json="$tmpdir/listnodes.json"
storage_alerts_out="$tmpdir/storage-alerts.out"
debug_metrics_json="$tmpdir/debug-metrics.json"
event_log_index_stats_out="$tmpdir/event-log-index-stats.out"

nowblock_status="ok"
nodeinfo_status="ok"
nodes_status="ok"
debug_metrics_status="skipped"
if [ "$NETWORK" = nile ]; then
  http_get '/wallet/getblockbynum?num=0' "$tmpdir/genesis.json" || : >"$tmpdir/genesis.json"
fi
if ! http_get /wallet/getnowblock "$nowblock_json"; then
  nowblock_status="error"
  : >"$nowblock_json"
fi
if ! http_get /wallet/getnodeinfo "$nodeinfo_json"; then
  nodeinfo_status="error"
  : >"$nodeinfo_json"
fi
if ! http_get /wallet/listnodes "$nodes_json"; then
  nodes_status="error"
  : >"$nodes_json"
fi
if [ -n "$DEBUG_METRICS_URL" ]; then
  if curl -sf --max-time 5 "$DEBUG_METRICS_URL" >"$debug_metrics_json"; then
    debug_metrics_status="ok"
  else
    debug_metrics_status="error"
    : >"$debug_metrics_json"
  fi
else
  : >"$debug_metrics_json"
fi

event_log_index_stats_status="skipped"
if [ "$EVENT_LOG_INDEX_STATS" -eq 1 ]; then
  if [ ! -x "$GTRON" ]; then
    event_log_index_stats_status="missing-gtron"
    echo "gtron binary not executable: $GTRON" >"$event_log_index_stats_out"
  elif "$GTRON" snapshot event-log-index-stats --datadir "$DATADIR" >"$event_log_index_stats_out" 2>&1; then
    event_log_index_stats_status="ok"
  else
    event_log_index_stats_status="error"
  fi
else
  : >"$event_log_index_stats_out"
fi

offline_status="skipped"
offline_exit=0
offline_prometheus_status="skipped"
storage_alerts_prometheus_path=""
if [ "$OFFLINE_DB_CHECK" -eq 1 ]; then
  if [ ! -x "$GTRON" ]; then
    offline_status="missing-gtron"
    offline_exit=127
    offline_prometheus_status="missing-gtron"
    echo "gtron binary not executable: $GTRON" >"$storage_alerts_out"
  else
    if "$GTRON" db storage-alerts --json --datadir "$DATADIR" >"$storage_alerts_out" 2>&1; then
      offline_status="ok"
    else
      offline_exit=$?
      offline_status="error"
    fi
    if [ -n "$STORAGE_ALERT_PROMETHEUS_FILE" ]; then
      storage_alerts_prometheus_path="$STORAGE_ALERT_PROMETHEUS_FILE"
    elif [ -n "$OUTPUT" ]; then
      storage_alerts_prometheus_path="$OUTPUT.storage-alerts.prom"
    fi
    if [ -n "$storage_alerts_prometheus_path" ]; then
      mkdir -p "$(dirname "$storage_alerts_prometheus_path")"
      if "$GTRON" db storage-alerts --prometheus --datadir "$DATADIR" >"$storage_alerts_prometheus_path" 2>&1; then
        offline_prometheus_status="ok"
      elif grep -q '^gtron_storage_alert_status{' "$storage_alerts_prometheus_path"; then
        # Critical storage states intentionally return non-zero after writing metrics.
        offline_prometheus_status="ok"
      else
        offline_prometheus_status="error"
      fi
    else
      offline_prometheus_status="skipped-no-output"
    fi
  fi
else
  : >"$storage_alerts_out"
fi

git_commit="unknown"
git_dirty="unknown"
if git -C "$BASEDIR" rev-parse --short HEAD >/dev/null 2>&1; then
  git_commit="$(git -C "$BASEDIR" rev-parse --short HEAD)"
  if [ -n "$(git -C "$BASEDIR" status --porcelain --untracked-files=normal)" ]; then
    git_dirty="true"
  else
    git_dirty="false"
  fi
fi

total_bytes="$(size_bytes "$DATADIR")"
chaindata_bytes="$(size_bytes "$DATADIR/gtron/chaindata")"
ancient_bytes="$(size_bytes "$DATADIR/gtron/ancient")"
snapshot_bytes="$(size_bytes "$DATADIR/gtron/state-snapshots")"
journal_bytes="$(size_bytes "$DATADIR/gtron/journal")"
replay_bytes="$(size_bytes "$DATADIR/gtron/balance-trace-replay")"
ancient_files="$(file_count "$DATADIR/gtron/ancient")"
snapshot_files="$(file_count "$DATADIR/gtron/state-snapshots")"

python3 - "$OUTPUT" "$NETWORK" "$MODE" "$LABEL" "$HTTP" "$JSONRPC" "$DATADIR" \
  "$PROMETHEUS_OUTPUT" \
  "$SNAPSHOT_PROFILE_SCRIPT" \
  "$nowblock_json" "$nodeinfo_json" "$nodes_json" "$storage_alerts_out" \
  "$STAGE_STATUS_FILE" "$STAGE_STATUS_RPC" "$FREEZER_STATUS_RPC" "$SYNC_LOG_FILE" "$PID_FILE" \
  "$DEBUG_METRICS_URL" "$debug_metrics_json" "$debug_metrics_status" \
  "$event_log_index_stats_out" "$event_log_index_stats_status" \
  "$nowblock_status" "$nodeinfo_status" "$nodes_status" \
  "$offline_status" "$offline_exit" "$OFFLINE_DB_CHECK" "$STRICT_OFFLINE_DB_CHECK" \
  "$offline_prometheus_status" "$storage_alerts_prometheus_path" \
  "$ARCHIVE_API_PROBE" "$ARCHIVE_API_BLOCK" "$ARCHIVE_API_ADDRESS" \
  "$ARCHIVE_API_STORAGE_SLOT" "$ARCHIVE_API_CALL_DATA" "$ARCHIVE_API_TRACE_TRANSACTION" \
  "$ARCHIVE_API_TRACE_BLOCK" "$ARCHIVE_API_EXPECTED_BALANCE" "$ARCHIVE_API_EXPECTED_CODE" \
  "$ARCHIVE_API_EXPECTED_STORAGE" "$ARCHIVE_API_FIXTURE_FILE" "$ARCHIVE_API_TIMEOUT" \
  "$START_UNIX" "$total_bytes" "$chaindata_bytes" "$ancient_bytes" "$snapshot_bytes" \
  "$journal_bytes" "$replay_bytes" "$ancient_files" "$snapshot_files" "$git_commit" "$git_dirty" <<'PY'
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

(
    output,
    network,
    mode,
    label,
    http,
    jsonrpc,
    datadir,
    prometheus_output,
    snapshot_profile_script,
    nowblock_path,
    nodeinfo_path,
    nodes_path,
    storage_alerts_path,
    stage_status_path,
    stage_status_rpc,
    freezer_status_rpc,
    sync_log_path,
    pid_file,
    debug_metrics_url,
    debug_metrics_path,
    debug_metrics_status,
    event_log_index_stats_path,
    event_log_index_stats_status,
    nowblock_status,
    nodeinfo_status,
    nodes_status,
    offline_status,
    offline_exit,
    offline_enabled,
    strict_offline,
    offline_prometheus_status,
    storage_alerts_prometheus_path,
    archive_api_probe,
    archive_api_block,
    archive_api_address,
    archive_api_storage_slot,
    archive_api_call_data,
    archive_api_trace_transaction,
    archive_api_trace_block,
    archive_api_expected_balance,
    archive_api_expected_code,
    archive_api_expected_storage,
    archive_api_fixture_file,
    archive_api_timeout,
    start_unix,
    total_bytes,
    chaindata_bytes,
    ancient_bytes,
    snapshot_bytes,
    journal_bytes,
    replay_bytes,
    ancient_files,
    snapshot_files,
    git_commit,
    git_dirty,
) = sys.argv[1:]

def load_json(path):
    try:
        data = Path(path).read_text(encoding="utf-8")
        if not data.strip():
            return {}
        return json.loads(data)
    except Exception:
        return {}

def jsonrpc_call_detailed(endpoint, method, params=None, request_id=1, timeout_seconds=5):
    payload = json.dumps(
        {"jsonrpc": "2.0", "id": request_id, "method": method, "params": params or []},
        separators=(",", ":"),
    )
    started = time.monotonic()
    try:
        result = subprocess.run(
            [
                "curl",
                "-sf",
                "--max-time",
                str(timeout_seconds),
                "-H",
                "Content-Type: application/json",
                "--data-binary",
                payload,
                endpoint,
            ],
            text=True,
            capture_output=True,
            check=False,
        )
    except OSError as exc:
        return None, False, 0, f"curl exec: {exc}"
    elapsed_ms = max(0, round((time.monotonic() - started) * 1000))
    if result.returncode != 0:
        detail = result.stderr.strip() or f"curl exit {result.returncode}"
        return None, False, elapsed_ms, detail
    try:
        response = json.loads(result.stdout)
    except Exception as exc:
        return None, False, elapsed_ms, f"invalid JSON: {exc}"
    if response.get("error") is not None:
        return None, False, elapsed_ms, f"JSON-RPC error: {response.get('error')}"
    if "result" not in response:
        return None, False, elapsed_ms, "JSON-RPC result missing"
    return response.get("result"), True, elapsed_ms, ""

def jsonrpc_call(endpoint, method, params=None, request_id=1):
    result, ok, _, _ = jsonrpc_call_detailed(endpoint, method, params, request_id)
    return result, ok

def archive_api_probe_values(
    enabled,
    endpoint,
    height,
    raw_block,
    address,
    slot,
    call_data,
    trace_transaction,
    trace_block,
    expected_balance,
    expected_code,
    expected_storage,
    fixture_file,
    timeout_seconds,
):
    row = {
        "archiveApiStatus": "not-run",
        "archiveApiEndpoint": endpoint,
        "archiveApiChecks": 0,
        "archiveApiFailures": 0,
        "archiveApiBlock": -1,
        "archiveApiDepthBlocks": -1,
        "archiveApiCallProbe": bool(call_data),
        "archiveApiTraceTransactionProbe": str(trace_transaction) == "1",
        "archiveApiTraceBlockProbe": str(trace_block) == "1",
        "archiveApiMethods": [],
        "archiveApiMethodResults": [],
        "archiveApiTxProbe": False,
        "archiveApiTxHash": "",
        "archiveApiTxMethods": [],
        "archiveApiExpectedBalance": expected_balance,
        "archiveApiExpectedCode": expected_code,
        "archiveApiExpectedStorage": expected_storage,
        "archiveApiFixtureFile": fixture_file,
        "archiveApiTimeoutSeconds": int(timeout_seconds),
    }
    if str(enabled) != "1":
        return row

    try:
        probe_block = int(raw_block)
    except Exception:
        probe_block = -1
    if probe_block < 0:
        probe_block = height - 1 if height > 0 else 0
    row["archiveApiBlock"] = probe_block
    row["archiveApiDepthBlocks"] = height - probe_block if height >= probe_block else -1
    block_tag = hex(probe_block)

    def normalize_hash(value):
        if not isinstance(value, str) or not value:
            return ""
        if not value.startswith("0x"):
            value = "0x" + value
        return value.lower()

    def hex_quantity(value):
        try:
            return int(str(value), 16)
        except Exception:
            return None

    def is_hex_string(value):
        return (
            isinstance(value, str)
            and value.startswith("0x")
            and all(ch in "0123456789abcdefABCDEF" for ch in value[2:])
        )

    expected_archive_values = {
        "eth_getBalance": expected_balance,
        "eth_getCode": expected_code,
        "eth_getStorageAt": expected_storage,
    }

    def expected_archive_value_ok(method, result):
        expected = expected_archive_values.get(method, "")
        if not expected:
            return True
        if not is_hex_string(result) or not is_hex_string(expected):
            return False
        if method in {"eth_getBalance", "eth_getStorageAt"}:
            result_quantity = hex_quantity(result)
            expected_quantity = hex_quantity(expected)
            return (
                result_quantity is not None
                and expected_quantity is not None
                and result_quantity == expected_quantity
            )
        return result.lower() == expected.lower()

    selected_block_hash = ""
    selected_tx_hash = ""
    selected_receipt_log_signatures = []
    filtered_logs_probe_added = False

    def trace_result_ok(result):
        return (
            isinstance(result, dict)
            and any(key in result for key in ("structLogs", "returnValue", "type", "calls"))
        )

    def trace_block_result_ok(result):
        if not isinstance(result, list):
            return False
        for entry in result:
            if not isinstance(entry, dict):
                return False
            tx_hash = entry.get("txHash") or entry.get("transactionHash")
            if tx_hash is not None and not normalize_hash(tx_hash):
                return False
            if "result" in entry:
                if not trace_result_ok(entry.get("result")):
                    return False
                continue
            if "error" in entry:
                return isinstance(entry.get("error"), str) and bool(entry.get("error"))
            return False
        return True

    def log_signature(log, fallback_tx_hash=""):
        if not isinstance(log, dict):
            return None
        signature = {}
        block_number = hex_quantity(log.get("blockNumber"))
        if block_number is not None:
            signature["blockNumber"] = block_number
        block_hash_value = normalize_hash(log.get("blockHash"))
        if block_hash_value:
            signature["blockHash"] = block_hash_value
        tx_hash_value = normalize_hash(log.get("transactionHash") or log.get("hash") or fallback_tx_hash)
        if tx_hash_value:
            signature["transactionHash"] = tx_hash_value
        log_index = hex_quantity(log.get("logIndex"))
        if log_index is not None:
            signature["logIndex"] = log_index
        address = normalize_hash(log.get("address"))
        if address:
            signature["address"] = address
        topics = log.get("topics")
        if isinstance(topics, list):
            normalized_topics = []
            for topic in topics:
                topic_value = normalize_hash(topic)
                if not topic_value:
                    return None
                normalized_topics.append(topic_value)
            signature["topics"] = tuple(normalized_topics)
        data = normalize_hash(log.get("data"))
        if data:
            signature["data"] = data
        if not any(key in signature for key in ("transactionHash", "logIndex", "address", "topics", "data")):
            return None
        return signature

    def log_matches_signature(log, signature):
        if not isinstance(log, dict):
            return False
        if "blockNumber" in signature and hex_quantity(log.get("blockNumber")) != signature["blockNumber"]:
            return False
        if "blockHash" in signature and normalize_hash(log.get("blockHash")) != signature["blockHash"]:
            return False
        if (
            "transactionHash" in signature
            and normalize_hash(log.get("transactionHash") or log.get("hash")) != signature["transactionHash"]
        ):
            return False
        if "logIndex" in signature and hex_quantity(log.get("logIndex")) != signature["logIndex"]:
            return False
        if "address" in signature and normalize_hash(log.get("address")) != signature["address"]:
            return False
        if "topics" in signature:
            topics = log.get("topics")
            if not isinstance(topics, list):
                return False
            normalized_topics = []
            for topic in topics:
                topic_value = normalize_hash(topic)
                if not topic_value:
                    return False
                normalized_topics.append(topic_value)
            if tuple(normalized_topics) != signature["topics"]:
                return False
        if "data" in signature and normalize_hash(log.get("data")) != signature["data"]:
            return False
        return True

    def filtered_log_params(signature):
        filter_obj = {"fromBlock": block_tag, "toBlock": block_tag}
        address = signature.get("address")
        if address:
            filter_obj["address"] = address
        topics = signature.get("topics")
        if topics:
            filter_obj["topics"] = [topics[0]]
        if "address" not in filter_obj and "topics" not in filter_obj:
            return None
        return [filter_obj]

    def log_matches_rpc_filter(log, filter_obj):
        address_filter = filter_obj.get("address")
        if isinstance(address_filter, str):
            if normalize_hash(log.get("address")) != normalize_hash(address_filter):
                return False
        elif isinstance(address_filter, list):
            addresses = {normalize_hash(address) for address in address_filter}
            if normalize_hash(log.get("address")) not in addresses:
                return False
        topics_filter = filter_obj.get("topics")
        if isinstance(topics_filter, list):
            topics = log.get("topics")
            if not isinstance(topics, list):
                return False
            for pos, required in enumerate(topics_filter):
                if required is None:
                    continue
                if pos >= len(topics):
                    return False
                got = normalize_hash(topics[pos])
                if isinstance(required, str):
                    if got != normalize_hash(required):
                        return False
                elif isinstance(required, list):
                    choices = {normalize_hash(topic) for topic in required}
                    if got not in choices:
                        return False
        return True

    def signature_matches_rpc_filter(signature, filter_obj):
        address_filter = filter_obj.get("address")
        if isinstance(address_filter, str):
            if signature.get("address") != normalize_hash(address_filter):
                return False
        elif isinstance(address_filter, list):
            addresses = {normalize_hash(address) for address in address_filter}
            if signature.get("address") not in addresses:
                return False
        topics_filter = filter_obj.get("topics")
        if isinstance(topics_filter, list):
            topics = signature.get("topics")
            if not isinstance(topics, tuple):
                return False
            for pos, required in enumerate(topics_filter):
                if required is None:
                    continue
                if pos >= len(topics):
                    return False
                if isinstance(required, str):
                    if topics[pos] != normalize_hash(required):
                        return False
                elif isinstance(required, list):
                    choices = {normalize_hash(topic) for topic in required}
                    if topics[pos] not in choices:
                        return False
        return True

    def archive_result_ok(method, result, params):
        if method == "eth_getBlockByNumber":
            if not isinstance(result, dict):
                return False
            result_number = hex_quantity(result.get("number"))
            requested_number = hex_quantity(params[0] if params else None)
            return result_number is not None and result_number == requested_number
        if method == "eth_getBlockByHash":
            if not isinstance(result, dict):
                return False
            result_hash = normalize_hash(result.get("hash") or result.get("blockHash"))
            requested_hash = normalize_hash(params[0] if params else "")
            result_number = hex_quantity(result.get("number"))
            requested_number = hex_quantity(block_tag)
            return (
                result_hash == requested_hash
                and result_number is not None
                and result_number == requested_number
            )
        if method in {
            "eth_getBlockTransactionCountByNumber",
            "eth_getBlockTransactionCountByHash",
            "eth_getUncleCountByBlockNumber",
            "eth_getUncleCountByBlockHash",
        }:
            count = hex_quantity(result)
            return is_hex_string(result) and count is not None
        if method in {"eth_getUncleByBlockNumberAndIndex", "eth_getUncleByBlockHashAndIndex"}:
            return result is None
        if method == "eth_getBlockReceipts":
            if not isinstance(result, list):
                return False
            requested_number = hex_quantity(params[0] if params else None)
            selected_receipt_seen = False
            pending_log_signatures = []
            for receipt in result:
                if not isinstance(receipt, dict):
                    return False
                result_number = hex_quantity(receipt.get("blockNumber"))
                if result_number is None or result_number != requested_number:
                    return False
                if selected_block_hash and normalize_hash(receipt.get("blockHash")) != selected_block_hash:
                    return False
                receipt_tx_hash = normalize_hash(receipt.get("transactionHash") or receipt.get("hash"))
                if selected_tx_hash and receipt_tx_hash == selected_tx_hash:
                    selected_receipt_seen = True
                logs = receipt.get("logs")
                if logs is not None:
                    if not isinstance(logs, list):
                        return False
                    for log in logs:
                        if not isinstance(log, dict):
                            return False
                        log_number = hex_quantity(log.get("blockNumber"))
                        if log_number is not None and log_number != requested_number:
                            return False
                        log_hash = normalize_hash(log.get("blockHash"))
                        if selected_block_hash and log_hash and log_hash != selected_block_hash:
                            return False
                        signature = log_signature(log, receipt_tx_hash)
                        if signature is None:
                            return False
                        pending_log_signatures.append(signature)
            if selected_tx_hash and not selected_receipt_seen:
                return False
            selected_receipt_log_signatures.clear()
            selected_receipt_log_signatures.extend(pending_log_signatures)
            return True
        if method in {"eth_getBalance", "eth_getCode", "eth_getStorageAt"}:
            return is_hex_string(result) and expected_archive_value_ok(method, result)
        if method in {"eth_call", "eth_estimateGas"}:
            return is_hex_string(result)
        if method in {"debug_traceCall", "debug_traceTransaction"}:
            return trace_result_ok(result)
        if method in {"debug_traceBlockByNumber", "debug_traceBlockByHash"}:
            return trace_block_result_ok(result)
        if method in {"eth_getLogs", "eth_getLogsFiltered"}:
            if not isinstance(result, list):
                return False
            filter_obj = params[0] if params else {}
            if not isinstance(filter_obj, dict):
                return False
            requested_number = hex_quantity(filter_obj.get("fromBlock"))
            for log in result:
                if not isinstance(log, dict):
                    return False
                if hex_quantity(log.get("blockNumber")) != requested_number:
                    return False
                if selected_block_hash and normalize_hash(log.get("blockHash")) != selected_block_hash:
                    return False
                if method == "eth_getLogsFiltered" and not log_matches_rpc_filter(log, filter_obj):
                    return False
            if method == "eth_getLogsFiltered":
                if "address" not in filter_obj and "topics" not in filter_obj:
                    return False
                filtered_signatures = [
                    signature
                    for signature in selected_receipt_log_signatures
                    if signature_matches_rpc_filter(signature, filter_obj)
                ]
                if not filtered_signatures:
                    return False
                return any(
                    any(log_matches_signature(log, signature) for log in result)
                    for signature in filtered_signatures
                )
            for signature in selected_receipt_log_signatures:
                if not any(log_matches_signature(log, signature) for log in result):
                    return False
            return True
        if method == "eth_getTransactionByHash":
            return (
                isinstance(result, dict)
                and normalize_hash(result.get("hash") or result.get("transactionHash")) == normalize_hash(params[0])
                and hex_quantity(result.get("blockNumber")) == hex_quantity(block_tag)
                and (
                    not selected_block_hash
                    or normalize_hash(result.get("blockHash")) == selected_block_hash
                )
            )
        if method == "eth_getTransactionReceipt":
            return (
                isinstance(result, dict)
                and normalize_hash(result.get("transactionHash") or result.get("hash")) == normalize_hash(params[0])
                and hex_quantity(result.get("blockNumber")) == hex_quantity(block_tag)
                and (
                    not selected_block_hash
                    or normalize_hash(result.get("blockHash")) == selected_block_hash
                )
            )
        if method == "eth_getTransactionByBlockNumberAndIndex":
            if not isinstance(result, dict):
                return False
            result_hash = normalize_hash(result.get("hash") or result.get("transactionHash"))
            result_number = hex_quantity(result.get("blockNumber"))
            requested_number = hex_quantity(params[0] if params else None)
            result_index = hex_quantity(result.get("transactionIndex"))
            requested_index = hex_quantity(params[1] if len(params) > 1 else None)
            return (
                (not selected_tx_hash or result_hash == selected_tx_hash)
                and result_number is not None
                and result_number == requested_number
                and result_index is not None
                and result_index == requested_index
            )
        if method == "eth_getTransactionByBlockHashAndIndex":
            if not isinstance(result, dict):
                return False
            result_hash = normalize_hash(result.get("hash") or result.get("transactionHash"))
            result_block_hash = normalize_hash(result.get("blockHash"))
            result_index = hex_quantity(result.get("transactionIndex"))
            requested_index = hex_quantity(params[1] if len(params) > 1 else None)
            return (
                (not selected_tx_hash or result_hash == selected_tx_hash)
                and result_block_hash == normalize_hash(params[0] if params else "")
                and result_index is not None
                and result_index == requested_index
            )
        return result is not None

    def block_hash(block_result):
        if not isinstance(block_result, dict):
            return ""
        return normalize_hash(block_result.get("hash") or block_result.get("blockHash"))

    def first_tx_hash(block_result):
        if not isinstance(block_result, dict):
            return ""
        txs = block_result.get("transactions")
        if not isinstance(txs, list) or not txs:
            return ""
        tx = txs[0]
        if isinstance(tx, str):
            tx_hash = tx
        elif isinstance(tx, dict):
            tx_hash = tx.get("hash") or tx.get("transactionHash") or ""
        else:
            return ""
        if not isinstance(tx_hash, str) or not tx_hash:
            return ""
        if not tx_hash.startswith("0x"):
            tx_hash = "0x" + tx_hash
        return tx_hash

    calls = [
        ("eth_getBlockByNumber", [block_tag, False]),
        ("eth_getBlockTransactionCountByNumber", [block_tag]),
        ("eth_getUncleCountByBlockNumber", [block_tag]),
        ("eth_getUncleByBlockNumberAndIndex", [block_tag, "0x0"]),
        ("eth_getBlockReceipts", [block_tag]),
        ("eth_getBalance", [address, block_tag]),
        ("eth_getCode", [address, block_tag]),
        ("eth_getStorageAt", [address, slot, block_tag]),
        ("eth_getLogs", [{"fromBlock": block_tag, "toBlock": block_tag}]),
    ]
    if call_data:
        calls[7:7] = [
            ("eth_call", [{"to": address, "data": call_data}, block_tag]),
            ("debug_traceCall", [{"to": address, "data": call_data}, block_tag, {}]),
            ("eth_estimateGas", [{"to": address, "data": call_data}, block_tag]),
        ]

    failures = 0
    methods = []
    tx_methods = []
    method_results = []
    idx = 0
    while idx < len(calls):
        method, params = calls[idx]
        rpc_method = "eth_getLogs" if method == "eth_getLogsFiltered" else method
        result, transport_ok, elapsed_ms, error_detail = jsonrpc_call_detailed(
            endpoint, rpc_method, params, idx + 1, int(timeout_seconds)
        )
        result_ok = transport_ok and archive_result_ok(method, result, params)
        if transport_ok and not result_ok:
            error_detail = "result shape or target binding mismatch"
        method_results.append(
            {
                "method": method,
                "rpcMethod": rpc_method,
                "ok": result_ok,
                "latencyMillis": elapsed_ms,
                "error": error_detail,
            }
        )
        if not result_ok:
            failures += 1
            idx += 1
            continue
        methods.append(method)
        if method == "eth_getBlockByNumber":
            selected_block_hash = block_hash(result)
            if selected_block_hash:
                calls.append(("eth_getBlockByHash", [selected_block_hash, False]))
                calls.append(("eth_getBlockTransactionCountByHash", [selected_block_hash]))
                calls.append(("eth_getUncleCountByBlockHash", [selected_block_hash]))
                calls.append(("eth_getUncleByBlockHashAndIndex", [selected_block_hash, "0x0"]))
            if str(trace_block) == "1":
                calls.append(("debug_traceBlockByNumber", [block_tag, {}]))
                calls.append(("debug_traceBlockByHash", [selected_block_hash, {}]))
            tx_hash = first_tx_hash(result)
            if tx_hash:
                row["archiveApiTxProbe"] = True
                row["archiveApiTxHash"] = tx_hash
                selected_tx_hash = normalize_hash(tx_hash)
                calls.append(("eth_getTransactionByHash", [tx_hash]))
                calls.append(("eth_getTransactionReceipt", [tx_hash]))
                calls.append(("eth_getTransactionByBlockNumberAndIndex", [block_tag, "0x0"]))
                calls.append(("eth_getTransactionByBlockHashAndIndex", [selected_block_hash, "0x0"]))
                if str(trace_transaction) == "1":
                    calls.append(("debug_traceTransaction", [tx_hash, {}]))
        elif method == "eth_getLogs" and selected_receipt_log_signatures and not filtered_logs_probe_added:
            for signature in selected_receipt_log_signatures:
                filtered_params = filtered_log_params(signature)
                if filtered_params is not None:
                    calls.append(("eth_getLogsFiltered", filtered_params))
                    filtered_logs_probe_added = True
                    break
        elif method in {
            "eth_getTransactionByHash",
            "eth_getTransactionReceipt",
            "eth_getTransactionByBlockNumberAndIndex",
            "eth_getTransactionByBlockHashAndIndex",
            "debug_traceTransaction",
        }:
            tx_methods.append(method)
        idx += 1

    row["archiveApiChecks"] = len(calls)
    row["archiveApiFailures"] = failures
    row["archiveApiMethods"] = methods
    row["archiveApiMethodResults"] = method_results
    row["archiveApiTxMethods"] = tx_methods
    row["archiveApiStatus"] = "ok" if failures == 0 else "failed"
    return row

def parse_alerts(text):
    row = {
        "storageAlertStatus": "unknown",
        "freezerAlertStatus": "unknown",
        "freezerAlertIssues": -1,
        "freezerAlertHiddenBytes": -1,
        "stageVerifyStatus": "unknown",
        "stageVerifyIssues": -1,
        "stageVerifyDetails": [],
        "stageAlertPipelineComplete": False,
        "stageAlertPipelinePending": -1,
        "stageAlertPipelineIssues": -1,
        "stageAlertPipelineNext": "",
        "stageAlertPipelineNextStatus": "",
        "stageAlertPipelineNextTarget": -1,
        "stageAlertPipelineNextUpstream": "",
        "stageAlertPipelineNextCurrent": -1,
        "stageAlertPipelineTasks": [],
        "modeAlertStatus": "unknown",
        "modeAlertIssues": -1,
        "modeAlertDetails": [],
        "pruneMode": "unknown",
        "pruneModePersisted": False,
        "signedColdPrune": 0,
        "coldFreezerToBlock": -1,
        "derivedIndexToBlock": -1,
        "chainLookupPruneToBlock": -1,
        "tailPrunedThroughBlock": -1,
        "tailPrunedFiles": 0,
        "balanceTracePruneToBlock": -1,
        "sectionBloomPruneToSection": -1,
        "snapshotAlertStatus": "unknown",
        "snapshotAlertIssues": -1,
        "snapshotAlertDetails": [],
        "snapshotRetiredBytes": -1,
        "freezerAlertDetails": [],
    }
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped.startswith("{"):
            continue
        try:
            obj = json.loads(stripped)
        except Exception:
            continue
        if not isinstance(obj, dict):
            continue
        scalar_fields = {
            "storageAlertStatus": "status",
            "freezerAlertStatus": "freezerStatus",
            "freezerAlertIssues": "freezerIssues",
            "freezerAlertHiddenBytes": "freezerAlertHiddenBytes",
            "stageVerifyStatus": "stageStatus",
            "stageVerifyIssues": "stageIssues",
            "stageAlertPipeline": "stagePipeline",
            "modeAlertStatus": "modeStatus",
            "modeAlertIssues": "modeIssues",
            "pruneMode": "pruneMode",
            "pruneModePersisted": "pruneModePersisted",
            "signedColdPrune": "signedColdPrune",
            "coldFreezerToBlock": "coldFreezerToBlock",
            "derivedIndexToBlock": "derivedIndexToBlock",
            "chainLookupPruneToBlock": "chainLookupPruneToBlock",
            "tailPrunedThroughBlock": "tailPrunedThroughBlock",
            "tailPrunedFiles": "tailPrunedFiles",
            "balanceTracePruneToBlock": "balanceTracePruneToBlock",
            "sectionBloomPruneToSection": "sectionBloomPruneToSection",
            "snapshotAlertStatus": "snapshotStatus",
            "snapshotAlertIssues": "snapshotIssues",
            "snapshotRetiredBytes": "snapshotRetiredBytes",
        }
        for row_key, json_key in scalar_fields.items():
            if json_key in obj:
                if row_key == "stageAlertPipeline":
                    pipeline = obj.get(json_key, {})
                    if isinstance(pipeline, dict):
                        row["stageAlertPipelineComplete"] = bool(pipeline.get("complete", False))
                        row["stageAlertPipelinePending"] = stage_status_int(pipeline.get("pending", -1))
                        row["stageAlertPipelineIssues"] = stage_status_int(pipeline.get("issues", -1))
                        row["stageAlertPipelineTasks"] = []
                        for item in pipeline.get("tasks", []) or []:
                            if not isinstance(item, dict):
                                continue
                            task = {
                                "stage": str(item.get("stage", "")),
                                "upstream": str(item.get("upstream", "")),
                                "status": str(item.get("status", "")),
                                "targetValue": stage_status_int(item.get("targetValue", -1)),
                                "targetHash": str(item.get("targetHash", "")),
                                "currentValue": stage_status_int(item.get("currentValue", -1)),
                                "currentHash": str(item.get("currentHash", "")),
                            }
                            row["stageAlertPipelineTasks"].append(task)
                        if row["stageAlertPipelineTasks"]:
                            first = row["stageAlertPipelineTasks"][0]
                            row["stageAlertPipelineNext"] = first.get("stage", "")
                            row["stageAlertPipelineNextStatus"] = first.get("status", "")
                            row["stageAlertPipelineNextTarget"] = first.get("targetValue", -1)
                            row["stageAlertPipelineNextUpstream"] = first.get("upstream", "")
                            row["stageAlertPipelineNextCurrent"] = first.get("currentValue", -1)
                    continue
                row[row_key] = obj[json_key]
        detail_fields = {
            "freezerAlertDetails": "freezerAlertDetails",
            "stageVerifyDetails": "stageVerifyDetails",
            "modeAlertDetails": "modeAlertDetails",
            "snapshotAlertDetails": "snapshotAlertDetails",
        }
        for row_key, json_key in detail_fields.items():
            value = obj.get(json_key)
            row[row_key] = value if isinstance(value, list) else []
        return row
    patterns = {
        "storageAlertStatus": r"status=([^ ]+)",
        "freezerAlertStatus": r"freezerStatus=([^ ]+)",
        "freezerAlertIssues": r"freezerIssues=([0-9]+)",
        "freezerAlertHiddenBytes": r"hiddenSize=([0-9]+)",
        "stageVerifyStatus": r"stageStatus=([^ ]+)",
        "stageVerifyIssues": r"stageIssues=([0-9]+)",
        "stageAlertPipelineComplete": r"stagePipelineComplete=([^ ]+)",
        "stageAlertPipelinePending": r"stagePipelinePending=([0-9]+)",
        "stageAlertPipelineIssues": r"stagePipelineIssues=([0-9]+)",
        "stageAlertPipelineNext": r"stagePipelineNext=([^ ]+)",
        "stageAlertPipelineNextStatus": r"stagePipelineNextStatus=([^ ]+)",
        "stageAlertPipelineNextTarget": r"stagePipelineNextTarget=([0-9]+)",
        "stageAlertPipelineNextUpstream": r"stagePipelineNextUpstream=([^ ]+)",
        "stageAlertPipelineNextCurrent": r"stagePipelineNextCurrent=([0-9]+)",
        "modeAlertStatus": r"modeStatus=([^ ]+)",
        "modeAlertIssues": r"modeIssues=([0-9]+)",
        "pruneMode": r"pruneMode=([^ ]+)",
        "pruneModePersisted": r"pruneModePersisted=([^ ]+)",
        "signedColdPrune": r"signedColdPrune=([^ ]+)",
        "coldFreezerToBlock": r"coldFreezerToBlock=(-?[0-9]+)",
        "derivedIndexToBlock": r"derivedIndexToBlock=(-?[0-9]+)",
        "chainLookupPruneToBlock": r"chainLookupPruneToBlock=(-?[0-9]+)",
        "tailPrunedThroughBlock": r"tailPrunedThroughBlock=(-?[0-9]+)",
        "tailPrunedFiles": r"(?:tailPrunedFiles|prunedTailFiles)[= ]([0-9]+)",
        "balanceTracePruneToBlock": r"balanceTracePruneToBlock=(-?[0-9]+)",
        "sectionBloomPruneToSection": r"sectionBloomPruneToSection=(-?[0-9]+)",
        "snapshotAlertStatus": r"snapshotStatus=([^ ]+)",
        "snapshotAlertIssues": r"snapshotIssues=([0-9]+)",
        "snapshotRetiredBytes": r"retiredBytes=([0-9]+)",
    }
    for key, pattern in patterns.items():
        found = re.findall(pattern, text)
        if not found:
            continue
        value = found[-1]
        if (
            key.endswith("Issues")
            or key.endswith("Bytes")
            or key.endswith("Files")
            or key.endswith("Target")
            or key.endswith("Current")
            or key.endswith("ToBlock")
            or key.endswith("ThroughBlock")
            or key.endswith("ToSection")
        ):
            row[key] = int(value)
        elif key in {"pruneModePersisted", "stageAlertPipelineComplete"}:
            row[key] = str(value).lower() in {"1", "true", "yes"}
        elif key == "signedColdPrune":
            row[key] = 1 if str(value).lower() in {"1", "true", "yes"} else 0
        else:
            row[key] = value
    for line in text.splitlines():
        m = re.match(r"Storage freezer alert: severity=([^ ]+) kind=([^ ]+) detail=(.*)$", line)
        if m:
            row["freezerAlertDetails"].append({
                "severity": m.group(1),
                "kind": m.group(2),
                "detail": m.group(3),
            })
            continue
        m = re.match(r"Storage stage alert: severity=([^ ]+) kind=([^ ]+) detail=(.*)$", line)
        if m:
            row["stageVerifyDetails"].append({
                "severity": m.group(1),
                "kind": m.group(2),
                "detail": m.group(3),
            })
            continue
        m = re.match(r"Storage stage alert: severity=([^ ]+) detail=(.*)$", line)
        if m:
            row["stageVerifyDetails"].append({
                "severity": m.group(1),
                "detail": m.group(2),
            })
            continue
        m = re.match(r"Storage mode alert: severity=([^ ]+) kind=([^ ]+) detail=(.*)$", line)
        if m:
            row["modeAlertDetails"].append({
                "severity": m.group(1),
                "kind": m.group(2),
                "detail": m.group(3),
            })
            continue
        m = re.match(r"Storage snapshot alert: severity=([^ ]+) kind=([^ ]+) detail=(.*)$", line)
        if m:
            row["snapshotAlertDetails"].append({
                "severity": m.group(1),
                "kind": m.group(2),
                "detail": m.group(3),
            })
    return row

def finalize_stage_status(row):
    stage_fields = {
        "SyncInventory": "stageSyncInventory",
        "SyncBodies": "stageSyncBodies",
        "SyncBodiesReady": "stageSyncBodiesReady",
        "SyncImport": "stageSyncImport",
        "SyncExecution": "stageSyncExecution",
        "SyncCommitment": "stageSyncCommitment",
        "SyncFinish": "stageSyncFinish",
        "Finish": "stageCanonicalFinish",
        "ChainFreezer": "stageChainFreezer",
        "SnapshotEventLogBuild": "stageSnapshotEventLogBuild",
    }
    for stage, field in stage_fields.items():
        entry = row["stageProgress"].get(stage)
        if entry and entry.get("present"):
            row[field] = int(entry.get("value", -1))
    row["stageSyncInventoryBodiesGapBlocks"] = lag(row["stageSyncInventory"], row["stageSyncBodies"])
    row["stageSyncBodiesReadyGapBlocks"] = lag(row["stageSyncBodies"], row["stageSyncBodiesReady"])
    row["stageSyncImportExecutionLagBlocks"] = lag(row["stageSyncImport"], row["stageSyncExecution"])
    row["stageSyncExecutionCommitmentLagBlocks"] = lag(row["stageSyncExecution"], row["stageSyncCommitment"])
    row["stageSyncCommitmentFinishLagBlocks"] = lag(row["stageSyncCommitment"], row["stageSyncFinish"])
    return row

def stage_status_int(value, default=-1):
    try:
        return int(value)
    except Exception:
        return default

def stage_status_bool(value):
    return str(value).lower() in {"1", "true", "yes"}

def parse_stage_status_json(text, row):
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped.startswith("{"):
            continue
        try:
            obj = json.loads(stripped)
        except Exception:
            continue
        if not isinstance(obj, dict) or not isinstance(obj.get("stages"), list):
            continue
        stages = obj.get("stages", [])
        stage_count = len(stages) if isinstance(stages, list) else -1
        row["stageKnown"] = stage_status_int(obj.get("known", stage_count))
        row["stageRows"] = stage_status_int(obj.get("rows", stage_count))
        pipeline = obj.get("pipeline", {})
        if isinstance(pipeline, dict):
            row["stagePipelineComplete"] = bool(pipeline.get("complete", False))
            row["stagePipelinePending"] = stage_status_int(pipeline.get("pending", -1))
            row["stagePipelineIssues"] = stage_status_int(pipeline.get("issues", -1))
            row["stagePipelineTasks"] = []
            for item in pipeline.get("tasks", []) or []:
                if not isinstance(item, dict):
                    continue
                task = {
                    "stage": str(item.get("stage", "")),
                    "upstream": str(item.get("upstream", "")),
                    "status": str(item.get("status", "")),
                    "targetValue": stage_status_int(item.get("targetValue", -1)),
                    "targetHash": str(item.get("targetHash", "")),
                    "currentValue": stage_status_int(item.get("currentValue", -1)),
                    "currentHash": str(item.get("currentHash", "")),
                }
                row["stagePipelineTasks"].append(task)
            if row["stagePipelineTasks"]:
                first = row["stagePipelineTasks"][0]
                row["stagePipelineNext"] = first.get("stage", "")
                row["stagePipelineNextStatus"] = first.get("status", "")
                row["stagePipelineNextTarget"] = first.get("targetValue", -1)
                row["stagePipelineNextUpstream"] = first.get("upstream", "")
                row["stagePipelineNextCurrent"] = first.get("currentValue", -1)
        for item in obj.get("stages", []):
            if not isinstance(item, dict):
                continue
            name = str(item.get("name", item.get("stage", "")))
            if not name:
                continue
            present = bool(item.get("present", False))
            value = -1
            if present:
                try:
                    value = int(item.get("value", item.get("blockNum", -1)))
                except Exception:
                    value = -1
            verified = str(item.get("verified", ""))
            entry = {
                "group": str(item.get("group", "")),
                "present": present,
                "value": value,
                "hash": str(item.get("hash", item.get("blockHash", ""))),
                "verified": verified,
                "canonicalHash": str(item.get("canonicalHash", "")),
                "stagedBlock": "",
                "stagedHash": "",
            }
            if not present:
                entry["status"] = str(item.get("status", "missing"))
            for detail in item.get("details", []) or []:
                if not isinstance(detail, str) or "=" not in detail:
                    continue
                key, value_text = detail.split("=", 1)
                if key == "stagedBlock":
                    entry["stagedBlock"] = value_text
                elif key == "stagedHash":
                    entry["stagedHash"] = value_text
            row["stageProgress"][name] = entry
            if verified == "mismatch":
                row["stageMismatchRows"] += 1
            elif verified == "unbound":
                row["stageUnboundRows"] += 1
            elif verified == "missing-canonical":
                row["stageMissingCanonicalRows"] += 1
            elif verified.startswith("staged-"):
                detail = {
                    "stage": name,
                    "value": value,
                    "verified": verified,
                }
                if entry.get("stagedBlock"):
                    try:
                        detail["stagedBlock"] = int(entry["stagedBlock"])
                    except Exception:
                        detail["stagedBlock"] = entry["stagedBlock"]
                if entry.get("stagedHash"):
                    detail["stagedHash"] = entry["stagedHash"]
                row["stageStagedBodyIssueRows"] += 1
                row["stageStagedBodyIssueDetails"].append(detail)
        for item in obj.get("issueDetails", []) or []:
            if not isinstance(item, dict):
                continue
            detail = {}
            for key in ("severity", "kind", "detail", "stage", "verified", "downstream", "upstream"):
                if key in item:
                    detail[key] = str(item.get(key, ""))
            for key in ("value", "downstreamValue", "upstreamValue"):
                if key in item:
                    try:
                        detail[key] = int(item.get(key, -1))
                    except Exception:
                        detail[key] = item.get(key)
            for key in ("missingUpstream", "hashMismatch"):
                if key in item:
                    detail[key] = bool(item.get(key))
            if not detail:
                continue
            kind = str(detail.get("kind", ""))
            row["stageIssueRows"] += 1
            row["stageIssueDetails"].append(detail)
            if kind in {"stage-order", "sync-stage-order"}:
                row["stageOrderIssueRows"] += 1
                row["stageOrderIssueDetails"].append(detail)
                if kind == "sync-stage-order":
                    row["stageSyncOrderIssueRows"] += 1
                else:
                    row["stageStorageOrderIssueRows"] += 1
        if row["stageIssueRows"] == 0:
            for issue in obj.get("issues", []) or []:
                if not isinstance(issue, str):
                    continue
                row["stageIssueRows"] += 1
                row["stageIssueDetails"].append({
                    "severity": "critical",
                    "kind": "stage-status",
                    "detail": issue,
                })
        return True
    return False

def parse_stage_status(path, rpc_enabled, endpoint):
    row = {
        "stageStatusFile": path,
        "stageStatusSource": "skipped",
        "stageStatusFileStatus": "skipped" if not path else "missing",
        "stageKnown": -1,
        "stageRows": -1,
        "stagePipelineComplete": False,
        "stagePipelinePending": -1,
        "stagePipelineIssues": -1,
        "stagePipelineNext": "",
        "stagePipelineNextStatus": "",
        "stagePipelineNextTarget": -1,
        "stagePipelineNextUpstream": "",
        "stagePipelineNextCurrent": -1,
        "stagePipelineTasks": [],
        "stageProgress": {},
        "stageMismatchRows": 0,
        "stageUnboundRows": 0,
        "stageMissingCanonicalRows": 0,
        "stageStagedBodyIssueRows": 0,
        "stageStagedBodyIssueDetails": [],
        "stageIssueRows": 0,
        "stageIssueDetails": [],
        "stageOrderIssueRows": 0,
        "stageSyncOrderIssueRows": 0,
        "stageStorageOrderIssueRows": 0,
        "stageOrderIssueDetails": [],
        "stageSyncInventory": -1,
        "stageSyncBodies": -1,
        "stageSyncBodiesReady": -1,
        "stageSyncImport": -1,
        "stageSyncExecution": -1,
        "stageSyncCommitment": -1,
        "stageSyncFinish": -1,
        "stageCanonicalFinish": -1,
        "stageChainFreezer": -1,
        "stageSnapshotEventLogBuild": -1,
        "stageSyncBodiesReadyGapBlocks": -1,
        "stageSyncImportExecutionLagBlocks": -1,
        "stageSyncExecutionCommitmentLagBlocks": -1,
        "stageSyncCommitmentFinishLagBlocks": -1,
    }
    if str(rpc_enabled) == "1":
        row["stageStatusFile"] = "jsonrpc:" + endpoint
        row["stageStatusSource"] = "rpc"
        row["stageStatusFileStatus"] = "rpc-error"
        result, ok = jsonrpc_call(endpoint, "gtron_stageStatus", [], 1)
        if not ok:
            return row
        row["stageStatusFileStatus"] = "ok"
        if parse_stage_status_json(json.dumps(result, separators=(",", ":")), row):
            return finalize_stage_status(row)
        row["stageStatusFileStatus"] = "rpc-invalid"
        return row
    if not path:
        return row
    row["stageStatusSource"] = "file"
    try:
        text = Path(path).read_text(encoding="utf-8", errors="replace")
    except Exception:
        return row
    row["stageStatusFileStatus"] = "ok"
    if parse_stage_status_json(text, row):
        return finalize_stage_status(row)
    for line in text.splitlines():
        if line.startswith("Stage status:"):
            known = re.findall(r"known=([0-9]+)", line)
            rows = re.findall(r"rows=([0-9]+)", line)
            if known:
                row["stageKnown"] = int(known[-1])
            if rows:
                row["stageRows"] = int(rows[-1])
            continue
        if line.startswith("Stage pipeline:"):
            fields = {}
            for token in line.split()[2:]:
                if "=" not in token:
                    continue
                key, value = token.split("=", 1)
                fields[key] = value
            if "complete" in fields:
                row["stagePipelineComplete"] = stage_status_bool(fields["complete"])
            if "pending" in fields:
                row["stagePipelinePending"] = stage_status_int(fields["pending"])
            if "issues" in fields:
                row["stagePipelineIssues"] = stage_status_int(fields["issues"])
            continue
        if line.startswith("Stage pipeline task:"):
            fields = {}
            for token in line.split()[3:]:
                if "=" not in token:
                    continue
                key, value = token.split("=", 1)
                fields[key] = value
            task = {
                "stage": fields.get("stage", ""),
                "upstream": fields.get("upstream", ""),
                "status": fields.get("status", ""),
                "targetValue": stage_status_int(fields.get("target", "-1")),
                "targetHash": fields.get("targetHash", ""),
                "currentValue": stage_status_int(fields.get("current", "-1")),
                "currentHash": fields.get("currentHash", ""),
            }
            row["stagePipelineTasks"].append(task)
            if not row["stagePipelineNext"]:
                row["stagePipelineNext"] = task["stage"]
                row["stagePipelineNextStatus"] = task["status"]
                row["stagePipelineNextTarget"] = task["targetValue"]
                row["stagePipelineNextUpstream"] = task["upstream"]
                row["stagePipelineNextCurrent"] = task["currentValue"]
            continue
        if not line.startswith("Stage progress:"):
            continue
        fields = {}
        for token in line.split()[2:]:
            if "=" not in token:
                continue
            key, value = token.split("=", 1)
            fields[key] = value
        name = fields.get("name")
        if not name:
            continue
        present = fields.get("status") != "missing"
        value = -1
        if present:
            try:
                value = int(fields.get("value", "-1"))
            except Exception:
                value = -1
        verified = fields.get("verified", "")
        entry = {
            "group": fields.get("group", ""),
            "present": present,
            "value": value,
            "hash": fields.get("hash", ""),
            "verified": verified,
            "canonicalHash": fields.get("canonicalHash", ""),
            "stagedBlock": fields.get("stagedBlock", ""),
            "stagedHash": fields.get("stagedHash", ""),
        }
        if not present:
            entry["status"] = fields.get("status", "missing")
        row["stageProgress"][name] = entry
        if verified == "mismatch":
            row["stageMismatchRows"] += 1
        elif verified == "unbound":
            row["stageUnboundRows"] += 1
        elif verified == "missing-canonical":
            row["stageMissingCanonicalRows"] += 1
        elif verified.startswith("staged-"):
            detail = {
                "stage": name,
                "value": value,
                "verified": verified,
            }
            if fields.get("stagedBlock", ""):
                try:
                    detail["stagedBlock"] = int(fields.get("stagedBlock", "-1"))
                except Exception:
                    detail["stagedBlock"] = fields.get("stagedBlock", "")
            if fields.get("stagedHash", ""):
                detail["stagedHash"] = fields.get("stagedHash", "")
            row["stageStagedBodyIssueRows"] += 1
            row["stageStagedBodyIssueDetails"].append(detail)

    return finalize_stage_status(row)

def freezer_table_key(name):
    normalized = str(name).replace("-", "_").lower()
    if normalized == "bodies":
        return "Bodies"
    if normalized in {"tx_infos", "txinfos"}:
        return "TxInfos"
    if normalized in {"state_roots", "stateroots"}:
        return "StateRoots"
    return "".join(part[:1].upper() + part[1:] for part in normalized.split("_") if part)

def parse_freezer_status(rpc_enabled, endpoint):
    row = {
        "freezerRpcStatus": "skipped",
        "freezerRpcEndpoint": endpoint,
        "freezerRpcAvailable": False,
        "freezerRpcHasFrozen": False,
        "freezerRpcFrozenMin": -1,
        "freezerRpcFrozenMax": -1,
        "freezerRpcTableCounts": {},
        "freezerRpcTableSizesBytes": {},
        "freezerRpcBodiesCount": -1,
        "freezerRpcTxInfosCount": -1,
        "freezerRpcStateRootsCount": -1,
        "freezerRpcBodiesSizeBytes": -1,
        "freezerRpcTxInfosSizeBytes": -1,
        "freezerRpcStateRootsSizeBytes": -1,
        "freezerRpcStageBlock": -1,
        "freezerRpcStageHashBound": False,
        "freezerRpcStageHash": "",
        "freezerRpcPhysicalHead": -1,
        "freezerRpcPhysicalTail": -1,
        "freezerRpcPhysicalReadOnly": False,
        "freezerRpcPhysicalRepairApplied": False,
        "freezerRpcPhysicalRepairTargetHead": -1,
        "freezerRpcPhysicalRepairTargetTail": -1,
        "freezerRpcPhysicalTableCount": 0,
        "freezerRpcPhysicalVisibleSizeBytes": 0,
        "freezerRpcPhysicalHiddenSizeBytes": 0,
        "freezerRpcPhysicalTables": [],
    }
    if str(rpc_enabled) != "1":
        return row
    row["freezerRpcStatus"] = "rpc-error"
    result, ok = jsonrpc_call(endpoint, "gtron_freezerStatus", [], 1)
    if not ok:
        return row
    if not isinstance(result, dict):
        row["freezerRpcStatus"] = "rpc-invalid"
        return row
    row["freezerRpcStatus"] = "ok"
    row["freezerRpcAvailable"] = bool(result.get("available", False))
    row["freezerRpcHasFrozen"] = bool(result.get("hasFrozen", False))
    row["freezerRpcFrozenMin"] = stage_status_int(result.get("frozenMin", -1))
    row["freezerRpcFrozenMax"] = stage_status_int(result.get("frozenMax", -1))

    table_counts = result.get("tableCounts", {})
    if isinstance(table_counts, dict):
        for name, value in table_counts.items():
            count = stage_status_int(value)
            row["freezerRpcTableCounts"][str(name)] = count
            key = freezer_table_key(name)
            if key:
                row[f"freezerRpc{key}Count"] = count

    table_sizes = result.get("tableSizesBytes", {})
    if isinstance(table_sizes, dict):
        for name, value in table_sizes.items():
            size = stage_status_int(value)
            row["freezerRpcTableSizesBytes"][str(name)] = size
            key = freezer_table_key(name)
            if key:
                row[f"freezerRpc{key}SizeBytes"] = size

    stage = result.get("stage", {})
    if isinstance(stage, dict):
        row["freezerRpcStageBlock"] = stage_status_int(stage.get("blockNum", -1))
        row["freezerRpcStageHashBound"] = bool(stage.get("hashBound", False))
        row["freezerRpcStageHash"] = str(stage.get("blockHash", ""))

    physical = result.get("physical", {})
    if isinstance(physical, dict):
        row["freezerRpcPhysicalHead"] = stage_status_int(physical.get("head", -1))
        row["freezerRpcPhysicalTail"] = stage_status_int(physical.get("tail", -1))
        row["freezerRpcPhysicalReadOnly"] = bool(physical.get("readOnly", False))
        row["freezerRpcPhysicalRepairApplied"] = bool(physical.get("repairApplied", False))
        row["freezerRpcPhysicalRepairTargetHead"] = stage_status_int(physical.get("repairTargetHead", -1))
        row["freezerRpcPhysicalRepairTargetTail"] = stage_status_int(physical.get("repairTargetTail", -1))
        for item in physical.get("tables", []) or []:
            if not isinstance(item, dict):
                continue
            table = {
                "name": str(item.get("name", "")),
                "head": stage_status_int(item.get("head", -1)),
                "physicalTail": stage_status_int(item.get("physicalTail", -1)),
                "hiddenTail": stage_status_int(item.get("hiddenTail", -1)),
                "visibleSize": stage_status_int(item.get("visibleSize", 0), 0),
                "hiddenSize": stage_status_int(item.get("hiddenSize", 0), 0),
                "prunable": bool(item.get("prunable", False)),
                "noSnappy": bool(item.get("noSnappy", False)),
            }
            row["freezerRpcPhysicalTables"].append(table)
            row["freezerRpcPhysicalVisibleSizeBytes"] += table["visibleSize"]
            row["freezerRpcPhysicalHiddenSizeBytes"] += table["hiddenSize"]
        row["freezerRpcPhysicalTableCount"] = len(row["freezerRpcPhysicalTables"])

    return row

def parse_log_value(value):
    text = str(value).strip().strip('"')
    if text == "":
        return text
    lower = text.lower()
    if lower == "true":
        return True
    if lower == "false":
        return False
    try:
        if re.fullmatch(r"-?[0-9]+", text):
            return int(text)
        if re.fullmatch(r"-?[0-9]+\.[0-9]+", text):
            return float(text)
    except Exception:
        pass
    return text

def parse_logfmt_fields(line):
    fields = {}
    for match in re.finditer(r'([A-Za-z0-9_./-]+)=("([^"\\]|\\.)*"|[^ ]+)', line):
        key = match.group(1)
        raw = match.group(2)
        fields[key] = parse_log_value(raw)
    return fields

def imported_segment_fields_from_line(line):
    text = line.strip()
    if not text:
        return None
    try:
        obj = json.loads(text)
        if isinstance(obj, dict):
            msg = obj.get("msg") or obj.get("message") or ""
            if msg in ("Imported chain segment", "Sync import progress"):
                return obj
            if msg == "Imported blocks":
                # Live-tip handler also emits msg="Imported blocks" under module="core/chain";
                # only bulk SyncService records belong in sync-segment telemetry.
                if obj.get("module") == "net/sync":
                    return obj
            return None
    except Exception:
        pass
    if "Imported chain segment details" in text or "Sync import diagnostics" in text:
        return None
    if "Imported chain segment" in text or "Sync import progress" in text:
        fields = parse_logfmt_fields(text)
        return fields if fields else {}
    if "Imported blocks" in text and ("module=net/sync" in text or "[sync]" in text):
        fields = parse_logfmt_fields(text)
        return fields if fields else {}
    return None

def imported_segment_detail_fields_from_line(line):
    text = line.strip()
    if not text:
        return None
    try:
        obj = json.loads(text)
        if isinstance(obj, dict):
            msg = obj.get("msg") or obj.get("message") or ""
            if msg in ("Imported chain segment details", "Sync import diagnostics"):
                return obj
            return None
    except Exception:
        pass
    if "Imported chain segment details" not in text and "Sync import diagnostics" not in text:
        return None
    fields = parse_logfmt_fields(text)
    return fields if fields else {}

def sync_progress_fields_from_line(line):
    text = line.strip()
    if not text:
        return None
    try:
        obj = json.loads(text)
        if isinstance(obj, dict):
            msg = obj.get("msg") or obj.get("message") or ""
            if msg in ("Sync progress", "Sync window summary"):
                out = dict(obj)
                if msg == "Sync window summary" and "blocks" in out and "windowBlocks" not in out:
                    out["windowBlocks"] = out.pop("blocks")
                return out
            return None
    except Exception:
        pass
    is_summary = "Sync window summary" in text
    if "Sync progress" not in text and not is_summary:
        return None
    fields = parse_logfmt_fields(text)
    if fields and is_summary and "blocks" in fields and "windowBlocks" not in fields:
        fields["windowBlocks"] = fields.pop("blocks")
    return fields if fields else {}

def startup_repair_fields_from_line(line):
    text = line.strip()
    if not text:
        return None
    try:
        obj = json.loads(text)
        if isinstance(obj, dict):
            msg = obj.get("msg") or obj.get("message") or ""
            if msg == "Sync startup repair summary":
                return obj
            return None
    except Exception:
        pass
    if "Sync startup repair summary" not in text:
        return None
    fields = parse_logfmt_fields(text)
    return fields if fields else {}

def parse_sync_log(path):
    row = {
        "syncLogFile": path,
        "syncLogStatus": "skipped" if not path else "missing",
        "syncLogImportedSegments": 0,
        "syncLogProgressReports": 0,
        "syncLogProgressWindows": {},
        "syncLogProgressFrom": "",
        "syncLogProgressTo": "",
        "syncLogProgressCoverage": -1.0,
        "syncLogProgressBlocks": -1.0,
        "syncLogSegmentBlocks": -1,
        "syncLogSegmentTxs": -1,
        "syncLogSegmentHead": -1,
        "syncLogSegmentTarget": -1,
        "syncLogSegmentProgress": -1.0,
        "syncLogSegmentRemain": -1,
        "syncLogSegmentElapsed": "",
        "syncLogSegmentExecElapsed": "",
        "syncLogSegmentApplyElapsed": "",
        "syncLogBlocksPerSecond": -1.0,
        "syncLogTxsPerSecond": -1.0,
        "syncLogSpeedWindow": "",
        "syncLogAverageBlocksPerSecond": -1.0,
        "syncLogMinimumBlocksPerSecond": -1.0,
        "syncLogMaximumBlocksPerSecond": -1.0,
        "syncLogPeers": -1,
        "syncLogActivePeers": -1,
        "syncLogInflight": -1,
        "syncLogBuffered": -1,
        "syncLogRequested": -1,
        "syncLogRetries": -1,
        "syncLogSlowPhase": "",
        "syncLogSlowElapsed": "",
        "syncLogSlowStateCommitPhase": "",
        "syncLogSlowStateCommitElapsed": "",
        "syncLogStateMutTop": "",
        "syncLogStateMutKVTop": "",
        "syncLogTxTop": "",
        "syncLogPeer": "",
        "syncLogStageComplete": False,
        "syncLogStageCompleted": -1,
        "syncLogStageScheduled": -1,
        "syncLogStageIncomplete": -1,
        "syncLogStageCompletionRatio": -1.0,
        "syncLogStageTasksPerBlock": -1.0,
        "syncLogStageCompletedPerBlock": -1.0,
        "syncLogStageNext": "",
        "syncLogStageNextBlock": -1,
        "syncLogStageNextCanonical": "",
        "syncLogStageNextSync": "",
        "syncLogStageBlockedStatus": "",
        "syncLogPhaseCursorComplete": False,
        "syncLogPhaseCursorCompletedPhases": -1,
        "syncLogPhaseCursorScheduledPhases": -1,
        "syncLogPhaseCursorIncompletePhases": -1,
        "syncLogPhaseCursorCompletionRatio": -1.0,
        "syncLogPhaseCursorCompletedTasks": -1,
        "syncLogPhaseCursorScheduledTasks": -1,
        "syncLogPhaseCursorTaskCompletionRatio": -1.0,
        "syncLogPhaseCursorCurrent": "",
        "syncLogPhaseCursorCurrentCanonical": "",
        "syncLogPhaseCursorCurrentSync": "",
        "syncLogPhaseCursorCurrentTaskIndex": -1,
        "syncLogPhaseCursorCurrentTaskCount": -1,
        "syncLogPhaseCursorCurrentTaskRemaining": -1,
        "syncLogPhaseCursorCurrentFromBlock": -1,
        "syncLogPhaseCursorCurrentToBlock": -1,
        "syncLogPhaseCursorNextBlock": -1,
        "syncLogPhaseCursorNextPhase": "",
        "syncLogPhaseCursorNextCanonical": "",
        "syncLogPhaseCursorNextSync": "",
        "syncLogPhaseCursorBlockedStatus": "",
        "syncLogPhaseProgressCompletedPhases": -1,
        "syncLogPhaseProgressScheduledPhases": -1,
        "syncLogPhaseProgressIncompletePhases": -1,
        "syncLogPhaseProgressCompletionRatio": -1.0,
        "syncLogPhaseProgressBlockedPhase": "",
        "syncLogPhaseProgressNextBlock": -1,
        "syncLogPhaseProgressBlockedStatus": "",
        "syncLogPhaseProgressBodiesBlock": -1,
        "syncLogPhaseProgressExecutionBlock": -1,
        "syncLogPhaseProgressCommitmentBlock": -1,
        "syncLogPhaseProgressFinishBlock": -1,
        "syncLogPhaseProgressBodiesHeadLagBlocks": -1,
        "syncLogPhaseProgressExecutionHeadLagBlocks": -1,
        "syncLogPhaseProgressCommitmentHeadLagBlocks": -1,
        "syncLogPhaseProgressFinishHeadLagBlocks": -1,
        "syncLogPhaseProgressBodiesCompletedTasks": -1,
        "syncLogPhaseProgressExecutionCompletedTasks": -1,
        "syncLogPhaseProgressCommitmentCompletedTasks": -1,
        "syncLogPhaseProgressFinishCompletedTasks": -1,
        "syncLogExecPlanBlocks": -1,
        "syncLogExecPlanStages": -1,
        "syncLogExecPlanBodyStages": -1,
        "syncLogExecPlanPostBodyStages": -1,
        "syncLogExecPlanExecutionStages": -1,
        "syncLogExecPlanCommitmentStages": -1,
        "syncLogExecPlanFinishStages": -1,
        "syncLogExecPlanFirst": -1,
        "syncLogExecPlanLast": -1,
        "syncLogExecPlanStagesPerBlock": -1.0,
        "syncLogExecPlanPostBodyStagesPerBlock": -1.0,
        "syncLogAppliedPlanBlocks": -1,
        "syncLogAppliedPlanStages": -1,
        "syncLogAppliedPlanBodyStages": -1,
        "syncLogAppliedPlanPostBodyStages": -1,
        "syncLogAppliedPlanExecutionStages": -1,
        "syncLogAppliedPlanCommitmentStages": -1,
        "syncLogAppliedPlanFinishStages": -1,
        "syncLogAppliedPlanFirst": -1,
        "syncLogAppliedPlanLast": -1,
        "syncLogAppliedPlanStagesPerBlock": -1.0,
        "syncLogAppliedPlanPostBodyStagesPerBlock": -1.0,
        "syncStartupRepairStatus": "skipped" if not path else "missing",
        "syncStartupRepairSummaries": 0,
        "syncStartupRepairComplete": False,
        "syncStartupRepairKept": -1,
        "syncStartupRepairMissing": -1,
        "syncStartupRepairDeleted": -1,
        "syncStartupRepairHasBlocked": False,
        "syncStartupRepairFirstBlocked": "",
        "syncStartupRepairInterrupted": False,
        "syncStartupRepairErrorStage": "",
        "syncStartupRepairRows": -1,
        "syncStartupHeadCompletionChecked": False,
        "syncStartupHeadCompletionHasPrefix": False,
        "syncStartupHeadCompletionLastStage": "",
        "syncStartupHeadCompletionLastBlock": -1,
        "syncStartupHeadCompletionFillStages": -1,
        "syncStartupHeadCompletionWritten": -1,
        "syncStartupHeadCompletionComplete": False,
        "syncStartupHeadCompletionErrorStage": "",
        "syncStartupPipelineOrderChecked": False,
        "syncStartupPipelineOrderIssues": -1,
        "syncStartupPipelineOrderFirstIssue": "",
        "syncStartupPipelineOrderReadErrors": -1,
        "syncStartupPipelineOrderFirstReadErrorStage": "",
        "syncStartupPipelineOrderRepairChecked": False,
        "syncStartupPipelineOrderRepairComplete": False,
        "syncStartupPipelineOrderRepairDeleted": -1,
        "syncStartupPipelineOrderRepairUpdated": -1,
        "syncStartupPipelineOrderRepairInterrupted": False,
        "syncStartupPipelineOrderRepairErrorStage": "",
        "syncStartupPipelineOrderRepairRows": -1,
        "syncStartupPipelineCursorChecked": False,
        "syncStartupPipelineCursorComplete": False,
        "syncStartupPipelineCursorRows": -1,
        "syncStartupPipelineCursorHasLast": False,
        "syncStartupPipelineCursorLastStage": "",
        "syncStartupPipelineCursorLastBlock": -1,
        "syncStartupPipelineCursorLastHasHash": False,
        "syncStartupPipelineCursorHasNext": False,
        "syncStartupPipelineCursorNextStage": "",
        "syncStartupPipelineCursorBlocked": False,
        "syncStartupPipelineCursorInterrupted": False,
        "syncStartupPipelineCursorErrorStage": "",
        "syncStartupStagedRestored": -1,
        "syncStartupStagedTargetHead": -1,
        "syncStartupStagedNextExpected": -1,
        "syncStartupStagedNeedPruneTail": False,
        "syncStartupStagedPruneFrom": -1,
        "syncStartupStagedHaveLastRestored": False,
        "syncStartupStagedLastRestored": -1,
    }
    if not path:
        return row
    try:
        lines = Path(path).read_text(encoding="utf-8", errors="replace").splitlines()
    except Exception:
        return row
    latest = None
    count = 0
    latest_progress = None
    latest_progress_by_window = {}
    progress_count = 0
    latest_startup = None
    startup_count = 0
    for line in lines:
        fields = imported_segment_fields_from_line(line)
        if fields is not None:
            count += 1
            latest = fields
        detail_fields = imported_segment_detail_fields_from_line(line)
        if detail_fields is not None and latest is not None:
            latest.update(detail_fields)
        progress_fields = sync_progress_fields_from_line(line)
        if progress_fields is not None:
            progress_count += 1
            latest_progress = progress_fields
            progress_window = str(progress_fields.get("window", ""))
            if progress_window:
                latest_progress_by_window[progress_window] = progress_fields
        startup_fields = startup_repair_fields_from_line(line)
        if startup_fields is not None:
            startup_count += 1
            latest_startup = startup_fields
    row["syncLogImportedSegments"] = count
    row["syncLogProgressReports"] = progress_count
    row["syncLogProgressWindows"] = latest_progress_by_window
    # Keep the flattened compatibility fields focused on the most recent 5m
    # operational view. Longer windows remain available in the window map.
    latest_progress = latest_progress_by_window.get("5m", latest_progress)
    row["syncStartupRepairSummaries"] = startup_count
    if latest_startup is not None:
        row["syncStartupRepairStatus"] = "ok"
        startup_mappings = {
            "syncStartupRepairComplete": "syncStartupRepairComplete",
            "syncStartupRepairKept": "syncStartupRepairKept",
            "syncStartupRepairMissing": "syncStartupRepairMissing",
            "syncStartupRepairDeleted": "syncStartupRepairDeleted",
            "syncStartupRepairHasBlocked": "syncStartupRepairHasBlocked",
            "syncStartupRepairFirstBlocked": "syncStartupRepairFirstBlocked",
            "syncStartupRepairInterrupted": "syncStartupRepairInterrupted",
            "syncStartupRepairErrorStage": "syncStartupRepairErrorStage",
            "syncStartupRepairRows": "syncStartupRepairRows",
            "syncStartupHeadCompletionChecked": "syncStartupHeadCompletionChecked",
            "syncStartupHeadCompletionHasPrefix": "syncStartupHeadCompletionHasPrefix",
            "syncStartupHeadCompletionLastStage": "syncStartupHeadCompletionLastStage",
            "syncStartupHeadCompletionLastBlock": "syncStartupHeadCompletionLastBlock",
            "syncStartupHeadCompletionFillStages": "syncStartupHeadCompletionFillStages",
            "syncStartupHeadCompletionWritten": "syncStartupHeadCompletionWritten",
            "syncStartupHeadCompletionComplete": "syncStartupHeadCompletionComplete",
            "syncStartupHeadCompletionErrorStage": "syncStartupHeadCompletionErrorStage",
            "syncStartupPipelineOrderChecked": "syncStartupPipelineOrderChecked",
            "syncStartupPipelineOrderIssues": "syncStartupPipelineOrderIssues",
            "syncStartupPipelineOrderFirstIssue": "syncStartupPipelineOrderFirstIssue",
            "syncStartupPipelineOrderReadErrors": "syncStartupPipelineOrderReadErrors",
            "syncStartupPipelineOrderFirstReadErrorStage": "syncStartupPipelineOrderFirstReadErrorStage",
            "syncStartupPipelineOrderRepairChecked": "syncStartupPipelineOrderRepairChecked",
            "syncStartupPipelineOrderRepairComplete": "syncStartupPipelineOrderRepairComplete",
            "syncStartupPipelineOrderRepairDeleted": "syncStartupPipelineOrderRepairDeleted",
            "syncStartupPipelineOrderRepairUpdated": "syncStartupPipelineOrderRepairUpdated",
            "syncStartupPipelineOrderRepairInterrupted": "syncStartupPipelineOrderRepairInterrupted",
            "syncStartupPipelineOrderRepairErrorStage": "syncStartupPipelineOrderRepairErrorStage",
            "syncStartupPipelineOrderRepairRows": "syncStartupPipelineOrderRepairRows",
            "syncStartupPipelineCursorChecked": "syncStartupPipelineCursorChecked",
            "syncStartupPipelineCursorComplete": "syncStartupPipelineCursorComplete",
            "syncStartupPipelineCursorRows": "syncStartupPipelineCursorRows",
            "syncStartupPipelineCursorHasLast": "syncStartupPipelineCursorHasLast",
            "syncStartupPipelineCursorLastStage": "syncStartupPipelineCursorLastStage",
            "syncStartupPipelineCursorLastBlock": "syncStartupPipelineCursorLastBlock",
            "syncStartupPipelineCursorLastHasHash": "syncStartupPipelineCursorLastHasHash",
            "syncStartupPipelineCursorHasNext": "syncStartupPipelineCursorHasNext",
            "syncStartupPipelineCursorNextStage": "syncStartupPipelineCursorNextStage",
            "syncStartupPipelineCursorBlocked": "syncStartupPipelineCursorBlocked",
            "syncStartupPipelineCursorInterrupted": "syncStartupPipelineCursorInterrupted",
            "syncStartupPipelineCursorErrorStage": "syncStartupPipelineCursorErrorStage",
            "syncStartupStagedRestored": "syncStartupStagedRestored",
            "syncStartupStagedTargetHead": "syncStartupStagedTargetHead",
            "syncStartupStagedNextExpected": "syncStartupStagedNextExpected",
            "syncStartupStagedNeedPruneTail": "syncStartupStagedNeedPruneTail",
            "syncStartupStagedPruneFrom": "syncStartupStagedPruneFrom",
            "syncStartupStagedHaveLastRestored": "syncStartupStagedHaveLastRestored",
            "syncStartupStagedLastRestored": "syncStartupStagedLastRestored",
        }
        for source, dest in startup_mappings.items():
            if source in latest_startup:
                row[dest] = parse_log_value(latest_startup[source])
    elif row["syncStartupRepairStatus"] != "skipped":
        row["syncStartupRepairStatus"] = "no-summary"
    if latest is None:
        row["syncLogStatus"] = "no-segment"
        return row
    row["syncLogStatus"] = "ok"
    combined = dict(latest)
    if latest_progress is not None:
        combined.update(latest_progress)
    # Imported chain segment is emitted every few seconds, while Sync progress
    # can be five minutes old. Preserve the real-time applied height.
    if "head" in latest:
        combined["head"] = latest["head"]
    # Refactored "Imported blocks" logs active peers in "peers" and total in "peersTotal".
    if "peersTotal" in combined:
        if "peers" in combined and "activePeers" not in combined:
            combined["activePeers"] = combined["peers"]
        combined["peers"] = combined["peersTotal"]
    mappings = {
        "blocks": "syncLogSegmentBlocks",
        "txs": "syncLogSegmentTxs",
        "head": "syncLogSegmentHead",
        "target": "syncLogSegmentTarget",
        "progress": "syncLogSegmentProgress",
        "remain": "syncLogSegmentRemain",
        "elapsed": "syncLogSegmentElapsed",
        "execElapsed": "syncLogSegmentExecElapsed",
        "applyElapsed": "syncLogSegmentApplyElapsed",
        "blocks/s": "syncLogBlocksPerSecond",
        "blk/s": "syncLogBlocksPerSecond",
        "txs/s": "syncLogTxsPerSecond",
        "tx/s": "syncLogTxsPerSecond",
        "speedWindow": "syncLogSpeedWindow",
        "window": "syncLogSpeedWindow",
        "from": "syncLogProgressFrom",
        "to": "syncLogProgressTo",
        "coverage": "syncLogProgressCoverage",
        "windowBlocks": "syncLogProgressBlocks",
        "avgBlocks/s": "syncLogAverageBlocksPerSecond",
        "avg": "syncLogAverageBlocksPerSecond",
        "minBlocks/s": "syncLogMinimumBlocksPerSecond",
        "min": "syncLogMinimumBlocksPerSecond",
        "maxBlocks/s": "syncLogMaximumBlocksPerSecond",
        "max": "syncLogMaximumBlocksPerSecond",
        "peers": "syncLogPeers",
        "activePeers": "syncLogActivePeers",
        "inflight": "syncLogInflight",
        "buffered": "syncLogBuffered",
        "buf": "syncLogBuffered",
        "blockBuffer": "syncLogBuffered",
        "requested": "syncLogRequested",
        "retries": "syncLogRetries",
        "slowPhase": "syncLogSlowPhase",
        "slowElapsed": "syncLogSlowElapsed",
        "slowStateCommitPhase": "syncLogSlowStateCommitPhase",
        "slowStateCommitElapsed": "syncLogSlowStateCommitElapsed",
        "stateMutTop": "syncLogStateMutTop",
        "stateMutKVTop": "syncLogStateMutKVTop",
        "txTop": "syncLogTxTop",
        "peer": "syncLogPeer",
        "syncStageComplete": "syncLogStageComplete",
        "syncStageCompleted": "syncLogStageCompleted",
        "syncStageScheduled": "syncLogStageScheduled",
        "syncStageNext": "syncLogStageNext",
        "syncStageNextBlock": "syncLogStageNextBlock",
        "syncStageNextCanonical": "syncLogStageNextCanonical",
        "syncStageNextSync": "syncLogStageNextSync",
        "syncStageBlockedStatus": "syncLogStageBlockedStatus",
        "syncPhaseCursorComplete": "syncLogPhaseCursorComplete",
        "syncPhaseCursorCompletedPhases": "syncLogPhaseCursorCompletedPhases",
        "syncPhaseCursorScheduledPhases": "syncLogPhaseCursorScheduledPhases",
        "syncPhaseCursorCompletedTasks": "syncLogPhaseCursorCompletedTasks",
        "syncPhaseCursorScheduledTasks": "syncLogPhaseCursorScheduledTasks",
        "syncPhaseCursorCurrent": "syncLogPhaseCursorCurrent",
        "syncPhaseCursorCurrentCanonical": "syncLogPhaseCursorCurrentCanonical",
        "syncPhaseCursorCurrentSync": "syncLogPhaseCursorCurrentSync",
        "syncPhaseCursorCurrentTaskIndex": "syncLogPhaseCursorCurrentTaskIndex",
        "syncPhaseCursorCurrentTaskCount": "syncLogPhaseCursorCurrentTaskCount",
        "syncPhaseCursorCurrentTaskRemaining": "syncLogPhaseCursorCurrentTaskRemaining",
        "syncPhaseCursorCurrentFromBlock": "syncLogPhaseCursorCurrentFromBlock",
        "syncPhaseCursorCurrentToBlock": "syncLogPhaseCursorCurrentToBlock",
        "syncPhaseCursorNextBlock": "syncLogPhaseCursorNextBlock",
        "syncPhaseCursorNextPhase": "syncLogPhaseCursorNextPhase",
        "syncPhaseCursorNextCanonical": "syncLogPhaseCursorNextCanonical",
        "syncPhaseCursorNextSync": "syncLogPhaseCursorNextSync",
        "syncPhaseCursorBlockedStatus": "syncLogPhaseCursorBlockedStatus",
        "syncPhaseProgressCompletedPhases": "syncLogPhaseProgressCompletedPhases",
        "syncPhaseProgressScheduledPhases": "syncLogPhaseProgressScheduledPhases",
        "syncPhaseProgressBlockedPhase": "syncLogPhaseProgressBlockedPhase",
        "syncPhaseProgressNextBlock": "syncLogPhaseProgressNextBlock",
        "syncPhaseProgressBlockedStatus": "syncLogPhaseProgressBlockedStatus",
        "syncPhaseProgressBodiesBlock": "syncLogPhaseProgressBodiesBlock",
        "syncPhaseProgressExecutionBlock": "syncLogPhaseProgressExecutionBlock",
        "syncPhaseProgressCommitmentBlock": "syncLogPhaseProgressCommitmentBlock",
        "syncPhaseProgressFinishBlock": "syncLogPhaseProgressFinishBlock",
        "syncPhaseProgressBodiesCompletedTasks": "syncLogPhaseProgressBodiesCompletedTasks",
        "syncPhaseProgressExecutionCompletedTasks": "syncLogPhaseProgressExecutionCompletedTasks",
        "syncPhaseProgressCommitmentCompletedTasks": "syncLogPhaseProgressCommitmentCompletedTasks",
        "syncPhaseProgressFinishCompletedTasks": "syncLogPhaseProgressFinishCompletedTasks",
        "syncExecPlanBlocks": "syncLogExecPlanBlocks",
        "syncExecPlanStages": "syncLogExecPlanStages",
        "syncExecPlanBodyStages": "syncLogExecPlanBodyStages",
        "syncExecPlanPostBodyStages": "syncLogExecPlanPostBodyStages",
        "syncExecPlanExecutionStages": "syncLogExecPlanExecutionStages",
        "syncExecPlanCommitmentStages": "syncLogExecPlanCommitmentStages",
        "syncExecPlanFinishStages": "syncLogExecPlanFinishStages",
        "syncExecPlanFirst": "syncLogExecPlanFirst",
        "syncExecPlanLast": "syncLogExecPlanLast",
        "syncAppliedPlanBlocks": "syncLogAppliedPlanBlocks",
        "syncAppliedPlanStages": "syncLogAppliedPlanStages",
        "syncAppliedPlanBodyStages": "syncLogAppliedPlanBodyStages",
        "syncAppliedPlanPostBodyStages": "syncLogAppliedPlanPostBodyStages",
        "syncAppliedPlanExecutionStages": "syncLogAppliedPlanExecutionStages",
        "syncAppliedPlanCommitmentStages": "syncLogAppliedPlanCommitmentStages",
        "syncAppliedPlanFinishStages": "syncLogAppliedPlanFinishStages",
        "syncAppliedPlanFirst": "syncLogAppliedPlanFirst",
        "syncAppliedPlanLast": "syncLogAppliedPlanLast",
    }
    for source, dest in mappings.items():
        if source in combined:
            row[dest] = parse_log_value(combined[source])
    scheduled = number(row, "syncLogStageScheduled", -1)
    completed = number(row, "syncLogStageCompleted", -1)
    segment_blocks = number(row, "syncLogSegmentBlocks", -1)
    segment_head = number(row, "syncLogSegmentHead", -1)
    exec_blocks = number(row, "syncLogExecPlanBlocks", -1)
    applied_blocks = number(row, "syncLogAppliedPlanBlocks", -1)
    phase_cursor_scheduled = number(row, "syncLogPhaseCursorScheduledPhases", -1)
    phase_cursor_completed = number(row, "syncLogPhaseCursorCompletedPhases", -1)
    phase_cursor_task_scheduled = number(row, "syncLogPhaseCursorScheduledTasks", -1)
    phase_cursor_task_completed = number(row, "syncLogPhaseCursorCompletedTasks", -1)
    phase_progress_scheduled = number(row, "syncLogPhaseProgressScheduledPhases", -1)
    phase_progress_completed = number(row, "syncLogPhaseProgressCompletedPhases", -1)
    if scheduled >= 0 and completed >= 0:
        row["syncLogStageIncomplete"] = max(scheduled - completed, 0)
        row["syncLogStageCompletionRatio"] = ratio(completed, scheduled)
    if phase_cursor_scheduled >= 0 and phase_cursor_completed >= 0:
        row["syncLogPhaseCursorIncompletePhases"] = max(phase_cursor_scheduled - phase_cursor_completed, 0)
        row["syncLogPhaseCursorCompletionRatio"] = ratio(phase_cursor_completed, phase_cursor_scheduled)
    if phase_cursor_task_scheduled >= 0 and phase_cursor_task_completed >= 0:
        row["syncLogPhaseCursorTaskCompletionRatio"] = ratio(phase_cursor_task_completed, phase_cursor_task_scheduled)
    if phase_progress_scheduled >= 0 and phase_progress_completed >= 0:
        row["syncLogPhaseProgressIncompletePhases"] = max(phase_progress_scheduled - phase_progress_completed, 0)
        row["syncLogPhaseProgressCompletionRatio"] = ratio(phase_progress_completed, phase_progress_scheduled)
    for phase in ("Bodies", "Execution", "Commitment", "Finish"):
        block = number(row, f"syncLogPhaseProgress{phase}Block", -1)
        row[f"syncLogPhaseProgress{phase}HeadLagBlocks"] = lag(segment_head, block)
    if segment_blocks > 0:
        row["syncLogStageTasksPerBlock"] = ratio(scheduled, segment_blocks)
        row["syncLogStageCompletedPerBlock"] = ratio(completed, segment_blocks)
    if exec_blocks > 0:
        row["syncLogExecPlanStagesPerBlock"] = ratio(row["syncLogExecPlanStages"], exec_blocks)
        row["syncLogExecPlanPostBodyStagesPerBlock"] = ratio(row["syncLogExecPlanPostBodyStages"], exec_blocks)
    if applied_blocks > 0:
        row["syncLogAppliedPlanStagesPerBlock"] = ratio(row["syncLogAppliedPlanStages"], applied_blocks)
        row["syncLogAppliedPlanPostBodyStagesPerBlock"] = ratio(row["syncLogAppliedPlanPostBodyStages"], applied_blocks)
    return row

def parse_etime_seconds(value):
    try:
        text = str(value).strip()
        if not text:
            return -1
        days = 0
        if "-" in text:
            day_text, text = text.split("-", 1)
            days = int(day_text)
        parts = [int(part) for part in text.split(":")]
        if len(parts) == 3:
            hours, minutes, seconds = parts
        elif len(parts) == 2:
            hours = 0
            minutes, seconds = parts
        else:
            return -1
        return days * 86400 + hours * 3600 + minutes * 60 + seconds
    except Exception:
        return -1

def process_open_files(pid):
    proc_fd = Path("/proc") / str(pid) / "fd"
    try:
        if proc_fd.exists():
            return len(list(proc_fd.iterdir()))
    except Exception:
        return -1
    try:
        result = subprocess.run(
            ["lsof", "-n", "-p", str(pid)],
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=2,
        )
        if result.returncode == 0:
            lines = [line for line in result.stdout.splitlines() if line.strip()]
            return max(0, len(lines) - 1)
    except Exception:
        pass
    return -1

def read_process_stats(path):
    row = {
        "processPidFile": path,
        "processStatus": "skipped" if not path else "missing",
        "processPid": 0,
        "processRssBytes": -1,
        "processCpuPercent": -1.0,
        "processUptimeSeconds": -1,
        "processOpenFiles": -1,
    }
    if not path:
        return row
    try:
        pid_text = Path(path).read_text(encoding="utf-8").strip().split()[0]
    except Exception:
        return row
    try:
        pid = int(pid_text)
        if pid <= 0:
            raise ValueError("non-positive pid")
    except Exception:
        row["processStatus"] = "invalid"
        return row
    row["processPid"] = pid
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        row["processStatus"] = "not-running"
        return row
    except PermissionError:
        pass
    except Exception:
        row["processStatus"] = "unknown"
    try:
        result = subprocess.run(
            ["ps", "-p", str(pid), "-o", "rss=", "-o", "pcpu=", "-o", "etime="],
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=2,
        )
        if result.returncode != 0:
            row["processStatus"] = "ps-error"
            return row
        line = result.stdout.strip().splitlines()[-1].strip()
        fields = line.split(None, 2)
        if len(fields) >= 1:
            row["processRssBytes"] = int(float(fields[0]) * 1024)
        if len(fields) >= 2:
            row["processCpuPercent"] = float(fields[1])
        if len(fields) >= 3:
            row["processUptimeSeconds"] = parse_etime_seconds(fields[2])
        row["processOpenFiles"] = process_open_files(pid)
        row["processStatus"] = "ok"
    except Exception:
        row["processStatus"] = "ps-error"
    return row

def parse_debug_metrics(url, path, status):
    row = {
        "debugMetricsURL": url,
        "debugMetricsStatus": status,
        "debugMetricsPrefix": "",
        "debugMetricsCount": -1,
        "debugMetricsNumericCount": 0,
        "debugMetricsNames": [],
        "debugMetrics": {},
        "debugMetricChainFreezerBlocksFrozen": -1,
        "debugMetricChainFreezerEpochsFrozen": -1,
        "debugMetricChainFreezerReadyEpochs": -1,
        "debugMetricChainFreezerUnfrozenBytes": -1,
    }
    if status != "ok":
        return row
    data = load_json(path)
    if not isinstance(data, dict):
        row["debugMetricsStatus"] = "invalid"
        return row
    metrics = data.get("metrics", {})
    if isinstance(metrics, dict):
        metric_rows = [
            {"name": name, "values": values}
            for name, values in metrics.items()
            if isinstance(values, dict)
        ]
    elif isinstance(metrics, list):
        # Retain compatibility with archived fixtures from the earlier debug
        # endpoint shape. The live debugapi uses a name -> values object.
        metric_rows = metrics
    else:
        row["debugMetricsStatus"] = "invalid"
        return row
    row["debugMetricsPrefix"] = str(data.get("prefix", ""))
    try:
        row["debugMetricsCount"] = int(data.get("count", len(metrics)))
    except Exception:
        row["debugMetricsCount"] = len(metrics)
    for metric in metric_rows:
        if not isinstance(metric, dict):
            continue
        name = str(metric.get("name", ""))
        values = metric.get("values", {})
        if not name or not isinstance(values, dict):
            continue
        clean_values = {}
        for key, value in values.items():
            if isinstance(value, bool):
                clean_values[str(key)] = value
                continue
            if isinstance(value, (int, float)):
                clean_values[str(key)] = value
                row["debugMetricsNumericCount"] += 1
                continue
            clean_values[str(key)] = str(value)
        row["debugMetricsNames"].append(name)
        row["debugMetrics"][name] = clean_values

    def metric_value(name):
        value = row["debugMetrics"].get(name, {}).get("value", -1)
        try:
            return int(value)
        except Exception:
            return -1

    row["debugMetricChainFreezerBlocksFrozen"] = metric_value("chain/freezer/epoch/blocks_frozen")
    row["debugMetricChainFreezerEpochsFrozen"] = metric_value("chain/freezer/epoch/epochs_frozen")
    row["debugMetricChainFreezerReadyEpochs"] = metric_value("chain/freezer/epoch/ready_epochs")
    row["debugMetricChainFreezerUnfrozenBytes"] = metric_value("chain/freezer/epoch/unfrozen_bytes")
    return row

def load_previous_sample(output_path):
    if not output_path:
        return {}
    try:
        path = Path(output_path)
        if not path.exists():
            return {}
        for line in reversed(path.read_text(encoding="utf-8").splitlines()):
            line = line.strip()
            if not line:
                continue
            return json.loads(line)
    except Exception:
        return {}
    return {}

def number(row, key, default=0):
    try:
        value = row.get(key, default)
        if value is None:
            return default
        return int(value)
    except Exception:
        return default

def lag(high, low):
    try:
        high = int(high)
        low = int(low)
    except Exception:
        return -1
    if high < 0 or low < 0 or high < low:
        return -1
    return high - low

def stage_bottleneck(candidates):
    valid = [(name, value) for name, value in candidates if value >= 0]
    if not valid:
        return "unknown", -1
    name, value = max(valid, key=lambda item: item[1])
    if value == 0:
        return "none", 0
    return name, value

def lag_sum(values):
    valid = []
    for value in values:
        try:
            value = int(value)
        except Exception:
            continue
        if value >= 0:
            valid.append(value)
    if not valid:
        return -1
    return sum(valid)

def stage_pipeline_violations(stages):
    pairs = [
        ("inventory-bodies", "stageSyncInventory", "stageSyncBodies"),
        ("bodies-ready", "stageSyncBodies", "stageSyncBodiesReady"),
        ("ready-import", "stageSyncBodiesReady", "stageSyncImport"),
        ("import-execution", "stageSyncImport", "stageSyncExecution"),
        ("execution-commitment", "stageSyncExecution", "stageSyncCommitment"),
        ("commitment-finish", "stageSyncCommitment", "stageSyncFinish"),
    ]
    violations = []
    for name, upstream_key, downstream_key in pairs:
        upstream = number(stages, upstream_key, -1)
        downstream = number(stages, downstream_key, -1)
        if upstream < 0 or downstream < 0:
            continue
        if downstream <= upstream:
            continue
        violations.append({
            "name": name,
            "upstreamStage": upstream_key,
            "upstreamValue": upstream,
            "downstreamStage": downstream_key,
            "downstreamValue": downstream,
            "violationBlocks": downstream - upstream,
        })
    return violations

def full_staged_sync_summary(stages, pipeline_violations, bottleneck, bottleneck_lag, pipeline_lag, finish_head_lag, head):
    required = [
        ("SyncInventory", "stageSyncInventory"),
        ("SyncBodies", "stageSyncBodies"),
        ("SyncBodiesReady", "stageSyncBodiesReady"),
        ("SyncImport", "stageSyncImport"),
        ("SyncExecution", "stageSyncExecution"),
        ("SyncCommitment", "stageSyncCommitment"),
        ("SyncFinish", "stageSyncFinish"),
    ]
    row = {
        "fullStagedSyncStatus": "unknown",
        "fullStagedSyncReady": False,
        "fullStagedSyncCompleteAtHead": False,
        "fullStagedSyncRequiredStages": [name for name, _ in required],
        "fullStagedSyncStageCount": len(required),
        "fullStagedSyncPresentStageCount": 0,
        "fullStagedSyncVerifiedStageCount": 0,
        "fullStagedSyncMissingStages": [],
        "fullStagedSyncHashIssues": [],
        "fullStagedSyncUnverifiedStages": [],
        "fullStagedSyncStageDetails": [],
        "fullStagedSyncCompleteBlock": -1,
        "fullStagedSyncHeadBlock": head,
        "fullStagedSyncMinStage": "",
        "fullStagedSyncMinStageBlock": -1,
        "fullStagedSyncHeadLagBlocks": finish_head_lag,
        "fullStagedSyncCompletionRatio": -1.0,
        "fullStagedSyncPipelineLagBlocks": pipeline_lag,
        "fullStagedSyncBottleneck": bottleneck,
        "fullStagedSyncBottleneckLagBlocks": bottleneck_lag,
        "fullStagedSyncBottleneckLagShare": ratio(bottleneck_lag, pipeline_lag),
        "fullStagedSyncStageCoverageRatio": 0.0,
        "fullStagedSyncVerificationRatio": 0.0,
    }
    if stages.get("stageStatusFileStatus") != "ok":
        return row

    body_stages = {"SyncBodies", "SyncBodiesReady"}
    present_values = []
    progress = stages.get("stageProgress", {})
    for name, field in required:
        value = number(stages, field, -1)
        entry = progress.get(name, {})
        present = bool(entry.get("present")) and value >= 0
        verified = str(entry.get("verified", ""))
        detail = {
            "stage": name,
            "field": field,
            "present": present,
            "block": value,
            "verified": verified,
        }
        for key in ("hash", "canonicalHash", "stagedBlock", "stagedHash", "status"):
            if entry.get(key):
                detail[key] = entry.get(key)
        row["fullStagedSyncStageDetails"].append(detail)
        if not present:
            row["fullStagedSyncMissingStages"].append(name)
            continue
        row["fullStagedSyncPresentStageCount"] += 1
        present_values.append((name, value))
        if (
            (name == "SyncInventory" and verified == "unbound")
            or (name in body_stages and verified in {"staged", "canonical"})
            or (name not in body_stages and name != "SyncInventory" and verified == "canonical")
        ):
            row["fullStagedSyncVerifiedStageCount"] += 1
        elif verified:
            row["fullStagedSyncHashIssues"].append({"stage": name, "verified": verified})
        else:
            row["fullStagedSyncUnverifiedStages"].append(name)

    if present_values:
        min_stage, min_value = min(present_values, key=lambda item: item[1])
        row["fullStagedSyncMinStage"] = min_stage
        row["fullStagedSyncMinStageBlock"] = min_value
    row["fullStagedSyncCompleteBlock"] = number(stages, "stageSyncFinish", -1)
    row["fullStagedSyncCompletionRatio"] = ratio(row["fullStagedSyncCompleteBlock"], head)
    row["fullStagedSyncStageCoverageRatio"] = ratio(row["fullStagedSyncPresentStageCount"], row["fullStagedSyncStageCount"])
    row["fullStagedSyncVerificationRatio"] = ratio(row["fullStagedSyncVerifiedStageCount"], row["fullStagedSyncStageCount"])

    if row["fullStagedSyncMissingStages"]:
        row["fullStagedSyncStatus"] = "missing-stage"
    elif row["fullStagedSyncHashIssues"]:
        row["fullStagedSyncStatus"] = "hash-issue"
    elif row["fullStagedSyncUnverifiedStages"]:
        row["fullStagedSyncStatus"] = "unverified-stage"
    elif pipeline_violations:
        row["fullStagedSyncStatus"] = "pipeline-violation"
    elif finish_head_lag > 0:
        row["fullStagedSyncStatus"] = "catching-up"
    else:
        row["fullStagedSyncStatus"] = "caught-up"

    row["fullStagedSyncReady"] = row["fullStagedSyncStatus"] in {"catching-up", "caught-up"}
    row["fullStagedSyncCompleteAtHead"] = row["fullStagedSyncReady"] and finish_head_lag == 0
    return row

def progress_regressions(current, previous_row, keys, missing_is_regression):
    if not previous_row:
        return []
    regressions = []
    for key in keys:
        previous_value = number(previous_row, key, -1)
        if previous_value < 0:
            continue
        current_value = number(current, key, -1)
        if current_value < 0 and not missing_is_regression:
            continue
        if current_value >= previous_value:
            continue
        regressions.append({
            "stage": key,
            "previousValue": previous_value,
            "currentValue": current_value,
            "regressionBlocks": previous_value - current_value if current_value >= 0 else previous_value,
        })
    return regressions

def stage_last_progress_map(previous_row):
    raw = previous_row.get("stageLastProgressUnix", {}) if previous_row else {}
    if not isinstance(raw, dict):
        return {}
    out = {}
    for key, value in raw.items():
        try:
            value = int(value)
        except Exception:
            continue
        if value > 0:
            out[key] = value
    return out

def stage_stagnation(current, previous_row, now, previous_unix, interval_seconds, height, target_height):
    keys = [
        "stageSyncInventory",
        "stageSyncBodies",
        "stageSyncBodiesReady",
        "stageSyncImport",
        "stageSyncExecution",
        "stageSyncCommitment",
        "stageSyncFinish",
        "stageChainFreezer",
        "stageSnapshotEventLogBuild",
    ]
    previous_last = stage_last_progress_map(previous_row)
    last_progress = {}
    stalls = []
    for key in keys:
        value = number(current, key, -1)
        if value < 0:
            continue
        previous_value = number(previous_row, key, -1)
        if previous_value >= 0 and value == previous_value:
            last = previous_last.get(key, previous_unix if previous_unix > 0 else now)
        else:
            last = now
        last_progress[key] = last
        lag_blocks = stage_stagnation_lag(current, key, height, target_height)
        stalled_seconds = now - last if interval_seconds > 0 and previous_value >= 0 and value == previous_value and lag_blocks > 0 else 0
        if stalled_seconds <= 0:
            continue
        stalls.append({
            "stage": key,
            "value": value,
            "previousValue": previous_value,
            "intervalBlocks": value - previous_value,
            "lagBlocks": lag_blocks,
            "stalledSeconds": stalled_seconds,
            "lastProgressUnix": last,
        })
    return last_progress, stalls

def stage_stagnation_lag(current, key, height, target_height):
    if key == "stageSyncInventory":
        return lag(target_height, current.get(key, -1))
    if key == "stageSyncBodies":
        inventory = current.get("stageSyncInventory", -1)
        return lag(inventory if inventory >= 0 else target_height, current.get(key, -1))
    if key == "stageSyncBodiesReady":
        return lag(current.get("stageSyncBodies", -1), current.get(key, -1))
    if key == "stageSyncImport":
        return lag(current.get("stageSyncBodiesReady", -1), current.get(key, -1))
    if key == "stageSyncExecution":
        return lag(current.get("stageSyncImport", -1), current.get(key, -1))
    if key == "stageSyncCommitment":
        return lag(current.get("stageSyncExecution", -1), current.get(key, -1))
    if key == "stageSyncFinish":
        return lag(height, current.get(key, -1))
    if key == "stageChainFreezer":
        return lag(height, current.get(key, -1))
    if key == "stageSnapshotEventLogBuild":
        return lag(height, current.get(key, -1))
    return -1

def primary_stage_stall(stalls):
    if not stalls:
        return {}
    return max(stalls, key=lambda row: (row.get("stalledSeconds", 0), row.get("lagBlocks", 0)))

def ratio(numerator, denominator):
    try:
        numerator = float(numerator)
        denominator = float(denominator)
    except Exception:
        return -1.0
    if numerator < 0 or denominator <= 0:
        return -1.0
    return numerator / denominator

def nonnegative(value):
    try:
        value = float(value)
    except Exception:
        return 0.0
    return value if value > 0 else 0.0

def growth_share(delta, total_positive_growth):
    if total_positive_growth <= 0:
        return 0.0
    return ratio(nonnegative(delta), total_positive_growth)

def disk_growth_primary(candidates, total_positive_growth):
    positive = [(name, int(value)) for name, value in candidates if value > 0]
    if not positive or total_positive_growth <= 0:
        return "none", 0, 0.0
    name, value = max(positive, key=lambda item: item[1])
    return name, value, ratio(value, total_positive_growth)

def interval_stage_delta(current, previous_row, key, interval):
    try:
        current = int(current)
        previous_value = int(previous_row.get(key, -1))
    except Exception:
        return 0
    if interval <= 0 or current < 0 or previous_value < 0:
        return 0
    return current - previous_value

def interval_rate(delta, interval):
    return float(delta) / interval if interval > 0 else 0.0

def eta_seconds(lag_blocks, rate):
    try:
        lag_blocks = int(lag_blocks)
        rate = float(rate)
    except Exception:
        return -1.0
    if lag_blocks < 0 or rate <= 0:
        return -1.0
    return float(lag_blocks) / rate

def interval_stage_rate_summary(stage, field, blocks, rate, head_lag, head_eta):
    return {
        "stage": stage,
        "field": field,
        "blocks": int(blocks),
        "blocksPerSecond": float(rate),
        "blocksPerMinute": float(rate) * 60.0,
        "headLagBlocks": int(head_lag),
        "headEtaSeconds": float(head_eta),
    }

def build_soak_health(
    sample_status,
    height_regression_blocks,
    stage_progress_regressions,
    stage_sync_pipeline_violations,
    restart_recovery_status,
    stages,
    alerts,
    offline_status,
    offline_enabled,
    offline_prometheus_status,
    stage_sync_bottleneck,
    stage_sync_bottleneck_lag,
    sync_log,
    stage_stalled,
    full_staged_sync,
):
    critical = []
    warning = []

    def add(target, issue):
        if issue not in target:
            target.append(issue)

    if height_regression_blocks > 0:
        add(critical, "height-regression")
    if stage_progress_regressions:
        add(critical, "stage-progress-regression")
    if stage_sync_pipeline_violations:
        add(critical, "stage-pipeline-violation")
    if sample_status in {"http-nowblock-error", "http-nodeinfo-error", "http-listnodes-error", "no-peers"}:
        add(critical, f"sample-status:{sample_status}")
    elif sample_status != "ok":
        add(warning, f"sample-status:{sample_status}")
    if number(stages, "stageMismatchRows", 0) > 0:
        add(critical, "stage-hash-mismatch")
    if number(stages, "stageMissingCanonicalRows", 0) > 0:
        add(critical, "stage-missing-canonical")
    if number(stages, "stageStagedBodyIssueRows", 0) > 0:
        add(critical, "stage-staged-body-issue")
    if number(stages, "stageOrderIssueRows", 0) > 0:
        add(critical, "stage-order-issue")
    if number(stages, "stageIssueRows", 0) > 0:
        add(critical, "stage-status-issue")
    if full_staged_sync.get("fullStagedSyncUnverifiedStages"):
        add(critical, "full-staged-sync-unverified")
    if number(stages, "stageUnboundRows", 0) > 0:
        add(warning, "stage-unbound-rows")
    if restart_recovery_status == "stalled":
        add(warning, "restart-stalled")
    if stage_stalled:
        add(warning, "stage-stalled")

    for field, issue in (
        ("freezerAlertStatus", "freezer-alert"),
        ("stageVerifyStatus", "stage-verify-alert"),
        ("modeAlertStatus", "mode-alert"),
        ("snapshotAlertStatus", "snapshot-alert"),
    ):
        status = alerts.get(field, "unknown")
        if status == "critical":
            add(critical, issue)
        elif status == "warning":
            add(warning, issue)
    if bool(int(offline_enabled)) and offline_status != "ok":
        add(critical, f"offline-db-check:{offline_status}")
    if bool(int(offline_enabled)) and offline_prometheus_status == "error":
        add(warning, "offline-db-check-prometheus:error")

    if critical:
        status = "critical"
    elif warning:
        status = "warning"
    else:
        status = "ok"

    primary = "none"
    primary_source = "none"
    primary_lag = -1
    if critical:
        primary = critical[0]
        primary_source = "health"
    elif stage_sync_bottleneck not in {"", "none", "unknown"} and stage_sync_bottleneck_lag > 0:
        primary = stage_sync_bottleneck
        primary_source = "sync-stage"
        primary_lag = int(stage_sync_bottleneck_lag)
    elif sync_log.get("syncLogStageNext"):
        primary = f"sync-log:{sync_log.get('syncLogStageNext')}"
        primary_source = "sync-log-stage"
    elif warning:
        primary = warning[0]
        primary_source = "health"

    return {
        "soakHealthStatus": status,
        "soakHealthIssues": critical + warning,
        "soakHealthCriticalIssues": len(critical),
        "soakHealthWarningIssues": len(warning),
        "soakPrimaryBottleneck": primary,
        "soakPrimaryBottleneckSource": primary_source,
        "soakPrimaryBottleneckLagBlocks": primary_lag,
    }

def allocated_bytes(path):
    try:
        stat = path.stat()
    except Exception:
        return 0
    blocks = getattr(stat, "st_blocks", 0)
    if blocks:
        return int(blocks) * 512
    return int(stat.st_size)

def empty_bucket_stats(names):
    stats = {}
    for name in names:
        stats[name] = {"bytes": 0, "files": 0}
    return stats

def chaindata_file_stats(datadir_path):
    root = Path(datadir_path) / "gtron" / "chaindata"
    names = ("sst", "wal", "log", "manifest", "options", "other")
    stats = empty_bucket_stats(names)
    if not root.exists():
        return stats
    try:
        for path in root.rglob("*"):
            if not path.is_file():
                continue
            filename = path.name
            if filename.endswith(".sst"):
                bucket = "sst"
            elif re.match(r"^[0-9]+\.log$", filename):
                bucket = "wal"
            elif filename == "LOG" or filename.startswith("LOG.") or filename.startswith("LOG.old"):
                bucket = "log"
            elif filename.startswith("MANIFEST"):
                bucket = "manifest"
            elif filename.startswith("OPTIONS"):
                bucket = "options"
            else:
                bucket = "other"
            stats[bucket]["bytes"] += allocated_bytes(path)
            stats[bucket]["files"] += 1
    except Exception:
        return empty_bucket_stats(names)
    return stats

def ancient_table_stats(datadir_path):
    root = Path(datadir_path) / "gtron" / "ancient"
    names = ("bodies", "txInfos", "stateRoots", "other")
    stats = empty_bucket_stats(names)
    if not root.exists():
        return stats
    table_names = {
        "bodies": "bodies",
        "tx_infos": "txInfos",
        "state_roots": "stateRoots",
    }
    try:
        for path in root.rglob("*"):
            if not path.is_file():
                continue
            bucket = "other"
            filename = path.name
            for table, name in table_names.items():
                if filename == f"{table}.meta" or filename == f"{table}.cidx" or filename == f"{table}.ridx" or filename.startswith(f"{table}."):
                    bucket = name
                    break
            stats[bucket]["bytes"] += allocated_bytes(path)
            stats[bucket]["files"] += 1
    except Exception:
        return empty_bucket_stats(names)
    return stats

def snapshot_bucket_stats(datadir_path):
    root = Path(datadir_path) / "gtron" / "state-snapshots"
    names = ("root", "latest", "history", "chain", "log", "trace", "commitment", "retired", "other")
    stats = empty_bucket_stats(names)
    if not root.exists():
        return stats
    try:
        for path in root.rglob("*"):
            if not path.is_file():
                continue
            rel = path.relative_to(root)
            if len(rel.parts) == 1:
                bucket = "root"
            else:
                first = rel.parts[0]
                bucket = first if first in stats else "other"
            stats[bucket]["bytes"] += allocated_bytes(path)
            stats[bucket]["files"] += 1
    except Exception:
        return empty_bucket_stats(names)
    return stats

def snapshot_derived_index_stats(datadir_path):
    root = Path(datadir_path) / "gtron" / "state-snapshots"
    if not root.exists():
        return 0, 0
    markers = (
        "chain-freezer-accessor",
        "chain-index",
        "balance-trace",
        "section-bloom",
        "event-log",
    )
    total_bytes = 0
    files = 0
    try:
        paths = root.rglob("*")
        for path in paths:
            if not path.is_file():
                continue
            rel = path.relative_to(root).as_posix()
            if not any(marker in rel for marker in markers):
                continue
            total_bytes += allocated_bytes(path)
            files += 1
    except Exception:
        return 0, 0
    return total_bytes, files

SNAPSHOT_PROFILE_FAMILIES = (
    ("latest", "snapshotLatestSidecar"),
    ("state-history", "snapshotStateHistorySidecar"),
    ("chain-freezer", "snapshotChainFreezerSidecar"),
    ("event-log", "snapshotEventLogSidecar"),
    ("balance-trace", "snapshotBalanceTraceSidecar"),
    ("section-bloom", "snapshotSectionBloomSidecar"),
)
SNAPSHOT_PROFILE_POINT_CANDIDATES = (
    ("txHashLookup", "snapshotPointTxHashLookup"),
    ("eventLogIndex", "snapshotPointEventLogIndex"),
    ("stateHistoryAccessor", "snapshotPointStateHistoryAccessor"),
    ("latestBTree", "snapshotPointLatestBTree"),
    ("chainFreezerAccessor", "snapshotPointChainFreezerAccessor"),
    ("codeDomain", "snapshotPointCodeDomain"),
    ("commitmentSnapshot", "snapshotPointCommitmentSnapshot"),
)

def snapshot_manifest_profile_defaults(status):
    row = {
        "snapshotManifestProfileStatus": status,
        "snapshotProfileSegments": 0,
        "snapshotProfileVerifyFiles": False,
        "snapshotProfileVerifiedSegments": 0,
        "snapshotProfileTotalBytes": 0,
        "snapshotPayloadBytes": 0,
        "snapshotSidecarBytes": 0,
        "snapshotSidecarShareMilli": -1,
        "snapshotStateHistoryBytes": 0,
        "snapshotStateHistoryCompressedSegments": 0,
        "snapshotStateHistoryCompressedBytes": 0,
        "snapshotStateHistoryCompressedShareMilli": -1,
    }
    for _, prefix in SNAPSHOT_PROFILE_FAMILIES:
        row[f"{prefix}Bytes"] = 0
        row[f"{prefix}ShareMilli"] = -1
    for _, prefix in SNAPSHOT_PROFILE_POINT_CANDIDATES:
        row[f"{prefix}Segments"] = 0
        row[f"{prefix}Bytes"] = 0
        row[f"{prefix}PayloadBytes"] = 0
        row[f"{prefix}SidecarBytes"] = 0
        row[f"{prefix}SidecarShareMilli"] = -1
        row[f"{prefix}SnapshotShareMilli"] = -1
    return row

def int_field(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default

def snapshot_manifest_profile_stats(datadir_path, profile_script):
    snapshot_dir = Path(datadir_path) / "gtron" / "state-snapshots"
    if not (snapshot_dir / "manifest.json").is_file():
        return snapshot_manifest_profile_defaults("missing")
    script = Path(profile_script)
    if not script.is_file():
        return snapshot_manifest_profile_defaults("error")
    try:
        proc = subprocess.run(
            [sys.executable, str(script), str(snapshot_dir), "--json", "--verify-files"],
            check=False,
            text=True,
            capture_output=True,
        )
    except Exception:
        return snapshot_manifest_profile_defaults("error")
    if proc.returncode != 0:
        return snapshot_manifest_profile_defaults("error")
    try:
        profile = json.loads(proc.stdout)
    except json.JSONDecodeError:
        return snapshot_manifest_profile_defaults("error")
    if not isinstance(profile, dict):
        return snapshot_manifest_profile_defaults("error")

    row = snapshot_manifest_profile_defaults("ok")
    row.update(
        {
            "snapshotProfileSegments": int_field(profile.get("activeSegments")),
            "snapshotProfileVerifyFiles": bool(profile.get("verifyFiles")),
            "snapshotProfileVerifiedSegments": int_field(profile.get("verifiedSegments")),
            "snapshotProfileTotalBytes": int_field(profile.get("totalBytes")),
            "snapshotPayloadBytes": int_field(profile.get("payloadBytes")),
            "snapshotSidecarBytes": int_field(profile.get("sidecarBytes")),
            "snapshotSidecarShareMilli": int_field(profile.get("sidecarShareMilli")),
        }
    )
    families = profile.get("byFamily", {})
    if not isinstance(families, dict):
        families = {}
    state_history = families.get("state-history", {})
    if not isinstance(state_history, dict):
        state_history = {}
    row["snapshotStateHistoryBytes"] = int_field(state_history.get("totalBytes"))
    row["snapshotStateHistoryCompressedSegments"] = int_field(state_history.get("compressedSegments"))
    row["snapshotStateHistoryCompressedBytes"] = int_field(state_history.get("compressedBytes"))
    row["snapshotStateHistoryCompressedShareMilli"] = int_field(state_history.get("compressedShareMilli"), -1)
    for family, prefix in SNAPSHOT_PROFILE_FAMILIES:
        stats = families.get(family, {})
        if not isinstance(stats, dict):
            stats = {}
        row[f"{prefix}Bytes"] = int_field(stats.get("sidecarBytes"))
        row[f"{prefix}ShareMilli"] = int_field(stats.get("sidecarShareMilli"), -1)
    point_candidates = profile.get("pointIndexCandidates", {})
    if not isinstance(point_candidates, dict):
        point_candidates = {}
    for candidate, prefix in SNAPSHOT_PROFILE_POINT_CANDIDATES:
        stats = point_candidates.get(candidate, {})
        if not isinstance(stats, dict):
            stats = {}
        row[f"{prefix}Segments"] = int_field(stats.get("segments"))
        row[f"{prefix}Bytes"] = int_field(stats.get("totalBytes"))
        row[f"{prefix}PayloadBytes"] = int_field(stats.get("payloadBytes"))
        row[f"{prefix}SidecarBytes"] = int_field(stats.get("sidecarBytes"))
        row[f"{prefix}SidecarShareMilli"] = int_field(stats.get("sidecarShareMilli"), -1)
        row[f"{prefix}SnapshotShareMilli"] = int_field(stats.get("snapshotShareMilli"), -1)
    return row

EVENT_LOG_INDEX_STAT_DEFAULTS = {
    "derivedIndexToBlock": -1,
    "eventLogIndexSegments": 0,
    "eventLogIndexFromBlock": -1,
    "eventLogIndexToBlock": -1,
    "eventLogIndexAddressKeys": 0,
    "eventLogIndexAddressPostings": 0,
    "eventLogIndexAddressAvgPostingsMilli": 0,
    "eventLogIndexAddressMaxPostings": 0,
    "eventLogIndexAddressSingletonKeys": 0,
    "eventLogIndexAddressMultiPostingKeys": 0,
    "eventLogIndexTopicKeys": 0,
    "eventLogIndexTopicPostings": 0,
    "eventLogIndexTopicAvgPostingsMilli": 0,
    "eventLogIndexTopicMaxPostings": 0,
    "eventLogIndexTopicSingletonKeys": 0,
    "eventLogIndexTopicMultiPostingKeys": 0,
}

EVENT_LOG_INDEX_STAT_FIELDS = {
    "segments": "eventLogIndexSegments",
    "fromBlock": "eventLogIndexFromBlock",
    "toBlock": "eventLogIndexToBlock",
    "addressKeys": "eventLogIndexAddressKeys",
    "addressPostings": "eventLogIndexAddressPostings",
    "addressAvgPostingsMilli": "eventLogIndexAddressAvgPostingsMilli",
    "addressMaxPostings": "eventLogIndexAddressMaxPostings",
    "addressSingletonKeys": "eventLogIndexAddressSingletonKeys",
    "addressMultiPostingKeys": "eventLogIndexAddressMultiPostingKeys",
    "topicKeys": "eventLogIndexTopicKeys",
    "topicPostings": "eventLogIndexTopicPostings",
    "topicAvgPostingsMilli": "eventLogIndexTopicAvgPostingsMilli",
    "topicMaxPostings": "eventLogIndexTopicMaxPostings",
    "topicSingletonKeys": "eventLogIndexTopicSingletonKeys",
    "topicMultiPostingKeys": "eventLogIndexTopicMultiPostingKeys",
}

def event_log_index_stats_defaults(status):
    row = {"eventLogIndexStatsStatus": status}
    row.update(EVENT_LOG_INDEX_STAT_DEFAULTS)
    return row

def event_log_index_stats(path, status):
    row = event_log_index_stats_defaults(status)
    if status != "ok":
        return row
    try:
        lines = Path(path).read_text(encoding="utf-8", errors="replace").splitlines()
    except Exception:
        return event_log_index_stats_defaults("error")
    stat_line = ""
    for line in lines:
        if "Event log index stats:" in line:
            stat_line = line
    if not stat_line:
        return event_log_index_stats_defaults("error")
    fields = parse_logfmt_fields(stat_line)
    if not fields:
        return event_log_index_stats_defaults("error")
    for source, dest in EVENT_LOG_INDEX_STAT_FIELDS.items():
        row[dest] = int_field(fields.get(source), EVENT_LOG_INDEX_STAT_DEFAULTS[dest])
    if row["eventLogIndexSegments"] > 0:
        row["derivedIndexToBlock"] = row["eventLogIndexToBlock"]
    return row

SAMPLE_STATUS_VALUES = {
    "ok": 0,
    "height-mismatch": 1,
    "http-error": 2,
    "unknown": 3,
}

SOAK_HEALTH_STATUS_VALUES = {
    "ok": 0,
    "warning": 1,
    "critical": 2,
    "unknown": 3,
}

FULL_STAGED_SYNC_STATUS_VALUES = {
    "caught-up": 0,
    "catching-up": 1,
    "missing-stage": 2,
    "hash-issue": 3,
    "unverified-stage": 4,
    "pipeline-violation": 5,
    "unknown": 6,
}

STAGE_STATUS_SOURCE_VALUES = {
    "skipped": 0,
    "file": 1,
    "rpc": 2,
    "unknown": 3,
}

STAGE_STATUS_COLLECTION_STATUS_VALUES = {
    "ok": 0,
    "skipped": 1,
    "missing": 2,
    "rpc-error": 3,
    "rpc-invalid": 4,
    "unknown": 5,
}

SAMPLE_PROMETHEUS_NUMERIC_FIELDS = (
    ("gtron_nile_sync_journal_bytes", "journalBytes", "ArchiveJournal bytes."),
    ("gtron_nile_sync_height", "height", "Current sampled block height."),
    ("gtron_nile_sync_node_info_current_block", "nodeInfoCurrentBlock", "Current block reported by node info."),
    ("gtron_nile_sync_target_lag_blocks", "syncTargetLagBlocks", "Lag from the sampled block to the best known sync target."),
    ("gtron_nile_sync_log_phase_cursor_completed_phases", "syncLogPhaseCursorCompletedPhases", "Sync import phase-cursor phases completed in the latest sampled sync log segment."),
    ("gtron_nile_sync_log_phase_cursor_scheduled_phases", "syncLogPhaseCursorScheduledPhases", "Sync import phase-cursor phases scheduled in the latest sampled sync log segment."),
    ("gtron_nile_sync_log_phase_cursor_incomplete_phases", "syncLogPhaseCursorIncompletePhases", "Sync import phase-cursor phases still incomplete in the latest sampled sync log segment."),
    ("gtron_nile_sync_log_phase_cursor_completed_tasks", "syncLogPhaseCursorCompletedTasks", "Sync import phase-cursor tasks completed in the latest sampled sync log segment."),
    ("gtron_nile_sync_log_phase_cursor_scheduled_tasks", "syncLogPhaseCursorScheduledTasks", "Sync import phase-cursor tasks scheduled in the latest sampled sync log segment."),
    ("gtron_nile_sync_log_phase_cursor_current_task_index", "syncLogPhaseCursorCurrentTaskIndex", "Sync import phase-cursor current task index in the latest sampled sync log segment."),
    ("gtron_nile_sync_log_phase_cursor_current_task_count", "syncLogPhaseCursorCurrentTaskCount", "Sync import phase-cursor current phase task count in the latest sampled sync log segment."),
    ("gtron_nile_sync_log_phase_cursor_current_task_remaining", "syncLogPhaseCursorCurrentTaskRemaining", "Sync import phase-cursor tasks remaining in the current phase for the latest sampled sync log segment."),
    ("gtron_nile_sync_log_phase_cursor_current_from_block", "syncLogPhaseCursorCurrentFromBlock", "Sync import phase-cursor current phase start block in the latest sampled sync log segment."),
    ("gtron_nile_sync_log_phase_cursor_current_to_block", "syncLogPhaseCursorCurrentToBlock", "Sync import phase-cursor current phase end block in the latest sampled sync log segment."),
    ("gtron_nile_sync_log_phase_cursor_next_block", "syncLogPhaseCursorNextBlock", "Sync import phase-cursor next block in the latest sampled sync log segment."),
    ("gtron_nile_sync_full_staged_sync_head_lag_blocks", "fullStagedSyncHeadLagBlocks", "Lag between full staged-sync completion and sampled head."),
    ("gtron_nile_sync_full_staged_sync_ready", "fullStagedSyncReady", "Whether full staged-sync evidence is present, verified, and monotonic."),
    ("gtron_nile_sync_full_staged_sync_complete_at_head", "fullStagedSyncCompleteAtHead", "Whether full staged-sync completion has caught up to the sampled head."),
    ("gtron_nile_sync_full_staged_sync_complete_block", "fullStagedSyncCompleteBlock", "Block reached by the full staged-sync finish stage."),
    ("gtron_nile_sync_full_staged_sync_head_block", "fullStagedSyncHeadBlock", "Head block used for full staged-sync lag calculations."),
    ("gtron_nile_sync_full_staged_sync_completion_ratio", "fullStagedSyncCompletionRatio", "Full staged-sync complete block divided by sampled head block."),
    ("gtron_nile_sync_full_staged_sync_pipeline_lag_blocks", "fullStagedSyncPipelineLagBlocks", "Total lag across the full staged-sync pipeline."),
    ("gtron_nile_sync_full_staged_sync_bottleneck_lag_blocks", "fullStagedSyncBottleneckLagBlocks", "Lag blocks for the current full staged-sync bottleneck."),
    ("gtron_nile_sync_full_staged_sync_bottleneck_lag_share", "fullStagedSyncBottleneckLagShare", "Share of full staged-sync pipeline lag owned by the current bottleneck."),
    ("gtron_nile_sync_full_staged_sync_stage_count", "fullStagedSyncStageCount", "Required full staged-sync stage count."),
    ("gtron_nile_sync_full_staged_sync_present_stage_count", "fullStagedSyncPresentStageCount", "Present full staged-sync stage count."),
    ("gtron_nile_sync_full_staged_sync_verified_stage_count", "fullStagedSyncVerifiedStageCount", "Full staged-sync stages with acceptable verification evidence."),
    ("gtron_nile_sync_full_staged_sync_stage_coverage_ratio", "fullStagedSyncStageCoverageRatio", "Present full staged-sync stages divided by required stages."),
    ("gtron_nile_sync_full_staged_sync_verification_ratio", "fullStagedSyncVerificationRatio", "Full staged-sync stages with acceptable verification evidence divided by required stages."),
    ("gtron_nile_sync_stage_sync_inventory_bodies_gap_blocks", "stageSyncInventoryBodiesGapBlocks", "Gap between SyncInventory target and persisted SyncBodies."),
    ("gtron_nile_sync_stage_sync_bodies_ready_gap_blocks", "stageSyncBodiesReadyGapBlocks", "Gap between persisted SyncBodies and contiguous SyncBodiesReady."),
    ("gtron_nile_sync_stage_sync_import_execution_lag_blocks", "stageSyncImportExecutionLagBlocks", "Lag between SyncImport and SyncExecution."),
    ("gtron_nile_sync_stage_sync_execution_commitment_lag_blocks", "stageSyncExecutionCommitmentLagBlocks", "Lag between SyncExecution and SyncCommitment."),
    ("gtron_nile_sync_stage_sync_commitment_finish_lag_blocks", "stageSyncCommitmentFinishLagBlocks", "Lag between SyncCommitment and SyncFinish."),
    ("gtron_nile_sync_stage_sync_finish_head_lag_blocks", "stageSyncFinishHeadLagBlocks", "Lag between SyncFinish and sampled head."),
    ("gtron_nile_sync_stage_sync_pipeline_lag_blocks", "stageSyncPipelineLagBlocks", "Total lag across adjacent staged-sync edges."),
    ("gtron_nile_sync_stage_sync_bottleneck_lag_blocks", "stageSyncBottleneckLagBlocks", "Lag blocks for the current staged-sync bottleneck."),
    ("gtron_nile_sync_stage_chain_freezer_head_lag_blocks", "stageChainFreezerHeadLagBlocks", "Lag between ChainFreezer stage and sampled head."),
    ("gtron_nile_sync_stage_snapshot_event_log_build_head_lag_blocks", "stageSnapshotEventLogBuildHeadLagBlocks", "Lag between SnapshotEventLogBuild stage and sampled head."),
    ("gtron_nile_sync_interval_stage_sync_inventory_blocks_per_second", "intervalStageSyncInventoryBlocksPerSecond", "Interval SyncInventory stage throughput in blocks per second."),
    ("gtron_nile_sync_interval_stage_sync_bodies_blocks_per_second", "intervalStageSyncBodiesBlocksPerSecond", "Interval SyncBodies stage throughput in blocks per second."),
    ("gtron_nile_sync_interval_stage_sync_bodies_ready_blocks_per_second", "intervalStageSyncBodiesReadyBlocksPerSecond", "Interval SyncBodiesReady stage throughput in blocks per second."),
    ("gtron_nile_sync_interval_stage_sync_import_blocks_per_second", "intervalStageSyncImportBlocksPerSecond", "Interval SyncImport stage throughput in blocks per second."),
    ("gtron_nile_sync_interval_stage_sync_execution_blocks_per_second", "intervalStageSyncExecutionBlocksPerSecond", "Interval SyncExecution stage throughput in blocks per second."),
    ("gtron_nile_sync_interval_stage_sync_commitment_blocks_per_second", "intervalStageSyncCommitmentBlocksPerSecond", "Interval SyncCommitment stage throughput in blocks per second."),
    ("gtron_nile_sync_interval_stage_sync_finish_blocks_per_second", "intervalStageSyncFinishBlocksPerSecond", "Interval SyncFinish stage throughput in blocks per second."),
    ("gtron_nile_sync_interval_stage_chain_freezer_blocks_per_second", "intervalStageChainFreezerBlocksPerSecond", "Interval ChainFreezer stage throughput in blocks per second."),
    ("gtron_nile_sync_interval_stage_snapshot_event_log_build_blocks_per_second", "intervalStageSnapshotEventLogBuildBlocksPerSecond", "Interval SnapshotEventLogBuild stage throughput in blocks per second."),
    ("gtron_nile_sync_blocks_per_second", "blocksPerSecond", "Cumulative sync throughput in blocks per second."),
    ("gtron_nile_sync_interval_blocks_per_second", "intervalBlocksPerSecond", "Interval sync throughput in blocks per second."),
    ("gtron_nile_sync_datadir_bytes", "datadirBytes", "Total datadir bytes."),
    ("gtron_nile_sync_chaindata_bytes", "chaindataBytes", "Hot chaindata bytes."),
    ("gtron_nile_sync_cold_archive_bytes", "coldArchiveBytes", "Cold archive bytes across ancients and snapshots."),
    ("gtron_nile_sync_derived_index_bytes", "derivedIndexBytes", "Derived cold index bytes."),
    ("gtron_nile_sync_datadir_bytes_per_block", "bytesPerBlock", "Total datadir bytes per imported block."),
    ("gtron_nile_sync_chaindata_bytes_per_block", "chaindataBytesPerBlock", "Hot chaindata bytes per imported block."),
    ("gtron_nile_sync_cold_archive_bytes_per_block", "coldArchiveBytesPerBlock", "Cold archive bytes per imported block."),
    ("gtron_nile_sync_derived_index_bytes_per_block", "derivedIndexBytesPerBlock", "Derived cold index bytes per imported block."),
    ("gtron_nile_sync_soak_efficiency_datadir_bytes_per_block", "soakEfficiencyDatadirBytesPerBlock", "Selected soak-efficiency total datadir bytes per block."),
    ("gtron_nile_sync_soak_efficiency_hot_bytes_per_block", "soakEfficiencyHotBytesPerBlock", "Selected soak-efficiency hot bytes per block."),
    ("gtron_nile_sync_soak_efficiency_cold_archive_bytes_per_block", "soakEfficiencyColdArchiveBytesPerBlock", "Selected soak-efficiency cold archive bytes per block."),
    ("gtron_nile_sync_soak_efficiency_derived_index_bytes_per_block", "soakEfficiencyDerivedIndexBytesPerBlock", "Selected soak-efficiency derived index bytes per block."),
    ("gtron_nile_sync_snapshot_profile_verify_files", "snapshotProfileVerifyFiles", "Whether snapshot manifest profile evidence verified files on disk."),
    ("gtron_nile_sync_snapshot_profile_verified_segments", "snapshotProfileVerifiedSegments", "Snapshot segment files verified by the manifest profiler."),
    ("gtron_nile_sync_snapshot_sidecar_share_milli", "snapshotSidecarShareMilli", "Snapshot sidecar share in milli-units."),
    ("gtron_nile_sync_snapshot_state_history_bytes", "snapshotStateHistoryBytes", "State-history snapshot bytes."),
    (
        "gtron_nile_sync_snapshot_state_history_compressed_segments",
        "snapshotStateHistoryCompressedSegments",
        "Block-compressed state-history snapshot segment count.",
    ),
    (
        "gtron_nile_sync_snapshot_state_history_compressed_bytes",
        "snapshotStateHistoryCompressedBytes",
        "Block-compressed state-history snapshot bytes.",
    ),
    (
        "gtron_nile_sync_snapshot_state_history_compressed_share_milli",
        "snapshotStateHistoryCompressedShareMilli",
        "State-history bytes stored in block-compressed segments in milli-units.",
    ),
    ("gtron_nile_sync_snapshot_point_tx_hash_lookup_bytes", "snapshotPointTxHashLookupBytes", "Snapshot bytes covered by the tx-hash point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_tx_hash_lookup_segments", "snapshotPointTxHashLookupSegments", "Snapshot segment count covered by the tx-hash point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_tx_hash_lookup_payload_bytes", "snapshotPointTxHashLookupPayloadBytes", "Snapshot payload bytes covered by the tx-hash point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_tx_hash_lookup_sidecar_bytes", "snapshotPointTxHashLookupSidecarBytes", "Snapshot sidecar bytes covered by the tx-hash point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_tx_hash_lookup_sidecar_share_milli", "snapshotPointTxHashLookupSidecarShareMilli", "Candidate-local sidecar share for the tx-hash point lookup candidate in milli-units."),
    ("gtron_nile_sync_snapshot_point_tx_hash_lookup_snapshot_share_milli", "snapshotPointTxHashLookupSnapshotShareMilli", "Snapshot-wide share for the tx-hash point lookup candidate in milli-units."),
    ("gtron_nile_sync_snapshot_point_event_log_index_bytes", "snapshotPointEventLogIndexBytes", "Snapshot bytes covered by the event-log point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_event_log_index_segments", "snapshotPointEventLogIndexSegments", "Snapshot segment count covered by the event-log point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_event_log_index_payload_bytes", "snapshotPointEventLogIndexPayloadBytes", "Snapshot payload bytes covered by the event-log point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_event_log_index_sidecar_bytes", "snapshotPointEventLogIndexSidecarBytes", "Snapshot sidecar bytes covered by the event-log point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_event_log_index_sidecar_share_milli", "snapshotPointEventLogIndexSidecarShareMilli", "Candidate-local sidecar share for the event-log point lookup candidate in milli-units."),
    ("gtron_nile_sync_snapshot_point_event_log_index_snapshot_share_milli", "snapshotPointEventLogIndexSnapshotShareMilli", "Snapshot-wide share for the event-log point lookup candidate in milli-units."),
    ("gtron_nile_sync_event_log_index_segments", "eventLogIndexSegments", "Active event-log-index sidecar segment count."),
    ("gtron_nile_sync_event_log_index_from_block", "eventLogIndexFromBlock", "Lowest block covered by active event-log-index sidecars."),
    ("gtron_nile_sync_event_log_index_to_block", "eventLogIndexToBlock", "Highest block covered by active event-log-index sidecars."),
    ("gtron_nile_sync_event_log_index_address_keys", "eventLogIndexAddressKeys", "Event-log-index address key count."),
    ("gtron_nile_sync_event_log_index_address_postings", "eventLogIndexAddressPostings", "Event-log-index address posting count."),
    ("gtron_nile_sync_event_log_index_address_avg_postings_milli", "eventLogIndexAddressAvgPostingsMilli", "Event-log-index average address postings per key in milli-units."),
    ("gtron_nile_sync_event_log_index_address_max_postings", "eventLogIndexAddressMaxPostings", "Event-log-index maximum address postings for one key."),
    ("gtron_nile_sync_event_log_index_address_singleton_keys", "eventLogIndexAddressSingletonKeys", "Event-log-index address keys with one posting."),
    ("gtron_nile_sync_event_log_index_address_multi_posting_keys", "eventLogIndexAddressMultiPostingKeys", "Event-log-index address keys with multiple postings."),
    ("gtron_nile_sync_event_log_index_topic_keys", "eventLogIndexTopicKeys", "Event-log-index topic key count."),
    ("gtron_nile_sync_event_log_index_topic_postings", "eventLogIndexTopicPostings", "Event-log-index topic posting count."),
    ("gtron_nile_sync_event_log_index_topic_avg_postings_milli", "eventLogIndexTopicAvgPostingsMilli", "Event-log-index average topic postings per key in milli-units."),
    ("gtron_nile_sync_event_log_index_topic_max_postings", "eventLogIndexTopicMaxPostings", "Event-log-index maximum topic postings for one key."),
    ("gtron_nile_sync_event_log_index_topic_singleton_keys", "eventLogIndexTopicSingletonKeys", "Event-log-index topic keys with one posting."),
    ("gtron_nile_sync_event_log_index_topic_multi_posting_keys", "eventLogIndexTopicMultiPostingKeys", "Event-log-index topic keys with multiple postings."),
    ("gtron_nile_sync_snapshot_point_state_history_accessor_bytes", "snapshotPointStateHistoryAccessorBytes", "Snapshot bytes covered by the state-history accessor point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_state_history_accessor_segments", "snapshotPointStateHistoryAccessorSegments", "Snapshot segment count covered by the state-history accessor point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_state_history_accessor_payload_bytes", "snapshotPointStateHistoryAccessorPayloadBytes", "Snapshot payload bytes covered by the state-history accessor point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_state_history_accessor_sidecar_bytes", "snapshotPointStateHistoryAccessorSidecarBytes", "Snapshot sidecar bytes covered by the state-history accessor point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_state_history_accessor_sidecar_share_milli", "snapshotPointStateHistoryAccessorSidecarShareMilli", "Candidate-local sidecar share for the state-history accessor point lookup candidate in milli-units."),
    ("gtron_nile_sync_snapshot_point_state_history_accessor_snapshot_share_milli", "snapshotPointStateHistoryAccessorSnapshotShareMilli", "Snapshot-wide share for the state-history accessor point lookup candidate in milli-units."),
    ("gtron_nile_sync_snapshot_point_latest_btree_bytes", "snapshotPointLatestBTreeBytes", "Snapshot bytes covered by the latest-BTree point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_latest_btree_segments", "snapshotPointLatestBTreeSegments", "Snapshot segment count covered by the latest-BTree point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_latest_btree_payload_bytes", "snapshotPointLatestBTreePayloadBytes", "Snapshot payload bytes covered by the latest-BTree point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_latest_btree_sidecar_bytes", "snapshotPointLatestBTreeSidecarBytes", "Snapshot sidecar bytes covered by the latest-BTree point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_latest_btree_sidecar_share_milli", "snapshotPointLatestBTreeSidecarShareMilli", "Candidate-local sidecar share for the latest-BTree point lookup candidate in milli-units."),
    ("gtron_nile_sync_snapshot_point_latest_btree_snapshot_share_milli", "snapshotPointLatestBTreeSnapshotShareMilli", "Snapshot-wide share for the latest-BTree point lookup candidate in milli-units."),
    ("gtron_nile_sync_snapshot_point_chain_freezer_accessor_bytes", "snapshotPointChainFreezerAccessorBytes", "Snapshot bytes covered by the chain-freezer accessor point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_chain_freezer_accessor_segments", "snapshotPointChainFreezerAccessorSegments", "Snapshot segment count covered by the chain-freezer accessor point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_chain_freezer_accessor_payload_bytes", "snapshotPointChainFreezerAccessorPayloadBytes", "Snapshot payload bytes covered by the chain-freezer accessor point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_chain_freezer_accessor_sidecar_bytes", "snapshotPointChainFreezerAccessorSidecarBytes", "Snapshot sidecar bytes covered by the chain-freezer accessor point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_chain_freezer_accessor_sidecar_share_milli", "snapshotPointChainFreezerAccessorSidecarShareMilli", "Candidate-local sidecar share for the chain-freezer accessor point lookup candidate in milli-units."),
    ("gtron_nile_sync_snapshot_point_chain_freezer_accessor_snapshot_share_milli", "snapshotPointChainFreezerAccessorSnapshotShareMilli", "Snapshot-wide share for the chain-freezer accessor point lookup candidate in milli-units."),
    ("gtron_nile_sync_snapshot_point_code_domain_bytes", "snapshotPointCodeDomainBytes", "Snapshot bytes covered by the CodeDomain point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_code_domain_segments", "snapshotPointCodeDomainSegments", "Snapshot segment count covered by the CodeDomain point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_code_domain_payload_bytes", "snapshotPointCodeDomainPayloadBytes", "Snapshot payload bytes covered by the CodeDomain point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_code_domain_sidecar_bytes", "snapshotPointCodeDomainSidecarBytes", "Snapshot sidecar bytes covered by the CodeDomain point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_code_domain_sidecar_share_milli", "snapshotPointCodeDomainSidecarShareMilli", "Candidate-local sidecar share for the CodeDomain point lookup candidate in milli-units."),
    ("gtron_nile_sync_snapshot_point_code_domain_snapshot_share_milli", "snapshotPointCodeDomainSnapshotShareMilli", "Snapshot-wide share for the CodeDomain point lookup candidate in milli-units."),
    ("gtron_nile_sync_snapshot_point_commitment_snapshot_bytes", "snapshotPointCommitmentSnapshotBytes", "Snapshot bytes covered by the commitment-snapshot point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_commitment_snapshot_segments", "snapshotPointCommitmentSnapshotSegments", "Snapshot segment count covered by the commitment-snapshot point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_commitment_snapshot_payload_bytes", "snapshotPointCommitmentSnapshotPayloadBytes", "Snapshot payload bytes covered by the commitment-snapshot point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_commitment_snapshot_sidecar_bytes", "snapshotPointCommitmentSnapshotSidecarBytes", "Snapshot sidecar bytes covered by the commitment-snapshot point lookup candidate."),
    ("gtron_nile_sync_snapshot_point_commitment_snapshot_sidecar_share_milli", "snapshotPointCommitmentSnapshotSidecarShareMilli", "Candidate-local sidecar share for the commitment-snapshot point lookup candidate in milli-units."),
    ("gtron_nile_sync_snapshot_point_commitment_snapshot_snapshot_share_milli", "snapshotPointCommitmentSnapshotSnapshotShareMilli", "Snapshot-wide share for the commitment-snapshot point lookup candidate in milli-units."),
    ("gtron_nile_sync_signed_cold_prune", "signedColdPrune", "Whether signed cold-prune evidence is present."),
    ("gtron_nile_sync_cold_freezer_to_block", "coldFreezerToBlock", "Highest block covered by cold freezer segments."),
    ("gtron_nile_sync_derived_index_to_block", "derivedIndexToBlock", "Highest block covered by sampled cold derived-index sidecars."),
    ("gtron_nile_sync_freezer_rpc_available", "freezerRpcAvailable", "Whether gtron_freezerStatus reports an available freezer backend."),
    ("gtron_nile_sync_freezer_rpc_has_frozen", "freezerRpcHasFrozen", "Whether gtron_freezerStatus reports frozen ancient data."),
    ("gtron_nile_sync_freezer_rpc_frozen_min", "freezerRpcFrozenMin", "Lowest frozen block reported by gtron_freezerStatus."),
    ("gtron_nile_sync_freezer_rpc_frozen_max", "freezerRpcFrozenMax", "Highest frozen block reported by gtron_freezerStatus."),
    ("gtron_nile_sync_freezer_rpc_bodies_count", "freezerRpcBodiesCount", "Ancient freezer bodies table count reported by gtron_freezerStatus."),
    ("gtron_nile_sync_freezer_rpc_tx_infos_count", "freezerRpcTxInfosCount", "Ancient freezer tx_infos table count reported by gtron_freezerStatus."),
    ("gtron_nile_sync_freezer_rpc_state_roots_count", "freezerRpcStateRootsCount", "Ancient freezer state_roots table count reported by gtron_freezerStatus."),
    ("gtron_nile_sync_freezer_rpc_bodies_size_bytes", "freezerRpcBodiesSizeBytes", "Ancient freezer bodies table visible bytes reported by gtron_freezerStatus."),
    ("gtron_nile_sync_freezer_rpc_tx_infos_size_bytes", "freezerRpcTxInfosSizeBytes", "Ancient freezer tx_infos table visible bytes reported by gtron_freezerStatus."),
    ("gtron_nile_sync_freezer_rpc_state_roots_size_bytes", "freezerRpcStateRootsSizeBytes", "Ancient freezer state_roots table visible bytes reported by gtron_freezerStatus."),
    ("gtron_nile_sync_freezer_rpc_stage_block", "freezerRpcStageBlock", "ChainFreezer stage block reported by gtron_freezerStatus."),
    ("gtron_nile_sync_freezer_rpc_stage_hash_bound", "freezerRpcStageHashBound", "Whether gtron_freezerStatus reports a hash-bound ChainFreezer stage."),
    ("gtron_nile_sync_freezer_rpc_physical_head", "freezerRpcPhysicalHead", "Physical freezer head reported by gtron_freezerStatus."),
    ("gtron_nile_sync_freezer_rpc_physical_tail", "freezerRpcPhysicalTail", "Physical freezer tail reported by gtron_freezerStatus."),
    ("gtron_nile_sync_freezer_rpc_physical_table_count", "freezerRpcPhysicalTableCount", "Physical freezer table count reported by gtron_freezerStatus."),
    ("gtron_nile_sync_freezer_rpc_physical_visible_size_bytes", "freezerRpcPhysicalVisibleSizeBytes", "Total visible freezer table bytes reported by gtron_freezerStatus."),
    ("gtron_nile_sync_freezer_rpc_physical_hidden_size_bytes", "freezerRpcPhysicalHiddenSizeBytes", "Total hidden/pruned freezer table bytes reported by gtron_freezerStatus."),
    ("gtron_nile_sync_freezer_rpc_physical_repair_applied", "freezerRpcPhysicalRepairApplied", "Whether gtron_freezerStatus reports a freezer repair marker."),
    ("gtron_nile_sync_chain_lookup_prune_to_block", "chainLookupPruneToBlock", "Highest block whose hot chain lookup rows were pruned."),
    ("gtron_nile_sync_tail_pruned_through_block", "tailPrunedThroughBlock", "Highest active ancient block physically tail-pruned."),
    ("gtron_nile_sync_tail_pruned_files", "tailPrunedFiles", "Active ancient tail files physically pruned."),
    ("gtron_nile_sync_balance_trace_prune_to_block", "balanceTracePruneToBlock", "Highest block whose hot balance trace rows were pruned."),
    ("gtron_nile_sync_section_bloom_prune_to_section", "sectionBloomPruneToSection", "Highest section whose hot bloom rows were pruned."),
    ("gtron_nile_sync_archive_api_checks", "archiveApiChecks", "Historical archive API probe check count."),
    ("gtron_nile_sync_archive_api_block", "archiveApiBlock", "Historical archive API probe block number."),
    ("gtron_nile_sync_archive_api_depth_blocks", "archiveApiDepthBlocks", "Historical archive API probe depth below sampled head."),
    ("gtron_nile_sync_archive_api_failures", "archiveApiFailures", "Historical archive API probe failures."),
    ("gtron_nile_sync_offline_db_check_exit", "offlineDbCheckExit", "Offline DB check process exit code."),
)

SAMPLE_PROMETHEUS_SKIP_NEGATIVE_FIELDS = {
    "syncLogPhaseCursorCompletedPhases",
    "syncLogPhaseCursorScheduledPhases",
    "syncLogPhaseCursorIncompletePhases",
    "syncLogPhaseCursorCompletedTasks",
    "syncLogPhaseCursorScheduledTasks",
    "syncLogPhaseCursorCurrentTaskIndex",
    "syncLogPhaseCursorCurrentTaskCount",
    "syncLogPhaseCursorCurrentTaskRemaining",
    "syncLogPhaseCursorCurrentFromBlock",
    "syncLogPhaseCursorCurrentToBlock",
    "syncLogPhaseCursorNextBlock",
    "derivedIndexToBlock",
    "eventLogIndexFromBlock",
    "eventLogIndexToBlock",
}

ARCHIVE_API_BASE_METHODS = (
    "eth_getBlockByNumber",
    "eth_getBlockByHash",
    "eth_getBlockTransactionCountByNumber",
    "eth_getBlockTransactionCountByHash",
    "eth_getUncleCountByBlockNumber",
    "eth_getUncleCountByBlockHash",
    "eth_getUncleByBlockNumberAndIndex",
    "eth_getUncleByBlockHashAndIndex",
    "eth_getBlockReceipts",
    "eth_getBalance",
    "eth_getCode",
    "eth_getStorageAt",
    "eth_getLogs",
)

ARCHIVE_API_FILTERED_LOG_METHODS = (
    "eth_getLogsFiltered",
)

ARCHIVE_API_CALL_METHODS = (
    "eth_call",
    "debug_traceCall",
    "eth_estimateGas",
)

ARCHIVE_API_TX_METHODS = (
    "eth_getTransactionByHash",
    "eth_getTransactionReceipt",
    "eth_getTransactionByBlockNumberAndIndex",
    "eth_getTransactionByBlockHashAndIndex",
)

ARCHIVE_API_TRACE_TRANSACTION_METHODS = (
    "debug_traceTransaction",
)

ARCHIVE_API_TRACE_BLOCK_METHODS = (
    "debug_traceBlockByNumber",
    "debug_traceBlockByHash",
)

def prometheus_escape(value):
    return str(value).replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')

def prometheus_labels(row, extra=None):
    labels = {
        "datadir": row.get("datadir", ""),
        "network": row.get("network", ""),
        "mode": row.get("mode", ""),
        "label": row.get("label", ""),
    }
    if extra:
        labels.update(extra)
    return "{" + ",".join(f'{key}="{prometheus_escape(labels[key])}"' for key in sorted(labels)) + "}"

def prometheus_number(row, field):
    value = row.get(field)
    if isinstance(value, bool):
        return 1.0 if value else 0.0
    try:
        return float(value)
    except (TypeError, ValueError):
        return None

def append_prometheus_gauge(lines, name, help_text, labels, value):
    lines.append(f"# HELP {name} {help_text}")
    lines.append(f"# TYPE {name} gauge")
    lines.append(f"{name}{labels} {value:g}")

def full_staged_sync_stage_verified(stage, verification):
    if stage == "SyncInventory":
        return verification == "unbound"
    if stage in {"SyncBodies", "SyncBodiesReady"}:
        return verification in {"staged", "canonical"}
    return verification == "canonical"

def append_full_staged_sync_prometheus(lines, row):
    status = str(row.get("fullStagedSyncStatus", "unknown")).lower()
    append_prometheus_gauge(
        lines,
        "gtron_nile_sync_full_staged_sync_status",
        "Full staged-sync status: 0=caught-up, 1=catching-up, 2=missing-stage, 3=hash-issue, 4=unverified-stage, 5=pipeline-violation, 6=unknown/other.",
        prometheus_labels(row, {"status": status}),
        FULL_STAGED_SYNC_STATUS_VALUES.get(status, FULL_STAGED_SYNC_STATUS_VALUES["unknown"]),
    )
    bottleneck = str(row.get("fullStagedSyncBottleneck", ""))
    if bottleneck:
        append_prometheus_gauge(
            lines,
            "gtron_nile_sync_full_staged_sync_bottleneck",
            "Current full staged-sync bottleneck, exposed as a labelled gauge.",
            prometheus_labels(row, {"bottleneck": bottleneck}),
            1,
        )
    details = row.get("fullStagedSyncStageDetails")
    if not isinstance(details, list) or not details:
        return
    lines.extend(
        [
            "# HELP gtron_nile_sync_full_staged_sync_stage_block Full staged-sync stage block from stage-status evidence.",
            "# TYPE gtron_nile_sync_full_staged_sync_stage_block gauge",
            "# HELP gtron_nile_sync_full_staged_sync_stage_present Whether a required full staged-sync stage is present.",
            "# TYPE gtron_nile_sync_full_staged_sync_stage_present gauge",
            "# HELP gtron_nile_sync_full_staged_sync_stage_verified Whether a required full staged-sync stage has acceptable hash verification evidence.",
            "# TYPE gtron_nile_sync_full_staged_sync_stage_verified gauge",
        ]
    )
    for detail in details:
        if not isinstance(detail, dict):
            continue
        stage = str(detail.get("stage", ""))
        field = str(detail.get("field", ""))
        if not stage or not field:
            continue
        labels = prometheus_labels(row, {"stage": stage, "field": field})
        block = prometheus_number(detail, "block")
        if block is not None:
            lines.append(f"gtron_nile_sync_full_staged_sync_stage_block{labels} {block:g}")
        present = 1 if bool(detail.get("present")) else 0
        lines.append(f"gtron_nile_sync_full_staged_sync_stage_present{labels} {present:g}")
        verification = str(detail.get("verified", ""))
        verified_labels = prometheus_labels(
            row,
            {"stage": stage, "field": field, "verification": verification},
        )
        verified = 1 if full_staged_sync_stage_verified(stage, verification) else 0
        lines.append(f"gtron_nile_sync_full_staged_sync_stage_verified{verified_labels} {verified:g}")

def append_stage_status_prometheus(lines, row):
    source = str(row.get("stageStatusSource", "unknown")).lower()
    append_prometheus_gauge(
        lines,
        "gtron_nile_sync_stage_status_source",
        "Stage-status evidence source: 0=skipped, 1=file, 2=rpc, 3=unknown/other.",
        prometheus_labels(row, {"source": source}),
        STAGE_STATUS_SOURCE_VALUES.get(source, STAGE_STATUS_SOURCE_VALUES["unknown"]),
    )
    status = str(row.get("stageStatusFileStatus", "unknown")).lower()
    append_prometheus_gauge(
        lines,
        "gtron_nile_sync_stage_status_collection_status",
        "Stage-status collection status: 0=ok, 1=skipped, 2=missing, 3=rpc-error, 4=rpc-invalid, 5=unknown/other.",
        prometheus_labels(row, {"status": status}),
        STAGE_STATUS_COLLECTION_STATUS_VALUES.get(status, STAGE_STATUS_COLLECTION_STATUS_VALUES["unknown"]),
    )

def archive_api_method_set(row, field):
    values = row.get(field)
    if not isinstance(values, list):
        return set()
    return {str(value) for value in values}

def archive_api_expected_methods(row, successful_methods):
    expected = list(ARCHIVE_API_BASE_METHODS)
    if any(method in successful_methods for method in ARCHIVE_API_FILTERED_LOG_METHODS):
        expected.extend(ARCHIVE_API_FILTERED_LOG_METHODS)
    if row.get("archiveApiCallProbe") or any(method in successful_methods for method in ARCHIVE_API_CALL_METHODS):
        expected.extend(ARCHIVE_API_CALL_METHODS)
    if row.get("archiveApiTxProbe") or any(method in successful_methods for method in ARCHIVE_API_TX_METHODS + ARCHIVE_API_TRACE_TRANSACTION_METHODS):
        expected.extend(ARCHIVE_API_TX_METHODS)
    if row.get("archiveApiTraceTransactionProbe") or any(method in successful_methods for method in ARCHIVE_API_TRACE_TRANSACTION_METHODS):
        expected.extend(ARCHIVE_API_TRACE_TRANSACTION_METHODS)
    if row.get("archiveApiTraceBlockProbe") or any(method in successful_methods for method in ARCHIVE_API_TRACE_BLOCK_METHODS):
        expected.extend(ARCHIVE_API_TRACE_BLOCK_METHODS)
    return expected

def append_archive_api_prometheus(lines, row):
    if str(row.get("archiveApiStatus", "not-run")) == "not-run":
        return
    successful_methods = archive_api_method_set(row, "archiveApiMethods")
    successful_tx_methods = archive_api_method_set(row, "archiveApiTxMethods")
    method_metric = "gtron_nile_sync_archive_api_method_success"
    lines.append(f"# HELP {method_metric} Whether an expected historical archive API method probe succeeded.")
    lines.append(f"# TYPE {method_metric} gauge")
    for method in archive_api_expected_methods(row, successful_methods):
        value = 1 if method in successful_methods else 0
        lines.append(f'{method_metric}{prometheus_labels(row, {"method": method})} {value:g}')
    if row.get("archiveApiTxProbe"):
        tx_metric = "gtron_nile_sync_archive_api_tx_method_success"
        lines.append(f"# HELP {tx_metric} Whether an expected transaction-level historical archive API method probe succeeded.")
        lines.append(f"# TYPE {tx_metric} gauge")
        expected_tx_methods = list(ARCHIVE_API_TX_METHODS)
        if row.get("archiveApiTraceTransactionProbe") or any(method in successful_tx_methods for method in ARCHIVE_API_TRACE_TRANSACTION_METHODS):
            expected_tx_methods.extend(ARCHIVE_API_TRACE_TRANSACTION_METHODS)
        for method in expected_tx_methods:
            value = 1 if method in successful_tx_methods else 0
            lines.append(f'{tx_metric}{prometheus_labels(row, {"method": method})} {value:g}')

def write_sample_prometheus(path, row):
    if not path:
        return "skipped"
    lines = []
    sample_status = str(row.get("sampleStatus", "unknown")).lower()
    append_prometheus_gauge(
        lines,
        "gtron_nile_sync_sample_status",
        "Sample status: 0=ok, 1=height-mismatch, 2=http-error, 3=unknown/other.",
        prometheus_labels(row, {"status": sample_status}),
        SAMPLE_STATUS_VALUES.get(sample_status, SAMPLE_STATUS_VALUES["unknown"]),
    )
    health = str(row.get("soakHealthStatus", "unknown")).lower()
    append_prometheus_gauge(
        lines,
        "gtron_nile_sync_soak_health_status",
        "Soak health status: 0=ok, 1=warning, 2=critical, 3=unknown/other.",
        prometheus_labels(row, {"status": health}),
        SOAK_HEALTH_STATUS_VALUES.get(health, SOAK_HEALTH_STATUS_VALUES["unknown"]),
    )
    for metric, field, help_text in SAMPLE_PROMETHEUS_NUMERIC_FIELDS:
        value = prometheus_number(row, field)
        if value is None:
            continue
        if field in SAMPLE_PROMETHEUS_SKIP_NEGATIVE_FIELDS and value < 0:
            continue
        append_prometheus_gauge(lines, metric, help_text, prometheus_labels(row), value)
    append_stage_status_prometheus(lines, row)
    append_full_staged_sync_prometheus(lines, row)
    append_archive_api_prometheus(lines, row)
    if "stageStalled" in row:
        append_prometheus_gauge(
            lines,
            "gtron_nile_sync_stage_stalled",
            "Whether the sampler detected a stalled sync or storage stage.",
            prometheus_labels(row),
            1 if bool(row.get("stageStalled")) else 0,
        )
    try:
        resolved = Path(path)
        if resolved.parent:
            resolved.parent.mkdir(parents=True, exist_ok=True)
        resolved.write_text("\n".join(lines) + "\n", encoding="utf-8")
    except OSError:
        return "error"
    return "ok"

# params/nile.go NileGenesisHash. Pruned nodes may not serve block zero.
genesis_sources = []
if network == "nile":
    expected = "0000000000000000d698d4192c56cb6be724a558448e2684802de4d6cd8690dc"
    wallet = load_json(Path(nowblock_path).with_name("genesis.json"))
    rpc, _, _, _ = jsonrpc_call_detailed(jsonrpc, "eth_getBlockByNumber", ["0x0", False])
    for source, block, field in (("wallet", wallet, "blockID"), ("jsonrpc", rpc, "hash")):
        value = block.get(field) if isinstance(block, dict) else None
        if value:
            if str(value).lower().removeprefix("0x") != expected:
                raise SystemExit(f"{source} genesis does not match Nile")
            genesis_sources.append(source)
nowblock = load_json(nowblock_path)
nodeinfo = load_json(nodeinfo_path)
nodes = load_json(nodes_path)
raw = nowblock.get("block_header", {}).get("raw_data", {})
height = int(raw.get("number", 0) or 0)
block_id = str(nowblock.get("blockID", ""))
nodeinfo_current = int(nodeinfo.get("currentBlock", 0) or 0)
peers = len(nodes.get("nodes", []) or [])
archive_api = archive_api_probe_values(
    archive_api_probe,
    jsonrpc,
    height,
    archive_api_block,
    archive_api_address,
    archive_api_storage_slot,
    archive_api_call_data,
    archive_api_trace_transaction,
    archive_api_trace_block,
    archive_api_expected_balance,
    archive_api_expected_code,
    archive_api_expected_storage,
    archive_api_fixture_file,
    archive_api_timeout,
)
freezer_status = parse_freezer_status(freezer_status_rpc, jsonrpc)
now = int(time.time())
start = int(start_unix)
elapsed = now - start if start > 0 and now >= start else -1
blocks_per_second = float(height) / elapsed if elapsed > 0 and height > 0 else 0.0
blocks_per_minute = blocks_per_second * 60.0
alerts_text = Path(storage_alerts_path).read_text(encoding="utf-8", errors="replace")
alerts = parse_alerts(alerts_text)
stages = parse_stage_status(stage_status_path, stage_status_rpc, jsonrpc)
sync_log = parse_sync_log(sync_log_path)
process = read_process_stats(pid_file)
debug_metrics = parse_debug_metrics(debug_metrics_url, debug_metrics_path, debug_metrics_status)
height_delta = nodeinfo_current - height if nodeinfo_current > 0 and height > 0 else 0
sync_target_height = max(height, nodeinfo_current)
sync_target_lag_blocks = sync_target_height - height if sync_target_height > height else 0
total = int(total_bytes)
chaindata = int(chaindata_bytes)
ancient = int(ancient_bytes)
snapshot = int(snapshot_bytes)
journal = int(journal_bytes)
replay = int(replay_bytes)
chaindata_files = chaindata_file_stats(datadir)
ancient_tables = ancient_table_stats(datadir)
snapshot_buckets = snapshot_bucket_stats(datadir)
derived_index, derived_index_files = snapshot_derived_index_stats(datadir)
snapshot_profile = snapshot_manifest_profile_stats(datadir, snapshot_profile_script)
cold_archive = ancient + snapshot
datadir_other = total - chaindata - ancient - snapshot - journal - replay
bytes_per_block = float(total) / height if height > 0 else 0.0
chaindata_bytes_per_block = float(chaindata) / height if height > 0 else 0.0
cold_archive_bytes_per_block = float(cold_archive) / height if height > 0 else 0.0
derived_index_bytes_per_block = float(derived_index) / height if height > 0 else 0.0
cold_to_hot_ratio = float(cold_archive) / chaindata if chaindata > 0 else 0.0
derived_index_to_hot_ratio = float(derived_index) / chaindata if chaindata > 0 else 0.0
derived_index_snapshot_ratio = float(derived_index) / snapshot if snapshot > 0 else 0.0
cold_archive_datadir_share = ratio(cold_archive, total)
derived_index_cold_archive_ratio = ratio(derived_index, cold_archive)
chaindata_sst_to_hot_ratio = ratio(chaindata_files["sst"]["bytes"], chaindata)
chaindata_wal_to_hot_ratio = ratio(chaindata_files["wal"]["bytes"], chaindata)
chaindata_wal_to_sst_ratio = ratio(chaindata_files["wal"]["bytes"], chaindata_files["sst"]["bytes"])
previous = load_previous_sample(output)
previous_unix = number(previous, "unix", 0)
previous_height = number(previous, "height", 0)
interval_seconds = now - previous_unix if previous_unix > 0 and now >= previous_unix else -1
interval_blocks = height - previous_height if interval_seconds > 0 and height >= previous_height else 0
interval_blocks_per_second = float(interval_blocks) / interval_seconds if interval_seconds > 0 else 0.0
sync_eta_seconds = eta_seconds(sync_target_lag_blocks, blocks_per_second)
interval_sync_eta_seconds = eta_seconds(sync_target_lag_blocks, interval_blocks_per_second)
datadir_bytes_delta = total - number(previous, "datadirBytes", total) if interval_seconds > 0 else 0
chaindata_bytes_delta = chaindata - number(previous, "chaindataBytes", chaindata) if interval_seconds > 0 else 0
ancient_bytes_delta = ancient - number(previous, "ancientBytes", ancient) if interval_seconds > 0 else 0
snapshot_bytes_delta = snapshot - number(previous, "snapshotBytes", snapshot) if interval_seconds > 0 else 0
journal_bytes_delta = journal - number(previous, "journalBytes", journal) if interval_seconds > 0 else 0
replay_bytes_delta = replay - number(previous, "replayBytes", replay) if interval_seconds > 0 else 0
cold_archive_bytes_delta = cold_archive - number(previous, "coldArchiveBytes", cold_archive) if interval_seconds > 0 else 0
derived_index_bytes_delta = derived_index - number(previous, "derivedIndexBytes", derived_index) if interval_seconds > 0 else 0
positive_hot_growth_bytes = nonnegative(chaindata_bytes_delta)
positive_cold_archive_growth_bytes = nonnegative(cold_archive_bytes_delta)
positive_ancient_growth_bytes = nonnegative(ancient_bytes_delta)
positive_snapshot_growth_bytes = nonnegative(snapshot_bytes_delta)
positive_derived_index_growth_bytes = nonnegative(derived_index_bytes_delta)
interval_cold_to_hot_growth_ratio = ratio(positive_cold_archive_growth_bytes, positive_hot_growth_bytes)
interval_ancient_to_hot_growth_ratio = ratio(positive_ancient_growth_bytes, positive_hot_growth_bytes)
interval_snapshot_to_hot_growth_ratio = ratio(positive_snapshot_growth_bytes, positive_hot_growth_bytes)
interval_derived_index_to_hot_growth_ratio = ratio(positive_derived_index_growth_bytes, positive_hot_growth_bytes)
ancient_bodies_bytes_delta = ancient_tables["bodies"]["bytes"] - number(previous, "ancientBodiesBytes", ancient_tables["bodies"]["bytes"]) if interval_seconds > 0 else 0
ancient_tx_infos_bytes_delta = ancient_tables["txInfos"]["bytes"] - number(previous, "ancientTxInfosBytes", ancient_tables["txInfos"]["bytes"]) if interval_seconds > 0 else 0
ancient_state_roots_bytes_delta = ancient_tables["stateRoots"]["bytes"] - number(previous, "ancientStateRootsBytes", ancient_tables["stateRoots"]["bytes"]) if interval_seconds > 0 else 0
ancient_other_bytes_delta = ancient_tables["other"]["bytes"] - number(previous, "ancientOtherBytes", ancient_tables["other"]["bytes"]) if interval_seconds > 0 else 0
snapshot_root_bytes_delta = snapshot_buckets["root"]["bytes"] - number(previous, "snapshotRootBytes", snapshot_buckets["root"]["bytes"]) if interval_seconds > 0 else 0
snapshot_latest_bytes_delta = snapshot_buckets["latest"]["bytes"] - number(previous, "snapshotLatestBytes", snapshot_buckets["latest"]["bytes"]) if interval_seconds > 0 else 0
snapshot_history_bytes_delta = snapshot_buckets["history"]["bytes"] - number(previous, "snapshotHistoryBytes", snapshot_buckets["history"]["bytes"]) if interval_seconds > 0 else 0
snapshot_chain_bytes_delta = snapshot_buckets["chain"]["bytes"] - number(previous, "snapshotChainBytes", snapshot_buckets["chain"]["bytes"]) if interval_seconds > 0 else 0
snapshot_log_bytes_delta = snapshot_buckets["log"]["bytes"] - number(previous, "snapshotLogBytes", snapshot_buckets["log"]["bytes"]) if interval_seconds > 0 else 0
snapshot_trace_bytes_delta = snapshot_buckets["trace"]["bytes"] - number(previous, "snapshotTraceBytes", snapshot_buckets["trace"]["bytes"]) if interval_seconds > 0 else 0
snapshot_commitment_bytes_delta = snapshot_buckets["commitment"]["bytes"] - number(previous, "snapshotCommitmentBytes", snapshot_buckets["commitment"]["bytes"]) if interval_seconds > 0 else 0
snapshot_retired_bytes_delta = snapshot_buckets["retired"]["bytes"] - number(previous, "snapshotRetiredDirectoryBytes", snapshot_buckets["retired"]["bytes"]) if interval_seconds > 0 else 0
snapshot_other_bytes_delta = snapshot_buckets["other"]["bytes"] - number(previous, "snapshotOtherBytes", snapshot_buckets["other"]["bytes"]) if interval_seconds > 0 else 0
chaindata_sst_bytes_delta = chaindata_files["sst"]["bytes"] - number(previous, "chaindataSSTBytes", chaindata_files["sst"]["bytes"]) if interval_seconds > 0 else 0
chaindata_wal_bytes_delta = chaindata_files["wal"]["bytes"] - number(previous, "chaindataWALBytes", chaindata_files["wal"]["bytes"]) if interval_seconds > 0 else 0
chaindata_log_bytes_delta = chaindata_files["log"]["bytes"] - number(previous, "chaindataLogBytes", chaindata_files["log"]["bytes"]) if interval_seconds > 0 else 0
chaindata_manifest_bytes_delta = chaindata_files["manifest"]["bytes"] - number(previous, "chaindataManifestBytes", chaindata_files["manifest"]["bytes"]) if interval_seconds > 0 else 0
chaindata_options_bytes_delta = chaindata_files["options"]["bytes"] - number(previous, "chaindataOptionsBytes", chaindata_files["options"]["bytes"]) if interval_seconds > 0 else 0
chaindata_other_bytes_delta = chaindata_files["other"]["bytes"] - number(previous, "chaindataOtherBytes", chaindata_files["other"]["bytes"]) if interval_seconds > 0 else 0
datadir_other_bytes_delta = datadir_bytes_delta - chaindata_bytes_delta - ancient_bytes_delta - snapshot_bytes_delta - journal_bytes_delta - replay_bytes_delta if interval_seconds > 0 else 0
top_level_growth_candidates = [
    ("chaindata", chaindata_bytes_delta),
    ("ancient", ancient_bytes_delta),
    ("snapshot", snapshot_bytes_delta),
    ("journal", journal_bytes_delta),
    ("replay", replay_bytes_delta),
    ("other", datadir_other_bytes_delta),
]
interval_positive_disk_growth_bytes = int(sum(nonnegative(value) for _, value in top_level_growth_candidates))
interval_disk_growth_primary, interval_disk_growth_primary_bytes, interval_disk_growth_primary_share = disk_growth_primary(
    top_level_growth_candidates,
    interval_positive_disk_growth_bytes,
)
detailed_growth_candidates = [
    ("chaindata.sst", chaindata_sst_bytes_delta),
    ("chaindata.wal", chaindata_wal_bytes_delta),
    ("chaindata.log", chaindata_log_bytes_delta),
    ("chaindata.manifest", chaindata_manifest_bytes_delta),
    ("chaindata.options", chaindata_options_bytes_delta),
    ("chaindata.other", chaindata_other_bytes_delta),
    ("ancient.bodies", ancient_bodies_bytes_delta),
    ("ancient.txInfos", ancient_tx_infos_bytes_delta),
    ("ancient.stateRoots", ancient_state_roots_bytes_delta),
    ("ancient.other", ancient_other_bytes_delta),
    ("snapshot.root", snapshot_root_bytes_delta),
    ("snapshot.latest", snapshot_latest_bytes_delta),
    ("snapshot.history", snapshot_history_bytes_delta),
    ("snapshot.chain", snapshot_chain_bytes_delta),
    ("snapshot.log", snapshot_log_bytes_delta),
    ("snapshot.trace", snapshot_trace_bytes_delta),
    ("snapshot.commitment", snapshot_commitment_bytes_delta),
    ("snapshot.retired", snapshot_retired_bytes_delta),
    ("snapshot.other", snapshot_other_bytes_delta),
    ("journal", journal_bytes_delta),
    ("replay", replay_bytes_delta),
    ("datadir.other", datadir_other_bytes_delta),
]
interval_detailed_positive_disk_growth_bytes = int(sum(nonnegative(value) for _, value in detailed_growth_candidates))
interval_disk_growth_primary_detailed, interval_disk_growth_primary_detailed_bytes, interval_disk_growth_primary_detailed_share = disk_growth_primary(
    detailed_growth_candidates,
    interval_detailed_positive_disk_growth_bytes,
)
current_detailed_disk_candidates = [
    ("chaindata.sst", chaindata_files["sst"]["bytes"]),
    ("chaindata.wal", chaindata_files["wal"]["bytes"]),
    ("chaindata.log", chaindata_files["log"]["bytes"]),
    ("chaindata.manifest", chaindata_files["manifest"]["bytes"]),
    ("chaindata.options", chaindata_files["options"]["bytes"]),
    ("chaindata.other", chaindata_files["other"]["bytes"]),
    ("ancient.bodies", ancient_tables["bodies"]["bytes"]),
    ("ancient.txInfos", ancient_tables["txInfos"]["bytes"]),
    ("ancient.stateRoots", ancient_tables["stateRoots"]["bytes"]),
    ("ancient.other", ancient_tables["other"]["bytes"]),
    ("snapshot.root", snapshot_buckets["root"]["bytes"]),
    ("snapshot.latest", snapshot_buckets["latest"]["bytes"]),
    ("snapshot.history", snapshot_buckets["history"]["bytes"]),
    ("snapshot.chain", snapshot_buckets["chain"]["bytes"]),
    ("snapshot.log", snapshot_buckets["log"]["bytes"]),
    ("snapshot.trace", snapshot_buckets["trace"]["bytes"]),
    ("snapshot.commitment", snapshot_buckets["commitment"]["bytes"]),
    ("snapshot.retired", snapshot_buckets["retired"]["bytes"]),
    ("snapshot.other", snapshot_buckets["other"]["bytes"]),
    ("journal", journal),
    ("replay", replay),
    ("datadir.other", datadir_other),
]
current_detailed_positive_disk_bytes = int(sum(nonnegative(value) for _, value in current_detailed_disk_candidates))
current_disk_primary_detailed, current_disk_primary_detailed_bytes, current_disk_primary_detailed_share = disk_growth_primary(
    current_detailed_disk_candidates,
    current_detailed_positive_disk_bytes,
)
datadir_bytes_per_second = float(datadir_bytes_delta) / interval_seconds if interval_seconds > 0 else 0.0
chaindata_bytes_per_second = float(chaindata_bytes_delta) / interval_seconds if interval_seconds > 0 else 0.0
chaindata_sst_bytes_per_second = float(chaindata_sst_bytes_delta) / interval_seconds if interval_seconds > 0 else 0.0
chaindata_wal_bytes_per_second = float(chaindata_wal_bytes_delta) / interval_seconds if interval_seconds > 0 else 0.0
cold_archive_bytes_per_second = float(cold_archive_bytes_delta) / interval_seconds if interval_seconds > 0 else 0.0
derived_index_bytes_per_second = float(derived_index_bytes_delta) / interval_seconds if interval_seconds > 0 else 0.0
journal_bytes_per_second = float(journal_bytes_delta) / interval_seconds if interval_seconds > 0 else 0.0
replay_bytes_per_second = float(replay_bytes_delta) / interval_seconds if interval_seconds > 0 else 0.0
datadir_other_bytes_per_second = float(datadir_other_bytes_delta) / interval_seconds if interval_seconds > 0 else 0.0
datadir_bytes_per_interval_block = float(datadir_bytes_delta) / interval_blocks if interval_blocks > 0 else 0.0
chaindata_bytes_per_interval_block = float(chaindata_bytes_delta) / interval_blocks if interval_blocks > 0 else 0.0
chaindata_sst_bytes_per_interval_block = float(chaindata_sst_bytes_delta) / interval_blocks if interval_blocks > 0 else 0.0
chaindata_wal_bytes_per_interval_block = float(chaindata_wal_bytes_delta) / interval_blocks if interval_blocks > 0 else 0.0
ancient_bytes_per_interval_block = float(ancient_bytes_delta) / interval_blocks if interval_blocks > 0 else 0.0
snapshot_bytes_per_interval_block = float(snapshot_bytes_delta) / interval_blocks if interval_blocks > 0 else 0.0
cold_archive_bytes_per_interval_block = float(cold_archive_bytes_delta) / interval_blocks if interval_blocks > 0 else 0.0
derived_index_bytes_per_interval_block = float(derived_index_bytes_delta) / interval_blocks if interval_blocks > 0 else 0.0
journal_bytes_per_interval_block = float(journal_bytes_delta) / interval_blocks if interval_blocks > 0 else 0.0
replay_bytes_per_interval_block = float(replay_bytes_delta) / interval_blocks if interval_blocks > 0 else 0.0
datadir_other_bytes_per_interval_block = float(datadir_other_bytes_delta) / interval_blocks if interval_blocks > 0 else 0.0
stage_sync_finish_head_lag = lag(height, stages.get("stageSyncFinish", -1))
stage_sync_inventory_target_lag = lag(sync_target_height, stages.get("stageSyncInventory", -1))
stage_sync_bodies_head_lag = lag(height, stages.get("stageSyncBodies", -1))
stage_sync_bodies_ready_head_lag = lag(height, stages.get("stageSyncBodiesReady", -1))
stage_sync_import_head_lag = lag(height, stages.get("stageSyncImport", -1))
stage_sync_execution_head_lag = lag(height, stages.get("stageSyncExecution", -1))
stage_sync_commitment_head_lag = lag(height, stages.get("stageSyncCommitment", -1))
stage_chain_freezer_head_lag = lag(height, stages.get("stageChainFreezer", -1))
stage_snapshot_event_log_build_head_lag = lag(height, stages.get("stageSnapshotEventLogBuild", -1))
stage_sync_bottleneck, stage_sync_bottleneck_lag = stage_bottleneck([
    ("inventory-bodies", stages.get("stageSyncInventoryBodiesGapBlocks", -1)),
    ("bodies-ready-gap", stages.get("stageSyncBodiesReadyGapBlocks", -1)),
    ("import-execution", stages.get("stageSyncImportExecutionLagBlocks", -1)),
    ("execution-commitment", stages.get("stageSyncExecutionCommitmentLagBlocks", -1)),
    ("commitment-finish", stages.get("stageSyncCommitmentFinishLagBlocks", -1)),
    ("finish-head", stage_sync_finish_head_lag),
])
stage_sync_pipeline_lag = lag_sum([
    stages.get("stageSyncInventoryBodiesGapBlocks", -1),
    stages.get("stageSyncBodiesReadyGapBlocks", -1),
    stages.get("stageSyncImportExecutionLagBlocks", -1),
    stages.get("stageSyncExecutionCommitmentLagBlocks", -1),
    stages.get("stageSyncCommitmentFinishLagBlocks", -1),
    stage_sync_finish_head_lag,
])
stage_sync_bottleneck_lag_share = ratio(stage_sync_bottleneck_lag, stage_sync_pipeline_lag)
stage_sync_pipeline_violations = stage_pipeline_violations(stages)
stage_sync_pipeline_violation = ""
stage_sync_pipeline_max_violation_blocks = 0
if stage_sync_pipeline_violations:
    stage_sync_pipeline_violation = stage_sync_pipeline_violations[0]["name"]
    stage_sync_pipeline_max_violation_blocks = max(
        violation["violationBlocks"] for violation in stage_sync_pipeline_violations
    )
full_staged_sync = full_staged_sync_summary(
    stages,
    stage_sync_pipeline_violations,
    stage_sync_bottleneck,
    stage_sync_bottleneck_lag,
    stage_sync_pipeline_lag,
    stage_sync_finish_head_lag,
    height,
)
interval_stage_sync_inventory = interval_stage_delta(stages.get("stageSyncInventory", -1), previous, "stageSyncInventory", interval_seconds)
interval_stage_sync_bodies = interval_stage_delta(stages.get("stageSyncBodies", -1), previous, "stageSyncBodies", interval_seconds)
interval_stage_sync_bodies_ready = interval_stage_delta(stages.get("stageSyncBodiesReady", -1), previous, "stageSyncBodiesReady", interval_seconds)
interval_stage_sync_import = interval_stage_delta(stages.get("stageSyncImport", -1), previous, "stageSyncImport", interval_seconds)
interval_stage_sync_execution = interval_stage_delta(stages.get("stageSyncExecution", -1), previous, "stageSyncExecution", interval_seconds)
interval_stage_sync_commitment = interval_stage_delta(stages.get("stageSyncCommitment", -1), previous, "stageSyncCommitment", interval_seconds)
interval_stage_sync_finish = interval_stage_delta(stages.get("stageSyncFinish", -1), previous, "stageSyncFinish", interval_seconds)
interval_stage_chain_freezer = interval_stage_delta(stages.get("stageChainFreezer", -1), previous, "stageChainFreezer", interval_seconds)
interval_stage_snapshot_event_log_build = interval_stage_delta(stages.get("stageSnapshotEventLogBuild", -1), previous, "stageSnapshotEventLogBuild", interval_seconds)
interval_stage_sync_inventory_rate = interval_rate(interval_stage_sync_inventory, interval_seconds)
interval_stage_sync_bodies_rate = interval_rate(interval_stage_sync_bodies, interval_seconds)
interval_stage_sync_bodies_ready_rate = interval_rate(interval_stage_sync_bodies_ready, interval_seconds)
interval_stage_sync_import_rate = interval_rate(interval_stage_sync_import, interval_seconds)
interval_stage_sync_execution_rate = interval_rate(interval_stage_sync_execution, interval_seconds)
interval_stage_sync_commitment_rate = interval_rate(interval_stage_sync_commitment, interval_seconds)
interval_stage_sync_finish_rate = interval_rate(interval_stage_sync_finish, interval_seconds)
interval_stage_chain_freezer_rate = interval_rate(interval_stage_chain_freezer, interval_seconds)
interval_stage_snapshot_event_log_build_rate = interval_rate(interval_stage_snapshot_event_log_build, interval_seconds)
interval_stage_sync_inventory_per_minute = interval_stage_sync_inventory_rate * 60.0
interval_stage_sync_bodies_per_minute = interval_stage_sync_bodies_rate * 60.0
interval_stage_sync_bodies_ready_per_minute = interval_stage_sync_bodies_ready_rate * 60.0
interval_stage_sync_import_per_minute = interval_stage_sync_import_rate * 60.0
interval_stage_sync_execution_per_minute = interval_stage_sync_execution_rate * 60.0
interval_stage_sync_commitment_per_minute = interval_stage_sync_commitment_rate * 60.0
interval_stage_sync_finish_per_minute = interval_stage_sync_finish_rate * 60.0
interval_stage_chain_freezer_per_minute = interval_stage_chain_freezer_rate * 60.0
interval_stage_snapshot_event_log_build_per_minute = interval_stage_snapshot_event_log_build_rate * 60.0
stage_sync_inventory_target_eta_seconds = eta_seconds(stage_sync_inventory_target_lag, interval_stage_sync_inventory_rate)
stage_sync_bodies_head_eta_seconds = eta_seconds(stage_sync_bodies_head_lag, interval_stage_sync_bodies_rate)
stage_sync_bodies_ready_head_eta_seconds = eta_seconds(stage_sync_bodies_ready_head_lag, interval_stage_sync_bodies_ready_rate)
stage_sync_import_head_eta_seconds = eta_seconds(stage_sync_import_head_lag, interval_stage_sync_import_rate)
stage_sync_execution_head_eta_seconds = eta_seconds(stage_sync_execution_head_lag, interval_stage_sync_execution_rate)
stage_sync_commitment_head_eta_seconds = eta_seconds(stage_sync_commitment_head_lag, interval_stage_sync_commitment_rate)
stage_sync_finish_head_eta_seconds = eta_seconds(stage_sync_finish_head_lag, interval_stage_sync_finish_rate)
stage_chain_freezer_head_eta_seconds = eta_seconds(stage_chain_freezer_head_lag, interval_stage_chain_freezer_rate)
stage_snapshot_event_log_build_head_eta_seconds = eta_seconds(stage_snapshot_event_log_build_head_lag, interval_stage_snapshot_event_log_build_rate)
stage_interval_rates = [
    interval_stage_rate_summary("SyncInventory", "stageSyncInventory", interval_stage_sync_inventory, interval_stage_sync_inventory_rate, stage_sync_inventory_target_lag, stage_sync_inventory_target_eta_seconds),
    interval_stage_rate_summary("SyncBodies", "stageSyncBodies", interval_stage_sync_bodies, interval_stage_sync_bodies_rate, stage_sync_bodies_head_lag, stage_sync_bodies_head_eta_seconds),
    interval_stage_rate_summary("SyncBodiesReady", "stageSyncBodiesReady", interval_stage_sync_bodies_ready, interval_stage_sync_bodies_ready_rate, stage_sync_bodies_ready_head_lag, stage_sync_bodies_ready_head_eta_seconds),
    interval_stage_rate_summary("SyncImport", "stageSyncImport", interval_stage_sync_import, interval_stage_sync_import_rate, stage_sync_import_head_lag, stage_sync_import_head_eta_seconds),
    interval_stage_rate_summary("SyncExecution", "stageSyncExecution", interval_stage_sync_execution, interval_stage_sync_execution_rate, stage_sync_execution_head_lag, stage_sync_execution_head_eta_seconds),
    interval_stage_rate_summary("SyncCommitment", "stageSyncCommitment", interval_stage_sync_commitment, interval_stage_sync_commitment_rate, stage_sync_commitment_head_lag, stage_sync_commitment_head_eta_seconds),
    interval_stage_rate_summary("SyncFinish", "stageSyncFinish", interval_stage_sync_finish, interval_stage_sync_finish_rate, stage_sync_finish_head_lag, stage_sync_finish_head_eta_seconds),
    interval_stage_rate_summary("ChainFreezer", "stageChainFreezer", interval_stage_chain_freezer, interval_stage_chain_freezer_rate, stage_chain_freezer_head_lag, stage_chain_freezer_head_eta_seconds),
    interval_stage_rate_summary("SnapshotEventLogBuild", "stageSnapshotEventLogBuild", interval_stage_snapshot_event_log_build, interval_stage_snapshot_event_log_build_rate, stage_snapshot_event_log_build_head_lag, stage_snapshot_event_log_build_head_eta_seconds),
]
height_regression_blocks = previous_height - height if interval_seconds > 0 and previous_height > 0 and height > 0 and height < previous_height else 0
stage_progress_regressions = progress_regressions(stages, previous, [
    "stageSyncInventory",
    "stageSyncBodies",
    "stageSyncBodiesReady",
    "stageSyncImport",
    "stageSyncExecution",
    "stageSyncCommitment",
    "stageSyncFinish",
    "stageCanonicalFinish",
    "stageChainFreezer",
    "stageSnapshotEventLogBuild",
], stages.get("stageStatusFileStatus") == "ok")
stage_progress_max_regression_blocks = 0
if stage_progress_regressions:
    stage_progress_max_regression_blocks = max(
        regression["regressionBlocks"] for regression in stage_progress_regressions
    )
max_stage_interval_blocks = max(
    0,
    interval_stage_sync_inventory,
    interval_stage_sync_bodies,
    interval_stage_sync_bodies_ready,
    interval_stage_sync_import,
    interval_stage_sync_execution,
    interval_stage_sync_commitment,
    interval_stage_sync_finish,
)
stage_last_progress_unix, stage_stalls = stage_stagnation(
    stages,
    previous,
    now,
    previous_unix,
    interval_seconds,
    height,
    sync_target_height,
)
stage_primary_stall = primary_stage_stall(stage_stalls)
stage_stalled = bool(stage_primary_stall)
stage_stalled_stage = stage_primary_stall.get("stage", "")
stage_stalled_seconds = int(stage_primary_stall.get("stalledSeconds", 0)) if stage_primary_stall else 0
stage_stalled_lag_blocks = int(stage_primary_stall.get("lagBlocks", -1)) if stage_primary_stall else -1
if height_regression_blocks > 0:
    restart_recovery_status = "height-regression"
elif stage_progress_regressions:
    restart_recovery_status = "stage-regression"
elif stage_sync_pipeline_violations:
    restart_recovery_status = "pipeline-violation"
elif interval_seconds <= 0:
    restart_recovery_status = "no-previous"
elif sync_target_lag_blocks > 0 and interval_blocks == 0 and max_stage_interval_blocks <= 0:
    restart_recovery_status = "stalled"
elif interval_blocks > 0 or max_stage_interval_blocks > 0:
    restart_recovery_status = "progressing"
else:
    restart_recovery_status = "steady"
if nowblock_status != "ok":
    sample_status = "http-nowblock-error"
elif nodeinfo_status != "ok":
    sample_status = "http-nodeinfo-error"
elif nodes_status != "ok":
    sample_status = "http-listnodes-error"
elif peers == 0:
    sample_status = "no-peers"
elif abs(height_delta) > 1:
    sample_status = "height-mismatch"
else:
    sample_status = "ok"
soak_health = build_soak_health(
    sample_status,
    height_regression_blocks,
    stage_progress_regressions,
    stage_sync_pipeline_violations,
    restart_recovery_status,
    stages,
    alerts,
    offline_status,
    offline_enabled,
    offline_prometheus_status,
    stage_sync_bottleneck,
    stage_sync_bottleneck_lag,
    sync_log,
    stage_stalled,
    full_staged_sync,
)
if interval_seconds > 0:
    soak_efficiency_window = "interval"
    soak_efficiency_blocks_per_second = interval_blocks_per_second
    soak_efficiency_eta_seconds = interval_sync_eta_seconds
    soak_efficiency_datadir_bytes_per_block = datadir_bytes_per_interval_block
    soak_efficiency_hot_bytes_per_block = chaindata_bytes_per_interval_block
    soak_efficiency_cold_archive_bytes_per_block = cold_archive_bytes_per_interval_block
    soak_efficiency_derived_index_bytes_per_block = derived_index_bytes_per_interval_block
    soak_efficiency_disk_primary = interval_disk_growth_primary_detailed
    soak_efficiency_disk_primary_bytes = interval_disk_growth_primary_detailed_bytes
    soak_efficiency_disk_primary_share = interval_disk_growth_primary_detailed_share
else:
    soak_efficiency_window = "cumulative"
    soak_efficiency_blocks_per_second = blocks_per_second
    soak_efficiency_eta_seconds = sync_eta_seconds
    soak_efficiency_datadir_bytes_per_block = bytes_per_block
    soak_efficiency_hot_bytes_per_block = chaindata_bytes_per_block
    soak_efficiency_cold_archive_bytes_per_block = cold_archive_bytes_per_block
    soak_efficiency_derived_index_bytes_per_block = derived_index_bytes_per_block
    soak_efficiency_disk_primary = current_disk_primary_detailed
    soak_efficiency_disk_primary_bytes = current_disk_primary_detailed_bytes
    soak_efficiency_disk_primary_share = current_disk_primary_detailed_share

row = {
    "unix": now,
    "iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)),
    "profile": "nile-sync-sample",
    "network": network,
    "genesisVerifiedBy": genesis_sources,
    "mode": mode,
    "label": label,
    "http": http,
    "httpNowBlockStatus": nowblock_status,
    "httpNodeInfoStatus": nodeinfo_status,
    "httpListNodesStatus": nodes_status,
    "height": height,
    "nodeInfoCurrentBlock": nodeinfo_current,
    "nodeInfoHeightDelta": height_delta,
    "syncTargetHeight": sync_target_height,
    "syncTargetLagBlocks": sync_target_lag_blocks,
    "blockId": block_id,
    "peers": peers,
    "sampleStatus": sample_status,
    "elapsedSeconds": elapsed,
    "blocksPerSecond": blocks_per_second,
    "blocksPerMinute": blocks_per_minute,
    "syncEtaSeconds": sync_eta_seconds,
    "intervalSyncEtaSeconds": interval_sync_eta_seconds,
    "intervalSeconds": interval_seconds,
    "intervalBlocks": interval_blocks,
    "intervalBlocksPerSecond": interval_blocks_per_second,
    "datadirBytes": total,
    "chaindataBytes": chaindata,
    "chaindataFiles": sum(bucket["files"] for bucket in chaindata_files.values()),
    "chaindataSSTBytes": chaindata_files["sst"]["bytes"],
    "chaindataSSTFiles": chaindata_files["sst"]["files"],
    "chaindataWALBytes": chaindata_files["wal"]["bytes"],
    "chaindataWALFiles": chaindata_files["wal"]["files"],
    "chaindataLogBytes": chaindata_files["log"]["bytes"],
    "chaindataLogFiles": chaindata_files["log"]["files"],
    "chaindataManifestBytes": chaindata_files["manifest"]["bytes"],
    "chaindataManifestFiles": chaindata_files["manifest"]["files"],
    "chaindataOptionsBytes": chaindata_files["options"]["bytes"],
    "chaindataOptionsFiles": chaindata_files["options"]["files"],
    "chaindataOtherBytes": chaindata_files["other"]["bytes"],
    "chaindataOtherFiles": chaindata_files["other"]["files"],
    "ancientBytes": ancient,
    "ancientBodiesBytes": ancient_tables["bodies"]["bytes"],
    "ancientBodiesFiles": ancient_tables["bodies"]["files"],
    "ancientTxInfosBytes": ancient_tables["txInfos"]["bytes"],
    "ancientTxInfosFiles": ancient_tables["txInfos"]["files"],
    "ancientStateRootsBytes": ancient_tables["stateRoots"]["bytes"],
    "ancientStateRootsFiles": ancient_tables["stateRoots"]["files"],
    "ancientOtherBytes": ancient_tables["other"]["bytes"],
    "ancientOtherFiles": ancient_tables["other"]["files"],
    "snapshotBytes": snapshot,
    "snapshotRootBytes": snapshot_buckets["root"]["bytes"],
    "snapshotRootFiles": snapshot_buckets["root"]["files"],
    "snapshotLatestBytes": snapshot_buckets["latest"]["bytes"],
    "snapshotLatestFiles": snapshot_buckets["latest"]["files"],
    "snapshotHistoryBytes": snapshot_buckets["history"]["bytes"],
    "snapshotHistoryFiles": snapshot_buckets["history"]["files"],
    "snapshotChainBytes": snapshot_buckets["chain"]["bytes"],
    "snapshotChainFiles": snapshot_buckets["chain"]["files"],
    "snapshotLogBytes": snapshot_buckets["log"]["bytes"],
    "snapshotLogFiles": snapshot_buckets["log"]["files"],
    "snapshotTraceBytes": snapshot_buckets["trace"]["bytes"],
    "snapshotTraceFiles": snapshot_buckets["trace"]["files"],
    "snapshotCommitmentBytes": snapshot_buckets["commitment"]["bytes"],
    "snapshotCommitmentFiles": snapshot_buckets["commitment"]["files"],
    "snapshotRetiredDirectoryBytes": snapshot_buckets["retired"]["bytes"],
    "snapshotRetiredDirectoryFiles": snapshot_buckets["retired"]["files"],
    "snapshotOtherBytes": snapshot_buckets["other"]["bytes"],
    "snapshotOtherFiles": snapshot_buckets["other"]["files"],
    "journalBytes": journal,
    "datadirOtherBytes": datadir_other,
    "replayBytes": replay,
    "coldArchiveBytes": cold_archive,
    "derivedIndexBytes": derived_index,
    "derivedIndexFiles": derived_index_files,
    "bytesPerBlock": bytes_per_block,
    "chaindataBytesPerBlock": chaindata_bytes_per_block,
    "coldArchiveBytesPerBlock": cold_archive_bytes_per_block,
    "derivedIndexBytesPerBlock": derived_index_bytes_per_block,
    "coldToHotBytesRatio": cold_to_hot_ratio,
    "derivedIndexToHotBytesRatio": derived_index_to_hot_ratio,
    "derivedIndexSnapshotBytesRatio": derived_index_snapshot_ratio,
    "coldArchiveDatadirShare": cold_archive_datadir_share,
    "derivedIndexColdArchiveRatio": derived_index_cold_archive_ratio,
    "chaindataSSTToHotBytesRatio": chaindata_sst_to_hot_ratio,
    "chaindataWALToHotBytesRatio": chaindata_wal_to_hot_ratio,
    "chaindataWALToSSTBytesRatio": chaindata_wal_to_sst_ratio,
    "datadirBytesDelta": datadir_bytes_delta,
    "chaindataBytesDelta": chaindata_bytes_delta,
    "ancientBytesDelta": ancient_bytes_delta,
    "snapshotBytesDelta": snapshot_bytes_delta,
    "journalBytesDelta": journal_bytes_delta,
    "replayBytesDelta": replay_bytes_delta,
    "coldArchiveBytesDelta": cold_archive_bytes_delta,
    "derivedIndexBytesDelta": derived_index_bytes_delta,
    "ancientBodiesBytesDelta": ancient_bodies_bytes_delta,
    "ancientTxInfosBytesDelta": ancient_tx_infos_bytes_delta,
    "ancientStateRootsBytesDelta": ancient_state_roots_bytes_delta,
    "ancientOtherBytesDelta": ancient_other_bytes_delta,
    "snapshotRootBytesDelta": snapshot_root_bytes_delta,
    "snapshotLatestBytesDelta": snapshot_latest_bytes_delta,
    "snapshotHistoryBytesDelta": snapshot_history_bytes_delta,
    "snapshotChainBytesDelta": snapshot_chain_bytes_delta,
    "snapshotLogBytesDelta": snapshot_log_bytes_delta,
    "snapshotTraceBytesDelta": snapshot_trace_bytes_delta,
    "snapshotCommitmentBytesDelta": snapshot_commitment_bytes_delta,
    "snapshotRetiredDirectoryBytesDelta": snapshot_retired_bytes_delta,
    "snapshotOtherBytesDelta": snapshot_other_bytes_delta,
    "chaindataSSTBytesDelta": chaindata_sst_bytes_delta,
    "chaindataWALBytesDelta": chaindata_wal_bytes_delta,
    "chaindataLogBytesDelta": chaindata_log_bytes_delta,
    "chaindataManifestBytesDelta": chaindata_manifest_bytes_delta,
    "chaindataOptionsBytesDelta": chaindata_options_bytes_delta,
    "chaindataOtherBytesDelta": chaindata_other_bytes_delta,
    "datadirOtherBytesDelta": datadir_other_bytes_delta,
    "intervalPositiveDiskGrowthBytes": interval_positive_disk_growth_bytes,
    "intervalDiskGrowthPrimary": interval_disk_growth_primary,
    "intervalDiskGrowthPrimaryBytes": interval_disk_growth_primary_bytes,
    "intervalDiskGrowthPrimaryShare": interval_disk_growth_primary_share,
    "intervalDetailedPositiveDiskGrowthBytes": interval_detailed_positive_disk_growth_bytes,
    "intervalDiskGrowthPrimaryDetailed": interval_disk_growth_primary_detailed,
    "intervalDiskGrowthPrimaryDetailedBytes": interval_disk_growth_primary_detailed_bytes,
    "intervalDiskGrowthPrimaryDetailedShare": interval_disk_growth_primary_detailed_share,
    "intervalChaindataGrowthShare": growth_share(chaindata_bytes_delta, interval_positive_disk_growth_bytes),
    "intervalAncientGrowthShare": growth_share(ancient_bytes_delta, interval_positive_disk_growth_bytes),
    "intervalSnapshotGrowthShare": growth_share(snapshot_bytes_delta, interval_positive_disk_growth_bytes),
    "intervalJournalGrowthShare": growth_share(journal_bytes_delta, interval_positive_disk_growth_bytes),
    "intervalReplayGrowthShare": growth_share(replay_bytes_delta, interval_positive_disk_growth_bytes),
    "intervalDatadirOtherGrowthShare": growth_share(datadir_other_bytes_delta, interval_positive_disk_growth_bytes),
    "intervalColdArchiveGrowthShare": growth_share(cold_archive_bytes_delta, interval_positive_disk_growth_bytes),
    "intervalDerivedIndexGrowthShare": growth_share(derived_index_bytes_delta, interval_positive_disk_growth_bytes),
    "intervalColdToHotGrowthRatio": interval_cold_to_hot_growth_ratio,
    "intervalAncientToHotGrowthRatio": interval_ancient_to_hot_growth_ratio,
    "intervalSnapshotToHotGrowthRatio": interval_snapshot_to_hot_growth_ratio,
    "intervalDerivedIndexToHotGrowthRatio": interval_derived_index_to_hot_growth_ratio,
    "intervalChaindataSSTGrowthShare": growth_share(chaindata_sst_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalChaindataWALGrowthShare": growth_share(chaindata_wal_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalChaindataLogGrowthShare": growth_share(chaindata_log_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalChaindataManifestGrowthShare": growth_share(chaindata_manifest_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalChaindataOptionsGrowthShare": growth_share(chaindata_options_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalChaindataOtherGrowthShare": growth_share(chaindata_other_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalAncientBodiesGrowthShare": growth_share(ancient_bodies_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalAncientTxInfosGrowthShare": growth_share(ancient_tx_infos_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalAncientStateRootsGrowthShare": growth_share(ancient_state_roots_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalAncientOtherGrowthShare": growth_share(ancient_other_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalSnapshotRootGrowthShare": growth_share(snapshot_root_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalSnapshotLatestGrowthShare": growth_share(snapshot_latest_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalSnapshotHistoryGrowthShare": growth_share(snapshot_history_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalSnapshotChainGrowthShare": growth_share(snapshot_chain_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalSnapshotLogGrowthShare": growth_share(snapshot_log_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalSnapshotTraceGrowthShare": growth_share(snapshot_trace_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalSnapshotCommitmentGrowthShare": growth_share(snapshot_commitment_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalSnapshotRetiredDirectoryGrowthShare": growth_share(snapshot_retired_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalSnapshotOtherGrowthShare": growth_share(snapshot_other_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalJournalDetailedGrowthShare": growth_share(journal_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalReplayDetailedGrowthShare": growth_share(replay_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "intervalDatadirOtherDetailedGrowthShare": growth_share(datadir_other_bytes_delta, interval_detailed_positive_disk_growth_bytes),
    "datadirBytesPerSecond": datadir_bytes_per_second,
    "chaindataBytesPerSecond": chaindata_bytes_per_second,
    "chaindataSSTBytesPerSecond": chaindata_sst_bytes_per_second,
    "chaindataWALBytesPerSecond": chaindata_wal_bytes_per_second,
    "coldArchiveBytesPerSecond": cold_archive_bytes_per_second,
    "derivedIndexBytesPerSecond": derived_index_bytes_per_second,
    "journalBytesPerSecond": journal_bytes_per_second,
    "replayBytesPerSecond": replay_bytes_per_second,
    "datadirOtherBytesPerSecond": datadir_other_bytes_per_second,
    "intervalDatadirBytesPerBlock": datadir_bytes_per_interval_block,
    "intervalChaindataBytesPerBlock": chaindata_bytes_per_interval_block,
    "intervalChaindataSSTBytesPerBlock": chaindata_sst_bytes_per_interval_block,
    "intervalChaindataWALBytesPerBlock": chaindata_wal_bytes_per_interval_block,
    "intervalAncientBytesPerBlock": ancient_bytes_per_interval_block,
    "intervalSnapshotBytesPerBlock": snapshot_bytes_per_interval_block,
    "intervalColdArchiveBytesPerBlock": cold_archive_bytes_per_interval_block,
    "intervalDerivedIndexBytesPerBlock": derived_index_bytes_per_interval_block,
    "intervalJournalBytesPerBlock": journal_bytes_per_interval_block,
    "intervalReplayBytesPerBlock": replay_bytes_per_interval_block,
    "intervalDatadirOtherBytesPerBlock": datadir_other_bytes_per_interval_block,
    "stageSyncBodiesHeadLagBlocks": stage_sync_bodies_head_lag,
    "stageSyncBodiesHeadEtaSeconds": stage_sync_bodies_head_eta_seconds,
    "stageSyncBodiesReadyHeadLagBlocks": stage_sync_bodies_ready_head_lag,
    "stageSyncBodiesReadyHeadEtaSeconds": stage_sync_bodies_ready_head_eta_seconds,
    "stageSyncImportHeadLagBlocks": stage_sync_import_head_lag,
    "stageSyncImportHeadEtaSeconds": stage_sync_import_head_eta_seconds,
    "stageSyncExecutionHeadLagBlocks": stage_sync_execution_head_lag,
    "stageSyncExecutionHeadEtaSeconds": stage_sync_execution_head_eta_seconds,
    "stageSyncCommitmentHeadLagBlocks": stage_sync_commitment_head_lag,
    "stageSyncCommitmentHeadEtaSeconds": stage_sync_commitment_head_eta_seconds,
    "stageSyncFinishHeadLagBlocks": stage_sync_finish_head_lag,
    "stageSyncFinishHeadEtaSeconds": stage_sync_finish_head_eta_seconds,
    "stageChainFreezerHeadLagBlocks": stage_chain_freezer_head_lag,
    "stageChainFreezerHeadEtaSeconds": stage_chain_freezer_head_eta_seconds,
    "stageSnapshotEventLogBuildHeadLagBlocks": stage_snapshot_event_log_build_head_lag,
    "stageSnapshotEventLogBuildHeadEtaSeconds": stage_snapshot_event_log_build_head_eta_seconds,
    "stageSyncInventoryTargetLagBlocks": stage_sync_inventory_target_lag,
    "stageSyncInventoryTargetEtaSeconds": stage_sync_inventory_target_eta_seconds,
    "stageSyncBottleneck": stage_sync_bottleneck,
    "stageSyncBottleneckLagBlocks": stage_sync_bottleneck_lag,
    "stageSyncPipelineLagBlocks": stage_sync_pipeline_lag,
    "stageSyncBottleneckLagShare": stage_sync_bottleneck_lag_share,
    "stageSyncPipelineMonotonic": len(stage_sync_pipeline_violations) == 0,
    "stageSyncPipelineViolation": stage_sync_pipeline_violation,
    "stageSyncPipelineViolationCount": len(stage_sync_pipeline_violations),
    "stageSyncPipelineMaxViolationBlocks": stage_sync_pipeline_max_violation_blocks,
    "stageSyncPipelineViolations": stage_sync_pipeline_violations,
    "restartRecoveryStatus": restart_recovery_status,
    "heightRegressionBlocks": height_regression_blocks,
    "stageProgressRegressionCount": len(stage_progress_regressions),
    "stageProgressMaxRegressionBlocks": stage_progress_max_regression_blocks,
    "stageProgressRegressions": stage_progress_regressions,
    "stageLastProgressUnix": stage_last_progress_unix,
    "stageStalled": stage_stalled,
    "stageStalledCount": len(stage_stalls),
    "stageStalledStage": stage_stalled_stage,
    "stageStalledSeconds": stage_stalled_seconds,
    "stageStalledLagBlocks": stage_stalled_lag_blocks,
    "stageStalls": stage_stalls,
    "intervalStageSyncInventoryBlocks": interval_stage_sync_inventory,
    "intervalStageSyncInventoryBlocksPerSecond": interval_stage_sync_inventory_rate,
    "intervalStageSyncInventoryBlocksPerMinute": interval_stage_sync_inventory_per_minute,
    "intervalStageSyncInventoryToTargetRatio": ratio(interval_stage_sync_inventory, interval_blocks),
    "intervalStageSyncBodiesToInventoryRatio": ratio(interval_stage_sync_bodies, interval_stage_sync_inventory),
    "intervalStageSyncBodiesBlocks": interval_stage_sync_bodies,
    "intervalStageSyncBodiesBlocksPerSecond": interval_stage_sync_bodies_rate,
    "intervalStageSyncBodiesBlocksPerMinute": interval_stage_sync_bodies_per_minute,
    "intervalStageSyncBodiesReadyBlocks": interval_stage_sync_bodies_ready,
    "intervalStageSyncBodiesReadyBlocksPerSecond": interval_stage_sync_bodies_ready_rate,
    "intervalStageSyncBodiesReadyBlocksPerMinute": interval_stage_sync_bodies_ready_per_minute,
    "intervalStageSyncBodiesReadyToBodiesRatio": ratio(interval_stage_sync_bodies_ready, interval_stage_sync_bodies),
    "intervalStageSyncImportBlocks": interval_stage_sync_import,
    "intervalStageSyncImportBlocksPerSecond": interval_stage_sync_import_rate,
    "intervalStageSyncImportBlocksPerMinute": interval_stage_sync_import_per_minute,
    "intervalStageSyncImportToBodiesReadyRatio": ratio(interval_stage_sync_import, interval_stage_sync_bodies_ready),
    "intervalStageSyncExecutionBlocks": interval_stage_sync_execution,
    "intervalStageSyncExecutionBlocksPerSecond": interval_stage_sync_execution_rate,
    "intervalStageSyncExecutionBlocksPerMinute": interval_stage_sync_execution_per_minute,
    "intervalStageSyncExecutionToImportRatio": ratio(interval_stage_sync_execution, interval_stage_sync_import),
    "intervalStageSyncCommitmentBlocks": interval_stage_sync_commitment,
    "intervalStageSyncCommitmentBlocksPerSecond": interval_stage_sync_commitment_rate,
    "intervalStageSyncCommitmentBlocksPerMinute": interval_stage_sync_commitment_per_minute,
    "intervalStageSyncCommitmentToExecutionRatio": ratio(interval_stage_sync_commitment, interval_stage_sync_execution),
    "intervalStageSyncFinishBlocks": interval_stage_sync_finish,
    "intervalStageSyncFinishBlocksPerSecond": interval_stage_sync_finish_rate,
    "intervalStageSyncFinishBlocksPerMinute": interval_stage_sync_finish_per_minute,
    "intervalStageSyncFinishToCommitmentRatio": ratio(interval_stage_sync_finish, interval_stage_sync_commitment),
    "intervalStageChainFreezerBlocks": interval_stage_chain_freezer,
    "intervalStageChainFreezerBlocksPerSecond": interval_stage_chain_freezer_rate,
    "intervalStageChainFreezerBlocksPerMinute": interval_stage_chain_freezer_per_minute,
    "intervalStageSnapshotEventLogBuildBlocks": interval_stage_snapshot_event_log_build,
    "intervalStageSnapshotEventLogBuildBlocksPerSecond": interval_stage_snapshot_event_log_build_rate,
    "intervalStageSnapshotEventLogBuildBlocksPerMinute": interval_stage_snapshot_event_log_build_per_minute,
    "stageIntervalRates": stage_interval_rates,
    "soakEfficiencyWindow": soak_efficiency_window,
    "soakEfficiencyStatus": restart_recovery_status,
    "soakEfficiencyBlocksPerSecond": soak_efficiency_blocks_per_second,
    "soakEfficiencyEtaSeconds": soak_efficiency_eta_seconds,
    "soakEfficiencyDatadirBytesPerBlock": soak_efficiency_datadir_bytes_per_block,
    "soakEfficiencyHotBytesPerBlock": soak_efficiency_hot_bytes_per_block,
    "soakEfficiencyColdArchiveBytesPerBlock": soak_efficiency_cold_archive_bytes_per_block,
    "soakEfficiencyDerivedIndexBytesPerBlock": soak_efficiency_derived_index_bytes_per_block,
    "soakEfficiencyDiskPrimary": soak_efficiency_disk_primary,
    "soakEfficiencyDiskPrimaryBytes": soak_efficiency_disk_primary_bytes,
    "soakEfficiencyDiskPrimaryShare": soak_efficiency_disk_primary_share,
    "soakEfficiencyStageBottleneck": stage_sync_bottleneck,
    "soakEfficiencyStageBottleneckLagBlocks": stage_sync_bottleneck_lag,
    "soakEfficiencyStageBottleneckLagShare": stage_sync_bottleneck_lag_share,
    "ancientFiles": int(ancient_files),
    "snapshotFiles": int(snapshot_files),
    "coldArchiveFiles": int(ancient_files) + int(snapshot_files),
    "offlineDbCheck": bool(int(offline_enabled)),
    "offlineDbCheckStatus": offline_status,
    "offlineDbCheckExit": int(offline_exit),
    "offlineDbCheckPrometheusStatus": offline_prometheus_status,
    "offlineDbCheckPrometheus": storage_alerts_prometheus_path,
    "gitCommit": git_commit,
    "gitDirty": git_dirty == "true",
    "datadir": datadir,
}
row.update(soak_health)
row.update(full_staged_sync)
row.update(alerts)
row.update(stages)
row.update(sync_log)
row.update(process)
row.update(debug_metrics)
row.update(archive_api)
row.update(freezer_status)
row.update(snapshot_profile)
event_log_stats = event_log_index_stats(event_log_index_stats_path, event_log_index_stats_status)
if event_log_stats.get("derivedIndexToBlock", -1) < 0 and row.get("derivedIndexToBlock", -1) >= 0:
    event_log_stats["derivedIndexToBlock"] = row["derivedIndexToBlock"]
row.update(event_log_stats)
if offline_status == "error":
    row["offlineDbCheckTail"] = "\n".join(alerts_text.splitlines()[-5:])
row["samplePrometheus"] = prometheus_output
row["samplePrometheusStatus"] = write_sample_prometheus(prometheus_output, row)

line = json.dumps(row, sort_keys=True)
if output:
    with open(output, "a", encoding="utf-8") as fh:
        fh.write(line + "\n")
print(line)

if bool(int(strict_offline)) and offline_status != "ok":
    sys.exit(2)
PY
