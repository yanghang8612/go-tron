# gtron observability

gtron exposes metrics and runtime debugging on separate, opt-in listeners.
Neither listener provides authentication, so both should remain bound to
loopback and must not be proxied by the public API gateway.

## Metrics

Enable the Prometheus listener with:

```bash
gtron --metrics --metrics.addr 127.0.0.1 --metrics.port 6071
curl http://127.0.0.1:6071/metrics
```

`/debug/metrics/prometheus` is an Erigon-compatible alias for `/metrics`.
The metrics listener does not serve pprof. The repository's Prometheus scrape
configuration uses `6071` for mainnet and `6073` for Nile. The node's snapshot
HTTP listener is retired. Monitor status codes, Range responses and transfer
volume at the [static gateway or CDN](snapshot-bootstrap.md).

The core operator-level gauges and counters are:

| Prometheus name | Meaning |
| --- | --- |
| `chain_head_block` | canonical head height |
| `chain_solidified_block` | latest solidified block |
| `chain_solidified_lag` | head minus solidified height |
| `chain_lowest_block` | lowest retained non-genesis block height (`0` when unpruned) |
| `state_muhash_head_block` | block height committed in MuHash3072 `HEAD` |
| `p2p_peers_connected` | transport-level peers |
| `p2p_peers_handshaked` | peers that completed TRON handshake |
| `p2p_pruned_peer_hello_rejected` | Hello handshakes rejected due to pruned range mismatch (`LIGHT_NODE_SYNC_FAIL`) |
| `p2p_pruned_peer_sync_below_lowest` | inbound sync requests rejected because target is below local `LowestBlockNum` |
| `p2p_pruned_peer_disconnects_light_node` | remote `LIGHT_NODE_SYNC_FAIL` disconnects observed |
| `txpool_pending` | transactions waiting in the pool |
| `sync_active` | 1 while a sync session is active |
| `sync_remaining_blocks` | estimated sync backlog |
| `chain_freezer_epoch_blocks_frozen` / `chain_freezer_epoch_epochs_frozen` | blocks and epochs frozen by the runner |
| `chain_freezer_epoch_ready_epochs` / `chain_freezer_epoch_unfrozen_bytes` | queued epochs and bytes |
| `chain_freezer_epoch_block_expiry_tail` / `chain_freezer_epoch_block_expiry_blocks_expired` | expiry boundary and expired blocks |
| `chain_freezer_epoch_errors` / `chain_freezer_epoch_tx_compact_errors` / `chain_freezer_epoch_block_expiry_errors` | cumulative freeze, compaction and expiry error gauges |
| `archivejournal_calltrace_tip_write_errors` | failed ArchiveJournal tip-index writes |
| `sync_backpressure_holding` / `sync_backpressure_reason_bits` | sync hold and its cause mask |
| `sync_backpressure_state_journal_bytes` / `sync_backpressure_state_journal_steps` | drainable history backlog in `journal/` |
| `sync_backpressure_calltrace_bytes` / `sync_backpressure_calltrace_epochs` | drainable call-trace backlog |
| `state_lifecycle_failure_active` | active failure reported by the node lifecycle collector |

The lifecycle gauge requires the `StateLifecycleFailureActive` callback.
In builds without this wiring it stays at zero even during a failure.
Use the direct epoch, journal and worker signals below as independent checks.

Live storage health can also be queried over JSON-RPC without stopping the node
via `gtron_storageAlerts` (alongside `gtron_stageStatus` and `gtron_freezerStatus`).

The exporter also includes bounded-cardinality per-route TRON HTTP and gRPC
latency metrics (go-ethereum `metrics.Histogram`, exported in Prometheus format
as Summary quantiles + `_count` in nanoseconds), shared 3-tier API rate-limiter
gauges, `blockbuffer` memory/layer gauges, pure-V2 freezer
`ancient/{read,write,size}` metrics, and the Pebble/RPC and Go runtime metrics
registered through go-ethereum's metrics package.

Prometheus, alert-rule and Grafana provisioning examples live under
`deploy/observability/`.

## Rotating logs

The optional file sink supports terminal, JSON and logfmt output independently
of the console format, and creates the active file with `0600` permissions.
JSON remains the compatibility default. Defaults mirror the production mainnet
operating profile of 200 MiB × 10 backups. Rotated files are compressed and
kept for up to 28 days.

```bash
gtron \
  --verbosity 3 \
  --log.file /data/gtron/main/gtron.log \
  --log.file.format terminal \
  --log.file.verbosity 4 \
  --log.file.max-size 200 \
  --log.file.max-backups 10 \
  --log.file.max-age 28 \
  --log.file.compress
```

`--log.file.format` accepts `terminal`, `json`, or `logfmt`, while
`--log.file.verbosity=-1` inherits `--verbosity`. Module overrides still apply
to both sinks. Startup arguments are logged for incident reconstruction after
secret-bearing flag values have been redacted.

## Sync progress logs

At info level, `Imported blocks` is a compact operator status line. It reports
the current applied height (`head`), current throughput (`blocks/s`, `txs/s`),
and peer/queue health (`peers`, `activePeers`, `inflight`, `buffered`,
`requested`, `retries`). The `blocks`, `txs`, and `elapsed` values describe
the latest reporting window, not the whole session.

`Sync window summary` is emitted separately on natural wall-clock boundaries
during active imports. Every `:00/:05/.../:55` it reports the preceding natural
five minutes; `:00/:30` also reports 30 minutes; the top of each hour also
reports one hour; and local midnight also reports the preceding calendar day.
These boundaries use the server's local timezone, not process uptime or
sync-session start time.

Each record identifies its bucket with `window`, `from`, and `to`, then reports
`coverage`, `windowBlocks`, `head`, `target`, `progress`, `remain`, `eta`, and
`avgBlocks/s`, `minBlocks/s`, `maxBlocks/s`. `coverage` is the percentage of
the natural bucket observed by this process, so the first record after startup
can be partial. The average uses the observed wall-clock duration; minimum and
maximum are the slowest and fastest real-time import intervals in the bucket,
with an observed idle gap making the minimum zero. Speed history survives sync
session changes but naturally resets when the process restarts.

Execution-phase, granular state-commit/mutation (`txTop`, `stateMutTop`,
`stateMutKVTop`), peer-state, and staged-import planner fields are emitted
separately as `Sync import diagnostics` at debug level. Enable them only while
collecting a sync diagnostic sample:

```bash
gtron ... --log.module net/sync=debug
```

The normal info configuration does not construct or emit the large detail
record. The Nile sampling script combines the latest real-time segment,
periodic progress, and (when enabled) debug detail records into one sample.

## MuHash3072 commitment and lifecycle observability

State commitments use the out-of-band **MuHash3072** accumulator (pre-MuHash
branch trees were removed in v1.0). Track `state_muhash_head_block` against
`chain_solidified_block` for commitment freshness, run `gtron db verify-muhash`
for offline full-scan verification, or query `gtron_storageAlerts` live over
JSON-RPC.

A stalled fetch emits one Info re-kick, suppresses duplicate Info log lines
while recovery attempts continue every 30 seconds, emits a Warn summary every
10 minutes, and emits an Info recovery transition when the head/session
advances.

The rules in `deploy/observability/gtron-alerts.yml` check cumulative error
gauges directly, including errors present on the first scrape. A nonzero
gauge may remain positive for the life of the process. Investigate the first
failure and compare subsequent samples. A sync hold lasting 10 minutes
warrants checking disk space, state steps, call-trace epochs and freezer lag.

### Cold worker and startup diagnostics

`HistoryColdWorker` and `CallTraceColdWorker` log failed steps and retry.
ArchiveJournal recovery can fail before the metrics listener starts. To
enable the per-component alerts and dashboard panel, scrape node_exporter
with its textfile collector and run the following every minute as a user
with journal read access and write access to the collector directory.
Install the reviewed `scripts/storage_log_metrics.py` under `/usr/local/libexec`.
Set `unit=gtron-nile.service` and `node=gtron-nile` for Nile.

```bash
set -eo pipefail
unit=gtron.service
node=gtron-mainnet
dir=/var/lib/node_exporter/textfile_collector
tmp=$(mktemp "$dir/$node-storage.XXXXXX")
trap 'rm -f "$tmp"' EXIT
journalctl --no-pager -u "$unit" --since '15 minutes ago' -o cat |
  PYTHONDONTWRITEBYTECODE=1 python3 -B /usr/local/libexec/storage_log_metrics.py "$node" > "$tmp"
chmod 0644 "$tmp"
mv "$tmp" "$dir/$node-storage.prom"
```

`gtron_storage_log_errors` counts matching messages in that window, labeled
by `node` and `component` (`history`, `calltrace`, `journal_write` or
`journal_recovery`). A missing series means the collector has no evidence.
Check the textfile timestamp and journal retention before relying on zeros.

## Runtime debugging

pprof remains separately controlled by `--pprof.addr` and `--pprof.port`
(loopback `127.0.0.1` by default). Use a local request or an SSH tunnel to
collect profiles; do not publish it through Nginx:

```bash
go tool pprof http://127.0.0.1:6062/debug/pprof/profile?seconds=30
curl -o heap.pb.gz http://127.0.0.1:6062/debug/pprof/heap
curl http://127.0.0.1:6062/debug/goroutines
```

Block and mutex profiling add runtime overhead and are disabled until toggled.
Mutating `/debug/*` endpoints require a direct loopback `POST` with
`Content-Type: application/json` (or `X-Gtron-Debug` header) and reject proxied
or `GET` requests (`405 Method Not Allowed`):

```bash
curl -X POST -H 'Content-Type: application/json' \
  'http://127.0.0.1:6062/debug/block?rate=1000000'
curl -X POST -H 'Content-Type: application/json' \
  'http://127.0.0.1:6062/debug/mutex?fraction=10'
```

## Public gateway security check

The gateway overwrites forwarded addresses and limits request bodies to
4 MiB. A TLS proxy must overwrite client-supplied forwarding headers at
the edge. Trust only its dedicated IP for real-IP restoration. Keep archive
Wallet paths internal or authenticated. Apply a JSON-aware allowlist to
each RPC request, including batch elements and WebSocket messages. Restrict
`debug_trace*`, `trace_*`, `ots_*` and `gtron_*` to authorized clients.
Ordinary requests and idle upgraded connections time out after 120 seconds.

The public Nginx server must reject both debug prefixes before a release is
considered deployed:

```nginx
location ^~ /debug/ {
    return 404;
}

location ^~ /debug-nile/ {
    return 404;
}
```

After `nginx -t` and reload, verify from outside the server:

```bash
curl -o /dev/null -w '%{http_code}\n' https://<public-gateway>/debug/pprof/
curl -o /dev/null -w '%{http_code}\n' https://<public-gateway>/debug/metrics
curl -o /dev/null -w '%{http_code}\n' https://<public-gateway>/debug-nile/pprof/
```

All three requests must return `404` (or an authenticated gateway response),
while direct loopback access on the host remains available to operators.
