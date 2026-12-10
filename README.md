# go-tron (`gtron`)

[![Release](https://img.shields.io/badge/release-v0.9.0--rc.2-blue)](CHANGELOG.md)
[![CI](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF?logo=githubactions&logoColor=white)](.github/workflows/ci.yml)
[![Go Version](https://img.shields.io/badge/go-1.27%2B-00ADD8?logo=go)](https://go.dev/)
[![TRON Protocol](https://img.shields.io/badge/TRON%20Protocol-GreatVoyage%20v4.8.2.4%2B-EB0029)](https://github.com/tronprotocol/java-tron)
[![License: LGPL v3](https://img.shields.io/badge/License-LGPL_v3-blue.svg)](LICENSE)

A ground-up Go implementation of the [TRON](https://tron.network/) blockchain full and archive node client, engineered for **100% wire, consensus, state-machine, and TVM compatibility** with [java-tron](https://github.com/tronprotocol/java-tron) while adopting a high-efficiency layered storage architecture inspired by [go-ethereum](https://github.com/ethereum/go-ethereum) and [Erigon](https://github.com/erigontech/erigon).

---

## Key Features

- **Full Protocol & Consensus Parity (`GreatVoyage-v4.8.2.4` + `v4.8.3` hardening)**:
  - Wire-compatible with TRON `libp2p` (`2.2.7` / `2.2.9`), Kademlia UDP discovery, EIP-1459 DNS tree discovery (`main.trondisco.net` / `nile.trondisco.net`), IPv6 dual-stack, `ProtoFilter`, and SR Fast-Forward relay.
  - Complete 27-SR DPoS consensus (3s slot scheduling, 6h maintenance cycles, reward v1/v2, standby witness rewards, double-sign cheat detection) and 3-phase PBFT finality (`0x34` / `0x14`), including SR backup failover.
  - All **38 TRON native contract actuators**, including Stake 1.0 & 2.0, delegated resource accounting, TRC-10, DEX/Market, governance proposals, and native **Sapling zk-SNARK** verification via `librustzcash`.
  - Full **TVM** execution engine supporting Cancun (`TLOAD`, `TSTORE`, `MCOPY`, blob opcodes) & Osaka (`CLZ`, `MODEXP`, `P-256`, `TIP-2935`), TIP-1327 dynamic energy pricing, Proposal 99/102 storage migration, and Java-exact frame rollback & V0 storage commit semantics.
- **Erigon 3.5-Aligned Four-Tier Hot/Cold Storage Engine**:
  - Replaces heavy Merkle-trie storage overhead with flat temporal domains backed by a custom-tuned **Pebble** LSM store, **MuHash3072** out-of-band state commitment (< 16 KiB on-disk commitment metadata), **Ancient Freezer V2** (Zstandard dictionary-compressed 65,536-block immutable segments with rolling block-history expiry in `full`/`minimal` modes), and **Cold State & Event-Log Snapshots** with authenticated routing and hybrid cold+hot `eth_getLogs`.
  - Zero-replay OtterSync-style windowed snapshot bootstrap (`build-latest`, mode-aware `--snapshot.fetch.mode`), Ed25519-signed immutable catalogs, and resumable HTTP Range distribution.
  - Bidirectional pruned-node P2P interop (`LowestBlockNum` advertisement & `LIGHT_NODE_SYNC_FAIL` handling) plus structured pruned-history RPC error contracts (EIP-4444 JSON-RPC `4444`, TRON HTTP `410 Gone`, gRPC `FailedPrecondition`).
- **Comprehensive Developer & Operator APIs**:
  - TRON HTTP API (**205 routes** across `/wallet/`, `/walletsolidity/`, `/walletpbft/`).
  - TRON gRPC `Wallet` & `WalletSolidity` services (**115 RPCs**).
  - Ethereum-compatible **JSON-RPC + WebSocket** (**44 methods**, including `eth_getBlockReceipts`, `eth_subscribe`/`eth_unsubscribe`, `gtron_storageAlerts`/`gtron_stageStatus`/`gtron_freezerStatus`, and `debug_traceTransaction` / `debug_traceCall` / `debug_traceBlockByNumber` / `debug_traceBlockByHash` supporting `callTracer` [`onlyTopCall`, `withLog`], `prestateTracer` [`diffMode`], `4byteTracer`, `stateOverrides`, and trace timeouts).
  - Dedicated loopback **Prometheus** metrics (`/metrics` & Erigon-compatible `/debug/metrics/prometheus`), **pprof**, and structured rotating logs.

---

## Mainnet Sync & Compatibility Status

> **Live Mainnet Verification Snapshot** (observed December 2026 on a genesis-synced `--prune.mode snap` mainnet node):

| Metric | Observed Value |
| :--- | :--- |
| **Mainnet Chain Head** | Synced from Genesis (`#0`) to live tip (`#88,704,000+`, `eth_syncing: false`) |
| **Protocol Alignment** | `GreatVoyage-v4.8.2.4` (Mainnet Block Version `39` / Nile `40`) + `v4.8.3` security hardening |
| **Chain Parameters Parity** | `81 / 81` mainnet parameters exact match vs. co-located `java-tron` |
| **Hot Latest State (`chaindata/`)** | **~88 GiB** (Pebble LSM; MuHash3072 commitment metadata `< 16 KiB`) |
| **Hot History Buffer (`history/`)** | **~7 GiB** (bounded 65,536-block hot window in `snap` mode) |
| **Ancient Freezer & Cold History** | Full chain `0 .. tip` frozen in 65,536-block V2 segments; deep historical `eth_call` verified |
| **Steady-State Go Heap** | **~5.2 GiB** live heap (`GOMEMLIMIT=8GiB`, `--db.cache 12288`) |

### Node Role Readiness

| Role | Status | Notes |
| :--- | :---: | :--- |
| **Mainnet / Nile Full Node** | **RC (`v0.9.0-rc.2`)** | Live tip sync, HTTP/gRPC/JSON-RPC/WS, P2P & PBFT verification operational. |
| **Mainnet / Nile Archive Node (`snap` / `archive`)** | **RC (`v0.9.0-rc.2`)** | Deep historical `eth_call`, `eth_getLogs`, and `debug_trace*` operational from genesis. |
| **Super Representative (Block Producer / PBFT)** | **Beta** | Verified on private mixed Go+Java SR clusters; mainnet SR shadow validation in progress. |

### Client Identification vs. `java-tron`

To let operators, RPC routers, and telemetry distinguish `go-tron` nodes from `java-tron` nodes without breaking P2P wire compatibility:

| Interface | `java-tron` | `go-tron` (`gtron`) |
| :--- | :--- | :--- |
| **JSON-RPC `web3_clientVersion`** | `TRON/v4.8.2.4/Linux/Java1.8` | `go-tron/v0.9.0-rc.2[-<commit>]/<os>-<arch>/<goVer>` |
| **HTTP `/wallet/getnodeinfo`** | `configNodeInfo.codeVersion: "4.8.2.4"` | `client: "go-tron"`, `version: "0.9.0-rc.2[-<commit>]"`, `protocolVersion: "4.8.2.4"`, `configNodeInfo.codeVersion: "go-tron/v0.9.0-rc.2[-<commit>]"` |
| **gRPC `Wallet.GetNodeInfo`** | `configNodeInfo.codeVersion: "4.8.2.4"` | `configNodeInfo.codeVersion: "go-tron/v0.9.0-rc.2[-<commit>]"` |
| **P2P `HelloMessage.codeVersion`** | `"4.8.2.4"` | `"4.8.2.4"` *(intentionally protocol-identical for wire interop)* |

### Known Compatibility Boundaries vs. `java-tron`

- **Event Plugin V2/V3**: `gtron` does not ship a Kafka/MongoDB Java Event Plugin adapter. Use native JSON-RPC WebSocket subscriptions (`eth_subscribe`) or historical `eth_getLogs` over cold event-log snapshots.
- **API Rate Limiting & DoS Caps**: Shared 3-tier `GlobalRateLimiter` parity across HTTP, JSON-RPC, and gRPC is built in (`--ratelimit.global-qps`, `--ratelimit.global-ip-qps`, `--ratelimit.global-api-qps`, `--ratelimit.api-non-blocking`, `--ratelimit.http`, `--ratelimit.rpc`, plus `--grpc.max-concurrent-streams` and `--rpc.max-{batch,response,request}-size`).
- **Shielded Wallet RPCs & Deprecated Services**: All active non-shielded TRON HTTP routes (186/186 across `/wallet/`, `/walletsolidity/`, `/walletpbft/`), JSON-RPC methods (39/39 implemented `java-tron` methods including `buildTransaction`, plus `debug_*`/`gtron_*`/WebSocket), and gRPC methods (`Wallet` 119/119, `WalletSolidity` 39/39, `Database` 4/4) are implemented. Interactive Sapling shielded wallet key/note-scanning RPCs (22 HTTP / 33 gRPC), removed `WalletExtension`, and deprecated `Monitor.GetStatsInfo` are out of scope (`--rpc.logs.max-block-range` and `--rpc.logs.max-subtopics` remain configurable).

---

## Architecture Overview

```mermaid
flowchart TB
    P2P["P2P Layer (libp2p TCP + Kademlia UDP + EIP-1459 DNS Tree)"] --> Handler["TronHandler / Sync / Broadcaster / PBFT"]
    Handler --> Pool["TxPool"]
    Handler --> Chain["BlockChain + KhaosDB + BlockBuffer"]
    Chain --> Exec["StateProcessor + 38 Actuators + TVM + Sapling zk-SNARK"]
    Chain --> Cons["Consensus (27-SR DPoS + PBFT + Backup Failover)"]
    Exec --> State["StateDB + Flat Domains + MuHash3072"]

    subgraph Storage["Four-Tier Hot / Cold Storage (datadir)"]
        Hot["1. chaindata/ (Hot Pebble: latest state, MuHash HEAD, recent blocks)"]
        Hist["2. history/ (Hot History Pebble: changesets, postings, tx-range)"]
        Cold["3. state-snapshots/ (Immutable Cold State, Routing Indexes, Event-Log V6)"]
        Anc["4. ancient/ (Freezer V2: Zstd-dict 65,536-block bodies, receipts, tx-index)"]
    end

    State --> Hot
    State --> Hist
    Hist --> Cold
    Hot --> Anc

    Chain --> APIs["APIs: HTTP (:8090) | JSON-RPC & WS (:8545) | gRPC (:50051) | Metrics (:6061)"]
```

---

## Hardware & System Requirements

Like Erigon and Geth, **`gtron` is sensitive to storage latency (NVMe IOPS)** rather than sequential throughput alone. HDDs and slow network volumes are not supported for mainnet sync.

| Profile | CPU | RAM | Storage (NVMe SSD, `ext4`/`xfs` `noatime`) | Network |
| :--- | :--- | :--- | :--- | :--- |
| **Mainnet Full (`--prune.mode full` / `minimal`)** | 8+ cores | 16–32 GiB | 2 TB+ NVMe | 100+ Mbps symmetric |
| **Mainnet Archive (`--prune.mode snap` / `archive`)** | 8–16+ cores | 32–64 GiB | 4 TB+ NVMe | 100+ Mbps symmetric |
| **Nile Testnet** | 4+ cores | 16 GiB | 1 TB+ NVMe | 50+ Mbps |
| **Local Devnet (`--dev`)** | 2+ cores | 4 GiB | 20 GiB SSD | Localhost |

> **Tuning tip**: Increase open file descriptors (`ulimit -n 131072` / `LimitNOFILE=131072`) and set `GOMEMLIMIT=8GiB` for production mainnet deployments alongside a 32–40 GiB host/cgroup memory budget (covering OS page cache and Pebble `--db.cache`).

---

## Installation: Releases & Docker

### Prebuilt Release Binaries

Tagged releases (`v*`) publish Sapling-enabled binary archives (`gtron`, `gtron-replay`, `db-compare`, `txsign`) plus `SHA256SUMS` via [GitHub Releases](.github/workflows/release.yml) for:

- `linux/amd64` (built on Ubuntu 22.04 / glibc 2.35+)
- `linux/arm64` (built on Ubuntu 22.04 / glibc 2.35+)
- `darwin/arm64` (Apple Silicon)

```bash
# Verify archive integrity before extracting
sha256sum -c SHA256SUMS --ignore-missing
tar -xzf gtron-v0.9.0-rc.2-linux-amd64.tar.gz
./gtron-v0.9.0-rc.2-linux-amd64/gtron version
```

### Docker

The repository ships a multi-stage [`Dockerfile`](Dockerfile) that compiles `librustzcash` and `gtron` (with CGO, Sapling, and `libsecp256k1`) into a minimal non-root `debian:bookworm-slim` image, and tagged releases publish multi-arch (`linux/amd64`, `linux/arm64`) images to GHCR.

```bash
# Build locally (requires initialized submodules: git submodule update --init --recursive)
docker build \
  --build-arg GIT_COMMIT="$(git rev-parse --short=8 HEAD)" \
  --build-arg GIT_DATE="$(git show -s --format=%cd --date=format:%Y%m%d HEAD)" \
  -t gtron:local .

# Verify version and Sapling linkage
docker run --rm gtron:local version

# Run a TRON Mainnet snap node (give Pebble generous stop-timeout for clean shutdown)
docker run -d --name gtron-mainnet \
  --stop-timeout 600 \
  --ulimit nofile=131072:131072 \
  -e GOMEMLIMIT=8GiB \
  -v /var/lib/gtron/mainnet:/data \
  -v /var/lib/gtron/params:/data/zcash-params:ro \
  -p 18888:18888/tcp \
  -p 18888:18888/udp \
  -p 127.0.0.1:8090:8090 \
  -p 127.0.0.1:8545:8545 \
  -p 127.0.0.1:50051:50051 \
  gtron:local \
  --datadir /data \
  --prune.mode snap \
  --sync.async-commit \
  --exec.parallel-transfers \
  --db.cache 12288 \
  --db.handles 8192
```

> **Note**: In Docker, `ZCASH_PARAMS_DIR` defaults to `/data/zcash-params` and `gtron` runs as non-root UID/GID `10001`. Ensure host-mounted `/data` is writable by UID `10001` (or pass `--user $(id -u):$(id -g)`).

---

## Building from Source

### Prerequisites

- **Go**: `1.27.4` or newer (see `go.mod`).
- **C Compiler**: `gcc` / `clang` (required for CGO, `libsecp256k1`, and Sapling).
- **Rust Toolchain** (`cargo` + `llvm-tools` on macOS): required for production builds with native Sapling zk-SNARK verification (`third_party/librustzcash`).
- **TRON Sapling zk-SNARK Parameters** (for mainnet/testnet shielded transactions): `sapling-spend.params` and `sapling-output.params` from TRON's Sapling ceremony (`framework/src/main/resources/params/` in [`tronprotocol/java-tron`](https://github.com/tronprotocol/java-tron)), verified at runtime by BLAKE2b-512 checksum and discovered via `GTRON_ZKSNARK_PARAMS`, `ZCASH_PARAMS_DIR`, or `~/.zcash-params`.

### Production Build (with Native Sapling & `libsecp256k1` — Recommended)

```bash
git clone --recurse-submodules https://github.com/tronprotocol/go-tron.git
cd go-tron

# 1. Build the Rust librustzcash static library (first time only)
make zksnark-deps

# 2. Build build/bin/gtron (CGO_ENABLED=1 -tags=sapling)
make gtron

# Verify version, git commit, and Sapling readiness
./build/bin/gtron version
```

### Pure-Go Build (Local Development / Devnet Only)

For fast local compilation without Rust/CGO (Sapling shielded verification disabled):

```bash
make gtron-pure
```

### Auxiliary Binaries

| Make Target | Binary | Description |
| :--- | :--- | :--- |
| `make gtron` | `build/bin/gtron` | Production TRON node (CGO + Sapling + `libsecp256k1`). |
| `make gtron-pure` | `build/bin/gtron` | Pure-Go node binary for rapid local development. |
| `make gtron-replay` | `build/bin/gtron-replay` | Deterministic conformance replay runner against golden fixtures. |
| `make db-compare` | `build/bin/db-compare` | Offline state parity auditor (`gtron` Pebble vs. `java-tron` LevelDB). |
| `make txsign` | `build/bin/txsign` | Lightweight transaction signing utility for testing & scripts. |

---

## Quick Start

### 1. Run a TRON Mainnet Node

```bash
# Recommended: snap mode (retains full immutable cold history + ancient archive, bounded hot DB)
GOMEMLIMIT=8GiB ./build/bin/gtron \
  --datadir /var/lib/gtron/mainnet \
  --prune.mode snap \
  --sync.async-commit \
  --exec.parallel-transfers \
  --db.cache 12288 \
  --db.handles 8192 \
  --metrics --metrics.addr 127.0.0.1 --metrics.port 6071
```

Mainnet automatically bootstraps via built-in seed nodes and EIP-1459 DNS discovery (`main.trondisco.net`, Network ID `11111`, Chain ID `728126428` / `0x2b6653dc`).

### 2. Run a Nile Testnet Node

```bash
./build/bin/gtron \
  --testnet \
  --datadir /var/lib/gtron/nile \
  --prune.mode full \
  --sync.async-commit
```

Nile uses Network ID `201910292` and EIP-1459 DNS discovery (`nile.trondisco.net`).

### 3. Run a Local Single-Witness Devnet

```bash
./build/bin/gtron \
  --dev \
  --datadir /tmp/gtron-dev \
  --witness \
  --witness.key <64-hex-private-key> \
  --dev.full-features \
  --dev.maintenance-interval 30000
```

`--dev.full-features` (default `true`) activates all mainnet governance feature flags at genesis; `--dev.maintenance-interval` lets you test proposals and reward settlement within seconds.

### 4. Bootstrap from Signed Snapshots

Instead of syncing from genesis, a fresh node can bootstrap from a signed immutable snapshot catalog (see [docs/operations/snapshot-bootstrap.md](docs/operations/snapshot-bootstrap.md)):

```bash
export GTRON_SNAPSHOT_URL="https://snapshots.example.org/go-tron/mainnet/latest"
export GTRON_SNAPSHOT_TRUSTED_KEY_FILE="/etc/gtron/snapshot-trusted-keys.txt"

./build/bin/gtron snapshot bootstrap --datadir /var/lib/gtron/mainnet
```

### 5. Run as a Super Representative (Witness)

```bash
export GTRON_WITNESS_KEY="<hex-private-key>"
./build/bin/gtron \
  --datadir /var/lib/gtron/sr \
  --witness \
  --witness.address <SR-Base58-or-hex-address> \
  --p2p.fast-forward \
  --backup.members <peer-ip:port> \
  --backup.priority 10 \
  --backup.auth-key <shared-hmac-secret>
```

> **Security**: Never pass private keys on the command line on shared hosts — prefer `GTRON_WITNESS_KEY` or a `0600` `--witness.keys-file`.

---

## Storage & Pruning Modes (`--prune.mode`)

Modeled on Erigon's retention semantics, `--prune.mode` controls how historical state, cold snapshots, and ancient blocks are retained. **Select your prune mode before initial sync** — changing modes on an existing `datadir` is guarded by on-disk safety markers.

| Mode | Hot History Window | Cold State Snapshots | Ancient Blocks | Intended Use Case |
| :--- | :---: | :---: | :---: | :--- |
| **`full`** *(default)* | 262,144 blocks (~9.1 days) | Pruned | Rolling expiry (262,144 blocks; `#0` pinned) | General-purpose full node & recent state/block queries (EIP-4444 / Erigon 3.5 `full`). |
| **`minimal`** | 65,536 blocks (~2.3 days) | Pruned | Rolling expiry (65,536 blocks; `#0` pinned) | Disk-constrained validators and lightweight nodes aligned to TRON's TAPOS/tx-dedup window. |
| **`blocks`** | 262,144 blocks (~9.1 days) | Pruned | All blocks retained | Full block/transaction indexing from genesis without full historical state. |
| **`snap`** | 65,536 blocks (~2.3 days) | **Permanent** (immutable cold files, continuous build/prune during sync) | All blocks retained | **Recommended production archive & snapshot-seeding node.** |
| **`archive`** | 65,536 blocks (or unbounded if cold disabled) | **Permanent** (cold build defers during far-behind catch-up) | All blocks retained | Full historical state archive (`eth_call`, `debug_trace*` at any height). |

Additional `[history]` retention overrides can be passed via `--config <file.toml>` (guarded against shrinking below TRON's 65,536-block TAPOS/tx-dedup floor in block-expiring modes). Queries targeting pruned blocks return structured EIP-4444 JSON-RPC error `4444`, TRON HTTP `410 Gone`, or gRPC `FailedPrecondition`.

---

## APIs, Ports & Endpoints

| Interface | Default Port | Flag | Notes |
| :--- | :---: | :--- | :--- |
| **P2P TCP** | `18888` | `--p2p.port` | TRON `libp2p` wire transport (`--maxpeers 30`). |
| **Discovery UDP** | `18888` | `--discover.port` | Kademlia UDP discovery (`0` reuses `--p2p.port`). |
| **TRON HTTP API** | `8090` | `--http.port` | 228 routes across `/wallet/*`, `/walletsolidity/*`, `/walletpbft/*` (100% non-shielded `java-tron` parity). |
| **JSON-RPC & WebSocket** | `8545` | `--jsonrpc.port` | `eth_*`, `net_*`, `web3_*`, `buildTransaction`, `debug_trace*`, `gtron_*`, WS `eth_subscribe`. |
| **TRON gRPC API** | `50051` | `--grpc.port` | `Wallet`, `WalletSolidity`, and `Database` services (`0` disables). |
| **Prometheus Metrics** | `6061` *(off)* | `--metrics --metrics.port` | Loopback-only by default (`--metrics.addr 127.0.0.1`). |
| **pprof & Debug** | *(off)* | `--pprof.port` | Loopback-only (`--pprof.addr 127.0.0.1`). **Never expose publicly.** |
| **Snapshot HTTP Seed** | `6072` *(off)* | `--snapshot.serve` | Serves signed immutable catalogs & segments with HTTP Range. |

### Example Queries

```bash
# TRON HTTP API: node info, latest block, and solidified block
curl -sS -X POST http://127.0.0.1:8090/wallet/getnodeinfo
curl -sS -X POST http://127.0.0.1:8090/wallet/getnowblock
curl -sS -X POST http://127.0.0.1:8090/walletsolidity/getnowblock

# JSON-RPC: client version & current block number
curl -sS -X POST http://127.0.0.1:8545 \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","method":"web3_clientVersion","params":[],"id":1}'
```

---

## CLI Subcommands & Database Maintenance

```bash
gtron version                               # Print client version, protocol parity, and Sapling status
gtron init [--testnet | --genesis <file>]   # Initialize genesis block without starting networking

# Database inspection & recovery
gtron db stage-status --datadir <dir>       # Inspect sync/history/freezer stage progress
gtron db freezer-status --datadir <dir>     # Inspect Ancient V2 coverage and health
gtron db storage-alerts --datadir <dir>     # Check disk, lag, and prune-mode health alerts
gtron db verify-muhash --datadir <dir>      # Verify MuHash3072 commitment HEAD against latest state
gtron db inspect --datadir <dir>            # Multi-tier chaindata / history / state-snapshots sizing
gtron db rebuild-tx-indexes --datadir <dir> # Rebuild transaction lookup indexes via ETL
gtron db rebuild-section-blooms --datadir <dir>
gtron db audit-balance-traces --datadir <dir>

# Snapshot lifecycle
gtron snapshot bootstrap --datadir <dir> --snapshot.fetch.mode full   # Zero-replay windowed bootstrap (all|snap|archive|blocks|full|minimal)
gtron snapshot sync --datadir <dir> --snapshot.fetch.mode snap        # Selective catalog segment download
gtron snapshot build-latest --datadir <dir>                           # Build certified latest-state snapshot segments offline
gtron snapshot verify --datadir <dir>       # Cryptographically verify local snapshot integrity
gtron snapshot publish-catalog --datadir <dir>
gtron snapshot compact-event-logs --datadir <dir>

# Safe offline rewind (uses inverse deltas; never drops to genesis when guarded)
gtron --datadir <dir> \
  --sync.restart-from <height> \
  --sync.restart-require-incremental \
  --sync.restart-only
```

---

## Development & Testing

```bash
# Run full pure-Go unit test suite
make test

# Run full test suite with CGO + native Sapling enabled
make test-sapling

# Static analysis & linting
go vet ./...
make lint

# Conformance replay smoke check
make conformance-replay

# End-to-end HTTP transaction flow suite on local devnet
make system-test-flows

# Live P2P interop tests against a running java-tron node
JAVA_TRON_ADDR=127.0.0.1:18888 JAVA_TRON_NETWORK=0 \
  go test -tags=integration ./p2p/ -run TestJavaTron -v

# Regenerate protobuf stubs after updating proto/**/*.proto (requires protoc + protoc-gen-go-grpc)
make proto
```

---

## Documentation & Deployment

- **Documentation index**: [docs/README.md](docs/README.md)
- **Operations & Observability**: [docs/operations/observability.md](docs/operations/observability.md), [docs/operations/snapshot-bootstrap.md](docs/operations/snapshot-bootstrap.md)
- **Compatibility & Interop**: [docs/compatibility/java-tron-release-parity-20261124.md](docs/compatibility/java-tron-release-parity-20261124.md), [docs/compatibility/fork-gates.md](docs/compatibility/fork-gates.md), [docs/compatibility/p2p-interop-status.md](docs/compatibility/p2p-interop-status.md)
- **Deployment Templates**: [`deploy/systemd/`](deploy/systemd/), [`deploy/observability/`](deploy/observability/), [`deploy/nginx/`](deploy/nginx/)

---

## Contributing & Security

- **Protocol Source of Truth**: Whenever a specification ambiguity arises, [tronprotocol/java-tron](https://github.com/tronprotocol/java-tron) is the authoritative reference.
- **Security Disclosures**: See [SECURITY.md](SECURITY.md) for responsible disclosure guidelines and operational hardening requirements.

---

## License

`go-tron` is licensed under the **GNU Lesser General Public License v3.0 (LGPL-3.0)**. See [LICENSE](LICENSE) for the full license text.
