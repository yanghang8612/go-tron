# go-tron (`gtron`)

[![Release](https://img.shields.io/badge/release-v1.0.0--rc.1-blue)](CHANGELOG.md)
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
  - All **38 TRON native contract types** (37 distinct actuators; smart-contract create/trigger share `VMActuator`), including Stake 1.0 & 2.0, delegated resource accounting, TRC-10, DEX/Market, governance proposals, and native **Sapling zk-SNARK** verification via `librustzcash`.
  - Full **TVM** execution engine supporting Cancun (`TLOAD`, `TSTORE`, `MCOPY`), Blob (`BLOBHASH`, `BLOBBASEFEE`), Prague (`TIP-2935`), and Osaka (`CLZ`, `MODEXP`, `P-256`), TIP-1327 dynamic energy pricing, Proposal 99/102 storage migration, and Java-exact frame rollback & V0 storage commit semantics.
- **Erigon 3.5-Aligned Four-Tier Hot/Cold Storage Engine (Locked v1.0 Formats)**:
  - Replaces heavy Merkle-trie storage overhead with flat temporal domains backed by a custom-tuned **Pebble** LSM store (`chaindata` 16 KiB L5 Zstd / L6 `ZstdBetter`, `history` uncompressed L0–L5 / 16 KiB L6 `ZstdBetter`, bounded shared Zstd encoder memory, 128-table `GetCursor`), **MuHash3072** out-of-band state commitment (`compact-v3`, < 16 KiB on-disk metadata, AMD64 BMI2/ADX accelerated), **Ancient Freezer V2** (Zstandard dictionary-compressed 65,536-block immutable segments, **48-bit Elias-Fano `tx-index` V4**, and rolling block-history expiry in `full`/`minimal` modes), and **Immutable Cold Snapshots**: key-clustered **History V7 + self-indexed V13** (zero standalone `.idx` files), **Compact Routing V2/V3** (storage/aux V2 + account V3), and txDict-free **Event-Log V8 + Index V3** with on-demand `txHash` hydration and hybrid cold+hot `eth_getLogs`.
  - Zero-replay OtterSync-style windowed snapshot bootstrap (`build-latest`, mode-aware `--snapshot.fetch.mode`), Ed25519-signed immutable catalogs, resumable HTTP Range distribution, fine-grained `--prune.distance.{blocks,history}` controls, and opt-in `--state.storage-preimages` recording.
  - Bidirectional pruned-node P2P interop (`LowestBlockNum` advertisement & `LIGHT_NODE_SYNC_FAIL` handling) plus structured pruned-history RPC error contracts (EIP-4444 JSON-RPC `4444`, TRON HTTP `410 Gone`, gRPC `FailedPrecondition`).
- **Comprehensive Developer & Operator APIs**:
  - TRON HTTP API (**275 registered routes**: 228 routes across `/wallet/`, `/walletsolidity/`, `/walletpbft/` including aliases plus **47** historical archive routes under `/walletarchive/`).
  - TRON gRPC `Wallet` (119), `WalletSolidity` (39), and `Database` (4) services (**162 active non-shielded RPCs**).
  - Ethereum-compatible **JSON-RPC + WebSocket** (**53 business methods** — 54 including `rpc_modules` — across `eth_*`, `net_*`, `web3_*`, top-level `buildTransaction`, `eth_subscribe`/`eth_unsubscribe`, `gtron_storageAlerts`/`gtron_stageStatus`/`gtron_freezerStatus`, `debug_trace*` [`callTracer` with `onlyTopCall`/`withLog`, `prestateTracer` with `diffMode`, `4byteTracer`, `flatCallTracer`, `stateOverrides`, `blockOverrides`, intra-block `AsOf(txNum)` per-tx state tracing with replay fallback, and trace timeouts], and Parity/Erigon **`trace_*`** [`trace_transaction`, `trace_block`, `trace_call`]).
  - Built-in shared 3-tier `GlobalRateLimiter` (with a dedicated `/walletarchive/*` namespace), configurable bind addresses & port-0 disable, CORS & WebSocket Origin validation, JSON-RPC request timeout budgets (`--rpc.timeout`) & HTTP write timeouts (`--http.write-timeout`), dedicated loopback **Prometheus** metrics (`/metrics` & Erigon-compatible `/debug/metrics/prometheus` including per-route HTTP/gRPC latency summaries), **pprof**, and structured rotating logs.

---

## Mainnet Sync & Compatibility Status

> **Live Mainnet Verification Snapshot** (observed late December 2026 on a genesis-synced `--prune.mode snap` mainnet node running the locked v1.0 storage stack):

| Metric | Observed Value |
| :--- | :--- |
| **Mainnet Chain Head** | Synced from Genesis (`#0`) to live tip (`#89,138,850+`, `eth_syncing: false`) |
| **Protocol Alignment** | `GreatVoyage-v4.8.2.4` (Mainnet Block Version `39` / Nile `40`) + `v4.8.3` security hardening |
| **Chain Parameters Parity** | `81 / 81` mainnet parameters exact match vs. co-located `java-tron` |
| **Hot Latest State (`chaindata/`)** | Pebble LSM (`L5` 16 KiB Zstd / `L6` 16 KiB `ZstdBetter`); MuHash3072 `compact-v3` commitment metadata `< 16 KiB` |
| **Hot History Buffer (`history/`)** | 65,536-block default retention target in `snap` mode (`L6` 16 KiB `ZstdBetter`, cross-block shared chunks + V4 epoch postings) |
| **Ancient Freezer & Cold History** | Pure Ancient V2 + `tx-index` V4 (combined with hot tail for full `0 .. tip` coverage), key-clustered History V7+V13, Compact Routing V2/V3, and Event-Log V8+V3; deep historical `eth_call`, `eth_getLogs`, `debug_trace*`, `trace_*`, and `/walletarchive/*` verified |
| **Production Memory Profile** | `GOMEMLIMIT=20GiB`, `MALLOC_ARENA_MAX=4`, `--db.cache 12288` within a `40G` cgroup budget (`GOMEMLIMIT=8GiB` on 32 GiB hosts) |

> **v1.0 Storage & CLI Upgrade Boundary**: `master` locks storage to pure v1.0 formats (Ancient V2, `tx-index` V4, History V7+V13, Event-Log V8+V3, Compact Routing V2/V3, MuHash3072 `compact-v3` / manifest v4) and deterministic serial execution, with production defaults locked on (including async commit and background cold compaction). Nodes already on MuHash `compact-v3` / manifest v4 with legacy segment formats (Freezer V1, `tx-index` V1–V3, History V1–V6 / V1–V12, Event-Log V1–V7, uncompressed routing) can complete offline conversion on the `archive/pre-v1-legacy-cleanup` git tag before upgrading; older pre-MuHash or `compact-v2` / manifest v3 datadirs require a fresh genesis sync or compatible snapshot bootstrap.

### Node Role Readiness

| Role | Status | Notes |
| :--- | :---: | :--- |
| **Mainnet / Nile Full Node** | **RC (`v1.0.0-rc.1`)** | Live tip sync, HTTP/gRPC/JSON-RPC/WS, P2P & PBFT verification operational. |
| **Mainnet / Nile Archive Node (`snap` / `archive`)** | **RC (`v1.0.0-rc.1`)** | Deep historical `eth_call`, `eth_getLogs`, and `debug_trace*` operational from genesis. |
| **Super Representative (Block Producer / PBFT)** | **Beta** | Verified on private mixed Go+Java SR clusters; mainnet SR shadow validation in progress. |

### Client Identification vs. `java-tron`

To let operators, RPC routers, and telemetry distinguish `go-tron` nodes from `java-tron` nodes without breaking P2P wire compatibility:

| Interface | `java-tron` | `go-tron` (`gtron`) |
| :--- | :--- | :--- |
| **JSON-RPC `web3_clientVersion`** | `TRON/v4.8.2.4/Linux/Java1.8` | `go-tron/v1.0.0-rc.1[-<commit>]/<os>-<arch>/<goVer>` |
| **HTTP `/wallet/getnodeinfo`** | `configNodeInfo.codeVersion: "4.8.2.4"` | `client: "go-tron"`, `version: "1.0.0-rc.1[-<commit>]"`, `protocolVersion: "4.8.2.4"`, `configNodeInfo.codeVersion: "go-tron/v1.0.0-rc.1[-<commit>]"` |
| **gRPC `Wallet.GetNodeInfo`** | `configNodeInfo.codeVersion: "4.8.2.4"` | `configNodeInfo.codeVersion: "go-tron/v1.0.0-rc.1[-<commit>]"` |
| **P2P `HelloMessage.codeVersion`** | `"4.8.2.4"` | `"4.8.2.4"` *(intentionally protocol-identical for wire interop)* |

### Known Compatibility Boundaries vs. `java-tron`

- **Event Plugin V2/V3**: `gtron` does not ship a Kafka/MongoDB Java Event Plugin adapter. Use native JSON-RPC WebSocket subscriptions (`eth_subscribe`) or historical `eth_getLogs` over cold event-log snapshots.
- **API Rate Limiting & DoS Caps**: Shared 3-tier `GlobalRateLimiter` parity across HTTP, JSON-RPC, and gRPC is built in (`--ratelimit.global-qps`, `--ratelimit.global-ip-qps`, `--ratelimit.global-api-qps`, `--ratelimit.api-non-blocking`, `--ratelimit.http`, `--ratelimit.rpc`, plus a dedicated `/walletarchive/*` namespace, `--grpc.max-concurrent-streams`, `--rpc.max-{batch,response,request}-size`, `--rpc.logs.max-{block-range,subtopics,addresses}`, `--rpc.max-filters`, `--rpc.ws.*`, and `--http.write-timeout`/`--rpc.timeout`).
- **Shielded Wallet RPCs & Deprecated Services**: All active non-shielded TRON HTTP routes (**228 registered routes** across `/wallet/`, `/walletsolidity/`, `/walletpbft/` including aliases, plus **47** historical `/walletarchive/*` archive routes), JSON-RPC + WS methods (**53 business methods**, 54 including `rpc_modules`: all `java-tron` `eth_*`/`net_*`/`web3_*`/`buildTransaction` methods plus `debug_trace*`, `trace_*`, `gtron_*`, and `eth_subscribe`), and gRPC methods (`Wallet` 119/119, `WalletSolidity` 39/39, `Database` 4/4) are implemented. Interactive Sapling shielded wallet key/note-scanning RPCs (22 HTTP / 33 gRPC), removed `WalletExtension`, legacy Storage gRPC stubs, and deprecated `Monitor.GetStatsInfo` are out of scope.

---

## Architecture Overview

```mermaid
flowchart TB
    P2P["P2P Layer (libp2p TCP + Kademlia UDP + EIP-1459 DNS Tree)"] --> Handler["TronHandler / Sync / Broadcaster / PBFT"]
    Handler --> Pool["TxPool"]
    Handler --> Chain["BlockChain + KhaosDB + BlockBuffer"]
    Chain --> Exec["StateProcessor + 38 Contract Types + TVM + Sapling zk-SNARK"]
    Chain --> Cons["Consensus (27-SR DPoS + PBFT + Backup Failover)"]
    Exec --> State["StateDB + Flat Domains + MuHash3072"]

    subgraph Storage["Four-Tier Hot / Cold Storage (<datadir>/gtron/)"]
        Hot["1. chaindata/ (Hot Pebble: latest state, MuHash HEAD, recent blocks)"]
        Hist["2. history/ (Hot History Pebble: changesets, postings, tx-range)"]
        Cold["3. state-snapshots/ (Immutable Cold History V7+V13, Compact Routing V2/V3, Event-Log V8)"]
        Anc["4. ancient/ (Freezer V2: Zstd-dict 65,536-block bodies, receipts, tx-index V4)"]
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

> **Tuning tip**: Production nodes default to `--db.cache 4096` (4 GiB; `256` MiB in `--dev` / offline maintenance subcommands), `--db.handles 4096` (auto-raised and clamped to `RLIMIT_NOFILE/2`), async commit pipeline depth `4`, and `200 MiB × 10` compressed log rotation. On 32–64 GiB mainnet archive hosts, increase open file descriptors (`ulimit -n 131072` / `LimitNOFILE=131072`), set `MALLOC_ARENA_MAX=4` on Linux glibc hosts (already built into [`Dockerfile`](Dockerfile)), and scale `--db.cache` up to `8192`–`12288` with `GOMEMLIMIT=8GiB`–`20GiB`. See [`deploy/systemd/gtron.service`](deploy/systemd/gtron.service) for the reference mainnet unit.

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
tar -xzf gtron-v1.0.0-rc.1-linux-amd64.tar.gz
./gtron-v1.0.0-rc.1-linux-amd64/gtron version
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

# Run a TRON Mainnet snap node (give Pebble generous stop-timeout for clean shutdown;
# MALLOC_ARENA_MAX=4 is built into the image; default --db.cache=4096 / --db.handles=4096)
docker run -d --name gtron-mainnet \
  --stop-timeout 600 \
  --ulimit nofile=131072:131072 \
  -e GOMEMLIMIT=20GiB \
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
# Async commit, v1.0 storage formats, and background compaction/pruning are enabled by default.
GOMEMLIMIT=20GiB MALLOC_ARENA_MAX=4 ./build/bin/gtron \
  --datadir /var/lib/gtron/mainnet \
  --prune.mode snap \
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
  --prune.mode full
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

`--dev.full-features` (default `true`) activates the standard devnet governance feature bundle at genesis (newer opt-in proposals such as Proposal 102 remain separately configurable); `--dev.maintenance-interval` lets you test proposals and reward settlement within seconds.

### 4. Bootstrap from Signed Snapshots

Instead of syncing from genesis, a fresh node can bootstrap from a signed immutable snapshot catalog that includes verified `latest`, history, and `chain-freezer` segments (built with `gtron snapshot build-freezer` before publishing; see [docs/operations/snapshot-bootstrap.md](docs/operations/snapshot-bootstrap.md)):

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
  --backup.members <peer-ip:port> \
  --backup.priority 10 \
  --backup.auth-key <shared-hmac-secret>
```

> **Note**: For isolated SR relay topologies using `--p2p.fast-forward` (which disables built-in bootnodes and DNS discovery), also specify `--p2p.fast-forward-nodes` and/or `--p2p.active` relay peers.
> **Security**: Never pass private keys on the command line on shared hosts — prefer `GTRON_WITNESS_KEY` or a `0600` `--witness.keys-file`.

---

## Storage & Pruning Modes (`--prune.mode`)

Modeled on Erigon's retention semantics, `--prune.mode` controls how historical state, cold snapshots, and ancient blocks are retained. **Select your prune mode before initial sync** — changing modes on an existing `datadir` is guarded by on-disk safety markers.

| Mode | Hot History Window | Cold State Snapshots | Ancient Blocks | Intended Use Case |
| :--- | :---: | :---: | :---: | :--- |
| **`full`** *(default)* | 262,144 blocks (~9.1 days) | Pruned *(not required before deletion)* | Rolling expiry (262,144 blocks; `#0` pinned; deletes without cold copies) | General-purpose full node & recent state/block queries (EIP-4444 / Erigon 3.5 `full`). |
| **`minimal`** | 65,536 blocks (~2.3 days) | Pruned *(not required before deletion)* | Rolling expiry (65,536 blocks; `#0` pinned; deletes without cold copies) | Disk-constrained validators and lightweight nodes aligned to TRON's TAPOS/tx-dedup window. |
| **`blocks`** | 262,144 blocks (~9.1 days) | Pruned *(not required before deletion)* | All blocks retained | Full block/transaction indexing from genesis without full historical state. |
| **`snap`** | 65,536-block target (~2.3 days; backlog allowed during catch-up) | **Permanent** (immutable cold files; hot history pruned only after cold coverage) | All blocks retained | **Recommended production archive & snapshot-seeding node.** |
| **`archive`** | 65,536-block target (hot history pruned only after cold coverage; unbounded if cold disabled) | **Permanent** (cold build defers during far-behind catch-up) | All blocks retained | Full historical state archive (`eth_call`, `debug_trace*`, `trace_*` at any height). |

Fine-grained retention overrides can be configured via `--prune.distance.blocks` (minimum `65,536` blocks in block-expiring modes to preserve TRON's TAPOS/tx-dedup floor), `--prune.distance.history`, or `[history]` sections in `--config <file.toml>`. Opt-in contract storage slot preimage recording (`sp1-` prefix) can be enabled with `--state.storage-preimages`. Queries targeting pruned blocks return structured EIP-4444 JSON-RPC error `4444`, TRON HTTP `410 Gone`, or gRPC `FailedPrecondition`.

---

## APIs, Ports & Endpoints

| Interface | Default Port | Flags | Notes |
| :--- | :---: | :--- | :--- |
| **P2P TCP** | `18888` | `--p2p.port` | TRON `libp2p` wire transport (`--maxpeers 30`). |
| **Discovery UDP** | `18888` | `--discover.port` | Kademlia UDP discovery (`0` reuses `--p2p.port`). |
| **TRON HTTP API** | `8090` | `--http.addr`, `--http.port`, `--http.corsdomain`, `--http.write-timeout` | **275 registered routes** across `/wallet/*`, `/walletsolidity/*`, `/walletpbft/*` (228) and `/walletarchive/*` (47). Set port `0` to disable. |
| **JSON-RPC & WebSocket** | `8545` | `--jsonrpc.addr`, `--jsonrpc.port`, `--rpc.corsdomain`, `--rpc.timeout` | **53 business methods** (54 incl. `rpc_modules`): `eth_*`, `net_*`, `web3_*`, `buildTransaction`, `debug_trace*`, `trace_*`, `gtron_*`, WS `eth_subscribe`. Set port `0` to disable. |
| **TRON gRPC API** | `50051` | `--grpc.addr`, `--grpc.port`, `--grpc.max-concurrent-streams` | `Wallet`, `WalletSolidity`, and `Database` services (**162 active non-shielded RPCs**; `0` disables). |
| **Prometheus Metrics** | `6061` *(off)* | `--metrics --metrics.addr --metrics.port` | Loopback-only by default (`127.0.0.1`), including per-route HTTP/gRPC latency summaries. |
| **pprof & Debug** | *(off)* | `--pprof.addr`, `--pprof.port` | Defaults to loopback (`127.0.0.1`). **Never expose publicly.** |
| **Snapshot HTTP Seed** | `6072` *(off)* | `--snapshot.serve` | Requires `--snapshot.catalog-signing-key-file` on `snap`/`archive`; serves signed immutable catalogs & segments with HTTP Range. |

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
gtron db stage-status --datadir <dir>                  # Inspect sync/history/freezer stage progress
gtron db freezer-status --datadir <dir>                # Inspect Ancient V2 coverage and health
gtron db storage-alerts --datadir <dir>                # Check disk, lag, and prune-mode health alerts
gtron db verify-muhash --datadir <dir>                 # Verify MuHash3072 commitment HEAD against latest state
gtron db inspect --datadir <dir>                       # Multi-tier chaindata / history / state-snapshots sizing
gtron db inspect-pebble-compression --datadir <dir>    # Read-only Pebble SST codec & data-block size audit
gtron db compact-l6 --datadir <dir>                    # Offline recompress legacy L6 SSTs into 16 KiB ZstdBetter
gtron db direct-history-capability                     # Print static binary direct-history capability JSON
gtron db rebuild-tx-indexes --datadir <dir>            # Rebuild transaction lookup indexes via ETL
gtron db rebuild-section-blooms --datadir <dir>
gtron db audit-balance-traces --datadir <dir>

# Snapshot lifecycle
gtron snapshot bootstrap --datadir <dir> --snapshot.fetch.mode full   # Zero-replay windowed bootstrap (all|snap|archive|blocks|full|minimal)
gtron snapshot sync --datadir <dir> --snapshot.fetch.mode snap        # Selective catalog segment download
gtron snapshot build-latest --datadir <dir>                           # Build certified latest-state snapshot segments offline
gtron snapshot verify --datadir <dir>       # Cryptographically verify local snapshot integrity
gtron snapshot publish-catalog --datadir <dir> --snapshot.signing-key-file <key>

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
