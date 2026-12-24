# Changelog

All notable changes to `go-tron` (`gtron`) are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and `go-tron` adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html) independently of the aligned TRON / `java-tron` protocol version.

---

## [Unreleased]

---

## [v1.0.0-rc.1] - 2026-12-24

First `v1.0.0` release candidate of `go-tron` (`gtron`), locking v1.0 storage formats and CLI defaults after 260+ commits since `v0.9.0-rc.2` (full-stack dual-audit hardening, Stage A–E lossless storage compression, archive/trace API expansion, and legacy cleanup, verified on live mainnet tip `#89,138,850+`).

### Breaking Changes (v1.0 Storage & CLI Contract)

- **Locked Pure v1.0 Storage Formats (No Pre-v1.0 Legacy Writers/Readers)**:
  - Locked cold state history to key-clustered **V7 (`gtkcseg1`) + self-indexed V13 (`gtsdckv1`)** (zero standalone `.idx` files), cold routing to **Compact Routing V2/V3** (`GTSTRT02` / `GTAUXR02` storage & aux V2 + `GTACRT03` account V3), cold event logs to txDict-free **V8 (`gtevlg8`, internal V5 lookup `gtevli5`)** paired 1:1 with **Index V3 (`gtevlx3`, V4 address lookup + Topic Bloom V1)**, ancient storage to **Pure Freezer V2** (removing mutable Freezer V1 flat tables and codec-1 writes), and ancient tx-index to **V4** (48-bit Elias-Fano).
  - Removed pre-MuHash branch commitment, hot posting V3, `StateAccountV2` aliases, overlay V1 upgrades, and the unwired `history_staging` runtime mover/CLI. Existing MuHash `compact-v3` / manifest v4 datadirs with pre-v1.0 segment formats fail closed with actionable guidance referencing git tag `archive/pre-v1-legacy-cleanup` (older pre-MuHash or `compact-v2` / manifest v3 datadirs require fresh sync or compatible snapshot bootstrap).
- **Deterministic Serial Execution Only & Simplified v1.0 Defaults**:
  - Permanently removed the speculative/parallel execution stack (`--exec.parallel-transfers`, `--exec.parallel-vm`, `--exec.shadow-sample`), `TransactionAccessRecorder`/`TransactionWriteSet` hooks, and one-off mainnet legacy repairs.
  - Locked v1.0 production defaults on (pipelined `--sync.async-commit` with default pipeline depth `4`, history capture, hot changeset dedup, background event-log compaction, posting/range pruning), calibrated out-of-the-box node defaults (`--db.cache` `4096` MiB and `--db.handles` `4096` auto-clamped to `RLIMIT_NOFILE/2` on mainnet/testnet while preserving lightweight `256` MiB / `500` handles / `64` MiB memtable defaults in `--dev` and offline maintenance subcommands, `--log.file.max-size` `200` MiB × `10` backups, and `MALLOC_ARENA_MAX=4` in `Dockerfile`), and moved retired flags to hidden transition shims in `cmd/gtron/deprecated_flags.go` (rejecting unsafe overrides and retired maintenance-hold environment variables before DB open).

### Added

- **Parity/Erigon `trace_*` API & Expanded Debug Tracing**:
  - Added `trace_transaction`, `trace_block`, and `trace_call` alongside `flatCallTracer`, `blockOverrides`, EIP-1898 `blockHash` snapshot pinning, and intra-block `AsOf(txNum)` per-tx state tracing (with pre-tx replay fallback and pinned ChainDB cold `EventLogReader` binding for Ancient V2 receipt log hydration).
- **TRON Historical Archive HTTP Namespace (`/walletarchive/*`)**:
  - Added **47** `/walletarchive/*` routes (including `/walletarchive/getcontractinfo` and `/walletarchive/getmemofee`) with a dedicated rate-limit namespace (`OnArchiveServlet`) and batched deep-history KV reconstruction for assets, witnesses, proposals, exchanges, dynamic properties, and directional delegations.
- **Fine-Grained Prune Controls & Contract Storage Slot Preimages**:
  - Added `--prune.distance.blocks` and `--prune.distance.history` CLI overrides and opt-in contract storage slot preimage recording (`--state.storage-preimages`, `sp1-` rawdb prefix, zero overhead when disabled).
- **HTTP/RPC/gRPC Security, Bind & Observability Knobs**:
  - Added `--http.addr`, `--jsonrpc.addr`, `--grpc.addr`, port-0 server disable, shared CORS + WebSocket Origin validation (`--http.corsdomain`, `--rpc.corsdomain`), HTTP write timeout (`--http.write-timeout`), entry-anchored JSON-RPC request timeout budgets (`--rpc.timeout`), configurable `--rpc.logs.max-addresses`, `--rpc.max-filters`, `--rpc.max-filter-items`, and `--rpc.ws.{max-conns,max-subs-per-conn,ping-interval}`, plus bounded-cardinality per-route Prometheus latency summaries (`_count` + quantiles via go-ethereum metrics) for TRON HTTP and gRPC.
- **Pebble Compression Inspection & Offline L6 Recompression**:
  - Added `gtron db inspect-pebble-compression` and `gtron db compact-l6`.

### Performance & Storage Compression

- **Stage A–E Lossless Mainnet Storage Compression**:
  - Pebble 16 KiB cold SSTables (`chaindata` L5 Zstd / L6 `ZstdBetterCompression`; `history` uncompressed L0–L5 / L6 `ZstdBetterCompression`), bounded shared Zstd encoder memory (256 KiB window, `lowMem`, `[2,16]` concurrency — eliminating ~614 MiB idle heap on 16-core hosts), and fixed CLOCK-Pro over-sharding.
  - Key-clustered cold state history V7+V13 (zero `.idx`), Compact Routing V2/V3 (storage/aux V2 `GTSTRT02`/`GTAUXR02` + account V3 `GTACRT03`), 48-bit Elias-Fano `tx-index` V4, and txDict-free Event-Log V8 with on-demand `ancient/v2/bodies` hydration and background verification prewarm eliminating cold-open latency spikes.
- **Execution, Sync, MuHash & Archive Hot Paths**:
  - Added **AMD64 BMI2/ADX assembly MuHash3072** multiplication and `SinglePassCommit` domain change staging.
  - Raised Pebble `GetCursor` limit to 128 tables, pooled flush/changeset/kvDirty buffers, added 2-gen `cleanAccountCache`/permission/reward-cycle caches, TAPOS ring optimization, sharded auxiliary KV routing (initially `GTAUXR01`, subsequently locked into Compact Routing V2 `GTAUXR02`), V13 cached lazy prefix + batched hot posting lookups, and shallow-copy compact `tx_infos` / zero-map streaming TRON JSON encoding.
  - Eliminated rate-limiter `RWMutex` contention via `sync.Map` + lock-free MRU IP fast path and cached immutable head `DynamicProperties` snapshots.

### Fixed

- **Full-Stack 9-Subsystem Dual-Audit Hardening**:
  - Completed comprehensive multi-round cross-audits across `vm`/`actuator`/`zksnark`, `core`/`txpool`/`producer`, `core/state`/`pruning`, `core/rawdb`/`freezer`, `snapshots`, `p2p`/`node`, `net`/`sync`/`pbft`, `internal/tronapi`/`grpcapi`/`jsonrpc`/`ratelimit`, and `cmd/gtron`/`db-compare`, closing crash-recovery `fsync` barriers, tombstone/rollback/reorg races, V2 freezer fencing & alignment bridges, verification cache v2 magic checks, destructive prune safety, and Java wire/JSON/BigDecimal/charset edge cases.
- **Pure-V2 Freezer Observability & Alerts**:
  - Wired `r.v2Errors` (`chain_freezer_v2_errors` gauge backing `GtronFreezerV2Errors`) on non-shutdown V2 `OnePass` failures (without double-counting specialized `txIndexErrors` or `blockExpiryErrors`), alongside pure-V2 `VisibleSize` and `ancient/{read,write,size}` metrics.
- **CLI & CI Devnet Parity**:
  - Updated `cmd/txsign` to preserve `raw_data` and `visible` verbatim via `json.RawMessage` (avoiding 64-bit integer precision loss and satisfying strict Java/Go `/wallet/broadcasttransaction` validation in end-to-end devnet system tests), hardened `scripts/system_test_flows.sh` (block-1 readiness wait, printable-ASCII TRC10 name, future `start_time` margin, plain-ASCII/hex `asset_issued_ID` encoding, and 12s WS receive timeout), and aligned `core/freezer` tests to pure-V2 `VisibleSize == V2Size`.

---

## [v0.9.0-rc.2] - 2026-12-09

Second public release candidate of `go-tron` (`gtron`), completing Erigon 3.5 storage/RPC/tracing parity waves, zero-replay windowed snapshot bootstrap, TVM/StateDB/sync hot-path performance optimizations, and concurrency/stage-boundary hardening verified on live mainnet tip (`#88,704,000+`).

### Added

- **Rolling Block-History Expiry & Prune Mode Alignment (Erigon 3.5)**:
  - Aligned `--prune.mode=full` (`262,144` blocks) and `--prune.mode=minimal` (`65,536` blocks, matching TRON's TAPOS/tx-dedup window) with Ancient V2 rolling segment expiry, genesis `#0` pinning, `StageChainBlockExpiry` persistence, and derived hot-row cleanup (`at-`/`btrace-`/`psd-`/`tbi-`/`mti-`).
  - Added fail-closed unwind/replay bounds against `LowestBlockNum` and hot state-history floors, plus operator retention-window guardrails.
- **Pruned-History RPC Contracts & Hybrid `eth_getLogs`**:
  - Structured pruned-history error contracts across JSON-RPC (EIP-4444 code `4444`), TRON HTTP (`410 Gone`), and gRPC (`FailedPrecondition`).
  - Hybrid cold-prefix + hot-tail `eth_getLogs` execution and configurable `--rpc.logs.max-block-range` / `--rpc.logs.max-subtopics`.
- **Bidirectional Pruned-Node P2P Interop**:
  - Advertise `LowestBlockNum` in P2P hello/chain-summary, return `LIGHT_NODE_SYNC_FAIL` for expired block fetch requests, and avoid selecting pruned peers for missing historical ranges.
- **Expanded Debug Tracers & `debug_traceCall` Overrides**:
  - Added `prestateTracer` (default + `diffMode`), `4byteTracer`, `callTracer` (`onlyTopCall`, `withLog`), `debug_traceCall` `stateOverrides` (supporting both legacy and Proposal-102 optimized storage layouts with `ContractMetadata` `CodeHash` sync), `finalized`/`input` handling, and cooperative RPC trace timeout enforcement across TVM, `VMActuator`, and nested calls.
- **Zero-Replay OtterSync-Style Windowed Snapshot Bootstrap**:
  - Added offline `gtron snapshot build-latest`, fail-closed `PagedDelegationCertified` manifest certification, mode-aware `--snapshot.fetch.mode` (`all|snap|archive|blocks|full|minimal|latest`), and windowed `full`/`minimal`/`blocks` restore with ETL-sorted derived index construction and local manifest reconciliation.
- **Operator Diagnostics, Memory Budgeting & Observability**:
  - Added `gtron_storageAlerts` JSON-RPC endpoint (with single shared MVCC snapshot across stage/freezer/MuHash checks), `gtron db verify-muhash`, multi-tier `gtron db inspect`, FD- and memory-bounded `.seg` reader sub-cache in `ImmutableReadCache` scaled to `GOMEMLIMIT`, live `blockbuffer` memory/layer Prometheus gauges, and block-expiry / pruned-peer / MuHash metrics and alert rules.
- **Shared 3-Tier API Rate Limiter & Full Non-Shielded API Parity (`java-tron 4.8.2.4` / `4.8.3`)**:
  - Implemented `internal/ratelimit` mirroring `java-tron`'s shared 3-tier `GlobalRateLimiter` (`global.qps=50000`, `global.ip.qps=10000` with 10k-entry/1h LRU+TTL cache, per-endpoint `DefaultBaseQqsAdapter` `global.api.qps=1000`, plus `QpsRateLimiterAdapter`, `IPQPSRateLimiterAdapter`, and `GlobalPreemptibleAdapter`), `apiNonBlocking` switch, per-endpoint-before-global ordering with leak-free semaphore release, exact HTTP/JSON-RPC (`{"Error":"lack of computing resources"}`) and gRPC (`ResourceExhausted`) rejection responses, Prometheus gauges, and `--ratelimit.*` / `--rpc.max-{batch,response,request}-size` CLI flags.
  - Closed all remaining JSON-RPC parity gaps: added top-level un-namespaced `buildTransaction` (supporting `CreateSmartContract`, `TriggerSmartContract`, `TransferAssetContract`, and `TransferContract` with ABI, gas/fee-limit overflow checks, `permissionId`, `extraData`, and `visible`) plus `eth_protocolVersion`, `eth_coinbase`, `eth_mining`, `eth_hashrate`, and `eth_getWork`.
  - Closed all 23 missing non-shielded TRON HTTP routes across `/wallet/`, `/walletsolidity/`, and `/walletpbft/` (including `getblock`, `getblockbylatestnum`, `getcandelegatedmaxsize`, `getmarketorderbyaccount`, `getblockbalance`, `broadcasthex`, `getcontractinfo`, `totaltransaction`, `unfreezeasset`, `getmemofee`, `createCommonTransaction`, ECDSA-verified `getsignweight`/`getapprovedlist`, and solidity/PBFT `getnodeinfo`).
  - Closed all 42 missing active non-shielded `Wallet` gRPC RPCs (bringing `Wallet` to `119/119` and `WalletSolidity` to `39/39` active non-shielded parity) and added the `Database` gRPC service (`GetBlockReference`, `GetDynamicProperties`, `GetNowBlock`, `GetBlockByNum`).

### Performance

- **TVM Hot-Path Execution**: Inlined non-fork-gated hot opcodes in `Interpreter.runBaseEnergy` with 3 MiB memory-limit parity, replaced per-call deep-copied legacy storage maps with undo-journaled pooled caches preserving exact Java `HashMap` collision replay, and embedded reusable `vmKeccak` + `transferBuf` buffers on `TVM`.
- **StateDB & RawDB Storage Reads**: Added bounded per-`stateObject` committed 32B physical legacy storage row caching, zero-allocation `ReadStateKVLatestNoCopyInto` decoding into `StateDB.kvDecodeScratch`, and single atomic `GetWithPresence` in hot transaction-location lookups.
- **Parallel Tx-Dup Precheck & `BLOCKHASH` Memo**: Overlapped durable duplicate-tx `chaindb` prechecks with parallel signature prewarm (guarded by `pendingTxIndex.PruneGeneration`), and added per-block strictly-authenticated `vmBlockHashMemo` + zero-copy `blockbuffer.Buffer.getNoCopyWithPresence`.

### Fixed

- **Online Ancient Freezer V2 Migration Read Safety**: Eliminated V2-to-V1 TOCTOU read races across `Ancient`, `AncientNoCopy`, `AncientRange` (including straddling V2→V1 suffix truncation), `HasAncient`, and `Tail` during concurrent online migration.
- **Windowed Restore Derived Indexes via ETL**: Routed windowed chain-freezer restore derived index writes (`tx-`, `at-`, `tbi-`) through `etl.Collector`, avoiding Pebble L0 write amplification on large restores.
- **Durable Stage Progress Ordering**: Bounded durable `StageTxLookup` and `StageStateHistoryIndex` publication strictly to durable `bc.db` `StageFinish` (eliminating transient `TxLookup ahead of Finish` critical stage alerts during async-commit catchup/restart while keeping unsolidified tail transactions covered by `pendingTxIndex`), and refreshed expired `PostingPruneWorker` proofs in place without resetting sweep progress.
- **CI Test Determinism**: Aligned unsolidified `StageTxLookup` sync assertions, stabilized live TVM trace-timeout tests across fast CPUs, and read pre-handshake `DisconnectCodeTimeBanned` replies directly in `p2p` inbound-ban tests without racing writes against closed sockets.

---

## [v0.9.0-rc.1] - 2026-12-08

First public release candidate of `go-tron` (`gtron`), aligned to TRON **`GreatVoyage-v4.8.2.4`** (Mainnet block version `39`, Nile `40`) with `release_v4.8.3` and Zellic audit security hardening.

### Highlights

- **Full Mainnet Sync from Genesis to Tip**: Verified real-time mainnet sync past block `#88,680,000` with `81/81` chain parameters matching `java-tron` and live deep-history `eth_call` / `eth_getLogs` / `debug_trace*` archive queries.
- **Consensus, TVM & Actuators**:
  - Complete 27-SR DPoS + 3-phase PBFT (`0x34` / `0x14`) consensus and SR backup failover.
  - All 38 TRON native contract actuators including Stake 1.0/2.0, delegated resource accounting, DEX/Market, governance proposals, and native Sapling zk-SNARK verification (`third_party/librustzcash`).
  - TVM parity through Cancun (`TLOAD`/`TSTORE`/`MCOPY`/blob) and Osaka (`CLZ`/`MODEXP`/`P-256`/`TIP-2935`), TIP-1327 dynamic energy, Proposal 99/102 storage migration, V0 Java `HashMap` commit order, and nested call-frame rollback.
- **Erigon-Inspired Four-Tier Hot/Cold Storage**:
  - Custom-tuned Pebble hot store (`chaindata/` ~88 GiB at `#88.68M`), bounded hot history (`history/` ~7 GiB), immutable cold state & Event-Log V6 snapshots (`state-snapshots/`) with authenticated routing, and Ancient Freezer V2 (`ancient/`).
  - Out-of-band **MuHash3072** state commitment (< 16 KiB on-disk metadata) replacing high-I/O Merkle branch trees.
  - Ed25519-signed immutable snapshot bootstrap and resumable HTTP Range seeding.
- **P2P & Security Hardening**:
  - Full `libp2p:2.2.7/2.2.9` compatibility, Kademlia UDP discovery, EIP-1459 DNS tree discovery (`main.trondisco.net` / `nile.trondisco.net`), dual-stack IPv6, `ProtoFilter`, SR Fast-Forward relay, and Zellic / `v4.8.3` wire/KhaosDB/sync/transport hardening.
- **Unified Versioning & Client Identification**:
  - Centralized `version` package with `Makefile` `-ldflags` Git commit/date injection.
  - Clear `go-tron/v...` client identification in `web3_clientVersion`, HTTP `/wallet/getnodeinfo`, and gRPC `Wallet.GetNodeInfo` (while keeping P2P `HelloMessage.codeVersion` protocol-aligned at `4.8.2.4`).
- **APIs & Observability**:
  - 205 HTTP Wallet routes (`/wallet/`, `/walletsolidity/`, `/walletpbft/`), 115 gRPC RPCs, 42 JSON-RPC & WebSocket methods (including `debug_trace*` and `eth_subscribe`).
  - Dedicated loopback Prometheus exporter, pprof, structured rotating logs, and `db-compare` offline parity auditor.

### Known Limitations in RC1

- No Java Event Service V2/V3 Kafka/MongoDB plugin adapter (use native JSON-RPC WebSocket `eth_subscribe` or cold event-log queries).
- Shared 3-tier API `GlobalRateLimiter` is not yet implemented (`--grpc.max-concurrent-streams` is available; front public RPC endpoints with Nginx/Envoy).
- gRPC implements 115 of 203 `api.proto` methods; JSON-RPC `buildTransaction` (java-tron 4.7.7) is not yet implemented.
- Mainnet full-state `db-compare` sign-off report and full end-to-end hosted snapshot bootstrap acceptance are tracked as exit gates for `v1.0.0`.
