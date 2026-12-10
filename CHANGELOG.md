# Changelog

All notable changes to `go-tron` (`gtron`) are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and `go-tron` adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html) independently of the aligned TRON / `java-tron` protocol version.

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
