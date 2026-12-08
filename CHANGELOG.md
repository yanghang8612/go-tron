# Changelog

All notable changes to `go-tron` (`gtron`) are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and `go-tron` adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html) independently of the aligned TRON / `java-tron` protocol version.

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
