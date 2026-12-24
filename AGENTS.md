# AGENTS.md

This file provides guidance to AI coding agents and contributors working in this repository.

## Project

`go-tron` (`gtron`) is a ground-up Go rewrite of [java-tron](https://github.com/tronprotocol/java-tron). The non-negotiable constraint is **100% wire, consensus, state-machine, and TVM compatibility** with `java-tron` on TRON Mainnet and Nile Testnet (`GreatVoyage-v4.8.2.4` + `v4.8.3` hardening). Whenever an implementation decision conflicts with `java-tron`, `java-tron` is the source of truth.

Architecturally, `go-tron` follows go-ethereum layering (`node/`, `core/`, `core/rawdb/`, `core/state/`, `p2p/`, `vm/`) paired with an Erigon-inspired four-tier hot/cold storage engine (`chaindata/`, `history/`, `state-snapshots/`, `ancient/`) and out-of-band **MuHash3072** state commitments.

## Commands

```bash
make zksnark-deps         # first-time Rust build of third_party/librustzcash
make gtron                # production build → build/bin/gtron (CGO + sapling + libsecp256k1 + ldflags)
make gtron-pure           # fast pure-Go build (no Sapling; local dev only)
make test                 # pure-Go test suite (-count=1 -timeout 900s)
make test-sapling         # CGO + Sapling full test suite
make lint                 # golangci-lint run ./...
make proto                # regenerate *.pb.go from proto/**/*.proto (never hand-edit *.pb.go)
make conformance-replay   # deterministic conformance smoke check
make system-test-flows    # local devnet end-to-end HTTP flow suite
make db-compare           # offline gtron Pebble vs java-tron LevelDB state comparator

go test ./core/... -run TestBlockChain_Insert -v
go test ./actuator -run TestTransfer -count=1

# P2P integration tests against a running java-tron node (build-tagged):
JAVA_TRON_ADDR=127.0.0.1:18888 JAVA_TRON_NETWORK=0 \
  go test -tags=integration ./p2p/ -run TestJavaTron -v
```

See [docs/compatibility/java-tron-local.md](docs/compatibility/java-tron-local.md) for local `java-tron` setup and [docs/compatibility/p2p-interop-status.md](docs/compatibility/p2p-interop-status.md) for cross-verified wire constants (never change verified constants without re-running integration tests).

## Architecture

### Request & Block Flow

1. `cmd/gtron/main.go` wires the node: Pebble (`chaindata/` 16 KiB L5 Zstd / L6 ZstdBetter + `history/` L6 16 KiB ZstdBetter), Cold State Snapshots (`state-snapshots/`: History V7+V13, Compact Routing V2/V3, Event-Log V8+V3), Pure Ancient Freezer V2 (`ancient/`, `tx-index` V4), `BlockChain`, `TxPool`, DPoS consensus, `TronHandler`, `p2p.Server` (TCP libp2p + Kademlia UDP + EIP-1459 DNS Tree), `BroadcastService`, `SyncService`, PBFT handlers, HTTP (`/wallet/*`, `/walletsolidity/*`, `/walletpbft/*`, `/walletarchive/*`) / gRPC / JSON-RPC (`eth_*`/`debug_*`/`trace_*`/`gtron_*`/WS) servers with shared 3-tier `GlobalRateLimiter`, metrics/pprof, and optional block `producer`. All long-running components implement `node.Lifecycle`.
2. `core.BlockChain.InsertBlock` executes blocks unconditionally on the deterministic single-pass serial path through `core/state_processor.go` backed by `core/blockbuffer/` (rollback-safe pre-solidified write buffer) and `state.StateDB`. Each contract dispatches via `actuator.CreateActuator(tx)` (38 TRON contract types). Speculative/parallel execution stacks are permanently removed in v1.0.
3. Smart-contract transactions run through `actuator/vm_actuator.go` → `vm/` (TVM with Cancun + Osaka opcodes, TIP-1327 dynamic energy, Proposal 99/102 storage migration, Java V0 `HashMap` commit semantics, and standard + TRON + post-quantum precompiles).
4. Consensus (`consensus/dpos/`, `net/pbft_*.go`, `core/producer/`) implements 27-SR DPoS (3s slots, 6h maintenance cycles, reward v1/v2, cheat detection), 3-phase PBFT (`0x34` / `0x14`), and SR backup failover.

### State, Storage & Versioning

- **`core/rawdb/schema.go`** is the single registry for all physical DB key prefixes — never hand-roll prefixes elsewhere.
- **`core/state/`** owns `StateDB`, `DynamicProperties`, flat domains (`domains/`, `kvdomains/`), cold snapshots & routing (`snapshots/`), pruning (`pruning/`), and compact codecs (`statecodec/`).
- **`common/muhash3072/`** provides out-of-band 3072-bit state commitment (`HEAD` + per-block 32B anchors) without altering TRON block headers.
- **`core/forks/`** owns all fork gates and SR version-quorum tracking (`forks.go`, `controller.go`, `versions.go`). Always gate protocol behavior via `forks` predicates, never scattered raw block-height checks. See [docs/compatibility/fork-gates.md](docs/compatibility/fork-gates.md).
- **`version/version.go`** is the single source of truth for client SemVer, `ProtocolVersion` (`4.8.2.4`), `ClientCodeVersion()`, and `Web3ClientVersion()` (with `Makefile` `-ldflags` Git commit/date injection). Never hardcode version strings elsewhere.

## Conventions

- Module path `github.com/tronprotocol/go-tron`, Go `1.27.4` (`go.mod`).
- Depend on `go-ethereum` only for low-level primitives (`ethdb`, `rlp`, `crypto`, `metrics`) — never for chain logic.
- Audited local Pebble copy lives under `third_party/pebble` (`go.mod` replace); Sapling Rust crate lives under `third_party/librustzcash` (git submodule).
- Proto files under `proto/` are imported verbatim from `java-tron`; regenerate with `make proto` after updates.
- Integration tests requiring external nodes live behind `//go:build integration` so `make test` stays hermetic.
- Documentation layout: see [docs/README.md](docs/README.md) (`docs/operations/`, `docs/compatibility/`, `docs/archive/`). Never commit raw multi-megabyte evidence dumps under `docs/dev/evidence/`.
