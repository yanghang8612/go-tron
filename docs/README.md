# go-tron Documentation

## Operations & Storage (`docs/operations/`)

Production operator runbooks, storage lifecycle guides, and observability references:

- [snapshot-bootstrap.md](operations/snapshot-bootstrap.md) — Verified Ed25519-signed snapshot publishing, HTTP Range hosting, and fresh-node bootstrap.
- [observability.md](operations/observability.md) — Prometheus metrics, rotating logs, sync progress logs, commitment rebuild observability, and alert guidelines.
- [fresh-genesis-storage.md](operations/fresh-genesis-storage.md) — Fresh-genesis `--prune.mode snap` immutable archive profile (Ancient V2, Event Logs, Cold State).
- [muhash-snapshot-restore.md](operations/muhash-snapshot-restore.md) — Out-of-band MuHash3072 local state commitment and latest-state snapshot restore.
- [history-staging-operations.md](operations/history-staging-operations.md) & [history-staging-apply-upgrade.md](operations/history-staging-apply-upgrade.md) — Dedicated history staging store setup and controlled upgrades.
- [sync-stall-runbook.md](operations/sync-stall-runbook.md) — Diagnosing and recovering from P2P or import sync stalls.
- [etl-collector.md](operations/etl-collector.md) — External-sort ETL collector architecture and tuning.
- [compact-state-format-v2.md](operations/compact-state-format-v2.md), [event-log-v3.md](operations/event-log-v3.md), & [erigon-storage-benchmark.md](operations/erigon-storage-benchmark.md) — Compact storage encoding formats and storage benchmarks.

## Protocol Compatibility & Audits (`docs/compatibility/`)

Protocol alignment evidence, cross-implementation interop records, and verification harnesses against `java-tron`:

- [java-tron-release-parity-20261124.md](compatibility/java-tron-release-parity-20261124.md) — Release-by-release parity audit through `GreatVoyage-v4.8.2.4` (Mainnet & Nile) and known boundaries.
- [fork-gates.md](compatibility/fork-gates.md) — Complete `AllowFlag` → DynamicProperties key → Proposal ID governance map.
- [p2p-interop-status.md](compatibility/p2p-interop-status.md) — Cross-verified `libp2p`, Kademlia, DNS Tree, PBFT, and live sync interop results.
- [nile-lite-db-compare.md](compatibility/nile-lite-db-compare.md) — Offline `db-compare` state-store parity auditor (`gtron` Pebble vs. `java-tron` LevelDB).
- [shielded-merkle-audit.md](compatibility/shielded-merkle-audit.md) — Sapling zk-SNARK & Pedersen Merkle tree parity audit (`librustzcash`).
- [vm-frame-rollback-audit-20261105.md](compatibility/vm-frame-rollback-audit-20261105.md) — TVM call-frame rollback & exception boundary parity fixes.
- [bn128-precompile-90d-audit-20261207.md](compatibility/bn128-precompile-90d-audit-20261207.md) — 90-day TRON mainnet BN128 precompile (`0x06`/`0x07`/`0x08`) usage audit.
- [conformance-harness.md](compatibility/conformance-harness.md), [fixture-tooling.md](compatibility/fixture-tooling.md), [java-tron-local.md](compatibility/java-tron-local.md), & [dailybuild-system-test.md](compatibility/dailybuild-system-test.md) — Conformance replay, golden fixtures, and local `java-tron` interop testing.
- [nile-soak.md](compatibility/nile-soak.md), [rpc-vendor.md](compatibility/rpc-vendor.md), [chain-freezer-accessor-audit.md](compatibility/chain-freezer-accessor-audit.md), & [fork-rewind-rawdb-writes.md](compatibility/fork-rewind-rawdb-writes.md) — Soak logs and subsystem audits.

## Historical Archive (`docs/archive/`)

> Early milestone roadmaps, rewrite-phase design specifications, implementation plans, and dated tuning logs retained for historical traceability. They do **not** reflect the current state of the repository — refer to [README.md](../README.md), [CHANGELOG.md](../CHANGELOG.md), and the active directories above instead.

- [`archive/PLAN-2026-05.md`](archive/PLAN-2026-05.md) & [`archive/TODO-2026-04.md`](archive/TODO-2026-04.md) — Early compatibility roadmap and initial gap analysis.
- `archive/specs/` — 168 dated design specifications (April–October 2026).
- `archive/plans/` — 100 dated implementation plans (April–October 2026).
- `archive/dev-logs/` — 148 dated engineering notes, benchmarks, and rollout logs.
