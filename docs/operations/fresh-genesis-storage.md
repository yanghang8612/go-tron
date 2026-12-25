# Fresh-genesis archive storage profile

This profile is the default for a new mainnet node running
`--prune.mode archive`. It deliberately optimizes the immutable archive as one
coherent generation instead of carrying an in-place upgrade path for older
snapshot layouts.

## Immutable formats

- Ancient V2 `bodies` use a bounded, per-segment Zstandard dictionary trained
  from up to 256 evenly spaced bodies across the immutable segment. Training
  retains at most 16 MiB of samples and 64 KiB of dictionary history; every
  frame is independently checksummed and dictionary-compressed (`codec 2`).
  Degenerate genesis/private-network corpora that cannot train entropy tables
  fall back to plain checksummed Zstandard frames (`codec 0`) without blocking
  freezer progress (legacy `codec 1` raw-history dictionaries remain readable
  but are no longer written).
- Ancient V2 `tx_infos` retain the canonical receipt protobuf, but omit logs
  when doing so makes the row smaller and the complete block range is already
  covered by an authenticated event-log segment. Reads reconstruct and verify
  block hash, transaction hash, transaction ordinal, global log ordinal, log
  count, address and topic widths before returning the public protobuf.
- Event logs use the `gtevlg8` main segment (txDict-free, hydrating `txHash`
  on demand from `ancient/v2/bodies`, with internal `gtevli5` lookup tables)
  paired 1:1 with `gtevlx3` external index sidecars (V4 address lookup +
  split-block Topic Bloom V1).
- State history uses key-clustered `gtkcseg1` (V7) segments paired with
  self-indexed `gtsdckv1` (V13) accessors (zero standalone `.idx` files) and
  Compact Routing V2/V3 (`GTSTRT02` / `GTAUXR02` storage & aux V2 + `GTACRT03`
  account V3).
- Ancient `tx-index` uses V4 (`gtxi0001` v4, 48-bit Elias-Fano sorted suffix
  compression).

Pre-v1.0 legacy formats (Freezer V1, `tx-index` V1–V3, cold history V1–V6 /
V1–V12, event-log V1–V7 / Index V2, uncompressed routing V1/V2, and pre-MuHash
branch commitment) are rejected on open. Nodes already on MuHash3072
`compact-v3` / manifest v4 with legacy segment formats can run offline
conversion on the `archive/pre-v1-legacy-cleanup` git tag before upgrading;
older pre-MuHash or `compact-v2` / manifest v3 datadirs must stop the node,
move/remove the directory, and sync fresh or bootstrap from a compatible
snapshot.

## Retention and publication ordering

Snap/archive mode keeps 65,536 hot state-history blocks by default. Verified
cold history remains permanent; pruning never advances past published cold
coverage.

Receipt logs are externalized only after the event-log manager reports the
entire target Ancient V2 segment covered. Publication order is therefore:

1. publish and authenticate the event-log segment;
2. write and verify the Ancient V2 segment;
3. publish the Ancient V2 manifest;
4. remove the now-covered hot block/receipt rows.

Crashes before a step leave the older self-contained representation readable.
Readers fail closed if an external receipt cannot be matched exactly to its
immutable event-log rows.
