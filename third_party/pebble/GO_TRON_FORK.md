# go-tron bounded snapshot Get cursor

Upstream module: `github.com/cockroachdb/pebble v1.1.5`.
Module checksum: `h1:5AAWCBWbat0uE0blr8qzufZP5tBjkRyy/jWe1QWLnvw=`.
Upstream go.mod checksum: `h1:17wO9el1YEigxkP/YtV8NtCivQDgoCyBg5c4VR/eOWo=`.
Original license is retained in LICENSE. Upstream has no separate NOTICE file.

UPSTREAM_FILES.json lists original source paths and SHA256 values, not patched
file hashes. Copied runtime modifications are get_iter.go (October16) and
iterator.go (October18), described below. The copy contains the runtime
dependency closure for the root
Pebble package plus go-tron's bloom use; all source/build-tag/platform variants
within those directories are retained. Broad upstream tests, fixtures, command
line tools and replay/metamorphic programs are omitted. Local additions are
get_cursor.go and its focused tests. The root go.mod replaces only this module;
no global module-cache files are changed.

The snapshot-only API, ownership, error attribution, fixed four-entry bound,
measurement limits and validation commands are documented in the parent repo's
`docs/superpowers/specs/2026-10-14-pebble-get-cursor.md`.

Focused nested-module checks (use the approved absolute Go1.25.5 and GOROOT):

```
go test -C third_party/pebble . -run 'TestGet(Cursor|Boundary)' -count=1 -timeout 60s
go test -C third_party/pebble . -race -run 'TestGet(Cursor|Boundary)' -count=1 -timeout 90s
```

Snapshot.Get is retained as a cursor differential oracle. Since both paths
share getIter, TestGetBoundaryScratchExpectedVersions independently checks
literal expected values across DB, snapshot, batch, cursor and merged iterator
reads. There is no
DB/batch cursor, merged-iterator replacement, format change or memory-budget
increase. GetCursor errors that were already reported by an operation are not
re-reported by Close; fresh cleanup errors still propagate.

## October 16: pooled Get boundary scratch

get_iter.go embeds one levelIterBoundaryContext in the already pooled getIter.
It resets that field before opening each L0 sublevel or non-L0 level instead of
allocating a separate context at each level. Only one levelIter is live at a
time. SST point/range iterators retain no pointer to the context, and the
existing Iterator.Close still clears the complete Get allocation before
returning it to the pool. DB.Get, Snapshot.Get, indexed Batch.Get and GetCursor
share this allocation change and preserve their existing resolver semantics.

The original get_iter.go hash in UPSTREAM_FILES.json remains the upstream
v1.1.5 hash; it must not be replaced with a hash of the patched file.
See docs/superpowers/specs/2026-10-16-pebble-get-boundary-scratch.md in the parent
repository for scope, measurements and validation.

## October 16: optional L6 filters for snapshot Get cursors

`GetCursorOptions.UseL6Filters` is opt-in and immutable per cursor; default Get
and ordinary DB/Snapshot.Get keep their prior policy. The existing getIter
resolver carries that bool only into L6 table options. Range-deletion iterators,
MVCC, merge resolution, four retained entries and ownership/error cleanup are
unchanged. The root adapter opts in for unbounded reads and separately enables
the existing compatible Bloom writer policy only in normal hot defaults. Legacy
SSTs without filters remain readable; no table version or provenance SHA in
UPSTREAM_FILES.json is replaced. See the root repository spec
`docs/superpowers/specs/2026-10-16-prefetch-l6-bloom.md` for costs and limits.


## October18: terminate private Get at visible point deletion

iterator.go findNextEntry returns exhausted for a visible Delete, SingleDelete
or DeleteSized only when getIterAlloc is nonnil, identifying the existing
private DB/Snapshot/IndexedBatch/GetCursor point-lookup adapter. This avoids
nextUserKey walking older versions after absence is already known. It leaves
the active iterator and key intact for normal Close and cleanup-error handling.
Ordinary forward/reverse iteration, getIter snapshot/range filtering and
mergeNext/base handling are unchanged; no format, option or cache is added.
The upstream iterator.go SHA in UPSTREAM_FILES.json remains unchanged.

See parent spec2026-10-18-sync-stage-point-read.md and get_point_delete_test.go
for version-growth evidence, Next-step/cleanup oracle, and view/merge/range
regressions. The later3.4M production baseline no longer has the early275k
stage-read CPU hotspot; the microbenchmark does not predict online TPS.


## October 23: bounded canonical storage retention

Default snapshot cursors retain four point/range-deletion iterator pairs.
`GetCursorOptions.MaxRetainedTables` optionally selects 4, 8, 16, 32 or 64 (zero
means four); the canonical storage adapter opts into 64 (and unbounded prefetch
point-get cursors opt into 32). Commitment cursors retain their existing default
and L6 filter policies. Fixed
overflow backing is allocated once only when a compatible miss needs a fifth
retained table. Neither the first four inline slots nor the overflow array moves. Slots own their filter backing. Leases still last through
ReleaseValue, including borrowed range tombstones and merge/lazy values.

DirectHistory opens hot and history cursors on its already pinned two-engine
cut. At 64 each, their total bound is 128 retained pairs / 256 point-plus-range
component handles. This is a count bound, not a pinned-byte or block-cache
budget. Unused cursors do not allocate expanded backing. Default four-entry
cursors retain inline storage. Errors, poison state and close ownership are
unchanged. No upstream provenance hashes or file formats are changed.

Cursor-local TableFallbackIncompatible and TableFallbackAllLeased partition
TableFallbacks, including failed fallback opens. Root role metrics publish
these counts only at cursor Close. Requests remain logical table requests;
retention reduces repeated iterator construction, not L0 layers or query count.

The predeclared untimed high-L0 proof selected the smallest sufficient bound,
16, from 4/8/16/32. High-16 still had 3,996 all-leased fallbacks over 68,732
requests at 16, versus 52,348 at four; 32 was not selected. This construction
proof is not an end-to-end speed or online throughput claim.
