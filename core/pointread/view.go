// Package pointread defines optional short-lived point-read capabilities used
// by storage hot paths. Keeping the interfaces outside rawdb and blockbuffer
// lets engines implement them without reversing package dependencies.
package pointread

import (
	"errors"

	"github.com/ethereum/go-ethereum/ethdb"
)

// ErrKeyValueSnapshotUnsupported permits legacy, self-contained history reads
// on stores without MVCC support. Other factory failures must not fall back to
// a moving view.
var ErrKeyValueSnapshotUnsupported = errors.New("pointread: key/value snapshot unsupported")

// CursorPurpose classifies a bounded point-read cursor for metric attribution
// without coupling lower storage engines to schema key prefixes.
type CursorPurpose uint8

const (
	CursorPurposeDefault CursorPurpose = iota
	CursorPurposeTxIndex
)

// PurposeSnapshot is an optional Snapshot extension allowing callers to declare
// a cursor's metric attribution category explicitly.
type PurposeSnapshot interface {
	Snapshot
	NewCursorWithPurpose(prefix []byte, purpose CursorPurpose) (Cursor, error)
}

// NewCursorWithPurpose opens a cursor with explicit metric attribution when
// supported by snap, falling back to snap.NewCursor(prefix).
func NewCursorWithPurpose(snap Snapshot, prefix []byte, purpose CursorPurpose) (Cursor, error) {
	if ps, ok := snap.(PurposeSnapshot); ok {
		return ps.NewCursorWithPurpose(prefix, purpose)
	}
	return snap.NewCursor(prefix)
}

// PinnedKeyValueView explicitly identifies a coherent point/iterator view.
// KeyValueSnapshot's structural methods alone cannot distinguish a live DB
// (which also implements Get, NewIterator and Close) from a pinned snapshot.
type PinnedKeyValueView interface {
	IsPinnedKeyValueView() bool
}

// SupportsKeyValueSnapshots checks a backend's declared capability without
// opening a snapshot on a write hot path. Wrappers must expose the recursive
// result when their factory method exists even for an unsupported backend.
// This is not a liveness check: errors from a supported factory still propagate.
func SupportsKeyValueSnapshots(source any) bool {
	if capability, ok := source.(interface{ SupportsKeyValueSnapshots() bool }); ok {
		return capability.SupportsKeyValueSnapshots()
	}
	_, ok := source.(KeyValueSnapshotter)
	return ok
}

// BatchPrefetcher warms exact keys without promising a consistent state view.
// visit is called once per key in an unspecified order, synchronously, with
// callback-scoped read-only bytes. Returning an error stops the remaining work.
// This interface is for hints only; canonical reads must still use the current
// overlay and generation. Callers bound the batch and retain its keys until
// the method returns.
type BatchPrefetcher interface {
	PrefetchBatch(keys [][]byte, visit func(int, []byte, bool, error) error) error
}

// View holds a storage engine's read-side lifecycle lease across a burst of
// exact-key lookups. Implementations invoke fn synchronously; value is valid
// only until fn returns. Get is safe for concurrent use unless an engine
// documents otherwise; callers must wait for all reads before calling Close.
type View interface {
	Get(key []byte, fn func(value []byte) error) error
	Close() error
}

// Viewer is an optional storage capability. NewPointReadView does not promise
// a snapshot: callers that require an MVCC-stable sequence must use a different
// abstraction. It only amortizes engine lifecycle coordination across reads.
type Viewer interface {
	NewPointReadView() (View, error)
}

// Cursor performs callback-scoped exact-key reads through one reusable ordered
// cursor. A Cursor is owned by one caller and is not safe for concurrent use.
// Implementations must invoke fn synchronously and keep value valid until fn
// returns.
type Cursor interface {
	View(key []byte, fn func(value []byte) error) (bool, error)
	Close() error
}

// PrefixedHash8Reader is an optional zero-allocation point-lookup capability
// for (prefix || hash) keys storing exact 8-byte values. Passing the fixed
// 32-byte hash by value avoids escaping per-call key scratch buffers or value
// slices across interface boundaries. When found is true, valLen reports the
// actual stored value length and val holds the payload iff valLen == 8 (callers
// must inspect valLen == 8 before decoding val).
type PrefixedHash8Reader interface {
	GetPrefixedHash8(prefix []byte, hash [32]byte) (val [8]byte, valLen int, found bool, err error)
}

// PrefixedHashCursor is an optional Cursor extension for zero-allocation point
// lookups of (prefix || hash) returning up to 8 bytes by value without escaping
// per-call key buffers or callbacks across the interface boundary.
type PrefixedHashCursor interface {
	Cursor
	PrefixedHash8Reader
}

// Snapshot is a stable point-in-time view of a durable key-value store.
// NewCursor restricts the cursor to keys beginning with prefix.
type Snapshot interface {
	NewCursor(prefix []byte) (Cursor, error)
	Close() error
}

// Snapshotter is an optional durable-store capability. Implementations keep
// the returned snapshot usable until Snapshot.Close, even if ordinary writes
// continue concurrently.
type Snapshotter interface {
	NewPointReadSnapshot() (Snapshot, error)
}

// CapacitySnapshotter optionally reserves storage for the caller's known
// number of independently owned cursors. It is semantically identical to
// Snapshotter; the hint only lets an engine coallocate short-lived cursor and
// bound state for one parallel read session.
type CapacitySnapshotter interface {
	NewPointReadSnapshotWithCapacity(cursors int) (Snapshot, error)
}

// KeyValueSnapshot is a stable point-in-time view that supports both exact
// reads and ordered prefix iteration. It is intentionally separate from the
// cursor-oriented Snapshot above: archive state reconstruction needs generic
// rawdb accessors, while commitment folds know their exact physical prefixes
// and benefit from reusable cursors.
type KeyValueSnapshot interface {
	ethdb.KeyValueReader
	ethdb.Iteratee
	Close() error
}

// KeyValueSnapshotter is an optional durable-store capability used by
// blockbuffer to pin its base sequence while also pinning one immutable layer
// topology. Implementations keep the returned view valid until Close even as
// ordinary writes and compactions continue.
type KeyValueSnapshotter interface {
	NewKeyValueSnapshot() (KeyValueSnapshot, error)
}

// KeyValueCursorSnapshot opens an independently owned point cursor on exactly
// the same MVCC cut as its key/value snapshot. Close cursors before the snapshot.
// Implementations may omit this optional capability without changing reads.
type KeyValueCursorSnapshot interface {
	NewPointReadCursor() (Cursor, error)
}

var ErrPointReadCursorUnsupported = errors.New("pointread: pinned point cursor unsupported")

// PrefixSeeker returns the first visible key/value pair in the ordered prefix
// range beginning at prefix+start. Implementations copy key and value before
// returning them. It is an optional fast path for point-in-history lookups
// that need one inverted-index row rather than a materialized full iterator.
type PrefixSeeker interface {
	SeekPrefix(prefix, start []byte) (key, value []byte, ok bool, err error)
}

// DurablePrefixSeeker is implemented by layered snapshots that can seek the
// pinned durable base without materialising their in-memory overlay. Callers
// may use this only for key families whose watermark proves every key in the
// requested range has already been promoted to the durable store.
type DurablePrefixSeeker interface {
	SeekDurablePrefix(prefix, start []byte) (key, value []byte, ok bool, err error)
}

// CommitmentParentView resolves split physical keys against the parent state
// visible to one commitment fold. stable reports whether value may be retained
// after fn returns.
type CommitmentParentView interface {
	GetKeyParts(first, second []byte, fn func(value []byte, stable bool) error) (bool, error)
	Close() error
}

// CommitmentParentViewer is implemented by layered stores that can amortize
// durable point-read lifecycle coordination across one commitment fold.
type CommitmentParentViewer interface {
	NewCommitmentParentView() (CommitmentParentView, error)
}
