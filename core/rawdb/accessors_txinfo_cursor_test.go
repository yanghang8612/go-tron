package rawdb

import (
	"testing"

	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
)

func TestChainDBGetWithPresenceAndTxIndexCursor(t *testing.T) {
	// Ensure ChainDB does not accidentally claim pointread.Snapshotter when
	// wrapping an in-memory store (which would break fallback paths).
	memCDB := NewMemoryChainDB()
	if _, ok := any(memCDB).(pointread.Snapshotter); ok {
		t.Fatal("ChainDB must not structurally satisfy pointread.Snapshotter")
	}
	if _, err := memCDB.OpenPointReadSnapshotWithCapacity(1); err == nil {
		t.Fatal("expected unsupported error from memory ChainDB OpenPointReadSnapshotWithCapacity")
	}

	hot, err := pebbledb.New(t.TempDir(), 16, 64, "", false, pebbledb.Options{})
	if err != nil {
		t.Fatalf("open hot pebble: %v", err)
	}
	defer hot.Close()
	hist, err := pebbledb.New(t.TempDir(), 16, 64, "", false, pebbledb.Options{})
	if err != nil {
		t.Fatalf("open history pebble: %v", err)
	}
	defer hist.Close()

	store := NewDirectHistoryStore(hot, hist)
	cdb := NewChainDB(store, nil)

	legacyHash := common.Hash{0: 0x11, 31: 0x01}
	packedHash := common.Hash{0: 0x12, 31: 0x02}
	missingHash := common.Hash{0: 0x22, 31: 0x03}

	if err := WriteTransactionIndex(cdb, legacyHash[:], 42); err != nil {
		t.Fatalf("WriteTransactionIndex: %v", err)
	}
	if err := WriteTransactionLocation(cdb, packedHash[:], 88_000_001, 513); err != nil {
		t.Fatalf("WriteTransactionLocation: %v", err)
	}

	// Malformed value lengths: 0, 1, 7, 9 must all fail identically across direct & cursor readers.
	badLens := []int{0, 1, 7, 9}
	badHashes := make([]common.Hash, len(badLens))
	for i, n := range badLens {
		badHashes[i] = common.Hash{0: 0x30 + byte(i), 31: byte(n)}
		if err := cdb.Put(txKey(badHashes[i][:]), make([]byte, n)); err != nil {
			t.Fatalf("put bad len=%d tx index: %v", n, err)
		}
	}

	if val, ok, err := cdb.GetWithPresence(txKey(legacyHash[:])); err != nil || !ok || len(val) != 8 {
		t.Fatalf("GetWithPresence(legacy) = (len=%d, ok=%v, err=%v), want (8, true, nil)", len(val), ok, err)
	}
	if _, ok, err := cdb.GetWithPresence(txKey(missingHash[:])); err != nil || ok {
		t.Fatalf("GetWithPresence(missing) = (ok=%v, err=%v), want (false, nil)", ok, err)
	}

	commitGetBefore := metrics.GetOrRegisterCounter("blockbuffer/commitment_parent/pebble/get/calls", nil).Snapshot().Count()
	commitSeekBefore := metrics.GetOrRegisterCounter("blockbuffer/commitment_parent/pebble/seek_calls", nil).Snapshot().Count()

	func() {
		snap, err := cdb.OpenPointReadSnapshotWithCapacity(2)
		if err != nil {
			t.Fatalf("OpenPointReadSnapshotWithCapacity: %v", err)
		}
		defer func() {
			if err := snap.Close(); err != nil {
				t.Errorf("snap.Close: %v", err)
			}
		}()

		cur, err := pointread.NewCursorWithPurpose(snap, TransactionIndexPrefix(), pointread.CursorPurposeTxIndex)
		if err != nil {
			t.Fatalf("NewCursorWithPurpose: %v", err)
		}
		defer func() {
			if err := cur.Close(); err != nil {
				t.Errorf("cur.Close: %v", err)
			}
		}()

		if num, ok, err := ReadTransactionIndexSinceStrictWithCursor(cdb, cur, legacyHash[:], 10); err != nil || !ok || num != 42 {
			t.Fatalf("cursor legacy = (%d, %v, %v), want (42, true, nil)", num, ok, err)
		}
		if num, ok, err := ReadTransactionIndexSinceStrictWithCursor(cdb, cur, packedHash[:], 87_934_465); err != nil || !ok || num != 88_000_001 {
			t.Fatalf("cursor packed = (%d, %v, %v), want (88000001, true, nil)", num, ok, err)
		}
		if num, ok, err := ReadTransactionIndexSinceStrictWithCursor(cdb, cur, missingHash[:], 10); err != nil || ok || num != 0 {
			t.Fatalf("cursor missing = (%d, %v, %v), want (0, false, nil)", num, ok, err)
		}
		for i, n := range badLens {
			cNum, cOK, cErr := ReadTransactionIndexSinceStrictWithCursor(cdb, cur, badHashes[i][:], 10)
			dNum, dOK, dErr := ReadTransactionIndexSinceStrict(cdb, badHashes[i][:], 10)
			if cErr == nil || dErr == nil {
				t.Fatalf("malformed len=%d: cursor=(%d,%v,%v) direct=(%d,%v,%v), want errors for both", n, cNum, cOK, cErr, dNum, dOK, dErr)
			}
			if cNum != dNum || cOK != dOK {
				t.Fatalf("malformed len=%d mismatch: cursor=(%d,%v) direct=(%d,%v)", n, cNum, cOK, dNum, dOK)
			}
		}
		// Nil cursor falls back to direct hot lookup with identical results.
		if num, ok, err := ReadTransactionIndexSinceStrictWithCursor(cdb, nil, packedHash[:], 87_934_465); err != nil || !ok || num != 88_000_001 {
			t.Fatalf("nil cursor packed = (%d, %v, %v), want (88000001, true, nil)", num, ok, err)
		}
	}()

	// Verify tx-index cursors do not contaminate commitment_parent metrics.
	if got := metrics.GetOrRegisterCounter("blockbuffer/commitment_parent/pebble/get/calls", nil).Snapshot().Count(); got != commitGetBefore {
		t.Fatalf("commitment_parent get/calls mutated by tx-index cursor: %d -> %d", commitGetBefore, got)
	}
	if got := metrics.GetOrRegisterCounter("blockbuffer/commitment_parent/pebble/seek_calls", nil).Snapshot().Count(); got != commitSeekBefore {
		t.Fatalf("commitment_parent seek_calls mutated by tx-index cursor: %d -> %d", commitSeekBefore, got)
	}
}

func TestReadTransactionIndexSinceStrictWithCursorZeroAllocs(t *testing.T) {
	t.Setenv("GTRON_PEBBLE_BOUNDED_POINT_READ", "get")
	db, err := NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatalf("NewPebbleDB: %v", err)
	}
	defer db.Close()

	hitHash := common.Hash{0xaa, 0xbb, 0xcc, 1}
	missHash := common.Hash{0xdd, 0xee, 0xff, 2}
	cdb := NewChainDB(db, nil)
	if err := WriteTransactionLocation(cdb, hitHash[:], 88_000_001, 17); err != nil {
		t.Fatalf("WriteTransactionLocation: %v", err)
	}
	snap, err := cdb.OpenPointReadSnapshotWithCapacity(1)
	if err != nil {
		t.Fatalf("OpenPointReadSnapshotWithCapacity: %v", err)
	}
	defer snap.Close()
	cur, err := pointread.NewCursorWithPurpose(snap, txPrefix, pointread.CursorPurposeTxIndex)
	if err != nil {
		t.Fatalf("NewCursorWithPurpose: %v", err)
	}
	defer cur.Close()

	// Warm cursor lazily before counting per-lookup allocations.
	if num, ok, err := ReadTransactionIndexSinceStrictWithCursor(cdb, cur, hitHash[:], 10); err != nil || !ok || num != 88_000_001 {
		t.Fatalf("warm hit = (%d, %v, %v), want (88000001, true, nil)", num, ok, err)
	}
	if num, ok, err := ReadTransactionIndexSinceStrictWithCursor(cdb, cur, missHash[:], 10); err != nil || ok || num != 0 {
		t.Fatalf("warm miss = (%d, %v, %v), want (0, false, nil)", num, ok, err)
	}

	missAllocs := testing.AllocsPerRun(200, func() {
		num, ok, err := ReadTransactionIndexSinceStrictWithCursor(cdb, cur, missHash[:], 10)
		if err != nil || ok || num != 0 {
			t.Fatalf("miss = (%d, %v, %v)", num, ok, err)
		}
	})
	if missAllocs != 0 {
		t.Fatalf("cursor miss allocs/op = %.2f, want 0", missAllocs)
	}
	hitAllocs := testing.AllocsPerRun(200, func() {
		num, ok, err := ReadTransactionIndexSinceStrictWithCursor(cdb, cur, hitHash[:], 10)
		if err != nil || !ok || num != 88_000_001 {
			t.Fatalf("hit = (%d, %v, %v)", num, ok, err)
		}
	})
	if hitAllocs != 0 {
		t.Fatalf("cursor hit allocs/op = %.2f, want 0", hitAllocs)
	}
}
