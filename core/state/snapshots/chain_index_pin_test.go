package snapshots

import (
	"path/filepath"
	"testing"

	"github.com/tronprotocol/go-tron/common"
)

func TestPinChainIndexSinceReaderEmptyManifestZeroAllocs(t *testing.T) {
	dir := t.TempDir()
	if err := PublishManifest(dir, &Manifest{
		Version:        ManifestVersion,
		VisibleTxStart: 0,
		VisibleTxEnd:   100,
	}); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	defer mgr.Close()

	view, err := mgr.PinChainIndexSinceReader()
	if err != nil {
		t.Fatalf("PinChainIndexSinceReader: %v", err)
	}
	if view == nil {
		t.Fatal("expected non-nil empty chain-index view")
	}

	// Empty view must not hold historyReadLeaseGate so retirement is never blocked.
	unlock, ok := tryHistoryRetirement()
	if !ok {
		t.Fatal("empty chain-index view unexpectedly held historyReadLeaseGate")
	}
	unlock()

	var probe common.Hash
	probe[0] = 0xab
	allocs := testing.AllocsPerRun(100, func() {
		num, found, lookupErr := view.TransactionBlockNumberByHashSince(probe, 50)
		if lookupErr != nil || found || num != 0 {
			t.Fatalf("empty lookup = (%d, %v, %v), want (0, false, nil)", num, found, lookupErr)
		}
	})
	if allocs != 0 {
		t.Fatalf("empty pinned lookup allocated %.1f times, want 0", allocs)
	}
	if err := view.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := view.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestPinChainIndexSinceReaderWithSegmentsAndLease(t *testing.T) {
	root := t.TempDir()
	src := openChainFreezerTestStore(t, filepath.Join(root, "src"))
	defer src.Close()
	block0 := canonicalBoundaryTestBlock(t, 0)
	block1, txHash, txInfoRaw := chainFreezerBlockWithTx(t, 1)
	appendChainFreezerRawRows(t, src, []chainFreezerRawTestRow{
		{block: block0},
		{block: block1, txInfosRaw: txInfoRaw},
	})

	snapshotDir := filepath.Join(root, "snapshot")
	freezerRef, err := BuildChainFreezerSegmentFromAncient(src, snapshotDir, "", 0, 1)
	if err != nil {
		t.Fatalf("BuildChainFreezerSegmentFromAncient: %v", err)
	}
	indexRef, err := BuildChainIndexSegmentFromChainFreezerSegment(snapshotDir, freezerRef, "")
	if err != nil {
		t.Fatalf("BuildChainIndexSegmentFromChainFreezerSegment: %v", err)
	}
	identity := chainFreezerTestIdentity()
	if err := PublishManifest(snapshotDir, NewManifestForChain(0, 0, []SegmentRef{freezerRef, indexRef}, identity)); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}

	mgr, err := OpenManager(snapshotDir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	defer mgr.Close()

	// When retirement holds the write lock, pinning falls back cleanly to (nil, nil).
	unlock, ok := tryHistoryRetirement()
	if !ok {
		t.Fatal("tryHistoryRetirement failed before pin")
	}
	busyView, err := mgr.PinChainIndexSinceReader()
	unlock()
	if err != nil || busyView != nil {
		t.Fatalf("PinChainIndexSinceReader during retirement = (%v, %v), want (nil, nil)", busyView, err)
	}

	view, err := mgr.PinChainIndexSinceReader()
	if err != nil || view == nil {
		t.Fatalf("PinChainIndexSinceReader = (%v, %v), want non-nil", view, err)
	}
	// Non-empty view must hold the retirement lease until Close().
	if u, acquired := tryHistoryRetirement(); acquired {
		u()
		t.Fatal("non-empty pinned view failed to hold historyReadLeaseGate")
	}

	if num, found, err := view.TransactionBlockNumberByHashSince(common.Hash(txHash), 1); err != nil || !found || num != 1 {
		t.Fatalf("pinned lookup(min=1) = (%d, %v, %v), want (1, true, nil)", num, found, err)
	}
	if num, found, err := view.TransactionBlockNumberByHashSince(common.Hash(txHash), 2); err != nil || found || num != 0 {
		t.Fatalf("pinned lookup(min=2) = (%d, %v, %v), want (0, false, nil)", num, found, err)
	}
	// Short-circuit above max ToTxNum must be 0-alloc.
	skipAllocs := testing.AllocsPerRun(50, func() {
		if _, found, err := view.TransactionBlockNumberByHashSince(common.Hash(txHash), 2); err != nil || found {
			t.Fatalf("skip lookup unexpected (%v, %v)", found, err)
		}
	})
	if skipAllocs != 0 {
		t.Fatalf("pinned skip lookup allocated %.1f times, want 0", skipAllocs)
	}

	if err := view.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	unlock, ok = tryHistoryRetirement()
	if !ok {
		t.Fatal("historyReadLeaseGate still held after view.Close()")
	}
	unlock()
}
