package freezer

import (
	"testing"

	"github.com/tronprotocol/go-tron/core/rawdb"
)

func TestDirectV2Phase3DeletesHotBlockHashesAndFastForwardsCursor(t *testing.T) {
	fc := newFakeChain()
	for number := uint64(0); number < 6; number++ {
		fc.plantBlock(t, number)
	}
	fc.setSolidified(5)
	fz := newFreezer(t)
	r := New(fc, wrapFreezer(fz), Config{
		Enabled:         true,
		MarginBlocks:    0,
		BatchBlocks:     2,
		V2Enabled:       true,
		DirectV2:        true,
		V2FrameBlocks:   2,
		V2SegmentBlocks: 4,
	})
	if frozen, err := r.OnePass(); err != nil || frozen != 4 {
		t.Fatalf("initial direct segment frozen=%d err=%v", frozen, err)
	}

	row, ok, err := rawdb.ReadStageProgressRow(fc.db, rawdb.StageChainFreezerBlockHashPrune)
	if err != nil || !ok || row.BlockNum != 3 || !row.HasBlockHash || row.BlockHash != fc.ReadBlockHashByNumber(3) {
		t.Fatalf("block-hash prune cursor = %+v ok=%v err=%v, want hash-bound block 3", row, ok, err)
	}

	// Frozen blocks [0..3] must have their hot bh-* deleted, yet resolve via ancient fallback!
	hotOnly := rawdb.NewChainDB(fc.db, rawdb.NoopAncient{})
	withAncient := rawdb.NewChainDB(fc.db, fz)
	for number := uint64(0); number <= 3; number++ {
		h := fc.ReadBlockHashByNumber(number)
		if got := rawdb.ReadBlockNumber(hotOnly, h); got != nil {
			t.Fatalf("hot bh- row for frozen block %d survived Phase 3", number)
		}
		got, ok, err := rawdb.ReadBlockNumberStrict(withAncient, h)
		if err != nil || !ok || got != number {
			t.Fatalf("ancient fallback ReadBlockNumberStrict(%d) = %d/%v/%v", number, got, ok, err)
		}
	}
	// Unfrozen blocks [4..5] must keep their hot bh-* rows.
	for number := uint64(4); number <= 5; number++ {
		h := fc.ReadBlockHashByNumber(number)
		if got := rawdb.ReadBlockNumber(hotOnly, h); got == nil || *got != number {
			t.Fatalf("hot bh- row for unfrozen block %d missing: got %v", number, got)
		}
	}
}

func TestLegacyFrozenBlockHashDebtPrunesIncrementallyWithoutAncientBodyReads(t *testing.T) {
	fc := newFakeChain()
	for number := uint64(0); number < 8; number++ {
		fc.plantBlock(t, number)
	}
	fc.setSolidified(7)
	fz := newFreezer(t)
	r := New(fc, wrapFreezer(fz), Config{
		Enabled:      true,
		MarginBlocks: 0,
		BatchBlocks:  3,
	})
	// Freeze all 8 blocks first.
	for i := 0; i < 4; i++ {
		if _, err := r.OnePass(); err != nil {
			t.Fatalf("freeze pass %d: %v", i, err)
		}
	}

	// Simulate an upgraded node that had legacy bh-* rows left for all 8 frozen blocks
	// and no StageChainFreezerBlockHashPrune cursor yet.
	if err := rawdb.DeleteStageProgress(fc.db, rawdb.StageChainFreezerBlockHashPrune); err != nil {
		t.Fatal(err)
	}
	for number := uint64(0); number < 8; number++ {
		if err := rawdb.WriteBlockNumber(fc.db, fc.ReadBlockHashByNumber(number), number); err != nil {
			t.Fatal(err)
		}
	}

	// Wrap fc.db to prove pruneFrozenBlockHashes never triggers synchronous
	// db.Compact (which is non-cancelable and can stall Runner.Stop on L6 SSTs).
	trackedDB := &failNextBatchDB{KeyValueStore: fc.db}
	fc.db = trackedDB

	// Pass 1 prunes [0..2], Pass 2 prunes [3..5], Pass 3 prunes [6..7].
	wantEnd := []uint64{2, 5, 7}
	hotOnly := rawdb.NewChainDB(fc.db, rawdb.NoopAncient{})
	for step, end := range wantEnd {
		if err := r.pruneFrozenBlockHashes(7); err != nil {
			t.Fatalf("pruneFrozenBlockHashes step %d: %v", step, err)
		}
		if len(trackedDB.compactStarts) != 0 {
			t.Fatalf("step %d: unexpected synchronous db.Compact calls: %d", step, len(trackedDB.compactStarts))
		}
		row, ok, err := rawdb.ReadStageProgressRow(fc.db, rawdb.StageChainFreezerBlockHashPrune)
		if err != nil || !ok || row.BlockNum != end || !row.HasBlockHash {
			t.Fatalf("step %d cursor = %+v ok=%v err=%v, want %d", step, row, ok, err, end)
		}
		for n := uint64(0); n <= end; n++ {
			if got := rawdb.ReadBlockNumber(hotOnly, fc.ReadBlockHashByNumber(n)); got != nil {
				t.Fatalf("step %d: hot bh- for block %d survived", step, n)
			}
		}
		for n := end + 1; n < 8; n++ {
			if got := rawdb.ReadBlockNumber(hotOnly, fc.ReadBlockHashByNumber(n)); got == nil || *got != n {
				t.Fatalf("step %d: hot bh- for block %d pruned prematurely", step, n)
			}
		}
	}

	// All 8 pruned blocks still resolve cleanly through ancient fallback.
	withAncient := rawdb.NewChainDB(fc.db, fz)
	for number := uint64(0); number < 8; number++ {
		got, ok, err := rawdb.ReadBlockNumberStrict(withAncient, fc.ReadBlockHashByNumber(number))
		if err != nil || !ok || got != number {
			t.Fatalf("ReadBlockNumberStrict(%d) after debt prune = %d/%v/%v", number, got, ok, err)
		}
	}
}
