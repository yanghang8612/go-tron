package snapshots

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func buildManyBinaryTxRangeSegments(t *testing.T, dir string, startSeg, count int, blocksPerSeg uint64) ([]SegmentRef, map[uint64]*rawdb.StateTxRange) {
	t.Helper()
	refs := make([]SegmentRef, 0, count*3)
	expected := make(map[uint64]*rawdb.StateTxRange, count*int(blocksPerSeg))
	for s := startSeg; s < startSeg+count; s++ {
		firstBlock := uint64(s)*blocksPerSeg + 1
		lastBlock := firstBlock + blocksPerSeg - 1
		fromTx := (firstBlock-1)*2 + 1
		toTx := lastBlock * 2
		txRanges := make([]*rawdb.StateTxRange, 0, blocksPerSeg)
		changes := make([]*rawdb.StateDomainChange, 0, blocksPerSeg)
		for b := firstBlock; b <= lastBlock; b++ {
			bFrom := (b-1)*2 + 1
			bTo := b * 2
			var hash common.Hash
			binary.BigEndian.PutUint64(hash[:8], b)
			hash[31] = 0xa5
			row := &rawdb.StateTxRange{
				BlockNum:   b,
				BlockHash:  hash,
				BeginTxNum: bFrom,
				EndTxNum:   bTo,
			}
			txRanges = append(txRanges, row)
			expected[b] = row
			ch := binaryStateDomainChange(b, bFrom, 1, fmt.Sprintf("k-%d", b))
			ch.BlockHash = hash
			changes = append(changes, ch)
		}
		segRef, idxRef, accRef, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
			Dataset:   SegmentDatasetStateDomainChange,
			Kind:      SegmentHistory,
			FromTxNum: fromTx,
			ToTxNum:   toTx,
			Path:      fmt.Sprintf("history/state-domain-change-%d-%d.seg", fromTx, toTx),
		}, changes, txRanges)
		if err != nil {
			t.Fatalf("write binary segment %d: %v", s, err)
		}
		refs = append(refs, segRef, idxRef, accRef)
	}
	return refs, expected
}

func TestManagerStateTxRangeForBlockBinarySearchLogarithmicProbes(t *testing.T) {
	dir := t.TempDir()
	const (
		segCount     = 256
		blocksPerSeg = uint64(3)
		totalBlocks  = uint64(segCount) * blocksPerSeg
	)
	refs, expected := buildManyBinaryTxRangeSegments(t, dir, 0, segCount, blocksPerSeg)
	if err := PublishManifest(dir, NewManifest(1, totalBlocks*2, refs)); err != nil {
		t.Fatalf("publish manifest: %v", err)
	}

	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("open manager: %v", err)
	}
	defer mgr.Close()

	var probes atomic.Int64
	mgr.onTxRangeSegmentProbe = func(SegmentRef) {
		probes.Add(1)
	}

	// 1. Cold lookup of an interior block must touch O(log2(256)) segments (<= 10), not 256.
	const targetBlock = uint64(517)
	probes.Store(0)
	got, ok, err := mgr.StateTxRangeForBlockContext(context.Background(), targetBlock)
	if err != nil || !ok {
		t.Fatalf("cold lookup block %d: ok=%v err=%v", targetBlock, ok, err)
	}
	coldProbes := probes.Load()
	if coldProbes == 0 || coldProbes > 10 {
		t.Fatalf("cold lookup probes across %d segments = %d, want in [1, 10] (O(log S))", segCount, coldProbes)
	}
	if !reflect.DeepEqual(got, expected[targetBlock]) {
		t.Fatalf("cold lookup block %d = %+v, want %+v", targetBlock, got, expected[targetBlock])
	}

	// 2. Repeated lookup of the same block hits cached bounds and opens only the 1 candidate segment.
	probes.Store(0)
	got2, ok, err := mgr.StateTxRangeForBlockContext(context.Background(), targetBlock)
	if err != nil || !ok || !reflect.DeepEqual(got2, expected[targetBlock]) {
		t.Fatalf("warm lookup block %d = %+v ok=%v err=%v", targetBlock, got2, ok, err)
	}
	if warmProbes := probes.Load(); warmProbes != 1 {
		t.Fatalf("warm lookup probes = %d, want 1", warmProbes)
	}

	// 3. Boundary blocks (first, last, segment edges) and out-of-range blocks.
	for _, b := range []uint64{1, 3, 4, 384, 385, totalBlocks - 1, totalBlocks} {
		probes.Store(0)
		row, found, err := mgr.StateTxRangeForBlockContext(context.Background(), b)
		if err != nil || !found || !reflect.DeepEqual(row, expected[b]) {
			t.Fatalf("boundary block %d = %+v found=%v err=%v, want %+v", b, row, found, err, expected[b])
		}
		if p := probes.Load(); p > 10 {
			t.Fatalf("boundary block %d probes = %d, want <= 10", b, p)
		}
	}
	// First out-of-range probes populate edge bounds; subsequent out-of-range probes touch 0 files.
	for _, missing := range []uint64{0, totalBlocks + 1, totalBlocks + 10_000} {
		if row, found, err := mgr.StateTxRangeForBlockContext(context.Background(), missing); err != nil || found || row != nil {
			t.Fatalf("missing block %d = %+v found=%v err=%v, want nil/false/nil", missing, row, found, err)
		}
		probes.Store(0)
		if row, found, err := mgr.StateTxRangeForBlockContext(context.Background(), missing); err != nil || found || row != nil {
			t.Fatalf("cached missing block %d = %+v found=%v err=%v", missing, row, found, err)
		}
		if p := probes.Load(); p != 0 {
			t.Fatalf("warm out-of-range block %d probes = %d, want 0", missing, p)
		}
	}

	// 4. Full equivalence against linear scan across every block 0..totalBlocks+1.
	manifest, err := mgr.currentManifest()
	if err != nil {
		t.Fatalf("currentManifest: %v", err)
	}
	for b := uint64(0); b <= totalBlocks+1; b++ {
		gotRow, gotOK, gotErr := mgr.StateTxRangeForBlockContext(context.Background(), b)
		wantRow, wantOK, wantErr := stateTxRangeForBlockLinearContext(context.Background(), dir, manifest, nil, b)
		if (gotErr != nil) != (wantErr != nil) || gotOK != wantOK || !reflect.DeepEqual(gotRow, wantRow) {
			t.Fatalf("block %d mismatch: binary=(%+v,%v,%v) linear=(%+v,%v,%v)", b, gotRow, gotOK, gotErr, wantRow, wantOK, wantErr)
		}
	}

	// 5. Concurrent -race lookups via PinHistoryReadView inherit the warm bounds cache.
	probes.Store(0)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			pinned, release, err := mgr.PinHistoryReadView()
			if err != nil {
				errs <- err
				return
			}
			defer release()
			for i := 0; i < 16; i++ {
				b := uint64((id*19+i*13)%int(totalBlocks)) + 1
				row, ok, err := pinned.StateTxRangeForBlockContext(context.Background(), b)
				if err != nil || !ok || !reflect.DeepEqual(row, expected[b]) {
					errs <- fmt.Errorf("goroutine %d block %d: got=(%+v,%v,%v) want=%+v", id, b, row, ok, err, expected[b])
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	// 8 * 16 = 128 lookups with warm cache must touch exactly 128 candidate opens (0 bounds probes).
	if p := probes.Load(); p != 128 {
		t.Fatalf("concurrent pinned warm lookups probes = %d, want 128", p)
	}

	// 6. Manifest reload: append 16 segments and replace segment 0; verify reload & cache prune.
	moreRefs, moreExpected := buildManyBinaryTxRangeSegments(t, dir, segCount, 16, blocksPerSeg)
	for k, v := range moreExpected {
		expected[k] = v
	}
	newTotalBlocks := totalBlocks + 16*blocksPerSeg
	// Drop segment 0 (first 3 refs) to verify retired bounds are pruned on reload.
	droppedKey := stateTxRangeBoundsKeyFor(refs[0])
	updatedRefs := append(append([]SegmentRef(nil), refs[3:]...), moreRefs...)
	updatedManifest := NewManifest(blocksPerSeg*2+1, newTotalBlocks*2, updatedRefs)
	updatedManifest.Generation = 2
	if err := PublishManifest(dir, updatedManifest); err != nil {
		t.Fatalf("republish manifest: %v", err)
	}

	probes.Store(0)
	gotNew, ok, err := mgr.StateTxRangeForBlockContext(context.Background(), newTotalBlocks)
	if err != nil || !ok || !reflect.DeepEqual(gotNew, expected[newTotalBlocks]) {
		t.Fatalf("post-reload new block %d = %+v ok=%v err=%v", newTotalBlocks, gotNew, ok, err)
	}
	if p := probes.Load(); p > 10 {
		t.Fatalf("post-reload lookup probes = %d, want <= 10", p)
	}
	// Block 1 was dropped in the new manifest; must not be found and its bounds entry must be pruned.
	if row, ok, err := mgr.StateTxRangeForBlockContext(context.Background(), 1); err != nil || ok || row != nil {
		t.Fatalf("dropped block 1 = %+v ok=%v err=%v, want nil/false/nil", row, ok, err)
	}
	if _, stillCached := mgr.getTxRangeBoundsCache().get(droppedKey); stillCached {
		t.Fatalf("retired segment bounds key %+v was not pruned on manifest reload", droppedKey)
	}
}

func TestManagerStateTxRangeForBlockEmptySegmentsAndGaps(t *testing.T) {
	dir := t.TempDir()
	var refs []SegmentRef

	// Segment 0: blocks 1..2 (tx 1..4)
	s0, i0, a0, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: 1, ToTxNum: 4, Path: "history/state-domain-change-1-4.seg",
	}, []*rawdb.StateDomainChange{
		binaryStateDomainChange(1, 1, 1, "a"),
		binaryStateDomainChange(2, 3, 1, "b"),
	}, []*rawdb.StateTxRange{
		{BlockNum: 1, BlockHash: common.Hash{1}, BeginTxNum: 1, EndTxNum: 2},
		{BlockNum: 2, BlockHash: common.Hash{2}, BeginTxNum: 3, EndTxNum: 4},
	})
	if err != nil {
		t.Fatal(err)
	}
	refs = append(refs, s0, i0, a0)

	// Segment 1: empty (0 changes, 0 txRanges) covering tx 5..6
	s1, i1, a1, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: 5, ToTxNum: 6, Path: "history/state-domain-change-5-6.seg",
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	refs = append(refs, s1, i1, a1)

	// Segment 2: empty (0 changes, 0 txRanges) covering tx 7..8
	s2, i2, a2, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: 7, ToTxNum: 8, Path: "history/state-domain-change-7-8.seg",
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	refs = append(refs, s2, i2, a2)

	// Segment 3: blocks 10 and 12 (missing block 11 intra-segment gap), tx 9..14
	s3, i3, a3, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: 9, ToTxNum: 14, Path: "history/state-domain-change-9-14.seg",
	}, []*rawdb.StateDomainChange{
		binaryStateDomainChange(10, 9, 1, "c"),
		binaryStateDomainChange(12, 13, 1, "d"),
	}, []*rawdb.StateTxRange{
		{BlockNum: 10, BlockHash: common.Hash{10}, BeginTxNum: 9, EndTxNum: 10},
		{BlockNum: 12, BlockHash: common.Hash{12}, BeginTxNum: 13, EndTxNum: 14},
	})
	if err != nil {
		t.Fatal(err)
	}
	refs = append(refs, s3, i3, a3)

	if err := PublishManifest(dir, NewManifest(1, 14, refs)); err != nil {
		t.Fatal(err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	for _, b := range []uint64{1, 2, 10, 12} {
		row, ok, err := mgr.StateTxRangeForBlockContext(context.Background(), b)
		if err != nil || !ok || row.BlockNum != b {
			t.Fatalf("existing block %d = %+v ok=%v err=%v", b, row, ok, err)
		}
	}
	for _, missing := range []uint64{0, 3, 5, 9, 11, 13} {
		row, ok, err := mgr.StateTxRangeForBlockContext(context.Background(), missing)
		if err != nil || ok || row != nil {
			t.Fatalf("missing block %d = %+v ok=%v err=%v, want nil/false/nil", missing, row, ok, err)
		}
	}

	// Corrupt/delete the segment file for segment 3 and verify fail-closed error even after bounds were cached.
	if err := os.Remove(filepath.Join(dir, s3.Path)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := mgr.StateTxRangeForBlockContext(context.Background(), 10); err == nil {
		t.Fatal("expected fail-closed error when candidate segment file is missing")
	}
}

func TestManagerIterateStateTxRangesByBlockRangeLogarithmic(t *testing.T) {
	dir := t.TempDir()
	const (
		segCount     = 256
		blocksPerSeg = uint64(3)
		totalBlocks  = uint64(segCount) * blocksPerSeg
	)
	refs, expected := buildManyBinaryTxRangeSegments(t, dir, 0, segCount, blocksPerSeg)
	if err := PublishManifest(dir, NewManifest(1, totalBlocks*2, refs)); err != nil {
		t.Fatal(err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	var probes atomic.Int64
	mgr.onTxRangeSegmentProbe = func(SegmentRef) { probes.Add(1) }

	// Span 20 blocks across ~7 interior segments (500..519).
	var got []*rawdb.StateTxRange
	if err := mgr.IterateStateTxRangesByBlockRangeContext(context.Background(), 500, 519, func(row *rawdb.StateTxRange) (bool, error) {
		got = append(got, row)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateStateTxRangesByBlockRangeContext: %v", err)
	}
	if len(got) != 20 {
		t.Fatalf("got %d rows, want 20", len(got))
	}
	for i, row := range got {
		wantBlock := uint64(500 + i)
		if !reflect.DeepEqual(row, expected[wantBlock]) {
			t.Fatalf("row %d = %+v, want %+v", i, row, expected[wantBlock])
		}
	}
	// Binary search <= 9 probes + at most 8 intersecting segment scans = <= 18 (nowhere near 256).
	if p := probes.Load(); p == 0 || p > 18 {
		t.Fatalf("range probes across %d segments = %d, want in [1, 18]", segCount, p)
	}
}

func TestColdBuilderReconcilesAfterHotTxRangesPruned(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	defer db.Close()
	owner := coldBuilderOwner(0x88)
	hashes := make(map[uint64]common.Hash)
	for blockNum := uint64(1); blockNum <= 4; blockNum++ {
		writeColdBuilderChange(t, db, owner, blockNum, blockNum*10, "prev")
		hashes[blockNum] = common.Hash{byte(blockNum)}
	}
	chain := &coldBuilderChain{
		db:              db,
		solidified:      3,
		canonicalHashes: hashes,
	}
	runner := NewRunner(chain, Config{
		Dir:           dir,
		Enabled:       true,
		HistoryWindow: 1,
		BatchBlocks:   2,
	})

	// Build blocks 1..2 (cutoffBlock=2).
	first, err := runner.OnePass()
	if err != nil || !first.Built || first.ToBlock != 2 {
		t.Fatalf("first build = %+v err=%v, want built through block 2", first, err)
	}

	// Prune hot changesets AND hot state-tx-range-v1- rows for blocks 1..2.
	for b := uint64(1); b <= 2; b++ {
		if err := rawdb.DeleteStateDomainChanges(db, b); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.DeleteStateTxRange(db, b); err != nil {
			t.Fatal(err)
		}
	}

	// Idle pass at same solidified=3: cutoffBlock=2 has no hot tx range,
	// must fall back to cold and report PublishedBlock == 2.
	idle, err := runner.OnePass()
	if err != nil {
		t.Fatalf("idle pass after hot tx-range prune: %v", err)
	}
	if idle.Built || idle.PublishedBlock != 2 {
		t.Fatalf("idle pass = %+v, want Built=false PublishedBlock=2", idle)
	}

	// Simulate crash before StageSnapshotBuild write by deleting StageSnapshotBuild,
	// advance solidified to 5 (cutoffBlock=4), and verify reconciliation repairs
	// StageSnapshotBuild via cold StateTxRange and builds blocks 3..4 cleanly!
	if err := rawdb.DeleteStageProgress(db, rawdb.StageSnapshotBuild); err != nil {
		t.Fatal(err)
	}
	chain.solidified = 5
	next, err := runner.OnePass()
	if err != nil || !next.Built || next.FromBlock != 3 || next.ToBlock != 4 {
		t.Fatalf("next pass after stage loss + pruned hot tx ranges = %+v err=%v, want [3..4]", next, err)
	}
	if stage, ok, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotBuild); err != nil || !ok || stage != 4 {
		t.Fatalf("StageSnapshotBuild = %d ok=%v err=%v, want 4", stage, ok, err)
	}
}
