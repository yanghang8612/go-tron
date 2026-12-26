package rawdb

import (
	"context"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb/memorydb"
	"github.com/tronprotocol/go-tron/common"
)

func testCallTraceAddr(b byte) common.AccountID {
	var id common.AccountID
	id[19] = b
	return id
}

func TestCallTraceHotPostingsEpochAndPrune(t *testing.T) {
	db := memorydb.New()
	alice := testCallTraceAddr(0x01)
	bob := testCallTraceAddr(0x02)
	precompile := testCallTraceAddr(0x06)

	// Verify schema routing puts all CallTraces bulk prefixes in history/.
	for _, k := range [][]byte{
		callTraceBlockKey(1),
		callTracePostingKey(0, alice, 10),
		callTraceHotCoverageKey,
	} {
		if !IsDirectHistoryKey(k) {
			t.Fatalf("expected key %q to route to DirectHistory", string(k))
		}
	}

	// Write blocks straddling the 65,536-block epoch boundary (epoch 0 and epoch 1).
	blocks := []uint64{10, 65535, 65536, 65537}
	txBegin := map[uint64]uint64{
		10:    100,
		65535: 200,
		65536: 300,
		65537: 400,
	}
	for _, blk := range blocks {
		rec := &CallTraceBlockRecord{
			BlockNum: blk,
			TxCount:  2,
			Entries: []CallTraceBlockEntry{
				{Addr: alice, TxIndex: 0, Role: CallTraceRoleFrom},
				{Addr: bob, TxIndex: 0, Role: CallTraceRoleTo},
				{Addr: alice, TxIndex: 1, Role: CallTraceRoleFrom | CallTraceRoleInternal},
				{Addr: precompile, TxIndex: 1, Role: CallTraceRoleTo | CallTraceRolePrecompile | CallTraceRolePrecompileOk | CallTraceRolePrecompileCommit},
			},
		}
		if err := WriteCallTraceBlock(db, rec); err != nil {
			t.Fatalf("WriteCallTraceBlock(%d): %v", blk, err)
		}
	}

	// Index through 65,536 (leaving 65,537 as unindexed hot tail).
	indexed, err := BuildHotCallTracePostings(
		context.Background(),
		db,
		10,
		65536,
		func(blk uint64) (uint64, error) { return txBegin[blk], nil },
		func(blk uint64) (common.Hash, error) { return common.Hash{byte(blk)}, nil },
	)
	if err != nil {
		t.Fatalf("BuildHotCallTracePostings: %v", err)
	}
	if indexed != 65536-10+1 {
		t.Fatalf("indexed = %d, want %d", indexed, 65536-10+1)
	}

	stageRow, ok, err := ReadStageProgressRow(db, StageCallTraceIndex)
	if err != nil || !ok || stageRow.BlockNum != 65536 {
		t.Fatalf("StageCallTraceIndex = %+v ok=%v err=%v, want 65536", stageRow, ok, err)
	}

	// Forward scan for alice across [10, 65536] -> 6 hits in ascending txNum order.
	var ascHits []CallTraceHit
	if err := IterateHotCallTracePostings(context.Background(), db, alice, 10, 65536, 0, false, 0, false, func(h CallTraceHit) (bool, error) {
		ascHits = append(ascHits, h)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateHotCallTracePostings asc: %v", err)
	}
	if len(ascHits) != 6 {
		t.Fatalf("ascHits = %d, want 6 (%+v)", len(ascHits), ascHits)
	}
	for i := 1; i < len(ascHits); i++ {
		if ascHits[i].TxNum <= ascHits[i-1].TxNum {
			t.Fatalf("ascHits not strictly ascending: %+v", ascHits)
		}
	}

	// Reverse scan with cursor (strictly < 301).
	var descHits []CallTraceHit
	if err := IterateHotCallTracePostings(context.Background(), db, alice, 10, 65536, 0, true, 301, true, func(h CallTraceHit) (bool, error) {
		descHits = append(descHits, h)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateHotCallTracePostings desc: %v", err)
	}
	if len(descHits) != 5 || descHits[0].TxNum != 300 || descHits[4].TxNum != 100 {
		t.Fatalf("unexpected descHits: %+v", descHits)
	}

	// Role filter for precompile committed hits.
	var pcHits []CallTraceHit
	if err := IterateHotCallTracePostings(context.Background(), db, precompile, 10, 65536, CallTraceRolePrecompileCommit, false, 0, false, func(h CallTraceHit) (bool, error) {
		pcHits = append(pcHits, h)
		return true, nil
	}); err != nil {
		t.Fatalf("precompile role filter: %v", err)
	}
	if len(pcHits) != 3 {
		t.Fatalf("pcHits = %d, want 3", len(pcHits))
	}

	// Unindexed tail scan on block 65,537.
	var tailHits []CallTraceHit
	if err := IterateUnindexedCallTraceBlocks(context.Background(), db, alice, 65537, 65537, 0, true, 0, false, func(blk uint64) (uint64, error) {
		return txBegin[blk], nil
	}, func(h CallTraceHit) (bool, error) {
		tailHits = append(tailHits, h)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateUnindexedCallTraceBlocks: %v", err)
	}
	if len(tailHits) != 2 || tailHits[0].TxNum != 401 || tailHits[1].TxNum != 400 {
		t.Fatalf("unexpected tailHits: %+v", tailHits)
	}

	// Prune epoch 0 (prunedThrough = 65535 -> drops epoch 0, keeps epoch 1 intact!).
	dropped, err := PruneHotCallTraceEpochs(db, 65535)
	if err != nil {
		t.Fatalf("PruneHotCallTraceEpochs: %v", err)
	}
	if dropped != 1 {
		t.Fatalf("dropped = %d, want 1", dropped)
	}
	if _, ok, err := ReadCallTraceBlock(db, 65535); err != nil || ok {
		t.Fatalf("expected block 65535 pruned, ok=%v err=%v", ok, err)
	}
	if _, ok, err := ReadCallTraceBlock(db, 65536); err != nil || !ok {
		t.Fatalf("expected block 65536 retained, ok=%v err=%v", ok, err)
	}
	var remaining []CallTraceHit
	if err := IterateHotCallTracePostings(context.Background(), db, alice, 0, 65536, 0, false, 0, false, func(h CallTraceHit) (bool, error) {
		remaining = append(remaining, h)
		return true, nil
	}); err != nil {
		t.Fatalf("post-prune scan: %v", err)
	}
	if len(remaining) != 2 || remaining[0].BlockNum != 65536 {
		t.Fatalf("expected only epoch 1 (block 65536) remaining, got %+v", remaining)
	}

	// Strict posting builder must fail closed on missing blocks.
	if _, err := BuildHotCallTracePostingsStrict(
		context.Background(),
		db,
		65536,
		65538, // block 65538 was never written
		func(blk uint64) (uint64, error) { return blk * 10, nil },
		func(blk uint64) (common.Hash, error) { return common.Hash{byte(blk)}, nil },
	); err == nil {
		t.Fatal("expected BuildHotCallTracePostingsStrict to fail closed on missing block 65538")
	}

	// DeleteCallTracePostingsFromEpoch removes epochs >= 1 cleanly.
	if err := DeleteCallTracePostingsFromEpoch(db, 1); err != nil {
		t.Fatalf("DeleteCallTracePostingsFromEpoch(1): %v", err)
	}
	var afterEpochDel []CallTraceHit
	if err := IterateHotCallTracePostings(context.Background(), db, alice, 0, 65537, 0, false, 0, false, func(h CallTraceHit) (bool, error) {
		afterEpochDel = append(afterEpochDel, h)
		return true, nil
	}); err != nil {
		t.Fatalf("post-epoch-delete scan: %v", err)
	}
	if len(afterEpochDel) != 0 {
		t.Fatalf("expected 0 postings after DeleteCallTracePostingsFromEpoch(1), got %+v", afterEpochDel)
	}
}

func TestBuildHotCallTracePostings_TailCoalesceAndCrashRecovery(t *testing.T) {
	db := memorydb.New()
	alice := common.AccountID{0xaa, 0x01}

	// Write 600 blocks (1 hit/block -> 3 frames: 256 + 256 + 88).
	for blk := uint64(1); blk <= 600; blk++ {
		if err := WriteCallTraceBlock(db, &CallTraceBlockRecord{
			BlockNum: blk,
			TxCount:  1,
			Entries:  []CallTraceBlockEntry{{Addr: alice, TxIndex: 0, Role: CallTraceRoleFrom}},
		}); err != nil {
			t.Fatalf("WriteCallTraceBlock(%d): %v", blk, err)
		}
	}
	txBegin := func(blk uint64) (uint64, error) { return blk * 10, nil }
	blkHash := func(blk uint64) (common.Hash, error) { return common.Hash{byte(blk), byte(blk >> 8)}, nil }

	if _, err := BuildHotCallTracePostings(context.Background(), db, 1, 550, txBegin, blkHash); err != nil {
		t.Fatalf("initial build 1..550: %v", err)
	}
	// Simulate crash leaving orphaned post-500 frames (blocks 501..550 spanned
	// straddling frame 2 [257..512] AND full trailing frame 3 [513..550]) while
	// StageCallTraceIndex was still at 500 -> rebuild from 501..600.
	if _, err := BuildHotCallTracePostings(context.Background(), db, 501, 600, txBegin, blkHash); err != nil {
		t.Fatalf("crash-recovery rebuild 501..600: %v", err)
	}
	// Monotonic live-tip append 601..610 (coalescing onto partial trailing frame).
	for blk := uint64(601); blk <= 610; blk++ {
		if err := WriteCallTraceBlock(db, &CallTraceBlockRecord{
			BlockNum: blk,
			TxCount:  1,
			Entries:  []CallTraceBlockEntry{{Addr: alice, TxIndex: 0, Role: CallTraceRoleTo}},
		}); err != nil {
			t.Fatalf("WriteCallTraceBlock(%d): %v", blk, err)
		}
	}
	if _, err := BuildHotCallTracePostings(context.Background(), db, 601, 610, txBegin, blkHash); err != nil {
		t.Fatalf("live append 601..610: %v", err)
	}

	var got []CallTraceHit
	if err := IterateHotCallTracePostings(context.Background(), db, alice, 1, 610, 0, false, 0, false, func(h CallTraceHit) (bool, error) {
		got = append(got, h)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateHotCallTracePostings: %v", err)
	}
	if len(got) != 610 {
		t.Fatalf("hit count = %d, want 610", len(got))
	}
	for i, h := range got {
		wantBlk := uint64(i + 1)
		if h.BlockNum != wantBlk || h.TxNum != wantBlk*10 {
			t.Fatalf("hit[%d] = %+v, want block %d txNum %d", i, h, wantBlk, wantBlk*10)
		}
	}
}
