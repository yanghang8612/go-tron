package pruning

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

type staticLiveReader struct {
	accounts map[common.Address]*types.Account
	values   map[string][]byte
}

func (l *staticLiveReader) GetAccount(addr common.Address) *types.Account {
	if l == nil {
		return nil
	}
	return l.accounts[addr]
}

func (l *staticLiveReader) GetDynamicProperty(key []byte) []byte {
	if l == nil {
		return nil
	}
	return l.values[string(key)]
}

func TestWorkerSnapPrunesLegacyColdCoveredTxRangeDebtInChunks(t *testing.T) {
	db, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	dir := t.TempDir()

	// Seed 100 blocks updating one account's balance across blocks 1..100 so
	// PersistentHistoryReader can verify historical state reconstruction after
	// both newly pruned AND legacy-debt state-tx-range-v1- rows are deleted.
	owner := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x77}, common.AccountIDLength)...))
	const totalBlocks = uint64(100)
	var prevVal []byte
	for block := uint64(1); block <= totalBlocks; block++ {
		var hash common.Hash
		binary.BigEndian.PutUint64(hash[:8], block)
		hash[31] = 0x55
		beginTx := (block-1)*10 + 1
		endTx := block * 10
		if err := rawdb.WriteStateTxRange(db, block, hash, beginTx, endTx); err != nil {
			t.Fatal(err)
		}
		acc := types.NewAccount(owner, corepb.AccountType_Normal)
		acc.SetBalance(int64(block * 1000))
		accProto, err := acc.MarshalStorageCoreV4(owner)
		if err != nil {
			t.Fatal(err)
		}
		nextVal, err := (&state.StateAccountV3{
			Version:       state.StateAccountVersion,
			AccountProto:  accProto,
			AccountKVRoot: state.EmptyKVRoot,
		}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		change := &rawdb.StateDomainChange{
			BlockNum:   block,
			BlockHash:  hash,
			TxNum:      beginTx + 1,
			Seq:        1,
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      owner,
			Generation: 0,
			Domain:     kvdomains.SystemDynamicProperty,
			Key:        nil,
			PrevExists: prevVal != nil,
			Prev:       bytes.Clone(prevVal),
			NextExists: true,
			Next:       bytes.Clone(nextVal),
		}
		if err := rawdb.WriteStateDomainChangeBlockRows(db, []*rawdb.StateDomainChange{change}); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateDomainChangePostingIndex(db, change); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(db, owner, nextVal); err != nil {
			t.Fatal(err)
		}
		prevVal = nextVal
	}

	// Build 9 cold history segments covering blocks 1..90 (10 blocks per segment).
	var allRefs []snapshots.SegmentRef
	for s := uint64(0); s < 9; s++ {
		fromTx := s*100 + 1
		toTx := (s + 1) * 100
		refs, err := snapshots.BuildStateDomainChangeHistorySegmentsFromDB(db, dir, fromTx, toTx, "history/state-domain-change-debt.seg")
		if err != nil {
			t.Fatalf("build cold segment %d: %v", s, err)
		}
		allRefs = append(allRefs, refs...)
	}
	// Simulate an upgraded node that already pruned hot changesets 1..80
	// (HotPruneBlockNum=80, HotPruneTxNum=800, StageSnapshotHotPrune=800)
	// while retaining all 80 legacy state-tx-range-v1- rows.
	manifest := snapshots.NewManifest(1, 900, allRefs)
	manifest.Progress = &snapshots.Progress{
		HistoryBuildTxNum: 900,
		HotPruneBlockNum:  80,
		HotPruneTxNum:     800,
	}
	if err := snapshots.PublishManifest(dir, manifest); err != nil {
		t.Fatal(err)
	}
	for block := uint64(1); block <= 80; block++ {
		if err := rawdb.DeleteStateDomainChanges(db, block); err != nil {
			t.Fatal(err)
		}
	}
	if err := rawdb.WriteStageProgress(db, rawdb.StageSnapshotHotPrune, 800); err != nil {
		t.Fatal(err)
	}

	coldMgr, err := snapshots.OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer coldMgr.Close()

	worker := Worker{
		DB:                      db,
		Policy:                  ArchiveColdPolicy(10, 5),
		SnapshotDir:             dir,
		coldManager:             coldMgr,
		legacyTxRangePruneChunk: 30,
	}

	// Pass 1: prunes newly eligible blocks 81..90 (10 blocks + 10 tx ranges)
	// AND drains legacy debt chunk 1..30 (30 tx ranges).
	pass1, err := worker.PruneTo(totalBlocks)
	if err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	if pass1.DeletedDomainChangeBlocks != 10 || pass1.DeletedTxRanges != 40 {
		t.Fatalf("pass 1 stats = %+v, want 10 change blocks and 40 tx ranges (10 new + 30 legacy)", pass1)
	}
	for _, deleted := range []uint64{1, 15, 30, 81, 90} {
		if _, ok, err := rawdb.ReadStateTxRange(db, deleted); err != nil || ok {
			t.Fatalf("pass 1: hot tx range %d survived ok=%v err=%v", deleted, ok, err)
		}
	}
	for _, kept := range []uint64{31, 60, 80, 91, 100} {
		if _, ok, err := rawdb.ReadStateTxRange(db, kept); err != nil || !ok {
			t.Fatalf("pass 1: hot tx range %d missing ok=%v err=%v", kept, ok, err)
		}
	}

	// Pass 2: drains legacy debt chunk 31..60 (30 tx ranges).
	pass2, err := worker.PruneTo(totalBlocks)
	if err != nil {
		t.Fatalf("pass 2: %v", err)
	}
	if pass2.DeletedDomainChangeBlocks != 0 || pass2.DeletedTxRanges != 30 {
		t.Fatalf("pass 2 stats = %+v, want 0 change blocks and 30 legacy tx ranges", pass2)
	}

	// Pass 3: drains remaining legacy debt chunk 61..80 (20 tx ranges).
	pass3, err := worker.PruneTo(totalBlocks)
	if err != nil {
		t.Fatalf("pass 3: %v", err)
	}
	if pass3.DeletedDomainChangeBlocks != 0 || pass3.DeletedTxRanges != 20 {
		t.Fatalf("pass 3 stats = %+v, want 0 change blocks and 20 legacy tx ranges", pass3)
	}

	// Pass 4: steady state — zero legacy debt remaining, stops in O(1).
	pass4, err := worker.PruneTo(totalBlocks)
	if err != nil {
		t.Fatalf("pass 4: %v", err)
	}
	if pass4.DeletedDomainChangeBlocks != 0 || pass4.DeletedTxRanges != 0 {
		t.Fatalf("pass 4 stats = %+v, want 0/0 once legacy debt drained", pass4)
	}

	// Verify hot state-tx-range-v1- exists ONLY for hot retention window [91..100].
	for block := uint64(1); block <= totalBlocks; block++ {
		_, ok, err := rawdb.ReadStateTxRange(db, block)
		if err != nil {
			t.Fatal(err)
		}
		wantHot := block > 90
		if ok != wantHot {
			t.Fatalf("block %d hot tx range present=%v, want %v", block, ok, wantHot)
		}
	}

	// Verify PersistentHistoryReader reconstructs historical balances seamlessly
	// across ALL pruned blocks (legacy debt 1..80, newly pruned 81..90, hot 91..100).
	liveAcc := types.NewAccount(owner, corepb.AccountType_Normal)
	liveAcc.SetBalance(int64(totalBlocks * 1000))
	reader := state.NewPersistentHistoryReaderWithColdHistory(db, &staticLiveReader{
		accounts: map[common.Address]*types.Account{owner: liveAcc},
	}, totalBlocks, coldMgr)
	for _, checkBlock := range []uint64{1, 15, 45, 80, 85, 90, 95, 100} {
		bal, err := reader.BalanceAt(owner, checkBlock)
		if err != nil {
			t.Fatalf("BalanceAt(%d): %v", checkBlock, err)
		}
		want := int64(checkBlock * 1000)
		if bal != want {
			t.Fatalf("BalanceAt(%d) = %d, want %d", checkBlock, bal, want)
		}
	}
}

func TestWorkerSnapLegacyTxRangeDebtFailClosedAndPreservesGenesisBlock0(t *testing.T) {
	db, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	dir := t.TempDir()

	// Write a synthetic genesis block 0 row to confirm it is never deleted by legacy drain.
	if err := rawdb.WriteStateTxRange(db, 0, common.Hash{0xaa}, 0, 0); err != nil {
		t.Fatal(err)
	}
	for block := uint64(1); block <= 20; block++ {
		writeSnapPruningChange(t, db, block, block*10, block*10+2)
	}
	refs, err := snapshots.BuildStateDomainChangeHistorySegmentsFromDB(db, dir, 10, 102, "history/state-domain-change-failclosed.seg")
	if err != nil {
		t.Fatal(err)
	}
	manifest := snapshots.NewManifest(10, 102, refs)
	manifest.Progress = &snapshots.Progress{
		HistoryBuildTxNum: 102,
		HotPruneBlockNum:  10,
		HotPruneTxNum:     102,
	}
	if err := snapshots.PublishManifest(dir, manifest); err != nil {
		t.Fatal(err)
	}
	for block := uint64(1); block <= 10; block++ {
		if err := rawdb.DeleteStateDomainChanges(db, block); err != nil {
			t.Fatal(err)
		}
	}

	worker := Worker{DB: db, Policy: ArchiveColdPolicy(5, 2), SnapshotDir: dir, legacyTxRangePruneChunk: 5}

	// 1. Missing StageSnapshotHotPrune must fail closed and retain legacy tx ranges.
	stats, err := worker.PruneTo(20)
	if err != nil {
		t.Fatalf("prune without stage progress: %v", err)
	}
	if stats.DeletedTxRanges != 0 {
		t.Fatalf("deleted %d legacy tx ranges without StageSnapshotHotPrune, want 0", stats.DeletedTxRanges)
	}
	if _, ok, err := rawdb.ReadStateTxRange(db, 1); err != nil || !ok {
		t.Fatalf("block 1 tx range deleted without stage progress ok=%v err=%v", ok, err)
	}

	// 2. Write StageSnapshotHotPrune, but corrupt block 1's hot hash so cold/hot disagree.
	if err := rawdb.WriteStageProgress(db, rawdb.StageSnapshotHotPrune, 102); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateTxRange(db, 1, common.Hash{0xde, 0xad}, 10, 12); err != nil {
		t.Fatal(err)
	}
	stats, err = worker.PruneTo(20)
	if err != nil {
		t.Fatalf("prune with mismatched hot row: %v", err)
	}
	if stats.DeletedTxRanges != 0 {
		t.Fatalf("deleted %d legacy tx ranges despite hot/cold mismatch, want 0", stats.DeletedTxRanges)
	}

	// 3. Restore canonical hot row for block 1 -> legacy drain succeeds for 1..5 while keeping block 0.
	if err := rawdb.WriteStateTxRange(db, 1, common.Hash{1}, 10, 12); err != nil {
		t.Fatal(err)
	}
	stats, err = worker.PruneTo(20)
	if err != nil {
		t.Fatalf("prune after restoring block 1: %v", err)
	}
	if stats.DeletedTxRanges != 5 {
		t.Fatalf("deleted legacy tx ranges = %d, want 5", stats.DeletedTxRanges)
	}
	if _, ok, err := rawdb.ReadStateTxRange(db, 0); err != nil || !ok {
		t.Fatalf("genesis block 0 row was not preserved: ok=%v err=%v", ok, err)
	}
}

func TestWorkerSnapSharedChunkGCRetiresBucketAfterAllHotTxRangesDeleted(t *testing.T) {
	w, db := newSharedGCWorker(t)
	w.HistoryRangeGuard = func(_ context.Context, _ uint64, work func() error) (bool, error) { return true, work() }

	// Delete hot changesets AND all hot state-tx-range-v1- rows for bucket 1 (1024..2047)
	// before running HistorySharedChunkGC, simulating a bucket whose tx-ranges
	// were already reclaimed by snap/legacy-debt pruning.
	for block := uint64(1024); block <= 2047; block++ {
		if err := rawdb.DeleteStateDomainChanges(db, block); err != nil {
			t.Fatal(err)
		}
	}
	if err := rawdb.DeleteStateTxRangeBlockRange(db, 1024, 2047); err != nil {
		t.Fatal(err)
	}
	for _, b := range []uint64{1024, 1536, 2047} {
		if _, ok, err := rawdb.ReadStateTxRange(db, b); err != nil || ok {
			t.Fatalf("hot tx range %d unexpectedly present ok=%v err=%v", b, ok, err)
		}
	}

	coldMgr, err := snapshots.OpenManager(w.SnapshotDir)
	if err != nil {
		t.Fatal(err)
	}
	defer coldMgr.Close()
	w.coldManager = coldMgr

	stats, err := w.PruneTo(2050)
	if err != nil {
		t.Fatalf("PruneTo with cold GC fallback: %v", err)
	}
	if stats.HistoryChunkGC.Retired != 1 || stats.HistoryChunkGC.NotCovered != 0 || stats.HistoryChunkGC.Errors != 0 {
		t.Fatalf("HistoryChunkGC after hot tx-range deletion = %+v, want Retired=1 NotCovered=0 Errors=0", stats.HistoryChunkGC)
	}
	page, err := rawdb.ScanStateHistoryChunkGCBuckets(context.Background(), db, nil, 2050, 64, 4)
	if err != nil || len(page.Buckets) != 0 {
		t.Fatalf("bucket was not retired: page=%+v err=%v", page, err)
	}
}

func TestWorkerSnapPrunePreservesSplitMissingAndMismatchedTxRanges(t *testing.T) {
	t.Run("split-block-across-two-segments", func(t *testing.T) {
		for _, pinExternalMgr := range []bool{true, false} {
			name := "pinned-coverage-manager"
			if pinExternalMgr {
				name = "external-cold-manager"
			}
			t.Run(name, func(t *testing.T) {
				db, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = db.Close() })
				dir := t.TempDir()

				for i := uint64(1); i <= 3; i++ {
					writeSnapPruningChange(t, db, i, 10+3*(i-1), 12+3*(i-1))
				}
				var refs []snapshots.SegmentRef
				for _, pair := range [][2]uint64{{10, 14}, {15, 18}} {
					built, err := snapshots.BuildStateDomainChangeHistorySegmentsFromDB(db, dir, pair[0], pair[1], "history/state-domain-change-split.seg")
					if err != nil {
						t.Fatal(err)
					}
					refs = append(refs, built...)
				}
				if err := snapshots.PublishManifest(dir, snapshots.NewManifest(10, 18, refs)); err != nil {
					t.Fatal(err)
				}
				mgr, err := snapshots.OpenManager(dir)
				if err != nil {
					t.Fatal(err)
				}
				defer mgr.Close()

				worker := Worker{DB: db, Policy: ArchiveColdPolicy(5, 2), SnapshotDir: dir}
				if pinExternalMgr {
					worker.coldManager = mgr
				}
				stats, err := worker.PruneTo(20)
				if err != nil {
					t.Fatalf("pass 1 prune: %v", err)
				}
				if stats.DeletedTxRanges != 1 {
					t.Fatalf("pass 1 DeletedTxRanges = %d, want 1 (only block 1 before split block 2)", stats.DeletedTxRanges)
				}
				for _, tc := range []struct {
					block    uint64
					wantHot  bool
					wantCold bool
				}{
					{1, false, true},
					{2, true, false},
					{3, true, true},
				} {
					_, hot, err := rawdb.ReadStateTxRange(db, tc.block)
					if err != nil {
						t.Fatal(err)
					}
					_, cold, err := mgr.StateTxRangeForBlock(tc.block)
					if err != nil {
						t.Fatal(err)
					}
					if hot != tc.wantHot || cold != tc.wantCold {
						t.Fatalf("block %d hot=%v cold=%v, want hot=%v cold=%v", tc.block, hot, cold, tc.wantHot, tc.wantCold)
					}
				}

				pass2, err := worker.PruneTo(20)
				if err != nil {
					t.Fatalf("pass 2 prune: %v", err)
				}
				if pass2.DeletedTxRanges != 0 {
					t.Fatalf("pass 2 DeletedTxRanges = %d, want 0 while split block 2 remains missing in cold", pass2.DeletedTxRanges)
				}
				if _, hot, err := rawdb.ReadStateTxRange(db, 2); err != nil || !hot {
					t.Fatalf("split block 2 hot tx range missing after pass 2: hot=%v err=%v", hot, err)
				}
			})
		}
	})

	t.Run("missing-middle-block-in-cold-segment", func(t *testing.T) {
		db, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		dir := t.TempDir()

		writeSnapPruningChange(t, db, 1, 10, 12)
		writeSnapPruningChange(t, db, 3, 16, 18)
		refs, err := snapshots.BuildStateDomainChangeHistorySegmentsFromDB(db, dir, 10, 18, "history/state-domain-change-missing.seg")
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateTxRange(db, 2, common.Hash{2}, 13, 15); err != nil {
			t.Fatal(err)
		}
		if err := snapshots.PublishManifest(dir, snapshots.NewManifest(10, 18, refs)); err != nil {
			t.Fatal(err)
		}
		mgr, err := snapshots.OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		worker := Worker{DB: db, Policy: ArchiveColdPolicy(5, 2), SnapshotDir: dir, coldManager: mgr}
		stats, err := worker.PruneTo(20)
		if err != nil {
			t.Fatalf("pass 1 prune: %v", err)
		}
		if stats.DeletedTxRanges != 1 {
			t.Fatalf("DeletedTxRanges = %d, want 1", stats.DeletedTxRanges)
		}
		for _, tc := range []struct {
			block    uint64
			wantHot  bool
			wantCold bool
		}{
			{1, false, true},
			{2, true, false},
			{3, true, true},
		} {
			_, hot, err := rawdb.ReadStateTxRange(db, tc.block)
			if err != nil {
				t.Fatal(err)
			}
			_, cold, err := mgr.StateTxRangeForBlock(tc.block)
			if err != nil {
				t.Fatal(err)
			}
			if hot != tc.wantHot || cold != tc.wantCold {
				t.Fatalf("block %d hot=%v cold=%v, want hot=%v cold=%v", tc.block, hot, cold, tc.wantHot, tc.wantCold)
			}
		}

		pass2, err := worker.PruneTo(20)
		if err != nil {
			t.Fatalf("pass 2 prune: %v", err)
		}
		if pass2.DeletedTxRanges != 0 {
			t.Fatalf("pass 2 DeletedTxRanges = %d, want 0", pass2.DeletedTxRanges)
		}
	})

	t.Run("hash-mismatch-middle-block-stops-before-mismatch", func(t *testing.T) {
		db, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		dir := t.TempDir()

		for i := uint64(1); i <= 3; i++ {
			writeSnapPruningChange(t, db, i, 10+3*(i-1), 12+3*(i-1))
		}
		refs, err := snapshots.BuildStateDomainChangeHistorySegmentsFromDB(db, dir, 10, 18, "history/state-domain-change-mismatch.seg")
		if err != nil {
			t.Fatal(err)
		}
		if err := snapshots.PublishManifest(dir, snapshots.NewManifest(10, 18, refs)); err != nil {
			t.Fatal(err)
		}
		// Corrupt block 2's hot hash so cold and hot disagree on BlockHash.
		if err := rawdb.WriteStateTxRange(db, 2, common.Hash{0xde, 0xad}, 13, 15); err != nil {
			t.Fatal(err)
		}
		mgr, err := snapshots.OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		worker := Worker{DB: db, Policy: ArchiveColdPolicy(5, 2), SnapshotDir: dir, coldManager: mgr}
		stats, err := worker.PruneTo(20)
		if err != nil {
			t.Fatalf("prune: %v", err)
		}
		if stats.DeletedTxRanges != 1 {
			t.Fatalf("DeletedTxRanges = %d, want 1", stats.DeletedTxRanges)
		}
		for _, tc := range []struct {
			block   uint64
			wantHot bool
		}{
			{1, false},
			{2, true},
			{3, true},
		} {
			_, hot, err := rawdb.ReadStateTxRange(db, tc.block)
			if err != nil {
				t.Fatal(err)
			}
			if hot != tc.wantHot {
				t.Fatalf("block %d hot=%v, want %v", tc.block, hot, tc.wantHot)
			}
		}
	})

	t.Run("legacy-chunk-gap-deletes-only-verified-prefix", func(t *testing.T) {
		db, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		dir := t.TempDir()

		writeSnapPruningChange(t, db, 1, 10, 12)
		writeSnapPruningChange(t, db, 3, 16, 18)
		writeSnapPruningChange(t, db, 4, 19, 21)
		refs, err := snapshots.BuildStateDomainChangeHistorySegmentsFromDB(db, dir, 10, 21, "history/state-domain-change-legacy-gap.seg")
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateTxRange(db, 2, common.Hash{2}, 13, 15); err != nil {
			t.Fatal(err)
		}
		for i := uint64(1); i <= 4; i++ {
			if err := rawdb.DeleteStateDomainChanges(db, i); err != nil {
				t.Fatal(err)
			}
		}
		m := snapshots.NewManifest(10, 21, refs)
		m.Progress = &snapshots.Progress{HistoryBuildTxNum: 21, HotPruneBlockNum: 4, HotPruneTxNum: 21}
		if err := rawdb.WriteStageProgress(db, rawdb.StageSnapshotHotPrune, 21); err != nil {
			t.Fatal(err)
		}
		if err := snapshots.PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}
		mgr, err := snapshots.OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		worker := Worker{DB: db, Policy: ArchiveColdPolicy(5, 2), SnapshotDir: dir, coldManager: mgr}
		pass1, err := worker.PruneTo(20)
		if err != nil {
			t.Fatalf("pass 1: %v", err)
		}
		if pass1.DeletedTxRanges != 1 {
			t.Fatalf("pass 1 DeletedTxRanges = %d, want 1", pass1.DeletedTxRanges)
		}
		for _, tc := range []struct {
			block    uint64
			wantHot  bool
			wantCold bool
		}{
			{1, false, true},
			{2, true, false},
			{3, true, true},
			{4, true, true},
		} {
			_, hot, err := rawdb.ReadStateTxRange(db, tc.block)
			if err != nil {
				t.Fatal(err)
			}
			_, cold, err := mgr.StateTxRangeForBlock(tc.block)
			if err != nil {
				t.Fatal(err)
			}
			if hot != tc.wantHot || cold != tc.wantCold {
				t.Fatalf("block %d hot=%v cold=%v, want hot=%v cold=%v", tc.block, hot, cold, tc.wantHot, tc.wantCold)
			}
		}

		pass2, err := worker.PruneTo(20)
		if err != nil {
			t.Fatalf("pass 2: %v", err)
		}
		if pass2.DeletedTxRanges != 0 {
			t.Fatalf("pass 2 DeletedTxRanges = %d, want 0", pass2.DeletedTxRanges)
		}
	})

	t.Run("happy-path-complete-segments-prunes-all-tx-ranges", func(t *testing.T) {
		db, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		dir := t.TempDir()

		for i := uint64(1); i <= 6; i++ {
			writeSnapPruningChange(t, db, i, 10+3*(i-1), 12+3*(i-1))
		}
		var refs []snapshots.SegmentRef
		for _, pair := range [][2]uint64{{10, 18}, {19, 27}} {
			built, err := snapshots.BuildStateDomainChangeHistorySegmentsFromDB(db, dir, pair[0], pair[1], "history/state-domain-change-happy.seg")
			if err != nil {
				t.Fatal(err)
			}
			refs = append(refs, built...)
		}
		if err := snapshots.PublishManifest(dir, snapshots.NewManifest(10, 27, refs)); err != nil {
			t.Fatal(err)
		}
		mgr, err := snapshots.OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		worker := Worker{DB: db, Policy: ArchiveColdPolicy(5, 2), SnapshotDir: dir, coldManager: mgr}
		stats, err := worker.PruneTo(20)
		if err != nil {
			t.Fatalf("prune: %v", err)
		}
		if stats.DeletedDomainChangeBlocks != 6 || stats.DeletedTxRanges != 6 {
			t.Fatalf("stats = %+v, want 6 domain change blocks and 6 tx ranges", stats)
		}
		for i := uint64(1); i <= 6; i++ {
			if _, hot, err := rawdb.ReadStateTxRange(db, i); err != nil || hot {
				t.Fatalf("block %d hot tx range survived: hot=%v err=%v", i, hot, err)
			}
			cold, found, err := mgr.StateTxRangeForBlock(i)
			if err != nil || !found || cold == nil || cold.BlockNum != i {
				t.Fatalf("block %d cold tx range missing: row=%+v found=%v err=%v", i, cold, found, err)
			}
		}
	})
}
