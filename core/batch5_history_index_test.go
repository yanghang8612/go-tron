package core

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
)

func TestAdvanceStateHistoryIndexStageExpiredOnlyMinimalAndTransition(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	cfg.HistoryMode = params.HistoryModeMinimal
	cfg.HistoryPruneWindow = 4
	cfg.BlockPruneWindow = 4
	genesis := &params.Genesis{
		Config: cfg,
		Accounts: []params.GenesisAccount{{
			Address: testInsertAddr(1),
			Balance: 99_000_000_000_000_000,
		}},
		DynamicProperties: map[string]int64{"next_maintenance_time": 1<<62 - 1},
	}
	_, parentHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	bc.SetStateHistoryIndexETLOptions(etl.Options{TempDir: t.TempDir(), BufferLimit: 1 << 20, BatchSize: 16})

	var blocks []*types.Block
	for i := int64(1); i <= 10; i++ {
		blk := buildTransferBlock(t, i, i*3000, parentHash, testInsertAddr(1), 1_000_000)
		blocks = append(blocks, blk)
		parentHash = blk.Hash()
	}
	if err := bc.InsertSyncBlocksWithStageHook(blocks, nil); err != nil {
		t.Fatalf("InsertSyncBlocksWithStageHook: %v", err)
	}
	dynProps := bc.cachedDynProps()
	dynProps.SetLatestSolidifiedBlockNum(10)
	bc.storeDynPropsCache(dynProps)
	if err := bc.buffer.FlushUpTo(10, diskdb); err != nil {
		t.Fatalf("FlushUpTo(10): %v", err)
	}

	// minBlocks > available (10 - 4 = 6 < 7) must not advance.
	if res, err := bc.AdvanceStateHistoryIndexStageExpiredOnly(7); err != nil || res.Advanced {
		t.Fatalf("minBlocks guard failed: res=%+v err=%v", res, err)
	}

	// Fast-forward strictly to solidified - HistoryPruneWindow = 6.
	res, err := bc.AdvanceStateHistoryIndexStageExpiredOnly(1)
	if err != nil {
		t.Fatalf("AdvanceStateHistoryIndexStageExpiredOnly: %v", err)
	}
	if !res.Advanced || res.ExpiredFastForwardBlocks != 6 || res.Rebuilt != nil {
		t.Fatalf("unexpected fast-forward result: %+v", res)
	}
	row, ok, err := rawdb.ReadStageProgressRow(diskdb, rawdb.StageStateHistoryIndex)
	if err != nil || !ok || row.BlockNum != 6 || !row.HasBlockHash || row.BlockHash != blocks[5].Hash() {
		t.Fatalf("StageStateHistoryIndex = %+v ok=%v err=%v, want block 6 hash %x", row, ok, err, blocks[5].Hash())
	}

	// Zero posting or directory rows were written during fast-forward.
	v3Prefix, _, dirPrefix, _ := rawdb.StateHistoryPostingKeyspaceBounds()
	v4Prefix, _ := rawdb.StateHistoryPostingV4KeyspaceBounds()
	for name, prefix := range map[string][]byte{"v3": v3Prefix, "v4": v4Prefix, "dir": dirPrefix} {
		it := diskdb.NewIterator(prefix, nil)
		has := it.Next()
		it.Release()
		if has {
			t.Fatalf("fast-forward unexpectedly wrote %s row", name)
		}
	}

	// Retained live window [7..10] remains 100% readable via direct changeset scan.
	reader := state.NewPersistentHistoryReader(bc.buffer, nil, 10)
	if err := reader.SetHotHistoryBlockRange(7, 10); err != nil {
		t.Fatal(err)
	}
	acctAt7, err := reader.AccountAt(testInsertAddr(1), 7)
	if err != nil || acctAt7 == nil {
		t.Fatalf("AccountAt(7) failed after expired fast-forward: acct=%v err=%v", acctAt7, err)
	}
	acctAt10, err := reader.AccountAt(testInsertAddr(1), 10)
	if err != nil || acctAt10 == nil {
		t.Fatalf("AccountAt(10) failed: acct=%v err=%v", acctAt10, err)
	}
	if acctAt7.Balance() <= acctAt10.Balance() {
		t.Fatalf("expected sender balance at block 7 (%d) > block 10 (%d)", acctAt7.Balance(), acctAt10.Balance())
	}

	// Normal ETL resumes cleanly over the live tail [7..10].
	etlRes, err := bc.AdvanceStateHistoryIndexStage(16)
	if err != nil {
		t.Fatalf("normal ETL after fast-forward: %v", err)
	}
	if !etlRes.Advanced || etlRes.Rebuilt == nil || etlRes.Rebuilt.BlocksScanned != 4 {
		t.Fatalf("normal ETL tail result = %+v, want 4 blocks [7..10]", etlRes)
	}
	row, ok, err = rawdb.ReadStageProgressRow(diskdb, rawdb.StageStateHistoryIndex)
	if err != nil || !ok || row.BlockNum != 10 {
		t.Fatalf("StageStateHistoryIndex after tail ETL = %+v ok=%v err=%v", row, ok, err)
	}
}

func TestAdvanceStateHistoryIndexStageExpiredOnlyRejectsSnapArchiveAndShortBlockWindow(t *testing.T) {
	for _, tc := range []struct {
		name     string
		mode     string
		histWin  uint64
		blockWin uint64
	}{
		{name: "snap", mode: params.HistoryModeSnap, histWin: 4},
		{name: "archive", mode: params.HistoryModeArchive, histWin: 4},
		{name: "block_window_shorter_than_history", mode: params.HistoryModeMinimal, histWin: 8, blockWin: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			diskdb := ethrawdb.NewMemoryDatabase()
			cfg := cloneMainnetChainConfig()
			cfg.HistoryEnabled = true
			cfg.HistoryMode = tc.mode
			cfg.HistoryPruneWindow = tc.histWin
			cfg.BlockPruneWindow = tc.blockWin
			genesis := &params.Genesis{
				Config: cfg,
				Accounts: []params.GenesisAccount{{
					Address: testInsertAddr(1),
					Balance: 99_000_000_000_000_000,
				}},
				DynamicProperties: map[string]int64{"next_maintenance_time": 1<<62 - 1},
			}
			_, parentHash, err := SetupGenesisBlock(diskdb, genesis)
			if err != nil {
				t.Fatal(err)
			}
			bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer bc.Close()

			var blocks []*types.Block
			for i := int64(1); i <= 10; i++ {
				blk := buildTransferBlock(t, i, i*3000, parentHash, testInsertAddr(1), 1_000_000)
				blocks = append(blocks, blk)
				parentHash = blk.Hash()
			}
			if err := bc.InsertSyncBlocksWithStageHook(blocks, nil); err != nil {
				t.Fatal(err)
			}
			dynProps := bc.cachedDynProps()
			dynProps.SetLatestSolidifiedBlockNum(10)
			bc.storeDynPropsCache(dynProps)
			if err := bc.buffer.FlushUpTo(10, diskdb); err != nil {
				t.Fatal(err)
			}

			res, err := bc.AdvanceStateHistoryIndexStageExpiredOnly(1)
			if err != nil || res.Advanced {
				t.Fatalf("mode %s unexpectedly fast-forwarded: res=%+v err=%v", tc.name, res, err)
			}
		})
	}
}

func TestEmptyPostingDirectoryDeleteRangeFastPath(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "pebble")
	pdb, err := rawdb.NewPebbleDB(dir, 16, 64)
	if err != nil {
		t.Fatal(err)
	}
	defer pdb.Close()
	db := ethrawdb.NewDatabase(pdb)

	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	cfg.HistoryMode = params.HistoryModeMinimal
	_, parentHash, err := SetupGenesisBlock(pdb, &params.Genesis{
		Config: cfg,
		Accounts: []params.GenesisAccount{{
			Address: testInsertAddr(1),
			Balance: 99_000_000_000_000_000,
		}},
		DynamicProperties: map[string]int64{"next_maintenance_time": 1<<62 - 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(pdb, state.NewDatabase(db), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()

	var blocks []*types.Block
	for i := int64(1); i <= 6; i++ {
		blk := buildTransferBlock(t, i, i*3000, parentHash, testInsertAddr(1), 1_000_000)
		blocks = append(blocks, blk)
		parentHash = blk.Hash()
	}
	if err := bc.InsertSyncBlocksWithStageHook(blocks, nil); err != nil {
		t.Fatal(err)
	}
	dynProps := bc.cachedDynProps()
	dynProps.SetLatestSolidifiedBlockNum(6)
	bc.storeDynPropsCache(dynProps)
	if err := bc.buffer.FlushUpTo(6, pdb); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(pdb, rawdb.StageStateHistoryIndex, 6, blocks[5].Hash()); err != nil {
		t.Fatal(err)
	}

	// Seed orphaned directory rows while both v3 and v4 postings are empty.
	_, _, dirPrefix, _ := rawdb.StateHistoryPostingKeyspaceBounds()
	for i := byte(0); i < 20; i++ {
		k := append(append([]byte(nil), dirPrefix...), 'k', i)
		if err := pdb.Put(k, nil); err != nil {
			t.Fatal(err)
		}
	}

	limits := rawdb.StateChangePostingPruneLimits{
		MaxScannedRows:  4,
		MaxScannedBytes: 1 << 20,
		MaxDeleteBytes:  1 << 20,
		MaxDuration:     time.Second,
	}
	admit := func() (func(), bool) { return func() {}, true }
	res, _, _, err := bc.PruneStateChangeDirectoryChunkWithAdmission(
		context.Background(), 4, 6, blocks[5].Hash(), common.Hash{}, nil, limits, admit,
	)
	if err != nil {
		t.Fatalf("PruneStateChangeDirectoryChunkWithAdmission: %v", err)
	}
	if !res.Complete || res.DirectoryRangeDeletes != 1 || res.RowsScanned != 0 || len(res.NextCursor) != 0 {
		t.Fatalf("expected O(1) empty-posting directory DeleteRange, got %+v", res)
	}

	// Verify all 20 directory keys were removed in one DeleteRange.
	it := pdb.NewIterator(dirPrefix, nil)
	hasRemaining := it.Next()
	it.Release()
	if hasRemaining {
		t.Fatal("directory keys remained after O(1) DeleteRange")
	}

	// Now seed both a directory row and a matching live v4 posting row;
	// fast path must NOT fire and the protected directory row must remain.
	livePayload := []byte{'z', 1}
	liveKey := append(append([]byte(nil), dirPrefix...), livePayload...)
	if err := pdb.Put(liveKey, nil); err != nil {
		t.Fatal(err)
	}
	v4Prefix, _ := rawdb.StateHistoryPostingV4KeyspaceBounds()
	v4Key := make([]byte, len(v4Prefix)+8+32+8)
	copy(v4Key, v4Prefix)
	liveHash := sha256.Sum256(livePayload)
	copy(v4Key[len(v4Prefix)+8:len(v4Prefix)+8+32], liveHash[:])
	if err := pdb.Put(v4Key, []byte{1, 1}); err != nil {
		t.Fatal(err)
	}
	res2, _, _, err := bc.PruneStateChangeDirectoryChunkWithAdmission(
		context.Background(), 4, 6, blocks[5].Hash(), common.Hash{}, nil, limits, admit,
	)
	if err != nil {
		t.Fatalf("PruneStateChangeDirectoryChunkWithAdmission with live v4: %v", err)
	}
	if res2.DirectoryRangeDeletes != 0 {
		t.Fatalf("empty-posting fast path fired while v4 posting was present: %+v", res2)
	}
	if ok, err := pdb.Has(liveKey); err != nil || !ok {
		t.Fatalf("live directory row check: ok=%v err=%v", ok, err)
	}
}

func TestExpiredFastForwardReadsAllHistoricalReadersAndRewindClampsSkipped(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	cfg.HistoryMode = params.HistoryModeMinimal
	cfg.HistoryPruneWindow = 4
	cfg.BlockPruneWindow = 4
	sender := testInsertAddr(1)
	genesis := &params.Genesis{
		Config: cfg,
		Accounts: []params.GenesisAccount{{
			Address: sender,
			Balance: 99_000_000_000_000_000,
		}},
		DynamicProperties: map[string]int64{"next_maintenance_time": 1<<62 - 1},
	}
	_, parentHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	bc.SetStateHistoryIndexETLOptions(etl.Options{TempDir: t.TempDir(), BufferLimit: 1 << 20, BatchSize: 16})

	// Insert blocks 1..10 one by one, recording independent canonical sender
	// balances directly from canonical state after each block (so assertions
	// never rely on comparing two potentially-defective history reads).
	var blocks []*types.Block
	wantSenderBalance := make(map[uint64]int64, 10)
	for i := int64(1); i <= 10; i++ {
		blk := buildTransferBlock(t, i, i*3000, parentHash, sender, 1_000_000)
		blocks = append(blocks, blk)
		parentHash = blk.Hash()
		if err := bc.InsertSyncBlocksWithStageHook([]*types.Block{blk}, nil); err != nil {
			t.Fatalf("InsertSyncBlocksWithStageHook(%d): %v", i, err)
		}
		st, err := bc.openCurrentState()
		if err != nil {
			t.Fatalf("openCurrentState block %d: %v", i, err)
		}
		acct := st.GetAccount(sender)
		if acct == nil {
			t.Fatalf("missing canonical sender account at block %d", i)
		}
		wantSenderBalance[uint64(i)] = acct.Balance()
	}
	if wantSenderBalance[2] == wantSenderBalance[3] || wantSenderBalance[7] == wantSenderBalance[8] || wantSenderBalance[8] == wantSenderBalance[9] {
		t.Fatalf("expected distinct balances across blocks for H1 regression: %+v", wantSenderBalance)
	}
	dynProps := bc.cachedDynProps()
	dynProps.SetLatestSolidifiedBlockNum(10)
	bc.storeDynPropsCache(dynProps)
	if err := bc.buffer.FlushUpTo(10, diskdb); err != nil {
		t.Fatalf("FlushUpTo(10): %v", err)
	}

	// Verify independent ground-truth balances BEFORE fast-forward (unindexed tail).
	readerBefore := state.NewPersistentHistoryReader(bc.buffer, nil, 10)
	for _, h := range []uint64{2, 7} {
		acct, err := readerBefore.AccountAt(sender, h)
		if err != nil || acct == nil || acct.Balance() != wantSenderBalance[h] {
			t.Fatalf("before fast-forward AccountAt(%d) = %v (err=%v), want %d", h, acct, err, wantSenderBalance[h])
		}
	}
	tr2, ok, err := rawdb.ReadStateTxRange(diskdb, 2)
	if err != nil || !ok {
		t.Fatalf("ReadStateTxRange(2): ok=%v err=%v", ok, err)
	}
	tr7, ok, err := rawdb.ReadStateTxRange(diskdb, 7)
	if err != nil || !ok {
		t.Fatalf("ReadStateTxRange(7): ok=%v err=%v", ok, err)
	}
	tr10, ok, err := rawdb.ReadStateTxRange(diskdb, 10)
	if err != nil || !ok {
		t.Fatalf("ReadStateTxRange(10): ok=%v err=%v", ok, err)
	}

	// Fast-forward StageStateHistoryIndex to 6 (with zero posting/directory rows
	// and retired owner spans) while changesets 1..6 are still unpruned.
	res, err := bc.AdvanceStateHistoryIndexStageExpiredOnly(1)
	if err != nil || !res.Advanced || res.ExpiredFastForwardBlocks != 6 {
		t.Fatalf("AdvanceStateHistoryIndexStageExpiredOnly: res=%+v err=%v", res, err)
	}
	skipped, hasSkipped, err := rawdb.ReadStateHistoryIndexSkippedThrough(diskdb)
	if err != nil || !hasSkipped || skipped != 6 {
		t.Fatalf("skippedThrough = (%d, %v, %v), want (6, true, nil)", skipped, hasSkipped, err)
	}

	// Find one KV change written in block 3 so we can verify KV & prefix readers too.
	var kvSample *rawdb.StateDomainChange
	if err := rawdb.IterateStateDomainChanges(diskdb, 3, func(ch *rawdb.StateDomainChange) (bool, error) {
		if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && len(ch.Key) > 0 {
			cp := *ch
			cp.Key = append([]byte(nil), ch.Key...)
			kvSample = &cp
			return false, nil
		}
		return true, nil
	}); err != nil || kvSample == nil {
		t.Fatalf("expected KV change in block 3: sample=%v err=%v", kvSample, err)
	}

	// 1. ReadFirstStateDomainChangeByKeyBlockRange & PersistentHistoryReader.AccountAt
	// for both skipped block 2 and retained unindexed block 7.
	firstAcct, err := rawdb.ReadFirstStateDomainChangeByKeyBlockRange(diskdb, 2, 10, tr2.EndTxNum, tr10.EndTxNum, rawdb.StateFlatDomainAccountLatest, sender, 0, kvdomains.KVDomain(0), nil)
	if err != nil || firstAcct == nil || firstAcct.BlockNum != 3 {
		t.Fatalf("ReadFirstStateDomainChangeByKeyBlockRange(2..10): got %+v err=%v, want block 3", firstAcct, err)
	}
	readerAfterFF := state.NewPersistentHistoryReader(bc.buffer, nil, 10)
	for _, h := range []uint64{2, 7} {
		acct, err := readerAfterFF.AccountAt(sender, h)
		if err != nil || acct == nil || acct.Balance() != wantSenderBalance[h] {
			t.Fatalf("after fast-forward AccountAt(%d) = %v (err=%v), want %d", h, acct, err, wantSenderBalance[h])
		}
	}

	// 1b. Now index retained suffix 7..10 via normal ETL while skippedThrough=6
	// remains set (H1 exact regression: unbounded tx-num readers still take direct
	// scan and must stop on block 8's Prev instead of overwriting with block 10).
	etlRes, err := bc.AdvanceStateHistoryIndexStage(16)
	if err != nil || !etlRes.Advanced {
		t.Fatalf("AdvanceStateHistoryIndexStage(7..10): res=%+v err=%v", etlRes, err)
	}
	readerAfterETL := state.NewPersistentHistoryReader(bc.buffer, nil, 10)
	for _, h := range []uint64{2, 7} {
		acct, err := readerAfterETL.AccountAt(sender, h)
		if err != nil || acct == nil || acct.Balance() != wantSenderBalance[h] {
			t.Fatalf("after retained ETL AccountAt(%d) = %v (err=%v), want %d", h, acct, err, wantSenderBalance[h])
		}
	}
	// Assert early termination invokes callback exactly once for both unbounded
	// key and prefix iterators across repeated multi-block mutations.
	earlyKeyCalls := 0
	var earlyKeyBlock uint64
	if err := rawdb.IterateStateDomainChangesByKey(diskdb, tr7.EndTxNum, tr10.EndTxNum, rawdb.StateFlatDomainAccountLatest, sender, 0, kvdomains.KVDomain(0), nil, func(ch *rawdb.StateDomainChange) (bool, error) {
		earlyKeyCalls++
		earlyKeyBlock = ch.BlockNum
		return false, nil
	}); err != nil {
		t.Fatalf("early-stop IterateStateDomainChangesByKey: %v", err)
	}
	if earlyKeyCalls != 1 || earlyKeyBlock != 8 {
		t.Fatalf("early-stop key iterator: calls=%d block=%d, want calls=1 block=8", earlyKeyCalls, earlyKeyBlock)
	}
	earlyPfxCalls := 0
	if err := rawdb.IterateStateDomainChangesByPrefix(diskdb, tr2.EndTxNum, tr10.EndTxNum, kvSample.Owner, kvSample.Generation, kvSample.Domain, kvSample.Key[:1], func(ch *rawdb.StateDomainChange) (bool, error) {
		earlyPfxCalls++
		return false, nil
	}); err != nil {
		t.Fatalf("early-stop IterateStateDomainChangesByPrefix: %v", err)
	}
	if earlyPfxCalls != 1 {
		t.Fatalf("early-stop prefix iterator: calls=%d, want 1", earlyPfxCalls)
	}

	// 2. ReadFirstStateKVChangesByKeysBlockRange for targetBlock=2..10.
	firstKV, err := rawdb.ReadFirstStateKVChangesByKeysBlockRange(diskdb, 2, 10, tr2.EndTxNum, tr10.EndTxNum, kvSample.Owner, kvSample.Generation, kvSample.Domain, [][]byte{kvSample.Key})
	if err != nil || firstKV[string(kvSample.Key)] == nil || firstKV[string(kvSample.Key)].BlockNum != 3 {
		t.Fatalf("ReadFirstStateKVChangesByKeysBlockRange(2..10): got %+v err=%v, want block 3", firstKV, err)
	}

	// 3. IterateStateDomainChangesByKeyBlockRange AND unbounded IterateStateDomainChangesByKey.
	var keyBoundedBlocks, keyUnboundedBlocks []uint64
	if err := rawdb.IterateStateDomainChangesByKeyBlockRange(diskdb, 2, 10, tr2.EndTxNum, tr10.EndTxNum, rawdb.StateFlatDomainAccountLatest, sender, 0, kvdomains.KVDomain(0), nil, func(ch *rawdb.StateDomainChange) (bool, error) {
		keyBoundedBlocks = append(keyBoundedBlocks, ch.BlockNum)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateStateDomainChangesByKeyBlockRange: %v", err)
	}
	if len(keyBoundedBlocks) == 0 || keyBoundedBlocks[0] != 3 {
		t.Fatalf("keyBoundedBlocks = %v, want first block 3", keyBoundedBlocks)
	}
	if err := rawdb.IterateStateDomainChangesByKey(diskdb, tr2.EndTxNum, tr10.EndTxNum, rawdb.StateFlatDomainAccountLatest, sender, 0, kvdomains.KVDomain(0), nil, func(ch *rawdb.StateDomainChange) (bool, error) {
		keyUnboundedBlocks = append(keyUnboundedBlocks, ch.BlockNum)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateStateDomainChangesByKey: %v", err)
	}
	if len(keyUnboundedBlocks) == 0 || keyUnboundedBlocks[0] != 3 {
		t.Fatalf("keyUnboundedBlocks = %v, want first block 3", keyUnboundedBlocks)
	}

	// 4. IterateStateDomainChangesByPrefixBlockRange AND unbounded IterateStateDomainChangesByPrefix.
	prefix := kvSample.Key[:1]
	var pfxBoundedFound, pfxUnboundedFound bool
	if err := rawdb.IterateStateDomainChangesByPrefixBlockRange(diskdb, 2, 10, tr2.EndTxNum, tr10.EndTxNum, kvSample.Owner, kvSample.Generation, kvSample.Domain, prefix, func(ch *rawdb.StateDomainChange) (bool, error) {
		if ch.BlockNum == 3 && string(ch.Key) == string(kvSample.Key) {
			pfxBoundedFound = true
		}
		return true, nil
	}); err != nil {
		t.Fatalf("IterateStateDomainChangesByPrefixBlockRange: %v", err)
	}
	if !pfxBoundedFound {
		t.Fatal("IterateStateDomainChangesByPrefixBlockRange missed block 3 KV change")
	}
	if err := rawdb.IterateStateDomainChangesByPrefix(diskdb, tr2.EndTxNum, tr10.EndTxNum, kvSample.Owner, kvSample.Generation, kvSample.Domain, prefix, func(ch *rawdb.StateDomainChange) (bool, error) {
		if ch.BlockNum == 3 && string(ch.Key) == string(kvSample.Key) {
			pfxUnboundedFound = true
		}
		return true, nil
	}); err != nil {
		t.Fatalf("IterateStateDomainChangesByPrefix: %v", err)
	}
	if !pfxUnboundedFound {
		t.Fatal("IterateStateDomainChangesByPrefix missed block 3 KV change")
	}

	// 5. Rewind StageStateHistoryIndex to block 3 clamps skippedThrough atomically,
	// and same-height rewind / startup ensure reconcile any oversized marker (L2).
	if err := bc.rewindStateHistoryIndexStageLocked(3, blocks[2].Hash()); err != nil {
		t.Fatalf("rewindStateHistoryIndexStageLocked(3): %v", err)
	}
	skipped, hasSkipped, err = rawdb.ReadStateHistoryIndexSkippedThrough(diskdb)
	if err != nil || !hasSkipped || skipped != 3 {
		t.Fatalf("skippedThrough after rewind to 3 = (%d, %v, %v), want (3, true, nil)", skipped, hasSkipped, err)
	}
	if err := rawdb.WriteStateHistoryIndexSkippedThrough(diskdb, 8); err != nil {
		t.Fatal(err)
	}
	if err := bc.rewindStateHistoryIndexStageLocked(3, blocks[2].Hash()); err != nil {
		t.Fatalf("same-height rewindStateHistoryIndexStageLocked(3): %v", err)
	}
	skipped, hasSkipped, err = rawdb.ReadStateHistoryIndexSkippedThrough(diskdb)
	if err != nil || !hasSkipped || skipped != 3 {
		t.Fatalf("same-height rewind failed to reconcile oversized skippedThrough: (%d, %v, %v)", skipped, hasSkipped, err)
	}
	if err := rawdb.WriteStateHistoryIndexSkippedThrough(diskdb, 9); err != nil {
		t.Fatal(err)
	}
	if err := bc.ensureStateHistoryIndexStageLocked(); err != nil {
		t.Fatalf("ensureStateHistoryIndexStageLocked: %v", err)
	}
	skipped, hasSkipped, err = rawdb.ReadStateHistoryIndexSkippedThrough(diskdb)
	if err != nil || !hasSkipped || skipped != 3 {
		t.Fatalf("ensureStateHistoryIndexStageLocked failed to reconcile oversized skippedThrough: (%d, %v, %v)", skipped, hasSkipped, err)
	}
	// ResetMutableState must remove stateHistoryIndexMetaPrefix as well.
	if err := rawdb.ResetMutableState(diskdb); err != nil {
		t.Fatalf("ResetMutableState: %v", err)
	}
	if _, hasSkipped, err := rawdb.ReadStateHistoryIndexSkippedThrough(diskdb); err != nil || hasSkipped {
		t.Fatalf("ResetMutableState left skippedThrough behind: has=%v err=%v", hasSkipped, err)
	}
}

func TestBatch5GenesisArchiveRejectedAfterBlock1Pruned(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	cfg.HistoryMode = params.HistoryModeBlocks
	cfg.HistoryPruneWindow = 100 // larger than headNum (6) to exercise H2 genesis retention-growth case
	sender := testInsertAddr(1)
	genesis := &params.Genesis{
		Config: cfg,
		Accounts: []params.GenesisAccount{{
			Address: sender,
			Balance: 99_000_000_000_000_000,
		}},
		DynamicProperties: map[string]int64{"next_maintenance_time": 1<<62 - 1},
	}
	_, parentHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	for i := int64(1); i <= 6; i++ {
		blk := buildTransferBlock(t, i, i*3000, parentHash, sender, 1_000_000)
		parentHash = blk.Hash()
		if err := bc.InsertSyncBlocksWithStageHook([]*types.Block{blk}, nil); err != nil {
			t.Fatalf("InsertSyncBlocksWithStageHook(%d): %v", i, err)
		}
	}
	if err := bc.buffer.FlushUpTo(6, diskdb); err != nil {
		t.Fatalf("FlushUpTo(6): %v", err)
	}
	backend := NewTronBackend(bc, nil)
	if err := backend.requireArchive(0, 6); err != nil {
		t.Fatalf("requireArchive(0, 6) before pruning block 1 = %v, want nil", err)
	}
	// Simulate blocks 1..3 pruned before operator increased retention window beyond head.
	for b := uint64(1); b <= 3; b++ {
		if err := rawdb.DeleteStateDomainChanges(diskdb, b); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.DeleteStateTxRange(diskdb, b); err != nil {
			t.Fatal(err)
		}
	}
	err = backend.requireArchive(0, 6)
	var prunedErr *ArchiveHistoryPrunedError
	if !errors.As(err, &prunedErr) {
		t.Fatalf("requireArchive(0, 6) after pruning blocks 1..3 = %v, want *ArchiveHistoryPrunedError", err)
	}
	if prunedErr.FirstAvailable != 4 {
		t.Fatalf("genesis pruned FirstAvailable (window=100) = %d, want 4 (L7)", prunedErr.FirstAvailable)
	}
	// L7-R3: Even when policy retention window (5) would suggest FirstAvailable=2
	// at head 6, genesis rejection must combine physical hot history (4) and report 4.
	cfg.HistoryPruneWindow = 5
	prunedErr = nil
	err = backend.requireArchive(0, 6)
	if !errors.As(err, &prunedErr) {
		t.Fatalf("requireArchive(0, 6) window=5 = %v, want *ArchiveHistoryPrunedError", err)
	}
	if prunedErr.FirstAvailable != 4 {
		t.Fatalf("genesis pruned FirstAvailable (window=5) = %d, want 4 (L7-R3)", prunedErr.FirstAvailable)
	}
}

func TestBatch5UnboundedReaderUsesIndexPastSkippedPrefixAndAfterPrune(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	cfg.HistoryMode = params.HistoryModeMinimal
	cfg.HistoryPruneWindow = 4
	cfg.BlockPruneWindow = 4
	sender := testInsertAddr(1)
	genesis := &params.Genesis{
		Config: cfg,
		Accounts: []params.GenesisAccount{{
			Address: sender,
			Balance: 99_000_000_000_000_000,
		}},
		DynamicProperties: map[string]int64{"next_maintenance_time": 1<<62 - 1},
	}
	_, parentHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	bc.SetStateHistoryIndexETLOptions(etl.Options{TempDir: t.TempDir(), BufferLimit: 1 << 20, BatchSize: 16})

	wantBal := make(map[uint64]int64, 10)
	for i := int64(1); i <= 10; i++ {
		blk := buildTransferBlock(t, i, i*3000, parentHash, sender, 1_000_000)
		parentHash = blk.Hash()
		if err := bc.InsertSyncBlocksWithStageHook([]*types.Block{blk}, nil); err != nil {
			t.Fatalf("InsertSyncBlocksWithStageHook(%d): %v", i, err)
		}
		st, err := bc.openCurrentState()
		if err != nil {
			t.Fatal(err)
		}
		wantBal[uint64(i)] = st.GetAccount(sender).Balance()
	}
	dynProps := bc.cachedDynProps()
	dynProps.SetLatestSolidifiedBlockNum(10)
	bc.storeDynPropsCache(dynProps)
	if err := bc.buffer.FlushUpTo(10, diskdb); err != nil {
		t.Fatal(err)
	}
	// Verify deterministic publication-time and nonempty-batch retirement
	// interruption checks (M7-R3 / L10):
	// 1. Interrupt retireStateHistoryOwnerSpansLocked IMMEDIATELY before committing
	//    a nonempty batch (call 1 = entry returns false; call 2 = pre-write returns true).
	spanPrefix, _ := rawdb.StateHistoryOwnerSpansBounds()
	spanKey1 := binary.BigEndian.AppendUint64(spanPrefix, 1)
	if err := diskdb.Put(spanKey1, []byte("derived-owner-span")); err != nil {
		t.Fatalf("put owner span key: %v", err)
	}
	retireCalls := 0
	retireErr := bc.retireStateHistoryOwnerSpansLocked(1, func() bool {
		retireCalls++
		return retireCalls >= 2
	})
	if !errors.Is(retireErr, rawdb.ErrStateHistoryIndexRebuildInterrupted) || retireCalls != 2 {
		t.Fatalf("pre-write nonempty retireStateHistoryOwnerSpansLocked: err=%v calls=%d, want ErrStateHistoryIndexRebuildInterrupted / 2 (L10)", retireErr, retireCalls)
	}
	if present, err := diskdb.Has(spanKey1); err != nil || !present {
		t.Fatalf("interrupted nonempty retirement deleted owner span before aborting: present=%v err=%v", present, err)
	}

	stageRow0, ok, err := rawdb.ReadStageProgressRow(diskdb, rawdb.StageStateHistoryIndex)
	if err != nil || !ok {
		t.Fatalf("ReadStageProgressRow(StateHistoryIndex): ok=%v err=%v", ok, err)
	}
	bc.chainmu.Lock()
	_, pubHistErr := bc.publishStateHistoryIndexStageLocked(stageRow0, 6, nil, func() bool { return true })
	bc.chainmu.Unlock()
	if !errors.Is(pubHistErr, rawdb.ErrStateHistoryIndexRebuildInterrupted) {
		t.Fatalf("interrupted publishStateHistoryIndexStageLocked err = %v, want ErrStateHistoryIndexRebuildInterrupted", pubHistErr)
	}
	txLookupRow0, ok, err := rawdb.ReadStageProgressRow(diskdb, rawdb.StageTxLookup)
	if err != nil || !ok {
		t.Fatalf("ReadStageProgressRow(TxLookup): ok=%v err=%v", ok, err)
	}
	bc.chainmu.Lock()
	_, pubTxErr := bc.publishTransactionLookupStageLocked(txLookupRow0, 6, nil, func() bool { return true })
	bc.chainmu.Unlock()
	if !errors.Is(pubTxErr, rawdb.ErrTransactionLookupRebuildInterrupted) {
		t.Fatalf("interrupted publishTransactionLookupStageLocked err = %v, want ErrTransactionLookupRebuildInterrupted", pubTxErr)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(diskdb, rawdb.StageStateHistoryIndex); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("interrupted publish advanced StageStateHistoryIndex: row=%+v ok=%v err=%v", row, ok, err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(diskdb, rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("interrupted publish advanced StageTxLookup: row=%+v ok=%v err=%v", row, ok, err)
	}
	if _, hasSkipped, err := rawdb.ReadStateHistoryIndexSkippedThrough(diskdb); err != nil || hasSkipped {
		t.Fatalf("interrupted publish wrote skippedThrough: has=%v err=%v", hasSkipped, err)
	}
	// Deterministic post-lock interruption for fast-forward (L10):
	// First check returns false and closes passedInitial; then poll stateHistoryIndexMu.TryLock()
	// until the goroutine holds stateHistoryIndexMu and is deterministically blocked on chainmu.Lock(),
	// then flip flag=true and release chainmu.
	var flag atomic.Bool
	var ffCalls atomic.Int32
	passedInitial := make(chan struct{})
	bc.chainmu.Lock()
	doneCh := make(chan error, 1)
	go func() {
		_, err := bc.AdvanceStateHistoryIndexStageExpiredOnlyInterruptible(1, func() bool {
			if ffCalls.Add(1) == 1 {
				close(passedInitial)
				return false
			}
			return flag.Load()
		})
		doneCh <- err
	}()
	<-passedInitial
	for bc.stateHistoryIndexMu.TryLock() {
		bc.stateHistoryIndexMu.Unlock()
		runtime.Gosched()
	}
	flag.Store(true)
	bc.chainmu.Unlock()
	if err := <-doneCh; !errors.Is(err, rawdb.ErrStateHistoryIndexRebuildInterrupted) {
		t.Fatalf("post-lock interrupted fast-forward err = %v, want ErrStateHistoryIndexRebuildInterrupted", err)
	}
	if gotCalls := ffCalls.Load(); gotCalls != 2 {
		t.Fatalf("expected exactly 2 interruption checks (initial + post-lock), got %d (L10)", gotCalls)
	}

	if res, err := bc.AdvanceStateHistoryIndexStageExpiredOnly(1); err != nil || !res.Advanced {
		t.Fatalf("AdvanceStateHistoryIndexStageExpiredOnly: res=%+v err=%v", res, err)
	}
	if res, err := bc.AdvanceStateHistoryIndexStage(16); err != nil || !res.Advanced {
		t.Fatalf("AdvanceStateHistoryIndexStage(7..10): res=%+v err=%v", res, err)
	}
	tr7, ok, err := rawdb.ReadStateTxRange(diskdb, 7)
	if err != nil || !ok {
		t.Fatalf("ReadStateTxRange(7): ok=%v err=%v", ok, err)
	}
	tr10, ok, err := rawdb.ReadStateTxRange(diskdb, 10)
	if err != nil || !ok {
		t.Fatalf("ReadStateTxRange(10): ok=%v err=%v", ok, err)
	}
	// Verify both block-bounded ReadStateAccountLatestAsOf(7, 10) and unbounded
	// ReadStateAccountLatestAsOfTxNum(tr7, tr10) work accurately both BEFORE
	// and AFTER physically pruning skipped blocks 1..6 (M9).
	for _, phase := range []string{"before_prune", "after_prune_skipped"} {
		if phase == "after_prune_skipped" {
			for b := uint64(1); b <= 6; b++ {
				if err := rawdb.DeleteStateDomainChanges(diskdb, b); err != nil {
					t.Fatal(err)
				}
				if err := rawdb.DeleteStateTxRange(diskdb, b); err != nil {
					t.Fatal(err)
				}
			}
		}
		rawBounded, ok, err := rawdb.ReadStateAccountLatestAsOf(diskdb, sender, 7, 10)
		if err != nil || !ok {
			t.Fatalf("%s ReadStateAccountLatestAsOf(7,10): ok=%v err=%v", phase, ok, err)
		}
		rawUnbounded, ok, err := rawdb.ReadStateAccountLatestAsOfTxNum(diskdb, sender, tr7.EndTxNum, tr10.EndTxNum)
		if err != nil || !ok {
			t.Fatalf("%s ReadStateAccountLatestAsOfTxNum(7,10): ok=%v err=%v", phase, ok, err)
		}
		if string(rawBounded) != string(rawUnbounded) {
			t.Fatalf("%s bounded vs unbounded mismatch", phase)
		}
		reader := state.NewPersistentHistoryReader(bc.buffer, nil, 10)
		acct7, err := reader.AccountAt(sender, 7)
		if err != nil || acct7 == nil || acct7.Balance() != wantBal[7] {
			t.Fatalf("%s AccountAt(7) = %v (err=%v), want %d", phase, acct7, err, wantBal[7])
		}
	}
}
