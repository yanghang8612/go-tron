package core

import (
	"errors"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/params"
)

func TestCatchupBatchMuHash_AsyncCommitPreservesAllBlockStateRoots(t *testing.T) {
	const numBlocks = 32
	const txPerBlock = 3
	genesis, makeBlocks := buildTransferChain(32, numBlocks, txPerBlock)

	// 1. Ground-truth synchronous single-Finalize chain.
	refDisk := ethrawdb.NewMemoryDatabase()
	defer refDisk.Close()
	_, genesisHash, err := SetupGenesisBlock(refDisk, genesis)
	if err != nil {
		t.Fatalf("setup ref genesis: %v", err)
	}
	blocks := makeBlocks(genesisHash)
	refBC, err := NewBlockChain(refDisk, state.NewDatabase(refDisk), params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("new ref blockchain: %v", err)
	}
	if err := refBC.InsertBlocks(blocks); err != nil {
		t.Fatalf("ref InsertBlocks: %v", err)
	}
	refRoots := make([]tcommon.Hash, len(blocks))
	for i, blk := range blocks {
		root, ok, err := rawdb.ReadBlockStateRootStrict(refBC.chaindb, blk.Hash())
		if err != nil || !ok || root == (tcommon.Hash{}) {
			t.Fatalf("ref block %d missing bsr- root: ok=%v err=%v", blk.Number(), ok, err)
		}
		refRoots[i] = root
	}
	if err := refBC.Close(); err != nil {
		t.Fatalf("ref Close: %v", err)
	}

	// 2. Async multi-block Montgomery batch finalization across depths 4 and 16.
	for _, depth := range []string{"4", "16"} {
		t.Run("depth_"+depth, func(t *testing.T) {
			t.Setenv("GTRON_ASYNC_COMMIT_DEPTH", depth)
			disk := ethrawdb.NewMemoryDatabase()
			defer disk.Close()
			if _, _, err := SetupGenesisBlock(disk, genesis); err != nil {
				t.Fatalf("setup async genesis: %v", err)
			}
			bc, err := NewBlockChain(disk, state.NewDatabase(disk), params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("new async blockchain: %v", err)
			}
			bc.SetAsyncCommit(true)
			defer bc.Close()

			// Add a tiny 2ms delay on block 1's fold so blocks 2.. queue behind it,
			// deterministically exercising runCommitBatch + FinalizeSnapshots even on
			// loaded CI runners.
			SetCommitFoldHookForTest(func(blockNum uint64) error {
				if blockNum == 1 {
					time.Sleep(2 * time.Millisecond)
				}
				return nil
			})
			defer SetCommitFoldHookForTest(nil)

			beforeBatches, beforeBlocks := domains.MuHashBatchFinalizeStats()
			session := bc.BeginSyncInsertSession()
			if err := session.Insert(blocks[:16]); err != nil {
				t.Fatalf("session Insert[0:16]: %v", err)
			}
			if err := session.Insert(blocks[16:]); err != nil {
				t.Fatalf("session Insert[16:]: %v", err)
			}
			if err := session.Finish(); err != nil {
				t.Fatalf("session Finish: %v", err)
			}
			bc.WaitForFlushSettled()
			afterBatches, afterBlocks := domains.MuHashBatchFinalizeStats()
			if afterBatches <= beforeBatches || afterBlocks < beforeBlocks+2 {
				t.Fatalf("expected Montgomery batch finalization to trigger: batches %d->%d blocks %d->%d",
					beforeBatches, afterBatches, beforeBlocks, afterBlocks)
			}

			// Every single per-block bsr-<hash> row MUST exist and match bit-for-bit.
			for i, blk := range blocks {
				gotRoot, ok, err := rawdb.ReadBlockStateRootStrict(bc.chaindb, blk.Hash())
				if err != nil || !ok {
					t.Fatalf("block %d bsr- row missing: ok=%v err=%v", blk.Number(), ok, err)
				}
				if gotRoot != refRoots[i] {
					t.Fatalf("block %d bsr- root mismatch: got %x want %x", blk.Number(), gotRoot, refRoots[i])
				}
			}

			if err := bc.buffer.Flush(bc.db); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			verifyRes, err := domains.VerifyMuHashCommitment(disk)
			if err != nil || !verifyRes.Match || verifyRes.ComputedRoot != refRoots[len(refRoots)-1] {
				t.Fatalf("VerifyMuHashCommitment failed: res=%+v err=%v", verifyRes, err)
			}
		})
	}

	// 3. Mid-batch fold error unwind: blocks before the failing block commit
	// cleanly with exact roots, failing block and queued suffix discard cleanly.
	t.Run("mid_batch_fold_error_unwind", func(t *testing.T) {
		t.Setenv("GTRON_ASYNC_COMMIT_DEPTH", "8")
		disk := ethrawdb.NewMemoryDatabase()
		defer disk.Close()
		if _, _, err := SetupGenesisBlock(disk, genesis); err != nil {
			t.Fatalf("setup genesis: %v", err)
		}
		bc, err := NewBlockChain(disk, state.NewDatabase(disk), params.MainnetChainConfig)
		if err != nil {
			t.Fatalf("new blockchain: %v", err)
		}
		bc.SetAsyncCommit(true)
		defer func() { _ = bc.Close() }()

		injected := errors.New("injected mid-batch fold error at block 5")
		SetCommitFoldHookForTest(func(blockNum uint64) error {
			if blockNum == 1 {
				time.Sleep(3 * time.Millisecond)
			}
			if blockNum == 5 {
				return injected
			}
			return nil
		})
		defer SetCommitFoldHookForTest(nil)

		err = bc.InsertBlocks(blocks[:8])
		if err == nil || !errors.Is(err, injected) {
			t.Fatalf("InsertBlocks err = %v, want %v", err, injected)
		}
		bc.WaitForCommitSettled()
		if got := bc.CurrentBlock().Number(); got != 4 {
			t.Fatalf("CurrentBlock after block 5 fold error = %d, want 4", got)
		}
		for i := 0; i < 4; i++ {
			gotRoot := rawdb.ReadBlockStateRoot(bc.chaindb, blocks[i].Hash())
			if gotRoot != refRoots[i] {
				t.Fatalf("committed prefix block %d root = %x, want %x", i+1, gotRoot, refRoots[i])
			}
		}
	})
}
