package core

import (
	"bytes"
	"sync"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

type rewindPrecheckHookDB struct {
	ethdb.Database
	once    sync.Once
	onWrite func()
}

type rewindPrecheckHookBatch struct {
	ethdb.Batch
	db             *rewindPrecheckHookDB
	deletesTxIndex bool
}

func (db *rewindPrecheckHookDB) NewBatch() ethdb.Batch {
	return &rewindPrecheckHookBatch{Batch: db.Database.NewBatch(), db: db}
}

func (db *rewindPrecheckHookDB) NewBatchWithSize(size int) ethdb.Batch {
	return &rewindPrecheckHookBatch{Batch: db.Database.NewBatchWithSize(size), db: db}
}

func (b *rewindPrecheckHookBatch) Delete(key []byte) error {
	if bytes.HasPrefix(key, rawdb.TransactionIndexPrefix()) {
		b.deletesTxIndex = true
	}
	return b.Batch.Delete(key)
}

func (b *rewindPrecheckHookBatch) Write() error {
	if b.deletesTxIndex && b.db.onWrite != nil {
		b.db.once.Do(b.db.onWrite)
	}
	return b.Batch.Write()
}

// Regression test for P1-C: rewindToLCALocked calls RewindAfter(lca) before
// deleteOrphanedBlockMetadataWithExcess deletes orphaned tx-* rows on disk.
// A concurrent signature prewarm launched in that window observes the stale
// orphaned tx-* row and captures the post-RewindAfter pruneGen. The extra
// BumpPruneGeneration after deleteOrphanedBlockMetadataWithExcess must
// invalidate that prewarm so a Fork-B re-inclusion is never falsely rejected.
func TestRewindToLCALockedBumpsPruneGenAfterOrphanMetadataDelete(t *testing.T) {
	prevMin := ParallelSigVerifyMinTxs
	ParallelSigVerifyMinTxs = 1
	defer func() { ParallelSigVerifyMinTxs = prevMin }()

	witnessKey, witnessAddr := keyAndAddr(t)
	senderKey, senderAddr := keyAndAddr(t)
	_, recipientAddr := keyAndAddr(t)
	genesis := fixedVerifyGenesis(witnessAddr, senderAddr)

	refChain := newVerifierChain(t, genesis)
	refBytes, refHash := genesisTaposRef(t, refChain)
	_ = refChain.Close()

	rawBlocks := produceSignedBlocks(t, genesis, witnessKey, 2, func(height uint64) []*types.Transaction {
		if height == 2 {
			return []*types.Transaction{
				buildTransferTxWithRef(t, senderAddr, recipientAddr, 1000, 0, refBytes, refHash, senderKey),
			}
		}
		return nil
	})
	blk1, err := types.UnmarshalBlock(rawBlocks[0])
	if err != nil {
		t.Fatal(err)
	}
	blk2, err := types.UnmarshalBlock(rawBlocks[1])
	if err != nil {
		t.Fatal(err)
	}
	if len(blk2.Transactions()) != 1 {
		t.Fatalf("expected 1 tx in blk2, got %d", len(blk2.Transactions()))
	}
	orphanTx := blk2.Transactions()[0]

	baseDB := ethrawdb.NewMemoryDatabase()
	if _, _, err := SetupGenesisBlock(baseDB, genesis); err != nil {
		t.Fatal(err)
	}
	hookDB := &rewindPrecheckHookDB{Database: baseDB}
	bc, err := NewBlockChain(hookDB, state.NewDatabase(hookDB), params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bc.Close() })
	bc.SetEngine(dpos.New(bc))
	if err := bc.InsertBlock(blk1); err != nil {
		t.Fatalf("InsertBlock(blk1): %v", err)
	}
	if err := bc.InsertBlock(blk2); err != nil {
		t.Fatalf("InsertBlock(blk2): %v", err)
	}
	bc.clearNonDeferredTxLookupFlushed(2)
	if got := bc.nonDeferredTxLookupMaxBlock.Load(); got != 0 {
		t.Fatalf("expected nonDeferredTxLookupMaxBlock == 0 after flush, got %d", got)
	}
	if got, ok, err := rawdb.ReadHotTransactionIndexStrict(baseDB, orphanTx.Hash().Bytes()); err != nil || !ok || got != 2 {
		t.Fatalf("expected durable tx-index row for block 2 before rewind, got block=%d ok=%v err=%v", got, ok, err)
	}

	// Build a Fork-B block at height 3 (> orphan block 2, so foundBlock < blockNum
	// genuinely triggers duplicate rejection if a stale precheck hit is trusted).
	forkB := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 3}},
		Transactions: []*corepb.Transaction{orphanTx.Proto()},
	})

	// Capture a signature prewarm INSIDE rewindToLCALocked after RewindAfter(1)
	// has already run, right before deleteOrphanedBlockMetadataWithExcess writes
	// the delete batch removing orphanTx's durable tx-* row.
	var (
		midRewindSlots []txDupPrecheckSlot
		midRewindGen   uint64
		hookRan        bool
	)
	hookDB.onWrite = func() {
		hookRan = true
		run := bc.StartSignaturePrewarm([]*types.Block{forkB})
		if run == nil {
			return
		}
		run.Wait()
		cursor := 0
		midRewindSlots, midRewindGen = run.txDupForBlock(forkB, &cursor)
	}

	bc.chainmu.Lock()
	_, rewindErr := bc.rewindToLCALocked(blk1, []*types.Block{blk2}, 0)
	bc.chainmu.Unlock()
	if rewindErr != nil {
		t.Fatalf("rewindToLCALocked: %v", rewindErr)
	}
	if !hookRan {
		t.Fatal("expected deleteOrphanedBlockMetadataWithExcess write hook to fire")
	}
	if len(midRewindSlots) != 1 || midRewindSlots[0].state.Load() != txDupPrecheckHit {
		t.Fatalf("expected mid-rewind prewarm to hit still-durable orphaned tx- row, got slots=%d state=%v",
			len(midRewindSlots), func() int32 {
				if len(midRewindSlots) == 0 {
					return 99
				}
				return midRewindSlots[0].state.Load()
			}())
	}
	if got, ok, err := rawdb.ReadHotTransactionIndexStrict(baseDB, orphanTx.Hash().Bytes()); err != nil || ok {
		t.Fatalf("expected orphaned tx- row to be deleted after rewind, got block=%d ok=%v err=%v", got, ok, err)
	}
	postGen := bc.pendingTxIndex.PruneGeneration()
	if postGen <= midRewindGen {
		t.Fatalf("post-rewind pruneGen %d must exceed mid-rewind pruneGen %d", postGen, midRewindGen)
	}
	// Control check: prove that trusting the stale mid-rewind slot without the
	// generation bump (by passing postGen) WOULD falsely reject block 3 as a dup.
	if ctrlDup, ctrlErr := bc.hasTransactionBeforeWithPrecheck(orphanTx.Hash(), 3, true, postGen, &midRewindSlots[0]); ctrlErr != nil || !ctrlDup {
		t.Fatalf("control check failed: expected stale hit trusted at postGen to report dup=true, got dup=%v err=%v", ctrlDup, ctrlErr)
	}
	// With the actual captured midRewindGen, the post-delete BumpPruneGeneration
	// forces a synchronous DB fallback and accurately reports dup=false.
	if dup, err := bc.hasTransactionBeforeWithPrecheck(orphanTx.Hash(), 3, true, midRewindGen, &midRewindSlots[0]); err != nil || dup {
		t.Fatalf("stale mid-rewind prewarm falsely marked re-included orphaned tx as duplicate: dup=%v err=%v", dup, err)
	}
}
