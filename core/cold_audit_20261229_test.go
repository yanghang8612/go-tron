package core

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/cockroachdb/pebble/vfs"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

// TestColdAudit20261229_ArchiveBatchHotHistoryAndPinnedSnapshot verifies [P0-01] & [P1-01]:
//  1. JSON-RPC BeginBatchContext (archiveStateFromBatch) wires HotHistory() from
//     ReadSnapshot so batch historical queries (GetBalanceAtContext, GetStorageAtBlockContext)
//     accurately reconstruct historical state across BOTH flushed ArchiveJournal (.sjrn)
//     extents AND unsolidified blockbuffer layers when zero cold snapshots exist yet.
//  2. ReadSnapshot implements pointread.PinnedKeyValueView (IsPinnedKeyValueView == true)
//     and Buffer implements pointread.KeyValueSnapshotter (NewKeyValueSnapshot).
func TestColdAudit20261229_ArchiveBatchHotHistoryAndPinnedSnapshot(t *testing.T) {
	witnesses := []tcommon.Address{
		testInsertAddr(10),
		testInsertAddr(11),
		testInsertAddr(12),
		testInsertAddr(13),
	}
	recipient := testInsertAddr(2)
	kv, fz, journal, _, cfg, sdb, mutatorContract := makeArchiveJournalTestFixture(t, witnesses)

	bc, err := NewBlockChainWithConfig(kv, sdb, cfg, BlockChainConfig{
		Ancient:        rawdb.NewFreezerReader(fz),
		ArchiveJournal: journal,
	})
	if err != nil {
		t.Fatalf("NewBlockChainWithConfig: %v", err)
	}
	defer bc.Close()
	bc.SetAsyncCommit(false)

	// [P1-01] Verify Buffer.NewKeyValueSnapshot & ReadSnapshot.IsPinnedKeyValueView.
	kvSnap, err := bc.buffer.NewKeyValueSnapshot()
	if err != nil {
		t.Fatalf("Buffer.NewKeyValueSnapshot: %v", err)
	}
	pinnedMarker, ok := kvSnap.(pointread.PinnedKeyValueView)
	if !ok || !pinnedMarker.IsPinnedKeyValueView() {
		_ = kvSnap.Close()
		t.Fatalf("ReadSnapshot must implement PinnedKeyValueView with IsPinnedKeyValueView() == true")
	}
	_ = kvSnap.Close()

	wantBal := make([]int64, 13)
	wantSlot := make([]uint64, 13)
	curBal := int64(5_000_000)
	var curSlot uint64
	wantBal[0] = curBal

	for num := uint64(1); num <= 12; num++ {
		parent := bc.CurrentBlock()
		w := witnesses[int(num-1)%len(witnesses)]
		amt := int64(num * 1000)
		trAny, _ := anypb.New(&contractpb.TransferContract{
			OwnerAddress: w.Bytes(),
			ToAddress:    recipient.Bytes(),
			Amount:       amt,
		})
		tx1 := makeRawContractTx(t, corepb.Transaction_Contract_TransferContract, trAny, int64(num*3000+60000))

		var calldata [32]byte
		curSlot = num * 111
		binary.BigEndian.PutUint64(calldata[24:], curSlot)
		trigAny, _ := anypb.New(&contractpb.TriggerSmartContract{
			OwnerAddress:    w.Bytes(),
			ContractAddress: mutatorContract.Bytes(),
			Data:            calldata[:],
		})
		tx2 := makeRawContractTx(t, corepb.Transaction_Contract_TriggerSmartContract, trigAny, int64(num*3000+60000))
		tx2.RawData.FeeLimit = 10_000_000

		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         int64(num),
					Timestamp:      int64(num * 3000),
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: w.Bytes(),
				},
			},
			Transactions: []*corepb.Transaction{tx1, tx2},
		})
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", num, err)
		}
		curBal += amt
		wantBal[num] = curBal
		wantSlot[num] = curSlot
	}

	// Flush solidified prefix into ArchiveJournal + chaindata while leaving the
	// unsolidified tail in blockbuffer!
	solid := uint64(bc.DynProps().LatestSolidifiedBlockNum())
	if solid < 4 || solid >= 12 {
		t.Fatalf("unexpected solidified watermark %d (want 4 <= solid < 12)", solid)
	}
	if err := bc.postFlush(int64(solid)); err != nil {
		t.Fatalf("postFlush(%d): %v", solid, err)
	}

	backend := NewTronBackend(bc, nil)
	batchCtx, releaseBatch := backend.BeginBatchContext(context.Background())
	defer releaseBatch()

	var slot0 tcommon.Hash
	for num := uint64(1); num <= 12; num++ {
		gotBal, err := backend.GetBalanceAtContext(batchCtx, recipient, num)
		if err != nil {
			t.Fatalf("batch GetBalanceAtContext(block=%d, solid=%d): %v", num, solid, err)
		}
		if gotBal != wantBal[num] {
			t.Fatalf("batch GetBalanceAtContext(block=%d) = %d, want %d", num, gotBal, wantBal[num])
		}
		gotWord, err := backend.GetStorageAtBlockContext(batchCtx, mutatorContract, slot0, num)
		if err != nil {
			t.Fatalf("batch GetStorageAtBlockContext(block=%d, solid=%d): %v", num, solid, err)
		}
		gotVal := binary.BigEndian.Uint64(gotWord[24:])
		if gotVal != wantSlot[num] {
			t.Fatalf("batch GetStorageAtBlockContext(block=%d) = %d, want %d", num, gotVal, wantSlot[num])
		}
	}
}

// TestColdAudit20261229_SyncSwitchForkSettlesExecutorAndInvalidatesBnhCache verifies [P0-04] & [BC-01]:
//  1. When bc.asyncCommit == false, a batch or InsertSession applying block #1
//     (LCA) followed immediately by a heavier competing fork #2B -> #3B settles
//     executor.Close() BEFORE switchFork so LCA block #1's buffered latestWriter
//     mutations are preserved on the winning fork.
//  2. Orphaned bnh-<num> deletions invalidate baseReadCache so ReadBlockHashKV
//     never serves deleted orphan block hashes.
func TestColdAudit20261229_SyncSwitchForkSettlesExecutorAndInvalidatesBnhCache(t *testing.T) {
	witnesses := []tcommon.Address{
		testInsertAddr(10),
		testInsertAddr(11),
		testInsertAddr(12),
		testInsertAddr(13),
	}
	recipient := testInsertAddr(2)
	kv, fz, journal, _, cfg, sdb, _ := makeArchiveJournalTestFixture(t, witnesses)

	bc, err := NewBlockChainWithConfig(kv, sdb, cfg, BlockChainConfig{
		Ancient:        rawdb.NewFreezerReader(fz),
		ArchiveJournal: journal,
	})
	if err != nil {
		t.Fatalf("NewBlockChainWithConfig: %v", err)
	}
	defer bc.Close()
	bc.SetAsyncCommit(false) // Synchronous mode ([P0-04] trigger)

	genesis := bc.CurrentBlock()
	makeTransferBlk := func(num uint64, ts int64, parent tcommon.Hash, w tcommon.Address, amt int64) *types.Block {
		var txs []*corepb.Transaction
		if amt > 0 {
			trAny, _ := anypb.New(&contractpb.TransferContract{
				OwnerAddress: w.Bytes(),
				ToAddress:    recipient.Bytes(),
				Amount:       amt,
			})
			txs = append(txs, makeRawContractTx(t, corepb.Transaction_Contract_TransferContract, trAny, ts+60000))
		}
		return types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         int64(num),
					Timestamp:      ts,
					ParentHash:     parent.Bytes(),
					WitnessAddress: w.Bytes(),
				},
			},
			Transactions: txs,
		})
	}

	// Enable durable baseReadCache so BC-01 base-cache invalidation is genuinely exercised!
	bc.buffer.SetBaseReadCacheSize(8 << 20)

	// Block #1 (common LCA): adds +11_111 to recipient (5_000_000 -> 5_011_111).
	blk1 := makeTransferBlk(1, 3000, genesis.Hash(), witnesses[0], 11_111)
	// Branch A: #1 -> #2A (+2_000).
	blk2A := makeTransferBlk(2, 6000, blk1.Hash(), witnesses[1], 2_000)
	// Branch B (heavier): #1 -> #2B (+3_000) -> #3B (+4_000).
	blk2B := makeTransferBlk(2, 6001, blk1.Hash(), witnesses[2], 3_000)
	blk3B := makeTransferBlk(3, 9000, blk2B.Hash(), witnesses[3], 4_000)

	// Prime durable baseReadCache with a pre-existing base-only orphan bnh-2 row
	// (two-hit admission with empty overlay), proving deleteOrphanedBlockMetadata /
	// cleanupOrphanedMetadataAboveHead invalidates resident baseReadCache entries!
	staleHash := blk2A.Hash()
	if err := bc.db.Put(rawdb.BlockNumberHashStorageKey(2), staleHash[:]); err != nil {
		t.Fatalf("seed base bnh-2: %v", err)
	}
	for hit := 0; hit < 3; hit++ {
		if h2, ok := rawdb.ReadBlockHashKV(bc.buffer, 2); !ok || h2 != staleHash {
			t.Fatalf("prime baseReadCache hit %d = (%x, %v), want %x", hit, h2, ok, staleHash)
		}
	}
	// Delete directly via deleteOrphanedBlockMetadataWithExcess before Branch B applies!
	if err := bc.deleteOrphanedBlockMetadata([]orphanedBlockMetadata{{block: blk2A}}); err != nil {
		t.Fatalf("deleteOrphanedBlockMetadata: %v", err)
	}
	if h2, ok := rawdb.ReadBlockHashKV(bc.buffer, 2); ok {
		t.Fatalf("stale baseReadCache bnh-2 survived direct bc.db orphan delete: got %x", h2)
	}

	// Apply [blk1, blk2A, blk2B, blk3B] inside a single synchronous InsertSession!
	sess := bc.BeginInsertSession()
	if err := sess.Insert([]*types.Block{blk1, blk2A}); err != nil {
		_ = sess.Finish()
		t.Fatalf("sess.Insert(branch A): %v", err)
	}
	// Now feed Branch B into the SAME open sync InsertSession (blk1's state is still in executor.commit.latestWriter!).
	if err := sess.Insert([]*types.Block{blk2B, blk3B}); err != nil {
		_ = sess.Finish()
		t.Fatalf("sess.Insert(branch B): %v", err)
	}
	if err := sess.Finish(); err != nil {
		t.Fatalf("sess.Finish: %v", err)
	}

	// Recipient balance MUST include LCA blk1 (+11_111) + blk2B (+3_000) + blk3B (+4_000)!
	backend := NewTronBackend(bc, nil)
	gotBal, err := backend.GetBalanceAtContext(context.Background(), recipient, 3)
	wantBal := int64(5_000_000 + 11_111 + 3_000 + 4_000)
	if err != nil || gotBal != wantBal {
		t.Fatalf("post-fork recipient balance = (%d, %v), want %d (LCA latestWriter lost?)", gotBal, err, wantBal)
	}
	// Verify bnh-2 now resolves strictly to blk2B.Hash() (never stale blk2A.Hash()).
	if h2, ok := rawdb.ReadBlockHashKV(bc.buffer, 2); !ok || h2 != blk2B.Hash() {
		t.Fatalf("post-reorg ReadBlockHashKV(2) = (%x, %v), want %x", h2, ok, blk2B.Hash())
	}
}

// TestColdAudit20261229_FreezerDisabledSyncSessionWritesHotTxIndex verifies
// [P1-07], [P2-06], [Codex-P1-1], and [Codex-P1-2]:
//  1. Exact CLI --freezer.disable construction (NewFallbackAncientReader(NoopAncient{}, snapMgr)
//     + DisableUnfrozenTxIndex: true) keeps UnfrozenTxIndex == nil, writes BOTH
//     tx.Hash() and CanonicalJavaTransactionHash(tx) inline during BeginSyncInsertSession,
//     and resolves canonical Java hash lookups cleanly.
//  2. Orphan/reorg cleanup deletes BOTH tx.Hash() and CanonicalJavaTransactionHash(tx)
//     so re-including the transaction on the winning branch is never falsely rejected
//     as ErrDuplicateTransaction.
func TestColdAudit20261229_FreezerDisabledSyncSessionWritesHotTxIndex(t *testing.T) {
	witnesses := []tcommon.Address{testInsertAddr(10), testInsertAddr(11)}
	recipient := testInsertAddr(2)
	kv, _, journal, _, cfg, sdb, _ := makeArchiveJournalTestFixture(t, witnesses)

	snapMgr, err := snapshots.OpenManager(t.TempDir())
	if err != nil {
		t.Fatalf("snapshots.OpenManager: %v", err)
	}
	defer snapMgr.Close()
	compositeAncient := rawdb.NewFallbackAncientReader(rawdb.NoopAncient{}, snapMgr)

	// Open with exact cmd/gtron --freezer.disable composite reader + DisableUnfrozenTxIndex.
	bc, err := NewBlockChainWithConfig(kv, sdb, cfg, BlockChainConfig{
		Ancient:                compositeAncient,
		DisableUnfrozenTxIndex: true,
		ArchiveJournal:         journal,
	})
	if err != nil {
		t.Fatalf("NewBlockChainWithConfig(--freezer.disable): %v", err)
	}
	defer bc.Close()
	if bc.UnfrozenTxIndex() != nil {
		t.Fatal("expected nil UnfrozenTxIndex when DisableUnfrozenTxIndex is true with composite fallback reader")
	}

	genesisHash := bc.CurrentBlock().Hash()
	aliasTx := makeNonCanonicalTransferTx(t, witnesses[0], recipient, 1234, 3_600_000)
	blk1A := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      3000,
				ParentHash:     genesisHash.Bytes(),
				WitnessAddress: witnesses[0].Bytes(),
			},
		},
		Transactions: []*corepb.Transaction{aliasTx.Proto()},
	})

	sess := bc.BeginSyncInsertSession()
	if err := sess.Insert([]*types.Block{blk1A}); err != nil {
		_ = sess.Finish()
		t.Fatalf("BeginSyncInsertSession.Insert: %v", err)
	}
	if err := sess.Finish(); err != nil {
		t.Fatalf("BeginSyncInsertSession.Finish: %v", err)
	}
	bc.WaitForFlushSettled()

	canonHash := types.CanonicalJavaTransactionHash(aliasTx)
	for _, h := range []tcommon.Hash{aliasTx.Hash(), canonHash} {
		num, ok, err := rawdb.ReadHotTransactionIndexStrict(kv, h[:])
		if err != nil || !ok || num != 1 {
			t.Fatalf("hot tx-<hash> missing under --freezer.disable for %x: num=%d ok=%v err=%v", h, num, ok, err)
		}
	}
	stageRow, okStage, err := rawdb.ReadStageProgressRow(bc.BufferedDB(), rawdb.StageTxLookup)
	if err != nil || !okStage || stageRow.BlockNum != 1 {
		t.Fatalf("StageTxLookup under --freezer.disable = (%+v, %v, %v), want block 1", stageRow, okStage, err)
	}

	// Reorg Branch A (#1A containing aliasTx) out in favor of empty #1B -> #2B,
	// then re-include aliasTx in #3B! Stale canonical-Java alias would falsely
	// reject #3B with ErrDuplicateTransaction if orphan cleanup missed canonHash!
	blk1B := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      3001,
				ParentHash:     genesisHash.Bytes(),
				WitnessAddress: witnesses[1].Bytes(),
			},
		},
	})
	blk2B := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         2,
				Timestamp:      6000,
				ParentHash:     blk1B.Hash().Bytes(),
				WitnessAddress: witnesses[0].Bytes(),
			},
		},
	})
	if err := bc.InsertBlock(blk1B); err != nil {
		t.Fatalf("InsertBlock(blk1B): %v", err)
	}
	if err := bc.InsertBlock(blk2B); err != nil {
		t.Fatalf("InsertBlock(blk2B reorg): %v", err)
	}
	for _, h := range []tcommon.Hash{aliasTx.Hash(), canonHash} {
		if num, ok, err := rawdb.ReadHotTransactionIndexStrict(kv, h[:]); err != nil || ok {
			t.Fatalf("orphaned tx-<hash> %x survived reorg at block %d (err=%v)", h, num, err)
		}
	}
	blk3B := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         3,
				Timestamp:      9000,
				ParentHash:     blk2B.Hash().Bytes(),
				WitnessAddress: witnesses[1].Bytes(),
			},
		},
		Transactions: []*corepb.Transaction{aliasTx.Proto()},
	})
	if err := bc.InsertBlock(blk3B); err != nil {
		t.Fatalf("re-including aliasTx after reorg failed (stale Java alias?): %v", err)
	}
	backend := NewTronBackend(bc, nil)
	gotTx, err := backend.GetTransactionByID(canonHash)
	if err != nil || gotTx == nil {
		t.Fatalf("GetTransactionByID(canonHash) after re-inclusion: tx=%v err=%v", gotTx, err)
	}
	_ = vfs.Default
}
