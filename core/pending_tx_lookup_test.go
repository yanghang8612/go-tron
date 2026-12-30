package core

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm/tracers"
	"google.golang.org/protobuf/types/known/anypb"
)

func newSyncedTailTestChain(t *testing.T, historyEnabled bool) (*BlockChain, *TronBackend, ethdb.Database, tcommon.Hash, tcommon.Address) {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = historyEnabled
	owner := testInsertAddr(1)
	contractAddr := testInsertAddr(0x88)
	genesis := &params.Genesis{
		Config: cfg,
		Accounts: []params.GenesisAccount{{
			Address: owner,
			Balance: 99_000_000_000_000_000,
		}},
		Witnesses: []params.GenesisWitness{
			{Address: owner, VoteCount: 1, URL: "sr1"},
			{Address: testInsertAddr(20), VoteCount: 1, URL: "sr2"},
			{Address: testInsertAddr(21), VoteCount: 1, URL: "sr3"},
		},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts": 1,
			"next_maintenance_time":       1<<62 - 1,
		},
	}
	_, genesisHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		t.Fatal(err)
	}
	root := rawdb.ReadGenesisStateRoot(diskdb)
	statedb, err := state.New(root, sdb)
	if err != nil {
		t.Fatalf("open genesis state: %v", err)
	}
	statedb.CreateAccount(contractAddr, corepb.AccountType_Contract)
	statedb.SetContract(contractAddr, &contractpb.SmartContract{
		OriginAddress:   owner.Bytes(),
		ContractAddress: contractAddr.Bytes(),
	})
	statedb.SetCode(contractAddr, []byte{0x00}) // STOP
	newRoot, err := commitGenesisFixture(t, diskdb, statedb)
	if err != nil {
		t.Fatalf("commit seeded contract: %v", err)
	}
	rawdb.WriteGenesisStateRoot(diskdb, newRoot)
	if err := rawdb.WriteBlockStateRoot(diskdb, genesisHash, newRoot); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, sdb, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bc.Close() })
	return bc, NewTronBackend(bc, nil), diskdb, genesisHash, contractAddr
}

func makeSyncedTailTransferAndTriggerBlock(t *testing.T, num, timestamp int64, parentHash tcommon.Hash, to, contractAddr tcommon.Address, amount int64) (*types.Block, tcommon.Hash, tcommon.Hash) {
	t.Helper()
	transfer, err := anypb.New(&contractpb.TransferContract{
		OwnerAddress: testInsertAddr(1).Bytes(),
		ToAddress:    to.Bytes(),
		Amount:       amount,
	})
	if err != nil {
		t.Fatalf("wrap transfer contract: %v", err)
	}
	trigger, err := anypb.New(&contractpb.TriggerSmartContract{
		OwnerAddress:    testInsertAddr(1).Bytes(),
		ContractAddress: contractAddr.Bytes(),
	})
	if err != nil {
		t.Fatalf("wrap trigger contract: %v", err)
	}
	txTransfer := &corepb.Transaction{RawData: &corepb.TransactionRaw{
		Expiration: timestamp + 60_000,
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TransferContract,
			Parameter: transfer,
		}},
	}}
	txTrigger := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Expiration: timestamp + 60_000,
			FeeLimit:   10_000_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TriggerSmartContract,
				Parameter: trigger,
			}},
		},
		Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
	}
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
			Number:         num,
			Timestamp:      timestamp,
			ParentHash:     parentHash[:],
			WitnessAddress: testInsertAddr(1).Bytes(),
		}},
		Transactions: []*corepb.Transaction{txTransfer, txTrigger},
	})
	return block, block.Transactions()[0].Hash(), block.Transactions()[1].Hash()
}

func TestPendingTxIndexLookupAndPruneGeneration(t *testing.T) {
	var nilIdx *pendingTxIndex
	if num, ok := nilIdx.Lookup(tcommon.Hash{0x01}); ok || num != 0 {
		t.Fatalf("nil Lookup = (%d, %v), want (0, false)", num, ok)
	}

	var idx pendingTxIndex
	tx1 := testTransferTransactionForBackend(t, testInsertAddr(1), testInsertAddr(2))
	tx2 := testTransferTransactionForBackend(t, testInsertAddr(1), testInsertAddr(3))

	gen0 := idx.PruneGeneration()
	idx.AddBlock(10, []*types.Transaction{tx1})
	idx.AddBlock(11, []*types.Transaction{tx2})

	if num, ok := idx.Lookup(tx1.Hash()); !ok || num != 10 {
		t.Fatalf("Lookup(tx1) = (%d, %v), want (10, true)", num, ok)
	}
	if num, ok := idx.Lookup(tx2.Hash()); !ok || num != 11 {
		t.Fatalf("Lookup(tx2) = (%d, %v), want (11, true)", num, ok)
	}
	if num, ok := idx.Lookup(tcommon.Hash{0xff}); ok || num != 0 {
		t.Fatalf("Lookup(missing) = (%d, %v), want (0, false)", num, ok)
	}

	idx.PruneUpTo(10)
	gen1 := idx.PruneGeneration()
	if gen1 <= gen0 {
		t.Fatalf("PruneUpTo did not advance pruneGen: before=%d after=%d", gen0, gen1)
	}
	if _, ok := idx.Lookup(tx1.Hash()); ok {
		t.Fatal("tx1 still visible after PruneUpTo(10)")
	}
	if num, ok := idx.Lookup(tx2.Hash()); !ok || num != 11 {
		t.Fatalf("tx2 after PruneUpTo(10) = (%d, %v), want (11, true)", num, ok)
	}

	idx.RemoveBlock(11)
	gen2 := idx.PruneGeneration()
	if gen2 <= gen1 {
		t.Fatalf("RemoveBlock did not advance pruneGen: before=%d after=%d", gen1, gen2)
	}
	if _, ok := idx.Lookup(tx2.Hash()); ok {
		t.Fatal("tx2 still visible after RemoveBlock(11)")
	}
}

func TestSyncedTailTxLookupVisibilityAllSevenAPIs(t *testing.T) {
	bc, backend, _, genesisHash, contractAddr := newSyncedTailTestChain(t, true)
	block, transferHash, triggerHash := makeSyncedTailTransferAndTriggerBlock(t, 1, 3000, genesisHash, testInsertAddr(2), contractAddr, 5_000_000)

	if err := bc.InsertSyncBlocksWithStageHook([]*types.Block{block}, nil); err != nil {
		t.Fatalf("InsertSyncBlocksWithStageHook: %v", err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("durable StageTxLookup = (%+v, %v, %v), want BlockNum=0", row, ok, err)
	}

	callTracer := "callTracer"
	assertAllSeven := func(stage string) {
		t.Helper()
		for wantIdx, txHash := range []tcommon.Hash{transferHash, triggerHash} {
			// 1. GetTransactionByID
			txByID, err := backend.GetTransactionByID(txHash)
			if err != nil || txByID == nil {
				t.Fatalf("%s[%d]: GetTransactionByID = (%v, %v)", stage, wantIdx, txByID != nil, err)
			}
			// 2. GetTransactionBlockNumByID (also drives solidity/PBFT bound check)
			blockNum, ok, err := backend.GetTransactionBlockNumByID(txHash)
			if err != nil || !ok || blockNum != 1 {
				t.Fatalf("%s[%d]: GetTransactionBlockNumByID = (%d, %v, %v), want (1, true, nil)", stage, wantIdx, blockNum, ok, err)
			}
			// 3. GetTransactionInfoByID
			infoByID, err := backend.GetTransactionInfoByID(txHash)
			if err != nil || infoByID == nil || infoByID.BlockNumber != 1 || !bytes.Equal(infoByID.Id, txHash[:]) {
				t.Fatalf("%s[%d]: GetTransactionInfoByID = (%+v, %v), want block=1 id=%x", stage, wantIdx, infoByID, err, txHash)
			}
			// 4. GetTransactionByHash
			rpcTx, rpcBlock, rpcIdx, err := backend.GetTransactionByHash(txHash)
			if err != nil || rpcTx == nil || rpcBlock == nil || rpcBlock.Number() != 1 || rpcIdx != wantIdx {
				t.Fatalf("%s[%d]: GetTransactionByHash = (tx:%v block:%v idx:%d err:%v)", stage, wantIdx, rpcTx != nil, rpcBlock != nil, rpcIdx, err)
			}
			// 5. GetTransactionInfo
			rpcInfo, err := backend.GetTransactionInfo(txHash)
			if err != nil || rpcInfo == nil || rpcInfo.BlockNumber != 1 || !bytes.Equal(rpcInfo.Id, txHash[:]) {
				t.Fatalf("%s[%d]: GetTransactionInfo = (%+v, %v), want block=1 id=%x", stage, wantIdx, rpcInfo, err, txHash)
			}
			// 6. GetTransactionReceiptData
			rInfo, rTx, rBlock, rIdx, rBlockInfos, err := backend.GetTransactionReceiptData(txHash)
			if err != nil || rInfo == nil || rTx == nil || rBlock == nil || rBlock.Number() != 1 || rIdx != wantIdx || len(rBlockInfos) != 2 || !bytes.Equal(rInfo.Id, txHash[:]) {
				t.Fatalf("%s[%d]: GetTransactionReceiptData = (info:%v tx:%v block:%v idx:%d len:%d err:%v)",
					stage, wantIdx, rInfo != nil, rTx != nil, rBlock != nil, rIdx, len(rBlockInfos), err)
			}
		}
		// 7. TraceTransactionContext (smart-contract trigger at tx index 1)
		traceRes, err := backend.TraceTransactionContext(context.Background(), triggerHash, &tracers.TraceConfig{Tracer: &callTracer})
		if err != nil {
			t.Fatalf("%s: TraceTransactionContext = %v", stage, err)
		}
		frame, ok := traceRes.(*tracers.CallFrame)
		if !ok || frame == nil || frame.Type != "CALL" || frame.Error != "" {
			t.Fatalf("%s: TraceTransactionContext frame = %#v, want successful CALL", stage, traceRes)
		}
	}

	assertAllSeven("pending synced tail")

	// Solidity/PBFT bound gating uses GetTransactionBlockNumByID against the bound:
	// while solidified/PBFT bound is 0, block 1 is strictly above the bound.
	blockNum, ok, err := backend.GetTransactionBlockNumByID(triggerHash)
	if err != nil || !ok {
		t.Fatalf("GetTransactionBlockNumByID: (%d, %v, %v)", blockNum, ok, err)
	}
	if solidBound := uint64(bc.DynProps().LatestSolidifiedBlockNum()); blockNum <= solidBound {
		t.Fatalf("unsolidified tx blockNum=%d <= solidBound=%d, want > solidBound", blockNum, solidBound)
	}
}

func TestSyncedTailTxLookupRejectsReorgOrphanAndAboveHead(t *testing.T) {
	bc, backend, _, genesisHash, contractAddr := newSyncedTailTestChain(t, true)
	canonBlock, canonHash, _ := makeSyncedTailTransferAndTriggerBlock(t, 1, 3000, genesisHash, testInsertAddr(2), contractAddr, 5_000_000)
	if err := bc.InsertSyncBlocksWithStageHook([]*types.Block{canonBlock}, nil); err != nil {
		t.Fatalf("InsertSyncBlocksWithStageHook: %v", err)
	}

	// Build two non-canonical transactions:
	// 1. orphanTx: stale pendingTxIndex entry pointing to replaced block 1
	// 2. futureTx: pendingTxIndex entry pointing to block 5 > head (1)
	orphanBlock, orphanHash, _ := makeSyncedTailTransferAndTriggerBlock(t, 1, 6000, genesisHash, testInsertAddr(3), contractAddr, 9_000_000)
	futureBlock, futureHash, _ := makeSyncedTailTransferAndTriggerBlock(t, 5, 15000, genesisHash, testInsertAddr(4), contractAddr, 1_000_000)
	if orphanHash == canonHash {
		t.Fatal("expected distinct orphan hash")
	}

	// Inject stale/replaced and above-head entries directly into pendingTxIndex
	// (simulating a race window before RewindAfter or before async head publication).
	bc.pendingTxIndex.AddBlock(1, orphanBlock.Transactions())
	bc.pendingTxIndex.AddBlock(5, futureBlock.Transactions())

	callTracer := "callTracer"
	for name, badHash := range map[string]tcommon.Hash{
		"replaced_block_orphan":  orphanHash,
		"above_head_uncommitted": futureHash,
	} {
		t.Run(name, func(t *testing.T) {
			if tx, err := backend.GetTransactionByID(badHash); err == nil || tx != nil {
				t.Fatalf("GetTransactionByID served non-canonical tx: tx=%v err=%v", tx != nil, err)
			}
			if num, ok, err := backend.GetTransactionBlockNumByID(badHash); err != nil || ok || num != 0 {
				t.Fatalf("GetTransactionBlockNumByID = (%d, %v, %v), want (0, false, nil)", num, ok, err)
			}
			if info, err := backend.GetTransactionInfoByID(badHash); err == nil || info != nil {
				t.Fatalf("GetTransactionInfoByID served non-canonical receipt: info=%v err=%v", info != nil, err)
			}
			if tx, blk, idx, err := backend.GetTransactionByHash(badHash); err != nil || tx != nil || blk != nil || idx != 0 {
				t.Fatalf("GetTransactionByHash = (tx:%v blk:%v idx:%d err:%v), want nil", tx != nil, blk != nil, idx, err)
			}
			if info, err := backend.GetTransactionInfo(badHash); err != nil || info != nil {
				t.Fatalf("GetTransactionInfo = (%v, %v), want (nil, nil)", info != nil, err)
			}
			if info, tx, blk, idx, infos, err := backend.GetTransactionReceiptData(badHash); err != nil || info != nil || tx != nil || blk != nil || idx != 0 || infos != nil {
				t.Fatalf("GetTransactionReceiptData = (info:%v tx:%v blk:%v idx:%d len:%d err:%v), want nil",
					info != nil, tx != nil, blk != nil, idx, len(infos), err)
			}
			if res, err := backend.TraceTransactionContext(context.Background(), badHash, &tracers.TraceConfig{Tracer: &callTracer}); err == nil || res != nil || !strings.Contains(err.Error(), "not found") {
				t.Fatalf("TraceTransactionContext = (%#v, %v), want not found error", res, err)
			}
		})
	}
}

func TestSyncedTailTxLookupPruneHandoverRetry(t *testing.T) {
	callTracer := "callTracer"

	type apiCase struct {
		name string
		call func(t *testing.T, b *TronBackend, h tcommon.Hash)
	}
	cases := []apiCase{
		{
			name: "GetTransactionByID",
			call: func(t *testing.T, b *TronBackend, h tcommon.Hash) {
				tx, err := b.GetTransactionByID(h)
				if err != nil || tx == nil {
					t.Fatalf("GetTransactionByID = (%v, %v)", tx != nil, err)
				}
			},
		},
		{
			name: "GetTransactionBlockNumByID",
			call: func(t *testing.T, b *TronBackend, h tcommon.Hash) {
				num, ok, err := b.GetTransactionBlockNumByID(h)
				if err != nil || !ok || num != 1 {
					t.Fatalf("GetTransactionBlockNumByID = (%d, %v, %v), want (1, true, nil)", num, ok, err)
				}
			},
		},
		{
			name: "GetTransactionInfoByID",
			call: func(t *testing.T, b *TronBackend, h tcommon.Hash) {
				info, err := b.GetTransactionInfoByID(h)
				if err != nil || info == nil || info.BlockNumber != 1 || !bytes.Equal(info.Id, h[:]) {
					t.Fatalf("GetTransactionInfoByID = (%+v, %v)", info, err)
				}
			},
		},
		{
			name: "GetTransactionByHash",
			call: func(t *testing.T, b *TronBackend, h tcommon.Hash) {
				tx, blk, idx, err := b.GetTransactionByHash(h)
				if err != nil || tx == nil || blk == nil || blk.Number() != 1 || idx != 1 {
					t.Fatalf("GetTransactionByHash = (tx:%v blk:%v idx:%d err:%v)", tx != nil, blk != nil, idx, err)
				}
			},
		},
		{
			name: "GetTransactionInfo",
			call: func(t *testing.T, b *TronBackend, h tcommon.Hash) {
				info, err := b.GetTransactionInfo(h)
				if err != nil || info == nil || info.BlockNumber != 1 || !bytes.Equal(info.Id, h[:]) {
					t.Fatalf("GetTransactionInfo = (%+v, %v)", info, err)
				}
			},
		},
		{
			name: "GetTransactionReceiptData",
			call: func(t *testing.T, b *TronBackend, h tcommon.Hash) {
				info, tx, blk, idx, infos, err := b.GetTransactionReceiptData(h)
				if err != nil || info == nil || tx == nil || blk == nil || blk.Number() != 1 || idx != 1 || len(infos) != 2 || !bytes.Equal(info.Id, h[:]) {
					t.Fatalf("GetTransactionReceiptData = (info:%v tx:%v blk:%v idx:%d len:%d err:%v)",
						info != nil, tx != nil, blk != nil, idx, len(infos), err)
				}
			},
		},
		{
			name: "TraceTransactionContext",
			call: func(t *testing.T, b *TronBackend, h tcommon.Hash) {
				res, err := b.TraceTransactionContext(context.Background(), h, &tracers.TraceConfig{Tracer: &callTracer})
				if err != nil {
					t.Fatalf("TraceTransactionContext = %v", err)
				}
				frame, ok := res.(*tracers.CallFrame)
				if !ok || frame == nil || frame.Type != "CALL" || frame.Error != "" {
					t.Fatalf("TraceTransactionContext frame = %#v, want successful CALL", res)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bc, backend, diskdb, genesisHash, contractAddr := newSyncedTailTestChain(t, true)
			block, _, triggerHash := makeSyncedTailTransferAndTriggerBlock(t, 1, 3000, genesisHash, testInsertAddr(2), contractAddr, 5_000_000)
			if err := bc.InsertSyncBlocksWithStageHook([]*types.Block{block}, nil); err != nil {
				t.Fatalf("InsertSyncBlocksWithStageHook: %v", err)
			}

			// Simulate StageTxLookup writing the durable tx-lookup row and pruning
			// pendingTxIndex in the exact race window after the initial durable miss
			// and before pendingTxIndex.Lookup executes.
			handoverCalls := 0
			backend.beforePendingTxLookupHook = func() {
				handoverCalls++
				if err := rawdb.WriteTransactionIndices(diskdb, block.Transactions(), block.Number()); err != nil {
					t.Errorf("WriteTransactionIndices: %v", err)
				}
				bc.pendingTxIndex.PruneUpTo(block.Number())
			}
			tc.call(t, backend, triggerHash)
			if handoverCalls != 1 {
				t.Fatalf("handover hook calls = %d, want 1", handoverCalls)
			}
		})
	}
}

func TestLookupPendingTransaction_SingleAdvanceFrozenCoverageConcurrent(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	t.Cleanup(func() { _ = diskdb.Close() })
	bc := &BlockChain{chaindb: rawdb.NewChainDB(diskdb, rawdb.NoopAncient{})}
	backend := NewTronBackend(bc, nil)

	transfer, err := anypb.New(&contractpb.TransferContract{
		OwnerAddress: testInsertAddr(1).Bytes(),
		ToAddress:    testInsertAddr(2).Bytes(),
		Amount:       42,
	})
	if err != nil {
		t.Fatalf("wrap transfer: %v", err)
	}
	rawKeepTx := &corepb.Transaction{RawData: &corepb.TransactionRaw{
		Expiration: 65536*3000 + 60_000,
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TransferContract,
			Parameter: transfer,
		}},
	}}
	keepBlk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 65536, Timestamp: 65536 * 3000}},
		Transactions: []*corepb.Transaction{rawKeepTx},
	})
	if err := rawdb.WriteBlock(diskdb, keepBlk); err != nil {
		t.Fatalf("WriteBlock(65536): %v", err)
	}
	bc.currentBlock.Store(keepBlk)
	keepTx := keepBlk.Transactions()[0]
	keepHash := keepTx.Hash()

	rawOldTx := &corepb.Transaction{RawData: &corepb.TransactionRaw{
		Expiration: 5*3000 + 60_000,
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TransferContract,
			Parameter: transfer,
		}},
	}}
	oldBlk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 5, Timestamp: 5 * 3000}},
		Transactions: []*corepb.Transaction{rawOldTx},
	})
	oldTx := oldBlk.Transactions()[0]

	const rounds = 200
	for round := 0; round < rounds; round++ {
		idx := NewUnfrozenTxIndex(0)
		idx.AddBlock(5, []*types.Transaction{oldTx})
		idx.AddBlock(65536, []*types.Transaction{keepTx})
		bc.setUnfrozenTxIndex(idx)

		var (
			done    atomic.Bool
			lookups atomic.Int64
		)
		readerReady := make(chan struct{})
		errCh := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Go(func() {
			var signaled bool
			for lookups.Load() == 0 || !done.Load() {
				if !signaled && lookups.Load() >= 1 {
					signaled = true
					close(readerReady)
				}
				gotTx, gotBlk, _, found, lookupErr := backend.lookupPendingTransaction(keepHash)
				lookups.Add(1)
				if lookupErr != nil || !found || gotTx == nil || gotBlk == nil || gotBlk.Number() != 65536 {
					if !signaled {
						signaled = true
						close(readerReady)
					}
					select {
					case errCh <- fmt.Errorf("round %d lookupPendingTransaction across single freeze: found=%v err=%v", round, found, lookupErr):
					default:
					}
					return
				}
			}
			if !signaled {
				close(readerReady)
			}
		})
		wg.Go(func() {
			<-readerReady
			idx.AdvanceFrozenCoverage(65536)
			done.Store(true)
		})
		wg.Wait()
		select {
		case lookupErr := <-errCh:
			t.Fatal(lookupErr)
		default:
		}
		if lookups.Load() < 2 {
			t.Fatalf("round %d performed only %d lookups across freeze", round, lookups.Load())
		}
	}

	// Deterministic retry check: trigger AdvanceFrozenCoverage inside attempt 0's
	// durable block read so attempt 0 MUST see the generation change and retry,
	// succeeding on attempt 1 with exactly +1 total generation advance.
	retryIdx := NewUnfrozenTxIndex(0)
	retryIdx.AddBlock(5, []*types.Transaction{oldTx})
	retryIdx.AddBlock(65536, []*types.Transaction{keepTx})
	hookedDB := &freezeOnBlockReadDB{
		Database: diskdb,
		target:   rawdb.BlockStorageKey(65536),
		onRead:   func() { retryIdx.AdvanceFrozenCoverage(65536) },
	}
	retryBC := &BlockChain{chaindb: rawdb.NewChainDB(hookedDB, rawdb.NoopAncient{})}
	retryBC.currentBlock.Store(keepBlk)
	retryBC.setUnfrozenTxIndex(retryIdx)
	retryBackend := NewTronBackend(retryBC, nil)
	genBefore := retryIdx.Generation()
	gotTx, gotBlk, _, found, lookupErr := retryBackend.lookupPendingTransaction(keepHash)
	if lookupErr != nil || !found || gotTx == nil || gotBlk == nil || gotBlk.Number() != 65536 {
		t.Fatalf("deterministic retry lookup across AdvanceFrozenCoverage failed: found=%v err=%v", found, lookupErr)
	}
	if hookedDB.calls.Load() != 2 {
		t.Fatalf("expected attempt 0 + retry attempt 1 (2 block reads), got %d", hookedDB.calls.Load())
	}
	if gotGen := retryIdx.Generation(); gotGen != genBefore+1 {
		t.Fatalf("single AdvanceFrozenCoverage incremented generation by %d, want 1", gotGen-genBefore)
	}
}

type freezeOnBlockReadDB struct {
	ethdb.Database
	target []byte
	onRead func()
	fired  atomic.Bool
	calls  atomic.Int64
}

func (db *freezeOnBlockReadDB) Get(key []byte) ([]byte, error) {
	if bytes.Equal(key, db.target) {
		db.calls.Add(1)
		if db.fired.CompareAndSwap(false, true) && db.onRead != nil {
			db.onRead()
		}
	}
	return db.Database.Get(key)
}
