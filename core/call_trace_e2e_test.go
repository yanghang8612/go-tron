package core

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

// buildPrecompileCallerBytecode returns tiny TVM runtime bytecode that calls
// precompile 0x06 (bn128Add) via STATICCALL with 128 zero bytes (identity +
// identity = identity, succeeds cleanly) and returns 32 bytes.
func buildPrecompileCallerBytecode() []byte {
	// STATICCALL(gas=0xffff, addr=0x06, argsOff=0, argsLen=128, retOff=0, retLen=64)
	// POP, PUSH1 0x20, PUSH1 0x00, RETURN
	return []byte{
		0x60, 0x40, // PUSH1 64 (retLen)
		0x60, 0x00, // PUSH1 0  (retOff)
		0x60, 0x80, // PUSH1 128 (argsLen)
		0x60, 0x00, // PUSH1 0  (argsOff)
		0x60, 0x06, // PUSH1 6  (addr = bn128Add precompile)
		0x61, 0xff, 0xff, // PUSH2 0xffff (gas)
		0xfa,       // STATICCALL
		0x50,       // POP
		0x60, 0x20, // PUSH1 32
		0x60, 0x00, // PUSH1 0
		0xf3,       // RETURN
	}
}

// buildMinimalDeployInitcode deploys a 1-byte STOP contract (0x00).
func buildMinimalDeployInitcode() []byte {
	// PUSH1 0x00, PUSH1 0x00, MSTORE8, PUSH1 0x01, PUSH1 0x00, RETURN
	return []byte{
		0x60, 0x00, 0x60, 0x00, 0x53,
		0x60, 0x01, 0x60, 0x00, 0xf3,
	}
}

func makeRawContractTx(t *testing.T, ct corepb.Transaction_Contract_ContractType, param *anypb.Any, expiration int64) *corepb.Transaction {
	t.Helper()
	return &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Expiration: expiration,
			Contract: []*corepb.Transaction_Contract{
				{
					Type:      ct,
					Parameter: param,
				},
			},
		},
		Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
	}
}

func TestCallTracesFullErigonE2E(t *testing.T) {
	ctx := context.Background()

	kv, err := pebbledb.New(t.TempDir(), 16, 16, "", false, pebbledb.DefaultOptions())
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}
	t.Cleanup(func() { _ = kv.Close() })

	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	cfg.HistoryMode = params.HistoryModeArchive
	cfg.CallTracesEnabled = true

	witnessAddr := testInsertAddr(1)
	recipientAddr := testInsertAddr(2)
	callerContract := testInsertAddr(0x55)

	genesis := &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: witnessAddr, Balance: 99_000_000_000_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witnessAddr, VoteCount: 1, URL: "sr1"},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time":       1<<62 - 1,
			"allow_creation_of_contracts": 1,
			"allow_tvm_constantinople":    1,
			"allow_tvm_solidity059":       1,
			"allow_tvm_istanbul":          1,
			"energy_fee":                  100,
		},
	}
	_, genesisHash, err := SetupGenesisBlock(kv, genesis)
	if err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	sdb := state.NewDatabaseWithConfig(rawdb.WrapKeyValueStore(kv), state.DatabaseConfig{})

	// Pre-seed callerContract that invokes precompile 0x06 (bn128Add) via STATICCALL.
	{
		code := buildPrecompileCallerBytecode()
		root := rawdb.ReadGenesisStateRoot(kv)
		statedb, err := state.New(root, sdb)
		if err != nil {
			t.Fatalf("state.New: %v", err)
		}
		statedb.CreateAccount(callerContract, corepb.AccountType_Contract)
		statedb.SetContract(callerContract, &contractpb.SmartContract{
			OriginAddress:   witnessAddr.Bytes(),
			ContractAddress: callerContract.Bytes(),
			Bytecode:        code,
			CodeHash:        tcommon.Keccak256(code).Bytes(),
		})
		statedb.SetCode(callerContract, code)
		newRoot, err := commitGenesisFixture(t, kv, statedb)
		if err != nil {
			t.Fatalf("commitGenesisFixture: %v", err)
		}
		rawdb.WriteGenesisStateRoot(kv, newRoot)
		rawdb.WriteBlockStateRoot(kv, genesisHash, newRoot)
	}

	bc, err := NewBlockChain(kv, sdb, cfg)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	t.Cleanup(func() { bc.Close() })

	// Helper to produce and insert a block with arbitrary txs.
	insertTxs := func(num int64, txs []*corepb.Transaction) *types.Block {
		parent := bc.CurrentBlock()
		pb := &corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         num,
					Timestamp:      num * 3000,
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: witnessAddr.Bytes(),
				},
			},
			Transactions: txs,
		}
		blk := types.NewBlockFromPB(pb)
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", num, err)
		}
		return blk
	}

	// Block 1: TransferContract (witness -> recipient) + CreateSmartContract (deploys newContract).
	transferAny, _ := anypb.New(&contractpb.TransferContract{
		OwnerAddress: witnessAddr.Bytes(),
		ToAddress:    recipientAddr.Bytes(),
		Amount:       1000,
	})
	createAny, _ := anypb.New(&contractpb.CreateSmartContract{
		OwnerAddress: witnessAddr.Bytes(),
		NewContract: &contractpb.SmartContract{
			OriginAddress: witnessAddr.Bytes(),
			Bytecode:      buildMinimalDeployInitcode(),
		},
	})
	createTx := makeRawContractTx(t, corepb.Transaction_Contract_CreateSmartContract, createAny, 100000)
	createTx.RawData.FeeLimit = 10_000_000
	blk1 := insertTxs(1, []*corepb.Transaction{
		makeRawContractTx(t, corepb.Transaction_Contract_TransferContract, transferAny, 100000),
		createTx,
	})

	// Discover deployed contract address from blk1 tx 1 receipt.
	infos1, err := NewTronBackend(bc, nil).GetTransactionInfoByBlockNum(1)
	if err != nil || len(infos1) < 2 || len(infos1[1].ContractAddress) != tcommon.AddressLength {
		t.Fatalf("expected deployed contract address in block 1 tx 1 receipt, got %+v err=%v", infos1, err)
	}
	deployedAddr := tcommon.BytesToAddress(infos1[1].ContractAddress)

	// Block 2: TriggerSmartContract calling callerContract -> STATICCALL precompile 0x06 (bn128Add).
	triggerAny, _ := anypb.New(&contractpb.TriggerSmartContract{
		OwnerAddress:    witnessAddr.Bytes(),
		ContractAddress: callerContract.Bytes(),
		Data:            []byte{0xde, 0xad, 0xbe, 0xef},
	})
	triggerTx := makeRawContractTx(t, corepb.Transaction_Contract_TriggerSmartContract, triggerAny, 200000)
	triggerTx.RawData.FeeLimit = 10_000_000
	blk2 := insertTxs(2, []*corepb.Transaction{triggerTx})

	// Block 3: TransferContract (witness -> recipient) — will be indexed into HOT epoch postings.
	transfer3Any, _ := anypb.New(&contractpb.TransferContract{
		OwnerAddress: witnessAddr.Bytes(),
		ToAddress:    recipientAddr.Bytes(),
		Amount:       2000,
	})
	blk3 := insertTxs(3, []*corepb.Transaction{
		makeRawContractTx(t, corepb.Transaction_Contract_TransferContract, transfer3Any, 300000),
	})

	// Block 4: TransferContract (witness -> recipient) — stays in UNINDEXED live tail!
	transfer4Any, _ := anypb.New(&contractpb.TransferContract{
		OwnerAddress: witnessAddr.Bytes(),
		ToAddress:    recipientAddr.Bytes(),
		Amount:       3000,
	})
	blk4 := insertTxs(4, []*corepb.Transaction{
		makeRawContractTx(t, corepb.Transaction_Contract_TransferContract, transfer4Any, 400000),
	})
	_ = blk4

	// Flush buffer to DB for blocks 1..3 so cold build & hot posting ETL read durable rows,
	// while exercising all 3 tiers simultaneously:
	//   Cold .cti + GTCTRT01 .ctr: blocks [1, 2]
	//   Hot epoch postings:        block  [3]
	//   Unindexed live tail:       block  [4]
	if err := bc.buffer.FlushUpTo(3, bc.db); err != nil {
		t.Fatalf("FlushUpTo(3): %v", err)
	}

	snapDir := t.TempDir()
	if err := snapshots.PublishManifest(snapDir, snapshots.NewManifest(0, 1000, nil)); err != nil {
		t.Fatalf("PublishManifest base: %v", err)
	}
	coldRef, err := snapshots.BuildCallTraceSegmentFromRawDB(
		ctx, bc.db, snapDir, 1, 2,
		bc.resolveCallTraceBlockBeginTxNum,
		bc.resolveCallTraceBlockHash,
	)
	if err != nil {
		t.Fatalf("BuildCallTraceSegmentFromRawDB [1,2]: %v", err)
	}
	routingRef, err := snapshots.BuildCallTraceRoutingShard(ctx, snapDir, []snapshots.SegmentRef{coldRef})
	if err != nil {
		t.Fatalf("BuildCallTraceRoutingShard: %v", err)
	}
	if _, err := snapshots.PublishCallTraceSegments(snapDir, []snapshots.SegmentRef{coldRef}, []snapshots.SegmentRef{routingRef}); err != nil {
		t.Fatalf("PublishCallTraceSegments: %v", err)
	}
	snapMgr, err := snapshots.OpenManager(snapDir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	snapMgr.EnableImmutableReadCache(snapshots.DefaultImmutableReadCacheConfig())
	t.Cleanup(func() { _ = snapMgr.Close() })
	bc.ChainDB().SetCallTraceColdReader(snapMgr)

	// Index block 3 into hot epoch postings (leaving block 4 as unindexed live tail).
	if _, err := rawdb.BuildHotCallTracePostings(
		ctx, bc.db, 3, 3,
		bc.resolveCallTraceBlockBeginTxNum,
		bc.resolveCallTraceBlockHash,
	); err != nil {
		t.Fatalf("BuildHotCallTracePostings(3): %v", err)
	}

	backend := NewTronBackend(bc, nil)
	traceAPI := jsonrpc.NewTraceAPI(backend)
	otsAPI := jsonrpc.NewOtsAPI(backend)
	gtronAPI := jsonrpc.NewGtronAPI(backend)

	// ── 1. Verify trace_filter (with & without IncludePrecompiles) ────────────
	bn128Hex := "0x" + tcommon.PrecompileAddress(0x06).AccountID().TerminalString()
	_ = bn128Hex
	bn128AddrHex := "0x" + tcommon.PrecompileAddress(0x06).Hex()
	witnessHex := "0x" + witnessAddr.Hex()
	recipientHex := "0x" + recipientAddr.Hex()
	callerHex := "0x" + callerContract.Hex()

	// 1a. Recipient filter across all 3 tiers (cold blk1 + hot blk3 + tail blk4) -> 3 Transfer frames!
	from0, to4 := "0x0", "0x4"
	recipFrames, err := traceAPI.Filter(ctx, jsonrpc.TraceFilterArgs{
		FromBlock:   &from0,
		ToBlock:     &to4,
		FromAddress: []string{witnessHex},
		ToAddress:   []string{recipientHex},
	})
	if err != nil {
		t.Fatalf("trace_filter recipient: %v", err)
	}
	if len(recipFrames) != 3 {
		t.Fatalf("trace_filter recipient frames = %d, want 3 (cold+hot+tail)", len(recipFrames))
	}

	// 1b. Query callerContract with default IncludePrecompiles=false -> excludes 0x06 frame!
	callerFramesNoPC, err := traceAPI.Filter(ctx, jsonrpc.TraceFilterArgs{
		FromBlock:   &from0,
		ToBlock:     &to4,
		FromAddress: []string{callerHex},
	})
	if err != nil {
		t.Fatalf("trace_filter caller default: %v", err)
	}
	if len(callerFramesNoPC) != 0 {
		t.Fatalf("expected 0 frames from callerContract when IncludePrecompiles=false, got %d", len(callerFramesNoPC))
	}

	// 1c. Query callerContract with IncludePrecompiles=true -> captures 0x06 STATICCALL frame!
	incPC := true
	callerFramesWithPC, err := traceAPI.Filter(ctx, jsonrpc.TraceFilterArgs{
		FromBlock:          &from0,
		ToBlock:            &to4,
		FromAddress:        []string{callerHex},
		IncludePrecompiles: &incPC,
	})
	if err != nil {
		t.Fatalf("trace_filter caller includePrecompiles=true: %v", err)
	}
	if len(callerFramesWithPC) != 1 || callerFramesWithPC[0].Action.CallType != "staticcall" {
		t.Fatalf("expected 1 staticcall precompile frame, got %+v", callerFramesWithPC)
	}

	// 1d. Query toAddress=[0x06] without setting includePrecompiles -> auto-enables IncludePrecompiles!
	pcAutoFrames, err := traceAPI.Filter(ctx, jsonrpc.TraceFilterArgs{
		FromBlock: &from0,
		ToBlock:   &to4,
		ToAddress: []string{bn128AddrHex},
	})
	if err != nil {
		t.Fatalf("trace_filter auto-precompile: %v", err)
	}
	if len(pcAutoFrames) != 1 || *pcAutoFrames[0].BlockNumber != 2 {
		t.Fatalf("expected 1 auto-routed precompile frame at block 2, got %+v", pcAutoFrames)
	}

	// 1e. trace_get + trace_replayTransaction + trace_replayBlockTransactions
	blk2Tx0Hash := "0x" + blk2.Transactions()[0].Hash().Hex()
	rootFrame, err := traceAPI.Get(ctx, blk2Tx0Hash, []json.RawMessage{})
	if err != nil || rootFrame == nil {
		t.Fatalf("trace_get root: frame=%+v err=%v", rootFrame, err)
	}
	replayRes, err := traceAPI.ReplayTransaction(ctx, blk2Tx0Hash, []string{"trace", "stateDiff"})
	if err != nil || replayRes == nil || len(replayRes.Trace) == 0 || replayRes.StateDiff == nil {
		t.Fatalf("trace_replayTransaction: res=%+v err=%v", replayRes, err)
	}
	replayBlk, err := traceAPI.ReplayBlockTransactions(ctx, "0x2", []string{"trace"})
	if err != nil || len(replayBlk) != 1 {
		t.Fatalf("trace_replayBlockTransactions: len=%d err=%v", len(replayBlk), err)
	}

	// ── 2. Verify FULL Erigon Otterscan Level 8 ots_* suite ───────────────────
	if lvl := otsAPI.GetApiLevel(); lvl != 8 {
		t.Fatalf("ots_getApiLevel = %d, want 8", lvl)
	}
	hasCode, err := otsAPI.HasCode(ctx, "0x"+deployedAddr.Hex(), nil)
	if err != nil || !hasCode {
		t.Fatalf("ots_hasCode deployed = %v err=%v, want true", hasCode, err)
	}

	// O(1) ots_getContractCreator via cold .ctr routing + .cti RoleCreate!
	creator, err := otsAPI.GetContractCreator(ctx, "0x"+deployedAddr.Hex())
	if err != nil || creator == nil {
		t.Fatalf("ots_getContractCreator: creator=%+v err=%v", creator, err)
	}
	wantCreateHash := "0x" + blk1.Transactions()[1].Hash().Hex()
	if creator.Hash != wantCreateHash {
		t.Fatalf("ots_getContractCreator hash = %s, want %s", creator.Hash, wantCreateHash)
	}

	// ots_searchTransactionsBefore (page 1: 2 newest of 3 recipient txs -> blk4, blk3)
	page1, err := otsAPI.SearchTransactionsBefore(ctx, recipientHex, json.RawMessage(`0`), 2)
	if err != nil {
		t.Fatalf("ots_searchTransactionsBefore page 1: %v", err)
	}
	if len(page1.Txs) != 2 || len(page1.Receipts) != 2 || !page1.FirstPage || page1.LastPage {
		t.Fatalf("unexpected page1: len=%d first=%v last=%v", len(page1.Txs), page1.FirstPage, page1.LastPage)
	}
	// ots_searchTransactionsBefore strictly before block 3 -> blk1 (lastPage=true, firstPage=false)
	page2, err := otsAPI.SearchTransactionsBefore(ctx, recipientHex, json.RawMessage(`3`), 2)
	if err != nil {
		t.Fatalf("ots_searchTransactionsBefore page 2: %v", err)
	}
	if len(page2.Txs) != 1 || page2.FirstPage || !page2.LastPage {
		t.Fatalf("unexpected page2: len=%d first=%v last=%v", len(page2.Txs), page2.FirstPage, page2.LastPage)
	}
	// ots_searchTransactionsAfter block 1 -> blk4, blk3 (descending!)
	after1, err := otsAPI.SearchTransactionsAfter(ctx, recipientHex, json.RawMessage(`1`), 10)
	if err != nil {
		t.Fatalf("ots_searchTransactionsAfter: %v", err)
	}
	if len(after1.Txs) != 2 || !after1.FirstPage || after1.LastPage {
		t.Fatalf("unexpected after1: len=%d first=%v last=%v", len(after1.Txs), after1.FirstPage, after1.LastPage)
	}

	// ots_traceTransaction + ots_getInternalOperations + ots_getTransactionError
	otsTrace, err := otsAPI.TraceTransaction(ctx, blk2Tx0Hash)
	if err != nil || len(otsTrace) == 0 {
		t.Fatalf("ots_traceTransaction: len=%d err=%v", len(otsTrace), err)
	}
	if txErr, err := otsAPI.GetTransactionError(ctx, blk2Tx0Hash); err != nil || txErr != "0x" {
		t.Fatalf("ots_getTransactionError = %q err=%v, want 0x", txErr, err)
	}
	if _, err := otsAPI.GetInternalOperations(ctx, blk2Tx0Hash); err != nil {
		t.Fatalf("ots_getInternalOperations: %v", err)
	}
	// ots_getBlockDetails / ByHash / GetBlockTransactions
	blkDetails, err := otsAPI.GetBlockDetails(ctx, json.RawMessage(`1`))
	if err != nil || blkDetails == nil {
		t.Fatalf("ots_getBlockDetails: %+v err=%v", blkDetails, err)
	}
	blkDetailsHash, err := otsAPI.GetBlockDetailsByHash(ctx, "0x"+blk3.Hash().Hex())
	if err != nil || blkDetailsHash == nil {
		t.Fatalf("ots_getBlockDetailsByHash: %+v err=%v", blkDetailsHash, err)
	}
	blkTxs, err := otsAPI.GetBlockTransactions(ctx, json.RawMessage(`1`), 0, 1)
	if err != nil || blkTxs == nil || len(blkTxs.Receipts) != 1 {
		t.Fatalf("ots_getBlockTransactions: %+v err=%v", blkTxs, err)
	}

	// ── 3. Verify gtron_getPrecompileCalls (unhydrated + hydrated + op filter) ─
	pcRes, err := gtronAPI.GetPrecompileCalls(ctx, jsonrpc.PrecompileCallsFilter{
		FromBlock:     &from0,
		ToBlock:       &to4,
		Targets:       []string{"0x06"},
		Status:        "success",
		CommittedOnly: true,
		HydrateFrames: true,
		Op:            "STATICCALL",
	})
	if err != nil {
		t.Fatalf("gtron_getPrecompileCalls: %v", err)
	}
	if len(pcRes.Items) != 1 || pcRes.Items[0].BlockNumber != 2 || !pcRes.Items[0].Committed || len(pcRes.Items[0].Frames) != 1 {
		t.Fatalf("unexpected gtron_getPrecompileCalls result: %+v", pcRes)
	}

	// ── 4. Verify fail-closed error contract (-32012) on unindexed node ───────
	disabledBackend, _, _, _ := newPebbleArchiveReorgFixture(t, true, nil)
	disabledTrace := jsonrpc.NewTraceAPI(disabledBackend)
	_, err = disabledTrace.Filter(ctx, jsonrpc.TraceFilterArgs{
		FromAddress: []string{witnessHex},
	})
	if err == nil {
		t.Fatal("expected fail-closed error on node without CallTraces index")
	}
	var coded interface{ ErrorCode() int }
	if !errors.As(err, &coded) || coded.ErrorCode() != ErrCallTraceIndexUnavailableCode {
		t.Fatalf("expected error code %d, got %v", ErrCallTraceIndexUnavailableCode, err)
	}

	// ── 5. Verify SyncActive=true skips hot postings & routing, then SyncActive=false respects durable frontier ─
	statsSync, err := CallTraceMaintenancePassWithOptions(ctx, bc, snapDir, snapMgr, CallTraceMaintenanceOptions{
		SyncActive: true,
	})
	if err != nil {
		t.Fatalf("CallTraceMaintenancePassWithOptions SyncActive=true: %v", err)
	}
	if statsSync.HotIndexedBlocks != 0 || statsSync.RoutingRebuilt {
		t.Fatalf("expected SyncActive=true to skip hot postings and routing rebuild, got %+v", statsSync)
	}
	// Block 4 is still buffered in bc.buffer (only blocks 1..3 were flushed to bc.db).
	// Steady maintenance must NOT silently skip unflushed block 4 or advance StageCallTraceIndex past 3.
	statsSteady, err := CallTraceMaintenancePassWithOptions(ctx, bc, snapDir, snapMgr, CallTraceMaintenanceOptions{
		SyncActive: false,
	})
	if err != nil {
		t.Fatalf("CallTraceMaintenancePassWithOptions SyncActive=false (unflushed blk4): %v", err)
	}
	if statsSteady.RoutingRebuilt {
		t.Fatalf("expected steady pass not to rebuild already up-to-date routing, got %+v", statsSteady)
	}
	if statsSteady.HotIndexedBlocks != 0 {
		t.Fatalf("expected steady pass to wait for buffered block 4 to flush, got HotIndexedBlocks=%d", statsSteady.HotIndexedBlocks)
	}
	if stageRow, ok, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageCallTraceIndex); err != nil || !ok || stageRow.BlockNum != 3 {
		t.Fatalf("StageCallTraceIndex before flush = %+v ok=%v err=%v, want 3", stageRow, ok, err)
	}

	// Once block 4 flushes to bc.db, steady maintenance indexes it accurately and queries still match all 3 transfers.
	if err := bc.buffer.Flush(bc.db); err != nil {
		t.Fatalf("Flush(bc.db): %v", err)
	}
	statsAfterFlush, err := CallTraceMaintenancePassWithOptions(ctx, bc, snapDir, snapMgr, CallTraceMaintenanceOptions{
		SyncActive: false,
	})
	if err != nil {
		t.Fatalf("CallTraceMaintenancePassWithOptions after flush: %v", err)
	}
	if statsAfterFlush.HotIndexedBlocks != 1 {
		t.Fatalf("expected block 4 indexed after flush, got HotIndexedBlocks=%d", statsAfterFlush.HotIndexedBlocks)
	}
	if stageRow, ok, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageCallTraceIndex); err != nil || !ok || stageRow.BlockNum != 4 {
		t.Fatalf("StageCallTraceIndex after flush = %+v ok=%v err=%v, want 4", stageRow, ok, err)
	}
	recipFramesAfter, err := traceAPI.Filter(ctx, jsonrpc.TraceFilterArgs{
		FromBlock:   &from0,
		ToBlock:     &to4,
		FromAddress: []string{witnessHex},
		ToAddress:   []string{recipientHex},
	})
	if err != nil {
		t.Fatalf("trace_filter recipient after flush: %v", err)
	}
	if len(recipFramesAfter) != 3 {
		t.Fatalf("trace_filter recipient frames after flush = %d, want 3", len(recipFramesAfter))
	}

	// ── 6. Missing StateTxRange must fail closed when HistoryEnabled=true ────
	if _, err := bc.resolveCallTraceBlockBeginTxNum(999999); err == nil {
		t.Fatal("expected resolveCallTraceBlockBeginTxNum to fail closed on missing StateTxRange when HistoryEnabled=true")
	}

	// ── 7. Incremental rewind cleans CallTrace stages, blocks, and postings ──
	if err := bc.RestartSyncFromHeightWithOptions(2, genesis, nil, nil, RestartSyncOptions{RequireIncremental: true}); err != nil {
		t.Fatalf("RestartSyncFromHeightWithOptions(2): %v", err)
	}
	if _, ok, err := rawdb.ReadCallTraceBlock(bc.db, 3); err != nil || ok {
		t.Fatalf("orphan call-trace block 3 survived rewind: ok=%v err=%v", ok, err)
	}
	if _, ok, err := rawdb.ReadCallTraceBlock(bc.db, 4); err != nil || ok {
		t.Fatalf("orphan call-trace block 4 survived rewind: ok=%v err=%v", ok, err)
	}
	if _, ok, err := rawdb.ReadCallTraceBlock(bc.db, 2); err != nil || !ok {
		t.Fatalf("canonical call-trace block 2 lost during rewind: ok=%v err=%v", ok, err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageCallTraceIndex); err != nil || ok {
		t.Fatalf("StageCallTraceIndex should be deleted on epoch-0 rewind, got %+v ok=%v err=%v", row, ok, err)
	}
	var rewoundHotHits int
	if err := rawdb.IterateHotCallTracePostings(ctx, bc.db, recipientAddr.AccountID(), 0, 4, 0, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
		rewoundHotHits++
		return true, nil
	}); err != nil {
		t.Fatalf("IterateHotCallTracePostings after rewind: %v", err)
	}
	if rewoundHotHits != 0 {
		t.Fatalf("expected 0 stale epoch-0 call-trace postings after rewind, got %d", rewoundHotHits)
	}
	if cov, ok, err := rawdb.ReadCallTraceHotCoverage(bc.db); err != nil || !ok || cov.FromBlock != 1 {
		t.Fatalf("expected CallTraceHotCoverage retained at block 1 after rewind to 2, got %+v ok=%v err=%v", cov, ok, err)
	}
	// Rewinding to genesis (height 0) must also remove CallTraceHotCoverage (FromBlock=1 > 0).
	if err := bc.RestartSyncFromHeightWithOptions(0, genesis, nil, nil, RestartSyncOptions{RequireIncremental: true}); err != nil {
		t.Fatalf("RestartSyncFromHeightWithOptions(0): %v", err)
	}
	if cov, ok, err := rawdb.ReadCallTraceHotCoverage(bc.db); err != nil || ok {
		t.Fatalf("expected CallTraceHotCoverage deleted after rewind to 0, got %+v ok=%v err=%v", cov, ok, err)
	}
}
