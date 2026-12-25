package main

import (
	"context"
	"encoding/json"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/state"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

func bfTestAddr(b byte) tcommon.Address {
	var a tcommon.Address
	a[0] = 0x41
	a[1] = 0xaa
	a[20] = b
	return a
}

func TestCallTraceOfflineParallelBackfillAndAtomicImport(t *testing.T) {
	ctx := context.Background()
	dbDir := t.TempDir()
	kv, err := pebbledb.New(dbDir, 16, 16, "", false, pebbledb.DefaultOptions())
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}
	t.Cleanup(func() { _ = kv.Close() })

	cfg := &params.ChainConfig{
		ChainID:           params.MainnetChainConfig.ChainID,
		GenesisHash:       params.MainnetChainConfig.GenesisHash,
		HistoryEnabled:    true,
		HistoryMode:       params.HistoryModeArchive,
		CallTracesEnabled: false, // Simulate existing mainnet synced BEFORE CallTraces existed!
	}
	witness := bfTestAddr(0x01)
	alice := bfTestAddr(0x02)

	genesis := &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: witness, Balance: 99_000_000_000_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witness, VoteCount: 1, URL: "sr1"},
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
	_, _, err = core.SetupGenesisBlock(kv, genesis)
	if err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	sdb := state.NewDatabaseWithConfig(rawdb.WrapKeyValueStore(kv), state.DatabaseConfig{})

	bc, err := core.NewBlockChain(kv, sdb, cfg)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	t.Cleanup(func() { bc.Close() })

	insertBlock := func(num int64, txs []*corepb.Transaction) *types.Block {
		parent := bc.CurrentBlock()
		pb := &corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         num,
					Timestamp:      num * 3000,
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: witness.Bytes(),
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

	// Build initcode that deploys runtime code calling precompile 0x06 (bn128Add) via STATICCALL.
	runtimeCode := []byte{
		0x60, 0x40, 0x60, 0x00, 0x60, 0x80, 0x60, 0x00,
		0x60, 0x06, 0x61, 0xff, 0xff, 0xfa, 0x50,
		0x60, 0x20, 0x60, 0x00, 0xf3,
	}
	// Initcode: CODECOPY(0, 12, len(runtimeCode)) + RETURN(0, len(runtimeCode)) + runtimeCode
	initPrecompileCaller := append([]byte{
		0x60, byte(len(runtimeCode)), // PUSH1 size
		0x60, 0x0c,                   // PUSH1 offset (12)
		0x60, 0x00,                   // PUSH1 destOffset (0)
		0x39,                         // CODECOPY
		0x60, byte(len(runtimeCode)), // PUSH1 size
		0x60, 0x00,                   // PUSH1 offset (0)
		0xf3,                         // RETURN
	}, runtimeCode...)

	var callerContract tcommon.Address

	// Insert 6 blocks (transfers + deploy precompile caller in blk 1 + invoke 0x06 in blk 3 + deploy in blk 5) with CallTraces OFF.
	for n := int64(1); n <= 6; n++ {
		var txs []*corepb.Transaction
		trAny, _ := anypb.New(&contractpb.TransferContract{
			OwnerAddress: witness.Bytes(),
			ToAddress:    alice.Bytes(),
			Amount:       100 * n,
		})
		txs = append(txs, &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Expiration: n * 100000,
				Contract:   []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TransferContract, Parameter: trAny}},
			},
			Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
		})
		if n == 1 {
			cr1Any, _ := anypb.New(&contractpb.CreateSmartContract{
				OwnerAddress: witness.Bytes(),
				NewContract:  &contractpb.SmartContract{OriginAddress: witness.Bytes(), Bytecode: initPrecompileCaller},
			})
			txs = append(txs, &corepb.Transaction{
				RawData: &corepb.TransactionRaw{
					Expiration: n * 100000,
					FeeLimit:   10_000_000,
					Contract:   []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_CreateSmartContract, Parameter: cr1Any}},
				},
				Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
			})
		}
		if n == 3 {
			trigAny, _ := anypb.New(&contractpb.TriggerSmartContract{
				OwnerAddress:    witness.Bytes(),
				ContractAddress: callerContract.Bytes(),
			})
			txs = append(txs, &corepb.Transaction{
				RawData: &corepb.TransactionRaw{
					Expiration: n * 100000,
					FeeLimit:   10_000_000,
					Contract:   []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TriggerSmartContract, Parameter: trigAny}},
				},
				Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
			})
		}
		if n == 5 {
			initcode := []byte{0x60, 0x00, 0x60, 0x00, 0x53, 0x60, 0x01, 0x60, 0x00, 0xf3}
			crAny, _ := anypb.New(&contractpb.CreateSmartContract{
				OwnerAddress: witness.Bytes(),
				NewContract:  &contractpb.SmartContract{OriginAddress: witness.Bytes(), Bytecode: initcode},
			})
			txs = append(txs, &corepb.Transaction{
				RawData: &corepb.TransactionRaw{
					Expiration: n * 100000,
					FeeLimit:   10_000_000,
					Contract:   []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_CreateSmartContract, Parameter: crAny}},
				},
				Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
			})
		}
		insertBlock(n, txs)
		if n == 1 {
			infos1, ierr := core.NewTronBackend(bc, nil).GetTransactionInfoByBlockNum(1)
			if ierr != nil || len(infos1) < 2 || len(infos1[1].ContractAddress) != tcommon.AddressLength {
				t.Fatalf("missing callerContract in block 1 receipt: %+v err=%v", infos1, ierr)
			}
			callerContract = tcommon.BytesToAddress(infos1[1].ContractAddress)
		}
	}

	infos5, err := core.NewTronBackend(bc, nil).GetTransactionInfoByBlockNum(5)
	if err != nil || len(infos5) < 2 || len(infos5[1].ContractAddress) != tcommon.AddressLength {
		t.Fatalf("missing deployed contract in block 5 receipt: %+v err=%v", infos5, err)
	}
	deployedAddr := tcommon.BytesToAddress(infos5[1].ContractAddress)

	// Close bc to flush all buffered blocks & history to Pebble (simulating an
	// offline read-only snapshot of an existing archive datadir), then reopen after import.
	bc.SetFlushSolidifiedOnClose(true)
	bc.Close()

	// Run parallel offline backfill with segmentBlocks=2, workers=2, compact=true!
	stagingDir := t.TempDir()
	bfChainDB := rawdb.NewChainDB(kv, rawdb.NoopAncient{})
	bfCfg := callTraceBackfillConfig{
		HotDB:                   kv,
		HistDB:                  kv,
		ChainDB:                 bfChainDB,
		HeadBlock:               6,
		FromBlock:               1,
		ToBlock:                 6,
		SegmentBlocks:           2, // produces 3 base segments [1..2],[3..4],[5..6] -> compacted into 1 .cti + 1 .ctr
		Workers:                 2,
		Compact:                 true,
		GenesisHash:             cfg.GenesisHash,
		GenesisTimestamp:        genesis.Timestamp,
		EnergyLimitForkBlockNum: cfg.EnergyLimitForkBlockNum(),
		OutputDir:               stagingDir,
	}
	prog, err := runCallTraceBackfill(ctx, bfCfg)
	if err != nil {
		t.Fatalf("runCallTraceBackfill: %v", err)
	}
	if len(prog.Completed) != 4 || len(prog.Compacted) != 1 || len(prog.Routing) != 1 {
		t.Fatalf("unexpected backfill output: completed=%d compacted=%d routing=%d",
			len(prog.Completed), len(prog.Compacted), len(prog.Routing))
	}

	// Verify checkpoint resume is a no-op when re-invoked on completed staging dir!
	prog2, err := runCallTraceBackfill(ctx, bfCfg)
	if err != nil || len(prog2.Completed) != 4 {
		t.Fatalf("resume backfill: err=%v completed=%d", err, len(prog2.Completed))
	}

	// Atomically import into state-snapshots/manifest.json!
	snapDir := t.TempDir()
	if err := statesnapshots.PublishManifest(snapDir, statesnapshots.NewManifest(0, 1000, nil)); err != nil {
		t.Fatalf("PublishManifest base: %v", err)
	}
	imported, _, err := runCallTraceImport(stagingDir, snapDir, kv, bfChainDB, true)
	if err != nil || imported != 1 {
		t.Fatalf("runCallTraceImport: imported=%d err=%v", imported, err)
	}

	// Reopen node with imported cold CallTraces reader and query immediately!
	bc2, err := core.NewBlockChain(kv, sdb, cfg)
	if err != nil {
		t.Fatalf("NewBlockChain reopen: %v", err)
	}
	t.Cleanup(func() { bc2.Close() })
	snapMgr, err := statesnapshots.OpenManager(snapDir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	snapMgr.EnableImmutableReadCache(statesnapshots.DefaultImmutableReadCacheConfig())
	t.Cleanup(func() { _ = snapMgr.Close() })
	bc2.ChainDB().SetCallTraceColdReader(snapMgr)

	backend := core.NewTronBackend(bc2, nil)
	traceAPI := jsonrpc.NewTraceAPI(backend)
	otsAPI := jsonrpc.NewOtsAPI(backend)
	gtronAPI := jsonrpc.NewGtronAPI(backend)

	// 1. ots_searchTransactionsBefore for alice -> all 6 transfers from cold .cti!
	searchRes, err := otsAPI.SearchTransactionsBefore(ctx, "0x"+alice.Hex(), json.RawMessage(`0`), 10)
	if err != nil || len(searchRes.Txs) != 6 {
		t.Fatalf("ots_searchTransactionsBefore after import: len=%d err=%v", len(searchRes.Txs), err)
	}
	// 2. O(1) ots_getContractCreator for block 5 deployed contract!
	creator, err := otsAPI.GetContractCreator(ctx, "0x"+deployedAddr.Hex())
	if err != nil || creator == nil {
		t.Fatalf("ots_getContractCreator after import: creator=%+v err=%v", creator, err)
	}
	// 3. trace_filter auto-IncludePrecompiles for 0x06 bn128Add at block 3!
	from0, to6 := "0x0", "0x6"
	pcFrames, err := traceAPI.Filter(ctx, jsonrpc.TraceFilterArgs{
		FromBlock: &from0,
		ToBlock:   &to6,
		ToAddress: []string{"0x" + tcommon.PrecompileAddress(0x06).Hex()},
	})
	if err != nil || len(pcFrames) != 1 || *pcFrames[0].BlockNumber != 3 {
		t.Fatalf("trace_filter precompile after import: frames=%+v err=%v", pcFrames, err)
	}
	// 4. gtron_getPrecompileCalls!
	pcRes, err := gtronAPI.GetPrecompileCalls(ctx, jsonrpc.PrecompileCallsFilter{
		FromBlock:     &from0,
		ToBlock:       &to6,
		Targets:       []string{"0x06"},
		CommittedOnly: true,
	})
	if err != nil || len(pcRes.Items) != 1 || pcRes.Items[0].BlockNumber != 3 {
		t.Fatalf("gtron_getPrecompileCalls after import: res=%+v err=%v", pcRes, err)
	}
}
