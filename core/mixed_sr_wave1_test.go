package core

import (
	"bytes"
	"crypto/ecdsa"
	"math"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func signTestTx(t *testing.T, tx *types.Transaction, key *ecdsa.PrivateKey) *types.Transaction {
	t.Helper()
	hash := tx.Hash()
	sig, err := crypto.Sign(hash[:], key)
	if err != nil {
		t.Fatalf("sign tx: %v", err)
	}
	pb := proto.Clone(tx.Proto()).(*corepb.Transaction)
	pb.Signature = [][]byte{sig}
	return types.NewTransactionFromPB(pb)
}

// P0-A1: BuildBlock must emit ONLY Result.ContractRet when allow_creation_of_contracts=1
// (and nil Ret when disabled), stripping extended TransactionInfo fields so blocks never
// exceed java-tron's 64-byte TooBigTransactionResultException limit.
func TestWave1_BuildBlockMinimalTxResult(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	sender := testProcessorAddr(1)
	receiver := testProcessorAddr(2)
	witness := testProcessorAddr(0xAA)

	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: sender, Balance: 100_000_000},
		},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts": 0,
			"next_maintenance_time":       1<<62 - 1,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()

	contract, err := anypb.New(&contractpb.TransferContract{
		OwnerAddress: sender.Bytes(),
		ToAddress:    receiver.Bytes(),
		Amount:       1000,
	})
	if err != nil {
		t.Fatal(err)
	}
	tx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp:  1000,
			Expiration: 60_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: contract,
			}},
		},
	})

	pool := txpool.New()
	if err := pool.Add(tx); err != nil {
		t.Fatal(err)
	}
	res, err := BuildBlock(bc, pool, witness, 3000)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Block.Transactions()) != 1 {
		t.Fatalf("tx count = %d, want 1", len(res.Block.Transactions()))
	}
	if got := res.Block.Transactions()[0].Proto().GetRet(); len(got) != 0 {
		t.Fatalf("pre-VM BuildBlock emitted Ret=%v, want nil", got)
	}

	// Now test with allow_creation_of_contracts=1 in genesis and verify Ret[0] contains ONLY ContractRet.
	diskdb2 := ethrawdb.NewMemoryDatabase()
	sdb2 := state.NewDatabase(diskdb2)
	genesis2 := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: sender, Balance: 100_000_000},
		},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts": 1,
			"next_maintenance_time":       1<<62 - 1,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb2, genesis2); err != nil {
		t.Fatal(err)
	}
	bc2, err := NewBlockChain(diskdb2, sdb2, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer bc2.Close()

	res2, err := BuildBlock(bc2, pool, witness, 3000)
	if err != nil {
		t.Fatal(err)
	}
	rets := res2.Block.Transactions()[0].Proto().GetRet()
	if len(rets) != 1 || rets[0].ContractRet != corepb.Transaction_Result_SUCCESS {
		t.Fatalf("post-VM BuildBlock Ret = %v, want single SUCCESS", rets)
	}
	if sz := proto.Size(rets[0]); sz > 64 {
		t.Fatalf("Ret[0] serialized size = %d, exceeds 64B java-tron limit", sz)
	}
	if rets[0].Fee != 0 || len(rets[0].OrderId) != 0 || len(rets[0].OrderDetails) != 0 {
		t.Fatalf("Ret[0] contains extended non-wire fields: %+v", rets[0])
	}
}

// P0-A2: BuildBlock must pass witnessAddr (not zero address) as TVM COINBASE (0x41).
func TestWave1_BuildBlockPassesWitnessCoinbaseToTVM(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	caller := testProcessorAddr(1)
	witness := testProcessorAddr(0xBB)

	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: caller, Balance: 500_000_000_000},
		},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts": 1,
			"allow_tvm_constantinople":    1,
			"next_maintenance_time":       1<<62 - 1,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()

	// Init code that returns runtime bytecode:
	// COINBASE (0x41) PUSH1 0 (0x60 0x00) SSTORE (0x55) STOP (0x00) -> 5 bytes
	runtimeCode := []byte{0x41, 0x60, 0x00, 0x55, 0x00}
	// Init code: PUSH5 <runtimeCode> PUSH1 0 MSTORE PUSH1 5 PUSH1 27 RETURN
	initCode := append([]byte{0x64}, runtimeCode...)
	initCode = append(initCode, 0x60, 0x00, 0x52, 0x60, 0x05, 0x60, 0x1b, 0xf3)

	createAny, err := anypb.New(&contractpb.CreateSmartContract{
		OwnerAddress: caller.Bytes(),
		NewContract: &contractpb.SmartContract{
			OriginAddress: caller.Bytes(),
			Bytecode:      initCode,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	createTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp:  1000,
			Expiration: 60_000,
			FeeLimit:   100_000_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_CreateSmartContract,
				Parameter: createAny,
			}},
		},
	})

	pool := txpool.New()
	if err := pool.Add(createTx); err != nil {
		t.Fatal(err)
	}
	res1, err := BuildBlock(bc, pool, witness, 3000)
	if err != nil {
		t.Fatal(err)
	}
	if err := bc.InsertBlock(res1.Block); err != nil {
		t.Fatalf("insert deploy block: %v", err)
	}
	pool.Remove(createTx.Hash())

	infos1 := rawdb.ReadTransactionInfosByBlock(bc.ChainDB(), res1.Block.Number())
	if len(infos1) != 1 || len(infos1[0].ContractAddress) == 0 {
		t.Fatalf("missing deployed contract address: %+v", infos1)
	}
	contractAddr := tcommon.BytesToAddress(infos1[0].ContractAddress)
	triggerAny, err := anypb.New(&contractpb.TriggerSmartContract{
		OwnerAddress:    caller.Bytes(),
		ContractAddress: contractAddr.Bytes(),
	})
	if err != nil {
		t.Fatal(err)
	}
	triggerTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp:  4000,
			Expiration: 60_000,
			FeeLimit:   100_000_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TriggerSmartContract,
				Parameter: triggerAny,
			}},
		},
	})
	if err := pool.Add(triggerTx); err != nil {
		t.Fatal(err)
	}

	res2, err := BuildBlock(bc, pool, witness, 6000)
	if err != nil {
		t.Fatal(err)
	}
	if len(res2.Block.Transactions()) != 1 || res2.Block.Transactions()[0].Proto().GetRet()[0].ContractRet != corepb.Transaction_Result_SUCCESS {
		t.Fatalf("trigger failed in BuildBlock: %+v", res2.Block.Transactions())
	}
	// Verify BuildBlock stored witness 20-byte EVM address in slot 0 and matches InsertBlock.
	if err := bc.InsertBlock(res2.Block); err != nil {
		t.Fatalf("InsertBlock failed: %v", err)
	}
	st, err := bc.openCurrentState()
	if err != nil {
		t.Fatal(err)
	}
	gotSlot := st.GetState(contractAddr, tcommon.Hash{})
	wantSlot := tcommon.BytesToHash(witness.Bytes())
	if gotSlot != wantSlot {
		t.Fatalf("COINBASE slot = %s, want %s", gotSlot.Hex(), wantSlot.Hex())
	}
}

// P0-A3: BuildBlock validates TAPOS when consensus engine is wired and evicts stale-TAPOS txs.
func TestWave1_BuildBlockEnforcesTAPOS(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	senderKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	sender := crypto.PubkeyToAddress(&senderKey.PublicKey)
	receiver := testProcessorAddr(2)
	witnessKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	witness := crypto.PubkeyToAddress(&witnessKey.PublicKey)

	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: sender, Balance: 100_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witness, VoteCount: 100, URL: "http://sr1"},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time": 1<<62 - 1,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	bc.SetEngine(dpos.New(bc))

	transferAny, err := anypb.New(&contractpb.TransferContract{
		OwnerAddress: sender.Bytes(),
		ToAddress:    receiver.Bytes(),
		Amount:       1000,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Reference block 0 with bogus hash (simulating a stale fork ref).
	badTx := signTestTx(t, types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			RefBlockBytes: []byte{0x00, 0x00},
			RefBlockHash:  []byte{0xde, 0xad, 0xbe, 0xef, 0x01, 0x02, 0x03, 0x04},
			Timestamp:     1000,
			Expiration:    60_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: transferAny,
			}},
		},
	}), senderKey)

	pool := txpool.New()
	if err := pool.Add(badTx); err != nil {
		t.Fatal(err)
	}
	res, err := BuildBlock(bc, pool, witness, 3000)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Block.Transactions()) != 0 {
		t.Fatalf("expected stale-TAPOS tx to be rejected, got %d txs", len(res.Block.Transactions()))
	}
	if len(res.FailedTxIDs) != 1 || res.FailedTxIDs[0] != badTx.Hash() {
		t.Fatalf("FailedTxIDs = %v, want [%x]", res.FailedTxIDs, badTx.Hash())
	}
}

// P0-C1: configureStateCodeColdHistory passes math.MaxUint64 so canonical head code
// lookup never degrades to head.Number() when state-tx-range is buffered or pruned.
type captureCutoffColdCodeHistory struct {
	lastTxNum uint64
	code      []byte
}

func (c *captureCutoffColdCodeHistory) GetCodeAtOrBefore(_ tcommon.Hash, txNum uint64) ([]byte, bool, error) {
	c.lastTxNum = txNum
	return append([]byte(nil), c.code...), true, nil
}

func TestWave1_ConfigureStateCodeColdHistoryUsesMaxUint64(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	caller := testProcessorAddr(1)
	witness := testProcessorAddr(0xCC)
	genesis := &params.Genesis{
		Config: params.MainnetChainConfig,
		Accounts: []params.GenesisAccount{
			{Address: caller, Balance: 500_000_000_000},
		},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts": 1,
			"allow_tvm_constantinople":    1,
			"next_maintenance_time":       1<<62 - 1,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()

	// Deploy a tiny contract (runtime: PUSH1 0 STOP = 0x60 0x00 0x00) via block 1.
	runtimeCode := []byte{0x60, 0x00, 0x00}
	initCode := append([]byte{0x62}, runtimeCode...)
	initCode = append(initCode, 0x60, 0x00, 0x52, 0x60, 0x03, 0x60, 0x1d, 0xf3)
	createAny, _ := anypb.New(&contractpb.CreateSmartContract{
		OwnerAddress: caller.Bytes(),
		NewContract:  &contractpb.SmartContract{OriginAddress: caller.Bytes(), Bytecode: initCode},
	})
	createTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp:  1000,
			Expiration: 60_000,
			FeeLimit:   100_000_000,
			Contract:   []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_CreateSmartContract, Parameter: createAny}},
		},
	})
	pool := txpool.New()
	if err := pool.Add(createTx); err != nil {
		t.Fatal(err)
	}
	res, err := BuildBlock(bc, pool, witness, 3000)
	if err != nil {
		t.Fatal(err)
	}
	if err := bc.InsertBlock(res.Block); err != nil {
		t.Fatal(err)
	}
	infos := rawdb.ReadTransactionInfosByBlock(bc.ChainDB(), res.Block.Number())
	if len(infos) != 1 || len(infos[0].ContractAddress) == 0 {
		t.Fatalf("missing contract address: %+v", infos)
	}
	contractAddr := tcommon.BytesToAddress(infos[0].ContractAddress)

	// Prune the hot code row and reopen via a fresh Database (empty codeCache) so
	// GetCode must consult stateCodeColdHistory with the cutoff wired by configureStateCodeColdHistory.
	codeHash := tcommon.Keccak256(runtimeCode)
	if err := rawdb.DeleteStateCode(diskdb, codeHash); err != nil {
		t.Fatal(err)
	}
	bc.buffer.InvalidateBaseReadCacheKey(rawdb.StateCodeKey(codeHash))
	bc.stateDB = state.NewDatabase(diskdb)
	mock := &captureCutoffColdCodeHistory{code: runtimeCode}
	bc.SetStateCodeColdHistory(mock)

	st, err := bc.openCurrentState()
	if err != nil {
		t.Fatal(err)
	}
	resolved := st.GetCode(contractAddr)
	if !bytes.Equal(resolved, runtimeCode) {
		t.Fatalf("resolved cold code = %x, want %x", resolved, runtimeCode)
	}
	if mock.lastTxNum != math.MaxUint64 {
		t.Fatalf("cold history cutoff = %d, want math.MaxUint64", mock.lastTxNum)
	}
}

// P0-C3: Startup cleanup deletes orphaned post-head tx-/tib-/bsr-/bh-/bnh- metadata
// written ahead of durable HEAD before a simulated SIGKILL crash.
func TestWave1_StartupCleansOrphanedPostHeadMetadata(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	sender := testProcessorAddr(1)
	receiver := testProcessorAddr(2)

	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: sender, Balance: 100_000_000},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time": 1<<62 - 1,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate an unsolidified block #1 whose writeBlockMetadataBatch landed in
	// diskdb directly, followed by SIGKILL before HEAD/buffer flushed (HEAD stays 0).
	transferAny, _ := anypb.New(&contractpb.TransferContract{
		OwnerAddress: sender.Bytes(),
		ToAddress:    receiver.Bytes(),
		Amount:       500,
	})
	tx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp:  1000,
			Expiration: 60_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: transferAny,
			}},
		},
	})
	crashedBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     1,
				Timestamp:  3000,
				ParentHash: bc.CurrentBlock().Hash().Bytes(),
			},
		},
		Transactions: []*corepb.Transaction{tx.Proto()},
	})
	blockData, err := crashedBlock.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bc.writeBlockMetadataBatch(crashedBlock, blockData, tcommon.Hash{0xaa}, []*corepb.TransactionInfo{{Id: tx.Hash().Bytes(), BlockNumber: 1}}, nil, true); err != nil {
		t.Fatal(err)
	}
	// Do NOT call bc.Close() (simulate SIGKILL leaving durable HEAD at 0).
	bc.stopCommitWorkerLocked()
	bc.stopFlushWorkerLocked()

	// Reopen: startup must clean orphaned metadata for block 1 while leaving HEAD=0.
	reopened, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("reopen after crash: %v", err)
	}
	defer reopened.Close()
	if reopened.CurrentBlock().Number() != 0 {
		t.Fatalf("reopened head = %d, want 0", reopened.CurrentBlock().Number())
	}
	if reopened.HasTransaction(tx.Hash()) {
		t.Fatalf("orphaned post-head tx %x survived startup cleanup", tx.Hash())
	}
	if _, found, err := rawdb.ReadHotTransactionIndexStrict(diskdb, tx.Hash().Bytes()); err != nil || found {
		t.Fatalf("tx- row still present: found=%v err=%v", found, err)
	}
	if _, found, err := rawdb.ReadBlockStateRootStrict(reopened.chaindb, crashedBlock.Hash()); err != nil || found {
		t.Fatalf("bsr- row still present: found=%v err=%v", found, err)
	}
	if nums, err := rawdb.HotTransactionInfoBlockNumbersAbove(diskdb, 0); err != nil || len(nums) != 0 {
		t.Fatalf("tib- rows above head still present: nums=%v err=%v", nums, err)
	}
}

// P0-C4: AdvanceTransactionLookupStage must not leapfrog a deferred gap, and startup
// must hydrate pendingTxIndex when StageTxLookup < HEAD.
func TestWave1_TransactionLookupNoLeapfrogAndStartupHydration(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	sender := testProcessorAddr(1)
	receiver := testProcessorAddr(2)

	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: sender, Balance: 100_000_000},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time": 1<<62 - 1,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}

	makeTx := func(ts int64) *types.Transaction {
		anyC, _ := anypb.New(&contractpb.TransferContract{
			OwnerAddress: sender.Bytes(),
			ToAddress:    receiver.Bytes(),
			Amount:       100,
		})
		return types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  ts,
				Expiration: ts + 60_000,
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: anyC,
				}},
			},
		})
	}
	tx1 := makeTx(1000)
	b1 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     1,
				Timestamp:  3000,
				ParentHash: bc.CurrentBlock().Hash().Bytes(),
			},
		},
		Transactions: []*corepb.Transaction{tx1.Proto()},
	})
	// Insert block 1 via deferred-TxLookup range path (simulating bulk sync).
	if err := bc.InsertSyncBlocksWithStageHook([]*types.Block{b1}, nil); err != nil {
		t.Fatalf("InsertSyncBlocksWithStageHook: %v", err)
	}
	// StageTxLookup should still be at genesis (0).
	row, ok, err := rawdb.ReadStageProgressRow(bc.buffer, rawdb.StageTxLookup)
	if err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("StageTxLookup after deferred block 1 = %+v ok=%v err=%v, want 0", row, ok, err)
	}

	// Now insert block 2 via normal single-block gossip path: StageTxLookup MUST NOT leapfrog to 2!
	tx2 := makeTx(4000)
	b2 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     2,
				Timestamp:  6000,
				ParentHash: b1.Hash().Bytes(),
			},
		},
		Transactions: []*corepb.Transaction{tx2.Proto()},
	})
	if err := bc.InsertBlock(b2); err != nil {
		t.Fatalf("InsertBlock(2): %v", err)
	}
	row, ok, err = rawdb.ReadStageProgressRow(bc.buffer, rawdb.StageTxLookup)
	if err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("StageTxLookup leapfrogged to %+v, want 0", row)
	}

	// Close and reopen: startup must hydrate pendingTxIndex for unindexed block 1.
	if err := bc.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	if !reopened.HasTransaction(tx1.Hash()) {
		t.Fatalf("reopened chain missed unindexed tx1 %x after startup hydration", tx1.Hash())
	}
}

// P0-C5: replayForkLCALocked refuses full genesis replay above maxLiveForkGenesisReplayHeight.
func TestWave1_LiveForkGenesisReplayCap(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	if _, _, err := SetupGenesisBlock(diskdb, &params.Genesis{Config: params.MainnetChainConfig}); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()

	deepTarget := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number: maxLiveForkGenesisReplayHeight + 1,
			},
		},
	})
	err = bc.replayForkLCALocked(deepTarget, [32]byte{})
	if err == nil {
		t.Fatal("expected live fork genesis replay above cap to fail")
	}
}
