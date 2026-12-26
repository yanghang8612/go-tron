package core

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/state"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"github.com/tronprotocol/go-tron/vm/tracers"
	"google.golang.org/protobuf/types/known/anypb"
)

// newTraceBackend builds a minimal chain whose head state holds a contract that
// stores 9 at slot 0, reloads it, then REVERTs — enough to exercise the tracer
// stack/storage capture and the terminal REVERT.
func newTraceBackend(t *testing.T) (*TronBackend, tcommon.Address, tcommon.Address) {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	owner := testProcessorAddr(1)
	contractAddr := testProcessorAddr(0x80)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: owner, Balance: 100_000_000},
		},
		DynamicProperties: map[string]int64{"allow_creation_of_contracts": 1},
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
	// PUSH1 09 PUSH1 00 SSTORE  PUSH1 00 SLOAD POP  PUSH1 00 PUSH1 00 REVERT
	code := []byte{0x60, 0x09, 0x60, 0x00, 0x55, 0x60, 0x00, 0x54, 0x50, 0x60, 0x00, 0x60, 0x00, 0xfd}
	statedb.SetCode(contractAddr, code)
	newRoot, err := commitGenesisFixture(t, diskdb, statedb)
	if err != nil {
		t.Fatalf("commit seeded contract: %v", err)
	}
	rawdb.WriteGenesisStateRoot(diskdb, newRoot)
	rawdb.WriteBlockStateRoot(diskdb, genesisHash, newRoot)

	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bc.Close() })
	return &TronBackend{chain: bc}, owner, contractAddr
}

func TestTraceCall_StructLoggerEndsAtRevert(t *testing.T) {
	b, owner, contractAddr := newTraceBackend(t)

	res, err := b.TraceCall(&owner, &contractAddr, nil, 0, nil, &tracers.TraceConfig{})
	if err != nil {
		t.Fatalf("TraceCall: %v", err)
	}
	exec, ok := res.(*tracers.ExecutionResult)
	if !ok {
		t.Fatalf("result type: got %T, want *tracers.ExecutionResult", res)
	}
	if !exec.Failed {
		t.Fatal("reverting call must report failed=true")
	}
	if len(exec.StructLogs) == 0 {
		t.Fatal("no struct logs")
	}
	last := exec.StructLogs[len(exec.StructLogs)-1]
	if last.Op != "REVERT" {
		t.Fatalf("trace must end at REVERT, got %q", last.Op)
	}
	// The stored operand must be visible somewhere in the SSTORE step's stack.
	sawSstore := false
	for _, l := range exec.StructLogs {
		if l.Op == "SSTORE" && l.Stack != nil {
			for _, s := range *l.Stack {
				if s == "0x9" {
					sawSstore = true
				}
			}
		}
	}
	if !sawSstore {
		t.Fatal("SSTORE operand 0x9 not visible in the trace")
	}
}

func TestTraceCall_CallTracerReportsRevert(t *testing.T) {
	b, owner, contractAddr := newTraceBackend(t)

	name := "callTracer"
	res, err := b.TraceCall(&owner, &contractAddr, nil, 0, nil, &tracers.TraceConfig{Tracer: &name})
	if err != nil {
		t.Fatalf("TraceCall: %v", err)
	}
	root, ok := res.(*tracers.CallFrame)
	if !ok {
		t.Fatalf("result type: got %T, want *tracers.CallFrame", res)
	}
	if root.Type != "CALL" {
		t.Fatalf("root type: got %q, want CALL", root.Type)
	}
	if root.Error == "" {
		t.Fatal("reverting top-level call must carry an error")
	}
}

func TestTraceCall_UnknownTracerErrors(t *testing.T) {
	b, owner, contractAddr := newTraceBackend(t)
	bad := "noSuchTracer"
	if _, err := b.TraceCall(&owner, &contractAddr, nil, 0, nil, &tracers.TraceConfig{Tracer: &bad}); err == nil {
		t.Fatal("unknown tracer must return an error")
	}
}

// newTraceTxBackend builds a history-enabled chain whose genesis holds a
// contract that stores 9 at slot 0 then STOPs, then includes a TriggerSmartContract
// to it in block 1. Returns the backend and the trigger tx hash for replay tracing.
func newTraceTxBackend(t *testing.T) (*TronBackend, tcommon.Hash) {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	owner := testProcessorAddr(1)
	contractAddr := testProcessorAddr(0x80)
	witness := testProcessorAddr(0xF0)
	genesis := &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: owner, Balance: 100_000_000_000},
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
	// PUSH1 09 PUSH1 00 SSTORE STOP — a clean successful write.
	statedb.SetCode(contractAddr, []byte{0x60, 0x09, 0x60, 0x00, 0x55, 0x00})
	newRoot, err := commitGenesisFixture(t, diskdb, statedb)
	if err != nil {
		t.Fatalf("commit seeded contract: %v", err)
	}
	rawdb.WriteGenesisStateRoot(diskdb, newRoot)
	rawdb.WriteBlockStateRoot(diskdb, genesisHash, newRoot)

	bc, err := NewBlockChain(diskdb, sdb, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bc.Close() })

	tx := makeTestTriggerTx(1, contractAddr, nil)
	tx.Proto().RawData.Timestamp = 1
	tx.Proto().RawData.FeeLimit = 100_000_000
	pool := txpool.New()
	if err := pool.Add(tx); err != nil {
		t.Fatalf("pool.Add: %v", err)
	}
	result, err := BuildBlock(bc, pool, witness, 3000)
	if err != nil {
		t.Fatalf("BuildBlock: %v", err)
	}
	if got := len(result.Block.Transactions()); got != 1 {
		t.Fatalf("trigger tx not included: %d txs in block", got)
	}
	if err := bc.InsertBlock(result.Block); err != nil {
		t.Fatalf("InsertBlock: %v", err)
	}
	return &TronBackend{chain: bc}, tx.Hash()
}

func TestTraceTransaction_StructLoggerReplaysTx(t *testing.T) {
	b, txHash := newTraceTxBackend(t)

	res, err := b.TraceTransaction(txHash, &tracers.TraceConfig{})
	if err != nil {
		t.Fatalf("TraceTransaction: %v", err)
	}
	exec, ok := res.(*tracers.ExecutionResult)
	if !ok {
		t.Fatalf("result type: got %T, want *tracers.ExecutionResult", res)
	}
	if exec.Failed {
		t.Fatal("successful tx must report failed=false")
	}
	if len(exec.StructLogs) == 0 {
		t.Fatal("replayed tx produced no struct logs")
	}
	sawSstore := false
	for _, l := range exec.StructLogs {
		if l.Op == "SSTORE" {
			sawSstore = true
		}
	}
	if !sawSstore {
		t.Fatalf("replayed trace missing SSTORE: %+v", exec.StructLogs)
	}
	if last := exec.StructLogs[len(exec.StructLogs)-1]; last.Op != "STOP" {
		t.Fatalf("replayed trace must end at STOP, got %q", last.Op)
	}
}

func TestTraceTransaction_NotFound(t *testing.T) {
	b, _ := newTraceTxBackend(t)
	var missing tcommon.Hash
	missing[0] = 0xab
	if _, err := b.TraceTransaction(missing, &tracers.TraceConfig{}); err == nil {
		t.Fatal("tracing an unknown tx must return an error")
	}
}

func TestDebugTraceBlockUsesTransactionReplay(t *testing.T) {
	b, txHash := newTraceTxBackend(t)
	block := b.chain.CurrentBlock()
	if err := rawdb.DeleteTransactionIndex(b.chain.db, txHash[:]); err != nil {
		t.Fatalf("DeleteTransactionIndex: %v", err)
	}
	if _, err := b.TraceTransaction(txHash, &tracers.TraceConfig{}); err == nil {
		t.Fatal("TraceTransaction should require the pruned tx index")
	}

	rpcServer := jsonrpc.NewServer(b, 0)
	defer rpcServer.Stop()
	httpServer := httptest.NewServer(rpcServer.Handler())
	defer httpServer.Close()

	assertBlockTrace := func(method string, blockParam string) {
		t.Helper()
		resp := postCoreJSONRPC(t, httpServer.URL, method, []any{blockParam, map[string]any{"disableStack": true}})
		traces, ok := resp["result"].([]any)
		if !ok || len(traces) != 1 {
			t.Fatalf("%s result = %T %v, want one tx trace", method, resp["result"], resp["result"])
		}
		trace, ok := traces[0].(map[string]any)
		if !ok {
			t.Fatalf("%s trace = %T %v, want object", method, traces[0], traces[0])
		}
		if trace["txHash"] != "0x"+txHash.Hex() {
			t.Fatalf("%s txHash = %v, want 0x%s", method, trace["txHash"], txHash.Hex())
		}
		result, ok := trace["result"].(map[string]any)
		if !ok {
			t.Fatalf("%s trace result = %T %v, want object", method, trace["result"], trace["result"])
		}
		if result["failed"] != false {
			t.Fatalf("%s trace failed = %v, want false", method, result["failed"])
		}
		if logs, ok := result["structLogs"].([]any); !ok || len(logs) == 0 {
			t.Fatalf("%s structLogs = %T %v, want non-empty logs", method, result["structLogs"], result["structLogs"])
		}
	}

	assertBlockTrace("debug_traceBlockByNumber", "0x1")
	assertBlockTrace("debug_traceBlockByHash", "0x"+block.Hash().Hex())
}

// newMultiTxTraceBackend builds a history-enabled chain with three TriggerSmartContract
// transactions in block 1 targeting three distinct contracts (contractA stores 0x09 at
// slot 0, contractB stores 0x0a at slot 0, contractC stores 0x0b at slot 0), plus a
// funded witness so post-block witness rewards would be observable if executed.
func newMultiTxTraceBackend(t *testing.T) (*TronBackend, *types.Block, [3]tcommon.Address, tcommon.Address) {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	owner := testProcessorAddr(1)
	contracts := [3]tcommon.Address{testProcessorAddr(0x81), testProcessorAddr(0x82), testProcessorAddr(0x83)}
	witness := testProcessorAddr(0xF0)
	genesis := &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: owner, Balance: 100_000_000_000},
			{Address: witness, Balance: 1_000_000},
		},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts": 1,
			"witness_pay_per_block":       16_000_000,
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
	for i, caddr := range contracts {
		statedb.CreateAccount(caddr, corepb.AccountType_Contract)
		statedb.SetContract(caddr, &contractpb.SmartContract{
			OriginAddress:   owner.Bytes(),
			ContractAddress: caddr.Bytes(),
		})
		// PUSH1 (0x09+i) PUSH1 00 SSTORE STOP
		statedb.SetCode(caddr, []byte{0x60, byte(0x09 + i), 0x60, 0x00, 0x55, 0x00})
	}
	newRoot, err := commitGenesisFixture(t, diskdb, statedb)
	if err != nil {
		t.Fatalf("commit seeded contracts: %v", err)
	}
	rawdb.WriteGenesisStateRoot(diskdb, newRoot)
	rawdb.WriteBlockStateRoot(diskdb, genesisHash, newRoot)

	bc, err := NewBlockChain(diskdb, sdb, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bc.Close() })

	pool := txpool.New()
	for i, caddr := range contracts {
		tx := makeTestTriggerTx(1, caddr, []byte{byte(i + 1)})
		tx.Proto().RawData.Timestamp = int64(i + 1)
		tx.Proto().RawData.FeeLimit = 100_000_000
		if err := pool.Add(tx); err != nil {
			t.Fatalf("pool.Add(%d): %v", i, err)
		}
	}
	result, err := BuildBlock(bc, pool, witness, 3000)
	if err != nil {
		t.Fatalf("BuildBlock: %v", err)
	}
	if got := len(result.Block.Transactions()); got != 3 {
		t.Fatalf("got %d txs in block, want 3", got)
	}
	if err := bc.InsertBlock(result.Block); err != nil {
		t.Fatalf("InsertBlock: %v", err)
	}
	// Map contracts in actual block transaction order (txpool order is hash/fee-dependent).
	var ordered [3]tcommon.Address
	for i, tx := range result.Block.Transactions() {
		msg, err := tx.DecodedContract()
		if err != nil {
			t.Fatalf("DecodedContract(%d): %v", i, err)
		}
		trig := msg.(*contractpb.TriggerSmartContract)
		ordered[i] = tcommon.BytesToAddress(trig.ContractAddress)
	}
	return &TronBackend{chain: bc}, result.Block, ordered, witness
}

func TestProcessBlockTraced_StopsAtTargetTxAndSkipsPostBlockRewards(t *testing.T) {
	b, block, contracts, witness := newMultiTxTraceBackend(t)

	session, err := b.archiveStateAt(0, context.Background())
	if err != nil {
		t.Fatalf("archiveStateAt(0): %v", err)
	}
	defer session.Close()
	parentRoot, err := b.archiveExecutionRoot(0, session)
	if err != nil {
		t.Fatalf("archiveExecutionRoot(0): %v", err)
	}
	statedbCopy, err := b.archiveExecutionState(parentRoot, 0, session.reader, 0)
	if err != nil {
		t.Fatalf("archiveExecutionState(0): %v", err)
	}
	dp, err := b.executionDynamicPropertiesStrict(statedbCopy, block)
	if err != nil {
		t.Fatalf("executionDynamicPropertiesStrict: %v", err)
	}
	witnessBalBefore := statedbCopy.GetBalance(witness)
	witnessAllowanceBefore := statedbCopy.GetAllowance(witness)

	tracer, err := tracers.New(&tracers.TraceConfig{})
	if err != nil {
		t.Fatalf("tracers.New: %v", err)
	}
	txInfos, err := ProcessBlockTracedContext(context.Background(), statedbCopy, dp, block, b.chain.vmKV(b.chain.buffer),
		b.chain.ActiveWitnesses(), b.chain.GenesisTimestamp(), b.chain.Config().EnergyLimitForkBlockNum(),
		false, b.chain.versionPassCache, 0, tracer, b.chain.effectiveGenesisHash())
	if err != nil {
		t.Fatalf("ProcessBlockTracedContext: %v", err)
	}
	if got := len(txInfos); got != 1 {
		t.Fatalf("len(txInfos) = %d, want 1 (must stop after txIndex 0)", got)
	}
	// Verify tx 0's target contract was mutated, while trailing txs (1 and 2) were skipped.
	slot0 := tcommon.Hash{}
	if got := statedbCopy.GetState(contracts[0], slot0); got == (tcommon.Hash{}) {
		t.Fatalf("tx 0 target contract %x slot0 was not written", contracts[0])
	}
	if got := statedbCopy.GetState(contracts[1], slot0); got != (tcommon.Hash{}) {
		t.Fatalf("contract[1] slot0 = %x, want zero (tx 1 must not execute)", got)
	}
	if got := statedbCopy.GetState(contracts[2], slot0); got != (tcommon.Hash{}) {
		t.Fatalf("contract[2] slot0 = %x, want zero (tx 2 must not execute)", got)
	}
	// Post-block witness rewards must also be skipped on read-only trace replays.
	if got := statedbCopy.GetBalance(witness); got != witnessBalBefore {
		t.Fatalf("witness balance changed %d -> %d; post-block rewards must be skipped", witnessBalBefore, got)
	}
	if got := statedbCopy.GetAllowance(witness); got != witnessAllowanceBefore {
		t.Fatalf("witness allowance changed %d -> %d; post-block rewards must be skipped", witnessAllowanceBefore, got)
	}
	res, err := tracer.GetResult()
	if err != nil {
		t.Fatalf("tracer.GetResult: %v", err)
	}
	exec, ok := res.(*tracers.ExecutionResult)
	if !ok || exec.Failed || len(exec.StructLogs) == 0 {
		t.Fatalf("unexpected tx 0 trace result: %#v", res)
	}
}

func TestProcessBlockTracedContext_CancelsBetweenTransactions(t *testing.T) {
	b, block, contracts, _ := newMultiTxTraceBackend(t)

	// 1) Already-canceled context aborts before tx 0 runs.
	canceled, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	session0, err := b.archiveStateAt(0, context.Background())
	if err != nil {
		t.Fatalf("archiveStateAt(0): %v", err)
	}
	defer session0.Close()
	parentRoot0, err := b.archiveExecutionRoot(0, session0)
	if err != nil {
		t.Fatalf("archiveExecutionRoot(0): %v", err)
	}
	statedb0, err := b.archiveExecutionState(parentRoot0, 0, session0.reader, 0)
	if err != nil {
		t.Fatalf("archiveExecutionState(0): %v", err)
	}
	dp0, err := b.executionDynamicPropertiesStrict(statedb0, block)
	if err != nil {
		t.Fatalf("executionDynamicPropertiesStrict: %v", err)
	}
	tracer0, err := tracers.New(&tracers.TraceConfig{})
	if err != nil {
		t.Fatalf("tracers.New: %v", err)
	}
	if _, err := ProcessBlockTracedContext(canceled, statedb0, dp0, block, b.chain.vmKV(b.chain.buffer),
		b.chain.ActiveWitnesses(), b.chain.GenesisTimestamp(), b.chain.Config().EnergyLimitForkBlockNum(),
		false, b.chain.versionPassCache, 2, tracer0, b.chain.effectiveGenesisHash()); !errors.Is(err, context.Canceled) {
		t.Fatalf("ProcessBlockTracedContext(canceled) err = %v, want context.Canceled", err)
	}
	if got := statedb0.GetState(contracts[0], tcommon.Hash{}); got != (tcommon.Hash{}) {
		t.Fatalf("tx 0 executed despite canceled context: slot0=%x", got)
	}

	// 2) Mid-block cancellation in processBlockTracedEachContext stops before tx 1 runs.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	statedb1, err := b.archiveExecutionState(parentRoot0, 0, session0.reader, 0)
	if err != nil {
		t.Fatalf("archiveExecutionState(0): %v", err)
	}
	dp1, err := b.executionDynamicPropertiesStrict(statedb1, block)
	if err != nil {
		t.Fatalf("executionDynamicPropertiesStrict: %v", err)
	}
	var visited []int
	_, err = processBlockTracedEachContext(ctx, statedb1, dp1, block, b.chain.vmKV(b.chain.buffer),
		b.chain.ActiveWitnesses(), b.chain.GenesisTimestamp(), b.chain.Config().EnergyLimitForkBlockNum(),
		false, b.chain.versionPassCache, func(index int, _ *types.Transaction) vm.Tracer {
			visited = append(visited, index)
			if index == 0 {
				cancel()
			}
			tr, _ := tracers.New(&tracers.TraceConfig{})
			return tr
		}, b.chain.effectiveGenesisHash())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("processBlockTracedEachContext mid-cancel err = %v, want context.Canceled", err)
	}
	if len(visited) != 1 || visited[0] != 0 {
		t.Fatalf("visited txs = %v, want [0] only", visited)
	}
	if got := statedb1.GetState(contracts[1], tcommon.Hash{}); got != (tcommon.Hash{}) {
		t.Fatalf("tx 1 executed after cancel: slot0=%x", got)
	}
}

func TestTraceTransaction_MultiTxBlockTracesEachIndex(t *testing.T) {
	b, block, _, _ := newMultiTxTraceBackend(t)
	txs := block.Transactions()
	callTracer := "callTracer"
	for i, tx := range txs {
		res, err := b.TraceTransactionContext(context.Background(), tx.Hash(), &tracers.TraceConfig{Tracer: &callTracer})
		if err != nil {
			t.Fatalf("TraceTransactionContext(tx %d): %v", i, err)
		}
		frame, ok := res.(*tracers.CallFrame)
		if !ok || frame.Error != "" || frame.Type != "CALL" {
			t.Fatalf("tx %d trace frame = %#v, want successful CALL", i, res)
		}
	}
}

func TestTraceCallContext_StateOverridesAndTimeout(t *testing.T) {
	b, _, contracts, _ := newMultiTxTraceBackend(t)
	target := contracts[0]
	caller := tcommon.Address{0x41, 0xaa}

	// Override code to read slot 0 (SLOAD) and return 32 bytes:
	// PUSH1 0x00, SLOAD, PUSH1 0x00, MSTORE, PUSH1 0x20, PUSH1 0x00, RETURN
	readSlot0Hex := "0x60005460005260206000f3"
	balHex := "0x2710"
	callTracer := "callTracer"
	res, err := b.TraceCallContext(context.Background(), &caller, &target, nil, 0, nil, &tracers.TraceConfig{
		Tracer: &callTracer,
		StateOverrides: map[string]tracers.OverrideAccount{
			"0x" + target.Hex(): {
				Balance: &balHex,
				Code:    &readSlot0Hex,
				State: map[string]string{
					"0x00": "0x2a",
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("TraceCallContext(stateOverrides): %v", err)
	}
	frame := res.(*tracers.CallFrame)
	wantOut := "0x000000000000000000000000000000000000000000000000000000000000002a"
	if frame.Output != wantOut {
		t.Fatalf("stateOverrides output = %q, want %q", frame.Output, wantOut)
	}

	// Verify state + stateDiff mutual exclusion error.
	if _, err := b.TraceCallContext(context.Background(), &caller, &target, nil, 0, nil, &tracers.TraceConfig{
		Tracer: &callTracer,
		StateOverrides: map[string]tracers.OverrideAccount{
			"0x" + target.Hex(): {
				State:     map[string]string{"0x00": "0x01"},
				StateDiff: map[string]string{"0x01": "0x02"},
			},
		},
	}); err == nil {
		t.Fatal("expected error when both state and stateDiff are specified")
	}

	// Verify invalid timeout is rejected immediately.
	badTimeout := "bogus"
	if _, err := b.TraceCallContext(context.Background(), &caller, &target, nil, 0, nil, &tracers.TraceConfig{
		Timeout: &badTimeout,
	}); err == nil {
		t.Fatal("expected error for malformed trace timeout")
	}

	// Verify active timeout aborts an infinite loop bytecode injected via stateOverrides.
	loopCode := "0x5b600056" // JUMPDEST, PUSH1 0x00, JUMP
	shortTimeout := "15ms"
	_, err = b.TraceCallContext(context.Background(), &caller, &target, nil, 0, nil, &tracers.TraceConfig{
		Tracer:  &callTracer,
		Timeout: &shortTimeout,
		StateOverrides: map[string]tracers.OverrideAccount{
			"0x" + target.Hex(): {Code: &loopCode},
		},
	})
	if !errors.Is(err, vm.ErrTraceTimeout) && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("infinite loop with 15ms timeout err = %v, want timeout error", err)
	}

	// Verify state={} and stateDiff={} (both non-nil empty maps) are mutually exclusive,
	// and invalid 21-byte TRON address prefix is rejected.
	if _, err := b.TraceCallContext(context.Background(), &caller, &target, nil, 0, nil, &tracers.TraceConfig{
		Tracer: &callTracer,
		StateOverrides: map[string]tracers.OverrideAccount{
			"0x" + target.Hex(): {
				State:     map[string]string{},
				StateDiff: map[string]string{},
			},
		},
	}); err == nil {
		t.Fatal("expected mutual exclusion error for non-nil empty state and stateDiff")
	}
	if _, err := b.TraceCallContext(context.Background(), &caller, &target, nil, 0, nil, &tracers.TraceConfig{
		Tracer: &callTracer,
		StateOverrides: map[string]tracers.OverrideAccount{
			"0x991111111111111111111111111111111111111111": {Balance: &balHex},
		},
	}); err == nil {
		t.Fatal("expected error for invalid 21-byte TRON address prefix")
	}
}

func TestTraceCallContext_StateOverridesProposal102AndExtCodeHash(t *testing.T) {
	for _, optimize := range []bool{false, true} {
		mode := "legacy"
		if optimize {
			mode = "proposal102"
		}
		t.Run(mode, func(t *testing.T) {
			b, _, contracts, _ := newMultiTxTraceBackend(t)
			target := contracts[0]
			caller := tcommon.Address{0x41, 0xaa}

			// Seed durable storage on target (slot 0 = 0x11, slot 1 = 0x22) and
			// optionally enable Proposal-102 (AllowTvmFreeze / OptimizeStorage =
			// AllowOptimizedReturnValueOfChainId / AllowTvmCompatibleEvm / StorageMigration).
			// We exercise applyTraceStateOverrides directly on a disposable StateDB
			// copy with both legacy and Proposal-102 durable rows plus TVM execution.
			statedb, dp, block, release, err := b.traceStateContextContext(context.Background(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			dp.SetAllowTvmConstantinople(true)
			if optimize {
				dp.SetAllowAccountStateRoot(true)
				dp.SetAllowOptimizedReturnValueOfChainId(true)
			}

			slot0 := tcommon.Hash{}
			slot1 := tcommon.BytesToHash([]byte{0x01})
			statedb.SetState(target, slot0, tcommon.BytesToHash([]byte{0x11}))
			statedb.SetState(target, slot1, tcommon.BytesToHash([]byte{0x22}))
			if optimize {
				// Also seed durable 48-byte optimized rows for both slots to verify
				// full state replacement clears them and zero stateDiff shadows them.
				statedb.SetStateForOverride(target, slot0, tcommon.BytesToHash([]byte{0x11}), true)
				statedb.SetStateForOverride(target, slot1, tcommon.BytesToHash([]byte{0x22}), true)
			}

			// Bytecode reads slot 0 -> mem[0..31], slot 1 -> mem[32..63],
			// EXTCODEHASH(ADDRESS) -> mem[64..95], returns 96 bytes.
			probeCode := []byte{
				byte(vm.PUSH1), 0x00, byte(vm.SLOAD), byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
				byte(vm.PUSH1), 0x01, byte(vm.SLOAD), byte(vm.PUSH1), 0x20, byte(vm.MSTORE),
				byte(vm.ADDRESS), byte(vm.EXTCODEHASH), byte(vm.PUSH1), 0x40, byte(vm.MSTORE),
				byte(vm.PUSH1), 0x60, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
			}
			probeCodeHex := "0x" + hex.EncodeToString(probeCode)
			wantCodeHash := tcommon.Keccak256(probeCode)

			// 1. Full state replacement: sets slot0=0x99, clears slot1 -> 0x00, overrides code.
			fullCopy, err := statedb.Copy()
			if err != nil {
				t.Fatalf("statedb.Copy(full): %v", err)
			}
			if err := applyTraceStateOverrides(fullCopy, map[string]tracers.OverrideAccount{
				"0x" + target.Hex(): {
					Code:  &probeCodeHex,
					State: map[string]string{"0x00": "0x99"},
				},
			}, optimize); err != nil {
				t.Fatalf("applyTraceStateOverrides(state): %v", err)
			}
			tvmCfg := vm.NewTVMConfig(block.Number(), dp)
			tvmCfg.OptimizeStorage = optimize
			evm := vm.NewTVM(fullCopy, dp, caller, block.Number(), block.Timestamp(), tcommon.Address{}, 1, tvmCfg)
			out, _, vmErr := evm.Call(caller, target, nil, 1_000_000, 0)
			if vmErr != nil || len(out) != 96 {
				t.Fatalf("full override call err=%v len=%d", vmErr, len(out))
			}
			if got := tcommon.BytesToHash(out[0:32]); got != tcommon.BytesToHash([]byte{0x99}) {
				t.Fatalf("full override slot0 = %x, want 0x99", got)
			}
			if got := tcommon.BytesToHash(out[32:64]); got != (tcommon.Hash{}) {
				t.Fatalf("full override leaked durable slot1 = %x, want 0x0", got)
			}
			if got := tcommon.BytesToHash(out[64:96]); got != wantCodeHash {
				t.Fatalf("full override EXTCODEHASH = %x, want %x", got, wantCodeHash)
			}

			// 2. StateDiff override: zeroes slot0 (shadowing durable 0x11), preserves slot1=0x22.
			diffCopy, err := statedb.Copy()
			if err != nil {
				t.Fatalf("statedb.Copy(diff): %v", err)
			}
			if err := applyTraceStateOverrides(diffCopy, map[string]tracers.OverrideAccount{
				"0x" + target.Hex(): {
					Code:      &probeCodeHex,
					StateDiff: map[string]string{"0x00": "0x00"},
				},
			}, optimize); err != nil {
				t.Fatalf("applyTraceStateOverrides(stateDiff): %v", err)
			}
			evmDiff := vm.NewTVM(diffCopy, dp, caller, block.Number(), block.Timestamp(), tcommon.Address{}, 1, tvmCfg)
			outDiff, _, vmErr := evmDiff.Call(caller, target, nil, 1_000_000, 0)
			if vmErr != nil || len(outDiff) != 96 {
				t.Fatalf("stateDiff call err=%v len=%d", vmErr, len(outDiff))
			}
			if got := tcommon.BytesToHash(outDiff[0:32]); got != (tcommon.Hash{}) {
				t.Fatalf("stateDiff zero slot0 = %x, want 0x0", got)
			}
			if got := tcommon.BytesToHash(outDiff[32:64]); got != tcommon.BytesToHash([]byte{0x22}) {
				t.Fatalf("stateDiff untouched slot1 = %x, want 0x22", got)
			}
		})
	}
}

type deadlineWaitTracer struct {
	vm.Tracer
	deadline time.Time
	waited   bool
}

func (d *deadlineWaitTracer) CaptureState(pc uint64, op vm.OpCode, energy, cost uint64, scope *vm.ScopeContext, rData []byte, depth int, err error) {
	if !d.waited {
		d.waited = true
		if rem := time.Until(d.deadline); rem > 0 {
			time.Sleep(rem + 2*time.Millisecond)
		}
	}
	d.Tracer.CaptureState(pc, op, energy, cost, scope, rData, depth, err)
}

func TestTraceTransactionContext_PropagatesTraceTimeout(t *testing.T) {
	b, block, contracts, _ := newMultiTxTraceBackend(t)
	callTracer := "callTracer"
	txHash := block.Transactions()[0].Hash()
	// 1. Direct ProcessBlockTracedContext against an infinite-loop bytecode
	// with a live deadline enters VMActuator.executeTrigger -> vm.Interpreter.Run
	// and proves V1: VMActuator propagates vm.ErrTraceTimeout rather than
	// swallowing it into ContractRet. Waiting past the deadline on the first
	// traced opcode guarantees the interpreter hits ErrTraceTimeout on step 256
	// instead of racing OUT_OF_ENERGY on fast CPUs.
	_, storedBlock, txIndex, ok, err := rawdb.ReadTransactionByHashStrict(b.chain.chaindb, txHash[:])
	if err != nil || !ok {
		t.Fatalf("ReadTransactionByHashStrict: ok=%v err=%v", ok, err)
	}
	parentNum := storedBlock.Number() - 1
	session, err := b.archiveStateAt(parentNum, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	parentRoot, err := b.archiveExecutionRoot(parentNum, session)
	if err != nil {
		t.Fatal(err)
	}
	statedbCopy, err := b.archiveExecutionState(parentRoot, parentNum, session.reader, parentNum)
	if err != nil {
		t.Fatal(err)
	}
	statedbCopy.SetCode(contracts[0], []byte{byte(vm.JUMPDEST), byte(vm.PUSH1), 0x00, byte(vm.JUMP)})
	dp, err := b.executionDynamicPropertiesStrict(statedbCopy, storedBlock)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := tracers.New(&tracers.TraceConfig{Tracer: &callTracer})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(50 * time.Millisecond)
	shortCtx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	waitTracer := &deadlineWaitTracer{Tracer: tr, deadline: deadline}
	_, perr := ProcessBlockTracedContext(shortCtx, statedbCopy, dp, storedBlock, b.chain.vmKV(b.chain.buffer),
		b.chain.ActiveWitnesses(), b.chain.GenesisTimestamp(), b.chain.Config().EnergyLimitForkBlockNum(),
		false, b.chain.versionPassCache, txIndex, waitTracer, b.chain.effectiveGenesisHash())
	if !waitTracer.waited {
		t.Fatalf("expected trace deadline test to enter vm.Interpreter.Run before timing out (err=%v)", perr)
	}
	if !errors.Is(perr, vm.ErrTraceTimeout) {
		t.Fatalf("ProcessBlockTracedContext(live loop) err = %v, want vm.ErrTraceTimeout (V1)", perr)
	}

	// 2. End-to-end TraceTransactionContext also aborts cleanly on expired context.
	expiredCtx, expiredCancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer expiredCancel()
	_, err = b.TraceTransactionContext(expiredCtx, txHash, &tracers.TraceConfig{Tracer: &callTracer})
	if !errors.Is(err, vm.ErrTraceTimeout) && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("TraceTransactionContext(expired) err = %v, want timeout error", err)
	}
}

func TestTraceCallContext_BlockOverridesAndFlatCallTracer(t *testing.T) {
	b, _, contracts, _ := newMultiTxTraceBackend(t)
	target := contracts[0]
	caller := tcommon.Address{0x41, 0xaa}

	// Bytecode reads all overridden block context opcodes and returns 6 * 32 = 192 bytes:
	//   [0..32)   NUMBER
	//   [32..64)  TIMESTAMP
	//   [64..96)  COINBASE
	//   [96..128) DIFFICULTY (0x44)
	//   [128..160) GASLIMIT (0x45)
	//   [160..192) BLOCKHASH(NUMBER - 1)
	// Also reads BASEFEE (0x48) if London is active; test BASEFEE in a second call
	// with dp.AllowTvmLondon enabled or verify via GASPRICE/BASEFEE.
	probeCode := []byte{
		byte(vm.NUMBER), byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.TIMESTAMP), byte(vm.PUSH1), 0x20, byte(vm.MSTORE),
		byte(vm.COINBASE), byte(vm.PUSH1), 0x40, byte(vm.MSTORE),
		byte(vm.DIFFICULTY), byte(vm.PUSH1), 0x60, byte(vm.MSTORE),
		byte(vm.GASLIMIT), byte(vm.PUSH1), 0x80, byte(vm.MSTORE),
		byte(vm.PUSH1), 0x01, byte(vm.NUMBER), byte(vm.SUB), byte(vm.BLOCKHASH), byte(vm.PUSH1), 0xa0, byte(vm.MSTORE),
		byte(vm.PUSH1), 0xc0, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	}
	probeCodeHex := "0x" + hex.EncodeToString(probeCode)

	numHex := "0x100"       // 256
	timeHex := "0x65432100" // 1698898176 seconds
	coinbaseAddr := tcommon.Address{0x41, 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c}
	coinbaseHex := "0x" + coinbaseAddr.Hex()
	randomHex := "0x1111111111111111111111111111111111111111111111111111111111111111"
	gasLimitHex := "0x1c9c380" // 30_000_000
	baseFeeHex := "0x1a4"      // 420 sun
	prevHashHex := "0xabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcd"

	flatTracer := "flatCallTracer"
	res, err := b.TraceCallContext(context.Background(), &caller, &target, nil, 0, nil, &tracers.TraceConfig{
		Tracer: &flatTracer,
		StateOverrides: map[string]tracers.OverrideAccount{
			"0x" + target.Hex(): {Code: &probeCodeHex},
		},
		BlockOverrides: &tracers.BlockOverrides{
			Number:       &numHex,
			Time:         &timeHex,
			FeeRecipient: &coinbaseHex,
			Random:       &randomHex,
			GasLimit:     &gasLimitHex,
			BaseFee:      &baseFeeHex,
			BlockHashes: map[string]string{
				"0xff": prevHashHex,
			},
		},
	})
	if err != nil {
		t.Fatalf("TraceCallContext(blockOverrides + flatCallTracer): %v", err)
	}
	frames, ok := res.([]tracers.FlatCallFrame)
	if !ok || len(frames) != 1 || frames[0].Result == nil {
		t.Fatalf("unexpected flatCallTracer result: %#v", res)
	}
	outBytes, err := hex.DecodeString(strings.TrimPrefix(frames[0].Result.Output, "0x"))
	if err != nil || len(outBytes) != 192 {
		t.Fatalf("decoded output len=%d err=%v", len(outBytes), err)
	}
	if got := tcommon.BytesToHash(outBytes[0:32]); got != tcommon.BytesToHash([]byte{0x01, 0x00}) {
		t.Fatalf("NUMBER override = %x, want 0x100", got)
	}
	if got := tcommon.BytesToHash(outBytes[32:64]); got != tcommon.BytesToHash([]byte{0x65, 0x43, 0x21, 0x00}) {
		t.Fatalf("TIMESTAMP override = %x, want 0x65432100", got)
	}
	if got := tcommon.BytesToHash(outBytes[64:96]); got != tcommon.BytesToHash(coinbaseAddr[:]) {
		t.Fatalf("COINBASE override = %x, want %x", got, coinbaseAddr[:])
	}
	if got := tcommon.BytesToHash(outBytes[96:128]); got != tcommon.HexToHash(strings.TrimPrefix(randomHex, "0x")) {
		t.Fatalf("DIFFICULTY/RANDOM override = %x, want %s", got, randomHex)
	}
	if got := tcommon.BytesToHash(outBytes[128:160]); got != tcommon.BytesToHash([]byte{0x01, 0xc9, 0xc3, 0x80}) {
		t.Fatalf("GASLIMIT override = %x, want 0x1c9c380", got)
	}
	if got := tcommon.BytesToHash(outBytes[160:192]); got != tcommon.HexToHash(strings.TrimPrefix(prevHashHex, "0x")) {
		t.Fatalf("BLOCKHASH override = %x, want %s", got, prevHashHex)
	}

	// Verify baseFee override updates DynamicProperties energy_fee for BASEFEE/GASPRICE.
	testDP := state.NewDynamicProperties()
	testNum, testTime := uint64(1), int64(1000)
	var testCB tcommon.Address
	if _, err := applyTraceBlockOverrides(&tracers.BlockOverrides{BaseFeePerGas: &baseFeeHex}, testDP, &testNum, &testTime, &testCB); err != nil {
		t.Fatalf("applyTraceBlockOverrides(baseFeePerGas): %v", err)
	}
	if got := testDP.EnergyFee(); got != 420 {
		t.Fatalf("EnergyFee after baseFeePerGas override = %d, want 420", got)
	}

	// Verify conflicting aliases are rejected cleanly.
	otherCoinbase := "0x" + caller.Hex()
	if _, err := b.TraceCallContext(context.Background(), &caller, &target, nil, 0, nil, &tracers.TraceConfig{
		Tracer: &flatTracer,
		BlockOverrides: &tracers.BlockOverrides{
			Coinbase:     &coinbaseHex,
			FeeRecipient: &otherCoinbase,
		},
	}); err == nil {
		t.Fatal("expected error for conflicting coinbase and feeRecipient")
	}
	otherFee := "0x100"
	if _, err := b.TraceCallContext(context.Background(), &caller, &target, nil, 0, nil, &tracers.TraceConfig{
		Tracer: &flatTracer,
		BlockOverrides: &tracers.BlockOverrides{
			BaseFee:       &baseFeeHex,
			BaseFeePerGas: &otherFee,
		},
	}); err == nil {
		t.Fatal("expected error for conflicting baseFee and baseFeePerGas")
	}
	otherDiff := "999"
	if _, err := b.TraceCallContext(context.Background(), &caller, &target, nil, 0, nil, &tracers.TraceConfig{
		Tracer: &flatTracer,
		BlockOverrides: &tracers.BlockOverrides{
			Random:     &randomHex,
			Difficulty: &otherDiff,
		},
	}); err == nil {
		t.Fatal("expected error for conflicting random and difficulty")
	}
}

func TestTraceTransactionContext_IntraBlockAsOfTxNumDifferentialAndFallback(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	owner := testProcessorAddr(1)
	counterAddr := testProcessorAddr(0x88)
	witness := testProcessorAddr(0xF0)

	genesis := &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: owner, Balance: 100_000_000_000},
			{Address: witness, Balance: 1_000_000},
		},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts": 1,
			"witness_pay_per_block":       16_000_000,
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
		t.Fatal(err)
	}
	statedb.CreateAccount(counterAddr, corepb.AccountType_Contract)
	statedb.SetContract(counterAddr, &contractpb.SmartContract{
		OriginAddress:   owner.Bytes(),
		ContractAddress: counterAddr.Bytes(),
	})
	// Shared counter contract: slot0 = slot0 + 1; return slot0 (32 bytes).
	// PUSH1 00 SLOAD PUSH1 01 ADD DUP1 PUSH1 00 SSTORE PUSH1 00 MSTORE PUSH1 20 PUSH1 00 RETURN
	counterCode := []byte{
		byte(vm.PUSH1), 0x00, byte(vm.SLOAD),
		byte(vm.PUSH1), 0x01, byte(vm.ADD),
		byte(vm.DUP1),
		byte(vm.PUSH1), 0x00, byte(vm.SSTORE),
		byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	}
	statedb.SetCode(counterAddr, counterCode)
	newRoot, err := commitGenesisFixture(t, diskdb, statedb)
	if err != nil {
		t.Fatal(err)
	}
	rawdb.WriteGenesisStateRoot(diskdb, newRoot)
	rawdb.WriteBlockStateRoot(diskdb, genesisHash, newRoot)

	bc, err := NewBlockChain(diskdb, sdb, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bc.Close() })

	// Block 1: three dependent calls to counterAddr (slot0: 0->1, 1->2, 2->3).
	pool1 := txpool.New()
	for i := 0; i < 3; i++ {
		tx := makeTestTriggerTx(1, counterAddr, []byte{byte(i + 1)})
		tx.Proto().RawData.Timestamp = int64(i + 1)
		tx.Proto().RawData.FeeLimit = 100_000_000
		if err := pool1.Add(tx); err != nil {
			t.Fatalf("pool1.Add(%d): %v", i, err)
		}
	}
	res1, err := BuildBlock(bc, pool1, witness, 3000)
	if err != nil {
		t.Fatalf("BuildBlock(1): %v", err)
	}
	if len(res1.Block.Transactions()) != 3 {
		t.Fatalf("block 1 tx count = %d, want 3", len(res1.Block.Transactions()))
	}
	if err := bc.InsertBlock(res1.Block); err != nil {
		t.Fatalf("InsertBlock(1): %v", err)
	}

	b := &TronBackend{chain: bc}

	referencePrefixTrace := func(t *testing.T, blk *types.Block, txIdx int, traceCfg *tracers.TraceConfig) []byte {
		t.Helper()
		parentNum := blk.Number() - 1
		session, err := b.archiveStateAt(parentNum, context.Background())
		if err != nil {
			t.Fatalf("archiveStateAt(%d): %v", parentNum, err)
		}
		defer session.Close()
		parentRoot, err := b.archiveExecutionRoot(parentNum, session)
		if err != nil {
			t.Fatalf("archiveExecutionRoot(%d): %v", parentNum, err)
		}
		sdbCopy, err := b.archiveExecutionState(parentRoot, parentNum, session.reader, parentNum)
		if err != nil {
			t.Fatalf("archiveExecutionState(%d): %v", parentNum, err)
		}
		parentBlock := bc.GetBlockByNumber(parentNum)
		if parentBlock == nil {
			t.Fatalf("GetBlockByNumber(%d) = nil", parentNum)
		}
		dp, err := b.executionDynamicPropertiesStrict(sdbCopy, parentBlock)
		if err != nil {
			t.Fatalf("executionDynamicPropertiesStrict: %v", err)
		}
		tr, err := tracers.New(traceCfg)
		if err != nil {
			t.Fatalf("tracers.New: %v", err)
		}
		if _, err := ProcessBlockTracedContext(context.Background(), sdbCopy, dp, blk, b.chain.vmKV(b.chain.buffer),
			b.chain.ActiveWitnesses(), b.chain.GenesisTimestamp(), b.chain.Config().EnergyLimitForkBlockNum(),
			false, b.chain.versionPassCache, txIdx, tr, b.chain.effectiveGenesisHash()); err != nil {
			t.Fatalf("ProcessBlockTracedContext: %v", err)
		}
		res, err := tr.GetResult()
		if err != nil {
			t.Fatalf("reference GetResult: %v", err)
		}
		raw, err := json.Marshal(res)
		if err != nil {
			t.Fatalf("json.Marshal(ref): %v", err)
		}
		return raw
	}

	callName := "callTracer"
	flatName := "flatCallTracer"
	prestateName := "prestateTracer"
	traceConfigs := []struct {
		name string
		cfg  *tracers.TraceConfig
	}{
		{"structLogger", &tracers.TraceConfig{}},
		{"callTracer", &tracers.TraceConfig{Tracer: &callName}},
		{"flatCallTracer", &tracers.TraceConfig{Tracer: &flatName, TracerConfig: json.RawMessage(`{"convertParityErrors":true}`)}},
		{"prestateDiff", &tracers.TraceConfig{Tracer: &prestateName, TracerConfig: json.RawMessage(`{"diffMode":true}`)}},
	}

	verifyBlock1Traces := func(t *testing.T, phase string) {
		t.Helper()
		for _, txIdx := range []int{1, 2} {
			txHash := res1.Block.Transactions()[txIdx].Hash()
			for _, tc := range traceConfigs {
				hitsBefore := traceTxAsOfJumpHitsCounter.Snapshot().Count()
				got, err := b.TraceTransactionContext(context.Background(), txHash, tc.cfg)
				if err != nil {
					t.Fatalf("%s tx %d (%s): %v", phase, txIdx, tc.name, err)
				}
				if traceTxAsOfJumpHitsCounter.Snapshot().Count() != hitsBefore+1 {
					t.Fatalf("%s tx %d (%s): expected intra-block AsOf(txNum) jump hit (before=%d after=%d)",
						phase, txIdx, tc.name, hitsBefore, traceTxAsOfJumpHitsCounter.Snapshot().Count())
				}
				gotJSON, err := json.Marshal(got)
				if err != nil {
					t.Fatalf("json.Marshal(got): %v", err)
				}
				wantJSON := referencePrefixTrace(t, res1.Block, txIdx, tc.cfg)
				if string(gotJSON) != string(wantJSON) {
					t.Fatalf("%s tx %d (%s) mismatch:\ngot:  %s\nwant: %s", phase, txIdx, tc.name, gotJSON, wantJSON)
				}
			}
			// Sanity-check exact intra-block counter return value via callTracer.
			res, err := b.TraceTransactionContext(context.Background(), txHash, &tracers.TraceConfig{Tracer: &callName})
			if err != nil {
				t.Fatal(err)
			}
			wantOut := "0x000000000000000000000000000000000000000000000000000000000000000" + string(rune('1'+txIdx))
			if frame := res.(*tracers.CallFrame); frame.Output != wantOut {
				t.Fatalf("%s tx %d output = %q, want %q", phase, txIdx, frame.Output, wantOut)
			}
		}
	}

	// Phase 1: Block 1 is HEAD (rolling back intra-block txs from live head).
	verifyBlock1Traces(t, "head-block")

	// Phase 2: Commit Block 2 on top (mutating slot0 3->4), so Block 1 is now archived below HEAD.
	pool2 := txpool.New()
	tx2 := makeTestTriggerTx(2, counterAddr, []byte{0x99})
	tx2.Proto().RawData.Timestamp = 100
	tx2.Proto().RawData.FeeLimit = 100_000_000
	if err := pool2.Add(tx2); err != nil {
		t.Fatal(err)
	}
	res2, err := BuildBlock(bc, pool2, witness, 6000)
	if err != nil {
		t.Fatalf("BuildBlock(2): %v", err)
	}
	if err := bc.InsertBlock(res2.Block); err != nil {
		t.Fatalf("InsertBlock(2): %v", err)
	}
	verifyBlock1Traces(t, "historical-block")

	// Phase 3: Corrupt canonical TransactionRet fee for block 1 tx 2 and verify
	// receipt verification fails closed -> increments fallback counter -> still
	// returns the exact prefix-replayed trace.
	infos, ok, err := rawdb.ReadTransactionInfosByBlockStrict(bc.chaindb, 1)
	if err != nil || !ok || len(infos) != 3 {
		t.Fatalf("ReadTransactionInfosByBlockStrict(1): ok=%v len=%d err=%v", ok, len(infos), err)
	}
	infos[2].Fee += 12345
	if err := rawdb.WriteTransactionInfosByBlock(bc.db, 1, infos); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock(corrupt): %v", err)
	}
	fallbacksBefore := traceTxAsOfJumpFallbacksCounter.Snapshot().Count()
	tx2Hash := res1.Block.Transactions()[2].Hash()
	gotFallback, err := b.TraceTransactionContext(context.Background(), tx2Hash, &tracers.TraceConfig{Tracer: &callName})
	if err != nil {
		t.Fatalf("TraceTransactionContext(fallback): %v", err)
	}
	if traceTxAsOfJumpFallbacksCounter.Snapshot().Count() != fallbacksBefore+1 {
		t.Fatalf("expected fallback counter increment on receipt mismatch (before=%d after=%d)",
			fallbacksBefore, traceTxAsOfJumpFallbacksCounter.Snapshot().Count())
	}
	gotJSON, _ := json.Marshal(gotFallback)
	wantJSON := referencePrefixTrace(t, res1.Block, 2, &tracers.TraceConfig{Tracer: &callName})
	if string(gotJSON) != string(wantJSON) {
		t.Fatalf("fallback trace mismatch:\ngot:  %s\nwant: %s", gotJSON, wantJSON)
	}
}

// TestTraceTransaction_AsOfTxNum_OriginEnergyOneSlotAndNonVMError reproduces
// the mainnet USDT 1-slot origin-energy recovery pattern and non-VM tracer
// error path:
//  1. Passing parentBlock (not block) to executionDynamicPropertiesStrictFromKV
//     keeps prevBlockHeadSlot aligned with canonical applyBlock so contract
//     origin accounts that recover energy per slot do not gain phantom energy
//     on subsequent intra-block transactions and trigger AsOf(txNum) fallback.
//  2. When ProcessBlockTracedFromContext succeeds and matches canonical
//     TransactionInfo, a tracer.GetResult() error on a non-VM TransferContract
//     is surfaced directly instead of falling back to full-prefix replay.
func TestTraceTransaction_AsOfTxNum_OriginEnergyOneSlotAndNonVMError(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	cfg := *params.MainnetChainConfig
	cfg.HistoryEnabled = true
	cfg.HistoryMode = params.HistoryModeArchive

	caller := testProcessorAddr(1)
	origin := testProcessorAddr(2)
	recipient := testProcessorAddr(3)
	witness := testProcessorAddr(0x0b)
	contractAddr := testProcessorAddr(0x88)

	genesis := &params.Genesis{
		Config:    &cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: caller, Balance: 100_000_000_000},
			{Address: origin, Balance: 100_000_000_000},
			{Address: recipient, Balance: 1_000_000},
			{Address: witness, Balance: 1_000_000},
		},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts": 1,
			"witness_pay_per_block":       16_000_000,
			"next_maintenance_time":       1<<62 - 1,
			"total_energy_limit":          57_600,
			"total_energy_current_limit":  57_600,
			"total_energy_weight":         10_000,
		},
	}
	_, genesisHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		t.Fatal(err)
	}
	root := rawdb.ReadGenesisStateRoot(diskdb)
	statedb, err := state.New(root, sdb)
	if err != nil {
		t.Fatal(err)
	}
	// Seed origin with 10,000 TRX frozen for energy (= 57,600 energy limit),
	// 100% used at slot 0. Every 1 slot recovers 57600 - floor(57600*28799/28800) = 2 energy.
	statedb.FreezeV1Energy(origin, 10_000_000_000, 1<<60)
	statedb.SetEnergyUsage(origin, 57_600)
	statedb.SetLatestConsumeTimeForEnergy(origin, 0)

	statedb.CreateAccount(contractAddr, corepb.AccountType_Contract)
	statedb.SetContract(contractAddr, &contractpb.SmartContract{
		OriginAddress:              origin.Bytes(),
		ContractAddress:            contractAddr.Bytes(),
		ConsumeUserResourcePercent: 30,
		OriginEnergyLimit:          10_000_000,
	})
	// Simple state-mutating contract: slot0 = slot0 + 1; return slot0.
	code := []byte{
		byte(vm.PUSH1), 0x00, byte(vm.SLOAD),
		byte(vm.PUSH1), 0x01, byte(vm.ADD),
		byte(vm.DUP1),
		byte(vm.PUSH1), 0x00, byte(vm.SSTORE),
		byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	}
	statedb.SetCode(contractAddr, code)
	newRoot, err := commitGenesisFixture(t, diskdb, statedb)
	if err != nil {
		t.Fatal(err)
	}
	rawdb.WriteGenesisStateRoot(diskdb, newRoot)
	rawdb.WriteBlockStateRoot(diskdb, genesisHash, newRoot)

	bc, err := NewBlockChain(diskdb, sdb, &cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bc.Close() })

	// Block 1 at timestamp 3000 (slot 1), empty — advances parentBlock to slot 1
	// while origin still has LatestConsumeTimeForEnergy=0.
	res1, err := BuildBlock(bc, txpool.New(), witness, 3000)
	if err != nil {
		t.Fatalf("BuildBlock(1): %v", err)
	}
	if err := bc.InsertBlock(res1.Block); err != nil {
		t.Fatalf("InsertBlock(1): %v", err)
	}

	// Block 2 at timestamp 6000 (slot 2): prevBlockTime=3000 (slot 1).
	// Include two contract triggers (origin recovers 2 energy on the first
	// trigger and 0 on the second) plus a native TransferContract (FeeLimit=0
	// so txpool orders it after both high-FeeLimit triggers).
	pool2 := txpool.New()
	txTrigA := makeTestTriggerTx(1, contractAddr, []byte{0x01})
	txTrigA.Proto().RawData.Timestamp = 10
	txTrigA.Proto().RawData.FeeLimit = 100_000_000
	txTrigB := makeTestTriggerTx(1, contractAddr, []byte{0x02})
	txTrigB.Proto().RawData.Timestamp = 20
	txTrigB.Proto().RawData.FeeLimit = 100_000_000
	txXfer := makeTestTransferTx(1, 3, 1_000)
	txXfer.Proto().RawData.Timestamp = 30
	for _, tx := range []*types.Transaction{txTrigA, txTrigB, txXfer} {
		if err := pool2.Add(tx); err != nil {
			t.Fatalf("pool2.Add: %v", err)
		}
	}
	res2, err := BuildBlock(bc, pool2, witness, 6000)
	if err != nil {
		t.Fatalf("BuildBlock(2): %v", err)
	}
	blk2 := res2.Block
	if len(blk2.Transactions()) != 3 {
		t.Fatalf("block 2 tx count = %d, want 3", len(blk2.Transactions()))
	}
	if err := bc.InsertBlock(blk2); err != nil {
		t.Fatalf("InsertBlock(2): %v", err)
	}

	var trigIndices []int
	xferIdx := -1
	for i, tx := range blk2.Transactions() {
		switch tx.ContractType() {
		case corepb.Transaction_Contract_TriggerSmartContract:
			trigIndices = append(trigIndices, i)
		case corepb.Transaction_Contract_TransferContract:
			xferIdx = i
		}
	}
	if len(trigIndices) != 2 || xferIdx <= 0 {
		t.Fatalf("unexpected tx ordering in block 2: trigIndices=%v xferIdx=%d", trigIndices, xferIdx)
	}
	firstTrigIdx, secondTrigIdx := trigIndices[0], trigIndices[1]
	secondTrigHash := blk2.Transactions()[secondTrigIdx].Hash()
	xferHash := blk2.Transactions()[xferIdx].Hash()

	infos, ok, err := rawdb.ReadTransactionInfosByBlockStrict(bc.chaindb, 2)
	if err != nil || !ok || len(infos) != 3 {
		t.Fatalf("ReadTransactionInfosByBlockStrict(2): ok=%v len=%d err=%v", ok, len(infos), err)
	}
	if got := infos[firstTrigIdx].GetReceipt().GetOriginEnergyUsage(); got <= 0 {
		t.Fatalf("first trigger (idx=%d) origin_energy_usage = %d, want > 0 (1-slot recovery)", firstTrigIdx, got)
	}
	if got := infos[secondTrigIdx].GetReceipt().GetOriginEnergyUsage(); got != 0 {
		t.Fatalf("second trigger (idx=%d) origin_energy_usage = %d, want 0 (already consumed at slot 1)", secondTrigIdx, got)
	}

	b := &TronBackend{chain: bc}

	// 1) Second trigger must hit AsOf(txNum) directly with zero fallback (would fail closed
	//    with +2 phantom origin energy if dpJump wrongly used block 2's timestamp).
	flatName := "flatCallTracer"
	hitsBefore := traceTxAsOfJumpHitsCounter.Snapshot().Count()
	fallbacksBefore := traceTxAsOfJumpFallbacksCounter.Snapshot().Count()
	res, err := b.TraceTransactionContext(context.Background(), secondTrigHash, &tracers.TraceConfig{Tracer: &flatName})
	if err != nil {
		t.Fatalf("TraceTransactionContext(second trigger, flatCallTracer): %v", err)
	}
	if traceTxAsOfJumpHitsCounter.Snapshot().Count() != hitsBefore+1 {
		t.Fatalf("second trigger expected AsOf(txNum) hit (hits %d -> %d, fallbacks %d -> %d)",
			hitsBefore, traceTxAsOfJumpHitsCounter.Snapshot().Count(),
			fallbacksBefore, traceTxAsOfJumpFallbacksCounter.Snapshot().Count())
	}
	if traceTxAsOfJumpFallbacksCounter.Snapshot().Count() != fallbacksBefore {
		t.Fatalf("second trigger unexpectedly incremented fallback counter (%d -> %d)",
			fallbacksBefore, traceTxAsOfJumpFallbacksCounter.Snapshot().Count())
	}
	frames, ok := res.([]tracers.FlatCallFrame)
	if !ok || len(frames) != 1 || frames[0].Result == nil || frames[0].Result.Output != "0x0000000000000000000000000000000000000000000000000000000000000002" {
		t.Fatalf("unexpected second trigger flatCallTracer output: %#v", res)
	}

	// 2) TransferContract with flatCallTracer must return the tracer's error
	//    directly from AsOf(txNum) without falling back to full-prefix replay.
	hitsBefore = traceTxAsOfJumpHitsCounter.Snapshot().Count()
	fallbacksBefore = traceTxAsOfJumpFallbacksCounter.Snapshot().Count()
	if _, err := b.TraceTransactionContext(context.Background(), xferHash, &tracers.TraceConfig{Tracer: &flatName}); err == nil {
		t.Fatal("expected flatCallTracer error on non-VM TransferContract")
	}
	if traceTxAsOfJumpHitsCounter.Snapshot().Count() != hitsBefore+1 {
		t.Fatalf("non-VM TransferContract expected AsOf(txNum) hit without fallback (hits %d -> %d, fallbacks %d -> %d)",
			hitsBefore, traceTxAsOfJumpHitsCounter.Snapshot().Count(),
			fallbacksBefore, traceTxAsOfJumpFallbacksCounter.Snapshot().Count())
	}
	if traceTxAsOfJumpFallbacksCounter.Snapshot().Count() != fallbacksBefore {
		t.Fatalf("non-VM TransferContract unexpectedly fell back to full-prefix replay (%d -> %d)",
			fallbacksBefore, traceTxAsOfJumpFallbacksCounter.Snapshot().Count())
	}

	// 3) TraceBlockContext on block 2 must also match canonical execution cleanly.
	blockTraces, err := b.TraceBlockContext(context.Background(), blk2, &tracers.TraceConfig{Tracer: &flatName})
	if err != nil {
		t.Fatalf("TraceBlockContext(2): %v", err)
	}
	if len(blockTraces) != 3 || blockTraces[firstTrigIdx].Error != "" || blockTraces[secondTrigIdx].Error != "" {
		t.Fatalf("unexpected TraceBlockContext(2) results: %+v", blockTraces)
	}
}

// TestTraceTransaction_AsOfTxNum_AncientExternalLogsPinnedView verifies that
// pinned snapshot archive views (used on Pebble-backed nodes) attach cold
// EventLogReader sidecars so intra-block AsOf(txNum) tracing hits on Ancient V2
// blocks whose receipts externalize event logs into cold segments instead of
// silently falling back to full-prefix block replay.
func TestTraceTransaction_AsOfTxNum_AncientExternalLogsPinnedView(t *testing.T) {
	diskdb, err := pebbledb.New(t.TempDir(), 16, 16, "", false, pebbledb.DefaultOptions())
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}
	defer diskdb.Close()

	fz, err := rawdbfreezer.NewFreezer(t.TempDir(), "", false, 2049, chainfreezer.FreezerTableSet())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	defer fz.Close()

	sdb := state.NewDatabase(rawdb.WrapKeyValueStore(diskdb))
	cfg := *params.MainnetChainConfig
	cfg.HistoryEnabled = true

	caller := testProcessorAddr(1)
	origin := testProcessorAddr(2)
	recipient := testProcessorAddr(3)
	witness := testProcessorAddr(0x0b)
	contractAddr := testProcessorAddr(0x89)

	genesis := &params.Genesis{
		Config:    &cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: caller, Balance: 100_000_000_000},
			{Address: origin, Balance: 100_000_000_000},
			{Address: recipient, Balance: 1_000_000},
			{Address: witness, Balance: 1_000_000},
		},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts": 1,
			"witness_pay_per_block":       16_000_000,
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
		t.Fatal(err)
	}
	statedb.CreateAccount(contractAddr, corepb.AccountType_Contract)
	statedb.SetContract(contractAddr, &contractpb.SmartContract{
		OriginAddress:              origin.Bytes(),
		ContractAddress:            contractAddr.Bytes(),
		ConsumeUserResourcePercent: 100,
	})
	// Increment slot 0, emit a 256-byte LOG1 event (large enough to guarantee
	// Ancient V2 external log splitting), and return the incremented slot value.
	code := []byte{
		byte(vm.PUSH1), 0x00, byte(vm.SLOAD),
		byte(vm.PUSH1), 0x01, byte(vm.ADD),
		byte(vm.DUP1),
		byte(vm.PUSH1), 0x00, byte(vm.SSTORE),
		byte(vm.DUP1),
		byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.DUP1),
		byte(vm.PUSH1), 0xe0, byte(vm.MSTORE),
		byte(vm.PUSH1), 0xaa, // topic0
		byte(vm.PUSH2), 0x01, 0x00, // size = 256 bytes
		byte(vm.PUSH1), 0x00, // offset = 0
		byte(vm.LOG1),
		byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	}
	statedb.SetCode(contractAddr, code)
	newRoot, err := commitGenesisFixture(t, diskdb, statedb)
	if err != nil {
		t.Fatal(err)
	}
	rawdb.WriteGenesisStateRoot(diskdb, newRoot)
	rawdb.WriteBlockStateRoot(diskdb, genesisHash, newRoot)

	bc, err := NewBlockChainWithAncient(diskdb, sdb, &cfg, rawdb.NewFreezerReader(fz))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bc.Close() })

	res1, err := BuildBlock(bc, txpool.New(), witness, 3000)
	if err != nil {
		t.Fatalf("BuildBlock(1): %v", err)
	}
	if err := bc.InsertBlock(res1.Block); err != nil {
		t.Fatalf("InsertBlock(1): %v", err)
	}

	pool2 := txpool.New()
	txTrigA := makeTestTriggerTx(1, contractAddr, []byte{0x01})
	txTrigA.Proto().RawData.Timestamp = 10
	txTrigA.Proto().RawData.FeeLimit = 100_000_000
	txTrigB := makeTestTriggerTx(1, contractAddr, []byte{0x02})
	txTrigB.Proto().RawData.Timestamp = 20
	txTrigB.Proto().RawData.FeeLimit = 100_000_000
	txXfer := makeTestTransferTx(1, 3, 1_000)
	txXfer.Proto().RawData.Timestamp = 30
	for _, tx := range []*types.Transaction{txTrigA, txTrigB, txXfer} {
		if err := pool2.Add(tx); err != nil {
			t.Fatalf("pool2.Add: %v", err)
		}
	}
	res2, err := BuildBlock(bc, pool2, witness, 6000)
	if err != nil {
		t.Fatalf("BuildBlock(2): %v", err)
	}
	blk2 := res2.Block
	if err := bc.InsertBlock(blk2); err != nil {
		t.Fatalf("InsertBlock(2): %v", err)
	}
	res3, err := BuildBlock(bc, txpool.New(), witness, 9000)
	if err != nil {
		t.Fatalf("BuildBlock(3): %v", err)
	}
	if err := bc.InsertBlock(res3.Block); err != nil {
		t.Fatalf("InsertBlock(3): %v", err)
	}

	var trigIndices []int
	xferIdx := -1
	for i, tx := range blk2.Transactions() {
		switch tx.ContractType() {
		case corepb.Transaction_Contract_TriggerSmartContract:
			trigIndices = append(trigIndices, i)
		case corepb.Transaction_Contract_TransferContract:
			xferIdx = i
		}
	}
	if len(trigIndices) != 2 || xferIdx <= 0 {
		t.Fatalf("unexpected tx ordering in block 2: trigIndices=%v xferIdx=%d", trigIndices, xferIdx)
	}
	secondTrigIdx := trigIndices[1]
	secondTrigHash := blk2.Transactions()[secondTrigIdx].Hash()
	xferHash := blk2.Transactions()[xferIdx].Hash()

	// Build a real V8 cold event-log segment for block 2, then freeze blocks 0..2
	// into Ancient V2 with externalized receipt logs and delete hot tib-2.
	snapDir := t.TempDir()
	if _, err := statesnapshots.NewAggregator(snapDir).BuildEventLogs(bc.ChainDB(), 2, 2); err != nil {
		t.Fatalf("BuildEventLogs: %v", err)
	}
	if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
		for _, blk := range []*types.Block{bc.GetBlockByNumber(0), res1.Block, blk2} {
			blockRaw := rawdb.ReadBlockRaw(diskdb, blk.Number())
			if err := op.AppendRaw(rawdb.AncientBlocksTable, blk.Number(), blockRaw); err != nil {
				return err
			}
			txInfosRaw := rawdb.ReadTransactionInfosRaw(diskdb, blk.Number())
			if blk.Number() == 2 {
				compacted, cerr := rawdb.CompactAncientV2RecordWithExternalLogs(rawdb.AncientTxInfosTable, blk.Number(), txInfosRaw, blockRaw)
				if cerr != nil {
					return cerr
				}
				if len(compacted) >= len(txInfosRaw) {
					t.Fatalf("expected block 2 ancient receipts to externalize logs (raw=%d compacted=%d)", len(txInfosRaw), len(compacted))
				}
				txInfosRaw = compacted
			}
			if err := op.AppendRaw(rawdb.AncientTxInfosTable, blk.Number(), txInfosRaw); err != nil {
				return err
			}
			if err := op.AppendRaw(rawdb.AncientStateRootsTable, blk.Number(), rawdb.ReadBlockStateRootRaw(diskdb, blk.Hash())); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("ModifyAncients: %v", err)
	}
	if err := fz.Sync(); err != nil {
		t.Fatalf("fz.Sync: %v", err)
	}
	if err := rawdb.DeleteTransactionInfosByBlock(diskdb, 2); err != nil {
		t.Fatalf("DeleteTransactionInfosByBlock(2): %v", err)
	}

	verifyCache := statesnapshots.NewChainFreezerVerificationCache(snapDir)
	mgr, err := statesnapshots.OpenManagerWithChainVerificationCache(snapDir, verifyCache)
	if err != nil {
		t.Fatalf("OpenManagerWithChainVerificationCache: %v", err)
	}
	mgr.SetEventLogTxHashResolver(statesnapshots.NewChainDBEventLogTxHashResolver(bc.ChainDB()))
	bc.ChainDB().SetEventLogReader(mgr)

	b := &TronBackend{chain: bc}
	flatName := "flatCallTracer"

	assertAsOfHit := func(label string) {
		t.Helper()
		hitsBefore := traceTxAsOfJumpHitsCounter.Snapshot().Count()
		fallbacksBefore := traceTxAsOfJumpFallbacksCounter.Snapshot().Count()
		res, err := b.TraceTransactionContext(context.Background(), secondTrigHash, &tracers.TraceConfig{Tracer: &flatName})
		if err != nil {
			t.Fatalf("%s: TraceTransactionContext(second trigger): %v", label, err)
		}
		if traceTxAsOfJumpHitsCounter.Snapshot().Count() != hitsBefore+1 {
			t.Fatalf("%s: expected AsOf(txNum) hit on Ancient V2 external-log block (hits %d -> %d, fallbacks %d -> %d)",
				label, hitsBefore, traceTxAsOfJumpHitsCounter.Snapshot().Count(),
				fallbacksBefore, traceTxAsOfJumpFallbacksCounter.Snapshot().Count())
		}
		if traceTxAsOfJumpFallbacksCounter.Snapshot().Count() != fallbacksBefore {
			t.Fatalf("%s: unexpected fallback on Ancient V2 external-log block (%d -> %d)",
				label, fallbacksBefore, traceTxAsOfJumpFallbacksCounter.Snapshot().Count())
		}
		frames, ok := res.([]tracers.FlatCallFrame)
		if !ok || len(frames) != 1 || frames[0].Result == nil || frames[0].Result.Output != "0x0000000000000000000000000000000000000000000000000000000000000002" {
			t.Fatalf("%s: unexpected flatCallTracer output: %#v", label, res)
		}

		hitsBefore = traceTxAsOfJumpHitsCounter.Snapshot().Count()
		fallbacksBefore = traceTxAsOfJumpFallbacksCounter.Snapshot().Count()
		if _, err := b.TraceTransactionContext(context.Background(), xferHash, &tracers.TraceConfig{Tracer: &flatName}); err == nil {
			t.Fatalf("%s: expected flatCallTracer error on non-VM TransferContract", label)
		}
		if traceTxAsOfJumpHitsCounter.Snapshot().Count() != hitsBefore+1 || traceTxAsOfJumpFallbacksCounter.Snapshot().Count() != fallbacksBefore {
			t.Fatalf("%s: TransferContract expected AsOf(txNum) hit without fallback (hits %d -> %d, fallbacks %d -> %d)",
				label, hitsBefore, traceTxAsOfJumpHitsCounter.Snapshot().Count(),
				fallbacksBefore, traceTxAsOfJumpFallbacksCounter.Snapshot().Count())
		}
	}

	// (A) Production mainnet wiring: pinned snapshots.Manager via SetStateColdHistory.
	// The first trace authenticates the event-log companion once; subsequent pinned
	// traces must reuse the shared strong-fingerprint memory proof instead of
	// re-hashing the companion files from disk on every RPC.
	b.SetStateColdHistory(mgr)
	statsBefore := verifyCache.Stats()
	assertAsOfHit("pinned snapshots.Manager")
	statsAfter := verifyCache.Stats()
	if statsAfter.EventFullVerified != statsBefore.EventFullVerified+1 || statsAfter.EventPersistentHits != statsBefore.EventPersistentHits || statsAfter.EventMemoryHits <= statsBefore.EventMemoryHits {
		t.Fatalf("pinned AsOf(txNum) tracing did not reuse shared event-log verification cache: before=%+v after=%+v",
			statsBefore, statsAfter)
	}

	// (A2) Post-restart persistent proof: first pinned trace authenticates the
	// persistent companion checksums once; second pinned trace must hit memory.
	restartedCache := statesnapshots.NewChainFreezerVerificationCache(snapDir)
	restartedMgr, err := statesnapshots.OpenManagerWithChainVerificationCache(snapDir, restartedCache)
	if err != nil {
		t.Fatalf("OpenManagerWithChainVerificationCache(restarted): %v", err)
	}
	restartedMgr.SetEventLogTxHashResolver(statesnapshots.NewChainDBEventLogTxHashResolver(bc.ChainDB()))
	b.SetStateColdHistory(restartedMgr)
	rBefore := restartedCache.Stats()
	assertAsOfHit("restarted pinned snapshots.Manager")
	rAfter := restartedCache.Stats()
	if rAfter.EventPersistentHits != rBefore.EventPersistentHits+1 || rAfter.EventFullVerified != rBefore.EventFullVerified || rAfter.EventMemoryHits <= rBefore.EventMemoryHits {
		t.Fatalf("restarted pinned AsOf(txNum) tracing re-hashed on second trace: before=%+v after=%+v",
			rBefore, rAfter)
	}
	b.SetStateColdHistory(mgr)

	// (B) Inherited wiring: stateColdHistory == nil while ChainDB has EventLogReader.
	b.SetStateColdHistory(nil)
	assertAsOfHit("inherited ChainDB EventLogReader")

	// (C) Negative control: pinned cold manager with no manifest (typed-nil pin)
	// must stay manifest-isolated without panicking and still produce the exact
	// trace via fail-closed prefix replay.
	emptyMgr, err := statesnapshots.OpenManager(t.TempDir())
	if err != nil {
		t.Fatalf("OpenManager(empty): %v", err)
	}
	b.SetStateColdHistory(emptyMgr)
	hitsBefore := traceTxAsOfJumpHitsCounter.Snapshot().Count()
	res, err := b.TraceTransactionContext(context.Background(), secondTrigHash, &tracers.TraceConfig{Tracer: &flatName})
	if err != nil {
		t.Fatalf("empty pinned manager TraceTransactionContext: %v", err)
	}
	if traceTxAsOfJumpHitsCounter.Snapshot().Count() != hitsBefore {
		t.Fatalf("empty pinned manager unexpectedly bypassed manifest isolation (hits %d -> %d)",
			hitsBefore, traceTxAsOfJumpHitsCounter.Snapshot().Count())
	}
	frames, ok := res.([]tracers.FlatCallFrame)
	if !ok || len(frames) != 1 || frames[0].Result == nil || frames[0].Result.Output != "0x0000000000000000000000000000000000000000000000000000000000000002" {
		t.Fatalf("empty pinned manager fallback output = %#v", res)
	}
}

func TestTraceCallManyChainsStateAcrossSequentialCalls(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	owner := testProcessorAddr(1)
	contractAddr := testProcessorAddr(0x88)
	// Bytecode: old = SLOAD(0); new = CALLDATALOAD(0); SSTORE(0, new); MSTORE(0, old); RETURN(0, 32)
	code := []byte{
		byte(vm.PUSH1), 0x00, byte(vm.SLOAD), // [old]
		byte(vm.PUSH1), 0x00, byte(vm.CALLDATALOAD), // [old, new]
		byte(vm.PUSH1), 0x00, byte(vm.SSTORE), // [old]
		byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	}
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: owner, Balance: 100_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: owner, VoteCount: 1000, URL: "http://w"},
		},
		DynamicProperties: map[string]int64{"allow_creation_of_contracts": 1},
	}
	_, genesisHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		t.Fatal(err)
	}
	root := rawdb.ReadGenesisStateRoot(diskdb)
	statedb, err := state.New(root, sdb)
	if err != nil {
		t.Fatal(err)
	}
	statedb.CreateAccount(contractAddr, corepb.AccountType_Contract)
	statedb.SetContract(contractAddr, &contractpb.SmartContract{
		OriginAddress:   owner.Bytes(),
		ContractAddress: contractAddr.Bytes(),
	})
	statedb.SetCode(contractAddr, code)
	newRoot, err := commitGenesisFixture(t, diskdb, statedb)
	if err != nil {
		t.Fatal(err)
	}
	rawdb.WriteGenesisStateRoot(diskdb, newRoot)
	rawdb.WriteBlockStateRoot(diskdb, genesisHash, newRoot)
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	b := NewTronBackend(bc, txpool.New())

	var arg1, arg2 [32]byte
	arg1[31] = 0x42
	arg2[31] = 0x99
	res, err := b.TraceCallManyContext(context.Background(), []jsonrpc.TraceCallManyItem{
		{From: &owner, To: contractAddr, Data: arg1[:], WantTrace: true, WantStateDiff: true},
		{From: &owner, To: contractAddr, Data: arg2[:], WantTrace: true, WantStateDiff: true},
	}, nil)
	if err != nil {
		t.Fatalf("TraceCallManyContext: %v", err)
	}
	if len(res) != 2 {
		t.Fatalf("len(res) = %d, want 2", len(res))
	}
	// Call 0 read initial 0x00 and wrote 0x42; Call 1 MUST observe 0x42!
	if hex.EncodeToString(res[0].Output) != strings.Repeat("0", 64) {
		t.Fatalf("call 0 output = %x, want 0x00..00", res[0].Output)
	}
	wantCall1 := strings.Repeat("0", 62) + "42"
	if hex.EncodeToString(res[1].Output) != wantCall1 {
		t.Fatalf("call 1 output = %x, want %s (state was not chained across trace_callMany!)", res[1].Output, wantCall1)
	}
}

func TestStructLoggerTraceTransactionSurfacesPreTargetReplayAbort(t *testing.T) {
	b, owner, contractAddr := newTraceBackend(t)
	defer b.chain.Close()

	// Build a 2-tx block where tx0 is a bogus transfer draining more than owner's balance
	// (inserted without execution so historical replay aborts at tx0 before tx1 ever runs!).
	badTransferAny, err := anypb.New(&contractpb.TransferContract{
		OwnerAddress: owner.Bytes(),
		ToAddress:    testProcessorAddr(2).Bytes(),
		Amount:       999_999_999_999,
	})
	if err != nil {
		t.Fatal(err)
	}
	badTx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp: 1000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: badTransferAny,
			}},
		},
	}
	trigAny, err := anypb.New(&contractpb.TriggerSmartContract{
		OwnerAddress:    owner.Bytes(),
		ContractAddress: contractAddr.Bytes(),
		Data:            []byte{0x01},
	})
	if err != nil {
		t.Fatal(err)
	}
	targetTx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp: 1001,
			FeeLimit:  100_000_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TriggerSmartContract,
				Parameter: trigAny,
			}},
		},
	}
	parent := b.chain.CurrentBlock()
	blk := types.NewBlockFromPB(&corepb.Block{
		Transactions: []*corepb.Transaction{badTx, targetTx},
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         int64(parent.Number() + 1),
				Timestamp:      3000,
				ParentHash:     parent.Hash().Bytes(),
				WitnessAddress: owner.Bytes(),
			},
		},
	})
	// Persist block directly so TraceResolvedTransactionContext replays from parent post-state.
	if err := rawdb.WriteBlock(b.chain.db, blk); err != nil {
		t.Fatal(err)
	}

	targetHash := types.CanonicalJavaTransactionHash(blk.Transactions()[1])
	// Default StructLogger (cfg = &tracers.TraceConfig{}) MUST return an error, NOT empty structLogs!
	if res, err := b.TraceResolvedTransactionContext(context.Background(), targetHash, blk, 1, &tracers.TraceConfig{}); err == nil {
		t.Fatalf("expected StructLogger replay abort before target tx to return error, got result: %#v", res)
	}
	if blockRes, err := b.TraceBlockContext(context.Background(), blk, &tracers.TraceConfig{}); err != nil {
		t.Fatalf("TraceBlockContext err: %v", err)
	} else if len(blockRes) != 2 || blockRes[0].Error == "" || blockRes[1].Error == "" {
		t.Fatalf("expected both aborted StructLogger block trace items to report Error, got %+v", blockRes)
	}
}
