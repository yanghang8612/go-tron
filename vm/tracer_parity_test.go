package vm

import (
	"bytes"
	"errors"
	"testing"

	"github.com/holiman/uint256"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func TestTraceStorageReadPreservesV0Ownership(t *testing.T) {
	addr := tcommon.Address{0x41, 0x3a}
	a, b := tcommon.Hash{0: 1, 31: 7}, tcommon.Hash{0: 2, 31: 7}
	value := tcommon.Hash{31: 99}
	for _, cfg := range []TVMConfig{
		{OptimizeStorage: true},
		{OptimizeStorage: true, ProtectLegacyStorageReads: true},
		{StorageAliasCheck: true},
		{StorageAliasCheck: true, ShareLegacyStorage: true},
	} {
		tvm := newTestEVMWithConfig(t, cfg)
		db := tvm.StateDB
		db.CreateAccount(addr, corepb.AccountType_Contract)
		db.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr[:], Version: 0})
		legacy := db.LegacyTVMStorageRowKey(addr, a)
		if legacy != db.LegacyTVMStorageRowKey(addr, b) {
			t.Fatal("expected V0 collision")
		}
		if err := db.SetAccountKV(addr, kvdomains.ContractStorage, legacy[:], value[:]); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Commit(); err != nil {
			t.Fatal(err)
		}
		if !cfg.OptimizeStorage {
			tvm.pushLegacyStorageFrame()
		}
		reader := tvmTraceStateReader{tvm}
		if got := reader.GetStorageAt(addr, b); got != value {
			t.Fatalf("initial read: %x", got)
		}
		if tvm.storage != nil || tvm.legacyStorage != nil && len(tvm.legacyStorage.active) != 0 {
			t.Fatal("trace installed live storage")
		}
		if _, found, err := db.GetAccountKV(addr, kvdomains.ContractStorage, legacy[:]); err != nil || !found {
			t.Fatal("trace migrated the legacy row")
		}
		if got, exists, err := tvm.readStorage(addr, a); err != nil || !exists || got != value {
			t.Fatalf("trace stole ownership: %x %t %v", got, exists, err)
		}
		if got := reader.GetStorageAt(addr, b); got != (tcommon.Hash{}) {
			t.Fatalf("alias exposed owned value: %x", got)
		}
		if got, _, err := tvm.readStorage(addr, a); err != nil || got != value {
			t.Fatalf("owner changed: %x %v", got, err)
		}
	}
}

type faultOperandTracer struct {
	twoPhaseRecorderTracer
	filter   bool
	operands []uint256.Int
}

func (t *faultOperandTracer) NeedsStepTrace() bool    { return !t.filter }
func (t *faultOperandTracer) NeedsOpStep(OpCode) bool { return !t.filter }
func (*faultOperandTracer) PreStackWords(OpCode) int  { return 0 }
func (t *faultOperandTracer) CaptureFault(_ uint64, _ OpCode, _, _ uint64, s *ScopeContext, _ int, _ error) {
	if s.Stack != nil {
		t.operands = append(t.operands, s.Stack.Data()...)
	}
}

func TestTraceFaultRestoresPreExecuteOperands(t *testing.T) {
	for _, filter := range []bool{false, true} {
		for _, tc := range []struct {
			op    OpCode
			stack []byte
			err   error
		}{
			{JUMP, []byte{42, 80}, ErrInvalidJump},
			{CALL, []byte{42, 0, 0, 0, 0, 1, 2, 255}, ErrWriteProtection},
		} {
			tr := &faultOperandTracer{filter: filter}
			machine := newTestEVMWithConfig(t, TVMConfig{Tracer: tr})
			machine.interpreter.readOnly = true
			contract := NewContract(zeroCaller, addrFromUint(12345), 0, 200000)
			for _, v := range tc.stack {
				contract.Code = append(contract.Code, byte(PUSH1), v)
			}
			contract.Code = append(contract.Code, byte(tc.op))
			if _, err := machine.interpreter.Run(contract); !errors.Is(err, tc.err) {
				t.Fatalf("%s error %v", tc.op, err)
			}
			if len(tr.operands) != len(tc.stack) {
				t.Fatalf("%s filter=%v fault operands %v", tc.op, filter, tr.operands)
			}
			for i, v := range tr.operands {
				if v.Uint64() != uint64(tc.stack[i]) {
					t.Fatalf("fault word %d: %x", i, v)
				}
			}
			if !filter && tc.op == CALL && !errors.Is(tr.steps[len(tr.steps)-1].err, tc.err) {
				t.Fatal("missing phase-two error")
			}
		}
	}
}

type memoryRetentionTracer struct {
	recorderTracer
	memory *Memory
}

func (tr *memoryRetentionTracer) CaptureState(_ uint64, op OpCode, _, _ uint64, s *ScopeContext, _ []byte, _ int, _ error) {
	if op == STOP {
		tr.memory = s.Memory
	}
}

func TestTracerMemorySurvivesFrameExit(t *testing.T) {
	tr := &memoryRetentionTracer{}
	machine := newTestEVMWithConfig(t, TVMConfig{Tracer: tr})
	c := NewContract(zeroCaller, addrFromUint(1000), 0, 100000)
	c.Code = []byte{byte(PUSH1), 42, byte(PUSH1), 0, byte(MSTORE8), byte(STOP)}
	if _, err := machine.interpreter.Run(c); err != nil {
		t.Fatal(err)
	}
	mem := acquireExecutionMemory()
	defer releaseExecutionMemory(mem)
	mem.resize(32)
	if tr.memory == mem || len(tr.memory.Data()) != 32 || tr.memory.Data()[0] != 42 {
		t.Fatal("traced frame memory recycled")
	}
	tr.memory.Data()[0] = 77
	if mem.Data()[0] != 0 {
		t.Fatal("retained frame mutated pooled memory")
	}
}

type tokenMetadataTracer struct {
	recorderTracer
	tokens [][2]int64
	marked int
}

func (t *tokenMetadataTracer) MarkPrecompileFrame() { t.marked++ }

func (t *tokenMetadataTracer) CaptureCallToken(id, value int64) {
	t.tokens = append(t.tokens, [2]int64{id, value})
}

func TestCallTokenTraceOpcodeAndMetadata(t *testing.T) {
	for _, tokenID := range []int64{0, 1000001} {
		tr := &tokenMetadataTracer{}
		cfg := tokenLegParityConfig()
		cfg.MultiSign = tokenID != 0
		cfg.Tracer = tr
		var hookOp OpCode
		cfg.PrecompileHook = func(event PrecompileCallEvent) { hookOp = event.Op }
		machine := newTestEVMWithConfig(t, cfg)
		parent, target := addrFromUint(1234), PrecompileAddress(2)
		db := machine.StateDB
		db.CreateAccount(parent, corepb.AccountType_Contract)
		db.CreateAccount(target, corepb.AccountType_Normal)
		if tokenID == 0 {
			db.AddBalance(parent, 10)
		} else {
			issueTestToken(t, db, tokenID)
			db.SetTRC10Balance(parent, tokenID, 10)
		}
		db.SetCode(parent, []byte{byte(PUSH1), 0, byte(PUSH1), 0, byte(PUSH1), 0, byte(PUSH1), 0,
			byte(PUSH3), byte(tokenID >> 16), byte(tokenID >> 8), byte(tokenID), byte(PUSH1), 7, byte(PUSH1), 2,
			byte(PUSH2), 0xff, 0xff, byte(CALLTOKEN), byte(STOP)})
		if _, _, err := machine.Call(addrFromUint(1235), parent, nil, 200000, 0); err != nil {
			t.Fatal(err)
		}
		if tr.marked != 1 || len(tr.enters) != 1 || tr.enters[0] != CALLTOKEN || hookOp != CALLTOKEN || len(tr.tokens) != 1 || tr.tokens[0] != [2]int64{tokenID, 7} {
			t.Fatalf("frames=%v hook=%v metadata=%v", tr.enters, hookOp, tr.tokens)
		}
		if tokenID == 0 && db.GetBalance(target) != 7 || tokenID != 0 && db.GetTRC10Balance(target, tokenID) != 7 {
			t.Fatal("missing transfer")
		}
	}
}

// Program.callToPrecompiledAddress uses a child repository, and emits no
// ordinary call internal transaction. Only a successful result commits it.
func TestPrecompileTransferTraceV483(t *testing.T) {
	for _, success := range []bool{true, false} {
		var event PrecompileCallEvent
		machine := newTestEVMWithConfig(t, TVMConfig{Istanbul: true, PrecompileHook: func(ev PrecompileCallEvent) { event = ev }})
		db := machine.StateDB
		from, to := addrFromUint(1234), PrecompileAddress(8)
		db.CreateAccount(from, corepb.AccountType_Contract)
		db.CreateAccount(to, corepb.AccountType_Normal)
		db.AddBalance(from, 100)
		db.BeginBalanceTrace(1, []byte{1}, 1000)
		db.BeginBalanceTraceTransaction([]byte{2}, "TriggerSmartContract")
		var data []byte
		if !success {
			data = []byte{1}
		}
		_, left, err := machine.Call(from, to, data, 100000, 7)
		db.EndBalanceTraceTransaction("")
		trace, _ := db.FinishBalanceTrace()
		if event.EnergyUsed != 45000 || event.Success != success || len(machine.InternalTransactions) != 0 || machine.Nonce != 0 {
			t.Fatalf("event %+v, internal txs %d nonce %d", event, len(machine.InternalTransactions), machine.Nonce)
		}
		txs := trace.GetTransactionBalanceTrace()
		if !success {
			if !errors.Is(err, errPrecompileFailure) || left != 0 || db.GetBalance(from) != 100 || db.GetBalance(to) != 0 || len(txs) != 0 && len(txs[0].GetOperation()) != 0 {
				t.Fatalf("failed call left=%d err=%v trace=%v", left, err, trace)
			}
			continue
		}
		if err != nil || left != 55000 || len(txs) != 1 || len(txs[0].GetOperation()) != 2 {
			t.Fatalf("transfer left=%d err=%v trace=%v", left, err, trace)
		}
		ops := txs[0].GetOperation()
		if !bytes.Equal(ops[0].Address, from[:]) || ops[0].Amount != -7 || !bytes.Equal(ops[1].Address, to[:]) || ops[1].Amount != 7 {
			t.Fatalf("balance operations %v", ops)
		}
	}
}

func TestPrecompileMarkedBeforeTokenValidation(t *testing.T) {
	tr := &tokenMetadataTracer{}
	cfg := tokenLegParityConfig()
	cfg.Tracer = tr
	cfg.PrecompileHook = func(PrecompileCallEvent) { t.Fatal("invalid transfer executed precompile") }
	machine := newTestEVMWithConfig(t, cfg)
	from, to := addrFromUint(1234), PrecompileAddress(2)
	db := machine.StateDB
	db.CreateAccount(from, corepb.AccountType_Contract)
	const tokenID = 1000001
	issueTestToken(t, db, tokenID)
	db.SetTRC10Balance(from, tokenID, 10)
	_, left, err := machine.CallToken(from, to, nil, 100000, 0, tokenID, 7)
	if !errors.Is(err, ErrPrecompileTransferFailure) || left != 0 || tr.marked != 1 || db.GetTRC10Balance(from, tokenID) != 10 {
		t.Fatalf("marks=%d left=%d err=%v", tr.marked, left, err)
	}
}
