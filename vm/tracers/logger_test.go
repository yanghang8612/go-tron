package tracers_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"github.com/tronprotocol/go-tron/vm/tracers"
)

// runWithTracer deploys code at a contract address and runs a top-level Call
// with the given tracer installed, returning the tracer's result.
func runWithTracer(t *testing.T, code []byte, tracer tracers.Tracer) interface{} {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(diskdb))
	if err != nil {
		t.Fatal(err)
	}
	owner := tcommon.Address{0x41, 0x01}
	addr := tcommon.Address{0x41, 0x02}
	sdb.CreateAccount(owner, corepb.AccountType_Normal)
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	sdb.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes()})
	sdb.SetCode(addr, code)

	cfg := vm.TVMConfig{Tracer: tracer}
	evm := vm.NewTVM(sdb, nil, owner, 1, 1000, tcommon.Address{}, 1, cfg)
	if _, _, err := evm.Call(owner, addr, nil, 1_000_000, 0); err != nil && err != vm.ErrExecutionReverted {
		t.Fatalf("call: %v", err)
	}
	res, err := tracer.GetResult()
	if err != nil {
		t.Fatalf("GetResult: %v", err)
	}
	return res
}

// revertingStorageCode: SSTORE 9 at slot 0, SLOAD slot 0, then REVERT.
//
//	PUSH1 09 PUSH1 00 SSTORE
//	PUSH1 00 SLOAD POP
//	PUSH1 00 PUSH1 00 REVERT
var revertingStorageCode = []byte{
	byte(vm.PUSH1), 0x09,
	byte(vm.PUSH1), 0x00,
	byte(vm.SSTORE),
	byte(vm.PUSH1), 0x00,
	byte(vm.SLOAD),
	byte(vm.POP),
	byte(vm.PUSH1), 0x00,
	byte(vm.PUSH1), 0x00,
	byte(vm.REVERT),
}

func TestStructLoggerEndsAtRevertWithOperandsAndStorage(t *testing.T) {
	logger := tracers.NewStructLogger(tracers.LogConfig{})
	res := runWithTracer(t, revertingStorageCode, logger)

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

	// The SSTORE step must expose its operands on the pre-execute stack: the
	// value 9 being stored is visible (operands are the whole point of tracing).
	var sstore *tracers.StructLogRes
	var sload *tracers.StructLogRes
	for i := range exec.StructLogs {
		switch exec.StructLogs[i].Op {
		case "SSTORE":
			sstore = &exec.StructLogs[i]
		case "SLOAD":
			sload = &exec.StructLogs[i]
		}
	}
	if sstore == nil || sstore.Stack == nil {
		t.Fatal("SSTORE step missing or has no stack")
	}
	foundValue := false
	for _, s := range *sstore.Stack {
		if s == "0x9" {
			foundValue = true
		}
	}
	if !foundValue {
		t.Fatalf("SSTORE operands not visible on stack: %v", *sstore.Stack)
	}

	// Storage capture: after SLOAD the zero slot maps to 0x09.
	if sload == nil || sload.Storage == nil {
		t.Fatal("SLOAD step missing or has no storage")
	}
	zeroSlot := strings.Repeat("0", 64)
	val, ok := (*sload.Storage)[zeroSlot]
	if !ok {
		t.Fatalf("SLOAD storage missing zero slot: %v", *sload.Storage)
	}
	if !strings.HasSuffix(val, "09") {
		t.Fatalf("zero slot value: got %q, want suffix 09", val)
	}
}

func TestStructLoggerHonorsToggles(t *testing.T) {
	logger := tracers.NewStructLogger(tracers.LogConfig{
		DisableStack:   true,
		DisableStorage: true,
		DisableMemory:  true,
	})
	res := runWithTracer(t, revertingStorageCode, logger)
	exec := res.(*tracers.ExecutionResult)
	for _, l := range exec.StructLogs {
		if l.Stack != nil {
			t.Fatalf("disableStack ignored: %v", *l.Stack)
		}
		if l.Storage != nil {
			t.Fatalf("disableStorage ignored: %v", *l.Storage)
		}
		if l.Memory != nil {
			t.Fatalf("disableMemory ignored: %v", *l.Memory)
		}
	}
}

func TestStructLoggerHonorsLimit(t *testing.T) {
	logger := tracers.NewStructLogger(tracers.LogConfig{Limit: 3})
	res := runWithTracer(t, revertingStorageCode, logger)
	exec := res.(*tracers.ExecutionResult)
	if len(exec.StructLogs) != 3 {
		t.Fatalf("limit not honored: got %d logs, want 3", len(exec.StructLogs))
	}
}

// TestStructLoggerNestedFrameExecutionOrderAndLimit verifies EXEC-11:
// parent CALL / STATICCALL / CREATE precedes depth-2 child ops, retains exact
// GasCost, and Limit truncation preserves parent CALL before child steps.
func TestStructLoggerNestedFrameExecutionOrderAndLimit(t *testing.T) {
	setup := func(t *testing.T, mode string) (*state.StateDB, tcommon.Address, tcommon.Address) {
		t.Helper()
		sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(ethrawdb.NewMemoryDatabase()))
		if err != nil {
			t.Fatal(err)
		}
		owner := tcommon.Address{0x41, 0x01}
		parent := tcommon.Address{0x41, 0x02}
		child := tcommon.Address{0x41, 0x03}
		sdb.CreateAccount(owner, corepb.AccountType_Normal)
		sdb.CreateAccount(parent, corepb.AccountType_Contract)
		sdb.SetContract(parent, &contractpb.SmartContract{ContractAddress: parent[:]})
		sdb.CreateAccount(child, corepb.AccountType_Contract)
		sdb.SetContract(child, &contractpb.SmartContract{ContractAddress: child[:]})
		sdb.SetCode(child, []byte{byte(vm.PUSH1), 0x11, byte(vm.POP), byte(vm.STOP)})

		var code []byte
		switch mode {
		case "CALL":
			code = append(code,
				byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00,
				byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00,
				byte(vm.PUSH1), 0x00, byte(vm.PUSH20),
			)
			code = append(code, child[1:]...)
			code = append(code, byte(vm.PUSH2), 0x27, 0x10, byte(vm.CALL), byte(vm.POP), byte(vm.STOP))
		case "STATICCALL":
			code = append(code,
				byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00,
				byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00,
				byte(vm.PUSH20),
			)
			code = append(code, child[1:]...)
			code = append(code, byte(vm.PUSH2), 0x27, 0x10, byte(vm.STATICCALL), byte(vm.POP), byte(vm.STOP))
		case "CREATE":
			// Initcode: PUSH1 0x01 PUSH1 0x00 RETURN (deploys 1-byte STOP contract)
			code = []byte{
				byte(vm.PUSH5), byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
				byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
				byte(vm.PUSH1), 0x05, // size
				byte(vm.PUSH1), 0x1b, // offset (32-5=27)
				byte(vm.PUSH1), 0x00, // value
				byte(vm.CREATE),
				byte(vm.POP),
				byte(vm.STOP),
			}
		}
		sdb.SetCode(parent, code)
		return sdb, owner, parent
	}

	for _, opName := range []string{"CALL", "STATICCALL", "CREATE"} {
		t.Run(opName, func(t *testing.T) {
			sdb, owner, parent := setup(t, opName)
			dp := state.NewDynamicProperties()
			logger := tracers.NewStructLogger(tracers.LogConfig{})
			cfg := vm.NewTVMConfig(1, dp)
			cfg.Tracer = logger
			evm := vm.NewTVM(sdb, dp, owner, 1, 1000, tcommon.Address{}, 1, cfg)
			if _, _, err := evm.Call(owner, parent, nil, 1_000_000, 0); err != nil {
				t.Fatalf("call failed: %v", err)
			}
			res, err := logger.GetResult()
			if err != nil {
				t.Fatal(err)
			}
			exec := res.(*tracers.ExecutionResult)

			parentOpIdx, firstDepth2Idx, lastDepth2Idx, parentStopIdx := -1, -1, -1, -1
			for i, l := range exec.StructLogs {
				if l.Depth == 1 && l.Op == opName {
					parentOpIdx = i
				}
				if l.Depth == 2 {
					if firstDepth2Idx == -1 {
						firstDepth2Idx = i
					}
					lastDepth2Idx = i
				}
				if l.Depth == 1 && l.Op == "STOP" {
					parentStopIdx = i
				}
			}
			if parentOpIdx < 0 || firstDepth2Idx < 0 || parentStopIdx < 0 {
				t.Fatalf("missing expected entries: parentOp=%d firstD2=%d stop=%d", parentOpIdx, firstDepth2Idx, parentStopIdx)
			}
			if !(parentOpIdx < firstDepth2Idx && lastDepth2Idx < parentStopIdx) {
				t.Fatalf("structLogs out of execution order: parentOp=%d d2=[%d..%d] stop=%d",
					parentOpIdx, firstDepth2Idx, lastDepth2Idx, parentStopIdx)
			}
			if exec.StructLogs[parentOpIdx].GasCost == 0 {
				t.Fatalf("parent %s GasCost must be non-zero", opName)
			}

			// Limit truncation right after parent op must retain parent op before child steps.
			sdbLim, ownerLim, parentLim := setup(t, opName)
			dpLim := state.NewDynamicProperties()
			limit := parentOpIdx + 2 // parent op + 1st child op
			limLogger := tracers.NewStructLogger(tracers.LogConfig{Limit: limit})
			cfgLim := vm.NewTVMConfig(1, dpLim)
			cfgLim.Tracer = limLogger
			evmLim := vm.NewTVM(sdbLim, dpLim, ownerLim, 1, 1000, tcommon.Address{}, 1, cfgLim)
			if _, _, err := evmLim.Call(ownerLim, parentLim, nil, 1_000_000, 0); err != nil {
				t.Fatalf("limited call failed: %v", err)
			}
			limRes, err := limLogger.GetResult()
			if err != nil {
				t.Fatal(err)
			}
			limExec := limRes.(*tracers.ExecutionResult)
			if len(limExec.StructLogs) != limit {
				t.Fatalf("limited len = %d, want %d", len(limExec.StructLogs), limit)
			}
			if limExec.StructLogs[parentOpIdx].Op != opName || limExec.StructLogs[parentOpIdx].Depth != 1 {
				t.Fatalf("parent %s lost under Limit: got %+v", opName, limExec.StructLogs[parentOpIdx])
			}
			if limExec.StructLogs[parentOpIdx+1].Depth != 2 {
				t.Fatalf("expected depth-2 child op right after parent %s, got %+v", opName, limExec.StructLogs[parentOpIdx+1])
			}
			if limExec.StructLogs[parentOpIdx].GasCost != exec.StructLogs[parentOpIdx].GasCost {
				t.Fatalf("parent %s GasCost under Limit = %d, want %d",
					opName, limExec.StructLogs[parentOpIdx].GasCost, exec.StructLogs[parentOpIdx].GasCost)
			}
		})
	}
}

// TestStructLoggerFailedSStoreDoesNotLeakIntoStorage verifies EXEC-12:
// failing SSTORE (ErrWriteProtection in STATICCALL or ErrOutOfEnergy), both
// top-level and caught by a parent caller, never records the rejected value.
func TestStructLoggerFailedSStoreDoesNotLeakIntoStorage(t *testing.T) {
	zeroSlot := strings.Repeat("0", 64)

	t.Run("STATICCALL_ErrWriteProtection_CaughtByParent", func(t *testing.T) {
		sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(ethrawdb.NewMemoryDatabase()))
		if err != nil {
			t.Fatal(err)
		}
		owner := tcommon.Address{0x41, 0x01}
		outer := tcommon.Address{0x41, 0x02}
		inner := tcommon.Address{0x41, 0x03}
		sdb.CreateAccount(owner, corepb.AccountType_Normal)
		sdb.CreateAccount(outer, corepb.AccountType_Contract)
		sdb.SetContract(outer, &contractpb.SmartContract{ContractAddress: outer[:]})
		sdb.CreateAccount(inner, corepb.AccountType_Contract)
		sdb.SetContract(inner, &contractpb.SmartContract{ContractAddress: inner[:]})

		// Inner branches on CALLDATASIZE:
		//   - empty calldata (from STATICCALL): attempts SSTORE(0, 0x77) -> fails with ErrWriteProtection
		//   - non-empty calldata (follow-up regular CALL): executes SLOAD(0), POP, STOP
		// PC layout:
		//   0: CALLDATASIZE
		//   1: PUSH1 0x09 (pc=9 JUMPDEST)
		//   3: JUMPI
		//   4: PUSH1 0x77
		//   6: PUSH1 0x00
		//   8: SSTORE (fails under STATICCALL)
		//   9: JUMPDEST
		//  10: PUSH1 0x00
		//  12: SLOAD
		//  13: POP
		//  14: STOP
		innerCode := []byte{
			byte(vm.CALLDATASIZE), byte(vm.PUSH1), 0x09, byte(vm.JUMPI),
			byte(vm.PUSH1), 0x77, byte(vm.PUSH1), 0x00, byte(vm.SSTORE),
			byte(vm.JUMPDEST), byte(vm.PUSH1), 0x00, byte(vm.SLOAD), byte(vm.POP), byte(vm.STOP),
		}
		sdb.SetCode(inner, innerCode)
		// Outer invokes STATICCALL(inner, "") -> SSTORE fails; then invokes regular
		// CALL(inner, 0x01) -> reads slot 0 and stops cleanly.
		var outerCode []byte
		outerCode = append(outerCode,
			// STATICCALL(gas=100000, addr=inner, inOff=0, inSize=0, outOff=0, outSize=0)
			byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00,
			byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00,
			byte(vm.PUSH20),
		)
		outerCode = append(outerCode, inner[1:]...)
		outerCode = append(outerCode,
			byte(vm.PUSH3), 0x01, 0x86, 0xa0,
			byte(vm.STATICCALL), byte(vm.POP),
			// Prepare 1-byte calldata in memory[0] = 0x01 and invoke regular CALL(inner, mem[0:1]).
			byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x00, byte(vm.MSTORE8),
			byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00,
			byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x00,
			byte(vm.PUSH1), 0x00,
			byte(vm.PUSH20),
		)
		outerCode = append(outerCode, inner[1:]...)
		outerCode = append(outerCode,
			byte(vm.PUSH3), 0x01, 0x86, 0xa0,
			byte(vm.CALL), byte(vm.POP),
			byte(vm.STOP),
		)
		sdb.SetCode(outer, outerCode)

		logger := tracers.NewStructLogger(tracers.LogConfig{})
		evm := vm.NewTVM(sdb, nil, owner, 1, 1000, tcommon.Address{}, 1, vm.TVMConfig{Tracer: logger})
		if _, _, err := evm.Call(owner, outer, nil, 1_000_000, 0); err != nil {
			t.Fatalf("outer call failed: %v", err)
		}
		res, err := logger.GetResult()
		if err != nil {
			t.Fatal(err)
		}
		exec := res.(*tracers.ExecutionResult)
		sawFailedSStore := false
		sawFollowupSLoad := false
		for i, l := range exec.StructLogs {
			if l.Op == "SSTORE" && l.Error != "" {
				sawFailedSStore = true
			}
			if l.Op == "SLOAD" && l.Depth == 2 && l.Error == "" {
				sawFollowupSLoad = true
			}
			if l.Storage != nil {
				if v, ok := (*l.Storage)[zeroSlot]; ok && strings.HasSuffix(v, "77") {
					t.Fatalf("step %d (%s): failed SSTORE value 0x77 leaked into storage: %+v", i, l.Op, *l.Storage)
				}
			}
		}
		if !sawFailedSStore {
			t.Fatal("expected to observe failing SSTORE step inside STATICCALL")
		}
		if !sawFollowupSLoad {
			t.Fatal("expected to observe follow-up SLOAD step inside regular CALL to inner")
		}
	})

	t.Run("TopLevel_ErrOutOfEnergy", func(t *testing.T) {
		sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(ethrawdb.NewMemoryDatabase()))
		if err != nil {
			t.Fatal(err)
		}
		owner := tcommon.Address{0x41, 0x01}
		target := tcommon.Address{0x41, 0x02}
		sdb.CreateAccount(owner, corepb.AccountType_Normal)
		sdb.CreateAccount(target, corepb.AccountType_Contract)
		sdb.SetContract(target, &contractpb.SmartContract{ContractAddress: target[:]})
		sdb.SetCode(target, []byte{byte(vm.PUSH1), 0x88, byte(vm.PUSH1), 0x00, byte(vm.SSTORE), byte(vm.STOP)})

		logger := tracers.NewStructLogger(tracers.LogConfig{})
		evm := vm.NewTVM(sdb, nil, owner, 1, 1000, tcommon.Address{}, 1, vm.TVMConfig{Tracer: logger})
		// Give enough energy for two PUSH1s (6) but far below SSTORE (20000).
		_, _, err = evm.Call(owner, target, nil, 100, 0)
		if err == nil {
			t.Fatal("expected out-of-energy error on SSTORE")
		}
		res, err := logger.GetResult()
		if err != nil {
			t.Fatal(err)
		}
		exec := res.(*tracers.ExecutionResult)
		for i, l := range exec.StructLogs {
			if l.Storage != nil {
				if v, ok := (*l.Storage)[zeroSlot]; ok && strings.HasSuffix(v, "88") {
					t.Fatalf("step %d (%s): OOE SSTORE value 0x88 leaked into storage: %+v", i, l.Op, *l.Storage)
				}
			}
		}
	})
}

// TestStructLoggerCopyOnWriteStorageRetention verifies EXEC-19:
// earlier steps retain pre-SSTORE storage snapshots after a subsequent SSTORE
// overwrites the same slot, and JSON serialization is clean and accurate.
func TestStructLoggerCopyOnWriteStorageRetention(t *testing.T) {
	// SSTORE(0, 0x11); PUSH1 1 POP; SSTORE(0, 0x22); PUSH1 2 POP; STOP
	code := []byte{
		byte(vm.PUSH1), 0x11, byte(vm.PUSH1), 0x00, byte(vm.SSTORE),
		byte(vm.PUSH1), 0x01, byte(vm.POP),
		byte(vm.PUSH1), 0x22, byte(vm.PUSH1), 0x00, byte(vm.SSTORE),
		byte(vm.PUSH1), 0x02, byte(vm.POP),
		byte(vm.STOP),
	}
	logger := tracers.NewStructLogger(tracers.LogConfig{})
	res := runWithTracer(t, code, logger)
	exec := res.(*tracers.ExecutionResult)

	zeroSlot := strings.Repeat("0", 64)
	val11 := strings.Repeat("0", 62) + "11"
	val22 := strings.Repeat("0", 62) + "22"

	// Find first and second SSTORE indices.
	var sstoreIdx []int
	for i, l := range exec.StructLogs {
		if l.Op == "SSTORE" {
			sstoreIdx = append(sstoreIdx, i)
		}
	}
	if len(sstoreIdx) != 2 {
		t.Fatalf("expected 2 SSTORE steps, got %d", len(sstoreIdx))
	}
	// Before first SSTORE: slot 0 must be absent.
	if _, ok := (*exec.StructLogs[0].Storage)[zeroSlot]; ok {
		t.Fatalf("step 0 should not have slot 0 yet: %+v", *exec.StructLogs[0].Storage)
	}
	// Between first and second SSTORE: slot 0 must still be 0x11 (not overwritten by 0x22!).
	for i := sstoreIdx[0]; i < sstoreIdx[1]; i++ {
		if got := (*exec.StructLogs[i].Storage)[zeroSlot]; got != val11 {
			t.Fatalf("step %d (%s): slot0 = %q, want %q", i, exec.StructLogs[i].Op, got, val11)
		}
	}
	// From second SSTORE onward: slot 0 must be 0x22.
	for i := sstoreIdx[1]; i < len(exec.StructLogs); i++ {
		if got := (*exec.StructLogs[i].Storage)[zeroSlot]; got != val22 {
			t.Fatalf("step %d (%s): slot0 = %q, want %q", i, exec.StructLogs[i].Op, got, val22)
		}
	}
	// Ensure JSON marshaling succeeds and preserves both snapshots independently.
	raw, err := json.Marshal(exec)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	var decoded tracers.ExecutionResult
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if (*decoded.StructLogs[sstoreIdx[0]].Storage)[zeroSlot] != val11 ||
		(*decoded.StructLogs[sstoreIdx[1]].Storage)[zeroSlot] != val22 {
		t.Fatalf("JSON round-trip corrupted CoW storage snapshots")
	}
}

// TestStructLoggerConcurrentGetResultRaceFree verifies EXEC-19: calling
// GetResult() concurrently from multiple goroutines on a freshly completed
// *StructLogger (before any prior GetResult() call) is race-free under -race
// and yields identical JSON output.
func TestStructLoggerConcurrentGetResultRaceFree(t *testing.T) {
	code := []byte{
		byte(vm.PUSH1), 0x11, byte(vm.PUSH1), 0x00, byte(vm.SSTORE),
		byte(vm.PUSH1), 0x01, byte(vm.POP),
		byte(vm.PUSH1), 0x22, byte(vm.PUSH1), 0x01, byte(vm.SSTORE),
		byte(vm.PUSH1), 0x00, byte(vm.SLOAD), byte(vm.POP),
		byte(vm.PUSH1), 0x02, byte(vm.POP),
		byte(vm.STOP),
	}

	// Compute reference JSON from an independent logger so the tested logger's
	// very first GetResult() call occurs concurrently across all goroutines.
	refLogger := tracers.NewStructLogger(tracers.LogConfig{})
	refRes := runWithTracer(t, code, refLogger)
	wantJSON, err := json.Marshal(refRes)
	if err != nil {
		t.Fatalf("baseline json.Marshal: %v", err)
	}

	// Execute the tested logger without calling GetResult() beforehand.
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(diskdb))
	if err != nil {
		t.Fatal(err)
	}
	owner := tcommon.Address{0x41, 0x01}
	addr := tcommon.Address{0x41, 0x02}
	sdb.CreateAccount(owner, corepb.AccountType_Normal)
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	sdb.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes()})
	sdb.SetCode(addr, code)
	logger := tracers.NewStructLogger(tracers.LogConfig{})
	evm := vm.NewTVM(sdb, nil, owner, 1, 1000, tcommon.Address{}, 1, vm.TVMConfig{Tracer: logger})
	if _, _, err := evm.Call(owner, addr, nil, 1_000_000, 0); err != nil {
		t.Fatalf("tested Call failed: %v", err)
	}

	const workers = 8
	var ready sync.WaitGroup
	ready.Add(workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ready.Done()
			<-start
			for i := 0; i < 50; i++ {
				got, err := logger.GetResult()
				if err != nil {
					errs <- err
					return
				}
				raw, err := json.Marshal(got)
				if err != nil {
					errs <- err
					return
				}
				if !bytes.Equal(raw, wantJSON) {
					errs <- errMismatchJSON
					return
				}
			}
		}()
	}
	ready.Wait()
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent GetResult error: %v", err)
	}
}

// TestStructLoggerCapturesCPUTimeoutFaultStep verifies that StructLogger
// (TwoPhaseStepTracer + StepTraceCapability) records the aborting opcode step
// and error when checkDeadline triggers a CPU timeout after static energy charge.
func TestStructLoggerCapturesCPUTimeoutFaultStep(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(diskdb))
	if err != nil {
		t.Fatal(err)
	}
	owner := tcommon.Address{0x41, 0x01}
	addr := tcommon.Address{0x41, 0x02}
	sdb.CreateAccount(owner, corepb.AccountType_Normal)
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	sdb.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes()})
	sdb.SetCode(addr, []byte{byte(vm.PUSH1), 0x42, byte(vm.STOP)})

	logger := tracers.NewStructLogger(tracers.LogConfig{})
	evm := vm.NewTVM(sdb, nil, owner, 1, 1000, tcommon.Address{}, 1, vm.TVMConfig{
		Tracer:   logger,
		Deadline: time.Now().Add(-time.Second),
	})
	_, _, callErr := evm.Call(owner, addr, nil, 100_000, 0)
	if !errors.Is(callErr, vm.ErrAlreadyTimeOut) {
		t.Fatalf("Call err = %v, want ErrOutOfTime", callErr)
	}
	res, err := logger.GetResult()
	if err != nil {
		t.Fatal(err)
	}
	exec := res.(*tracers.ExecutionResult)
	if !exec.Failed || len(exec.StructLogs) != 1 {
		t.Fatalf("expected Failed=true and 1 struct log, got failed=%v len=%d", exec.Failed, len(exec.StructLogs))
	}
	if exec.StructLogs[0].Op != "PUSH1" || !strings.Contains(exec.StructLogs[0].Error, "CPU timeout") {
		t.Fatalf("unexpected CPU timeout struct log: %+v", exec.StructLogs[0])
	}
}

var errMismatchJSON = errors.New("concurrent GetResult JSON mismatch")

// BenchmarkStructLoggerStorageCoW benchmarks EXEC-19: 20 SSTORE/SLOAD ops
// followed by 1,000 non-storage ops with storage capture enabled.
func BenchmarkStructLoggerStorageCoW(b *testing.B) {
	var code []byte
	for i := byte(0); i < 20; i++ {
		code = append(code, byte(vm.PUSH1), i+1, byte(vm.PUSH1), i, byte(vm.SSTORE))
		code = append(code, byte(vm.PUSH1), i, byte(vm.SLOAD), byte(vm.POP))
	}
	code = append(code, byte(vm.PUSH1), 0x01)
	for i := 0; i < 333; i++ { // 333 * 3 = 999 ops + PUSH1 + STOP = 1001 non-storage ops
		code = append(code, byte(vm.PUSH1), 0x01, byte(vm.ADD))
	}
	code = append(code, byte(vm.POP), byte(vm.STOP))

	diskdb := ethrawdb.NewMemoryDatabase()
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(diskdb))
	if err != nil {
		b.Fatal(err)
	}
	owner := tcommon.Address{0x41, 0x01}
	addr := tcommon.Address{0x41, 0x02}
	sdb.CreateAccount(owner, corepb.AccountType_Normal)
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	sdb.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr[:]})
	sdb.SetCode(addr, code)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		snap := sdb.Snapshot()
		logger := tracers.NewStructLogger(tracers.LogConfig{DisableStack: true, DisableMemory: true})
		evm := vm.NewTVM(sdb, nil, owner, 1, 1000, tcommon.Address{}, 1, vm.TVMConfig{Tracer: logger})
		if _, _, err := evm.Call(owner, addr, nil, 10_000_000, 0); err != nil {
			b.Fatalf("call failed: %v", err)
		}
		if _, err := logger.GetResult(); err != nil {
			b.Fatal(err)
		}
		vm.ReleaseTVM(evm)
		sdb.RevertToSnapshot(snap)
	}
}

func TestStructLoggerMemoryCapAndRevertedSubframeStorageRollback(t *testing.T) {
	// ETH-H01 + EXEC-MED-09 + EXEC-CRIT-01:
	// 1) Reverted child SSTORE must NOT leak into subsequent parent StructLog.Storage.
	// 2) MaxMemoryBytes bounds cumulative cloned memory without failing execution.
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(ethrawdb.NewMemoryDatabase()))
	if err != nil {
		t.Fatal(err)
	}
	owner := tcommon.Address{0x41, 0x01}
	target := tcommon.Address{0x41, 0x02}
	sdb.CreateAccount(owner, corepb.AccountType_Normal)
	sdb.CreateAccount(target, corepb.AccountType_Contract)
	sdb.SetContract(target, &contractpb.SmartContract{ContractAddress: target[:]})

	// Target:
	// - When CALLDATASIZE == 0 (outer frame):
	//   MSTORE8(0, 1) (expands MSIZE to 32);
	//   CALL(target, in=[0:1]) (child writes SSTORE(0, 0x99) then REVERTs);
	//   STOP.
	var code []byte
	code = append(code,
		byte(vm.CALLDATASIZE), byte(vm.PUSH1), 0x2f, byte(vm.JUMPI),
		byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x00, byte(vm.MSTORE8),
		byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00,
		byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x00,
		byte(vm.PUSH1), 0x00,
		byte(vm.PUSH20),
	)
	code = append(code, target[1:]...)
	code = append(code,
		byte(vm.PUSH3), 0x01, 0x86, 0xa0,
		byte(vm.CALL), byte(vm.POP),
		byte(vm.STOP),
		// pc=47 (0x2f): child branch
		byte(vm.JUMPDEST),
		byte(vm.PUSH1), 0x99, byte(vm.PUSH1), 0x00, byte(vm.SSTORE),
		byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.REVERT),
	)
	sdb.SetCode(target, code)

	logger := tracers.NewStructLogger(tracers.LogConfig{MaxMemoryBytes: 352, DisableStack: true})
	evm := vm.NewTVM(sdb, nil, owner, 1, 1000, tcommon.Address{}, 1, vm.TVMConfig{Tracer: logger})
	if _, _, err := evm.Call(owner, target, nil, 1_000_000, 0); err != nil {
		t.Fatalf("Call err: %v", err)
	}
	resAny, err := logger.GetResult()
	if err != nil {
		t.Fatal(err)
	}
	res := resAny.(*tracers.ExecutionResult)
	if len(res.StructLogs) == 0 {
		t.Fatal("expected non-empty structLogs")
	}
	// Final outer STOP step must NOT retain child's reverted SSTORE(0, 0x99).
	last := res.StructLogs[len(res.StructLogs)-1]
	if last.Op != "STOP" {
		t.Fatalf("last op = %s, want STOP", last.Op)
	}
	if last.Storage != nil && len(*last.Storage) != 0 {
		t.Fatalf("reverted child SSTORE leaked into parent STOP storage: %+v", *last.Storage)
	}
	// Nine memory snapshots precede the child, reserving the last 64
	// bytes for its storage delta. The parent cannot clone more on return.
	memCaptured := 0
	sawChildWrite := false
	for _, sl := range res.StructLogs {
		if sl.Op == "SSTORE" && sl.Depth == 2 && sl.Storage != nil && len(*sl.Storage) == 1 {
			sawChildWrite = true
		}
		if sl.Memory != nil && len(*sl.Memory) > 0 {
			if len(*sl.Memory) != 1 {
				t.Fatalf("expected 1 32B memory word after MSTORE8(0,1), got %d", len(*sl.Memory))
			}
			memCaptured++
		}
	}
	if !sawChildWrite || memCaptured != 9 {
		t.Fatalf("child write %t, memory snapshots %d, want true and 9", sawChildWrite, memCaptured)
	}
}
