package tracers

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
)

type stubTraceStateReader struct {
	balances map[tcommon.Address]int64
}

func (s stubTraceStateReader) GetBalance(addr tcommon.Address) int64 { return s.balances[addr] }
func (s stubTraceStateReader) GetCode(tcommon.Address) []byte        { return nil }
func (s stubTraceStateReader) GetStorageAt(tcommon.Address, tcommon.Hash) tcommon.Hash {
	return tcommon.Hash{}
}
func (s stubTraceStateReader) AccountExists(addr tcommon.Address) bool {
	_, ok := s.balances[addr]
	return ok
}

func TestFlatCallTracerNestedCallsCreatePrecompileAndSuicide(t *testing.T) {
	caller := tcommon.Address{0x41, 0x01}
	parent := tcommon.Address{0x41, 0x02}
	child := tcommon.Address{0x41, 0x03}
	created := tcommon.Address{0x41, 0x04}
	precompile := tcommon.Address{0x41, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x02}
	beneficiary := tcommon.Address{0x41, 0x05}

	run := func(t *testing.T, cfgJSON string) []FlatCallFrame {
		t.Helper()
		name := "flatCallTracer"
		tr, err := New(&TraceConfig{
			Tracer:       &name,
			TracerConfig: json.RawMessage(cfgJSON),
		})
		if err != nil {
			t.Fatalf("New(flatCallTracer): %v", err)
		}
		tr.(vm.StateAwareTracer).SetStateReader(stubTraceStateReader{
			balances: map[tcommon.Address]int64{created: 777},
		})
		tr.CaptureStart(caller, parent, false, []byte{0xaa, 0xbb}, 10000, 100)

		// Child 0: precompile STATICCALL (excluded unless includePrecompiles=true)
		tr.CaptureEnter(vm.STATICCALL, parent, precompile, []byte{0x01}, 500, 0)
		tr.(vm.PrecompileTracer).MarkPrecompileFrame()
		tr.CaptureExit([]byte{0x99}, 120, nil)

		// Child 1 (or 0 when precompile excluded): CALL -> nested CREATE2 -> SELFDESTRUCT
		tr.CaptureEnter(vm.CALL, parent, child, []byte{0xcc}, 5000, 50)
		tr.CaptureEnter(vm.CREATE2, child, created, []byte{0x60, 0x00}, 2000, 25)
		tr.(vm.PreSelfDestructTracer).CapturePreSelfDestruct(created, beneficiary)
		tr.CaptureState(0, vm.SELFDESTRUCT, 1000, 5000, nil, nil, 3, nil)
		tr.CaptureExit([]byte{0xfe}, 900, nil)
		tr.CaptureExit(nil, 1500, vm.ErrExecutionReverted)

		tr.CaptureEnd([]byte{0xde, 0xad}, 3000, nil)

		raw, err := tr.GetResult()
		if err != nil {
			t.Fatalf("GetResult: %v", err)
		}
		frames, ok := raw.([]FlatCallFrame)
		if !ok {
			t.Fatalf("result type = %T, want []FlatCallFrame", raw)
		}
		return frames
	}

	// Default config: exclude precompiles, keep raw TVM error strings.
	frames := run(t, `{}`)
	if len(frames) != 4 {
		t.Fatalf("default frame count = %d, want 4 (root, child, create2, suicide)", len(frames))
	}
	if frames[0].Type != "call" || frames[0].Action.CallType != "call" || frames[0].Subtraces != 1 || len(frames[0].TraceAddress) != 0 {
		t.Fatalf("root frame mismatch: %+v", frames[0])
	}
	if frames[0].Result == nil || frames[0].Result.Output != "0xdead" || frames[0].Result.GasUsed != "0xbb8" {
		t.Fatalf("root result mismatch: %+v", frames[0].Result)
	}
	if frames[1].Type != "call" || frames[1].Error != vm.ErrExecutionReverted.Error() || frames[1].Result != nil {
		t.Fatalf("child frame mismatch: %+v", frames[1])
	}
	if len(frames[1].TraceAddress) != 1 || frames[1].TraceAddress[0] != 0 || frames[1].Subtraces != 1 {
		t.Fatalf("child traceAddress/subtraces = %v/%d, want [0]/1", frames[1].TraceAddress, frames[1].Subtraces)
	}
	if frames[2].Type != "create" || frames[2].Action.CreationMethod != "create2" || frames[2].Action.Init != "0x6000" {
		t.Fatalf("create2 frame mismatch: %+v", frames[2])
	}
	if frames[2].Result == nil || frames[2].Result.Address != addrHex(created) || frames[2].Result.Code != "0xfe" {
		t.Fatalf("create2 result mismatch: %+v", frames[2].Result)
	}
	if len(frames[2].TraceAddress) != 2 || frames[2].TraceAddress[0] != 0 || frames[2].TraceAddress[1] != 0 || frames[2].Subtraces != 1 {
		t.Fatalf("create2 traceAddress/subtraces = %v/%d, want [0 0]/1", frames[2].TraceAddress, frames[2].Subtraces)
	}
	if frames[3].Type != "suicide" || frames[3].Action.Address != addrHex(created) || frames[3].Action.RefundAddress != addrHex(beneficiary) || frames[3].Action.Balance != "0x309" {
		t.Fatalf("suicide frame mismatch: %+v", frames[3])
	}
	if len(frames[3].TraceAddress) != 3 || frames[3].TraceAddress[0] != 0 || frames[3].TraceAddress[1] != 0 || frames[3].TraceAddress[2] != 0 {
		t.Fatalf("suicide traceAddress = %v, want [0 0 0]", frames[3].TraceAddress)
	}

	// Parity errors + includePrecompiles enabled.
	withPrecompiles := run(t, `{"convertParityErrors": true, "includePrecompiles": true}`)
	if len(withPrecompiles) != 5 {
		t.Fatalf("includePrecompiles frame count = %d, want 5", len(withPrecompiles))
	}
	if withPrecompiles[0].Subtraces != 2 {
		t.Fatalf("root subtraces with precompile = %d, want 2", withPrecompiles[0].Subtraces)
	}
	if withPrecompiles[1].Action.CallType != "staticcall" || withPrecompiles[1].Action.Value != "" {
		t.Fatalf("precompile staticcall frame mismatch: %+v", withPrecompiles[1])
	}
	if withPrecompiles[2].Error != "Reverted" {
		t.Fatalf("converted parity error = %q, want Reverted", withPrecompiles[2].Error)
	}
	if len(withPrecompiles[2].TraceAddress) != 1 || withPrecompiles[2].TraceAddress[0] != 1 {
		t.Fatalf("shifted child traceAddress = %v, want [1]", withPrecompiles[2].TraceAddress)
	}

	// JSON serialization check: root traceAddress must encode as [] (never null).
	encoded, err := json.Marshal(frames)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	var decoded []map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	ta, ok := decoded[0]["traceAddress"].([]any)
	if !ok || len(ta) != 0 {
		t.Fatalf("encoded root traceAddress = %#v, want empty array []", decoded[0]["traceAddress"])
	}
}

func TestFlatCallTracerParityErrorsAndValidation(t *testing.T) {
	name := "flatCallTracer"
	if _, err := New(&TraceConfig{Tracer: &name, TracerConfig: json.RawMessage(`{bad`)}); err == nil {
		t.Fatal("expected error for invalid flatCallTracer config JSON")
	}

	tr, err := newFlatCallTracerWithConfig(json.RawMessage(`{"convertParityErrors": true}`))
	if err != nil {
		t.Fatalf("newFlatCallTracerWithConfig: %v", err)
	}
	if _, err := tr.GetResult(); err == nil {
		t.Fatal("expected error from GetResult before CaptureStart/CaptureEnd")
	}
	tr.CaptureStart(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, false, nil, 100, 0)
	if _, err := tr.GetResult(); err == nil {
		t.Fatal("expected error from GetResult before CaptureEnd")
	}
	// Faulting SELFDESTRUCT inside STATICCALL must not emit a suicide frame.
	tr.CapturePreSelfDestruct(tcommon.Address{0x41, 0x02}, tcommon.Address{0x41, 0x03})
	tr.CaptureState(0, vm.SELFDESTRUCT, 100, 0, nil, nil, 1, vm.ErrWriteProtection)
	tr.CaptureEnd(nil, 100, vm.ErrOutOfEnergy)

	raw, err := tr.GetResult()
	if err != nil {
		t.Fatalf("GetResult: %v", err)
	}
	frames := raw.([]FlatCallFrame)
	if len(frames) != 1 {
		t.Fatalf("frame count = %d, want 1 (faulting SELFDESTRUCT excluded)", len(frames))
	}
	if frames[0].Error != "Out of gas" {
		t.Fatalf("error = %q, want %q", frames[0].Error, "Out of gas")
	}

	for _, tc := range []struct {
		err  error
		want string
	}{
		{vm.ErrInvalidJump, "Bad jump destination"},
		{vm.ErrInvalidOpCode, "Bad instruction"},
		{vm.ErrWriteProtection, "Mutable Call In Static Context"},
		{vm.ErrStackUnderflow, "Stack underflow"},
		{vm.ErrStackOverflow, "Out of stack"},
		{vm.ErrDepthExceeded, "Call depth exceeded"},
		{errors.New("custom error"), "custom error"},
	} {
		if got := tr.formatError(tc.err); got != tc.want {
			t.Errorf("formatError(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
}

// TestFlatCallTracerDelegateCallAndCallCodeEndToEnd verifies EXEC-04:
// User A --(value=100)--> Proxy P --(DELEGATECALL)--> Impl I reports From==P,
// To==I, and Parity-style inherited Value=="0x64" while CALLCODE preserves
// From==P, To==I, Value=="0x32" and canonical CALLER/CALLVALUE remain unchanged.
func TestFlatCallTracerDelegateCallAndCallCodeEndToEnd(t *testing.T) {
	runProxy := func(t *testing.T, op vm.OpCode, callCodeVal byte) ([]byte, []FlatCallFrame, tcommon.Address, tcommon.Address, tcommon.Address) {
		t.Helper()
		sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(ethrawdb.NewMemoryDatabase()))
		if err != nil {
			t.Fatal(err)
		}
		dp := state.NewDynamicProperties()
		userA := tcommon.Address{0x41, 0x0a}
		proxyP := tcommon.Address{0x41, 0x0b}
		implI := tcommon.Address{0x41, 0x0c}

		sdb.CreateAccount(userA, corepb.AccountType_Normal)
		sdb.AddBalance(userA, 10_000)
		sdb.CreateAccount(proxyP, corepb.AccountType_Contract)
		sdb.AddBalance(proxyP, 1_000)
		sdb.SetContract(proxyP, &contractpb.SmartContract{ContractAddress: proxyP[:]})
		sdb.CreateAccount(implI, corepb.AccountType_Contract)
		sdb.SetContract(implI, &contractpb.SmartContract{ContractAddress: implI[:]})

		implCode := []byte{
			byte(vm.CALLER), byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
			byte(vm.CALLVALUE), byte(vm.PUSH1), 0x20, byte(vm.MSTORE),
			byte(vm.PUSH1), 0x40, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
		}
		sdb.SetCode(implI, implCode)

		var proxyCode []byte
		if op == vm.DELEGATECALL {
			proxyCode = append(proxyCode,
				byte(vm.PUSH1), 0x40, byte(vm.PUSH1), 0x00,
				byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00,
				byte(vm.PUSH20),
			)
			proxyCode = append(proxyCode, implI[1:]...)
			proxyCode = append(proxyCode,
				byte(vm.PUSH3), 0x01, 0x86, 0xa0,
				byte(vm.DELEGATECALL), byte(vm.POP),
				byte(vm.PUSH1), 0x40, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
			)
		} else {
			proxyCode = append(proxyCode,
				byte(vm.PUSH1), 0x40, byte(vm.PUSH1), 0x00,
				byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00,
				byte(vm.PUSH1), callCodeVal,
				byte(vm.PUSH20),
			)
			proxyCode = append(proxyCode, implI[1:]...)
			proxyCode = append(proxyCode,
				byte(vm.PUSH3), 0x01, 0x86, 0xa0,
				byte(vm.CALLCODE), byte(vm.POP),
				byte(vm.PUSH1), 0x40, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
			)
		}
		sdb.SetCode(proxyP, proxyCode)

		name := "flatCallTracer"
		tr, err := New(&TraceConfig{Tracer: &name})
		if err != nil {
			t.Fatal(err)
		}
		cfg := vm.NewTVMConfig(1, dp)
		cfg.Tracer = tr
		evm := vm.NewTVM(sdb, dp, userA, 1, 1000, tcommon.Address{}, 1, cfg)
		ret, _, err := evm.Call(userA, proxyP, nil, 1_000_000, 100)
		if err != nil {
			t.Fatalf("proxy %v failed: %v", op, err)
		}
		raw, err := tr.GetResult()
		if err != nil {
			t.Fatal(err)
		}
		return ret, raw.([]FlatCallFrame), userA, proxyP, implI
	}

	ret, frames, userA, proxyP, implI := runProxy(t, vm.DELEGATECALL, 0)
	if len(ret) != 64 || !bytes.Equal(ret[12:32], userA[1:]) || ret[63] != 100 {
		t.Fatalf("DELEGATECALL canonical CALLER/CALLVALUE broken: %x", ret)
	}
	if len(frames) != 2 {
		t.Fatalf("DELEGATECALL frame count = %d, want 2", len(frames))
	}
	dc := frames[1]
	if dc.Action.CallType != "delegatecall" || dc.Action.From != addrHex(proxyP) || dc.Action.To != addrHex(implI) || dc.Action.Value != "0x64" {
		t.Fatalf("flatCallTracer delegatecall frame mismatch: %+v", dc)
	}

	retCC, framesCC, _, proxyPCC, implICC := runProxy(t, vm.CALLCODE, 50)
	if len(retCC) != 64 || !bytes.Equal(retCC[12:32], proxyPCC[1:]) || retCC[63] != 50 {
		t.Fatalf("CALLCODE canonical CALLER/CALLVALUE broken: %x", retCC)
	}
	if len(framesCC) != 2 {
		t.Fatalf("CALLCODE frame count = %d, want 2", len(framesCC))
	}
	cc := framesCC[1]
	if cc.Action.CallType != "callcode" || cc.Action.From != addrHex(proxyPCC) || cc.Action.To != addrHex(implICC) || cc.Action.Value != "0x32" {
		t.Fatalf("flatCallTracer callcode frame mismatch: %+v", cc)
	}
}
