package vm

import (
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestPrecompileHookCapturesBN128Calls(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	statedb, err := state.New(tcommon.Hash{}, state.NewDatabase(db))
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	dp := state.NewDynamicProperties()
	dp.SetAllowTvmIstanbul(true)

	caller := tcommon.BytesToAddress([]byte{0x41, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x01, 0x02, 0x03, 0x04, 0x05})
	statedb.CreateAccount(caller, corepb.AccountType_Normal)

	var events []PrecompileCallEvent
	cfg := NewTVMConfig(100, dp)
	cfg.PrecompileHook = func(ev PrecompileCallEvent) {
		events = append(events, ev)
	}
	tvm := NewTVM(statedb, dp, caller, 100, 1_700_000_000_000, tcommon.Address{}, 1, cfg)
	defer ReleaseTVM(tvm)

	// 1. STATICCALL to 0x06 (bn128Add) with 128 zero bytes (point at infinity + point at infinity = infinity).
	if _, _, err := tvm.StaticCall(caller, PrecompileAddress(0x06), make([]byte, 128), 100_000); err != nil {
		t.Fatalf("StaticCall 0x06: %v", err)
	}
	// 2. CALL to 0x07 (bn128Mul) with 96 zero bytes.
	if _, _, err := tvm.Call(caller, PrecompileAddress(0x07), make([]byte, 96), 100_000, 0); err != nil {
		t.Fatalf("Call 0x07: %v", err)
	}
	// 3. STATICCALL to 0x08 (bn128Pairing) with empty input (valid empty pairing -> returns 1).
	if _, _, err := tvm.StaticCall(caller, PrecompileAddress(0x08), nil, 200_000); err != nil {
		t.Fatalf("StaticCall 0x08: %v", err)
	}
	// 4. STATICCALL to 0x08 with malformed length (1 byte -> failure).
	_, _, _ = tvm.StaticCall(caller, PrecompileAddress(0x08), []byte{0x01}, 200_000)

	// 5. Bytecode CALLCODE to 0x06 and DELEGATECALL to 0x07 inside a contract,
	// confirming CALLCODE reports CALLCODE rather than DELEGATECALL.
	contractAddr := tcommon.BytesToAddress([]byte{0x41, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0x00, 0x01, 0x02, 0x03})
	statedb.CreateAccount(contractAddr, corepb.AccountType_Contract)
	code := []byte{
		// CALLCODE(gas=50000, addr=0x06, value=0, inOff=0, inSz=128, outOff=0, outSz=64)
		byte(PUSH1), 0x40, byte(PUSH1), 0x00, byte(PUSH1), 0x80, byte(PUSH1), 0x00,
		byte(PUSH1), 0x00, byte(PUSH1), 0x06, byte(PUSH2), 0xc3, 0x50, byte(CALLCODE), byte(POP),
		// DELEGATECALL(gas=50000, addr=0x07, inOff=0, inSz=96, outOff=0, outSz=64)
		byte(PUSH1), 0x40, byte(PUSH1), 0x00, byte(PUSH1), 0x60, byte(PUSH1), 0x00,
		byte(PUSH1), 0x07, byte(PUSH2), 0xc3, 0x50, byte(DELEGATECALL), byte(POP),
		byte(STOP),
	}
	statedb.SetCode(contractAddr, code)
	if _, _, err := tvm.Call(caller, contractAddr, nil, 300_000, 0); err != nil {
		t.Fatalf("Call contract invoking CALLCODE+DELEGATECALL: %v", err)
	}

	if len(events) != 6 {
		t.Fatalf("expected 6 precompile hook events, got %d", len(events))
	}
	wantDiscs := []uint64{0x06, 0x07, 0x08, 0x08, 0x06, 0x07}
	wantOps := []OpCode{STATICCALL, CALL, STATICCALL, STATICCALL, CALLCODE, DELEGATECALL}
	wantSuccess := []bool{true, true, true, false, true, true}
	wantCallers := []tcommon.Address{caller, caller, caller, caller, contractAddr, caller}
	for i, ev := range events {
		disc, ok := PrecompileDiscriminant(ev.Target)
		if !ok || disc != wantDiscs[i] {
			t.Errorf("event[%d]: got disc=%#x (ok=%v), want %#x", i, disc, ok, wantDiscs[i])
		}
		if ev.Op != wantOps[i] {
			t.Errorf("event[%d]: got op=%s, want %s", i, ev.Op, wantOps[i])
		}
		if ev.Success != wantSuccess[i] {
			t.Errorf("event[%d]: got success=%v, want %v", i, ev.Success, wantSuccess[i])
		}
		if ev.Caller != wantCallers[i] {
			t.Errorf("event[%d]: got caller=%s, want %s", i, ev.Caller.Hex(), wantCallers[i].Hex())
		}
	}
}
