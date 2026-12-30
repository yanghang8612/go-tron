package tracers

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"github.com/tronprotocol/go-tron/vm"
)

func traceMachine(t *testing.T, tracer vm.Tracer, cfg vm.TVMConfig) (*vm.TVM, tcommon.Address, tcommon.Address) {
	t.Helper()
	db, err := state.New(tcommon.Hash{}, state.NewDatabase(ethrawdb.NewMemoryDatabase()))
	if err != nil {
		t.Fatal(err)
	}
	caller, owner := tcommon.Address{0x41, 1}, tcommon.Address{0x41, 2}
	db.CreateAccount(caller, corepb.AccountType_Normal)
	db.CreateAccount(owner, corepb.AccountType_Contract)
	dp := state.NewDynamicProperties()
	dp.SetLatestBlockHeaderTimestamp(1000)
	cfg.Tracer = tracer
	return vm.NewTVM(db, dp, caller, 1, 1000, tcommon.Address{}, 1, cfg), caller, owner
}

func TestPrestateNativeOpcodes(t *testing.T) {
	tr, err := newPrestateTracerWithConfig(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range []vm.OpCode{vm.CALLTOKEN, vm.TOKENBALANCE, vm.ISCONTRACT, vm.FREEZE, vm.UNFREEZE, vm.FREEZEEXPIRETIME,
		vm.VOTEWITNESS, vm.WITHDRAWREWARD, vm.FREEZEBALANCEV2, vm.UNFREEZEBALANCEV2, vm.CANCELALLUNFREEZEV2, vm.WITHDRAWEXPIREUNFREEZE,
		vm.DELEGATERESOURCE, vm.UNDELEGATERESOURCE} {
		if !tr.NeedsOpStep(op) {
			t.Errorf("missing %s", op)
		}
	}
	machine, caller, owner := traceMachine(t, tr, vm.TVMConfig{Solidity059: true, TransferTrc10: true, Freeze: true, Vote: true})
	machine.StateDB.SetCode(owner, []byte{
		byte(vm.PUSH1), 111, byte(vm.ISCONTRACT),
		byte(vm.PUSH1), 112, byte(vm.PUSH1), 7, byte(vm.TOKENBALANCE),
		byte(vm.PUSH1), 113, byte(vm.PUSH1), 0, byte(vm.FREEZEEXPIRETIME),
		// One witness (114) and one vote in two ABI arrays.
		byte(vm.PUSH1), 1, byte(vm.PUSH1), 0, byte(vm.MSTORE),
		byte(vm.PUSH1), 114, byte(vm.PUSH1), 32, byte(vm.MSTORE),
		byte(vm.PUSH1), 1, byte(vm.PUSH1), 64, byte(vm.MSTORE),
		byte(vm.PUSH1), 1, byte(vm.PUSH1), 96, byte(vm.MSTORE),
		byte(vm.PUSH1), 0, byte(vm.PUSH1), 1, byte(vm.PUSH1), 64, byte(vm.PUSH1), 1, byte(vm.VOTEWITNESS), byte(vm.STOP),
	})
	if _, _, err := machine.Call(caller, owner, nil, 1000000, 0); err != nil {
		t.Fatal(err)
	}
	for id := byte(111); id <= 114; id++ {
		if tr.pre[tcommon.Address{0: 0x41, 20: id}] == nil {
			t.Errorf("missing native address %d", id)
		}
	}
}

func TestPrestateDelegatedFreezeReceiver(t *testing.T) {
	tr, err := newPrestateTracerWithConfig([]byte(`{"diffMode":true}`))
	if err != nil {
		t.Fatal(err)
	}
	machine, caller, owner := traceMachine(t, tr, vm.TVMConfig{Freeze: true})
	receiver := tcommon.Address{0: 0x41, 20: 77}
	machine.StateDB.AddBalance(owner, 2000000)
	machine.StateDB.SetCode(owner, []byte{byte(vm.PUSH1), 77, byte(vm.PUSH3), 15, 66, 64, byte(vm.PUSH1), 0, byte(vm.FREEZE), byte(vm.STOP)})
	if _, _, err := machine.Call(caller, owner, nil, 1000000, 0); err != nil {
		t.Fatal(err)
	}
	result, err := tr.GetResult()
	if err != nil {
		t.Fatal(err)
	}
	diff := result.(PrestateDiffResult)
	if tr.pre[receiver] == nil || tr.pre[receiver].exists || diff.Post[addrHex(receiver)] == nil {
		t.Fatalf("missing new receiver: %+v", diff)
	}
	a, b := diff.Pre[addrHex(owner)], diff.Post[addrHex(owner)]
	if a == nil || b == nil || a.Balance != int64Hex(2000000) || b.Balance != int64Hex(1000000) {
		t.Fatalf("owner pre/post %v %v", a, b)
	}
}

func TestFlatCallSettledSelfDestruct(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		restricted, self, skipInternal bool
	}{
		{"legacy", false, false, false}, {"legacy self", false, true, true}, {"restricted", true, false, true}, {"restricted self", true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr, _ := newFlatCallTracerWithConfig(nil)
			machine, caller, owner := traceMachine(t, tr, vm.TVMConfig{Vote: true, StakingV2: true, TransferTrc10: true, SelfdestructRestrict: tc.restricted, SkipInternalTransactions: tc.skipInternal})
			db := machine.StateDB
			receiver := tcommon.Address{0x41, 3}
			blackhole := tcommon.Address{0x41, 4}
			machine.SetBlackholeAddress(blackhole)
			if tc.self {
				receiver = owner
			}
			payee := receiver
			if tc.self {
				payee = blackhole
			}
			db.CreateAccount(payee, corepb.AccountType_Normal)
			db.AddBalance(payee, 300)
			db.AddBalance(owner, 100)
			db.SetAllowance(owner, 17)
			db.AddUnfreezeV2(owner, corepb.ResourceCode_BANDWIDTH, 13, 999)
			code := append([]byte{byte(vm.PUSH20)}, receiver[1:]...)
			db.SetCode(owner, append(code, byte(vm.SELFDESTRUCT)))
			if _, _, err := machine.Call(caller, owner, nil, 1000000, 0); err != nil {
				t.Fatal(err)
			}
			result, err := tr.GetResult()
			if err != nil {
				t.Fatal(err)
			}
			frames := result.([]FlatCallFrame)
			if tc.self && tc.restricted {
				if len(frames) != 1 || frames[0].Subtraces != 0 || db.GetBalance(owner) != 100 {
					t.Fatalf("no-op %+v", frames)
				}
				return
			}
			if len(frames) != 2 || frames[1].Type != "suicide" || frames[1].Action.RefundAddress != addrHex(payee) || frames[1].Action.Balance != int64Hex(130) || db.GetBalance(payee) != 430 {
				t.Fatalf("settlement %+v balance %d", frames, db.GetBalance(payee))
			}
		})
	}
}

func TestFlatCallFiltersFailedPrecompileTransfer(t *testing.T) {
	for _, op := range []vm.OpCode{vm.CALL, vm.CALLTOKEN} {
		for _, include := range []bool{false, true} {
			tr, _ := newFlatCallTracerWithConfig(nil)
			tr.cfg.IncludePrecompiles = include
			machine, caller, owner := traceMachine(t, tr, vm.TVMConfig{TransferTrc10: true, Constantinople: true, Solidity059: true})
			machine.StateDB.AddBalance(owner, 20)
			code := []byte{byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0}
			if op == vm.CALLTOKEN {
				code = append(code, byte(vm.PUSH1), 0)
			}
			code = append(code, byte(vm.PUSH1), 1, byte(vm.PUSH1), 2, byte(vm.PUSH2), 255, 255, byte(op), byte(vm.STOP))
			machine.StateDB.SetCode(owner, code)
			_, _, err := machine.Call(caller, owner, nil, 1000000, 0)
			if !errors.Is(err, vm.ErrPrecompileTransferFailure) {
				t.Fatalf("%s error %v", op, err)
			}
			result, err := tr.GetResult()
			if err != nil {
				t.Fatal(err)
			}
			frames := result.([]FlatCallFrame)
			if !include && len(frames) != 1 || include && (len(frames) != 2 || frames[1].Error == "" || frames[1].Action.CallType != strings.ToLower(op.String())) {
				t.Fatalf("include=%t frames %+v", include, frames)
			}
		}
	}
}

func TestStructLoggerPayloadBudgetAndOwnership(t *testing.T) {
	l := NewStructLogger(LogConfig{MaxMemoryBytes: 68, EnableReturnData: true})
	machine, caller, owner := traceMachine(t, l, vm.TVMConfig{})
	machine.StateDB.SetCode(owner, []byte{byte(vm.PUSH1), 1, byte(vm.PUSH1), 2, byte(vm.POP), byte(vm.STOP)})
	if _, _, err := machine.Call(caller, owner, nil, 100000, 0); err != nil {
		t.Fatal(err)
	}
	if l.memoryBytesSaved != 64 || len(l.logs[1].Stack) != 1 || l.logs[2].Stack != nil || len(l.logs[3].Stack) != 1 {
		t.Fatalf("stack budget %d", l.memoryBytesSaved)
	}
	data := []byte{1, 2, 3, 4}
	for i := range 2 {
		l.CaptureState(uint64(i), vm.JUMPDEST, 0, 0, nil, data, 1, nil)
	}
	l.CaptureEnd(data, 0, nil)
	data[0] = 9
	l.CaptureState(2, vm.JUMPDEST, 0, 0, nil, data, 1, nil)
	if l.memoryBytesSaved != 68 || l.logs[6].ReturnData != nil || !bytes.Equal(l.output, []byte{1, 2, 3, 4}) || !bytes.Equal(l.logs[4].ReturnData, l.output) || &l.logs[4].ReturnData[0] != &l.logs[5].ReturnData[0] {
		t.Fatalf("return data budget/ownership %d", l.memoryBytesSaved)
	}
}

func TestStructLoggerStorageDeltaBudget(t *testing.T) {
	l := NewStructLogger(LogConfig{MaxMemoryBytes: 128, DisableStack: true})
	machine, caller, owner := traceMachine(t, l, vm.TVMConfig{})
	var code []byte
	for _, key := range []byte{1, 1, 2, 3} {
		code = append(code, byte(vm.PUSH1), 77, byte(vm.PUSH1), key, byte(vm.SSTORE))
	}
	machine.StateDB.SetCode(owner, append(code, byte(vm.STOP)))
	if _, _, err := machine.Call(caller, owner, nil, 1000000, 0); err != nil {
		t.Fatal(err)
	}
	a, b, c, d := l.logs[2].storageSnap, l.logs[5].storageSnap, l.logs[8].storageSnap, l.logs[11].storageSnap
	if l.memoryBytesSaved != 128 || a == nil || a != b || c == nil || c.parent != a || c.size != 2 || d != nil {
		t.Fatalf("delta snapshots %p %p %p %p budget %d", a, b, c, d, l.memoryBytesSaved)
	}
	result, err := l.GetResult()
	if err != nil {
		t.Fatal(err)
	}
	logs := result.(*ExecutionResult).StructLogs
	if logs[8].Storage == nil || len(*logs[8].Storage) != 2 || logs[11].Storage != nil {
		t.Fatal("incomplete or stale storage after budget exhaustion")
	}
}

func TestFileLoggerFlushRetriesAndSerializes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing", "trace")
	f := NewFileLogger(path)
	f.lines = []string{"retry"}
	if err := f.Flush("first"); err == nil || len(f.lines) != 1 {
		t.Fatal("lost buffered lines on failure")
	}
	if err := os.Mkdir(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := f.Flush("second"); err != nil || len(f.lines) != 0 {
		t.Fatalf("retry failed %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Contains(got, []byte("retry\n")) {
		t.Fatalf("lost trace: %q %v", got, err)
	}
	done := make(chan error, 2)
	for range 2 {
		go func() { done <- f.Flush("concurrent") }()
	}
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}
