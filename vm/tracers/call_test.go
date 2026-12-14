package tracers_test

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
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

func TestNewTracerSelection(t *testing.T) {
	def, err := tracers.New(nil)
	if err != nil {
		t.Fatalf("default tracer: %v", err)
	}
	if _, ok := def.(*tracers.StructLogger); !ok {
		t.Fatalf("default tracer: got %T, want *StructLogger", def)
	}

	bad := "noSuchTracer"
	if _, err := tracers.New(&tracers.TraceConfig{Tracer: &bad}); err == nil {
		t.Fatal("unknown tracer name must return an error")
	}
}

func TestCallTracerBuildsNestedTree(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(diskdb))
	if err != nil {
		t.Fatal(err)
	}
	owner := tcommon.Address{0x41, 0x01}
	parent := tcommon.Address{0x41, 0x21}
	child := tcommon.Address{0x41, 0x22}
	for _, a := range []tcommon.Address{owner, parent, child} {
		sdb.CreateAccount(a, corepb.AccountType_Contract)
		sdb.SetContract(a, &contractpb.SmartContract{ContractAddress: a.Bytes()})
	}
	sdb.SetCode(child, []byte{byte(vm.STOP)})

	// Parent CALLs child (zero value), then STOPs.
	parentCode := []byte{
		byte(vm.PUSH1), 0x00, // retSize
		byte(vm.PUSH1), 0x00, // retOffset
		byte(vm.PUSH1), 0x00, // argsSize
		byte(vm.PUSH1), 0x00, // argsOffset
		byte(vm.PUSH1), 0x00, // value
		byte(vm.PUSH20),
	}
	parentCode = append(parentCode, child[1:]...)
	parentCode = append(parentCode,
		byte(vm.PUSH2), 0x27, 0x10, // energy 10000
		byte(vm.CALL),
		byte(vm.STOP),
	)
	sdb.SetCode(parent, parentCode)

	name := "callTracer"
	tracer, err := tracers.New(&tracers.TraceConfig{Tracer: &name})
	if err != nil {
		t.Fatalf("new callTracer: %v", err)
	}
	evm := vm.NewTVM(sdb, nil, owner, 1, 1000, tcommon.Address{}, 1, vm.TVMConfig{Tracer: tracer})
	if _, _, err := evm.Call(owner, parent, []byte{0xab, 0xcd}, 1_000_000, 0); err != nil {
		t.Fatalf("call: %v", err)
	}

	res, err := tracer.GetResult()
	if err != nil {
		t.Fatalf("GetResult: %v", err)
	}
	root, ok := res.(*tracers.CallFrame)
	if !ok {
		t.Fatalf("result type: got %T, want *tracers.CallFrame", res)
	}
	if root.Type != "CALL" {
		t.Fatalf("root type: got %q, want CALL", root.Type)
	}
	if root.To != "0x"+hex.EncodeToString(parent[:]) {
		t.Fatalf("root to: got %q, want parent", root.To)
	}
	if root.Input != "0xabcd" {
		t.Fatalf("root input: got %q, want 0xabcd", root.Input)
	}
	if len(root.Calls) != 1 {
		t.Fatalf("root calls: got %d, want 1 nested CALL", len(root.Calls))
	}
	nested := root.Calls[0]
	if nested.Type != "CALL" {
		t.Fatalf("nested type: got %q, want CALL", nested.Type)
	}
	if nested.From != "0x"+hex.EncodeToString(parent[:]) {
		t.Fatalf("nested from: got %q, want parent", nested.From)
	}
	if nested.To != "0x"+hex.EncodeToString(child[:]) {
		t.Fatalf("nested to: got %q, want child", nested.To)
	}
}

func TestCallTracerOnlyTopCallAndFourByteTracer(t *testing.T) {
	caller := tcommon.Address{0x41, 0x10}
	parent := tcommon.Address{0x41, 0x20}
	child := tcommon.Address{0x41, 0x30}
	inputTop := []byte{0xa9, 0x05, 0x9c, 0xbb, 0x01, 0x02, 0x03, 0x04}
	inputSub := []byte{0x70, 0xa0, 0x82, 0x31, 0x05, 0x06}

	callName := "callTracer"
	topOnly, err := tracers.New(&tracers.TraceConfig{
		Tracer:       &callName,
		TracerConfig: []byte(`{"onlyTopCall":true}`),
	})
	if err != nil {
		t.Fatalf("new callTracer onlyTopCall: %v", err)
	}
	topOnly.CaptureStart(caller, parent, false, inputTop, 1000, 0)
	topOnly.CaptureEnter(vm.CALL, parent, child, inputSub, 500, 0)
	topOnly.CaptureExit([]byte{0x01}, 100, nil)
	topOnly.CaptureEnd([]byte{0x02}, 200, nil)
	res, err := topOnly.GetResult()
	if err != nil {
		t.Fatalf("onlyTopCall GetResult: %v", err)
	}
	frame := res.(*tracers.CallFrame)
	if len(frame.Calls) != 0 {
		t.Fatalf("onlyTopCall recorded %d nested calls, want 0", len(frame.Calls))
	}

	fourByteName := "4byteTracer"
	fb, err := tracers.New(&tracers.TraceConfig{Tracer: &fourByteName})
	if err != nil {
		t.Fatalf("new 4byteTracer: %v", err)
	}
	fb.CaptureStart(caller, parent, false, inputTop, 1000, 0)
	fb.CaptureEnter(vm.CALL, parent, child, inputSub, 500, 0)
	fb.CaptureEnter(vm.CALL, parent, child, inputSub, 500, 0)
	fb.CaptureEnter(vm.CREATE, parent, child, inputTop, 500, 0) // ignored (CREATE)
	fb.CaptureEnd(nil, 200, nil)
	fbRes, err := fb.GetResult()
	if err != nil {
		t.Fatalf("4byteTracer GetResult: %v", err)
	}
	counts := fbRes.(map[string]int)
	if counts["0xa9059cbb-4"] != 1 || counts["0x70a08231-2"] != 2 || len(counts) != 2 {
		t.Fatalf("unexpected 4byteTracer counts: %+v", counts)
	}
}

func TestCallTracerWithLogAndRevertDrop(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(db))
	if err != nil {
		t.Fatal(err)
	}
	dp := state.NewDynamicProperties()
	owner := tcommon.Address{0x41, 0x10}
	emitter := tcommon.Address{0x41, 0x20}
	reverter := tcommon.Address{0x41, 0x30}
	sdb.CreateAccount(owner, corepb.AccountType_Normal)
	sdb.CreateAccount(emitter, corepb.AccountType_Contract)
	sdb.CreateAccount(reverter, corepb.AccountType_Contract)

	// PUSH1 0xaa, PUSH1 0x00, MSTORE8, PUSH1 0x77, PUSH1 0x01, PUSH1 0x00, LOG1, STOP
	logCode := []byte{
		byte(vm.PUSH1), 0xaa, byte(vm.PUSH1), 0x00, byte(vm.MSTORE8),
		byte(vm.PUSH1), 0x77, byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x00, byte(vm.LOG1),
		byte(vm.STOP),
	}
	sdb.SetCode(emitter, logCode)
	sdb.SetContract(emitter, &contractpb.SmartContract{ContractAddress: emitter[:]})

	// Same LOG1 followed by REVERT(0, 0).
	revertLogCode := append(append([]byte(nil), logCode[:len(logCode)-1]...),
		byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.REVERT))
	sdb.SetCode(reverter, revertLogCode)
	sdb.SetContract(reverter, &contractpb.SmartContract{ContractAddress: reverter[:]})

	callName := "callTracer"
	tr, err := tracers.New(&tracers.TraceConfig{
		Tracer:       &callName,
		TracerConfig: []byte(`{"withLog":true}`),
	})
	if err != nil {
		t.Fatalf("new callTracer withLog: %v", err)
	}
	cfg := vm.NewTVMConfig(1, dp)
	cfg.Tracer = tr
	evm := vm.NewTVM(sdb, dp, owner, 1, 1000, tcommon.Address{}, 1, cfg)
	if _, _, err := evm.Call(owner, emitter, nil, 1_000_000, 0); err != nil {
		t.Fatalf("emitter call: %v", err)
	}
	res, err := tr.GetResult()
	if err != nil {
		t.Fatalf("GetResult: %v", err)
	}
	frame := res.(*tracers.CallFrame)
	if len(frame.Logs) != 1 {
		t.Fatalf("expected 1 captured log, got %d (%+v)", len(frame.Logs), frame.Logs)
	}
	if frame.Logs[0].Address != "0x"+hex.EncodeToString(emitter[:]) || len(frame.Logs[0].Topics) != 1 || frame.Logs[0].Data != "0xaa" {
		t.Fatalf("unexpected captured log: %+v", frame.Logs[0])
	}

	// Reverted call must drop its logs.
	trRev, err := tracers.New(&tracers.TraceConfig{
		Tracer:       &callName,
		TracerConfig: []byte(`{"withLog":true}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg.Tracer = trRev
	evmRev := vm.NewTVM(sdb, dp, owner, 1, 1000, tcommon.Address{}, 1, cfg)
	_, _, _ = evmRev.Call(owner, reverter, nil, 1_000_000, 0)
	revRes, err := trRev.GetResult()
	if err != nil {
		t.Fatal(err)
	}
	revFrame := revRes.(*tracers.CallFrame)
	if revFrame.Error == "" || len(revFrame.Logs) != 0 {
		t.Fatalf("reverted frame should have error and 0 logs, got err=%q logs=%+v", revFrame.Error, revFrame.Logs)
	}
}

func TestPrestateTracerDefaultAndDiffModeAndTraceDeadline(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(db))
	if err != nil {
		t.Fatal(err)
	}
	dp := state.NewDynamicProperties()
	owner := tcommon.Address{0x41, 0x11}
	target := tcommon.Address{0x41, 0x22}
	sdb.CreateAccount(owner, corepb.AccountType_Normal)
	sdb.AddBalance(owner, 5000)
	sdb.CreateAccount(target, corepb.AccountType_Contract)
	sdb.AddBalance(target, 100)

	slot0 := tcommon.Hash{}
	oldVal := tcommon.BytesToHash([]byte{0x07})
	sdb.SetState(target, slot0, oldVal)
	// Direct SSTORE without prior SLOAD: PUSH1 0x09, PUSH1 0x00, SSTORE, STOP
	storeCode := []byte{byte(vm.PUSH1), 0x09, byte(vm.PUSH1), 0x00, byte(vm.SSTORE), byte(vm.STOP)}
	sdb.SetCode(target, storeCode)
	sdb.SetContract(target, &contractpb.SmartContract{ContractAddress: target[:]})

	name := "prestateTracer"
	// 1. Default pre-state mode.
	trPre, err := tracers.New(&tracers.TraceConfig{Tracer: &name})
	if err != nil {
		t.Fatal(err)
	}
	cfg := vm.NewTVMConfig(1, dp)
	cfg.Tracer = trPre
	evm := vm.NewTVM(sdb, dp, owner, 1, 1000, tcommon.Address{}, 1, cfg)
	if _, _, err := evm.Call(owner, target, nil, 1_000_000, 200); err != nil {
		t.Fatalf("call prestate: %v", err)
	}
	preRes, err := trPre.GetResult()
	if err != nil {
		t.Fatal(err)
	}
	preMap := preRes.(map[string]*tracers.PrestateAccount)
	targetHex := "0x" + hex.EncodeToString(target[:])
	slot0Hex := "0x" + hex.EncodeToString(slot0[:])
	oldValHex := "0x" + hex.EncodeToString(oldVal[:])
	if preMap[targetHex] == nil || preMap[targetHex].Storage[slot0Hex] != oldValHex {
		t.Fatalf("default prestate missed exact pre-SSTORE slot value: %+v", preMap[targetHex])
	}

	// 2. diffMode=true: verify pre vs post balance + storage diff.
	sdb2, err := state.New(tcommon.Hash{}, state.NewDatabase(ethrawdb.NewMemoryDatabase()))
	if err != nil {
		t.Fatal(err)
	}
	dp2 := state.NewDynamicProperties()
	sdb2.CreateAccount(owner, corepb.AccountType_Normal)
	sdb2.AddBalance(owner, 5000)
	sdb2.CreateAccount(target, corepb.AccountType_Contract)
	sdb2.AddBalance(target, 100)
	sdb2.SetState(target, slot0, oldVal)
	sdb2.SetCode(target, storeCode)
	sdb2.SetContract(target, &contractpb.SmartContract{ContractAddress: target[:]})

	trDiff, err := tracers.New(&tracers.TraceConfig{
		Tracer:       &name,
		TracerConfig: []byte(`{"diffMode":true}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg2 := vm.NewTVMConfig(1, dp2)
	cfg2.Tracer = trDiff
	evm2 := vm.NewTVM(sdb2, dp2, owner, 1, 1000, tcommon.Address{}, 1, cfg2)
	if _, _, err := evm2.Call(owner, target, nil, 1_000_000, 200); err != nil {
		t.Fatalf("call diffMode: %v", err)
	}
	diffRes, err := trDiff.GetResult()
	if err != nil {
		t.Fatal(err)
	}
	diff := diffRes.(tracers.PrestateDiffResult)
	newValHex := "0x" + hex.EncodeToString(tcommon.BytesToHash([]byte{0x09}).Bytes())
	if diff.Pre[targetHex] == nil || diff.Post[targetHex] == nil {
		t.Fatalf("diffMode missing target account: %+v", diff)
	}
	if diff.Pre[targetHex].Storage[slot0Hex] != oldValHex || diff.Post[targetHex].Storage[slot0Hex] != newValHex {
		t.Fatalf("diffMode storage mismatch: pre=%+v post=%+v", diff.Pre[targetHex], diff.Post[targetHex])
	}
	if diff.Pre[targetHex].Balance != "0x64" || diff.Post[targetHex].Balance != "0x12c" {
		t.Fatalf("diffMode balance mismatch: pre=%q post=%q", diff.Pre[targetHex].Balance, diff.Post[targetHex].Balance)
	}

	// 3. ParseTimeout & TraceDeadline enforcement on infinite loop bytecode:
	// JUMPDEST (0x5b), PUSH1 0x00, JUMP (0x56)
	badTimeout := "not-a-duration"
	if _, err := tracers.ParseTimeout(&tracers.TraceConfig{Timeout: &badTimeout}); err == nil {
		t.Fatal("expected error for malformed timeout")
	}
	negTimeout := "-1s"
	if _, err := tracers.ParseTimeout(&tracers.TraceConfig{Timeout: &negTimeout}); err == nil {
		t.Fatal("expected error for non-positive timeout")
	}
	okTimeout := "50ms"
	if d, err := tracers.ParseTimeout(&tracers.TraceConfig{Timeout: &okTimeout}); err != nil || d != 50*time.Millisecond {
		t.Fatalf("ParseTimeout(50ms) = (%v, %v)", d, err)
	}

	loopAddr := tcommon.Address{0x41, 0x99}
	sdb2.CreateAccount(loopAddr, corepb.AccountType_Contract)
	sdb2.SetCode(loopAddr, []byte{byte(vm.JUMPDEST), byte(vm.PUSH1), 0x00, byte(vm.JUMP)})
	sdb2.SetContract(loopAddr, &contractpb.SmartContract{ContractAddress: loopAddr[:]})
	trLoop, _ := tracers.New(&tracers.TraceConfig{})
	cfgLoop := vm.NewTVMConfig(1, dp2)
	cfgLoop.Tracer = trLoop
	cfgLoop.TraceDeadline = time.Now().Add(-time.Millisecond)
	evmLoop := vm.NewTVM(sdb2, dp2, owner, 1, 1000, tcommon.Address{}, 1, cfgLoop)
	if _, _, err := evmLoop.Call(owner, loopAddr, nil, 10_000_000, 0); !errors.Is(err, vm.ErrTraceTimeout) {
		t.Fatalf("expired TraceDeadline call err = %v, want vm.ErrTraceTimeout", err)
	}
}

type nestedDeadlineWaitTracer struct {
	vm.Tracer
	deadline    time.Time
	targetDepth int
	waited      bool
}

func (d *nestedDeadlineWaitTracer) CaptureState(pc uint64, op vm.OpCode, energy, cost uint64, scope *vm.ScopeContext, rData []byte, depth int, err error) {
	if !d.waited && depth >= d.targetDepth {
		d.waited = true
		if rem := time.Until(d.deadline); rem > 0 {
			time.Sleep(rem + 2*time.Millisecond)
		}
	}
	d.Tracer.CaptureState(pc, op, energy, cost, scope, rData, depth, err)
}

func TestPrestateTracerSelfDestructStaticCallAndNestedTimeout(t *testing.T) {
	// 1. V2: Nested CALL into an infinite-loop callee must propagate
	// vm.ErrTraceTimeout out of the outer CALL rather than swallowing it into 0.
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(ethrawdb.NewMemoryDatabase()))
	if err != nil {
		t.Fatal(err)
	}
	dp := state.NewDynamicProperties()
	owner := tcommon.Address{0x41, 0x11}
	callerAddr := tcommon.Address{0x41, 0x22}
	calleeAddr := tcommon.Address{0x41, 0x33}
	sdb.CreateAccount(owner, corepb.AccountType_Normal)
	sdb.CreateAccount(callerAddr, corepb.AccountType_Contract)
	sdb.CreateAccount(calleeAddr, corepb.AccountType_Contract)
	sdb.SetCode(calleeAddr, []byte{byte(vm.JUMPDEST), byte(vm.PUSH1), 0x00, byte(vm.JUMP)})
	sdb.SetContract(calleeAddr, &contractpb.SmartContract{ContractAddress: calleeAddr[:]})
	// Caller does CALL(gas=500000, addr=calleeAddr, value=0, 0, 0, 0, 0), POP, STOP
	var callerCode []byte
	callerCode = append(callerCode,
		byte(vm.PUSH1), 0x00, // retLen
		byte(vm.PUSH1), 0x00, // retOff
		byte(vm.PUSH1), 0x00, // argLen
		byte(vm.PUSH1), 0x00, // argOff
		byte(vm.PUSH1), 0x00, // value
		byte(vm.PUSH20),
	)
	callerCode = append(callerCode, calleeAddr[1:]...)
	callerCode = append(callerCode,
		byte(vm.PUSH3), 0x07, 0xa1, 0x20, // 500_000 gas
		byte(vm.CALL),
		byte(vm.POP),
		byte(vm.STOP),
	)
	sdb.SetCode(callerAddr, callerCode)
	sdb.SetContract(callerAddr, &contractpb.SmartContract{ContractAddress: callerAddr[:]})

	trTimeout, _ := tracers.New(&tracers.TraceConfig{})
	cfgTimeout := vm.NewTVMConfig(1, dp)
	nestedDeadline := time.Now().Add(50 * time.Millisecond)
	waitNested := &nestedDeadlineWaitTracer{
		Tracer:      trTimeout,
		deadline:    nestedDeadline,
		targetDepth: 2,
	}
	cfgTimeout.Tracer = waitNested
	cfgTimeout.TraceDeadline = nestedDeadline
	evmTimeout := vm.NewTVM(sdb, dp, owner, 1, 1000, tcommon.Address{}, 1, cfgTimeout)
	if _, _, err := evmTimeout.Call(owner, callerAddr, nil, 10_000_000, 0); !errors.Is(err, vm.ErrTraceTimeout) {
		t.Fatalf("nested CALL timeout err = %v, want vm.ErrTraceTimeout", err)
	}
	if !waitNested.waited {
		t.Fatal("expected nested CALL timeout test to enter depth >= 2 before timing out")
	}

	// 2. V4: SELFDESTRUCT captures beneficiary PRE-transfer balance in both
	// default mode and diffMode=true.
	runSelfDestruct := func(diffMode bool) interface{} {
		sdbSD, err := state.New(tcommon.Hash{}, state.NewDatabase(ethrawdb.NewMemoryDatabase()))
		if err != nil {
			t.Fatal(err)
		}
		dpSD := state.NewDynamicProperties()
		dpSD.SetAllowTvmConstantinople(true)
		dpSD.SetAllowTvmSolidity059(true)
		victim := tcommon.Address{0x41, 0x44}
		beneficiary := tcommon.Address{0x41, 0x55}
		sdbSD.CreateAccount(owner, corepb.AccountType_Normal)
		sdbSD.CreateAccount(beneficiary, corepb.AccountType_Normal)
		sdbSD.AddBalance(beneficiary, 1000)
		sdbSD.CreateAccount(victim, corepb.AccountType_Contract)
		sdbSD.AddBalance(victim, 500)
		var sdCode []byte
		sdCode = append(sdCode, byte(vm.PUSH20))
		sdCode = append(sdCode, beneficiary[1:]...)
		sdCode = append(sdCode, byte(vm.SELFDESTRUCT))
		sdbSD.SetCode(victim, sdCode)
		sdbSD.SetContract(victim, &contractpb.SmartContract{ContractAddress: victim[:]})

		name := "prestateTracer"
		var rawCfg []byte
		if diffMode {
			rawCfg = []byte(`{"diffMode":true}`)
		}
		tr, err := tracers.New(&tracers.TraceConfig{Tracer: &name, TracerConfig: rawCfg})
		if err != nil {
			t.Fatal(err)
		}
		cfgSD := vm.NewTVMConfig(1, dpSD)
		cfgSD.Tracer = tr
		evmSD := vm.NewTVM(sdbSD, dpSD, owner, 1, 1000, tcommon.Address{}, 1, cfgSD)
		if _, _, err := evmSD.Call(owner, victim, nil, 1_000_000, 0); err != nil {
			t.Fatalf("SELFDESTRUCT call (diffMode=%v): %v", diffMode, err)
		}
		res, err := tr.GetResult()
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	beneficiaryHex := "0x" + hex.EncodeToString((tcommon.Address{0x41, 0x55}).Bytes())
	victimHex := "0x" + hex.EncodeToString((tcommon.Address{0x41, 0x44}).Bytes())

	preSD := runSelfDestruct(false).(map[string]*tracers.PrestateAccount)
	if preSD[beneficiaryHex] == nil || preSD[beneficiaryHex].Balance != "0x3e8" {
		t.Fatalf("SELFDESTRUCT default prestate beneficiary = %+v, want pre-balance 0x3e8 (1000)", preSD[beneficiaryHex])
	}
	diffSD := runSelfDestruct(true).(tracers.PrestateDiffResult)
	if diffSD.Pre[beneficiaryHex] == nil || diffSD.Post[beneficiaryHex] == nil ||
		diffSD.Pre[beneficiaryHex].Balance != "0x3e8" || diffSD.Post[beneficiaryHex].Balance != "0x5dc" {
		t.Fatalf("SELFDESTRUCT diffMode beneficiary pre=%+v post=%+v, want 0x3e8 -> 0x5dc", diffSD.Pre[beneficiaryHex], diffSD.Post[beneficiaryHex])
	}
	if diffSD.Pre[victimHex] == nil || diffSD.Pre[victimHex].Balance != "0x1f4" || diffSD.Post[victimHex] != nil {
		t.Fatalf("SELFDESTRUCT diffMode victim pre=%+v post=%+v, want pre 0x1f4 and nil post", diffSD.Pre[victimHex], diffSD.Post[victimHex])
	}

	// 3. V5: STATICCALL attempting SSTORE (ErrWriteProtection) must NOT
	// fabricate a phantom zero pre-state storage diff for an untouched slot.
	sdbStatic, err := state.New(tcommon.Hash{}, state.NewDatabase(ethrawdb.NewMemoryDatabase()))
	if err != nil {
		t.Fatal(err)
	}
	dpStatic := state.NewDynamicProperties()
	dpStatic.SetAllowTvmConstantinople(true)
	outerStatic := tcommon.Address{0x41, 0x66}
	innerStatic := tcommon.Address{0x41, 0x77}
	sdbStatic.CreateAccount(owner, corepb.AccountType_Normal)
	sdbStatic.CreateAccount(outerStatic, corepb.AccountType_Contract)
	sdbStatic.CreateAccount(innerStatic, corepb.AccountType_Contract)
	sdbStatic.SetState(innerStatic, tcommon.Hash{}, tcommon.BytesToHash([]byte{0x42}))
	// Inner tries SSTORE(0, 0x99) -> fails with ErrWriteProtection under STATICCALL.
	sdbStatic.SetCode(innerStatic, []byte{byte(vm.PUSH1), 0x99, byte(vm.PUSH1), 0x00, byte(vm.SSTORE), byte(vm.STOP)})
	sdbStatic.SetContract(innerStatic, &contractpb.SmartContract{ContractAddress: innerStatic[:]})
	// Outer invokes STATICCALL(gas=100000, addr=innerStatic, 0, 0, 0, 0), POP, STOP (succeeds!).
	var outerCode []byte
	outerCode = append(outerCode,
		byte(vm.PUSH1), 0x00,
		byte(vm.PUSH1), 0x00,
		byte(vm.PUSH1), 0x00,
		byte(vm.PUSH1), 0x00,
		byte(vm.PUSH20),
	)
	outerCode = append(outerCode, innerStatic[1:]...)
	outerCode = append(outerCode,
		byte(vm.PUSH3), 0x01, 0x86, 0xa0, // 100_000 gas
		byte(vm.STATICCALL),
		byte(vm.POP),
		byte(vm.STOP),
	)
	sdbStatic.SetCode(outerStatic, outerCode)
	sdbStatic.SetContract(outerStatic, &contractpb.SmartContract{ContractAddress: outerStatic[:]})

	name := "prestateTracer"
	trStatic, err := tracers.New(&tracers.TraceConfig{Tracer: &name, TracerConfig: []byte(`{"diffMode":true}`)})
	if err != nil {
		t.Fatal(err)
	}
	cfgStatic := vm.NewTVMConfig(1, dpStatic)
	cfgStatic.Tracer = trStatic
	evmStatic := vm.NewTVM(sdbStatic, dpStatic, owner, 1, 1000, tcommon.Address{}, 1, cfgStatic)
	if _, _, err := evmStatic.Call(owner, outerStatic, nil, 1_000_000, 0); err != nil {
		t.Fatalf("outer STATICCALL failed: %v", err)
	}
	staticDiff := trStatic.GetResult
	resStatic, err := staticDiff()
	if err != nil {
		t.Fatal(err)
	}
	diffStatic := resStatic.(tracers.PrestateDiffResult)
	if len(diffStatic.Pre) != 0 || len(diffStatic.Post) != 0 {
		t.Fatalf("STATICCALL SSTORE rejection fabricated phantom diff: pre=%+v post=%+v", diffStatic.Pre, diffStatic.Post)
	}
}

// buildDelegateCallProxyFixture builds User A -> Proxy P -> (DELEGATECALL / CALLCODE) Impl I.
// Impl I returns abi.encode(msg.sender, msg.value) (64 bytes).
func buildDelegateCallProxyFixture(t testing.TB, op vm.OpCode, callCodeVal byte) (*state.StateDB, *state.DynamicProperties, tcommon.Address, tcommon.Address, tcommon.Address) {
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

	// Impl I: MSTORE(0, CALLER); MSTORE(32, CALLVALUE); RETURN(0, 64)
	implCode := []byte{
		byte(vm.CALLER), byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.CALLVALUE), byte(vm.PUSH1), 0x20, byte(vm.MSTORE),
		byte(vm.PUSH1), 0x40, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	}
	sdb.SetCode(implI, implCode)

	var proxyCode []byte
	if op == vm.DELEGATECALL {
		// DELEGATECALL(gas=100000, addr=implI, 0, 0, 0, 64), POP, RETURN(0, 64)
		proxyCode = append(proxyCode,
			byte(vm.PUSH1), 0x40, // retSize
			byte(vm.PUSH1), 0x00, // retOff
			byte(vm.PUSH1), 0x00, // argSize
			byte(vm.PUSH1), 0x00, // argOff
			byte(vm.PUSH20),
		)
		proxyCode = append(proxyCode, implI[1:]...)
		proxyCode = append(proxyCode,
			byte(vm.PUSH3), 0x01, 0x86, 0xa0,
			byte(vm.DELEGATECALL),
			byte(vm.POP),
			byte(vm.PUSH1), 0x40, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
		)
	} else {
		// CALLCODE(gas=100000, addr=implI, value=callCodeVal, 0, 0, 0, 64), POP, RETURN(0, 64)
		proxyCode = append(proxyCode,
			byte(vm.PUSH1), 0x40,
			byte(vm.PUSH1), 0x00,
			byte(vm.PUSH1), 0x00,
			byte(vm.PUSH1), 0x00,
			byte(vm.PUSH1), callCodeVal,
			byte(vm.PUSH20),
		)
		proxyCode = append(proxyCode, implI[1:]...)
		proxyCode = append(proxyCode,
			byte(vm.PUSH3), 0x01, 0x86, 0xa0,
			byte(vm.CALLCODE),
			byte(vm.POP),
			byte(vm.PUSH1), 0x40, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
		)
	}
	sdb.SetCode(proxyP, proxyCode)
	return sdb, dp, userA, proxyP, implI
}

// TestCallTracerDelegateCallAndCallCodeFromAndValue verifies EXEC-04:
// User A --(value=100)--> Proxy P --(DELEGATECALL)--> Impl I preserves canonical
// CALLER==A and CALLVALUE==100 while callTracer reports From==P, To==I, Value=="".
// CALLCODE with value=50 reports From==P, To==I, Value=="0x32".
func TestCallTracerDelegateCallAndCallCodeFromAndValue(t *testing.T) {
	t.Run("DELEGATECALL", func(t *testing.T) {
		sdb, dp, userA, proxyP, implI := buildDelegateCallProxyFixture(t, vm.DELEGATECALL, 0)
		name := "callTracer"
		tr, err := tracers.New(&tracers.TraceConfig{Tracer: &name})
		if err != nil {
			t.Fatal(err)
		}
		cfg := vm.NewTVMConfig(1, dp)
		cfg.Tracer = tr
		evm := vm.NewTVM(sdb, dp, userA, 1, 1000, tcommon.Address{}, 1, cfg)
		ret, _, err := evm.Call(userA, proxyP, []byte{0x12, 0x34}, 1_000_000, 100)
		if err != nil {
			t.Fatalf("proxy DELEGATECALL failed: %v", err)
		}
		if len(ret) != 64 {
			t.Fatalf("return length = %d, want 64", len(ret))
		}
		// Canonical parity: Impl I observed CALLER == userA and CALLVALUE == 100.
		if !bytes.Equal(ret[12:32], userA[1:]) {
			t.Fatalf("Impl I CALLER = %x, want userA %x", ret[12:32], userA[1:])
		}
		if ret[63] != 100 {
			t.Fatalf("Impl I CALLVALUE = %d, want 100", ret[63])
		}

		res, err := tr.GetResult()
		if err != nil {
			t.Fatal(err)
		}
		root := res.(*tracers.CallFrame)
		if root.From != "0x"+hex.EncodeToString(userA[:]) || root.To != "0x"+hex.EncodeToString(proxyP[:]) || root.Value != "0x64" {
			t.Fatalf("unexpected root call frame: %+v", root)
		}
		if len(root.Calls) != 1 {
			t.Fatalf("expected 1 nested call, got %d", len(root.Calls))
		}
		dc := root.Calls[0]
		if dc.Type != "DELEGATECALL" {
			t.Fatalf("nested type = %q, want DELEGATECALL", dc.Type)
		}
		if dc.From != "0x"+hex.EncodeToString(proxyP[:]) {
			t.Fatalf("DELEGATECALL From = %q, want Proxy P %q", dc.From, "0x"+hex.EncodeToString(proxyP[:]))
		}
		if dc.To != "0x"+hex.EncodeToString(implI[:]) {
			t.Fatalf("DELEGATECALL To = %q, want Impl I %q", dc.To, "0x"+hex.EncodeToString(implI[:]))
		}
		if dc.Value != "" {
			t.Fatalf("DELEGATECALL Value = %q, want empty (omitted in JSON)", dc.Value)
		}
		rawJSON, err := json.Marshal(dc)
		if err != nil {
			t.Fatal(err)
		}
		var m map[string]any
		if err := json.Unmarshal(rawJSON, &m); err != nil {
			t.Fatal(err)
		}
		if _, hasVal := m["value"]; hasVal {
			t.Fatalf("DELEGATECALL JSON must omit value field, got %s", rawJSON)
		}
	})

	t.Run("CALLCODE", func(t *testing.T) {
		sdb, dp, userA, proxyP, implI := buildDelegateCallProxyFixture(t, vm.CALLCODE, 50)
		name := "callTracer"
		tr, err := tracers.New(&tracers.TraceConfig{Tracer: &name})
		if err != nil {
			t.Fatal(err)
		}
		cfg := vm.NewTVMConfig(1, dp)
		cfg.Tracer = tr
		evm := vm.NewTVM(sdb, dp, userA, 1, 1000, tcommon.Address{}, 1, cfg)
		ret, _, err := evm.Call(userA, proxyP, nil, 1_000_000, 100)
		if err != nil {
			t.Fatalf("proxy CALLCODE failed: %v", err)
		}
		if len(ret) != 64 || !bytes.Equal(ret[12:32], proxyP[1:]) || ret[63] != 50 {
			t.Fatalf("Impl I CALLCODE observed wrong CALLER/CALLVALUE: %x", ret)
		}
		res, err := tr.GetResult()
		if err != nil {
			t.Fatal(err)
		}
		root := res.(*tracers.CallFrame)
		if len(root.Calls) != 1 {
			t.Fatalf("expected 1 nested call, got %d", len(root.Calls))
		}
		cc := root.Calls[0]
		if cc.Type != "CALLCODE" || cc.From != "0x"+hex.EncodeToString(proxyP[:]) || cc.To != "0x"+hex.EncodeToString(implI[:]) || cc.Value != "0x32" {
			t.Fatalf("CALLCODE frame mismatch: %+v", cc)
		}
	})
}

// opaqueTracerWrapper strips StepTraceCapability (while preserving all other
// optional tracer interfaces) so EXEC-05 differential tests compare fast
// capability-aware tracing against the legacy full-step path byte-for-byte.
type opaqueTracerWrapper struct {
	inner tracers.Tracer
}

func (w *opaqueTracerWrapper) CaptureStart(from, to tcommon.Address, create bool, input []byte, energy uint64, value int64) {
	w.inner.CaptureStart(from, to, create, input, energy, value)
}
func (w *opaqueTracerWrapper) CaptureEnd(output []byte, energyUsed uint64, err error) {
	w.inner.CaptureEnd(output, energyUsed, err)
}
func (w *opaqueTracerWrapper) CaptureEnter(typ vm.OpCode, from, to tcommon.Address, input []byte, energy uint64, value int64) {
	w.inner.CaptureEnter(typ, from, to, input, energy, value)
}
func (w *opaqueTracerWrapper) CaptureExit(output []byte, energyUsed uint64, err error) {
	w.inner.CaptureExit(output, energyUsed, err)
}
func (w *opaqueTracerWrapper) CaptureState(pc uint64, op vm.OpCode, energy, cost uint64, scope *vm.ScopeContext, rData []byte, depth int, err error) {
	w.inner.CaptureState(pc, op, energy, cost, scope, rData, depth, err)
}
func (w *opaqueTracerWrapper) CaptureFault(pc uint64, op vm.OpCode, energy, cost uint64, scope *vm.ScopeContext, depth int, err error) {
	w.inner.CaptureFault(pc, op, energy, cost, scope, depth, err)
}
func (w *opaqueTracerWrapper) CaptureLog(addr tcommon.Address, topics []tcommon.Hash, data []byte) {
	if lt, ok := w.inner.(vm.LogTracer); ok {
		lt.CaptureLog(addr, topics, data)
	}
}
func (w *opaqueTracerWrapper) SetStateReader(r vm.TraceStateReader) {
	if sat, ok := w.inner.(vm.StateAwareTracer); ok {
		sat.SetStateReader(r)
	}
}
func (w *opaqueTracerWrapper) CapturePreSStore(addr tcommon.Address, slot, prevVal tcommon.Hash) {
	if ps, ok := w.inner.(vm.PreSStoreTracer); ok {
		ps.CapturePreSStore(addr, slot, prevVal)
	}
}
func (w *opaqueTracerWrapper) CapturePreSelfDestruct(contractAddr, beneficiary tcommon.Address) {
	if psd, ok := w.inner.(vm.PreSelfDestructTracer); ok {
		psd.CapturePreSelfDestruct(contractAddr, beneficiary)
	}
}
func (w *opaqueTracerWrapper) MarkPrecompileFrame() {
	if pt, ok := w.inner.(vm.PrecompileTracer); ok {
		pt.MarkPrecompileFrame()
	}
}
func (w *opaqueTracerWrapper) CaptureStepBegin(pc uint64, op vm.OpCode, energy uint64, scope *vm.ScopeContext, rData []byte, depth int) int {
	if tp, ok := w.inner.(vm.TwoPhaseStepTracer); ok {
		return tp.CaptureStepBegin(pc, op, energy, scope, rData, depth)
	}
	return -1
}
func (w *opaqueTracerWrapper) CaptureStepEnd(slot int, cost uint64, err error) {
	if tp, ok := w.inner.(vm.TwoPhaseStepTracer); ok {
		tp.CaptureStepEnd(slot, cost, err)
	}
}
func (w *opaqueTracerWrapper) GetResult() (interface{}, error) {
	return w.inner.GetResult()
}

// buildTracerWorkloadFixture builds a multi-frame contract workload exercising
// arithmetic, memory, SLOAD/SSTORE, LOG1, DELEGATECALL, BALANCE, and SELFDESTRUCT.
func buildTracerWorkloadFixture(t testing.TB, arithLoops int) (*state.StateDB, *state.DynamicProperties, tcommon.Address, tcommon.Address) {
	t.Helper()
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(ethrawdb.NewMemoryDatabase()))
	if err != nil {
		t.Fatal(err)
	}
	dp := state.NewDynamicProperties()
	owner := tcommon.Address{0x41, 0x10}
	root := tcommon.Address{0x41, 0x20}
	helper := tcommon.Address{0x41, 0x30}
	suicider := tcommon.Address{0x41, 0x40}
	beneficiary := tcommon.Address{0x41, 0x50}

	sdb.CreateAccount(owner, corepb.AccountType_Normal)
	sdb.AddBalance(owner, 100_000)
	for _, a := range []tcommon.Address{root, helper, suicider} {
		sdb.CreateAccount(a, corepb.AccountType_Contract)
		sdb.AddBalance(a, 500)
		sdb.SetContract(a, &contractpb.SmartContract{ContractAddress: a[:]})
	}
	sdb.CreateAccount(beneficiary, corepb.AccountType_Normal)

	// Helper: SLOAD(0), ADD 1, SSTORE(0), BALANCE(owner), POP, LOG1, RETURN(0, 32)
	var helperCode []byte
	helperCode = append(helperCode,
		byte(vm.PUSH1), 0x00, byte(vm.SLOAD),
		byte(vm.PUSH1), 0x01, byte(vm.ADD),
		byte(vm.DUP1), byte(vm.PUSH1), 0x00, byte(vm.SSTORE),
		byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.PUSH20),
	)
	helperCode = append(helperCode, owner[1:]...)
	helperCode = append(helperCode,
		byte(vm.BALANCE), byte(vm.POP),
		byte(vm.PUSH1), 0xab, byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.LOG1),
		byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	)
	sdb.SetCode(helper, helperCode)

	// Suicider: SELFDESTRUCT(beneficiary)
	var suicideCode []byte
	suicideCode = append(suicideCode, byte(vm.PUSH20))
	suicideCode = append(suicideCode, beneficiary[1:]...)
	suicideCode = append(suicideCode, byte(vm.SELFDESTRUCT))
	sdb.SetCode(suicider, suicideCode)

	// Root: arithmetic loop, DELEGATECALL helper, CALL suicider, RETURN(0, 32)
	var rootCode []byte
	rootCode = append(rootCode, byte(vm.PUSH1), 0x01)
	for i := 0; i < arithLoops; i++ {
		rootCode = append(rootCode, byte(vm.PUSH1), 0x03, byte(vm.ADD), byte(vm.PUSH1), 0x01, byte(vm.XOR))
	}
	rootCode = append(rootCode, byte(vm.PUSH1), 0x00, byte(vm.MSTORE))
	// DELEGATECALL(gas=200000, helper, 0, 4, 0, 32)
	rootCode = append(rootCode,
		byte(vm.PUSH1), 0x20,
		byte(vm.PUSH1), 0x00,
		byte(vm.PUSH1), 0x04,
		byte(vm.PUSH1), 0x00,
		byte(vm.PUSH20),
	)
	rootCode = append(rootCode, helper[1:]...)
	rootCode = append(rootCode,
		byte(vm.PUSH3), 0x03, 0x0d, 0x40,
		byte(vm.DELEGATECALL), byte(vm.POP),
	)
	// CALL(gas=200000, suicider, 0, 0, 0, 0, 0)
	rootCode = append(rootCode,
		byte(vm.PUSH1), 0x00,
		byte(vm.PUSH1), 0x00,
		byte(vm.PUSH1), 0x00,
		byte(vm.PUSH1), 0x00,
		byte(vm.PUSH1), 0x00,
		byte(vm.PUSH20),
	)
	rootCode = append(rootCode, suicider[1:]...)
	rootCode = append(rootCode,
		byte(vm.PUSH3), 0x03, 0x0d, 0x40,
		byte(vm.CALL), byte(vm.POP),
		byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	)
	sdb.SetCode(root, rootCode)
	return sdb, dp, owner, root
}

// TestTracerStepCapabilityDifferentialParity verifies EXEC-05: capability-aware
// built-in tracers produce byte-identical JSON compared to running the exact
// same tracer through an opaque wrapper that forces full per-opcode snapshots.
func TestTracerStepCapabilityDifferentialParity(t *testing.T) {
	strPtr := func(s string) *string { return &s }
	cases := []struct {
		name string
		cfg  *tracers.TraceConfig
	}{
		{"callTracer_default", &tracers.TraceConfig{Tracer: strPtr("callTracer")}},
		{"callTracer_withLog", &tracers.TraceConfig{Tracer: strPtr("callTracer"), TracerConfig: json.RawMessage(`{"withLog":true}`)}},
		{"4byteTracer", &tracers.TraceConfig{Tracer: strPtr("4byteTracer")}},
		{"flatCallTracer_default", &tracers.TraceConfig{Tracer: strPtr("flatCallTracer")}},
		{"prestateTracer_default", &tracers.TraceConfig{Tracer: strPtr("prestateTracer")}},
		{"prestateTracer_diffMode", &tracers.TraceConfig{Tracer: strPtr("prestateTracer"), TracerConfig: json.RawMessage(`{"diffMode":true}`)}},
		{"structLogger_allOn", &tracers.TraceConfig{EnableReturnData: true}},
		{"structLogger_noStack", &tracers.TraceConfig{DisableStack: true}},
		{"structLogger_noStorage", &tracers.TraceConfig{DisableStorage: true}},
		{"structLogger_noStackNoStorage", &tracers.TraceConfig{DisableStack: true, DisableStorage: true}},
		{"structLogger_allOff", &tracers.TraceConfig{DisableStack: true, DisableMemory: true, DisableStorage: true}},
	}

	input := []byte{0xa9, 0x05, 0x9c, 0xbb, 0x01, 0x02, 0x03, 0x04}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runOne := func(wrap bool) []byte {
				sdb, dp, owner, root := buildTracerWorkloadFixture(t, 20)
				tr, err := tracers.New(tc.cfg)
				if err != nil {
					t.Fatal(err)
				}
				var vmTracer vm.Tracer = tr
				if wrap {
					vmTracer = &opaqueTracerWrapper{inner: tr}
				}
				cfg := vm.NewTVMConfig(1, dp)
				cfg.Tracer = vmTracer
				evm := vm.NewTVM(sdb, dp, owner, 1, 1000, tcommon.Address{}, 1, cfg)
				if _, _, err := evm.Call(owner, root, input, 5_000_000, 10); err != nil {
					t.Fatalf("call failed: %v", err)
				}
				res, err := tr.GetResult()
				if err != nil {
					t.Fatal(err)
				}
				raw, err := json.Marshal(res)
				if err != nil {
					t.Fatal(err)
				}
				return raw
			}

			fastJSON := runOne(false)
			fullJSON := runOne(true)
			if !bytes.Equal(fastJSON, fullJSON) {
				t.Fatalf("JSON mismatch between capability-aware and full-step tracer:\nfast=%s\nfull=%s", fastJSON, fullJSON)
			}
		})
	}
}

// BenchmarkTracersEXEC05 benchmarks callTracer, flatCallTracer, prestateTracer,
// and StructLogger (default and disableStack+disableStorage) on a multi-frame
// arithmetic + proxy + storage workload.
func BenchmarkTracersEXEC05(b *testing.B) {
	strPtr := func(s string) *string { return &s }
	cases := []struct {
		name string
		cfg  *tracers.TraceConfig
	}{
		{"callTracer", &tracers.TraceConfig{Tracer: strPtr("callTracer")}},
		{"flatCallTracer", &tracers.TraceConfig{Tracer: strPtr("flatCallTracer")}},
		{"prestateTracer", &tracers.TraceConfig{Tracer: strPtr("prestateTracer")}},
		{"structLogger_default", &tracers.TraceConfig{}},
		{"structLogger_noStackNoStorage", &tracers.TraceConfig{DisableStack: true, DisableStorage: true, DisableMemory: true}},
	}
	input := []byte{0xa9, 0x05, 0x9c, 0xbb, 0x01, 0x02, 0x03, 0x04}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			sdb, dp, owner, root := buildTracerWorkloadFixture(b, 150)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				snap := sdb.Snapshot()
				tr, err := tracers.New(tc.cfg)
				if err != nil {
					b.Fatal(err)
				}
				cfg := vm.NewTVMConfig(1, dp)
				cfg.Tracer = tr
				evm := vm.NewTVM(sdb, dp, owner, 1, 1000, tcommon.Address{}, 1, cfg)
				if _, _, err := evm.Call(owner, root, input, 5_000_000, 10); err != nil {
					b.Fatalf("call failed: %v", err)
				}
				if _, err := tr.GetResult(); err != nil {
					b.Fatal(err)
				}
				vm.ReleaseTVM(evm)
				sdb.RevertToSnapshot(snap)
			}
		})
	}
}

type recordingTraceStateReader struct {
	inner        *state.StateDB
	existsCalls  map[tcommon.Address]int
	balanceCalls map[tcommon.Address]int
	codeCalls    map[tcommon.Address]int
}

func (r *recordingTraceStateReader) AccountExists(addr tcommon.Address) bool {
	r.existsCalls[addr]++
	return r.inner.AccountExists(addr)
}

func (r *recordingTraceStateReader) GetBalance(addr tcommon.Address) int64 {
	r.balanceCalls[addr]++
	return r.inner.GetBalance(addr)
}

func (r *recordingTraceStateReader) GetCode(addr tcommon.Address) []byte {
	r.codeCalls[addr]++
	return r.inner.GetCode(addr)
}

func (r *recordingTraceStateReader) GetStorageAt(addr tcommon.Address, slot tcommon.Hash) tcommon.Hash {
	return r.inner.GetState(addr, slot)
}

func TestPrestateTracerSkipsZeroAddressAndNonExistentBalanceCode(t *testing.T) {
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(ethrawdb.NewMemoryDatabase()))
	if err != nil {
		t.Fatal(err)
	}
	target := tcommon.Address{0x41, 0xaa}
	missing := tcommon.Address{0x41, 0xbb}
	sdb.CreateAccount(target, corepb.AccountType_Contract)
	sdb.AddBalance(target, 777)
	sdb.SetCode(target, []byte{byte(vm.STOP)})

	for _, diffMode := range []bool{false, true} {
		rec := &recordingTraceStateReader{
			inner:        sdb,
			existsCalls:  make(map[tcommon.Address]int),
			balanceCalls: make(map[tcommon.Address]int),
			codeCalls:    make(map[tcommon.Address]int),
		}
		name := "prestateTracer"
		cfgJSON := json.RawMessage(`{"diffMode":false}`)
		if diffMode {
			cfgJSON = json.RawMessage(`{"diffMode":true}`)
		}
		tr, err := tracers.New(&tracers.TraceConfig{
			Tracer:       &name,
			TracerConfig: cfgJSON,
		})
		if err != nil {
			t.Fatal(err)
		}
		tr.(vm.StateAwareTracer).SetStateReader(rec)

		// Simulate an omitted `from` (21 zero bytes) calling `target`, plus a
		// sub-call touching a valid non-existent TRON address `missing`.
		tr.CaptureStart(tcommon.Address{}, target, false, nil, 100_000, 0)
		tr.CaptureEnter(vm.CALL, target, missing, nil, 50_000, 0)
		tr.CaptureExit(nil, 100, nil)
		tr.CaptureEnd(nil, 1000, nil)

		zero := tcommon.Address{}
		if rec.existsCalls[zero] != 0 || rec.balanceCalls[zero] != 0 || rec.codeCalls[zero] != 0 {
			t.Fatalf("diffMode=%v: zero address must not query TraceStateReader, got exists=%d bal=%d code=%d",
				diffMode, rec.existsCalls[zero], rec.balanceCalls[zero], rec.codeCalls[zero])
		}
		if rec.existsCalls[missing] == 0 {
			t.Fatalf("diffMode=%v: expected AccountExists call for valid missing address", diffMode)
		}
		if rec.balanceCalls[missing] != 0 || rec.codeCalls[missing] != 0 {
			t.Fatalf("diffMode=%v: non-existent account must skip GetBalance/GetCode, got bal=%d code=%d",
				diffMode, rec.balanceCalls[missing], rec.codeCalls[missing])
		}
		if rec.existsCalls[target] == 0 || rec.balanceCalls[target] == 0 || rec.codeCalls[target] == 0 {
			t.Fatalf("diffMode=%v: existing target must read balance and code, got exists=%d bal=%d code=%d",
				diffMode, rec.existsCalls[target], rec.balanceCalls[target], rec.codeCalls[target])
		}
		if _, err := tr.GetResult(); err != nil {
			t.Fatalf("diffMode=%v: GetResult: %v", diffMode, err)
		}
	}
}
