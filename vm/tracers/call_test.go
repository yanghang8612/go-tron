package tracers_test

import (
	"encoding/hex"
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
