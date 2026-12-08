package tracers_test

import (
	"encoding/hex"
	"testing"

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
