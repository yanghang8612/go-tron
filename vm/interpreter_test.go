package vm

import (
	"bytes"
	"errors"
	"reflect"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/holiman/uint256"
	tcommon "github.com/tronprotocol/go-tron/common"
	tronrawdb "github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

var benchmarkInterpreterSink *Interpreter

func BenchmarkNewInterpreter(b *testing.B) {
	tvm := new(TVM)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		benchmarkInterpreterSink = NewInterpreter(tvm, TVMConfig{})
	}
}

func BenchmarkInterpreterArithmetic(b *testing.B) {
	evm := newTestEVM(b)
	const rounds = 1000
	code := make([]byte, 0, rounds*6+1)
	for i := 0; i < rounds; i++ {
		code = append(code,
			byte(PUSH1), byte(i),
			byte(PUSH1), byte(i>>8),
			byte(ADD), byte(POP),
		)
	}
	code = append(code, byte(STOP))
	contract := NewContract(tcommon.Address{0x41, 1}, tcommon.Address{0x41, 2}, 0, 1_000_000_000)
	contract.SetCode(contract.Address, code)

	b.ReportAllocs()
	b.ReportMetric(float64(rounds*4), "opcodes/run")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		contract.Energy = 1_000_000_000
		contract.EnergyUsed = 0
		if _, err := evm.interpreter.Run(contract); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkInterpreterDup(b *testing.B) {
	tvm := newTestEVM(b)
	const rounds = 1000
	code := make([]byte, 0, rounds*2+3)
	code = append(code, byte(PUSH1), 1)
	for range rounds {
		code = append(code, byte(DUP1), byte(POP))
	}
	code = append(code, byte(STOP))
	contract := NewContract(tcommon.Address{0x41, 1}, tcommon.Address{0x41, 2}, 0, 1_000_000_000)
	contract.SetCode(contract.Address, code)

	b.ReportAllocs()
	b.ReportMetric(float64(rounds*2+1), "opcodes/run")
	b.ResetTimer()
	for b.Loop() {
		contract.Energy = 1_000_000_000
		contract.EnergyUsed = 0
		if _, err := tvm.interpreter.Run(contract); err != nil {
			b.Fatal(err)
		}
	}
}

func TestBaseEnergyLoopMatchesGeneralTracerLoop(t *testing.T) {
	tests := []struct {
		name     string
		code     []byte
		energy   uint64
		readOnly bool
	}{
		{name: "normal", code: []byte{byte(PUSH1), 1, byte(PUSH1), 2, byte(ADD), byte(POP), byte(STOP)}, energy: 1_000_000},
		{name: "return-data", code: []byte{byte(PUSH1), 0x2a, byte(PUSH1), 0, byte(MSTORE), byte(PUSH1), 32, byte(PUSH1), 0, byte(RETURN)}, energy: 1_000_000},
		{name: "revert", code: []byte{byte(PUSH1), 0, byte(PUSH1), 0, byte(REVERT)}, energy: 1_000_000},
		{name: "underflow", code: []byte{byte(ADD)}, energy: 1_000_000},
		{name: "fork-gated-invalid", code: []byte{byte(SHL)}, energy: 1_000_000},
		{name: "out-of-energy", code: []byte{byte(PUSH1), 1, byte(STOP)}, energy: 0},
		{name: "dynamic-op-out-of-energy", code: []byte{byte(PUSH1), 0x2a, byte(PUSH1), 0, byte(MSTORE)}, energy: 6},
		{name: "write-protection", code: []byte{byte(PUSH1), 0, byte(PUSH1), 0, byte(SSTORE)}, energy: 1_000_000, readOnly: true},
	}

	type result struct {
		ret        []byte
		err        error
		energy     uint64
		energyUsed uint64
		currentOp  OpCode
		energyErr  error
	}
	run := func(t *testing.T, tc struct {
		name     string
		code     []byte
		energy   uint64
		readOnly bool
	}, traced bool) result {
		t.Helper()
		cfg := TVMConfig{}
		if traced {
			cfg.Tracer = &recorderTracer{}
		}
		tvm := newTestEVMWithConfig(t, cfg)
		tvm.interpreter.readOnly = tc.readOnly
		contract := NewContract(tcommon.Address{0x41, 1}, tcommon.Address{0x41, 2}, 0, tc.energy)
		contract.SetCode(contract.Address, tc.code)
		ret, err := tvm.interpreter.Run(contract)
		return result{
			ret:        ret,
			err:        err,
			energy:     contract.Energy,
			energyUsed: contract.EnergyUsed,
			currentOp:  tvm.interpreter.currentOp,
			energyErr:  tvm.interpreter.energyErr,
		}
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fast := run(t, tc, false)
			reference := run(t, tc, true)
			if !bytes.Equal(fast.ret, reference.ret) {
				t.Fatalf("return = %x, traced reference %x", fast.ret, reference.ret)
			}
			if reflect.TypeOf(fast.err) != reflect.TypeOf(reference.err) || errorText(fast.err) != errorText(reference.err) {
				t.Fatalf("error = %T %v, traced reference %T %v", fast.err, fast.err, reference.err, reference.err)
			}
			if fast.energy != reference.energy || fast.energyUsed != reference.energyUsed {
				t.Fatalf("energy = (%d used %d), traced reference (%d used %d)", fast.energy, fast.energyUsed, reference.energy, reference.energyUsed)
			}
			if fast.currentOp != reference.currentOp || errorText(fast.energyErr) != errorText(reference.energyErr) {
				t.Fatalf("bookkeeping = (op %s err %v), traced reference (op %s err %v)", fast.currentOp, fast.energyErr, reference.currentOp, reference.energyErr)
			}
		})
	}
}

func TestBaseEnergyLoopClearsStaleDynamicEnergyError(t *testing.T) {
	tvm := newTestEVM(t)
	contract := NewContract(tcommon.Address{0x41, 1}, tcommon.Address{0x41, 2}, 0, 7)
	contract.SetCode(contract.Address, []byte{
		byte(PUSH1), 2,
		byte(PUSH1), 2,
		byte(EXP),
	})
	// A nested call can leave the shared interpreter carrying a child frame's
	// detail. The two fixed-cost PUSHes deliberately keep that stale value;
	// EXP must clear it before its dynamic charge fails.
	tvm.interpreter.energyErr = newOutOfEnergyError(SHA3, contract, 99, 0, false)
	_, err := tvm.interpreter.Run(contract)
	if !errors.Is(err, ErrOutOfEnergy) {
		t.Fatalf("Run error = %v, want out of energy", err)
	}
	detail, ok := tvm.interpreter.energyErr.(outOfEnergyError)
	if !ok || detail.op != EXP {
		t.Fatalf("energy detail = %#v, want EXP", tvm.interpreter.energyErr)
	}
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func TestSharedPushHandlerUsesOpcodeWidth(t *testing.T) {
	for size := 1; size <= 32; size++ {
		code := make([]byte, size+1)
		code[0] = byte(PUSH0 + OpCode(size))
		for i := 1; i < len(code); i++ {
			code[i] = byte(i)
		}
		contract := &Contract{Code: code}
		interpreter := &Interpreter{currentOp: PUSH0 + OpCode(size)}
		stack := newStack()
		pc := uint64(0)

		if _, err := opPush(&pc, interpreter, contract, nil, stack); err != nil {
			t.Fatalf("PUSH%d: %v", size, err)
		}
		var want uint256.Int
		want.SetBytes(code[1:])
		if stack.len() != 1 || *stack.peek() != want {
			t.Fatalf("PUSH%d result = %x, want %x", size, stack.peek().Bytes32(), want.Bytes32())
		}
		if pc != uint64(size) {
			t.Fatalf("PUSH%d pc = %d, want %d", size, pc, size)
		}
	}
}

func TestPush1AtEndPadsMissingImmediateWithZero(t *testing.T) {
	contract := &Contract{Code: []byte{byte(PUSH1)}}
	interpreter := &Interpreter{currentOp: PUSH1}
	stack := newStack()
	pc := uint64(0)

	if _, err := opPush(&pc, interpreter, contract, nil, stack); err != nil {
		t.Fatal(err)
	}
	if stack.len() != 1 || !stack.peek().IsZero() {
		t.Fatalf("truncated PUSH1 result = %x, want zero", stack.peek().Bytes32())
	}
	if pc != 1 {
		t.Fatalf("truncated PUSH1 pc = %d, want 1", pc)
	}
}

func TestSharedDupHandlerUsesOpcodeDepth(t *testing.T) {
	for depth := 1; depth <= 16; depth++ {
		stack := newStack()
		for value := 1; value <= depth; value++ {
			stack.push(uint256.NewInt(uint64(value)))
		}
		interpreter := &Interpreter{currentOp: DUP1 + OpCode(depth-1)}
		pc := uint64(7)

		if _, err := opDup(&pc, interpreter, nil, nil, stack); err != nil {
			t.Fatalf("DUP%d: %v", depth, err)
		}
		if got := stack.peek().Uint64(); got != 1 {
			t.Fatalf("DUP%d result = %d, want 1", depth, got)
		}
		if pc != 7 {
			t.Fatalf("DUP%d changed pc to %d", depth, pc)
		}
	}
}

func TestSharedSwapHandlerUsesOpcodeDepth(t *testing.T) {
	for depth := 1; depth <= 16; depth++ {
		stack := newStack()
		for value := 1; value <= depth+1; value++ {
			stack.push(uint256.NewInt(uint64(value)))
		}
		interpreter := &Interpreter{currentOp: SWAP1 + OpCode(depth-1)}
		pc := uint64(9)

		if _, err := opSwap(&pc, interpreter, nil, nil, stack); err != nil {
			t.Fatalf("SWAP%d: %v", depth, err)
		}
		if got := stack.peek().Uint64(); got != 1 {
			t.Fatalf("SWAP%d top = %d, want 1", depth, got)
		}
		if got := stack.back(depth).Uint64(); got != uint64(depth+1) {
			t.Fatalf("SWAP%d back(%d) = %d, want %d", depth, depth, got, depth+1)
		}
		if pc != 9 {
			t.Fatalf("SWAP%d changed pc to %d", depth, pc)
		}
	}
}

func TestBaseEnergyInlineDispatchExhaustiveParity(t *testing.T) {
	type testCase struct {
		name          string
		code          []byte
		input         []byte
		energy        uint64
		value         int64
		returnData    []byte
		multiSign     bool
		higherMemCost bool
		staleErr      bool
		wantErr       error
		wantRet       []byte
	}

	// Hash all 32 pushed values into memory sequentially and return memory[0..32]
	var pushMem []byte
	for sz := 1; sz <= 32; sz++ {
		pushMem = append(pushMem, byte(PUSH0+OpCode(sz)))
		for j := 0; j < sz; j++ {
			pushMem = append(pushMem, byte(0x10+j))
		}
		if sz > 1 {
			pushMem = append(pushMem, byte(XOR))
		}
	}
	pushMem = append(pushMem, byte(PUSH1), 0, byte(MSTORE), byte(PUSH1), 32, byte(PUSH1), 0, byte(RETURN))

	var dupSwap []byte
	for i := 1; i <= 17; i++ {
		dupSwap = append(dupSwap, byte(PUSH1), byte(i))
	}
	for d := 1; d <= 16; d++ {
		dupSwap = append(dupSwap, byte(DUP1+OpCode(d-1)))
		dupSwap = append(dupSwap, byte(SWAP1+OpCode(d-1)))
		dupSwap = append(dupSwap, byte(ADD))
	}
	dupSwap = append(dupSwap, byte(PUSH1), 0, byte(MSTORE), byte(PUSH1), 32, byte(PUSH1), 0, byte(RETURN))

	aluAndCmp := []byte{
		byte(PUSH1), 100, byte(PUSH1), 37, byte(ADD),
		byte(PUSH1), 19, byte(SUB),
		byte(PUSH1), 7, byte(MUL),
		byte(PUSH1), 5, byte(DIV),
		byte(PUSH1), 0, byte(SWAP1), byte(DIV), // div by zero
		byte(PUSH1), 42, byte(PUSH1), 13, byte(MOD),
		byte(PUSH1), 0, byte(SWAP1), byte(MOD), // mod by zero
		byte(PUSH1), 0xf0, byte(PUSH1), 0x3c, byte(AND),
		byte(PUSH1), 0x05, byte(OR),
		byte(PUSH1), 0xff, byte(XOR),
		byte(NOT),
		byte(ISZERO),
		byte(ISZERO),
		byte(PUSH1), 1, byte(EQ),
		byte(PUSH1), 2, byte(LT),
		byte(PUSH1), 0, byte(GT),
		byte(PUSH1), 1, byte(NOT), byte(PUSH1), 1, byte(SLT), // 1 < -2 (false)
		byte(PUSH1), 1, byte(NOT), byte(PUSH1), 1, byte(SGT), // 1 > -2 (true)
		byte(ADD), byte(ADD), byte(ADD), byte(ADD),
		byte(PUSH1), 0, byte(MSTORE),
		byte(PUSH1), 0, byte(MLOAD), // fast-path MLOAD (already expanded!)
		byte(PUSH1), 0, byte(MSTORE), // fast-path MSTORE (already expanded!)
		byte(PUSH1), 32, byte(PUSH1), 0, byte(RETURN),
	}

	envAndCalldata := []byte{
		byte(CALLDATASIZE),
		byte(PUSH1), 0, byte(CALLDATALOAD), // full 32B
		byte(PUSH1), 20, byte(CALLDATALOAD), // straddling end
		byte(PUSH1), 99, byte(CALLDATALOAD), // OOB
		byte(PUSH9), 1, 0, 0, 0, 0, 0, 0, 0, 0, byte(CALLDATALOAD), // > uint64
		byte(CODESIZE),
		byte(RETURNDATASIZE),
		byte(PC),
		byte(MSIZE),
		byte(GAS),
		byte(CALLVALUE),
		byte(CALLER),
		byte(ADDRESS),
		byte(XOR), byte(XOR), byte(XOR), byte(XOR), byte(XOR), byte(XOR),
		byte(XOR), byte(XOR), byte(XOR), byte(XOR), byte(XOR), byte(XOR),
		byte(PUSH1), 0, byte(MSTORE),
		byte(PUSH1), 32, byte(PUSH1), 0, byte(RETURN),
	}

	// JUMP + JUMPI taken + JUMPI not-taken (even with invalid dest when cond==0!)
	jumps := []byte{
		byte(PUSH1), 0, byte(PUSH1), 0xff, byte(JUMPI), // not taken, invalid dest 0xff ignored
		byte(PUSH1), 1, byte(PUSH1), 11, byte(JUMPI), // taken -> pc=11
		0xfe,
		byte(JUMPDEST),              // pc=11
		byte(PUSH1), 16, byte(JUMP), // -> pc=16
		0xfe,
		byte(JUMPDEST), // pc=16
		byte(PUSH1), 0x77, byte(PUSH1), 0, byte(MSTORE),
		byte(PUSH1), 32, byte(PUSH1), 0, byte(RETURN),
	}

	// Overflow builder: 1024 items on stack followed by a pushing opcode.
	makeOverflow := func(op OpCode, tail ...byte) []byte {
		b := make([]byte, 0, 1024*2+1+len(tail))
		for i := 0; i < 1024; i++ {
			b = append(b, byte(PUSH1), 1)
		}
		b = append(b, byte(op))
		b = append(b, tail...)
		return b
	}

	// Pre-SelfdestructRestrict precompile return writes full payload past
	// tvmMemoryLimit when retOff == tvmMemoryLimit and retSz == 0; subsequent
	// MLOAD/MSTORE at tvmMemoryLimit must still fail with ErrOutOfMemory even
	// though len(mem.store) >= tvmMemoryLimit+32.
	precompileExpandPrefix := []byte{
		byte(PUSH1), 0, // retSize = 0
		byte(PUSH3), 0x30, 0x00, 0x00, // retOffset = tvmMemoryLimit (3,145,728)
		byte(PUSH1), 0, // inSize = 0
		byte(PUSH1), 0, // inOffset = 0
		byte(PUSH1), 0, // value = 0
		byte(PUSH1), 2, // SHA256 precompile (returns 32 bytes)
		byte(PUSH3), 0x01, 0x86, 0xa0, // gas = 100,000
		byte(CALL),
		byte(POP),
	}
	precompileOversizeMLoad := append(append([]byte(nil), precompileExpandPrefix...),
		byte(PUSH3), 0x30, 0x00, 0x00, byte(MLOAD), byte(STOP),
	)
	precompileOversizeMStore := append(append([]byte(nil), precompileExpandPrefix...),
		byte(PUSH1), 0x42, byte(PUSH3), 0x30, 0x00, 0x00, byte(MSTORE), byte(STOP),
	)
	nonEmptyReturnDataSize := []byte{
		byte(PUSH1), 0, // retSize = 0
		byte(PUSH1), 0, // retOffset = 0
		byte(PUSH1), 0, // inSize = 0
		byte(PUSH1), 0, // inOffset = 0
		byte(PUSH1), 0, // value = 0
		byte(PUSH1), 2, // SHA256 precompile (returns 32 bytes)
		byte(PUSH3), 0x01, 0x86, 0xa0, // gas = 100,000
		byte(CALL),
		byte(POP),
		byte(RETURNDATASIZE),
		byte(PUSH1), 0, byte(MSTORE),
		byte(PUSH1), 32, byte(PUSH1), 0, byte(RETURN),
	}

	wantRet32 := make([]byte, 32)
	wantRet32[31] = 32
	tests := []testCase{
		{name: "precompile-oversize-mload-oom", code: precompileOversizeMLoad, energy: 10_000_000, wantErr: ErrOutOfMemory},
		{name: "precompile-oversize-mstore-oom", code: precompileOversizeMStore, energy: 10_000_000, wantErr: ErrOutOfMemory},
		{name: "nested-call-nonempty-returndatasize", code: nonEmptyReturnDataSize, energy: 1_000_000, wantRet: wantRet32},
		{name: "push1-32-all", code: pushMem, energy: 1_000_000},
		{name: "dup1-16-swap1-16", code: dupSwap, energy: 1_000_000},
		{name: "alu-cmp-mem-fastpath", code: aluAndCmp, energy: 1_000_000},
		{name: "alu-cmp-mem-higher-cost", code: aluAndCmp, energy: 1_000_000, higherMemCost: true},
		{name: "env-calldata-multisign-off", code: envAndCalldata, input: bytes.Repeat([]byte{0xab}, 36), energy: 1_000_000, value: 999, returnData: []byte{1, 2, 3, 4, 5}},
		{name: "env-calldata-multisign-on", code: envAndCalldata, input: bytes.Repeat([]byte{0xcd}, 36), energy: 1_000_000, value: 123, returnData: []byte{9, 8}, multiSign: true},
		{name: "jumps-valid", code: jumps, energy: 1_000_000},
		{name: "jump-invalid-dest", code: []byte{byte(PUSH1), 1, byte(JUMP)}, energy: 1_000_000},
		{name: "jump-negative-int32", code: []byte{byte(PUSH4), 0x80, 0, 0, 0, byte(JUMP)}, energy: 1_000_000},
		{name: "jump-wide-gt-uint64", code: []byte{byte(PUSH9), 1, 0, 0, 0, 0, 0, 0, 0, 0, byte(JUMP)}, energy: 1_000_000},
		{name: "jumpi-invalid-dest", code: []byte{byte(PUSH1), 1, byte(PUSH1), 2, byte(JUMPI)}, energy: 1_000_000},
		{name: "jump-into-push-data-5b", code: []byte{byte(PUSH1), byte(JUMPDEST), byte(PUSH1), 1, byte(JUMP)}, energy: 1_000_000},
		{name: "truncated-push1-eof", code: []byte{byte(PUSH1)}, energy: 1_000_000},
		{name: "truncated-push2-eof", code: []byte{byte(PUSH2), 0xab}, energy: 1_000_000},
		{name: "truncated-push4-eof", code: []byte{byte(PUSH4), 0x01, 0x02}, energy: 1_000_000},
		{name: "truncated-push6-eof", code: []byte{byte(PUSH6), 0x01, 0x02, 0x03}, energy: 1_000_000},
		{name: "truncated-push32-eof", code: []byte{byte(PUSH32), 0xfe, 0xed}, energy: 1_000_000},
		{name: "underflow-pop", code: []byte{byte(POP)}, energy: 1_000_000},
		{name: "underflow-add", code: []byte{byte(PUSH1), 1, byte(ADD)}, energy: 1_000_000},
		{name: "underflow-dup3", code: []byte{byte(PUSH1), 1, byte(PUSH1), 2, byte(DUP3)}, energy: 1_000_000},
		{name: "underflow-swap2", code: []byte{byte(PUSH1), 1, byte(PUSH1), 2, byte(SWAP2)}, energy: 1_000_000},
		{name: "underflow-mload", code: []byte{byte(MLOAD)}, energy: 1_000_000},
		{name: "underflow-mstore", code: []byte{byte(PUSH1), 0, byte(MSTORE)}, energy: 1_000_000},
		{name: "underflow-jumpi", code: []byte{byte(PUSH1), 0, byte(JUMPI)}, energy: 1_000_000},
		{name: "overflow-push1", code: makeOverflow(PUSH1, 1), energy: 1_000_000},
		{name: "overflow-push2", code: makeOverflow(PUSH2, 1, 2), energy: 1_000_000},
		{name: "overflow-push4", code: makeOverflow(PUSH4, 1, 2, 3, 4), energy: 1_000_000},
		{name: "overflow-dup1", code: makeOverflow(DUP1), energy: 1_000_000},
		{name: "overflow-gas", code: makeOverflow(GAS), energy: 1_000_000},
		{name: "overflow-caller", code: makeOverflow(CALLER), energy: 1_000_000},
		{name: "ooe-push1", code: []byte{byte(PUSH1), 1}, energy: 2},
		{name: "ooe-jumpdest", code: []byte{byte(JUMPDEST)}, energy: 0},
		{name: "ooe-div", code: []byte{byte(PUSH1), 1, byte(PUSH1), 2, byte(DIV)}, energy: 10},
		{name: "ooe-jump", code: []byte{byte(PUSH1), 3, byte(JUMP), byte(JUMPDEST)}, energy: 10},
		{name: "ooe-jumpi", code: []byte{byte(PUSH1), 1, byte(PUSH1), 5, byte(JUMPI), byte(JUMPDEST)}, energy: 15},
		{name: "ooe-mload-fastpath-higher-cost", code: []byte{byte(PUSH1), 1, byte(PUSH1), 0, byte(MSTORE), byte(PUSH1), 0, byte(MLOAD)}, energy: 13, higherMemCost: true},
		{name: "ooe-mstore-fastpath-higher-cost", code: []byte{byte(PUSH1), 1, byte(PUSH1), 0, byte(MSTORE), byte(PUSH1), 2, byte(PUSH1), 0, byte(MSTORE)}, energy: 16, higherMemCost: true},
		{name: "oom-mload-huge-offset", code: []byte{byte(PUSH32), 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, byte(MLOAD)}, energy: 1_000_000},
		{name: "unknown-opcode-preserves-prior-currentOp", code: []byte{byte(PUSH1), 1, byte(0xef)}, energy: 1_000_000},
		{name: "fork-gated-after-inline", code: []byte{byte(PUSH1), 1, byte(SHL)}, energy: 1_000_000},
		{name: "stop-clears-stale-energyErr", code: []byte{byte(PUSH1), 1, byte(STOP)}, energy: 1_000_000, staleErr: true},
		{name: "mload-fastpath-clears-stale-energyErr", code: []byte{byte(PUSH1), 1, byte(PUSH1), 0, byte(MSTORE), byte(PUSH1), 0, byte(MLOAD), byte(POP)}, energy: 1_000_000, staleErr: true},
		{name: "falloff-eof-preserves-last-op", code: []byte{byte(PUSH1), 1, byte(PUSH1), 2, byte(ADD)}, energy: 1_000_000},
	}

	type runResult struct {
		ret        []byte
		err        error
		energy     uint64
		energyUsed uint64
		currentOp  OpCode
		energyErr  error
	}
	exec := func(tc testCase, traced bool) runResult {
		cfg := TVMConfig{
			MultiSign:                       tc.multiSign,
			HigherLimitForMaxCpuTimeOfOneTx: tc.higherMemCost,
		}
		if traced {
			cfg.Tracer = &recorderTracer{}
		}
		tvm := newTestEVMWithConfig(t, cfg)
		contract := NewContract(tcommon.Address{0x41, 1, 2, 3}, tcommon.Address{0x41, 4, 5, 6}, tc.value, tc.energy)
		contract.SetCode(contract.Address, tc.code)
		contract.SetInput(tc.input)
		if tc.staleErr {
			tvm.interpreter.energyErr = newOutOfEnergyError(SHA3, contract, 99, 0, false)
		}
		// Run resets returnData at entry; set it via a wrapper test only when needed,
		// or test RETURNDATASIZE=0 at entry (EIP-211).
		ret, err := tvm.interpreter.Run(contract)
		return runResult{
			ret:        ret,
			err:        err,
			energy:     contract.Energy,
			energyUsed: contract.EnergyUsed,
			currentOp:  tvm.interpreter.currentOp,
			energyErr:  tvm.interpreter.energyErr,
		}
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fast := exec(tc, false)
			ref := exec(tc, true)
			if !bytes.Equal(fast.ret, ref.ret) {
				t.Fatalf("ret = %x, ref = %x", fast.ret, ref.ret)
			}
			if reflect.TypeOf(fast.err) != reflect.TypeOf(ref.err) || errorText(fast.err) != errorText(ref.err) {
				t.Fatalf("err = %T(%v), ref = %T(%v)", fast.err, fast.err, ref.err, ref.err)
			}
			if fast.energy != ref.energy || fast.energyUsed != ref.energyUsed {
				t.Fatalf("energy = (%d, used %d), ref = (%d, used %d)", fast.energy, fast.energyUsed, ref.energy, ref.energyUsed)
			}
			if fast.currentOp != ref.currentOp {
				t.Fatalf("currentOp = %s, ref = %s", fast.currentOp, ref.currentOp)
			}
			if errorText(fast.energyErr) != errorText(ref.energyErr) {
				t.Fatalf("energyErr = %v, ref = %v", fast.energyErr, ref.energyErr)
			}
			if tc.wantErr != nil && !errors.Is(fast.err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", fast.err, tc.wantErr)
			}
			if tc.wantRet != nil && !bytes.Equal(fast.ret, tc.wantRet) {
				t.Fatalf("ret = %x, want %x", fast.ret, tc.wantRet)
			}
		})
	}
}

func BenchmarkRunBaseEnergyHotOpcodes(b *testing.B) {
	// Tight loop of 100 iterations exercising PUSH, DUP, SWAP, MLOAD, MSTORE, ADD, SUB, LT, JUMPI, JUMPDEST.
	// Stack holds counter i; memory[0] accumulates sum.
	code := []byte{
		byte(PUSH1), 0, byte(PUSH1), 0, byte(MSTORE), // mem[0] = 0
		byte(PUSH1), 100, // i = 100
		byte(JUMPDEST), // pc=7
		byte(DUP1), byte(PUSH1), 0, byte(MLOAD), byte(ADD), byte(PUSH1), 0, byte(MSTORE),
		byte(PUSH1), 1, byte(SWAP1), byte(SUB),
		byte(DUP1), byte(PUSH1), 0, byte(SWAP1), byte(GT),
		byte(PUSH1), 7, byte(JUMPI),
		byte(POP),
		byte(PUSH1), 32, byte(PUSH1), 0, byte(RETURN),
	}
	tvm := newTestEVM(b)
	contract := NewContract(tcommon.Address{0x41, 1}, tcommon.Address{0x41, 2}, 0, 10_000_000)
	contract.SetCode(contract.Address, code)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		contract.Energy = 10_000_000
		contract.EnergyUsed = 0
		ret, err := tvm.interpreter.Run(contract)
		if err != nil || len(ret) != 32 {
			b.Fatalf("run failed: len=%d err=%v", len(ret), err)
		}
	}
}

func BenchmarkInterpreterRepeatedMissingSload(b *testing.B) {
	const loads = 1000
	diskdb := ethrawdb.NewMemoryDatabase()
	db := state.NewDatabase(diskdb)
	sdb, err := state.New(tcommon.Hash{}, db)
	if err != nil {
		b.Fatal(err)
	}
	address := tcommon.Address{0x41, 0x22}
	sdb.CreateAccount(address, corepb.AccountType_Contract)
	root, err := sdb.Commit()
	if err != nil {
		b.Fatal(err)
	}
	sdb, err = state.New(root, db)
	if err != nil {
		b.Fatal(err)
	}
	tvm := NewTVM(sdb, nil, tcommon.Address{}, 1, 1000, tcommon.Address{}, 1, TVMConfig{})
	code := make([]byte, 0, loads*4+1)
	for i := 0; i < loads; i++ {
		code = append(code, byte(PUSH1), 0x01, byte(SLOAD), byte(POP))
	}
	code = append(code, byte(STOP))
	contract := NewContract(tcommon.Address{0x41, 0x11}, address, 0, 1_000_000_000)
	contract.SetCode(address, code)

	b.ReportAllocs()
	b.ReportMetric(loads, "sloads/run")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		contract.Energy = 1_000_000_000
		contract.EnergyUsed = 0
		if _, err := tvm.interpreter.Run(contract); err != nil {
			b.Fatal(err)
		}
	}
}

func TestInterpretersShareResolvedImmutableJumpTables(t *testing.T) {
	first := NewInterpreter(new(TVM), TVMConfig{})
	same := NewInterpreter(new(TVM), TVMConfig{})
	second := NewInterpreter(new(TVM), TVMConfig{Constantinople: true, Istanbul: true})
	if first.table != same.table {
		t.Fatal("same fork flags should reuse one immutable resolved table")
	}
	if first.table == second.table {
		t.Fatal("different fork flags unexpectedly shared a resolved table")
	}
	if first.table[SHL].execute != nil || first.table[CHAINID].execute != nil {
		t.Fatal("pre-fork table retained gated opcodes")
	}
	if second.table[SHL].execute == nil || second.table[CHAINID].execute == nil {
		t.Fatal("post-fork table removed enabled opcodes")
	}
	if sharedJumpTable[SHL].execute == nil || sharedJumpTable[SHL].enabledFn == nil {
		t.Fatal("source table lost fork-gate metadata")
	}
}

func TestForkGatedOpcodeListMatchesJumpTableMetadata(t *testing.T) {
	for opcode, operation := range sharedJumpTable {
		want := operation.execute != nil && operation.enabledFn != nil
		if got := isForkGatedOpcode(OpCode(opcode)); got != want {
			t.Fatalf("opcode 0x%02x gated=%v, metadata=%v", opcode, got, want)
		}
	}
}

func TestJumpTableForkKeyCoversEveryGate(t *testing.T) {
	tests := []struct {
		name string
		cfg  TVMConfig
		bit  uint16
		op   OpCode
	}{
		{"transfer_trc10", TVMConfig{TransferTrc10: true}, 1 << 0, CALLTOKEN},
		{"constantinople", TVMConfig{Constantinople: true}, 1 << 1, SHL},
		{"solidity059", TVMConfig{Solidity059: true}, 1 << 2, ISCONTRACT},
		{"istanbul", TVMConfig{Istanbul: true}, 1 << 3, CHAINID},
		{"freeze", TVMConfig{Freeze: true}, 1 << 4, FREEZE},
		{"vote", TVMConfig{Vote: true}, 1 << 5, VOTEWITNESS},
		{"staking_v2", TVMConfig{StakingV2: true}, 1 << 6, FREEZEBALANCEV2},
		{"london", TVMConfig{London: true}, 1 << 7, BASEFEE},
		{"shanghai", TVMConfig{Shanghai: true}, 1 << 8, PUSH0},
		{"blob", TVMConfig{Blob: true}, 1 << 9, BLOBHASH},
		{"cancun", TVMConfig{Cancun: true}, 1 << 10, TLOAD},
		{"osaka", TVMConfig{Osaka: true}, 1 << 11, CLZ},
	}
	base := jumpTableForConfig(TVMConfig{})
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := jumpTableForkKey(tt.cfg); got != tt.bit {
				t.Fatalf("fork key=%#x, want %#x", got, tt.bit)
			}
			resolved := jumpTableForConfig(tt.cfg)
			if base[tt.op].execute != nil {
				t.Fatalf("opcode %s unexpectedly enabled in base table", tt.op)
			}
			if resolved[tt.op].execute == nil {
				t.Fatalf("opcode %s not enabled by its fork bit", tt.op)
			}
		})
	}
}

func newTestEVM(t testing.TB) *TVM {
	return newTestEVMWithConfig(t, TVMConfig{})
}

func newTestEVMWithConfig(t testing.TB, cfg TVMConfig) *TVM {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	db := state.NewDatabase(diskdb)
	sdb, err := state.New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	return NewTVM(sdb, nil, tcommon.Address{}, 1, 1000, tcommon.Address{}, 1, cfg)
}

func TestInterpreterAddition(t *testing.T) {
	evm := newTestEVM(t)

	// PUSH1 3 PUSH1 4 ADD PUSH1 0 MSTORE PUSH1 32 PUSH1 0 RETURN
	code := []byte{
		byte(PUSH1), 0x03,
		byte(PUSH1), 0x04,
		byte(ADD),
		byte(PUSH1), 0x00,
		byte(MSTORE),
		byte(PUSH1), 0x20,
		byte(PUSH1), 0x00,
		byte(RETURN),
	}

	caller := tcommon.Address{0x41, 0x01}
	contract := NewContract(caller, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, code)

	result, err := evm.interpreter.Run(contract)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != 32 {
		t.Fatalf("expected 32 bytes, got %d", len(result))
	}
	if result[31] != 7 {
		t.Fatalf("expected 7, got %d", result[31])
	}
}

func TestInterpreterFramePoolsResetState(t *testing.T) {
	evm := newTestEVM(t)
	caller := tcommon.Address{0x41, 0x11}
	address := tcommon.Address{0x41, 0x12}

	// Dirty byte zero in a pooled frame's memory and leave a value on its
	// operand stack. STOP intentionally consumes neither.
	dirty := NewContract(caller, address, 0, 100_000)
	dirty.SetCode(address, []byte{
		byte(PUSH1), 0xaa,
		byte(PUSH1), 0x00,
		byte(MSTORE8),
		byte(PUSH1), 0xbb,
		byte(STOP),
	})
	if _, err := evm.interpreter.Run(dirty); err != nil {
		t.Fatal(err)
	}
	freshStack := NewContract(caller, address, 0, 100_000)
	freshStack.SetCode(address, []byte{byte(POP), byte(STOP)})
	if _, err := evm.interpreter.Run(freshStack); err == nil {
		t.Fatal("pooled stack retained an operand from the prior frame")
	}

	// A later frame must receive zero memory and an empty stack. MLOAD at zero
	// would expose 0xaa if the memory pool failed to clear its retained bytes.
	readFresh := NewContract(caller, address, 0, 100_000)
	readFresh.SetCode(address, []byte{
		byte(PUSH1), 0x00,
		byte(MLOAD),
		byte(PUSH1), 0x00,
		byte(MSTORE),
		byte(PUSH1), 0x20,
		byte(PUSH1), 0x00,
		byte(RETURN),
	})
	result, err := evm.interpreter.Run(readFresh)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(result, make([]byte, 32)) {
		t.Fatalf("pooled memory leaked prior frame bytes: %x", result)
	}

}

func TestInterpreterOutOfEnergy(t *testing.T) {
	evm := newTestEVM(t)

	code := []byte{byte(PUSH1), 0x01}
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 2)
	contract.SetCode(tcommon.Address{0x41, 0x02}, code)

	_, err := evm.interpreter.Run(contract)
	if !errors.Is(err, ErrOutOfEnergy) {
		t.Fatalf("expected ErrOutOfEnergy, got %v", err)
	}
	want := "Not enough energy for 'PUSH1' operation executing: curInvokeEnergyLimit[2], curOpEnergy[3], usedEnergy[0]"
	if err.Error() != want {
		t.Fatalf("out of energy message: got %q, want %q", err.Error(), want)
	}
}

func TestInterpreterInvalidJump(t *testing.T) {
	evm := newTestEVM(t)

	code := []byte{byte(PUSH1), 0x10, byte(JUMP)}
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, code)

	_, err := evm.interpreter.Run(contract)
	if !errors.Is(err, ErrInvalidJump) {
		t.Fatalf("expected ErrInvalidJump, got %v", err)
	}
	if got := err.Error(); got != "Operation with pc isn't 'JUMPDEST': PC[16];" {
		t.Fatalf("invalid jump message: got %q", got)
	}
}

func TestInterpreterInvalidOpcodeMessageMatchesJava(t *testing.T) {
	evm := newTestEVM(t)

	code := []byte{0xfe}
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, code)

	_, err := evm.interpreter.Run(contract)
	if !errors.Is(err, ErrInvalidOpCode) {
		t.Fatalf("expected ErrInvalidOpCode, got %v", err)
	}
	if got := err.Error(); got != "Invalid operation code: opCode[fe];" {
		t.Fatalf("invalid opcode message: got %q", got)
	}
}

func TestInterpreterStackUnderflowMessageMatchesJava(t *testing.T) {
	evm := newTestEVM(t)

	code := []byte{byte(POP)}
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, code)

	_, err := evm.interpreter.Run(contract)
	if !errors.Is(err, ErrStackUnderflow) {
		t.Fatalf("expected ErrStackUnderflow, got %v", err)
	}
	if got := err.Error(); got != "Expected stack size 1 but actual 0;" {
		t.Fatalf("stack underflow message: got %q", got)
	}
}

func TestInterpreterStackOverflowPrecedesExecution(t *testing.T) {
	tests := []struct {
		name string
		op   OpCode
	}{
		{name: "push", op: PUSH1},
		{name: "dup", op: DUP1},
		{name: "address", op: ADDRESS},
		{name: "calldatasize", op: CALLDATASIZE},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			evm := newTestEVM(t)
			code := make([]byte, 0, stackLimit*2+3)
			for i := 0; i < stackLimit; i++ {
				code = append(code, byte(PUSH1), 0x00)
			}
			if tt.op == PUSH1 {
				code = append(code, byte(PUSH1), 0x10, byte(JUMP))
			} else {
				code = append(code, byte(tt.op))
			}

			const energyLimit = uint64(stackLimit)*EnergyVeryLow + 1000
			contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, energyLimit)
			contract.SetCode(tcommon.Address{0x41, 0x02}, code)

			_, err := evm.interpreter.Run(contract)
			if !errors.Is(err, ErrStackOverflow) {
				t.Fatalf("expected ErrStackOverflow, got %v", err)
			}
			if got := err.Error(); got != "Expected: overflow 1024 elements stack limit" {
				t.Fatalf("stack overflow message: got %q", got)
			}
			wantEnergy := energyLimit - uint64(stackLimit)*EnergyVeryLow
			if contract.Energy != wantEnergy {
				t.Fatalf("overflow opcode charged energy: got remaining %d, want %d", contract.Energy, wantEnergy)
			}
		})
	}
}

func TestInterpreterRevert(t *testing.T) {
	evm := newTestEVM(t)

	code := []byte{byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(REVERT)}
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, code)

	_, err := evm.interpreter.Run(contract)
	if err != ErrExecutionReverted {
		t.Fatalf("expected ErrExecutionReverted, got %v", err)
	}
}

func TestReturnDataCopyRejectsOffsetSizeOverflow(t *testing.T) {
	evm := newTestEVM(t)
	evm.interpreter.returnData = []byte{0x01, 0x02, 0x03, 0x04}
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100_000)
	stack := newStack()
	stack.push(uint256.NewInt(2)) // length
	var dataOffset uint256.Int
	dataOffset.SetUint64(^uint64(0))
	stack.push(&dataOffset)
	stack.push(uint256.NewInt(0)) // memory offset

	_, err := opReturnDataCopy(nil, evm.interpreter, contract, newMemory(), stack)
	if !errors.Is(err, ErrReturnDataOutOfBounds) {
		t.Fatalf("RETURNDATACOPY error: got %v, want %v", err, ErrReturnDataOutOfBounds)
	}
}

func TestReturnDataCopyRejectsNonUint64OffsetEvenWithZeroLength(t *testing.T) {
	evm := newTestEVM(t)
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100_000)
	stack := newStack()
	stack.push(uint256.NewInt(0)) // length
	var dataOffset uint256.Int
	dataOffset.SetBytes([]byte{0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00})
	stack.push(&dataOffset)
	stack.push(uint256.NewInt(0)) // memory offset

	_, err := opReturnDataCopy(nil, evm.interpreter, contract, newMemory(), stack)
	if !errors.Is(err, ErrReturnDataOutOfBounds) {
		t.Fatalf("RETURNDATACOPY error: got %v, want %v", err, ErrReturnDataOutOfBounds)
	}
}

func TestInterpreterWriteProtection(t *testing.T) {
	evm := newTestEVM(t)

	// PUSH1 0 PUSH1 0 SSTORE — should fail in static mode
	code := []byte{byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(SSTORE)}
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, code)

	evm.interpreter.readOnly = true
	_, err := evm.interpreter.Run(contract)
	if err != ErrWriteProtection {
		t.Fatalf("expected ErrWriteProtection, got %v", err)
	}
	if got := err.Error(); got != "Attempt to call a state modifying opcode inside STATICCALL" {
		t.Fatalf("write protection message: got %q", got)
	}
	evm.interpreter.readOnly = false
}

func TestInterpreterStaticCallAllowsZeroValueCall(t *testing.T) {
	evm := newTestEVM(t)

	code := []byte{
		byte(PUSH1), 0x00, // out size
		byte(PUSH1), 0x00, // out offset
		byte(PUSH1), 0x00, // in size
		byte(PUSH1), 0x00, // in offset
		byte(PUSH1), 0x00, // value
		byte(PUSH1), 0x99, // address
		byte(PUSH2), 0x03, 0xe8, // energy
		byte(CALL),
		byte(STOP),
	}
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, code)

	evm.interpreter.readOnly = true
	_, err := evm.interpreter.Run(contract)
	if err != nil {
		t.Fatalf("static CALL with zero value should be allowed, got %v", err)
	}
	evm.interpreter.readOnly = false
}

func TestInterpreterStaticCallRejectsNonZeroValueCall(t *testing.T) {
	evm := newTestEVM(t)

	code := []byte{
		byte(PUSH1), 0x00, // out size
		byte(PUSH1), 0x00, // out offset
		byte(PUSH1), 0x00, // in size
		byte(PUSH1), 0x00, // in offset
		byte(PUSH1), 0x01, // value
		byte(PUSH1), 0x99, // address
		byte(PUSH2), 0x03, 0xe8, // energy
		byte(CALL),
		byte(STOP),
	}
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, code)

	evm.interpreter.readOnly = true
	_, err := evm.interpreter.Run(contract)
	if err != ErrWriteProtection {
		t.Fatalf("expected ErrWriteProtection, got %v", err)
	}
	evm.interpreter.readOnly = false
}

func TestSstoreCostUsesStorageRowExistence(t *testing.T) {
	evm := newTestEVM(t)

	code := []byte{
		byte(PUSH1), 0x00,
		byte(PUSH1), 0x00,
		byte(SSTORE),
		byte(PUSH1), 0x09,
		byte(PUSH1), 0x00,
		byte(SSTORE),
		byte(STOP),
	}
	const energyLimit = 100_000
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, energyLimit)
	contract.SetCode(tcommon.Address{0x41, 0x02}, code)

	if _, err := evm.interpreter.Run(contract); err != nil {
		t.Fatalf("run error: %v", err)
	}
	got := energyLimit - contract.Energy
	want := uint64(4*EnergyVeryLow + 2*EnergySstoreReset)
	if got != want {
		t.Fatalf("SSTORE energy: got %d, want %d", got, want)
	}
}

func TestSstoreCostAfterTransactionBoundaryTreatsZeroRowAsMissing(t *testing.T) {
	evm := newTestEVM(t)
	addr := tcommon.Address{0x41, 0x02}

	zeroCode := []byte{
		byte(PUSH1), 0x00,
		byte(PUSH1), 0x00,
		byte(SSTORE),
		byte(STOP),
	}
	contract := NewContract(tcommon.Address{0x41, 0x01}, addr, 0, 100000)
	contract.SetCode(addr, zeroCode)
	if _, err := evm.interpreter.Run(contract); err != nil {
		t.Fatalf("zero SSTORE run error: %v", err)
	}

	evm.StateDB.FinalizeTransaction()

	setCode := []byte{
		byte(PUSH1), 0x09,
		byte(PUSH1), 0x00,
		byte(SSTORE),
		byte(STOP),
	}
	contract = NewContract(tcommon.Address{0x41, 0x01}, addr, 0, 100000)
	contract.SetCode(addr, setCode)
	if _, err := evm.interpreter.Run(contract); err != nil {
		t.Fatalf("set SSTORE run error: %v", err)
	}
	got := uint64(100000 - contract.Energy)
	want := uint64(2*EnergyVeryLow + EnergySstoreSet)
	if got != want {
		t.Fatalf("SSTORE after tx boundary energy: got %d, want %d", got, want)
	}
}

func TestInterpreterChainIDRequiresIstanbul(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	db := state.NewDatabase(diskdb)
	sdb, err := state.New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	// Istanbul NOT enabled (TVMConfig{} has all false)
	evm := NewTVM(sdb, nil, tcommon.Address{}, 1, 1000, tcommon.Address{}, 1, TVMConfig{})

	// CHAINID PUSH1 0 MSTORE PUSH1 32 PUSH1 0 RETURN
	code := []byte{byte(CHAINID), byte(PUSH1), 0x00, byte(MSTORE), byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN)}
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, code)

	_, err = evm.interpreter.Run(contract)
	if !errors.Is(err, ErrInvalidOpCode) {
		t.Fatalf("expected ErrInvalidOpCode, got %v", err)
	}
}

func TestInterpreterChainIDWorksWithIstanbul(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	db := state.NewDatabase(diskdb)
	sdb, err := state.New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	evm := NewTVM(sdb, nil, tcommon.Address{}, 1, 1000, tcommon.Address{}, 1, TVMConfig{Istanbul: true})

	// CHAINID PUSH1 0 MSTORE PUSH1 32 PUSH1 0 RETURN
	code := []byte{byte(CHAINID), byte(PUSH1), 0x00, byte(MSTORE), byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN)}
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, code)

	_, err = evm.interpreter.Run(contract)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestFreezeStaticCallWriteProtectionStartsWithVoteProposal(t *testing.T) {
	run := func(cfg TVMConfig) error {
		tvm, _, _ := newTestTVMForCreate(t, cfg, nil)
		tvm.interpreter.readOnly = true
		stack := newStack()
		stack.push(uint256.NewInt(0)) // receiver
		stack.push(uint256.NewInt(0)) // amount: invalid, so pre-vote path returns 0 before mutating state
		stack.push(uint256.NewInt(0)) // resource
		contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
		_, err := opFreeze(nil, tvm.interpreter, contract, newMemory(), stack)
		return err
	}

	if err := run(TVMConfig{Freeze: true}); err != nil {
		t.Fatalf("pre-vote static FREEZE: got %v, want nil", err)
	}
	if err := run(TVMConfig{Freeze: true, Vote: true}); err != ErrWriteProtection {
		t.Fatalf("post-vote static FREEZE: got %v, want %v", err, ErrWriteProtection)
	}
}

func TestChainIDReturnsFullGenesisBlockIDBeforeOptimizedProposal(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	db := state.NewDatabase(diskdb)
	sdb, err := state.New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	genesis := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     0,
				Timestamp:  123,
				ParentHash: []byte("parent-hash-for-chainid-test"),
			},
		},
	})
	if err := tronrawdb.WriteBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	evm := NewTVM(sdb, nil, tcommon.Address{}, 1, 1000, tcommon.Address{}, 0x01020304, TVMConfig{Istanbul: true})
	evm.SetDB(diskdb)

	code := []byte{byte(CHAINID), byte(PUSH1), 0x00, byte(MSTORE), byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN)}
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, code)

	ret, err := evm.interpreter.Run(contract)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if got, want := ret, genesis.Hash().Bytes(); !bytes.Equal(got, want) {
		t.Fatalf("chainid full block id:\n got  %x\n want %x", got, want)
	}
}

func TestChainIDUsesContextGenesisHashWhenGenesisBlockFrozen(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	db := state.NewDatabase(diskdb)
	sdb, err := state.New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	genesisHash := tcommon.HexToHash("abababababababababababababababababababababababababababababababab")
	evm := NewTVM(sdb, nil, tcommon.Address{}, 1, 1000, tcommon.Address{}, 0x01020304, TVMConfig{Istanbul: true})
	evm.SetDB(diskdb)
	evm.GenesisHash = genesisHash

	code := []byte{byte(CHAINID), byte(PUSH1), 0x00, byte(MSTORE), byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN)}
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, code)

	ret, err := evm.interpreter.Run(contract)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if got, want := ret, genesisHash.Bytes(); !bytes.Equal(got, want) {
		t.Fatalf("chainid frozen-genesis fallback:\n got  %x\n want %x", got, want)
	}
}

func TestChainIDOptimizedProposalReturnsLowFourBytes(t *testing.T) {
	evm := newTestEVMWithConfig(t, TVMConfig{Istanbul: true, OptimizedReturnValueOfChainId: true})
	evm.ChainID = 0x01020304

	code := []byte{byte(CHAINID), byte(PUSH1), 0x00, byte(MSTORE), byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN)}
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, code)

	ret, err := evm.interpreter.Run(contract)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	got := new(uint256.Int).SetBytes(ret).Uint64()
	if got != 0x01020304 {
		t.Fatalf("chainid optimized: got %#x want %#x", got, uint64(0x01020304))
	}
}

func TestTimestampOpcodeReturnsSeconds(t *testing.T) {
	evm := newTestEVM(t)
	evm.Timestamp = 1_779_252_429_000

	code := []byte{byte(TIMESTAMP), byte(PUSH1), 0x00, byte(MSTORE), byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN)}
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, code)

	ret, err := evm.interpreter.Run(contract)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	got := new(uint256.Int).SetBytes(ret).Uint64()
	if got != 1_779_252_429 {
		t.Fatalf("timestamp: got %d, want seconds", got)
	}
}

func TestGasPriceOpcodeReturnsEnergyFeeForVersionOneCompatibilityContract(t *testing.T) {
	evm, sdb, dp := newTestTVMForCreate(t, TVMConfig{Compatibility: true}, nil)
	dp.Set("energy_fee", 420)
	addr := tcommon.Address{0x41, 0x02}
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	sdb.SetContract(addr, &contractpb.SmartContract{
		ContractAddress:            addr.Bytes(),
		ConsumeUserResourcePercent: 100,
		Version:                    1,
	})

	code := []byte{byte(GASPRICE), byte(PUSH1), 0x00, byte(MSTORE), byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN)}
	contract := NewContract(tcommon.Address{0x41, 0x01}, addr, 0, 100000)
	contract.Version = 1
	contract.SetCode(addr, code)

	ret, err := evm.interpreter.Run(contract)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	got := new(uint256.Int).SetBytes(ret).Uint64()
	if got != 420 {
		t.Fatalf("gasprice: got %d, want energy fee", got)
	}
}

func TestLegacyContractCallForwardsAllRemainingEnergy(t *testing.T) {
	evm, sdb, _ := newTestTVMForCreate(t, TVMConfig{Compatibility: true}, nil)
	parent := tcommon.Address{0x41, 0x21}
	child := tcommon.Address{0x41, 0x22}
	sdb.GetOrCreateAccount(parent)
	sdb.GetOrCreateAccount(child)
	sdb.SetContract(parent, &contractpb.SmartContract{ContractAddress: parent.Bytes(), Version: 0})
	sdb.SetContract(child, &contractpb.SmartContract{ContractAddress: child.Bytes(), Version: 0})
	sdb.SetCode(child, []byte{0xfe})

	code := []byte{
		byte(PUSH1), 0x00, // out size
		byte(PUSH1), 0x00, // out offset
		byte(PUSH1), 0x00, // in size
		byte(PUSH1), 0x00, // in offset
		byte(PUSH1), 0x00, // value
		byte(PUSH20),
	}
	code = append(code, child[1:]...)
	code = append(code,
		byte(PUSH2), 0xff, 0xff, // requested energy exceeds remaining
		byte(CALL),
		byte(ISZERO),
		byte(STOP),
	)
	contract := NewContract(tcommon.Address{0x41, 0x01}, parent, 0, 1_000)
	contract.Version = 0
	contract.SetCode(parent, code)

	_, err := evm.interpreter.Run(contract)
	if !errors.Is(err, ErrOutOfEnergy) {
		t.Fatalf("legacy contract should spend all remaining energy in CALL, got %v", err)
	}
}

func TestVersionOneContractCallKeepsSixtyFourthEnergy(t *testing.T) {
	evm, sdb, _ := newTestTVMForCreate(t, TVMConfig{Compatibility: true}, nil)
	parent := tcommon.Address{0x41, 0x21}
	child := tcommon.Address{0x41, 0x22}
	sdb.GetOrCreateAccount(parent)
	sdb.GetOrCreateAccount(child)
	sdb.SetContract(parent, &contractpb.SmartContract{ContractAddress: parent.Bytes(), Version: 1})
	sdb.SetContract(child, &contractpb.SmartContract{ContractAddress: child.Bytes(), Version: 1})
	sdb.SetCode(child, []byte{0xfe})

	code := []byte{
		byte(PUSH1), 0x00, // out size
		byte(PUSH1), 0x00, // out offset
		byte(PUSH1), 0x00, // in size
		byte(PUSH1), 0x00, // in offset
		byte(PUSH1), 0x00, // value
		byte(PUSH20),
	}
	code = append(code, child[1:]...)
	code = append(code,
		byte(PUSH2), 0xff, 0xff, // requested energy exceeds remaining
		byte(CALL),
		byte(ISZERO),
		byte(STOP),
	)
	contract := NewContract(tcommon.Address{0x41, 0x01}, parent, 0, 1_000)
	contract.Version = 1
	contract.SetCode(parent, code)

	if _, err := evm.interpreter.Run(contract); err != nil {
		t.Fatalf("version-1 contract should retain 1/64 energy after CALL, got %v", err)
	}
}

func TestInterpreterPush0RequiresShanghai(t *testing.T) {
	evm := newTestEVM(t)
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, []byte{byte(PUSH0), byte(STOP)})

	_, err := evm.interpreter.Run(contract)
	if !errors.Is(err, ErrInvalidOpCode) {
		t.Fatalf("expected ErrInvalidOpCode, got %v", err)
	}
}

func TestInterpreterPush0WorksWithShanghai(t *testing.T) {
	evm := newTestEVMWithConfig(t, TVMConfig{Shanghai: true})
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, []byte{
		byte(PUSH0),
		byte(PUSH1), 0x00,
		byte(MSTORE),
		byte(PUSH1), 0x20,
		byte(PUSH1), 0x00,
		byte(RETURN),
	})

	result, err := evm.interpreter.Run(contract)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != 32 {
		t.Fatalf("result length: got %d, want 32", len(result))
	}
	for _, b := range result {
		if b != 0 {
			t.Fatalf("PUSH0 result should be zero word, got %x", result)
		}
	}
}

func TestInterpreterCLZRequiresOsaka(t *testing.T) {
	evm := newTestEVM(t)
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, []byte{byte(PUSH1), 0x01, byte(CLZ), byte(STOP)})

	_, err := evm.interpreter.Run(contract)
	if !errors.Is(err, ErrInvalidOpCode) {
		t.Fatalf("expected ErrInvalidOpCode, got %v", err)
	}
}

func TestInterpreterCLZWorksWithOsaka(t *testing.T) {
	evm := newTestEVMWithConfig(t, TVMConfig{Osaka: true})
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, []byte{
		byte(PUSH1), 0x00,
		byte(CLZ),
		byte(PUSH1), 0x00,
		byte(MSTORE),
		byte(PUSH1), 0x20,
		byte(PUSH1), 0x00,
		byte(RETURN),
	})

	result, err := evm.interpreter.Run(contract)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != 32 || result[30] != 0x01 || result[31] != 0x00 {
		t.Fatalf("CLZ(0) should return 256, got %x", result)
	}
}

func TestInterpreterCancunAndBlobOpcodesRequireForks(t *testing.T) {
	for _, tc := range []struct {
		name string
		code []byte
	}{
		{name: "mcopy", code: []byte{byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(MCOPY), byte(STOP)}},
		{name: "blobhash", code: []byte{byte(PUSH1), 0x00, byte(BLOBHASH), byte(STOP)}},
		{name: "blobbasefee", code: []byte{byte(BLOBBASEFEE), byte(STOP)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm := newTestEVM(t)
			contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
			contract.SetCode(tcommon.Address{0x41, 0x02}, tc.code)
			_, err := evm.interpreter.Run(contract)
			if !errors.Is(err, ErrInvalidOpCode) {
				t.Fatalf("expected ErrInvalidOpCode, got %v", err)
			}
		})
	}
}

func TestInterpreterMCopyWorksWithCancun(t *testing.T) {
	evm := newTestEVMWithConfig(t, TVMConfig{Cancun: true})
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, []byte{
		byte(PUSH1), 0x2a,
		byte(PUSH1), 0x00,
		byte(MSTORE),
		byte(PUSH1), 0x20,
		byte(PUSH1), 0x00,
		byte(PUSH1), 0x20,
		byte(MCOPY),
		byte(PUSH1), 0x20,
		byte(PUSH1), 0x20,
		byte(RETURN),
	})

	result, err := evm.interpreter.Run(contract)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != 32 || result[31] != 0x2a {
		t.Fatalf("MCOPY return mismatch: %x", result)
	}
}

func TestInterpreterMCopyZeroLengthChargesVeryLow(t *testing.T) {
	evm := newTestEVMWithConfig(t, TVMConfig{Cancun: true})
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, []byte{
		byte(PUSH1), 0x00,
		byte(PUSH1), 0x00,
		byte(PUSH1), 0x00,
		byte(MCOPY),
		byte(STOP),
	})

	if _, err := evm.interpreter.Run(contract); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := uint64(100000) - contract.Energy; got != 3*EnergyVeryLow+EnergyVeryLow {
		t.Fatalf("MCOPY zero-length energy: got %d, want PUSHes plus MCOPY very low", got)
	}
}

func TestInterpreterBlobOpcodesReturnZeroWithBlobFork(t *testing.T) {
	for _, tc := range []struct {
		name string
		code []byte
	}{
		{name: "blobhash", code: []byte{byte(PUSH1), 0x00, byte(BLOBHASH), byte(PUSH1), 0x00, byte(MSTORE), byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN)}},
		{name: "blobbasefee", code: []byte{byte(BLOBBASEFEE), byte(PUSH1), 0x00, byte(MSTORE), byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm := newTestEVMWithConfig(t, TVMConfig{Blob: true})
			contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
			contract.SetCode(tcommon.Address{0x41, 0x02}, tc.code)
			result, err := evm.interpreter.Run(contract)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(result) != 32 {
				t.Fatalf("result length: got %d, want 32", len(result))
			}
			for _, b := range result {
				if b != 0 {
					t.Fatalf("%s should return zero word, got %x", tc.name, result)
				}
			}
		})
	}
}

func TestSelfDestructEnergyCostFollowsJavaForks(t *testing.T) {
	beneficiary := tcommon.Address{0x41, 0x99}
	for _, tc := range []struct {
		name    string
		cfg     TVMConfig
		energy  uint64
		wantErr error
	}{
		{name: "legacy-zero-cost", cfg: TVMConfig{}, energy: 0},
		{name: "energy-adjustment-new-account", cfg: TVMConfig{EnergyAdjustment: true}, energy: EnergyCallNewAcct - 1, wantErr: ErrOutOfEnergy},
		{name: "selfdestruct-restriction-new-account", cfg: TVMConfig{SelfdestructRestrict: true}, energy: EnergySelfDestruct + EnergyCallNewAcct - 1, wantErr: ErrOutOfEnergy},
		{name: "selfdestruct-restriction-enough-energy", cfg: TVMConfig{SelfdestructRestrict: true}, energy: EnergySelfDestruct + EnergyCallNewAcct},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm := newTestEVMWithConfig(t, tc.cfg)
			contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, tc.energy)
			stack := newStack()
			var word uint256.Int
			word.SetBytes(beneficiary[1:])
			stack.push(&word)

			_, err := opSelfDestruct(nil, evm.interpreter, contract, nil, stack)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("opSelfDestruct error: got %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestSelfDestructRestrictionKeepsExistingContract(t *testing.T) {
	evm := newTestEVMWithConfig(t, TVMConfig{SelfdestructRestrict: true})
	contractAddr := tcommon.Address{0x41, 0x44}
	beneficiary := tcommon.Address{0x41, 0x55}
	evm.StateDB.CreateAccount(contractAddr, corepb.AccountType_Contract)
	evm.StateDB.CreateAccount(beneficiary, corepb.AccountType_Normal)
	evm.StateDB.AddBalance(contractAddr, 123)

	contract := NewContract(tcommon.Address{0x41, 0x01}, contractAddr, 0, EnergySelfDestruct+EnergyCallNewAcct)
	stack := newStack()
	var word uint256.Int
	word.SetBytes(beneficiary[1:])
	stack.push(&word)

	if _, err := opSelfDestruct(nil, evm.interpreter, contract, nil, stack); err != nil {
		t.Fatalf("opSelfDestruct: %v", err)
	}
	if evm.StateDB.HasSelfDestructed(contractAddr) {
		t.Fatal("existing contract must not be deleted after allow_tvm_selfdestruct_restriction")
	}
	if got := evm.StateDB.GetBalance(beneficiary); got != 123 {
		t.Fatalf("beneficiary balance: got %d, want 123", got)
	}
}

func TestSelfDestructRestrictionDeletesNewContract(t *testing.T) {
	evm := newTestEVMWithConfig(t, TVMConfig{SelfdestructRestrict: true})
	contractAddr := tcommon.Address{0x41, 0x66}
	beneficiary := tcommon.Address{0x41, 0x77}
	evm.StateDB.CreateAccount(contractAddr, corepb.AccountType_Contract)
	evm.StateDB.CreateAccount(beneficiary, corepb.AccountType_Normal)
	evm.StateDB.AddBalance(contractAddr, 123)
	evm.markNewContract(contractAddr)

	contract := NewContract(tcommon.Address{0x41, 0x01}, contractAddr, 0, EnergySelfDestruct+EnergyCallNewAcct)
	stack := newStack()
	var word uint256.Int
	word.SetBytes(beneficiary[1:])
	stack.push(&word)

	if _, err := opSelfDestruct(nil, evm.interpreter, contract, nil, stack); err != nil {
		t.Fatalf("opSelfDestruct: %v", err)
	}
	if !evm.StateDB.HasSelfDestructed(contractAddr) {
		t.Fatal("new contract must still be deleted after allow_tvm_selfdestruct_restriction")
	}
	if got := evm.StateDB.GetBalance(beneficiary); got != 123 {
		t.Fatalf("beneficiary balance: got %d, want 123", got)
	}
}

func TestSelfDestructSelfTransfersToBlackholeBeforeRestriction(t *testing.T) {
	evm := newTestEVMWithConfig(t, TVMConfig{TransferTrc10: true})
	blackhole := tcommon.Address{0x41, 0xaa}
	evm.SetBlackholeAddress(blackhole)
	contractAddr := tcommon.Address{0x41, 0x01}
	evm.StateDB.CreateAccount(contractAddr, corepb.AccountType_Contract)
	evm.StateDB.AddBalance(contractAddr, 1_000)
	evm.StateDB.SetTRC10Balance(contractAddr, 1_000_017, 7)
	evm.StateDB.SetTRC10Balance(contractAddr, 1_000_018, 0)

	contract := NewContract(tcommon.Address{0x41, 0x02}, contractAddr, 0, 100_000)
	stack := newStack()
	word := addressToUint256(contractAddr)
	stack.push(&word)

	if _, err := opSelfDestruct(nil, evm.interpreter, contract, nil, stack); err != nil {
		t.Fatalf("opSelfDestruct: %v", err)
	}
	if got := evm.StateDB.GetBalance(contractAddr); got != 0 {
		t.Fatalf("contract balance: got %d, want 0", got)
	}
	if got := evm.StateDB.GetTRC10Balance(contractAddr, 1_000_017); got != 0 {
		t.Fatalf("contract token: got %d, want 0", got)
	}
	if got := evm.StateDB.GetBalance(blackhole); got != 1_000 {
		t.Fatalf("blackhole balance: got %d, want 1000", got)
	}
	if got := evm.StateDB.GetTRC10Balance(blackhole, 1_000_017); got != 7 {
		t.Fatalf("blackhole token: got %d, want 7", got)
	}
	if len(evm.InternalTransactions) != 1 {
		t.Fatalf("internal transactions: got %d, want 1", len(evm.InternalTransactions))
	}
	values := evm.InternalTransactions[0].CallValueInfo
	if len(values) != 3 {
		t.Fatalf("callValueInfo length: got %d, want 3", len(values))
	}
	if got := values[0].CallValue; got != 1_000 {
		t.Fatalf("trx callValueInfo: got %d, want 1000", got)
	}
	if values[2].TokenId != "1000017" || values[2].CallValue != 7 {
		t.Fatalf("token callValueInfo: got token=%q value=%d, want 1000017/7", values[2].TokenId, values[2].CallValue)
	}
	if values[1].TokenId != "1000018" || values[1].CallValue != 0 {
		t.Fatalf("zero token callValueInfo: got token=%q value=%d, want 1000018/0", values[1].TokenId, values[1].CallValue)
	}
	if !evm.StateDB.AccountExists(contractAddr) {
		t.Fatal("contract account should remain visible until transaction commit")
	}
	if !evm.StateDB.HasSelfDestructed(contractAddr) {
		t.Fatal("contract account should be marked for deletion before selfdestruct restriction")
	}
	if _, err := evm.StateDB.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if evm.StateDB.AccountExists(contractAddr) {
		t.Fatal("contract account should be deleted at commit")
	}
}

func TestSelfDestructAddressComparisonFollowsEnergyAdjustment(t *testing.T) {
	contractAddr := mustAddressFromHex(t, "410102030405060708090a0b0c0d0e0f1011121314")
	beneficiary := mustAddressFromHex(t, "410102030405060708090a0b0c0d0e0f10111213ff")

	run := func(t *testing.T, cfg TVMConfig) (beneficiaryBalance int64, blackholeBalance int64) {
		t.Helper()
		evm := newTestEVMWithConfig(t, cfg)
		evm.StateDB.CreateAccount(contractAddr, corepb.AccountType_Contract)
		evm.StateDB.CreateAccount(beneficiary, corepb.AccountType_Normal)
		evm.StateDB.AddBalance(contractAddr, 100)

		contract := NewContract(tcommon.Address{0x41, 0x01}, contractAddr, 0, EnergyCallNewAcct)
		stack := newStack()
		word := addressToUint256(beneficiary)
		stack.push(&word)
		if _, err := opSelfDestruct(nil, evm.interpreter, contract, nil, stack); err != nil {
			t.Fatalf("opSelfDestruct: %v", err)
		}
		return evm.StateDB.GetBalance(beneficiary), evm.StateDB.GetBalance(evm.blackholeAddress())
	}

	t.Run("legacy-compares-first-twenty-address-bytes", func(t *testing.T) {
		beneficiaryBalance, blackholeBalance := run(t, TVMConfig{TransferTrc10: true})
		if beneficiaryBalance != 0 {
			t.Fatalf("beneficiary balance: got %d want 0", beneficiaryBalance)
		}
		if blackholeBalance != 100 {
			t.Fatalf("blackhole balance: got %d want 100", blackholeBalance)
		}
	})

	t.Run("energy-adjustment-compares-full-address", func(t *testing.T) {
		beneficiaryBalance, blackholeBalance := run(t, TVMConfig{TransferTrc10: true, EnergyAdjustment: true})
		if beneficiaryBalance != 100 {
			t.Fatalf("beneficiary balance: got %d want 100", beneficiaryBalance)
		}
		if blackholeBalance != 0 {
			t.Fatalf("blackhole balance: got %d want 0", blackholeBalance)
		}
	})
}

func TestSelfDestructKeepsCodeVisibleUntilCommit(t *testing.T) {
	evm := newTestEVM(t)
	contractAddr := tcommon.Address{0x41, 0x88}
	beneficiary := tcommon.Address{0x41, 0x89}
	code := []byte{byte(PUSH1), 0x2a, byte(PUSH1), 0x00, byte(MSTORE), byte(STOP)}
	evm.StateDB.CreateAccount(contractAddr, corepb.AccountType_Contract)
	evm.StateDB.SetCode(contractAddr, code)
	evm.StateDB.SetContract(contractAddr, &contractpb.SmartContract{ContractAddress: contractAddr.Bytes(), Bytecode: code})

	contract := NewContract(tcommon.Address{0x41, 0x02}, contractAddr, 0, 100_000)
	stack := newStack()
	word := addressToUint256(beneficiary)
	stack.push(&word)

	if _, err := opSelfDestruct(nil, evm.interpreter, contract, nil, stack); err != nil {
		t.Fatalf("opSelfDestruct: %v", err)
	}
	if got := evm.StateDB.GetCodeSize(contractAddr); got != len(code) {
		t.Fatalf("code should remain visible until commit: got size %d want %d", got, len(code))
	}
	if !evm.StateDB.IsContract(contractAddr) {
		t.Fatal("selfdestructed contract should remain callable until commit")
	}
	if _, err := evm.StateDB.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if got := evm.StateDB.GetCodeSize(contractAddr); got != 0 {
		t.Fatalf("code should be deleted at commit: got size %d", got)
	}
	if evm.StateDB.AccountExists(contractAddr) {
		t.Fatal("account should be deleted at commit")
	}
}

func TestTokenBalanceStackOrderMatchesJava(t *testing.T) {
	evm := newTestEVM(t)
	addr := tcommon.Address{0x41, 0x01}
	tokenID := int64(1_000_020)
	evm.StateDB.SetTRC10Balance(addr, tokenID, 17)

	stack := newStack()
	addrWord := addressToUint256(addr)
	tokenWord := uint256.NewInt(uint64(tokenID))
	stack.push(&addrWord)
	stack.push(tokenWord)

	if _, err := opTokenBalance(nil, evm.interpreter, nil, nil, stack); err != nil {
		t.Fatalf("opTokenBalance: %v", err)
	}
	gotWord := stack.pop()
	got := gotWord.Uint64()
	if got != 17 {
		t.Fatalf("token balance: got %d, want 17", got)
	}
}

func TestTokenBalanceInvalidTokenIDMatchesJavaExceptionClass(t *testing.T) {
	t.Run("low-token-id-stays-unknown-even-after-constantinople", func(t *testing.T) {
		evm := newTestEVMWithConfig(t, TVMConfig{MultiSign: true, Constantinople: true})

		stack := newStack()
		addrWord := addressToUint256(tcommon.Address{0x41, 0x01})
		tokenWord := uint256.NewInt(1_000_000)
		stack.push(&addrWord)
		stack.push(tokenWord)

		_, err := opTokenBalance(nil, evm.interpreter, nil, nil, stack)
		if !errors.Is(err, ErrInvalidTokenID) {
			t.Fatalf("opTokenBalance error: got %v want %v", err, ErrInvalidTokenID)
		}
		if errors.Is(err, ErrInvalidTokenIDTransfer) {
			t.Fatalf("low token id must not be transfer failure: %v", err)
		}
	})

	t.Run("overflow-token-id-becomes-transfer-failure-after-constantinople", func(t *testing.T) {
		evm := newTestEVMWithConfig(t, TVMConfig{MultiSign: true, Constantinople: true})

		stack := newStack()
		addrWord := addressToUint256(tcommon.Address{0x41, 0x01})
		var tokenWord uint256.Int
		tokenWord.SetUint64(1 << 63)
		stack.push(&addrWord)
		stack.push(&tokenWord)

		_, err := opTokenBalance(nil, evm.interpreter, nil, nil, stack)
		if !errors.Is(err, ErrInvalidTokenIDTransfer) {
			t.Fatalf("opTokenBalance error: got %v want %v", err, ErrInvalidTokenIDTransfer)
		}
	})

	t.Run("negative-exact-token-id-stays-plain-invalid", func(t *testing.T) {
		evm := newTestEVMWithConfig(t, TVMConfig{MultiSign: true, Constantinople: true})

		stack := newStack()
		addrWord := addressToUint256(tcommon.Address{0x41, 0x01})
		var tokenWord uint256.Int
		tokenWord.SetAllOne()
		stack.push(&addrWord)
		stack.push(&tokenWord)

		_, err := opTokenBalance(nil, evm.interpreter, nil, nil, stack)
		if !errors.Is(err, ErrInvalidTokenID) {
			t.Fatalf("opTokenBalance error: got %v want %v", err, ErrInvalidTokenID)
		}
		if errors.Is(err, ErrInvalidTokenIDTransfer) {
			t.Fatalf("negative exact token id must not be transfer failure: %v", err)
		}
	})
}

func TestCallValueInsufficientBalanceRefundsMessageEnergy(t *testing.T) {
	evm := newTestEVMWithConfig(t, TVMConfig{Constantinople: true})
	caller := tcommon.Address{0x41, 0x01}
	contractAddr := tcommon.Address{0x41, 0x02}
	target := tcommon.Address{0x41, 0x03}
	evm.StateDB.CreateAccount(contractAddr, corepb.AccountType_Contract)
	evm.StateDB.CreateAccount(target, corepb.AccountType_Normal)
	evm.StateDB.AddBalance(contractAddr, 3_000_000)

	code := []byte{
		byte(PUSH1), 0x00, // out size
		byte(PUSH1), 0x00, // out offset
		byte(PUSH1), 0x00, // in size
		byte(PUSH1), 0x00, // in offset
		byte(PUSH4), 0x05, 0xf5, 0xe1, 0x00, // value: 100_000_000
		byte(PUSH20),
	}
	code = append(code, target[1:]...)
	code = append(code,
		byte(PUSH2), 0x08, 0xfc, // message-call energy: 2300
		byte(CALL),
		byte(STOP),
	)

	contract := NewContract(caller, contractAddr, 0, 100_000)
	contract.SetCode(contractAddr, code)
	_, err := evm.runContract(contract)
	if err != nil {
		t.Fatalf("CALL with insufficient balance should push 0, not halt: %v", err)
	}
	if contract.Energy == 0 {
		t.Fatal("CALL failure consumed all energy")
	}
	if got, wantMin := contract.Energy, uint64(90_000); got < wantMin {
		t.Fatalf("CALL failure did not refund message energy: remaining %d, want >= %d", got, wantMin)
	}
	if got := evm.StateDB.GetBalance(contractAddr); got != 3_000_000 {
		t.Fatalf("contract balance changed: got %d", got)
	}
	if got := evm.StateDB.GetBalance(target); got != 0 {
		t.Fatalf("target balance changed: got %d", got)
	}
}

func TestTopLevelTransferFailedKeepsRemainingEnergy(t *testing.T) {
	evm := newTestEVMWithConfig(t, TVMConfig{Constantinople: true})
	owner := tcommon.Address{0x41, 0x01}
	contractAddr := tcommon.Address{0x41, 0x02}
	evm.StateDB.CreateAccount(owner, corepb.AccountType_Normal)
	evm.StateDB.CreateAccount(contractAddr, corepb.AccountType_Contract)
	evm.StateDB.AddBalance(owner, 1_000_000)
	evm.StateDB.AddBalance(contractAddr, 10)
	evm.StateDB.SetContract(contractAddr, &contractpb.SmartContract{ContractAddress: contractAddr.Bytes()})

	code := []byte{
		byte(PUSH1), 0x00, // out size
		byte(PUSH1), 0x00, // out offset
		byte(PUSH1), 0x00, // in size
		byte(PUSH1), 0x00, // in offset
		byte(PUSH1), 0x01, // value
		byte(PUSH20),
	}
	code = append(code, contractAddr[1:]...)
	code = append(code,
		byte(PUSH2), 0x08, 0xfc, // message-call energy: 2300
		byte(CALL),
		byte(STOP),
	)
	evm.StateDB.SetCode(contractAddr, code)

	const energyLimit = uint64(100_000)
	_, left, err := evm.Call(owner, contractAddr, nil, energyLimit, 0)
	if !errors.Is(err, ErrTransferFailed) {
		t.Fatalf("expected transfer failure, got %v", err)
	}
	if left == 0 {
		t.Fatal("transfer failure consumed all energy")
	}
	if used := energyLimit - left; used >= 20_000 {
		t.Fatalf("transfer failure energy used = %d, want actual execution cost only", used)
	}
}

// TestTopLevelTransferFailedViaDelegateCallKeepsRemainingEnergy is the
// DelegateCall twin of TestTopLevelTransferFailedKeepsRemainingEnergy. A
// DELEGATECALL runs the delegate's code in the parent (non-readOnly) context,
// so the delegated code can issue a CALL with value to the context address
// itself; that transfer-to-self surfaces ErrTransferFailed (caller == addr)
// and propagates up through DelegateCall's top-level error handler. java-tron
// refunds the message energy on a transfer failure (Program.callToAddress →
// refundEnergy), billing only the energy actually executed — exactly as for
// the Call/CallToken paths. Regression guard for the DelegateCall branch that
// previously billed the full energy limit (consume-all) on a transfer failure.
func TestTopLevelTransferFailedViaDelegateCallKeepsRemainingEnergy(t *testing.T) {
	evm := newTestEVMWithConfig(t, TVMConfig{Constantinople: true})
	owner := tcommon.Address{0x41, 0x01}
	contextAddr := tcommon.Address{0x41, 0x02}
	codeHolder := tcommon.Address{0x41, 0x03}
	evm.StateDB.CreateAccount(owner, corepb.AccountType_Normal)
	evm.StateDB.CreateAccount(contextAddr, corepb.AccountType_Contract)
	evm.StateDB.CreateAccount(codeHolder, corepb.AccountType_Contract)
	evm.StateDB.AddBalance(owner, 1_000_000)
	evm.StateDB.AddBalance(contextAddr, 10)
	evm.StateDB.SetContract(contextAddr, &contractpb.SmartContract{ContractAddress: contextAddr.Bytes()})
	evm.StateDB.SetContract(codeHolder, &contractpb.SmartContract{ContractAddress: codeHolder.Bytes()})

	// Delegate code lives at codeHolder but runs in contextAddr's frame, so a
	// CALL to contextAddr is a transfer-to-self (caller == addr) and fails with
	// ErrTransferFailed, which propagates up through DelegateCall.
	code := []byte{
		byte(PUSH1), 0x00, // out size
		byte(PUSH1), 0x00, // out offset
		byte(PUSH1), 0x00, // in size
		byte(PUSH1), 0x00, // in offset
		byte(PUSH1), 0x01, // value
		byte(PUSH20),
	}
	code = append(code, contextAddr[1:]...)
	code = append(code,
		byte(PUSH2), 0x08, 0xfc, // message-call energy: 2300
		byte(CALL),
		byte(STOP),
	)
	evm.StateDB.SetCode(codeHolder, code)

	const energyLimit = uint64(100_000)
	// caller, context, addr: run codeHolder's code in contextAddr's context.
	_, left, err := evm.DelegateCall(owner, contextAddr, codeHolder, nil, energyLimit, 0, 0)
	if !errors.Is(err, ErrTransferFailed) {
		t.Fatalf("expected transfer failure, got %v", err)
	}
	if left == 0 {
		t.Fatal("transfer failure consumed all energy")
	}
	if used := energyLimit - left; used >= 20_000 {
		t.Fatalf("transfer failure energy used = %d, want actual execution cost only", used)
	}
}

// TestTopLevelTransferFailedViaCallTokenKeepsRemainingEnergy is the CallToken
// twin of TestTopLevelTransferFailedKeepsRemainingEnergy. When the chain has
// AllowTvmTransferTrc10 active, VMActuator.executeTrigger enters the TVM via
// CallToken rather than Call (vm_actuator.go), so a contract that internally
// transfers TRX to itself surfaces ErrTransferFailed up through CallToken's
// top-level error handler. java-tron refunds the message energy on a transfer
// failure (Program.callToAddress → refundEnergy), so only the energy actually
// executed is billed — exactly as for the Call path. Regression guard for the
// CallToken branch that previously billed the full energy limit (draining the
// account), which broke cross-impl sync around block 90 of the stress harness.
func TestTopLevelTransferFailedViaCallTokenKeepsRemainingEnergy(t *testing.T) {
	evm := newTestEVMWithConfig(t, TVMConfig{Constantinople: true})
	owner := tcommon.Address{0x41, 0x01}
	contractAddr := tcommon.Address{0x41, 0x02}
	evm.StateDB.CreateAccount(owner, corepb.AccountType_Normal)
	evm.StateDB.CreateAccount(contractAddr, corepb.AccountType_Contract)
	evm.StateDB.AddBalance(owner, 1_000_000)
	evm.StateDB.AddBalance(contractAddr, 10)
	evm.StateDB.SetContract(contractAddr, &contractpb.SmartContract{ContractAddress: contractAddr.Bytes()})

	code := []byte{
		byte(PUSH1), 0x00, // out size
		byte(PUSH1), 0x00, // out offset
		byte(PUSH1), 0x00, // in size
		byte(PUSH1), 0x00, // in offset
		byte(PUSH1), 0x01, // value
		byte(PUSH20),
	}
	code = append(code, contractAddr[1:]...)
	code = append(code,
		byte(PUSH2), 0x08, 0xfc, // message-call energy: 2300
		byte(CALL),
		byte(STOP),
	)
	evm.StateDB.SetCode(contractAddr, code)

	const energyLimit = uint64(100_000)
	// tokenID/tokenValue zero, callValue zero: mirrors a plain TRX trigger
	// routed through CallToken because AllowTvmTransferTrc10 is on.
	_, left, err := evm.CallToken(owner, contractAddr, nil, energyLimit, 0, 0, 0)
	if !errors.Is(err, ErrTransferFailed) {
		t.Fatalf("expected transfer failure, got %v", err)
	}
	if left == 0 {
		t.Fatal("transfer failure consumed all energy")
	}
	if used := energyLimit - left; used >= 20_000 {
		t.Fatalf("transfer failure energy used = %d, want actual execution cost only", used)
	}
}

// BenchmarkInterpreterDynamicEnergyPenalizedEXEC06 benchmarks an arithmetic
// loop executing under a 2.2x dynamic-energy penalty (factor = 22_000),
// comparing the inline runDynamicEnergy fast loop against the generic loop.
func BenchmarkInterpreterDynamicEnergyPenalizedEXEC06(b *testing.B) {
	// Sum 1..500 in a tight TVM loop (~6,000 inline opcodes).
	code := []byte{
		byte(PUSH0),             // sum = 0
		byte(PUSH2), 0x01, 0xf4, // i = 500
		// pc=4: JUMPDEST
		byte(JUMPDEST),
		byte(DUP1), byte(ISZERO), byte(PUSH1), 0x15, byte(JUMPI),
		byte(SWAP1), byte(DUP2), byte(ADD), byte(SWAP1),
		byte(PUSH1), 0x01, byte(SWAP1), byte(SUB),
		byte(PUSH1), 0x04, byte(JUMP),
		// pc=21: JUMPDEST
		byte(JUMPDEST),
		byte(POP), byte(POP), byte(STOP),
	}

	runBench := func(b *testing.B, forceGeneral bool) {
		tvmBase, sdb, dp := newTestTVMWithDB(b)
		ReleaseTVM(tvmBase)
		dp.SetAllowDynamicEnergy(true)
		dp.SetCurrentCycleNumber(5)
		dp.SetDynamicEnergyThreshold(1_000_000_000)
		dp.SetDynamicEnergyIncreaseFactor(2_000)
		dp.SetDynamicEnergyMaxFactor(34_000)

		addr := tcommon.Address{0x41, 0xf1}
		sdb.CreateAccount(addr, 2)
		sdb.SetCode(addr, code)
		cs := types.NewContractState(5)
		cs.SetEnergyFactor(12_000) // effective factor = 22_000 (2.2x)
		_ = sdb.WriteContractState(addr, cs)

		cfg := TVMConfig{
			DynamicEnergy:  true,
			Shanghai:       true,
			Constantinople: true,
		}
		if forceGeneral {
			cfg.Tracer = noopParityTracer{}
		}
		caller := tcommon.Address{0x41, 0x01}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			snap := sdb.Snapshot()
			tvm := NewTVM(sdb, dp, caller, 60_000_000, 1_700_000_000_000, tcommon.Address{}, 1, cfg)
			if _, _, err := tvm.Call(caller, addr, nil, 1_000_000, 0); err != nil {
				b.Fatal(err)
			}
			ReleaseTVM(tvm)
			sdb.RevertToSnapshot(snap)
		}
	}

	b.Run("fast_runDynamicEnergy", func(b *testing.B) { runBench(b, false) })
	b.Run("generic_loop_ref", func(b *testing.B) { runBench(b, true) })
}
