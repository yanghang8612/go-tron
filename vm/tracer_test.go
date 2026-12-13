package vm

import (
	"errors"
	"testing"
	"time"

	"github.com/holiman/uint256"
	tcommon "github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// recorderTracer is a minimal Tracer that records the hook calls so tests can
// assert the per-opcode CaptureState stream (with the pre-execute operand
// stack), CaptureFault calls, and the Call/Create frame boundaries.
type recorderTracer struct {
	steps  []recordedStep
	faults []recordedFault
	starts int
	ends   int
	enters []OpCode
	exits  int
}

type recordedFault struct {
	pc    uint64
	op    OpCode
	gas   uint64
	cost  uint64
	depth int
	err   error
}

type recordedStep struct {
	pc    uint64
	op    OpCode
	gas   uint64
	cost  uint64
	depth int
	stack []uint256.Int // pre-execute snapshot, bottom..top
	err   error
}

func (r *recorderTracer) CaptureStart(from, to tcommon.Address, create bool, input []byte, energy uint64, value int64) {
	r.starts++
}
func (r *recorderTracer) CaptureEnd(output []byte, energyUsed uint64, err error) { r.ends++ }
func (r *recorderTracer) CaptureEnter(typ OpCode, from, to tcommon.Address, input []byte, energy uint64, value int64) {
	r.enters = append(r.enters, typ)
}
func (r *recorderTracer) CaptureExit(output []byte, energyUsed uint64, err error) { r.exits++ }
func (r *recorderTracer) CaptureState(pc uint64, op OpCode, energy, cost uint64, scope *ScopeContext, rData []byte, depth int, err error) {
	var stk []uint256.Int
	if scope != nil && scope.Stack != nil {
		stk = append(stk, scope.Stack.Data()...)
	}
	r.steps = append(r.steps, recordedStep{pc: pc, op: op, gas: energy, cost: cost, depth: depth, stack: stk, err: err})
}
func (r *recorderTracer) CaptureFault(pc uint64, op OpCode, energy, cost uint64, scope *ScopeContext, depth int, err error) {
	r.faults = append(r.faults, recordedFault{pc: pc, op: op, gas: energy, cost: cost, depth: depth, err: err})
}

func (r *recorderTracer) ops() []OpCode {
	out := make([]OpCode, len(r.steps))
	for i, s := range r.steps {
		out[i] = s.op
	}
	return out
}

func TestTracerCaptureStateRecordsOpsAndPreExecuteStack(t *testing.T) {
	rec := &recorderTracer{}
	evm := newTestEVMWithConfig(t, TVMConfig{Tracer: rec})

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
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, code)

	if _, err := evm.interpreter.Run(contract); err != nil {
		t.Fatalf("run: %v", err)
	}

	wantOps := []OpCode{PUSH1, PUSH1, ADD, PUSH1, MSTORE, PUSH1, PUSH1, RETURN}
	got := rec.ops()
	if len(got) != len(wantOps) {
		t.Fatalf("op count: got %d (%v), want %d (%v)", len(got), got, len(wantOps), wantOps)
	}
	for i := range wantOps {
		if got[i] != wantOps[i] {
			t.Fatalf("op[%d]: got %v, want %v (full %v)", i, got[i], wantOps[i], got)
		}
	}

	// The ADD step (index 2) must see the two operands on the PRE-execute
	// stack, top = 4, below = 3 (Data() is bottom..top).
	add := rec.steps[2]
	if add.op != ADD {
		t.Fatalf("step 2 op: got %v, want ADD", add.op)
	}
	if len(add.stack) != 2 {
		t.Fatalf("ADD pre-execute stack depth: got %d, want 2", len(add.stack))
	}
	if add.stack[len(add.stack)-1].Uint64() != 4 || add.stack[len(add.stack)-2].Uint64() != 3 {
		t.Fatalf("ADD operands: got top=%d below=%d, want 4/3",
			add.stack[len(add.stack)-1].Uint64(), add.stack[len(add.stack)-2].Uint64())
	}

	// pc of the first PUSH1 is 0; the ADD is at pc 4.
	if rec.steps[0].pc != 0 {
		t.Fatalf("first step pc: got %d, want 0", rec.steps[0].pc)
	}
	if add.pc != 4 {
		t.Fatalf("ADD pc: got %d, want 4", add.pc)
	}
	// ADD costs EnergyVeryLow (3); the delta cost must be exact.
	if add.cost != EnergyVeryLow {
		t.Fatalf("ADD cost: got %d, want %d", add.cost, EnergyVeryLow)
	}
}

func TestTracerCaptureStateRecordsRevertOp(t *testing.T) {
	rec := &recorderTracer{}
	evm := newTestEVMWithConfig(t, TVMConfig{Tracer: rec})

	code := []byte{byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(REVERT)}
	contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100000)
	contract.SetCode(tcommon.Address{0x41, 0x02}, code)

	if _, err := evm.interpreter.Run(contract); err != ErrExecutionReverted {
		t.Fatalf("run: got %v, want ErrExecutionReverted", err)
	}
	ops := rec.ops()
	if len(ops) == 0 || ops[len(ops)-1] != REVERT {
		t.Fatalf("trace must end at REVERT, got %v", ops)
	}
}

func TestTracerFrameHooksAroundCall(t *testing.T) {
	rec := &recorderTracer{}
	evm := newTestEVMWithConfig(t, TVMConfig{Tracer: rec})
	parent := tcommon.Address{0x41, 0x21}
	child := tcommon.Address{0x41, 0x22}
	evm.StateDB.CreateAccount(parent, corepb.AccountType_Contract)
	evm.StateDB.CreateAccount(child, corepb.AccountType_Contract)
	evm.StateDB.SetCode(child, []byte{byte(STOP)})

	// Parent CALLs child (zero value), then STOPs.
	code := []byte{
		byte(PUSH1), 0x00, // retSize
		byte(PUSH1), 0x00, // retOffset
		byte(PUSH1), 0x00, // argsSize
		byte(PUSH1), 0x00, // argsOffset
		byte(PUSH1), 0x00, // value
		byte(PUSH20),
	}
	code = append(code, child[1:]...)
	code = append(code,
		byte(PUSH2), 0x27, 0x10, // energy 10000
		byte(CALL),
		byte(STOP),
	)
	evm.StateDB.SetCode(parent, code)

	if _, _, err := evm.Call(tcommon.Address{0x41, 0x01}, parent, nil, 1_000_000, 0); err != nil {
		t.Fatalf("call: %v", err)
	}

	if rec.starts != 1 {
		t.Fatalf("CaptureStart count: got %d, want 1", rec.starts)
	}
	if rec.ends != 1 {
		t.Fatalf("CaptureEnd count: got %d, want 1", rec.ends)
	}
	if len(rec.enters) != 1 || rec.enters[0] != CALL {
		t.Fatalf("CaptureEnter: got %v, want [CALL]", rec.enters)
	}
	if rec.exits != 1 {
		t.Fatalf("CaptureExit count: got %d, want 1", rec.exits)
	}
	// The outermost frame executes at depth 1 (runContract increments before Run).
	if len(rec.steps) == 0 || rec.steps[0].depth != 1 {
		t.Fatalf("top-frame depth: got %v", rec.steps)
	}
}

// TestTracerCaptureFaultDispatchesOnEveryFaultAndSkipsRevertStop verifies EXEC-13.
func TestTracerCaptureFaultDispatchesOnEveryFaultAndSkipsRevertStop(t *testing.T) {
	// Build a stack-overflow program: 1025 x PUSH1 0x01.
	overflowCode := make([]byte, 0, 2050)
	for i := 0; i < 1025; i++ {
		overflowCode = append(overflowCode, byte(PUSH1), 0x01)
	}

	faultCases := []struct {
		name     string
		code     []byte
		energy   uint64
		readOnly bool
		wantOp   OpCode
		wantPC   uint64
		wantErr  error
	}{
		{
			name:    "ErrInvalidOpCode",
			code:    []byte{byte(PUSH1), 0x01, 0xfe},
			energy:  100_000,
			wantOp:  OpCode(0xfe),
			wantPC:  2,
			wantErr: ErrInvalidOpCode,
		},
		{
			name:    "ErrStackUnderflow",
			code:    []byte{byte(PUSH1), 0x01, byte(ADD)},
			energy:  100_000,
			wantOp:  ADD,
			wantPC:  2,
			wantErr: ErrStackUnderflow,
		},
		{
			name:    "ErrStackOverflow",
			code:    overflowCode,
			energy:  1_000_000,
			wantOp:  PUSH1,
			wantPC:  2048,
			wantErr: ErrStackOverflow,
		},
		{
			name:     "ErrWriteProtection",
			code:     []byte{byte(PUSH1), 0x01, byte(PUSH1), 0x00, byte(SSTORE)},
			energy:   100_000,
			readOnly: true,
			wantOp:   SSTORE,
			wantPC:   4,
			wantErr:  ErrWriteProtection,
		},
		{
			name:    "ErrOutOfEnergy_Static",
			code:    []byte{byte(PUSH1), 0x01, byte(PUSH1), 0x02, byte(ADD)},
			energy:  7, // 3 + 3 = 6 left -> 1 < 3 for ADD
			wantOp:  ADD,
			wantPC:  4,
			wantErr: ErrOutOfEnergy,
		},
		{
			name:    "ErrInvalidJump",
			code:    []byte{byte(PUSH1), 0x10, byte(JUMP)},
			energy:  100_000,
			wantOp:  JUMP,
			wantPC:  2,
			wantErr: ErrInvalidJump,
		},
	}

	for _, tc := range faultCases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &recorderTracer{}
			evm := newTestEVMWithConfig(t, TVMConfig{Tracer: rec})
			evm.Depth = 1
			evm.interpreter.readOnly = tc.readOnly

			contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, tc.energy)
			contract.SetCode(tcommon.Address{0x41, 0x02}, tc.code)
			_, err := evm.interpreter.Run(contract)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Run err = %v, want %v", err, tc.wantErr)
			}
			if len(rec.faults) != 1 {
				t.Fatalf("CaptureFault count = %d, want 1 (faults=%+v)", len(rec.faults), rec.faults)
			}
			f := rec.faults[0]
			if f.op != tc.wantOp || f.pc != tc.wantPC || f.depth != 1 || !errors.Is(f.err, tc.wantErr) {
				t.Fatalf("fault mismatch: got %+v, want op=%v pc=%d depth=1 err=%v", f, tc.wantOp, tc.wantPC, tc.wantErr)
			}
		})
	}

	// Normal REVERT and STOP must NOT trigger CaptureFault.
	for _, tc := range []struct {
		name    string
		code    []byte
		wantErr error
	}{
		{"REVERT", []byte{byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(REVERT)}, ErrExecutionReverted},
		{"STOP", []byte{byte(PUSH1), 0x01, byte(POP), byte(STOP)}, nil},
	} {
		t.Run("NoFault_"+tc.name, func(t *testing.T) {
			rec := &recorderTracer{}
			evm := newTestEVMWithConfig(t, TVMConfig{Tracer: rec})
			evm.Depth = 1
			contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100_000)
			contract.SetCode(tcommon.Address{0x41, 0x02}, tc.code)
			_, err := evm.interpreter.Run(contract)
			if err != tc.wantErr {
				t.Fatalf("Run err = %v, want %v", err, tc.wantErr)
			}
			if len(rec.faults) != 0 {
				t.Fatalf("%s must invoke CaptureFault 0 times, got %+v", tc.name, rec.faults)
			}
		})
	}
}

type twoPhaseRecorderTracer struct {
	recorderTracer
}

func (r *twoPhaseRecorderTracer) CaptureStepBegin(pc uint64, op OpCode, energy uint64, scope *ScopeContext, _ []byte, depth int) int {
	var stk []uint256.Int
	if scope != nil && scope.Stack != nil {
		stk = append(stk, scope.Stack.Data()...)
	}
	slot := len(r.steps)
	r.steps = append(r.steps, recordedStep{pc: pc, op: op, gas: energy, depth: depth, stack: stk})
	return slot
}

func (r *twoPhaseRecorderTracer) CaptureStepEnd(slot int, cost uint64, err error) {
	if slot >= 0 && slot < len(r.steps) {
		r.steps[slot].cost = cost
		r.steps[slot].err = err
	}
}

// TestTwoPhaseStepTracerOrdersParentCallBeforeChildOps verifies EXEC-11 at the vm package layer.
func TestTwoPhaseStepTracerOrdersParentCallBeforeChildOps(t *testing.T) {
	rec := &twoPhaseRecorderTracer{}
	evm := newTestEVMWithConfig(t, TVMConfig{Tracer: rec})
	parent := tcommon.Address{0x41, 0x21}
	child := tcommon.Address{0x41, 0x22}
	evm.StateDB.CreateAccount(parent, corepb.AccountType_Contract)
	evm.StateDB.CreateAccount(child, corepb.AccountType_Contract)
	evm.StateDB.SetCode(child, []byte{byte(PUSH1), 0x42, byte(POP), byte(STOP)})

	code := []byte{
		byte(PUSH1), 0x00,
		byte(PUSH1), 0x00,
		byte(PUSH1), 0x00,
		byte(PUSH1), 0x00,
		byte(PUSH1), 0x00,
		byte(PUSH20),
	}
	code = append(code, child[1:]...)
	code = append(code, byte(PUSH2), 0x27, 0x10, byte(CALL), byte(STOP))
	evm.StateDB.SetCode(parent, code)

	if _, _, err := evm.Call(tcommon.Address{0x41, 0x01}, parent, nil, 1_000_000, 0); err != nil {
		t.Fatalf("call: %v", err)
	}

	callIdx, childStartIdx, parentStopIdx := -1, -1, -1
	for i, s := range rec.steps {
		if s.depth == 1 && s.op == CALL {
			callIdx = i
		}
		if s.depth == 2 && childStartIdx == -1 {
			childStartIdx = i
		}
		if s.depth == 1 && s.op == STOP {
			parentStopIdx = i
		}
	}
	if callIdx < 0 || childStartIdx < 0 || parentStopIdx < 0 {
		t.Fatalf("missing expected steps: callIdx=%d childStartIdx=%d parentStopIdx=%d", callIdx, childStartIdx, parentStopIdx)
	}
	if !(callIdx < childStartIdx && childStartIdx < parentStopIdx) {
		t.Fatalf("wrong execution order: callIdx=%d childStartIdx=%d parentStopIdx=%d", callIdx, childStartIdx, parentStopIdx)
	}
	if rec.steps[callIdx].cost == 0 {
		t.Fatalf("parent CALL step cost was not patched by CaptureStepEnd: %+v", rec.steps[callIdx])
	}
}

type filteredCapabilityTracer struct {
	recorderTracer
	needsStep bool
	allowOp   func(OpCode) bool
}

var _ StepTraceCapability = (*filteredCapabilityTracer)(nil)

func (f *filteredCapabilityTracer) NeedsStepTrace() bool { return f.needsStep }
func (f *filteredCapabilityTracer) NeedsOpStep(op OpCode) bool {
	return f.allowOp != nil && f.allowOp(op)
}
func (f *filteredCapabilityTracer) PreStackWords(_ OpCode) int { return 0 }

// TestStepCapabilityTracerReceivesCaptureFaultOnFilteredOps verifies EXEC-05/13:
// even when NeedsStepTrace()==false or NeedsOpStep(faultOp)==false suppresses
// CaptureState, CaptureFault still fires once on every aborting opcode (both
// pre-execute and execute faults) and zero times on normal REVERT/STOP.
func TestStepCapabilityTracerReceivesCaptureFaultOnFilteredOps(t *testing.T) {
	cases := []struct {
		name     string
		code     []byte
		energy   uint64
		readOnly bool
		wantOp   OpCode
		wantErr  error
	}{
		{
			name:    "pre_exec_underflow",
			code:    []byte{byte(PUSH1), 0x01, byte(ADD)},
			energy:  100_000,
			wantOp:  ADD,
			wantErr: ErrStackUnderflow,
		},
		{
			name:     "pre_exec_write_protection",
			code:     []byte{byte(PUSH1), 0x01, byte(PUSH1), 0x00, byte(SSTORE)},
			energy:   100_000,
			readOnly: true,
			wantOp:   SSTORE,
			wantErr:  ErrWriteProtection,
		},
		{
			name:    "pre_exec_static_ooe",
			code:    []byte{byte(PUSH1), 0x01, byte(PUSH1), 0x02, byte(ADD)},
			energy:  7,
			wantOp:  ADD,
			wantErr: ErrOutOfEnergy,
		},
		{
			name:    "pre_exec_invalid_opcode",
			code:    []byte{byte(OpCode(0xfe))},
			energy:  100_000,
			wantOp:  OpCode(0xfe),
			wantErr: ErrInvalidOpCode,
		},
		{
			name:    "exec_invalid_jump",
			code:    []byte{byte(PUSH1), 0x7f, byte(JUMP)},
			energy:  100_000,
			wantOp:  JUMP,
			wantErr: ErrInvalidJump,
		},
	}

	modes := []struct {
		name      string
		needsStep bool
		allowOp   func(OpCode) bool
	}{
		{"NeedsStepTrace_false", false, nil},
		{"NeedsOpStep_filters_fault_op", true, func(op OpCode) bool { return op == PUSH1 }},
	}

	for _, mode := range modes {
		for _, tc := range cases {
			t.Run(mode.name+"/"+tc.name, func(t *testing.T) {
				tr := &filteredCapabilityTracer{needsStep: mode.needsStep, allowOp: mode.allowOp}
				evm := newTestEVMWithConfig(t, TVMConfig{Tracer: tr})
				evm.Depth = 1
				evm.interpreter.readOnly = tc.readOnly

				contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, tc.energy)
				contract.SetCode(tcommon.Address{0x41, 0x02}, tc.code)
				_, err := evm.interpreter.Run(contract)
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("Run err = %v, want %v", err, tc.wantErr)
				}
				if len(tr.faults) != 1 {
					t.Fatalf("CaptureFault count = %d, want 1 (faults=%+v)", len(tr.faults), tr.faults)
				}
				if tr.faults[0].op != tc.wantOp || !errors.Is(tr.faults[0].err, tc.wantErr) {
					t.Fatalf("fault mismatch: got %+v, want op=%v err=%v", tr.faults[0], tc.wantOp, tc.wantErr)
				}
				for _, s := range tr.steps {
					if s.op == tc.wantOp {
						t.Fatalf("filtered fault op %v must not have invoked CaptureState", tc.wantOp)
					}
				}
			})
		}

		// Normal REVERT and STOP must still invoke CaptureFault 0 times.
		for _, normal := range []struct {
			name string
			code []byte
		}{
			{"REVERT", []byte{byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(REVERT)}},
			{"STOP", []byte{byte(PUSH1), 0x01, byte(POP), byte(STOP)}},
		} {
			t.Run(mode.name+"/NoFault_"+normal.name, func(t *testing.T) {
				tr := &filteredCapabilityTracer{needsStep: mode.needsStep, allowOp: mode.allowOp}
				evm := newTestEVMWithConfig(t, TVMConfig{Tracer: tr})
				evm.Depth = 1
				contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100_000)
				contract.SetCode(tcommon.Address{0x41, 0x02}, normal.code)
				_, _ = evm.interpreter.Run(contract)
				if len(tr.faults) != 0 {
					t.Fatalf("%s must invoke CaptureFault 0 times, got %+v", normal.name, tr.faults)
				}
			})
		}
	}
}

type retainingPreFaultTracer struct {
	retainedStateStack *Stack
	retainedFaultStack *Stack
}

func (r *retainingPreFaultTracer) CaptureStart(tcommon.Address, tcommon.Address, bool, []byte, uint64, int64) {
}
func (r *retainingPreFaultTracer) CaptureEnd([]byte, uint64, error) {}
func (r *retainingPreFaultTracer) CaptureEnter(OpCode, tcommon.Address, tcommon.Address, []byte, uint64, int64) {
}
func (r *retainingPreFaultTracer) CaptureExit([]byte, uint64, error) {}
func (r *retainingPreFaultTracer) CaptureState(_ uint64, _ OpCode, _, _ uint64, scope *ScopeContext, _ []byte, _ int, err error) {
	if err != nil && scope != nil {
		r.retainedStateStack = scope.Stack
	}
}
func (r *retainingPreFaultTracer) CaptureFault(_ uint64, _ OpCode, _, _ uint64, scope *ScopeContext, _ int, _ error) {
	if scope != nil {
		r.retainedFaultStack = scope.Stack
	}
}

// TestNonCapabilityTracerRetainsPreFaultStackAfterRun verifies EXEC-05/13:
// non-capability tracers (which do not implement StepTraceCapability) receive
// an independent cloned *Stack on pre-execute faults, so retained *Stack
// pointers survive defer releaseExecutionStack(stack) and subsequent stack
// pool reuse after Run returns.
func TestNonCapabilityTracerRetainsPreFaultStackAfterRun(t *testing.T) {
	cases := []struct {
		name     string
		code     []byte
		energy   uint64
		readOnly bool
		wantTop  []uint64 // bottom-to-top stack words expected at fault
	}{
		{
			name:     "ErrWriteProtection",
			code:     []byte{byte(PUSH1), 0xaa, byte(PUSH1), 0xbb, byte(SSTORE)},
			energy:   100_000,
			readOnly: true,
			wantTop:  []uint64{0xaa, 0xbb},
		},
		{
			name:    "StaticOutOfEnergy",
			code:    []byte{byte(PUSH1), 0x11, byte(PUSH1), 0x22, byte(ADD)},
			energy:  7,
			wantTop: []uint64{0x11, 0x22},
		},
		{
			name:    "ErrStackUnderflow_partial_stack",
			code:    []byte{byte(PUSH1), 0x55, byte(ADD)},
			energy:  100_000,
			wantTop: []uint64{0x55},
		},
		{
			name:    "ErrInvalidOpCode",
			code:    []byte{byte(PUSH1), 0x77, byte(OpCode(0xfe))},
			energy:  100_000,
			wantTop: []uint64{0x77},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr := &retainingPreFaultTracer{}
			evm := newTestEVMWithConfig(t, TVMConfig{Tracer: tr})
			evm.Depth = 1
			evm.interpreter.readOnly = tc.readOnly

			c1 := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, tc.energy)
			c1.SetCode(tcommon.Address{0x41, 0x02}, tc.code)
			_, err := evm.interpreter.Run(c1)
			if err == nil {
				t.Fatal("expected pre-execute fault error")
			}

			// Run a second frame that reuses the pooled execution stack and overwrites slots.
			evm.interpreter.readOnly = false
			c2 := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x03}, 0, 100_000)
			c2.SetCode(tcommon.Address{0x41, 0x03}, []byte{byte(PUSH1), 0xff, byte(PUSH1), 0xee, byte(ADD), byte(POP), byte(STOP)})
			if _, err := evm.interpreter.Run(c2); err != nil {
				t.Fatalf("second Run failed: %v", err)
			}

			for label, stk := range map[string]*Stack{
				"CaptureState": tr.retainedStateStack,
				"CaptureFault": tr.retainedFaultStack,
			} {
				if stk == nil {
					t.Fatalf("%s did not receive a Stack", label)
				}
				data := stk.Data()
				if len(data) != len(tc.wantTop) {
					t.Fatalf("%s retained stack len=%d, want %d (pooled stack was wiped!)", label, len(data), len(tc.wantTop))
				}
				for i, want := range tc.wantTop {
					if data[i].Uint64() != want {
						t.Fatalf("%s retained stack[%d]=%#x, want %#x", label, i, data[i].Uint64(), want)
					}
				}
			}
		})
	}
}

// TestCPUTimeoutDispatchesCaptureFaultAcrossTracerTypes verifies EXEC-05/13:
// when checkDeadline aborts after opcode fetch and static energy charge,
// tracePreExecuteFault dispatches CaptureFault (and CaptureState when wanted)
// across ordinary, filtered StepTraceCapability, and TwoPhaseStepTracer tracers.
func TestCPUTimeoutDispatchesCaptureFaultAcrossTracerTypes(t *testing.T) {
	pastDeadline := time.Now().Add(-time.Second)
	code := []byte{byte(PUSH1), 0x42, byte(STOP)}

	t.Run("ordinary_tracer", func(t *testing.T) {
		rec := &recorderTracer{}
		evm := newTestEVMWithConfig(t, TVMConfig{Tracer: rec, Deadline: pastDeadline})
		evm.Depth = 1
		contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100_000)
		contract.SetCode(tcommon.Address{0x41, 0x02}, code)
		_, err := evm.interpreter.Run(contract)
		if !errors.Is(err, ErrAlreadyTimeOut) {
			t.Fatalf("Run err = %v, want ErrAlreadyTimeOut", err)
		}
		if len(rec.steps) != 1 || len(rec.faults) != 1 {
			t.Fatalf("expected 1 step + 1 fault, got steps=%d faults=%d", len(rec.steps), len(rec.faults))
		}
		f := rec.faults[0]
		if f.op != PUSH1 || f.pc != 0 || f.cost != EnergyVeryLow || !errors.Is(f.err, ErrAlreadyTimeOut) {
			t.Fatalf("fault mismatch: got %+v, want op=PUSH1 pc=0 cost=%d err=ErrAlreadyTimeOut", f, EnergyVeryLow)
		}
	})

	t.Run("filtered_StepTraceCapability_NeedsStepTrace_false", func(t *testing.T) {
		tr := &filteredCapabilityTracer{needsStep: false}
		evm := newTestEVMWithConfig(t, TVMConfig{Tracer: tr, Deadline: pastDeadline})
		evm.Depth = 1
		contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100_000)
		contract.SetCode(tcommon.Address{0x41, 0x02}, code)
		_, err := evm.interpreter.Run(contract)
		if !errors.Is(err, ErrAlreadyTimeOut) {
			t.Fatalf("Run err = %v, want ErrAlreadyTimeOut", err)
		}
		if len(tr.steps) != 0 {
			t.Fatalf("filtered tracer must record 0 steps, got %d", len(tr.steps))
		}
		if len(tr.faults) != 1 || tr.faults[0].op != PUSH1 || !errors.Is(tr.faults[0].err, ErrAlreadyTimeOut) {
			t.Fatalf("filtered tracer fault mismatch: got %+v", tr.faults)
		}
	})

	t.Run("two_phase_tracer", func(t *testing.T) {
		tr := &twoPhaseRecorderTracer{}
		evm := newTestEVMWithConfig(t, TVMConfig{Tracer: tr, Deadline: pastDeadline})
		evm.Depth = 1
		contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100_000)
		contract.SetCode(tcommon.Address{0x41, 0x02}, code)
		_, err := evm.interpreter.Run(contract)
		if !errors.Is(err, ErrAlreadyTimeOut) {
			t.Fatalf("Run err = %v, want ErrAlreadyTimeOut", err)
		}
		if len(tr.steps) != 1 || len(tr.faults) != 1 {
			t.Fatalf("two-phase tracer expected 1 step + 1 fault, got steps=%d faults=%d", len(tr.steps), len(tr.faults))
		}
		if tr.faults[0].op != PUSH1 || tr.faults[0].cost != EnergyVeryLow || !errors.Is(tr.faults[0].err, ErrAlreadyTimeOut) {
			t.Fatalf("two-phase fault mismatch: got %+v", tr.faults[0])
		}
	})

	t.Run("empty_bytecode_implicit_STOP_ordinary_and_filtered", func(t *testing.T) {
		rec := &recorderTracer{}
		evm := newTestEVMWithConfig(t, TVMConfig{Tracer: rec, Deadline: pastDeadline})
		evm.Depth = 1
		contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100_000)
		contract.SetCode(tcommon.Address{0x41, 0x02}, nil)
		_, err := evm.interpreter.Run(contract)
		if !errors.Is(err, ErrAlreadyTimeOut) {
			t.Fatalf("empty-code Run err = %v, want ErrAlreadyTimeOut", err)
		}
		if len(rec.steps) != 1 || len(rec.faults) != 1 {
			t.Fatalf("empty-code ordinary tracer expected 1 step + 1 fault, got steps=%d faults=%d", len(rec.steps), len(rec.faults))
		}
		if rec.faults[0].op != STOP || rec.faults[0].pc != 0 || rec.faults[0].cost != 0 || !errors.Is(rec.faults[0].err, ErrAlreadyTimeOut) {
			t.Fatalf("empty-code ordinary fault mismatch: got %+v", rec.faults[0])
		}

		// Filtered StepTraceCapability tracer (NeedsStepTrace=false) still receives CaptureFault.
		tr := &filteredCapabilityTracer{needsStep: false}
		evm2 := newTestEVMWithConfig(t, TVMConfig{Tracer: tr, Deadline: pastDeadline})
		evm2.Depth = 1
		c2 := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100_000)
		c2.SetCode(tcommon.Address{0x41, 0x02}, nil)
		_, err = evm2.interpreter.Run(c2)
		if !errors.Is(err, ErrAlreadyTimeOut) {
			t.Fatalf("empty-code filtered Run err = %v, want ErrAlreadyTimeOut", err)
		}
		if len(tr.steps) != 0 || len(tr.faults) != 1 || tr.faults[0].op != STOP || !errors.Is(tr.faults[0].err, ErrAlreadyTimeOut) {
			t.Fatalf("empty-code filtered tracer mismatch: steps=%d faults=%+v", len(tr.steps), tr.faults)
		}

		// ErrTraceTimeout retains its separate cancellation semantics (no CaptureFault).
		recCancel := &recorderTracer{}
		evm3 := newTestEVMWithConfig(t, TVMConfig{Tracer: recCancel, TraceDeadline: pastDeadline})
		evm3.Depth = 1
		c3 := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100_000)
		c3.SetCode(tcommon.Address{0x41, 0x02}, nil)
		_, err = evm3.interpreter.Run(c3)
		if !errors.Is(err, ErrTraceTimeout) {
			t.Fatalf("empty-code TraceDeadline err = %v, want ErrTraceTimeout", err)
		}
		if len(recCancel.faults) != 0 {
			t.Fatalf("ErrTraceTimeout must not dispatch CaptureFault, got %+v", recCancel.faults)
		}
	})
}

type nestedTimeoutHookTracer struct {
	Tracer
	onEnter func()
}

func (h *nestedTimeoutHookTracer) CaptureEnter(typ OpCode, from, to tcommon.Address, input []byte, energy uint64, value int64) {
	if h.onEnter != nil {
		h.onEnter()
	}
	h.Tracer.CaptureEnter(typ, from, to, input, energy, value)
}

type nestedTimeoutCapHookTracer struct {
	*filteredCapabilityTracer
	onEnter func()
}

func (h *nestedTimeoutCapHookTracer) CaptureEnter(typ OpCode, from, to tcommon.Address, input []byte, energy uint64, value int64) {
	if h.onEnter != nil {
		h.onEnter()
	}
	h.filteredCapabilityTracer.CaptureEnter(typ, from, to, input, energy, value)
}

type nestedTimeoutTwoPhaseTracer struct {
	twoPhaseRecorderTracer
	begins  int
	ends    int
	onEnter func()
}

func (n *nestedTimeoutTwoPhaseTracer) CaptureEnter(typ OpCode, from, to tcommon.Address, input []byte, energy uint64, value int64) {
	if n.onEnter != nil {
		n.onEnter()
	}
	n.twoPhaseRecorderTracer.CaptureEnter(typ, from, to, input, energy, value)
}

func (n *nestedTimeoutTwoPhaseTracer) CaptureStepBegin(pc uint64, op OpCode, energy uint64, scope *ScopeContext, rData []byte, depth int) int {
	n.begins++
	return n.twoPhaseRecorderTracer.CaptureStepBegin(pc, op, energy, scope, rData, depth)
}

func (n *nestedTimeoutTwoPhaseTracer) CaptureStepEnd(slot int, cost uint64, err error) {
	n.ends++
	n.twoPhaseRecorderTracer.CaptureStepEnd(slot, cost, err)
}

// TestNestedTraceTimeoutSuppressesCaptureFaultAcrossTracers verifies EXEC-05/13:
// when a child frame cancels with ErrTraceTimeout, parent CALL frames suppress
// CaptureFault across ordinary, filtered capability, and two-phase tracers
// (while still balancing CaptureStepEnd on two-phase tracers).
func TestNestedTraceTimeoutSuppressesCaptureFaultAcrossTracers(t *testing.T) {
	parent := tcommon.Address{0x41, 0x31}
	child := tcommon.Address{0x41, 0x32}
	childCode := []byte{byte(PUSH1), 0x01, byte(POP), byte(STOP)}
	var parentCode []byte
	parentCode = append(parentCode,
		byte(PUSH1), 0x00, byte(PUSH1), 0x00,
		byte(PUSH1), 0x00, byte(PUSH1), 0x00,
		byte(PUSH1), 0x00, byte(PUSH20),
	)
	parentCode = append(parentCode, child[1:]...)
	parentCode = append(parentCode, byte(PUSH3), 0x01, 0x86, 0xa0, byte(CALL), byte(STOP))

	runNestedTimeout := func(buildTracer func(expireChild func()) Tracer) error {
		var evm *TVM
		expireChild := func() {
			// Expire TraceDeadline right as child frame enters so child's Run
			// immediately cancels with ErrTraceTimeout at step 0, deterministically
			// propagating ErrTraceTimeout back through parent's CALL opcode.
			evm.interpreter.tvmConfig.TraceDeadline = time.Now().Add(-time.Second)
		}
		evm = newTestEVMWithConfig(t, TVMConfig{
			Tracer:        buildTracer(expireChild),
			TraceDeadline: time.Now().Add(time.Hour),
		})
		evm.StateDB.CreateAccount(parent, corepb.AccountType_Contract)
		evm.StateDB.CreateAccount(child, corepb.AccountType_Contract)
		evm.StateDB.SetCode(parent, parentCode)
		evm.StateDB.SetCode(child, childCode)
		_, _, err := evm.Call(tcommon.Address{0x41, 0x01}, parent, nil, 10_000_000, 0)
		return err
	}

	t.Run("ordinary_tracer", func(t *testing.T) {
		rec := &recorderTracer{}
		err := runNestedTimeout(func(expireChild func()) Tracer {
			return &nestedTimeoutHookTracer{Tracer: rec, onEnter: expireChild}
		})
		if !errors.Is(err, ErrTraceTimeout) {
			t.Fatalf("expected ErrTraceTimeout, got %v", err)
		}
		if len(rec.faults) != 0 {
			t.Fatalf("nested ErrTraceTimeout must dispatch 0 CaptureFaults, got %+v", rec.faults)
		}
	})

	t.Run("filtered_capability_tracer", func(t *testing.T) {
		tr := &filteredCapabilityTracer{needsStep: false}
		err := runNestedTimeout(func(expireChild func()) Tracer {
			return &nestedTimeoutCapHookTracer{filteredCapabilityTracer: tr, onEnter: expireChild}
		})
		if !errors.Is(err, ErrTraceTimeout) {
			t.Fatalf("expected ErrTraceTimeout, got %v", err)
		}
		if len(tr.faults) != 0 {
			t.Fatalf("filtered tracer nested ErrTraceTimeout must dispatch 0 CaptureFaults, got %+v", tr.faults)
		}
	})

	t.Run("two_phase_tracer_balanced_begin_end_no_fault", func(t *testing.T) {
		tr := &nestedTimeoutTwoPhaseTracer{}
		err := runNestedTimeout(func(expireChild func()) Tracer {
			tr.onEnter = expireChild
			return tr
		})
		if !errors.Is(err, ErrTraceTimeout) {
			t.Fatalf("expected ErrTraceTimeout, got %v", err)
		}
		if len(tr.faults) != 0 {
			t.Fatalf("two-phase tracer nested ErrTraceTimeout must dispatch 0 CaptureFaults, got %+v", tr.faults)
		}
		if tr.begins != 1 || tr.ends != 1 {
			t.Fatalf("two-phase CaptureStepBegin/End unbalanced: begins=%d ends=%d", tr.begins, tr.ends)
		}
		// Verify parent CALL step received ErrTraceTimeout via CaptureStepEnd.
		sawCallTimeout := false
		for _, s := range tr.steps {
			if s.op == CALL && errors.Is(s.err, ErrTraceTimeout) {
				sawCallTimeout = true
			}
		}
		if !sawCallTimeout {
			t.Fatalf("parent CALL step was not patched with ErrTraceTimeout: %+v", tr.steps)
		}
	})
}

type topKStackCapTracer struct {
	recorderTracer
	targetOp     OpCode
	k            int
	stateStack   *Stack
	stateWords   []uint64
	faultWords   []uint64
	sawStateStep bool
}

var _ StepTraceCapability = (*topKStackCapTracer)(nil)

func (t *topKStackCapTracer) NeedsStepTrace() bool       { return true }
func (t *topKStackCapTracer) NeedsOpStep(op OpCode) bool { return op == t.targetOp }
func (t *topKStackCapTracer) PreStackWords(op OpCode) int {
	if op == t.targetOp {
		return t.k
	}
	return 0
}
func (t *topKStackCapTracer) CaptureState(_ uint64, op OpCode, _, _ uint64, scope *ScopeContext, _ []byte, _ int, _ error) {
	if op == t.targetOp {
		t.sawStateStep = true
		if scope != nil {
			t.stateStack = scope.Stack
			if scope.Stack != nil {
				data := scope.Stack.Data()
				t.stateWords = make([]uint64, len(data))
				for i := range data {
					t.stateWords[i] = data[i].Uint64()
				}
			}
		}
	}
}
func (t *topKStackCapTracer) CaptureFault(pc uint64, op OpCode, energy, cost uint64, scope *ScopeContext, depth int, err error) {
	t.recorderTracer.CaptureFault(pc, op, energy, cost, scope, depth, err)
	if op == t.targetOp && scope != nil && scope.Stack != nil {
		data := scope.Stack.Data()
		t.faultWords = make([]uint64, len(data))
		for i := range data {
			t.faultWords[i] = data[i].Uint64()
		}
	}
}

// TestStepTraceCapabilityPreStackWordsGreaterThanSmallBuf verifies EXEC-05:
// when PreStackWords(op) = k > len(smallStackBuf) (e.g. k=9 on a 20-word stack),
// only the top k words are copied on both normal execution AND pre-execute
// fault CaptureState (while CaptureFault still observes the full stack), and
// PreStackWords(op) == 0 passes nil Stack to CaptureState on pre-execute fault.
func TestStepTraceCapabilityPreStackWordsGreaterThanSmallBuf(t *testing.T) {
	push20 := make([]byte, 0, 41)
	for i := byte(1); i <= 20; i++ {
		push20 = append(push20, byte(PUSH1), i)
	}

	t.Run("normal_op_k9", func(t *testing.T) {
		code := append(append([]byte(nil), push20...), byte(STOP))
		tr := &topKStackCapTracer{targetOp: STOP, k: 9}
		evm := newTestEVMWithConfig(t, TVMConfig{Tracer: tr})
		evm.Depth = 1
		contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100_000)
		contract.SetCode(tcommon.Address{0x41, 0x02}, code)
		if _, err := evm.interpreter.Run(contract); err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if !tr.sawStateStep || len(tr.stateWords) != 9 {
			t.Fatalf("PreStackWords(9) on 20-word stack delivered %d words, want 9 (%v)", len(tr.stateWords), tr.stateWords)
		}
		for i := 0; i < 9; i++ {
			want := uint64(12 + i) // top 9 of 1..20 -> [12..20]
			if tr.stateWords[i] != want {
				t.Fatalf("stateWords[%d] = %d, want %d (all=%v)", i, tr.stateWords[i], want, tr.stateWords)
			}
		}
	})

	t.Run("pre_exec_invalid_opcode_k9", func(t *testing.T) {
		code := append(append([]byte(nil), push20...), byte(OpCode(0xfe)))
		tr := &topKStackCapTracer{targetOp: OpCode(0xfe), k: 9}
		evm := newTestEVMWithConfig(t, TVMConfig{Tracer: tr})
		evm.Depth = 1
		contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100_000)
		contract.SetCode(tcommon.Address{0x41, 0x02}, code)
		if _, err := evm.interpreter.Run(contract); !errors.Is(err, ErrInvalidOpCode) {
			t.Fatalf("expected ErrInvalidOpCode, got %v", err)
		}
		if !tr.sawStateStep || len(tr.stateWords) != 9 {
			t.Fatalf("pre-exec fault PreStackWords(9) delivered %d words, want 9 (%v)", len(tr.stateWords), tr.stateWords)
		}
		for i := 0; i < 9; i++ {
			want := uint64(12 + i)
			if tr.stateWords[i] != want {
				t.Fatalf("pre-exec stateWords[%d] = %d, want %d (all=%v)", i, tr.stateWords[i], want, tr.stateWords)
			}
		}
		if len(tr.faultWords) != 20 {
			t.Fatalf("CaptureFault expected full 20-word stack, got %d", len(tr.faultWords))
		}
	})

	t.Run("pre_exec_invalid_opcode_k0", func(t *testing.T) {
		code := append(append([]byte(nil), push20...), byte(OpCode(0xfe)))
		tr := &topKStackCapTracer{targetOp: OpCode(0xfe), k: 0}
		evm := newTestEVMWithConfig(t, TVMConfig{Tracer: tr})
		evm.Depth = 1
		contract := NewContract(tcommon.Address{0x41, 0x01}, tcommon.Address{0x41, 0x02}, 0, 100_000)
		contract.SetCode(tcommon.Address{0x41, 0x02}, code)
		if _, err := evm.interpreter.Run(contract); !errors.Is(err, ErrInvalidOpCode) {
			t.Fatalf("expected ErrInvalidOpCode, got %v", err)
		}
		if !tr.sawStateStep || tr.stateStack != nil {
			t.Fatalf("pre-exec fault PreStackWords(0) expected nil Stack on CaptureState, got saw=%v stack=%v", tr.sawStateStep, tr.stateStack)
		}
		if len(tr.faultWords) != 20 {
			t.Fatalf("CaptureFault expected full 20-word stack, got %d", len(tr.faultWords))
		}
	})
}
