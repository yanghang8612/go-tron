package vm

import (
	"errors"

	"github.com/holiman/uint256"
	tcommon "github.com/tronprotocol/go-tron/common"
)

// ScopeContext exposes the live execution scope to a Tracer's CaptureState
// hook: the operand stack (a pre-execute snapshot), the frame memory, and the
// current call frame. It mirrors go-ethereum's vm.ScopeContext. A storage
// reader is attached so a struct logger can record SLOAD/SSTORE values without
// coupling the tracers package to core/state.
type ScopeContext struct {
	Memory   *Memory
	Stack    *Stack
	Contract *Contract

	// CaptureState runs after execution. Preserve the original receiver's
	// existence and the settled SELFDESTRUCT transfer for native tracers.
	FreezeReceiverMissing bool
	SelfDestruct          *SelfDestructTrace

	tvm     *TVM
	storage func(tcommon.Hash) tcommon.Hash
}

// SelfDestructTrace describes the resolved beneficiary and the liquid TRX
// credited during settlement. A rejected or EIP-6780 self-call has no action.
type SelfDestructTrace struct {
	Beneficiary tcommon.Address
	Balance     int64
	Skipped     bool
}

// StorageAt returns the current value of the executing contract's storage slot,
// or the zero hash when no storage reader is wired (e.g. a synthetic scope in a
// unit test).
func (s *ScopeContext) StorageAt(key tcommon.Hash) tcommon.Hash {
	if s == nil {
		return tcommon.Hash{}
	}
	if s.storage != nil {
		return s.storage(key)
	}
	if s.tvm == nil || s.tvm.StateDB == nil || s.Contract == nil {
		return tcommon.Hash{}
	}
	return tvmTraceStateReader{tvm: s.tvm}.GetStorageAt(s.Contract.Address, key)
}

// Tracer mirrors go-ethereum's vm.EVMLogger (the EIP-3155 hook set), adapted to
// TVM semantics: every "energy"/"cost" parameter carries ENERGY (TRON's cost
// unit), which the trace consumers treat as the gas/cost field. A nil Tracer
// disables tracing at zero per-opcode overhead (one nil check per opcode).
//
//   - CaptureStart / CaptureEnd bracket the OUTERMOST call frame.
//   - CaptureEnter / CaptureExit bracket every nested CALL/CREATE frame; typ is
//     the entry opcode (CALL, DELEGATECALL, CREATE, CREATE2, …).
//   - CaptureState fires once per executed opcode with the PRE-execute operand
//     stack and the EXACT energy charged for that opcode (cost). err is set on
//     the opcode that aborts the frame.
//   - CaptureFault fires when an opcode aborts the frame; struct loggers treat
//     it as a no-op and rely on the error carried by the matching CaptureState.
type Tracer interface {
	CaptureStart(from, to tcommon.Address, create bool, input []byte, energy uint64, value int64)
	CaptureEnd(output []byte, energyUsed uint64, err error)
	CaptureEnter(typ OpCode, from, to tcommon.Address, input []byte, energy uint64, value int64)
	CaptureExit(output []byte, energyUsed uint64, err error)
	CaptureState(pc uint64, op OpCode, energy, cost uint64, scope *ScopeContext, rData []byte, depth int, err error)
	CaptureFault(pc uint64, op OpCode, energy, cost uint64, scope *ScopeContext, depth int, err error)
}

// TokenCallTracer optionally receives the TRC-10 arguments immediately
// after CaptureStart or CaptureEnter. A pre-MultiSign zero ID denotes TRX.
type TokenCallTracer interface {
	CaptureCallToken(tokenID, tokenValue int64)
}

// LogTracer is an optional extension interface for tracers that want to
// observe LOG0..LOG4 events as they are emitted in the active call frame
// (for example, callTracer configured with withLog=true).
type LogTracer interface {
	CaptureLog(addr tcommon.Address, topics []tcommon.Hash, data []byte)
}

// TraceStateReader exposes read-only pre/post state queries to tracers such as
// prestateTracer without coupling vm/tracers directly to core/state.
type TraceStateReader interface {
	GetBalance(addr tcommon.Address) int64
	GetCode(addr tcommon.Address) []byte
	GetStorageAt(addr tcommon.Address, key tcommon.Hash) tcommon.Hash
	AccountExists(addr tcommon.Address) bool
}

// StateAwareTracer is an optional extension interface invoked once at outer
// frame entry so tracers like prestateTracer can capture pre- and post-state.
type StateAwareTracer interface {
	SetStateReader(reader TraceStateReader)
}

// PreSStoreTracer is an optional extension interface invoked right before an
// SSTORE mutates storage so prestateTracer captures exact pre-write slot values
// even when no preceding SLOAD occurred.
type PreSStoreTracer interface {
	CapturePreSStore(addr tcommon.Address, slot, prevVal tcommon.Hash)
}

// PreSelfDestructTracer is an optional extension interface invoked right before
// SELFDESTRUCT transfers balance so prestateTracer captures exact pre-transfer
// balances for the self-destructing contract and its beneficiary.
type PreSelfDestructTracer interface {
	CapturePreSelfDestruct(contractAddr, beneficiary tcommon.Address)
}

// PrecompileTracer is an optional extension interface invoked when the current
// open call frame dispatches to a precompiled contract. Tracers such as
// flatCallTracer use it to accurately honor includePrecompiles under the active
// fork configuration without hardcoding precompile address ranges.
type PrecompileTracer interface {
	MarkPrecompileFrame()
}

// TraceAllStackWords instructs the interpreter to copy the entire operand stack
// into the pre-execute snapshot passed to CaptureState.
const TraceAllStackWords = -1

// StepTraceCapability is an optional extension interface allowing built-in or
// performance-sensitive tracers to skip per-opcode CaptureState/pre-stack work
// when they only observe frame hooks or a subset of opcodes.
//
// Tracers implementing StepTraceCapability guarantee they do not retain the
// *ScopeContext or *Stack pointers after CaptureState/CaptureFault/CaptureStepBegin
// returns, enabling frame-local scratch reuse without per-opcode heap allocations.
// Tracers that do not implement this interface keep full per-opcode tracing with
// freshly allocated ScopeContext and Stack snapshots.
type StepTraceCapability interface {
	// NeedsStepTrace reports whether the tracer observes any per-opcode steps.
	NeedsStepTrace() bool
	// NeedsOpStep reports whether CaptureState must be invoked for op.
	NeedsOpStep(op OpCode) bool
	// PreStackWords returns how many top-of-stack words CaptureState needs for
	// op: 0 skips stack cloning, k > 0 copies at most the top k words, and
	// TraceAllStackWords (-1) copies the full stack.
	PreStackWords(op OpCode) int
}

// TwoPhaseStepTracer is an optional extension interface for step loggers (such
// as StructLogger) that record opcodes in strict execution order across nested
// CALL/CREATE frames. For nested-frame opcodes, the interpreter calls
// CaptureStepBegin before entering the child frame and CaptureStepEnd once the
// opcode returns with its final energy cost and error.
type TwoPhaseStepTracer interface {
	CaptureStepBegin(pc uint64, op OpCode, energy uint64, scope *ScopeContext, rData []byte, depth int) int
	CaptureStepEnd(slot int, cost uint64, err error)
}

func isNestedFrameOpcode(op OpCode) bool {
	switch op {
	case CALL, CALLCODE, DELEGATECALL, STATICCALL, CALLTOKEN, CREATE, CREATE2:
		return true
	default:
		return false
	}
}

type tvmTraceStateReader struct {
	tvm *TVM
}

func (r tvmTraceStateReader) GetBalance(addr tcommon.Address) int64 {
	if r.tvm == nil || r.tvm.StateDB == nil {
		return 0
	}
	return r.tvm.StateDB.GetBalance(addr)
}

func (r tvmTraceStateReader) GetCode(addr tcommon.Address) []byte {
	if r.tvm == nil || r.tvm.StateDB == nil {
		return nil
	}
	return r.tvm.StateDB.GetCode(addr)
}

func (r tvmTraceStateReader) GetStorageAt(addr tcommon.Address, key tcommon.Hash) tcommon.Hash {
	if r.tvm == nil || r.tvm.StateDB == nil {
		return tcommon.Hash{}
	}
	if r.tvm.storage != nil || r.tvm.cfg.StorageAliasCheck || r.tvm.cfg.OptimizeStorage {
		// readStorage honors V0 ownership. Undo its lazy migration, cache
		// inserts and ownership claims before execution resumes.
		tvm := r.tvm
		snap := tvm.StateDB.Snapshot()
		defer tvm.StateDB.RevertToSnapshot(snap)
		if tvm.storage == nil {
			defer func() { tvm.storage = nil }()
		}
		if legacy := tvm.legacyStorage; legacy != nil {
			// Legacy frames have their own journal. Force a private child
			// even on forks which normally share a parent's storage cache.
			share, last := tvm.cfg.ShareLegacyStorage, legacy.lastCache
			tvm.cfg.ShareLegacyStorage = false
			mark := tvm.pushLegacyStorageFrame()
			defer func() {
				legacy.rollbackTo(mark.journalMark, mark.touchedMark)
				legacy.depth--
				legacy.lastCache = last
				tvm.cfg.ShareLegacyStorage = share
			}()
		}
		value, _, _ := tvm.readStorage(addr, key)
		return value
	}
	if val, exists := r.tvm.lookupLegacyStorage(addr, key); exists {
		return val
	}
	return r.tvm.StateDB.GetState(addr, key)
}

func (r tvmTraceStateReader) AccountExists(addr tcommon.Address) bool {
	if r.tvm == nil || r.tvm.StateDB == nil {
		return false
	}
	return r.tvm.StateDB.AccountExists(addr) && !r.tvm.StateDB.HasSelfDestructed(addr)
}

// depth returns the current 1-based call depth while a frame executes, mirroring
// the value the interpreter reports to CaptureState. Zero when no TVM is set.
func (in *Interpreter) traceDepth() int {
	if in.tvm == nil {
		return 0
	}
	return in.tvm.Depth
}

// newScope builds a ScopeContext for the tracer. The storage reader resolves
// the executing contract's slots through the live StateDB so a struct logger
// can record SLOAD/SSTORE values; it is only ever invoked on the trace path.
func (in *Interpreter) newScope(mem *Memory, stack *Stack, contract *Contract) *ScopeContext {
	return &ScopeContext{
		Memory:   mem,
		Stack:    stack,
		Contract: contract,
		tvm:      in.tvm,
	}
}

// traceState dispatches a pre-execution fault to an unfiltered tracer.
func (in *Interpreter) traceState(tracer Tracer, pc uint64, op OpCode, gas, cost uint64, mem *Memory, stack *Stack, contract *Contract, err error) {
	scope := in.newScope(mem, stack, contract)
	depth := in.traceDepth()
	tracer.CaptureState(pc, op, gas, cost, scope, in.returnData, depth, err)
	if err != nil && !errors.Is(err, ErrTraceTimeout) {
		tracer.CaptureFault(pc, op, gas, cost, scope, depth, err)
	}
}

// tracePreExecuteFault dispatches pre-execute fault hooks (invalid opcode,
// stack underflow/overflow, write protection, static out-of-energy, CPU timeout).
//
// CaptureFault always fires whenever tracer != nil (except on RPC-side
// ErrTraceTimeout cancellation) regardless of NeedsStepTrace/NeedsOpStep, while
// CaptureState honors the step capability filter. For non-capability tracers
// (capTracer == nil), stack is cloned so retained *Stack pointers survive
// defer releaseExecutionStack(stack) after Run returns; capability tracers
// reuse the frame-local scratchScope.
func (in *Interpreter) tracePreExecuteFault(
	tracer Tracer,
	capTracer StepTraceCapability,
	needsStep bool,
	scratchScope *ScopeContext,
	pc uint64,
	op OpCode,
	gas, cost uint64,
	mem *Memory,
	stack *Stack,
	contract *Contract,
	err error,
) {
	if tracer == nil {
		return
	}
	if capTracer != nil {
		depth := in.traceDepth()
		if needsStep && capTracer.NeedsOpStep(op) {
			var stateStack *Stack
			var view Stack
			preWords := capTracer.PreStackWords(op)
			switch {
			case preWords == 0:
				stateStack = nil
			case preWords > 0 && len(stack.data) > preWords:
				view.data = stack.data[len(stack.data)-preWords:]
				stateStack = &view
			default:
				stateStack = stack
			}
			*scratchScope = ScopeContext{Memory: mem, Stack: stateStack, Contract: contract, tvm: in.tvm}
			tracer.CaptureState(pc, op, gas, cost, scratchScope, in.returnData, depth, err)
		}
		if !errors.Is(err, ErrTraceTimeout) {
			*scratchScope = ScopeContext{Memory: mem, Stack: stack, Contract: contract, tvm: in.tvm}
			tracer.CaptureFault(pc, op, gas, cost, scratchScope, depth, err)
		}
		return
	}
	preStack := &Stack{data: append([]uint256.Int(nil), stack.data...)}
	in.traceState(tracer, pc, op, gas, cost, mem, preStack, contract, err)
}

// captureFrameStart dispatches the outer-frame CaptureStart vs the nested-frame
// CaptureEnter based on the parent call depth (tvm.Depth is the parent's depth
// at frame entry, before runContract increments it). create marks CREATE/CREATE2
// frames; typ is the entry opcode for CaptureEnter.
func (tvm *TVM) captureFrameStart(tracer Tracer, typ OpCode, from, to tcommon.Address, create bool, input []byte, energy uint64, value int64) {
	if tvm.Depth == 0 {
		if sat, ok := tracer.(StateAwareTracer); ok {
			sat.SetStateReader(tvmTraceStateReader{tvm: tvm})
		}
		tracer.CaptureStart(from, to, create, input, energy, value)
		return
	}
	tracer.CaptureEnter(typ, from, to, input, energy, value)
}

// captureFrameEnd is the symmetric exit hook. It runs from a deferred closure
// after runContract has restored tvm.Depth to the parent's value, so the
// Start/End vs Enter/Exit choice matches captureFrameStart.
func (tvm *TVM) captureFrameEnd(tracer Tracer, output []byte, energyUsed uint64, err error) {
	if tvm.Depth == 0 {
		tracer.CaptureEnd(output, energyUsed, err)
		return
	}
	tracer.CaptureExit(output, energyUsed, err)
}
