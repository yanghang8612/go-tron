package vm

import (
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

	storage func(tcommon.Hash) tcommon.Hash
}

// StorageAt returns the current value of the executing contract's storage slot,
// or the zero hash when no storage reader is wired (e.g. a synthetic scope in a
// unit test).
func (s *ScopeContext) StorageAt(key tcommon.Hash) tcommon.Hash {
	if s == nil || s.storage == nil {
		return tcommon.Hash{}
	}
	return s.storage(key)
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
	if val, exists := r.tvm.lookupLegacyStorage(addr, key); exists {
		return val
	}
	if r.tvm.cfg.OptimizeStorage {
		value, _ := r.tvm.StateDB.GetStateStrict(addr, key)
		return value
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
		storage: func(key tcommon.Hash) tcommon.Hash {
			if in.tvm == nil || in.tvm.StateDB == nil {
				return tcommon.Hash{}
			}
			if val, exists := in.tvm.lookupLegacyStorage(contract.Address, key); exists {
				return val
			}
			if in.tvm.cfg.OptimizeStorage {
				value, _ := in.tvm.StateDB.GetStateStrict(contract.Address, key)
				return value
			}
			return in.tvm.StateDB.GetState(contract.Address, key)
		},
	}
}

// traceState is the single CaptureState callsite used by the Run loop, both for
// the per-opcode step and for the pre-execute fault returns. It wires the live
// return-data buffer and the current depth into the hook.
func (in *Interpreter) traceState(tracer Tracer, pc uint64, op OpCode, gas, cost uint64, mem *Memory, stack *Stack, contract *Contract, err error) {
	tracer.CaptureState(pc, op, gas, cost, in.newScope(mem, stack, contract), in.returnData, in.traceDepth(), err)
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
