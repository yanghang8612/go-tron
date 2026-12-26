package tracers

import (
	"encoding/hex"
	"fmt"

	"github.com/holiman/uint256"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/vm"
)

// DefaultMaxStructLogMemoryBytes bounds cumulative per-step EVM memory cloning
// in a single StructLogger trace when MaxMemoryBytes is left unset (0),
// preventing unauthenticated 40+ GiB OOM amplification under 500M trace caps.
const DefaultMaxStructLogMemoryBytes = 64 << 20

// LogConfig are the struct-logger toggles, mirroring the struct-log fields of
// geth's debug TraceConfig (logger.Config). The zero value captures stack,
// memory and storage with return data off and no step limit, matching geth's
// defaults for the disable* flags while bounding cumulative cloned memory.
type LogConfig struct {
	DisableStack     bool
	DisableMemory    bool
	DisableStorage   bool
	EnableReturnData bool
	Limit            int
	MaxMemoryBytes   int
}

// StructLog is a single captured opcode step (pre-rendering form).
type StructLog struct {
	Pc          uint64
	Op          vm.OpCode
	Gas         uint64
	GasCost     uint64
	Memory      []byte
	Stack       []uint256.Int
	ReturnData  []byte
	Storage     map[tcommon.Hash]tcommon.Hash
	Depth       int
	Err         error
	storageSnap *storageSnapshot
}

// storageSnapshot is an immutable per-contract storage state shared across all
// consecutive StructLog steps that do not mutate storage.
type storageSnapshot struct {
	raw map[tcommon.Hash]tcommon.Hash
}

func newEmptyStorageSnapshot() *storageSnapshot {
	return &storageSnapshot{
		raw: make(map[tcommon.Hash]tcommon.Hash),
	}
}

// StructLogger is the default ("structLogger") tracer: it accumulates an
// EIP-3155 opcode stream and renders the geth debug_trace* default result
// {gas, failed, returnValue, structLogs}. Energy fills the gas/gasCost slots.
type StructLogger struct {
	cfg              LogConfig
	logs             []StructLog
	storage          map[tcommon.Address]*storageSnapshot
	storageStack     []map[tcommon.Address]*storageSnapshot
	memoryBytesSaved int
	output           []byte
	err              error
	usedGas          uint64
	captured         bool
}

var (
	_ vm.StepTraceCapability = (*StructLogger)(nil)
	_ vm.TwoPhaseStepTracer  = (*StructLogger)(nil)
)

// NewStructLogger builds a struct logger honouring the given toggles.
func NewStructLogger(cfg LogConfig) *StructLogger {
	return &StructLogger{
		cfg:     cfg,
		storage: make(map[tcommon.Address]*storageSnapshot),
	}
}

func (l *StructLogger) NeedsStepTrace() bool { return true }

func (l *StructLogger) NeedsOpStep(_ vm.OpCode) bool {
	return l.cfg.Limit == 0 || len(l.logs) < l.cfg.Limit
}

func (l *StructLogger) PreStackWords(op vm.OpCode) int {
	if !l.cfg.DisableStack {
		return vm.TraceAllStackWords
	}
	if !l.cfg.DisableStorage && (op == vm.SLOAD || op == vm.SSTORE) {
		return 2
	}
	return 0
}

// CaptureStart records the outermost frame entry. The struct logger needs no
// per-frame state; it derives the result from the opcode stream and CaptureEnd.
func (l *StructLogger) CaptureStart(from, to tcommon.Address, create bool, input []byte, energy uint64, value int64) {
	l.captured = true
}

// Captured reports whether TVM execution ever entered CaptureStart/CaptureEnd.
func (l *StructLogger) Captured() bool {
	return l != nil && l.captured
}

// CaptureEnd records the outermost frame's output, energy used and error.
func (l *StructLogger) CaptureEnd(output []byte, energyUsed uint64, err error) {
	l.captured = true
	l.output = output
	l.usedGas = energyUsed
	if err != nil {
		l.err = err
	}
}

func (l *StructLogger) CaptureEnter(typ vm.OpCode, from, to tcommon.Address, input []byte, energy uint64, value int64) {
	if l.cfg.DisableStorage {
		return
	}
	saved := make(map[tcommon.Address]*storageSnapshot, len(l.storage))
	for k, v := range l.storage {
		saved[k] = v
	}
	l.storageStack = append(l.storageStack, saved)
}

func (l *StructLogger) CaptureExit(output []byte, energyUsed uint64, err error) {
	if l.cfg.DisableStorage || len(l.storageStack) == 0 {
		return
	}
	top := len(l.storageStack) - 1
	saved := l.storageStack[top]
	l.storageStack[top] = nil
	l.storageStack = l.storageStack[:top]
	if err != nil {
		l.storage = saved
	}
}

func (l *StructLogger) snapshotStorage(contractAddr tcommon.Address, op vm.OpCode, stack *vm.Stack, scope *vm.ScopeContext, err error) *storageSnapshot {
	snap := l.storage[contractAddr]
	if snap == nil {
		snap = newEmptyStorageSnapshot()
		l.storage[contractAddr] = snap
	}
	if stack == nil {
		return snap
	}
	data := stack.Data()
	n := len(data)
	var key, val tcommon.Hash
	hasUpdate := false
	switch op {
	case vm.SLOAD:
		if err == nil && n >= 1 {
			key = tcommon.Hash(data[n-1].Bytes32())
			val = scope.StorageAt(key)
			hasUpdate = true
		}
	case vm.SSTORE:
		if err == nil && n >= 2 {
			key = tcommon.Hash(data[n-1].Bytes32())
			val = tcommon.Hash(data[n-2].Bytes32())
			hasUpdate = true
		}
	}
	if hasUpdate {
		if existing, exists := snap.raw[key]; !exists || existing != val {
			next := make(map[tcommon.Hash]tcommon.Hash, len(snap.raw)+1)
			for k, v := range snap.raw {
				next[k] = v
			}
			next[key] = val
			snap = &storageSnapshot{raw: next}
			l.storage[contractAddr] = snap
		}
	}
	return snap
}

func (l *StructLogger) recordStep(pc uint64, op vm.OpCode, energy, cost uint64, scope *vm.ScopeContext, rData []byte, depth int, err error) int {
	if l.cfg.Limit != 0 && len(l.logs) >= l.cfg.Limit {
		return -1
	}
	var stack *vm.Stack
	var mem *vm.Memory
	var contractAddr tcommon.Address
	if scope != nil {
		stack = scope.Stack
		mem = scope.Memory
		if scope.Contract != nil {
			contractAddr = scope.Contract.Address
		}
	}

	log := StructLog{Pc: pc, Op: op, Gas: energy, GasCost: cost, Depth: depth, Err: err}

	if !l.cfg.DisableStack && stack != nil {
		log.Stack = append([]uint256.Int(nil), stack.Data()...)
	}
	if !l.cfg.DisableMemory && mem != nil {
		data := mem.Data()
		maxBytes := l.cfg.MaxMemoryBytes
		if maxBytes == 0 {
			maxBytes = DefaultMaxStructLogMemoryBytes
		}
		if maxBytes < 0 || l.memoryBytesSaved+len(data) <= maxBytes {
			log.Memory = append([]byte(nil), data...)
			l.memoryBytesSaved += len(data)
		}
	}
	if l.cfg.EnableReturnData {
		log.ReturnData = append([]byte(nil), rData...)
	}
	if !l.cfg.DisableStorage {
		snap := l.snapshotStorage(contractAddr, op, stack, scope, err)
		log.Storage = snap.raw
		log.storageSnap = snap
	}
	slot := len(l.logs)
	l.logs = append(l.logs, log)
	return slot
}

// CaptureStepBegin reserves a StructLog slot before executing a nested-frame
// opcode (CALL/CREATE family) so the parent initiating step precedes child ops.
func (l *StructLogger) CaptureStepBegin(pc uint64, op vm.OpCode, energy uint64, scope *vm.ScopeContext, rData []byte, depth int) int {
	return l.recordStep(pc, op, energy, 0, scope, rData, depth, nil)
}

// CaptureStepEnd patches the reserved StructLog slot with its final energy cost
// and error once the nested-frame opcode returns.
func (l *StructLogger) CaptureStepEnd(slot int, cost uint64, err error) {
	if slot < 0 || slot >= len(l.logs) {
		return
	}
	l.logs[slot].GasCost = cost
	l.logs[slot].Err = err
}

// CaptureState appends one struct log honouring the toggles. SLOAD/SSTORE values
// are recorded into the per-contract storage view (SLOAD reads the live slot via
// the scope, SSTORE reads the value being written off the operand stack when
// err == nil).
func (l *StructLogger) CaptureState(pc uint64, op vm.OpCode, energy, cost uint64, scope *vm.ScopeContext, rData []byte, depth int, err error) {
	l.recordStep(pc, op, energy, cost, scope, rData, depth, err)
}

// CaptureFault is a no-op: the faulting opcode is already recorded by the
// matching CaptureState (which carries the error), mirroring geth's StructLogger.
func (l *StructLogger) CaptureFault(pc uint64, op vm.OpCode, energy, cost uint64, scope *vm.ScopeContext, depth int, err error) {
}

// ExecutionResult is the rendered struct-logger output, matching geth's
// debug_trace* default response shape.
type ExecutionResult struct {
	Gas         uint64         `json:"gas"`
	Failed      bool           `json:"failed"`
	ReturnValue string         `json:"returnValue"`
	StructLogs  []StructLogRes `json:"structLogs"`
}

// StructLogRes is one rendered opcode step (EIP-3155 JSON shape). TRON has no
// refund counter, so the geth "refund" field is omitted.
type StructLogRes struct {
	Pc         uint64             `json:"pc"`
	Op         string             `json:"op"`
	Gas        uint64             `json:"gas"`
	GasCost    uint64             `json:"gasCost"`
	Depth      int                `json:"depth"`
	Error      string             `json:"error,omitempty"`
	Stack      *[]string          `json:"stack,omitempty"`
	Memory     *[]string          `json:"memory,omitempty"`
	Storage    *map[string]string `json:"storage,omitempty"`
	ReturnData string             `json:"returnData,omitempty"`
}

// GetResult renders the accumulated trace into an *ExecutionResult.
func (l *StructLogger) GetResult() (interface{}, error) {
	return &ExecutionResult{
		Gas:         l.usedGas,
		Failed:      l.err != nil,
		ReturnValue: fmt.Sprintf("%x", l.output),
		StructLogs:  formatLogs(l.logs),
	}, nil
}

// formatLogs renders StructLogs into the JSON shape: stack values as minimal
// 0x-hex, memory as 32-byte hex chunks, storage as 32-byte hex key→value (all
// matching geth's eth/tracers/logger formatLogs).
func formatLogs(logs []StructLog) []StructLogRes {
	out := make([]StructLogRes, len(logs))
	// Local per-call memoization of immutable storage snapshots: avoids shared
	// mutable state across concurrent GetResult() calls while formatting each
	// distinct CoW snapshot at most once.
	var formattedSnaps map[*storageSnapshot]*map[string]string
	for i, trace := range logs {
		out[i] = StructLogRes{
			Pc:      trace.Pc,
			Op:      trace.Op.String(),
			Gas:     trace.Gas,
			GasCost: trace.GasCost,
			Depth:   trace.Depth,
		}
		if trace.Err != nil {
			out[i].Error = trace.Err.Error()
		}
		if trace.Stack != nil {
			stack := make([]string, len(trace.Stack))
			for j := range trace.Stack {
				stack[j] = trace.Stack[j].Hex()
			}
			out[i].Stack = &stack
		}
		if trace.Memory != nil {
			mem := make([]string, 0, (len(trace.Memory)+31)/32)
			for j := 0; j+32 <= len(trace.Memory); j += 32 {
				mem = append(mem, hex.EncodeToString(trace.Memory[j:j+32]))
			}
			out[i].Memory = &mem
		}
		if trace.storageSnap != nil {
			formatted := formattedSnaps[trace.storageSnap]
			if formatted == nil {
				m := make(map[string]string, len(trace.storageSnap.raw))
				for k, v := range trace.storageSnap.raw {
					m[hex.EncodeToString(k[:])] = hex.EncodeToString(v[:])
				}
				formatted = &m
				if formattedSnaps == nil {
					formattedSnaps = make(map[*storageSnapshot]*map[string]string)
				}
				formattedSnaps[trace.storageSnap] = formatted
			}
			out[i].Storage = formatted
		} else if trace.Storage != nil {
			storage := make(map[string]string, len(trace.Storage))
			for k, v := range trace.Storage {
				storage[hex.EncodeToString(k[:])] = hex.EncodeToString(v[:])
			}
			out[i].Storage = &storage
		}
		if len(trace.ReturnData) > 0 {
			out[i].ReturnData = "0x" + hex.EncodeToString(trace.ReturnData)
		}
	}
	return out
}
