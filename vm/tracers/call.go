package tracers

import (
	"encoding/hex"
	"encoding/json"
	"fmt"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/vm"
)

// CallLog mirrors go-ethereum/Erigon's callTracer log entry emitted when
// tracerConfig.withLog is enabled.
type CallLog struct {
	Address  string   `json:"address"`
	Topics   []string `json:"topics"`
	Data     string   `json:"data"`
	Position string   `json:"position"`
}

// CallFrame is one node of the callTracer call tree. Energy fills the gas
// fields; addresses are TRON-format (21-byte, 0x41-prefixed) 0x-hex.
type CallFrame struct {
	Type    string       `json:"type"`
	From    string       `json:"from"`
	To      string       `json:"to,omitempty"`
	Value   string       `json:"value,omitempty"`
	Gas     string       `json:"gas"`
	GasUsed string       `json:"gasUsed"`
	Input   string       `json:"input"`
	Output  string       `json:"output,omitempty"`
	Error   string       `json:"error,omitempty"`
	Calls   []*CallFrame `json:"calls,omitempty"`
	Logs    []CallLog    `json:"logs,omitempty"`
}

func clearFailedLogs(f *CallFrame) {
	if f == nil {
		return
	}
	f.Logs = nil
	for _, child := range f.Calls {
		clearFailedLogs(child)
	}
}

// processOutput fills the frame's output/error on exit, mirroring geth: a plain
// success records the output; a REVERT records both the error and the revert
// payload; any other failure records only the error. Failed frames drop logs.
func (f *CallFrame) processOutput(output []byte, err error) {
	if err == nil {
		if len(output) > 0 {
			f.Output = bytesHex(output)
		}
		return
	}
	f.Error = err.Error()
	clearFailedLogs(f)
	if err == vm.ErrExecutionReverted && len(output) > 0 {
		f.Output = bytesHex(output)
	}
}

type callTracerConfig struct {
	OnlyTopCall bool `json:"onlyTopCall"`
	WithLog     bool `json:"withLog"`
}

// callTracer builds the call tree from the frame hook stream
// (CaptureStart/Enter open frames, CaptureExit/End close them).
type callTracer struct {
	callstack   []*CallFrame
	onlyTopCall bool
	withLog     bool
	depth       int
}

var (
	_ vm.LogTracer           = (*callTracer)(nil)
	_ vm.StepTraceCapability = (*callTracer)(nil)
	_ vm.StepTraceCapability = (*fourByteTracer)(nil)
)

func (t *callTracer) NeedsStepTrace() bool        { return false }
func (t *callTracer) NeedsOpStep(vm.OpCode) bool  { return false }
func (t *callTracer) PreStackWords(vm.OpCode) int { return 0 }

func newCallTracer() *callTracer {
	return &callTracer{callstack: make([]*CallFrame, 0, 8)}
}

func newCallTracerWithConfig(raw json.RawMessage) (*callTracer, error) {
	var cfg callTracerConfig
	if len(raw) > 0 && string(raw) != "null" {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return nil, fmt.Errorf("callTracer config: %w", err)
		}
	}
	return &callTracer{
		callstack:   make([]*CallFrame, 0, 8),
		onlyTopCall: cfg.OnlyTopCall,
		withLog:     cfg.WithLog,
	}, nil
}

func (t *callTracer) CaptureStart(from, to tcommon.Address, create bool, input []byte, energy uint64, value int64) {
	t.depth = 1
	typ := vm.CALL
	if create {
		typ = vm.CREATE
	}
	t.callstack = append(t.callstack, &CallFrame{
		Type:  typ.String(),
		From:  addrHex(from),
		To:    addrHex(to),
		Input: bytesHex(input),
		Gas:   uintHex(energy),
		Value: valueHex(value),
	})
}

func (t *callTracer) CaptureEnd(output []byte, energyUsed uint64, err error) {
	t.depth = 0
	if len(t.callstack) == 0 {
		return
	}
	t.callstack[0].GasUsed = uintHex(energyUsed)
	t.callstack[0].processOutput(output, err)
}

func (t *callTracer) CaptureEnter(typ vm.OpCode, from, to tcommon.Address, input []byte, energy uint64, value int64) {
	t.depth++
	if t.onlyTopCall {
		return
	}
	t.callstack = append(t.callstack, &CallFrame{
		Type:  typ.String(),
		From:  addrHex(from),
		To:    addrHex(to),
		Input: bytesHex(input),
		Gas:   uintHex(energy),
		Value: valueHex(value),
	})
}

func (t *callTracer) CaptureExit(output []byte, energyUsed uint64, err error) {
	if t.depth > 0 {
		t.depth--
	}
	if t.onlyTopCall {
		return
	}
	size := len(t.callstack)
	if size <= 1 {
		// Unbalanced exit (no matching enter); drop defensively.
		return
	}
	call := t.callstack[size-1]
	t.callstack = t.callstack[:size-1]
	call.GasUsed = uintHex(energyUsed)
	call.processOutput(output, err)
	t.callstack[size-2].Calls = append(t.callstack[size-2].Calls, call)
}

func (t *callTracer) CaptureLog(addr tcommon.Address, topics []tcommon.Hash, data []byte) {
	if !t.withLog || len(t.callstack) == 0 {
		return
	}
	if t.onlyTopCall && t.depth > 1 {
		return
	}
	frame := t.callstack[len(t.callstack)-1]
	hexTopics := make([]string, len(topics))
	for i, topic := range topics {
		hexTopics[i] = "0x" + hex.EncodeToString(topic[:])
	}
	frame.Logs = append(frame.Logs, CallLog{
		Address:  addrHex(addr),
		Topics:   hexTopics,
		Data:     bytesHex(data),
		Position: uintHex(uint64(len(frame.Calls))),
	})
}

func (t *callTracer) CaptureState(pc uint64, op vm.OpCode, energy, cost uint64, scope *vm.ScopeContext, rData []byte, depth int, err error) {
}

func (t *callTracer) CaptureFault(pc uint64, op vm.OpCode, energy, cost uint64, scope *vm.ScopeContext, depth int, err error) {
}

// GetResult returns the root call frame once the outermost frame has closed.
func (t *callTracer) GetResult() (interface{}, error) {
	if len(t.callstack) != 1 {
		return nil, fmt.Errorf("callTracer: %d frames still open", len(t.callstack))
	}
	return t.callstack[0], nil
}

func addrHex(a tcommon.Address) string { return "0x" + hex.EncodeToString(a[:]) }

func bytesHex(b []byte) string {
	if len(b) == 0 {
		return "0x"
	}
	return "0x" + hex.EncodeToString(b)
}

func uintHex(n uint64) string { return fmt.Sprintf("0x%x", n) }

// valueHex renders a non-zero TRX value as 0x-hex; a zero value yields the empty
// string so the omitempty `value` field is dropped (value-less frames such as
// STATICCALL/DELEGATECALL and zero-value CALLs omit it, as geth does).
func valueHex(v int64) string {
	if v == 0 {
		return ""
	}
	return fmt.Sprintf("0x%x", v)
}

// fourByteTracer mirrors go-ethereum/Erigon's built-in "4byteTracer": it counts
// observed 4-byte function selectors paired with their calldata parameter length
// across top-level and nested non-create call frames.
type fourByteTracer struct {
	ids map[string]int
}

func newFourByteTracer() *fourByteTracer {
	return &fourByteTracer{ids: make(map[string]int)}
}

func (t *fourByteTracer) record(input []byte) {
	if len(input) < 4 {
		return
	}
	id := fmt.Sprintf("0x%x-%d", input[:4], len(input)-4)
	t.ids[id]++
}

func (t *fourByteTracer) CaptureStart(_, _ tcommon.Address, create bool, input []byte, _ uint64, _ int64) {
	if !create {
		t.record(input)
	}
}

func (t *fourByteTracer) CaptureEnd(_ []byte, _ uint64, _ error) {}

func (t *fourByteTracer) CaptureEnter(typ vm.OpCode, _, _ tcommon.Address, input []byte, _ uint64, _ int64) {
	if typ != vm.CREATE && typ != vm.CREATE2 {
		t.record(input)
	}
}

func (t *fourByteTracer) CaptureExit(_ []byte, _ uint64, _ error) {}

func (t *fourByteTracer) NeedsStepTrace() bool        { return false }
func (t *fourByteTracer) NeedsOpStep(vm.OpCode) bool  { return false }
func (t *fourByteTracer) PreStackWords(vm.OpCode) int { return 0 }

func (t *fourByteTracer) CaptureState(_ uint64, _ vm.OpCode, _, _ uint64, _ *vm.ScopeContext, _ []byte, _ int, _ error) {
}

func (t *fourByteTracer) CaptureFault(_ uint64, _ vm.OpCode, _, _ uint64, _ *vm.ScopeContext, _ int, _ error) {
}

func (t *fourByteTracer) GetResult() (interface{}, error) {
	out := make(map[string]int, len(t.ids))
	for k, v := range t.ids {
		out[k] = v
	}
	return out, nil
}
