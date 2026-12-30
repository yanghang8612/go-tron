package tracers

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/vm"
)

// FlatCallAction mirrors go-ethereum/Erigon's flatCallTracer / Parity trace
// action object for call, create, and suicide frames.
type FlatCallAction struct {
	// Call fields
	CallType string `json:"callType,omitempty"`
	From     string `json:"from,omitempty"`
	To       string `json:"to,omitempty"`
	Gas      string `json:"gas,omitempty"`
	Input    string `json:"input,omitempty"`
	Value    string `json:"value,omitempty"`

	// Create fields
	Init           string `json:"init,omitempty"`
	CreationMethod string `json:"creationMethod,omitempty"`

	// Suicide (SELFDESTRUCT) fields
	Address       string `json:"address,omitempty"`
	Balance       string `json:"balance,omitempty"`
	RefundAddress string `json:"refundAddress,omitempty"`
}

// FlatCallResult mirrors go-ethereum/Erigon's flatCallTracer / Parity trace
// result object. Failed frames omit result and populate Error instead.
type FlatCallResult struct {
	GasUsed string `json:"gasUsed,omitempty"`
	Output  string `json:"output,omitempty"`
	Address string `json:"address,omitempty"`
	Code    string `json:"code,omitempty"`
}

// FlatCallFrame is one flattened trace entry emitted by flatCallTracer and
// reused by Parity/Erigon-compatible trace_* JSON-RPC endpoints.
type FlatCallFrame struct {
	Action              FlatCallAction  `json:"action"`
	BlockHash           *string         `json:"blockHash,omitempty"`
	BlockNumber         *uint64         `json:"blockNumber,omitempty"`
	Error               string          `json:"error,omitempty"`
	Result              *FlatCallResult `json:"result,omitempty"`
	Subtraces           int             `json:"subtraces"`
	TraceAddress        []int           `json:"traceAddress"`
	TransactionHash     *string         `json:"transactionHash,omitempty"`
	TransactionPosition *uint64         `json:"transactionPosition,omitempty"`
	Type                string          `json:"type"`
}

type flatCallTracerConfig struct {
	ConvertParityErrors bool `json:"convertParityErrors"`
	IncludePrecompiles  bool `json:"includePrecompiles"`
}

type flatCallNode struct {
	op           vm.OpCode
	isSuicide    bool
	isCreate     bool
	isPrecompile bool
	from         tcommon.Address
	to           tcommon.Address
	input        []byte
	output       []byte
	gas          uint64
	gasUsed      uint64
	value        int64
	err          error
	children     []*flatCallNode
}

type pendingSuicide struct {
	address       tcommon.Address
	refundAddress tcommon.Address
	balance       int64
}

// flatCallTracer mirrors go-ethereum/Erigon's built-in "flatCallTracer". It
// collects the full call tree (including CREATE/CREATE2 and successful
// SELFDESTRUCT suicide actions) and flattens it in DFS pre-order with
// traceAddress paths and direct subtraces counts.
type flatCallTracer struct {
	cfg            flatCallTracerConfig
	reader         vm.TraceStateReader
	stack          []*flatCallNode
	root           *flatCallNode
	ended          bool
	pendingSuicide *pendingSuicide
}

var (
	_ vm.Tracer                = (*flatCallTracer)(nil)
	_ vm.StateAwareTracer      = (*flatCallTracer)(nil)
	_ vm.PreSelfDestructTracer = (*flatCallTracer)(nil)
	_ vm.PrecompileTracer      = (*flatCallTracer)(nil)
	_ vm.StepTraceCapability   = (*flatCallTracer)(nil)
)

func (t *flatCallTracer) NeedsStepTrace() bool          { return true }
func (t *flatCallTracer) NeedsOpStep(op vm.OpCode) bool { return op == vm.SELFDESTRUCT }
func (t *flatCallTracer) PreStackWords(vm.OpCode) int   { return 0 }

func newFlatCallTracerWithConfig(raw json.RawMessage) (*flatCallTracer, error) {
	var cfg flatCallTracerConfig
	if len(raw) > 0 && string(raw) != "null" {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return nil, fmt.Errorf("flatCallTracer config: %w", err)
		}
	}
	return &flatCallTracer{
		cfg:   cfg,
		stack: make([]*flatCallNode, 0, 8),
	}, nil
}

func (t *flatCallTracer) SetStateReader(reader vm.TraceStateReader) {
	t.reader = reader
}

func (t *flatCallTracer) MarkPrecompileFrame() {
	if n := len(t.stack); n > 0 {
		t.stack[n-1].isPrecompile = true
	}
}

func (t *flatCallTracer) CapturePreSelfDestruct(contractAddr, beneficiary tcommon.Address) {
	if t.pendingSuicide != nil && t.pendingSuicide.address == contractAddr {
		// Same-address self-destruct with blackhole fallback invokes this hook a
		// second time with the blackhole beneficiary while preserving the original
		// pre-transfer balance.
		t.pendingSuicide.refundAddress = beneficiary
		return
	}
	var bal int64
	if t.reader != nil {
		bal = t.reader.GetBalance(contractAddr)
	}
	t.pendingSuicide = &pendingSuicide{
		address:       contractAddr,
		refundAddress: beneficiary,
		balance:       bal,
	}
}

func (t *flatCallTracer) CaptureStart(from, to tcommon.Address, create bool, input []byte, energy uint64, value int64) {
	op := vm.CALL
	if create {
		op = vm.CREATE
	}
	node := &flatCallNode{
		op:       op,
		isCreate: create,
		from:     from,
		to:       to,
		input:    append([]byte(nil), input...),
		gas:      energy,
		value:    value,
	}
	t.root = node
	t.ended = false
	t.stack = append(t.stack[:0], node)
	t.pendingSuicide = nil
}

func (t *flatCallTracer) CaptureEnd(output []byte, energyUsed uint64, err error) {
	t.pendingSuicide = nil
	if len(t.stack) == 0 {
		return
	}
	root := t.stack[0]
	root.output = append([]byte(nil), output...)
	root.gasUsed = energyUsed
	root.err = err
	t.ended = true
	t.stack = t.stack[:1]
}

func (t *flatCallTracer) CaptureEnter(typ vm.OpCode, from, to tcommon.Address, input []byte, energy uint64, value int64) {
	t.pendingSuicide = nil
	if typ == vm.DELEGATECALL && len(t.stack) > 0 {
		// Parity/Erigon flatCallTracer reports the parent frame's value on
		// delegatecall actions while callTracer omits value.
		value = t.stack[len(t.stack)-1].value
	}
	node := &flatCallNode{
		op:       typ,
		isCreate: typ == vm.CREATE || typ == vm.CREATE2,
		from:     from,
		to:       to,
		input:    append([]byte(nil), input...),
		gas:      energy,
		value:    value,
	}
	t.stack = append(t.stack, node)
}

func (t *flatCallTracer) CaptureExit(output []byte, energyUsed uint64, err error) {
	t.pendingSuicide = nil
	size := len(t.stack)
	if size <= 1 {
		return
	}
	node := t.stack[size-1]
	t.stack = t.stack[:size-1]
	node.output = append([]byte(nil), output...)
	node.gasUsed = energyUsed
	node.err = err
	parent := t.stack[size-2]
	if node.isPrecompile && !t.cfg.IncludePrecompiles {
		return
	}
	parent.children = append(parent.children, node)
}

func (t *flatCallTracer) CaptureState(_ uint64, op vm.OpCode, _, _ uint64, scope *vm.ScopeContext, _ []byte, _ int, err error) {
	if op != vm.SELFDESTRUCT {
		t.pendingSuicide = nil
		return
	}
	pending := t.pendingSuicide
	t.pendingSuicide = nil
	if err != nil || len(t.stack) == 0 {
		return
	}
	var addr, refund tcommon.Address
	var bal int64
	if scope != nil && scope.SelfDestruct != nil {
		if scope.SelfDestruct.Skipped {
			return
		}
		addr = scope.Contract.Address
		refund = scope.SelfDestruct.Beneficiary
		bal = scope.SelfDestruct.Balance
	} else if pending != nil {
		addr = pending.address
		refund = pending.refundAddress
		bal = pending.balance
	} else if scope != nil && scope.Contract != nil {
		addr = scope.Contract.Address
		if scope.Stack != nil {
			data := scope.Stack.Data()
			if len(data) > 0 {
				b := data[len(data)-1].Bytes32()
				refund[0] = tcommon.AddressPrefixMainnet
				copy(refund[1:], b[32-20:])
			}
		}
		if t.reader != nil {
			bal = t.reader.GetBalance(addr)
		}
	}
	parent := t.stack[len(t.stack)-1]
	parent.children = append(parent.children, &flatCallNode{
		op:        vm.SELFDESTRUCT,
		isSuicide: true,
		from:      addr,
		to:        refund,
		value:     bal,
	})
}

func (t *flatCallTracer) CaptureFault(_ uint64, _ vm.OpCode, _, _ uint64, _ *vm.ScopeContext, _ int, _ error) {
	t.pendingSuicide = nil
}

// GetResult returns the flattened slice of FlatCallFrame entries in DFS
// pre-order.
func (t *flatCallTracer) GetResult() (interface{}, error) {
	if t.root == nil || !t.ended || len(t.stack) != 1 {
		return nil, fmt.Errorf("flatCallTracer: %d frames still open", len(t.stack))
	}
	out := make([]FlatCallFrame, 0, 1+len(t.root.children))
	t.flatten(t.root, []int{}, &out)
	return out, nil
}

func (t *flatCallTracer) flatten(node *flatCallNode, traceAddr []int, out *[]FlatCallFrame) {
	pathCopy := make([]int, len(traceAddr))
	copy(pathCopy, traceAddr)

	frame := FlatCallFrame{
		Subtraces:    len(node.children),
		TraceAddress: pathCopy,
	}

	switch {
	case node.isSuicide:
		frame.Type = "suicide"
		frame.Action = FlatCallAction{
			Address:       addrHex(node.from),
			Balance:       int64Hex(node.value),
			RefundAddress: addrHex(node.to),
		}
	case node.isCreate:
		frame.Type = "create"
		frame.Action = FlatCallAction{
			CreationMethod: strings.ToLower(node.op.String()),
			From:           addrHex(node.from),
			Gas:            uintHex(node.gas),
			Init:           bytesHex(node.input),
			Value:          int64Hex(node.value),
		}
		if node.err != nil {
			frame.Error = t.formatError(node.err)
		} else {
			frame.Result = &FlatCallResult{
				Address: addrHex(node.to),
				Code:    bytesHex(node.output),
				GasUsed: uintHex(node.gasUsed),
			}
		}
	default:
		frame.Type = "call"
		callType := strings.ToLower(node.op.String())
		action := FlatCallAction{
			CallType: callType,
			From:     addrHex(node.from),
			To:       addrHex(node.to),
			Gas:      uintHex(node.gas),
			Input:    bytesHex(node.input),
		}
		if node.op != vm.STATICCALL {
			action.Value = int64Hex(node.value)
		}
		frame.Action = action
		if node.err != nil {
			frame.Error = t.formatError(node.err)
		} else {
			frame.Result = &FlatCallResult{
				GasUsed: uintHex(node.gasUsed),
				Output:  bytesHex(node.output),
			}
		}
	}

	*out = append(*out, frame)
	for i, child := range node.children {
		childPath := make([]int, len(traceAddr)+1)
		copy(childPath, traceAddr)
		childPath[len(traceAddr)] = i
		t.flatten(child, childPath, out)
	}
}

func (t *flatCallTracer) formatError(err error) string {
	if err == nil {
		return ""
	}
	if !t.cfg.ConvertParityErrors {
		return err.Error()
	}
	switch {
	case errors.Is(err, vm.ErrExecutionReverted):
		return "Reverted"
	case errors.Is(err, vm.ErrOutOfEnergy):
		return "Out of gas"
	case errors.Is(err, vm.ErrInvalidJump):
		return "Bad jump destination"
	case errors.Is(err, vm.ErrInvalidOpCode):
		return "Bad instruction"
	case errors.Is(err, vm.ErrWriteProtection):
		return "Mutable Call In Static Context"
	case errors.Is(err, vm.ErrStackUnderflow):
		return "Stack underflow"
	case errors.Is(err, vm.ErrStackOverflow):
		return "Out of stack"
	case errors.Is(err, vm.ErrDepthExceeded):
		return "Call depth exceeded"
	case errors.Is(err, vm.ErrInsufficientBalance):
		return "Insufficient balance"
	case errors.Is(err, vm.ErrContractAlreadyExists):
		return "Contract creation collision"
	case errors.Is(err, vm.ErrContractCodeTooLarge):
		return "Max code size exceeded"
	case errors.Is(err, vm.ErrInvalidCode):
		return "Invalid code"
	case errors.Is(err, vm.ErrReturnDataOutOfBounds):
		return "Return data out of bounds"
	default:
		return err.Error()
	}
}
