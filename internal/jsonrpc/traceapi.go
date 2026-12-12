package jsonrpc

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm/tracers"
	"google.golang.org/protobuf/proto"
)

// ParityTraceCallResult mirrors Parity/OpenEthereum/Erigon's trace_call return
// object.
type ParityTraceCallResult struct {
	Output    string                  `json:"output"`
	StateDiff interface{}             `json:"stateDiff"`
	Trace     []tracers.FlatCallFrame `json:"trace"`
	VMTrace   interface{}             `json:"vmTrace"`
}

// TraceAPI implements the Parity/OpenEthereum/Erigon-compatible "trace"
// JSON-RPC namespace (trace_transaction, trace_block, trace_call) on top of
// flatCallTracer and prestateTracer.
type TraceAPI struct {
	backend Backend
}

// NewTraceAPI builds a TraceAPI over the given backend.
func NewTraceAPI(backend Backend) *TraceAPI {
	return &TraceAPI{backend: backend}
}

func parityFlatTraceConfig() *tracers.TraceConfig {
	name := "flatCallTracer"
	return &tracers.TraceConfig{
		Tracer:       &name,
		TracerConfig: json.RawMessage(`{"convertParityErrors":true}`),
	}
}

func parityStateDiffTraceConfig() *tracers.TraceConfig {
	name := "prestateTracer"
	return &tracers.TraceConfig{
		Tracer:       &name,
		TracerConfig: json.RawMessage(`{"diffMode":true}`),
	}
}

func isVMTransaction(tx *corepb.Transaction) bool {
	if tx == nil || tx.GetRawData() == nil || len(tx.GetRawData().GetContract()) == 0 {
		return false
	}
	switch tx.GetRawData().GetContract()[0].GetType() {
	case corepb.Transaction_Contract_TriggerSmartContract,
		corepb.Transaction_Contract_CreateSmartContract:
		return true
	default:
		return false
	}
}

func nativeTransferFlatFrame(tx *corepb.Transaction) (tracers.FlatCallFrame, bool) {
	if tx == nil || tx.GetRawData() == nil || len(tx.GetRawData().GetContract()) == 0 {
		return tracers.FlatCallFrame{}, false
	}
	c := tx.GetRawData().GetContract()[0]
	if c.GetType() != corepb.Transaction_Contract_TransferContract || c.GetParameter() == nil {
		return tracers.FlatCallFrame{}, false
	}
	var tc contractpb.TransferContract
	if err := proto.Unmarshal(c.GetParameter().GetValue(), &tc); err != nil {
		return tracers.FlatCallFrame{}, false
	}
	valHex := "0x0"
	if tc.GetAmount() > 0 {
		valHex = fmt.Sprintf("0x%x", tc.GetAmount())
	}
	frame := tracers.FlatCallFrame{
		Action: tracers.FlatCallAction{
			CallType: "call",
			From:     "0x" + hex.EncodeToString(tc.GetOwnerAddress()),
			To:       "0x" + hex.EncodeToString(tc.GetToAddress()),
			Gas:      "0x0",
			Input:    "0x",
			Value:    valHex,
		},
		Subtraces:    0,
		TraceAddress: []int{},
		Type:         "call",
	}
	if len(tx.GetRet()) > 0 {
		ret := tx.GetRet()[0].GetContractRet()
		if ret != corepb.Transaction_Result_DEFAULT && ret != corepb.Transaction_Result_SUCCESS {
			frame.Error = ret.String()
			return frame, true
		}
	}
	frame.Result = &tracers.FlatCallResult{
		GasUsed: "0x0",
		Output:  "0x",
	}
	return frame, true
}

func stampFlatTraceMetadata(frames []tracers.FlatCallFrame, blockHash string, blockNum uint64, txHash string, txPos uint64) []tracers.FlatCallFrame {
	out := make([]tracers.FlatCallFrame, len(frames))
	for i := range frames {
		f := frames[i]
		bh := blockHash
		bn := blockNum
		th := txHash
		tp := txPos
		f.BlockHash = &bh
		f.BlockNumber = &bn
		f.TransactionHash = &th
		f.TransactionPosition = &tp
		if f.TraceAddress == nil {
			f.TraceAddress = []int{}
		}
		out[i] = f
	}
	return out
}

func extractFlatCallFrames(raw interface{}) ([]tracers.FlatCallFrame, error) {
	if raw == nil {
		return []tracers.FlatCallFrame{}, nil
	}
	switch v := raw.(type) {
	case []tracers.FlatCallFrame:
		return v, nil
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return nil, fmt.Errorf("encode flatCallTracer result: %w", err)
		}
		var frames []tracers.FlatCallFrame
		if err := json.Unmarshal(b, &frames); err != nil {
			return nil, fmt.Errorf("decode flatCallTracer result: %w", err)
		}
		return frames, nil
	}
}

// Transaction serves trace_transaction: returns all Parity-style flat call
// traces emitted by the given transaction hash, or null when the transaction is
// not found.
func (t *TraceAPI) Transaction(ctx context.Context, hashHex string) ([]tracers.FlatCallFrame, error) {
	var hash common.Hash
	copy(hash[:], common.FromHex(hashHex))
	tx, block, index, err := t.backend.GetTransactionByHash(hash)
	if err != nil {
		return nil, err
	}
	if tx == nil {
		return nil, nil
	}
	if err := validateTransactionLookupMetadata(hash, tx, block, index); err != nil {
		return nil, err
	}
	blockHash := "0x" + block.Hash().Hex()
	blockNum := block.Number()
	txHash := "0x" + hash.Hex()
	txPos := uint64(index)

	if !isVMTransaction(tx) {
		if frame, ok := nativeTransferFlatFrame(tx); ok {
			return stampFlatTraceMetadata([]tracers.FlatCallFrame{frame}, blockHash, blockNum, txHash, txPos), nil
		}
		return []tracers.FlatCallFrame{}, nil
	}

	raw, err := t.backend.TraceTransactionContext(ctx, hash, parityFlatTraceConfig())
	if err != nil {
		return nil, err
	}
	frames, err := extractFlatCallFrames(raw)
	if err != nil {
		return nil, err
	}
	return stampFlatTraceMetadata(frames, blockHash, blockNum, txHash, txPos), nil
}

// Block serves trace_block: returns all Parity-style flat call traces for all
// transactions in the selected block (number, hex, or tag), or null when the
// block is not found.
func (t *TraceAPI) Block(ctx context.Context, blockParam string) ([]tracers.FlatCallFrame, error) {
	block, err := blockByNumberOrHash(t.backend, blockParam)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, nil
	}
	txs := block.Transactions()
	if len(txs) == 0 || block.Number() == 0 {
		return []tracers.FlatCallFrame{}, nil
	}

	blockHash := "0x" + block.Hash().Hex()
	blockNum := block.Number()

	hasVM := false
	for _, tx := range txs {
		if tx != nil && isVMTransaction(tx.Proto()) {
			hasVM = true
			break
		}
	}

	var blockResults []BlockTraceResult
	if hasVM {
		blockResults, err = t.backend.TraceBlockContext(ctx, block, parityFlatTraceConfig())
		if err != nil {
			return nil, err
		}
		if len(blockResults) != len(txs) {
			return nil, fmt.Errorf("trace_block: backend returned %d trace results for %d transactions", len(blockResults), len(txs))
		}
	}

	out := make([]tracers.FlatCallFrame, 0, len(txs))
	for i, tx := range txs {
		if tx == nil {
			continue
		}
		txHash := "0x" + tx.Hash().Hex()
		txPos := uint64(i)
		if !isVMTransaction(tx.Proto()) {
			if frame, ok := nativeTransferFlatFrame(tx.Proto()); ok {
				out = append(out, stampFlatTraceMetadata([]tracers.FlatCallFrame{frame}, blockHash, blockNum, txHash, txPos)...)
			}
			continue
		}
		item := blockResults[i]
		if item.Error != "" {
			return nil, fmt.Errorf("trace_block: tx %d (%s): %s", i, txHash, item.Error)
		}
		frames, err := extractFlatCallFrames(item.Result)
		if err != nil {
			return nil, fmt.Errorf("trace_block: tx %d (%s): %w", i, txHash, err)
		}
		out = append(out, stampFlatTraceMetadata(frames, blockHash, blockNum, txHash, txPos)...)
	}
	return out, nil
}

// Call serves trace_call: executes a read-only message call and returns
// Parity/Erigon-style trace results for the requested traceTypes ("trace",
// "stateDiff").
func (t *TraceAPI) Call(ctx context.Context, tx callArgs, traceTypes []string, block *string) (*ParityTraceCallResult, error) {
	if tx.To == "" {
		return nil, fmt.Errorf("trace_call: 'to' required")
	}
	if len(traceTypes) == 0 {
		return nil, fmt.Errorf("trace_call: at least one trace type is required")
	}
	var wantTrace, wantStateDiff bool
	for _, typ := range traceTypes {
		switch typ {
		case "trace":
			wantTrace = true
		case "stateDiff":
			wantStateDiff = true
		default:
			return nil, fmt.Errorf("trace_call: unsupported trace type %q (supported: trace, stateDiff)", typ)
		}
	}

	var from *common.Address
	if tx.From != "" {
		a, err := parseCompatibleAddress(tx.From)
		if err != nil {
			return nil, err
		}
		from = &a
	}
	to, err := parseCompatibleAddress(tx.To)
	if err != nil {
		return nil, err
	}
	callData, err := tx.callData()
	if err != nil {
		return nil, err
	}
	blockNumber, err := resolveOptionalTraceBlock(t.backend, block)
	if err != nil {
		return nil, err
	}

	res := &ParityTraceCallResult{
		Output: "0x",
	}
	if wantTrace {
		raw, err := t.backend.TraceCallContext(ctx, from, &to, callData, parseCallValue(tx.Value), blockNumber, parityFlatTraceConfig())
		if err != nil {
			return nil, err
		}
		frames, err := extractFlatCallFrames(raw)
		if err != nil {
			return nil, err
		}
		res.Trace = frames
		if len(frames) > 0 && frames[0].Result != nil && frames[0].Result.Output != "" {
			res.Output = frames[0].Result.Output
		}
	}
	if wantStateDiff {
		raw, err := t.backend.TraceCallContext(ctx, from, &to, callData, parseCallValue(tx.Value), blockNumber, parityStateDiffTraceConfig())
		if err != nil {
			return nil, err
		}
		res.StateDiff = raw
	}
	return res, nil
}

func resolveOptionalTraceBlock(backend Backend, block *string) (*uint64, error) {
	if block == nil || *block == "" {
		return nil, nil
	}
	num, err := parseBlockLookupParam(*block, backend.SolidifiedBlockNum)
	if err != nil {
		return nil, err
	}
	if num == ^uint64(0) {
		return nil, nil
	}
	return &num, nil
}
