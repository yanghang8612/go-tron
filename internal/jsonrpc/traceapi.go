package jsonrpc

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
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

// ParityStateDiffAccount mirrors Parity/OpenEthereum/Erigon's per-address
// stateDiff entry: {balance, code, nonce, storage}.
type ParityStateDiffAccount struct {
	Balance interface{}            `json:"balance"`
	Code    interface{}            `json:"code"`
	Nonce   interface{}            `json:"nonce"`
	Storage map[string]interface{} `json:"storage"`
}

type parityDiffBorn struct {
	Plus string `json:"+"`
}

type parityDiffDied struct {
	Minus string `json:"-,"`
}

type parityDiffFromTo struct {
	From string `json:"from"`
	To   string `json:"to"`
}

type parityDiffChanged struct {
	Star parityDiffFromTo `json:"*"`
}

// TraceAPI implements the Parity/OpenEthereum/Erigon-compatible "trace"
// JSON-RPC namespace (trace_transaction, trace_block, trace_call) on top of
// flatCallTracer and prestateTracer.
type TraceAPI struct {
	backend       Backend
	traceMulti    TraceCallMultiBackend
	traceResolved TraceResolvedTxBackend
}

// NewTraceAPI builds a TraceAPI over the given backend.
func NewTraceAPI(backend Backend) *TraceAPI {
	return &TraceAPI{
		backend:       backend,
		traceMulti:    asTraceCallMultiBackend(backend),
		traceResolved: asTraceResolvedTxBackend(backend),
	}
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
	hash, err := parseHash32Param(hashHex)
	if err != nil {
		return nil, err
	}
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
	blockHash := hexHash(types.CanonicalJavaBlockHash(block))
	blockNum := block.Number()
	txHash := "0x" + hash.Hex()
	txPos := uint64(index)

	if !isVMTransaction(tx) {
		if frame, ok := nativeTransferFlatFrame(tx); ok {
			return stampFlatTraceMetadata([]tracers.FlatCallFrame{frame}, blockHash, blockNum, txHash, txPos), nil
		}
		return []tracers.FlatCallFrame{}, nil
	}

	var raw interface{}
	if t.traceResolved != nil {
		raw, err = t.traceResolved.TraceResolvedTransactionContext(ctx, hash, block, index, parityFlatTraceConfig())
	} else {
		raw, err = t.backend.TraceTransactionContext(ctx, hash, parityFlatTraceConfig())
	}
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

	blockHash := hexHash(types.CanonicalJavaBlockHash(block))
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
		txHash := hexHash(types.CanonicalJavaTransactionHash(tx))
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
// "stateDiff"). Accepts an optional EIP-1898 block selector (string tag/hex
// number or {"blockNumber":...} / {"blockHash":...} object).
type TraceCallManyItem struct {
	From          *common.Address
	To            common.Address
	Data          []byte
	Value         int64
	WantTrace     bool
	WantStateDiff bool
}

type TraceCallManyResult struct {
	Output       []byte
	TraceRes     interface{}
	PrestateDiff interface{}
}

type TraceCallManyBackend interface {
	TraceCallManyContext(ctx context.Context, items []TraceCallManyItem, blockNumber *uint64) ([]TraceCallManyResult, error)
}

func renderParityTraceCallResult(output []byte, traceRaw, prestateRaw interface{}, wantTrace, wantStateDiff bool) (*ParityTraceCallResult, error) {
	res := &ParityTraceCallResult{
		Output: hexBytes(output),
	}
	if wantTrace {
		frames, err := extractFlatCallFrames(traceRaw)
		if err != nil {
			return nil, err
		}
		res.Trace = frames
		if len(output) == 0 && len(frames) > 0 && frames[0].Result != nil && frames[0].Result.Output != "" {
			res.Output = frames[0].Result.Output
		}
	}
	if wantStateDiff {
		sd, err := convertPrestateDiffToParityStateDiff(prestateRaw)
		if err != nil {
			return nil, err
		}
		res.StateDiff = sd
	}
	return res, nil
}

func (t *TraceAPI) Call(ctx context.Context, tx callArgs, traceTypes []string, block *blockNumberOrHashArg) (*ParityTraceCallResult, error) {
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

	from, err := tx.sender()
	if err != nil {
		return nil, err
	}
	to, err := parseCompatibleAddress(tx.To)
	if err != nil {
		return nil, err
	}
	callData, err := tx.callData()
	if err != nil {
		return nil, err
	}
	val, err := parseCallValue(tx.Value)
	if err != nil {
		return nil, err
	}
	blockNumber, err := resolvePinnedTraceBlock(t.backend, block)
	if err != nil {
		return nil, err
	}
	if block != nil && block.blockHash != nil && blockNumber != nil {
		ctx = WithExpectedBlockHash(ctx, *blockNumber, *block.blockHash)
	}

	res := &ParityTraceCallResult{
		Output: "0x",
	}
	if t.traceMulti != nil {
		output, traceRaw, prestateRaw, err := t.traceMulti.TraceCallMultiContext(
			ctx, from, &to, callData, val, blockNumber, wantTrace, wantStateDiff, nil,
		)
		if err != nil {
			return nil, err
		}
		res.Output = hexBytes(output)
		if wantTrace {
			frames, err := extractFlatCallFrames(traceRaw)
			if err != nil {
				return nil, err
			}
			res.Trace = frames
			if len(output) == 0 && len(frames) > 0 && frames[0].Result != nil && frames[0].Result.Output != "" {
				res.Output = frames[0].Result.Output
			}
		}
		if wantStateDiff {
			sd, err := convertPrestateDiffToParityStateDiff(prestateRaw)
			if err != nil {
				return nil, err
			}
			res.StateDiff = sd
		}
		if err := verifyCanonicalBlockHashSelector(t.backend, *blockNumber, block); err != nil {
			return nil, err
		}
		return res, nil
	}

	if wantTrace {
		raw, err := t.backend.TraceCallContext(ctx, from, &to, callData, val, blockNumber, parityFlatTraceConfig())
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
		raw, err := t.backend.TraceCallContext(ctx, from, &to, callData, val, blockNumber, parityStateDiffTraceConfig())
		if err != nil {
			return nil, err
		}
		sd, err := convertPrestateDiffToParityStateDiff(raw)
		if err != nil {
			return nil, err
		}
		res.StateDiff = sd
	}
	if err := verifyCanonicalBlockHashSelector(t.backend, *blockNumber, block); err != nil {
		return nil, err
	}
	return res, nil
}

// resolvePinnedTraceBlock resolves the optional EIP-1898 block selector to a
// concrete pinned *uint64 block number so multi-tracer / fallback executions
// never observe a moving head block.
func resolvePinnedTraceBlock(backend Backend, block *blockNumberOrHashArg) (*uint64, error) {
	num, _, err := resolveBlockSelector(backend, block)
	if err != nil {
		return nil, err
	}
	return &num, nil
}

func nonEmptyOr(s, fallback string) string {
	if s == "" {
		return fallback
	}
	return s
}

func isZeroStorageValue(s string) bool {
	if s == "" || s == "0x" || s == "0x0" {
		return true
	}
	trimmed := s
	if len(trimmed) >= 2 && (trimmed[:2] == "0x" || trimmed[:2] == "0X") {
		trimmed = trimmed[2:]
	}
	for i := 0; i < len(trimmed); i++ {
		if trimmed[i] != '0' {
			return false
		}
	}
	return true
}

func extractPrestateDiff(raw interface{}) (tracers.PrestateDiffResult, error) {
	if raw == nil {
		return tracers.PrestateDiffResult{}, nil
	}
	switch v := raw.(type) {
	case tracers.PrestateDiffResult:
		return v, nil
	case *tracers.PrestateDiffResult:
		if v == nil {
			return tracers.PrestateDiffResult{}, nil
		}
		return *v, nil
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return tracers.PrestateDiffResult{}, fmt.Errorf("encode prestateTracer diff result: %w", err)
		}
		var diff tracers.PrestateDiffResult
		if err := json.Unmarshal(b, &diff); err != nil {
			return tracers.PrestateDiffResult{}, fmt.Errorf("decode prestateTracer diff result: %w", err)
		}
		return diff, nil
	}
}

// convertPrestateDiffToParityStateDiff transforms prestateTracer diffMode
// output ({pre, post}) into Parity/OpenEthereum/Erigon stateDiff format
// ({addr: {balance, code, nonce, storage}}).
func convertPrestateDiffToParityStateDiff(raw interface{}) (map[string]*ParityStateDiffAccount, error) {
	diff, err := extractPrestateDiff(raw)
	if err != nil {
		return nil, err
	}
	out := make(map[string]*ParityStateDiffAccount, max(len(diff.Pre), len(diff.Post)))

	processAddr := func(addr string, preAcct, postAcct *tracers.PrestateAccount) {
		if preAcct == nil && postAcct == nil {
			return
		}
		if preAcct == nil {
			storage := make(map[string]interface{}, len(postAcct.Storage))
			for slot, postVal := range postAcct.Storage {
				if !isZeroStorageValue(postVal) {
					storage[slot] = parityDiffBorn{Plus: postVal}
				}
			}
			out[addr] = &ParityStateDiffAccount{
				Balance: parityDiffBorn{Plus: nonEmptyOr(postAcct.Balance, "0x0")},
				Code:    parityDiffBorn{Plus: nonEmptyOr(postAcct.Code, "0x")},
				Nonce:   parityDiffBorn{Plus: "0x0"},
				Storage: storage,
			}
			return
		}
		if postAcct == nil {
			storage := make(map[string]interface{}, len(preAcct.Storage))
			for slot, preVal := range preAcct.Storage {
				if !isZeroStorageValue(preVal) {
					storage[slot] = parityDiffDied{Minus: preVal}
				}
			}
			out[addr] = &ParityStateDiffAccount{
				Balance: parityDiffDied{Minus: nonEmptyOr(preAcct.Balance, "0x0")},
				Code:    parityDiffDied{Minus: nonEmptyOr(preAcct.Code, "0x")},
				Nonce:   parityDiffDied{Minus: "0x0"},
				Storage: storage,
			}
			return
		}

		changed := false
		var balDiff interface{} = "="
		preBal := nonEmptyOr(preAcct.Balance, "0x0")
		postBal := nonEmptyOr(postAcct.Balance, "0x0")
		if preBal != postBal {
			balDiff = parityDiffChanged{Star: parityDiffFromTo{From: preBal, To: postBal}}
			changed = true
		}

		var codeDiff interface{} = "="
		preCode := nonEmptyOr(preAcct.Code, "0x")
		postCode := nonEmptyOr(postAcct.Code, "0x")
		if preCode != postCode {
			codeDiff = parityDiffChanged{Star: parityDiffFromTo{From: preCode, To: postCode}}
			changed = true
		}

		storage := make(map[string]interface{})
		for slot, preVal := range preAcct.Storage {
			postVal := postAcct.Storage[slot]
			preZero := isZeroStorageValue(preVal)
			postZero := isZeroStorageValue(postVal)
			if (preZero && postZero) || preVal == postVal {
				continue
			}
			changed = true
			fromVal := preVal
			if preZero {
				fromVal = zeroHashHex
			}
			toVal := postVal
			if postZero {
				toVal = zeroHashHex
			}
			storage[slot] = parityDiffChanged{Star: parityDiffFromTo{From: fromVal, To: toVal}}
		}
		for slot, postVal := range postAcct.Storage {
			if _, seen := preAcct.Storage[slot]; seen {
				continue
			}
			if !isZeroStorageValue(postVal) {
				changed = true
				storage[slot] = parityDiffChanged{Star: parityDiffFromTo{From: zeroHashHex, To: postVal}}
			}
		}

		if changed {
			out[addr] = &ParityStateDiffAccount{
				Balance: balDiff,
				Code:    codeDiff,
				Nonce:   "=",
				Storage: storage,
			}
		}
	}

	for addr, preAcct := range diff.Pre {
		processAddr(addr, preAcct, diff.Post[addr])
	}
	for addr, postAcct := range diff.Post {
		if _, seen := diff.Pre[addr]; seen {
			continue
		}
		processAddr(addr, nil, postAcct)
	}
	return out, nil
}
