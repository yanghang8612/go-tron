package jsonrpc

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"github.com/tronprotocol/go-tron/vm/tracers"
)

const (
	traceFilterMaxAddresses        = 64
	traceFilterMaxAfter            = 50_000
	traceFilterDefaultCount        = 100
	traceFilterMaxCount            = 1_000
	traceFilterMaxUnfilteredBlocks = 1_000
	traceFilterMaxReplayTxs        = 500
	traceFilterReplayConcurrency   = 8
	traceCallManyMaxCalls          = 64
	codeTraceLimitExceeded         = -32003
)

type traceLimitError struct{ msg string }

func (e *traceLimitError) Error() string { return e.msg }
func (*traceLimitError) ErrorCode() int  { return codeTraceLimitExceeded }

// TraceFilterArgs mirrors Parity/OpenEthereum/Erigon's trace_filter filter
// object, plus the optional includePrecompiles flag.
type TraceFilterArgs struct {
	FromBlock          *string  `json:"fromBlock,omitempty"`
	ToBlock            *string  `json:"toBlock,omitempty"`
	FromAddress        []string `json:"fromAddress,omitempty"`
	ToAddress          []string `json:"toAddress,omitempty"`
	After              *uint64  `json:"after,omitempty"`
	Count              *uint64  `json:"count,omitempty"`
	IncludePrecompiles *bool    `json:"includePrecompiles,omitempty"`
}

// ParityReplayBlockTxResult mirrors Parity/Erigon's trace_replayBlockTransactions
// per-transaction element.
type ParityReplayBlockTxResult struct {
	Output          string                  `json:"output"`
	StateDiff       interface{}             `json:"stateDiff"`
	Trace           []tracers.FlatCallFrame `json:"trace"`
	VMTrace         interface{}             `json:"vmTrace"`
	TransactionHash string                  `json:"transactionHash"`
}

func parityFlatTraceConfigWithPrecompiles(includePrecompiles bool) *tracers.TraceConfig {
	name := "flatCallTracer"
	if includePrecompiles {
		return &tracers.TraceConfig{
			Tracer:       &name,
			TracerConfig: json.RawMessage(`{"convertParityErrors":true,"includePrecompiles":true}`),
		}
	}
	return parityFlatTraceConfig()
}

func parseAddressFilterList(raw []string, field string) ([]common.AccountID, bool, error) {
	if len(raw) > traceFilterMaxAddresses {
		return nil, false, &invalidParamsError{message: fmt.Sprintf("trace_filter: %s exceeds limit of %d addresses", field, traceFilterMaxAddresses)}
	}
	if len(raw) == 0 {
		return nil, false, nil
	}
	seen := make(map[common.AccountID]struct{}, len(raw))
	out := make([]common.AccountID, 0, len(raw))
	hasPrecompile := false
	for _, item := range raw {
		addr, err := parseCompatibleAddress(item)
		if err != nil {
			return nil, false, &invalidParamsError{message: fmt.Sprintf("trace_filter: invalid %s %q: %v", field, item, err)}
		}
		id := addr.AccountID()
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
		if _, isPC := common.IsKnownPrecompileAccountID(id); isPC {
			hasPrecompile = true
		}
	}
	return out, hasPrecompile, nil
}

func accountIDFromHexAddress(s string) (common.AccountID, bool) {
	if s == "" {
		return common.AccountID{}, false
	}
	addr, err := parseCompatibleAddress(s)
	if err != nil {
		return common.AccountID{}, false
	}
	return addr.AccountID(), true
}

func flatFrameMatchesAddressFilter(f tracers.FlatCallFrame, fromSet, toSet map[common.AccountID]struct{}) bool {
	if len(fromSet) > 0 {
		var fromID common.AccountID
		var ok bool
		if f.Type == "suicide" {
			fromID, ok = accountIDFromHexAddress(f.Action.Address)
		} else {
			fromID, ok = accountIDFromHexAddress(f.Action.From)
		}
		if !ok {
			return false
		}
		if _, match := fromSet[fromID]; !match {
			return false
		}
	}
	if len(toSet) > 0 {
		var toID common.AccountID
		var ok bool
		switch f.Type {
		case "suicide":
			toID, ok = accountIDFromHexAddress(f.Action.RefundAddress)
		case "create":
			if f.Result != nil && f.Result.Address != "" {
				toID, ok = accountIDFromHexAddress(f.Result.Address)
			}
		default:
			toID, ok = accountIDFromHexAddress(f.Action.To)
		}
		if !ok {
			return false
		}
		if _, match := toSet[toID]; !match {
			return false
		}
	}
	return true
}

func (t *TraceAPI) traceSingleTxFlat(ctx context.Context, block *types.Block, txIndex int, includePrecompiles bool) ([]tracers.FlatCallFrame, error) {
	txs := block.Transactions()
	if txIndex < 0 || txIndex >= len(txs) || txs[txIndex] == nil {
		return nil, nil
	}
	tx := txs[txIndex]
	blockHash := hexHash(types.CanonicalJavaBlockHash(block))
	blockNum := block.Number()
	hash := types.CanonicalJavaTransactionHash(tx)
	txHash := hexHash(hash)
	txPos := uint64(txIndex)

	if !isVMTransaction(tx.Proto()) {
		if frame, ok := nativeTransferFlatFrame(tx.Proto()); ok {
			return stampFlatTraceMetadata([]tracers.FlatCallFrame{frame}, blockHash, blockNum, txHash, txPos), nil
		}
		return nil, nil
	}
	cfg := parityFlatTraceConfigWithPrecompiles(includePrecompiles)
	var (
		raw interface{}
		err error
	)
	if t.traceResolved != nil {
		raw, err = t.traceResolved.TraceResolvedTransactionContext(ctx, hash, block, txIndex, cfg)
	} else {
		raw, err = t.backend.TraceTransactionContext(ctx, hash, cfg)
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

// Filter serves Parity/Erigon trace_filter using the unified CallTraces
// inverted index (supporting both regular addresses and precompile targets via
// IncludePrecompiles).
func (t *TraceAPI) Filter(ctx context.Context, args TraceFilterArgs) ([]tracers.FlatCallFrame, error) {
	head := t.backend.BlockNumber()
	fromBlock := uint64(0)
	if args.FromBlock != nil && strings.TrimSpace(*args.FromBlock) != "" {
		n, _, err := resolveBlockTagForBackend(*args.FromBlock, t.backend)
		if err != nil {
			return nil, wrapBlockTagError("trace_filter: invalid fromBlock: ", err)
		}
		fromBlock = n
	}
	toBlock := head
	if args.ToBlock != nil && strings.TrimSpace(*args.ToBlock) != "" {
		n, _, err := resolveBlockTagForBackend(*args.ToBlock, t.backend)
		if err != nil {
			return nil, wrapBlockTagError("trace_filter: invalid toBlock: ", err)
		}
		toBlock = n
	}
	if toBlock > head {
		toBlock = head
	}
	if toBlock < fromBlock {
		return []tracers.FlatCallFrame{}, nil
	}

	fromAddrs, _, err := parseAddressFilterList(args.FromAddress, "fromAddress")
	if err != nil {
		return nil, err
	}
	toAddrs, toHasPrecompile, err := parseAddressFilterList(args.ToAddress, "toAddress")
	if err != nil {
		return nil, err
	}

	includePrecompiles := false
	if args.IncludePrecompiles != nil {
		includePrecompiles = *args.IncludePrecompiles
	} else if toHasPrecompile {
		// Automatically enable precompile frame inclusion when the caller
		// explicitly filters by a canonical precompile target address.
		includePrecompiles = true
	}

	var after uint64
	if args.After != nil {
		after = *args.After
		if after > traceFilterMaxAfter {
			return nil, &invalidParamsError{message: fmt.Sprintf("trace_filter: after (%d) exceeds limit %d", after, traceFilterMaxAfter)}
		}
	}
	count := uint64(traceFilterDefaultCount)
	if args.Count != nil {
		count = *args.Count
		if count == 0 {
			return []tracers.FlatCallFrame{}, nil
		}
		if count > traceFilterMaxCount {
			return nil, &invalidParamsError{message: fmt.Sprintf("trace_filter: count (%d) exceeds limit %d", count, traceFilterMaxCount)}
		}
	}

	fromSet := make(map[common.AccountID]struct{}, len(fromAddrs))
	for _, id := range fromAddrs {
		fromSet[id] = struct{}{}
	}
	toSet := make(map[common.AccountID]struct{}, len(toAddrs))
	for _, id := range toAddrs {
		toSet[id] = struct{}{}
	}

	// Unfiltered block-range scan: bounded to traceFilterMaxUnfilteredBlocks.
	if len(fromAddrs) == 0 && len(toAddrs) == 0 {
		if toBlock-fromBlock+1 > traceFilterMaxUnfilteredBlocks {
			return nil, &traceLimitError{msg: fmt.Sprintf("trace_filter: unfiltered block range %d exceeds maximum %d blocks", toBlock-fromBlock+1, traceFilterMaxUnfilteredBlocks)}
		}
		var out []tracers.FlatCallFrame
		var skipped uint64
		for blkNum := fromBlock; blkNum <= toBlock; blkNum++ {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			block, err := t.backend.GetBlockByNumber(blkNum)
			if err != nil {
				if blockLookupNotFound(err) {
					continue
				}
				return nil, err
			}
			if block == nil || block.Number() == 0 || len(block.Transactions()) == 0 {
				continue
			}
			for txIdx := range block.Transactions() {
				frames, err := t.traceSingleTxFlat(ctx, block, txIdx, includePrecompiles)
				if err != nil {
					return nil, err
				}
				for _, f := range frames {
					if skipped < after {
						skipped++
						continue
					}
					out = append(out, f)
					if uint64(len(out)) >= count {
						return out, nil
					}
				}
			}
		}
		if out == nil {
			out = []tracers.FlatCallFrame{}
		}
		return out, nil
	}

	// Address-filtered path: query unified CallTraces inverted index (fail-closed).
	ctBackend, ok := t.backend.(CallTraceBackend)
	if !ok {
		return nil, &invalidParamsError{message: "trace_filter: call-trace index backend unavailable"}
	}
	toRole := rawdb.CallTraceRoleTo
	if includePrecompiles {
		toRole |= rawdb.CallTraceRolePrecompile
	}
	candidates, truncated, err := ctBackend.FindCallTraceCandidates(
		ctx,
		fromAddrs,
		toAddrs,
		rawdb.CallTraceRoleFrom,
		toRole,
		fromBlock,
		toBlock,
		false,
		0,
		false,
		traceFilterMaxReplayTxs,
	)
	if err != nil {
		return nil, err
	}
	if len(candidates) == 0 {
		return []tracers.FlatCallFrame{}, nil
	}

	// Load unique blocks referenced by candidates.
	blocksByNum := make(map[uint64]*types.Block)
	for _, c := range candidates {
		if _, loaded := blocksByNum[c.BlockNum]; loaded {
			continue
		}
		blk, err := t.backend.GetBlockByNumber(c.BlockNum)
		if err != nil {
			return nil, err
		}
		blocksByNum[c.BlockNum] = blk
	}

	// Replay candidates concurrently (up to traceFilterReplayConcurrency) while
	// preserving deterministic ascending (blockNum, txIndex) order.
	type txReplayRes struct {
		frames []tracers.FlatCallFrame
		err    error
	}
	results := make([]txReplayRes, len(candidates))
	sem := make(chan struct{}, traceFilterReplayConcurrency)
	var wg sync.WaitGroup
	replayCtx, cancelReplay := context.WithCancel(ctx)
	defer cancelReplay()

	for i, cand := range candidates {
		wg.Add(1)
		go func(idx int, hit rawdb.CallTraceHit) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-replayCtx.Done():
				results[idx].err = replayCtx.Err()
				return
			}
			blk := blocksByNum[hit.BlockNum]
			if blk == nil {
				return
			}
			frames, err := t.traceSingleTxFlat(replayCtx, blk, int(hit.TxIndex), includePrecompiles)
			if err != nil {
				results[idx].err = err
				cancelReplay()
				return
			}
			results[idx].frames = frames
		}(i, cand)
	}
	wg.Wait()

	var out []tracers.FlatCallFrame
	var skipped uint64
	for _, r := range results {
		if r.err != nil {
			return nil, r.err
		}
		for _, f := range r.frames {
			if !flatFrameMatchesAddressFilter(f, fromSet, toSet) {
				continue
			}
			if skipped < after {
				skipped++
				continue
			}
			out = append(out, f)
			if uint64(len(out)) >= count {
				return out, nil
			}
		}
	}
	if truncated && uint64(len(out)) < count {
		return nil, &traceLimitError{msg: fmt.Sprintf("trace_filter: candidate set exceeded %d transactions before filling count=%d; narrow block range or address filter", traceFilterMaxReplayTxs, count)}
	}
	if out == nil {
		out = []tracers.FlatCallFrame{}
	}
	return out, nil
}

// Get serves Parity/Erigon trace_get: returns the single flat trace frame at
// the given traceAddress path inside txHash, or null if not found.
func (t *TraceAPI) Get(ctx context.Context, hashHex string, indices []json.RawMessage) (*tracers.FlatCallFrame, error) {
	want := make([]int, len(indices))
	for i, raw := range indices {
		var s string
		if err := json.Unmarshal(raw, &s); err == nil {
			s = strings.TrimSpace(s)
			v, err := strconv.ParseUint(strings.TrimPrefix(strings.TrimPrefix(s, "0x"), "0X"), 16, 31)
			if err != nil {
				vDec, decErr := strconv.ParseUint(s, 10, 31)
				if decErr != nil {
					return nil, &invalidParamsError{message: fmt.Sprintf("trace_get: invalid index %q", s)}
				}
				v = vDec
			}
			want[i] = int(v)
			continue
		}
		var n uint64
		if err := json.Unmarshal(raw, &n); err != nil {
			return nil, &invalidParamsError{message: fmt.Sprintf("trace_get: invalid index at %d", i)}
		}
		want[i] = int(n)
	}

	frames, err := t.Transaction(ctx, hashHex)
	if err != nil || frames == nil {
		return nil, err
	}
	for i := range frames {
		ta := frames[i].TraceAddress
		if len(ta) != len(want) {
			continue
		}
		match := true
		for j := range want {
			if ta[j] != want[j] {
				match = false
				break
			}
		}
		if match {
			res := frames[i]
			return &res, nil
		}
	}
	return nil, nil
}

// CallMany serves Parity/Erigon trace_callMany: executes multiple [callObj, traceTypes]
// simulations sequentially against a single pinned block state so call i+1 sees
// state mutations from calls 0..i.
func (t *TraceAPI) CallMany(ctx context.Context, calls []json.RawMessage, block *blockNumberOrHashArg) ([]*ParityTraceCallResult, error) {
	if len(calls) > traceCallManyMaxCalls {
		return nil, &invalidParamsError{message: fmt.Sprintf("trace_callMany: %d calls exceeds limit %d", len(calls), traceCallManyMaxCalls)}
	}
	pinnedNum, err := resolvePinnedTraceBlock(t.backend, block)
	if err != nil {
		return nil, err
	}
	pinnedArg := &blockNumberOrHashArg{tag: hexUint64(*pinnedNum)}
	if block != nil && block.blockHash != nil {
		pinnedArg.blockHash = block.blockHash
		ctx = WithExpectedBlockHash(ctx, *pinnedNum, *block.blockHash)
	}

	type parsedCall struct {
		args  callArgs
		types []string
		item  TraceCallManyItem
	}
	parsed := make([]parsedCall, 0, len(calls))
	for i, item := range calls {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		var pair []json.RawMessage
		if err := json.Unmarshal(item, &pair); err != nil || len(pair) < 2 {
			return nil, &invalidParamsError{message: fmt.Sprintf("trace_callMany: item %d must be [callObject, traceTypes]", i)}
		}
		var ca callArgs
		if err := json.Unmarshal(pair[0], &ca); err != nil {
			return nil, &invalidParamsError{message: fmt.Sprintf("trace_callMany: item %d callObject: %v", i, err)}
		}
		var typesSlice []string
		if err := json.Unmarshal(pair[1], &typesSlice); err != nil {
			return nil, &invalidParamsError{message: fmt.Sprintf("trace_callMany: item %d traceTypes: %v", i, err)}
		}
		if ca.To == "" {
			return nil, fmt.Errorf("trace_call: 'to' required")
		}
		wantTrace, wantStateDiff, err := parseReplayTraceTypes(typesSlice, "trace_call")
		if err != nil {
			return nil, err
		}
		from, err := ca.sender()
		if err != nil {
			return nil, err
		}
		to, err := parseCompatibleAddress(ca.To)
		if err != nil {
			return nil, err
		}
		callData, err := ca.callData()
		if err != nil {
			return nil, err
		}
		val, err := parseCallValue(ca.Value)
		if err != nil {
			return nil, err
		}
		parsed = append(parsed, parsedCall{
			args:  ca,
			types: typesSlice,
			item: TraceCallManyItem{
				From:          from,
				To:            to,
				Data:          callData,
				Value:         val,
				WantTrace:     wantTrace,
				WantStateDiff: wantStateDiff,
			},
		})
	}

	if manyBackend, ok := t.backend.(TraceCallManyBackend); ok {
		items := make([]TraceCallManyItem, len(parsed))
		for i := range parsed {
			items[i] = parsed[i].item
		}
		rawResults, err := manyBackend.TraceCallManyContext(ctx, items, pinnedNum)
		if err != nil {
			return nil, err
		}
		out := make([]*ParityTraceCallResult, 0, len(rawResults))
		for i, r := range rawResults {
			rendered, err := renderParityTraceCallResult(r.Output, r.TraceRes, r.PrestateDiff, items[i].WantTrace, items[i].WantStateDiff)
			if err != nil {
				return nil, err
			}
			out = append(out, rendered)
		}
		if err := verifyCanonicalBlockHashSelector(t.backend, *pinnedNum, block); err != nil {
			return nil, err
		}
		return out, nil
	}

	out := make([]*ParityTraceCallResult, 0, len(parsed))
	for _, p := range parsed {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		res, err := t.Call(ctx, p.args, p.types, pinnedArg)
		if err != nil {
			return nil, err
		}
		out = append(out, res)
	}
	return out, nil
}

func parseReplayTraceTypes(traceTypes []string, method string) (wantTrace, wantStateDiff bool, err error) {
	if len(traceTypes) == 0 {
		return false, false, &invalidParamsError{message: method + ": at least one trace type is required"}
	}
	for _, typ := range traceTypes {
		switch typ {
		case "trace":
			wantTrace = true
		case "stateDiff":
			wantStateDiff = true
		default:
			return false, false, &invalidParamsError{message: fmt.Sprintf("%s: unsupported trace type %q (supported: trace, stateDiff)", method, typ)}
		}
	}
	return wantTrace, wantStateDiff, nil
}

// ReplayTransaction serves Parity/Erigon trace_replayTransaction.
func (t *TraceAPI) ReplayTransaction(ctx context.Context, hashHex string, traceTypes []string) (*ParityTraceCallResult, error) {
	wantTrace, wantStateDiff, err := parseReplayTraceTypes(traceTypes, "trace_replayTransaction")
	if err != nil {
		return nil, err
	}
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
	return t.replaySingleTransaction(ctx, hash, tx, block, index, wantTrace, wantStateDiff)
}

func (t *TraceAPI) replaySingleTransaction(ctx context.Context, hash common.Hash, tx *corepb.Transaction, block *types.Block, index int, wantTrace, wantStateDiff bool) (*ParityTraceCallResult, error) {
	res := &ParityTraceCallResult{Output: "0x"}
	if !isVMTransaction(tx) {
		if wantTrace {
			if frame, ok := nativeTransferFlatFrame(tx); ok {
				res.Trace = []tracers.FlatCallFrame{frame}
			} else {
				res.Trace = []tracers.FlatCallFrame{}
			}
		}
		if wantStateDiff {
			res.StateDiff = map[string]*ParityStateDiffAccount{}
		}
		return res, nil
	}
	runCfg := func(cfg *tracers.TraceConfig) (interface{}, error) {
		if t.traceResolved != nil {
			return t.traceResolved.TraceResolvedTransactionContext(ctx, hash, block, index, cfg)
		}
		return t.backend.TraceTransactionContext(ctx, hash, cfg)
	}
	if wantTrace {
		raw, err := runCfg(parityFlatTraceConfig())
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
		raw, err := runCfg(parityStateDiffTraceConfig())
		if err != nil {
			return nil, err
		}
		sd, err := convertPrestateDiffToParityStateDiff(raw)
		if err != nil {
			return nil, err
		}
		res.StateDiff = sd
	}
	if res.Output == "0x" {
		if info, err := t.backend.GetTransactionInfo(hash); err == nil && info != nil && len(info.ContractResult) > 0 && len(info.ContractResult[0]) > 0 {
			res.Output = "0x" + hex.EncodeToString(info.ContractResult[0])
		}
	}
	return res, nil
}

// ReplayBlockTransactions serves Parity/Erigon trace_replayBlockTransactions.
func (t *TraceAPI) ReplayBlockTransactions(ctx context.Context, blockParam string, traceTypes []string) ([]*ParityReplayBlockTxResult, error) {
	wantTrace, wantStateDiff, err := parseReplayTraceTypes(traceTypes, "trace_replayBlockTransactions")
	if err != nil {
		return nil, err
	}
	block, err := blockByNumberOrHash(t.backend, blockParam)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, nil
	}
	txs := block.Transactions()
	if len(txs) == 0 || block.Number() == 0 {
		return []*ParityReplayBlockTxResult{}, nil
	}

	var traceResults []BlockTraceResult
	var diffResults []BlockTraceResult
	hasVM := false
	for _, tx := range txs {
		if tx != nil && isVMTransaction(tx.Proto()) {
			hasVM = true
			break
		}
	}
	if hasVM {
		if wantTrace {
			traceResults, err = t.backend.TraceBlockContext(ctx, block, parityFlatTraceConfig())
			if err != nil {
				return nil, err
			}
		}
		if wantStateDiff {
			diffResults, err = t.backend.TraceBlockContext(ctx, block, parityStateDiffTraceConfig())
			if err != nil {
				return nil, err
			}
		}
	}

	var infos []*corepb.TransactionInfo
	if hasVM && !wantTrace {
		infos, err = t.backend.GetTransactionInfoByBlockNum(block.Number())
		if err != nil {
			return nil, err
		}
	}
	out := make([]*ParityReplayBlockTxResult, 0, len(txs))
	for i, tx := range txs {
		if tx == nil {
			continue
		}
		txHash := hexHash(types.CanonicalJavaTransactionHash(tx))
		item := &ParityReplayBlockTxResult{
			Output:          "0x",
			TransactionHash: txHash,
		}
		if !isVMTransaction(tx.Proto()) {
			if wantTrace {
				if frame, ok := nativeTransferFlatFrame(tx.Proto()); ok {
					item.Trace = []tracers.FlatCallFrame{frame}
				} else {
					item.Trace = []tracers.FlatCallFrame{}
				}
			}
			if wantStateDiff {
				item.StateDiff = map[string]*ParityStateDiffAccount{}
			}
			out = append(out, item)
			continue
		}
		if !wantTrace && i < len(infos) && len(infos[i].GetContractResult()) > 0 {
			if err := validateTransactionInfoID(types.CanonicalJavaTransactionHash(tx), infos[i], "trace_replayBlockTransactions"); err != nil {
				return nil, err
			}
			item.Output = hexBytes(infos[i].ContractResult[0])
		}
		if wantTrace && i < len(traceResults) {
			if traceResults[i].Error != "" {
				return nil, errors.New(traceResults[i].Error)
			}
			frames, err := extractFlatCallFrames(traceResults[i].Result)
			if err != nil {
				return nil, err
			}
			item.Trace = frames
			if len(frames) > 0 && frames[0].Result != nil && frames[0].Result.Output != "" {
				item.Output = frames[0].Result.Output
			}
		}
		if wantStateDiff && i < len(diffResults) {
			if diffResults[i].Error != "" {
				return nil, errors.New(diffResults[i].Error)
			}
			sd, err := convertPrestateDiffToParityStateDiff(diffResults[i].Result)
			if err != nil {
				return nil, err
			}
			item.StateDiff = sd
		}
		out = append(out, item)
	}
	return out, nil
}
