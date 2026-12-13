package jsonrpc

import (
	"context"
	"fmt"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/vm/tracers"
)

// DebugAPI implements the geth-compatible "debug" JSON-RPC namespace
// (debug_traceCall, debug_traceTransaction, debug_traceBlockByNumber, and
// debug_traceBlockByHash) on the reflection-based internal/rpc framework.
// Method names map by the framework's first-letter lowering: TraceCall ->
// debug_traceCall, TraceBlockByNumber -> debug_traceBlockByNumber, etc.
//
// NOTE: distinct from internal/debugapi, which is the pprof HTTP server — this
// is the JSON-RPC tracing namespace.
type DebugAPI struct {
	backend Backend
}

// NewDebugAPI builds a DebugAPI over the given backend.
func NewDebugAPI(backend Backend) *DebugAPI {
	return &DebugAPI{backend: backend}
}

// TraceCall serves debug_traceCall: a read-only traced execution. 'to' is
// required. The optional block tag (default "latest") selects head vs an
// archive block; config selects the tracer and struct-log toggles (the geth
// TraceConfig shape). A revert is reported through the tracer result, not as a
// JSON-RPC error.
func (d *DebugAPI) TraceCall(ctx context.Context, tx callArgs, block *string, config *tracers.TraceConfig) (interface{}, error) {
	if tx.To == "" {
		return nil, fmt.Errorf("debug_traceCall: 'to' required")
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
	val, err := parseCallValue(tx.Value)
	if err != nil {
		return nil, err
	}
	blockNumber, err := d.resolveTraceBlock(block)
	if err != nil {
		return nil, err
	}
	return d.backend.TraceCallContext(ctx, from, &to, callData, val, blockNumber, config)
}

// TraceTransaction serves debug_traceTransaction: re-execute a historical
// transaction from its parent state with the configured tracer.
func (d *DebugAPI) TraceTransaction(ctx context.Context, hashHex string, config *tracers.TraceConfig) (interface{}, error) {
	var hash common.Hash
	copy(hash[:], common.FromHex(hashHex))
	return d.backend.TraceTransactionContext(ctx, hash, config)
}

// TraceBlockByNumber serves debug_traceBlockByNumber by resolving the selected
// canonical block and delegating whole-block replay to the backend.
func (d *DebugAPI) TraceBlockByNumber(ctx context.Context, blockParam string, config *tracers.TraceConfig) ([]BlockTraceResult, error) {
	block, err := blockByNumberOrHash(d.backend, blockParam)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, fmt.Errorf("block not found")
	}
	return d.backend.TraceBlockContext(ctx, block, config)
}

// TraceBlockByHash serves debug_traceBlockByHash by resolving the block through
// the archive-aware hash lookup path and delegating whole-block replay.
func (d *DebugAPI) TraceBlockByHash(ctx context.Context, hashHex string, config *tracers.TraceConfig) ([]BlockTraceResult, error) {
	var hash common.Hash
	copy(hash[:], common.FromHex(hashHex))
	block, err := d.backend.GetBlockByHash(hash)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, fmt.Errorf("block not found")
		}
		return nil, err
	}
	if block == nil {
		return nil, fmt.Errorf("block not found")
	}
	return d.backend.TraceBlockContext(ctx, block, config)
}

// resolveTraceBlock maps a block tag to a *uint64 block number: a nil/empty tag
// or "latest"/"pending" selects head (nil); "finalized" resolves to the latest
// solidified block; otherwise the parsed number.
func (d *DebugAPI) resolveTraceBlock(block *string) (*uint64, error) {
	if block == nil || *block == "" {
		return nil, nil
	}
	num, kind, err := parseBlockTag(*block)
	if err != nil {
		return nil, err
	}
	switch kind {
	case blockTagLatest:
		return nil, nil
	case blockTagFinalized:
		solid := d.backend.SolidifiedBlockNum()
		return &solid, nil
	default:
		return &num, nil
	}
}
