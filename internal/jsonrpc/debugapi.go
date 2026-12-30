package jsonrpc

import (
	"context"
	"fmt"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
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
// required. The optional EIP-1898 block selector (default "latest", supporting
// string tags/hex numbers or {"blockNumber":...} / {"blockHash":...} objects)
// selects head vs an archive block; config selects the tracer and struct-log
// toggles (the geth TraceConfig shape). A revert is reported through the tracer
// result, not as a JSON-RPC error.
func (d *DebugAPI) TraceCall(ctx context.Context, tx callArgs, block *blockNumberOrHashArg, config *tracers.TraceConfig) (interface{}, error) {
	if tx.To == "" {
		return nil, fmt.Errorf("debug_traceCall: 'to' required")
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
	blockNumber, err := d.resolveTraceBlock(block)
	if err != nil {
		return nil, err
	}
	if block != nil && block.blockHash != nil && blockNumber != nil {
		ctx = WithExpectedBlockHash(ctx, *blockNumber, *block.blockHash)
	}
	res, err := d.backend.TraceCallContext(ctx, from, &to, callData, val, blockNumber, config)
	if err != nil {
		return nil, err
	}
	if blockNumber != nil {
		if err := verifyCanonicalBlockHashSelector(d.backend, *blockNumber, block); err != nil {
			return nil, err
		}
	}
	return res, nil
}

// TraceTransaction serves debug_traceTransaction: re-execute a historical
// transaction from its parent state with the configured tracer.
func (d *DebugAPI) TraceTransaction(ctx context.Context, hashHex string, config *tracers.TraceConfig) (interface{}, error) {
	hash, err := parseHash32Param(hashHex)
	if err != nil {
		return nil, err
	}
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
	hash, err := parseHash32Param(hashHex)
	if err != nil {
		return nil, err
	}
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

// resolveBlockSelector resolves an optional EIP-1898 block selector (string tag,
// {"blockNumber":...}, or {"blockHash":...}) for tracing endpoints.
func resolveBlockSelector(backend Backend, block *blockNumberOrHashArg) (uint64, bool, error) {
	if block == nil {
		return backend.BlockNumber(), true, nil
	}
	if block.blockHash != nil {
		targetHash := *block.blockHash
		blk, err := backend.GetBlockByHash(targetHash)
		if err != nil {
			if blockLookupNotFound(err) {
				return 0, false, fmt.Errorf("block not found")
			}
			return 0, false, err
		}
		if blk == nil || types.CanonicalJavaBlockHash(blk) != targetHash {
			return 0, false, fmt.Errorf("block not found")
		}
		canon, err := backend.GetBlockByNumber(blk.Number())
		if err != nil {
			if blockLookupNotFound(err) {
				return 0, false, fmt.Errorf("block not found")
			}
			return 0, false, err
		}
		if canon == nil || types.CanonicalJavaBlockHash(canon) != targetHash {
			return 0, false, fmt.Errorf("block %s is not canonical", hexHash(targetHash))
		}
		return blk.Number(), false, nil
	}
	return resolveBlockTagForBackend(block.tag, backend)
}

// verifyCanonicalBlockHashSelector re-checks after a height-indexed archive
// trace that a blockHash selector still maps to the same canonical block.
func verifyCanonicalBlockHashSelector(backend Backend, blockNum uint64, block *blockNumberOrHashArg) error {
	if block == nil || block.blockHash == nil {
		return nil
	}
	targetHash := *block.blockHash
	canon, err := backend.GetBlockByNumber(blockNum)
	return verifyCanonicalBlockLookup(targetHash, canon, err)
}

func verifyCanonicalBlockLookup(targetHash common.Hash, canon *types.Block, err error) error {
	if err != nil {
		if blockLookupNotFound(err) {
			return fmt.Errorf("block %s is no longer canonical", hexHash(targetHash))
		}
		return err
	}
	if canon == nil || types.CanonicalJavaBlockHash(canon) != targetHash {
		return fmt.Errorf("block %s is no longer canonical", hexHash(targetHash))
	}
	return nil
}

// resolveTraceBlock maps an EIP-1898 block selector to a *uint64 block number:
// a nil tag or "latest" selects head (nil); "finalized"
// resolves to the latest solidified block; canonical block hashes and explicit
// heights resolve to their concrete block number.
func (d *DebugAPI) resolveTraceBlock(block *blockNumberOrHashArg) (*uint64, error) {
	if block == nil {
		return nil, nil
	}
	if block.blockHash != nil {
		num, _, err := resolveBlockSelector(d.backend, block)
		if err != nil {
			return nil, err
		}
		return &num, nil
	}
	num, kind, err := parseBlockTag(block.tag)
	if err != nil {
		return nil, err
	}
	switch kind {
	case blockTagLatest:
		return nil, nil
	case blockTagFinalized:
		solid, err := solidifiedBlockNumStrict(d.backend)
		if err != nil {
			return nil, err
		}
		return &solid, nil
	default:
		return &num, nil
	}
}

type expectedBlockHashContextKey struct{}

type expectedBlockHashBinding struct {
	blockNum  uint64
	blockHash common.Hash
}

// WithExpectedBlockHash binds an EIP-1898 blockHash selector (height + canonical
// Java BlockID) to ctx so archive backend calls verify the pinned snapshot
// against the exact requested block before executing.
func WithExpectedBlockHash(ctx context.Context, blockNum uint64, blockHash common.Hash) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, expectedBlockHashContextKey{}, expectedBlockHashBinding{
		blockNum:  blockNum,
		blockHash: blockHash,
	})
}

// ExpectedBlockHashFromContext returns the EIP-1898 expected block binding
// attached via WithExpectedBlockHash, if any.
func ExpectedBlockHashFromContext(ctx context.Context) (uint64, common.Hash, bool) {
	if ctx == nil {
		return 0, common.Hash{}, false
	}
	b, ok := ctx.Value(expectedBlockHashContextKey{}).(expectedBlockHashBinding)
	if !ok {
		return 0, common.Hash{}, false
	}
	return b.blockNum, b.blockHash, true
}
