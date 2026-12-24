package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

const (
	eventLogIdentityMaxBytes  = 32 << 20
	eventLogIdentityMaxBlocks = 65536
	// Charge identity fields and a conservative fixed map entry allowance in
	// addition to exact owned transaction-hash bytes. No bodies/logs are kept.
	eventLogIdentityBlockCharge = 160
)

type eventLogChainIdentity struct {
	bodyDigest   [sha256.Size]byte
	blockHash    common.Hash
	transactions []common.Hash
}

// This cache lives for exactly one two-pass build. It never grants authority
// to an old canonical block: a hit must match the complete raw body digest
// read again from storage, and receipts retain strict decoding/coverage checks.
// It avoids repeated protobuf allocation and transaction hashing without a
// second body spool, a cross-build cache, or assumptions about reorg timing.
type eventLogChainIdentityCache struct {
	blocks    map[uint64]eventLogChainIdentity
	bytes     uint64
	maxBytes  uint64
	maxBlocks int
}

func newEventLogChainIdentityCache() *eventLogChainIdentityCache {
	return &eventLogChainIdentityCache{blocks: make(map[uint64]eventLogChainIdentity), maxBytes: eventLogIdentityMaxBytes, maxBlocks: eventLogIdentityMaxBlocks}
}

func (c *eventLogChainIdentityCache) put(number uint64, identity eventLogChainIdentity) {
	if c == nil || len(c.blocks) >= c.maxBlocks {
		return
	}
	if _, exists := c.blocks[number]; exists {
		return
	}
	charge := uint64(len(identity.transactions))*common.HashLength + eventLogIdentityBlockCharge
	if c.bytes > c.maxBytes || charge > c.maxBytes-c.bytes {
		return
	}
	c.blocks[number] = identity
	c.bytes += charge
}

func (r eventLogV3ChainReader) readBlock(number uint64) (eventLogChainIdentity, []*corepb.TransactionInfo, error) {
	var identity eventLogChainIdentity
	if r.identities != nil {
		if cached, exists := r.identities.blocks[number]; exists {
			data, ok, err := rawdb.ReadBlockRawStrict(r.chain, number)
			if err != nil {
				return identity, nil, err
			}
			if !ok {
				return identity, nil, fmt.Errorf("snapshots: missing block %d during V4 event-log build", number)
			}

			if sha256.Sum256(data) != cached.bodyDigest {
				return identity, nil, fmt.Errorf("snapshots: event-log source block %d changed between passes", number)
			}
			infos, _, err := rawdb.ReadTransactionInfosByBlockStrict(r.chain, number)
			if err != nil {
				return identity, nil, err
			}
			// Strict decoding already checks nil rows, block numbers and ID
			// lengths. The first pass validated every canonical transaction;
			// the digest above proves those same transactions still apply.
			if number != 0 || len(infos) != 0 {
				if len(infos) != len(cached.transactions) {
					return identity, nil, fmt.Errorf("%w for block %d during V4 cached event-log build: have %d entries for %d transactions", rawdb.ErrIncompleteTransactionInfoCoverage, number, len(infos), len(cached.transactions))
				}
				for i, info := range infos {
					if len(info.Id) != 0 && !bytes.Equal(info.Id, cached.transactions[i][:]) {
						return identity, nil, fmt.Errorf("snapshots: transaction info id does not match cached canonical transaction at block %d index %d", number, i)
					}
				}
			}
			return cached, infos, nil
		}
	}
	data, blockHash, txHashes, infos, ok, err := rawdb.ReadBlockIdentityAndTransactionInfosStrict(r.chain, number)
	if err != nil {
		return identity, nil, err
	}
	if !ok {
		return identity, nil, fmt.Errorf("snapshots: missing block %d during V4 event-log build", number)
	}
	if err := rawdb.ValidateTransactionInfosForHashes(number, txHashes, infos, "V4 event-log segment build"); err != nil {
		return identity, nil, err
	}
	identity.blockHash = blockHash
	identity.transactions = txHashes
	if r.identities != nil {
		identity.bodyDigest = sha256.Sum256(data)
		r.identities.put(number, identity)
	}
	return identity, infos, nil
}

const (
	eventLogTxHashFreezerFrameBlocks      = 64
	eventLogTxHashMaxWorkers              = 8
	eventLogBlockTimestampCacheMaxEntries = 4096
)

type eventLogBlockTimestampKey struct {
	blockNum  uint64
	blockHash common.Hash
}

// ChainDBEventLogTxHashResolver is a freezer-aware EventLogTxHashResolver
// backed by *rawdb.ChainDB. In addition to resolving canonical transaction
// hashes from raw block wire bytes, it maintains a bounded thread-safe cache of
// verified (blockNum, blockHash) -> millisecond timestamps so downstream RPC
// formatters can avoid a redundant second raw block read per block.
type ChainDBEventLogTxHashResolver struct {
	chain *rawdb.ChainDB

	tsMu      sync.RWMutex
	tsCache   map[eventLogBlockTimestampKey]int64
	tsRing    []eventLogBlockTimestampKey
	tsRingPos int
}

// NewChainDBEventLogTxHashResolver returns a freezer-aware EventLogTxHashResolver
// backed by chain. It groups requested blocks by 64-block ancient freezer frames,
// parses only requested transaction hashes plus the canonical BlockHeader via
// types.ExtractSelectedTxHashesWithHeader, and strictly verifies both block
// number and expected BlockHash before trusting any returned hash or caching
// the header's millisecond timestamp.
func NewChainDBEventLogTxHashResolver(chain *rawdb.ChainDB) *ChainDBEventLogTxHashResolver {
	return &ChainDBEventLogTxHashResolver{chain: chain}
}

func (r *ChainDBEventLogTxHashResolver) cacheBlockTimestamp(blockNum uint64, blockHash common.Hash, tsMs int64) {
	if r == nil || blockHash == (common.Hash{}) {
		return
	}
	key := eventLogBlockTimestampKey{blockNum: blockNum, blockHash: blockHash}
	r.tsMu.Lock()
	if r.tsCache == nil {
		r.tsCache = make(map[eventLogBlockTimestampKey]int64, 256)
	}
	if _, exists := r.tsCache[key]; exists {
		r.tsCache[key] = tsMs
		r.tsMu.Unlock()
		return
	}
	if len(r.tsRing) < eventLogBlockTimestampCacheMaxEntries {
		r.tsRing = append(r.tsRing, key)
	} else {
		delete(r.tsCache, r.tsRing[r.tsRingPos])
		r.tsRing[r.tsRingPos] = key
		r.tsRingPos = (r.tsRingPos + 1) % eventLogBlockTimestampCacheMaxEntries
	}
	r.tsCache[key] = tsMs
	r.tsMu.Unlock()
}

// LookupBlockTimestampMs returns the cached canonical block millisecond
// timestamp for the exact verified (blockNum, blockHash) pair, or (0, false) on
// a cache miss or zero blockHash.
func (r *ChainDBEventLogTxHashResolver) LookupBlockTimestampMs(blockNum uint64, blockHash common.Hash) (int64, bool) {
	if r == nil || blockHash == (common.Hash{}) {
		return 0, false
	}
	r.tsMu.RLock()
	tsMs, ok := r.tsCache[eventLogBlockTimestampKey{blockNum: blockNum, blockHash: blockHash}]
	r.tsMu.RUnlock()
	return tsMs, ok
}

type chainDBTxHashFrameReq struct {
	blockNum  uint64
	blockHash common.Hash
	txIndices []uint64
}

type chainDBTxHashBlockRes struct {
	blockNum uint64
	hashes   map[uint64]common.Hash
}

func (r *ChainDBEventLogTxHashResolver) ResolveBlockTxHashes(ctx context.Context, requests []EventLogBlockTxHashRequest) (map[uint64]map[uint64]common.Hash, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(requests) == 0 {
		return map[uint64]map[uint64]common.Hash{}, nil
	}
	if r == nil || r.chain == nil {
		return nil, errors.New("snapshots: event-log txHash resolver has nil chain database")
	}

	// Merge and validate requests per blockNum so duplicate block entries never
	// double-read, zero expected blockHashes are rejected whenever txIndices
	// are requested, and conflicting expected blockHashes fail closed immediately.
	byBlock := make(map[uint64]*chainDBTxHashFrameReq, len(requests))
	for _, req := range requests {
		if len(req.TxIndices) > 0 && req.BlockHash == (common.Hash{}) {
			return nil, fmt.Errorf("snapshots: event-log txHash resolver requires non-zero expected block hash for block %d", req.BlockNum)
		}
		existing, ok := byBlock[req.BlockNum]
		if !ok {
			copied := append([]uint64(nil), req.TxIndices...)
			byBlock[req.BlockNum] = &chainDBTxHashFrameReq{
				blockNum:  req.BlockNum,
				blockHash: req.BlockHash,
				txIndices: copied,
			}
			continue
		}
		if existing.blockHash != req.BlockHash {
			return nil, fmt.Errorf("snapshots: conflicting expected block hashes for block %d (%x vs %x)", req.BlockNum, existing.blockHash, req.BlockHash)
		}
		existing.txIndices = append(existing.txIndices, req.TxIndices...)
	}

	frameMap := make(map[uint64][]*chainDBTxHashFrameReq, len(byBlock))
	for blockNum, req := range byBlock {
		frameID := blockNum / eventLogTxHashFreezerFrameBlocks
		frameMap[frameID] = append(frameMap[frameID], req)
	}
	frameIDs := make([]uint64, 0, len(frameMap))
	for frameID, reqs := range frameMap {
		if len(reqs) > 1 {
			sort.Slice(reqs, func(i, j int) bool { return reqs[i].blockNum < reqs[j].blockNum })
			frameMap[frameID] = reqs
		}
		frameIDs = append(frameIDs, frameID)
	}
	if len(frameIDs) > 1 {
		sort.Slice(frameIDs, func(i, j int) bool { return frameIDs[i] < frameIDs[j] })
	}

	resolveBlock := func(callCtx context.Context, req *chainDBTxHashFrameReq) (map[uint64]common.Hash, error) {
		if err := callCtx.Err(); err != nil {
			return nil, err
		}
		if len(req.txIndices) == 0 {
			return map[uint64]common.Hash{}, nil
		}
		if req.blockHash == (common.Hash{}) {
			return nil, fmt.Errorf("snapshots: event-log txHash resolver requires non-zero expected block hash for block %d", req.blockNum)
		}
		raw, ok, err := rawdb.ReadBlockRawStrict(r.chain, req.blockNum)
		if err != nil {
			return nil, fmt.Errorf("snapshots: event-log txHash resolver read raw block %d: %w", req.blockNum, err)
		}
		if !ok || len(raw) == 0 {
			return nil, fmt.Errorf("snapshots: event-log txHash resolver missing raw block %d", req.blockNum)
		}
		extracted, err := types.ExtractSelectedTxHashesWithHeader(callCtx, raw, req.txIndices)
		if err != nil {
			return nil, fmt.Errorf("snapshots: event-log txHash resolver extract tx hashes for block %d: %w", req.blockNum, err)
		}
		if extracted.BlockNum != req.blockNum {
			return nil, fmt.Errorf("snapshots: event-log txHash resolver block number mismatch at %d: raw block header reports %d", req.blockNum, extracted.BlockNum)
		}
		if extracted.BlockHash == (common.Hash{}) {
			return nil, fmt.Errorf("snapshots: event-log txHash resolver missing block header hash at block %d", req.blockNum)
		}
		if extracted.BlockHash != req.blockHash {
			return nil, fmt.Errorf("snapshots: event-log txHash resolver block hash mismatch at block %d: got %x want %x", req.blockNum, extracted.BlockHash, req.blockHash)
		}
		r.cacheBlockTimestamp(req.blockNum, extracted.BlockHash, extracted.Timestamp)
		return extracted.TxHashes, nil
	}

	// Single-frame fast path: resolve inline with zero goroutine overhead.
	if len(frameIDs) == 1 {
		reqs := frameMap[frameIDs[0]]
		out := make(map[uint64]map[uint64]common.Hash, len(reqs))
		for _, req := range reqs {
			hashes, err := resolveBlock(ctx, req)
			if err != nil {
				return nil, err
			}
			out[req.blockNum] = hashes
		}
		return out, nil
	}

	// Multi-frame bounded parallel pool: each worker owns whole 64-block frames.
	workers := min(eventLogTxHashMaxWorkers, len(frameIDs))
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	groupResults := make([][]chainDBTxHashBlockRes, len(frameIDs))
	jobs := make(chan int, len(frameIDs))
	for i := range frameIDs {
		jobs <- i
	}
	close(jobs)

	var firstErr error
	var errOnce sync.Once
	setErr := func(err error) {
		if err == nil {
			return
		}
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if err := workCtx.Err(); err != nil {
					return
				}
				reqs := frameMap[frameIDs[idx]]
				resSlice := make([]chainDBTxHashBlockRes, 0, len(reqs))
				for _, req := range reqs {
					hashes, err := resolveBlock(workCtx, req)
					if err != nil {
						setErr(err)
						return
					}
					resSlice = append(resSlice, chainDBTxHashBlockRes{
						blockNum: req.blockNum,
						hashes:   hashes,
					})
				}
				groupResults[idx] = resSlice
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	out := make(map[uint64]map[uint64]common.Hash, len(byBlock))
	for _, resSlice := range groupResults {
		for _, res := range resSlice {
			out[res.blockNum] = res.hashes
		}
	}
	return out, nil
}
