package core

import (
	"context"
	"errors"
	"fmt"
	"sync"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

const solidifiedHeaderCacheSlots = 4096

type solidifiedHeaderEntry struct {
	blockNum uint64
	valid    bool
	block    *types.Block
}

// solidifiedHeaderCache is a bounded in-memory ring of header-only *types.Block
// objects for finalized (<= latest_solidified_block_num) blocks. It eliminates
// repeated ancient reads and 400-tx protobuf decoding on repeated historical
// eth_call and debug_traceCall queries.
type solidifiedHeaderCache struct {
	mu      sync.RWMutex
	entries [solidifiedHeaderCacheSlots]solidifiedHeaderEntry
}

func (c *solidifiedHeaderCache) reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	clear(c.entries[:])
	c.mu.Unlock()
}

func (c *solidifiedHeaderCache) get(blockNum uint64) (*types.Block, bool) {
	if c == nil {
		return nil, false
	}
	slot := blockNum & (solidifiedHeaderCacheSlots - 1)
	c.mu.RLock()
	ent := c.entries[slot]
	c.mu.RUnlock()
	if !ent.valid || ent.blockNum != blockNum || ent.block == nil {
		return nil, false
	}
	return ent.block, true
}

func (c *solidifiedHeaderCache) put(blockNum uint64, block *types.Block) {
	if c == nil || block == nil {
		return
	}
	// Pre-compute hash once so concurrent readers never contend on hashMu.
	_ = block.Hash()
	slot := blockNum & (solidifiedHeaderCacheSlots - 1)
	c.mu.Lock()
	c.entries[slot] = solidifiedHeaderEntry{
		blockNum: blockNum,
		valid:    true,
		block:    block,
	}
	c.mu.Unlock()
}

type archiveBatchContextKey struct{}

type sharedArchiveBaseSnapshot struct {
	snapshot    *blockbuffer.ReadSnapshot
	headNum     uint64
	headRoot    tcommon.Hash
	coldHistory state.StateDomainChangeColdHistory
	solidified  uint64
	closeFn     func()
}

type archiveBatchSharedState struct {
	mu         sync.Mutex
	closed     bool
	refs       int
	base       *sharedArchiveBaseSnapshot
	requiredOK map[uint64]struct{}
}

func archiveBatchFromContext(ctx context.Context) *archiveBatchSharedState {
	if ctx == nil {
		return nil
	}
	st, _ := ctx.Value(archiveBatchContextKey{}).(*archiveBatchSharedState)
	return st
}

func (s *archiveBatchSharedState) close() {
	if s == nil {
		return
	}
	var closeFn func()
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		if s.refs == 0 && s.base != nil {
			closeFn = s.base.closeFn
			s.base = nil
		}
	}
	s.mu.Unlock()
	if closeFn != nil {
		closeFn()
	}
}

func (s *archiveBatchSharedState) releaseRef() {
	if s == nil {
		return
	}
	var closeFn func()
	s.mu.Lock()
	if s.refs > 0 {
		s.refs--
	}
	if s.closed && s.refs == 0 && s.base != nil {
		closeFn = s.base.closeFn
		s.base = nil
	}
	s.mu.Unlock()
	if closeFn != nil {
		closeFn()
	}
}

// BeginBatchContext scopes a single shared MVCC archive snapshot across all
// read-only historical items in a JSON-RPC batch, releasing the pinned Pebble
// snapshot and cold manifest lease when the batch completes.
func (b *TronBackend) BeginBatchContext(ctx context.Context) (context.Context, func()) {
	if ctx == nil {
		ctx = context.Background()
	}
	st := &archiveBatchSharedState{}
	return context.WithValue(ctx, archiveBatchContextKey{}, st), st.close
}

func (b *TronBackend) captureSharedArchiveBase(ctx context.Context, requiredBlock uint64) (*sharedArchiveBaseSnapshot, bool, error) {
	if b == nil || b.chain == nil || b.chain.buffer == nil || b.chain.historyStaging.Load() != nil {
		return nil, false, nil
	}
	if err := lockRWMutexReadContext(ctx, &b.chain.archiveSnapshotMu); err != nil {
		return nil, true, err
	}
	if b.chain.closed.Load() {
		b.chain.archiveSnapshotMu.RUnlock()
		return nil, true, ErrBlockChainClosed
	}
	if errPtr := b.chain.commitErr.Load(); errPtr != nil {
		b.chain.archiveSnapshotMu.RUnlock()
		return nil, true, fmt.Errorf("settle archive state snapshot: %w", *errPtr)
	}
	peekHead := b.chain.archiveReadableHead()
	if peekHead == nil {
		b.chain.archiveSnapshotMu.RUnlock()
		return nil, true, errors.New("archive state head is unavailable")
	}
	if requiredBlock > peekHead.Number() && b.chain.commitPending != nil {
		b.chain.archiveSnapshotMu.RUnlock()
		return nil, false, nil
	}
	var capturedHead *types.Block
	snapshot, headNum, snapshotErr := b.chain.buffer.NewReadSnapshotThroughDynamic(func() (uint64, bool) {
		h := b.chain.archiveReadableHead()
		if h == nil {
			return 0, false
		}
		capturedHead = h
		return h.Number(), true
	})
	if snapshotErr != nil {
		b.chain.archiveSnapshotMu.RUnlock()
		if errors.Is(snapshotErr, blockbuffer.ErrReadSnapshotUnsupported) {
			return nil, false, nil
		}
		return nil, true, fmt.Errorf("snapshot archive state: %w", snapshotErr)
	}
	readerColdHistory := b.stateColdHistory
	var releaseDirectCold func()
	if coldManager, ok := b.stateColdHistory.(*snapshots.Manager); ok && coldManager != nil {
		pinned, release, err := coldManager.PinHistoryReadView()
		if err != nil {
			_ = snapshot.Close()
			b.chain.archiveSnapshotMu.RUnlock()
			return nil, true, err
		}
		if pinned != nil {
			_, coldCache := b.archiveCaches()
			pinned.SetColdRangeCache(coldCache)
		}
		readerColdHistory, releaseDirectCold = pinned, release
	}
	closeSnapshot := func() {
		_ = snapshot.Close()
		if releaseDirectCold != nil {
			releaseDirectCold()
		}
	}
	root, ok, err := b.chain.stateRootForKnownBlockStrict(capturedHead)
	if err != nil {
		closeSnapshot()
		b.chain.archiveSnapshotMu.RUnlock()
		return nil, true, err
	}
	if !ok {
		closeSnapshot()
		b.chain.archiveSnapshotMu.RUnlock()
		return nil, true, fmt.Errorf("state root for head block %d not available", headNum)
	}
	solidified := b.fastSolidifiedBlockNum(headNum)
	b.chain.archiveSnapshotMu.RUnlock()

	return &sharedArchiveBaseSnapshot{
		snapshot:    snapshot,
		headNum:     headNum,
		headRoot:    root,
		coldHistory: readerColdHistory,
		solidified:  solidified,
		closeFn:     closeSnapshot,
	}, true, nil
}

func (b *TronBackend) archiveStateFromBatch(ctx context.Context, batch *archiveBatchSharedState, blockNum uint64) (*archiveStateSession, bool, error) {
	if batch == nil {
		return nil, false, nil
	}
	batch.mu.Lock()
	if batch.closed {
		batch.mu.Unlock()
		return nil, false, nil
	}
	base := batch.base
	if base == nil {
		captured, handled, err := b.captureSharedArchiveBase(ctx, blockNum)
		if err != nil {
			batch.mu.Unlock()
			return nil, true, err
		}
		if !handled || captured == nil {
			batch.mu.Unlock()
			return nil, false, nil
		}
		batch.base = captured
		base = captured
	}
	if blockNum > base.headNum {
		batch.mu.Unlock()
		return nil, false, nil
	}
	batch.refs++
	_, reqValidated := batch.requiredOK[blockNum]
	batch.mu.Unlock()

	live, err := b.chain.openState(base.headRoot)
	if err != nil {
		batch.releaseRef()
		return nil, true, fmt.Errorf("open head state: %w", err)
	}
	live.SetStateCodeReader(base.snapshot)
	live.SetAccountKVIndexStore(base.snapshot)

	hotCache, _ := b.archiveCaches()
	historyDB := rawdb.WithStateHistoryQueryTailCacheWithHotCache(ctx, base.snapshot, hotCache, base.solidified)
	reader := state.NewPersistentHistoryReaderWithColdHistory(historyDB, live, base.headNum, base.coldHistory)
	reader.SetContext(ctx)

	session := &archiveStateSession{
		reader:   reader,
		headNum:  base.headNum,
		headRoot: base.headRoot,
		release:  batch.releaseRef,
	}
	if err := reader.SetHotHistoryBlockRange(blockNum, base.headNum); err != nil {
		session.Close()
		return nil, true, err
	}
	if !reqValidated {
		if err := b.requireArchive(blockNum, base.headNum); err != nil {
			session.Close()
			return nil, true, err
		}
		batch.mu.Lock()
		if !batch.closed && batch.base == base {
			if batch.requiredOK == nil {
				batch.requiredOK = make(map[uint64]struct{})
			}
			batch.requiredOK[blockNum] = struct{}{}
		}
		batch.mu.Unlock()
	}
	return session, true, nil
}
