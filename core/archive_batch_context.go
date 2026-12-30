package core

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
)

const solidifiedHeaderCacheSlots = 4096

type solidifiedHeaderEntry struct {
	blockNum uint64
	epoch    uint64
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

func (c *solidifiedHeaderCache) get(blockNum, epoch uint64) (*types.Block, bool) {
	if c == nil {
		return nil, false
	}
	slot := blockNum & (solidifiedHeaderCacheSlots - 1)
	c.mu.RLock()
	ent := c.entries[slot]
	c.mu.RUnlock()
	if !ent.valid || ent.blockNum != blockNum || ent.epoch != epoch || ent.block == nil {
		return nil, false
	}
	return ent.block, true
}

func (c *solidifiedHeaderCache) put(blockNum, epoch uint64, block *types.Block) {
	if c == nil || block == nil {
		return
	}
	// Pre-compute hash once so concurrent readers never contend on hashMu.
	_ = block.Hash()
	slot := blockNum & (solidifiedHeaderCacheSlots - 1)
	c.mu.Lock()
	c.entries[slot] = solidifiedHeaderEntry{
		blockNum: blockNum,
		epoch:    epoch,
		valid:    true,
		block:    block,
	}
	c.mu.Unlock()
}

const solidifiedTVMContextCacheSlots = 1024

type historicalTVMForkFlags struct {
	valid             bool
	multiSigCheckV2   bool
	cpuTimeGuard      bool
	stakeV2TimeGuard  bool
	storageAliasCheck bool
}

type solidifiedTVMContextEntry struct {
	blockNum  uint64
	blockHash tcommon.Hash
	valid     bool
	dp        *state.DynamicProperties // strictly immutable snapshot (lazyLoader == nil)
	forks     historicalTVMForkFlags
}

// solidifiedTVMContextCache is a bounded in-memory ring of immutable
// historical TVM DynamicProperties snapshots and derived fork-version pass
// flags for finalized (<= latest_solidified_block_num) blocks. Keyed by both
// blockNum and blockHash, and cleared on resetArchiveCaches().
type solidifiedTVMContextCache struct {
	mu      sync.RWMutex
	entries [solidifiedTVMContextCacheSlots]solidifiedTVMContextEntry
}

func (c *solidifiedTVMContextCache) reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	clear(c.entries[:])
	c.mu.Unlock()
}

func (c *solidifiedTVMContextCache) get(blockNum uint64, blockHash tcommon.Hash) (*state.DynamicProperties, historicalTVMForkFlags, bool) {
	if c == nil || blockHash == (tcommon.Hash{}) {
		return nil, historicalTVMForkFlags{}, false
	}
	slot := blockNum & (solidifiedTVMContextCacheSlots - 1)
	c.mu.RLock()
	ent := c.entries[slot]
	c.mu.RUnlock()
	if !ent.valid || ent.blockNum != blockNum || ent.blockHash != blockHash || ent.dp == nil {
		return nil, historicalTVMForkFlags{}, false
	}
	return ent.dp, ent.forks, true
}

func (c *solidifiedTVMContextCache) put(blockNum uint64, blockHash tcommon.Hash, dp *state.DynamicProperties, forks historicalTVMForkFlags) {
	if c == nil || dp == nil || blockHash == (tcommon.Hash{}) {
		return
	}
	stored := dp.Copy()
	forks.valid = true
	slot := blockNum & (solidifiedTVMContextCacheSlots - 1)
	c.mu.Lock()
	c.entries[slot] = solidifiedTVMContextEntry{
		blockNum:  blockNum,
		blockHash: blockHash,
		valid:     true,
		dp:        stored,
		forks:     forks,
	}
	c.mu.Unlock()
}

const (
	contractCallGraphCacheSlots = 1024
	maxLearnedSubContracts      = 8
)

type contractCallGraphEntry struct {
	entry   tcommon.Address
	valid   bool
	targets [maxLearnedSubContracts]tcommon.Address
	count   uint8
}

// contractCallGraphCache is a bounded, pointer-free advisory cache mapping an
// entry contract address (e.g., proxy or DeFi router) to recently observed
// sub-contract targets (e.g., implementation, underlying token, pool pairs).
// Historical constant calls and debug_traceCall feed learned sub-contracts
// into Stage 1+2 cold prefetch so multi-hop cold misses resolve in one batch.
type contractCallGraphCache struct {
	mu      sync.RWMutex
	entries [contractCallGraphCacheSlots]contractCallGraphEntry
}

func contractCallGraphSlot(addr tcommon.Address) uint32 {
	h := uint32(2166136261)
	for _, b := range addr[1:] {
		h ^= uint32(b)
		h *= 16777619
	}
	return h & (contractCallGraphCacheSlots - 1)
}

func (c *contractCallGraphCache) reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	clear(c.entries[:])
	c.mu.Unlock()
}

func (c *contractCallGraphCache) get(entry tcommon.Address) []tcommon.Address {
	if c == nil || entry == (tcommon.Address{}) {
		return nil
	}
	slot := contractCallGraphSlot(entry)
	c.mu.RLock()
	ent := c.entries[slot]
	c.mu.RUnlock()
	if !ent.valid || ent.entry != entry || ent.count == 0 {
		return nil
	}
	out := make([]tcommon.Address, int(ent.count))
	copy(out, ent.targets[:ent.count])
	return out
}

func (c *contractCallGraphCache) record(entry tcommon.Address, observed []tcommon.Address) {
	if c == nil || entry == (tcommon.Address{}) || len(observed) == 0 {
		return
	}
	var filtered [maxLearnedSubContracts]tcommon.Address
	nFiltered := 0
	for _, sub := range observed {
		if nFiltered >= maxLearnedSubContracts {
			break
		}
		if sub == (tcommon.Address{}) || sub == entry || sub == tcommon.SystemAccountAddress {
			continue
		}
		dup := false
		for i := 0; i < nFiltered; i++ {
			if filtered[i] == sub {
				dup = true
				break
			}
		}
		if !dup {
			filtered[nFiltered] = sub
			nFiltered++
		}
	}
	if nFiltered == 0 {
		return
	}

	slot := contractCallGraphSlot(entry)
	// Fast read-only check avoids taking a write lock in steady state once all
	// observed sub-contracts are already cached for this entry contract.
	c.mu.RLock()
	ent := c.entries[slot]
	c.mu.RUnlock()
	if ent.valid && ent.entry == entry {
		allPresent := true
		for i := 0; i < nFiltered; i++ {
			found := false
			for j := 0; j < int(ent.count); j++ {
				if ent.targets[j] == filtered[i] {
					found = true
					break
				}
			}
			if !found {
				allPresent = false
				break
			}
		}
		if allPresent {
			return
		}
	}

	c.mu.Lock()
	cur := c.entries[slot]
	var merged [maxLearnedSubContracts]tcommon.Address
	nMerged := 0
	for i := 0; i < nFiltered; i++ {
		merged[nMerged] = filtered[i]
		nMerged++
	}
	if cur.valid && cur.entry == entry {
		for j := 0; j < int(cur.count) && nMerged < maxLearnedSubContracts; j++ {
			cand := cur.targets[j]
			dup := false
			for i := 0; i < nMerged; i++ {
				if merged[i] == cand {
					dup = true
					break
				}
			}
			if !dup {
				merged[nMerged] = cand
				nMerged++
			}
		}
	}
	c.entries[slot] = contractCallGraphEntry{
		entry:   entry,
		valid:   true,
		targets: merged,
		count:   uint8(nMerged),
	}
	c.mu.Unlock()
}

var errReadOnlyArchiveSnapshot = errors.New("archive snapshot view is read-only")

// readOnlySnapshotKVStore adapts a pinned *blockbuffer.ReadSnapshot to
// ethdb.KeyValueStore so rawdb.NewChainDB can serve block headers, bodies,
// hashes, and out-of-band state roots from the exact pinned MVCC snapshot +
// ancient freezer without touching live ChainDB/Pebble state.
type readOnlySnapshotKVStore struct {
	*blockbuffer.ReadSnapshot
}

var _ ethdb.KeyValueStore = readOnlySnapshotKVStore{}

func (readOnlySnapshotKVStore) Stat() (string, error) { return "", errReadOnlyArchiveSnapshot }
func (readOnlySnapshotKVStore) SyncKeyValue() error   { return errReadOnlyArchiveSnapshot }
func (readOnlySnapshotKVStore) DeleteRange([]byte, []byte) error {
	return errReadOnlyArchiveSnapshot
}
func (readOnlySnapshotKVStore) NewBatch() ethdb.Batch            { return nil }
func (readOnlySnapshotKVStore) NewBatchWithSize(int) ethdb.Batch { return nil }
func (readOnlySnapshotKVStore) Compact([]byte, []byte) error     { return errReadOnlyArchiveSnapshot }
func (readOnlySnapshotKVStore) Close() error                     { return nil }

func (r chainDBBlockHashReader) SnapshotAncientCoverage() (uint64, bool) {
	if v, ok := r.db.AncientReader.(interface{ V2Coverage() uint64 }); ok {
		return v.V2Coverage(), true
	}
	return 0, false
}

type boundedAncient struct {
	rawdb.AncientReader
	end uint64
}

func (a boundedAncient) V2Coverage() uint64 { return a.end }
func (a boundedAncient) Ancient(k string, n uint64) ([]byte, error) {
	if n >= a.end {
		return nil, rawdb.ErrNotInAncient
	}
	return a.AncientReader.Ancient(k, n)
}
func (a boundedAncient) HasAncient(k string, n uint64) (bool, error) {
	if n >= a.end {
		return false, nil
	}
	return a.AncientReader.HasAncient(k, n)
}
func (a boundedAncient) AncientCount(k string) (uint64, error) {
	n, e := a.AncientReader.AncientCount(k)
	return min(n, a.end), e
}
func (a boundedAncient) AncientRange(k string, start, count, size uint64) ([][]byte, error) {
	if start >= a.end {
		return nil, rawdb.ErrNotInAncient
	}
	return a.AncientReader.AncientRange(k, start, min(count, a.end-start), size)
}
func (a boundedAncient) Tail() (uint64, error) {
	if r, ok := a.AncientReader.(rawdb.AncientTailReader); ok {
		return r.Tail()
	}
	return 0, nil
}

// Preserve lookup acceleration within the pinned prefix. A live index may
// already include candidates in a later, invisible freezer generation.
type boundedAncientIndex struct {
	boundedAncient
	index rawdb.AncientTransactionIndexReader
}

func (a boundedAncientIndex) TransactionIndexCoverage() uint64 {
	return min(a.end, a.index.TransactionIndexCoverage())
}

func (a boundedAncientIndex) TransactionIndexCandidates(h [32]byte) ([]uint64, error) {
	return a.TransactionIndexCandidatesSince(h, 0)
}

func (a boundedAncientIndex) TransactionIndexCandidatesSince(h [32]byte, from uint64) ([]uint64, error) {
	if from >= a.end {
		return nil, nil
	}
	var numbers []uint64
	var err error
	if fast, ok := a.index.(rawdb.AncientTransactionIndexSinceReader); ok {
		numbers, err = fast.TransactionIndexCandidatesSince(h, from)
	} else {
		numbers, err = a.index.TransactionIndexCandidates(h)
	}
	if err != nil {
		return nil, err
	}
	var visible []uint64
	for _, n := range numbers {
		if n >= from && n < a.end {
			visible = append(visible, n)
		}
	}
	return visible, nil
}

func (b *TronBackend) newPinnedChainView(snapshot *blockbuffer.ReadSnapshot, coldHistory state.StateDomainChangeColdHistory) *rawdb.ChainDB {
	var base *rawdb.ChainDB
	if b != nil && b.chain != nil {
		base = b.chain.chaindb
	}
	view := base.CloneWithKeyValueStore(readOnlySnapshotKVStore{snapshot})
	if end, ok := snapshot.AncientCoverage(); ok && view.AncientReader != nil {
		bounded := boundedAncient{view.AncientReader, end}
		view.AncientReader = bounded
		if idx, ok := bounded.AncientReader.(rawdb.AncientTransactionIndexReader); ok {
			view.AncientReader = boundedAncientIndex{bounded, idx}
		}
	}
	if ci, ok := coldHistory.(rawdb.ChainIndexReader); ok && ci != nil {
		view.SetChainIndexReader(ci)
	}
	if bt, ok := coldHistory.(rawdb.BalanceTraceReader); ok && bt != nil {
		view.SetBalanceTraceReader(bt)
	}
	if sb, ok := coldHistory.(rawdb.SectionBloomReader); ok && sb != nil {
		view.SetSectionBloomReader(sb)
	}
	if el, ok := coldHistory.(rawdb.EventLogReader); ok && el != nil {
		view.SetEventLogReader(el)
	}
	if ct, ok := coldHistory.(rawdb.CallTraceColdReader); ok && ct != nil {
		view.SetCallTraceColdReader(ct)
	}
	return view
}

type archiveBatchContextKey struct{}

type archiveExpectedHashKey struct{}

type archiveExpectedBlockHashes struct {
	parentNum      uint64
	parentHash     tcommon.Hash
	blockNum       uint64
	blockHash      tcommon.Hash
	checkBlockHash bool
}

func withExpectedBlockHashes(ctx context.Context, expected archiveExpectedBlockHashes) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, archiveExpectedHashKey{}, &expected)
}

func archiveExpectedHashesFromContext(ctx context.Context) *archiveExpectedBlockHashes {
	if ctx == nil {
		return nil
	}
	exp, _ := ctx.Value(archiveExpectedHashKey{}).(*archiveExpectedBlockHashes)
	return exp
}

type sharedArchiveBaseSnapshot struct {
	snapshot             *blockbuffer.ReadSnapshot
	chainView            *rawdb.ChainDB
	headNum              uint64
	headHash             tcommon.Hash
	headBlock            *types.Block
	headRoot             tcommon.Hash
	reorgEpoch           uint64
	solidifiedReorgEpoch uint64
	coldHistory          state.StateDomainChangeColdHistory
	solidified           uint64
	sharedMemo           *state.SharedHistoryFirstMemo
	closeFn              func()
}

type archiveBatchSharedState struct {
	mu         sync.Mutex
	closed     bool
	refs       int
	base       *sharedArchiveBaseSnapshot
	requiredOK map[uint64]struct{}
	capturing  bool
	captureCh  chan struct{}
	captureErr error

	// Optional test hooks (nil/zero in production).
	captureBaseFn func(ctx context.Context, requiredBlock uint64) (*sharedArchiveBaseSnapshot, bool, error)
	retryBudget   time.Duration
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
	if b == nil || b.chain == nil || b.chain.buffer == nil {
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
	reorgEpoch := b.chain.reorgEpoch.Load()
	solidifiedReorgEpoch := b.chain.solidifiedReorgEpoch.Load()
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
			pinned.SetColdRangeCache(b.archiveColdRangeCache())
		}
		readerColdHistory, releaseDirectCold = pinned, release
	}
	closeSnapshot := func() {
		_ = snapshot.Close()
		if releaseDirectCold != nil {
			releaseDirectCold()
		}
	}
	chainView := b.newPinnedChainView(snapshot, readerColdHistory)
	root, ok, err := stateRootForKnownBlockStrictInView(chainView, snapshot, capturedHead)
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
		snapshot:             snapshot,
		chainView:            chainView,
		headNum:              headNum,
		headHash:             capturedHead.Hash(),
		headBlock:            capturedHead,
		headRoot:             root,
		reorgEpoch:           reorgEpoch,
		solidifiedReorgEpoch: solidifiedReorgEpoch,
		coldHistory:          readerColdHistory,
		solidified:           solidified,
		sharedMemo:           state.NewSharedHistoryFirstMemo(),
		closeFn:              closeSnapshot,
	}, true, nil
}

func (b *TronBackend) archiveStateFromBatch(ctx context.Context, batch *archiveBatchSharedState, blockNum uint64) (*archiveStateSession, bool, error) {
	if batch == nil {
		return nil, false, nil
	}
	batch.mu.Lock()
	for {
		if batch.closed {
			batch.mu.Unlock()
			return nil, false, nil
		}
		if batch.base != nil {
			break
		}
		if batch.capturing {
			ch := batch.captureCh
			batch.mu.Unlock()
			if ctx != nil {
				select {
				case <-ch:
				case <-ctx.Done():
					return nil, true, ctx.Err()
				}
			} else {
				<-ch
			}
			batch.mu.Lock()
			if batch.closed {
				batch.mu.Unlock()
				return nil, false, nil
			}
			if batch.base != nil {
				break
			}
			if batch.captureErr != nil {
				err := batch.captureErr
				batch.mu.Unlock()
				return nil, true, err
			}
			batch.mu.Unlock()
			return nil, false, nil
		}
		if batch.captureErr != nil {
			err := batch.captureErr
			batch.mu.Unlock()
			return nil, true, err
		}
		batch.capturing = true
		ch := make(chan struct{})
		batch.captureCh = ch
		captureFn := batch.captureBaseFn
		if captureFn == nil {
			captureFn = b.captureSharedArchiveBase
		}
		budget := batch.retryBudget
		if budget <= 0 {
			budget = historyReadLeaseRetryBudget
		}
		batch.mu.Unlock()

		var captured *sharedArchiveBaseSnapshot
		var handled bool
		err := retryHistoryReadLeaseBusy(ctx, budget, func() error {
			batch.mu.Lock()
			closed := batch.closed
			batch.mu.Unlock()
			if closed {
				captured = nil
				handled = false
				return nil
			}
			var attemptErr error
			captured, handled, attemptErr = captureFn(ctx, blockNum)
			return attemptErr
		})

		batch.mu.Lock()
		batch.capturing = false
		batch.captureCh = nil
		if err != nil {
			if ctx == nil || ctx.Err() == nil {
				batch.captureErr = err
			}
			close(ch)
			batch.mu.Unlock()
			if captured != nil && captured.closeFn != nil {
				captured.closeFn()
			}
			return nil, true, err
		}
		if !handled || captured == nil {
			close(ch)
			batch.mu.Unlock()
			if captured != nil && captured.closeFn != nil {
				captured.closeFn()
			}
			return nil, false, nil
		}
		if batch.closed {
			close(ch)
			batch.mu.Unlock()
			if captured.closeFn != nil {
				captured.closeFn()
			}
			return nil, false, nil
		}
		batch.base = captured
		close(ch)
		break
	}
	base := batch.base
	if blockNum > base.headNum ||
		(b.chain.reorgEpoch.Load() != base.reorgEpoch &&
			(blockNum > base.solidified || b.chain.solidifiedReorgEpoch.Load() != base.solidifiedReorgEpoch)) {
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

	var (
		hotHistory state.HotStateHistoryReader
		historyDB  rawdb.StateKVHistoryReader = base.snapshot
	)
	if hh := base.snapshot.HotHistory(); hh != nil {
		hotHistory = hh
	} else {
		historyDB = rawdb.WithStateHistoryQueryTailCache(base.snapshot)
	}
	reader := state.NewPersistentHistoryReaderWithColdHistory(historyDB, live, base.headNum, base.coldHistory)
	if hotHistory != nil {
		reader.SetHotHistoryReader(hotHistory)
	}
	reader.SetContext(ctx)
	reader.SetSharedFirstMemo(base.sharedMemo)

	session := &archiveStateSession{
		reader:      reader,
		historyDB:   historyDB,
		live:        live,
		ctx:         ctx,
		headNum:     base.headNum,
		headHash:    base.headHash,
		headBlock:   base.headBlock,
		headRoot:    base.headRoot,
		solidified:  base.solidified,
		kv:          base.snapshot,
		txRangeKV:   base.snapshot,
		chainView:   base.chainView,
		coldHistory: base.coldHistory,
		hotHistory:  hotHistory,
		release:     batch.releaseRef,
	}
	if err := reader.SetHotHistoryBlockRange(blockNum, base.headNum); err != nil {
		session.Close()
		return nil, true, err
	}
	if !reqValidated {
		if err := b.requireArchiveInSession(blockNum, session); err != nil {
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
