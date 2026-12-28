package state

import (
	"context"
	"errors"
	"sync"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

// Account copied payload/key bytes plus an estimated 256-byte entry overhead.
// The separate entry cap bounds map/row bookkeeping; this is not an RSS limit.
const (
	historyFirstMemoBytes         = 8 << 20
	historyFirstMemoEntries       = 8192
	sharedHistoryFirstMemoBytes   = 16 << 20
	sharedHistoryFirstMemoEntries = 16384
	maxBlockTracePrefetchQueries  = 2048
	maxExecPrefetchSubContracts   = 16
)

var errHistoryFirstInflightAborted = errors.New("state history: shared first-change inflight aborted")

type historyFirstInflight struct {
	done   chan struct{}
	change *rawdb.StateDomainChange
	err    error
}

// SharedHistoryFirstMemo is a concurrency-safe, bounded first-change memo with
// per-key singleflight deduplication shared across PersistentHistoryReaders
// bound to the same pinned MVCC archive snapshot (e.g., concurrent JSON-RPC
// batch items). Keys include (targetTxNum, headTxNum, query), so entries for
// different heights and domains coexist safely within the same snapshot.
type SharedHistoryFirstMemo struct {
	mu       sync.RWMutex
	entries  map[historyFirstKey]*rawdb.StateDomainChange
	bytes    int
	inflight map[historyFirstKey]*historyFirstInflight
}

// NewSharedHistoryFirstMemo allocates a bounded batch-scoped shared memo.
func NewSharedHistoryFirstMemo() *SharedHistoryFirstMemo {
	return &SharedHistoryFirstMemo{}
}

func historyFirstMemoEntrySize(q snapshots.StateHistoryQuery, change *rawdb.StateDomainChange) int {
	size := 256 + len(q.Key)
	if change != nil {
		size += len(change.Key) + len(change.Prev) + len(change.Next)
	}
	return size
}

func (m *SharedHistoryFirstMemo) get(k historyFirstKey) (*rawdb.StateDomainChange, bool) {
	if m == nil {
		return nil, false
	}
	m.mu.RLock()
	change, ok := m.entries[k]
	m.mu.RUnlock()
	if !ok {
		return nil, false
	}
	return cloneHistoryDomainChange(change), true
}

func (m *SharedHistoryFirstMemo) put(k historyFirstKey, q snapshots.StateHistoryQuery, change *rawdb.StateDomainChange) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.putLocked(k, historyFirstMemoEntrySize(q, change), cloneHistoryDomainChange(change))
	m.mu.Unlock()
}

func (m *SharedHistoryFirstMemo) putLocked(k historyFirstKey, size int, stored *rawdb.StateDomainChange) {
	if _, ok := m.entries[k]; ok {
		return
	}
	if len(m.entries) >= sharedHistoryFirstMemoEntries || size > sharedHistoryFirstMemoBytes-m.bytes {
		return
	}
	if m.entries == nil {
		m.entries = make(map[historyFirstKey]*rawdb.StateDomainChange)
	}
	m.entries[k] = stored
	m.bytes += size
}

func waitHistoryFirstInflight(ctx context.Context, call *historyFirstInflight) error {
	if ctx == nil {
		<-call.done
		return nil
	}
	select {
	case <-call.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// SetSharedFirstMemo attaches a batch-scoped shared first-change memo and
// singleflight coordinator to this reader. Callers must only share a memo
// across readers pinned to the exact same MVCC snapshot and cold manifest view.
func (r *PersistentHistoryReader) SetSharedFirstMemo(memo *SharedHistoryFirstMemo) {
	if r == nil {
		return
	}
	r.sharedFirstMemo = memo
}

type historyFirstKey struct {
	target, head uint64
	flat         rawdb.StateFlatDomain
	owner        common.Address
	generation   uint64
	domain       kvdomains.KVDomain
	key          string
}

func firstMemoKey(target, head uint64, q snapshots.StateHistoryQuery) historyFirstKey {
	return historyFirstKey{target, head, q.FlatDomain, q.Owner, q.Generation, q.Domain, string(q.Key)}
}

func (r *PersistentHistoryReader) memoFirst(target, head uint64, q snapshots.StateHistoryQuery) (*rawdb.StateDomainChange, bool) {
	if r == nil || !r.firstMemoPinned || !r.hotHistoryBounded {
		return nil, false
	}
	k := firstMemoKey(target, head, q)
	if change, ok := r.firstMemo[k]; ok {
		return cloneHistoryDomainChange(change), true
	}
	if r.sharedFirstMemo != nil {
		if change, ok := r.sharedFirstMemo.get(k); ok {
			r.rememberFirstLocal(target, head, q, change)
			return change, true
		}
	}
	return nil, false
}

// The reader is request-owned, like its existing high-level caches. Account,
// generation, empty KV and absent first-change entries have separate identities.
func (r *PersistentHistoryReader) rememberFirst(target, head uint64, q snapshots.StateHistoryQuery, change *rawdb.StateDomainChange) {
	if r == nil || !r.firstMemoPinned || !r.hotHistoryBounded || target >= head || r.contextError() != nil {
		return
	}
	r.rememberFirstLocal(target, head, q, change)
	if r.sharedFirstMemo != nil {
		r.sharedFirstMemo.put(firstMemoKey(target, head, q), q, change)
	}
}

func (r *PersistentHistoryReader) rememberFirstLocal(target, head uint64, q snapshots.StateHistoryQuery, change *rawdb.StateDomainChange) {
	if r == nil || !r.firstMemoPinned || !r.hotHistoryBounded || target >= head || r.contextError() != nil {
		return
	}
	k := firstMemoKey(target, head, q)
	if _, ok := r.firstMemo[k]; ok {
		return
	}
	size := historyFirstMemoEntrySize(q, change)
	if len(r.firstMemo) >= historyFirstMemoEntries || size > historyFirstMemoBytes-r.firstMemoBytes {
		return
	}
	if r.firstMemo == nil {
		r.firstMemo = make(map[historyFirstKey]*rawdb.StateDomainChange)
	}
	r.firstMemo[k] = cloneHistoryDomainChange(change)
	r.firstMemoBytes += size
}

func (r *PersistentHistoryReader) firstStateDomainChangeByKeyShared(targetTxNum, headTxNum uint64, query snapshots.StateHistoryQuery) (*rawdb.StateDomainChange, error) {
	m := r.sharedFirstMemo
	k := firstMemoKey(targetTxNum, headTxNum, query)
	for {
		if err := r.contextError(); err != nil {
			return nil, err
		}
		m.mu.Lock()
		if ch, ok := m.entries[k]; ok {
			m.mu.Unlock()
			cloned := cloneHistoryDomainChange(ch)
			r.rememberFirstLocal(targetTxNum, headTxNum, query, cloned)
			return cloned, nil
		}
		if call, ok := m.inflight[k]; ok {
			m.mu.Unlock()
			if err := waitHistoryFirstInflight(r.ctx, call); err != nil {
				return nil, err
			}
			if call.err == nil {
				cloned := cloneHistoryDomainChange(call.change)
				r.rememberFirstLocal(targetTxNum, headTxNum, query, cloned)
				return cloned, nil
			}
			// Leader failed (possibly due to its own context cancellation):
			// retry on our own context.
			continue
		}
		call := &historyFirstInflight{done: make(chan struct{})}
		if m.inflight == nil {
			m.inflight = make(map[historyFirstKey]*historyFirstInflight)
		}
		m.inflight[k] = call
		m.mu.Unlock()

		var (
			change   *rawdb.StateDomainChange
			err      error
			finished bool
		)
		func() {
			defer func() {
				m.mu.Lock()
				delete(m.inflight, k)
				if finished && err == nil && r.contextError() == nil {
					stored := cloneHistoryDomainChange(change)
					m.putLocked(k, historyFirstMemoEntrySize(query, stored), stored)
					call.change = stored
				} else if err != nil {
					call.err = err
				} else if ctxErr := r.contextError(); ctxErr != nil {
					call.err = ctxErr
				} else {
					call.err = errHistoryFirstInflightAborted
				}
				close(call.done)
				m.mu.Unlock()
			}()
			change, err = r.firstStateDomainChangeByKeyUncached(targetTxNum, headTxNum, query.FlatDomain, query.Owner, query.Generation, query.Domain, query.Key)
			finished = true
		}()
		if err != nil {
			return nil, err
		}
		if err := r.contextError(); err != nil {
			return nil, err
		}
		r.rememberFirstLocal(targetTxNum, headTxNum, query, change)
		return change, nil
	}
}

type stateDomainChangeColdMixedHistory interface {
	FirstStateDomainChangesContext(context.Context, uint64, uint64, []snapshots.StateHistoryQuery) ([]*rawdb.StateDomainChange, error)
}

// prefetchFirst merges only fully resolved cold/hot batches into this request's
// memo. A failed speculative batch has no effect on later authoritative reads.
func (r *PersistentHistoryReader) prefetchFirst(target, head uint64, queries []snapshots.StateHistoryQuery) error {
	return r.prefetchFirstWithLimit(target, head, queries, 256)
}

func (r *PersistentHistoryReader) prefetchFirstWithLimit(target, head uint64, queries []snapshots.StateHistoryQuery, maxPending int) error {
	if err := r.contextError(); err != nil {
		return err
	}
	if !r.firstMemoPinned || !r.hotHistoryBounded || target >= head {
		return nil
	}
	cold, ok := r.coldHistory.(stateDomainChangeColdMixedHistory)
	if !ok {
		return nil
	}
	pending := make([]snapshots.StateHistoryQuery, 0, len(queries))
	seen := make(map[historyFirstKey]bool, len(queries))
	type sharedWaitEntry struct {
		q    snapshots.StateHistoryQuery
		call *historyFirstInflight
	}
	type sharedClaimEntry struct {
		key  historyFirstKey
		q    snapshots.StateHistoryQuery
		call *historyFirstInflight
	}
	var (
		shared     = r.sharedFirstMemo
		waitList   []sharedWaitEntry
		claimed    []sharedClaimEntry
		batchDone  chan struct{}
		sharedHits []struct {
			q  snapshots.StateHistoryQuery
			ch *rawdb.StateDomainChange
		}
	)
	if shared == nil {
		for _, q := range queries {
			k := firstMemoKey(target, head, q)
			if _, ok := r.memoFirst(target, head, q); !ok && !seen[k] {
				pending = append(pending, q)
				seen[k] = true
			}
		}
		// Do not allocate/retain an unbounded plan.
		if maxPending > 0 && len(pending) > maxPending {
			pending = pending[:maxPending]
		}
	} else {
		shared.mu.Lock()
		for _, q := range queries {
			k := firstMemoKey(target, head, q)
			if seen[k] {
				continue
			}
			if _, ok := r.firstMemo[k]; ok {
				seen[k] = true
				continue
			}
			seen[k] = true
			if ch, ok := shared.entries[k]; ok {
				sharedHits = append(sharedHits, struct {
					q  snapshots.StateHistoryQuery
					ch *rawdb.StateDomainChange
				}{q: q, ch: cloneHistoryDomainChange(ch)})
				continue
			}
			if call, ok := shared.inflight[k]; ok {
				waitList = append(waitList, sharedWaitEntry{q: q, call: call})
				continue
			}
			if maxPending > 0 && len(pending) >= maxPending {
				continue
			}
			if batchDone == nil {
				batchDone = make(chan struct{})
			}
			if shared.inflight == nil {
				shared.inflight = make(map[historyFirstKey]*historyFirstInflight)
			}
			call := &historyFirstInflight{done: batchDone}
			shared.inflight[k] = call
			claimed = append(claimed, sharedClaimEntry{key: k, q: q, call: call})
			pending = append(pending, q)
		}
		shared.mu.Unlock()
		for _, hit := range sharedHits {
			r.rememberFirstLocal(target, head, hit.q, hit.ch)
		}
	}
	if len(pending) == 0 && len(waitList) == 0 {
		return nil
	}
	if len(pending) > 0 {
		var (
			changes  []*rawdb.StateDomainChange
			batchErr error
			finished bool
		)
		func() {
			defer func() {
				if shared == nil {
					return
				}
				shared.mu.Lock()
				for i, cl := range claimed {
					delete(shared.inflight, cl.key)
					if finished && batchErr == nil && r.contextError() == nil {
						stored := cloneHistoryDomainChange(changes[i])
						shared.putLocked(cl.key, historyFirstMemoEntrySize(cl.q, stored), stored)
						cl.call.change = stored
					} else if batchErr != nil {
						cl.call.err = batchErr
					} else if ctxErr := r.contextError(); ctxErr != nil {
						cl.call.err = ctxErr
					} else {
						cl.call.err = errHistoryFirstInflightAborted
					}
				}
				close(batchDone)
				shared.mu.Unlock()
			}()
			changes, batchErr = r.executePrefetchFirstBatch(cold, target, head, pending)
			finished = true
		}()
		if batchErr != nil {
			return batchErr
		}
		if err := r.contextError(); err != nil {
			return err
		}
		for i, q := range pending {
			r.rememberFirstLocal(target, head, q, changes[i])
		}
	}
	// All claimed inflight entries are now released before waiting on peers,
	// guaranteeing a strictly acyclic wait graph (no deadlocks).
	for _, w := range waitList {
		if err := waitHistoryFirstInflight(r.ctx, w.call); err != nil {
			return err
		}
		if w.call.err == nil {
			r.rememberFirstLocal(target, head, w.q, w.call.change)
		}
	}
	return nil
}

func (r *PersistentHistoryReader) executePrefetchFirstBatch(cold stateDomainChangeColdMixedHistory, target, head uint64, pending []snapshots.StateHistoryQuery) ([]*rawdb.StateDomainChange, error) {
	changes, err := cold.FirstStateDomainChangesContext(r.coldHistoryContext(), target+1, head, pending)
	if err != nil {
		return nil, err
	}
	if len(changes) != len(pending) {
		return nil, ErrStateDomainHistoryUnavailable
	}
	type hotBatchKey struct {
		owner             common.Address
		generation        uint64
		domain            kvdomains.KVDomain
		headTx, headBlock uint64
	}
	groups := make(map[hotBatchKey][]int)
	for i, q := range pending {
		if err := r.contextError(); err != nil {
			return nil, err
		}
		first := changes[i]
		if first != nil && (first.TxNum <= target || first.TxNum > head || first.FlatDomain != q.FlatDomain || first.Owner != q.Owner || q.FlatDomain == rawdb.StateFlatDomainKVLatest && (first.Generation != q.Generation || first.Domain != q.Domain || string(first.Key) != string(q.Key))) {
			return nil, ErrStateDomainHistoryUnavailable
		}
		hotMinTx := r.hotHistoryMinTx()
		if first != nil && hotMinTx > 0 && first.TxNum < hotMinTx {
			continue
		}
		hotHead, hotBlock := head, r.hotHistoryToBlock
		if first != nil {
			hotHead = first.TxNum
			if first.BlockNum > 0 {
				hotBlock = min(hotBlock, first.BlockNum)
			}
		}
		if q.FlatDomain == rawdb.StateFlatDomainKVLatest {
			group := hotBatchKey{q.Owner, q.Generation, q.Domain, hotHead, hotBlock}
			groups[group] = append(groups[group], i)
			continue
		}
		hot, err := r.readFirstHotStateDomainChangeByKeyThroughBlock(target, hotHead, hotBlock, q.FlatDomain, q.Owner, q.Generation, q.Domain, q.Key)
		if err != nil {
			return nil, err
		}
		if hot != nil && (first == nil || stateDomainChangeLess(hot, first)) {
			changes[i] = hot
		}
	}
	// Preserve the ordinary KV batch's single unindexed-tail pass. Scalar hot
	// lookups for every speculative property would decode the same owner tail
	// repeatedly, even when the requested height needs no cold segment reads.
	// Separate cold first-match bounds remain inclusive for same-tx ordering.
	for group, indices := range groups {
		keys := make([][]byte, len(indices))
		for j, i := range indices {
			keys[j] = pending[i].Key
		}
		var (
			hot map[string]*rawdb.StateDomainChange
			err error
		)
		if r.hotHistory != nil {
			hot, err = r.hotHistory.FirstChangesByKeys(r.ctx, r.hotHistoryFromBlock, group.headBlock, target, group.headTx, group.owner, group.generation, group.domain, keys)
		} else {
			hot, err = rawdb.ReadFirstStateKVChangesByKeysBlockRangeContext(r.ctx, r.db, r.hotHistoryFromBlock, group.headBlock, target, group.headTx, group.owner, group.generation, group.domain, keys)
		}
		if err != nil {
			return nil, err
		}
		for _, i := range indices {
			if row := hot[string(pending[i].Key)]; row != nil && (changes[i] == nil || stateDomainChangeLess(row, changes[i])) {
				changes[i] = row
			}
		}
	}
	if err := r.contextError(); err != nil {
		return nil, err
	}
	return changes, nil
}

// ExecutionPrefetchOptions tunes PrefetchExecutionWithOptionsAt.
type ExecutionPrefetchOptions struct {
	// SubContracts lists advisory sub-contract addresses (such as proxy
	// implementations or multi-hop DeFi targets) to batch alongside contract in
	// Stage 1 (AccountLatest) and Stage 2 (ContractMetadata).
	SubContracts []common.Address
	// SkipSystemDP omits SystemAccountAddress, SystemDynamicProperty, and
	// SystemForkVote prefetching when the caller already served TVM dynamic
	// properties and fork flags from a solidified cache.
	SkipSystemDP bool
}

// PrefetchExecutionAt batches the known read-only constant-call inputs. It is
// advisory: non-cancellation errors are retried by ordinary demand reads, so an
// unused speculative key cannot make an otherwise valid call fail. No errors
// or incomplete batches enter the memo. Account envelopes determine generations
// before planning metadata/system-domain keys; storage slots remain on demand.
func (r *PersistentHistoryReader) PrefetchExecutionAt(block uint64, caller, contract common.Address, versions []int32) error {
	return r.PrefetchExecutionWithOptionsAt(block, caller, contract, versions, ExecutionPrefetchOptions{})
}

// PrefetchExecutionWithOptionsAt extends PrefetchExecutionAt with optional
// learned sub-contract batching and solidified-DP skip control.
func (r *PersistentHistoryReader) PrefetchExecutionWithOptionsAt(block uint64, caller, contract common.Address, versions []int32, opts ExecutionPrefetchOptions) error {
	if err := r.contextError(); err != nil {
		return err
	}
	if r == nil || !r.firstMemoPinned || !r.hotHistoryBounded || block >= r.headNum {
		return nil
	}
	if _, ok := r.coldHistory.(stateDomainChangeColdMixedHistory); !ok {
		return nil
	}
	target, err := r.stateTxNumAtBlockEnd(block)
	if err != nil {
		return r.contextError()
	}
	head, err := r.stateTxNumAtBlockEnd(r.headNum)
	if err != nil {
		return r.contextError()
	}
	accounts := make([]common.Address, 0, 3+min(len(opts.SubContracts), maxExecPrefetchSubContracts))
	seenAccount := make(map[common.Address]struct{}, 3+min(len(opts.SubContracts), maxExecPrefetchSubContracts))
	addAccount := func(addr common.Address) {
		if addr == (common.Address{}) {
			return
		}
		if _, dup := seenAccount[addr]; dup {
			return
		}
		seenAccount[addr] = struct{}{}
		accounts = append(accounts, addr)
	}
	if !opts.SkipSystemDP {
		addAccount(common.SystemAccountAddress)
	}
	addAccount(contract)
	subContracts := make([]common.Address, 0, min(len(opts.SubContracts), maxExecPrefetchSubContracts))
	for _, sub := range opts.SubContracts {
		if len(subContracts) >= maxExecPrefetchSubContracts {
			break
		}
		if sub == (common.Address{}) || sub == common.SystemAccountAddress || sub == contract {
			continue
		}
		if _, dup := seenAccount[sub]; dup {
			continue
		}
		addAccount(sub)
		subContracts = append(subContracts, sub)
	}
	// An omitted eth_call sender is the empty address. Its optional prefetch
	// cannot supply the system/contract generations needed below and can walk
	// every AccountID-zero candidate without an exact owner match. Leave that
	// address to ordinary demand reads, including any actual caller-state use.
	if caller != (common.Address{}) {
		addAccount(caller)
	}
	if len(accounts) == 0 {
		return nil
	}
	// Plan hot-tail batching even when no cold segment overlaps [target, head],
	// because hot-history eth_call still reads SystemAccountAddress + contracts.
	if r.hotHistory == nil {
		rawdb.PlanStateHistoryQueryTailOwners(r.db, accounts)
	}

	// Planning pays for itself only if this span can visit a cold segment.
	// A manifest is merely a cost hint here: skipping optional prefetch does
	// not skip, memoize, or prove any authoritative demand-read result.
	if view, ok := r.coldHistory.(interface{ Manifest() *snapshots.Manifest }); ok {
		overlap := false
		if manifest := view.Manifest(); manifest != nil {
			for _, ref := range manifest.Segments {
				if ref.Dataset == snapshots.SegmentDatasetStateDomainChange && ref.Kind == snapshots.SegmentHistory && ref.ToTxNum > target && ref.FromTxNum <= head {
					overlap = true
					break
				}
			}
		}
		if !overlap {
			return nil
		}
	}
	queries := make([]snapshots.StateHistoryQuery, 0, len(accounts))
	for _, owner := range accounts {
		queries = append(queries, snapshots.StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: owner})
	}
	if err := r.prefetchFirst(target, head, queries); err != nil {
		return r.contextError()
	}
	queries = nil
	stage2Owners := make([]common.Address, 0, 2+len(subContracts))
	if !opts.SkipSystemDP {
		stage2Owners = append(stage2Owners, common.SystemAccountAddress)
	}
	if contract != (common.Address{}) {
		stage2Owners = append(stage2Owners, contract)
	}
	stage2Owners = append(stage2Owners, subContracts...)
	latest, _ := r.latestAtHead()
	for _, owner := range stage2Owners {
		raw, exists, err := r.readStateAccountLatestAsOf(owner, block, r.headNum)
		if err != nil {
			return r.contextError()
		}
		if !exists {
			continue
		}
		envelope, err := DecodeStateAccountV3(raw)
		if err != nil {
			continue
		}
		add := func(domain kvdomains.KVDomain, key []byte) {
			queries = append(queries, snapshots.StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: envelope.AccountKVGeneration, Domain: domain, Key: key})
		}
		if owner == common.SystemAccountAddress {
			for _, key := range tvmExecutionDPKeys {
				if !isDerivedDPKey(key) {
					add(kvdomains.SystemDynamicProperty, []byte(key))
				}
			}
			for _, version := range versions {
				add(kvdomains.SystemForkVote, rawdb.ForkStatsStateKey(version))
			}
		} else {
			if latest != nil {
				if headGen, _, genErr := latest.KVGeneration(owner); genErr == nil && headGen == envelope.AccountKVGeneration {
					if _, headMetaOK, metaErr := latest.KVLatest(owner, envelope.AccountKVGeneration, kvdomains.ContractMetadata, contractMetaKVKey); metaErr == nil && !headMetaOK {
						continue
					}
				}
			}
			add(kvdomains.ContractMetadata, contractMetaKVKey)
		}
	}
	if len(queries) == 0 {
		return r.contextError()
	}
	if err := r.prefetchFirst(target, head, queries); err != nil {
		return r.contextError()
	}
	return r.contextError()
}

// PrefetchBlockTraceAt batches the deterministic account, contract metadata,
// resource/permission, reward, dynamic-property, and SystemDelegation cold
// lookups for transactions [0, maxTxs) of block before replaying from
// parentBlock. Like PrefetchExecutionAt, it is strictly advisory: non-ctx
// errors fall back cleanly to ordinary demand reads.
func (r *PersistentHistoryReader) PrefetchBlockTraceAt(parentBlock uint64, block *types.Block, maxTxs int, versions []int32) error {
	if err := r.contextError(); err != nil {
		return err
	}
	if r == nil || block == nil || !r.firstMemoPinned || !r.hotHistoryBounded || parentBlock >= r.headNum {
		return nil
	}
	if _, ok := r.coldHistory.(stateDomainChangeColdMixedHistory); !ok {
		return nil
	}
	txs := block.Transactions()
	if maxTxs > 0 && maxTxs < len(txs) {
		txs = txs[:maxTxs]
	}
	plan := stateReadAheadTargetsForTxs(block.WitnessAddress(), txs)
	targets, delegations, rewardOwners := plan.targets, plan.delegations, plan.rewardOwners
	if len(targets) == 0 && len(delegations) == 0 && len(rewardOwners) == 0 {
		return nil
	}

	target, err := r.stateTxNumAtBlockEnd(parentBlock)
	if err != nil {
		return r.contextError()
	}
	head, err := r.stateTxNumAtBlockEnd(r.headNum)
	if err != nil {
		return r.contextError()
	}

	accounts := make([]common.Address, 0, len(targets)+1)
	seenAccounts := make(map[common.Address]struct{}, len(targets)+1)
	addAccount := func(addr common.Address) {
		if addr == (common.Address{}) {
			return
		}
		if _, ok := seenAccounts[addr]; ok {
			return
		}
		seenAccounts[addr] = struct{}{}
		accounts = append(accounts, addr)
	}
	addAccount(common.SystemAccountAddress)
	for _, t := range targets {
		addAccount(t.address)
	}
	if r.hotHistory == nil {
		rawdb.PlanStateHistoryQueryTailOwners(r.db, accounts)
	}

	// Only run cold multi-key prefetch when a cold history segment overlaps.
	if view, ok := r.coldHistory.(interface{ Manifest() *snapshots.Manifest }); ok {
		overlap := false
		if manifest := view.Manifest(); manifest != nil {
			for _, ref := range manifest.Segments {
				if ref.Dataset == snapshots.SegmentDatasetStateDomainChange && ref.Kind == snapshots.SegmentHistory && ref.ToTxNum > target && ref.FromTxNum <= head {
					overlap = true
					break
				}
			}
		}
		if !overlap {
			return nil
		}
	}

	// Stage 1: batch all unique account envelopes in one cold pass.
	acctQueries := make([]snapshots.StateHistoryQuery, 0, len(accounts))
	for _, owner := range accounts {
		acctQueries = append(acctQueries, snapshots.StateHistoryQuery{
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      owner,
		})
	}
	if err := r.prefetchFirstWithLimit(target, head, acctQueries, maxBlockTracePrefetchQueries); err != nil {
		return r.contextError()
	}

	// Stage 2: resolve generations from the warmed account memo and batch
	// deterministic KV reads (especially SystemDelegation, DP, contracts, and
	// account resource/permission aux rows) into a single cold pass.
	kvQueries := make([]snapshots.StateHistoryQuery, 0, min(maxBlockTracePrefetchQueries, len(targets)*3+len(delegations)*6+len(tvmExecutionDPKeys)+len(versions)))
	addKV := func(owner common.Address, gen uint64, domain kvdomains.KVDomain, key []byte) {
		if len(kvQueries) >= maxBlockTracePrefetchQueries {
			return
		}
		kvQueries = append(kvQueries, snapshots.StateHistoryQuery{
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      owner,
			Generation: gen,
			Domain:     domain,
			Key:        key,
		})
	}

	if sysRaw, sysExists, err := r.readStateAccountLatestAsOf(common.SystemAccountAddress, parentBlock, r.headNum); err == nil && sysExists {
		if sysEnv, err := DecodeStateAccountV3(sysRaw); err == nil {
			sysGen := sysEnv.AccountKVGeneration
			for _, key := range tvmExecutionDPKeys {
				if !isDerivedDPKey(key) {
					addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemDynamicProperty, []byte(key))
				}
			}
			for _, version := range versions {
				addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemForkVote, rawdb.ForkStatsStateKey(version))
			}
			if len(delegations) > 0 {
				seenPairs := make(map[[common.AddressLength * 2]byte]struct{}, len(delegations))
				seenLegacy := make(map[common.Address]struct{}, len(delegations)*2)
				for _, d := range delegations {
					var pair [common.AddressLength * 2]byte
					copy(pair[:common.AddressLength], d.owner[:])
					copy(pair[common.AddressLength:], d.receiver[:])
					if _, dup := seenPairs[pair]; !dup {
						seenPairs[pair] = struct{}{}
						addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DelegatedResourceV2StateKey(d.owner, d.receiver, false))
						addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DelegatedResourceV2StateKey(d.owner, d.receiver, true))
						addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DrAccountIndexStateKey(rawdb.DrAccIdxV2From, d.owner[:], d.receiver[:]))
						addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DrAccountIndexStateKey(rawdb.DrAccIdxV2To, d.receiver[:], d.owner[:]))
					}
					if _, dup := seenLegacy[d.owner]; !dup {
						seenLegacy[d.owner] = struct{}{}
						addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DrAccountIndexLegacyStateKey(d.owner[:]))
					}
					if _, dup := seenLegacy[d.receiver]; !dup {
						seenLegacy[d.receiver] = struct{}{}
						addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, rawdb.DrAccountIndexLegacyStateKey(d.receiver[:]))
					}
				}
			}
			if len(rewardOwners) > 0 {
				seenReward := make(map[common.Address]struct{}, len(rewardOwners))
				for _, ro := range rewardOwners {
					if _, dup := seenReward[ro.owner]; dup {
						continue
					}
					seenReward[ro.owner] = struct{}{}
					addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemReward, rawdb.BeginCycleStateKey(ro.owner[:]))
					addKV(common.SystemAccountAddress, sysGen, kvdomains.SystemReward, rawdb.EndCycleStateKey(ro.owner[:]))
				}
			}
		}
	}

	// TraceTransactionContext and TraceBlockContext execute with
	// validateEnvelope=false, so envelope permission checks are skipped and
	// ordinary transactions never read AccountPermissionAux (which is unrouted
	// and absent for standard EOAs). Only prefetch permissions for accounts
	// explicitly executing AccountPermissionUpdateContract.
	var permUpdateOwners map[common.Address]struct{}
	for _, tx := range txs {
		if tx == nil {
			continue
		}
		raw := tx.Proto().GetRawData()
		if raw == nil || len(raw.GetContract()) == 0 {
			continue
		}
		c := raw.GetContract()[0]
		if c.GetType() != corepb.Transaction_Contract_AccountPermissionUpdateContract {
			continue
		}
		var msg contractpb.AccountPermissionUpdateContract
		if err := proto.Unmarshal(c.GetParameter().GetValue(), &msg); err != nil {
			continue
		}
		if len(msg.GetOwnerAddress()) == common.AddressLength {
			owner := common.BytesToAddress(msg.GetOwnerAddress())
			if permUpdateOwners == nil {
				permUpdateOwners = make(map[common.Address]struct{})
			}
			permUpdateOwners[owner] = struct{}{}
		}
	}

	latest, _ := r.latestAtHead()
	for _, t := range targets {
		if len(kvQueries) >= maxBlockTracePrefetchQueries {
			break
		}
		if t.address == common.SystemAccountAddress {
			continue
		}
		raw, exists, err := r.readStateAccountLatestAsOf(t.address, parentBlock, r.headNum)
		if err != nil || !exists {
			continue
		}
		env, err := DecodeStateAccountV3(raw)
		if err != nil {
			continue
		}
		gen := env.AccountKVGeneration
		if t.contract {
			skipMeta := false
			if latest != nil {
				if headGen, _, genErr := latest.KVGeneration(t.address); genErr == nil && headGen == gen {
					if _, headMetaOK, metaErr := latest.KVLatest(t.address, gen, kvdomains.ContractMetadata, contractMetaKVKey); metaErr == nil && !headMetaOK {
						skipMeta = true
					}
				}
			}
			if !skipMeta {
				addKV(t.address, gen, kvdomains.ContractMetadata, contractMetaKVKey)
			}
			// Respect tryContractRuntimeStateFastPath: ContractRuntimeState is
			// unrouted, and absent-at-head or head.UpdateCycle < targetCycle is
			// resolved in O(1) without scanning cold history.
			skipRuntimeState := false
			if _, _, handled, fastErr := r.tryContractRuntimeStateFastPath(t.address, gen, parentBlock, r.headNum, target, head); fastErr == nil && handled {
				skipRuntimeState = true
			}
			if !skipRuntimeState {
				addKV(t.address, gen, kvdomains.ContractRuntimeState, contractStateKVKey)
			}
		}
		if t.owner || t.delegationReceiver {
			addKV(t.address, gen, kvdomains.AccountResourceAux, accountResourceKey)
			if t.needsBandwidthV2 {
				addKV(t.address, gen, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_BANDWIDTH))
			}
			if t.needsEnergyV2 {
				addKV(t.address, gen, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_ENERGY))
			}
		}
		if _, needsPerm := permUpdateOwners[t.address]; needsPerm {
			t.forEachPermission(func(perm int32) {
				switch perm {
				case 0:
					addKV(t.address, gen, kvdomains.AccountPermissionAux, accountOwnerPermissionKey)
				case 1:
					addKV(t.address, gen, kvdomains.AccountPermissionAux, accountWitnessPermissionKey)
				default:
					if perm >= 2 {
						addKV(t.address, gen, kvdomains.AccountPermissionAux, accountActivePermissionKey(perm))
					}
				}
			})
		}
	}

	if len(kvQueries) > 0 {
		if err := r.prefetchFirstWithLimit(target, head, kvQueries, maxBlockTracePrefetchQueries); err != nil {
			return r.contextError()
		}
	}
	return r.contextError()
}
