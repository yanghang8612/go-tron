package txpool

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

const (
	defaultMaxPoolSize            = 10000
	defaultPendingTimeout         = 60 * time.Second // matches java-tron NodeConfig.pendingTransactionTimeout (60000ms)
	poolFullLogSummaryInterval    = 30 * time.Minute
	poolFullOnDemandSweepInterval = time.Second
	recentMinedGenSize            = 65536
	recentMinedMaxBlockAge        = 10 * time.Minute
	minEpochTimestampMs           = 1_500_000_000_000 // ~2017-07-14; distinguishes real chain timestamps from synthetic test timestamps
)

var log = gtronlog.NewModule("core/txpool")

var (
	ErrPoolFull         = errors.New("transaction pool is full")
	ErrAlreadyKnown     = errors.New("transaction already in pool")
	ErrNoContract       = errors.New("transaction has no contract")
	ErrTooManyContracts = errors.New("transaction contract size should be exactly 1")
	ErrAuthsNotAllowed  = errors.New("transaction auths are not supported")
	// ErrExchangeRejected mirrors java-tron Manager.pushTransaction's
	// reject for ExchangeTransactionContract while TIP-836 is disabled.
	ErrExchangeRejected = errors.New("ExchangeTransactionContract is rejected")
)

type poolEntry struct {
	tx      *types.Transaction
	addedAt time.Time
}

// TxPool holds pending transactions waiting to be included in a block.
type TxPool struct {
	mu             sync.RWMutex
	pending        map[tcommon.Hash]poolEntry
	recentMinedA   map[tcommon.Hash]struct{}
	recentMinedB   map[tcommon.Hash]struct{}
	maxSize        int
	pendingTimeout time.Duration
	lastHeadTimeMs int64
	lastSweepAt    time.Time
	nowFunc        func() time.Time
	allowExchange  func() bool
	fullTracker    *gtronlog.DegradationTracker
	rejectedFull   atomic.Uint64
}

// New creates a new transaction pool.
func New() *TxPool {
	return NewWithExchangePolicy(nil)
}

// NewWithExchangePolicy uses the node's current exchange policy at admission.
func NewWithExchangePolicy(allowExchange func() bool) *TxPool {
	return &TxPool{
		pending:        make(map[tcommon.Hash]poolEntry),
		maxSize:        defaultMaxPoolSize,
		pendingTimeout: defaultPendingTimeout,
		allowExchange:  allowExchange,
		fullTracker:    gtronlog.NewDegradationTracker(poolFullLogSummaryInterval),
	}
}

func (pool *TxPool) now() time.Time {
	if pool.nowFunc != nil {
		return pool.nowFunc()
	}
	return time.Now()
}

// Add validates and adds a transaction to the pool.
func (pool *TxPool) Add(tx *types.Transaction) error {
	if tx == nil || tx.Proto() == nil || tx.Proto().RawData == nil || len(tx.Proto().RawData.Contract) == 0 {
		return ErrNoContract
	}
	if len(tx.Proto().RawData.Contract) != 1 {
		return ErrTooManyContracts
	}
	if len(tx.Proto().RawData.Auths) > 0 {
		return ErrAuthsNotAllowed
	}
	if tx.ContractType() == corepb.Transaction_Contract_ExchangeTransactionContract &&
		(pool.allowExchange == nil || !pool.allowExchange()) {
		return ErrExchangeRejected
	}
	if len(tx.Proto().Ret) > 0 {
		// Copy outer Transaction message before clearing Ret so callers
		// retaining the original transaction (e.g., pending execution results
		// or block assembly) are never mutated in place (java-tron #7050).
		cp := *tx.Proto()
		cp.Ret = nil
		tx = types.NewTransactionFromPB(&cp)
	}

	hash := tx.Hash()
	now := pool.now()

	pool.mu.Lock()
	if _, exists := pool.pending[hash]; exists {
		pool.mu.Unlock()
		return ErrAlreadyKnown
	}
	if pool.isRecentlyMinedLocked(hash) {
		pool.mu.Unlock()
		return ErrAlreadyKnown
	}
	evicted := 0
	if len(pool.pending) >= pool.maxSize && (pool.lastSweepAt.IsZero() || now.Sub(pool.lastSweepAt) >= poolFullOnDemandSweepInterval) {
		evicted = pool.evictExpiredLocked(pool.lastHeadTimeMs, now)
	}
	if len(pool.pending) >= pool.maxSize {
		pendingCount := len(pool.pending)
		capacity := pool.maxSize
		var dec gtronlog.DegradationDecision
		if pool.fullTracker != nil {
			// Observe state transition while holding pool.mu (strict lock order:
			// pool.mu -> fullTracker.mu) so concurrent Remove cannot reorder
			// recovery ahead of this rejection; emit log I/O after unlocking.
			dec = pool.fullTracker.ObserveDegraded(now)
		}
		pool.mu.Unlock()
		pool.rejectedFull.Add(1)
		switch dec.Event {
		case gtronlog.DegradationEntered:
			log.Warn("TxPool full, rejecting txs",
				"pending", pendingCount,
				"capacity", capacity)
		case gtronlog.DegradationSummary:
			log.Warn("TxPool still full",
				"pending", pendingCount,
				"capacity", capacity,
				"rejected", dec.Count,
				"suppressed", dec.Suppressed,
				"stalledFor", gtronlog.Duration(dec.Duration))
		}
		return ErrPoolFull
	}

	pool.pending[hash] = poolEntry{tx: tx, addedAt: now}
	pendingCount := len(pool.pending)
	capacity := pool.maxSize
	var recovered gtronlog.DegradationDecision
	if evicted > 0 && pool.fullTracker != nil && pendingCount < capacity {
		recovered = pool.fullTracker.ObserveHealthy(now)
	}
	pool.mu.Unlock()
	logPoolRecovered(recovered, pendingCount, capacity)
	return nil
}

// Get returns a transaction by hash, or nil if not found.
func (pool *TxPool) Get(hash tcommon.Hash) *types.Transaction {
	pool.mu.RLock()
	defer pool.mu.RUnlock()
	return pool.pending[hash].tx
}

// IsKnown reports whether hash is currently pending in the pool or was included
// in a recently applied block.
func (pool *TxPool) IsKnown(hash tcommon.Hash) bool {
	if pool == nil {
		return false
	}
	pool.mu.RLock()
	defer pool.mu.RUnlock()
	if _, ok := pool.pending[hash]; ok {
		return true
	}
	return pool.isRecentlyMinedLocked(hash)
}

// Pending returns all pending transactions as a slice.
func (pool *TxPool) Pending() []*types.Transaction {
	pool.mu.RLock()
	defer pool.mu.RUnlock()
	txs := make([]*types.Transaction, 0, len(pool.pending))
	for _, entry := range pool.pending {
		txs = append(txs, entry.tx)
	}
	return txs
}

// OnBlock removes transactions included in block from the pending pool, records
// them in the bounded recent-mined cache (so late-arriving P2P gossip does not
// re-admit them), and evicts expired or timed-out pending entries.
// Safe to register as a BlockChain block hook on both sync and live paths.
func (pool *TxPool) OnBlock(block *types.Block) {
	if pool == nil || block == nil {
		return
	}
	now := pool.now()
	blockTimeMs := block.Timestamp()
	historicalBlock := blockTimeMs > minEpochTimestampMs &&
		now.UnixMilli()-blockTimeMs > int64(recentMinedMaxBlockAge/time.Millisecond)
	if historicalBlock && pool.Count() == 0 {
		return
	}

	txs := block.Transactions()
	var hashes []tcommon.Hash
	if len(txs) > 0 {
		hashes = make([]tcommon.Hash, 0, len(txs))
		for _, tx := range txs {
			if tx != nil {
				hashes = append(hashes, tx.Hash())
			}
		}
	}

	pool.mu.Lock()
	if blockTimeMs > pool.lastHeadTimeMs {
		pool.lastHeadTimeMs = blockTimeMs
	}
	for _, h := range hashes {
		delete(pool.pending, h)
		if !historicalBlock {
			pool.recordRecentMinedLocked(h)
		}
	}
	pool.evictExpiredLocked(pool.lastHeadTimeMs, now)
	pendingCount := len(pool.pending)
	capacity := pool.maxSize
	var dec gtronlog.DegradationDecision
	if pool.fullTracker != nil && pendingCount < capacity {
		dec = pool.fullTracker.ObserveHealthy(now)
	}
	pool.mu.Unlock()
	logPoolRecovered(dec, pendingCount, capacity)
}

// ReorgRePush un-blacklists transactions that appeared only on dropped fork
// blocks (not in applied) from recentMinedA/B and re-admits those that still
// pass validateFn into pending. Mirrors java-tron Manager.eraseBlock +
// PendingManager.close rePush so reorg-orphaned user transactions are not lost
// or rejected as ErrAlreadyKnown.
func (pool *TxPool) ReorgRePush(dropped, applied []*types.Block, validateFn func(*types.Transaction) error) int {
	if pool == nil || len(dropped) == 0 {
		return 0
	}
	kept := make(map[tcommon.Hash]struct{})
	for _, b := range applied {
		if b == nil {
			continue
		}
		for _, tx := range b.Transactions() {
			if tx != nil {
				kept[tx.Hash()] = struct{}{}
			}
		}
	}
	var candidates []*types.Transaction
	seen := make(map[tcommon.Hash]struct{})
	// dropped is ordered tip-down; walk oldest-first so earlier-block txs are
	// re-queued first.
	for i := len(dropped) - 1; i >= 0; i-- {
		b := dropped[i]
		if b == nil {
			continue
		}
		for _, tx := range b.Transactions() {
			if tx == nil {
				continue
			}
			h := tx.Hash()
			if _, inNew := kept[h]; inNew {
				continue
			}
			if _, dup := seen[h]; dup {
				continue
			}
			seen[h] = struct{}{}
			candidates = append(candidates, tx)
		}
	}
	if len(candidates) == 0 {
		return 0
	}

	// Remove dropped-only hashes from recentMinedA/B so both immediate rePush
	// and future P2P/RPC re-broadcasts are accepted.
	pool.mu.Lock()
	for _, tx := range candidates {
		h := tx.Hash()
		delete(pool.recentMinedA, h)
		delete(pool.recentMinedB, h)
	}
	pool.mu.Unlock()

	reAdded := 0
	for _, tx := range candidates {
		clean := tx
		if tx.Proto() != nil && len(tx.Proto().Ret) > 0 {
			cp := *tx.Proto()
			cp.Ret = nil
			clean = types.NewTransactionFromPB(&cp)
		}
		if validateFn != nil {
			if err := validateFn(clean); err != nil {
				continue
			}
		}
		if err := pool.Add(clean); err == nil {
			reAdded++
		}
	}
	return reAdded
}

// PruneExpired evicts pending transactions whose on-chain expiration has passed
// headBlockTimeMs or whose pool residence time exceeds pendingTimeout.
func (pool *TxPool) PruneExpired(headBlockTimeMs int64) int {
	if pool == nil {
		return 0
	}
	now := pool.now()
	pool.mu.Lock()
	if headBlockTimeMs > pool.lastHeadTimeMs {
		pool.lastHeadTimeMs = headBlockTimeMs
	}
	evicted := pool.evictExpiredLocked(pool.lastHeadTimeMs, now)
	pendingCount := len(pool.pending)
	capacity := pool.maxSize
	var dec gtronlog.DegradationDecision
	if pool.fullTracker != nil && pendingCount < capacity {
		dec = pool.fullTracker.ObserveHealthy(now)
	}
	pool.mu.Unlock()
	logPoolRecovered(dec, pendingCount, capacity)
	return evicted
}

func (pool *TxPool) evictExpiredLocked(headBlockTimeMs int64, now time.Time) int {
	pool.lastSweepAt = now
	if len(pool.pending) == 0 {
		return 0
	}
	evicted := 0
	timeout := pool.pendingTimeout
	for h, entry := range pool.pending {
		if headBlockTimeMs > 0 {
			if exp := entry.tx.Expiration(); exp > 0 && exp <= headBlockTimeMs {
				delete(pool.pending, h)
				evicted++
				continue
			}
		}
		if timeout > 0 && !entry.addedAt.IsZero() && now.Sub(entry.addedAt) > timeout {
			delete(pool.pending, h)
			evicted++
		}
	}
	return evicted
}

func (pool *TxPool) recordRecentMinedLocked(hash tcommon.Hash) {
	if pool.recentMinedA == nil {
		pool.recentMinedA = make(map[tcommon.Hash]struct{})
		pool.recentMinedB = make(map[tcommon.Hash]struct{})
	}
	if _, ok := pool.recentMinedA[hash]; ok {
		return
	}
	if len(pool.recentMinedA) >= recentMinedGenSize {
		pool.recentMinedB = pool.recentMinedA
		pool.recentMinedA = make(map[tcommon.Hash]struct{})
	}
	pool.recentMinedA[hash] = struct{}{}
}

func (pool *TxPool) isRecentlyMinedLocked(hash tcommon.Hash) bool {
	if _, ok := pool.recentMinedA[hash]; ok {
		return true
	}
	_, ok := pool.recentMinedB[hash]
	return ok
}

// Remove deletes a transaction from the pool.
func (pool *TxPool) Remove(hash tcommon.Hash) {
	now := pool.now()
	pool.mu.Lock()
	delete(pool.pending, hash)
	pendingCount := len(pool.pending)
	capacity := pool.maxSize
	var dec gtronlog.DegradationDecision
	if pool.fullTracker != nil && pendingCount < capacity {
		dec = pool.fullTracker.ObserveHealthy(now)
	}
	pool.mu.Unlock()
	logPoolRecovered(dec, pendingCount, capacity)
}

// RemoveBatch removes multiple transactions from the pool.
func (pool *TxPool) RemoveBatch(hashes []tcommon.Hash) {
	now := pool.now()
	pool.mu.Lock()
	for _, h := range hashes {
		delete(pool.pending, h)
	}
	pendingCount := len(pool.pending)
	capacity := pool.maxSize
	var dec gtronlog.DegradationDecision
	if pool.fullTracker != nil && pendingCount < capacity {
		dec = pool.fullTracker.ObserveHealthy(now)
	}
	pool.mu.Unlock()
	logPoolRecovered(dec, pendingCount, capacity)
}

func logPoolRecovered(dec gtronlog.DegradationDecision, pendingCount, capacity int) {
	if dec.Event == gtronlog.DegradationRecovered {
		log.Info("TxPool recovered",
			"pending", pendingCount,
			"capacity", capacity,
			"rejected", dec.Count,
			"stalledFor", gtronlog.Duration(dec.Duration))
	}
}

// Count returns the number of pending transactions.
func (pool *TxPool) Count() int {
	pool.mu.RLock()
	defer pool.mu.RUnlock()
	return len(pool.pending)
}

// Stats returns current pool occupancy and cumulative full-pool rejections.
func (pool *TxPool) Stats() (pending, capacity int, rejectedFull uint64) {
	pool.mu.RLock()
	pending = len(pool.pending)
	capacity = pool.maxSize
	pool.mu.RUnlock()
	return pending, capacity, pool.rejectedFull.Load()
}
