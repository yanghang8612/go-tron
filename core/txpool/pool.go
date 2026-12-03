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
	defaultMaxPoolSize         = 10000
	poolFullLogSummaryInterval = 30 * time.Minute
)

var log = gtronlog.NewModule("core/txpool")

var (
	ErrPoolFull     = errors.New("transaction pool is full")
	ErrAlreadyKnown = errors.New("transaction already in pool")
	ErrNoContract   = errors.New("transaction has no contract")
	// ErrExchangeRejected mirrors java-tron Manager.pushTransaction's
	// reject for ExchangeTransactionContract while TIP-836 is disabled.
	ErrExchangeRejected = errors.New("ExchangeTransactionContract is rejected")
)

// TxPool holds pending transactions waiting to be included in a block.
type TxPool struct {
	mu            sync.RWMutex
	pending       map[tcommon.Hash]*types.Transaction
	maxSize       int
	allowExchange func() bool
	fullTracker   *gtronlog.DegradationTracker
	rejectedFull  atomic.Uint64
}

// New creates a new transaction pool.
func New() *TxPool {
	return NewWithExchangePolicy(nil)
}

// NewWithExchangePolicy uses the node's current exchange policy at admission.
func NewWithExchangePolicy(allowExchange func() bool) *TxPool {
	return &TxPool{
		pending:       make(map[tcommon.Hash]*types.Transaction),
		maxSize:       defaultMaxPoolSize,
		allowExchange: allowExchange,
		fullTracker:   gtronlog.NewDegradationTracker(poolFullLogSummaryInterval),
	}
}

// Add validates and adds a transaction to the pool.
func (pool *TxPool) Add(tx *types.Transaction) error {
	if tx.Contract() == nil {
		return ErrNoContract
	}
	if tx.ContractType() == corepb.Transaction_Contract_ExchangeTransactionContract &&
		(pool.allowExchange == nil || !pool.allowExchange()) {
		return ErrExchangeRejected
	}
	if tx.Proto() != nil {
		tx.Proto().Ret = nil
	}

	hash := tx.Hash()

	pool.mu.Lock()
	if _, exists := pool.pending[hash]; exists {
		pool.mu.Unlock()
		return ErrAlreadyKnown
	}
	if len(pool.pending) >= pool.maxSize {
		pendingCount := len(pool.pending)
		capacity := pool.maxSize
		var dec gtronlog.DegradationDecision
		if pool.fullTracker != nil {
			// Observe state transition while holding pool.mu (strict lock order:
			// pool.mu -> fullTracker.mu) so concurrent Remove cannot reorder
			// recovery ahead of this rejection; emit log I/O after unlocking.
			dec = pool.fullTracker.ObserveDegraded(time.Now())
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

	pool.pending[hash] = tx
	pool.mu.Unlock()
	return nil
}

// Get returns a transaction by hash, or nil if not found.
func (pool *TxPool) Get(hash tcommon.Hash) *types.Transaction {
	pool.mu.RLock()
	defer pool.mu.RUnlock()
	return pool.pending[hash]
}

// Pending returns all pending transactions as a slice.
func (pool *TxPool) Pending() []*types.Transaction {
	pool.mu.RLock()
	defer pool.mu.RUnlock()
	txs := make([]*types.Transaction, 0, len(pool.pending))
	for _, tx := range pool.pending {
		txs = append(txs, tx)
	}
	return txs
}

// Remove deletes a transaction from the pool.
func (pool *TxPool) Remove(hash tcommon.Hash) {
	pool.mu.Lock()
	delete(pool.pending, hash)
	pendingCount := len(pool.pending)
	capacity := pool.maxSize
	var dec gtronlog.DegradationDecision
	if pool.fullTracker != nil && pendingCount < capacity {
		dec = pool.fullTracker.ObserveHealthy(time.Now())
	}
	pool.mu.Unlock()
	logPoolRecovered(dec, pendingCount, capacity)
}

// RemoveBatch removes multiple transactions from the pool.
func (pool *TxPool) RemoveBatch(hashes []tcommon.Hash) {
	pool.mu.Lock()
	for _, h := range hashes {
		delete(pool.pending, h)
	}
	pendingCount := len(pool.pending)
	capacity := pool.maxSize
	var dec gtronlog.DegradationDecision
	if pool.fullTracker != nil && pendingCount < capacity {
		dec = pool.fullTracker.ObserveHealthy(time.Now())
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
