package txpool

import (
	"cmp"
	"errors"
	"slices"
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
	maxPendingShielded            = 10
	maxPendingPQ                  = 1000
	defaultMaxPoolBytes           = 64 * 1024 * 1024 // 64 MiB aggregate live protobuf cap
	defaultPendingTimeout         = 60 * time.Second // matches java-tron NodeConfig.pendingTransactionTimeout (60000ms)
	poolFullLogSummaryInterval    = 30 * time.Minute
	poolFullOnDemandSweepInterval = time.Second
	recentMinedGenSize            = 65536
	recentMinedMaxBlockAge        = 10 * time.Minute
	seenHeadHashCap               = 1024              // well above KhaosDB finality window; fences delayed ReorgRePush when forks reuse dropped blocks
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
	tx               *types.Transaction
	wireHash         tcommon.Hash
	seq              uint64
	addedAt          time.Time
	sizeBytes        int
	shielded, pq     bool
	admittedHeadGen  uint64
	admittedHeadTime int64
}

// Option configures a TxPool constructed via New or NewWithExchangePolicy.
type Option func(*TxPool)

// WithMaxSize overrides the maximum number of pending transactions allowed by Add.
// Non-positive values keep the default cap.
func WithMaxSize(maxSize int) Option {
	return func(pool *TxPool) {
		if maxSize > 0 {
			pool.maxSize = maxSize
		}
	}
}

// WithMaxBytes overrides the aggregate serialized byte cap enforced by Add.
// Non-positive values disable the byte cap.
func WithMaxBytes(maxBytes int64) Option {
	return func(pool *TxPool) {
		pool.maxBytes = maxBytes
	}
}

// WithNowFunc overrides the wall-clock source used for residence timeouts and
// sweep throttling. Intended for deterministic testing.
func WithNowFunc(fn func() time.Time) Option {
	return func(pool *TxPool) {
		if fn != nil {
			pool.nowFunc = fn
		}
	}
}

// WithCanonicalHeadTimeFunc installs a lock-free reader returning the live
// canonical head block timestamp in milliseconds (e.g. from BlockChain.CurrentBlock).
// During a fork switch window between replacement-head publication and deferred
// OnBlock delivery, expiration sweeps bound their cutoff by the minimum of the
// pool's recorded head timestamp and the live canonical head timestamp so newly
// admitted transactions valid on the replacement branch are never evicted.
func WithCanonicalHeadTimeFunc(fn func() int64) Option {
	return func(pool *TxPool) {
		pool.canonicalHeadTimeFn = fn
	}
}

// WithDynamicExchangePolicy marks the pool's allowExchange callback as reading
// the chain's AllowHardenExchangeCalculation dynamic property, allowing
// TronBackend.BroadcastTransaction to evaluate that property inside its pinned
// committed state view instead of crossing state views on admission.
func WithDynamicExchangePolicy() Option {
	return func(pool *TxPool) {
		pool.dynamicExchangePolicy = true
	}
}

// TxPool holds pending transactions waiting to be included in a block.
type TxPool struct {
	mu                    sync.RWMutex
	pending               map[tcommon.Hash]poolEntry
	wireAliases           map[tcommon.Hash]tcommon.Hash
	nextSeq               uint64
	recentMinedA          map[tcommon.Hash]uint64
	recentMinedB          map[tcommon.Hash]uint64
	minedSeq              uint64
	activeReorgs          int
	pendingShielded       int
	pendingPQ             int
	maxSize               int
	maxBytes              int64
	totalBytes            int64
	pendingTimeout        time.Duration
	lastHeadTimeMs        int64
	lastHeadNum           uint64
	lastHeadHash          tcommon.Hash
	maxHeadNum            uint64
	forkReplayActive      bool
	headGen               uint64
	seenHeadRing          []tcommon.Hash
	seenHeadPos           int
	seenHeadSet           map[tcommon.Hash]struct{}
	lastSweepAt           time.Time
	nowFunc               func() time.Time
	allowExchange         func() bool
	dynamicExchangePolicy bool
	canonicalHeadTimeFn   func() int64
	fullTracker           *gtronlog.DegradationTracker
	pendingCount          atomic.Int64
	rejectedFull          atomic.Uint64
}

// New creates a new transaction pool.
func New(opts ...Option) *TxPool {
	return NewWithExchangePolicy(nil, opts...)
}

// NewWithExchangePolicy uses the node's current exchange policy at admission.
func NewWithExchangePolicy(allowExchange func() bool, opts ...Option) *TxPool {
	pool := &TxPool{
		pending:        make(map[tcommon.Hash]poolEntry),
		maxSize:        defaultMaxPoolSize,
		maxBytes:       defaultMaxPoolBytes,
		pendingTimeout: defaultPendingTimeout,
		allowExchange:  allowExchange,
		fullTracker:    gtronlog.NewDegradationTracker(poolFullLogSummaryInterval),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(pool)
		}
	}
	return pool
}

// stripTransactionRet clears field-5 Ret and outer unknown fields without
// mutating tx or value-copying protobuf v2's DoNotCopy MessageState/sizeCache
// (java-tron #7050), while preserving verified ECDSA signer memos.
func stripTransactionRet(tx *types.Transaction) *types.Transaction {
	return tx.CloneWithoutRet()
}

func (pool *TxPool) now() time.Time {
	if pool.nowFunc != nil {
		return pool.nowFunc()
	}
	return time.Now()
}

// Add validates and adds a transaction to the pool.
func (pool *TxPool) Add(tx *types.Transaction) error {
	return pool.admit(stripTransactionRet(tx), nil, nil)
}

// HasExchangePolicy reports whether the pool was configured with an explicit
// ExchangeTransactionContract admission callback.
func (pool *TxPool) HasExchangePolicy() bool {
	return pool != nil && pool.allowExchange != nil
}

// UsesDynamicExchangePolicy reports whether the pool's exchange policy tracks
// AllowHardenExchangeCalculation from DynamicProperties.
func (pool *TxPool) UsesDynamicExchangePolicy() bool {
	return pool != nil && pool.dynamicExchangePolicy
}

// AddWithExchangeDecision admits tx using an exchange-policy decision already
// evaluated against the caller's pinned committed state view.
func (pool *TxPool) AddWithExchangeDecision(tx *types.Transaction, allowExchange bool) error {
	clean := stripTransactionRet(tx)
	return pool.admitWithPolicy(clean, nil, nil, &allowExchange)
}

func (pool *TxPool) checkEnvelope(tx *types.Transaction) error {
	return pool.checkEnvelopeWithPolicy(tx, nil)
}

func (pool *TxPool) checkEnvelopeWithPolicy(tx *types.Transaction, allowExchangeOverride *bool) error {
	if tx.Contract() == nil {
		return ErrNoContract
	}
	if len(tx.Proto().RawData.Contract) != 1 {
		return ErrTooManyContracts
	}
	if len(tx.Proto().RawData.Auths) > 0 {
		return ErrAuthsNotAllowed
	}
	if tx.ContractType() == corepb.Transaction_Contract_ExchangeTransactionContract {
		allowed := false
		if allowExchangeOverride != nil {
			allowed = *allowExchangeOverride
		} else if pool.allowExchange != nil {
			allowed = pool.allowExchange()
		}
		if !allowed {
			return ErrExchangeRejected
		}
	}
	return nil
}

// admit runs policy callbacks outside the mutex. For a dropped transaction
// the generation check, unmarking and insertion form one critical section.
func (pool *TxPool) admit(tx *types.Transaction, reorgSeq *uint64, validationErr error) error {
	return pool.admitWithPolicy(tx, reorgSeq, validationErr, nil)
}

func (pool *TxPool) admitWithPolicy(tx *types.Transaction, reorgSeq *uint64, validationErr error, allowExchangeOverride *bool) error {
	if validationErr == nil {
		validationErr = pool.checkEnvelopeWithPolicy(tx, allowExchangeOverride)
	}
	if validationErr != nil && (reorgSeq == nil || isDuplicateValidationErr(validationErr)) {
		return validationErr
	}
	hash := types.CanonicalJavaTransactionHash(tx)
	wireHash := tx.Hash()
	var aliasHash tcommon.Hash
	if wireHash != hash {
		aliasHash = wireHash
	}
	now := pool.now()
	entry := poolEntry{
		tx:        tx,
		wireHash:  aliasHash,
		addedAt:   now,
		sizeBytes: tx.Size(),
		shielded:  tx.ContractType() == corepb.Transaction_Contract_ShieldedTransferContract,
		pq:        len(tx.Proto().GetPqAuthSig()) > 0,
	}
	pool.mu.Lock()
	if reorgSeq != nil {
		if pool.recentMinedA[hash] > *reorgSeq || pool.recentMinedB[hash] > *reorgSeq {
			pool.mu.Unlock()
			return ErrAlreadyKnown
		}
		delete(pool.recentMinedA, hash)
		delete(pool.recentMinedB, hash)
		if aliasHash != (tcommon.Hash{}) {
			delete(pool.recentMinedA, aliasHash)
			delete(pool.recentMinedB, aliasHash)
		}
		if validationErr != nil {
			pool.mu.Unlock()
			return validationErr
		}
	}
	if existing, exists := pool.pending[hash]; exists {
		pool.mu.Unlock()
		existing.tx.CopySignerCacheFrom(tx)
		return ErrAlreadyKnown
	}
	if pool.isRecentlyMinedLocked(hash) || (aliasHash != (tcommon.Hash{}) && pool.isRecentlyMinedLocked(aliasHash)) {
		pool.mu.Unlock()
		return ErrAlreadyKnown
	}
	dec, err := pool.addLocked(hash, entry)
	pendingCount, capacity := len(pool.pending), pool.maxSize
	pool.mu.Unlock()
	if err != nil {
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
		return err
	}
	logPoolRecovered(dec, pendingCount, capacity)
	return nil
}

func (pool *TxPool) subPoolFullLocked(entry poolEntry) bool {
	return entry.shielded && pool.pendingShielded >= maxPendingShielded ||
		entry.pq && pool.pendingPQ >= maxPendingPQ
}

// addLocked owns all successful admissions, including reorg re-pushes.
// deletePendingLocked is its inverse for every removal and eviction path.
func (pool *TxPool) addLocked(hash tcommon.Hash, entry poolEntry) (gtronlog.DegradationDecision, error) {
	var dec gtronlog.DegradationDecision
	now := entry.addedAt
	size := int64(entry.sizeBytes)
	evicted := 0
	if (pool.isFullForLocked(size) || pool.subPoolFullLocked(entry)) &&
		(pool.lastSweepAt.IsZero() || now.Sub(pool.lastSweepAt) >= poolFullOnDemandSweepInterval) {
		cutoff, liveBounded := pool.effectiveHeadTimeLocked(0)
		evicted = pool.evictExpiredLocked(cutoff, liveBounded, now)
	}
	if pool.isFullForLocked(size) {
		if pool.fullTracker != nil {
			dec = pool.fullTracker.ObserveDegraded(now)
		}
		return dec, ErrPoolFull
	}
	if pool.subPoolFullLocked(entry) {
		return dec, ErrPoolFull
	}
	pool.nextSeq++
	entry.seq, entry.admittedHeadGen, entry.admittedHeadTime = pool.nextSeq, pool.headGen, pool.lastHeadTimeMs
	pool.pending[hash] = entry
	if entry.wireHash != (tcommon.Hash{}) {
		if pool.wireAliases == nil {
			pool.wireAliases = make(map[tcommon.Hash]tcommon.Hash)
		}
		pool.wireAliases[entry.wireHash] = hash
	}
	if entry.shielded {
		pool.pendingShielded++
	}
	if entry.pq {
		pool.pendingPQ++
	}
	pool.totalBytes += size
	pool.pendingCount.Store(int64(len(pool.pending)))
	if evicted > 0 && pool.fullTracker != nil && pool.isHealthyLocked() {
		dec = pool.fullTracker.ObserveHealthy(now)
	}
	return dec, nil
}

func (pool *TxPool) isFullForLocked(extraBytes int64) bool {
	if len(pool.pending) >= pool.maxSize {
		return true
	}
	if pool.maxBytes > 0 && pool.totalBytes+extraBytes > pool.maxBytes {
		return true
	}
	return false
}

func (pool *TxPool) isHealthyLocked() bool {
	if len(pool.pending) >= pool.maxSize {
		return false
	}
	if pool.maxBytes > 0 && pool.totalBytes >= pool.maxBytes {
		return false
	}
	return true
}

func (pool *TxPool) deletePendingLocked(hash tcommon.Hash) bool {
	if canon, ok := pool.wireAliases[hash]; ok {
		hash = canon
	}
	entry, ok := pool.pending[hash]
	if !ok {
		return false
	}
	delete(pool.pending, hash)
	if entry.wireHash != (tcommon.Hash{}) {
		delete(pool.wireAliases, entry.wireHash)
	}
	if entry.shielded {
		pool.pendingShielded--
	}
	if entry.pq {
		pool.pendingPQ--
	}
	pool.pendingCount.Store(int64(len(pool.pending)))
	pool.totalBytes -= int64(entry.sizeBytes)
	if pool.totalBytes < 0 {
		pool.totalBytes = 0
	}
	return true
}

// SetCanonicalHeadTimeFunc sets or clears the lock-free live canonical head
// timestamp callback (see WithCanonicalHeadTimeFunc).
func (pool *TxPool) SetCanonicalHeadTimeFunc(fn func() int64) {
	if pool == nil {
		return
	}
	pool.mu.Lock()
	pool.canonicalHeadTimeFn = fn
	pool.mu.Unlock()
}

// ResetHeadTime resets the pool's canonical head timestamp without altering
// wall-clock residence timeouts. Used on fork switches when the replacement
// canonical branch has an earlier tip timestamp than a discarded missed-slot
// branch.
func (pool *TxPool) ResetHeadTime(headBlockTimeMs int64) {
	if pool == nil {
		return
	}
	pool.mu.Lock()
	pool.lastHeadTimeMs = headBlockTimeMs
	pool.headGen++
	pool.mu.Unlock()
}

// Get returns a transaction by hash, or nil if not found.
func (pool *TxPool) Get(hash tcommon.Hash) *types.Transaction {
	pool.mu.RLock()
	defer pool.mu.RUnlock()
	if entry, ok := pool.pending[hash]; ok {
		return entry.tx
	}
	if canon, ok := pool.wireAliases[hash]; ok {
		return pool.pending[canon].tx
	}
	return nil
}

// PropagateSignerCache copies any already-verified ECDSA signer memo from a
// matching pending pool transaction onto tx (verifying byte-for-byte identical
// canonical RawData and Signature slices). Returns true when at least one
// verified signer memo was propagated onto tx.
func (pool *TxPool) PropagateSignerCache(tx *types.Transaction) bool {
	if pool == nil || tx == nil || pool.pendingCount.Load() == 0 {
		return false
	}
	if tx.HasVerifiedSigners(false) && tx.HasVerifiedSigners(true) {
		return true
	}
	hash := types.CanonicalJavaTransactionHash(tx)
	pool.mu.RLock()
	entry, ok := pool.pending[hash]
	pool.mu.RUnlock()
	if !ok || entry.tx == nil {
		return false
	}
	return tx.CopySignerCacheFrom(entry.tx)
}

// PropagateBlockSignerCaches copies already-verified ECDSA signer memos from
// matching pending pool transactions onto block's transactions in one batched
// RLock lookup, returning the number of transactions warmed from the pool.
func (pool *TxPool) PropagateBlockSignerCaches(block *types.Block) int {
	if pool == nil || block == nil || pool.pendingCount.Load() == 0 {
		return 0
	}
	if pb := block.Proto(); pb == nil || len(pb.GetTransactions()) == 0 {
		return 0
	}
	txs := block.Transactions()
	if len(txs) == 0 {
		return 0
	}
	hashes := make([]tcommon.Hash, len(txs))
	for i, tx := range txs {
		if tx != nil {
			hashes[i] = types.CanonicalJavaTransactionHash(tx)
		}
	}
	var matches []*types.Transaction
	var matchIdxs []int
	pool.mu.RLock()
	if len(pool.pending) > 0 {
		for i, h := range hashes {
			if txs[i] == nil {
				continue
			}
			if entry, ok := pool.pending[h]; ok && entry.tx != nil {
				if matches == nil {
					matches = make([]*types.Transaction, 0, len(txs))
					matchIdxs = make([]int, 0, len(txs))
				}
				matches = append(matches, entry.tx)
				matchIdxs = append(matchIdxs, i)
			}
		}
	}
	pool.mu.RUnlock()
	warmed := 0
	for k, src := range matches {
		if txs[matchIdxs[k]].CopySignerCacheFrom(src) {
			warmed++
		}
	}
	return warmed
}

// PropagateBlocksSignerCaches propagates verified ECDSA signer memos from
// matching pending pool entries across a batch of blocks.
func (pool *TxPool) PropagateBlocksSignerCaches(blocks []*types.Block) int {
	if pool == nil || len(blocks) == 0 || pool.pendingCount.Load() == 0 {
		return 0
	}
	warmed := 0
	for _, block := range blocks {
		warmed += pool.PropagateBlockSignerCaches(block)
	}
	return warmed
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
	if _, ok := pool.wireAliases[hash]; ok {
		return true
	}
	return pool.isRecentlyMinedLocked(hash)
}

// Pending returns all pending transactions in deterministic FIFO admission
// order, matching java-tron Manager.pendingTransactions (LinkedBlockingQueue).
func (pool *TxPool) Pending() []*types.Transaction {
	pool.mu.RLock()
	entries := make([]poolEntry, 0, len(pool.pending))
	for _, entry := range pool.pending {
		entries = append(entries, entry)
	}
	pool.mu.RUnlock()
	slices.SortFunc(entries, func(a, b poolEntry) int {
		return cmp.Compare(a.seq, b.seq)
	})
	txs := make([]*types.Transaction, len(entries))
	for i := range entries {
		txs[i] = entries[i].tx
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
	blockNum := block.Number()
	blockHash := block.Hash()
	parentHash := block.ParentHash()
	historicalBlock := blockTimeMs > minEpochTimestampMs &&
		now.UnixMilli()-blockTimeMs > int64(recentMinedMaxBlockAge/time.Millisecond)
	if historicalBlock {
		// Fast path during historical sync with empty pool: skip tx hashing and
		// recentMined tracking, while still recording authoritative canonical
		// head identity and timestamp so later reorgs and periodic PruneExpired
		// never see stale or uninitialized head state.
		pool.mu.Lock()
		if len(pool.pending) == 0 && pool.activeReorgs == 0 {
			pool.recordCanonicalHeadLocked(blockNum, blockHash, parentHash, blockTimeMs)
			pool.mu.Unlock()
			return
		}
		pool.mu.Unlock()
	}

	txs := block.Transactions()
	var hashes []tcommon.Hash
	var wireAliases []tcommon.Hash
	if len(txs) > 0 {
		hashes = make([]tcommon.Hash, 0, len(txs))
		for _, tx := range txs {
			if tx != nil {
				canon := types.CanonicalJavaTransactionHash(tx)
				hashes = append(hashes, canon)
				if wire := tx.Hash(); wire != canon {
					wireAliases = append(wireAliases, wire)
				}
			}
		}
	}

	pool.mu.Lock()
	pool.recordCanonicalHeadLocked(blockNum, blockHash, parentHash, blockTimeMs)
	for _, h := range hashes {
		pool.deletePendingLocked(h)
		if !historicalBlock || pool.activeReorgs != 0 {
			pool.recordRecentMinedLocked(h)
		}
	}
	if !historicalBlock || pool.activeReorgs != 0 {
		for _, alias := range wireAliases {
			pool.recordRecentMinedLocked(alias)
		}
	}
	pool.evictExpiredLocked(pool.lastHeadTimeMs, false, now)
	pendingCount := len(pool.pending)
	capacity := pool.maxSize
	var dec gtronlog.DegradationDecision
	if pool.fullTracker != nil && pool.isHealthyLocked() {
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
	// One snapshot protects later candidates as well as the one currently
	// being validated. Even historical OnBlock calls must record these races.
	pool.mu.Lock()
	reorgSeq := pool.minedSeq
	pool.activeReorgs++
	pool.mu.Unlock()
	defer func() {
		pool.mu.Lock()
		pool.activeReorgs--
		pool.mu.Unlock()
	}()
	// Reset canonical head timestamp to the replacement branch tip even when no
	// dropped-only candidates exist, so missed-slot timestamps on the discarded
	// branch never cause false expirations on the new canonical branch.
	var newTip *types.Block
	for _, b := range applied {
		if b != nil && (newTip == nil || b.Number() >= newTip.Number()) {
			newTip = b
		}
	}
	if newTip != nil {
		pool.mu.Lock()
		// Fence delayed async ReorgRePush callbacks across arbitrarily long forks:
		// 1) If newTip was already observed in seenHeadSet or matches current head,
		//    the callback is a pure no-op on head/headGen.
		// 2) If newTip is below the pool's canonical high-water mark maxHeadNum—or
		//    at maxHeadNum while the pool is actively replaying a fork prefix—this
		//    callback is strictly obsolete even if seenHeadRing evicted newTip on a
		//    >1024-block reorg.
		_, seenTip := pool.seenHeadSet[newTip.Hash()]
		alreadySeenNewTip := newTip.Number() > 0 && newTip.Hash() != (tcommon.Hash{}) && seenTip
		alreadyAtNewTip := newTip.Number() > 0 &&
			pool.lastHeadNum == newTip.Number() &&
			pool.lastHeadHash == newTip.Hash() &&
			pool.lastHeadTimeMs == newTip.Timestamp()
		staleHeightOrReplay := newTip.Number() > 0 &&
			(newTip.Number() < pool.maxHeadNum || (newTip.Number() == pool.maxHeadNum && pool.forkReplayActive))
		shouldReset := false
		if !alreadySeenNewTip && !alreadyAtNewTip && !staleHeightOrReplay {
			if pool.lastHeadNum == 0 {
				shouldReset = true
			} else if pool.lastHeadHash != (tcommon.Hash{}) {
				for _, b := range dropped {
					if b != nil && b.Hash() == pool.lastHeadHash {
						shouldReset = true
						break
					}
				}
				if !shouldReset {
					for _, b := range applied {
						if b != nil && b.ParentHash() == pool.lastHeadHash {
							shouldReset = true
							break
						}
					}
				}
			}
		}
		if shouldReset {
			pool.lastHeadTimeMs = newTip.Timestamp()
			if newTip.Number() > 0 {
				if newTip.Number() > pool.maxHeadNum {
					pool.maxHeadNum = newTip.Number()
					pool.forkReplayActive = false
				}
				pool.lastHeadNum = newTip.Number()
				pool.lastHeadHash = newTip.Hash()
				pool.recordSeenHeadHashLocked(newTip.Hash())
			}
			for _, b := range applied {
				if b != nil && b.Number() > 0 {
					pool.recordSeenHeadHashLocked(b.Hash())
				}
			}
			pool.headGen++
		}
		pool.mu.Unlock()
	}
	kept := make(map[tcommon.Hash]struct{})
	for _, b := range applied {
		if b == nil {
			continue
		}
		for _, tx := range b.Transactions() {
			if tx != nil {
				kept[types.CanonicalJavaTransactionHash(tx)] = struct{}{}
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
			h := types.CanonicalJavaTransactionHash(tx)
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

	reAdded := 0
	for _, tx := range candidates {
		clean := stripTransactionRet(tx)
		var err error
		if validateFn != nil {
			err = validateFn(clean)
		}
		if pool.admit(clean, &reorgSeq, err) == nil {
			reAdded++
		}
	}
	return reAdded
}

func isDuplicateValidationErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return msg == "duplicate transaction" || len(msg) >= len("duplicate transaction") && msg[:len("duplicate transaction")] == "duplicate transaction"
}

func (pool *TxPool) recordCanonicalHeadLocked(blockNum uint64, blockHash, parentHash tcommon.Hash, blockTimeMs int64) {
	pool.minedSeq++
	isForkStep := blockNum > 0 && pool.lastHeadNum > 0 &&
		(blockNum <= pool.lastHeadNum ||
			(parentHash != (tcommon.Hash{}) && pool.lastHeadHash != (tcommon.Hash{}) && parentHash != pool.lastHeadHash))
	if isForkStep || (blockNum > 0 && pool.lastHeadNum == 0) {
		pool.lastHeadTimeMs = blockTimeMs
	} else if blockTimeMs > pool.lastHeadTimeMs {
		pool.lastHeadTimeMs = blockTimeMs
	}
	if blockNum > 0 {
		if blockNum > pool.maxHeadNum {
			pool.maxHeadNum = blockNum
			pool.forkReplayActive = false
		} else if blockNum != pool.lastHeadNum || blockHash != pool.lastHeadHash {
			pool.forkReplayActive = true
		}
		pool.lastHeadNum = blockNum
		pool.lastHeadHash = blockHash
		pool.recordSeenHeadHashLocked(blockHash)
	}
	pool.headGen++
}

func (pool *TxPool) recordSeenHeadHashLocked(h tcommon.Hash) {
	if h == (tcommon.Hash{}) {
		return
	}
	if pool.seenHeadSet == nil {
		pool.seenHeadSet = make(map[tcommon.Hash]struct{})
	}
	if _, ok := pool.seenHeadSet[h]; ok {
		return
	}
	if len(pool.seenHeadRing) < seenHeadHashCap {
		pool.seenHeadRing = append(pool.seenHeadRing, h)
	} else {
		evict := pool.seenHeadRing[pool.seenHeadPos]
		delete(pool.seenHeadSet, evict)
		pool.seenHeadRing[pool.seenHeadPos] = h
		pool.seenHeadPos = (pool.seenHeadPos + 1) % seenHeadHashCap
	}
	pool.seenHeadSet[h] = struct{}{}
}

func (pool *TxPool) effectiveHeadTimeLocked(hintHeadTimeMs int64) (effective int64, liveBounded bool) {
	effective = pool.lastHeadTimeMs
	if hintHeadTimeMs > 0 && (effective == 0 || hintHeadTimeMs < effective) {
		effective = hintHeadTimeMs
	}
	if pool.canonicalHeadTimeFn != nil {
		if live := pool.canonicalHeadTimeFn(); live > 0 {
			liveBounded = true
			if effective == 0 || live < effective {
				effective = live
			}
		}
	}
	return effective, liveBounded
}

// PruneExpired evicts pending transactions whose on-chain expiration has passed
// the canonical head timestamp or whose pool residence time exceeds
// pendingTimeout. Once canonical block hooks have established a numbered head
// (lastHeadNum > 0), headBlockTimeMs never overwrites lastHeadTimeMs upward so
// a delayed periodic prune or transitional failed-reorg head sample cannot
// advance the pool's clock, while a lower headBlockTimeMs still bounds this
// sweep's cutoff so transactions admitted on a newly published replacement fork
// tip are never evicted before deferred block hooks run.
func (pool *TxPool) PruneExpired(headBlockTimeMs int64) int {
	if pool == nil {
		return 0
	}
	now := pool.now()
	pool.mu.Lock()
	if pool.lastHeadNum == 0 && headBlockTimeMs > pool.lastHeadTimeMs {
		pool.lastHeadTimeMs = headBlockTimeMs
	}
	cutoff, liveBounded := pool.effectiveHeadTimeLocked(headBlockTimeMs)
	evicted := pool.evictExpiredLocked(cutoff, liveBounded, now)
	pendingCount := len(pool.pending)
	capacity := pool.maxSize
	var dec gtronlog.DegradationDecision
	if pool.fullTracker != nil && pool.isHealthyLocked() {
		dec = pool.fullTracker.ObserveHealthy(now)
	}
	pool.mu.Unlock()
	logPoolRecovered(dec, pendingCount, capacity)
	return evicted
}

func (pool *TxPool) evictExpiredLocked(headBlockTimeMs int64, liveBounded bool, now time.Time) int {
	pool.lastSweepAt = now
	if len(pool.pending) == 0 {
		return 0
	}
	evicted := 0
	timeout := pool.pendingTimeout
	for h, entry := range pool.pending {
		// Without a positive live canonical-head reading, an entry admitted since
		// the last authoritative head hook may have been validated against a newly
		// published replacement fork tip whose timestamp is earlier than the
		// pool's stale lastHeadTimeMs (or a delayed PruneExpired hint). Defer
		// on-chain expiration until the next authoritative head update advances
		// headGen, while still enforcing wall-clock pendingTimeout unconditionally.
		skipOnChainExp := !liveBounded &&
			entry.admittedHeadGen == pool.headGen &&
			(pool.lastHeadNum > 0 || headBlockTimeMs <= entry.admittedHeadTime)
		if !skipOnChainExp && headBlockTimeMs > 0 {
			if exp := entry.tx.Expiration(); exp > 0 && exp <= headBlockTimeMs {
				pool.deletePendingLocked(h)
				evicted++
				continue
			}
		}
		if timeout > 0 && !entry.addedAt.IsZero() && now.Sub(entry.addedAt) > timeout {
			pool.deletePendingLocked(h)
			evicted++
		}
	}
	return evicted
}

func (pool *TxPool) recordRecentMinedLocked(hash tcommon.Hash) {
	if pool.recentMinedA == nil || len(pool.recentMinedA) >= recentMinedGenSize && pool.recentMinedA[hash] == 0 {
		pool.recentMinedB = pool.recentMinedA
		pool.recentMinedA = make(map[tcommon.Hash]uint64)
	}
	// Refresh even an existing mark when a replacement branch mines it again.
	pool.recentMinedA[hash] = pool.minedSeq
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
	pool.deletePendingLocked(hash)
	pendingCount := len(pool.pending)
	capacity := pool.maxSize
	var dec gtronlog.DegradationDecision
	if pool.fullTracker != nil && pool.isHealthyLocked() {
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
		pool.deletePendingLocked(h)
	}
	pendingCount := len(pool.pending)
	capacity := pool.maxSize
	var dec gtronlog.DegradationDecision
	if pool.fullTracker != nil && pool.isHealthyLocked() {
		dec = pool.fullTracker.ObserveHealthy(now)
	}
	pool.mu.Unlock()
	logPoolRecovered(dec, pendingCount, capacity)
}

// TotalBytes returns the aggregate serialized byte size of pending transactions.
func (pool *TxPool) TotalBytes() int64 {
	pool.mu.RLock()
	defer pool.mu.RUnlock()
	return pool.totalBytes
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
