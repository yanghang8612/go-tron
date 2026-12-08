package net

import (
	"sync"
	"sync/atomic"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

const (
	seenCacheSize         = 50_000 // matches java-tron AdvService trxCache size (50,000)
	blockCacheMaxSize     = 32     // matches/exceeds java-tron AdvService blockCache (10)
	blockCacheTTL         = time.Minute
	maxSpreadSize         = 1_000
	spreadInterval        = 30 * time.Millisecond
	blockProducedInterval = 3 * time.Second // items older than this are dropped at flush
)

type cachedBlockEntry struct {
	block   *types.Block
	addedAt time.Time
}

type spreadItem struct {
	invType corepb.Inventory_InventoryType
	hash    tcommon.Hash
	origin  *p2p.Peer // nil if locally produced; skip this peer at flush
	addedAt time.Time
}

// BroadcastService manages inventory-based gossip for new blocks and transactions.
// The design mirrors java-tron's AdvService: items are queued in a global spread
// list, then flushed every 30 ms as per-peer batched INV messages.  Blocks bypass
// the ticker and trigger an immediate async flush because they are time-critical.
type BroadcastService struct {
	getPeers func() []*p2p.Peer

	mu             sync.Mutex
	seenA          map[tcommon.Hash]struct{} // current seen-generation
	seenB          map[tcommon.Hash]struct{} // previous seen-generation (two-gen LRU)
	txCacheA       map[tcommon.Hash]*types.Transaction
	txCacheB       map[tcommon.Hash]*types.Transaction
	blockCache     map[tcommon.Hash]cachedBlockEntry
	blockCacheOrd  []tcommon.Hash
	toSpreadBlocks []spreadItem
	toSpreadTxs    []spreadItem
	trxCount       trxBroadcastWindow
	onSpread       func(peer *p2p.Peer, invType corepb.Inventory_InventoryType, hashes []tcommon.Hash)
	shouldSkip     func(peer *p2p.Peer, invType corepb.Inventory_InventoryType, hash tcommon.Hash) bool

	dispatchMu sync.RWMutex
	stopped    atomic.Bool
	wg         sync.WaitGroup
	quit       chan struct{}
	stopOnce   sync.Once
}

// NewBroadcastService creates a new broadcast service.
func NewBroadcastService(getPeers func() []*p2p.Peer) *BroadcastService {
	return &BroadcastService{
		getPeers:   getPeers,
		seenA:      make(map[tcommon.Hash]struct{}),
		seenB:      make(map[tcommon.Hash]struct{}),
		txCacheA:   make(map[tcommon.Hash]*types.Transaction),
		txCacheB:   make(map[tcommon.Hash]*types.Transaction),
		blockCache: make(map[tcommon.Hash]cachedBlockEntry, blockCacheMaxSize),
		quit:       make(chan struct{}),
	}
}

// SetPeersFunc sets the function used to get handshaked peers.
func (bs *BroadcastService) SetPeersFunc(fn func() []*p2p.Peer) {
	if bs == nil {
		return
	}
	bs.mu.Lock()
	bs.getPeers = fn
	bs.mu.Unlock()
}

// SetOnSpreadFunc registers a callback invoked immediately before an inventory
// batch is queued for a peer, allowing handlers to record advertised hashes.
func (bs *BroadcastService) SetOnSpreadFunc(fn func(peer *p2p.Peer, invType corepb.Inventory_InventoryType, hashes []tcommon.Hash)) {
	if bs == nil {
		return
	}
	bs.mu.Lock()
	bs.onSpread = fn
	bs.mu.Unlock()
}

// SetShouldSkipFunc registers a per-peer, per-item predicate checked during
// flush to suppress redundant INV echoes to peers that already advertised or
// received the item.
func (bs *BroadcastService) SetShouldSkipFunc(fn func(peer *p2p.Peer, invType corepb.Inventory_InventoryType, hash tcommon.Hash) bool) {
	if bs == nil {
		return
	}
	bs.mu.Lock()
	bs.shouldSkip = fn
	bs.mu.Unlock()
}

// Start launches the spread goroutine.
func (bs *BroadcastService) Start() {
	if bs == nil {
		return
	}
	bs.dispatchMu.RLock()
	if bs.stopped.Load() {
		bs.dispatchMu.RUnlock()
		return
	}
	bs.wg.Add(1)
	bs.dispatchMu.RUnlock()
	go bs.spreadLoop()
}

// Stop shuts down the broadcast service and waits for background flush loops.
func (bs *BroadcastService) Stop() {
	if bs == nil {
		return
	}
	bs.dispatchMu.Lock()
	bs.stopped.Store(true)
	bs.stopOnce.Do(func() { close(bs.quit) })
	bs.dispatchMu.Unlock()
	bs.wg.Wait()
}

func (bs *BroadcastService) triggerFlush() {
	bs.dispatchMu.RLock()
	if bs.stopped.Load() {
		bs.dispatchMu.RUnlock()
		return
	}
	bs.wg.Add(1)
	bs.dispatchMu.RUnlock()
	go func() {
		defer bs.wg.Done()
		bs.flush()
	}()
}

// BroadcastBlock queues a block produced locally for immediate spread to all peers.
func (bs *BroadcastService) BroadcastBlock(block *types.Block) {
	if bs == nil || block == nil {
		return
	}
	bs.cacheBlock(block)
	if bs.enqueue(corepb.Inventory_BLOCK, block.Hash(), nil) {
		bs.triggerFlush()
	}
}

// BroadcastBlockFrom queues a relayed block, excluding the originating peer.
func (bs *BroadcastService) BroadcastBlockFrom(block *types.Block, origin *p2p.Peer) {
	if bs == nil || block == nil {
		return
	}
	bs.cacheBlock(block)
	if bs.enqueue(corepb.Inventory_BLOCK, block.Hash(), origin) {
		bs.triggerFlush()
	}
}

func (bs *BroadcastService) cacheBlock(block *types.Block) {
	if bs == nil || block == nil {
		return
	}
	hash := block.Hash()
	now := time.Now()
	bs.mu.Lock()
	if bs.blockCache == nil {
		bs.blockCache = make(map[tcommon.Hash]cachedBlockEntry, blockCacheMaxSize)
	}
	if _, exists := bs.blockCache[hash]; !exists {
		bs.blockCacheOrd = append(bs.blockCacheOrd, hash)
		for len(bs.blockCacheOrd) > blockCacheMaxSize {
			oldest := bs.blockCacheOrd[0]
			bs.blockCacheOrd = bs.blockCacheOrd[1:]
			delete(bs.blockCache, oldest)
		}
	}
	bs.blockCache[hash] = cachedBlockEntry{block: block, addedAt: now}
	// Mirror java-tron AdvService.broadcast: also cache the block's transactions
	// so late FETCH_INV_DATA(TRX) requests succeed after the block mines them.
	if bs.txCacheA == nil {
		bs.txCacheA = make(map[tcommon.Hash]*types.Transaction)
		bs.txCacheB = make(map[tcommon.Hash]*types.Transaction)
	}
	for _, tx := range block.Transactions() {
		if tx == nil {
			continue
		}
		th := tx.Hash()
		if _, ok := bs.txCacheA[th]; ok {
			continue
		}
		if len(bs.txCacheA) >= seenCacheSize {
			bs.txCacheB = bs.txCacheA
			bs.txCacheA = make(map[tcommon.Hash]*types.Transaction)
		}
		bs.txCacheA[th] = cleanTxForRelay(tx)
	}
	bs.mu.Unlock()
}

// cleanTxForRelay returns a transaction safe to cache and serve on P2P
// FETCH_INV_DATA(TRX) without retaining execution results (Ret) or mutating
// the caller's original Transaction protobuf (java-tron #7050).
func cleanTxForRelay(tx *types.Transaction) *types.Transaction {
	if tx == nil || tx.Proto() == nil || len(tx.Proto().Ret) == 0 {
		return tx
	}
	cp := *tx.Proto()
	cp.Ret = nil
	return types.NewTransactionFromPB(&cp)
}

// GetCachedBlock returns a recently broadcast block by hash so peers fetching a
// block we advertised before a short fork switch still receive it instead of
// stalling until java-tron's 20s ADV_TIME_OUT.
func (bs *BroadcastService) GetCachedBlock(hash tcommon.Hash) *types.Block {
	if bs == nil {
		return nil
	}
	now := time.Now()
	bs.mu.Lock()
	defer bs.mu.Unlock()
	entry, ok := bs.blockCache[hash]
	if !ok {
		return nil
	}
	if now.Sub(entry.addedAt) > blockCacheTTL {
		delete(bs.blockCache, hash)
		return nil
	}
	return entry.block
}

// BroadcastTx queues a transaction for the next spread flush (satisfies TxBroadcaster).
// The inventory key is `tx.Hash()` (= SHA-256 of RawData = txID), matching
// java-tron's `TransactionMessage.getMessageId()` override which returns
// the rawData hash (not the full-tx hash that the base Message class
// produces). Mismatch triggers NO_SUCH_MESSAGE and disconnect.
func (bs *BroadcastService) BroadcastTx(tx *types.Transaction) {
	if tx == nil {
		return
	}
	bs.cacheTx(tx)
	if bs.enqueue(corepb.Inventory_TRX, tx.Hash(), nil) {
		bs.trxCount.add(1, time.Now().Unix())
	}
}

// BroadcastTxFrom queues a relayed transaction, excluding the originating peer.
func (bs *BroadcastService) BroadcastTxFrom(tx *types.Transaction, origin *p2p.Peer) {
	if tx == nil {
		return
	}
	bs.cacheTx(tx)
	if bs.enqueue(corepb.Inventory_TRX, tx.Hash(), origin) {
		bs.trxCount.add(1, time.Now().Unix())
	}
}

// RecentTxBroadcastCount returns the number of distinct transactions queued for
// broadcast over the last 60 seconds, mirroring java-tron AdvService.trxCount.
func (bs *BroadcastService) RecentTxBroadcastCount(second int64) int {
	if bs == nil {
		return 0
	}
	return bs.trxCount.sum(second)
}

func (bs *BroadcastService) cacheTx(tx *types.Transaction) {
	hash := tx.Hash()
	bs.mu.Lock()
	defer bs.mu.Unlock()
	if bs.txCacheA == nil {
		bs.txCacheA = make(map[tcommon.Hash]*types.Transaction)
		bs.txCacheB = make(map[tcommon.Hash]*types.Transaction)
	}
	if _, ok := bs.txCacheA[hash]; ok {
		return
	}
	if len(bs.txCacheA) >= seenCacheSize {
		bs.txCacheB = bs.txCacheA
		bs.txCacheA = make(map[tcommon.Hash]*types.Transaction)
	}
	bs.txCacheA[hash] = cleanTxForRelay(tx)
}

// GetCachedTx returns a recently broadcast transaction by hash when it has
// already been evicted or mined out of the live txpool.
func (bs *BroadcastService) GetCachedTx(hash tcommon.Hash) *types.Transaction {
	if bs == nil {
		return nil
	}
	bs.mu.Lock()
	defer bs.mu.Unlock()
	if tx, ok := bs.txCacheA[hash]; ok {
		return tx
	}
	if tx, ok := bs.txCacheB[hash]; ok {
		return tx
	}
	return nil
}

func (bs *BroadcastService) enqueue(invType corepb.Inventory_InventoryType, hash tcommon.Hash, origin *p2p.Peer) bool {
	bs.mu.Lock()
	defer bs.mu.Unlock()
	target := &bs.toSpreadTxs
	if invType == corepb.Inventory_BLOCK {
		target = &bs.toSpreadBlocks
	}
	// Check capacity BEFORE marking seen so saturated TX bursts never suppress
	// future retries or starve urgent block announcements.
	if len(*target) >= maxSpreadSize {
		return false
	}
	if bs.markSeenLocked(hash) {
		return false
	}
	*target = append(*target, spreadItem{
		invType: invType,
		hash:    hash,
		origin:  origin,
		addedAt: time.Now(),
	})
	return true
}

func (bs *BroadcastService) spreadLoop() {
	defer bs.wg.Done()
	ticker := time.NewTicker(spreadInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			bs.flush()
		case <-bs.quit:
			return
		}
	}
}

func (bs *BroadcastService) flush() {
	bs.mu.Lock()
	if len(bs.toSpreadBlocks) == 0 && len(bs.toSpreadTxs) == 0 {
		bs.mu.Unlock()
		return
	}
	items := make([]spreadItem, 0, len(bs.toSpreadBlocks)+len(bs.toSpreadTxs))
	items = append(items, bs.toSpreadBlocks...)
	items = append(items, bs.toSpreadTxs...)
	bs.toSpreadBlocks = nil
	bs.toSpreadTxs = nil
	getPeers := bs.getPeers
	onSpread := bs.onSpread
	shouldSkip := bs.shouldSkip
	bs.mu.Unlock()

	if getPeers == nil {
		return
	}
	peers := getPeers()
	if len(peers) == 0 {
		return
	}

	now := time.Now()

	// Build per-peer, per-type batches (mirrors java-tron InvSender).
	type batchKey struct {
		peer    *p2p.Peer
		invType corepb.Inventory_InventoryType
	}
	batches := make(map[batchKey][][]byte)
	batchHashes := make(map[batchKey][]tcommon.Hash)

	for _, item := range items {
		if item.invType == corepb.Inventory_BLOCK && now.Sub(item.addedAt) > blockProducedInterval {
			continue // block advertisement expired
		}
		h := item.hash
		for _, peer := range peers {
			if peer == item.origin || (shouldSkip != nil && shouldSkip(peer, item.invType, h)) {
				continue // don't echo back to sender or already-informed peer
			}
			k := batchKey{peer: peer, invType: item.invType}
			batches[k] = append(batches[k], h[:])
			batchHashes[k] = append(batchHashes[k], h)
		}
	}

	// Prioritize BLOCK inventory batches before TRX batches (java-tron #7106)
	// so transaction bursts cannot delay block announcements in peer write queues.
	for _, invType := range []corepb.Inventory_InventoryType{corepb.Inventory_BLOCK, corepb.Inventory_TRX} {
		for k, ids := range batches {
			if k.invType != invType {
				continue
			}
			inv := &corepb.Inventory{Type: k.invType, Ids: ids}
			if data, err := proto.Marshal(inv); err == nil {
				if onSpread != nil {
					onSpread(k.peer, k.invType, batchHashes[k])
				}
				k.peer.Send(p2p.MsgInventory, data)
			}
		}
	}
}

// markSeenLocked returns true if already seen, false if new (and marks it).
// Uses two-generation rotation to bound memory without full-clear eviction.
// Must be called with bs.mu held.
func (bs *BroadcastService) markSeenLocked(hash tcommon.Hash) bool {
	if _, ok := bs.seenA[hash]; ok {
		return true
	}
	if _, ok := bs.seenB[hash]; ok {
		return true
	}
	if len(bs.seenA) >= seenCacheSize {
		bs.seenB = bs.seenA
		bs.seenA = make(map[tcommon.Hash]struct{})
	}
	bs.seenA[hash] = struct{}{}
	return false
}
