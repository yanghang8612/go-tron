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
	seq     uint64
}

type blockCacheOrderEntry struct {
	hash tcommon.Hash
	seq  uint64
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

	mu                sync.Mutex
	seenA             map[tcommon.Hash]struct{} // current seen-generation
	seenB             map[tcommon.Hash]struct{} // previous seen-generation (two-gen LRU)
	txCacheA          map[tcommon.Hash]*types.Transaction
	txCacheB          map[tcommon.Hash]*types.Transaction
	blockCache        map[tcommon.Hash]cachedBlockEntry
	blockCacheOrd     []blockCacheOrderEntry
	blockCacheNextSeq uint64
	toSpreadBlocks    []spreadItem
	toSpreadTxs       []spreadItem
	trxCount          trxBroadcastWindow
	onSpread          func(peer *p2p.Peer, invType corepb.Inventory_InventoryType, hashes []tcommon.Hash)
	onSpreadRollback  func(peer *p2p.Peer, invType corepb.Inventory_InventoryType, hashes []tcommon.Hash)
	shouldSkip        func(peer *p2p.Peer, invType corepb.Inventory_InventoryType, hash tcommon.Hash) bool
	filterPeerBatch   func(peer *p2p.Peer, invType corepb.Inventory_InventoryType, items []spreadItem, keepIdx []int) []int
	nowFunc           func() time.Time

	dispatchMu sync.RWMutex
	spreadPeer func(*p2p.Peer) *peerState
	flushMu    sync.Mutex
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

// SetOnSpreadFunc records an inventory batch after successful enqueue.
// A paired rollback hook switches this to the provisional mode described below.
func (bs *BroadcastService) SetOnSpreadFunc(fn func(peer *p2p.Peer, invType corepb.Inventory_InventoryType, hashes []tcommon.Hash)) {
	if bs == nil {
		return
	}
	bs.mu.Lock()
	bs.spreadPeer = nil
	bs.onSpread = fn
	bs.onSpreadRollback = nil
	bs.mu.Unlock()
}

// SetOnSpreadRollbackFunc registers a rollback hook paired with SetOnSpreadFunc.
// When both are set, onSpread runs before queueing the INV frame (preventing a
// race against an immediate FETCH_INV_DATA reply) and onSpreadRollback undoes
// the entry if the outbound queue rejects the frame.
func (bs *BroadcastService) SetOnSpreadRollbackFunc(fn func(peer *p2p.Peer, invType corepb.Inventory_InventoryType, hashes []tcommon.Hash)) {
	if bs == nil {
		return
	}
	bs.mu.Lock()
	bs.onSpreadRollback = fn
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
	// Clear any batch filter so explicit per-item overrides always take effect.
	bs.filterPeerBatch = nil
	bs.mu.Unlock()
}

// SetFilterPeerBatchFunc registers an optional peer-outer batch filter invoked
// once per (peer, invType) during flush, amortizing lock acquisitions across
// all items in the batch.
func (bs *BroadcastService) SetFilterPeerBatchFunc(fn func(peer *p2p.Peer, invType corepb.Inventory_InventoryType, items []spreadItem, keepIdx []int) []int) {
	if bs == nil {
		return
	}
	bs.mu.Lock()
	bs.filterPeerBatch = fn
	bs.mu.Unlock()
}

func (bs *BroadcastService) now() time.Time {
	if bs != nil && bs.nowFunc != nil {
		return bs.nowFunc()
	}
	return time.Now()
}

// Start launches the spread goroutine.
func (bs *BroadcastService) beginDispatch() bool {
	bs.dispatchMu.RLock()
	defer bs.dispatchMu.RUnlock()
	if bs.stopped.Load() {
		return false
	}
	bs.wg.Add(1)
	return true
}

func (bs *BroadcastService) Start() {
	if bs == nil {
		return
	}
	if !bs.beginDispatch() {
		return
	}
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
	if !bs.beginDispatch() {
		return
	}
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

// BroadcastBlockImmediate queues a block produced locally and flushes it
// synchronously onto peer channels before returning. Used from Producer.OnSigned
// (mirroring java-tron BlockHandleImpl.java:51-53) so maintenance blocks hit
// the wire ahead of any PBFT PREPARE emitted during insertBlockLocked.
func (bs *BroadcastService) BroadcastBlockImmediate(block *types.Block) {
	if bs == nil || block == nil {
		return
	}
	if !bs.beginDispatch() {
		return
	}
	defer bs.wg.Done()
	bs.cacheBlock(block)
	if bs.enqueue(corepb.Inventory_BLOCK, block.Hash(), nil) {
		bs.flush()
	}
}

// BroadcastBlockFromImmediate queues a relayed block and flushes it
// synchronously onto peer channels before returning.
func (bs *BroadcastService) BroadcastBlockFromImmediate(block *types.Block, origin *p2p.Peer) {
	if bs == nil || block == nil {
		return
	}
	if !bs.beginDispatch() {
		return
	}
	defer bs.wg.Done()
	bs.cacheBlock(block)
	if bs.enqueue(corepb.Inventory_BLOCK, block.Hash(), origin) {
		bs.flush()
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

func (bs *BroadcastService) trimBlockCacheOrderLocked() {
	i := 0
	for i < len(bs.blockCacheOrd) {
		e := bs.blockCacheOrd[i]
		cur, ok := bs.blockCache[e.hash]
		if ok && cur.seq == e.seq {
			break
		}
		i++
	}
	if i > 0 {
		n := copy(bs.blockCacheOrd, bs.blockCacheOrd[i:])
		clear(bs.blockCacheOrd[n:])
		bs.blockCacheOrd = bs.blockCacheOrd[:n]
	}
	if len(bs.blockCache) == 0 {
		clear(bs.blockCacheOrd)
		bs.blockCacheOrd = bs.blockCacheOrd[:0]
		return
	}
	if len(bs.blockCacheOrd) > 2*blockCacheMaxSize {
		dst := bs.blockCacheOrd[:0]
		for _, e := range bs.blockCacheOrd {
			if cur, ok := bs.blockCache[e.hash]; ok && cur.seq == e.seq {
				dst = append(dst, e)
			}
		}
		clear(bs.blockCacheOrd[len(dst):])
		bs.blockCacheOrd = dst
	}
}

func (bs *BroadcastService) cacheBlock(block *types.Block) {
	if bs == nil || block == nil {
		return
	}
	hash := block.Hash()
	now := bs.now()
	bs.mu.Lock()
	if bs.blockCache == nil {
		bs.blockCache = make(map[tcommon.Hash]cachedBlockEntry, blockCacheMaxSize)
	}
	bs.blockCacheNextSeq++
	seq := bs.blockCacheNextSeq
	if _, exists := bs.blockCache[hash]; !exists {
		bs.trimBlockCacheOrderLocked()
		for len(bs.blockCache) >= blockCacheMaxSize && len(bs.blockCacheOrd) > 0 {
			oldest := bs.blockCacheOrd[0]
			bs.blockCacheOrd[0] = blockCacheOrderEntry{}
			bs.blockCacheOrd = bs.blockCacheOrd[1:]
			if cur, ok := bs.blockCache[oldest.hash]; ok && cur.seq == oldest.seq {
				delete(bs.blockCache, oldest.hash)
			}
		}
	}
	bs.blockCache[hash] = cachedBlockEntry{block: block, addedAt: now, seq: seq}
	bs.blockCacheOrd = append(bs.blockCacheOrd, blockCacheOrderEntry{hash: hash, seq: seq})
	bs.trimBlockCacheOrderLocked()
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
// Constructs a fresh corepb.Transaction struct copying only wire data fields
// to avoid shallow-copying protobuf v2 MessageState/sizeCache (DoNotCopy).
func cleanTxForRelay(tx *types.Transaction) *types.Transaction {
	if tx == nil || tx.Proto() == nil || len(tx.Proto().Ret) == 0 {
		return tx
	}
	orig := tx.Proto()
	cp := &corepb.Transaction{
		RawData:   orig.RawData,
		Signature: orig.Signature,
		PqAuthSig: orig.PqAuthSig,
	}
	if unk := orig.ProtoReflect().GetUnknown(); len(unk) > 0 {
		cp.ProtoReflect().SetUnknown(append([]byte(nil), unk...))
	}
	return types.NewTransactionFromPB(cp)
}

// GetCachedBlock returns a recently broadcast block by hash so peers fetching a
// block we advertised before a short fork switch still receive it instead of
// stalling until java-tron's 20s ADV_TIME_OUT.
func (bs *BroadcastService) GetCachedBlock(hash tcommon.Hash) *types.Block {
	if bs == nil {
		return nil
	}
	now := bs.now()
	bs.mu.Lock()
	defer bs.mu.Unlock()
	entry, ok := bs.blockCache[hash]
	if !ok {
		return nil
	}
	if now.Sub(entry.addedAt) > blockCacheTTL {
		delete(bs.blockCache, hash)
		bs.trimBlockCacheOrderLocked()
		return nil
	}
	return entry.block
}

// EvictCachedBlock removes an invalid pre-broadcast block from blockCache so
// failed post-prebroadcast validation never serves a BAD_BLOCK to peers.
func (bs *BroadcastService) EvictCachedBlock(hash tcommon.Hash) {
	if bs == nil {
		return
	}
	bs.mu.Lock()
	delete(bs.blockCache, hash)
	bs.trimBlockCacheOrderLocked()
	bs.mu.Unlock()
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
	bs.dispatchMu.RLock()
	defer bs.dispatchMu.RUnlock()
	bs.mu.Lock()
	defer bs.mu.Unlock()
	if bs.stopped.Load() {
		return false
	}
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
	bs.flushMu.Lock()
	defer bs.flushMu.Unlock()
	bs.mu.Lock()
	if len(bs.toSpreadBlocks) == 0 && len(bs.toSpreadTxs) == 0 {
		bs.mu.Unlock()
		return
	}
	getPeers := bs.getPeers
	onSpread := bs.onSpread
	onSpreadRollback := bs.onSpreadRollback
	shouldSkip := bs.shouldSkip
	filterPeerBatch := bs.filterPeerBatch
	bs.mu.Unlock()

	if getPeers == nil {
		return
	}
	peers := getPeers()
	if len(peers) == 0 {
		// Mirror java-tron AdvService.java:378-400: when no synced peers are
		// currently connected (e.g. startup or partition heal), keep queued
		// items intact until a peer connects or block TTL expires.
		now := bs.now()
		bs.mu.Lock()
		if len(bs.toSpreadBlocks) > 0 {
			live := bs.toSpreadBlocks[:0]
			for _, item := range bs.toSpreadBlocks {
				if now.Sub(item.addedAt) <= blockProducedInterval {
					live = append(live, item)
				}
			}
			bs.toSpreadBlocks = live
		}
		bs.mu.Unlock()
		return
	}

	bs.mu.Lock()
	if len(bs.toSpreadBlocks) == 0 && len(bs.toSpreadTxs) == 0 {
		bs.mu.Unlock()
		return
	}
	blocks := bs.toSpreadBlocks
	txs := bs.toSpreadTxs
	bs.toSpreadBlocks = nil
	bs.toSpreadTxs = nil
	bs.mu.Unlock()

	now := bs.now()
	if len(blocks) > 0 {
		live := blocks[:0]
		for _, item := range blocks {
			if now.Sub(item.addedAt) <= blockProducedInterval {
				live = append(live, item)
			}
		}
		blocks = live
	}

	// Prioritize BLOCK inventory batches before TRX batches (java-tron #7106)
	// so transaction bursts cannot delay block announcements in peer write queues.
	if len(blocks) > 0 {
		bs.flushType(corepb.Inventory_BLOCK, blocks, peers, filterPeerBatch, shouldSkip, onSpread, onSpreadRollback)
	}
	if len(txs) > 0 {
		bs.flushType(corepb.Inventory_TRX, txs, peers, filterPeerBatch, shouldSkip, onSpread, onSpreadRollback)
	}
}

// Queue and publish the advertisement as one operation for that connection.
// Rejected frames never rotate the peer's spread caches. Standalone broadcast
// callbacks run without the handler's lock, including legacy rollback hooks.
func (bs *BroadcastService) sendInventory(peer *p2p.Peer, invType corepb.Inventory_InventoryType, hashes []tcommon.Hash,
	onSpread, rollback func(*p2p.Peer, corepb.Inventory_InventoryType, []tcommon.Hash), send func() bool) {
	if onSpread != nil && rollback != nil {
		onSpread(peer, invType, hashes)
		if !send() {
			rollback(peer, invType, hashes)
		}
		return
	}
	if onSpread == nil {
		bs.mu.Lock()
		lookup := bs.spreadPeer
		bs.mu.Unlock()
		if lookup != nil {
			ps := lookup(peer)
			if ps == nil {
				return
			}
			ps.spreadCommitMu.Lock()
			defer ps.spreadCommitMu.Unlock()
			if send() {
				ps.recordAdvSpread(invType, hashes)
			}
			return
		}
	}
	if send() && onSpread != nil {
		onSpread(peer, invType, hashes)
	}
}

func (bs *BroadcastService) flushType(
	invType corepb.Inventory_InventoryType,
	items []spreadItem,
	peers []*p2p.Peer,
	filterPeerBatch func(peer *p2p.Peer, invType corepb.Inventory_InventoryType, items []spreadItem, keepIdx []int) []int,
	shouldSkip func(peer *p2p.Peer, invType corepb.Inventory_InventoryType, hash tcommon.Hash) bool,
	onSpread func(peer *p2p.Peer, invType corepb.Inventory_InventoryType, hashes []tcommon.Hash),
	onSpreadRollback func(peer *p2p.Peer, invType corepb.Inventory_InventoryType, hashes []tcommon.Hash),
) {
	n := len(items)
	if n == 0 || len(peers) == 0 {
		return
	}

	// Pre-materialize one contiguous hash backing buffer once per flush type so
	// per-peer Inventory encoding never allocates per-(item, peer) hash slices.
	rawBuf := make([]byte, n*tcommon.HashLength)
	allIDs := make([][]byte, n)
	allHashes := make([]tcommon.Hash, n)
	for i := range items {
		off := i * tcommon.HashLength
		copy(rawBuf[off:off+tcommon.HashLength], items[i].hash[:])
		allIDs[i] = rawBuf[off : off+tcommon.HashLength : off+tcommon.HashLength]
		allHashes[i] = items[i].hash
	}

	var (
		fullPrepared     *p2p.PreparedMsg
		fullMarshaled    bool
		fullMarshalOK    bool
		minusOnePrepared map[int]*p2p.PreparedMsg
		keepIdx          = make([]int, 0, n)
		peerIDs          = make([][]byte, 0, n)
		peerHashes       = make([]tcommon.Hash, 0, n)
	)

	for _, peer := range peers {
		if peer == nil {
			continue
		}
		if filterPeerBatch != nil {
			keepIdx = filterPeerBatch(peer, invType, items, keepIdx[:0])
		} else {
			keepIdx = keepIdx[:0]
			for i := range items {
				if peer == items[i].origin || (shouldSkip != nil && shouldSkip(peer, invType, items[i].hash)) {
					continue
				}
				keepIdx = append(keepIdx, i)
			}
		}
		if len(keepIdx) == 0 {
			continue
		}

		if len(keepIdx) == n {
			if !fullMarshaled {
				fullMarshaled = true
				inv := corepb.Inventory{Type: invType, Ids: allIDs}
				if data, err := proto.Marshal(&inv); err == nil {
					fullPrepared = p2p.NewPreparedMsg(p2p.MsgInventory, data)
					fullMarshalOK = true
				}
			}
			if !fullMarshalOK {
				continue
			}
			bs.sendInventory(peer, invType, allHashes, onSpread, onSpreadRollback, func() bool { return peerTrySendPrepared(peer, fullPrepared) })
			continue
		}

		peerIDs = peerIDs[:0]
		peerHashes = peerHashes[:0]
		var missingIdx int
		singleMissing := len(keepIdx) == n-1
		if singleMissing {
			// Indices in keepIdx are strictly ascending in [0, n-1]; sum difference gives the lone omitted index.
			expectedSum := n * (n - 1) / 2
			actualSum := 0
			for _, idx := range keepIdx {
				actualSum += idx
				peerIDs = append(peerIDs, allIDs[idx])
				peerHashes = append(peerHashes, allHashes[idx])
			}
			missingIdx = expectedSum - actualSum
		} else {
			for _, idx := range keepIdx {
				peerIDs = append(peerIDs, allIDs[idx])
				peerHashes = append(peerHashes, allHashes[idx])
			}
		}

		if singleMissing {
			var prepared *p2p.PreparedMsg
			if minusOnePrepared != nil {
				prepared = minusOnePrepared[missingIdx]
			}
			if prepared == nil {
				inv := corepb.Inventory{Type: invType, Ids: peerIDs}
				marshaled, err := proto.Marshal(&inv)
				if err != nil {
					continue
				}
				prepared = p2p.NewPreparedMsg(p2p.MsgInventory, marshaled)
				if minusOnePrepared == nil {
					minusOnePrepared = make(map[int]*p2p.PreparedMsg, 4)
				}
				minusOnePrepared[missingIdx] = prepared
			}
			bs.sendInventory(peer, invType, peerHashes, onSpread, onSpreadRollback, func() bool { return peerTrySendPrepared(peer, prepared) })
			continue
		}

		inv := corepb.Inventory{Type: invType, Ids: peerIDs}
		data, err := proto.Marshal(&inv)
		if err != nil {
			continue
		}
		bs.sendInventory(peer, invType, peerHashes, onSpread, onSpreadRollback, func() bool { return peerTrySend(peer, p2p.MsgInventory, data) })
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
