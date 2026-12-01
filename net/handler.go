package net

import (
	"encoding/binary"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

// peerConnState is the lifecycle state of a peer connection.
type peerConnState uint8

const (
	peerStateInit       peerConnState = iota // connected, no hello yet
	peerStateHandshaked                      // hello exchanged successfully
	peerStateBad                             // hard failure (e.g. genesis mismatch)
)

type advSpreadKey struct {
	invType corepb.Inventory_InventoryType
	hash    tcommon.Hash
}

// peerState tracks per-peer protocol state.
type peerState struct {
	peer             *p2p.Peer
	connState        peerConnState
	rl               *p2p.RateLimiter
	advertisedFrom   *corepb.Endpoint
	cacheConfirmed   bool
	headBlockID      tcommon.Hash
	headNum          uint64
	solidNum         uint64
	lowestBlockNum   uint64
	remainNum        int64
	needSyncFromUs   bool
	lastSyncBlockNum uint64
	hasLastSync      bool
	pbftEpochsSent   map[int64]struct{}

	inventoryLimits peerInventoryLimits

	spreadMu   sync.Mutex
	advSpreadA map[advSpreadKey]struct{}
	advSpreadB map[advSpreadKey]struct{}

	advRecvMu sync.Mutex
	advRecvA  map[advSpreadKey]struct{}
	advRecvB  map[advSpreadKey]struct{}

	syncCacheMu     sync.Mutex
	syncBlockCacheA map[tcommon.Hash]struct{}
	syncBlockCacheB map[tcommon.Hash]struct{}

	connectedAt  time.Time
	advReqMu     sync.Mutex
	advRequested map[tcommon.Hash]time.Time

	blockLatencyMu  sync.Mutex
	blockFetchAvgMs int64
	blockFetchCount int64

	witnessAddr tcommon.Address
	isRelayPeer bool

	rateLimitDrops            atomic.Uint64
	lastRateLimitSummaryNanos atomic.Int64
}

const (
	peerRateLimitSummaryInterval   = time.Minute
	tronCodeVersion                = "4.8.2.4"
	maxAdvBlockSize                = 2*1024*1024 + 1000
	maxAdvBlockFutureMs            = 3000
	maxSyncBlockFetchPerPeer       = 100
	maxTrxBatchBytes               = 1_000_000
	advFetchingTTL                 = 10 * time.Second
	advFetchingMaxSize             = 2000
	advSpreadMaxSize               = 10_000
	syncBlockCacheMaxSize          = 2 * maxChainInventorySize
	syncBlockRangeWindow           = uint64(2 * maxChainInventorySize)
	statusCheckIntervalDefault     = 2 * time.Second
	appHandshakeTimeoutDefault     = 15 * time.Second
	advRequestTimeoutDefault       = 20 * time.Second
	advRequestedMaxSize            = 2000
	txQueueCap                     = 50_000
	txQueueBusyThreshold           = 40_000
	fetchBlockTimeoutDefault       = 200 * time.Millisecond
	fetchBlockCheckIntervalDefault = 50 * time.Millisecond
	blockStallThresholdDefault     = 60 * time.Second
	stallEvictIntervalDefault      = 30 * time.Second
	stallRetentionRatio            = 0.8
)

type txWorkItem struct {
	peer *p2p.Peer
	tx   *types.Transaction
}

type inFlightNextBlock struct {
	hash        tcommon.Hash
	peer        *p2p.Peer
	requestedAt time.Time
}

// TronHandler implements p2p.Handler for the TRON protocol.
type TronHandler struct {
	chain  *core.BlockChain
	pool   *txpool.TxPool
	server *p2p.Server

	mu    sync.RWMutex
	peers map[string]*peerState // peer id → state

	advFetchingMu sync.Mutex
	advFetching   map[tcommon.Hash]time.Time

	syncService  *SyncService
	broadcaster  *BroadcastService
	relay        *RelayService
	pbftHandler  *PbftHandler
	pbftDataSync *PbftDataSyncHandler

	// cheatDetector watches advertised blocks for double-signing by a
	// witness (same height + same witness + different hash). Mirrors
	// java-tron `WitnessProductBlockService` and is exposed via
	// `CheatDetector()` for the NodeInfo RPC. Detection is monitoring
	// only — no consensus or witness state is mutated.
	cheatDetector *dpos.CheatDetector

	statusCheckInterval     time.Duration
	appHandshakeTimeout     time.Duration
	advRequestTimeout       time.Duration
	statusCheckOnce         sync.Once
	stopOnce                sync.Once
	wg                      sync.WaitGroup
	quit                    chan struct{}

	txWorkCh                chan txWorkItem
	txWorkersOnce           sync.Once
	txWorkersActive         atomic.Bool
	txQueueCapOverride      int
	txBusyThresholdOverride int

	fetchBlockMu            sync.Mutex
	inFlightBlock           *inFlightNextBlock
	fetchBlockTimeout       time.Duration
	fetchBlockCheckInterval time.Duration
	hedgeSignal             chan struct{}

	stallMu             sync.Mutex
	lastHeadNum         uint64
	lastHeadChangeAt    time.Time
	lastStallEvictAt    time.Time
	blockStallThreshold time.Duration
	stallEvictInterval  time.Duration
}

// NewTronHandler creates a new TronHandler.
func NewTronHandler(chain *core.BlockChain, pool *txpool.TxPool, broadcaster *BroadcastService) *TronHandler {
	h := &TronHandler{
		chain:                   chain,
		pool:                    pool,
		broadcaster:             broadcaster,
		peers:                   make(map[string]*peerState),
		advFetching:             make(map[tcommon.Hash]time.Time),
		quit:                    make(chan struct{}),
		hedgeSignal:             make(chan struct{}, 1),
		pbftHandler:             NewPbftHandler(chain, chain.DB(), nil, nil),
		pbftDataSync:            NewPbftDataSyncHandler(chain, chain.DB()),
		cheatDetector:           dpos.NewCheatDetector(),
		statusCheckInterval:     statusCheckIntervalDefault,
		appHandshakeTimeout:     appHandshakeTimeoutDefault,
		advRequestTimeout:       advRequestTimeoutDefault,
		fetchBlockTimeout:       fetchBlockTimeoutDefault,
		fetchBlockCheckInterval: fetchBlockCheckIntervalDefault,
		blockStallThreshold:     blockStallThresholdDefault,
		stallEvictInterval:      stallEvictIntervalDefault,
	}
	h.pbftHandler.SetPeersFunc(h.HandshakedPeers)
	if broadcaster != nil {
		broadcaster.SetOnSpreadFunc(h.RecordAdvSpread)
		broadcaster.SetShouldSkipFunc(h.shouldSkipBroadcast)
	}
	return h
}

func recordBoundedSpreadKey(mu *sync.Mutex, a, b *map[advSpreadKey]struct{}, hashes []tcommon.Hash, invType corepb.Inventory_InventoryType) {
	mu.Lock()
	defer mu.Unlock()
	if *a == nil {
		*a = make(map[advSpreadKey]struct{})
		*b = make(map[advSpreadKey]struct{})
	}
	for _, h := range hashes {
		k := advSpreadKey{invType: invType, hash: h}
		if _, ok := (*a)[k]; ok {
			continue
		}
		if len(*a) >= advSpreadMaxSize {
			*b = *a
			*a = make(map[advSpreadKey]struct{})
		}
		(*a)[k] = struct{}{}
	}
}

func hasBoundedSpreadKey(mu *sync.Mutex, a, b *map[advSpreadKey]struct{}, k advSpreadKey) bool {
	mu.Lock()
	defer mu.Unlock()
	if _, ok := (*a)[k]; ok {
		return true
	}
	_, ok := (*b)[k]
	return ok
}

func (ps *peerState) recordAdvSpread(invType corepb.Inventory_InventoryType, hashes []tcommon.Hash) {
	if ps == nil || len(hashes) == 0 {
		return
	}
	recordBoundedSpreadKey(&ps.spreadMu, &ps.advSpreadA, &ps.advSpreadB, hashes, invType)
}

func (ps *peerState) hasAdvSpread(invType corepb.Inventory_InventoryType, hash tcommon.Hash) bool {
	if ps == nil {
		return false
	}
	return hasBoundedSpreadKey(&ps.spreadMu, &ps.advSpreadA, &ps.advSpreadB, advSpreadKey{invType: invType, hash: hash})
}

func (ps *peerState) recordAdvReceive(invType corepb.Inventory_InventoryType, hash tcommon.Hash) {
	if ps == nil {
		return
	}
	recordBoundedSpreadKey(&ps.advRecvMu, &ps.advRecvA, &ps.advRecvB, []tcommon.Hash{hash}, invType)
}

func (ps *peerState) hasAdvReceived(invType corepb.Inventory_InventoryType, hash tcommon.Hash) bool {
	if ps == nil {
		return false
	}
	return hasBoundedSpreadKey(&ps.advRecvMu, &ps.advRecvA, &ps.advRecvB, advSpreadKey{invType: invType, hash: hash})
}

func (ps *peerState) recordBlockFetchLatency(d time.Duration) {
	if ps == nil || d < 0 {
		return
	}
	ms := d.Milliseconds()
	ps.blockLatencyMu.Lock()
	total := ps.blockFetchAvgMs * ps.blockFetchCount
	ps.blockFetchCount++
	ps.blockFetchAvgMs = (total + ms) / ps.blockFetchCount
	ps.blockLatencyMu.Unlock()
}

func (ps *peerState) blockFetchLatencyMs(peer *p2p.Peer) int64 {
	if ps != nil {
		ps.blockLatencyMu.Lock()
		cnt := ps.blockFetchCount
		avg := ps.blockFetchAvgMs
		ps.blockLatencyMu.Unlock()
		if cnt > 0 {
			return avg
		}
	}
	if peer != nil {
		return peer.AvgLatencyMs()
	}
	return 0
}

func (ps *peerState) consumeAdvSpread(invType corepb.Inventory_InventoryType, hash tcommon.Hash) bool {
	if ps == nil {
		return false
	}
	k := advSpreadKey{invType: invType, hash: hash}
	ps.spreadMu.Lock()
	defer ps.spreadMu.Unlock()
	found := false
	if _, ok := ps.advSpreadA[k]; ok {
		delete(ps.advSpreadA, k)
		found = true
	}
	if _, ok := ps.advSpreadB[k]; ok {
		delete(ps.advSpreadB, k)
		found = true
	}
	return found
}

func (ps *peerState) markSyncBlockFetched(hash tcommon.Hash) bool {
	if ps == nil {
		return false
	}
	ps.syncCacheMu.Lock()
	defer ps.syncCacheMu.Unlock()
	if ps.syncBlockCacheA == nil {
		ps.syncBlockCacheA = make(map[tcommon.Hash]struct{})
		ps.syncBlockCacheB = make(map[tcommon.Hash]struct{})
	}
	if _, ok := ps.syncBlockCacheA[hash]; ok {
		return true
	}
	if _, ok := ps.syncBlockCacheB[hash]; ok {
		return true
	}
	if len(ps.syncBlockCacheA) >= syncBlockCacheMaxSize {
		ps.syncBlockCacheB = ps.syncBlockCacheA
		ps.syncBlockCacheA = make(map[tcommon.Hash]struct{})
	}
	ps.syncBlockCacheA[hash] = struct{}{}
	return false
}

// RecordAdvSpread records hashes advertised via INV to peer so subsequent
// FETCH_INV_DATA requests can distinguish adv fetches from unsolicited probes.
func (h *TronHandler) RecordAdvSpread(peer *p2p.Peer, invType corepb.Inventory_InventoryType, hashes []tcommon.Hash) {
	if h == nil || peer == nil || len(hashes) == 0 {
		return
	}
	if ps := h.lookupPeerState(peer); ps != nil {
		ps.recordAdvSpread(invType, hashes)
	}
}

func (h *TronHandler) lookupPeerState(peer *p2p.Peer) *peerState {
	if h == nil || peer == nil {
		return nil
	}
	h.mu.RLock()
	ps := h.peers[peer.ID()]
	h.mu.RUnlock()
	return ps
}

func (h *TronHandler) shouldSkipBroadcast(peer *p2p.Peer, invType corepb.Inventory_InventoryType, hash tcommon.Hash) bool {
	ps := h.lookupPeerState(peer)
	return ps != nil && (ps.hasAdvReceived(invType, hash) || ps.hasAdvSpread(invType, hash))
}

// CheatDetector returns the witness double-sign detector. Exposed for the
// NodeInfo RPC and operator tooling.
func (h *TronHandler) CheatDetector() *dpos.CheatDetector {
	return h.cheatDetector
}

// SetServer sets the P2P server reference (for sending messages).
func (h *TronHandler) SetServer(srv *p2p.Server) {
	h.server = srv
	h.pbftHandler.server = srv
}

// SetSyncService sets the sync service reference.
func (h *TronHandler) SetSyncService(ss *SyncService) {
	h.syncService = ss
	h.pbftHandler.sync = ss
}

// SetRelayService attaches the optional SR Fast-Forward relay service.
func (h *TronHandler) SetRelayService(r *RelayService) {
	h.relay = r
}

// PbftHandler returns the PBFT message handler (for Lifecycle registration and hook wiring).
func (h *TronHandler) PbftHandler() *PbftHandler {
	return h.pbftHandler
}

// PbftDataSync returns the PBFT data sync handler (for Lifecycle registration and hook wiring).
func (h *TronHandler) PbftDataSync() *PbftDataSyncHandler {
	return h.pbftDataSync
}

// SetPbftAgreeNodeCount configures the PBFT signature quorum count for both live
// PBFT consensus handling and PBFT_COMMIT_MSG sync validation (0 → default 19).
func (h *TronHandler) SetPbftAgreeNodeCount(n int) {
	if h == nil {
		return
	}
	h.pbftHandler.SetAgreeNodeCount(n)
	h.pbftDataSync.SetAgreeNodeCount(n)
}

// HandshakedPeerCount returns the number of handshaked peers.
func (h *TronHandler) HandshakedPeerCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	count := 0
	for _, ps := range h.peers {
		if ps.connState == peerStateHandshaked {
			count++
		}
	}
	return count
}

// HandshakedPeers returns all handshaked peers.
func (h *TronHandler) HandshakedPeers() []*p2p.Peer {
	h.mu.RLock()
	defer h.mu.RUnlock()
	var result []*p2p.Peer
	for _, ps := range h.peers {
		if ps.connState == peerStateHandshaked {
			result = append(result, ps.peer)
		}
	}
	return result
}

// SyncedPeers returns handshaked peers that do not currently need sync from us.
func (h *TronHandler) SyncedPeers() []*p2p.Peer {
	h.mu.RLock()
	defer h.mu.RUnlock()
	var result []*p2p.Peer
	for _, ps := range h.peers {
		if ps.connState == peerStateHandshaked && !ps.needSyncFromUs {
			result = append(result, ps.peer)
		}
	}
	return result
}

// UpdatePeerSyncServeState records whether a peer is actively syncing from us,
// how many blocks remain beyond the last served CHAIN_INVENTORY batch, and the
// highest block number sent in that batch.
func (h *TronHandler) UpdatePeerSyncServeState(peerID string, needSyncFromUs bool, remainNum int64, lastSyncBlockNum uint64) {
	if h == nil || peerID == "" {
		return
	}
	h.mu.Lock()
	if ps := h.peers[peerID]; ps != nil {
		ps.needSyncFromUs = needSyncFromUs
		ps.remainNum = remainNum
		ps.lastSyncBlockNum = lastSyncBlockNum
		ps.hasLastSync = true
	}
	h.mu.Unlock()
}

// PeerLastSyncBlockNum returns the last CHAIN_INVENTORY end block number sent to peerID.
func (h *TronHandler) PeerLastSyncBlockNum(peerID string) (uint64, bool) {
	if h == nil || peerID == "" {
		return 0, false
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	ps := h.peers[peerID]
	if ps == nil || !ps.hasLastSync {
		return 0, false
	}
	return ps.lastSyncBlockNum, true
}

// BestSyncCandidate returns the handshaked peer with the highest head that is
// ahead of our own chain head, excluding the given peer. Returns nil when no
// suitable candidate exists.
func (h *TronHandler) BestSyncCandidate(exclude *p2p.Peer) *p2p.Peer {
	h.mu.RLock()
	defer h.mu.RUnlock()
	ourHead := h.chain.CurrentBlock().Number()
	needFrom := ourHead + 1
	var best *peerState
	for _, ps := range h.peers {
		if ps.connState != peerStateHandshaked {
			continue
		}
		if exclude != nil && ps.peer == exclude {
			continue
		}
		if ps.headNum <= ourHead {
			continue
		}
		if !ps.canServeSyncFrom(needFrom) {
			continue
		}
		if best == nil || ps.headNum > best.headNum {
			best = ps
		}
	}
	if best == nil {
		return nil
	}
	return best.peer
}

// SyncCandidates returns handshaked peers ahead of our head, sorted by their
// advertised head descending and excluding peers whose IDs are present in
// exclude. It is used by SyncService to fan out java-tron-compatible 100-block
// fetch batches across several peers.
func (h *TronHandler) SyncCandidates(exclude map[string]struct{}, limit int) []*p2p.Peer {
	h.mu.RLock()
	defer h.mu.RUnlock()
	ourHead := h.chain.CurrentBlock().Number()
	needFrom := ourHead + 1
	states := make([]*peerState, 0, len(h.peers))
	for _, ps := range h.peers {
		if ps.connState != peerStateHandshaked {
			continue
		}
		if exclude != nil {
			if _, skip := exclude[ps.peer.ID()]; skip {
				continue
			}
		}
		if ps.headNum <= ourHead {
			continue
		}
		if !ps.canServeSyncFrom(needFrom) {
			continue
		}
		states = append(states, ps)
	}
	sort.Slice(states, func(i, j int) bool {
		if states[i].headNum != states[j].headNum {
			return states[i].headNum > states[j].headNum
		}
		return states[i].peer.AvgLatencyMs() < states[j].peer.AvgLatencyMs()
	})
	if limit > 0 && len(states) > limit {
		states = states[:limit]
	}
	peers := make([]*p2p.Peer, 0, len(states))
	for _, ps := range states {
		peers = append(peers, ps.peer)
	}
	return peers
}

func (ps *peerState) canServeSyncFrom(num uint64) bool {
	if ps == nil || ps.peer == nil || ps.connState != peerStateHandshaked {
		return false
	}
	return ps.lowestBlockNum == 0 || num >= ps.lowestBlockNum
}

func (h *TronHandler) syncPeerCanServe(peer *p2p.Peer, from uint64) (bool, uint64, uint64) {
	if peer == nil {
		return false, 0, 0
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	ps := h.peers[peer.ID()]
	if ps == nil {
		return false, 0, 0
	}
	return ps.canServeSyncFrom(from), ps.lowestBlockNum, ps.headNum
}

// OnPeerConnected is called when a new TCP connection is established.
func (h *TronHandler) OnPeerConnected(peer *p2p.Peer) {
	h.mu.Lock()
	h.peers[peer.ID()] = &peerState{
		peer:        peer,
		rl:          p2p.NewRateLimiter(),
		connectedAt: time.Now(),
	}
	h.mu.Unlock()

	// Send hello
	hello := h.buildHello()
	if h.relay != nil {
		h.relay.FillHelloMessage(hello, peer)
	}
	data, err := proto.Marshal(hello)
	if err != nil {
		log.Error("Failed to marshal hello", "peer", peer.ID(), "err", err)
		peer.Stop()
		return
	}
	peer.Send(p2p.MsgHello, data)
}

// OnPeerDisconnected is called when a peer connection is lost.
func (h *TronHandler) OnPeerDisconnected(peer *p2p.Peer) {
	var from *corepb.Endpoint
	h.mu.Lock()
	if peer != nil {
		if ps := h.peers[peer.ID()]; ps != nil {
			from = ps.advertisedFrom
		}
		delete(h.peers, peer.ID())
	}
	h.mu.Unlock()
	// h.mu released before notifying syncService to avoid lock-order inversion
	// (syncService.tryFindSyncPeer re-acquires h.mu via BestSyncCandidate).
	if h.syncService != nil {
		h.syncService.peerDisconnectedWithEndpoint(peer, from)
	}
}

func (h *TronHandler) quarantineSyncPeer(peer *p2p.Peer, from *corepb.Endpoint) bool {
	if h == nil || h.server == nil || peer == nil {
		return false
	}
	return h.server.QuarantineSyncPeer(peer, from)
}

// OnMessage routes incoming messages by type.
func (h *TronHandler) OnMessage(peer *p2p.Peer, code byte, payload []byte) {
	switch code {
	case p2p.MsgHello:
		h.handleHello(peer, payload)
	case p2p.MsgDisconnect:
		h.handleDisconnect(peer, payload)
	case p2p.MsgPing:
		h.confirmApplicationPeer(peer)
		peer.Send(p2p.MsgPong, []byte{0xC0})
	case p2p.MsgPong:
		h.confirmApplicationPeer(peer)
		// keep-alive acknowledged
	default:
		// Protocol messages — only process if handshaked
		h.mu.RLock()
		ps := h.peers[peer.ID()]
		h.mu.RUnlock()
		if ps == nil || ps.connState != peerStateHandshaked {
			return
		}
		h.confirmApplicationPeer(peer)
		h.handleProtocolMessage(peer, code, payload)
	}
}

// StartKeepAlive starts the application peer status watchdog; TCP link liveness
// is handled by libp2p keepalive (0xFF/0xFE) matching java-tron.
func (h *TronHandler) StartKeepAlive() {
	h.StartStatusCheck()
}

// StartStatusCheck launches the background peer health watchdog matching
// java-tron PeerStatusCheck (checks stuck Hello handshakes, unanswered
// outbound advertised FETCH_INV_DATA requests, hedged next-block fetches,
// block-stall isolation recovery, and async TX validation workers).
// Safe to call multiple times.
func (h *TronHandler) StartStatusCheck() {
	if h == nil {
		return
	}
	h.statusCheckOnce.Do(func() {
		select {
		case <-h.quit:
			return
		default:
		}
		h.StartTxWorkers()
		interval := h.statusCheckInterval
		if interval <= 0 {
			interval = statusCheckIntervalDefault
		}
		h.wg.Add(2)
		go h.statusCheckLoop(interval)
		go h.hedgeLoop()
	})
}

// StartTxWorkers starts the bounded asynchronous transaction validation pool.
// Safe to call directly in tests or multiple times.
func (h *TronHandler) StartTxWorkers() {
	if h == nil {
		return
	}
	h.txWorkersOnce.Do(func() {
		select {
		case <-h.quit:
			return
		default:
		}
		capSize := h.txQueueCapOverride
		if capSize <= 0 {
			capSize = txQueueCap
		}
		h.txWorkCh = make(chan txWorkItem, capSize)
		workers := runtime.NumCPU()
		if workers < 2 {
			workers = 2
		}
		if workers > 8 {
			workers = 8
		}
		h.wg.Add(workers)
		h.txWorkersActive.Store(true)
		for range workers {
			go h.txWorkerLoop()
		}
	})
}

func (h *TronHandler) txWorkerLoop() {
	defer h.wg.Done()
	for {
		select {
		case <-h.quit:
			return
		case item := <-h.txWorkCh:
			h.processIncomingTx(item.peer, item.tx)
		}
	}
}

func (h *TronHandler) enqueueIncomingTx(peer *p2p.Peer, tx *types.Transaction) {
	if h == nil || tx == nil {
		return
	}
	if !h.txWorkersActive.Load() || h.txWorkCh == nil {
		h.processIncomingTx(peer, tx)
		return
	}
	select {
	case h.txWorkCh <- txWorkItem{peer: peer, tx: tx}:
	default:
		log.Debug("Drop incoming tx: validation queue full", "hash", tx.Hash())
	}
}

func (h *TronHandler) processIncomingTx(peer *p2p.Peer, tx *types.Transaction) {
	if h.chain == nil || h.pool == nil || tx == nil {
		return
	}
	// Drop peer-gossiped txs that fail signature/permission. Mirrors java-tron
	// Manager.pushTransaction's validateSignature gate.
	if err := h.chain.ValidateTransaction(tx); err != nil {
		return
	}
	if err := h.pool.Add(tx); err != nil {
		return
	}
	if h.broadcaster != nil {
		h.broadcaster.BroadcastTxFrom(tx, peer)
	}
}

func (h *TronHandler) isTxQueueBusy() bool {
	if h == nil || !h.txWorkersActive.Load() || h.txWorkCh == nil {
		return false
	}
	threshold := h.txBusyThresholdOverride
	if threshold <= 0 {
		threshold = txQueueBusyThreshold
	}
	return len(h.txWorkCh) >= threshold
}

func (h *TronHandler) statusCheckLoop(interval time.Duration) {
	defer h.wg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			h.checkPeerStatus(time.Now())
		case <-h.quit:
			return
		}
	}
}

func (h *TronHandler) checkPeerStatus(now time.Time) {
	handshakeTimeout := h.appHandshakeTimeout
	if handshakeTimeout <= 0 {
		handshakeTimeout = appHandshakeTimeoutDefault
	}
	advTimeout := h.advRequestTimeout
	if advTimeout <= 0 {
		advTimeout = advRequestTimeoutDefault
	}

	type snapshot struct {
		peer        *p2p.Peer
		ps          *peerState
		connState   peerConnState
		connectedAt time.Time
	}
	h.mu.RLock()
	peers := make([]snapshot, 0, len(h.peers))
	for _, ps := range h.peers {
		if ps == nil || ps.peer == nil {
			continue
		}
		peers = append(peers, snapshot{
			peer:        ps.peer,
			ps:          ps,
			connState:   ps.connState,
			connectedAt: ps.connectedAt,
		})
	}
	h.mu.RUnlock()

	for _, item := range peers {
		if item.connState == peerStateInit {
			if !item.connectedAt.IsZero() && now.Sub(item.connectedAt) > handshakeTimeout {
				log.Debug("App hello timeout, disconnecting peer", "peer", item.peer.ID(), "since", now.Sub(item.connectedAt))
				h.markPeerBad(item.peer.ID())
				h.disconnectPeer(item.peer, corepb.ReasonCode_TIME_OUT)
			}
			continue
		}
		if item.connState == peerStateHandshaked && item.ps.hasExpiredAdvRequest(now, advTimeout) {
			log.Debug("Adv fetch request timeout, disconnecting peer", "peer", item.peer.ID())
			h.disconnectPeer(item.peer, corepb.ReasonCode_TIME_OUT)
		}
	}
	h.checkBlockStall(now)
}

func (h *TronHandler) checkBlockStall(now time.Time) {
	if h == nil || h.chain == nil {
		return
	}
	curBlock := h.chain.CurrentBlock()
	if curBlock == nil {
		return
	}
	headNum := curBlock.Number()
	stallThreshold := h.blockStallThreshold
	if stallThreshold <= 0 {
		stallThreshold = blockStallThresholdDefault
	}
	evictInterval := h.stallEvictInterval
	if evictInterval <= 0 {
		evictInterval = stallEvictIntervalDefault
	}

	h.stallMu.Lock()
	if h.lastHeadChangeAt.IsZero() || headNum != h.lastHeadNum {
		h.lastHeadNum = headNum
		h.lastHeadChangeAt = now
		h.stallMu.Unlock()
		return
	}
	if h.server == nil || (h.syncService != nil && (h.syncService.IsSyncing() || h.syncService.IsPaused())) {
		h.stallMu.Unlock()
		return
	}
	if now.Sub(h.lastHeadChangeAt) < stallThreshold {
		h.stallMu.Unlock()
		return
	}
	if !h.lastStallEvictAt.IsZero() && now.Sub(h.lastStallEvictAt) < evictInterval {
		h.stallMu.Unlock()
		return
	}
	h.stallMu.Unlock()

	h.mu.RLock()
	var (
		totalHandshaked int
		advCount        int
		outboundCount   int
		nonTrustOut     []*p2p.Peer
		nonTrustIn      []*p2p.Peer
	)
	for _, ps := range h.peers {
		if ps == nil || ps.peer == nil || ps.connState != peerStateHandshaked {
			continue
		}
		totalHandshaked++
		if !ps.needSyncFromUs {
			advCount++
		}
		trusted := h.server.IsTrustedPeer(ps.peer)
		if !ps.peer.Inbound() {
			outboundCount++
			if !trusted {
				nonTrustOut = append(nonTrustOut, ps.peer)
			}
		} else if !trusted {
			nonTrustIn = append(nonTrustIn, ps.peer)
		}
	}
	h.mu.RUnlock()

	if advCount == 0 {
		return
	}

	h.stallMu.Lock()
	h.lastStallEvictAt = now
	h.stallMu.Unlock()

	minActive := h.server.MinActiveConnections()
	if minActive < 1 {
		minActive = 1
	}
	if outboundCount >= minActive && len(nonTrustOut) > 0 {
		victim := nonTrustOut[0]
		oldestSeen := victim.LastSeen()
		for _, p := range nonTrustOut[1:] {
			if ls := p.LastSeen(); ls.Before(oldestSeen) {
				victim = p
				oldestSeen = ls
			}
		}
		log.Info("Block progress stalled, disconnecting oldest non-trusted outbound peer",
			"peer", victim.ID(), "head", headNum)
		h.disconnectPeer(victim, corepb.ReasonCode_BAD_PROTOCOL)
	}

	maxPeers := h.server.MaxPeers()
	if maxPeers > 0 {
		threshold := int(float64(maxPeers) * stallRetentionRatio)
		if totalHandshaked > threshold && len(nonTrustIn) > 0 {
			sort.Slice(nonTrustIn, func(i, j int) bool {
				return nonTrustIn[i].LastSeen().Before(nonTrustIn[j].LastSeen())
			})
			evictCount := totalHandshaked - threshold
			if evictCount > len(nonTrustIn) {
				evictCount = len(nonTrustIn)
			}
			for _, p := range nonTrustIn[:evictCount] {
				log.Info("Block progress stalled, disconnecting stale inbound peer",
					"peer", p.ID(), "head", headNum)
				h.disconnectPeer(p, corepb.ReasonCode_BAD_PROTOCOL)
			}
		}
	}
}

func (ps *peerState) hasAdvRequest(hash tcommon.Hash) bool {
	if ps == nil {
		return false
	}
	ps.advReqMu.Lock()
	_, ok := ps.advRequested[hash]
	ps.advReqMu.Unlock()
	return ok
}

func (ps *peerState) consumeAdvRequest(hash tcommon.Hash) (time.Time, bool) {
	if ps == nil {
		return time.Time{}, false
	}
	ps.advReqMu.Lock()
	sentAt, ok := ps.advRequested[hash]
	if ok {
		delete(ps.advRequested, hash)
	}
	ps.advReqMu.Unlock()
	return sentAt, ok
}

func (h *TronHandler) trackNextBlockFetch(hash tcommon.Hash, peer *p2p.Peer, now time.Time) {
	if h == nil || peer == nil {
		return
	}
	h.fetchBlockMu.Lock()
	if h.inFlightBlock != nil {
		h.fetchBlockMu.Unlock()
		return
	}
	h.inFlightBlock = &inFlightNextBlock{hash: hash, peer: peer, requestedAt: now}
	h.fetchBlockMu.Unlock()
	select {
	case h.hedgeSignal <- struct{}{}:
	default:
	}
}

func (h *TronHandler) completeNextBlockFetch(hash tcommon.Hash) {
	if h == nil {
		return
	}
	h.fetchBlockMu.Lock()
	if h.inFlightBlock != nil && h.inFlightBlock.hash == hash {
		h.inFlightBlock = nil
	}
	h.fetchBlockMu.Unlock()
}

func (h *TronHandler) hedgeLoop() {
	defer h.wg.Done()
	for {
		select {
		case <-h.quit:
			return
		case <-h.hedgeSignal:
		}
		interval := h.fetchBlockCheckInterval
		if interval <= 0 {
			interval = fetchBlockCheckIntervalDefault
		}
		ticker := time.NewTicker(interval)
		active := true
		for active {
			select {
			case <-h.quit:
				ticker.Stop()
				return
			case <-ticker.C:
				active = h.checkHedgedBlockFetch(time.Now())
			}
		}
		ticker.Stop()
	}
}

func (h *TronHandler) checkHedgedBlockFetch(now time.Time) bool {
	if h == nil {
		return false
	}
	timeout := h.fetchBlockTimeout
	if timeout <= 0 {
		timeout = fetchBlockTimeoutDefault
	}
	h.fetchBlockMu.Lock()
	fb := h.inFlightBlock
	if fb == nil {
		h.fetchBlockMu.Unlock()
		return false
	}
	if now.Sub(fb.requestedAt) < timeout {
		h.fetchBlockMu.Unlock()
		return true
	}
	h.inFlightBlock = nil
	h.fetchBlockMu.Unlock()

	h.mu.RLock()
	var bestPeer *p2p.Peer
	var bestPS *peerState
	var bestLat int64
	for _, ps := range h.peers {
		if ps == nil || ps.peer == nil || ps.connState != peerStateHandshaked {
			continue
		}
		if ps.peer == fb.peer || ps.needSyncFromUs {
			continue
		}
		if !ps.hasAdvReceived(corepb.Inventory_BLOCK, fb.hash) {
			continue
		}
		lat := ps.blockFetchLatencyMs(ps.peer)
		if bestPeer == nil || lat < bestLat {
			bestPeer = ps.peer
			bestPS = ps
			bestLat = lat
		}
	}
	h.mu.RUnlock()

	if bestPeer != nil {
		bestPS.recordAdvRequest(fb.hash, now)
		fetch := &corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{fb.hash[:]}}
		if data, err := proto.Marshal(fetch); err == nil {
			bestPeer.Send(p2p.MsgFetchInvData, data)
		}
	}
	return false
}

func (ps *peerState) recordAdvRequest(hash tcommon.Hash, now time.Time) {
	if ps == nil {
		return
	}
	ps.advReqMu.Lock()
	defer ps.advReqMu.Unlock()
	if ps.advRequested == nil {
		ps.advRequested = make(map[tcommon.Hash]time.Time)
	}
	if _, exists := ps.advRequested[hash]; exists {
		return
	}
	if len(ps.advRequested) >= advRequestedMaxSize {
		var oldestKey tcommon.Hash
		var oldestAt time.Time
		for k, ts := range ps.advRequested {
			if oldestKey == (tcommon.Hash{}) || ts.Before(oldestAt) {
				oldestKey = k
				oldestAt = ts
			}
		}
		if oldestKey != (tcommon.Hash{}) {
			delete(ps.advRequested, oldestKey)
		}
	}
	ps.advRequested[hash] = now
}

func (ps *peerState) clearAdvRequest(hash tcommon.Hash) {
	if ps == nil {
		return
	}
	ps.advReqMu.Lock()
	delete(ps.advRequested, hash)
	ps.advReqMu.Unlock()
}

func (ps *peerState) hasExpiredAdvRequest(now time.Time, timeout time.Duration) bool {
	if ps == nil {
		return false
	}
	ps.advReqMu.Lock()
	defer ps.advReqMu.Unlock()
	for _, sentAt := range ps.advRequested {
		if now.Sub(sentAt) > timeout {
			return true
		}
	}
	return false
}

func (h *TronHandler) clearPeerAdvRequest(peer *p2p.Peer, hash tcommon.Hash) {
	if h == nil || peer == nil {
		return
	}
	h.mu.RLock()
	ps := h.peers[peer.ID()]
	h.mu.RUnlock()
	if ps != nil {
		ps.clearAdvRequest(hash)
	}
}

// Stop signals the handler to shut down and waits for background watchdogs.
func (h *TronHandler) Stop() {
	if h == nil {
		return
	}
	h.stopOnce.Do(func() {
		close(h.quit)
	})
	h.wg.Wait()
}

func (h *TronHandler) buildHello() *corepb.HelloMessage {
	head := h.chain.CurrentBlock()
	genesis := h.chain.GetBlockByNumber(0)
	genesisID := genesis.ID()
	headID := head.ID()
	solidID := genesisID
	if solidNum := h.chain.DynProps().LatestSolidifiedBlockNum(); solidNum > 0 {
		if uint64(solidNum) <= headID.Num {
			if id, ok := h.chain.BlockIDByNumber(uint64(solidNum)); ok {
				solidID = id
			} else {
				log.Warn("Solidified block unavailable for hello; advertising genesis",
					"solid", solidNum,
					"head", headID.Num)
			}
		} else {
			log.Warn("Solidified block is above head; advertising genesis",
				"solid", solidNum,
				"head", headID.Num)
		}
	}

	// HelloMessage.Version is java-tron's `p2p.version` (network
	// discriminator), distinct from the libp2p-handshake protocol version.
	// Pull it from the configured server so custom-chain bootstrap
	// (--genesis with `p2p_version: 0`) handshakes against java-tron.
	version := p2p.ProtocolVersion
	if h.server != nil {
		version = h.server.NetworkID()
	}
	hello := &corepb.HelloMessage{
		Version:     version,
		Timestamp:   time.Now().UnixMilli(),
		CodeVersion: []byte(tronCodeVersion),
		GenesisBlockId: &corepb.HelloMessage_BlockId{
			Hash:   genesisID.Hash[:],
			Number: int64(genesisID.Num),
		},
		SolidBlockId: &corepb.HelloMessage_BlockId{
			Hash:   solidID.Hash[:],
			Number: int64(solidID.Num),
		},
		HeadBlockId: &corepb.HelloMessage_BlockId{
			Hash:   headID.Hash[:],
			Number: int64(headID.Num),
		},
	}
	if h.server != nil {
		hello.From = h.server.LocalEndpoint()
	}
	return hello
}

func (h *TronHandler) handleHello(peer *p2p.Peer, payload []byte) {
	var hello corepb.HelloMessage
	if err := proto.Unmarshal(payload, &hello); err != nil {
		log.Warn("Bad hello", "peer", peer.ID(), "err", err)
		h.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
		return
	}

	h.mu.RLock()
	psExisting := h.peers[peer.ID()]
	alreadyHandshaked := psExisting != nil && psExisting.connState == peerStateHandshaked
	h.mu.RUnlock()
	if alreadyHandshaked {
		h.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
		return
	}

	// Validate genesis
	genesis := h.chain.GetBlockByNumber(0)
	genesisID := genesis.ID()
	if hello.GenesisBlockId == nil ||
		len(hello.GenesisBlockId.Hash) != tcommon.HashLength ||
		tcommon.BytesToHash(hello.GenesisBlockId.Hash) != genesisID.Hash {
		log.Warn("Genesis mismatch", "peer", peer.ID())
		h.markPeerBad(peer.ID())
		h.disconnectPeer(peer, corepb.ReasonCode_INCOMPATIBLE_CHAIN)
		return
	}
	if (hello.HeadBlockId != nil && len(hello.HeadBlockId.Hash) != tcommon.HashLength) ||
		(hello.SolidBlockId != nil && len(hello.SolidBlockId.Hash) != tcommon.HashLength) {
		h.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
		return
	}

	var relayWitness tcommon.Address
	var isRelayPeer bool
	if h.relay != nil && h.relay.IsFastForward() {
		wAddr, ok := h.relay.CheckHelloMessage(&hello, peer)
		if !ok {
			h.disconnectPeer(peer, corepb.ReasonCode_UNEXPECTED_IDENTITY)
			return
		}
		relayWitness = wAddr
		isRelayPeer = true
	}

	expectedVersion := p2p.ProtocolVersion
	if h.server != nil {
		expectedVersion = h.server.NetworkID()
	}
	if hello.Version != expectedVersion {
		log.Warn("Version mismatch", "peer", peer.ID(), "peerVersion", hello.Version, "expected", expectedVersion)
		h.markPeerBad(peer.ID())
		h.disconnectPeer(peer, corepb.ReasonCode_INCOMPATIBLE_VERSION)
		return
	}

	localHead := h.chain.CurrentBlock().Number()
	if hello.LowestBlockNum > 0 && uint64(hello.LowestBlockNum) > localHead {
		h.markPeerBad(peer.ID())
		h.disconnectPeer(peer, corepb.ReasonCode_LIGHT_NODE_SYNC_FAIL)
		return
	}
	if hello.SolidBlockId != nil && hello.SolidBlockId.Number > 0 && uint64(hello.SolidBlockId.Number) <= localHead {
		if solid, ok := h.chain.BlockIDByNumber(uint64(hello.SolidBlockId.Number)); ok &&
			solid.Hash != tcommon.BytesToHash(hello.SolidBlockId.Hash) {
			h.markPeerBad(peer.ID())
			h.disconnectPeer(peer, corepb.ReasonCode_FORKED)
			return
		}
	}

	// Mark handshaked
	h.mu.Lock()
	ps := h.peers[peer.ID()]
	if ps == nil {
		h.mu.Unlock()
		return
	}
	if ps.connState == peerStateHandshaked {
		h.mu.Unlock()
		h.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
		return
	}
	ps.connState = peerStateHandshaked
	if hello.HeadBlockId != nil && hello.HeadBlockId.Number >= 0 {
		ps.headNum = uint64(hello.HeadBlockId.Number)
		ps.headBlockID = tcommon.BytesToHash(hello.HeadBlockId.Hash)
	}
	if hello.SolidBlockId != nil && hello.SolidBlockId.Number > 0 {
		ps.solidNum = uint64(hello.SolidBlockId.Number)
	}
	if hello.LowestBlockNum > 0 {
		ps.lowestBlockNum = uint64(hello.LowestBlockNum)
	}
	if hello.From != nil {
		ps.advertisedFrom = proto.Clone(hello.From).(*corepb.Endpoint)
	}
	ps.witnessAddr = relayWitness
	ps.isRelayPeer = isRelayPeer
	ps.needSyncFromUs = ps.headNum < localHead
	peerHead := ps.headNum
	peerSolid := ps.solidNum
	peerLowest := ps.lowestBlockNum
	connectedAt := ps.connectedAt
	h.mu.Unlock()
	if !connectedAt.IsZero() {
		peer.UpdateLatency(time.Since(connectedAt))
	}

	log.Debug("Peer handshaked",
		"peer", peer.ID(),
		"peerHead", peerHead,
		"peerSolid", peerSolid,
		"peerLowest", peerLowest,
		"localHead", localHead,
		"headDelta", int64(peerHead)-int64(localHead))

	// Trigger sync if peer has more blocks
	if h.syncService != nil && peerHead > localHead {
		h.syncService.StartSync(peer)
	}
}

func (h *TronHandler) markPeerBad(peerID string) {
	h.mu.Lock()
	if ps := h.peers[peerID]; ps != nil {
		ps.connState = peerStateBad
	}
	h.mu.Unlock()
}

// confirmApplicationPeer persists a peer only after it sends traffic beyond
// its Hello. Receipt of the remote Hello alone is not mutual acceptance: a
// pruned java-tron peer can advertise lowestBlockNum=0, then reject our valid
// solid block as FORKED because its local database no longer contains it.
func (h *TronHandler) confirmApplicationPeer(peer *p2p.Peer) {
	if h.server == nil || peer == nil {
		return
	}
	localHead := h.chain.CurrentBlock().Number()
	h.mu.Lock()
	ps := h.peers[peer.ID()]
	if ps == nil || ps.cacheConfirmed || ps.headNum < localHead || !ps.canServeSyncFrom(localHead+1) {
		h.mu.Unlock()
		return
	}
	ps.cacheConfirmed = true
	from := ps.advertisedFrom
	h.mu.Unlock()
	h.server.RememberApplicationPeer(peer, from)
}

func (h *TronHandler) handleDisconnect(peer *p2p.Peer, payload []byte) {
	var msg corepb.DisconnectMessage
	if err := proto.Unmarshal(payload, &msg); err == nil {
		peer.RecordDisconnectCause("application disconnect: " + msg.Reason.String())
		if h.server != nil && isCacheRejectReason(msg.Reason) {
			h.mu.RLock()
			ps := h.peers[peer.ID()]
			var from *corepb.Endpoint
			if ps != nil {
				from = ps.advertisedFrom
			}
			h.mu.RUnlock()
			h.server.ForgetApplicationPeer(peer, from)
		}
		if msg.Reason == corepb.ReasonCode_LIGHT_NODE_SYNC_FAIL {
			log.Debug("Peer disconnected", "peer", peer.ID(), "reason", msg.Reason.String())
		} else {
			log.Info("Peer disconnected", "peer", peer.ID(), "reason", msg.Reason.String())
		}
	} else {
		peer.RecordDisconnectCause("invalid application disconnect: " + err.Error())
		log.Info("Peer disconnected", "peer", peer.ID(), "err", err)
	}
	// Close the connection — readLoop will exit and call disconnect().
	// Don't call peer.Stop() here: we're inside readLoop, Stop() would deadlock.
	peer.Close()
}

func isCacheRejectReason(reason corepb.ReasonCode) bool {
	switch reason {
	case corepb.ReasonCode_FORKED,
		corepb.ReasonCode_FETCH_FAIL,
		corepb.ReasonCode_LIGHT_NODE_SYNC_FAIL,
		corepb.ReasonCode_INCOMPATIBLE_CHAIN,
		corepb.ReasonCode_INCOMPATIBLE_PROTOCOL,
		corepb.ReasonCode_INCOMPATIBLE_VERSION:
		return true
	default:
		return false
	}
}

func (h *TronHandler) disconnectPeer(peer *p2p.Peer, reason corepb.ReasonCode) {
	peer.RecordDisconnectCause("local disconnect: " + reason.String())
	msg := &corepb.DisconnectMessage{Reason: reason}
	data, _ := proto.Marshal(msg)
	peer.Send(p2p.MsgDisconnect, data)
	go func() {
		time.Sleep(100 * time.Millisecond)
		peer.Close()
	}()
}

func (h *TronHandler) handleProtocolMessage(peer *p2p.Peer, code byte, payload []byte) {
	h.mu.RLock()
	ps := h.peers[peer.ID()]
	var remainNum int64
	if ps != nil {
		remainNum = ps.remainNum
	}
	h.mu.RUnlock()

	switch code {
	case p2p.MsgSyncBlockChain:
		if ps != nil && remainNum > 0 && ps.rl != nil && !ps.rl.Allow(code) {
			h.reportPeerRateLimited(ps, code, time.Now())
			return
		}
		if h.syncService != nil {
			if err := h.syncService.HandleSyncBlockChain(peer, payload); err != nil {
				h.rejectBadProtocol(peer, code, err)
			}
		}
	case p2p.MsgChainInventory:
		if h.syncService != nil {
			h.syncService.HandleChainInventory(peer, payload)
		}
	case p2p.MsgFetchInvData:
		h.handleFetchInvData(peer, ps, payload)
	case p2p.MsgBlock:
		h.handleBlock(peer, payload)
	case p2p.MsgTx:
		h.handleTx(peer, payload)
	case p2p.MsgTrxs:
		h.handleTrxs(peer, payload)
	case p2p.MsgInventory:
		h.handleInventory(peer, ps, payload)
	case p2p.MsgPbftMsg:
		h.pbftHandler.HandlePbftMsg(peer, payload)
	case p2p.MsgPbftCommitMsg:
		h.pbftDataSync.HandleCommitMsg(peer, payload)
	}
}

func (h *TronHandler) reportPeerRateLimited(ps *peerState, code byte, now time.Time) {
	if ps == nil || ps.peer == nil {
		return
	}
	log.Debug("Peer message rate limited",
		"peer", ps.peer.ID(),
		"msg", p2p.MsgName(code),
		"code", fmt.Sprintf("0x%02x", code))
	ps.rateLimitDrops.Add(1)
	last := ps.lastRateLimitSummaryNanos.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < peerRateLimitSummaryInterval {
		return
	}
	if !ps.lastRateLimitSummaryNanos.CompareAndSwap(last, now.UnixNano()) {
		return
	}
	log.Warn("Peer message rate-limit drops",
		"peer", ps.peer.ID(),
		"droppedSinceLastReport", ps.rateLimitDrops.Swap(0),
		"sampleMsg", p2p.MsgName(code),
		"sampleCode", fmt.Sprintf("0x%02x", code))
}

func (h *TronHandler) rejectBadProtocol(peer *p2p.Peer, code byte, err error) {
	log.Debug("Invalid peer message", "peer", peer.ID(), "msg", p2p.MsgName(code), "err", err)
	h.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
}

func (h *TronHandler) handleFetchInvData(peer *p2p.Peer, ps *peerState, payload []byte) {
	inv, err := decodeInventory(payload)
	if err == nil {
		err = validateInventoryIDs(inv.Ids)
	}
	if err != nil {
		h.rejectBadProtocol(peer, p2p.MsgFetchInvData, err)
		return
	}
	if len(inv.Ids) == 0 {
		return
	}
	switch inv.Type {
	case corepb.Inventory_BLOCK:
		isAdv := false
		if ps != nil {
			isAdv = true
			for _, id := range inv.Ids {
				if !ps.hasAdvSpread(corepb.Inventory_BLOCK, tcommon.BytesToHash(id)) {
					isAdv = false
					break
				}
			}
		}

		var needSync, hasLastSync bool
		var lastSyncNum uint64
		if ps != nil {
			h.mu.RLock()
			needSync = ps.needSyncFromUs
			hasLastSync = ps.hasLastSync
			lastSyncNum = ps.lastSyncBlockNum
			h.mu.RUnlock()
		}

		if isAdv {
			for _, id := range inv.Ids {
				ps.consumeAdvSpread(corepb.Inventory_BLOCK, tcommon.BytesToHash(id))
			}
		} else if ps != nil {
			if !needSync {
				h.rejectBadProtocol(peer, p2p.MsgFetchInvData, fmt.Errorf("sync block fetch rejected: no need sync"))
				return
			}
			if ps.rl != nil && !ps.rl.Allow(p2p.MsgFetchInvData) {
				h.reportPeerRateLimited(ps, p2p.MsgFetchInvData, time.Now())
				return
			}
			if len(inv.Ids) > maxSyncBlockFetchPerPeer {
				h.rejectBadProtocol(peer, p2p.MsgFetchInvData, fmt.Errorf("sync block fetch %d exceeds max %d", len(inv.Ids), maxSyncBlockFetchPerPeer))
				return
			}
			if !hasLastSync {
				h.rejectBadProtocol(peer, p2p.MsgFetchInvData, fmt.Errorf("sync block fetch before sync inventory"))
				return
			}
			for _, id := range inv.Ids {
				hash := tcommon.Hash(id)
				blockNum := binary.BigEndian.Uint64(id[:8])
				if lastSyncNum > syncBlockRangeWindow && blockNum < lastSyncNum-syncBlockRangeWindow {
					h.rejectBadProtocol(peer, p2p.MsgFetchInvData, fmt.Errorf("sync block #%d below min #%d", blockNum, lastSyncNum-syncBlockRangeWindow))
					return
				}
				if blockNum > lastSyncNum {
					h.rejectBadProtocol(peer, p2p.MsgFetchInvData, fmt.Errorf("sync block #%d exceeds max #%d", blockNum, lastSyncNum))
					return
				}
				if ps.markSyncBlockFetched(hash) {
					h.rejectBadProtocol(peer, p2p.MsgFetchInvData, fmt.Errorf("duplicate sync block fetch #%d", blockNum))
					return
				}
			}
		}

		pbftAllowed := !isAdv && needSync && h.pbftHandler != nil && h.pbftHandler.allowPBFT()
		for _, id := range inv.Ids {
			// Block IDs encode the height in the first 8 bytes. Check the
			// full ID before returning the canonical block at that height.
			hash := tcommon.Hash(id)
			block := h.chain.GetBlockByNumber(binary.BigEndian.Uint64(id[:8]))
			if block == nil || block.Hash() != hash {
				block = h.chain.GetBlockByHash(hash)
			}
			if block != nil {
				if pbftAllowed {
					h.sendPbftCommitMessage(peer, ps, block)
				}
				data, err := proto.Marshal(block.Proto())
				if err == nil {
					peer.Send(p2p.MsgBlock, data)
				}
			}
		}
	case corepb.Inventory_TRX:
		if ps != nil {
			for _, id := range inv.Ids {
				hash := tcommon.BytesToHash(id)
				if !ps.hasAdvSpread(corepb.Inventory_TRX, hash) {
					h.rejectBadProtocol(peer, p2p.MsgFetchInvData, fmt.Errorf("not spread trx inv: %s", hash))
					return
				}
			}
			for _, id := range inv.Ids {
				ps.consumeAdvSpread(corepb.Inventory_TRX, tcommon.BytesToHash(id))
			}
		}
		batch := make([]*corepb.Transaction, 0, len(inv.Ids))
		batchBytes := 0
		flushBatch := func() {
			if len(batch) == 0 {
				return
			}
			msg := &corepb.Transactions{Transactions: batch}
			if data, err := proto.Marshal(msg); err == nil {
				peer.Send(p2p.MsgTrxs, data)
			}
			batch = nil
			batchBytes = 0
		}
		for _, id := range inv.Ids {
			hash := tcommon.BytesToHash(id)
			var tx *types.Transaction
			if h.pool != nil {
				tx = h.pool.Get(hash)
			}
			if tx == nil && h.broadcaster != nil {
				tx = h.broadcaster.GetCachedTx(hash)
			}
			if tx == nil {
				continue
			}
			pbTx := tx.Proto()
			batch = append(batch, pbTx)
			batchBytes += proto.Size(pbTx)
			if batchBytes > maxTrxBatchBytes {
				flushBatch()
			}
		}
		flushBatch()
	}
}

func (h *TronHandler) sendPbftCommitMessage(peer *p2p.Peer, ps *peerState, block *types.Block) {
	if h.chain == nil || block == nil {
		return
	}
	db := h.chain.DB()
	if db == nil {
		return
	}
	var epoch int64
	if commit := rawdb.ReadBlockSignData(db, int64(block.Number())); commit != nil {
		var raw corepb.PBFTMessage_Raw
		if err := proto.Unmarshal(commit.GetData(), &raw); err == nil {
			epoch = raw.GetEpoch()
		}
		if data, err := proto.Marshal(commit); err == nil {
			peer.Send(p2p.MsgPbftCommitMsg, data)
		}
	} else if interval := h.chain.BufferedDPInt64("maintenance_time_interval"); interval > 0 {
		epoch = (block.Timestamp()/interval + 1) * interval
	}
	if epoch <= 0 {
		return
	}
	if ps != nil {
		h.mu.Lock()
		if ps.pbftEpochsSent == nil {
			ps.pbftEpochsSent = make(map[int64]struct{})
		}
		if _, sent := ps.pbftEpochsSent[epoch]; sent {
			h.mu.Unlock()
			return
		}
		if len(ps.pbftEpochsSent) < 1000 {
			ps.pbftEpochsSent[epoch] = struct{}{}
		}
		h.mu.Unlock()
	}
	if srl := rawdb.ReadSrSignData(db, epoch); srl != nil {
		if data, err := proto.Marshal(srl); err == nil {
			peer.Send(p2p.MsgPbftCommitMsg, data)
		}
	}
}

func (h *TronHandler) handleBlock(peer *p2p.Peer, payload []byte) {
	// Sync admission needs only the BlockID, which can be scanned directly from
	// the raw protobuf header. Let sync take ownership before materialising the
	// pointer-rich transaction tree; the drain worker performs the one full
	// decode when the block becomes contiguous. If sync does not consume it,
	// decode below for the advertised-block path.
	if h.syncService != nil && h.syncService.HandleRawBlock(peer, payload) {
		return
	}

	if err := precheckBlockRaw(payload); err != nil {
		h.rejectBadProtocol(peer, p2p.MsgBlock, err)
		return
	}

	var pbBlock corepb.Block
	if err := proto.Unmarshal(payload, &pbBlock); err != nil {
		return
	}
	if isProtoFilterEnabled(h.chain) && messageHasUnknownFields(pbBlock.ProtoReflect()) {
		h.rejectBadProtocol(peer, p2p.MsgBlock, fmt.Errorf("adv block contains unknown protobuf fields"))
		return
	}
	sanitizeBlockPB(&pbBlock)
	block := types.NewBlockFromPB(&pbBlock)

	// During initial sync, drop adv-broadcast blocks. Inserting them moves
	// KhaosDB's head far ahead of our actual canonical tip; the next eviction
	// pass (effectiveHead - 1024) then erases the parents of the in-progress
	// sync range, and every subsequent sync block fails with ErrUnlinkedBlock.
	if h.syncService != nil && (h.syncService.IsSyncing() || h.syncService.IsPaused()) {
		h.clearAdvFetching(block.Hash())
		h.clearPeerAdvRequest(peer, block.Hash())
		h.completeNextBlockFetch(block.Hash())
		return
	}
	if block.Timestamp() > time.Now().UnixMilli()+maxAdvBlockFutureMs {
		h.clearAdvFetching(block.Hash())
		h.clearPeerAdvRequest(peer, block.Hash())
		h.completeNextBlockFetch(block.Hash())
		log.Debug("Drop future adv block", "number", block.Number(), "peer", peer.ID(), "ts", block.Timestamp())
		return
	}

	ps := h.lookupPeerState(peer)
	sentAt, requested := ps.consumeAdvRequest(block.Hash())
	h.clearAdvFetching(block.Hash())
	h.completeNextBlockFetch(block.Hash())
	relayBypass := h.relay != nil && (h.relay.IsFastForward() || (ps != nil && ps.isRelayPeer))
	if ps != nil && ps.isRelayPeer {
		ps.recordAdvSpread(corepb.Inventory_BLOCK, []tcommon.Hash{block.Hash()})
	}
	if ps != nil && !requested && !relayBypass {
		if h.chain.GetBlockByHash(block.Hash()) != nil {
			return
		}
		h.rejectBadProtocol(peer, p2p.MsgBlock, fmt.Errorf("unsolicited adv block %d", block.Number()))
		return
	}
	if ps != nil && requested {
		ps.recordBlockFetchLatency(time.Since(sentAt))
	}

	// Otherwise it's a new block broadcast — try to insert
	if err := h.chain.InsertBlock(block); err != nil {
		log.Warn("Block insert failed", "number", block.Number(), "peer", peer.ID(), "err", err)
		return
	}
	log.Debug("Block received", "number", block.Number(), "peer", peer.ID())

	// Witness cheat detection runs only on the advertised-block path,
	// matching java-tron `BlockMsgHandler.processAdvBlock` line 153 where
	// `witnessProductBlockService.validWitnessProductTwoBlock(block)` is
	// invoked after `tronNetDelegate.processBlock` succeeds. The sync
	// path returns above, the producer path inserts directly through
	// BlockChain without coming through here, so this is the single
	// adv-only hook.
	if h.cheatDetector != nil {
		h.cheatDetector.CheckBlock(block)
	}

	// Relay to fast-forward SR peers and normal peers.
	if h.relay != nil && h.relay.IsFastForward() {
		h.relay.BroadcastBlock(block)
	}
	if h.broadcaster != nil {
		h.broadcaster.BroadcastBlockFrom(block, peer)
	}
}

func (h *TronHandler) handleTx(peer *p2p.Peer, payload []byte) {
	var pbTx corepb.Transaction
	if err := proto.Unmarshal(payload, &pbTx); err != nil {
		return
	}
	if isProtoFilterEnabled(h.chain) && messageHasUnknownFields(pbTx.ProtoReflect()) {
		h.rejectBadProtocol(peer, p2p.MsgTx, fmt.Errorf("transaction contains unknown protobuf fields"))
		return
	}
	if pbTx.GetRawData() == nil || len(pbTx.GetRawData().GetContract()) < 1 {
		h.rejectBadProtocol(peer, p2p.MsgTx, fmt.Errorf("transaction missing contract"))
		return
	}
	for _, sig := range pbTx.GetSignature() {
		if len(sig) == 0 {
			h.rejectBadProtocol(peer, p2p.MsgTx, fmt.Errorf("transaction empty signature"))
			return
		}
	}
	tx := types.NewTransactionFromPB(&pbTx)
	id := tx.Hash()
	ps := h.lookupPeerState(peer)
	_, requested := ps.consumeAdvRequest(id)
	h.clearAdvFetching(id)
	if ps != nil && !requested {
		h.rejectBadProtocol(peer, p2p.MsgTx, fmt.Errorf("unsolicited transaction %s", id))
		return
	}
	h.enqueueIncomingTx(peer, tx)
}

// handleTrxs accepts a TRXS (0x03) batched transactions payload from a peer.
// java-tron sends every tx — solo or batch — as TRXS, so this is the
// primary inbound tx ingestion path on a cross-impl link.
func (h *TronHandler) handleTrxs(peer *p2p.Peer, payload []byte) {
	if err := precheckTrxsRaw(payload); err != nil {
		h.rejectBadProtocol(peer, p2p.MsgTrxs, err)
		return
	}
	var batch corepb.Transactions
	if err := proto.Unmarshal(payload, &batch); err != nil {
		return
	}
	if isProtoFilterEnabled(h.chain) && messageHasUnknownFields(batch.ProtoReflect()) {
		h.rejectBadProtocol(peer, p2p.MsgTrxs, fmt.Errorf("transactions contain unknown protobuf fields"))
		return
	}
	ps := h.lookupPeerState(peer)
	transactions := make([]*types.Transaction, 0, len(batch.Transactions))
	seen := make(map[tcommon.Hash]struct{}, len(batch.Transactions))
	for _, pbTx := range batch.Transactions {
		if pbTx.GetRawData() == nil || len(pbTx.GetRawData().GetContract()) < 1 {
			h.rejectBadProtocol(peer, p2p.MsgTrxs, fmt.Errorf("transaction missing contract"))
			return
		}
		for _, sig := range pbTx.GetSignature() {
			if len(sig) == 0 {
				h.rejectBadProtocol(peer, p2p.MsgTrxs, fmt.Errorf("transaction empty signature"))
				return
			}
		}
		tx := types.NewTransactionFromPB(pbTx)
		id := tx.Hash()
		if _, duplicate := seen[id]; duplicate {
			h.rejectBadProtocol(peer, p2p.MsgTrxs, fmt.Errorf("duplicate transaction %s", id))
			return
		}
		if ps != nil && !ps.hasAdvRequest(id) {
			h.rejectBadProtocol(peer, p2p.MsgTrxs, fmt.Errorf("unsolicited transaction %s", id))
			return
		}
		seen[id] = struct{}{}
		transactions = append(transactions, tx)
	}
	for _, tx := range transactions {
		id := tx.Hash()
		h.clearAdvFetching(id)
		if ps != nil {
			ps.clearAdvRequest(id)
		}
		h.enqueueIncomingTx(peer, tx)
	}
}

func (h *TronHandler) handleInventory(peer *p2p.Peer, ps *peerState, payload []byte) {
	inv, err := decodeInventory(payload)
	if err != nil {
		h.rejectBadProtocol(peer, p2p.MsgInventory, err)
		return
	}
	if ps != nil {
		now := time.Now()
		if !ps.inventoryLimits.allow(inv.Type, len(inv.Ids), now.Unix()) {
			h.reportPeerRateLimited(ps, p2p.MsgInventory, now)
			return
		}
	}
	if err := validateInventoryIDs(inv.Ids); err != nil {
		h.rejectBadProtocol(peer, p2p.MsgInventory, err)
		return
	}

	// Isolate adv gossip from active sync and from peers currently syncing from us.
	if h.syncService != nil && (h.syncService.IsSyncing() || h.syncService.IsPaused()) {
		return
	}
	if ps != nil {
		h.mu.RLock()
		needSync := ps.needSyncFromUs
		h.mu.RUnlock()
		if needSync {
			return
		}
	}

	now := time.Now()
	if ps != nil {
		for _, id := range inv.Ids {
			ps.recordAdvReceive(inv.Type, tcommon.BytesToHash(id))
		}
	}
	if inv.Type == corepb.Inventory_TRX && h.isTxQueueBusy() {
		return
	}
	// Filter out items we already have or already reserved for fetch, request the rest.
	var needed [][]byte
	switch inv.Type {
	case corepb.Inventory_BLOCK:
		for _, id := range inv.Ids {
			hash := tcommon.BytesToHash(id)
			if h.chain.GetBlockByHash(hash) == nil && h.reserveAdvFetch(hash, now) {
				needed = append(needed, id)
			}
		}
	case corepb.Inventory_TRX:
		for _, id := range inv.Ids {
			hash := tcommon.BytesToHash(id)
			if h.pool != nil && h.pool.Get(hash) == nil && h.reserveAdvFetch(hash, now) {
				needed = append(needed, id)
			}
		}
	}

	if len(needed) > 0 {
		if ps != nil {
			for _, id := range needed {
				ps.recordAdvRequest(tcommon.BytesToHash(id), now)
			}
		}
		if inv.Type == corepb.Inventory_BLOCK && h.chain != nil {
			if cur := h.chain.CurrentBlock(); cur != nil {
				nextNum := cur.Number() + 1
				for _, id := range needed {
					if binary.BigEndian.Uint64(id[:8]) == nextNum {
						h.trackNextBlockFetch(tcommon.BytesToHash(id), peer, now)
						break
					}
				}
			}
		}
		fetch := &corepb.Inventory{Type: inv.Type, Ids: needed}
		data, _ := proto.Marshal(fetch)
		peer.Send(p2p.MsgFetchInvData, data)
	}
}

func (h *TronHandler) reserveAdvFetch(hash tcommon.Hash, now time.Time) bool {
	h.advFetchingMu.Lock()
	defer h.advFetchingMu.Unlock()
	if h.advFetching == nil {
		h.advFetching = make(map[tcommon.Hash]time.Time)
	}
	if exp, ok := h.advFetching[hash]; ok && now.Before(exp) {
		return false
	}
	if len(h.advFetching) >= advFetchingMaxSize {
		for k, exp := range h.advFetching {
			if !now.Before(exp) {
				delete(h.advFetching, k)
			}
		}
		if len(h.advFetching) >= advFetchingMaxSize {
			return true
		}
	}
	h.advFetching[hash] = now.Add(advFetchingTTL)
	return true
}

func (h *TronHandler) clearAdvFetching(hash tcommon.Hash) {
	h.advFetchingMu.Lock()
	delete(h.advFetching, hash)
	h.advFetchingMu.Unlock()
}
