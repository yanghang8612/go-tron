package net

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
	tcommon "github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	tsync "github.com/tronprotocol/go-tron/net/sync"
	"github.com/tronprotocol/go-tron/p2p"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"github.com/tronprotocol/go-tron/version"
	"google.golang.org/protobuf/proto"
)

var (
	p2pPrunedPeerHelloRejected       = metrics.GetOrRegisterCounter("p2p/pruned_peer/hello_rejected", nil)
	p2pPrunedPeerSyncBelowLowest     = metrics.GetOrRegisterCounter("p2p/pruned_peer/sync_below_lowest", nil)
	p2pPrunedPeerDisconnectLightNode = metrics.GetOrRegisterCounter("p2p/pruned_peer/disconnects_light_node", nil)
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

type pbftTokenBucket struct {
	tokens   float64
	rate     float64
	lastTick time.Time
}

func (b *pbftTokenBucket) allow(now time.Time) bool {
	elapsed := now.Sub(b.lastTick).Seconds()
	if elapsed > 0 {
		b.tokens += elapsed * b.rate
		if b.tokens > b.rate {
			b.tokens = b.rate
		}
		b.lastTick = now
	}
	if b.tokens < 1.0 {
		return false
	}
	b.tokens--
	return true
}

// peerPbftLimiter enforces the NET-02 PBFT per-peer token buckets
// (MsgPbftMsg=500/s burst 501, MsgPbftCommitMsg=1000/s burst 1001) when the
// underlying p2p.RateLimiter does not register those message codes yet.
type peerPbftLimiter struct {
	mu        sync.Mutex
	inited    bool
	msg       pbftTokenBucket
	commitMsg pbftTokenBucket
}

func (l *peerPbftLimiter) allow(code byte, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.inited {
		l.msg = pbftTokenBucket{tokens: pbftMsgRatePerSec, rate: pbftMsgRatePerSec, lastTick: now}
		l.commitMsg = pbftTokenBucket{tokens: pbftCommitMsgRatePerSec, rate: pbftCommitMsgRatePerSec, lastTick: now}
		l.inited = true
	}
	switch code {
	case p2p.MsgPbftMsg:
		return l.msg.allow(now)
	case p2p.MsgPbftCommitMsg:
		return l.commitMsg.allow(now)
	default:
		return true
	}
}

var (
	p2pPbftLimiterProbeOnce sync.Once
	p2pHandlesPbftMsg       bool
	p2pHandlesPbftCommitMsg bool
)

func probeP2PPbftLimiter() (handlesMsg, handlesCommit bool) {
	p2pPbftLimiterProbeOnce.Do(func() {
		const maxProbePermits = 4096
		rl := p2p.NewRateLimiter()
		for range maxProbePermits {
			if !rl.Allow(p2p.MsgPbftMsg) {
				p2pHandlesPbftMsg = true
				break
			}
		}
		for range maxProbePermits {
			if !rl.Allow(p2p.MsgPbftCommitMsg) {
				p2pHandlesPbftCommitMsg = true
				break
			}
		}
	})
	return p2pHandlesPbftMsg, p2pHandlesPbftCommitMsg
}

func (ps *peerState) allowPbftMessage(code byte, now time.Time) bool {
	if ps == nil {
		return true
	}
	handlesMsg, handlesCommit := probeP2PPbftLimiter()
	return ps.allowPbftMessageWithMode(code, now, handlesMsg, handlesCommit)
}

func (ps *peerState) allowPbftMessageWithMode(code byte, now time.Time, p2pOwnsMsg, p2pOwnsCommit bool) bool {
	if ps == nil {
		return true
	}
	useP2P := (code == p2p.MsgPbftMsg && p2pOwnsMsg) || (code == p2p.MsgPbftCommitMsg && p2pOwnsCommit)
	if useP2P && ps.rl != nil {
		return ps.rl.Allow(code)
	}
	return ps.pbftRL.allow(code, now)
}

// peerState tracks per-peer protocol state.
type peerState struct {
	peer                   *p2p.Peer
	connState              peerConnState
	closing                atomic.Bool
	rl                     *p2p.RateLimiter
	pbftRL                 peerPbftLimiter
	advertisedFrom         *corepb.Endpoint
	cacheConfirmed         bool
	headBlockID            tcommon.Hash
	headNum                uint64
	helloHeadNum           uint64
	sentHelloHeadID        types.BlockID
	sentHello              bool
	serveMu                sync.Mutex
	spreadCommitMu         sync.Mutex
	txFetchMu              sync.Mutex
	txCandidates           []tcommon.Hash
	deliveredHeadNum       uint64
	solidNum               uint64
	lowestBlockNum         uint64
	remainNum              atomic.Int64
	needSyncFromUs         bool
	peerSawUsBehind        bool
	lastSyncAckAt          time.Time
	syncAckAttempts        int
	lastSyncBlockNum       uint64
	hasLastSync            bool
	lastRemoteSyncTip      uint64
	unansweredSyncChainTip uint64
	unansweredUntil        time.Time
	lastSyncChainSentAt    time.Time
	syncTimeouts           int
	syncCooldownUntil      time.Time
	lastPbftEpochSent      int64
	pbftEpochsSent         map[int64]struct{}

	inventoryLimits peerInventoryLimits
	trxFetchWindow  trxFetchWindow

	spreadMu        sync.Mutex
	advSpreadBlockA map[tcommon.Hash]time.Time
	advSpreadBlockB map[tcommon.Hash]time.Time
	advSpreadTrxA   map[tcommon.Hash]struct{}
	advSpreadTrxB   map[tcommon.Hash]struct{}

	advBlockFetchMu     sync.Mutex
	advBlockFetchTokens float64
	advBlockFetchLast   time.Time

	advRecvMu sync.Mutex
	advRecvA  map[advSpreadKey]struct{}
	advRecvB  map[advSpreadKey]struct{}

	advBlockMu           sync.Mutex
	advBlockOffers       map[tcommon.Hash]advBlockOffer
	advBlockOfferNextGen uint64
	advBlockRecent       []advBlockHeightSample

	syncCacheMu     sync.Mutex
	syncBlockCacheA map[tcommon.Hash]struct{}
	syncBlockCacheB map[tcommon.Hash]struct{}

	remoteSyncFetchMu  sync.Mutex
	remoteSyncFetchedA map[tcommon.Hash]struct{}
	remoteSyncFetchedB map[tcommon.Hash]struct{}

	recentSyncMu     sync.Mutex
	recentSyncBlocks map[tcommon.Hash]time.Time

	connectedAt              time.Time
	lastBlockRecvAt          atomic.Int64
	advOrderMu               sync.Mutex // leaf mutex strictly disjoint from advReqMu/advBlockMu/fetchBlockMu; serializes ingress token allocation with nonblocking peerTrySend + dispatchToken
	advOrderClock            atomic.Uint64
	testOnAdvOrderContention atomic.Pointer[func()]
	advReqMu                 sync.Mutex
	advReqNextSeq            uint64
	advReqBlkSettled         uint64
	advBlkSettledToken       map[tcommon.Hash]uint64
	advRequestedBlk          map[tcommon.Hash]advReqEntry
	advReqBlkOrder           []advReqOrderEntry
	advReqBlkHead            int
	advReqBlkMeta            advReqMeta
	advRequested             map[tcommon.Hash]advReqEntry
	advReqOrder              []advReqOrderEntry
	advReqHead               int
	advReqMeta               advReqMeta

	blockLatencyMu  sync.Mutex
	blockFetchAvgMs int64
	blockFetchCount int64

	witnessAddr           tcommon.Address
	isRelayPeer           atomic.Bool
	isFastForwardRelay    atomic.Bool
	lastInactiveWitnessMs atomic.Int64

	rateLimitDrops            atomic.Uint64
	lastRateLimitSummaryNanos atomic.Int64
	lastTrxFetchWarnNanos     atomic.Int64
}

type advReqEntry struct {
	sentAt             time.Time
	seq                uint64
	provisional        bool
	completedWhileProv bool
	consumedWhileProv  bool
}

type advReqOrderEntry struct {
	hash tcommon.Hash
	seq  uint64
}

// advReqMeta tracks earliest-expiry bounds for one adv-request map under
// ps.advReqMu so full-live capacity refusals stay strictly O(1) without
// scanning the map, even under out-of-order / non-monotonic timestamps.
type advReqMeta struct {
	minSentAt       time.Time
	lastSentAt      time.Time
	outOfOrder      bool
	sweeps          uint64
	orderTraversals uint64
	orderCopies     uint64
}

type advBlockOffer struct {
	offeredAt        time.Time
	gen              uint64
	consumed         bool
	deferredByReqSeq uint64
	settledAtOffer   uint64
	ingressToken     uint64
}

type consumedAdvBlockOffer struct {
	offeredAt time.Time
	gen       uint64
}

func (m *advReqMeta) recordInsert(now time.Time) {
	if m.minSentAt.IsZero() || now.Before(m.minSentAt) {
		m.minSentAt = now
	}
	if !m.lastSentAt.IsZero() && now.Before(m.lastSentAt) {
		m.outOfOrder = true
	} else {
		m.lastSentAt = now
	}
}

func (m *advReqMeta) reset() {
	m.minSentAt = time.Time{}
	m.lastSentAt = time.Time{}
	m.outOfOrder = false
}

type recentHedgedEntry struct {
	peers     map[*p2p.Peer]struct{}
	expiresAt time.Time
}

type advBlockHeightSample struct {
	num uint64
	at  time.Time
}

const (
	peerRateLimitSummaryInterval = time.Minute

	maxAdvBlockSize                 = 2_001_000 // java-tron BLOCK_SIZE (2,000,000) + 1,000 (#7115)
	maxTransactionSize              = 500 << 10
	maxAdvBlockFutureMs             = 3000
	maxSyncBlockFetchPerPeer        = 100
	advSpreadBlockTTL               = time.Hour // matches java-tron PeerConnection.advInvSpread expireAfterWrite(1h)
	advBlockFetchRate               = 20.0
	advBlockFetchBurst              = 40.0
	recentHedgedBlocksMax           = 256
	maxPoisonedTxRetries            = 2
	poisonedTxRetryCacheMax         = 4096
	maxTrxBatchBytes                = 1_000_000
	advFetchingTTL                  = 10 * time.Second
	advFetchingMaxSize              = 2000
	advSpreadMaxSize                = 10_000
	advReceiveTimeout               = 15 * time.Second // java-tron NetConstants.ADV_TIME_OUT
	advBlockOffersMax               = 256
	maxInvHeadAdvance               = 2000
	syncBlockCacheMaxSize           = 10_000 // java-tron #6966
	syncBlockRangeWindow            = uint64(2 * maxChainInventorySize)
	minSyncChainRequestInterval     = 400 * time.Millisecond // stay below java-tron's 3/s SYNC_BLOCK_CHAIN limiter
	syncTimeoutCooldown1            = 30 * time.Second
	syncTimeoutCooldown2            = 2 * time.Minute
	syncTimeoutCooldownMax          = 10 * time.Minute
	pbftMsgRatePerSec               = 500.0
	pbftCommitMsgRatePerSec         = 1000.0
	syncTimeoutDisconnectThreshold  = 2
	liveTipHelloSyncGrace           = 15 * time.Second
	inFlightNextBlockSyncGrace      = 1500 * time.Millisecond
	laggingTimeoutQuarantineBlocks  = 1000
	shortTimeoutQuarantineAge       = 2 * time.Minute
	statusCheckIntervalDefault      = 2 * time.Second
	appHandshakeTimeoutDefault      = 10 * time.Second // java-tron #6993
	advRequestTimeoutDefault        = 15 * time.Second // java-tron #7000
	advRequestedBlockMaxSize        = 2_000            // separate block request cap (#7106)
	advRequestedMaxSize             = 12_000
	recentSyncBlockTTL              = 30 * time.Second
	recentSyncBlockMax              = 512
	pbftEpochsSentMax               = 64
	txQueueCap                      = 50_000
	txQueueBusyThreshold            = 40_000
	maxTxQueueBytes                 = 64 << 20
	fetchBlockTimeoutDefault        = 200 * time.Millisecond
	fetchBlockCheckIntervalDefault  = 50 * time.Millisecond
	maxHedgedBlockAttempts          = 3
	maxHedgedBlockWindow            = 2 * time.Second
	blockStallThresholdDefault      = 60 * time.Second
	stallEvictIntervalDefault       = 30 * time.Second
	stallRetentionRatio             = 0.8
	silentOutboundMinAgeDefault     = 5 * time.Minute
	silentOutboundQuietDefault      = 5 * time.Minute
	silentOutboundRotateIntervalDef = 2 * time.Minute
	silentOutboundLagBlocksDefault  = uint64(100)
	silentOutboundMinAckGrace       = 3
	liveImportReportInterval        = 15 * time.Second
	periodicStatusHeartbeat         = 5 * time.Minute
)

type txWorkItem struct {
	peer     *p2p.Peer
	tx       *types.Transaction
	byteSize int
}

type inFlightNextBlock struct {
	hash             tcommon.Hash
	num              uint64
	peer             *p2p.Peer
	startedAt        time.Time
	lastAttempt      time.Time
	attempts         int
	triedPeers       map[string]struct{}
	provisionalPeers map[*p2p.Peer]struct{}
	acceptedPeers    map[*p2p.Peer]struct{}
	peerReqSeqs      map[*p2p.Peer]uint64
	pendingSeqPeers  map[*p2p.Peer]struct{}
	completed        bool
	acquired         bool
	cancelled        bool
	exhausted        bool
}

type advFetchEntry struct {
	expiresAt time.Time
	peerID    string
	peer      *p2p.Peer
}

// TronHandler implements p2p.Handler for the TRON protocol.
type TronHandler struct {
	chain  *core.BlockChain
	pool   *txpool.TxPool
	server *p2p.Server

	genesisMu  sync.RWMutex
	genesisID  types.BlockID
	hasGenesis bool

	mu    sync.RWMutex
	peers map[string]*peerState // peer id → state

	advFetchingMu sync.Mutex
	advFetchingA  map[tcommon.Hash]advFetchEntry
	advFetchingB  map[tcommon.Hash]advFetchEntry

	poisonedTxRetryMu sync.Mutex
	poisonedTxRetries map[tcommon.Hash]uint8

	syncService         *SyncService
	syncSched           atomic.Pointer[tsync.PeerScheduler]
	broadcaster         *BroadcastService
	relay               *RelayService
	pbftHandler         *PbftHandler
	pbftDataSync        *PbftDataSyncHandler
	statefulTxValidator atomic.Pointer[func(*types.Transaction) error]

	// cheatDetector watches advertised blocks for double-signing by a
	// witness (same height + same witness + different hash). Mirrors
	// java-tron `WitnessProductBlockService` and is exposed via
	// `CheatDetector()` for the NodeInfo RPC. Detection is monitoring
	// only — no consensus or witness state is mutated.
	cheatDetector *dpos.CheatDetector

	statusCheckInterval time.Duration
	appHandshakeTimeout time.Duration
	advRequestTimeout   time.Duration
	lifecycleMu         sync.Mutex
	stopped             atomic.Bool
	syncAckInFlight     atomic.Bool
	statusCheckStarted  bool
	txWorkersStarted    bool
	stopOnce            sync.Once
	wg                  sync.WaitGroup
	quit                chan struct{}

	txWorkCh                chan txWorkItem
	txWorkersActive         atomic.Bool
	txQueueBytes            atomic.Int64
	txQueueCapOverride      int
	txBusyThresholdOverride int

	fetchBlockMu            sync.Mutex
	inFlightBlock           *inFlightNextBlock
	detachedInFlight        map[*inFlightNextBlock]struct{}
	hedgedOriginPeers       map[tcommon.Hash][]*p2p.Peer
	hedgedOriginSeqs        map[tcommon.Hash]map[*p2p.Peer][]uint64
	insertingAdvBlocks      map[tcommon.Hash]struct{}
	recentHedgedBlocks      map[tcommon.Hash]recentHedgedEntry
	fetchBlockTimeout       time.Duration
	fetchBlockCheckInterval time.Duration
	hedgeSignal             chan struct{}

	// Optional test hooks for deterministic concurrency testing.
	testBeforeInsertAdvBlock              func(hash tcommon.Hash)
	testBeforeSendSyncAck                 func()
	testBeforeBlockOfferClaim             atomic.Pointer[func(tcommon.Hash)]
	testBeforeRecordAdvBlockOffer         atomic.Pointer[func(tcommon.Hash)]
	testAfterBlockReserveBeforeReq        atomic.Pointer[func(tcommon.Hash)]
	testBeforeHedgeTrackRevalidate        atomic.Pointer[func(tcommon.Hash)]
	testAfterHedgeClearBeforeOfferRestore atomic.Pointer[func(tcommon.Hash)]
	testBeforeHedgeSend                   atomic.Pointer[func(tcommon.Hash)]
	testAfterHedgeSendBeforeSettle        atomic.Pointer[func(tcommon.Hash)]
	testAfterCompleteCollectBeforeClear   atomic.Pointer[func(tcommon.Hash)]
	testAfterPeriodicSnapshot             func()
	testPbftNow                           func() time.Time
	testDisableGenesisCache               bool

	stallMu                      sync.Mutex
	lastHeadNum                  uint64
	lastHeadChangeAt             time.Time
	lastStallEvictAt             time.Time
	lastSilentRotateAt           time.Time
	wasPausedOrBlocked           bool
	blockStallThreshold          time.Duration
	stallEvictInterval           time.Duration
	silentOutboundMinAge         time.Duration
	silentOutboundQuietThreshold time.Duration
	silentOutboundRotateInterval time.Duration
	silentOutboundLagBlocks      uint64

	liveImportMu       sync.Mutex
	liveImportInterval time.Duration
	liveImportStart    time.Time
	liveImportEnd      time.Time
	liveImportBlocks   int
	liveImportTxs      int
	liveImportElapsed  time.Duration
	liveImportLastHash tcommon.Hash

	statusHeartbeat          *gtronlog.Periodic
	lastReportedRejectedFull atomic.Uint64
	txQueueDropLimiter       *gtronlog.IntervalLimiter
	pendingSyncAckCount      atomic.Int32
}

// NewTronHandler creates a new TronHandler.
func NewTronHandler(chain *core.BlockChain, pool *txpool.TxPool, broadcaster *BroadcastService) *TronHandler {
	h := &TronHandler{
		chain:                   chain,
		pool:                    pool,
		broadcaster:             broadcaster,
		peers:                   make(map[string]*peerState),
		advFetchingA:            make(map[tcommon.Hash]advFetchEntry),
		advFetchingB:            make(map[tcommon.Hash]advFetchEntry),
		poisonedTxRetries:       make(map[tcommon.Hash]uint8),
		hedgedOriginPeers:       make(map[tcommon.Hash][]*p2p.Peer),
		hedgedOriginSeqs:        make(map[tcommon.Hash]map[*p2p.Peer][]uint64),
		insertingAdvBlocks:      make(map[tcommon.Hash]struct{}),
		recentHedgedBlocks:      make(map[tcommon.Hash]recentHedgedEntry),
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
		liveImportInterval:      liveImportReportInterval,
		statusHeartbeat:         gtronlog.Every(periodicStatusHeartbeat),
		txQueueDropLimiter:      gtronlog.NewIntervalLimiter(10 * time.Second),
	}
	h.syncSched.Store(tsync.NewPeerScheduler())
	if chain != nil {
		if gen := chain.GetBlockByNumber(0); gen != nil {
			h.genesisID = gen.ID()
			h.hasGenesis = true
		}
	}
	h.pbftHandler.SetPeersFunc(h.HandshakedPeers)
	if broadcaster != nil {
		broadcaster.mu.Lock()
		broadcaster.onSpread, broadcaster.onSpreadRollback = nil, nil
		broadcaster.spreadPeer = h.lookupPeerState
		broadcaster.mu.Unlock()

		broadcaster.SetShouldSkipFunc(h.shouldSkipBroadcast)
		broadcaster.SetFilterPeerBatchFunc(h.filterBroadcastBatchForPeer)
	}
	return h
}

func (h *TronHandler) genesisBlockID() (types.BlockID, bool) {
	if h == nil {
		return types.BlockID{}, false
	}
	if !h.testDisableGenesisCache {
		h.genesisMu.RLock()
		if h.hasGenesis {
			id := h.genesisID
			h.genesisMu.RUnlock()
			return id, true
		}
		h.genesisMu.RUnlock()
	}
	if h.chain == nil {
		return types.BlockID{}, false
	}
	gen := h.chain.GetBlockByNumber(0)
	if gen == nil {
		return types.BlockID{}, false
	}
	id := gen.ID()
	if !h.testDisableGenesisCache {
		h.genesisMu.Lock()
		h.genesisID = id
		h.hasGenesis = true
		h.genesisMu.Unlock()
	}
	return id, true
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

func recordBoundedSpreadHash(mu *sync.Mutex, a, b *map[tcommon.Hash]struct{}, hashes []tcommon.Hash) {
	mu.Lock()
	defer mu.Unlock()
	if *a == nil {
		*a = make(map[tcommon.Hash]struct{})
		*b = make(map[tcommon.Hash]struct{})
	}
	for _, h := range hashes {
		if _, ok := (*a)[h]; ok {
			continue
		}
		if len(*a) >= advSpreadMaxSize {
			*b = *a
			*a = make(map[tcommon.Hash]struct{})
		}
		(*a)[h] = struct{}{}
	}
}

func hasBoundedSpreadHash(mu *sync.Mutex, a, b *map[tcommon.Hash]struct{}, h tcommon.Hash) bool {
	mu.Lock()
	defer mu.Unlock()
	if _, ok := (*a)[h]; ok {
		return true
	}
	_, ok := (*b)[h]
	return ok
}

func consumeBoundedSpreadHash(mu *sync.Mutex, a, b *map[tcommon.Hash]struct{}, h tcommon.Hash) bool {
	mu.Lock()
	defer mu.Unlock()
	found := false
	if _, ok := (*a)[h]; ok {
		delete(*a, h)
		found = true
	}
	if _, ok := (*b)[h]; ok {
		delete(*b, h)
		found = true
	}
	return found
}

func recordBoundedSpreadTimedHash(mu *sync.Mutex, a, b *map[tcommon.Hash]time.Time, hashes []tcommon.Hash, now time.Time) {
	mu.Lock()
	defer mu.Unlock()
	if *a == nil {
		*a = make(map[tcommon.Hash]time.Time)
		*b = make(map[tcommon.Hash]time.Time)
	}
	for _, h := range hashes {
		if _, ok := (*a)[h]; ok {
			(*a)[h] = now
			continue
		}
		if len(*a) >= advSpreadMaxSize {
			*b = *a
			*a = make(map[tcommon.Hash]time.Time)
		}
		(*a)[h] = now
	}
}

func hasBoundedSpreadTimedHashLocked(a, b map[tcommon.Hash]time.Time, h tcommon.Hash, now time.Time, ttl time.Duration) bool {
	if ts, ok := a[h]; ok {
		if ttl <= 0 || now.Sub(ts) <= ttl {
			return true
		}
		delete(a, h)
	}
	if ts, ok := b[h]; ok {
		if ttl <= 0 || now.Sub(ts) <= ttl {
			return true
		}
		delete(b, h)
	}
	return false
}

func hasBoundedSpreadTimedHash(mu *sync.Mutex, a, b *map[tcommon.Hash]time.Time, h tcommon.Hash, now time.Time, ttl time.Duration) bool {
	mu.Lock()
	defer mu.Unlock()
	return hasBoundedSpreadTimedHashLocked(*a, *b, h, now, ttl)
}

func consumeBoundedSpreadTimedHash(mu *sync.Mutex, a, b *map[tcommon.Hash]time.Time, h tcommon.Hash, now time.Time, ttl time.Duration) bool {
	mu.Lock()
	defer mu.Unlock()
	found := false
	if ts, ok := (*a)[h]; ok {
		delete(*a, h)
		if ttl <= 0 || now.Sub(ts) <= ttl {
			found = true
		}
	}
	if ts, ok := (*b)[h]; ok {
		delete(*b, h)
		if ttl <= 0 || now.Sub(ts) <= ttl {
			found = true
		}
	}
	return found
}

func (ps *peerState) allowAdvBlockFetch(now time.Time) bool {
	if ps == nil {
		return true
	}
	ps.advBlockFetchMu.Lock()
	defer ps.advBlockFetchMu.Unlock()
	if ps.advBlockFetchLast.IsZero() {
		ps.advBlockFetchTokens = advBlockFetchBurst
		ps.advBlockFetchLast = now
	} else if dt := now.Sub(ps.advBlockFetchLast).Seconds(); dt > 0 {
		ps.advBlockFetchTokens += dt * advBlockFetchRate
		if ps.advBlockFetchTokens > advBlockFetchBurst {
			ps.advBlockFetchTokens = advBlockFetchBurst
		}
		ps.advBlockFetchLast = now
	}
	if ps.advBlockFetchTokens < 1.0 {
		return false
	}
	ps.advBlockFetchTokens--
	return true
}

func (ps *peerState) recordAdvSpread(invType corepb.Inventory_InventoryType, hashes []tcommon.Hash) {
	ps.recordAdvSpreadAt(invType, hashes, time.Now())
}

func (ps *peerState) recordAdvSpreadAt(invType corepb.Inventory_InventoryType, hashes []tcommon.Hash, now time.Time) {
	if ps == nil || len(hashes) == 0 {
		return
	}
	if invType == corepb.Inventory_BLOCK {
		recordBoundedSpreadTimedHash(&ps.spreadMu, &ps.advSpreadBlockA, &ps.advSpreadBlockB, hashes, now)
		return
	}
	recordBoundedSpreadHash(&ps.spreadMu, &ps.advSpreadTrxA, &ps.advSpreadTrxB, hashes)
}

func (ps *peerState) unrecordAdvSpread(invType corepb.Inventory_InventoryType, hashes []tcommon.Hash) {
	if ps == nil || len(hashes) == 0 {
		return
	}
	ps.spreadMu.Lock()
	if invType == corepb.Inventory_BLOCK {
		for _, h := range hashes {
			delete(ps.advSpreadBlockA, h)
			delete(ps.advSpreadBlockB, h)
		}
	} else {
		for _, h := range hashes {
			delete(ps.advSpreadTrxA, h)
			delete(ps.advSpreadTrxB, h)
		}
	}
	ps.spreadMu.Unlock()
}

func (ps *peerState) hasAdvSpread(invType corepb.Inventory_InventoryType, hash tcommon.Hash) bool {
	return ps.hasAdvSpreadAt(invType, hash, time.Now())
}

func (ps *peerState) hasAdvSpreadAt(invType corepb.Inventory_InventoryType, hash tcommon.Hash, now time.Time) bool {
	if ps == nil {
		return false
	}
	if invType == corepb.Inventory_BLOCK {
		return hasBoundedSpreadTimedHash(&ps.spreadMu, &ps.advSpreadBlockA, &ps.advSpreadBlockB, hash, now, advSpreadBlockTTL)
	}
	return hasBoundedSpreadHash(&ps.spreadMu, &ps.advSpreadTrxA, &ps.advSpreadTrxB, hash)
}

func (ps *peerState) consumeAdvSpread(invType corepb.Inventory_InventoryType, hash tcommon.Hash) bool {
	return ps.consumeAdvSpreadAt(invType, hash, time.Now())
}

func (ps *peerState) consumeAdvSpreadAt(invType corepb.Inventory_InventoryType, hash tcommon.Hash, now time.Time) bool {
	if ps == nil {
		return false
	}
	if invType == corepb.Inventory_BLOCK {
		return consumeBoundedSpreadTimedHash(&ps.spreadMu, &ps.advSpreadBlockA, &ps.advSpreadBlockB, hash, now, advSpreadBlockTTL)
	}
	return consumeBoundedSpreadHash(&ps.spreadMu, &ps.advSpreadTrxA, &ps.advSpreadTrxB, hash)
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

const advBlkSettledTokenMax = advBlockOffersMax * 4

// nextAdvOrderToken allocates a monotonic ingress/ordering token serialized
// against trySendAdvFetchOrdered via disjoint leaf advOrderMu (never nested
// with advReqMu, advBlockMu, fetchBlockMu, advFetchingMu, or h.mu).
func (ps *peerState) nextAdvOrderToken() uint64 {
	if ps == nil {
		return 0
	}
	if !ps.advOrderMu.TryLock() {
		if hook := ps.testOnAdvOrderContention.Load(); hook != nil && *hook != nil {
			(*hook)()
		}
		ps.advOrderMu.Lock()
	}
	tok := ps.advOrderClock.Add(1)
	ps.advOrderMu.Unlock()
	return tok
}

// trySendAdvFetchOrdered atomically executes nonblocking peerTrySend and, iff
// accepted, allocates the dispatchToken under disjoint leaf advOrderMu so no
// concurrent handleInventory ingress token can slip between send acceptance
// and dispatchToken allocation. Caller must not hold any handler/peerState lock.
func (ps *peerState) trySendAdvFetchOrdered(peer *p2p.Peer, data []byte) (bool, uint64) {
	if ps == nil {
		return peerTrySend(peer, p2p.MsgFetchInvData, data), 0
	}
	ps.advOrderMu.Lock()
	sent := peerTrySend(peer, p2p.MsgFetchInvData, data)
	var dispatchToken uint64
	if sent {
		dispatchToken = ps.advOrderClock.Add(1)
	}
	ps.advOrderMu.Unlock()
	return sent, dispatchToken
}

func (ps *peerState) recordAdvBlkSettledTokenLocked(hash tcommon.Hash, token uint64) {
	if token == 0 {
		return
	}
	if ps.advBlkSettledToken == nil {
		ps.advBlkSettledToken = make(map[tcommon.Hash]uint64)
	}
	if prev, ok := ps.advBlkSettledToken[hash]; ok {
		if token > prev {
			ps.advBlkSettledToken[hash] = token
		}
		return
	}
	if len(ps.advBlkSettledToken) >= advBlkSettledTokenMax {
		var oldestKey tcommon.Hash
		var oldestTok uint64
		for k, tok := range ps.advBlkSettledToken {
			if oldestTok == 0 || tok < oldestTok {
				oldestKey = k
				oldestTok = tok
			}
		}
		if oldestTok != 0 {
			delete(ps.advBlkSettledToken, oldestKey)
		}
	}
	ps.advBlkSettledToken[hash] = token
}

// recordAdvBlockOffer records an advertised block offer from this peer using a
// freshly allocated ingress ordering token.
func (ps *peerState) recordAdvBlockOffer(hash tcommon.Hash, blockNum uint64, now time.Time) {
	if ps == nil {
		return
	}
	ps.recordAdvBlockOfferAtToken(hash, blockNum, now, ps.nextAdvOrderToken())
}

// recordAdvBlockOfferAtToken records an advertised block offer captured at
// ingressToken under canonical leaf lock order ps.advReqMu -> ps.advBlockMu.
// If a provisional (pre-send) BLOCK request seq is live for hash, the offer is
// installed consumed+deferred under that seq (with ingressToken preserved so
// settleAdvRequestAcceptedAt un-consumes genuinely post-send offers whose
// ingressToken > dispatchToken while keeping pre-send offers consumed).
// If ingressToken preceded the latest settled fetch for hash (advBlkSettledToken),
// the delayed pre-send offer is installed directly as consumed so it can never
// authorize a duplicate fetch after ordinary request cleanup.
func (ps *peerState) recordAdvBlockOfferAtToken(hash tcommon.Hash, blockNum uint64, now time.Time, ingressToken uint64) {
	if ps == nil {
		return
	}
	if ingressToken == 0 {
		ingressToken = ps.nextAdvOrderToken()
	}
	ps.advReqMu.Lock()
	req, hasLiveReq := ps.advRequestedBlk[hash]
	settledAtOffer := ps.advReqBlkSettled
	settledTok, hasSettled := ps.advBlkSettledToken[hash]
	preSettled := hasSettled && ingressToken <= settledTok
	deferToSeq := uint64(0)
	if !preSettled && hasLiveReq && req.provisional && req.seq != 0 {
		deferToSeq = req.seq
	}
	ps.advBlockMu.Lock()
	defer func() {
		ps.advBlockMu.Unlock()
		ps.advReqMu.Unlock()
	}()
	if ps.advBlockOffers == nil {
		ps.advBlockOffers = make(map[tcommon.Hash]advBlockOffer)
	}
	if existing, exists := ps.advBlockOffers[hash]; exists && existing.ingressToken > ingressToken {
		if blockNum > 0 {
			ps.appendAdvBlockHeightLocked(blockNum, now)
		}
		return
	}
	if _, exists := ps.advBlockOffers[hash]; !exists && len(ps.advBlockOffers) >= advBlockOffersMax {
		cutoff := now.Add(-advReceiveTimeout)
		for k, entry := range ps.advBlockOffers {
			if entry.offeredAt.Before(cutoff) {
				delete(ps.advBlockOffers, k)
			}
		}
		if len(ps.advBlockOffers) >= advBlockOffersMax {
			var oldestConsumedKey tcommon.Hash
			var oldestConsumedAt time.Time
			var hasConsumed bool
			var oldestLiveKey tcommon.Hash
			var oldestLiveAt time.Time
			for k, entry := range ps.advBlockOffers {
				if entry.consumed {
					if !hasConsumed || entry.offeredAt.Before(oldestConsumedAt) {
						oldestConsumedKey = k
						oldestConsumedAt = entry.offeredAt
						hasConsumed = true
					}
					continue
				}
				if oldestLiveAt.IsZero() || entry.offeredAt.Before(oldestLiveAt) {
					oldestLiveKey = k
					oldestLiveAt = entry.offeredAt
				}
			}
			if hasConsumed {
				delete(ps.advBlockOffers, oldestConsumedKey)
			} else {
				delete(ps.advBlockOffers, oldestLiveKey)
			}
		}
	}
	ps.advBlockOfferNextGen++
	ps.advBlockOffers[hash] = advBlockOffer{
		offeredAt:        now,
		gen:              ps.advBlockOfferNextGen,
		consumed:         deferToSeq != 0 || preSettled,
		deferredByReqSeq: deferToSeq,
		settledAtOffer:   settledAtOffer,
		ingressToken:     ingressToken,
	}
	if blockNum > 0 {
		ps.appendAdvBlockHeightLocked(blockNum, now)
	}
}

func (ps *peerState) recordAdvBlockHeight(blockNum uint64, now time.Time) {
	if ps == nil || blockNum == 0 {
		return
	}
	ps.advBlockMu.Lock()
	ps.appendAdvBlockHeightLocked(blockNum, now)
	ps.advBlockMu.Unlock()
}

func (ps *peerState) appendAdvBlockHeightLocked(blockNum uint64, now time.Time) {
	cutoff := now.Add(-advReceiveTimeout)
	drop := 0
	for drop < len(ps.advBlockRecent) && ps.advBlockRecent[drop].at.Before(cutoff) {
		drop++
	}
	if drop > 0 {
		copy(ps.advBlockRecent, ps.advBlockRecent[drop:])
		ps.advBlockRecent = ps.advBlockRecent[:len(ps.advBlockRecent)-drop]
	}
	if len(ps.advBlockRecent) >= advBlockOffersMax {
		copy(ps.advBlockRecent, ps.advBlockRecent[1:])
		ps.advBlockRecent = ps.advBlockRecent[:len(ps.advBlockRecent)-1]
	}
	ps.advBlockRecent = append(ps.advBlockRecent, advBlockHeightSample{num: blockNum, at: now})
}

func (ps *peerState) hasFreshAdvBlockOffer(hash tcommon.Hash, now time.Time, maxAge time.Duration) bool {
	if ps == nil {
		return false
	}
	ps.advBlockMu.Lock()
	defer ps.advBlockMu.Unlock()
	entry, ok := ps.advBlockOffers[hash]
	if !ok {
		return false
	}
	if maxAge > 0 && now.Sub(entry.offeredAt) > maxAge {
		delete(ps.advBlockOffers, hash)
		return false
	}
	return !entry.consumed
}

// consumeAdvBlockOffer marks hash consumed in this peer's adv block offers
// so we never issue a second adv FETCH_INV_DATA for the same block to a peer that
// already invalidated its advInvSpread entry on the first fetch.
func (ps *peerState) consumeAdvBlockOffer(hash tcommon.Hash) bool {
	_, _, ok := ps.consumeAdvBlockOfferAt(hash)
	return ok
}

func (ps *peerState) consumeAdvBlockOfferAt(hash tcommon.Hash) (time.Time, uint64, bool) {
	if ps == nil {
		return time.Time{}, 0, false
	}
	ps.advBlockMu.Lock()
	entry, ok := ps.advBlockOffers[hash]
	if !ok || entry.consumed {
		ps.advBlockMu.Unlock()
		return time.Time{}, 0, false
	}
	entry.consumed = true
	entry.deferredByReqSeq = 0
	ps.advBlockOffers[hash] = entry
	ps.advBlockMu.Unlock()
	return entry.offeredAt, entry.gen, true
}

// consumeAdvBlockOfferIfNoLiveReq atomically verifies that this peer has no
// live BLOCK request for hash and consumes its fresh adv block offer under
// canonical leaf lock order ps.advReqMu -> ps.advBlockMu.
// When a live BLOCK request already exists (whether provisional or accepted),
// ps.advBlockOffers[hash] is left untouched so genuinely post-send fresh offers
// survive for a later hedge after the earlier request completes, while
// provisional-deferred offers stay bound to their provisional request seq.
func (ps *peerState) consumeAdvBlockOfferIfNoLiveReq(hash tcommon.Hash) (time.Time, uint64, bool) {
	if ps == nil {
		return time.Time{}, 0, false
	}
	ps.advReqMu.Lock()
	if _, hasLiveReq := ps.advRequestedBlk[hash]; hasLiveReq {
		ps.advReqMu.Unlock()
		return time.Time{}, 0, false
	}
	ps.advBlockMu.Lock()
	entry, ok := ps.advBlockOffers[hash]
	if !ok || entry.consumed {
		ps.advBlockMu.Unlock()
		ps.advReqMu.Unlock()
		return time.Time{}, 0, false
	}
	entry.consumed = true
	entry.deferredByReqSeq = 0
	ps.advBlockOffers[hash] = entry
	ps.advBlockMu.Unlock()
	ps.advReqMu.Unlock()
	return entry.offeredAt, entry.gen, true
}

// restoreAdvBlockOfferIfGen atomically un-consumes a previously consumed adv
// block offer ONLY if no live BLOCK request currently exists for hash on this
// peer AND the stored offer entry still matches the exact consumed generation.
// If restoration is blocked solely by a live provisional BLOCK request req.seq,
// records deferredByReqSeq so a failed dispatch of that exact request releases
// this unused newer offer without resurrecting accepted or superseded claims.
// Lock order: ps.advReqMu -> ps.advBlockMu (leaf).
func (ps *peerState) restoreAdvBlockOfferIfGen(hash tcommon.Hash, offeredAt time.Time, offerGen uint64, now time.Time) {
	if ps == nil || offerGen == 0 || offeredAt.IsZero() || now.Sub(offeredAt) > advReceiveTimeout {
		return
	}
	ps.advReqMu.Lock()
	req, hasLiveReq := ps.advRequestedBlk[hash]
	ps.advBlockMu.Lock()
	if entry, ok := ps.advBlockOffers[hash]; ok && entry.consumed && entry.gen == offerGen {
		if !hasLiveReq {
			entry.consumed = false
			entry.deferredByReqSeq = 0
			ps.advBlockOffers[hash] = entry
		} else if req.provisional && req.seq != 0 {
			entry.deferredByReqSeq = req.seq
			ps.advBlockOffers[hash] = entry
		}
	}
	ps.advBlockMu.Unlock()
	ps.advReqMu.Unlock()
}

// restoreAdvBlockOfferForSeq restores a consumed adv block offer after a
// provisional request reqSeq fails before being sent on the wire: under
// ps.advReqMu -> ps.advBlockMu (leaf), un-consumes the offer iff no live BLOCK
// request exists and the stored consumed offer matches either the exact
// consumed offerGen or a newer unexpired offer deferred solely by reqSeq.
func (ps *peerState) restoreAdvBlockOfferForSeq(hash tcommon.Hash, offeredAt time.Time, offerGen uint64, reqSeq uint64, now time.Time) {
	if ps == nil || (offerGen == 0 && reqSeq == 0) {
		return
	}
	ps.advReqMu.Lock()
	_, hasLiveReq := ps.advRequestedBlk[hash]
	ps.advBlockMu.Lock()
	if !hasLiveReq {
		if entry, ok := ps.advBlockOffers[hash]; ok && entry.consumed {
			if offerGen != 0 && entry.gen == offerGen {
				if !offeredAt.IsZero() && now.Sub(offeredAt) <= advReceiveTimeout {
					entry.consumed = false
					entry.deferredByReqSeq = 0
					ps.advBlockOffers[hash] = entry
				}
			} else if reqSeq != 0 && entry.deferredByReqSeq == reqSeq {
				if !entry.offeredAt.IsZero() && now.Sub(entry.offeredAt) <= advReceiveTimeout {
					entry.consumed = false
				}
				entry.deferredByReqSeq = 0
				ps.advBlockOffers[hash] = entry
			}
		}
	}
	ps.advBlockMu.Unlock()
	ps.advReqMu.Unlock()
}

// clearDeferredAdvBlockOfferForSeq clears any deferred-offer marker bound to
// reqSeq without restoring the offer (used when reqSeq aborts with
// restoreOffer == false).
func (ps *peerState) clearDeferredAdvBlockOfferForSeq(hash tcommon.Hash, reqSeq uint64) {
	if ps == nil || reqSeq == 0 {
		return
	}
	ps.advBlockMu.Lock()
	if entry, ok := ps.advBlockOffers[hash]; ok && entry.deferredByReqSeq == reqSeq {
		entry.deferredByReqSeq = 0
		ps.advBlockOffers[hash] = entry
	}
	ps.advBlockMu.Unlock()
}

// settleAdvRequestAccepted transitions provisional BLOCK request reqSeq to
// accepted using a freshly allocated dispatch token and current timestamp.
func (ps *peerState) settleAdvRequestAccepted(hash tcommon.Hash, reqSeq uint64) {
	if ps == nil || reqSeq == 0 {
		return
	}
	ps.settleAdvRequestAcceptedAt(hash, reqSeq, ps.nextAdvOrderToken(), time.Now())
}

// settleAdvRequestAcceptedAt transitions provisional BLOCK request reqSeq to
// accepted (provisional=false, starting response-timeout accounting at
// acceptedAt) — or retires it immediately if completion already occurred while
// dispatch was provisional (completedWhileProv) — records dispatchToken in
// advBlkSettledToken[hash] so delayed pre-send INVs cannot install fresh offers,
// and resolves any deferred-offer marker bound to reqSeq in one atomic
// ps.advReqMu -> ps.advBlockMu critical section.
// Deferred offers whose ingressToken > dispatchToken arrived strictly after
// peerTrySend accepted the frame and are released as fresh; earlier pre-send
// offers stay consumed.
func (ps *peerState) settleAdvRequestAcceptedAt(hash tcommon.Hash, reqSeq uint64, dispatchToken uint64, acceptedAt time.Time) {
	if ps == nil || reqSeq == 0 {
		return
	}
	if dispatchToken == 0 {
		dispatchToken = ps.nextAdvOrderToken()
	}
	if acceptedAt.IsZero() {
		acceptedAt = time.Now()
	}
	ps.advReqMu.Lock()
	if req, ok := ps.advRequestedBlk[hash]; ok && req.seq == reqSeq {
		ps.advReqBlkSettled++
		ps.recordAdvBlkSettledTokenLocked(hash, dispatchToken)
		if req.completedWhileProv {
			delete(ps.advRequestedBlk, hash)
			trimAdvReqOrderLocked(ps.advRequestedBlk, &ps.advReqBlkOrder, &ps.advReqBlkHead, &ps.advReqBlkMeta, advRequestedBlockMaxSize)
		} else {
			req.provisional = false
			req.sentAt = acceptedAt
			ps.advRequestedBlk[hash] = req
			ps.advReqBlkOrder = append(ps.advReqBlkOrder, advReqOrderEntry{hash: hash, seq: req.seq})
			ps.advReqBlkMeta.recordInsert(acceptedAt)
		}
	}
	ps.advBlockMu.Lock()
	if entry, ok := ps.advBlockOffers[hash]; ok && entry.deferredByReqSeq == reqSeq {
		entry.deferredByReqSeq = 0
		if entry.ingressToken > dispatchToken && !entry.offeredAt.IsZero() && acceptedAt.Sub(entry.offeredAt) <= advReceiveTimeout {
			entry.consumed = false
		}
		ps.advBlockOffers[hash] = entry
	}
	ps.advBlockMu.Unlock()
	ps.advReqMu.Unlock()
}

// settleAdvRequestFailed atomically retires a failed provisional BLOCK request
// reqSeq and either restores its eligible consumed/deferred offer (when
// restoreOffer is true and no other live BLOCK request exists) or clears any
// deferred-offer marker bound to reqSeq, under ps.advReqMu -> ps.advBlockMu.
func (ps *peerState) settleAdvRequestFailed(hash tcommon.Hash, offeredAt time.Time, offerGen uint64, reqSeq uint64, restoreOffer bool, now time.Time) {
	if ps == nil || (offerGen == 0 && reqSeq == 0) {
		return
	}
	ps.advReqMu.Lock()
	if reqSeq != 0 {
		if entry, ok := ps.advRequestedBlk[hash]; ok && entry.seq == reqSeq {
			delete(ps.advRequestedBlk, hash)
			trimAdvReqOrderLocked(ps.advRequestedBlk, &ps.advReqBlkOrder, &ps.advReqBlkHead, &ps.advReqBlkMeta, advRequestedBlockMaxSize)
		}
	}
	_, hasLiveReq := ps.advRequestedBlk[hash]
	ps.advBlockMu.Lock()
	if entry, ok := ps.advBlockOffers[hash]; ok {
		if restoreOffer && !hasLiveReq && entry.consumed {
			if offerGen != 0 && entry.gen == offerGen {
				if !offeredAt.IsZero() && now.Sub(offeredAt) <= advReceiveTimeout {
					entry.consumed = false
					entry.deferredByReqSeq = 0
					ps.advBlockOffers[hash] = entry
				}
			} else if reqSeq != 0 && entry.deferredByReqSeq == reqSeq {
				if !entry.offeredAt.IsZero() && now.Sub(entry.offeredAt) <= advReceiveTimeout {
					entry.consumed = false
				}
				entry.deferredByReqSeq = 0
				ps.advBlockOffers[hash] = entry
			}
		} else if reqSeq != 0 && entry.deferredByReqSeq == reqSeq {
			entry.deferredByReqSeq = 0
			ps.advBlockOffers[hash] = entry
		}
	}
	ps.advBlockMu.Unlock()
	ps.advReqMu.Unlock()
}

// claimAdvBlockOfferAndRecordRequest atomically verifies per-peer BLOCK request
// deduplication and live capacity, consumes the peer's fresh adv block offer,
// and registers the BLOCK request under the canonical lock order
// ps.advReqMu -> ps.advBlockMu (leaf).
// Keeps the offer unconsumed when a live request already exists or capacity is
// full, and closes any inter-lock window where a concurrent INV could restore a
// fresh offer before the hedge request is registered.
func (ps *peerState) claimAdvBlockOfferAndRecordRequest(hash tcommon.Hash, now time.Time) (time.Time, uint64, uint64, bool) {
	if ps == nil {
		return time.Time{}, 0, 0, false
	}
	ps.advReqMu.Lock()
	defer ps.advReqMu.Unlock()

	if ps.advRequestedBlk == nil {
		ps.advRequestedBlk = make(map[tcommon.Hash]advReqEntry)
	}
	if _, exists := ps.advRequestedBlk[hash]; exists {
		return time.Time{}, 0, 0, false
	}
	if len(ps.advRequestedBlk) >= advRequestedBlockMaxSize {
		pruneExpiredAdvReqLocked(ps.advRequestedBlk, &ps.advReqBlkOrder, &ps.advReqBlkHead, &ps.advReqBlkMeta, advRequestedBlockMaxSize, now)
		if len(ps.advRequestedBlk) >= advRequestedBlockMaxSize {
			// Never evict a live accepted request for a provisional attempt,
			// and keep the peer's adv block offer unconsumed.
			return time.Time{}, 0, 0, false
		}
	} else {
		trimAdvReqOrderLocked(ps.advRequestedBlk, &ps.advReqBlkOrder, &ps.advReqBlkHead, &ps.advReqBlkMeta, advRequestedBlockMaxSize)
	}

	ps.advBlockMu.Lock()
	entry, hasOffer := ps.advBlockOffers[hash]
	if !hasOffer || entry.consumed {
		ps.advBlockMu.Unlock()
		return time.Time{}, 0, 0, false
	}
	if now.Sub(entry.offeredAt) > advReceiveTimeout {
		delete(ps.advBlockOffers, hash)
		ps.advBlockMu.Unlock()
		return time.Time{}, 0, 0, false
	}
	entry.consumed = true
	entry.deferredByReqSeq = 0
	ps.advBlockOffers[hash] = entry

	ps.advReqNextSeq++
	seq := ps.advReqNextSeq
	// Provisional requests are excluded from response-timeout & expiration
	// ordering until settleAdvRequestAcceptedAt transitions them to accepted.
	ps.advRequestedBlk[hash] = advReqEntry{sentAt: now, seq: seq, provisional: true}
	ps.advBlockMu.Unlock()
	return entry.offeredAt, entry.gen, seq, true
}

// maxRecentAdvBlockNum returns the highest advertised/delivered block number from
// this peer within [requestedAt-advReceiveTimeout, requestedAt], matching java-tron
// ChainInventoryMsgHandler's adv-head consistency check.
func (ps *peerState) maxRecentAdvBlockNum(requestedAt time.Time) uint64 {
	if ps == nil || requestedAt.IsZero() {
		return 0
	}
	cutoff := requestedAt.Add(-advReceiveTimeout)
	ps.advBlockMu.Lock()
	defer ps.advBlockMu.Unlock()
	var maxNum uint64
	for _, sample := range ps.advBlockRecent {
		if sample.at.Before(cutoff) || sample.at.After(requestedAt) {
			continue
		}
		if sample.num > maxNum {
			maxNum = sample.num
		}
	}
	return maxNum
}

// recordRemoteSyncFetched records sync block hashes requested from this peer for
// the lifetime of the TCP connection, mirroring java-tron PeerConnection.syncBlockIdCache.
func (ps *peerState) recordRemoteSyncFetched(hashes []tcommon.Hash) {
	if ps == nil || len(hashes) == 0 {
		return
	}
	ps.remoteSyncFetchMu.Lock()
	defer ps.remoteSyncFetchMu.Unlock()
	if ps.remoteSyncFetchedA == nil {
		ps.remoteSyncFetchedA = make(map[tcommon.Hash]struct{})
		ps.remoteSyncFetchedB = make(map[tcommon.Hash]struct{})
	}
	for _, h := range hashes {
		if _, ok := ps.remoteSyncFetchedA[h]; ok {
			continue
		}
		if len(ps.remoteSyncFetchedA) >= syncBlockCacheMaxSize {
			ps.remoteSyncFetchedB = ps.remoteSyncFetchedA
			ps.remoteSyncFetchedA = make(map[tcommon.Hash]struct{})
		}
		ps.remoteSyncFetchedA[h] = struct{}{}
	}
}

func (ps *peerState) hasRemoteSyncFetched(hash tcommon.Hash) bool {
	if ps == nil {
		return false
	}
	ps.remoteSyncFetchMu.Lock()
	defer ps.remoteSyncFetchMu.Unlock()
	if _, ok := ps.remoteSyncFetchedA[hash]; ok {
		return true
	}
	_, ok := ps.remoteSyncFetchedB[hash]
	return ok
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

func (ps *peerState) recordBlockActivity(now time.Time) {
	if ps == nil {
		return
	}
	ps.lastBlockRecvAt.Store(now.UnixNano())
}

func (ps *peerState) effectiveBlockActivityAt() time.Time {
	if ps == nil {
		return time.Time{}
	}
	if ns := ps.lastBlockRecvAt.Load(); ns > 0 {
		return time.Unix(0, ns)
	}
	if !ps.connectedAt.IsZero() {
		return ps.connectedAt
	}
	if ps.peer != nil {
		return ps.peer.LastSeen()
	}
	return time.Time{}
}

func (ps *peerState) recordRecentSyncBlocks(hashes []tcommon.Hash, now time.Time) {
	if ps == nil || len(hashes) == 0 {
		return
	}
	ps.recentSyncMu.Lock()
	defer ps.recentSyncMu.Unlock()
	if ps.recentSyncBlocks == nil {
		ps.recentSyncBlocks = make(map[tcommon.Hash]time.Time)
	}
	exp := now.Add(recentSyncBlockTTL)
	for _, h := range hashes {
		if len(ps.recentSyncBlocks) >= recentSyncBlockMax {
			for k, ts := range ps.recentSyncBlocks {
				if !now.Before(ts) {
					delete(ps.recentSyncBlocks, k)
				}
			}
			if len(ps.recentSyncBlocks) >= recentSyncBlockMax {
				for k := range ps.recentSyncBlocks {
					delete(ps.recentSyncBlocks, k)
					break
				}
			}
		}
		ps.recentSyncBlocks[h] = exp
	}
}

func (ps *peerState) consumeRecentSyncBlock(hash tcommon.Hash, now time.Time) bool {
	if ps == nil {
		return false
	}
	ps.recentSyncMu.Lock()
	defer ps.recentSyncMu.Unlock()
	if len(ps.recentSyncBlocks) == 0 {
		return false
	}
	exp, ok := ps.recentSyncBlocks[hash]
	if ok {
		delete(ps.recentSyncBlocks, hash)
		return now.Before(exp)
	}
	return false
}

func (ps *peerState) hasSyncBlockFetched(hash tcommon.Hash) bool {
	ps.syncCacheMu.Lock()
	defer ps.syncCacheMu.Unlock()
	_, a := ps.syncBlockCacheA[hash]
	_, b := ps.syncBlockCacheB[hash]
	return a || b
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

// UnrecordAdvSpread rolls back spread tracking when an outbound INV frame is
// rejected by the peer's write queue or budget.
func (h *TronHandler) UnrecordAdvSpread(peer *p2p.Peer, invType corepb.Inventory_InventoryType, hashes []tcommon.Hash) {
	if h == nil || peer == nil || len(hashes) == 0 {
		return
	}
	if ps := h.lookupPeerState(peer); ps != nil {
		ps.unrecordAdvSpread(invType, hashes)
	}
}

func (h *TronHandler) lookupPeerState(peer *p2p.Peer) *peerState {
	if h == nil || peer == nil {
		return nil
	}
	h.mu.RLock()
	ps := h.peers[peer.ID()]
	h.mu.RUnlock()
	if ps == nil || ps.peer != peer {
		return nil
	}
	return ps
}

func (h *TronHandler) shouldSkipBroadcast(peer *p2p.Peer, invType corepb.Inventory_InventoryType, hash tcommon.Hash) bool {
	ps := h.lookupPeerState(peer)
	if ps == nil {
		return false
	}
	// Mirror java-tron AdvService.java:374: never flood Fast-Forward relay
	// links with INV(TRX) gossip; they are dedicated low-latency block paths.
	if invType == corepb.Inventory_TRX && (ps.isFastForwardRelay.Load() || ps.isRelayPeer.Load()) {
		return true
	}
	return ps.hasAdvReceived(invType, hash) || ps.hasAdvSpread(invType, hash)
}

// filterBroadcastBatchForPeer amortizes peer lookup, advRecvMu, and spreadMu
// to once per peer per flush instead of once per (item, peer) pair.
func (h *TronHandler) filterBroadcastBatchForPeer(peer *p2p.Peer, invType corepb.Inventory_InventoryType, items []spreadItem, keepIdx []int) []int {
	ps := h.lookupPeerState(peer)
	if ps == nil {
		for i := range items {
			if peer != items[i].origin {
				keepIdx = append(keepIdx, i)
			}
		}
		return keepIdx
	}
	if invType == corepb.Inventory_TRX && (ps.isFastForwardRelay.Load() || ps.isRelayPeer.Load()) {
		return keepIdx[:0]
	}

	ps.advRecvMu.Lock()
	recvA := ps.advRecvA
	recvB := ps.advRecvB
	for i := range items {
		if peer == items[i].origin {
			continue
		}
		k := advSpreadKey{invType: invType, hash: items[i].hash}
		if _, ok := recvA[k]; ok {
			continue
		}
		if _, ok := recvB[k]; ok {
			continue
		}
		keepIdx = append(keepIdx, i)
	}
	ps.advRecvMu.Unlock()

	if len(keepIdx) == 0 {
		return keepIdx
	}

	now := time.Now()
	ps.spreadMu.Lock()
	out := keepIdx[:0]
	if invType == corepb.Inventory_BLOCK {
		for _, idx := range keepIdx {
			if !hasBoundedSpreadTimedHashLocked(ps.advSpreadBlockA, ps.advSpreadBlockB, items[idx].hash, now, advSpreadBlockTTL) {
				out = append(out, idx)
			}
		}
	} else {
		spreadA := ps.advSpreadTrxA
		spreadB := ps.advSpreadTrxB
		for _, idx := range keepIdx {
			hash := items[idx].hash
			if _, ok := spreadA[hash]; ok {
				continue
			}
			if _, ok := spreadB[hash]; ok {
				continue
			}
			out = append(out, idx)
		}
	}
	ps.spreadMu.Unlock()
	return out
}

// CheatDetector returns the witness double-sign detector. Exposed for the
// NodeInfo RPC and operator tooling.
func (h *TronHandler) CheatDetector() *dpos.CheatDetector {
	return h.cheatDetector
}

// SetServer sets the P2P server reference (for sending messages).
func (h *TronHandler) SetServer(srv *p2p.Server) {
	h.server = srv
	h.pbftHandler.SetServer(srv)
}

// SyncScheduler returns the handler's EWMA + p95-RTT bulk-sync peer scheduler.
func (h *TronHandler) SyncScheduler() *tsync.PeerScheduler {
	if h == nil {
		return nil
	}
	if s := h.syncSched.Load(); s != nil {
		return s
	}
	fresh := tsync.NewPeerScheduler()
	if h.syncSched.CompareAndSwap(nil, fresh) {
		return fresh
	}
	return h.syncSched.Load()
}

func (h *TronHandler) hasPeerAdvBlockRequest(peer *p2p.Peer, hash tcommon.Hash) bool {
	if h == nil || peer == nil {
		return false
	}
	if h.peekHedgedBlockEntitlement(peer, hash, time.Now()) {
		return true
	}
	ps := h.lookupPeerState(peer)
	if ps == nil {
		return false
	}
	ps.advReqMu.Lock()
	_, ok := ps.advRequestedBlk[hash]
	ps.advReqMu.Unlock()
	return ok
}

// SetSyncService sets the sync service reference.
func (h *TronHandler) SetSyncService(ss *SyncService) {
	h.syncService = ss
	if ss != nil {
		ss.setPeerScheduler(h.SyncScheduler())
	}
	h.pbftHandler.SetSyncService(ss)
	if h.pbftDataSync != nil {
		h.pbftDataSync.SetSyncService(ss)
	}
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

// SetPbftExpireNum configures the PBFT past-block admission window (0 → default 20,
// matching java-tron node.pBFTExpireNum).
func (h *TronHandler) SetPbftExpireNum(n int) {
	if h == nil {
		return
	}
	h.pbftHandler.SetExpireNum(n)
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

// SyncedPeers returns handshaked peers that do not currently need sync from us
// and have not placed us into needSyncFromUs (peerSawUsBehind) on their side.
func (h *TronHandler) SyncedPeers() []*p2p.Peer {
	h.mu.RLock()
	defer h.mu.RUnlock()
	var result []*p2p.Peer
	for _, ps := range h.peers {
		if ps.connState == peerStateHandshaked && !ps.needSyncFromUs && !ps.peerSawUsBehind {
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
		ps.remainNum.Store(remainNum)
		ps.lastSyncBlockNum = lastSyncBlockNum
		ps.hasLastSync = true
	}
	h.mu.Unlock()
}

// UpdatePeerSyncServeStateForPeer updates served sync state only when peer is
// still the active connection registered for peer.ID().
func (h *TronHandler) UpdatePeerSyncServeStateForPeer(peer *p2p.Peer, needSyncFromUs bool, remainNum int64, lastSyncBlockNum uint64) {
	if h == nil || peer == nil {
		return
	}
	h.mu.Lock()
	if ps := h.peers[peer.ID()]; ps != nil && ps.peer == peer {
		ps.needSyncFromUs = needSyncFromUs
		ps.remainNum.Store(remainNum)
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

// PeerLastSyncBlockNumForPeer returns the last CHAIN_INVENTORY end block number
// sent to this exact peer instance.
func (h *TronHandler) PeerLastSyncBlockNumForPeer(peer *p2p.Peer) (uint64, bool) {
	if h == nil || peer == nil {
		return 0, false
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	ps := h.peers[peer.ID()]
	if ps == nil || ps.peer != peer || !ps.hasLastSync {
		return 0, false
	}
	return ps.lastSyncBlockNum, true
}

type rankedSyncCandidate struct {
	ps           *peerState
	headNum      uint64
	peerID       string
	expectedComp time.Duration
	latencyMs    int64
	coversBatch  bool
	penalized    bool
}

func (c rankedSyncCandidate) healthyFullBatch() bool {
	return c.coversBatch && !c.penalized
}

func (c rankedSyncCandidate) effectiveHeadNum() uint64 {
	if c.ps != nil {
		return c.ps.headNum
	}
	return c.headNum
}

func (c rankedSyncCandidate) effectivePeerID() string {
	if c.ps != nil && c.ps.peer != nil {
		return c.ps.peer.ID()
	}
	return c.peerID
}

func compareRankedSyncCandidates(a, b rankedSyncCandidate) bool {
	// Strict weak order via a single deterministic total key tuple:
	//   1. healthyFullBatch = coversBatch && !penalized (true before false)
	//   2. expectedComp ascending
	//   3. headNum descending
	//   4. latencyMs ascending
	//   5. stable peerID ascending
	aHealthy, bHealthy := a.healthyFullBatch(), b.healthyFullBatch()
	if aHealthy != bHealthy {
		return aHealthy
	}
	if a.expectedComp != b.expectedComp {
		return a.expectedComp < b.expectedComp
	}
	aHead, bHead := a.effectiveHeadNum(), b.effectiveHeadNum()
	if aHead != bHead {
		return aHead > bHead
	}
	if a.latencyMs != b.latencyMs {
		return a.latencyMs < b.latencyMs
	}
	return a.effectivePeerID() < b.effectivePeerID()
}

func (h *TronHandler) buildRankedSyncCandidatesLocked(ourHead uint64, excludePeer *p2p.Peer, excludeIDs map[string]struct{}, now time.Time) []rankedSyncCandidate {
	sched := h.SyncScheduler()
	eligible := make([]*peerState, 0, len(h.peers))
	var maxHead uint64
	for _, ps := range h.peers {
		if ps == nil || ps.peer == nil || ps.connState != peerStateHandshaked {
			continue
		}
		if excludePeer != nil && ps.peer == excludePeer {
			continue
		}
		if excludeIDs != nil {
			if _, skip := excludeIDs[ps.peer.ID()]; skip {
				continue
			}
		}
		if ps.headNum <= ourHead {
			continue
		}
		if !ps.canServeSyncFrom(ourHead) {
			continue
		}
		if !ps.canSendFreshSyncChainLocked(ourHead, now) {
			continue
		}
		eligible = append(eligible, ps)
		if ps.headNum > maxHead {
			maxHead = ps.headNum
		}
	}
	if len(eligible) == 0 {
		return nil
	}
	batchHorizon := ourHead + uint64(tsync.MaxFetchBatch)
	if maxHead < batchHorizon {
		batchHorizon = maxHead
	}
	cands := make([]rankedSyncCandidate, 0, len(eligible))
	for _, ps := range eligible {
		latMs := ps.blockFetchLatencyMs(ps.peer)
		var seedRTT time.Duration
		if latMs > 0 {
			seedRTT = time.Duration(latMs) * time.Millisecond
		}
		peerID := ps.peer.ID()
		ec := sched.ExpectedCompletionAt(peerID, tsync.DefaultBatchTargetBytes, -1, seedRTT, now)
		cands = append(cands, rankedSyncCandidate{
			ps:           ps,
			headNum:      ps.headNum,
			peerID:       peerID,
			expectedComp: ec,
			latencyMs:    latMs,
			coversBatch:  ps.headNum >= batchHorizon,
			penalized:    sched.HasPenaltyStreak(peerID, now),
		})
	}
	sort.Slice(cands, func(i, j int) bool {
		return compareRankedSyncCandidates(cands[i], cands[j])
	})
	return cands
}

// BestSyncCandidate returns the highest-ranked handshaked peer ahead of our
// chain head using the remote-queue-aware EWMA + p95-RTT scheduler, excluding
// the given peer. Returns nil when no suitable candidate exists.
func (h *TronHandler) BestSyncCandidate(exclude *p2p.Peer) *p2p.Peer {
	h.mu.RLock()
	defer h.mu.RUnlock()
	ourHead := h.chain.CurrentBlock().Number()
	cands := h.buildRankedSyncCandidatesLocked(ourHead, exclude, nil, time.Now())
	if len(cands) == 0 {
		return nil
	}
	return cands[0].ps.peer
}

// SyncCandidates returns handshaked peers ahead of our head, ranked by their
// remote-queue-aware EWMA + p95-RTT expected completion time ascending (while
// preserving full-batch coverage ahead of our head) and excluding peers whose
// IDs are present in exclude. It is used by SyncService to fan out
// java-tron-compatible 100-block fetch batches across fast peers.
func (h *TronHandler) SyncCandidates(exclude map[string]struct{}, limit int) []*p2p.Peer {
	h.mu.RLock()
	defer h.mu.RUnlock()
	ourHead := h.chain.CurrentBlock().Number()
	cands := h.buildRankedSyncCandidatesLocked(ourHead, nil, exclude, time.Now())
	if limit > 0 && len(cands) > limit {
		cands = cands[:limit]
	}
	peers := make([]*p2p.Peer, len(cands))
	for i, c := range cands {
		peers[i] = c.ps.peer
	}
	return peers
}

// FallbackSyncCandidates returns handshaked peers ordered for watchdog fallback
// polling when no peer advertises a strictly higher head than ours. Peers that
// can serve our next height and accept a fresh SYNC_BLOCK_CHAIN are ranked
// first, sorted by advertised head descending, recent block activity
// descending, and latency ascending so stale ancient peers are not polled ahead
// of near-tip peers.
func (h *TronHandler) FallbackSyncCandidates() []*p2p.Peer {
	if h == nil {
		return nil
	}
	var ourHead uint64
	if h.chain != nil {
		if cur := h.chain.CurrentBlock(); cur != nil {
			ourHead = cur.Number()
		}
	}
	now := time.Now()

	type candidate struct {
		peer     *p2p.Peer
		eligible bool
		headNum  uint64
		lastAct  time.Time
		latency  int64
	}
	h.mu.RLock()
	cands := make([]candidate, 0, len(h.peers))
	for _, ps := range h.peers {
		if ps == nil || ps.peer == nil || ps.connState != peerStateHandshaked {
			continue
		}
		if !ps.canServeSyncFrom(ourHead) {
			continue
		}
		cands = append(cands, candidate{
			peer:     ps.peer,
			eligible: ps.canSendFreshSyncChainLocked(ourHead, now),
			headNum:  ps.headNum,
			lastAct:  ps.effectiveBlockActivityAt(),
			latency:  ps.peer.AvgLatencyMs(),
		})
	}
	h.mu.RUnlock()

	sort.Slice(cands, func(i, j int) bool {
		if cands[i].eligible != cands[j].eligible {
			return cands[i].eligible
		}
		if cands[i].headNum != cands[j].headNum {
			return cands[i].headNum > cands[j].headNum
		}
		if !cands[i].lastAct.Equal(cands[j].lastAct) {
			return cands[i].lastAct.After(cands[j].lastAct)
		}
		return cands[i].latency < cands[j].latency
	})
	peers := make([]*p2p.Peer, len(cands))
	for i, c := range cands {
		peers[i] = c.peer
	}
	return peers
}

func (ps *peerState) canServeSyncFrom(num uint64) bool {
	if ps == nil || ps.peer == nil || ps.connState != peerStateHandshaked {
		return false
	}
	return ps.lowestBlockNum == 0 || num >= ps.lowestBlockNum
}

func (h *TronHandler) PeerHead(peer *p2p.Peer) uint64 {
	if peer == nil || h == nil {
		return 0
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	if ps := h.peers[peer.ID()]; ps != nil && ps.peer == peer {
		return ps.headNum
	}
	return 0
}

// PeerLowestBlockNum returns the peer's advertised LowestBlockNum from Hello,
// or 0 when the peer retains full block history from genesis.
func (h *TronHandler) PeerLowestBlockNum(peer *p2p.Peer) uint64 {
	if peer == nil || h == nil {
		return 0
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	if ps := h.peers[peer.ID()]; ps != nil && ps.peer == peer {
		return ps.lowestBlockNum
	}
	return 0
}

func (h *TronHandler) syncPeerCanServe(peer *p2p.Peer, from uint64) (bool, uint64, uint64) {
	if peer == nil {
		return false, 0, 0
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	ps := h.peers[peer.ID()]
	if ps == nil || ps.peer != peer {
		return false, 0, 0
	}
	return ps.canServeSyncFrom(from), ps.lowestBlockNum, ps.headNum
}

// OnPeerConnected is called when a new TCP connection is established.
func (h *TronHandler) OnPeerConnected(peer *p2p.Peer) {
	hello := h.buildHello()
	if hello == nil {
		log.Warn("Skipping hello: genesis or head block unavailable", "peer", peer.ID())
		peer.Close()
		return
	}
	now := time.Now()
	ps := &peerState{
		peer:            peer,
		rl:              p2p.NewRateLimiter(),
		connectedAt:     now,
		sentHello:       true,
		sentHelloHeadID: types.BlockID{Num: uint64(hello.HeadBlockId.Number), Hash: tcommon.BytesToHash(hello.HeadBlockId.Hash)},
	}
	ps.lastBlockRecvAt.Store(now.UnixNano())
	h.mu.Lock()
	if old := h.peers[peer.ID()]; old != nil && old.peer != peer && old.peerSawUsBehind {
		old.peerSawUsBehind = false
		h.pendingSyncAckCount.Add(-1)
	}
	h.peers[peer.ID()] = ps
	h.mu.Unlock()

	// Send hello
	if h.relay != nil {
		h.relay.FillHelloMessage(hello, peer)
	}
	data, err := proto.Marshal(hello)
	if err != nil {
		log.Error("Failed to marshal hello", "peer", peer.ID(), "err", err)
		peer.Close()
		return
	}
	if !peerTrySend(peer, p2p.MsgHello, data) {
		peer.Close()
	}
}

// OnPeerDisconnected is called when a peer connection is lost.
func (h *TronHandler) OnPeerDisconnected(peer *p2p.Peer) {
	var from *corepb.Endpoint
	var peerID string
	var hasReplacement bool
	var departed *peerState
	h.mu.Lock()
	if peer != nil {
		peerID = peer.ID()
		if ps := h.peers[peerID]; ps != nil {
			if ps.peer == peer {
				from = ps.advertisedFrom
				departed = ps
				if ps.peerSawUsBehind {
					ps.peerSawUsBehind = false
					h.pendingSyncAckCount.Add(-1)
				}
				delete(h.peers, peerID)
			} else {
				hasReplacement = true
			}
		}
	}
	h.mu.Unlock()
	if departed != nil {
		departed.closing.Store(true)
	}
	if peer != nil {
		if !hasReplacement {
			h.SyncScheduler().SetInFlightBatches(peerID, 0)
		}
		h.detachDisconnectedPeerAndUpdateAdvFetching(peer, !hasReplacement)
		if departed != nil {
			h.reassignTxFetches(departed)
		}
	}
	if h.relay != nil {
		h.relay.OnPeerDisconnected(peer)
	}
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

func (h *TronHandler) quarantineDishonestSyncPeer(peer *p2p.Peer, from *corepb.Endpoint) bool {
	if h == nil || h.server == nil || peer == nil {
		return false
	}
	return h.server.QuarantineDishonestSyncPeer(peer, from)
}

// OnMessage routes incoming messages by type.
func (h *TronHandler) OnMessage(peer *p2p.Peer, code byte, payload []byte) {
	h.mu.RLock()
	ps := h.peers[peer.ID()]
	if ps != nil && ps.peer != peer {
		ps = nil
	}
	var state peerConnState
	var closing bool
	if ps != nil {
		state = ps.connState
		closing = ps.closing.Load()
	}
	h.mu.RUnlock()
	if closing {
		return
	}

	switch code {
	case p2p.MsgHello:
		h.handleHello(peer, payload)
	case p2p.MsgDisconnect:
		if ps != nil && ps.rl != nil && !ps.rl.Allow(code) {
			h.reportPeerRateLimited(ps, code, time.Now())
			return
		}
		h.handleDisconnect(peer, payload)
	default:
		// Gate all non-Hello/non-Disconnect messages on completed application
		// handshake and immediately disconnect offending peers (#6993, #7127).
		if ps == nil || state != peerStateHandshaked {
			h.rejectBadProtocol(peer, code, fmt.Errorf("message 0x%02x before hello handshake", code))
			return
		}
		if h.handleProtocolMessage(peer, code, payload) {
			h.confirmApplicationPeer(peer)
		}
	}
}

func (h *TronHandler) recordRemoteSyncTip(peer *p2p.Peer, tip uint64) {
	if h == nil || peer == nil || tip == 0 {
		return
	}
	h.mu.Lock()
	if ps := h.peers[peer.ID()]; ps != nil && ps.peer == peer {
		ps.unansweredSyncChainTip = 0
		ps.unansweredUntil = time.Time{}
		if tip > ps.lastRemoteSyncTip {
			ps.lastRemoteSyncTip = tip
		}
	}
	h.mu.Unlock()
}

func (h *TronHandler) recordSyncChainSent(peer *p2p.Peer, now time.Time) {
	if h == nil || peer == nil {
		return
	}
	h.mu.Lock()
	if ps := h.peers[peer.ID()]; ps != nil && ps.peer == peer {
		ps.lastSyncChainSentAt = now
	}
	h.mu.Unlock()
}

func (ps *peerState) canSendFreshSyncChainLocked(localHead uint64, now time.Time) bool {
	if ps == nil {
		return true
	}
	if !ps.syncCooldownUntil.IsZero() && now.Before(ps.syncCooldownUntil) {
		return false
	}
	if ps.lastRemoteSyncTip != 0 && localHead < ps.lastRemoteSyncTip {
		return false
	}
	if ps.unansweredSyncChainTip != 0 && localHead < ps.unansweredSyncChainTip && now.Before(ps.unansweredUntil) {
		return false
	}
	if !ps.lastSyncChainSentAt.IsZero() && now.Sub(ps.lastSyncChainSentAt) < minSyncChainRequestInterval {
		return false
	}
	return true
}

func syncTimeoutCooldownDuration(timeouts int) time.Duration {
	switch {
	case timeouts <= 1:
		return syncTimeoutCooldown1
	case timeouts == 2:
		return syncTimeoutCooldown2
	default:
		return syncTimeoutCooldownMax
	}
}

// recordSyncTimeout tracks consecutive sync timeouts on a peer connection,
// sets an exponential cooldown (30s -> 2m -> 10m), and reports whether the
// connection should be disconnected with TIME_OUT (immediately if
// lastRemoteSyncTip > localHead prevents a legal fresh SYNC_BLOCK_CHAIN on the
// same connection, or on repeated consecutive timeouts).
func (h *TronHandler) recordSyncTimeout(peer *p2p.Peer, localHead uint64, now time.Time, unansweredChainFloor ...uint64) (shouldDisconnect bool, timeouts int, cooldown time.Duration) {
	if h == nil || peer == nil {
		return false, 0, 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	ps := h.peers[peer.ID()]
	if ps == nil || ps.peer != peer {
		return false, 0, 0
	}
	ps.syncTimeouts++
	timeouts = ps.syncTimeouts
	cooldown = syncTimeoutCooldownDuration(timeouts)
	ps.syncCooldownUntil = now.Add(cooldown)
	if len(unansweredChainFloor) > 0 && unansweredChainFloor[0] != 0 {
		ps.unansweredUntil = ps.syncCooldownUntil
		floor := unansweredChainFloor[0]
		if ps.helloHeadNum > 0 && floor > ps.helloHeadNum {
			floor = ps.helloHeadNum
		}
		if floor > ps.unansweredSyncChainTip {
			ps.unansweredSyncChainTip = floor
		}
	}
	h.SyncScheduler().RecordTimeout(peer.ID(), cooldown, now)
	mustRecycle := ps.lastRemoteSyncTip != 0 && localHead < ps.lastRemoteSyncTip
	shouldDisconnect = mustRecycle || timeouts >= syncTimeoutDisconnectThreshold
	return shouldDisconnect, timeouts, cooldown
}

func (h *TronHandler) resetSyncTimeout(peer *p2p.Peer) {
	if h == nil || peer == nil {
		return
	}
	h.mu.Lock()
	if ps := h.peers[peer.ID()]; ps != nil && ps.peer == peer {
		ps.syncTimeouts = 0
		ps.syncCooldownUntil = time.Time{}
	}
	h.mu.Unlock()
}

func (h *TronHandler) canSendFreshSyncChain(peer *p2p.Peer, localHead uint64) bool {
	if h == nil || peer == nil {
		return false
	}
	now := time.Now()
	h.mu.RLock()
	ps := h.peers[peer.ID()]
	if ps != nil && ps.peer != peer {
		h.mu.RUnlock()
		return false
	}
	ok := ps.canSendFreshSyncChainLocked(localHead, now)
	h.mu.RUnlock()
	return ok
}

func (h *TronHandler) peerHelloHead(peer *p2p.Peer) uint64 {
	if h == nil || peer == nil {
		return 0
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	if ps := h.peers[peer.ID()]; ps != nil && ps.peer == peer {
		return ps.helloHeadNum
	}
	return 0
}

func (h *TronHandler) peerDeliveredHead(peer *p2p.Peer) uint64 {
	if h == nil || peer == nil {
		return 0
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	if ps := h.peers[peer.ID()]; ps != nil && ps.peer == peer {
		return ps.deliveredHeadNum
	}
	return 0
}

func (h *TronHandler) peerMaxRecentAdvBlockNum(peer *p2p.Peer, requestedAt time.Time) uint64 {
	if h == nil || peer == nil {
		return 0
	}
	ps := h.lookupPeerState(peer)
	if ps == nil {
		return 0
	}
	return ps.maxRecentAdvBlockNum(requestedAt)
}

func (h *TronHandler) peerAdvertisedEndpoint(peer *p2p.Peer) *corepb.Endpoint {
	if h == nil || peer == nil {
		return nil
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	if ps := h.peers[peer.ID()]; ps != nil && ps.peer == peer {
		return ps.advertisedFrom
	}
	return nil
}

func (h *TronHandler) recordRemoteSyncFetched(peer *p2p.Peer, ids []types.BlockID) {
	if h == nil || peer == nil || len(ids) == 0 {
		return
	}
	hashes := make([]tcommon.Hash, len(ids))
	for i, bid := range ids {
		hashes[i] = bid.Hash
	}
	h.recordRemoteSyncFetchedHashes(peer, hashes)
}

func (h *TronHandler) recordRemoteSyncFetchedHashes(peer *p2p.Peer, hashes []tcommon.Hash) {
	if h == nil || peer == nil || len(hashes) == 0 {
		return
	}
	ps := h.lookupPeerState(peer)
	if ps == nil {
		return
	}
	ps.recordRemoteSyncFetched(hashes)
}

func (h *TronHandler) hasRemoteSyncFetched(peer *p2p.Peer, hash tcommon.Hash) bool {
	if h == nil || peer == nil {
		return false
	}
	ps := h.lookupPeerState(peer)
	if ps == nil {
		return false
	}
	return ps.hasRemoteSyncFetched(hash)
}

func (h *TronHandler) recordRecentSyncBlocks(peer *p2p.Peer, hashes []tcommon.Hash) {
	if h == nil || peer == nil || len(hashes) == 0 {
		return
	}
	ps := h.lookupPeerState(peer)
	if ps != nil {
		ps.recordRecentSyncBlocks(hashes, time.Now())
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
// Safe to call multiple times or concurrently with Stop().
func (h *TronHandler) StartStatusCheck() {
	if h == nil {
		return
	}
	h.lifecycleMu.Lock()
	defer h.lifecycleMu.Unlock()
	if h.stopped.Load() || h.statusCheckStarted {
		return
	}
	h.startTxWorkersLocked()
	interval := h.statusCheckInterval
	if interval <= 0 {
		interval = statusCheckIntervalDefault
	}
	h.statusCheckStarted = true
	h.wg.Add(2)
	go h.statusCheckLoop(interval)
	go h.hedgeLoop()
}

// StartTxWorkers starts the bounded asynchronous transaction validation pool.
// Safe to call directly in tests or multiple times.
func (h *TronHandler) StartTxWorkers() {
	if h == nil {
		return
	}
	h.lifecycleMu.Lock()
	defer h.lifecycleMu.Unlock()
	h.startTxWorkersLocked()
}

func (h *TronHandler) startTxWorkersLocked() {
	if h.stopped.Load() || h.txWorkersStarted {
		return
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
	h.txWorkersStarted = true
	h.wg.Add(workers)
	h.txWorkersActive.Store(true)
	for range workers {
		go h.txWorkerLoop()
	}
}

func (h *TronHandler) txWorkerLoop() {
	defer h.wg.Done()
	for {
		select {
		case <-h.quit:
			return
		case item := <-h.txWorkCh:
			if item.byteSize > 0 {
				h.txQueueBytes.Add(-int64(item.byteSize))
			}
			h.processIncomingTx(item.peer, item.tx)
		}
	}
}

func (h *TronHandler) enqueueIncomingTx(peer *p2p.Peer, tx *types.Transaction, byteSize int) {
	if h == nil || tx == nil {
		return
	}
	if !h.txWorkersActive.Load() || h.txWorkCh == nil {
		h.processIncomingTx(peer, tx)
		return
	}
	if byteSize <= 0 {
		byteSize = 256
	}
	sz := int64(byteSize)
	for {
		cur := h.txQueueBytes.Load()
		if cur+sz > maxTxQueueBytes {
			h.logTxQueueDrop("byte budget full", tx.Hash())
			return
		}
		if h.txQueueBytes.CompareAndSwap(cur, cur+sz) {
			break
		}
	}
	select {
	case h.txWorkCh <- txWorkItem{peer: peer, tx: tx, byteSize: byteSize}:
	default:
		h.txQueueBytes.Add(-sz)
		h.logTxQueueDrop("queue full", tx.Hash())
	}
}

func (h *TronHandler) logTxQueueDrop(reason string, hash tcommon.Hash) {
	if !log.DebugEnabled() {
		return
	}
	if h.txQueueDropLimiter != nil {
		emit, sup := h.txQueueDropLimiter.Allow(time.Now())
		if !emit {
			return
		}
		if sup > 0 {
			log.Debug("Drop incoming tx: validation queue saturated", "reason", reason, "sampleHash", hash, "suppressed", sup)
			return
		}
	}
	log.Debug("Drop incoming tx: validation queue saturated", "reason", reason, "hash", hash)
}

// isTxPoisoningError identifies stateless structural transaction errors matching
// java-tron TronNetDelegate.java:320-339 (`BAD_TRX`). Head-state-dependent
// signature/permission/weight failures (e.g. during an AccountPermissionUpdate
// 1-block lag between Java and Go SRs) must NOT disconnect or ban honest peers.
func isTxPoisoningError(err error) bool {
	return errors.Is(err, core.ErrNoContract) ||
		errors.Is(err, core.ErrContractSizeNotEqualToOne) ||
		errors.Is(err, core.ErrMissingOwnerAddress) ||
		errors.Is(err, core.ErrInvalidTxSignatureLength) ||
		errors.Is(err, core.ErrShieldedUnexpectedSignature)
}

// SetStatefulTxValidator wires full stateful transaction validation (bandwidth
// + actuator.Validate, e.g. TronBackend.ValidateTransaction) for P2P TxPool
// admission so zero-balance/invalid-contract gossip cannot exhaust TxPool.
func (h *TronHandler) SetStatefulTxValidator(fn func(*types.Transaction) error) {
	if h == nil {
		return
	}
	if fn == nil {
		h.statefulTxValidator.Store(nil)
		return
	}
	h.statefulTxValidator.Store(&fn)
}

func (h *TronHandler) claimPoisonedTxRetrySlot(txHash tcommon.Hash) bool {
	h.poisonedTxRetryMu.Lock()
	defer h.poisonedTxRetryMu.Unlock()
	if h.poisonedTxRetries == nil {
		h.poisonedTxRetries = make(map[tcommon.Hash]uint8)
	}
	count, exists := h.poisonedTxRetries[txHash]
	if count >= maxPoisonedTxRetries {
		return false
	}
	if !exists && len(h.poisonedTxRetries) >= poisonedTxRetryCacheMax {
		for k := range h.poisonedTxRetries {
			delete(h.poisonedTxRetries, k)
			break
		}
	}
	h.poisonedTxRetries[txHash] = count + 1
	return true
}

func (h *TronHandler) releasePoisonedTxRetrySlot(txHash tcommon.Hash) {
	h.poisonedTxRetryMu.Lock()
	defer h.poisonedTxRetryMu.Unlock()
	if count := h.poisonedTxRetries[txHash]; count <= 1 {
		delete(h.poisonedTxRetries, txHash)
	} else {
		h.poisonedTxRetries[txHash] = count - 1
	}
}

func (h *TronHandler) retryPoisonedTxFromAlternatePeer(badPeer *p2p.Peer, txHash tcommon.Hash) {
	if h == nil || h.pool == nil || h.pool.IsKnown(txHash) {
		return
	}
	now := time.Now()
	var candidate *p2p.Peer
	var candidatePS *peerState
	h.mu.RLock()
	for _, ps := range h.peers {
		if ps == nil || ps.peer == nil || ps.peer == badPeer || ps.closing.Load() || ps.connState != peerStateHandshaked || ps.needSyncFromUs {
			continue
		}
		if ps.hasAdvReceived(corepb.Inventory_TRX, txHash) {
			candidate = ps.peer
			candidatePS = ps
			break
		}
	}
	h.mu.RUnlock()
	if candidate == nil || candidatePS == nil {
		return
	}
	if !h.claimPoisonedTxRetrySlot(txHash) {
		return
	}
	if !h.reserveAdvFetchForPeerInstance(txHash, candidate, now) {
		h.releasePoisonedTxRetrySlot(txHash)
		return
	}
	reqSeq, inserted := candidatePS.recordAdvRequestForType(corepb.Inventory_TRX, txHash, now)
	if !inserted {
		h.clearAdvFetchingIfOwner(txHash, candidate)
		h.releasePoisonedTxRetrySlot(txHash)
		return
	}
	data, err := proto.Marshal(&corepb.Inventory{
		Type: corepb.Inventory_TRX,
		Ids:  [][]byte{txHash[:]},
	})
	if err != nil || !peerTrySend(candidate, p2p.MsgFetchInvData, data) {
		candidatePS.clearAdvRequestIfSeq(corepb.Inventory_TRX, txHash, reqSeq)
		h.clearAdvFetchingIfOwner(txHash, candidate)
		h.releasePoisonedTxRetrySlot(txHash)
	}
}

func (h *TronHandler) processIncomingTx(peer *p2p.Peer, tx *types.Transaction) {
	if h.chain == nil || h.pool == nil || tx == nil {
		return
	}
	// Skip already-pending or recently-mined transactions before paying for
	// signature recovery and head state lookup.
	txHash := tx.Hash()
	if h.pool.IsKnown(txHash) {
		return
	}
	// Drop peer-gossiped txs that fail signature/permission. Disconnect peers
	// that deliver structurally invalid or invalid-signature transactions to
	// block tx-cache poisoning (Zellic 3.21), while tolerating benign races
	// (already mined, expired, or TAPOS-shifted across head updates).
	if err := h.chain.ValidateTransaction(tx); err != nil {
		if peer != nil && isTxPoisoningError(err) {
			h.disconnectPeer(peer, corepb.ReasonCode_BAD_TX)
			h.retryPoisonedTxFromAlternatePeer(peer, txHash)
		}
		return
	}
	if fnPtr := h.statefulTxValidator.Load(); fnPtr != nil && *fnPtr != nil {
		if err := (*fnPtr)(tx); err != nil {
			return
		}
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
	return len(h.txWorkCh) >= threshold || h.txQueueBytes.Load() >= maxTxQueueBytes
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
	if h.testAfterPeriodicSnapshot != nil {
		h.testAfterPeriodicSnapshot()
	}

	isKnownHash := func(hash tcommon.Hash) bool {
		if h.chain != nil && h.chain.GetBlockByHash(hash) != nil {
			return true
		}
		if h.pool != nil && h.pool.IsKnown(hash) {
			return true
		}
		return false
	}

	if h.pool != nil {
		var headTimeMs int64
		if h.chain != nil {
			if cur := h.chain.CurrentBlock(); cur != nil {
				headTimeMs = cur.Timestamp()
			}
		}
		h.pool.PruneExpired(headTimeMs)
	}

	for _, item := range peers {
		if item.connState == peerStateInit {
			if !item.connectedAt.IsZero() && now.Sub(item.connectedAt) > handshakeTimeout {
				if !h.markPeerBadIfInit(item.peer) {
					continue
				}
				log.Debug("App hello timeout, disconnecting peer", "peer", item.peer.ID(), "since", gtronlog.Duration(now.Sub(item.connectedAt)))
				h.disconnectPeer(item.peer, corepb.ReasonCode_TIME_OUT)
			}
			continue
		}
		if item.connState == peerStateHandshaked && (h.syncService == nil || !h.syncService.IsSyncing()) {
			h.queueTxFetches(item.ps, nil)
		}
		if item.connState == peerStateHandshaked && item.ps.hasExpiredAdvRequestWithPrune(now, advTimeout, isKnownHash) {
			if !h.isCurrentHandshakedPeer(item.peer) {
				continue
			}
			log.Debug("Adv fetch request timeout, disconnecting peer", "peer", item.peer.ID())
			h.disconnectPeer(item.peer, corepb.ReasonCode_TIME_OUT)
		}
	}
	h.checkBlockStall(now)
	h.rotateSilentOutboundPeers(now)
	if h.pendingSyncAckCount.Load() > 0 && (h.syncService == nil || !h.syncService.IsSyncing()) {
		h.TriggerPendingSyncAcks()
	}
	h.maybeLogPeriodicStatus(now)
}

func (h *TronHandler) maybeLogPeriodicStatus(now time.Time) {
	if h == nil || h.statusHeartbeat == nil || !h.statusHeartbeat.Due(now) {
		return
	}
	var total, inbound, outbound int
	var bestHead uint64
	h.mu.RLock()
	for _, ps := range h.peers {
		if ps == nil || ps.peer == nil || ps.connState != peerStateHandshaked {
			continue
		}
		total++
		if ps.peer.Inbound() {
			inbound++
		} else {
			outbound++
		}
		if ps.headNum > bestHead {
			bestHead = ps.headNum
		}
	}
	h.mu.RUnlock()
	if total > 0 {
		fields := []any{"total", total, "inbound", inbound, "outbound", outbound}
		if bestHead > 0 {
			fields = append(fields, "bestHead", bestHead)
		}
		p2pStatusLog.Info("Peers status", fields...)
	}
	if h.pool != nil {
		pending, capacity, rejectedFull := h.pool.Stats()
		prevRejected := h.lastReportedRejectedFull.Swap(rejectedFull)
		var rejectedDelta uint64
		if rejectedFull >= prevRejected {
			rejectedDelta = rejectedFull - prevRejected
		}
		if pending > 0 || rejectedDelta > 0 {
			fields := []any{"pending", pending, "capacity", capacity}
			if rejectedDelta > 0 {
				fields = append(fields, "rejectedFull", rejectedDelta)
			}
			txpoolStatusLog.Info("Pool status", fields...)
		}
	}
}

func (h *TronHandler) resetLiveBlockImportWindow() {
	if h == nil {
		return
	}
	h.liveImportMu.Lock()
	h.liveImportBlocks = 0
	h.liveImportTxs = 0
	h.liveImportElapsed = 0
	h.liveImportStart = time.Time{}
	h.liveImportEnd = time.Time{}
	h.liveImportLastHash = tcommon.Hash{}
	h.liveImportMu.Unlock()
}

func (h *TronHandler) recordLiveBlockImported(block *types.Block, insertElapsed time.Duration, now time.Time) {
	if h == nil || block == nil {
		return
	}
	if insertElapsed < 0 {
		insertElapsed = 0
	}
	interval := h.liveImportInterval
	if interval <= 0 {
		interval = liveImportReportInterval
	}
	blockHash := block.Hash()
	blockStart := now.Add(-insertElapsed)
	h.liveImportMu.Lock()
	if blockHash != (tcommon.Hash{}) && blockHash == h.liveImportLastHash {
		h.liveImportMu.Unlock()
		return
	}
	h.liveImportLastHash = blockHash
	if h.liveImportBlocks == 0 {
		h.liveImportStart = blockStart
		h.liveImportEnd = now
	} else {
		if blockStart.Before(h.liveImportStart) {
			h.liveImportStart = blockStart
		}
		if now.After(h.liveImportEnd) {
			h.liveImportEnd = now
		}
	}
	h.liveImportBlocks++
	h.liveImportTxs += len(block.Transactions())
	h.liveImportElapsed += insertElapsed
	wallElapsed := h.liveImportEnd.Sub(h.liveImportStart)
	if wallElapsed < 0 {
		wallElapsed = 0
	}
	if wallElapsed < interval {
		h.liveImportMu.Unlock()
		if h.pendingSyncAckCount.Load() > 0 && (h.syncService == nil || !h.syncService.IsSyncing()) {
			h.TriggerPendingSyncAcks()
		}
		return
	}
	blocks := h.liveImportBlocks
	txs := h.liveImportTxs
	execElapsed := h.liveImportElapsed
	h.liveImportBlocks = 0
	h.liveImportTxs = 0
	h.liveImportElapsed = 0
	h.liveImportStart = time.Time{}
	h.liveImportEnd = time.Time{}
	h.liveImportMu.Unlock()

	fields := []any{
		"head", block.Number(),
		"hash", blockHash,
		"blocks", blocks,
		"txs", txs,
	}
	if ts := block.Timestamp(); ts > 0 {
		fields = append(fields, "age", gtronlog.Age(time.UnixMilli(ts)))
	}
	if peers := len(h.HandshakedPeers()); peers > 0 {
		fields = append(fields, "peers", peers, "peersTotal", peers)
	}
	fields = gtronlog.AppendMemStats(fields)
	fields = append(fields, "exec", gtronlog.Duration(execElapsed), "elapsed", gtronlog.Duration(wallElapsed))
	chainLog.Info("Imported blocks", fields...)
	if h.pendingSyncAckCount.Load() > 0 && (h.syncService == nil || !h.syncService.IsSyncing()) {
		h.TriggerPendingSyncAcks()
	}
}

func (h *TronHandler) rotateSilentOutboundPeers(now time.Time) {
	if h == nil || h.chain == nil || h.server == nil {
		return
	}
	curBlock := h.chain.CurrentBlock()
	if curBlock == nil {
		return
	}
	headNum := curBlock.Number()
	if headNum == 0 {
		return
	}
	if h.syncService != nil && (h.syncService.IsSyncing() || h.syncService.IsPaused() || h.syncService.StallRecoveryBlocked()) {
		return
	}

	minAge := h.silentOutboundMinAge
	if minAge <= 0 {
		minAge = silentOutboundMinAgeDefault
	}
	quietThreshold := h.silentOutboundQuietThreshold
	if quietThreshold <= 0 {
		quietThreshold = silentOutboundQuietDefault
	}
	rotateInterval := h.silentOutboundRotateInterval
	if rotateInterval <= 0 {
		rotateInterval = silentOutboundRotateIntervalDef
	}
	lagBlocks := h.silentOutboundLagBlocks
	if lagBlocks == 0 {
		lagBlocks = silentOutboundLagBlocksDefault
	}

	h.stallMu.Lock()
	if !h.lastSilentRotateAt.IsZero() && now.Sub(h.lastSilentRotateAt) < rotateInterval {
		h.stallMu.Unlock()
		return
	}
	h.stallMu.Unlock()

	type silentCandidate struct {
		ps         *peerState
		peerHead   uint64
		age        time.Duration
		lastActive time.Time
		from       *corepb.Endpoint
	}
	h.mu.RLock()
	outboundCount := 0
	var candidates []silentCandidate
	for _, ps := range h.peers {
		if ps == nil || ps.peer == nil || ps.connState != peerStateHandshaked || ps.peer.Inbound() {
			continue
		}
		outboundCount++
		if h.server.IsTrustedPeer(ps.peer) {
			continue
		}
		if ps.connectedAt.IsZero() {
			continue
		}
		age := now.Sub(ps.connectedAt)
		if age < minAge {
			continue
		}
		lastActive := ps.effectiveBlockActivityAt()
		if !lastActive.IsZero() && now.Sub(lastActive) < quietThreshold {
			continue
		}
		if headNum <= lagBlocks || ps.headNum >= headNum-lagBlocks {
			continue
		}
		// Give newly synced tip peers a chance to clear java-tron's
		// needSyncFromUs via SendPendingSyncAcks before rotating them.
		if ps.peerSawUsBehind && ps.syncAckAttempts < silentOutboundMinAckGrace {
			continue
		}
		candidates = append(candidates, silentCandidate{
			ps:         ps,
			peerHead:   ps.headNum,
			age:        age,
			lastActive: lastActive,
			from:       ps.advertisedFrom,
		})
	}
	h.mu.RUnlock()

	minActive := h.server.MinActiveConnections()
	if minActive < 1 {
		minActive = 1
	}
	if outboundCount <= minActive || len(candidates) == 0 {
		return
	}

	victim := candidates[0]
	for _, cand := range candidates[1:] {
		if cand.lastActive.Before(victim.lastActive) ||
			(cand.lastActive.Equal(victim.lastActive) && cand.peerHead < victim.peerHead) {
			victim = cand
		}
	}

	h.stallMu.Lock()
	if !h.lastSilentRotateAt.IsZero() && now.Sub(h.lastSilentRotateAt) < rotateInterval {
		h.stallMu.Unlock()
		return
	}
	h.lastSilentRotateAt = now
	h.stallMu.Unlock()

	log.Info("Rotating silent lagging outbound peer",
		"peer", victim.ps.peer.ID(),
		"head", headNum,
		"peerHead", victim.peerHead,
		"age", gtronlog.Duration(victim.age),
		"lastBlockAgo", gtronlog.Duration(now.Sub(victim.lastActive)),
		"outboundPeers", outboundCount)
	h.server.ForgetApplicationPeer(victim.ps.peer, victim.from)
	h.disconnectPeer(victim.ps.peer, corepb.ReasonCode_TIME_OUT)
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
	pausedOrBlocked := h.syncService != nil && (h.syncService.IsPaused() || h.syncService.StallRecoveryBlocked())
	syncing := h.syncService != nil && h.syncService.IsSyncing()

	h.stallMu.Lock()
	if pausedOrBlocked {
		h.wasPausedOrBlocked = true
		h.stallMu.Unlock()
		return
	}
	// Reset the stall timer only when leaving pause/backpressure or when the
	// canonical head actually advances. Zero-block sync probes (e.g. watchdog
	// fallback polls when all peers lag) must NOT reset lastHeadChangeAt,
	// otherwise 30s watchdog polls starve the 60s stall eviction threshold.
	if h.wasPausedOrBlocked || h.lastHeadChangeAt.IsZero() || headNum != h.lastHeadNum {
		h.wasPausedOrBlocked = false
		h.lastHeadNum = headNum
		h.lastHeadChangeAt = now
		h.stallMu.Unlock()
		return
	}
	if h.server == nil {
		h.stallMu.Unlock()
		return
	}
	stalledFor := now.Sub(h.lastHeadChangeAt)
	if stalledFor < stallThreshold {
		h.stallMu.Unlock()
		return
	}
	if !h.lastStallEvictAt.IsZero() && now.Sub(h.lastStallEvictAt) < evictInterval {
		h.stallMu.Unlock()
		return
	}
	h.stallMu.Unlock()

	type peerStallCandidate struct {
		ps       *peerState
		peerHead uint64
		from     *corepb.Endpoint
	}
	h.mu.RLock()
	var (
		totalHandshaked int
		advCount        int
		outboundCount   int
		bestPeerHead    uint64
		nonTrustOut     []peerStallCandidate
		nonTrustIn      []peerStallCandidate
	)
	for _, ps := range h.peers {
		if ps == nil || ps.peer == nil || ps.connState != peerStateHandshaked {
			continue
		}
		totalHandshaked++
		if !ps.needSyncFromUs {
			advCount++
		}
		if ps.headNum > bestPeerHead {
			bestPeerHead = ps.headNum
		}
		trusted := h.server.IsTrustedPeer(ps.peer)
		cand := peerStallCandidate{ps: ps, peerHead: ps.headNum, from: ps.advertisedFrom}
		if !ps.peer.Inbound() {
			outboundCount++
			if !trusted {
				nonTrustOut = append(nonTrustOut, cand)
			}
		} else if !trusted {
			nonTrustIn = append(nonTrustIn, cand)
		}
	}
	h.mu.RUnlock()

	if totalHandshaked == 0 {
		return
	}
	// While an active sync session has at least one connected peer ahead of our
	// head, give it 2x the normal stall threshold before rotating peers so heavy
	// blocks or routine fetch-timeout failovers never evict healthy sync peers.
	// If no connected peer is even ahead of local head (bestPeerHead <= headNum),
	// rotate lagging outbound peers immediately at stallThreshold.
	if syncing && bestPeerHead > headNum && stalledFor < 2*stallThreshold {
		return
	}

	minActive := h.server.MinActiveConnections()
	if minActive < 1 {
		minActive = 1
	}
	canEvictOut := outboundCount > minActive && len(nonTrustOut) > 0
	maxPeers := h.server.MaxPeers()
	canEvictIn := advCount > 0 && maxPeers > 0 && totalHandshaked > int(float64(maxPeers)*stallRetentionRatio) && len(nonTrustIn) > 0
	if !canEvictOut && !canEvictIn {
		return
	}

	h.stallMu.Lock()
	h.lastStallEvictAt = now
	h.stallMu.Unlock()

	if canEvictOut {
		// Prioritize evicting outbound peers at or behind our head over peers
		// advertising higher heights; within the same tier evict the peer with
		// the oldest block activity (tie-breaking by lower peerHead).
		victim := nonTrustOut[0]
		victimLagging := victim.peerHead <= headNum
		oldestSeen := victim.ps.effectiveBlockActivityAt()
		for _, cand := range nonTrustOut[1:] {
			candLagging := cand.peerHead <= headNum
			ls := cand.ps.effectiveBlockActivityAt()
			better := false
			if candLagging != victimLagging {
				better = candLagging
			} else if ls.Before(oldestSeen) {
				better = true
			} else if ls.Equal(oldestSeen) && cand.peerHead < victim.peerHead {
				better = true
			}
			if better {
				victim = cand
				victimLagging = candLagging
				oldestSeen = ls
			}
		}
		logFields := []any{
			"peer", victim.ps.peer.ID(),
			"head", headNum,
			"peerHead", victim.peerHead,
			"outboundPeers", outboundCount,
			"totalPeers", totalHandshaked,
			"lastBlockAgo", gtronlog.Duration(now.Sub(oldestSeen)),
			"stalledFor", gtronlog.Duration(stalledFor),
		}
		if syncing {
			logFields = append(logFields, "syncing", true, "bestPeerHead", bestPeerHead)
		}
		log.Info("Stalled, disconnecting outbound peer", logFields...)
		h.server.ForgetApplicationPeer(victim.ps.peer, victim.from)
		h.disconnectPeer(victim.ps.peer, corepb.ReasonCode_TIME_OUT)
	}

	if canEvictIn {
		threshold := int(float64(maxPeers) * stallRetentionRatio)
		sort.Slice(nonTrustIn, func(i, j int) bool {
			return nonTrustIn[i].ps.effectiveBlockActivityAt().Before(nonTrustIn[j].ps.effectiveBlockActivityAt())
		})
		evictCount := totalHandshaked - threshold
		if evictCount > len(nonTrustIn) {
			evictCount = len(nonTrustIn)
		}
		for _, cand := range nonTrustIn[:evictCount] {
			log.Info("Stalled, disconnecting inbound peer",
				"peer", cand.ps.peer.ID(),
				"head", headNum,
				"peerHead", cand.peerHead,
				"totalPeers", totalHandshaked,
				"lastBlockAgo", gtronlog.Duration(now.Sub(cand.ps.effectiveBlockActivityAt())),
				"stalledFor", gtronlog.Duration(stalledFor))
			h.disconnectPeer(cand.ps.peer, corepb.ReasonCode_TIME_OUT)
		}
	}
}

func (ps *peerState) hasAdvRequest(hash tcommon.Hash) bool {
	if ps == nil {
		return false
	}
	ps.advReqMu.Lock()
	_, ok := ps.advRequestedBlk[hash]
	if !ok {
		_, ok = ps.advRequested[hash]
	}
	ps.advReqMu.Unlock()
	return ok
}

func (ps *peerState) hasAnyAdvTrxRequest() bool {
	if ps == nil {
		return false
	}
	ps.advReqMu.Lock()
	has := len(ps.advRequested) > 0
	ps.advReqMu.Unlock()
	return has
}

func (ps *peerState) hasAdvRequestForType(invType corepb.Inventory_InventoryType, hash tcommon.Hash) bool {
	if ps == nil {
		return false
	}
	ps.advReqMu.Lock()
	var ok bool
	if invType == corepb.Inventory_BLOCK {
		_, ok = ps.advRequestedBlk[hash]
	} else {
		_, ok = ps.advRequested[hash]
	}
	ps.advReqMu.Unlock()
	return ok
}

func trimAdvReqOrderLocked(m map[tcommon.Hash]advReqEntry, order *[]advReqOrderEntry, head *int, meta *advReqMeta, maxSize int) {
	if len(m) == 0 {
		if cap(*order) > 2*maxSize {
			*order = nil
		} else {
			clear(*order)
			*order = (*order)[:0]
		}
		*head = 0
		if meta != nil {
			meta.reset()
		}
		return
	}
	ord := *order
	h := *head
	for h < len(ord) {
		e := ord[h]
		if live, ok := m[e.hash]; ok && live.seq == e.seq && !live.provisional {
			break
		}
		ord[h] = advReqOrderEntry{}
		h++
	}
	*head = h
	if h > 0 && h >= len(ord)/2 {
		n := copy(ord, ord[h:])
		clear(ord[n:])
		*order = ord[:n]
		*head = 0
		ord = *order
		if meta != nil {
			meta.orderCopies++
		}
	}
	if len(ord) > 2*maxSize {
		if meta != nil {
			meta.orderTraversals++
		}
		dst := ord[:0]
		for _, e := range ord[*head:] {
			if live, ok := m[e.hash]; ok && live.seq == e.seq && !live.provisional {
				dst = append(dst, e)
			}
		}
		clear(ord[len(dst):])
		if cap(dst) > 4*maxSize {
			shrunk := make([]advReqOrderEntry, len(dst), maxSize)
			copy(shrunk, dst)
			*order = shrunk
		} else {
			*order = dst
		}
		*head = 0
	}
}

func (ps *peerState) consumeAdvRequest(hash tcommon.Hash) (time.Time, bool) {
	if ps == nil {
		return time.Time{}, false
	}
	ps.advReqMu.Lock()
	entry, ok := ps.advRequestedBlk[hash]
	if ok {
		if entry.provisional {
			if entry.consumedWhileProv {
				ps.advReqMu.Unlock()
				return time.Time{}, false
			}
			entry.consumedWhileProv = true
			entry.completedWhileProv = true
			ps.advRequestedBlk[hash] = entry
		} else {
			delete(ps.advRequestedBlk, hash)
			trimAdvReqOrderLocked(ps.advRequestedBlk, &ps.advReqBlkOrder, &ps.advReqBlkHead, &ps.advReqBlkMeta, advRequestedBlockMaxSize)
		}
		ps.advReqMu.Unlock()
		return entry.sentAt, true
	}
	entry, ok = ps.advRequested[hash]
	if ok {
		delete(ps.advRequested, hash)
		trimAdvReqOrderLocked(ps.advRequested, &ps.advReqOrder, &ps.advReqHead, &ps.advReqMeta, advRequestedMaxSize)
	}
	ps.advReqMu.Unlock()
	return entry.sentAt, ok
}

func (ps *peerState) consumeAdvBlockRequest(hash tcommon.Hash) (time.Time, bool) {
	if ps == nil {
		return time.Time{}, false
	}
	ps.advReqMu.Lock()
	entry, ok := ps.advRequestedBlk[hash]
	if ok {
		if entry.provisional {
			if entry.consumedWhileProv {
				ps.advReqMu.Unlock()
				return time.Time{}, false
			}
			entry.consumedWhileProv = true
			entry.completedWhileProv = true
			ps.advRequestedBlk[hash] = entry
		} else {
			delete(ps.advRequestedBlk, hash)
			trimAdvReqOrderLocked(ps.advRequestedBlk, &ps.advReqBlkOrder, &ps.advReqBlkHead, &ps.advReqBlkMeta, advRequestedBlockMaxSize)
		}
	}
	ps.advReqMu.Unlock()
	return entry.sentAt, ok
}

func (h *TronHandler) survivingInFlightPeerLocked(fb *inFlightNextBlock, hash tcommon.Hash, exclude *p2p.Peer) *p2p.Peer {
	if fb != nil {
		for p := range fb.acceptedPeers {
			if p != nil && p != exclude {
				return p
			}
		}
		for p := range fb.provisionalPeers {
			if p != nil && p != exclude {
				return p
			}
		}
		if fb.peer != nil && fb.peer != exclude {
			return fb.peer
		}
	}
	for _, p := range h.hedgedOriginPeers[hash] {
		if p != nil && p != exclude {
			return p
		}
	}
	return nil
}

func (h *TronHandler) isLiveInFlightPeerLocked(fb *inFlightNextBlock, hash tcommon.Hash, target *p2p.Peer) bool {
	if target == nil {
		return false
	}
	if fb != nil {
		if _, ok := fb.acceptedPeers[target]; ok {
			return true
		}
		if _, ok := fb.provisionalPeers[target]; ok {
			return true
		}
		if fb.peer == target {
			return true
		}
	}
	for _, p := range h.hedgedOriginPeers[hash] {
		if p == target {
			return true
		}
	}
	return false
}

// trackDetachedInFlightLocked keeps a detached tracker visible to peer
// disconnect cleanup while any provisional send on it has not yet settled.
// Caller must hold h.fetchBlockMu.
func (h *TronHandler) trackDetachedInFlightLocked(fb *inFlightNextBlock) {
	if fb == nil || len(fb.provisionalPeers) == 0 {
		return
	}
	if h.detachedInFlight == nil {
		h.detachedInFlight = make(map[*inFlightNextBlock]struct{})
	}
	h.detachedInFlight[fb] = struct{}{}
}

// pruneDetachedInFlightLocked removes a detached tracker once all of its
// provisional sends have settled. Caller must hold h.fetchBlockMu.
func (h *TronHandler) pruneDetachedInFlightLocked(fb *inFlightNextBlock) {
	if fb == nil || len(h.detachedInFlight) == 0 {
		return
	}
	if len(fb.provisionalPeers) == 0 {
		delete(h.detachedInFlight, fb)
	}
}

// detachDisconnectedPeerAndUpdateAdvFetching detaches peer from active hedged
// fetch tracking and atomically transfers or clears its advFetching entries
// under h.fetchBlockMu -> h.advFetchingMu (leaf) so concurrent rollbacks,
// hedges, or mid-InsertBlock completions cannot race ownership updates.
func (h *TronHandler) detachDisconnectedPeerAndUpdateAdvFetching(peer *p2p.Peer, allowPeerIDFallback bool) {
	if h == nil || peer == nil {
		return
	}
	var transfers map[tcommon.Hash]*p2p.Peer
	var inserting map[tcommon.Hash]struct{}
	recordTransfer := func(hash tcommon.Hash, alt *p2p.Peer) {
		if alt == nil || alt == peer {
			return
		}
		if transfers == nil {
			transfers = make(map[tcommon.Hash]*p2p.Peer)
		}
		if _, exists := transfers[hash]; !exists {
			transfers[hash] = alt
		}
	}
	trigger := false
	h.fetchBlockMu.Lock()
	if len(h.insertingAdvBlocks) > 0 {
		inserting = make(map[tcommon.Hash]struct{}, len(h.insertingAdvBlocks))
		for hash := range h.insertingAdvBlocks {
			inserting[hash] = struct{}{}
		}
	}
	if fb := h.inFlightBlock; fb != nil {
		_, wasProv := fb.provisionalPeers[peer]
		_, wasAcc := fb.acceptedPeers[peer]
		if fb.peer == peer || wasProv || wasAcc {
			delete(fb.provisionalPeers, peer)
			delete(fb.acceptedPeers, peer)
			delete(fb.pendingSeqPeers, peer)
			if wasProv {
				// Provisional send had not settled yet; release its attempt slot
				// idempotently so peerTrySend completion cannot double-decrement
				// or re-admit a disconnected peer.
				if fb.attempts > 0 {
					fb.attempts--
				}
				if fb.attempts < maxHedgedBlockAttempts {
					fb.exhausted = false
				}
				delete(fb.triedPeers, peer.ID())
			}
			if fb.peer == peer || (fb.peer == nil && wasAcc) {
				fb.peer = nil
				// Force immediate hedged retry on the next peer instead of waiting out
				// fetchBlockTimeout after the primary peer disconnects (#7106).
				fb.lastAttempt = time.Time{}
				trigger = true
			}
			if alt := h.survivingInFlightPeerLocked(fb, fb.hash, peer); alt != nil {
				recordTransfer(fb.hash, alt)
			} else if wasProv && (fb.attempts <= 0 || len(fb.triedPeers) == 0) {
				h.inFlightBlock = nil
				delete(h.hedgedOriginPeers, fb.hash)
				delete(h.hedgedOriginSeqs, fb.hash)
				trigger = false
			}
		}
	}
	for fb := range h.detachedInFlight {
		_, wasProv := fb.provisionalPeers[peer]
		_, wasAcc := fb.acceptedPeers[peer]
		if fb.peer == peer || wasProv || wasAcc {
			delete(fb.provisionalPeers, peer)
			delete(fb.acceptedPeers, peer)
			delete(fb.pendingSeqPeers, peer)
			if fb.peer == peer {
				fb.peer = nil
			}
			if alt := h.survivingInFlightPeerLocked(fb, fb.hash, peer); alt != nil {
				recordTransfer(fb.hash, alt)
			}
		}
		h.pruneDetachedInFlightLocked(fb)
	}
	for hash, peers := range h.hedgedOriginPeers {
		found := false
		filtered := peers[:0]
		for _, p := range peers {
			if p == peer {
				found = true
				continue
			}
			filtered = append(filtered, p)
		}
		if !found {
			continue
		}
		if len(filtered) == 0 {
			delete(h.hedgedOriginPeers, hash)
			delete(h.hedgedOriginSeqs, hash)
		} else {
			h.hedgedOriginPeers[hash] = filtered
			h.removeHedgedOriginPeerSeqLocked(hash, peer)
			recordTransfer(hash, filtered[0])
		}
	}
	for hash := range h.hedgedOriginSeqs {
		h.removeHedgedOriginPeerSeqLocked(hash, peer)
	}
	h.clearOrTransferAdvFetchingForPeerInstance(peer, allowPeerIDFallback, transfers, inserting)
	h.fetchBlockMu.Unlock()
	if trigger {
		select {
		case h.hedgeSignal <- struct{}{}:
		default:
		}
	}
}

func (h *TronHandler) failoverNextBlockFetchForPeer(peer *p2p.Peer) {
	h.detachDisconnectedPeerAndUpdateAdvFetching(peer, false)
}

func (h *TronHandler) trackNextBlockFetch(hash tcommon.Hash, blockNum uint64, peer *p2p.Peer, now time.Time) *inFlightNextBlock {
	if h == nil || peer == nil {
		return nil
	}
	h.fetchBlockMu.Lock()
	if h.inFlightBlock != nil {
		if !(h.inFlightBlock.hash == hash && h.survivingInFlightPeerLocked(h.inFlightBlock, hash, nil) == nil) {
			h.fetchBlockMu.Unlock()
			return nil
		}
	}
	fb := &inFlightNextBlock{
		hash:             hash,
		num:              blockNum,
		peer:             peer,
		startedAt:        now,
		lastAttempt:      now,
		attempts:         1,
		triedPeers:       map[string]struct{}{peer.ID(): {}},
		provisionalPeers: map[*p2p.Peer]struct{}{peer: {}},
		acceptedPeers:    make(map[*p2p.Peer]struct{}),
	}
	h.inFlightBlock = fb
	h.fetchBlockMu.Unlock()
	select {
	case h.hedgeSignal <- struct{}{}:
	default:
	}
	return fb
}

func (h *TronHandler) hasActiveInFlightNextBlock(blockNum uint64, now time.Time) bool {
	if h == nil || blockNum == 0 {
		return false
	}
	h.fetchBlockMu.Lock()
	fb := h.inFlightBlock
	active := fb != nil && fb.num == blockNum && now.Sub(fb.startedAt) < inFlightNextBlockSyncGrace
	h.fetchBlockMu.Unlock()
	return active
}

func (h *TronHandler) addHedgedOriginPeerLocked(hash tcommon.Hash, peer *p2p.Peer) bool {
	if peer == nil {
		return false
	}
	if h.hedgedOriginPeers == nil {
		h.hedgedOriginPeers = make(map[tcommon.Hash][]*p2p.Peer)
	}
	if _, exists := h.hedgedOriginPeers[hash]; !exists && len(h.hedgedOriginPeers) >= 64 {
		for k := range h.hedgedOriginPeers {
			delete(h.hedgedOriginPeers, k)
			delete(h.hedgedOriginSeqs, k)
			break
		}
	}
	before := len(h.hedgedOriginPeers[hash])
	h.hedgedOriginPeers[hash] = appendUniquePeer(h.hedgedOriginPeers[hash], peer)
	return len(h.hedgedOriginPeers[hash]) > before
}

func (h *TronHandler) recordHedgedOriginSeqLocked(hash tcommon.Hash, peer *p2p.Peer, seq uint64) {
	if peer == nil || seq == 0 || len(h.hedgedOriginPeers[hash]) == 0 {
		return
	}
	if h.hedgedOriginSeqs == nil {
		h.hedgedOriginSeqs = make(map[tcommon.Hash]map[*p2p.Peer][]uint64)
	}
	seqMap := h.hedgedOriginSeqs[hash]
	if seqMap == nil {
		seqMap = make(map[*p2p.Peer][]uint64, 2)
		h.hedgedOriginSeqs[hash] = seqMap
	}
	for _, existing := range seqMap[peer] {
		if existing == seq {
			return
		}
	}
	seqMap[peer] = append(seqMap[peer], seq)
}

func (h *TronHandler) removeHedgedOriginPeerSeqLocked(hash tcommon.Hash, peer *p2p.Peer) {
	if seqMap := h.hedgedOriginSeqs[hash]; seqMap != nil {
		delete(seqMap, peer)
		if len(seqMap) == 0 {
			delete(h.hedgedOriginSeqs, hash)
		}
	}
}

func (h *TronHandler) stopInFlightNextBlock(hash tcommon.Hash) {
	if h == nil {
		return
	}
	h.fetchBlockMu.Lock()
	if h.inFlightBlock != nil && h.inFlightBlock.hash == hash {
		fb := h.inFlightBlock
		fb.completed = true
		// Preserve the primary peer and exact per-peer reqSeqs in hedgedOriginPeers /
		// hedgedOriginSeqs until completeNextBlockFetch finishes after InsertBlock so
		// detached trackers never fall back to unguarded clearAdvRequest.
		h.addHedgedOriginPeerLocked(hash, fb.peer)
		for p, seq := range fb.peerReqSeqs {
			h.addHedgedOriginPeerLocked(hash, p)
			h.recordHedgedOriginSeqLocked(hash, p, seq)
		}
		h.inFlightBlock = nil
		h.trackDetachedInFlightLocked(fb)
	}
	for fb := range h.detachedInFlight {
		if fb.hash == hash {
			fb.completed = true
			for p, seq := range fb.peerReqSeqs {
				h.addHedgedOriginPeerLocked(hash, p)
				h.recordHedgedOriginSeqLocked(hash, p, seq)
			}
		}
	}
	h.fetchBlockMu.Unlock()
}

func (h *TronHandler) tryBeginInsertingAdvBlock(hash tcommon.Hash) bool {
	if h == nil {
		return true
	}
	h.fetchBlockMu.Lock()
	defer h.fetchBlockMu.Unlock()
	if h.insertingAdvBlocks == nil {
		h.insertingAdvBlocks = make(map[tcommon.Hash]struct{})
	}
	if _, active := h.insertingAdvBlocks[hash]; active {
		return false
	}
	h.insertingAdvBlocks[hash] = struct{}{}
	return true
}

func (h *TronHandler) endInsertingAdvBlock(hash tcommon.Hash) {
	if h == nil {
		return
	}
	h.fetchBlockMu.Lock()
	delete(h.insertingAdvBlocks, hash)
	h.fetchBlockMu.Unlock()
}

func (h *TronHandler) peekHedgedBlockEntitlement(peer *p2p.Peer, hash tcommon.Hash, now time.Time) bool {
	if h == nil || peer == nil {
		return false
	}
	h.fetchBlockMu.Lock()
	defer h.fetchBlockMu.Unlock()
	if h.inFlightBlock != nil && h.inFlightBlock.hash == hash && h.inFlightBlock.peer == peer {
		return true
	}
	for _, p := range h.hedgedOriginPeers[hash] {
		if p == peer {
			return true
		}
	}
	if entry, ok := h.recentHedgedBlocks[hash]; ok {
		if now.Before(entry.expiresAt) {
			_, entitled := entry.peers[peer]
			return entitled
		}
		delete(h.recentHedgedBlocks, hash)
	}
	return false
}

func (h *TronHandler) hasHedgedBlockEntitlement(peer *p2p.Peer, hash tcommon.Hash, now time.Time) bool {
	if h == nil || peer == nil {
		return false
	}
	h.fetchBlockMu.Lock()
	defer h.fetchBlockMu.Unlock()
	if h.inFlightBlock != nil && h.inFlightBlock.hash == hash && h.inFlightBlock.peer == peer {
		return true
	}
	for _, p := range h.hedgedOriginPeers[hash] {
		if p == peer {
			return true
		}
	}
	if entry, ok := h.recentHedgedBlocks[hash]; ok {
		if now.Before(entry.expiresAt) {
			if _, entitled := entry.peers[peer]; entitled {
				delete(entry.peers, peer)
				if len(entry.peers) == 0 {
					delete(h.recentHedgedBlocks, hash)
				}
				return true
			}
		} else {
			delete(h.recentHedgedBlocks, hash)
		}
	}
	return false
}

func (h *TronHandler) completeNextBlockFetch(hash tcommon.Hash) {
	h.completeNextBlockFetchWithAcquired(hash, true)
}

func (h *TronHandler) discardNextBlockFetch(hash tcommon.Hash) {
	h.completeNextBlockFetchWithAcquired(hash, false)
}

func (h *TronHandler) completeNextBlockFetchWithAcquired(hash tcommon.Hash, acquired bool) {
	if h == nil {
		return
	}
	peerSet := make(map[*p2p.Peer]struct{})
	peerSeqs := make(map[*p2p.Peer][]uint64)
	pendingSeqSet := make(map[*p2p.Peer]struct{})
	addPeer := func(p *p2p.Peer) {
		if p != nil {
			peerSet[p] = struct{}{}
		}
	}
	collectTracker := func(fb *inFlightNextBlock) {
		addPeer(fb.peer)
		for p := range fb.acceptedPeers {
			addPeer(p)
		}
		for p := range fb.provisionalPeers {
			addPeer(p)
		}
		for p := range fb.pendingSeqPeers {
			pendingSeqSet[p] = struct{}{}
		}
		for p, seq := range fb.peerReqSeqs {
			addPeer(p)
			if seq != 0 {
				peerSeqs[p] = append(peerSeqs[p], seq)
			}
		}
	}
	now := time.Now()
	h.fetchBlockMu.Lock()
	if h.inFlightBlock != nil && h.inFlightBlock.hash == hash {
		fb := h.inFlightBlock
		fb.completed = true
		if acquired {
			fb.acquired = true
		}
		collectTracker(fb)
		h.inFlightBlock = nil
		h.trackDetachedInFlightLocked(fb)
	}
	for fb := range h.detachedInFlight {
		if fb.hash == hash {
			fb.completed = true
			if acquired {
				fb.acquired = true
			}
			collectTracker(fb)
		}
	}
	if peers, ok := h.hedgedOriginPeers[hash]; ok {
		for _, p := range peers {
			addPeer(p)
		}
		delete(h.hedgedOriginPeers, hash)
	}
	if seqMap, ok := h.hedgedOriginSeqs[hash]; ok {
		for p, seqs := range seqMap {
			addPeer(p)
			peerSeqs[p] = append(peerSeqs[p], seqs...)
		}
		delete(h.hedgedOriginSeqs, hash)
	}
	if len(peerSet) > 0 {
		if h.recentHedgedBlocks == nil {
			h.recentHedgedBlocks = make(map[tcommon.Hash]recentHedgedEntry)
		}
		if len(h.recentHedgedBlocks) >= recentHedgedBlocksMax {
			for k, e := range h.recentHedgedBlocks {
				if !now.Before(e.expiresAt) {
					delete(h.recentHedgedBlocks, k)
				}
			}
			if len(h.recentHedgedBlocks) >= recentHedgedBlocksMax {
				for k := range h.recentHedgedBlocks {
					delete(h.recentHedgedBlocks, k)
					break
				}
			}
		}
		entitledPeers := make(map[*p2p.Peer]struct{}, len(peerSet))
		for p := range peerSet {
			entitledPeers[p] = struct{}{}
		}
		h.recentHedgedBlocks[hash] = recentHedgedEntry{
			peers:     entitledPeers,
			expiresAt: now.Add(advReceiveTimeout),
		}
	}
	h.fetchBlockMu.Unlock()
	if hook := h.testAfterCompleteCollectBeforeClear.Load(); hook != nil && *hook != nil {
		(*hook)(hash)
	}
	for p := range peerSet {
		if seqs := peerSeqs[p]; len(seqs) > 0 {
			h.clearPeerAdvRequestForSeqs(p, hash, seqs)
		} else if _, unbound := pendingSeqSet[p]; !unbound {
			// Skip unguarded clearAdvRequest for peers still in pendingSeqSet:
			// handleInventory will perform exact seq-matched cleanup once it
			// binds reqSeq and observes fb.completed, preventing stale
			// completion from touching a later request N+1.
			h.clearPeerAdvRequest(p, hash)
		}
	}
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

func appendUniquePeer(peers []*p2p.Peer, peer *p2p.Peer) []*p2p.Peer {
	if peer == nil {
		return peers
	}
	for _, existing := range peers {
		if existing == peer {
			return peers
		}
	}
	return append(peers, peer)
}

func (h *TronHandler) pbftNowTime() time.Time {
	if h != nil && h.testPbftNow != nil {
		return h.testPbftNow()
	}
	return time.Now()
}

func (h *TronHandler) checkHedgedBlockFetch(now time.Time) bool {
	if h == nil {
		return false
	}
	if h.syncService != nil && (h.syncService.IsSyncing() || h.syncService.IsPaused()) {
		h.fetchBlockMu.Lock()
		if h.inFlightBlock != nil {
			fb := h.inFlightBlock
			fb.cancelled = true
			h.inFlightBlock = nil
			h.trackDetachedInFlightLocked(fb)
		}
		h.fetchBlockMu.Unlock()
		return false
	}
	timeout := h.fetchBlockTimeout
	if timeout <= 0 {
		timeout = fetchBlockTimeoutDefault
	}
	h.fetchBlockMu.Lock()
	fb := h.inFlightBlock
	if fb == nil || fb.completed || fb.cancelled || fb.exhausted {
		h.fetchBlockMu.Unlock()
		return false
	}
	hash := fb.hash
	wait := timeout * time.Duration(fb.attempts)
	if now.Sub(fb.lastAttempt) < wait {
		h.fetchBlockMu.Unlock()
		return true
	}
	if fb.attempts >= maxHedgedBlockAttempts || now.Sub(fb.startedAt) >= maxHedgedBlockWindow {
		if now.Sub(fb.startedAt) >= maxHedgedBlockWindow || len(fb.provisionalPeers) == 0 {
			fb.exhausted = true
			h.inFlightBlock = nil
			h.trackDetachedInFlightLocked(fb)
			h.fetchBlockMu.Unlock()
			return false
		}
		// Provisional send(s) are still settling at max attempts: keep watching
		// without dispatching a 4th attempt so any failed provisional send re-opens a slot.
		h.fetchBlockMu.Unlock()
		return true
	}
	tried := make(map[string]struct{}, len(fb.triedPeers))
	for id := range fb.triedPeers {
		tried[id] = struct{}{}
	}
	h.fetchBlockMu.Unlock()

	if h.chain != nil && (h.chain.GetBlockByHash(hash) != nil || h.chain.HasBlockInKhaosDB(hash)) {
		h.completeNextBlockFetch(hash)
		return false
	}

	h.mu.RLock()
	var bestPeer *p2p.Peer
	var bestPS *peerState
	var bestLat int64
	for _, ps := range h.peers {
		if ps == nil || ps.peer == nil || ps.connState != peerStateHandshaked {
			continue
		}
		if ps.needSyncFromUs {
			continue
		}
		if _, alreadyTried := tried[ps.peer.ID()]; alreadyTried {
			continue
		}
		if ps.hasAdvRequest(hash) {
			continue
		}
		if !ps.hasFreshAdvBlockOffer(hash, now, advReceiveTimeout) {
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

	if bestPeer == nil {
		// Keep watching briefly in case an alternate peer announces this block shortly.
		return true
	}
	// Atomically consume the unconsumed adv offer and register the per-peer
	// request under ps.advReqMu -> ps.advBlockMu BEFORE marshalling or mutating
	// tracker state so duplicates, at-capacity peers, and concurrent INVs are
	// serialized upfront (java-tron AdvService.java:357-370).
	offeredAt, offerGen, reqSeq, ok := bestPS.claimAdvBlockOfferAndRecordRequest(hash, now)
	if !ok {
		return true
	}

	fetch := &corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hash[:]}}
	data, err := proto.Marshal(fetch)
	if err != nil {
		bestPS.settleAdvRequestFailed(hash, offeredAt, offerGen, reqSeq, true, now)
		return true
	}

	if hook := h.testBeforeHedgeTrackRevalidate.Load(); hook != nil && *hook != nil {
		(*hook)(hash)
	}

	keepWatching := false
	var savedInFlight *inFlightNextBlock
	var prevLastAttempt time.Time
	h.fetchBlockMu.Lock()
	if _, inserting := h.insertingAdvBlocks[hash]; inserting || h.inFlightBlock != fb || h.inFlightBlock == nil || h.inFlightBlock.hash != hash || h.inFlightBlock.completed || h.inFlightBlock.cancelled || h.inFlightBlock.exhausted {
		bestAlreadyClaimed := false
		if h.inFlightBlock != nil && h.inFlightBlock.hash == hash {
			if h.inFlightBlock.completed || h.inFlightBlock.peer == bestPeer {
				bestAlreadyClaimed = true
			} else if _, tried := h.inFlightBlock.triedPeers[bestPeer.ID()]; tried {
				bestAlreadyClaimed = true
			}
		}
		// Restore unused offer on pre-dispatch abort whenever we neither acquired
		// nor are inserting the block and no replacement tracker claimed bestPeer
		// (distinguishing future-block discard from actual block acquisition).
		restore := !inserting && !fb.acquired && !bestAlreadyClaimed
		h.fetchBlockMu.Unlock()
		bestPS.clearAdvRequestIfSeq(corepb.Inventory_BLOCK, hash, reqSeq)
		if hook := h.testAfterHedgeClearBeforeOfferRestore.Load(); hook != nil && *hook != nil {
			(*hook)(hash)
		}
		if restore && !(h.chain != nil && (h.chain.GetBlockByHash(hash) != nil || h.chain.HasBlockInKhaosDB(hash))) {
			bestPS.restoreAdvBlockOfferForSeq(hash, offeredAt, offerGen, reqSeq, now)
		} else {
			bestPS.clearDeferredAdvBlockOfferForSeq(hash, reqSeq)
		}
		return false
	}
	if h.inFlightBlock.attempts >= maxHedgedBlockAttempts {
		keep := len(h.inFlightBlock.provisionalPeers) > 0
		h.fetchBlockMu.Unlock()
		bestPS.settleAdvRequestFailed(hash, offeredAt, offerGen, reqSeq, keep, now)
		return keep
	}
	if h.hedgedOriginPeers == nil {
		h.hedgedOriginPeers = make(map[tcommon.Hash][]*p2p.Peer)
	}
	if len(h.hedgedOriginPeers) >= 64 {
		for k := range h.hedgedOriginPeers {
			delete(h.hedgedOriginPeers, k)
			delete(h.hedgedOriginSeqs, k)
			break
		}
	}
	savedInFlight = h.inFlightBlock
	prevLastAttempt = savedInFlight.lastAttempt
	addedOrigin := false
	if savedInFlight.attempts == 1 && savedInFlight.peer != nil {
		before := len(h.hedgedOriginPeers[hash])
		h.hedgedOriginPeers[hash] = appendUniquePeer(h.hedgedOriginPeers[hash], savedInFlight.peer)
		addedOrigin = len(h.hedgedOriginPeers[hash]) > before
		if originSeq := savedInFlight.peerReqSeqs[savedInFlight.peer]; originSeq != 0 {
			h.recordHedgedOriginSeqLocked(hash, savedInFlight.peer, originSeq)
		}
	}
	h.hedgedOriginPeers[hash] = appendUniquePeer(h.hedgedOriginPeers[hash], bestPeer)
	h.recordHedgedOriginSeqLocked(hash, bestPeer, reqSeq)
	if savedInFlight.provisionalPeers == nil {
		savedInFlight.provisionalPeers = make(map[*p2p.Peer]struct{})
	}
	if savedInFlight.acceptedPeers == nil {
		savedInFlight.acceptedPeers = make(map[*p2p.Peer]struct{})
	}
	if savedInFlight.peerReqSeqs == nil {
		savedInFlight.peerReqSeqs = make(map[*p2p.Peer]uint64)
	}
	savedInFlight.provisionalPeers[bestPeer] = struct{}{}
	savedInFlight.peerReqSeqs[bestPeer] = reqSeq
	savedInFlight.triedPeers[bestPeer.ID()] = struct{}{}
	savedInFlight.attempts++
	savedInFlight.lastAttempt = now
	// Lock order: h.fetchBlockMu -> h.advFetchingMu (leaf).
	h.ensureAdvFetchingForPeerLocked(savedInFlight, hash, bestPeer, now)
	h.fetchBlockMu.Unlock()

	if hook := h.testBeforeHedgeSend.Load(); hook != nil && *hook != nil {
		(*hook)(hash)
	}
	sent, dispatchToken := bestPS.trySendAdvFetchOrdered(bestPeer, data)
	if !sent {
		alreadyHave := h.chain != nil && (h.chain.GetBlockByHash(hash) != nil || h.chain.HasBlockInKhaosDB(hash))
		h.fetchBlockMu.Lock()
		_, inserting := h.insertingAdvBlocks[hash]
		stillOwned := h.inFlightBlock == savedInFlight && !savedInFlight.completed && !savedInFlight.cancelled && !inserting && !alreadyHave
		keepAfterRollback := false
		clearedTracker := false
		var survivingPeer *p2p.Peer
		_, wasProv := savedInFlight.provisionalPeers[bestPeer]
		delete(savedInFlight.provisionalPeers, bestPeer)
		delete(savedInFlight.acceptedPeers, bestPeer)
		delete(savedInFlight.peerReqSeqs, bestPeer)
		h.pruneDetachedInFlightLocked(savedInFlight)
		if peers := h.hedgedOriginPeers[hash]; len(peers) > 0 {
			filtered := peers[:0]
			for _, p := range peers {
				if p != bestPeer {
					filtered = append(filtered, p)
				}
			}
			if len(filtered) == 0 {
				delete(h.hedgedOriginPeers, hash)
				delete(h.hedgedOriginSeqs, hash)
			} else {
				h.hedgedOriginPeers[hash] = filtered
				h.removeHedgedOriginPeerSeqLocked(hash, bestPeer)
			}
		} else {
			h.removeHedgedOriginPeerSeqLocked(hash, bestPeer)
		}
		if entry, ok := h.recentHedgedBlocks[hash]; ok {
			delete(entry.peers, bestPeer)
			if len(entry.peers) == 0 {
				delete(h.recentHedgedBlocks, hash)
			}
		}
		if stillOwned {
			if wasProv {
				if savedInFlight.attempts > 0 {
					savedInFlight.attempts--
				}
				savedInFlight.lastAttempt = prevLastAttempt
				savedInFlight.exhausted = false
				delete(savedInFlight.triedPeers, bestPeer.ID())
			}
			survivingPeer = h.survivingInFlightPeerLocked(savedInFlight, hash, bestPeer)
			if savedInFlight.attempts <= 0 || len(savedInFlight.triedPeers) == 0 || survivingPeer == nil {
				// All live owners disappeared (rolled back or disconnected before
				// this provisional send failed): clear the tracker and release
				// bestPeer's advFetching reservation so no stale owner lingers.
				h.inFlightBlock = nil
				delete(h.hedgedOriginPeers, hash)
				delete(h.hedgedOriginSeqs, hash)
				clearedTracker = true
			} else {
				if addedOrigin && savedInFlight.attempts == 1 {
					if peers := h.hedgedOriginPeers[hash]; len(peers) == 1 && peers[0] == savedInFlight.peer {
						delete(h.hedgedOriginPeers, hash)
						delete(h.hedgedOriginSeqs, hash)
					}
				}
				keepAfterRollback = true
			}
		} else if h.inFlightBlock == savedInFlight && (savedInFlight.completed || inserting || alreadyHave) {
			savedInFlight.completed = true
			h.inFlightBlock = nil
			h.trackDetachedInFlightLocked(savedInFlight)
		} else if !savedInFlight.completed && !inserting && !alreadyHave {
			survivingPeer = h.survivingInFlightPeerLocked(savedInFlight, hash, bestPeer)
			if survivingPeer == nil {
				clearedTracker = true
			}
		}
		// Update advFetching atomically under h.fetchBlockMu -> h.advFetchingMu (leaf)
		// so concurrent primary/hedge rollbacks cannot reorder transfer vs clear.
		if clearedTracker {
			h.clearAdvFetchingIfOwner(hash, bestPeer)
		} else if survivingPeer != nil {
			h.transferAdvFetchingOwner(hash, bestPeer, survivingPeer)
		}
		bestAlreadyClaimed := false
		if h.inFlightBlock != nil && h.inFlightBlock != savedInFlight && h.inFlightBlock.hash == hash {
			if h.inFlightBlock.completed || h.inFlightBlock.peer == bestPeer {
				bestAlreadyClaimed = true
			} else if _, tried := h.inFlightBlock.triedPeers[bestPeer.ID()]; tried {
				bestAlreadyClaimed = true
			}
		}
		// Restore unused offer when dispatch failed (0 fetches sent to bestPeer)
		// and we neither acquired/possess nor are inserting the block and no
		// replacement tracker claimed bestPeer (distinguishing future-block
		// discard from actual block acquisition).
		restoreOffer := !savedInFlight.acquired && !inserting && !alreadyHave && !bestAlreadyClaimed
		h.fetchBlockMu.Unlock()
		bestPS.settleAdvRequestFailed(hash, offeredAt, offerGen, reqSeq, restoreOffer, time.Now())
		return keepAfterRollback
	}
	if hook := h.testAfterHedgeSendBeforeSettle.Load(); hook != nil && *hook != nil {
		(*hook)(hash)
	}
	bestPS.settleAdvRequestAcceptedAt(hash, reqSeq, dispatchToken, time.Now())
	// Promote this hedge from provisional to accepted and detach h.inFlightBlock
	// ONLY when settled accepted attempts reach maxHedgedBlockAttempts so reverse
	// settlement (hedges succeeding before a provisional primary fails) never
	// prematurely detaches the tracker or loses an unused attempt.
	h.fetchBlockMu.Lock()
	_, wasProv := savedInFlight.provisionalPeers[bestPeer]
	delete(savedInFlight.provisionalPeers, bestPeer)
	if wasProv {
		if savedInFlight.acceptedPeers == nil {
			savedInFlight.acceptedPeers = make(map[*p2p.Peer]struct{})
		}
		savedInFlight.acceptedPeers[bestPeer] = struct{}{}
	}
	h.pruneDetachedInFlightLocked(savedInFlight)
	if h.inFlightBlock == savedInFlight && !savedInFlight.completed && !savedInFlight.cancelled {
		if len(savedInFlight.acceptedPeers) >= maxHedgedBlockAttempts {
			savedInFlight.exhausted = true
			h.inFlightBlock = nil
			h.trackDetachedInFlightLocked(savedInFlight)
			keepWatching = false
		} else {
			savedInFlight.exhausted = false
			keepWatching = true
		}
	} else {
		keepWatching = false
	}
	h.fetchBlockMu.Unlock()
	return keepWatching
}

// pruneExpiredAdvReqLocked evicts only genuinely expired adv requests
// (age >= advReceiveTimeout) without displacing live accepted requests.
// Maintains meta.minSentAt as a lower bound on all live entries so full-live
// capacity refusals return in O(1) without scanning the map, while still
// handling out-of-order / non-monotonic timestamps cleanly.
// Caller must hold ps.advReqMu.
func pruneExpiredAdvReqLocked(m map[tcommon.Hash]advReqEntry, order *[]advReqOrderEntry, head *int, meta *advReqMeta, maxSize int, now time.Time) {
	trimAdvReqOrderLocked(m, order, head, meta, maxSize)
	for *head < len(*order) {
		old := (*order)[*head]
		live, ok := m[old.hash]
		if !ok || live.seq != old.seq || live.provisional {
			(*order)[*head] = advReqOrderEntry{}
			*head++
			continue
		}
		if now.Sub(live.sentAt) < advReceiveTimeout {
			if meta != nil && !meta.outOfOrder {
				meta.minSentAt = live.sentAt
			}
			break
		}
		delete(m, old.hash)
		(*order)[*head] = advReqOrderEntry{}
		*head++
	}
	if len(m) >= maxSize {
		if meta != nil && !meta.minSentAt.IsZero() && now.Sub(meta.minSentAt) < advReceiveTimeout {
			// Lower-bound invariant guarantees every live accepted entry in m satisfies
			// sentAt >= meta.minSentAt, so zero entries can be expired: O(1) return.
			trimAdvReqOrderLocked(m, order, head, meta, maxSize)
			return
		}
		if meta != nil {
			meta.sweeps++
		}
		var nextMin time.Time
		nonProvCount := 0
		for h, entry := range m {
			if entry.provisional {
				// Never evict an unsettled provisional dispatch on capacity pressure.
				continue
			}
			if now.Sub(entry.sentAt) >= advReceiveTimeout {
				delete(m, h)
				continue
			}
			nonProvCount++
			if nextMin.IsZero() || entry.sentAt.Before(nextMin) {
				nextMin = entry.sentAt
			}
		}
		if meta != nil {
			meta.minSentAt = nextMin
			if meta.outOfOrder && nonProvCount > 0 {
				// Compact surviving sequence-valid accepted entries in *order (or rebuild
				// from m if counts diverge) and restore chronological ordering
				// once so even a surviving tail timestamp inversion cannot cause
				// repeated full-map sweeps on subsequent head pops.
				meta.orderTraversals++
				ord := *order
				dst := ord[:0]
				ordered := true
				var prevSent time.Time
				for _, e := range ord[*head:] {
					live, ok := m[e.hash]
					if !ok || live.seq != e.seq || live.provisional {
						continue
					}
					if len(dst) > 0 && live.sentAt.Before(prevSent) {
						ordered = false
					}
					prevSent = live.sentAt
					dst = append(dst, e)
				}
				if len(dst) != nonProvCount {
					dst = dst[:0]
					for h, entry := range m {
						if entry.provisional {
							continue
						}
						dst = append(dst, advReqOrderEntry{hash: h, seq: entry.seq})
					}
					ordered = false
				}
				if !ordered {
					slices.SortFunc(dst, func(a, b advReqOrderEntry) int {
						ea := m[a.hash]
						eb := m[b.hash]
						if c := ea.sentAt.Compare(eb.sentAt); c != 0 {
							return c
						}
						return cmp.Compare(a.seq, b.seq)
					})
				}
				if len(dst) < len(ord) {
					clear(ord[len(dst):])
				}
				*order = dst
				*head = 0
				meta.outOfOrder = false
				if len(dst) > 0 {
					meta.minSentAt = m[dst[0].hash].sentAt
					meta.lastSentAt = m[dst[len(dst)-1].hash].sentAt
				}
			}
		}
	}
	trimAdvReqOrderLocked(m, order, head, meta, maxSize)
}

func (ps *peerState) recordAdvRequest(hash tcommon.Hash, now time.Time) {
	ps.recordAdvRequestForType(corepb.Inventory_TRX, hash, now)
}

func (ps *peerState) recordAdvRequestForType(invType corepb.Inventory_InventoryType, hash tcommon.Hash, now time.Time) (uint64, bool) {
	return ps.recordAdvRequestForTypeWithProvisional(invType, hash, now, false)
}

func (ps *peerState) recordProvisionalAdvBlockRequest(hash tcommon.Hash, now time.Time) (uint64, bool) {
	return ps.recordAdvRequestForTypeWithProvisional(corepb.Inventory_BLOCK, hash, now, true)
}

func (ps *peerState) recordAdvRequestForTypeWithProvisional(invType corepb.Inventory_InventoryType, hash tcommon.Hash, now time.Time, provisional bool) (uint64, bool) {
	if ps == nil {
		return 0, false
	}
	ps.advReqMu.Lock()
	defer ps.advReqMu.Unlock()
	if invType == corepb.Inventory_BLOCK {
		if ps.advRequestedBlk == nil {
			ps.advRequestedBlk = make(map[tcommon.Hash]advReqEntry)
		}
		if _, exists := ps.advRequestedBlk[hash]; exists {
			return 0, false
		}
		if len(ps.advRequestedBlk) >= advRequestedBlockMaxSize {
			pruneExpiredAdvReqLocked(ps.advRequestedBlk, &ps.advReqBlkOrder, &ps.advReqBlkHead, &ps.advReqBlkMeta, advRequestedBlockMaxSize, now)
			if len(ps.advRequestedBlk) >= advRequestedBlockMaxSize {
				// Never evict a live accepted request for a provisional attempt.
				return 0, false
			}
		} else {
			trimAdvReqOrderLocked(ps.advRequestedBlk, &ps.advReqBlkOrder, &ps.advReqBlkHead, &ps.advReqBlkMeta, advRequestedBlockMaxSize)
		}
		ps.advReqNextSeq++
		seq := ps.advReqNextSeq
		ps.advRequestedBlk[hash] = advReqEntry{sentAt: now, seq: seq, provisional: provisional}
		if !provisional {
			ps.advReqBlkOrder = append(ps.advReqBlkOrder, advReqOrderEntry{hash: hash, seq: seq})
			ps.advReqBlkMeta.recordInsert(now)
		}
		return seq, true
	}
	if ps.advRequested == nil {
		ps.advRequested = make(map[tcommon.Hash]advReqEntry)
	}
	if _, exists := ps.advRequested[hash]; exists {
		return 0, false
	}
	if len(ps.advRequested) >= advRequestedMaxSize {
		pruneExpiredAdvReqLocked(ps.advRequested, &ps.advReqOrder, &ps.advReqHead, &ps.advReqMeta, advRequestedMaxSize, now)
		if len(ps.advRequested) >= advRequestedMaxSize {
			// Never evict a live accepted request for a provisional attempt.
			return 0, false
		}
	} else {
		trimAdvReqOrderLocked(ps.advRequested, &ps.advReqOrder, &ps.advReqHead, &ps.advReqMeta, advRequestedMaxSize)
	}
	ps.advReqNextSeq++
	seq := ps.advReqNextSeq
	ps.advRequested[hash] = advReqEntry{sentAt: now, seq: seq}
	ps.advReqOrder = append(ps.advReqOrder, advReqOrderEntry{hash: hash, seq: seq})
	ps.advReqMeta.recordInsert(now)
	return seq, true
}

func (ps *peerState) clearAdvRequestIfSeq(invType corepb.Inventory_InventoryType, hash tcommon.Hash, seq uint64) {
	if ps == nil || seq == 0 {
		return
	}
	ps.advReqMu.Lock()
	if invType == corepb.Inventory_BLOCK {
		if entry, ok := ps.advRequestedBlk[hash]; ok && entry.seq == seq {
			delete(ps.advRequestedBlk, hash)
			trimAdvReqOrderLocked(ps.advRequestedBlk, &ps.advReqBlkOrder, &ps.advReqBlkHead, &ps.advReqBlkMeta, advRequestedBlockMaxSize)
		}
	} else {
		if entry, ok := ps.advRequested[hash]; ok && entry.seq == seq {
			delete(ps.advRequested, hash)
			trimAdvReqOrderLocked(ps.advRequested, &ps.advReqOrder, &ps.advReqHead, &ps.advReqMeta, advRequestedMaxSize)
		}
	}
	ps.advReqMu.Unlock()
}

// clearAdvRequestForSeqs clears (if accepted) or marks completedWhileProv (if
// provisional) the peer's BLOCK request for hash ONLY when its seq matches one
// of seqs, ensuring a stale tracker completion never clears a newer request N+1.
func (ps *peerState) clearAdvRequestForSeqs(hash tcommon.Hash, seqs []uint64) {
	if ps == nil || len(seqs) == 0 {
		return
	}
	ps.advReqMu.Lock()
	if entry, ok := ps.advRequestedBlk[hash]; ok {
		matched := false
		for _, seq := range seqs {
			if seq != 0 && entry.seq == seq {
				matched = true
				break
			}
		}
		if matched {
			if entry.provisional {
				entry.completedWhileProv = true
				ps.advRequestedBlk[hash] = entry
			} else {
				delete(ps.advRequestedBlk, hash)
				trimAdvReqOrderLocked(ps.advRequestedBlk, &ps.advReqBlkOrder, &ps.advReqBlkHead, &ps.advReqBlkMeta, advRequestedBlockMaxSize)
			}
		}
	}
	ps.advReqMu.Unlock()
}

func (ps *peerState) clearAdvRequest(hash tcommon.Hash) {
	if ps == nil {
		return
	}
	ps.advReqMu.Lock()
	if entry, ok := ps.advRequestedBlk[hash]; ok {
		if entry.provisional {
			// Retain provisional ownership until peerTrySend settles (accepted
			// settlement deletes via completedWhileProv; failed dispatch deletes
			// via settleAdvRequestFailed/clearAdvRequestIfSeq) so intervening
			// pre-send INVs stay bound to this provisional seq.
			entry.completedWhileProv = true
			ps.advRequestedBlk[hash] = entry
		} else {
			delete(ps.advRequestedBlk, hash)
			trimAdvReqOrderLocked(ps.advRequestedBlk, &ps.advReqBlkOrder, &ps.advReqBlkHead, &ps.advReqBlkMeta, advRequestedBlockMaxSize)
		}
	}
	if _, ok := ps.advRequested[hash]; ok {
		delete(ps.advRequested, hash)
		trimAdvReqOrderLocked(ps.advRequested, &ps.advReqOrder, &ps.advReqHead, &ps.advReqMeta, advRequestedMaxSize)
	}
	ps.advReqMu.Unlock()
}

func (ps *peerState) hasExpiredAdvRequest(now time.Time, timeout time.Duration) bool {
	return ps.hasExpiredAdvRequestWithPrune(now, timeout, nil)
}

func (ps *peerState) hasExpiredAdvRequestWithPrune(now time.Time, timeout time.Duration, alreadyKnown func(tcommon.Hash) bool) bool {
	if ps == nil {
		return false
	}
	ps.advReqMu.Lock()
	defer ps.advReqMu.Unlock()
	prunedBlk := false
	for hash, entry := range ps.advRequestedBlk {
		if entry.provisional {
			// Dispatch lifetime is separate from peer response lifetime: never
			// disconnect a peer for response timeout while dispatch is unsettled.
			continue
		}
		if now.Sub(entry.sentAt) > timeout {
			if alreadyKnown != nil && alreadyKnown(hash) {
				delete(ps.advRequestedBlk, hash)
				prunedBlk = true
				continue
			}
			if prunedBlk {
				trimAdvReqOrderLocked(ps.advRequestedBlk, &ps.advReqBlkOrder, &ps.advReqBlkHead, &ps.advReqBlkMeta, advRequestedBlockMaxSize)
			}
			return true
		}
	}
	if prunedBlk {
		trimAdvReqOrderLocked(ps.advRequestedBlk, &ps.advReqBlkOrder, &ps.advReqBlkHead, &ps.advReqBlkMeta, advRequestedBlockMaxSize)
	}
	prunedTrx := false
	for hash, entry := range ps.advRequested {
		if now.Sub(entry.sentAt) > timeout {
			if alreadyKnown != nil && alreadyKnown(hash) {
				delete(ps.advRequested, hash)
				prunedTrx = true
				continue
			}
			if prunedTrx {
				trimAdvReqOrderLocked(ps.advRequested, &ps.advReqOrder, &ps.advReqHead, &ps.advReqMeta, advRequestedMaxSize)
			}
			return true
		}
	}
	if prunedTrx {
		trimAdvReqOrderLocked(ps.advRequested, &ps.advReqOrder, &ps.advReqHead, &ps.advReqMeta, advRequestedMaxSize)
	}
	return false
}

func (h *TronHandler) clearPeerAdvRequest(peer *p2p.Peer, hash tcommon.Hash) {
	if h == nil || peer == nil {
		return
	}
	if ps := h.lookupPeerState(peer); ps != nil {
		ps.clearAdvRequest(hash)
	}
}

func (h *TronHandler) clearPeerAdvRequestForSeqs(peer *p2p.Peer, hash tcommon.Hash, seqs []uint64) {
	if h == nil || peer == nil || len(seqs) == 0 {
		return
	}
	if ps := h.lookupPeerState(peer); ps != nil {
		ps.clearAdvRequestForSeqs(hash, seqs)
	}
}

// Stop signals the handler to shut down and waits for background watchdogs.
func (h *TronHandler) Stop() {
	if h == nil {
		return
	}
	h.lifecycleMu.Lock()
	h.stopped.Store(true)
	h.stopOnce.Do(func() {
		close(h.quit)
	})
	h.lifecycleMu.Unlock()
	if h.relay != nil {
		h.relay.Stop()
	}
	h.wg.Wait()
}

func (h *TronHandler) buildHello() *corepb.HelloMessage {
	if h == nil || h.chain == nil {
		return nil
	}
	head := h.chain.CurrentBlock()
	genesisID, ok := h.genesisBlockID()
	if head == nil || !ok {
		return nil
	}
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
	isNile := genesisID.Hash == params.NileGenesisHash
	if cfg := h.chain.Config(); cfg != nil {
		isNile = isNile || cfg.GenesisHash == params.NileGenesisHash
	}
	codeVersion := version.NetworkProtocolVersion(isNile)
	lowest := h.chain.LowestBlockNum()
	version := p2p.ProtocolVersion
	if h.server != nil {
		version = h.server.NetworkID()
	}
	hello := &corepb.HelloMessage{
		Version:     version,
		Timestamp:   time.Now().UnixMilli(),
		CodeVersion: []byte(codeVersion),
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
	if lowest > 1 {
		hello.NodeType = 1
		hello.LowestBlockNum = int64(lowest)
	}
	return hello
}

func (h *TronHandler) handleHello(peer *p2p.Peer, payload []byte) {
	h.handleHelloFrom(peer, payload, peer.RemoteNodeID())
}

func (h *TronHandler) handleHelloFrom(peer *p2p.Peer, payload []byte, remoteID string) {
	var hello corepb.HelloMessage
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(payload, &hello); err != nil {
		log.Warn("Bad hello", "peer", peer.ID(), "err", err)
		h.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
		return
	}

	h.mu.RLock()
	psExisting := h.peers[peer.ID()]
	replacedByNewer := psExisting != nil && psExisting.peer != peer
	alreadyHandshaked := psExisting != nil && psExisting.peer == peer && psExisting.connState == peerStateHandshaked
	h.mu.RUnlock()
	if replacedByNewer {
		peer.Close()
		return
	}
	if alreadyHandshaked {
		h.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
		return
	}

	// Bound variable-length Hello fields and check negative heights (#6983, #7048).
	if hello.HeadBlockId == nil || hello.SolidBlockId == nil || hello.GenesisBlockId == nil || len(hello.CodeVersion) >= 200 || len(hello.Address) >= 200 || len(hello.Signature) >= 200 || hello.LowestBlockNum < 0 {
		h.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
		return
	}
	if hello.From != nil {
		if remoteID != "" && len(hello.From.NodeId) > 0 && hex.EncodeToString(hello.From.NodeId) != remoteID {
			h.disconnectPeer(peer, corepb.ReasonCode_UNEXPECTED_IDENTITY)
			return
		}
		if hello.From.Port < 0 || hello.From.Port > 65535 || (len(hello.From.NodeId) > 0 && len(hello.From.NodeId) != 64) {
			h.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
			return
		}
		if (len(hello.From.Address) > 0 || len(hello.From.AddressIpv6) > 0) &&
			!p2p.ValidateEndpointAddressFields(hello.From.Address, hello.From.AddressIpv6) {
			h.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
			return
		}
	}

	// Validate genesis
	genesisID, hasGenesis := h.genesisBlockID()
	if !hasGenesis {
		log.Warn("Rejecting hello: local genesis block unavailable", "peer", peer.ID())
		h.disconnectPeer(peer, corepb.ReasonCode_UNKNOWN)
		return
	}
	if hello.GenesisBlockId == nil ||
		hello.GenesisBlockId.Number != 0 ||
		len(hello.GenesisBlockId.Hash) != tcommon.HashLength ||
		tcommon.BytesToHash(hello.GenesisBlockId.Hash) != genesisID.Hash {
		log.Warn("Genesis mismatch", "peer", peer.ID())
		h.markPeerBadForPeer(peer)
		h.disconnectPeer(peer, corepb.ReasonCode_INCOMPATIBLE_CHAIN)
		return
	}
	if (hello.HeadBlockId != nil && (len(hello.HeadBlockId.Hash) != tcommon.HashLength || hello.HeadBlockId.Number < 0)) ||
		(hello.SolidBlockId != nil && (len(hello.SolidBlockId.Hash) != tcommon.HashLength || hello.SolidBlockId.Number < 0)) ||
		(hello.HeadBlockId != nil && hello.SolidBlockId != nil && hello.SolidBlockId.Number > hello.HeadBlockId.Number) ||
		(hello.HeadBlockId != nil && hello.LowestBlockNum > hello.HeadBlockId.Number) {
		h.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
		return
	}

	expectedVersion := p2p.ProtocolVersion
	if h.server != nil {
		expectedVersion = h.server.NetworkID()
	}
	if hello.Version != expectedVersion {
		log.Warn("Version mismatch", "peer", peer.ID(), "peerVersion", hello.Version, "expected", expectedVersion)
		h.markPeerBadForPeer(peer)
		h.disconnectPeer(peer, corepb.ReasonCode_INCOMPATIBLE_VERSION)
		return
	}

	head := h.chain.CurrentBlock()
	if head == nil {
		log.Warn("Rejecting hello: local head block unavailable", "peer", peer.ID())
		h.disconnectPeer(peer, corepb.ReasonCode_UNKNOWN)
		return
	}
	localHead := head.Number()
	var localSolid uint64
	if dp := h.chain.DynProps(); dp != nil && dp.LatestSolidifiedBlockNum() > 0 {
		localSolid = uint64(dp.LatestSolidifiedBlockNum())
	}
	if hello.LowestBlockNum > 0 && uint64(hello.LowestBlockNum) > localHead {
		p2pPrunedPeerHelloRejected.Inc(1)
		if h.server != nil {
			h.server.ForgetApplicationPeer(peer, hello.From)
		}
		h.markPeerBadForPeer(peer)
		h.disconnectPeer(peer, corepb.ReasonCode_LIGHT_NODE_SYNC_FAIL)
		return
	}
	if localLowest := h.chain.LowestBlockNum(); localLowest > 0 && (hello.HeadBlockId == nil || uint64(hello.HeadBlockId.Number) < localLowest) {
		p2pPrunedPeerHelloRejected.Inc(1)
		if h.server != nil {
			h.server.ForgetApplicationPeer(peer, hello.From)
		}
		h.disconnectPeer(peer, corepb.ReasonCode_LIGHT_NODE_SYNC_FAIL)
		return
	}
	// Match java-tron HandshakeService.java:89-101: compare peer's SolidBlockId
	// against our LOCAL SOLIDIFIED height. When our local chain cannot find
	// peer.SolidBlockId on the main chain, disconnect FORKED if lowest <=
	// peerSolidNum, otherwise LIGHT_NODE_SYNC_FAIL (pruned node below lowest).
	if uint64(hello.SolidBlockId.Number) <= localSolid {
		peerSolidNum := uint64(hello.SolidBlockId.Number)
		solid, ok := h.chain.BlockIDByNumber(peerSolidNum)
		if !ok || solid.Hash != tcommon.BytesToHash(hello.SolidBlockId.Hash) {
			localLowest := h.chain.LowestBlockNum()
			if !ok && localLowest > 0 && peerSolidNum < localLowest {
				if h.server != nil {
					h.server.ForgetApplicationPeer(peer, hello.From)
				}
				h.disconnectPeer(peer, corepb.ReasonCode_LIGHT_NODE_SYNC_FAIL)
				return
			}
			h.markPeerBadForPeer(peer)
			h.disconnectPeer(peer, corepb.ReasonCode_FORKED)
			return
		}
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

	// Resolve configured relay membership outside h.mu.Lock() so DNS-based
	// FastForwardNodes refreshes never stall the handler-wide write lock.
	isFastForwardRelay := h.relay != nil && h.relay.IsConfiguredRelayPeer(peer)

	// Mark handshaked
	h.mu.Lock()
	ps := h.peers[peer.ID()]
	if ps == nil || ps.peer != peer {
		h.mu.Unlock()
		return
	}
	if ps.connState == peerStateHandshaked {
		h.mu.Unlock()
		h.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
		return
	}
	if isRelayPeer && h.countPeersByWitnessLocked(relayWitness) >= maxFastForwardPeersPerAddress {
		h.mu.Unlock()
		h.disconnectPeer(peer, corepb.ReasonCode_UNEXPECTED_IDENTITY)
		return
	}
	ps.connState = peerStateHandshaked
	if hello.HeadBlockId != nil && hello.HeadBlockId.Number >= 0 {
		ps.headNum = uint64(hello.HeadBlockId.Number)
		ps.helloHeadNum = ps.headNum
		ps.headBlockID = tcommon.BytesToHash(hello.HeadBlockId.Hash)
	}
	if hello.SolidBlockId != nil && hello.SolidBlockId.Number > 0 {
		ps.solidNum = uint64(hello.SolidBlockId.Number)
	}
	if hello.LowestBlockNum > 0 {
		ps.lowestBlockNum = uint64(hello.LowestBlockNum)
	}
	if hello.From != nil {
		fromCopy := proto.Clone(hello.From).(*corepb.Endpoint)
		fromCopy.ProtoReflect().SetUnknown(nil)
		ps.advertisedFrom = fromCopy
	}
	ps.witnessAddr = relayWitness
	ps.isRelayPeer.Store(isRelayPeer)
	ps.isFastForwardRelay.Store(isFastForwardRelay)
	exchangedHead := localHead
	if ps.sentHello {
		exchangedHead = ps.sentHelloHeadID.Num
	}
	ps.needSyncFromUs = ps.headNum < exchangedHead
	if ps.headNum > exchangedHead && !ps.peerSawUsBehind {
		ps.peerSawUsBehind = true
		h.pendingSyncAckCount.Add(1)
	}
	peerHead := ps.headNum
	peerSolid := ps.solidNum
	peerLowest := ps.lowestBlockNum
	connectedAt := ps.connectedAt
	h.mu.Unlock()
	if isRelayPeer && h.relay != nil {
		h.relay.OnRelayPeerAuthenticated(peer)
	}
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

	// Trigger sync if peer has more blocks, avoiding full sync sessions for
	// routine 1-block tip jitter when live adv gossip is actively advancing.
	if h.syncService != nil && peerHead > localHead {
		if h.shouldStartHelloSync(peer, peerHead, localHead, time.Now()) {
			h.syncService.StartSyncWithReason(peer, "hello")
		} else {
			log.Debug("Skipping hello sync for 1-block gap at live tip",
				"peer", peer.ID(),
				"localHead", localHead,
				"peerHead", peerHead)
		}
	}
}

func (h *TronHandler) markPeerSawUsBehind(peer *p2p.Peer) {
	if h == nil || peer == nil {
		return
	}
	h.mu.Lock()
	if ps := h.peers[peer.ID()]; ps != nil && ps.peer == peer && !ps.peerSawUsBehind {
		ps.peerSawUsBehind = true
		ps.syncAckAttempts = 0
		h.pendingSyncAckCount.Add(1)
	}
	h.mu.Unlock()
}

func (h *TronHandler) clearPeerSawUsBehind(peer *p2p.Peer) {
	if h == nil || peer == nil {
		return
	}
	h.mu.Lock()
	if ps := h.peers[peer.ID()]; ps != nil && ps.peer == peer && ps.peerSawUsBehind {
		ps.peerSawUsBehind = false
		ps.syncAckAttempts = 0
		h.pendingSyncAckCount.Add(-1)
	}
	h.mu.Unlock()
}

func syncAckRetryInterval(attempts int) time.Duration {
	switch {
	case attempts < 2:
		return 2 * time.Second
	case attempts < 4:
		return 10 * time.Second
	default:
		return 60 * time.Second
	}
}

// TriggerPendingSyncAcks schedules SendPendingSyncAcks asynchronously under a
// single-flight guard and TronHandler's lifecycle WaitGroup so Stop() joins
// any in-flight sync-ack probes before DB/network teardown.
func (h *TronHandler) TriggerPendingSyncAcks() {
	if h == nil || h.stopped.Load() || h.pendingSyncAckCount.Load() <= 0 {
		return
	}
	if !h.syncAckInFlight.CompareAndSwap(false, true) {
		return
	}
	h.lifecycleMu.Lock()
	if h.stopped.Load() {
		h.lifecycleMu.Unlock()
		h.syncAckInFlight.Store(false)
		return
	}
	h.wg.Add(1)
	h.lifecycleMu.Unlock()
	go func() {
		defer h.wg.Done()
		defer h.syncAckInFlight.Store(false)
		h.SendPendingSyncAcks()
	}()
}

// SendPendingSyncAcks sends a single SYNC_BLOCK_CHAIN summary to handshaked
// peers that saw localHead < peerHead during Hello (so java-tron still holds
// needSyncFromUs=true) once our chain has caught up and the peer is not already
// in an active sync session. When java-tron observes a 1-ID CHAIN_INVENTORY
// reply, it clears needSyncFromUs=false and resumes gossip/FastForward/INV.
//
// Lock ordering: never acquire ss.mu (via IsSyncPeer) while holding h.mu —
// handleFetchedBlock acquires ss.mu before h.mu.RLock().
func (h *TronHandler) SendPendingSyncAcks() {
	if h == nil || h.syncService == nil || h.chain == nil || h.stopped.Load() || h.pendingSyncAckCount.Load() <= 0 {
		return
	}
	head := h.chain.CurrentBlock()
	if head == nil {
		return
	}
	localHead := head.Number()
	now := time.Now()

	type ackCandidate struct {
		peer       *p2p.Peer
		peerID     string
		peerHeadID types.BlockID
	}
	var candidates []ackCandidate
	h.mu.RLock()
	for id, ps := range h.peers {
		if ps == nil || ps.peer == nil || ps.connState != peerStateHandshaked || !ps.peerSawUsBehind {
			continue
		}
		if localHead < ps.headNum {
			continue
		}
		if !ps.canSendFreshSyncChainLocked(localHead, now) {
			continue
		}
		if !ps.lastSyncAckAt.IsZero() && now.Sub(ps.lastSyncAckAt) < syncAckRetryInterval(ps.syncAckAttempts) {
			continue
		}
		anchorNum := ps.headNum
		anchorHash := ps.headBlockID
		if ps.lastRemoteSyncTip > anchorNum {
			anchorNum = ps.lastRemoteSyncTip
			anchorHash = tcommon.Hash{}
		}
		candidates = append(candidates, ackCandidate{
			peer:       ps.peer,
			peerID:     id,
			peerHeadID: types.BlockID{Num: anchorNum, Hash: anchorHash},
		})
	}
	h.mu.RUnlock()

	if len(candidates) == 0 {
		return
	}

	var nonSync []ackCandidate
	for _, c := range candidates {
		if !h.syncService.IsSyncPeer(c.peerID) {
			nonSync = append(nonSync, c)
		}
	}
	if len(nonSync) == 0 {
		return
	}

	var targets []ackCandidate
	h.mu.Lock()
	for _, c := range nonSync {
		ps := h.peers[c.peerID]
		if ps == nil || ps.peer != c.peer || ps.connState != peerStateHandshaked || !ps.peerSawUsBehind {
			continue
		}
		if localHead < ps.headNum || !ps.canSendFreshSyncChainLocked(localHead, now) {
			continue
		}
		if !ps.lastSyncAckAt.IsZero() && now.Sub(ps.lastSyncAckAt) < syncAckRetryInterval(ps.syncAckAttempts) {
			continue
		}
		ps.lastSyncAckAt = now
		ps.syncAckAttempts++
		targets = append(targets, c)
	}
	h.mu.Unlock()

	for _, t := range targets {
		if h.testBeforeSendSyncAck != nil {
			h.testBeforeSendSyncAck()
		}
		if h.stopped.Load() {
			return
		}
		h.syncService.SendSyncChainProbe(t.peer, t.peerHeadID)
	}
}

func (h *TronHandler) shouldStartHelloSync(peer *p2p.Peer, peerHead, localHead uint64, now time.Time) bool {
	if peerHead > localHead+1 || localHead == 0 {
		return true
	}
	if h.syncService != nil && h.syncService.IsSyncing() {
		return true
	}
	if h.chain == nil {
		return true
	}
	lastInsert := h.chain.LastInsertTime()
	if lastInsert.IsZero() || now.Sub(lastInsert) >= liveTipHelloSyncGrace {
		return true
	}
	h.mu.RLock()
	otherAdvPeers := 0
	for id, ps := range h.peers {
		if ps == nil || ps.connState != peerStateHandshaked || ps.needSyncFromUs || ps.peerSawUsBehind {
			continue
		}
		if peer != nil && id == peer.ID() {
			continue
		}
		otherAdvPeers++
	}
	h.mu.RUnlock()
	return otherAdvPeers < 2
}

func (h *TronHandler) markPeerBadIfInit(peer *p2p.Peer) bool {
	if h == nil || peer == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	ps := h.peers[peer.ID()]
	if ps == nil || ps.peer != peer || ps.connState != peerStateInit {
		return false
	}
	ps.connState = peerStateBad
	return true
}

func (h *TronHandler) isCurrentHandshakedPeer(peer *p2p.Peer) bool {
	if h == nil || peer == nil {
		return false
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	ps := h.peers[peer.ID()]
	return ps != nil && ps.peer == peer && ps.connState == peerStateHandshaked
}

func (h *TronHandler) markPeerBadForPeer(peer *p2p.Peer) {
	if h == nil || peer == nil {
		return
	}
	h.mu.Lock()
	if ps := h.peers[peer.ID()]; ps != nil && ps.peer == peer {
		ps.connState = peerStateBad
	}
	h.mu.Unlock()
}

// confirmApplicationPeer persists a peer only after it sends traffic beyond
// its Hello. Receipt of the remote Hello alone is not mutual acceptance: a
// pruned java-tron peer can advertise lowestBlockNum=0, then reject our valid
// solid block as FORKED because its local database no longer contains it.
func (h *TronHandler) confirmApplicationPeer(peer *p2p.Peer) {
	if h.server == nil || peer == nil || h.chain == nil {
		return
	}
	head := h.chain.CurrentBlock()
	if head == nil {
		return
	}
	localHead := head.Number()
	h.mu.Lock()
	ps := h.peers[peer.ID()]
	if ps == nil || ps.peer != peer || ps.cacheConfirmed || ps.headNum < localHead || !ps.canServeSyncFrom(localHead) {
		h.mu.Unlock()
		return
	}
	ps.cacheConfirmed = true
	from := ps.advertisedFrom
	h.mu.Unlock()
	h.server.RememberApplicationPeer(peer, from)
}

func (h *TronHandler) handleDisconnect(peer *p2p.Peer, payload []byte) {
	h.mu.RLock()
	ps := h.peers[peer.ID()]
	if ps != nil && ps.peer != peer {
		ps = nil
	}
	peersCount := len(h.peers)
	var (
		from        *corepb.Endpoint
		connectedAt time.Time
		peerHead    uint64
	)
	if ps != nil {
		from = ps.advertisedFrom
		connectedAt = ps.connectedAt
		peerHead = ps.headNum
	}
	h.mu.RUnlock()

	var msg corepb.DisconnectMessage
	if err := proto.Unmarshal(payload, &msg); err == nil {
		peer.RecordDisconnectCause("application disconnect: " + msg.Reason.String())
		var age time.Duration
		if !connectedAt.IsZero() {
			age = time.Since(connectedAt)
		}
		var localHead uint64
		if h.chain != nil {
			if cur := h.chain.CurrentBlock(); cur != nil {
				localHead = cur.Number()
			}
		}
		if h.server != nil && shouldForgetPeerOnDisconnect(msg.Reason, peer.Inbound(), age, peerHead, localHead) {
			h.server.ForgetApplicationPeer(peer, from)
		}
		logFields := []any{
			"peer", peer.ID(),
			"reason", msg.Reason.String(),
			"inbound", peer.Inbound(),
			"peers", peersCount,
		}
		if peerHead > 0 {
			logFields = append(logFields, "peerHead", peerHead)
		}
		if !connectedAt.IsZero() {
			logFields = append(logFields, "age", gtronlog.Duration(age))
		}
		if msg.Reason == corepb.ReasonCode_LIGHT_NODE_SYNC_FAIL {
			p2pPrunedPeerDisconnectLightNode.Inc(1)
			log.Debug("Peer disconnected", logFields...)
		} else {
			log.Info("Peer disconnected", logFields...)
		}
	} else {
		peer.RecordDisconnectCause("invalid application disconnect: " + err.Error())
		logFields := []any{
			"peer", peer.ID(),
			"inbound", peer.Inbound(),
			"peers", peersCount,
		}
		if peerHead > 0 {
			logFields = append(logFields, "peerHead", peerHead)
		}
		if !connectedAt.IsZero() {
			logFields = append(logFields, "age", gtronlog.Duration(time.Since(connectedAt)))
		}
		logFields = append(logFields, "err", err)
		log.Info("Peer disconnected", logFields...)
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
		corepb.ReasonCode_INCOMPATIBLE_VERSION,
		corepb.ReasonCode_BAD_BLOCK,
		corepb.ReasonCode_SYNC_FAIL:
		return true
	default:
		return false
	}
}

func shouldForgetPeerOnDisconnect(reason corepb.ReasonCode, inbound bool, age time.Duration, peerHead, localHead uint64) bool {
	if isCacheRejectReason(reason) {
		return true
	}
	if !inbound && reason == corepb.ReasonCode_TIME_OUT {
		if peerHead > 0 && localHead > peerHead+laggingTimeoutQuarantineBlocks {
			return true
		}
		if age > 0 && age < shortTimeoutQuarantineAge {
			return true
		}
	}
	return false
}

func (h *TronHandler) disconnectPeer(peer *p2p.Peer, reason corepb.ReasonCode) {
	if peer == nil {
		return
	}
	ps := h.lookupPeerState(peer)
	if ps != nil {
		if !ps.closing.CompareAndSwap(false, true) {
			return
		}
		h.markPeerBadForPeer(peer)
	}
	peer.RecordDisconnectCause("local disconnect: " + reason.String())
	msg := &corepb.DisconnectMessage{Reason: reason}
	data, _ := proto.Marshal(msg)
	peer.Send(p2p.MsgDisconnect, data)
	go func() {
		time.Sleep(100 * time.Millisecond)
		peer.Close()
	}()
}

func (h *TronHandler) handleProtocolMessage(peer *p2p.Peer, code byte, payload []byte) bool {
	ps := h.lookupPeerState(peer)

	switch code {
	case p2p.MsgSyncBlockChain:
		// Always rate-limit SYNC_BLOCK_CHAIN regardless of remainNum so peers
		// cannot flood zero-remain summary requests (java-tron #6966).
		if ps != nil && ps.rl != nil && !ps.rl.Allow(code) {
			h.reportPeerRateLimited(ps, code, time.Now())
			h.rejectBadProtocol(peer, code, fmt.Errorf("sync_block_chain rate limit exceeded"))
			return false
		}
		if h.syncService != nil {
			if err := h.syncService.HandleSyncBlockChain(peer, payload); err != nil {
				if errors.Is(err, errSyncResponseUnavailable) {
					h.disconnectPeer(peer, corepb.ReasonCode_FETCH_FAIL)
					return false
				}
				if errors.Is(err, ErrSyncBelowLowestBlock) {
					p2pPrunedPeerSyncBelowLowest.Inc(1)
					log.Debug("Disconnecting peer requesting expired sync range", "peer", peer.ID(), "err", err)
					h.disconnectPeer(peer, corepb.ReasonCode_LIGHT_NODE_SYNC_FAIL)
					return false
				}
				h.rejectBadProtocol(peer, code, err)
				return false
			}
		}
		return true
	case p2p.MsgChainInventory:
		if h.syncService != nil {
			h.syncService.HandleChainInventory(peer, payload)
		}
		return ps == nil || !ps.closing.Load()
	case p2p.MsgFetchInvData:
		return h.handleFetchInvData(peer, ps, payload)
	case p2p.MsgBlock:
		return h.handleBlock(peer, payload)
	case p2p.MsgTrxs:
		return h.handleTrxs(peer, payload)
	case p2p.MsgInventory:
		return h.handleInventory(peer, ps, payload)
	case p2p.MsgPbftMsg:
		now := h.pbftNowTime()
		if ps != nil && !ps.allowPbftMessage(code, now) {
			h.reportPeerRateLimited(ps, code, now)
			return true
		}
		if err := h.pbftHandler.HandlePbftMsg(peer, payload); err != nil {
			// HandlePbftMsg already sent BAD_PROTOCOL and scheduled close.
			if ps != nil {
				ps.closing.Store(true)
				h.markPeerBadForPeer(peer)
			}
			return false
		}
		return true
	case p2p.MsgPbftCommitMsg:
		now := h.pbftNowTime()
		if ps != nil && !ps.allowPbftMessage(code, now) {
			h.reportPeerRateLimited(ps, code, now)
			return true
		}
		h.pbftDataSync.HandleCommitMsg(peer, payload)
		return true
	default:
		// Reject obsolete MsgTx (0x01), MsgPing/MsgPong (0x22/0x23), and
		// unknown codes with BAD_PROTOCOL (java-tron #7115, #7127).
		if code < 0x7f {
			h.disconnectPeer(peer, corepb.ReasonCode_NO_SUCH_MESSAGE)
		} else {
			h.rejectBadProtocol(peer, code, fmt.Errorf("unsupported message code 0x%02x", code))
		}
		return false
	}
}

func (h *TronHandler) reportPeerRateLimited(ps *peerState, code byte, now time.Time) {
	if ps == nil || ps.peer == nil {
		return
	}
	// Keep per-packet drop logs at Trace so enabling DEBUG cannot amplify a
	// peer flood into per-packet synchronous log writes; the 1m Warn summary
	// below reports aggregate drops.
	log.Trace("Peer message rate limited",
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

// reportExcessiveTrxFetch logs a rate-limited warning when a peer fetches more
// transactions in 10s than we broadcast in the last 60s (mirrors java-tron
// FetchInvDataMsgHandler's warn-only anomaly check without dropping the batch).
func (h *TronHandler) reportExcessiveTrxFetch(ps *peerState, fetchCount, maxCount int, now time.Time) {
	if ps == nil || ps.peer == nil {
		return
	}
	last := ps.lastTrxFetchWarnNanos.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < peerRateLimitSummaryInterval {
		return
	}
	if !ps.lastTrxFetchWarnNanos.CompareAndSwap(last, now.UnixNano()) {
		return
	}
	log.Warn("Peer fetching excessive transactions in 10s",
		"peer", ps.peer.ID(),
		"fetchCount", fetchCount,
		"maxCount", maxCount)
}

func (h *TronHandler) rejectBadProtocol(peer *p2p.Peer, code byte, err error) {
	log.Debug("Invalid peer message", "peer", peer.ID(), "msg", p2p.MsgName(code), "err", err)
	h.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
}

func (h *TronHandler) readSyncBlockReusable(number uint64) (*types.Block, bool) {
	if h == nil || h.chain == nil {
		return nil, false
	}
	if current := h.chain.CurrentBlock(); current != nil && number > current.Number() {
		return nil, false
	}
	if cdb := h.chain.ChainDB(); cdb != nil {
		return rawdb.ReadBlockReusable(cdb, number), true
	}
	return h.chain.GetBlockByNumber(number), false
}

func (h *TronHandler) handleFetchInvData(peer *p2p.Peer, ps *peerState, payload []byte) bool {
	if ps != nil {
		ps.serveMu.Lock()
		defer ps.serveMu.Unlock()
		// An immediate response can race publication of the enqueued INV.
		ps.spreadCommitMu.Lock()
		ps.spreadCommitMu.Unlock()
	}
	fail := func() bool { h.disconnectPeer(peer, corepb.ReasonCode_FETCH_FAIL); return false }
	inv, err := decodeInventory(payload)
	if err == nil {
		err = validateInventoryIDs(inv.Ids)
	}
	if err != nil {
		h.rejectBadProtocol(peer, p2p.MsgFetchInvData, err)
		return false
	}
	if len(inv.Ids) == 0 {
		h.rejectBadProtocol(peer, p2p.MsgFetchInvData, fmt.Errorf("empty fetch_inv_data"))
		return false
	}
	switch inv.Type {
	case corepb.Inventory_BLOCK:
		if len(inv.Ids) > maxSyncBlockFetchPerPeer {
			h.rejectBadProtocol(peer, p2p.MsgFetchInvData, fmt.Errorf("block fetch %d exceeds max %d", len(inv.Ids), maxSyncBlockFetchPerPeer))
			return false
		}
		// Reject duplicate hashes within a single FETCH_INV_DATA(BLOCK) frame
		// (matches java-tron FetchInvDataMsgHandler.java:164-167).
		seenIDs := make(map[tcommon.Hash]struct{}, len(inv.Ids))
		for _, id := range inv.Ids {
			hash := tcommon.Hash(id)
			if _, dup := seenIDs[hash]; dup {
				h.rejectBadProtocol(peer, p2p.MsgFetchInvData, fmt.Errorf("duplicate block fetch hash %s", hash))
				return false
			}
			seenIDs[hash] = struct{}{}
		}

		now := time.Now()
		isAdv := false
		if ps != nil {
			isAdv = true
			for _, id := range inv.Ids {
				if !ps.hasAdvSpreadAt(corepb.Inventory_BLOCK, tcommon.BytesToHash(id), now) {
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

		syncStreamServe := false
		if isAdv {
			if ps != nil && !ps.allowAdvBlockFetch(now) {
				h.reportPeerRateLimited(ps, p2p.MsgFetchInvData, now)
				return true
			}
		} else if ps != nil {
			if !needSync {
				h.rejectBadProtocol(peer, p2p.MsgFetchInvData, fmt.Errorf("sync block fetch rejected: no need sync"))
				return false
			}
			if ps.rl != nil && !ps.rl.Allow(p2p.MsgFetchInvData) {
				h.reportPeerRateLimited(ps, p2p.MsgFetchInvData, now)
				h.rejectBadProtocol(peer, p2p.MsgFetchInvData, fmt.Errorf("sync fetch_inv_data rate limit exceeded"))
				return false
			}
			if !hasLastSync {
				h.rejectBadProtocol(peer, p2p.MsgFetchInvData, fmt.Errorf("sync block fetch before sync inventory"))
				return false
			}
			// Pass 1: validate height bounds and canonical hashes via lightweight
			// BlockIDByNumber before mutating syncBlockCache or decoding bodies.
			for _, id := range inv.Ids {
				hash := tcommon.Hash(id)
				blockNum := binary.BigEndian.Uint64(id[:8])
				if lastSyncNum > syncBlockRangeWindow && blockNum < lastSyncNum-syncBlockRangeWindow {
					h.rejectBadProtocol(peer, p2p.MsgFetchInvData, fmt.Errorf("sync block #%d below min #%d", blockNum, lastSyncNum-syncBlockRangeWindow))
					return false
				}
				if blockNum > lastSyncNum {
					h.rejectBadProtocol(peer, p2p.MsgFetchInvData, fmt.Errorf("sync block #%d exceeds max #%d", blockNum, lastSyncNum))
					return false
				}
				bid, ok := h.chain.BlockIDByNumber(blockNum)
				if (!ok || bid.Hash != hash) && h.chain.GetBlockFromKhaosDB(hash) == nil {
					h.disconnectPeer(peer, corepb.ReasonCode_FETCH_FAIL)
					return false
				}
			}
			for _, id := range inv.Ids {
				hash := tcommon.Hash(id)
				blockNum := binary.BigEndian.Uint64(id[:8])
				if ps.hasSyncBlockFetched(hash) {
					h.rejectBadProtocol(peer, p2p.MsgFetchInvData, fmt.Errorf("duplicate sync block fetch #%d", blockNum))
					return false
				}
			}
			syncStreamServe = true
		}

		pbftAllowed := !isAdv && needSync && h.pbftHandler != nil && h.pbftHandler.allowPBFT()
		if syncStreamServe {
			// Pass 2: stream historical sync blocks one at a time using owned
			// ReadBlockReusable + MarshalReusable to avoid peak 100-block memory
			// retention and second full-block marshal allocations (NET-53).
			for _, id := range inv.Ids {
				if peer.IsClosed() || (ps != nil && ps.closing.Load()) {
					return false
				}
				hash := tcommon.Hash(id)
				blockNum := binary.BigEndian.Uint64(id[:8])
				block, reusable := h.readSyncBlockReusable(blockNum)
				if block == nil || block.Hash() != hash {
					if kb := h.chain.GetBlockFromKhaosDB(hash); kb != nil {
						block = kb
						reusable = false
					} else {
						h.disconnectPeer(peer, corepb.ReasonCode_FETCH_FAIL)
						return false
					}
				}
				if pbftAllowed {
					h.sendPbftCommitMessage(peer, ps, block)
				}
				var data []byte
				var err error
				if reusable {
					data, err = block.MarshalReusable()
				} else {
					data, err = proto.Marshal(block.Proto())
				}
				if err != nil || !peerTrySend(peer, p2p.MsgBlock, data) {
					return fail()
				}
				ps.markSyncBlockFetched(hash)
			}
			return true
		}
		for _, id := range inv.Ids {
			if peer.IsClosed() || (ps != nil && ps.closing.Load()) {
				return false
			}
			// Block IDs encode the height in the first 8 bytes. Check adv
			// blockCache first, then canonical block by number/hash, then
			// KhaosDB so advertised blocks remain servable across short forks
			// (preventing java-tron's 20s ADV_TIME_OUT disconnects).
			hash := tcommon.Hash(id)
			var block *types.Block
			reusable := false
			if h.broadcaster != nil {
				block = h.broadcaster.GetCachedBlock(hash)
			}
			if block == nil {
				block, reusable = h.readSyncBlockReusable(binary.BigEndian.Uint64(id[:8]))
				if block == nil || block.Hash() != hash {
					block = h.chain.GetBlockByHash(hash)
					reusable = false
				}
			}
			if block == nil {
				block = h.chain.GetBlockFromKhaosDB(hash)
				reusable = false
			}
			if block != nil {
				if pbftAllowed {
					h.sendPbftCommitMessage(peer, ps, block)
				}
				var data []byte
				var err error
				if reusable {
					data, err = block.MarshalReusable()
				} else {
					data, err = proto.Marshal(block.Proto())
				}
				if err != nil || !peerTrySend(peer, p2p.MsgBlock, data) {
					return fail()
				}
				if isAdv {
					ps.consumeAdvSpreadAt(corepb.Inventory_BLOCK, hash, now)
				}
			} else {
				return fail()
			}
		}
		return true
	case corepb.Inventory_TRX:
		// Align with java-tron FetchInvDataMsgHandler: Inventory_TRX is always
		// isAdv=true and is NOT gated by the 3/s P2pRateLimiter (which applies
		// only to !isAdv sync block fetches). Broadcaster flushes INV(TRX) every
		// 30ms, so healthy peers legitimately reply with >3 FETCH_INV_DATA(TRX)/s.
		// Requests remain bounded by maxTrxFetchPerPeer and the single-use
		// advInvSpread whitelist, plus the 10s-vs-60s excessive-fetch warning.
		if len(inv.Ids) > maxTrxFetchPerPeer {
			h.rejectBadProtocol(peer, p2p.MsgFetchInvData, fmt.Errorf("trx fetch %d exceeds max %d", len(inv.Ids), maxTrxFetchPerPeer))
			return false
		}
		if ps != nil {
			for _, id := range inv.Ids {
				hash := tcommon.BytesToHash(id)
				if !ps.hasAdvSpread(corepb.Inventory_TRX, hash) {
					h.rejectBadProtocol(peer, p2p.MsgFetchInvData, fmt.Errorf("not spread trx inv: %s", hash))
					return false
				}
			}
			now := time.Now()
			fetchCount := ps.trxFetchWindow.addAndSum(len(inv.Ids), now.Unix())
			if h.broadcaster != nil {
				if maxCount := h.broadcaster.RecentTxBroadcastCount(now.Unix()); fetchCount > maxCount {
					h.reportExcessiveTrxFetch(ps, fetchCount, maxCount, now)
				}
			}
		}
		batch := make([]*corepb.Transaction, 0, len(inv.Ids))
		batchBytes := 0
		var batchHashes []tcommon.Hash
		flushBatch := func() bool {
			if len(batch) == 0 {
				return true
			}
			data, err := proto.Marshal(&corepb.Transactions{Transactions: batch})
			if err != nil || !peerTrySend(peer, p2p.MsgTrxs, data) {
				return fail()
			}
			for _, hash := range batchHashes {
				ps.consumeAdvSpread(corepb.Inventory_TRX, hash)
			}
			batch = batch[:0]
			batchHashes = batchHashes[:0]
			batchBytes = 0
			return true
		}
		for _, id := range inv.Ids {
			if peer.IsClosed() || (ps != nil && ps.closing.Load()) {
				return false
			}
			hash := tcommon.BytesToHash(id)
			var tx *types.Transaction
			if h.pool != nil {
				tx = h.pool.Get(hash)
			}
			if tx == nil && h.broadcaster != nil {
				tx = h.broadcaster.GetCachedTx(hash)
			}
			var pbTx *corepb.Transaction
			if tx != nil {
				pbTx = tx.Proto()
			} else if h.chain != nil && h.chain.ChainDB() != nil {
				stored, _, _, found, err := rawdb.ReadTransactionByHashStrict(h.chain.ChainDB(), hash[:])
				if err == nil && found {
					pbTx = stored
				} else if err == nil {
					pbTx = h.recentCanonicalTx(hash)
				}
			}
			if pbTx == nil {
				return fail()
			}
			batch = append(batch, pbTx)
			batchHashes = append(batchHashes, hash)
			batchBytes += proto.Size(pbTx)
			if batchBytes > maxTrxBatchBytes && !flushBatch() {
				return false
			}
		}
		return flushBatch()
	}
	return true
}

// The unfrozen index supplies candidates only. Verify the full transaction
// hash against the current canonical block before responding.
func (h *TronHandler) recentCanonicalTx(hash tcommon.Hash) *corepb.Transaction {
	head, idx := h.chain.CurrentBlock(), h.chain.UnfrozenTxIndex()
	if head == nil || idx == nil {
		return nil
	}
	for _, loc := range idx.LookupCandidates(hash, h.chain.LowestBlockNum(), head.Number(), nil) {
		block := h.chain.GetBlockByNumber(loc.BlockNum)
		if block == nil {
			continue
		}
		for _, tx := range block.Transactions() {
			if tx != nil && types.CanonicalJavaTransactionHash(tx) == hash {
				return types.NormalizeJavaTransaction(tx).Proto()
			}
		}
	}
	return nil
}

func (h *TronHandler) sendPbftCommitMessage(peer *p2p.Peer, ps *peerState, block *types.Block) {
	if h.chain == nil || block == nil {
		return
	}
	db := h.chain.DB()
	if db == nil {
		return
	}
	blockNum := int64(block.Number())
	blockHash := block.Hash()
	var epoch int64
	if commit := rawdb.ReadBlockSignData(db, blockNum); commit != nil {
		var raw corepb.PBFTMessage_Raw
		if err := proto.Unmarshal(commit.GetData(), &raw); err == nil &&
			raw.GetDataType() == corepb.PBFTMessage_BLOCK &&
			raw.GetViewN() == blockNum &&
			bytes.Equal(raw.GetData(), blockHash[:]) {
			epoch = raw.GetEpoch()
			if data, err := proto.Marshal(commit); err == nil {
				peerTrySend(peer, p2p.MsgPbftCommitMsg, data)
			}
		}
	}
	if epoch <= 0 {
		if interval := h.chain.BufferedDPInt64("maintenance_time_interval"); interval > 0 {
			epoch = (block.Timestamp()/interval + 1) * interval
		}
	}
	if epoch <= 0 {
		return
	}
	if ps != nil {
		h.mu.RLock()
		alreadySent := epoch == ps.lastPbftEpochSent
		if !alreadySent && ps.pbftEpochsSent != nil {
			_, alreadySent = ps.pbftEpochsSent[epoch]
		}
		h.mu.RUnlock()
		if alreadySent {
			return
		}
	}
	srl := rawdb.ReadSrSignData(db, epoch)
	if srl == nil {
		return
	}
	data, err := proto.Marshal(srl)
	if err != nil {
		return
	}
	if !peerTrySend(peer, p2p.MsgPbftCommitMsg, data) {
		return
	}
	if ps != nil {
		h.mu.Lock()
		if ps.pbftEpochsSent == nil {
			ps.pbftEpochsSent = make(map[int64]struct{})
		}
		if _, sent := ps.pbftEpochsSent[epoch]; !sent {
			if len(ps.pbftEpochsSent) >= pbftEpochsSentMax {
				var smallest int64
				first := true
				for k := range ps.pbftEpochsSent {
					if first || k < smallest {
						smallest = k
						first = false
					}
				}
				if !first {
					delete(ps.pbftEpochsSent, smallest)
				}
			}
			ps.pbftEpochsSent[epoch] = struct{}{}
		}
		ps.lastPbftEpochSent = epoch
		h.mu.Unlock()
	}
}

func (h *TronHandler) handleBlock(peer *p2p.Peer, payload []byte) bool {
	// Precheck raw protobuf framing, size (<= 2,001,000B), and tx count BEFORE
	// sync or adv admission so oversized/malformed MsgBlock frames are rejected
	// uniformly on both paths (java-tron #7115).
	if err := precheckBlockRaw(payload); err != nil {
		h.rejectBadProtocol(peer, p2p.MsgBlock, err)
		return false
	}

	// Sync admission needs only the BlockID, which can be scanned directly from
	// the raw protobuf header. Let sync take ownership before materialising the
	// pointer-rich transaction tree; parse errors disconnect immediately so
	// fetch slots cannot leak for 30s (Zellic 3.13 / #7050).
	if h.syncService != nil {
		consumed, err := h.syncService.HandleRawBlockChecked(peer, payload)
		if err != nil {
			h.rejectBadProtocol(peer, p2p.MsgBlock, err)
			return false
		}
		if consumed {
			return true
		}
	}

	// Pre-decode solicitation check using lightweight wire BlockID scan so
	// unsolicited 2 MB MsgBlock floods disconnect immediately before transaction
	// tree allocation and never clear advFetching slots owned by honest peers.
	ps := h.lookupPeerState(peer)
	preNow := time.Now()
	var (
		requested      bool
		sentAt         time.Time
		hedgedEntitled bool
		relayBypass    = ps != nil && (ps.isRelayPeer.Load() || ps.isFastForwardRelay.Load())
	)
	if rawID, rawErr := types.BlockIDFromRaw(payload); rawErr == nil {
		sentAt, requested = ps.consumeAdvBlockRequest(rawID.Hash)
		hedgedEntitled = !requested && h.hasHedgedBlockEntitlement(peer, rawID.Hash, preNow)
		if ps != nil && !requested && !hedgedEntitled && !relayBypass {
			if ps.consumeRecentSyncBlock(rawID.Hash, preNow) {
				return true
			}
			if h.isCanonicalBlockID(rawID.Num, rawID.Hash) || (h.chain != nil && h.chain.HasBlockInKhaosDB(rawID.Hash)) {
				return true
			}
			h.rejectBadProtocol(peer, p2p.MsgBlock, fmt.Errorf("unsolicited adv block %d", rawID.Num))
			return false
		}
	} else if ps != nil && !relayBypass {
		h.rejectBadProtocol(peer, p2p.MsgBlock, rawErr)
		return false
	}

	block, err := types.UnmarshalBlock(payload)
	if err != nil {
		h.rejectBadProtocol(peer, p2p.MsgBlock, err)
		return false
	}
	if err := checkProtoFilterBlock(h.chain, payload, block.Proto()); err != nil {
		h.rejectBadProtocol(peer, p2p.MsgBlock, err)
		return false
	}
	block.Sanitize()

	blockHash := block.Hash()
	now := time.Now()
	if !requested && !hedgedEntitled && !relayBypass {
		sentAt, requested = ps.consumeAdvBlockRequest(blockHash)
		hedgedEntitled = !requested && h.hasHedgedBlockEntitlement(peer, blockHash, now)
	}
	if relayBypass {
		ps.recordAdvReceive(corepb.Inventory_BLOCK, blockHash)
		ps.recordAdvSpread(corepb.Inventory_BLOCK, []tcommon.Hash{blockHash})
	}
	if ps != nil && !requested && !hedgedEntitled && !relayBypass {
		if ps.consumeRecentSyncBlock(blockHash, now) {
			return true
		}
		if h.chain.GetBlockByHash(blockHash) != nil || h.chain.HasBlockInKhaosDB(blockHash) {
			return true
		}
		h.rejectBadProtocol(peer, p2p.MsgBlock, fmt.Errorf("unsolicited adv block %d", block.Number()))
		return false
	}

	// During initial sync, drop adv-broadcast blocks. Inserting them moves
	// KhaosDB's head far ahead of our actual canonical tip; the next eviction
	// pass (effectiveHead - 1024) then erases the parents of the in-progress
	// sync range, and every subsequent sync block fails with ErrUnlinkedBlock.
	if h.syncService != nil && (h.syncService.IsSyncing() || h.syncService.IsPaused()) {
		h.resetLiveBlockImportWindow()
		h.clearAdvFetchingIfOwner(blockHash, peer)
		h.clearPeerAdvRequest(peer, blockHash)
		h.discardNextBlockFetch(blockHash)
		return true
	}
	if block.Timestamp() >= time.Now().UnixMilli()+maxAdvBlockFutureMs {
		h.clearAdvFetchingIfOwner(blockHash, peer)
		h.clearPeerAdvRequest(peer, blockHash)
		h.discardNextBlockFetch(blockHash)
		log.Debug("Drop future adv block", "number", block.Number(), "peer", peer.ID(), "ts", block.Timestamp())
		return true
	}

	// Validate header invariants, transaction structure (>=80B, 1 contract),
	// and Merkle root BEFORE updating peer headNum, inserting, or relaying
	// (Zellic 3.23 / #7066 / #7076).
	if err := validateBlockHeaderAndTxs(h.chain, block); err != nil {
		log.Warn("Invalid advertised block", "number", block.Number(), "peer", peer.ID(), "err", err)
		h.disconnectPeer(peer, corepb.ReasonCode_BAD_BLOCK)
		return false
	}

	// Active-witness gate on advertised blocks (Zellic 3.14 / #7050):
	// tolerate one isolated inactive-witness block across a maintenance boundary
	// (without inserting or relaying it), and disconnect with BAD_BLOCK if the
	// same peer repeats within maintenanceInterval / 2.
	if err := h.chain.VerifyAdvBlockSignature(block); err != nil {
		log.Warn("Invalid advertised block signature", "number", block.Number(), "peer", peer.ID(), "err", err)
		h.disconnectPeer(peer, corepb.ReasonCode_BAD_BLOCK)
		return false
	}
	if h.chain != nil && h.chain.HasEngine() {
		activeWitnesses := h.chain.ActiveWitnesses()
		if len(activeWitnesses) > 0 {
			wAddr := block.WitnessAddress()
			isActive := false
			for _, w := range activeWitnesses {
				if w == wAddr {
					isActive = true
					break
				}
			}
			if !isActive {
				h.clearAdvFetchingIfOwner(blockHash, peer)
				h.discardNextBlockFetch(blockHash)
				log.Warn("Advertised block witness is not active",
					"number", block.Number(), "witness", wAddr.Hex(), "peer", peer.ID())
				if ps != nil {
					nowMs := time.Now().UnixMilli()
					lastMs := ps.lastInactiveWitnessMs.Swap(nowMs)
					halfInterval := int64(3 * time.Hour / time.Millisecond)
					if dp := h.chain.DynProps(); dp != nil && dp.MaintenanceTimeInterval() > 0 {
						halfInterval = dp.MaintenanceTimeInterval() / 2
					}
					if lastMs > 0 && nowMs-lastMs < halfInterval {
						h.disconnectPeer(peer, corepb.ReasonCode_BAD_BLOCK)
						return false
					}
				}
				return true
			}
		}
	}

	now = time.Now()
	if ps != nil {
		ps.recordBlockActivity(now)
		ps.recordAdvBlockHeight(block.Number(), now)
		if requested {
			ps.recordBlockFetchLatency(time.Since(sentAt))
		}
		h.mu.Lock()
		if block.Number() > ps.headNum {
			ps.headNum = block.Number()
			ps.headBlockID = blockHash
		}
		if block.Number() > ps.deliveredHeadNum {
			ps.deliveredHeadNum = block.Number()
		}
		h.mu.Unlock()
	}

	// Stop issuing further hedges immediately, while keeping other hedged peers'
	// request entitlements intact until InsertBlock finishes so an honest second
	// responder arriving mid-InsertBlock is accepted as a benign duplicate
	// instead of disconnected with BAD_PROTOCOL (NET-13).
	h.stopInFlightNextBlock(blockHash)
	if !h.tryBeginInsertingAdvBlock(blockHash) {
		return true
	}
	// Keep advFetching reserved across InsertBlock so slower peer INVs for this
	// same block do not trigger redundant fetches or re-arm hedged retries while
	// execution/commit is still in progress.
	defer func() {
		h.endInsertingAdvBlock(blockHash)
		h.clearAdvFetchingIfOwner(blockHash, peer)
		h.completeNextBlockFetch(blockHash)
	}()

	if h.testBeforeInsertAdvBlock != nil {
		h.testBeforeInsertAdvBlock(blockHash)
	}
	if h.chain.GetBlockByHash(blockHash) != nil || h.chain.HasBlockInKhaosDB(blockHash) {
		return true
	}

	// Otherwise it's a new block broadcast — try to insert
	var prevHeadNum uint64
	var prevHeadHash tcommon.Hash
	if prev := h.chain.CurrentBlock(); prev != nil {
		prevHeadNum = prev.Number()
		prevHeadHash = prev.Hash()
	}
	// Mirror java-tron BlockMsgHandler.java:168-171: once the advertised block
	// is signature-verified and its parent is known (and height >= head),
	// broadcast immediately BEFORE InsertBlockTimed triggers PBFT PREPARE hooks
	// so maintenance blocks reach java-tron peers ahead of new-SR PBFT votes.
	// Equal-height rivals must reach fork processing and cheat detection.
	if block.Number() < prevHeadNum {
		return true
	}
	preBroadcasted := false
	parentKnown := h.chain.GetBlockByHash(block.ParentHash()) != nil || h.chain.HasBlockInKhaosDB(block.ParentHash())
	if parentKnown {
		preBroadcasted = true
		if h.relay != nil && h.relay.IsFastForward() {
			h.relay.BroadcastBlock(block)
		} else if h.broadcaster != nil {
			h.broadcaster.BroadcastBlockFromImmediate(block, peer)
		}
	}
	insertStart := time.Now()
	insertElapsed, err := h.chain.InsertBlockTimed(block)
	if err != nil {
		if errors.Is(err, core.ErrUnlinkedBlock) {
			if cur := h.chain.CurrentBlock(); cur != nil && block.Number() == cur.Number()+2 && h.hasActiveInFlightNextBlock(cur.Number()+1, time.Now()) {
				log.Debug("Adv block arrived ahead of in-flight next block; deferring sync",
					"number", block.Number(), "inFlightNext", cur.Number()+1, "peer", peer.ID())
				select {
				case h.hedgeSignal <- struct{}{}:
				default:
				}
				return true
			}
			log.Debug("Adv block parent missing; triggering sync", "number", block.Number(), "peer", peer.ID())
			if h.syncService != nil {
				h.syncService.StartSyncWithReason(peer, "unlinked-block")
			}
			return true
		}
		log.Warn("Block insert failed", "number", block.Number(), "peer", peer.ID(), "err", err)
		if isPeerBlockValidationError(err) {
			if preBroadcasted && h.broadcaster != nil {
				h.broadcaster.EvictCachedBlock(blockHash)
			}
			h.disconnectPeer(peer, corepb.ReasonCode_BAD_BLOCK)
			return false
		}
		return true
	}
	insertDone := time.Now()
	lockWait := insertDone.Sub(insertStart) - insertElapsed
	if lockWait >= 10*time.Millisecond {
		log.Debug("Block received", "number", block.Number(), "peer", peer.ID(), "elapsed", gtronlog.Duration(insertElapsed), "lockWait", gtronlog.Duration(lockWait))
	} else {
		log.Debug("Block received", "number", block.Number(), "peer", peer.ID(), "elapsed", gtronlog.Duration(insertElapsed))
	}
	if cur := h.chain.CurrentBlock(); cur != nil && cur.Hash() == block.Hash() && (cur.Number() > prevHeadNum || cur.Hash() != prevHeadHash) {
		h.recordLiveBlockImported(cur, insertElapsed, insertDone)
	}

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

	// Relay if not already pre-broadcast above (e.g. parent arrived concurrently).
	if !preBroadcasted {
		if h.relay != nil && h.relay.IsFastForward() {
			h.relay.BroadcastBlock(block)
		} else if h.broadcaster != nil {
			h.broadcaster.BroadcastBlockFromImmediate(block, peer)
		}
	}
	return true
}

// handleTrxs accepts a TRXS (0x03) batched transactions payload from a peer.
// java-tron sends every tx — solo or batch — as TRXS, so this is the
// primary inbound tx ingestion path on a cross-impl link.
func (h *TronHandler) handleTrxs(peer *p2p.Peer, payload []byte) bool {
	ps := h.lookupPeerState(peer)
	if ps != nil && !ps.hasAnyAdvTrxRequest() {
		h.rejectBadProtocol(peer, p2p.MsgTrxs, fmt.Errorf("unsolicited transactions batch"))
		return false
	}
	if err := precheckTrxsRaw(payload); err != nil && !errors.Is(err, core.ErrTransactionHasAuths) {
		h.rejectBadProtocol(peer, p2p.MsgTrxs, err)
		if peer != nil {
			h.clearAdvFetchingForPeerOwned(peer)
		}
		return false
	}
	var batch corepb.Transactions
	if err := (proto.UnmarshalOptions{RecursionLimit: maxProtoNestingDepth}).Unmarshal(payload, &batch); err != nil {
		h.rejectBadProtocol(peer, p2p.MsgTrxs, err)
		if peer != nil {
			h.clearAdvFetchingForPeerOwned(peer)
		}
		return false
	}
	if len(batch.Transactions) == 0 {
		h.rejectBadProtocol(peer, p2p.MsgTrxs, fmt.Errorf("empty transactions batch"))
		return false
	}
	if err := checkProtoFilterTrxs(h.chain, payload, &batch); err != nil {
		h.rejectBadProtocol(peer, p2p.MsgTrxs, err)
		if peer != nil {
			h.clearAdvFetchingForPeerOwned(peer)
		}
		return false
	}
	type txWithSize struct {
		tx   *types.Transaction
		size int
	}
	transactions := make([]txWithSize, 0, len(batch.Transactions))
	seen := make(map[tcommon.Hash]struct{}, len(batch.Transactions))
	rejectBatch := func(err error, badTx bool) bool {
		// Always release advFetching slots for this batch/peer on early reject
		// so a malicious peer cannot poison pending tx fetches (Zellic 3.21).
		for _, item := range transactions {
			id := item.tx.Hash()
			h.clearAdvFetchingIfOwner(id, peer)
			if ps != nil {
				ps.clearAdvRequest(id)
			}
		}
		if peer != nil {
			h.clearAdvFetchingForPeerOwned(peer)
		}
		if badTx {
			h.disconnectPeer(peer, corepb.ReasonCode_BAD_TX)
		} else {
			h.rejectBadProtocol(peer, p2p.MsgTrxs, err)
		}
		return false
	}
	strictSigs := h.chain == nil || h.chain.HasEngine()
	for _, pbTx := range batch.Transactions {
		if pbTx == nil {
			return rejectBatch(fmt.Errorf("nil transaction in batch"), true)
		}
		// Strip unknown fields only on the outer Transaction envelope when
		// allow_proto_filter_num is off; never strip nested RawData unknown
		// fields before computing tx.Hash(), because pre-filter transactions
		// hash canonical RawData including any preserved unknown fields.
		pbTx.ProtoReflect().SetUnknown(nil)
		if len(pbTx.Ret) > 0 {
			pbTx.Ret = nil
		}
		if pbTx.GetRawData() == nil || len(pbTx.GetRawData().GetContract()) != 1 {
			return rejectBatch(fmt.Errorf("transaction contract size must be 1"), true)
		}
		for _, sig := range pbTx.GetSignature() {
			if len(sig) == 0 {
				return rejectBatch(fmt.Errorf("transaction empty signature"), true)
			}
			if (strictSigs || len(sig) > core.MaxECDSASignatureLength) && !core.ValidateTxSignatureLength(sig) {
				return rejectBatch(fmt.Errorf("%w: got %d bytes", core.ErrInvalidTxSignatureLength, len(sig)), true)
			}
		}
		tx := types.NewTransactionFromPB(pbTx)
		id := tx.Hash()
		if _, duplicate := seen[id]; duplicate {
			return rejectBatch(fmt.Errorf("duplicate transaction %s", id), false)
		}
		if ps != nil && !ps.hasAdvRequestForType(corepb.Inventory_TRX, id) {
			return rejectBatch(fmt.Errorf("unsolicited transaction %s", id), false)
		}
		seen[id] = struct{}{}
		// Match java-tron TransactionsMsgHandler.java:105-119, 139-168: enforce
		// check() invariants (contractCount == 1, signature lengths, duplicate
		// txID, solicitation) across all items, then skip individual transactions
		// carrying raw_data.auths or exceeding maxTransactionSize.
		if len(pbTx.GetRawData().GetAuths()) > 0 {
			h.clearAdvFetchingIfOwner(id, peer)
			if ps != nil {
				ps.clearAdvRequest(id)
			}
			continue
		}
		txSize := proto.Size(pbTx)
		if txSize > maxTransactionSize {
			h.clearAdvFetchingIfOwner(id, peer)
			if ps != nil {
				ps.clearAdvRequest(id)
			}
			continue
		}
		transactions = append(transactions, txWithSize{tx: tx, size: txSize})
	}
	for _, item := range transactions {
		id := item.tx.Hash()
		h.clearAdvFetchingIfOwner(id, peer)
		if ps != nil {
			ps.clearAdvRequest(id)
		}
		h.enqueueIncomingTx(peer, item.tx, item.size)
	}
	h.queueTxFetches(ps, nil)
	return true
}

// Keep at most one inventory window per connection. A partial TRXS
// response frees slots without waiting for the rest of the previous batch.
func (h *TronHandler) queueTxFetches(ps *peerState, hashes []tcommon.Hash) {
	if ps == nil || ps.peer == nil || h.pool == nil {
		return
	}
	ps.txFetchMu.Lock()
	defer ps.txFetchMu.Unlock()
	if ps.closing.Load() || ps.peer.IsClosed() || h.lookupPeerState(ps.peer) != ps {
		return
	}
	room := transactionInvLimit - len(ps.txCandidates)
	ps.txCandidates = append(ps.txCandidates, hashes[:min(len(hashes), room)]...)
	if len(ps.txCandidates) == 0 || h.isTxQueueBusy() || (h.syncService != nil && (h.syncService.IsSyncing() || h.syncService.IsPaused())) {
		return
	}
	ps.advReqMu.Lock()
	slots := min(maxTrxFetchPerPeer, advRequestedMaxSize-len(ps.advRequested))
	ps.advReqMu.Unlock()
	if slots <= 0 {
		return
	}
	now := time.Now()
	var ids [][]byte
	var seqs []uint64
	for len(ps.txCandidates) > 0 && len(ids) < slots {
		hash := ps.txCandidates[0]
		ps.txCandidates = ps.txCandidates[1:]
		if h.pool.IsKnown(hash) || (h.broadcaster != nil && h.broadcaster.GetCachedTx(hash) != nil) || !h.reserveAdvFetchForPeerInstance(hash, ps.peer, now) {
			continue
		}
		seq, added := ps.recordAdvRequestForType(corepb.Inventory_TRX, hash, now)
		if !added {
			h.clearAdvFetchingIfOwner(hash, ps.peer)
			continue
		}
		ids = append(ids, hash[:])
		seqs = append(seqs, seq)
	}
	if len(ids) == 0 {
		return
	}
	data, err := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_TRX, Ids: ids})
	if err != nil || !peerTrySend(ps.peer, p2p.MsgFetchInvData, data) {
		for i, id := range ids {
			hash := tcommon.Hash(id)
			ps.clearAdvRequestIfSeq(corepb.Inventory_TRX, hash, seqs[i])
			h.clearAdvFetchingIfOwner(hash, ps.peer)
			ps.txCandidates = append(ps.txCandidates, hash)
		}
	}
}

func (h *TronHandler) reassignTxFetches(departed *peerState) {
	if h.pool == nil {
		return
	}
	departed.txFetchMu.Lock()
	pending := departed.txCandidates
	departed.txCandidates = nil
	departed.advReqMu.Lock()
	for hash := range departed.advRequested {
		pending = append(pending, hash)
	}
	departed.advReqMu.Unlock()
	departed.txFetchMu.Unlock()
	if len(pending) == 0 {
		return
	}
	// A sender can reserve after the disconnect snapshot. Clear only
	// that connection's entries once its last queue operation has exited.
	for _, hash := range pending {
		h.clearAdvFetchingIfOwner(hash, departed.peer)
	}
	for _, peer := range h.SyncedPeers() {
		ps := h.lookupPeerState(peer)
		if ps == nil {
			continue
		}
		var alternate []tcommon.Hash
		rest := pending[:0]
		for _, hash := range pending {
			if ps.hasAdvReceived(corepb.Inventory_TRX, hash) {
				alternate = append(alternate, hash)
			} else {
				rest = append(rest, hash)
			}
		}
		if len(alternate) > 0 {
			h.queueTxFetches(ps, alternate)
		}
		pending = rest
		if len(pending) == 0 {
			return
		}
	}
}

func (h *TronHandler) isCanonicalBlockID(blockNum uint64, hash tcommon.Hash) bool {
	if h == nil || h.chain == nil {
		return false
	}
	bid, ok := h.chain.BlockIDByNumber(blockNum)
	return ok && bid.Hash == hash
}

func (h *TronHandler) handleInventory(peer *p2p.Peer, ps *peerState, payload []byte) bool {
	// Capture ingress ordering token at the earliest entry of handleInventory
	// (before decode, rate-limiting, validation, and receive bookkeeping) so a
	// delayed pre-send INV can always be ordered accurately against concurrent
	// hedge dispatch acceptance.
	ingressToken := ps.nextAdvOrderToken()
	inv, err := decodeInventory(payload)
	if err != nil {
		h.rejectBadProtocol(peer, p2p.MsgInventory, err)
		return false
	}
	if len(inv.Ids) == 0 {
		h.rejectBadProtocol(peer, p2p.MsgInventory, fmt.Errorf("empty inventory"))
		return false
	}
	if ps != nil {
		now := time.Now()
		if !ps.inventoryLimits.allow(inv.Type, len(inv.Ids), now.Unix()) {
			h.reportPeerRateLimited(ps, p2p.MsgInventory, now)
			return true
		}
	}
	if err := validateInventoryIDs(inv.Ids); err != nil {
		h.rejectBadProtocol(peer, p2p.MsgInventory, err)
		return false
	}

	// Isolate adv gossip from active sync and from peers currently syncing from us.
	// While syncing (not paused), still observe plausible higher INV(BLOCK) heights
	// so peer head tracking, SyncCandidates, and stall eviction stay fresh without
	// fetching advertised blocks or mutating adv caches.
	if h.syncService != nil && h.syncService.IsPaused() {
		return true
	}
	if ps != nil {
		h.mu.RLock()
		needSync := ps.needSyncFromUs
		h.mu.RUnlock()
		if needSync {
			return true
		}
	}
	if h.syncService != nil && h.syncService.IsSyncing() {
		if inv.Type == corepb.Inventory_BLOCK && ps != nil && h.chain != nil {
			now := time.Now()
			if cur := h.chain.CurrentBlock(); cur != nil {
				curHeadNum := cur.Number()
				maxPlausible := curHeadNum + maxInvHeadAdvance
				if projected := h.syncService.maxPlausibleSyncTarget(now); projected > 0 && projected < maxPlausible {
					maxPlausible = projected
				}
				h.mu.RLock()
				peerHead := ps.headNum
				h.mu.RUnlock()
				var bestInvNum uint64
				var bestInvHash tcommon.Hash
				var sawCanonicalRecent bool
				for _, id := range inv.Ids {
					blockNum := binary.BigEndian.Uint64(id[:8])
					hash := tcommon.BytesToHash(id)
					if blockNum > curHeadNum && (maxPlausible == 0 || blockNum <= maxPlausible) {
						if blockNum > bestInvNum {
							bestInvNum = blockNum
							bestInvHash = hash
						}
					} else if blockNum > 0 && blockNum <= curHeadNum &&
						(blockNum > peerHead || curHeadNum-blockNum <= 8) &&
						h.isCanonicalBlockID(blockNum, hash) {
						sawCanonicalRecent = true
						if blockNum > bestInvNum {
							bestInvNum = blockNum
							bestInvHash = hash
						}
					}
				}
				if bestInvNum > 0 || sawCanonicalRecent {
					ps.recordBlockActivity(now)
					if bestInvNum > 0 {
						h.mu.Lock()
						if bestInvNum > ps.headNum {
							ps.headNum = bestInvNum
							ps.headBlockID = bestInvHash
						}
						h.mu.Unlock()
					}
				}
			}
		}
		return true
	}

	now := time.Now()
	var (
		curHeadNum   uint64
		maxPlausible uint64
	)
	if inv.Type == corepb.Inventory_BLOCK && h.chain != nil {
		if cur := h.chain.CurrentBlock(); cur != nil {
			curHeadNum = cur.Number()
			maxPlausible = curHeadNum + maxInvHeadAdvance
			if h.syncService != nil {
				if projected := h.syncService.maxPlausibleSyncTarget(now); projected > 0 && projected < maxPlausible {
					maxPlausible = projected
				}
			}
		}
	}
	if ps != nil {
		var (
			bestInvNum  uint64
			bestInvHash tcommon.Hash
			sawNewBlock bool
			peerHead    uint64
		)
		if inv.Type == corepb.Inventory_BLOCK {
			h.mu.RLock()
			peerHead = ps.headNum
			h.mu.RUnlock()
		}
		recordOfferHook := h.testBeforeRecordAdvBlockOffer.Load()
		for _, id := range inv.Ids {
			hash := tcommon.BytesToHash(id)
			ps.recordAdvReceive(inv.Type, hash)
			if inv.Type == corepb.Inventory_BLOCK {
				if recordOfferHook != nil && *recordOfferHook != nil {
					(*recordOfferHook)(hash)
				}
				blockNum := binary.BigEndian.Uint64(id[:8])
				plausible := maxPlausible == 0 || blockNum <= maxPlausible
				if plausible {
					ps.recordAdvBlockOfferAtToken(hash, blockNum, now, ingressToken)
					if blockNum > curHeadNum {
						sawNewBlock = true
						if blockNum > bestInvNum {
							bestInvNum = blockNum
							bestInvHash = hash
						}
					} else if blockNum > 0 && h.chain != nil &&
						(blockNum > peerHead || curHeadNum-blockNum <= 8) &&
						h.isCanonicalBlockID(blockNum, hash) {
						// Healthy tip peers announcing a canonical block right
						// after a faster peer imported it (blockNum <= curHeadNum)
						// still prove live tip progress; keep headNum and block
						// activity fresh so silent-peer rotation never evicts them.
						sawNewBlock = true
						if blockNum > bestInvNum {
							bestInvNum = blockNum
							bestInvHash = hash
						}
					}
				} else {
					ps.recordAdvBlockOfferAtToken(hash, 0, now, ingressToken)
				}
			}
		}
		// Match java-tron InventoryMsgHandler: a peer advertising new blocks ahead
		// of our head is alive and at least at that height even if a faster peer
		// won reserveAdvFetch. Keeping headNum and block activity current prevents
		// checkBlockStall from evicting healthy peers and keeps SyncCandidates full.
		if sawNewBlock {
			ps.recordBlockActivity(now)
			if bestInvNum > 0 {
				h.mu.Lock()
				if bestInvNum > ps.headNum {
					ps.headNum = bestInvNum
					ps.headBlockID = bestInvHash
				}
				h.mu.Unlock()
			}
		}
	}
	if inv.Type == corepb.Inventory_TRX {
		if h.relay != nil && h.relay.IsFastForward() {
			// Mirror java-tron AdvService.java:117-119: Fast-Forward relays
			// ignore INV(TRX) to dedicate bandwidth/CPU to SR block relay.
			return true
		}

	}
	// Drop stale inventories for a disconnected/replaced peer rather than
	// bypassing offer ownership or request deduplication.
	if ps == nil {
		return true
	}
	// Filter out items we already have or already reserved for fetch, request the rest.
	var needed [][]byte
	var consumedOffers map[tcommon.Hash]consumedAdvBlockOffer
	var recordedReqSeqs map[tcommon.Hash]uint64
	var trackedInFlight *inFlightNextBlock
	switch inv.Type {
	case corepb.Inventory_BLOCK:
		var nextNum uint64
		var solidNum uint64
		if h.chain != nil {
			if cur := h.chain.CurrentBlock(); cur != nil {
				nextNum = cur.Number() + 1
			}
			if dp := h.chain.DynProps(); dp != nil && dp.LatestSolidifiedBlockNum() > 0 {
				solidNum = uint64(dp.LatestSolidifiedBlockNum())
			}
		}
		offerHook := h.testBeforeBlockOfferClaim.Load()
		reserveHook := h.testAfterBlockReserveBeforeReq.Load()
		for _, id := range inv.Ids {
			hash := tcommon.BytesToHash(id)
			blockNum := binary.BigEndian.Uint64(id[:8])
			if (solidNum > 0 && blockNum <= solidNum) || h.isCanonicalBlockID(blockNum, hash) || h.chain.HasBlockInKhaosDB(hash) {
				continue
			}
			if offerHook != nil && *offerHook != nil {
				(*offerHook)(hash)
			}
			// Atomically verify no live BLOCK request exists and claim this peer's
			// single-use adv block offer under ps.advReqMu -> ps.advBlockMu FIRST
			// so genuinely post-send fresh offers are not consumed while an accepted
			// request is still live, and a concurrent checkHedgedBlockFetch cannot
			// also claim the same offer (java-tron disconnects on duplicate fetch).
			offeredAt, offerGen, hasOffer := ps.consumeAdvBlockOfferIfNoLiveReq(hash)
			if !hasOffer {
				continue
			}
			wantTrack := trackedInFlight == nil && nextNum > 0 && len(id) >= 8 && binary.BigEndian.Uint64(id[:8]) == nextNum
			reserved, fb := h.claimAdvBlockFetchForPeer(hash, nextNum, wantTrack, peer, now)
			if !reserved {
				ps.restoreAdvBlockOfferIfGen(hash, offeredAt, offerGen, now)
				continue
			}
			if reserveHook != nil && *reserveHook != nil {
				(*reserveHook)(hash)
			}
			// Atomically check-and-put per-peer request tracking (matching Java
			// AdvService.java:357-369 / PeerConnection.java:443-449): skip already-
			// outstanding IDs so a failed retry can never erase an earlier request.
			reqSeq, inserted := ps.recordProvisionalAdvBlockRequest(hash, now)
			if !inserted {
				if fb != nil {
					h.rollbackPrimaryTrackedInFlight(fb, peer)
				} else {
					h.clearAdvFetchingIfOwner(hash, peer)
				}
				ps.restoreAdvBlockOfferIfGen(hash, offeredAt, offerGen, now)
				continue
			}
			if fb != nil {
				h.fetchBlockMu.Lock()
				delete(fb.pendingSeqPeers, peer)
				if fb.peerReqSeqs == nil {
					fb.peerReqSeqs = make(map[*p2p.Peer]uint64, 1)
				}
				fb.peerReqSeqs[peer] = reqSeq
				// Only attach to hedgedOriginSeqs when a live origin record
				// exists (hedged or temporarily detached by stopInFlightNextBlock);
				// never recreate an orphan entry after final completion deleted
				// hedgedOriginPeers[hash].
				if len(h.hedgedOriginPeers[hash]) > 0 {
					h.recordHedgedOriginSeqLocked(hash, peer, reqSeq)
				}
				alreadyCompleted := fb.completed
				h.fetchBlockMu.Unlock()
				if alreadyCompleted {
					ps.clearAdvRequestForSeqs(hash, []uint64{reqSeq})
				}
				trackedInFlight = fb
			}
			if consumedOffers == nil {
				consumedOffers = make(map[tcommon.Hash]consumedAdvBlockOffer, len(inv.Ids))
			}
			consumedOffers[hash] = consumedAdvBlockOffer{offeredAt: offeredAt, gen: offerGen}
			if recordedReqSeqs == nil {
				recordedReqSeqs = make(map[tcommon.Hash]uint64, len(inv.Ids))
			}
			recordedReqSeqs[hash] = reqSeq
			needed = append(needed, id)
		}
	case corepb.Inventory_TRX:
		hashes := make([]tcommon.Hash, len(inv.Ids))
		for i, id := range inv.Ids {
			hashes[i] = tcommon.BytesToHash(id)
		}
		h.queueTxFetches(ps, hashes)
		return true
	}

	if len(needed) > 0 {
		rollbackBatch := func() {
			if trackedInFlight != nil {
				h.rollbackPrimaryTrackedInFlight(trackedInFlight, peer)
			}
			restoreAt := time.Now()
			for _, id := range needed {
				hash := tcommon.BytesToHash(id)
				if trackedInFlight == nil || hash != trackedInFlight.hash {
					h.clearAdvFetchingIfOwner(hash, peer)
				}
				reqSeq := recordedReqSeqs[hash]
				if offer, ok := consumedOffers[hash]; ok {
					alreadyHave := h.chain != nil && (h.chain.GetBlockByHash(hash) != nil || h.chain.HasBlockInKhaosDB(hash))
					h.fetchBlockMu.Lock()
					_, inserting := h.insertingAdvBlocks[hash]
					trackedAcquired := trackedInFlight != nil && hash == trackedInFlight.hash && trackedInFlight.acquired
					h.fetchBlockMu.Unlock()
					ps.settleAdvRequestFailed(hash, offer.offeredAt, offer.gen, reqSeq, !alreadyHave && !inserting && !trackedAcquired, restoreAt)
				} else {
					ps.clearAdvRequestIfSeq(inv.Type, hash, reqSeq)
				}
			}
		}
		fetch := &corepb.Inventory{Type: inv.Type, Ids: needed}
		data, err := proto.Marshal(fetch)
		if err != nil {
			rollbackBatch()
			return true
		}
		var (
			sent          bool
			dispatchToken uint64
		)
		if inv.Type == corepb.Inventory_BLOCK {
			sent, dispatchToken = ps.trySendAdvFetchOrdered(peer, data)
		} else {
			sent = peerTrySend(peer, p2p.MsgFetchInvData, data)
		}
		if sent {
			if inv.Type == corepb.Inventory_BLOCK {
				acceptedAt := time.Now()
				for hash, reqSeq := range recordedReqSeqs {
					ps.settleAdvRequestAcceptedAt(hash, reqSeq, dispatchToken, acceptedAt)
				}
			}
			if trackedInFlight != nil {
				h.fetchBlockMu.Lock()
				_, wasProv := trackedInFlight.provisionalPeers[peer]
				delete(trackedInFlight.provisionalPeers, peer)
				if wasProv {
					if trackedInFlight.acceptedPeers == nil {
						trackedInFlight.acceptedPeers = make(map[*p2p.Peer]struct{})
					}
					trackedInFlight.acceptedPeers[peer] = struct{}{}
				}
				h.pruneDetachedInFlightLocked(trackedInFlight)
				if h.inFlightBlock == trackedInFlight && !trackedInFlight.completed && !trackedInFlight.cancelled && len(trackedInFlight.acceptedPeers) >= maxHedgedBlockAttempts {
					trackedInFlight.exhausted = true
					h.inFlightBlock = nil
					h.trackDetachedInFlightLocked(trackedInFlight)
				}
				h.fetchBlockMu.Unlock()
			}
		} else {
			rollbackBatch()
		}
	}
	return true
}

func (h *TronHandler) rollbackPrimaryTrackedInFlight(trackedInFlight *inFlightNextBlock, peer *p2p.Peer) {
	if h == nil || trackedInFlight == nil {
		return
	}
	h.fetchBlockMu.Lock()
	// Always prune failed primary peer from origin-suppression bookkeeping,
	// even if delivery or sync cancellation already detached trackedInFlight.
	_, wasProv := trackedInFlight.provisionalPeers[peer]
	delete(trackedInFlight.provisionalPeers, peer)
	delete(trackedInFlight.acceptedPeers, peer)
	delete(trackedInFlight.peerReqSeqs, peer)
	delete(trackedInFlight.pendingSeqPeers, peer)
	if trackedInFlight.peer == peer {
		trackedInFlight.peer = nil
	}
	h.pruneDetachedInFlightLocked(trackedInFlight)
	_, inserting := h.insertingAdvBlocks[trackedInFlight.hash]
	if peers := h.hedgedOriginPeers[trackedInFlight.hash]; len(peers) > 0 {
		filtered := peers[:0]
		for _, p := range peers {
			if p != peer {
				filtered = append(filtered, p)
			}
		}
		if len(filtered) == 0 {
			delete(h.hedgedOriginPeers, trackedInFlight.hash)
			delete(h.hedgedOriginSeqs, trackedInFlight.hash)
		} else {
			h.hedgedOriginPeers[trackedInFlight.hash] = filtered
			h.removeHedgedOriginPeerSeqLocked(trackedInFlight.hash, peer)
		}
	} else {
		h.removeHedgedOriginPeerSeqLocked(trackedInFlight.hash, peer)
	}
	if entry, ok := h.recentHedgedBlocks[trackedInFlight.hash]; ok {
		delete(entry.peers, peer)
		if len(entry.peers) == 0 {
			delete(h.recentHedgedBlocks, trackedInFlight.hash)
		}
	}
	hedgeSurvives := false
	keepReservation := false
	var survivingPeer *p2p.Peer
	if h.inFlightBlock == trackedInFlight && !trackedInFlight.completed && !trackedInFlight.cancelled {
		if wasProv {
			if trackedInFlight.attempts > 0 {
				trackedInFlight.attempts--
			}
			if trackedInFlight.attempts < maxHedgedBlockAttempts {
				trackedInFlight.exhausted = false
			}
			delete(trackedInFlight.triedPeers, peer.ID())
		}
		if trackedInFlight.peer == peer {
			trackedInFlight.peer = nil
		}
		survivingPeer = h.survivingInFlightPeerLocked(trackedInFlight, trackedInFlight.hash, peer)
		if trackedInFlight.attempts <= 0 || len(trackedInFlight.triedPeers) == 0 || survivingPeer == nil {
			h.inFlightBlock = nil
			delete(h.hedgedOriginPeers, trackedInFlight.hash)
			delete(h.hedgedOriginSeqs, trackedInFlight.hash)
		} else {
			hedgeSurvives = true
		}
	} else if inserting || trackedInFlight.completed {
		keepReservation = true
		survivingPeer = h.survivingInFlightPeerLocked(trackedInFlight, trackedInFlight.hash, peer)
	} else {
		if trackedInFlight.peer == peer {
			trackedInFlight.peer = nil
		}
		if alt := h.survivingInFlightPeerLocked(trackedInFlight, trackedInFlight.hash, peer); alt != nil {
			hedgeSurvives = true
			survivingPeer = alt
		}
	}
	// Update advFetching atomically under h.fetchBlockMu -> h.advFetchingMu (leaf).
	if hedgeSurvives || keepReservation {
		if survivingPeer != nil {
			h.transferAdvFetchingOwner(trackedInFlight.hash, peer, survivingPeer)
		}
	} else {
		h.clearAdvFetchingIfOwner(trackedInFlight.hash, peer)
	}
	h.fetchBlockMu.Unlock()
}

func (h *TronHandler) reserveAdvFetch(hash tcommon.Hash, now time.Time) bool {
	return h.reserveAdvFetchForPeer(hash, "", now)
}

func (h *TronHandler) reserveAdvFetchForPeer(hash tcommon.Hash, peerID string, now time.Time) bool {
	return h.reserveAdvFetchInternal(hash, peerID, nil, now)
}

func (h *TronHandler) reserveAdvFetchForPeerInstance(hash tcommon.Hash, peer *p2p.Peer, now time.Time) bool {
	var peerID string
	if peer != nil {
		peerID = peer.ID()
	}
	return h.reserveAdvFetchInternal(hash, peerID, peer, now)
}

// claimAdvBlockFetchForPeer atomically checks insertingAdvBlocks and active
// live inFlightBlock ownership, reserves advFetching, and (when wantTrack is
// true) installs provisional next-block tracking under h.fetchBlockMu -> h.advFetchingMu (leaf).
func (h *TronHandler) claimAdvBlockFetchForPeer(hash tcommon.Hash, blockNum uint64, wantTrack bool, peer *p2p.Peer, now time.Time) (bool, *inFlightNextBlock) {
	if h == nil {
		return false, nil
	}
	h.fetchBlockMu.Lock()
	if _, inserting := h.insertingAdvBlocks[hash]; inserting {
		h.fetchBlockMu.Unlock()
		return false, nil
	}
	if h.inFlightBlock != nil && h.inFlightBlock.hash == hash && !h.inFlightBlock.completed && !h.inFlightBlock.cancelled &&
		h.survivingInFlightPeerLocked(h.inFlightBlock, hash, nil) != nil {
		h.fetchBlockMu.Unlock()
		return false, nil
	}
	if !h.reserveAdvFetchForPeerInstance(hash, peer, now) {
		h.fetchBlockMu.Unlock()
		return false, nil
	}
	var fb *inFlightNextBlock
	if wantTrack && peer != nil {
		if h.inFlightBlock == nil || (h.inFlightBlock.hash == hash && h.survivingInFlightPeerLocked(h.inFlightBlock, hash, nil) == nil) {
			fb = &inFlightNextBlock{
				hash:             hash,
				num:              blockNum,
				peer:             peer,
				startedAt:        now,
				lastAttempt:      now,
				attempts:         1,
				triedPeers:       map[string]struct{}{peer.ID(): {}},
				provisionalPeers: map[*p2p.Peer]struct{}{peer: {}},
				acceptedPeers:    make(map[*p2p.Peer]struct{}),
				pendingSeqPeers:  map[*p2p.Peer]struct{}{peer: {}},
			}
			h.inFlightBlock = fb
		}
	}
	h.fetchBlockMu.Unlock()
	if fb != nil {
		select {
		case h.hedgeSignal <- struct{}{}:
		default:
		}
	}
	return true, fb
}

// reserveAdvBlockFetchForPeerInstance atomically checks insertingAdvBlocks
// before reserving advFetching under h.fetchBlockMu -> h.advFetchingMu (leaf),
// so long InsertBlock runs (exceeding advFetchingTTL or 2 map rotations) never
// admit duplicate block fetches.
func (h *TronHandler) reserveAdvBlockFetchForPeerInstance(hash tcommon.Hash, peer *p2p.Peer, now time.Time) bool {
	reserved, _ := h.claimAdvBlockFetchForPeer(hash, 0, false, peer, now)
	return reserved
}

func (h *TronHandler) reserveAdvFetchInternal(hash tcommon.Hash, peerID string, peer *p2p.Peer, now time.Time) bool {
	h.advFetchingMu.Lock()
	defer h.advFetchingMu.Unlock()
	if h.advFetchingA == nil {
		h.advFetchingA = make(map[tcommon.Hash]advFetchEntry)
		h.advFetchingB = make(map[tcommon.Hash]advFetchEntry)
	}
	if entry, ok := h.advFetchingA[hash]; ok && now.Before(entry.expiresAt) {
		return false
	}
	if entry, ok := h.advFetchingB[hash]; ok && now.Before(entry.expiresAt) {
		return false
	}
	if len(h.advFetchingA) >= advFetchingMaxSize {
		h.advFetchingB = h.advFetchingA
		h.advFetchingA = make(map[tcommon.Hash]advFetchEntry)
	}
	h.advFetchingA[hash] = advFetchEntry{expiresAt: now.Add(advFetchingTTL), peerID: peerID, peer: peer}
	return true
}

func (h *TronHandler) clearAdvFetching(hash tcommon.Hash) {
	h.advFetchingMu.Lock()
	delete(h.advFetchingA, hash)
	delete(h.advFetchingB, hash)
	h.advFetchingMu.Unlock()
}

func (h *TronHandler) clearAdvFetchingForPeer(peerID string) {
	if peerID == "" {
		return
	}
	h.advFetchingMu.Lock()
	for hash, entry := range h.advFetchingA {
		if entry.peerID == peerID {
			delete(h.advFetchingA, hash)
		}
	}
	for hash, entry := range h.advFetchingB {
		if entry.peerID == peerID {
			delete(h.advFetchingB, hash)
		}
	}
	h.advFetchingMu.Unlock()
}

func (h *TronHandler) clearAdvFetchingForPeerOwned(peer *p2p.Peer) {
	if peer == nil {
		return
	}
	peerID := peer.ID()
	allowFallback := true
	if peerID != "" {
		h.mu.RLock()
		if cur := h.peers[peerID]; cur != nil && cur.peer != peer {
			allowFallback = false
		}
		h.mu.RUnlock()
	}
	// Atomically read surviving hedge/insert protection and update advFetching
	// under h.fetchBlockMu -> h.advFetchingMu (leaf).
	h.fetchBlockMu.Lock()
	var transfers map[tcommon.Hash]*p2p.Peer
	var inserting map[tcommon.Hash]struct{}
	if len(h.insertingAdvBlocks) > 0 {
		inserting = make(map[tcommon.Hash]struct{}, len(h.insertingAdvBlocks))
		for hash := range h.insertingAdvBlocks {
			inserting[hash] = struct{}{}
		}
	}
	if fb := h.inFlightBlock; fb != nil {
		if alt := h.survivingInFlightPeerLocked(fb, fb.hash, peer); alt != nil {
			transfers = map[tcommon.Hash]*p2p.Peer{fb.hash: alt}
		}
	}
	for hash, peers := range h.hedgedOriginPeers {
		if _, exists := transfers[hash]; exists {
			continue
		}
		for _, p := range peers {
			if p != nil && p != peer {
				if transfers == nil {
					transfers = make(map[tcommon.Hash]*p2p.Peer)
				}
				transfers[hash] = p
				break
			}
		}
	}
	h.clearOrTransferAdvFetchingForPeerInstance(peer, allowFallback, transfers, inserting)
	h.fetchBlockMu.Unlock()
}

func (h *TronHandler) clearAdvFetchingIfOwner(hash tcommon.Hash, owner *p2p.Peer) {
	if h == nil {
		return
	}
	h.advFetchingMu.Lock()
	if entry, ok := h.advFetchingA[hash]; ok && (entry.peer == owner || (entry.peer == nil && owner != nil && (entry.peerID == "" || entry.peerID == owner.ID()))) {
		delete(h.advFetchingA, hash)
	}
	if entry, ok := h.advFetchingB[hash]; ok && (entry.peer == owner || (entry.peer == nil && owner != nil && (entry.peerID == "" || entry.peerID == owner.ID()))) {
		delete(h.advFetchingB, hash)
	}
	h.advFetchingMu.Unlock()
}

// ensureAdvFetchingForPeerLocked ensures hash has a live advFetching owner
// (rebinding if an existing unexpired entry points to a non-live/dead peer).
// Caller holds h.fetchBlockMu; acquires leaf h.advFetchingMu.
func (h *TronHandler) ensureAdvFetchingForPeerLocked(fb *inFlightNextBlock, hash tcommon.Hash, peer *p2p.Peer, now time.Time) {
	if h == nil || peer == nil {
		return
	}
	h.advFetchingMu.Lock()
	if h.advFetchingA == nil {
		h.advFetchingA = make(map[tcommon.Hash]advFetchEntry)
		h.advFetchingB = make(map[tcommon.Hash]advFetchEntry)
	}
	if entry, ok := h.advFetchingA[hash]; ok && now.Before(entry.expiresAt) {
		if !h.isLiveInFlightPeerLocked(fb, hash, entry.peer) {
			entry.peer = peer
			entry.peerID = peer.ID()
			entry.expiresAt = now.Add(advFetchingTTL)
			h.advFetchingA[hash] = entry
		}
		h.advFetchingMu.Unlock()
		return
	}
	if entry, ok := h.advFetchingB[hash]; ok && now.Before(entry.expiresAt) {
		if !h.isLiveInFlightPeerLocked(fb, hash, entry.peer) {
			entry.peer = peer
			entry.peerID = peer.ID()
			entry.expiresAt = now.Add(advFetchingTTL)
			h.advFetchingB[hash] = entry
		}
		h.advFetchingMu.Unlock()
		return
	}
	if len(h.advFetchingA) >= advFetchingMaxSize {
		h.advFetchingB = h.advFetchingA
		h.advFetchingA = make(map[tcommon.Hash]advFetchEntry)
	}
	h.advFetchingA[hash] = advFetchEntry{expiresAt: now.Add(advFetchingTTL), peerID: peer.ID(), peer: peer}
	h.advFetchingMu.Unlock()
}

func (h *TronHandler) transferAdvFetchingOwner(hash tcommon.Hash, fromPeer, toPeer *p2p.Peer) {
	if h == nil || toPeer == nil {
		return
	}
	h.advFetchingMu.Lock()
	if entry, ok := h.advFetchingA[hash]; ok && (fromPeer == nil || entry.peer == fromPeer || entry.peer == nil) {
		entry.peer = toPeer
		entry.peerID = toPeer.ID()
		h.advFetchingA[hash] = entry
	}
	if entry, ok := h.advFetchingB[hash]; ok && (fromPeer == nil || entry.peer == fromPeer || entry.peer == nil) {
		entry.peer = toPeer
		entry.peerID = toPeer.ID()
		h.advFetchingB[hash] = entry
	}
	h.advFetchingMu.Unlock()
}

func (h *TronHandler) clearAdvFetchingForPeerInstance(peer *p2p.Peer, allowPeerIDFallback bool) {
	h.clearOrTransferAdvFetchingForPeerInstance(peer, allowPeerIDFallback, nil, nil)
}

func (h *TronHandler) clearOrTransferAdvFetchingForPeerInstance(peer *p2p.Peer, allowPeerIDFallback bool, transfers map[tcommon.Hash]*p2p.Peer, inserting map[tcommon.Hash]struct{}) {
	if peer == nil {
		return
	}
	peerID := peer.ID()
	h.advFetchingMu.Lock()
	for hash, entry := range h.advFetchingA {
		matches := (entry.peer != nil && entry.peer == peer) || (entry.peer == nil && allowPeerIDFallback && peerID != "" && entry.peerID == peerID)
		if !matches {
			continue
		}
		if alt := transfers[hash]; alt != nil && alt != peer {
			entry.peer = alt
			entry.peerID = alt.ID()
			h.advFetchingA[hash] = entry
		} else if _, isIns := inserting[hash]; isIns {
			entry.peer = nil
			entry.peerID = ""
			h.advFetchingA[hash] = entry
		} else {
			delete(h.advFetchingA, hash)
		}
	}
	for hash, entry := range h.advFetchingB {
		matches := (entry.peer != nil && entry.peer == peer) || (entry.peer == nil && allowPeerIDFallback && peerID != "" && entry.peerID == peerID)
		if !matches {
			continue
		}
		if alt := transfers[hash]; alt != nil && alt != peer {
			entry.peer = alt
			entry.peerID = alt.ID()
			h.advFetchingB[hash] = entry
		} else if _, isIns := inserting[hash]; isIns {
			entry.peer = nil
			entry.peerID = ""
			h.advFetchingB[hash] = entry
		} else {
			delete(h.advFetchingB, hash)
		}
	}
	h.advFetchingMu.Unlock()
}
