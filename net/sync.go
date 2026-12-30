package net

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/metrics"
	tcommon "github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/crypto/pq"
	tsync "github.com/tronprotocol/go-tron/net/sync"
	syncdl "github.com/tronprotocol/go-tron/net/sync/downloader"
	"github.com/tronprotocol/go-tron/p2p"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Slice 1 of the SyncService refactor moved these tunables into
// net/sync/constants.go. The lowercase aliases here keep call sites and
// tests under net/ untouched until Slice 6 deletes net/sync.go entirely;
// at that point every remaining reference moves to tsync.* directly.
const (
	maxChainInventorySize         = tsync.MaxChainInventorySize
	maxFetchBatch                 = tsync.MaxFetchBatch
	maxSyncImportBatch            = tsync.MaxImportBatch
	maxStagedImportBatch          = tsync.MaxStagedImportBatch
	maxParallelSyncPeers          = tsync.MaxParallelSyncPeers
	minFetchRequestInterval       = tsync.MinFetchRequestInterval
	maxBufferedRunaheadBlocks     = tsync.MaxBufferedRunaheadBlocks
	maxBufferedRunaheadBytes      = tsync.MaxBufferedRunaheadBytes
	resumeBufferedRunaheadBytes   = tsync.ResumeBufferedRunaheadBytes
	alwaysFetchRunaheadBlocks     = tsync.AlwaysFetchRunaheadBlocks
	peerJoinAttemptInterval       = 2 * time.Second
	peerRangeSummaryInterval      = time.Minute
	peerDisconnectSummaryInterval = time.Minute
	syncProgressMinETACoverage    = 80.0
	syncTargetFutureAllowance     = time.Hour
	syncChainRequestTimeout       = 10 * time.Second // java-tron #7000
)

type syncPeerState struct {
	peer *p2p.Peer

	fetchList []types.BlockID
	remainNum int64

	inflight   int
	pending    map[tcommon.Hash]uint64
	pendingIDs map[tcommon.Hash]types.BlockID

	// requestedHashes mirrors java-tron's syncBlockIdCache rule: never ask the
	// same peer for the same block hash twice, even after a timeout.
	requestedHashes  map[tcommon.Hash]uint64
	advertisedHashes map[tcommon.Hash]struct{}

	lastInventoryNum uint64
	minFetchNum      uint64

	fetchSeq             uint64
	fetchReqSeq          uint64
	pendingReqSeq        map[tcommon.Hash]uint64
	fetchTimer           *time.Timer
	fetchDeadline        time.Time
	fetchHardDeadline    time.Time
	delaySeq             uint64
	fetchDelayTimer      *time.Timer
	nextFetchAt          time.Time
	chainRequested       bool
	chainSeq             uint64
	chainRequestHead     uint64
	chainRequestAt       time.Time
	chainRequestSummary  map[tcommon.Hash]struct{}
	initialSyncRequested bool
	inventoryResponses   uint64
	blocksReceived       uint64
	done                 bool

	batchStartedAt      time.Time
	batchFirstRecvAt    time.Time
	batchLastProgressAt time.Time
	batchRequestCount   int
	batchReceivedCount  int
	batchDeliveredBytes int64
	batchHedgedBy       map[string]struct{}
	batchStragglerNoted bool
	lastFetchSentAt     time.Time
	remoteResidualUntil time.Time
}

type syncHedgeBatch struct {
	id              uint64
	sessionGen      uint64
	primaryPeerID   string
	primaryReqSeq   uint64
	hedgePeer       *p2p.Peer
	hedgePeerID     string
	plannedAt       time.Time
	sentAt          time.Time
	prevNextFetchAt time.Time
	firstRecvAt     time.Time
	lastRecvAt      time.Time
	verifiedBlocks  int
	verifiedBytes   int64
	batchStart      uint64
	batchEnd        uint64
	pending         map[tcommon.Hash]types.BlockID
	expectedByNum   map[uint64]tcommon.Hash
	addedRequested  []tcommon.Hash
	dispatched      bool
}

type lateSyncDupKey struct {
	peerID string
	hash   tcommon.Hash
}

const (
	maxLateHedgeDuplicates = 8192
	lateHedgeDuplicateTTL  = 60 * time.Second
)

type bufferedForkBlock struct {
	block     *types.Block
	peer      *p2p.Peer
	sizeBytes int64
}

const (
	maxBufferedForkBlocks     = 1024
	maxBufferedForkBlockBytes = 64 << 20
)

type outboundSyncRequest struct {
	peer       *p2p.Peer
	peerState  *syncPeerState
	sessionGen uint64
	reqSeq     uint64
	blocks     []types.BlockID
	chain      bool
	hedge      *syncHedgeBatch
}

type stagingReservation struct {
	hash       tcommon.Hash
	sessionGen uint64
	opToken    uint64
}

type observedSyncStageRow struct {
	row   rawdb.StageProgress
	exist bool
}

type stagedDiskEntry struct {
	hash       tcommon.Hash
	sessionGen uint64
	opToken    uint64
	preserved  bool
}

type deferredSyncStartup struct {
	peer   *p2p.Peer
	reason string
}

type startSyncOutcome uint8

const (
	startSyncRejected startSyncOutcome = iota
	startSyncStarted
	startSyncDeferred
)

const (
	maxDeferredSyncStartups       = maxParallelSyncPeers * 2
	maxRetiredIndeterminateHedges = 256
)

type retiredIndeterminateHedge struct {
	id         types.BlockID
	raw        []byte
	senderPeer *p2p.Peer
	senderID   string
}

// SyncService handles the block sync protocol.
type SyncService struct {
	applyTarget *atomic.Pointer[SyncService]
	applyCancel func()
	chain       *core.BlockChain
	handler     *TronHandler

	// Immutable snapshot of chain.PipelinedCommitDepth() captured at service
	// construction (SetAsyncCommit must only be called before insertion starts).
	// Avoids racing core.BlockChain.switchFork's temporary bc.asyncCommit toggle
	// on concurrent drain passes.
	pipelinedCommitDepth int

	stopAtHeight     atomic.Uint64
	stopAtConfigured atomic.Bool

	initStartMu sync.Mutex // outermost startup mutex: initStartMu -> insertSessionGate.RLock() -> ss.mu -> {drainMu, stageDiskMu}

	drainMu                       sync.Mutex
	drainCond                     *sync.Cond
	draining                      bool
	drainAgain                    bool
	deferredStartups              []deferredSyncStartup
	deferredStartupFallbackNeeded bool
	started                       atomic.Bool
	drainWakeCh                   chan struct{}
	drainStopCh                   chan struct{}
	drainStopMu                   sync.Mutex
	drainLoopWG                   sync.WaitGroup
	stopping                      atomic.Bool

	mu               sync.Mutex
	syncing          atomic.Bool
	sessionGen       uint64
	sessionGenAtomic atomic.Uint64
	sessionStartHead uint64
	sessionReason    string
	startupPruned    int
	syncPeer         *p2p.Peer
	fetchList        []types.BlockID // blocks to fetch from peer
	remainNum        int64
	inflight         int // blocks requested but not yet received in the current batch
	pending          map[tcommon.Hash]uint64
	fetchSeq         uint64      // incremented on each fetch batch and on block receipt
	fetchTimer       *time.Timer // fires if no block arrives within fetchTimeout

	// fetchTimeout is this service's block-fetch deadline, copied from
	// tsync.SyncFetchTimeout at construction. The timer goroutine reads it
	// (armPeerFetchTimerLocked / onFetchTimeout) without ss.mu held, so it
	// must stay a per-instance value: tests override it before sync starts
	// rather than mutating the shared package global from a defer.
	fetchTimeout time.Duration

	peers                      map[string]*syncPeerState
	requested                  map[tcommon.Hash]string
	retryList                  []types.BlockID
	activeHedges               map[uint64]*syncHedgeBatch
	retiredIndeterminateHedges map[tcommon.Hash]retiredIndeterminateHedge
	nextHedgeID                uint64
	hedgeTimer                 *time.Timer
	hedgeTimerDeadline         time.Time
	hedgeSeq                   uint64

	scheduler          atomic.Pointer[tsync.PeerScheduler]
	observedBlockBytes atomic.Int64
	hedgesTriggered    atomic.Uint64
	hedgesWon          atomic.Uint64
	hedgesRejected     atomic.Uint64
	lateHedgeMu        sync.Mutex
	lateHedgeAllowed   map[lateSyncDupKey]time.Time

	blockBuffer  map[uint64]syncdl.BufferedBlock
	bufferedHash map[tcommon.Hash]struct{}
	// stagingNum / stagingHash reserve fetched block slots while Pebble staging
	// I/O executes off ss.mu (serialized by stageDiskMu) so IsSyncing() and
	// peer handlers never block on disk stalls.
	stagingNum  map[uint64]stagingReservation
	stagingHash map[tcommon.Hash]stagingReservation
	nextStageOp uint64
	// stageDiskMu is a service-level leaf mutex serializing all staged-body
	// Pebble mutations and disk ownership tracking across sessions. Callers
	// holding stageDiskMu MUST NEVER acquire any SyncService, BlockChain,
	// Block (e.g. Block.Hash()/hashMu), PauseGate, or handler mutexes; only
	// standard underlying ethdb/Pebble storage synchronization and lock-free
	// atomics (HeadStateSeq(), CurrentBlock().Number(), pause.Paused()) are
	// permitted.
	stageDiskMu                        sync.Mutex
	preserveStagedOnStop               atomic.Bool
	sessionReconciled                  atomic.Bool
	preserveEpoch                      uint64
	recoveryPreserveGen                uint64
	recoveryPreserveEpoch              uint64
	stagedDiskOwner                    map[uint64]stagedDiskEntry
	pendingAsyncDeletes                map[uint64]map[tcommon.Hash]struct{}
	pendingAsyncDeleteCount            int
	pendingAsyncReserved               map[uint64]map[tcommon.Hash]struct{}
	pendingAsyncReservedUnique         int
	pendingAsyncDrainSlotReserve       int
	pendingAsyncDeleteEpoch            uint64
	unresolvedHandoffDeletes           map[uint64]map[tcommon.Hash]bool
	unresolvedHandoffDeleteCount       int
	ordinaryPruneRetries               map[uint64]map[tcommon.Hash]struct{}
	supersededPendingDeletes           map[uint64]map[tcommon.Hash]struct{}
	handoffUnresolvedDiag              map[uint64]tcommon.Hash
	handoffReconcileNeeded             bool
	handoffCommittedNum                uint64
	handoffCommittedHash               tcommon.Hash
	handoffProvenTargets               map[uint64]tcommon.Hash
	handoffDeferredTargets             map[uint64]tcommon.Hash
	handoffInconclusiveRetries         int
	handoffBlockRetries                int
	handoffRepairBlockRetries          int
	handoffUnresolvedDiagBlockRetries  int
	handoffRepairSyncRowsNeeded        bool
	handoffPreOverlapRows              [4]observedSyncStageRow
	handoffPreOverlapValid             bool
	oddGenDrainRetryArmed              atomic.Bool
	oddGenDrainRetryMu                 sync.Mutex
	oddGenDrainRetryTimer              *time.Timer
	oddGenDrainRetrySeq                uint64
	testDelayedDrainDelay              atomic.Int64
	testOnDelayedDrainCallback         atomic.Pointer[func()]
	testLastSplitCombinedLen           atomic.Int64
	testBeforeReleaseStageDiskLock     atomic.Pointer[func()]
	pendingChainProbes                 map[*p2p.Peer]pendingChainProbe
	nextChainProbeSeq                  uint64
	peerRemoteSyncTip                  map[*p2p.Peer]uint64
	testStageBodyHook                  atomic.Pointer[func(uint64)]
	testAfterStageBodyHook             atomic.Pointer[func(uint64)]
	testInStartupRestore               atomic.Pointer[func()]
	testBeforeInitClearPreserve        atomic.Pointer[func()]
	testBeforeInitActivate             atomic.Pointer[func()]
	testBeforeSetStopHeightLock        atomic.Pointer[func()]
	testAfterForkDrainScan             atomic.Pointer[func()]
	testBeforeFinishWait               atomic.Pointer[func()]
	testBeforeDecodeCommit             atomic.Pointer[func()]
	testAfterDecodeCommitErr           atomic.Pointer[func()]
	testAfterDrainCommitFinish         atomic.Pointer[func()]
	testBeforeStartSyncLock            atomic.Pointer[func()]
	testBeforeStartupBeginSession      atomic.Pointer[func()]
	testAfterStartSyncUnlock           atomic.Pointer[func()]
	testBeforeStartOpWait              atomic.Pointer[func()]
	testBeforeTimerWait                atomic.Pointer[func()]
	testAfterTimerWait                 atomic.Pointer[func()]
	testBeforeStagePauseLocked         atomic.Pointer[func()]
	testBeforeOverflowPauseLock        atomic.Pointer[func()]
	testBeforeFlushAsyncDeletes        atomic.Pointer[func()]
	testAfterFlushAsyncDeletes         atomic.Pointer[func()]
	testBeforeEmptyDrainFinish         atomic.Pointer[func()]
	testBeforeDeepSyncSession          atomic.Pointer[func()]
	testBeforeShallowSyncSession       atomic.Pointer[func()]
	testBeforeImportBatch              atomic.Pointer[func()]
	testBeforeReleaseImporting         atomic.Pointer[func()]
	testOnImportBatchErr               atomic.Pointer[func(uint64, error)]
	testOnFinishDeferredByHandoff      atomic.Pointer[func()]
	testAfterDeferredStartupReturn     atomic.Pointer[func(*p2p.Peer, startSyncOutcome)]
	testDuringSupersededReleaseOffLock atomic.Pointer[func()]
	testAfterPrunedStaleClassify       atomic.Pointer[func()]
	testBeforeStaleOverflowRevalidate  atomic.Pointer[func()]
	testMidHandoffRowValidate          atomic.Pointer[func(rawdb.StageID)]
	testAfterHandoffReconcile          atomic.Pointer[func()]
	testAfterSplitAsyncDeletes         atomic.Pointer[func()]
	testBeforeProbeRetire              atomic.Pointer[func(*p2p.Peer)]
	testNow                            atomic.Pointer[func() time.Time]
	// importingHash belongs to the sole local drain, not to a peer session.
	// A decoded batch releases its raw buffer before execution; retain exact
	// hash ownership until the insertion session's final commit barrier. Peer
	// failover may reset the network session while that batch is still running.
	// Values contain heights only, never raw bodies or decoded object graphs.
	importingHash map[tcommon.Hash]uint64
	blockPath     syncdl.BlockPath
	bufferedBytes int64
	// fetchBackpressured is a service-wide hysteresis gate. The older per-ID
	// byte check still admitted a near-tip strip independently on every peer;
	// under dense historical blocks that allowed dozens of peers to keep a
	// multi-gigabyte raw buffer full. Once the high-water mark is crossed, only
	// one peer at a time may refill that anti-starvation strip until the buffer
	// drains below the low-water mark.
	fetchBackpressured bool
	targetHeadNum      atomic.Uint64
	// syncedTipNum is the drain cursor: the highest block this session has
	// popped for import. Under async-commit depth>2 the committed CurrentBlock
	// lags the applied tip by up to the pipeline depth, so popping from
	// CurrentBlock+1 would re-target an already-imported (and deleted) buffer
	// entry and break the drain after every batch. Tracking the cursor lets the
	// drain pop the whole buffered run in one pass. Equals CurrentBlock when
	// async commit is off (the production default), so that path is unchanged.
	syncedTipNum uint64

	// Sticky pause set on any InsertBlock failure during sync. Once set,
	// StartSync / checkIsolation / tryFindSyncPeer all short-circuit; the
	// SyncBlockChain handler still serves outbound peers. The peer that
	// delivered the bad block is NOT disconnected — gtron is the more
	// likely culprit than a peer (re-impl racing toward parity), so we keep
	// the connection so the operator can diagnose without losing peer
	// state. Cleared only by process restart. The gate owns its own
	// mutex; lock order is always ss.mu (outer) → pause.mu (inner) when
	// both are held. Read sites (onPeerFetchReady, drainBufferedBlocks,
	// shouldFinishLocked) hold ss.mu and then call Paused(); Enter is
	// called outside ss.mu so write paths never nest.
	pause *tsync.PauseGate

	// stats accumulates per-window throughput counters used for the compact
	// "Sync import progress" line. Owns its own mutex; lock
	// order is ss.mu (outer) → stats.mu (inner) when both are held.
	// onApplyStats is the only writer that does NOT also hold ss.mu —
	// stats.mu serializes its own state so the off-sync producer path
	// is safe.
	stats *tsync.Stats

	importBatchSize     int
	backpressure        atomic.Pointer[syncBackpressure]
	backpressureStarted atomic.Bool

	// watchdog runs the periodic isolation check. Owns its own goroutine
	// and ticker; Start/Stop fan-out launches and joins it.
	watchdog *tsync.Watchdog

	progressMu       sync.Mutex
	progressStop     chan struct{}
	progressWG       sync.WaitGroup
	inventoryStageMu sync.Mutex

	stalledFetchLogMu sync.Mutex
	stalledFetchLog   stalledFetchRecoveryLogState

	bufferWait syncdl.BufferWaitTracker

	lastPeerJoinAttempt time.Time
	recentChainReqPeers map[*p2p.Peer]time.Time

	peerRangeRejects               atomic.Uint64
	lastPeerRangeSummary           atomic.Int64
	unresponsivePeerDisconnects    atomic.Uint64
	lastPeerDisconnectSummary      atomic.Int64
	dishonestPeerDisconnects       atomic.Uint64
	lastDishonestDisconnectSummary atomic.Int64

	// completeHooks run after a successful sync session has been reset. Hooks
	// must return promptly; they are intended for non-blocking stage wakeups.
	completeHooks []func()

	// forkMu guards forkBlocks: sync blocks fetched at heights in
	// (localSolid, localHead] whose hash differs from our canonical block
	// (minority-fork recovery ancestors). Feeding them into KhaosDB in parent
	// order allows the heavier competing branch to trigger switchFork cleanly.
	// forkDrainMu serializes drainSyncForkBlocks() across the async
	// triggerForkBlockDrain worker and synchronous drainBufferedBlocksOnce
	// callers so an in-flight InsertBlock on a fork ancestor cannot be mistaken
	// for zero progress and trigger resetIfWedgedIdleSession -> clear(forkBlocks).
	forkMu            sync.Mutex
	forkDrainMu       sync.Mutex
	forkBlocks        map[tcommon.Hash]bufferedForkBlock
	forkBlockBytes    int64
	forkDrainRunning  bool
	forkDrainPending  bool
	forkDrainWG       sync.WaitGroup
	forkAdmittedCount atomic.Uint64
	forkWaitID        types.BlockID // guarded by mu, decoded suffix owned by forkBlocks
	forkAdmitInFlight atomic.Int32

	// timerMu / timerWG track active time.AfterFunc callbacks so Stop() waits
	// for every fired fetch/delay callback before teardown continues.
	timerMu sync.Mutex
	timerWG sync.WaitGroup

	// startOpMu / startOpWG track admitted StartSyncWithReason calls through
	// their final dispatch so Stop() joins all in-flight sync starts before
	// teardown finishes.
	startOpMu sync.Mutex
	startOpWG sync.WaitGroup

	// lifecycleMu serializes Start() and Stop() so a concurrent Start() cannot
	// clear stopping and register a new drainWorkerLoop goroutine while Stop()
	// is waiting on drainLoopWG. Never acquired by any worker Stop() joins.
	lifecycleMu sync.Mutex

	// finishMu / finishWG serialize asynchronous finishSync execution off
	// peer.readLoop and let Stop() join any in-flight finish worker.
	finishMu      sync.Mutex
	finishRunning bool
	finishPending bool
	finishGen     uint64
	finishWG      sync.WaitGroup
}

const (
	// A deep async InsertSession normally spans every locally available chunk.
	// Rotate periodically so deep async sessions settle staged-body deletes and
	// release writer scopes cleanly while still reusing one executor across dozens
	// of 100-block chunks.
	syncSessionRotateBlocks = 4096
	// Bound retained async staged-block delete retries across rotations so
	// persistent storage failures pause sync instead of growing RAM unboundedly.
	maxPendingAsyncStagedDeletes = syncSessionRotateBlocks * 2
)

type pendingChainProbe struct {
	count      int
	seq        uint64
	expiresAt  time.Time
	timer      *time.Timer
	retiring   bool
	adoptable  bool
	reqHead    uint64
	sentAt     time.Time
	reqSummary map[tcommon.Hash]struct{}
}

var (
	signatureLookaheadBatchesCounter      = metrics.NewRegisteredCounter("sync/signature_lookahead/batches", nil)
	signatureLookaheadDecodeNanosCounter  = metrics.NewRegisteredCounter("sync/signature_lookahead/decode_nanos", nil)
	signatureLookaheadReusedCounter       = metrics.NewRegisteredCounter("sync/signature_lookahead/reused", nil)
	signatureLookaheadDiscardedCounter    = metrics.NewRegisteredCounter("sync/signature_lookahead/discarded", nil)
	signatureLookaheadMismatchedCounter   = metrics.NewRegisteredCounter("sync/signature_lookahead/mismatched", nil)
	signatureLookaheadReadyCounter        = metrics.NewRegisteredCounter("sync/signature_lookahead/ready_at_import", nil)
	signatureLookaheadPendingCounter      = metrics.NewRegisteredCounter("sync/signature_lookahead/pending_at_import", nil)
	signatureLookaheadLeadNanosCounter    = metrics.NewRegisteredCounter("sync/signature_lookahead/lead_nanos", nil)
	signatureLookaheadOverlapNanosCounter = metrics.NewRegisteredCounter("sync/signature_lookahead/overlap_after_import_start_nanos", nil)
	// Duplicate counters count observations at each filter, not unique blocks
	// or requests sent on the wire; repeated scheduler checks can count again.
	importOwnedBlocksGauge          = metrics.NewRegisteredGauge("sync/import/owned_blocks", nil)
	importDuplicateInventoryCounter = metrics.NewRegisteredCounter("sync/import/duplicate_inventory", nil)
	importDuplicateFetchCounter     = metrics.NewRegisteredCounter("sync/import/duplicate_fetch", nil)
	importDuplicateBodyCounter      = metrics.NewRegisteredCounter("sync/import/duplicate_body", nil)
	importRestoredDuplicatesCounter = metrics.NewRegisteredCounter("sync/import/restored_duplicates", nil)
)

// chainStatusAdapter adapts *core.BlockChain to tsync.ChainStatus by adding
// a CurrentBlockNum accessor that unwraps CurrentBlock().Number() — keeps
// net/sync free of core/types imports.
type chainStatusAdapter struct{ chain *core.BlockChain }

func (a chainStatusAdapter) LastInsertTime() time.Time { return a.chain.LastInsertTime() }
func (a chainStatusAdapter) CurrentBlockNum() uint64   { return a.chain.CurrentBlock().Number() }

// NewSyncService creates a new sync service.
func NewSyncService(chain *core.BlockChain, handler *TronHandler) *SyncService {
	ss := &SyncService{
		chain:           chain,
		handler:         handler,
		pause:           tsync.NewPauseGate(),
		stats:           tsync.NewStats(),
		fetchTimeout:    tsync.SyncFetchTimeout,
		importBatchSize: maxSyncImportBatch,
		drainWakeCh:     make(chan struct{}, 1),
	}
	if handler != nil {
		ss.scheduler.Store(handler.SyncScheduler())
	} else {
		ss.scheduler.Store(tsync.NewPeerScheduler())
	}
	if chain != nil {
		ss.pipelinedCommitDepth = chain.PipelinedCommitDepth()
	}
	ss.drainCond = sync.NewCond(&ss.drainMu)
	ss.watchdog = tsync.NewWatchdog(
		chainStatusAdapter{chain: chain},
		watchdogPeerSource{handler: handler},
		ss.pause,
		ss,
		ss.logWatchdogPoll,
	)
	// Subscribe to per-block phase breakdowns so the throttled "Imported chain
	// segment" line can show validate/execute/maintenance/stateCommit/dpUpdate/
	// persist/hooks alongside the existing execElapsed total.
	// Only the detachable slot is retained by the append-only hook API.
	target := new(atomic.Pointer[SyncService])
	ss.applyTarget = target
	target.Store(ss)
	if chain != nil {
		ss.applyCancel = chain.AddApplyStatsHookWithCancel(func(block *types.Block, stats core.ApplyStats) {
			if service := target.Load(); service != nil {
				service.onApplyStats(block, stats)
			}
		})
	}
	return ss
}

// AddSyncCompleteHook registers a callback invoked after every completed sync
// session has cleared its staged-body and in-memory tracking state. The hook
// runs without ss.mu held and must return promptly.
func (ss *SyncService) AddSyncCompleteHook(hook func()) {
	if ss == nil || hook == nil {
		return
	}
	ss.mu.Lock()
	ss.completeHooks = append(ss.completeHooks, hook)
	ss.mu.Unlock()
}

func (ss *SyncService) notifySyncComplete() {
	ss.mu.Lock()
	hooks := append([]func(){}, ss.completeHooks...)
	ss.mu.Unlock()
	for _, hook := range hooks {
		hook()
	}
}

// SetImportBatchSize changes the local staged-body import chunk. It never
// changes the java-tron-compatible FETCH_INV_DATA request size; it only bounds
// how many already staged bodies are decoded/executed in one local range pass.
func (ss *SyncService) SetImportBatchSize(size int) error {
	if ss == nil {
		return fmt.Errorf("nil sync service")
	}
	if size <= 0 {
		return fmt.Errorf("sync import batch must be >= 1")
	}
	if size > maxStagedImportBatch {
		return fmt.Errorf("sync import batch %d exceeds staged import batch cap %d", size, maxStagedImportBatch)
	}
	ss.mu.Lock()
	ss.importBatchSize = size
	ss.mu.Unlock()
	return nil
}

// watchdogPeerSource adapts a possibly-nil *TronHandler to tsync.PeerSource;
// when handler is nil (unit-test scaffold) the adapter reports no peers so
// checkIsolation short-circuits without dereferencing.
type watchdogPeerSource struct{ handler *TronHandler }

func (w watchdogPeerSource) BestSyncCandidate(exclude *p2p.Peer) *p2p.Peer {
	if w.handler == nil {
		return nil
	}
	return w.handler.BestSyncCandidate(exclude)
}

func (w watchdogPeerSource) HandshakedPeers() []*p2p.Peer {
	if w.handler == nil {
		return nil
	}
	return w.handler.FallbackSyncCandidates()
}

func (ss *SyncService) logWatchdogPoll(peer *p2p.Peer, head uint64, stalledFor time.Duration) {
	var peerHead uint64
	if ss != nil && ss.handler != nil {
		peerHead = ss.handler.PeerHead(peer)
	}
	watchdogLogWithPeerHead(peer, head, peerHead, stalledFor)
}

func watchdogLog(peer *p2p.Peer, head uint64, stalledFor time.Duration) {
	watchdogLogWithPeerHead(peer, head, 0, stalledFor)
}

func watchdogLogWithPeerHead(peer *p2p.Peer, head, peerHead uint64, stalledFor time.Duration) {
	fields := []any{
		"peer", peer.ID(),
		"head", head,
	}
	if peerHead > 0 {
		fields = append(fields, "peerHead", peerHead)
	}
	fields = append(fields, "stalledFor", gtronlog.Duration(stalledFor))
	syncLog.Info("Polling peer (chain stalled)", fields...)
}

// onApplyStats folds one block's execution telemetry into the rolling window.
// Fires synchronously from applyBlock on the importing
// goroutine — during sync that is drainBufferedBlocks; during normal
// operation it is the broadcast/producer path. Stats owns its own mutex
// so no ss.mu acquisition here; this matters because the producer path
// may invoke applyBlock from a goroutine that already holds the producer
// lock, and we don't want to deadlock with any future ss.mu holder.
func (ss *SyncService) onApplyStats(block *types.Block, s core.ApplyStats) {
	txs := 0
	if block != nil {
		txs = len(block.Transactions())
	}
	ss.stats.AddApplyBlockWithTxs(txs, s)
}

// Start launches the isolation watchdog, progress reporter, and background drain worker.
func (ss *SyncService) Start() {
	ss.lifecycleMu.Lock()
	defer ss.lifecycleMu.Unlock()
	ss.stageDiskMu.Lock()
	ss.stopping.Store(false)
	if ss.applyTarget != nil {
		ss.applyTarget.Store(ss)
	}
	if ss.applyCancel == nil && ss.chain != nil && ss.applyTarget != nil {
		target := ss.applyTarget
		ss.applyCancel = ss.chain.AddApplyStatsHookWithCancel(func(block *types.Block, stats core.ApplyStats) {
			if service := target.Load(); service != nil {
				service.onApplyStats(block, stats)
			}
		})
	}
	ss.stageDiskMu.Unlock()
	ss.drainStopMu.Lock()
	if ss.drainStopCh == nil {
		ss.drainStopCh = make(chan struct{})
		ss.started.Store(true)
		ss.drainLoopWG.Add(1)
		go ss.drainWorkerLoop(ss.drainStopCh)
	}
	ss.drainStopMu.Unlock()
	ss.backpressureStarted.Store(true)
	if bp := ss.backpressure.Load(); bp != nil {
		bp.start(ss)
	}
	ss.pauseIfStopHeightReached()
	if ss.watchdog != nil {
		ss.watchdog.Start()
	}
	ss.startProgressReporter()
}

// Stop shuts down the sync service, cancels any in-progress sync, and waits
// for the active drain to leave InsertBlocks before shutdown continues.
func (ss *SyncService) Stop() {
	ss.lifecycleMu.Lock()
	defer ss.lifecycleMu.Unlock()
	ss.stageDiskMu.Lock()
	ss.stopping.Store(true)
	if ss.applyTarget != nil {
		ss.applyTarget.Store(nil)
	}
	applyCancel := ss.applyCancel
	ss.applyCancel = nil
	ss.stageDiskMu.Unlock()
	if applyCancel != nil {
		applyCancel()
	}
	if bp := ss.backpressure.Load(); bp != nil {
		// Unblock any active waitForBackpressureRelease immediately so Stop()
		// never waits for a backpressure release or fallback poll timer.
		bp.detachReleaseHook()
		bp.cancelWait()
	}
	ss.stopDelayedDrainRetry()
	ss.drainStopMu.Lock()
	stopCh := ss.drainStopCh
	ss.drainStopCh = nil
	ss.started.Store(false)
	if stopCh != nil {
		close(stopCh)
	}
	ss.drainStopMu.Unlock()
	ss.drainLoopWG.Wait()
	ss.stopProgressReporter()
	if ss.watchdog != nil {
		ss.watchdog.Stop()
	}
	ss.mu.Lock()
	ss.bumpSessionGenLocked()
	ss.clearAllPendingChainProbesLocked()
	clear(ss.peerRemoteSyncTip)
	// Quiesce the session before joining the drain, but retain staged bodies.
	// The active drain may already own an off-lock batch and still needs those
	// rows to atomically publish its imported progress. Deleting them here races
	// that publication and leaves the sync-stage cursor behind the canonical
	// head even though the block commit itself succeeded.
	syncdl.ApplySessionResetPlan(syncdl.PlanSessionQuiesce(), syncSessionResetApplier{service: ss})
	ss.mu.Unlock()
	if bp := ss.backpressure.Load(); bp != nil {
		bp.stop()
	}
	ss.waitForDrain()
	// Barrier + join all tracked async workers (in-flight StartSync calls,
	// timer callbacks, fork-block drain, async finishSync, and off-lock staging
	// disk I/O) before final cleanup so no goroutine outlives Stop().
	ss.startOpMu.Lock()
	ss.startOpMu.Unlock()
	if hook := ss.testBeforeStartOpWait.Load(); hook != nil && *hook != nil {
		(*hook)()
	}
	ss.startOpWG.Wait()
	ss.timerMu.Lock()
	ss.timerMu.Unlock()
	if hook := ss.testBeforeTimerWait.Load(); hook != nil && *hook != nil {
		(*hook)()
	}
	ss.timerWG.Wait()
	if hook := ss.testAfterTimerWait.Load(); hook != nil && *hook != nil {
		(*hook)()
	}
	ss.drainMu.Lock()
	ss.drainAgain = false
	ss.deferredStartups = nil
	ss.deferredStartupFallbackNeeded = false
	ss.drainMu.Unlock()
	ss.forkMu.Lock()
	ss.forkMu.Unlock()
	ss.forkDrainWG.Wait()
	ss.finishMu.Lock()
	ss.finishMu.Unlock()
	ss.finishWG.Wait()
	ss.stageDiskMu.Lock()
	ss.stageDiskMu.Unlock()
	// Serialize the final preservation decision, uncapped stop-height Ready
	// frontier refresh, and staged-body cleanup under ss.mu against concurrent
	// SetStopAtHeight / pauseAtStopHeight / initSessionLocked so recovery rows
	// and StageSyncBodiesReady from async-commit failures or --sync.stop-at
	// pauses are never lost before shutdown completes.
	ss.mu.Lock()
	stopReached := false
	if stopHeight, configured := ss.configuredStopHeight(); configured && ss.chain != nil && ss.chain.CurrentBlock() != nil && ss.chain.CurrentBlock().Number() >= stopHeight {
		stopReached = true
	}
	preserve := ss.preserveStagedOnStop.Load() || ss.pause.Paused() || stopReached || !ss.sessionReconciled.Load()
	if stopReached {
		ss.markStagedDiskPreserved()
		ss.stageDiskMu.Lock()
		ss.refreshPreservedSyncBodiesReadyProgressLocked()
		ss.stageDiskMu.Unlock()
	}
	if !preserve {
		ss.deleteAllSyncBodies()
	}
	ss.mu.Unlock()
}

type syncProgressWindow struct {
	label string
	from  time.Time
}

func nextSyncProgressBoundary(now time.Time) time.Time {
	minute := now.Minute() - now.Minute()%5
	boundary := time.Date(now.Year(), now.Month(), now.Day(), now.Hour(), minute, 0, 0, now.Location())
	if !boundary.After(now) {
		boundary = boundary.Add(5 * time.Minute)
	}
	return boundary
}

func dueSyncProgressWindows(boundary time.Time) []syncProgressWindow {
	windows := []syncProgressWindow{{label: "5m", from: boundary.Add(-5 * time.Minute)}}
	if boundary.Minute()%30 == 0 {
		windows = append(windows, syncProgressWindow{label: "30m", from: boundary.Add(-30 * time.Minute)})
	}
	if boundary.Minute() == 0 {
		windows = append(windows, syncProgressWindow{label: "1h", from: boundary.Add(-time.Hour)})
	}
	if boundary.Hour() == 0 && boundary.Minute() == 0 {
		previousDay := boundary.AddDate(0, 0, -1)
		windows = append(windows, syncProgressWindow{label: "1d", from: previousDay})
	}
	return windows
}

func (ss *SyncService) startProgressReporter() {
	ss.progressMu.Lock()
	if ss.progressStop != nil {
		ss.progressMu.Unlock()
		return
	}
	stop := make(chan struct{})
	ss.progressStop = stop
	ss.progressWG.Add(1)
	ss.progressMu.Unlock()
	go func() {
		defer ss.progressWG.Done()
		for {
			boundary := nextSyncProgressBoundary(time.Now())
			timer := time.NewTimer(time.Until(boundary))
			select {
			case <-timer.C:
				ss.reportCalendarProgress(boundary)
			case <-stop:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				return
			}
		}
	}()
}

func (ss *SyncService) stopProgressReporter() {
	ss.progressMu.Lock()
	stop := ss.progressStop
	ss.progressStop = nil
	if stop != nil {
		close(stop)
	}
	ss.progressMu.Unlock()
	if stop != nil {
		ss.progressWG.Wait()
	}
}

func (ss *SyncService) reportCalendarProgress(boundary time.Time) {
	status := ss.Status()
	if !status.Active {
		return
	}
	target := status.TargetHead
	if target < status.AppliedTip {
		target = status.AppliedTip
	}
	progress := 100.0
	if target > 0 {
		progress = float64(status.AppliedTip) * 100 / float64(target)
	}
	for _, window := range dueSyncProgressWindows(boundary) {
		speed := ss.stats.CalendarSpeedSummary(window.from, boundary)
		coverage := 0.0
		if speed.Window > 0 {
			coverage = float64(speed.Coverage) * 100 / float64(speed.Window)
		}
		warming := coverage < syncProgressMinETACoverage
		ctx := []any{
			"window", window.label,
			"head", status.AppliedTip,
			"progress", gtronlog.Pct(progress),
			"remain", status.Remaining,
			"blocks", int64(speed.Blocks + 0.5),
			"avg", gtronlog.Rate(speed.Average),
			"min", gtronlog.Rate(speed.Minimum),
			"max", gtronlog.Rate(speed.Maximum),
		}
		if warming {
			ctx = append(ctx, "warming", true, "coverage", gtronlog.Pct(coverage))
		} else if speed.Average > 0 && status.Remaining > 0 {
			etaSec := float64(status.Remaining) / speed.Average
			ctx = append(ctx, "eta", gtronlog.ETA(time.Duration(etaSec*float64(time.Second))))
		}
		syncLog.Info("Sync window summary", ctx...)
	}
}

// IsSyncing returns whether sync is in progress. Lock-free so peer readLoops
// and block hooks never stall behind SyncService.mu.
func (ss *SyncService) IsSyncing() bool {
	return ss != nil && ss.syncing.Load()
}

// RecoverStalledFetch re-kicks the fetch scheduler of an active sync session
// whose head has not advanced for a full watchdog StallThreshold. The trigger
// is the async-commit depth>2 lost wakeup: the last fillFetchSlots ran against
// a commit-worker-lagged CurrentBlock and parked every peer on "waiting for
// local head", leaving no in-flight fetch or armed timer to re-evaluate once
// the committed head caught up. Re-running the drain finishes any deep-pipeline
// session (advancing the committed head to the applied tip) and re-fills the
// fetch slots against that now-accurate head, re-requesting the next inventory
// window. Called only by the watchdog goroutine — never the commit worker — so
// re-entering the drain here cannot wedge the commit queue. No-op when not
// syncing or paused.
func (ss *SyncService) RecoverStalledFetch() {
	if ss.stopping.Load() {
		return
	}
	if !ss.syncing.Load() || ss.pause.Paused() {
		return
	}
	if ss.StallRecoveryBlocked() {
		return
	}
	before := ss.chain.CurrentBlock().Number()
	ss.drainBufferedBlocks()
	after := ss.chain.CurrentBlock().Number()
	ss.logStalledFetchRecovery(before, after, ss.IsSyncing(), time.Now())
}

// StallRecoveryBlocked suppresses fetch recovery while closed-loop
// backpressure applies explicit import admission control.
func (ss *SyncService) StallRecoveryBlocked() bool {
	blocked := ss.backpressureHolding()
	if blocked {
		ss.stalledFetchLogMu.Lock()
		ss.stalledFetchLog = stalledFetchRecoveryLogState{}
		ss.stalledFetchLogMu.Unlock()
	}
	return blocked
}

// SyncRemainingBlocks reports the current sync backlog when a sync session is
// active. The value is advisory and intended for background workers that should
// avoid competing with deep catch-up imports.
func (ss *SyncService) SyncRemainingBlocks() (int64, bool) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if !ss.syncing.Load() || ss.pause.Paused() {
		return 0, false
	}
	remaining := ss.estimatedRemainLocked()
	if remaining <= 0 {
		return 0, false
	}
	return remaining, true
}

// IsPaused reports whether sync has been stopped by a prior InsertBlock failure.
// While paused, no new sync starts and the watchdog skips its kick — but peers
// stay connected and inbound SYNC_BLOCK_CHAIN requests are still served.
func (ss *SyncService) IsPaused() bool {
	return ss.pause.Paused()
}

// PausedStatus returns the pause flag along with the block number, time, and
// error captured when the pause was triggered. Intended for status reporting.
func (ss *SyncService) PausedStatus() (paused bool, atNum uint64, at time.Time, err error) {
	return ss.pause.Status()
}

// SyncStatus is a point-in-time downloader snapshot for operational APIs.
type SyncStatus struct {
	HistoryBacklog        HistoryBacklogAdmissionStatus
	BackpressureHolding   bool
	BackpressureReason    string
	Backpressure          maintenance.BackpressureSnapshot
	Active                bool
	Paused                bool
	SyncPeerCount         int
	TargetHead            uint64
	AppliedTip            uint64
	SessionBlocks         int
	SessionTransactions   int
	Remaining             int64
	Inflight              int
	BufferedBlocks        int
	BufferedBytes         int64
	FetchBackpressured    bool
	RequestedBlocks       int
	RetryBlocks           int
	RetainedDecodedBlocks int
	RetainedDecodedBytes  int64
	PauseBlock            uint64
	PauseTime             time.Time
	PauseError            error
	LastPeerFailure       string
	LastPeerFailureTime   time.Time
}

func (ss *SyncService) Status() SyncStatus {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	paused, pauseBlock, pauseTime, pauseErr := ss.pause.Status()
	stats := ss.stats.CurrentSnapshot()
	totalInflight := ss.inflight
	if len(ss.peers) > 0 {
		totalInflight = 0
		for id, ps := range ss.peers {
			if ps != nil {
				totalInflight += ps.inflight + ss.peerActiveHedgeBlocksLocked(id)
			}
		}
	}
	histBacklog, bpHolding, bpReason, bpSnap := ss.backpressureStatus()
	return SyncStatus{
		HistoryBacklog:      histBacklog,
		BackpressureHolding: bpHolding,
		BackpressureReason:  bpReason,
		Backpressure:        bpSnap,
		Active:              ss.syncing.Load(),
		Paused:              paused,
		SyncPeerCount:       len(ss.peers),
		TargetHead:          ss.targetHeadNum.Load(),
		AppliedTip:          ss.syncedTipNum,
		SessionBlocks:       stats.TotalBlocks,
		SessionTransactions: stats.TotalTxs,
		Remaining:           ss.estimatedRemainLocked(),
		Inflight:            totalInflight,
		BufferedBlocks:      len(ss.blockBuffer),
		BufferedBytes:       ss.bufferedBytes,
		FetchBackpressured:  ss.fetchBackpressured,
		RequestedBlocks:     len(ss.requested),
		RetryBlocks:         len(ss.retryList),
		PauseBlock:          pauseBlock,
		PauseTime:           pauseTime,
		PauseError:          pauseErr,
	}
}

// ErrSyncStopHeightReached identifies a planned operator audit boundary.
var ErrSyncStopHeightReached = errors.New("configured sync stop height reached")

// SetStopAtHeight configures an inclusive sync boundary. The configured block
// is committed, blocks above it are left staged/buffered, and sync then enters
// the sticky pause state for inspection.
func (ss *SyncService) SetStopAtHeight(height uint64) {
	if hook := ss.testBeforeSetStopHeightLock.Load(); hook != nil && *hook != nil {
		(*hook)()
	}
	ss.mu.Lock()
	ss.stopAtHeight.Store(height)
	ss.stopAtConfigured.Store(true)
	reached := ss.chain != nil && ss.chain.CurrentBlock() != nil && ss.chain.CurrentBlock().Number() >= height
	if reached {
		ss.pauseAtStopHeightLocked(height)
	}
	ss.mu.Unlock()
	if reached {
		syncLog.Info("Sync stopped at configured height", "height", height)
	}
}

func (ss *SyncService) configuredStopHeight() (uint64, bool) {
	if !ss.stopAtConfigured.Load() {
		return 0, false
	}
	return ss.stopAtHeight.Load(), true
}

func (ss *SyncService) pauseIfStopHeightReached() bool {
	height, configured := ss.configuredStopHeight()
	if !configured || ss.chain == nil || ss.chain.CurrentBlock() == nil || ss.chain.CurrentBlock().Number() < height {
		return false
	}
	ss.pauseAtStopHeight(height)
	return true
}

func (ss *SyncService) solidBlockNum() uint64 {
	if ss == nil || ss.chain == nil {
		return 0
	}
	solid := ss.chain.BufferedDPInt64("latest_solidified_block_num")
	if solid <= 0 {
		return 0
	}
	solidNum := uint64(solid)
	if head := ss.chain.CurrentBlock(); head != nil && solidNum > head.Number() {
		solidNum = head.Number()
	}
	return solidNum
}

// ErrSyncBelowLowestBlock indicates a peer's SYNC_BLOCK_CHAIN request requires
// blocks below this pruned node's LowestBlockNum. Callers translate this to
// ReasonCode_LIGHT_NODE_SYNC_FAIL instead of BAD_PROTOCOL.
var ErrSyncBelowLowestBlock = errors.New("sync chain below local lowest retained block")

// BuildChainSummary returns the exponentially-spaced summary of our
// chain used in SYNC_BLOCK_CHAIN messages. Slice 1 of the SyncService
// refactor moved the implementation to net/sync/downloader; the wrapper
// stays on SyncService so external tests / call sites under net/ keep
// using the method form until slice 4 migrates them.
func (ss *SyncService) BuildChainSummary() []types.BlockID {
	return syncdl.BuildChainSummaryFrom(ss.chain, ss.solidBlockNum())
}

// BuildChainSummaryForPeer builds a SYNC_BLOCK_CHAIN summary anchored at
// max(solidBlockNum, peer.LowestBlockNum) so pruned peers (java-tron
// LiteFullNode or gtron full/minimal) do not reject an expired solidified
// anchor when localSolid < peer.LowestBlockNum <= localHead.
func (ss *SyncService) BuildChainSummaryForPeer(peer *p2p.Peer) []types.BlockID {
	low := ss.solidBlockNum()
	if ss.handler != nil && peer != nil {
		if peerLowest := ss.handler.PeerLowestBlockNum(peer); peerLowest > low {
			low = peerLowest
		}
	}
	return syncdl.BuildChainSummaryFrom(ss.chain, low)
}

// FindCommonBlock finds the highest block in peerSummary that exists in our
// chain. Wrapper for slice-1 compatibility; see syncdl.FindCommonBlock.
func (ss *SyncService) FindCommonBlock(peerSummary []types.BlockID) uint64 {
	return syncdl.FindCommonBlock(ss.chain, peerSummary)
}

// StartSync initiates sync with a peer that has a higher head block.
func (ss *SyncService) StartSync(peer *p2p.Peer) {
	ss.StartSyncWithReason(peer, "")
}

func (ss *SyncService) enterStartOp() bool {
	if ss == nil {
		return false
	}
	ss.startOpMu.Lock()
	if ss.stopping.Load() {
		ss.startOpMu.Unlock()
		return false
	}
	ss.startOpWG.Add(1)
	ss.startOpMu.Unlock()
	return true
}

// StartSyncWithReason initiates sync with peer and records the trigger reason
// when a new sync session starts.
func (ss *SyncService) StartSyncWithReason(peer *p2p.Peer, reason string) {
	ss.startSyncWithReason(peer, reason, nil)
}

func (ss *SyncService) startSyncWithReason(peer *p2p.Peer, reason string, remainingEarlier []deferredSyncStartup) startSyncOutcome {
	if !ss.enterStartOp() {
		return startSyncRejected
	}
	defer ss.startOpWG.Done()

	preGate := syncdl.PlanSyncStartGate(syncdl.SyncStartGateInput{
		PeerPresent: peer != nil,
		Stopping:    ss.stopping.Load(),
		Paused:      ss.pause.Paused(),
	})
	if !preGate.Allowed {
		return startSyncRejected
	}
	if ss.pauseIfStopHeightReached() {
		return startSyncRejected
	}
	if ss.stopping.Load() || ss.pause.Paused() || ss.chain == nil {
		return startSyncRejected
	}
	curBlock := ss.chain.CurrentBlock()
	if curBlock == nil {
		return startSyncRejected
	}
	localHead := curBlock.Number()
	if ss.handler != nil && !ss.handler.canSendFreshSyncChain(peer, localHead) {
		return startSyncRejected
	}
	availabilityChecked := false
	peerCanServe := true
	var lowest, peerHead uint64
	if ss.handler != nil {
		availabilityChecked = true
		ok, serviceLowest, serviceHead := ss.handler.syncPeerCanServe(peer, localHead)
		peerCanServe = ok
		lowest = serviceLowest
		peerHead = serviceHead
	}
	gate := syncdl.PlanSyncStartGate(syncdl.SyncStartGateInput{
		PeerPresent:         peer != nil,
		Stopping:            ss.stopping.Load(),
		Paused:              ss.pause.Paused(),
		AvailabilityChecked: availabilityChecked,
		PeerCanServe:        peerCanServe,
	})
	if !gate.Allowed {
		if gate.SkipReason == syncdl.SyncStartSkipPeerUnavailable {
			ss.reportUnavailableSyncPeer(peer, localHead, lowest, peerHead)
		}
		return startSyncRejected
	}
	now := ss.nowTime()
	var initStartHeld bool
	releaseInitStart := func() {
		if initStartHeld {
			initStartHeld = false
			ss.initStartMu.Unlock()
		}
	}
	var startupSess *core.InsertSession
	releaseStartupSess := func() {
		if startupSess != nil {
			_ = startupSess.Finish()
			startupSess = nil
		}
	}
	defer func() {
		releaseStartupSess()
		releaseInitStart()
	}()
	if hook := ss.testBeforeStartSyncLock.Load(); hook != nil && *hook != nil {
		(*hook)()
	}
	ss.mu.Lock()
	var attach syncdl.SyncPeerAttachPlan
	for {
		if ss.stopping.Load() || ss.pause.Paused() || peer.IsClosed() || (ss.handler != nil && !ss.handler.isCurrentHandshakedPeer(peer)) {
			ss.mu.Unlock()
			return startSyncRejected
		}
		if ss.hasPendingChainProbeLocked(peer) {
			shouldRetire := ss.beginRetireTimedOutChainProbeLocked(peer, now)
			ss.mu.Unlock()
			releaseStartupSess()
			releaseInitStart()
			if shouldRetire {
				ss.retireTimedOutChainProbePeer(peer)
			}
			return startSyncRejected
		}
		if ss.chain != nil && ss.chain.CurrentBlock() != nil {
			localHead = ss.chain.CurrentBlock().Number()
		}
		if observedTip := ss.peerRemoteSyncTip[peer]; observedTip > 0 && localHead < observedTip {
			// Revalidate connection's advertised tip under ss.mu so a probe reply
			// arriving after pre-lock checks cannot let startup send a summary
			// ending below Java's lastSyncBlockId (BAD_PROTOCOL).
			ss.mu.Unlock()
			return startSyncRejected
		}
		ss.ensureSessionMapsLocked()
		syncing := ss.syncing.Load()
		if syncing {
			if existing := ss.peers[peer.ID()]; existing != nil && existing.peer != peer {
				// Replace stale superseded peer connection with the same ID so a
				// fresh handshaked connection is never blocked as PeerAlreadyJoined.
				ss.removePeerStateLocked(peer.ID(), true)
			}
		}
		if syncing && ss.peers[peer.ID()] == nil && len(ss.peers) >= maxParallelSyncPeers {
			ss.mu.Unlock()
			return startSyncRejected
		}
		attach = syncdl.PlanSyncPeerAttach(syncdl.SyncPeerAttachInput{
			Syncing:           syncing,
			PeerAlreadyJoined: syncing && ss.peers[peer.ID()] != nil,
		})
		if !attach.Attach {
			ss.mu.Unlock()
			return startSyncRejected
		}
		if attach.InitSession {
			if !initStartHeld {
				// Serialize competing session initializers outside ss.mu
				// (initStartMu -> insertSessionGate.RLock() -> ss.mu -> stageDiskMu)
				// so a racing initializer can never call BeginInsertSession() while
				// another initializer starts a sync drain / fork restoration.
				ss.mu.Unlock()
				ss.initStartMu.Lock()
				initStartHeld = true
				ss.mu.Lock()
				continue
			}
			ss.drainMu.Lock()
			if ss.draining {
				// A superseded drain is still settling: first enqueue (peer, reason)
				// as newest (compacting any closed entries in the queue to reclaim
				// capacity), then prepend earlier untried replay candidates in
				// reverse order inside this SAME drainMu critical section so closed
				// entries never discard an eligible earlier candidate and a
				// concurrent drain exit can never detach the queue in between.
				ss.enqueueDeferredStartupLocked(peer, reason)
				for j := len(remainingEarlier) - 1; j >= 0; j-- {
					ss.enqueueDeferredStartupFrontLocked(remainingEarlier[j].peer, remainingEarlier[j].reason)
				}
				ss.drainMu.Unlock()
				ss.mu.Unlock()
				return startSyncDeferred
			}
			ss.drainMu.Unlock()
			if startupSess == nil && ss.chain != nil && len(ss.importingHash) == 0 {
				// Acquire insertSessionGate.RLock() BEFORE ss.mu (with initStartMu
				// held and !syncing && !draining so ZERO sync InsertSession or
				// restoreOldBranch can exist concurrently, while excluding all
				// external InsertBlock/InsertBlocks/BuildBlock/ProduceBlock).
				ss.mu.Unlock()
				if hook := ss.testBeforeStartupBeginSession.Load(); hook != nil && *hook != nil {
					(*hook)()
				}
				startupSess = ss.chain.BeginInsertSession()
				ss.mu.Lock()
				continue
			}
		}
		break
	}
	if attach.InitSession {
		suppressGapPrune := ss.chain != nil && startupSess == nil
		if !ss.initSessionLockedWithStartupOptions(now, true, suppressGapPrune) {
			ss.mu.Unlock()
			return startSyncRejected
		}
		ss.sessionReason = reason
	}
	sessionGen := ss.sessionGen
	ps, added := ss.addPeerStateLocked(peer)
	if !added {
		ss.mu.Unlock()
		return startSyncRejected
	}
	var chainReq outboundSyncRequest
	if attach.MarkChainRequested {
		ps.chainRequested = true
		ps.chainSeq++
		ps.chainRequestHead = localHead
		ps.chainRequestAt = time.Time{}
		// Do not set initialSyncRequested until peerTrySend accepts the frame so
		// an unsent initial request cannot falsely quarantine a peer as unresponsive.

		chainReq = outboundSyncRequest{
			peer:       peer,
			peerState:  ps,
			sessionGen: sessionGen,
			reqSeq:     ps.chainSeq,
			chain:      true,
		}
	}
	if attach.MirrorLegacy {
		ss.mirrorLegacyLocked()
	}
	triggerHandoffDrain := false
	if attach.InitSession {
		// Revalidate stopping/pause under ss.mu -> stageDiskMu right before releasing
		// ss.mu so concurrent Stop() arriving after initSessionLocked cannot find
		// preserveStagedOnStop==false while StartSyncWithReason skips dispatch.
		ss.stageDiskMu.Lock()
		if ss.stopping.Load() || ss.pause.Paused() {
			ss.markStagedDiskPreservedLocked()
			ss.stageDiskMu.Unlock()
			syncdl.ApplySessionResetPlan(syncdl.PlanSessionQuiesce(), syncSessionResetApplier{service: ss})
			ss.mu.Unlock()
			return startSyncRejected
		}
		triggerHandoffDrain = ss.handoffReconcileNeeded
		ss.stageDiskMu.Unlock()
	}
	ss.mu.Unlock()
	releaseStartupSess()
	releaseInitStart()

	if hook := ss.testAfterStartSyncUnlock.Load(); hook != nil && *hook != nil {
		(*hook)()
	}

	if ss.stopping.Load() || ss.pause.Paused() {
		return startSyncRejected
	}

	if attach.LogStarted {
		startHead := ss.chain.CurrentBlock().Number()
		fields := []any{
			"peer", peer.ID(),
			"localHead", startHead,
		}
		if peerHead > 0 {
			fields = append(fields, "peerHead", peerHead)
			if peerHead > startHead {
				fields = append(fields, "gap", peerHead-startHead)
			}
		}
		if reason != "" {
			fields = append(fields, "reason", reason)
		}
		fields = append(fields, "session", sessionGen)
		if ss.handler != nil {
			fields = append(fields, "peers", len(ss.handler.HandshakedPeers()))
		}
		syncLog.Info("Sync started", fields...)
	} else {
		syncLog.Debug("Sync peer joined", "peer", peer.ID(), "session", sessionGen, "reason", reason)
	}
	if attach.SendChainSummary && chainReq.peer != nil {
		ss.sendSyncBlockChainForReq(chainReq)
	}
	if triggerHandoffDrain && ss.started.Load() && !ss.stopping.Load() && !ss.pause.Paused() {
		ss.triggerDrain()
	}
	if attach.JoinAvailablePeers && !ss.stopping.Load() && !ss.pause.Paused() {
		ss.joinAvailablePeers()
	}
	return startSyncStarted
}

func (ss *SyncService) reportUnavailableSyncPeer(peer *p2p.Peer, needFrom, peerLowest, peerHead uint64) {
	if ss == nil || peer == nil {
		return
	}
	syncLog.Debug("Sync peer outside available range",
		"peer", peer.ID(),
		"needFrom", needFrom,
		"peerLowest", peerLowest,
		"peerHead", peerHead)
	ss.peerRangeRejects.Add(1)
	now := time.Now()
	last := ss.lastPeerRangeSummary.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < peerRangeSummaryInterval {
		return
	}
	if !ss.lastPeerRangeSummary.CompareAndSwap(last, now.UnixNano()) {
		return
	}
	rejected := ss.peerRangeRejects.Swap(0)
	syncLog.Info("Historical sync peers unavailable",
		"rejectedSinceLastReport", rejected,
		"needFrom", needFrom,
		"samplePeerLowest", peerLowest,
		"samplePeerHead", peerHead)
}

func (ss *SyncService) initSessionLocked(now time.Time) bool {
	return ss.initSessionLockedWithStartupOptions(now, false, false)
}

func (ss *SyncService) initSessionLockedWithOptions(now time.Time, deferClearPreserve bool) bool {
	return ss.initSessionLockedWithStartupOptions(now, deferClearPreserve, false)
}

func (ss *SyncService) initSessionLockedWithStartupOptions(now time.Time, deferClearPreserve bool, suppressGapPrune bool) bool {
	ss.bumpSessionGenLocked()
	// Pin an even canonical HeadStateSeq() BEFORE reading CurrentBlock() so
	// startup never evaluates handoff targets or runs destructive
	// DeleteImportedBodies against a stale or odd-generation transitional head.
	startupHeadSeq := uint64(0)
	if ss.chain != nil {
		startupHeadSeq = ss.chain.HeadStateSeq()
	}
	var headBlock *types.Block
	if ss.chain != nil {
		headBlock = ss.chain.CurrentBlock()
		if headBlock == nil {
			headBlock = ss.chain.GetBlockByNumber(0)
		}
	}
	var head uint64
	if headBlock != nil {
		head = headBlock.Number()
	}
	startupSeqStable := ss.chain == nil || (startupHeadSeq&1 == 0 && ss.chain.HeadStateSeq() == startupHeadSeq)
	if !startupSeqStable {
		// Canonical transition is in progress or drifted across CurrentBlock():
		// abort startup cleanly WITHOUT advancing destructive cleanup or
		// clearing pending handoff targets/provenTargets/repair obligations.
		ss.syncing.Store(false)
		ss.markStagedDiskPreserved()
		ss.stageDiskMu.Lock()
		if (ss.handoffCommittedNum > 0 && ss.handoffCommittedHash != (tcommon.Hash{})) ||
			len(ss.handoffProvenTargets) > 0 ||
			len(ss.handoffDeferredTargets) > 0 ||
			len(ss.handoffUnresolvedDiag) > 0 || ss.handoffRepairSyncRowsNeeded {
			ss.handoffReconcileNeeded = true
		}
		ss.stageDiskMu.Unlock()
		syncdl.ApplySessionResetPlan(syncdl.PlanSessionQuiesce(), syncSessionResetApplier{service: ss})
		return false
	}
	// Advance pendingAsyncDeleteEpoch at replacement-session startup before
	// startup cleanup/restoration runs so any obsolete async delete flush from
	// a prior session abandons its pre-reconciliation snapshot immediately.
	// Defer mutating handoffReconcileNeeded, handoffCommittedNum/Hash,
	// handoffProvenTargets, and handoffUnresolvedDiag until final startup
	// activation succeeds under the pinned generation so any startup abort
	// preserves every diagnostic obligation intact.
	ss.stageDiskMu.Lock()
	ss.pendingAsyncDeleteEpoch++
	ss.clearPendingAsyncReservedLocked()
	ss.stageDiskMu.Unlock()
	// Do not publish syncing=true or clear staged-disk preservation until
	// startup reconciliation completes cleanly.
	ss.syncing.Store(false)
	ss.syncPeer = nil
	ss.fetchList = nil
	ss.remainNum = 0
	ss.inflight = 0
	ss.pending = nil
	ss.fetchSeq = 0
	ss.fetchTimer = nil
	ss.peers = make(map[string]*syncPeerState)
	ss.requested = make(map[tcommon.Hash]string)
	ss.retryList = nil
	ss.blockBuffer = make(map[uint64]syncdl.BufferedBlock)
	ss.bufferedHash = make(map[tcommon.Hash]struct{})
	ss.stagingNum = make(map[uint64]stagingReservation)
	ss.stagingHash = make(map[tcommon.Hash]stagingReservation)
	ss.blockPath = syncdl.NewBlockPath()
	ss.bufferedBytes = 0
	ss.fetchBackpressured = false
	// Revalidate any pending diagnostic handoff target, lower proven targets,
	// AND unresolved superseded-import diagnostic identities against the pinned
	// stable head. Apply any resulting retirements/promotions ONLY inside the
	// final activation critical section once startup completes cleanly on the
	// same startupHeadSeq so aborted startups never lose diagnostic evidence.
	ss.stageDiskMu.Lock()
	pendingHandoffNum := ss.handoffCommittedNum
	pendingHandoffHash := ss.handoffCommittedHash
	provenTargetsSnap := ss.snapshotHandoffProvenTargetsLocked()
	deferredTargetsSnap := ss.snapshotHandoffDeferredTargetsLocked()
	unresolvedDiagSnap := ss.snapshotHandoffUnresolvedDiagLocked()
	ss.stageDiskMu.Unlock()
	keepHandoff := false
	hasPendingHandoff := pendingHandoffNum > 0 && pendingHandoffHash != (tcommon.Hash{})
	startupDrifted := false
	checkTargetStable := func(num uint64, hash tcommon.Hash) bool {
		if ss.chain == nil {
			return false
		}
		if ss.chain.HeadStateSeq() != startupHeadSeq {
			startupDrifted = true
			return true
		}
		if num > head {
			return false
		}
		canonical, ok := ss.chain.BlockIDByNumber(num)
		if ss.chain.HeadStateSeq() != startupHeadSeq {
			startupDrifted = true
			return true
		}
		return !ok || canonical.Hash == hash
	}
	if hasPendingHandoff {
		keepHandoff = checkTargetStable(pendingHandoffNum, pendingHandoffHash)
	}
	var removeProvenTargets []rawdb.SyncStagedBlockDelete
	if !startupDrifted {
		for _, item := range provenTargetsSnap {
			if !checkTargetStable(item.Number, item.Hash) {
				removeProvenTargets = append(removeProvenTargets, item)
			}
			if startupDrifted {
				break
			}
		}
	}
	var keepDeferredTargets []rawdb.SyncStagedBlockDelete
	if !startupDrifted {
		for _, item := range deferredTargetsSnap {
			if checkTargetStable(item.Number, item.Hash) {
				keepDeferredTargets = append(keepDeferredTargets, item)
			}
			if startupDrifted {
				break
			}
		}
	}
	var removeDiag []rawdb.SyncStagedBlockDelete
	var promotedDiags []rawdb.SyncStagedBlockDelete
	if !startupDrifted {
		for _, item := range unresolvedDiagSnap {
			if item.Number > head {
				if ss.chain != nil && ss.chain.HeadStateSeq() != startupHeadSeq {
					startupDrifted = true
					break
				}
				removeDiag = append(removeDiag, item)
				continue
			}
			if ss.chain == nil {
				continue
			}
			canonical, ok := ss.chain.BlockIDByNumber(item.Number)
			if ss.chain.HeadStateSeq() != startupHeadSeq {
				startupDrifted = true
				break
			}
			if !ok {
				// Transient canonical lookup failure: retain for reconcileHandoffForEpoch.
				continue
			}
			removeDiag = append(removeDiag, item)
			if canonical.Hash == item.Hash {
				promotedDiags = append(promotedDiags, item)
			}
		}
	}
	if startupDrifted || (ss.chain != nil && ss.chain.HeadStateSeq() != startupHeadSeq) {
		// Head transitioned mid-startup validation: preserve all handoff targets,
		// proven lower targets, unresolved diagnostic identities, and staged rows
		// without executing destructive startup cleanup against the stale head.
		ss.stageDiskMu.Lock()
		if (ss.handoffCommittedNum > 0 && ss.handoffCommittedHash != (tcommon.Hash{})) ||
			len(ss.handoffProvenTargets) > 0 ||
			len(ss.handoffDeferredTargets) > 0 ||
			len(ss.handoffUnresolvedDiag) > 0 || ss.handoffRepairSyncRowsNeeded {
			ss.handoffReconcileNeeded = true
		}
		ss.stageDiskMu.Unlock()
		ss.markStagedDiskPreserved()
		syncdl.ApplySessionResetPlan(syncdl.PlanSessionQuiesce(), syncSessionResetApplier{service: ss})
		return false
	}
	restoreStart := head
	if restoreStart != ^uint64(0) {
		restoreStart++
	}
	restoreLimit := ss.clampLimitToStopHeight(restoreStart, maxFetchBatch)
	startup := syncdl.PlanSessionStartup(syncdl.SessionStartupInput{
		Head:         head,
		RestoreLimit: restoreLimit,
	})
	if suppressGapPrune || len(ss.importingHash) > 0 {
		// When a superseded drain currently owns an in-flight import batch
		// inserting right above head (or startup ran without the read gate),
		// suppress non-corrupt gap-only tail pruning so valid staged rows
		// ahead of the in-flight insertion are never deleted; corrupt-row
		// pruning and all headSeqGuardDB checks remain active.
		startup.PruneStaleTail = false
		for i := range startup.Steps {
			if startup.Steps[i].Action == syncdl.SessionStartupRestoreStagedBodies {
				startup.Steps[i].PruneStaleTail = false
			}
		}
	}
	startupResult := ss.applySessionStartupPlanForHeadSeq(headBlock, startup, startupHeadSeq, ss.chain != nil)
	stopReached := false
	var stopHeight uint64
	if h, configured := ss.configuredStopHeight(); configured && head >= h {
		stopReached = true
		stopHeight = h
	}
	if startupResult.Interrupted || startupResult.StagedBodyRestore.UnresolvedFailure(startup.PruneStaleTail) || ss.stopping.Load() || ss.pause.Paused() || stopReached {
		// Abort session activation on unreconciled startup state or concurrent
		// pause/stop/stop-height while preserving persisted staged rows AND
		// all unretired diagnostic handoff obligations across shutdown/retry.
		ss.markStagedDiskPreserved()
		if stopReached && !ss.pause.Paused() {
			ss.pause.Enter(stopHeight, fmt.Errorf("%w: %d", ErrSyncStopHeightReached, stopHeight))
		}
		syncdl.ApplySessionResetPlan(syncdl.PlanSessionQuiesce(), syncSessionResetApplier{service: ss})
		ss.stageDiskMu.Lock()
		if (ss.handoffCommittedNum > 0 && ss.handoffCommittedHash != (tcommon.Hash{})) ||
			len(ss.handoffProvenTargets) > 0 ||
			len(ss.handoffDeferredTargets) > 0 ||
			len(ss.handoffUnresolvedDiag) > 0 || ss.handoffRepairSyncRowsNeeded {
			ss.handoffReconcileNeeded = true
		}
		if stopReached && (ss.chain == nil || ss.chain.HeadStateSeq() == startupHeadSeq) {
			ss.refreshPreservedSyncBodiesReadyProgressForHeadSeqLocked(startupHeadSeq, ss.chain != nil)
		}
		ss.stageDiskMu.Unlock()
		return false
	}
	if hook := ss.testBeforeInitClearPreserve.Load(); hook != nil && *hook != nil {
		(*hook)()
	}
	// Complete all session bookkeeping BEFORE clearing preservation and activating
	// syncing=true atomically under leaf stageDiskMu (Stop() sets stopping=true
	// under stageDiskMu) so concurrent Stop() can never race between clearing
	// preservation, bookkeeping (e.g. stats.InitSession), and syncing.Store(true).
	ss.sessionStartHead = head
	ss.syncedTipNum = head
	ss.stats.InitSession(now)
	ss.bufferWait.Reset()
	if startup.ResetPeerJoinThrottle {
		ss.lastPeerJoinAttempt = time.Time{}
	}
	if hook := ss.testBeforeInitActivate.Load(); hook != nil && *hook != nil {
		(*hook)()
	}
	ss.stageDiskMu.Lock()
	if ss.stopping.Load() || ss.pause.Paused() || (ss.chain != nil && ss.chain.HeadStateSeq() != startupHeadSeq) {
		ss.markStagedDiskPreservedLocked()
		if (ss.handoffCommittedNum > 0 && ss.handoffCommittedHash != (tcommon.Hash{})) ||
			len(ss.handoffProvenTargets) > 0 ||
			len(ss.handoffDeferredTargets) > 0 ||
			len(ss.handoffUnresolvedDiag) > 0 || ss.handoffRepairSyncRowsNeeded {
			ss.handoffReconcileNeeded = true
		}
		ss.stageDiskMu.Unlock()
		syncdl.ApplySessionResetPlan(syncdl.PlanSessionQuiesce(), syncSessionResetApplier{service: ss})
		return false
	}
	// Startup succeeded on the pinned startupHeadSeq: now commit deferred
	// diagnostic target, proven-lower-target, epoch-deferred-target, and
	// unresolved-diag revalidation.
	for _, item := range removeProvenTargets {
		if curHash, ok := ss.handoffProvenTargets[item.Number]; ok && curHash == item.Hash {
			delete(ss.handoffProvenTargets, item.Number)
		}
	}
	for _, item := range deferredTargetsSnap {
		if curHash, ok := ss.handoffDeferredTargets[item.Number]; ok && curHash == item.Hash {
			delete(ss.handoffDeferredTargets, item.Number)
		}
	}
	if hasPendingHandoff && ss.handoffCommittedNum == pendingHandoffNum && ss.handoffCommittedHash == pendingHandoffHash {
		if keepHandoff {
			ss.handoffInconclusiveRetries = 0
			ss.handoffBlockRetries = 0
		} else {
			ss.retireHandoffTargetLocked(true, false, pendingHandoffNum, pendingHandoffHash)
		}
	}
	for _, item := range keepDeferredTargets {
		ss.recordHandoffTargetLocked(item.Number, item.Hash)
	}
	for _, item := range removeDiag {
		ss.takeHandoffUnresolvedDiagLocked(item.Number, item.Hash)
	}
	for _, item := range promotedDiags {
		ss.recordHandoffTargetLocked(item.Number, item.Hash)
	}
	if ss.handoffCommittedNum == 0 && len(ss.handoffProvenTargets) > 0 {
		if nextNum, nextHash, ok := ss.popHighestHandoffProvenTargetLocked(); ok {
			ss.handoffCommittedNum = nextNum
			ss.handoffCommittedHash = nextHash
			ss.handoffInconclusiveRetries = 0
			ss.handoffBlockRetries = 0
		}
	}
	if (ss.handoffCommittedNum > 0 && ss.handoffCommittedHash != (tcommon.Hash{})) ||
		len(ss.handoffProvenTargets) > 0 ||
		len(ss.handoffUnresolvedDiag) > 0 || ss.handoffRepairSyncRowsNeeded {
		ss.handoffReconcileNeeded = true
		ss.handoffInconclusiveRetries = 0
		ss.handoffBlockRetries = 0
		ss.handoffRepairBlockRetries = 0
		ss.handoffUnresolvedDiagBlockRetries = 0
	} else {
		ss.handoffReconcileNeeded = false
		ss.handoffInconclusiveRetries = 0
		ss.handoffBlockRetries = 0
		ss.handoffRepairBlockRetries = 0
		ss.handoffUnresolvedDiagBlockRetries = 0
	}
	if deferClearPreserve && (ss.preserveStagedOnStop.Load() || startupResult.StagedBodyRestore.Restored > 0) {
		// Retain generation- and epoch-scoped recovery preservation until the
		// initial SYNC_BLOCK_CHAIN dispatch succeeds so concurrent Stop() or
		// failed enqueue + disconnect never deletes restored rows (including on
		// a fresh process restart), and any newer preservation event advancing
		// preserveEpoch cannot be cleared by a concurrent dispatch.
		ss.preserveEpoch++
		ss.preserveStagedOnStop.Store(true)
		ss.recoveryPreserveGen = ss.sessionGen
		ss.recoveryPreserveEpoch = ss.preserveEpoch
		for num, entry := range ss.stagedDiskOwner {
			entry.preserved = true
			ss.stagedDiskOwner[num] = entry
		}
	} else {
		ss.recoveryPreserveGen = 0
		ss.recoveryPreserveEpoch = 0
		ss.preserveStagedOnStop.Store(false)
		for num, entry := range ss.stagedDiskOwner {
			if entry.preserved {
				entry.preserved = false
				ss.stagedDiskOwner[num] = entry
			}
		}
	}
	ss.sessionReconciled.Store(true)
	ss.syncing.Store(true)
	ss.stageDiskMu.Unlock()
	// Wake the worker while we still own the session. It takes ss.mu only
	// after startup has attached the peer and published the restore.
	if ss.started.Load() && len(ss.blockBuffer) > 0 {
		ss.wakeDrainLoop()
	}
	return true
}

func (ss *SyncService) applySessionStartupPlan(headBlock *types.Block, startup syncdl.SessionStartupPlan) syncdl.SessionStartupApplyResult {
	return ss.applySessionStartupPlanForHeadSeq(headBlock, startup, 0, false)
}

func (ss *SyncService) applySessionStartupPlanForHeadSeq(headBlock *types.Block, startup syncdl.SessionStartupPlan, expectedHeadSeq uint64, checkHeadSeq bool) syncdl.SessionStartupApplyResult {
	ss.startupPruned = 0
	result := syncdl.ApplySessionStartupPlan(startup, syncSessionStartupApplier{
		service:         ss,
		headBlock:       headBlock,
		expectedHeadSeq: expectedHeadSeq,
		checkHeadSeq:    checkHeadSeq,
	})
	ss.logSyncStartupRepairSummary(result)
	return result
}

type syncSessionStartupApplier struct {
	service         *SyncService
	headBlock       *types.Block
	expectedHeadSeq uint64
	checkHeadSeq    bool
}

var errStartupHeadSeqDrifted = errors.New("sync: canonical head transitioned during session startup")

type headSeqGuardDB struct {
	ethdb.KeyValueStore
	chain           *core.BlockChain
	expectedHeadSeq uint64
}

func (g *headSeqGuardDB) drifted() bool {
	return g.chain != nil && g.chain.HeadStateSeq() != g.expectedHeadSeq
}

func (g *headSeqGuardDB) Put(key, value []byte) error {
	if g.drifted() {
		return errStartupHeadSeqDrifted
	}
	return g.KeyValueStore.Put(key, value)
}

func (g *headSeqGuardDB) Delete(key []byte) error {
	if g.drifted() {
		return errStartupHeadSeqDrifted
	}
	return g.KeyValueStore.Delete(key)
}

func (g *headSeqGuardDB) DeleteRange(start, end []byte) error {
	if g.drifted() {
		return errStartupHeadSeqDrifted
	}
	return g.KeyValueStore.DeleteRange(start, end)
}

type headSeqGuardBatch struct {
	ethdb.Batch
	chain           *core.BlockChain
	expectedHeadSeq uint64
}

func (b *headSeqGuardBatch) Write() error {
	if b.chain != nil && b.chain.HeadStateSeq() != b.expectedHeadSeq {
		return errStartupHeadSeqDrifted
	}
	return b.Batch.Write()
}

func (g *headSeqGuardDB) NewBatch() ethdb.Batch {
	return &headSeqGuardBatch{Batch: g.KeyValueStore.NewBatch(), chain: g.chain, expectedHeadSeq: g.expectedHeadSeq}
}

func (g *headSeqGuardDB) NewBatchWithSize(size int) ethdb.Batch {
	return &headSeqGuardBatch{Batch: g.KeyValueStore.NewBatchWithSize(size), chain: g.chain, expectedHeadSeq: g.expectedHeadSeq}
}

func (a syncSessionStartupApplier) drifted() bool {
	return a.checkHeadSeq && a.service != nil && a.service.chain != nil && a.service.chain.HeadStateSeq() != a.expectedHeadSeq
}

func (a syncSessionStartupApplier) RepairSyncPipeline() syncdl.SyncPipelineProgressRepairResult {
	if a.drifted() {
		return syncdl.SyncPipelineProgressRepairResult{Interrupted: true}
	}
	return a.service.repairSyncPipelineProgressForHeadSeq(a.headBlock, a.expectedHeadSeq, a.checkHeadSeq)
}

func (a syncSessionStartupApplier) CompleteCurrentHeadSyncPipeline(repair syncdl.SyncPipelineProgressRepairResult) syncdl.SyncPipelineProgressHeadCompletion {
	var result syncdl.SyncPipelineProgressHeadCompletion
	if a.service == nil || a.service.chain == nil || a.headBlock == nil {
		return result
	}
	if a.drifted() {
		result.WriteError = errStartupHeadSeqDrifted
		return result
	}
	plan := syncdl.PlanSyncPipelineProgressHeadCompletion(repair, a.headBlock.Number(), a.headBlock.Hash())
	db := a.service.chain.DB()
	if db == nil {
		return syncdl.ApplySyncPipelineProgressHeadCompletionPlan(plan, nil)
	}
	if repair.Kept == 0 && !plan.HasHeadPrefix {
		evidence, errorStage, err := readSyncPipelineProgressHeadRecoveryEvidence(db)
		if err != nil {
			result.Plan = plan
			result.ErrorStage = errorStage
			result.WriteError = fmt.Errorf("read sync pipeline current-head recovery evidence %s: %w", errorStage, err)
			return result
		}
		plan = syncdl.PlanSyncPipelineProgressHeadCompletionWithEvidence(repair, a.headBlock.Number(), a.headBlock.Hash(), evidence)
	}
	// Stage all head-completion writes into ONE atomic batch guarded by expectedHeadSeq
	// so canonical drift cannot leave a partially written startup pipeline.
	batch := db.NewBatch()
	defer batch.Reset()
	stagedCount := 0
	var lastStage rawdb.StageID
	result = syncdl.ApplySyncPipelineProgressHeadCompletionPlan(plan, func(stage rawdb.StageID, blockNum uint64, blockHash tcommon.Hash) error {
		if a.drifted() {
			return errStartupHeadSeqDrifted
		}
		lastStage = stage
		stagedCount++
		return rawdb.WriteStageProgressWithHash(batch, stage, blockNum, blockHash)
	})
	if result.WriteError != nil {
		// Staging failed before batch.Write() executed: zero rows were persisted.
		result.Written = 0
		result.Complete = false
	} else if stagedCount > 0 {
		a.service.stageDiskMu.Lock()
		if a.drifted() {
			result.Written = 0
			result.Complete = false
			result.ErrorStage = lastStage
			result.WriteError = errStartupHeadSeqDrifted
		} else if err := batch.Write(); err != nil {
			result.Written = 0
			result.Complete = false
			result.ErrorStage = lastStage
			result.WriteError = err
		} else if a.drifted() {
			a.service.handoffRepairSyncRowsNeeded = true
			a.service.handoffReconcileNeeded = true
			result.Complete = false
			result.ErrorStage = lastStage
			result.WriteError = errStartupHeadSeqDrifted
		}
		a.service.stageDiskMu.Unlock()
	}
	if result.WriteError != nil {
		syncLog.Warn("Complete sync pipeline current head failed", "stage", result.ErrorStage, "head", plan.Head, "hash", plan.HeadHash, "err", result.WriteError)
	}
	return result
}

func readSyncPipelineProgressHeadRecoveryEvidence(db ethdb.KeyValueStore) (syncdl.SyncPipelineProgressHeadRecoveryEvidence, rawdb.StageID, error) {
	var evidence syncdl.SyncPipelineProgressHeadRecoveryEvidence
	if db == nil {
		return evidence, "", nil
	}
	var err error
	evidence.CanonicalFinish, evidence.HasCanonicalFinish, err = rawdb.ReadStageProgressRow(db, rawdb.StageFinish)
	if err != nil {
		return evidence, rawdb.StageFinish, err
	}
	evidence.TxLookup, evidence.HasTxLookup, err = rawdb.ReadStageProgressRow(db, rawdb.StageTxLookup)
	if err != nil {
		return evidence, rawdb.StageTxLookup, err
	}
	evidence.SyncInventory, evidence.HasSyncInventory, err = rawdb.ReadStageProgressRow(db, rawdb.StageSyncInventory)
	if err != nil {
		return evidence, rawdb.StageSyncInventory, err
	}
	return evidence, "", nil
}

func (a syncSessionStartupApplier) RestoreInventoryTarget(inventoryFloor uint64) {
	a.service.targetHeadNum.Store(a.service.restoreSyncInventoryTarget(inventoryFloor))
}

func (a syncSessionStartupApplier) DeleteImportedBodies(through uint64) syncdl.ImportedStagedBodyCleanup {
	return a.service.deleteImportedSyncBodiesThroughForHeadSeq(through, a.expectedHeadSeq, a.checkHeadSeq)
}

func (a syncSessionStartupApplier) RestoreStagedBodies(from uint64, limit int, pruneStaleTail bool) syncdl.StagedBodyRestoreResult {
	if a.drifted() {
		return syncdl.StagedBodyRestoreResult{ReadError: errStartupHeadSeqDrifted}
	}
	return a.service.restoreSyncStagedBodiesForHeadSeqLocked(from, limit, pruneStaleTail, true, a.expectedHeadSeq, a.checkHeadSeq)
}

func (a syncSessionStartupApplier) RefreshBodiesReady() syncdl.StagedBodyReadyProgressRefresh {
	a.service.stageDiskMu.Lock()
	defer a.service.stageDiskMu.Unlock()
	if a.drifted() {
		return syncdl.StagedBodyReadyProgressRefresh{WriteError: errStartupHeadSeqDrifted}
	}
	// Use uncapped non-destructive refresh during startup, pruning confirmed
	// corrupt staged rows beyond a bounded restore window while keeping
	// transient storage I/O errors strictly non-destructive and fail-closed.
	return a.service.refreshStartupSyncBodiesReadyProgressForHeadSeqLocked(a.expectedHeadSeq, a.checkHeadSeq)
}

func (a syncSessionStartupApplier) RepairSyncPipelineProgressOrder() syncdl.SyncPipelineProgressOrderRepairResult {
	if a.drifted() {
		return syncdl.SyncPipelineProgressOrderRepairResult{Interrupted: true}
	}
	return a.service.repairSyncPipelineProgressOrderForHeadSeq(a.expectedHeadSeq, a.checkHeadSeq)
}

func (a syncSessionStartupApplier) CheckSyncPipelineProgressOrder() syncdl.SyncPipelineProgressOrderCheckResult {
	return a.service.checkSyncPipelineProgressOrder()
}

func (ss *SyncService) ensureSessionMapsLocked() {
	if ss.peers == nil {
		ss.peers = make(map[string]*syncPeerState)
	}
	if ss.requested == nil {
		ss.requested = make(map[tcommon.Hash]string)
	}
	if ss.blockBuffer == nil {
		ss.blockBuffer = make(map[uint64]syncdl.BufferedBlock)
	}
	if ss.bufferedHash == nil {
		ss.bufferedHash = make(map[tcommon.Hash]struct{})
	}
	if ss.stagingNum == nil {
		ss.stagingNum = make(map[uint64]stagingReservation)
	}
	if ss.stagingHash == nil {
		ss.stagingHash = make(map[tcommon.Hash]stagingReservation)
	}
	if ss.blockPath == nil {
		ss.blockPath = syncdl.NewBlockPath()
	}
	if ss.activeHedges == nil {
		ss.activeHedges = make(map[uint64]*syncHedgeBatch)
	}
}

func (ss *SyncService) restoreSyncInventoryTarget(head uint64) uint64 {
	if ss == nil || ss.chain == nil {
		return head
	}
	restore := rawdb.RestoreSyncInventoryTarget(ss.chain.DB(), head)
	if restore.ReadError != nil {
		syncLog.Warn("Read sync inventory stage progress failed", "err", restore.ReadError)
	}
	target := restore.Target
	if maxTarget := ss.maxPlausibleSyncTarget(time.Now()); maxTarget > 0 && target > maxTarget {
		syncLog.Warn("Discarding implausible persisted sync inventory target", "target", target, "maxTarget", maxTarget, "head", head)
		target = head
		if err := rawdb.WriteStageProgress(ss.chain.DB(), rawdb.StageSyncInventory, head); err != nil {
			syncLog.Warn("Repair implausible sync inventory target failed", "head", head, "err", err)
		}
	}
	return target
}

// maxPlausibleSyncTarget bounds untrusted peer height hints by projecting from
// the current canonical block's timestamp at TRON's three-second slot interval.
// This works during historical catch-up even though TRON's configured genesis
// timestamp is zero. A one-hour allowance is deliberately generous for clock
// skew and near-future inventory propagation.
func (ss *SyncService) maxPlausibleSyncTarget(now time.Time) uint64 {
	if ss == nil || ss.chain == nil {
		return 0
	}
	head := ss.chain.CurrentBlock()
	if head == nil || head.Timestamp() < 0 || params.BlockProducedInterval <= 0 {
		return 0
	}
	projectTo := now.UnixMilli() + syncTargetFutureAllowance.Milliseconds()
	if head.Timestamp() >= projectTo {
		return head.Number()
	}
	elapsed := uint64(projectTo - head.Timestamp())
	additional := elapsed / uint64(params.BlockProducedInterval)
	if additional > ^uint64(0)-head.Number() {
		return ^uint64(0)
	}
	return head.Number() + additional
}

func (ss *SyncService) repairSyncPipelineProgress(head *types.Block) syncdl.SyncPipelineProgressRepairResult {
	return ss.repairSyncPipelineProgressForHeadSeq(head, 0, false)
}

func (ss *SyncService) repairSyncPipelineProgressForHeadSeq(head *types.Block, expectedHeadSeq uint64, checkHeadSeq bool) syncdl.SyncPipelineProgressRepairResult {
	if ss == nil || ss.chain == nil || head == nil {
		return syncdl.SyncPipelineProgressRepairResult{}
	}
	if checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
		return syncdl.SyncPipelineProgressRepairResult{Interrupted: true}
	}
	db := ss.chain.DB()
	if db == nil {
		return syncdl.SyncPipelineProgressRepairResult{}
	}
	repairDB := db
	if checkHeadSeq {
		repairDB = &headSeqGuardDB{KeyValueStore: db, chain: ss.chain, expectedHeadSeq: expectedHeadSeq}
	}
	result := syncdl.RepairSyncPipelineProgressWithResult(repairDB, head.Number(), func(number uint64) (tcommon.Hash, bool) {
		if checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
			return tcommon.Hash{}, false
		}
		block := ss.chain.GetBlockByNumber(number)
		if block == nil {
			return tcommon.Hash{}, false
		}
		if checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
			return tcommon.Hash{}, false
		}
		return block.Hash(), true
	})
	if checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
		result.Interrupted = true
	}
	for _, repair := range result.Repairs {
		ss.logSyncStageProgressRepair(head, repair)
	}
	return result
}

func (ss *SyncService) repairSyncStageProgress(head *types.Block, stage rawdb.StageID) {
	if ss == nil || ss.chain == nil || head == nil {
		return
	}
	db := ss.chain.DB()
	if db == nil {
		return
	}
	repair := syncdl.RepairSyncStageProgress(db, stage, head.Number(), func(number uint64) (tcommon.Hash, bool) {
		block := ss.chain.GetBlockByNumber(number)
		if block == nil {
			return tcommon.Hash{}, false
		}
		return block.Hash(), true
	})
	ss.logSyncStageProgressRepair(head, repair)
}

func (ss *SyncService) logSyncStageProgressRepair(head *types.Block, repair syncdl.SyncStageProgressRepair) {
	if head == nil {
		return
	}
	switch repair.Status {
	case syncdl.SyncStageProgressReadError:
		syncLog.Warn("Read sync stage progress failed", "stage", repair.Stage, "err", repair.ReadError)
		return
	case syncdl.SyncStageProgressDeleteError:
		syncLog.Warn("Delete stale sync stage progress failed", "stage", repair.Stage, "block", repair.Row.BlockNum, "hash", repair.Row.BlockHash, "err", repair.DeleteError)
		return
	case syncdl.SyncStageProgressDeleted:
		syncLog.Debug("Deleted stale sync stage progress", "stage", repair.Stage, "block", repair.Row.BlockNum, "hash", repair.Row.BlockHash, "head", head.Number(), "headHash", head.Hash())
		return
	}
}

func (ss *SyncService) checkSyncPipelineProgressOrder() syncdl.SyncPipelineProgressOrderCheckResult {
	if ss == nil || ss.chain == nil {
		return syncdl.SyncPipelineProgressOrderCheckResult{}
	}
	db := ss.chain.DB()
	if db == nil {
		return syncdl.SyncPipelineProgressOrderCheckResult{}
	}
	result := syncdl.CheckSyncPipelineProgressOrderFromDB(db, syncdl.SyncPipelineProgressOrderOptions{})
	for _, readErr := range result.ReadErrors {
		syncLog.Warn("Read sync pipeline stage progress failed", "stage", readErr.Stage, "err", readErr.Err)
	}
	return result
}

func (ss *SyncService) repairSyncPipelineProgressOrder() syncdl.SyncPipelineProgressOrderRepairResult {
	return ss.repairSyncPipelineProgressOrderForHeadSeq(0, false)
}

func (ss *SyncService) repairSyncPipelineProgressOrderForHeadSeq(expectedHeadSeq uint64, checkHeadSeq bool) syncdl.SyncPipelineProgressOrderRepairResult {
	if ss == nil || ss.chain == nil {
		return syncdl.SyncPipelineProgressOrderRepairResult{}
	}
	if checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
		return syncdl.SyncPipelineProgressOrderRepairResult{Interrupted: true}
	}
	db := ss.chain.DB()
	if db == nil {
		return syncdl.SyncPipelineProgressOrderRepairResult{}
	}
	repairDB := db
	if checkHeadSeq {
		repairDB = &headSeqGuardDB{KeyValueStore: db, chain: ss.chain, expectedHeadSeq: expectedHeadSeq}
	}
	result := syncdl.RepairSyncPipelineProgressOrderFromDB(repairDB, syncdl.SyncPipelineProgressOrderOptions{})
	if checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
		result.Interrupted = true
	}
	for _, readErr := range result.Before.ReadErrors {
		syncLog.Warn("Read sync pipeline stage progress failed during order repair", "stage", readErr.Stage, "err", readErr.Err)
	}
	for _, repair := range result.Repairs {
		if repair.WriteError != nil {
			syncLog.Warn("Write sync pipeline order repair failed", "stage", repair.Stage, "block", repair.Row.BlockNum, "err", repair.WriteError)
			continue
		}
		if repair.DeleteError != nil {
			syncLog.Warn("Delete sync pipeline order violation failed", "stage", repair.Stage, "block", repair.Row.BlockNum, "err", repair.DeleteError)
			continue
		}
		if repair.Updated {
			syncLog.Debug("Updated sync pipeline order violation",
				"stage", repair.Stage,
				"block", repair.Row.BlockNum,
				"hash", repair.Row.BlockHash,
				"issue", repair.Issue.String())
			continue
		}
		syncLog.Debug("Deleted sync pipeline order violation",
			"stage", repair.Stage,
			"block", repair.Row.BlockNum,
			"hash", repair.Row.BlockHash,
			"issue", repair.Issue.String())
	}
	return result
}

func (ss *SyncService) logSyncStartupRepairSummary(result syncdl.SessionStartupApplyResult) {
	if !result.HasSyncPipelineRepair && !result.HasImportedBodyCleanup && !result.HasStagedBodyRestore && !result.HasBodiesReadyRefresh && !result.HasSyncPipelineOrderRepair && !result.HasSyncPipelineOrder {
		return
	}
	repair := result.SyncPipelineRepairResult
	headCompletion := result.SyncPipelineHeadCompletion
	cleanup := result.ImportedBodyCleanup
	restore := result.StagedBodyRestore
	readyRefresh := result.BodiesReadyRefresh
	orderRepair := result.SyncPipelineOrderRepair
	cursor := result.SyncPipelineCursor
	orderIssueCount := len(result.SyncPipelineOrderIssues)
	orderReadErrorCount := len(result.SyncPipelineOrderErrors)
	var firstOrderIssue string
	if orderIssueCount > 0 {
		firstOrderIssue = result.SyncPipelineOrderIssues[0].String()
	}
	var firstOrderReadErrorStage rawdb.StageID
	if orderReadErrorCount > 0 {
		firstOrderReadErrorStage = result.SyncPipelineOrderErrors[0].Stage
	}
	if ss.sessionGen <= 1 || syncStartupResultHadAction(result, ss.startupPruned) {
		syncLog.Info("Sync startup repair summary", syncStartupRepairSummaryContext(result)...)
	} else {
		syncLog.Debug("Sync startup repair summary", syncStartupRepairSummaryContext(result)...)
	}
	if !syncLog.DebugEnabled() {
		return
	}
	syncLog.Debug("Sync startup repair diagnostics",
		"syncStartupRepairComplete", repair.Complete,
		"syncStartupRepairKept", repair.Kept,
		"syncStartupRepairMissing", repair.Missing,
		"syncStartupRepairDeleted", repair.Deleted,
		"syncStartupRepairHasBlocked", repair.HasBlocked,
		"syncStartupRepairFirstBlocked", repair.FirstBlockedStage,
		"syncStartupRepairInterrupted", repair.Interrupted,
		"syncStartupRepairErrorStage", repair.ErrorStage,
		"syncStartupRepairRows", len(repair.Repairs),
		"syncStartupHeadCompletionChecked", result.HasSyncPipelineHead,
		"syncStartupHeadCompletionHasPrefix", headCompletion.Plan.HasHeadPrefix,
		"syncStartupHeadCompletionRecovered", headCompletion.Plan.RecoveredFromHeadEvidence,
		"syncStartupHeadCompletionLastStage", headCompletion.Plan.LastStage,
		"syncStartupHeadCompletionLastBlock", headCompletion.Plan.LastBlock,
		"syncStartupHeadCompletionFillStages", len(headCompletion.Plan.FillStages),
		"syncStartupHeadCompletionWritten", headCompletion.Written,
		"syncStartupHeadCompletionComplete", headCompletion.Complete,
		"syncStartupHeadCompletionErrorStage", headCompletion.ErrorStage,
		"syncStartupImportedCleanupChecked", result.HasImportedBodyCleanup,
		"syncStartupImportedCleanupDeleted", cleanup.Deleted,
		"syncStartupImportedCleanupFailed", cleanup.Failed(),
		"syncStartupPipelineOrderChecked", result.HasSyncPipelineOrder,
		"syncStartupPipelineOrderIssues", orderIssueCount,
		"syncStartupPipelineOrderFirstIssue", firstOrderIssue,
		"syncStartupPipelineOrderReadErrors", orderReadErrorCount,
		"syncStartupPipelineOrderFirstReadErrorStage", firstOrderReadErrorStage,
		"syncStartupPipelineOrderRepairChecked", result.HasSyncPipelineOrderRepair,
		"syncStartupPipelineOrderRepairComplete", orderRepair.Complete,
		"syncStartupPipelineOrderRepairDeleted", orderRepair.Deleted,
		"syncStartupPipelineOrderRepairUpdated", orderRepair.Updated,
		"syncStartupPipelineOrderRepairInterrupted", orderRepair.Interrupted,
		"syncStartupPipelineOrderRepairErrorStage", orderRepair.ErrorStage,
		"syncStartupPipelineOrderRepairRows", len(orderRepair.Repairs),
		"syncStartupPipelineCursorChecked", result.HasSyncPipelineCursor,
		"syncStartupPipelineCursorComplete", cursor.Complete,
		"syncStartupPipelineCursorRows", cursor.StageRows,
		"syncStartupPipelineCursorHasLast", cursor.HasLast,
		"syncStartupPipelineCursorLastStage", cursor.LastStage,
		"syncStartupPipelineCursorLastBlock", cursor.LastBlock,
		"syncStartupPipelineCursorLastHasHash", cursor.LastHasHash,
		"syncStartupPipelineCursorHasNext", cursor.HasNext,
		"syncStartupPipelineCursorNextStage", cursor.NextStage,
		"syncStartupPipelineCursorBlocked", cursor.HasBlocked,
		"syncStartupPipelineCursorInterrupted", cursor.Interrupted,
		"syncStartupPipelineCursorErrorStage", cursor.ErrorStage,
		"syncStartupStagedRestored", restore.Restored,
		"syncStartupStagedTargetHead", restore.TargetHead,
		"syncStartupStagedNextExpected", restore.NextExpected,
		"syncStartupStagedNeedPruneTail", restore.NeedPruneTail,
		"syncStartupStagedPruneFrom", restore.PruneFrom,
		"syncStartupStagedHaveLastRestored", restore.HaveLastRestored,
		"syncStartupStagedLastRestored", restore.LastRestoredNum,
		"syncStartupReadyRefreshChecked", result.HasBodiesReadyRefresh,
		"syncStartupReadyRefreshUpdated", readyRefresh.Updated,
		"syncStartupReadyRefreshDeleted", readyRefresh.Deleted,
		"syncStartupReadyRefreshFailed", readyRefresh.Failed(),
		"syncStartupReadyRefreshFrontier", readyRefresh.Frontier.Number,
		"syncStartupReadyRefreshNextMissing", readyRefresh.Frontier.NextMissing,
		"syncStartupInterrupted", result.Interrupted,
		"syncStartupErrorStep", result.ErrorStep,
	)
}

func syncStartupResultHadAction(result syncdl.SessionStartupApplyResult, prunedStaged int) bool {
	repair := result.SyncPipelineRepairResult
	headCompletion := result.SyncPipelineHeadCompletion
	cleanup := result.ImportedBodyCleanup
	orderRepair := result.SyncPipelineOrderRepair
	restore := result.StagedBodyRestore
	readyRefresh := result.BodiesReadyRefresh
	cursor := result.SyncPipelineCursor
	if result.Interrupted || result.ErrorStep != 0 {
		return true
	}
	if result.HasSyncPipelineRepair && (!repair.Complete || repair.Missing > 0 || repair.Deleted > 0 || repair.HasBlocked || repair.Interrupted || repair.ErrorStage != "") {
		return true
	}
	if result.HasSyncPipelineHead && (headCompletion.Written > 0 || headCompletion.WriteError != nil || headCompletion.ErrorStage != "" || ((headCompletion.Plan.HasHeadPrefix || headCompletion.Plan.RecoveredFromHeadEvidence) && !headCompletion.Complete)) {
		return true
	}
	if result.HasImportedBodyCleanup && (cleanup.Deleted > 0 || cleanup.Failed()) {
		return true
	}
	if len(result.SyncPipelineOrderIssues) > 0 || len(result.SyncPipelineOrderErrors) > 0 {
		return true
	}
	if result.HasSyncPipelineOrderRepair && (orderRepair.Deleted > 0 || orderRepair.Updated > 0 || orderRepair.Interrupted || orderRepair.ErrorStage != "" || !orderRepair.Complete) {
		return true
	}
	if result.HasStagedBodyRestore && (restore.Restored > 0 || prunedStaged > 0 || restore.ReadError != nil || restore.InvalidError != nil) {
		return true
	}
	if result.HasBodiesReadyRefresh && (readyRefresh.Updated || readyRefresh.Deleted || readyRefresh.Failed()) {
		return true
	}
	if result.HasSyncPipelineCursor && (!cursor.Complete || cursor.HasBlocked || cursor.Interrupted || cursor.ErrorStage != "") {
		return true
	}
	return false
}

func syncStartupRepairSummaryContext(result syncdl.SessionStartupApplyResult) []any {
	repair := result.SyncPipelineRepairResult
	ctx := []any{
		"repairComplete", repair.Complete,
		"repairRows", len(repair.Repairs),
	}
	if repair.Kept > 0 {
		ctx = append(ctx, "kept", repair.Kept)
	}
	if repair.Missing > 0 {
		ctx = append(ctx, "missing", repair.Missing)
	}
	if repair.Deleted > 0 {
		ctx = append(ctx, "deleted", repair.Deleted)
	}
	if repair.HasBlocked {
		ctx = append(ctx, "blockedStage", repair.FirstBlockedStage)
	}
	if repair.Interrupted {
		ctx = append(ctx, "repairInterrupted", true)
	}
	if repair.ErrorStage != "" {
		ctx = append(ctx, "repairErrorStage", repair.ErrorStage)
	}
	if result.HasSyncPipelineHead {
		head := result.SyncPipelineHeadCompletion
		if head.Complete || head.Written > 0 || head.ErrorStage != "" {
			ctx = append(ctx, "headComplete", head.Complete, "headStagesWritten", head.Written)
			if head.Plan.RecoveredFromHeadEvidence {
				ctx = append(ctx, "headRecovered", true)
			}
			if head.ErrorStage != "" {
				ctx = append(ctx, "headErrorStage", head.ErrorStage)
			}
		}
	}
	if result.HasImportedBodyCleanup {
		cleanup := result.ImportedBodyCleanup
		if cleanup.Deleted > 0 || cleanup.Failed() {
			ctx = append(ctx, "importedBodiesDeleted", cleanup.Deleted, "importedCleanupFailed", cleanup.Failed())
		}
	}
	if issues := len(result.SyncPipelineOrderIssues); issues > 0 {
		ctx = append(ctx, "orderIssues", issues, "firstOrderIssue", result.SyncPipelineOrderIssues[0].String())
	}
	if readErrors := len(result.SyncPipelineOrderErrors); readErrors > 0 {
		ctx = append(ctx, "orderReadErrors", readErrors, "firstOrderReadErrorStage", result.SyncPipelineOrderErrors[0].Stage)
	}
	if result.HasSyncPipelineOrderRepair {
		order := result.SyncPipelineOrderRepair
		if order.Deleted > 0 || order.Updated > 0 || order.Interrupted || order.ErrorStage != "" {
			ctx = append(ctx, "orderDeleted", order.Deleted, "orderUpdated", order.Updated)
			if order.Interrupted {
				ctx = append(ctx, "orderInterrupted", true)
			}
			if order.ErrorStage != "" {
				ctx = append(ctx, "orderErrorStage", order.ErrorStage)
			}
		}
	}
	if result.HasSyncPipelineCursor {
		cursor := result.SyncPipelineCursor
		ctx = append(ctx, "cursorRows", cursor.StageRows, "cursorComplete", cursor.Complete)
		if cursor.HasLast {
			ctx = append(ctx, "cursorLastStage", cursor.LastStage, "cursorLastBlock", cursor.LastBlock)
		}
		if cursor.HasNext {
			ctx = append(ctx, "cursorNextStage", cursor.NextStage)
		}
		if cursor.HasBlocked {
			ctx = append(ctx, "cursorBlocked", true)
		}
		if cursor.Interrupted {
			ctx = append(ctx, "cursorInterrupted", true)
		}
		if cursor.ErrorStage != "" {
			ctx = append(ctx, "cursorErrorStage", cursor.ErrorStage)
		}
	}
	if result.HasStagedBodyRestore {
		restore := result.StagedBodyRestore
		if restore.Restored > 0 || restore.NeedPruneTail {
			ctx = append(ctx,
				"stagedBodiesRestored", restore.Restored,
				"stagedTargetHead", restore.TargetHead,
				"stagedNextExpected", restore.NextExpected)
			if restore.NeedPruneTail {
				ctx = append(ctx, "stagedPruneFrom", restore.PruneFrom)
			}
		}
	}
	if result.HasBodiesReadyRefresh {
		ready := result.BodiesReadyRefresh
		if ready.Updated || ready.Deleted || ready.Failed() {
			ctx = append(ctx,
				"bodiesReadyUpdated", ready.Updated,
				"bodiesReadyDeleted", ready.Deleted,
				"bodiesReadyFailed", ready.Failed(),
				"bodiesReadyFrontier", ready.Frontier.Number,
				"bodiesReadyNextMissing", ready.Frontier.NextMissing)
		}
	}
	if result.Interrupted {
		ctx = append(ctx, "interrupted", true, "errorStep", result.ErrorStep)
	}
	return ctx
}

func (ss *SyncService) restoreSyncStagedBodiesLocked(start uint64, limit int, pruneStaleTail bool) syncdl.StagedBodyRestoreResult {
	return ss.restoreSyncStagedBodiesForHeadSeqLocked(start, limit, pruneStaleTail, false, 0, false)
}

func (ss *SyncService) restoreSyncStagedBodiesForHeadSeqLocked(start uint64, limit int, pruneStaleTail bool, pruneCorruptTail bool, expectedHeadSeq uint64, checkHeadSeq bool) syncdl.StagedBodyRestoreResult {
	if ss == nil || ss.chain == nil || limit <= 0 {
		return syncdl.StagedBodyRestoreResult{NextExpected: start}
	}
	db := ss.chain.DB()
	if db == nil {
		return syncdl.StagedBodyRestoreResult{NextExpected: start}
	}
	if hook := ss.testInStartupRestore.Load(); hook != nil && *hook != nil {
		(*hook)()
	}
	ss.stageDiskMu.Lock()
	defer ss.stageDiskMu.Unlock()
	if checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
		return syncdl.StagedBodyRestoreResult{NextExpected: start, ReadError: errStartupHeadSeqDrifted}
	}
	// A superseded import can have a disk-only copy in the new session.
	// A replacement at that height takes precedence over the old copy.
	if len(ss.importingHash) > 0 {
		for num, entry := range ss.blockBuffer {
			if _, owned := ss.importingHash[entry.Hash]; !owned || entry.Peer != nil {
				continue
			}
			if row, ok, err := rawdb.ReadSyncStagedBlockMetadata(db, num); err == nil && ok && row.Hash != entry.Hash {
				delete(ss.blockBuffer, num)
				delete(ss.bufferedHash, entry.Hash)
				ss.bufferedBytes -= int64(len(entry.Raw))
				if ss.blockPath[num] == entry.Hash {
					ss.blockPath.Release(num)
				}
			}
		}
	}
	// A concurrent writer still owns its row until it publishes the peer
	// and token under ss.mu. Don't restore or prune across that boundary.
	for num := range ss.stagingNum {
		if num >= start && num-start < uint64(limit) {
			limit = int(num - start)
			pruneStaleTail = false
			pruneCorruptTail = false
		}
	}
	result := syncdl.RestoreStagedBodies(start, limit, ss.targetHeadNum.Load(), ss.blockBuffer, ss.bufferedHash, &ss.blockPath, func(start uint64, fn func(rawdb.SyncStagedBlockRow) (bool, error)) error {
		if checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
			return errStartupHeadSeqDrifted
		}
		return rawdb.IterateSyncStagedBlocksFrom(db, start, fn)
	})
	ss.bufferedBytes += result.RestoredBytes
	if ss.stagedDiskOwner == nil {
		ss.stagedDiskOwner = make(map[uint64]stagedDiskEntry)
	}
	// Adopt every restored staged block row into the current session so stale
	// cleanup from superseded sessions can never delete our active rows.
	keepPreserved := ss.preserveStagedOnStop.Load()
	for num, entry := range ss.blockBuffer {
		if owner, ok := ss.stagedDiskOwner[num]; ok && owner.sessionGen == ss.sessionGen && owner.hash == entry.Hash {
			continue
		}
		ss.stagedDiskOwner[num] = stagedDiskEntry{
			hash:       entry.Hash,
			sessionGen: ss.sessionGen,
			preserved:  keepPreserved,
		}
	}
	settlementApplier := &syncStagedBodyRestoreSettlementApplier{
		service:         ss,
		expectedHeadSeq: expectedHeadSeq,
		checkHeadSeq:    checkHeadSeq,
	}
	settlementPlan := syncdl.PlanStagedBodyRestoreSettlementWithCorruptRepair(result, pruneStaleTail, pruneCorruptTail)
	syncdl.ApplyStagedBodyRestoreSettlementPlan(
		settlementPlan,
		settlementApplier,
	)
	if settlementApplier.pruneResult.PruneError != nil {
		result.PruneError = settlementApplier.pruneResult.PruneError
	}
	if settlementApplier.pruneResult.Ready.Failed() {
		r := settlementApplier.pruneResult.Ready
		switch {
		case r.Frontier.Error != nil:
			result.ReadyRefreshError = r.Frontier.Error
		case r.WriteError != nil:
			result.ReadyRefreshError = r.WriteError
		case r.DeleteError != nil:
			result.ReadyRefreshError = r.DeleteError
		}
	}
	if settlementPlan.PruneStaleTail && result.PruneError == nil && result.ReadyRefreshError == nil &&
		(syncdl.IsCorruptStagedBlockRowError(result.ReadError) || result.InvalidError != nil) {
		result.CorruptTailPruned = true
	}
	if result.ReadError != nil {
		syncLog.Warn("Read sync staged block range failed", "from", result.NextExpected, "err", result.ReadError)
	}
	return result
}

type syncStagedBodyRestoreSettlementApplier struct {
	service         *SyncService
	pruneResult     syncdl.StagedBodyTailPrune
	expectedHeadSeq uint64
	checkHeadSeq    bool
}

func (a *syncStagedBodyRestoreSettlementApplier) SetStagedBodyRestoreTargetHead(targetHead uint64) {
	a.service.targetHeadNum.Store(targetHead)
}

func (a *syncStagedBodyRestoreSettlementApplier) PruneStaleStagedBodyTail(from uint64, lastRestoredNum uint64, lastRestoredHash tcommon.Hash, haveLastRestored bool) {
	a.pruneResult = a.service.deleteStaleSyncBodiesFromDiskForHeadSeqLocked(from, lastRestoredNum, lastRestoredHash, haveLastRestored, a.expectedHeadSeq, a.checkHeadSeq)
}

func (ss *SyncService) addPeerStateLocked(peer *p2p.Peer) (*syncPeerState, bool) {
	if peer == nil {
		return nil, false
	}
	ss.ensureSessionMapsLocked()
	if ps := ss.peers[peer.ID()]; ps != nil {
		if ps.peer == peer {
			return ps, false
		}
		ss.removePeerStateLocked(peer.ID(), true)
	}
	ps := &syncPeerState{
		peer:             peer,
		pending:          make(map[tcommon.Hash]uint64),
		pendingIDs:       make(map[tcommon.Hash]types.BlockID),
		pendingReqSeq:    make(map[tcommon.Hash]uint64),
		requestedHashes:  make(map[tcommon.Hash]uint64),
		lastInventoryNum: ss.peerRemoteSyncTip[peer],
	}
	ss.peers[peer.ID()] = ps
	if ss.syncPeer == nil {
		ss.syncPeer = peer
	}
	return ps, true
}

func (ss *SyncService) ensurePeerStateLocked(peer *p2p.Peer) *syncPeerState {
	if peer == nil {
		return nil
	}
	ss.ensureSessionMapsLocked()
	if ps := ss.peers[peer.ID()]; ps != nil {
		return ps
	}
	ps, _ := ss.addPeerStateLocked(peer)
	if peer == ss.syncPeer {
		ps.fetchList = append(ps.fetchList, ss.fetchList...)
		ps.remainNum = ss.remainNum
		ps.inflight = ss.inflight
		if ss.pending != nil {
			ps.pending = ss.pending
			for h, n := range ss.pending {
				bid := types.BlockID{Hash: h, Num: n}
				ps.pendingIDs[h] = bid
				ss.requested[h] = peer.ID()
			}
		}
		ps.fetchSeq = ss.fetchSeq
		ps.fetchTimer = ss.fetchTimer
	}
	return ps
}

func (ss *SyncService) mirrorLegacyLocked() {
	if ss.syncPeer == nil {
		ss.fetchList = nil
		ss.remainNum = 0
		ss.inflight = 0
		ss.pending = nil
		ss.fetchSeq = 0
		ss.fetchTimer = nil
		return
	}
	ps := ss.peers[ss.syncPeer.ID()]
	if ps == nil {
		ss.fetchList = nil
		ss.remainNum = 0
		ss.inflight = 0
		ss.pending = nil
		ss.fetchTimer = nil
		return
	}
	ss.fetchList = ps.fetchList
	ss.remainNum = ps.remainNum
	ss.inflight = ps.inflight
	ss.pending = ps.pending
	ss.fetchSeq = ps.fetchSeq
	ss.fetchTimer = ps.fetchTimer
}

func (ss *SyncService) joinAvailablePeers() {
	if ss.handler == nil || ss.stopping.Load() {
		return
	}
	localHead := ss.chain.CurrentBlock().Number()
	needFrom := localHead + 1
	ss.mu.Lock()
	need := syncdl.PeerJoinCapacity(len(ss.peers), maxParallelSyncPeers)
	exclude := make(map[string]struct{}, len(ss.peers))
	existing := make([]string, 0, len(ss.peers))
	for id := range ss.peers {
		exclude[id] = struct{}{}
		existing = append(existing, id)
	}
	ss.mu.Unlock()
	if need <= 0 {
		return
	}
	candidateByID := make(map[string]*p2p.Peer)
	primaryPeers := ss.handler.SyncCandidates(exclude, need)
	primary := make([]string, 0, len(primaryPeers))
	for _, peer := range primaryPeers {
		if peer == nil {
			continue
		}
		id := peer.ID()
		primary = append(primary, id)
		candidateByID[id] = peer
	}
	var fallback []syncdl.PeerJoinFallbackCandidate
	if len(primary) < need {
		for _, peer := range ss.handler.HandshakedPeers() {
			if peer == nil {
				continue
			}
			id := peer.ID()
			if _, skip := exclude[id]; skip {
				continue
			}
			ok, _, peerHead := ss.handler.syncPeerCanServe(peer, localHead)
			fallback = append(fallback, syncdl.PeerJoinFallbackCandidate{
				ID:       id,
				CanServe: ok && peerHead >= needFrom,
			})
			if _, exists := candidateByID[id]; !exists {
				candidateByID[id] = peer
			}
		}
	}
	selection := syncdl.PlanPeerJoinSelection(syncdl.PeerJoinSelectionInput{
		Need:     need,
		Existing: existing,
		Primary:  primary,
		Fallback: fallback,
	})
	for _, id := range selection.Selected {
		if peer := candidateByID[id]; peer != nil {
			ss.StartSyncWithReason(peer, "peer-join")
		}
	}
}

func (ss *SyncService) shouldJoinAvailablePeersLocked(now time.Time, progress syncdl.SessionProgress) bool {
	plan := syncdl.PlanPeerJoinAttempt(syncdl.PeerJoinAttemptInput{
		HandlerAvailable: ss.handler != nil,
		Progress:         progress,
		MaxPeers:         maxParallelSyncPeers,
		LastAttempt:      ss.lastPeerJoinAttempt,
		Now:              now,
		MinInterval:      peerJoinAttemptInterval,
	})
	if !plan.Allowed {
		return false
	}
	ss.lastPeerJoinAttempt = now
	return true
}

func (ss *SyncService) sendSyncBlockChain(peer *p2p.Peer) {
	if ss == nil || peer == nil || ss.stopping.Load() || ss.pause.Paused() {
		return
	}
	ss.mu.Lock()
	if !ss.syncing.Load() {
		ss.mu.Unlock()
		return
	}
	ps := ss.peers[peer.ID()]
	if ps == nil || ps.peer != peer || !ps.chainRequested {
		ss.mu.Unlock()
		return
	}
	if ps.chainSeq == 0 {
		ps.chainSeq = 1
	}
	req := outboundSyncRequest{
		peer:       peer,
		peerState:  ps,
		sessionGen: ss.sessionGen,
		reqSeq:     ps.chainSeq,
		chain:      true,
	}
	ss.mu.Unlock()
	ss.sendSyncBlockChainForReq(req)
}

func (ss *SyncService) sendSyncBlockChainForReq(req outboundSyncRequest) {
	if ss == nil || req.peer == nil || ss.stopping.Load() || ss.pause.Paused() {
		return
	}
	ss.sendSyncBlockChainWithSummaryForReq(req, ss.BuildChainSummaryForPeer(req.peer))
}

func (ss *SyncService) sendSyncBlockChainWithSummaryForReq(req outboundSyncRequest, summary []types.BlockID) {
	peer := req.peer
	if ss == nil || peer == nil || ss.stopping.Load() || ss.pause.Paused() {
		return
	}
	if req.sessionGen == 0 || req.peerState == nil || req.reqSeq == 0 {
		return
	}
	if len(summary) == 0 {
		// java-tron rejects empty SYNC_BLOCK_CHAIN summaries with BAD_PROTOCOL
		// (SyncBlockChainMsgHandler.java:68-71); roll back this unsent request
		// without indexing summary or releasing recovery preservation.
		ss.mu.Lock()
		if !ss.stopping.Load() && !ss.pause.Paused() && ss.syncing.Load() && ss.sessionGen == req.sessionGen {
			if ps := ss.peers[peer.ID()]; ps != nil && ps == req.peerState && ps.peer == peer && ps.chainRequested && ps.chainSeq == req.reqSeq {
				ss.rollbackUnsentSyncChainReqLocked(req)
			}
		}
		ss.mu.Unlock()
		return
	}
	ids := make([]*corepb.BlockInventory_BlockId, 0, len(summary))
	summarySet := make(map[tcommon.Hash]struct{}, len(summary))
	for _, bid := range summary {
		ids = append(ids, &corepb.BlockInventory_BlockId{
			Hash:   bid.Hash[:],
			Number: int64(bid.Num),
		})
		summarySet[bid.Hash] = struct{}{}
	}
	msg := &corepb.BlockInventory{
		Ids:  ids,
		Type: corepb.BlockInventory_SYNC,
	}
	data, _ := proto.Marshal(msg)

	// Validate ownership and enqueue on the non-blocking peer transport atomically
	// under ss.mu so timeout failover or session replacement cannot interleave
	// between validation, enqueue, and rollback.
	ss.mu.Lock()
	if ss.stopping.Load() || ss.pause.Paused() || !ss.syncing.Load() || ss.sessionGen != req.sessionGen {
		ss.mu.Unlock()
		return
	}
	ps := ss.peers[peer.ID()]
	if ps == nil || ps != req.peerState || ps.peer != peer || !ps.chainRequested || ps.chainSeq != req.reqSeq {
		ss.mu.Unlock()
		return
	}
	if ss.hasPendingChainProbeLocked(peer) {
		ss.rollbackUnsentSyncChainReqLocked(req)
		ss.mu.Unlock()
		return
	}
	observedTip := ss.peerRemoteSyncTip[peer]
	if ps.lastInventoryNum > observedTip {
		observedTip = ps.lastInventoryNum
	}
	if observedTip > 0 && summary[len(summary)-1].Num < observedTip {
		ss.rollbackUnsentSyncChainReqLocked(req)
		ss.mu.Unlock()
		return
	}
	if len(summarySet) > 0 {
		ps.chainRequestSummary = summarySet
	}
	sent := peerTrySend(peer, p2p.MsgSyncBlockChain, data)
	if !sent {
		ss.rollbackUnsentSyncChainReqLocked(req)
		ss.mu.Unlock()
		return
	}
	ps.chainRequestAt = ss.nowTime()
	ps.chainRequestHead = summary[len(summary)-1].Num
	ss.armPeerChainTimerLocked(ps)
	ps.initialSyncRequested = true
	if ss.preserveStagedOnStop.Load() {
		ss.stageDiskMu.Lock()
		if ss.recoveryPreserveGen != 0 &&
			ss.recoveryPreserveGen == req.sessionGen &&
			ss.preserveEpoch == ss.recoveryPreserveEpoch &&
			!ss.stopping.Load() &&
			!ss.pause.Paused() {
			ss.recoveryPreserveGen = 0
			ss.recoveryPreserveEpoch = 0
			ss.preserveStagedOnStop.Store(false)
			for num, entry := range ss.stagedDiskOwner {
				if entry.preserved {
					entry.preserved = false
					ss.stagedDiskOwner[num] = entry
				}
			}
		}
		ss.stageDiskMu.Unlock()
	}
	ss.mu.Unlock()

	if ss.handler != nil {
		ss.handler.recordSyncChainSent(peer, time.Now())
	}
}

// hasPendingChainProbeLocked reports whether peer still has an unanswered
// SYNC_BLOCK_CHAIN probe (or committed timeout retirement) on this TCP
// connection. Ownership is NEVER expired back to eligible on timeout because
// java-tron carries no correlation ID on CHAIN_INVENTORY; only consuming a
// non-retiring reply or disconnecting clears it.
func (ss *SyncService) hasPendingChainProbeLocked(peer *p2p.Peer) bool {
	if peer == nil || len(ss.pendingChainProbes) == 0 {
		return false
	}
	p, ok := ss.pendingChainProbes[peer]
	if !ok || (p.count <= 0 && !p.retiring) {
		delete(ss.pendingChainProbes, peer)
		return false
	}
	return true
}

func (ss *SyncService) beginRetireTimedOutChainProbeLocked(peer *p2p.Peer, now time.Time) bool {
	if peer == nil || len(ss.pendingChainProbes) == 0 {
		return false
	}
	entry, ok := ss.pendingChainProbes[peer]
	if !ok || entry.count <= 0 || entry.retiring {
		return false
	}
	if entry.expiresAt.IsZero() || now.Before(entry.expiresAt) {
		return false
	}
	if entry.timer != nil {
		entry.timer.Stop()
		entry.timer = nil
	}
	entry.retiring = true
	ss.pendingChainProbes[peer] = entry
	return true
}

func (ss *SyncService) stopPendingChainProbeLocked(peer *p2p.Peer) {
	if peer == nil || len(ss.pendingChainProbes) == 0 {
		return
	}
	if entry, ok := ss.pendingChainProbes[peer]; ok {
		if entry.timer != nil {
			entry.timer.Stop()
		}
		delete(ss.pendingChainProbes, peer)
	}
}

func (ss *SyncService) clearAllPendingChainProbesLocked() {
	for p, entry := range ss.pendingChainProbes {
		if entry.timer != nil {
			entry.timer.Stop()
		}
		delete(ss.pendingChainProbes, p)
	}
}

func (ss *SyncService) probeTimeoutDuration() time.Duration {
	timeout := syncChainRequestTimeout
	if ss.fetchTimeout > 0 && ss.fetchTimeout < timeout {
		timeout = ss.fetchTimeout
	}
	return timeout
}

func (ss *SyncService) onChainProbeTimeout(peer *p2p.Peer, seq uint64) {
	if ss == nil || peer == nil {
		return
	}
	ss.mu.Lock()
	if ss.stopping.Load() {
		ss.mu.Unlock()
		return
	}
	entry, ok := ss.pendingChainProbes[peer]
	if !ok || entry.count <= 0 || entry.retiring || entry.seq != seq {
		ss.mu.Unlock()
		return
	}
	if entry.timer != nil {
		entry.timer.Stop()
		entry.timer = nil
	}
	entry.retiring = true
	ss.pendingChainProbes[peer] = entry
	ss.mu.Unlock()
	ss.retireTimedOutChainProbePeer(peer)
}

func (ss *SyncService) retireTimedOutChainProbePeer(peer *p2p.Peer) {
	if peer == nil {
		return
	}
	if hook := ss.testBeforeProbeRetire.Load(); hook != nil && *hook != nil {
		(*hook)(peer)
	}
	if ss.stopping.Load() {
		return
	}
	// Retire the timed-out connection outside ss.mu so no real SYNC_BLOCK_CHAIN
	// shares a TCP stream with an unanswered probe; reconnect gets a fresh peer.
	peer.RecordDisconnectCause("sync chain probe timeout")
	if ss.handler != nil {
		ss.handler.disconnectPeer(peer, corepb.ReasonCode_TIME_OUT)
	} else {
		go peer.Close()
	}
}

func (ss *SyncService) sendSyncChainProbeWithSummary(peer *p2p.Peer, summary []types.BlockID) {
	if ss == nil || peer == nil || len(summary) == 0 || ss.stopping.Load() || ss.pause.Paused() {
		return
	}
	if !ss.enterStartOp() {
		return
	}
	defer ss.startOpWG.Done()
	ids := make([]*corepb.BlockInventory_BlockId, 0, len(summary))
	for _, bid := range summary {
		ids = append(ids, &corepb.BlockInventory_BlockId{
			Hash:   bid.Hash[:],
			Number: int64(bid.Num),
		})
	}
	msg := &corepb.BlockInventory{
		Ids:  ids,
		Type: corepb.BlockInventory_SYNC,
	}
	data, _ := proto.Marshal(msg)

	// Atomically check that no active session chain request or unanswered probe
	// is in flight for peer, enqueue the probe, and record probe ownership under
	// ss.mu so StartSyncWithReason / refills / HandleChainInventory never let a
	// probe's CHAIN_INVENTORY reply consume a real session request.
	now := ss.nowTime()
	ss.mu.Lock()
	if ss.stopping.Load() || ss.pause.Paused() {
		ss.mu.Unlock()
		return
	}
	if ss.syncing.Load() {
		if ps := ss.peers[peer.ID()]; ps != nil && ps.peer == peer {
			// Never send an out-of-band SYNC_BLOCK_CHAIN probe to any peer
			// already attached to the active sync session (even if chainRequested
			// is currently false after send rollback or between windows).
			ss.mu.Unlock()
			return
		}
	}
	if ss.hasPendingChainProbeLocked(peer) {
		shouldRetire := ss.beginRetireTimedOutChainProbeLocked(peer, now)
		ss.mu.Unlock()
		if shouldRetire {
			ss.retireTimedOutChainProbePeer(peer)
		}
		return
	}
	if observedTip := ss.peerRemoteSyncTip[peer]; observedTip > 0 && summary[len(summary)-1].Num < observedTip {
		ss.mu.Unlock()
		return
	}
	sent := peerTrySend(peer, p2p.MsgSyncBlockChain, data)
	if sent {
		now = ss.nowTime()
		if ss.pendingChainProbes == nil {
			ss.pendingChainProbes = make(map[*p2p.Peer]pendingChainProbe)
		} else if len(ss.pendingChainProbes) > 64 {
			for pKey, entry := range ss.pendingChainProbes {
				if (entry.count <= 0 && !entry.retiring) || pKey == nil || pKey.IsClosed() {
					if entry.timer != nil {
						entry.timer.Stop()
					}
					delete(ss.pendingChainProbes, pKey)
				}
			}
		}
		entry := ss.pendingChainProbes[peer]
		if entry.timer != nil {
			entry.timer.Stop()
		}
		ss.nextChainProbeSeq++
		seq := ss.nextChainProbeSeq
		summarySet := make(map[tcommon.Hash]struct{}, len(summary))
		for _, bid := range summary {
			summarySet[bid.Hash] = struct{}{}
		}
		entry.count++
		entry.seq = seq
		entry.adoptable = true
		entry.reqHead = summary[len(summary)-1].Num
		entry.sentAt = now
		entry.reqSummary = summarySet
		timeout := ss.probeTimeoutDuration()
		entry.expiresAt = now.Add(timeout)
		entry.timer = time.AfterFunc(timeout, func() {
			ss.runTimerCallback(func() {
				ss.onChainProbeTimeout(peer, seq)
			})
		})
		ss.pendingChainProbes[peer] = entry
	}
	ss.mu.Unlock()
	if !sent {
		return
	}
	if ss.handler != nil {
		ss.handler.recordSyncChainSent(peer, now)
	}
}

func (ss *SyncService) rollbackUnsentSyncChainReq(req outboundSyncRequest) {
	if ss == nil {
		return
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.rollbackUnsentSyncChainReqLocked(req)
}

func (ss *SyncService) rollbackUnsentSyncChainReqLocked(req outboundSyncRequest) {
	peer := req.peer
	if ss == nil || peer == nil || req.sessionGen == 0 || req.peerState == nil || req.reqSeq == 0 {
		return
	}
	if !ss.syncing.Load() || ss.sessionGen != req.sessionGen {
		return
	}
	ps := ss.peers[peer.ID()]
	if ps == nil || ps != req.peerState || ps.peer != peer || !ps.chainRequested || ps.chainSeq != req.reqSeq {
		return
	}
	ps.chainRequested = false
	ps.chainSeq++
	ps.chainRequestHead = 0
	ps.chainRequestSummary = nil
	if ps.inflight == 0 && ps.fetchTimer != nil {
		ps.fetchSeq++
		ps.fetchTimer.Stop()
		ps.fetchTimer = nil
		ps.fetchDeadline = time.Time{}
	}
	if !ss.stopping.Load() && !ps.done && ps.fetchDelayTimer == nil {
		ss.armPeerDelayTimerLocked(ps, minFetchRequestInterval)
	}
	ss.mirrorLegacyLocked()
}

// IsSyncPeer reports whether peerID is currently attached to an active sync session.
func (ss *SyncService) IsSyncPeer(peerID string) bool {
	if ss == nil || peerID == "" {
		return false
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()
	return ss.syncing.Load() && ss.peers[peerID] != nil
}

// SendSyncChainProbe sends a single SYNC_BLOCK_CHAIN summary to peer outside of
// a full sync session so a java-tron peer whose needSyncFromUs stayed true can
// reply with a 1-ID CHAIN_INVENTORY and immediately clear needSyncFromUs.
//
// When our local solid height has already advanced past peerHeadID.Num (e.g.
// caught up via another peer), anchor the locator at peerHeadID (if canonical)
// so java-tron's SyncBlockChainMsgHandler.check (`containBlockInMainChain(firstId)`
// and `firstId.Num <= headNum`) does not disconnect us with BAD_PROTOCOL.
func (ss *SyncService) SendSyncChainProbe(peer *p2p.Peer, peerHeadID types.BlockID) {
	if ss == nil || peer == nil || ss.chain == nil || ss.stopping.Load() || ss.pause.Paused() {
		return
	}
	solid := ss.solidBlockNum()
	if peerHeadID.Num > 0 && solid > peerHeadID.Num {
		low := peerHeadID.Num
		if ss.handler != nil {
			if peerLowest := ss.handler.PeerLowestBlockNum(peer); peerLowest > low {
				low = peerLowest
			}
		}
		localID, ok := ss.chain.BlockIDByNumber(low)
		if !ok || (low == peerHeadID.Num && peerHeadID.Hash != (tcommon.Hash{}) && localID.Hash != peerHeadID.Hash) {
			return
		}
		ss.sendSyncChainProbeWithSummary(peer, syncdl.BuildChainSummaryFrom(ss.chain, low))
		return
	}
	ss.sendSyncChainProbeWithSummary(peer, ss.BuildChainSummaryForPeer(peer))
}

// HandleSyncBlockChain processes SYNC_BLOCK_CHAIN from a peer.
// Responds with CHAIN_INVENTORY starting at the common anchor block ID and
// containing subsequent block IDs (or just [headID] with RemainNum=0 when caught up),
// matching java-tron SyncBlockChainMsgHandler.
var errSyncResponseUnavailable = errors.New("sync response unavailable")

func (ss *SyncService) HandleSyncBlockChain(peer *p2p.Peer, payload []byte) error {
	// Zero-allocation wire pre-scan caps group nesting depth and repeated
	// field-1 (Ids) entries before proto.Unmarshal allocates BlockId structs.
	idCount := 0
	for rest := payload; len(rest) > 0; {
		num, wt, fieldLen, err := precheckWireField(rest, 1)
		if err != nil {
			return err
		}
		if num == 1 && wt == protowire.BytesType {
			idCount++
			if idCount > syncdl.MaxSyncChainIDs {
				return fmt.Errorf("sync chain summary ID count exceeds max %d", syncdl.MaxSyncChainIDs)
			}
		}
		rest = rest[fieldLen:]
	}
	var inv corepb.BlockInventory
	if err := (proto.UnmarshalOptions{DiscardUnknown: true, RecursionLimit: 100}).Unmarshal(payload, &inv); err != nil {
		return err
	}
	if len(inv.Ids) == 0 || len(inv.Ids) > syncdl.MaxSyncChainIDs {
		return fmt.Errorf("sync chain summary has %d IDs, expected 1 to %d", len(inv.Ids), syncdl.MaxSyncChainIDs)
	}

	peerSummary := make([]types.BlockID, 0, len(inv.Ids))
	for _, bid := range inv.Ids {
		if len(bid.GetHash()) != tcommon.HashLength || bid.Number < 0 {
			return fmt.Errorf("sync chain block ID invalid (num=%d, hashLen=%d)", bid.Number, len(bid.GetHash()))
		}
		peerSummary = append(peerSummary, types.BlockID{
			Hash: wireBlockHash(tcommon.BytesToHash(bid.Hash), bid.Number),
			Num:  uint64(bid.Number),
		})
	}

	headNum := ss.chain.CurrentBlock().Number()
	lowest := ss.chain.LowestBlockNum()
	firstID := peerSummary[0]
	if firstID.Num > headNum {
		return fmt.Errorf("sync chain first block #%d > local head #%d", firstID.Num, headNum)
	}
	if firstID.Num > 0 && lowest > 0 && firstID.Num < lowest {
		return fmt.Errorf("%w: first block #%d below local lowest retained block #%d", ErrSyncBelowLowestBlock, firstID.Num, lowest)
	}
	localFirst, ok := ss.chain.BlockIDByNumber(firstID.Num)
	if !ok || localFirst.Hash != firstID.Hash {
		return fmt.Errorf("sync chain first block #%d (%s) not on main chain", firstID.Num, firstID.Hash.Hex())
	}
	if ss.handler != nil && peer != nil {
		lastNum := peerSummary[len(peerSummary)-1].Num
		if prevLast, ok := ss.handler.PeerLastSyncBlockNumForPeer(peer); ok && prevLast > lastNum {
			return fmt.Errorf("sync chain last block #%d < previous lastSyncBlock #%d", lastNum, prevLast)
		}
	}

	var responsePlan syncdl.ChainInventoryResponsePlan
	for attempt := 0; attempt < 2; attempt++ {
		headNum = ss.chain.CurrentBlock().Number()
		lowest = ss.chain.LowestBlockNum()
		var commonID types.BlockID
		foundCommon := false
		for i := len(peerSummary) - 1; i >= 0; i-- {
			bid := peerSummary[i]
			if bid.Num > headNum {
				continue
			}
			if local, ok := ss.chain.BlockIDByNumber(bid.Num); ok && local.Hash == bid.Hash {
				if !foundCommon || bid.Num > commonID.Num {
					commonID = bid
					foundCommon = true
				}
			}
		}
		if !foundCommon {
			return fmt.Errorf("sync chain has no common block on main chain")
		}
		if lowest > 0 && commonID.Num < lowest && headNum >= lowest {
			return fmt.Errorf("%w: common block #%d below local lowest retained block #%d", ErrSyncBelowLowestBlock, commonID.Num, lowest)
		}

		plan := syncdl.PlanChainInventoryResponse(syncdl.ChainInventoryResponseInput{
			CommonBlock:    commonID.Num,
			HeadBlock:      headNum,
			InventoryLimit: maxChainInventorySize,
			ReadBlockID:    ss.chain.BlockIDByNumber,
		})
		if len(plan.IDs) == 1 {
			plan.RemainNum = 0
		}
		// Match java-tron SyncBlockChainMsgHandler.java:100-112: retry once if
		// a concurrent switchFork flipped IDs[0] away from commonID or caused
		// a truncated response with RemainNum > 0 (which java-tron peers reject
		// with BAD_PROTOCOL + 1h IP ban).
		truncated := plan.MissingBlock || (plan.RemainNum > 0 && len(plan.IDs) < maxChainInventorySize)
		if !truncated && len(plan.IDs) > 0 && plan.IDs[0] == commonID {
			responsePlan = plan
			break
		}
		if attempt == 1 {
			return fmt.Errorf("%w: chain inventory response inconsistent after fork retry for common #%d (head #%d, ids=%d, remain=%d, missing=%v)",
				errSyncResponseUnavailable, commonID.Num, headNum, len(plan.IDs), plan.RemainNum, plan.MissingBlock)
		}
	}
	if len(responsePlan.IDs) == 0 {
		return fmt.Errorf("empty chain inventory response (head #%d)", headNum)
	}
	responseIDs := make([]*corepb.ChainInventory_BlockId, 0, len(responsePlan.IDs))
	for _, bid := range responsePlan.IDs {
		responseIDs = append(responseIDs, &corepb.ChainInventory_BlockId{
			Hash:   bid.Hash[:],
			Number: int64(bid.Num),
		})
	}

	resp := &corepb.ChainInventory{
		Ids:       responseIDs,
		RemainNum: responsePlan.RemainNum,
	}
	data, err := proto.Marshal(resp)
	if err != nil {
		return fmt.Errorf("%w: %v", errSyncResponseUnavailable, err)
	}
	sent := true
	if peer != nil {
		sent = peerTrySend(peer, p2p.MsgChainInventory, data)
	}
	if !sent {
		return errSyncResponseUnavailable
	}
	if ss.handler != nil && peer != nil {
		lastID := responsePlan.IDs[len(responsePlan.IDs)-1]
		ss.handler.UpdatePeerSyncServeStateForPeer(peer, len(responsePlan.IDs) > 1, responsePlan.RemainNum, lastID.Num)
	}
	return nil
}

// HandleChainInventory processes CHAIN_INVENTORY from the sync peer.
// Stores the block IDs to fetch, then starts fetching.
func (ss *SyncService) HandleChainInventory(peer *p2p.Peer, payload []byte) {
	rawIDs, remainNum, ok := decodeChainInventory(payload)
	if !ok || len(rawIDs) == 0 || len(rawIDs) > maxChainInventorySize+1 || remainNum < 0 {
		if ss.handler != nil && peer != nil {
			ss.handler.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
		} else if peer != nil {
			peer.Close()
		}
		return
	}
	var prevNum int64 = -1
	var maxInvNum uint64
	for _, bid := range rawIDs {
		if bid.hashLen != tcommon.HashLength || bid.number < 0 {
			if ss.handler != nil && peer != nil {
				ss.handler.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
			} else if peer != nil {
				peer.Close()
			}
			return
		}
		if prevNum >= 0 && bid.number != prevNum+1 {
			if ss.handler != nil && peer != nil {
				ss.handler.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
			} else if peer != nil {
				peer.Close()
			}
			return
		}
		prevNum = bid.number
		if uint64(bid.number) > maxInvNum {
			maxInvNum = uint64(bid.number)
		}
	}
	if prevNum >= 0 && remainNum > math.MaxInt64-prevNum {
		if ss.handler != nil && peer != nil {
			ss.handler.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
		} else if peer != nil {
			peer.Close()
		}
		return
	}
	maxTarget := ss.maxPlausibleSyncTarget(time.Now())
	if maxTarget > 0 && (maxInvNum > maxTarget || uint64(remainNum) > maxTarget-maxInvNum) {
		if ss.handler != nil && peer != nil {
			ss.handler.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
		} else if peer != nil {
			peer.Close()
		}
		return
	}

	// Verify that this CHAIN_INVENTORY matches a solicited pending probe or
	// active SYNC_BLOCK_CHAIN request BEFORE mutating peerRemoteSyncTip or
	// peerSawUsBehind so unsolicited inventories cannot poison peer sync state.
	rejectUnsolicited := func() {
		if ss.handler != nil {
			ss.handler.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
		} else if peer != nil {
			peer.Close()
		}
	}
	validAnchor := func(summary map[tcommon.Hash]struct{}) bool {
		if len(summary) > 0 {
			_, ok := summary[rawIDs[0].hash]
			return ok
		}
		// Legacy embedded sessions can lack a recorded locator.
		if ss.chain != nil && uint64(rawIDs[0].number) <= ss.solidBlockNum() {
			id, ok := ss.chain.BlockIDByNumber(uint64(rawIDs[0].number))
			return ok && id.Hash == rawIDs[0].hash
		}
		return true
	}
	recordSolicitedPeerMeta := func() {
		if ss.handler != nil && peer != nil && maxInvNum > 0 {
			ss.handler.recordRemoteSyncTip(peer, maxInvNum)
		}
		if ss.handler != nil && peer != nil {
			if len(rawIDs) == 1 && remainNum == 0 {
				ss.handler.clearPeerSawUsBehind(peer)
			} else if len(rawIDs) > 1 || remainNum > 0 {
				ss.handler.markPeerSawUsBehind(peer)
			}
		}
	}
	recordSolicitedTipLocked := func() {
		if peer != nil && maxInvNum > 0 {
			if ss.peerRemoteSyncTip == nil {
				ss.peerRemoteSyncTip = make(map[*p2p.Peer]uint64)
			} else if len(ss.peerRemoteSyncTip) > 256 {
				for pKey := range ss.peerRemoteSyncTip {
					if pKey == nil || pKey.IsClosed() {
						delete(ss.peerRemoteSyncTip, pKey)
					}
				}
			}
			if maxInvNum > ss.peerRemoteSyncTip[peer] {
				ss.peerRemoteSyncTip[peer] = maxInvNum
			}
			if ps := ss.peers[peer.ID()]; ps != nil && ps.peer == peer && maxInvNum > ps.lastInventoryNum {
				ps.lastInventoryNum = maxInvNum
			}
		}
	}

	// Phase 1: check under ss.mu that this response matches an active
	// SYNC_BLOCK_CHAIN request without clearing chainRequested yet (so a
	// concurrent refill cannot send a duplicate SYNC_BLOCK_CHAIN while we
	// inspect the chain outside the lock).
	ss.mu.Lock()
	if ss.hasPendingChainProbeLocked(peer) {
		entry := ss.pendingChainProbes[peer]
		if entry.retiring {
			// Connection is already committed to timeout retirement: drop late
			// reply without making peer eligible for a new probe or sync attach.
			ss.mu.Unlock()
			return
		}
		if !validAnchor(entry.reqSummary) {
			ss.mu.Unlock()
			rejectUnsolicited()
			return
		}
		recordSolicitedTipLocked()
		entry.count--
		if entry.count <= 0 {
			if entry.timer != nil {
				entry.timer.Stop()
			}
			delete(ss.pendingChainProbes, peer)
		} else {
			ss.pendingChainProbes[peer] = entry
		}
		var out []outboundSyncRequest
		adoptProbe := false
		attachActiveSync := false
		var activeSessionGen uint64
		if ss.syncing.Load() && !ss.stopping.Load() && !ss.pause.Paused() {
			if ps := ss.peers[peer.ID()]; ps != nil && ps.peer == peer {
				out = ss.fillFetchSlotsLocked(ss.nowTime())
			} else if (remainNum > 0 || len(rawIDs) > 1) && len(ss.peers) < maxParallelSyncPeers && ps == nil {
				attached, added := ss.addPeerStateLocked(peer)
				if added && attached != nil {
					attached.chainRequested = true
					attached.chainSeq++
					attached.chainRequestHead = entry.reqHead
					attached.chainRequestAt = entry.sentAt
					attached.chainRequestSummary = entry.reqSummary
					if maxInvNum > attached.lastInventoryNum {
						attached.lastInventoryNum = maxInvNum
					}
					activeSessionGen = ss.sessionGen
					attachActiveSync = true
				}
			}
		} else if entry.adoptable && !ss.syncing.Load() && !ss.stopping.Load() && !ss.pause.Paused() &&
			(remainNum > 0 || len(rawIDs) > 1) {
			adoptProbe = true
		}
		ss.mu.Unlock()
		recordSolicitedPeerMeta()
		if len(out) > 0 {
			ss.sendOutboundRequests(out)
		}
		if attachActiveSync {
			ss.processChainInventorySession(peer, rawIDs, remainNum, maxTarget, activeSessionGen, entry.reqHead, entry.sentAt, entry.reqSummary)
		} else if adoptProbe {
			ss.maybeAdoptProbeChainInventory(peer, entry, rawIDs, remainNum, maxInvNum, maxTarget)
		}
		return
	}
	if !ss.syncing.Load() {
		wasRecent := ss.consumeRecentChainReqLocked(peer)
		ss.mu.Unlock()
		if !wasRecent {
			rejectUnsolicited()
			return
		}
		if ss.handler != nil && peer != nil && maxInvNum > 0 {
			ss.handler.recordRemoteSyncTip(peer, maxInvNum)
		}
		return
	}
	ps := ss.peers[peer.ID()]
	if ps == nil && peer == ss.syncPeer {
		ps = ss.ensurePeerStateLocked(peer)
	}
	if ps == nil || ps.peer != peer || !ps.chainRequested {
		wasRecent := ss.consumeRecentChainReqLocked(peer)
		ss.mu.Unlock()
		if !wasRecent {
			rejectUnsolicited()
			return
		}
		if ss.handler != nil && peer != nil && maxInvNum > 0 {
			ss.handler.recordRemoteSyncTip(peer, maxInvNum)
		}
		return
	}
	if !validAnchor(ps.chainRequestSummary) {
		gen := ss.sessionGen
		ss.mu.Unlock()
		ss.rejectSyncChainPeer(peer, gen, corepb.ReasonCode_BAD_PROTOCOL, "chain inventory anchor missing from locator")
		return
	}
	recordSolicitedTipLocked()
	sessionGen := ss.sessionGen
	reqHead := ps.chainRequestHead
	reqAt := ps.chainRequestAt
	reqSummary := ps.chainRequestSummary
	ss.mu.Unlock()
	recordSolicitedPeerMeta()
	if reqAt != (time.Time{}) {
		if now := ss.nowTime(); now.After(reqAt) && peer != nil {
			ss.peerScheduler().RecordRTT(peer.ID(), now.Sub(reqAt), now)
		}
	}

	ss.processChainInventorySession(peer, rawIDs, remainNum, maxTarget, sessionGen, reqHead, reqAt, reqSummary)
}

// maybeAdoptProbeChainInventory checks whether an out-of-session SYNC_BLOCK_CHAIN
// probe reply reveals an unseen ahead tip or competing fork branch. Because the
// remote peer already advanced its lastSyncBlockId to maxInvNum, we cannot
// legally re-send a lower-head SYNC_BLOCK_CHAIN on this connection; instead we
// adopt the reply directly into a new sync session on a tracked goroutine and
// fetch the advertised block IDs immediately.
func (ss *SyncService) maybeAdoptProbeChainInventory(peer *p2p.Peer, entry pendingChainProbe, rawIDs []decodedChainInventoryID, remainNum int64, maxInvNum, maxTarget uint64) {
	if ss == nil || peer == nil || ss.chain == nil || ss.stopping.Load() || ss.pause.Paused() {
		return
	}
	needsSync := remainNum > 0
	if !needsSync && len(rawIDs) > 1 {
		last := rawIDs[len(rawIDs)-1]
		var solid uint64
		if dp := ss.chain.DynProps(); dp != nil && dp.LatestSolidifiedBlockNum() > 0 {
			solid = uint64(dp.LatestSolidifiedBlockNum())
		}
		if last.number > 0 && uint64(last.number) > solid {
			curHead := ss.chain.CurrentBlock()
			if curHead == nil || uint64(last.number) > curHead.Number() {
				needsSync = true
			} else if localID, ok := ss.chain.BlockIDByNumber(uint64(last.number)); !ok || localID.Hash != last.hash {
				if !ss.chain.HasBlockInKhaosDB(last.hash) {
					needsSync = true
				}
			}
		}
	}
	if !needsSync || ss.pauseIfStopHeightReached() {
		return
	}
	if !ss.enterStartOp() {
		return
	}
	go func() {
		defer ss.startOpWG.Done()
		ss.adoptProbeChainInventory(peer, entry, rawIDs, remainNum, maxInvNum, maxTarget)
	}()
}

func (ss *SyncService) adoptProbeChainInventory(peer *p2p.Peer, entry pendingChainProbe, rawIDs []decodedChainInventoryID, remainNum int64, maxInvNum, maxTarget uint64) {
	if ss == nil || peer == nil || ss.chain == nil || ss.stopping.Load() || ss.pause.Paused() {
		return
	}
	if peer.IsClosed() || (ss.handler != nil && !ss.handler.isCurrentHandshakedPeer(peer)) {
		return
	}
	now := ss.nowTime()
	var initStartHeld bool
	releaseInitStart := func() {
		if initStartHeld {
			initStartHeld = false
			ss.initStartMu.Unlock()
		}
	}
	var startupSess *core.InsertSession
	releaseStartupSess := func() {
		if startupSess != nil {
			_ = startupSess.Finish()
			startupSess = nil
		}
	}
	defer func() {
		releaseStartupSess()
		releaseInitStart()
	}()

	ss.initStartMu.Lock()
	initStartHeld = true
	ss.mu.Lock()
	for {
		if ss.stopping.Load() || ss.pause.Paused() || ss.syncing.Load() || peer.IsClosed() ||
			(ss.handler != nil && !ss.handler.isCurrentHandshakedPeer(peer)) ||
			ss.hasPendingChainProbeLocked(peer) {
			ss.mu.Unlock()
			return
		}
		ss.drainMu.Lock()
		draining := ss.draining
		ss.drainMu.Unlock()
		if draining {
			ss.mu.Unlock()
			releaseStartupSess()
			releaseInitStart()
			ss.waitForDrain()
			if ss.stopping.Load() || ss.pause.Paused() {
				return
			}
			ss.initStartMu.Lock()
			initStartHeld = true
			ss.mu.Lock()
			continue
		}
		if startupSess == nil && ss.chain != nil && len(ss.importingHash) == 0 {
			ss.mu.Unlock()
			startupSess = ss.chain.BeginInsertSession()
			ss.mu.Lock()
			continue
		}
		break
	}
	suppressGapPrune := ss.chain != nil && startupSess == nil
	if !ss.initSessionLockedWithStartupOptions(now, false, suppressGapPrune) {
		ss.mu.Unlock()
		return
	}
	ss.sessionReason = "probe-divergence"
	sessionGen := ss.sessionGen
	ps, added := ss.addPeerStateLocked(peer)
	if !added {
		ss.doReset()
		ss.mu.Unlock()
		return
	}
	ps.chainRequested = true
	ps.chainSeq++
	ps.chainRequestHead = entry.reqHead
	ps.chainRequestAt = entry.sentAt
	ps.chainRequestSummary = entry.reqSummary
	ps.initialSyncRequested = true
	if maxInvNum > ps.lastInventoryNum {
		ps.lastInventoryNum = maxInvNum
	}
	if maxInvNum > ss.targetHeadNum.Load() {
		ss.targetHeadNum.Store(maxInvNum)
	}
	ss.mirrorLegacyLocked()
	ss.stageDiskMu.Lock()
	if ss.stopping.Load() || ss.pause.Paused() {
		ss.markStagedDiskPreservedLocked()
		ss.stageDiskMu.Unlock()
		syncdl.ApplySessionResetPlan(syncdl.PlanSessionQuiesce(), syncSessionResetApplier{service: ss})
		ss.mu.Unlock()
		return
	}
	triggerHandoffDrain := ss.handoffReconcileNeeded
	ss.stageDiskMu.Unlock()
	ss.mu.Unlock()
	releaseStartupSess()
	releaseInitStart()

	if ss.stopping.Load() || ss.pause.Paused() {
		return
	}
	var startHead uint64
	if head := ss.chain.CurrentBlock(); head != nil {
		startHead = head.Number()
	}
	fields := []any{
		"peer", peer.ID(),
		"localHead", startHead,
		"peerHead", maxInvNum,
	}
	if maxInvNum > startHead {
		fields = append(fields, "gap", maxInvNum-startHead)
	}
	fields = append(fields, "reason", "probe-divergence", "session", sessionGen)
	if ss.handler != nil {
		fields = append(fields, "peers", len(ss.handler.HandshakedPeers()))
	}
	syncLog.Info("Sync started", fields...)

	ss.processChainInventorySession(peer, rawIDs, remainNum, maxTarget, sessionGen, entry.reqHead, entry.sentAt, entry.reqSummary)
	if triggerHandoffDrain && ss.started.Load() && !ss.stopping.Load() && !ss.pause.Paused() {
		ss.triggerDrain()
	}
	if ss.syncing.Load() && !ss.stopping.Load() && !ss.pause.Paused() {
		ss.joinAvailablePeers()
	}
}

func (ss *SyncService) processChainInventorySession(peer *p2p.Peer, rawIDs []decodedChainInventoryID, remainNum int64, maxTarget uint64, sessionGen uint64, reqHead uint64, reqAt time.Time, reqSummary map[tcommon.Hash]struct{}) {
	// Phase 2: inspect unfiltered terminal ID for circularity & dishonest-peer
	// checks BEFORE applying --sync.stop-at truncation so honest peers whose
	// tip exceeds stopHeight are never falsely flagged as dishonest.
	ids := make([]types.BlockID, 0, len(rawIDs))
	stopHeight, stopConfigured := ss.configuredStopHeight()
	var (
		rawCount  int
		rawLastID types.BlockID
	)
	for _, bid := range rawIDs {
		if bid.number < 0 {
			ss.rejectSyncChainPeer(peer, sessionGen, corepb.ReasonCode_BAD_PROTOCOL, "negative block height")
			return
		}
		blockID := types.BlockID{
			Hash: bid.hash,
			Num:  uint64(bid.number),
		}
		rawCount++
		rawLastID = blockID
		if bid.number == 0 {
			continue
		}
		if stopConfigured && blockID.Num > stopHeight {
			continue
		}
		ids = append(ids, blockID)
	}
	// Reject malformed non-zero RemainNum responses below the batch size floor
	// (ChainInventoryMsgHandler.java:120 enforces len >= SYNC_FETCH_BATCH_NUM = 2000;
	// engine-less synthetic unit fixtures with short test inventories enforce >= 2).
	minRemainBatch := 2
	if ss.chain != nil && ss.chain.HasConsensusEngine() {
		minRemainBatch = maxChainInventorySize
	}
	if remainNum > 0 && len(rawIDs) < minRemainBatch {
		ss.rejectSyncChainPeer(peer, sessionGen, corepb.ReasonCode_BAD_PROTOCOL,
			fmt.Sprintf("truncated chain inventory (len=%d < %d) carries positive remainNum %d", len(rawIDs), minRemainBatch, remainNum))
		return
	}
	// Reject circular/regressive zero-remain inventories whose tail ID was
	// already in our SYNC_BLOCK_CHAIN locator summary (java-tron #7079).
	if remainNum == 0 && rawCount > 1 && len(reqSummary) > 0 {
		if _, inSummary := reqSummary[rawLastID.Hash]; inSummary {
			ss.rejectSyncChainPeer(peer, sessionGen, corepb.ReasonCode_SYNC_FAIL,
				fmt.Sprintf("terminal block #%d already in locator summary", rawLastID.Num))
			return
		}
	}
	var precheckHead types.BlockID
	if ss.chain != nil {
		if head := ss.chain.CurrentBlock(); head != nil {
			precheckHead = head.ID()
		}
	}
	solidNum := ss.solidBlockNum()
	canonicalKnown := make([]bool, len(ids))
	if ss.chain != nil && len(ids) > 0 {
		for i, id := range ids {
			if id.Num > precheckHead.Num {
				continue
			}
			if solidNum > 0 && id.Num <= solidNum {
				canonicalKnown[i] = true
				continue
			}
			if existing, ok := ss.chain.BlockIDByNumber(id.Num); ok && existing.Hash == id.Hash {
				canonicalKnown[i] = true
			}
		}
	}
	// Verify that the anchor ID links to our SYNC_BLOCK_CHAIN locator summary or
	// an already-known local block (ChainInventoryMsgHandler.java:132).
	if len(reqSummary) > 0 && len(rawIDs) > 0 {
		if _, inSummary := reqSummary[rawIDs[0].hash]; !inSummary {
			ss.rejectSyncChainPeer(peer, sessionGen, corepb.ReasonCode_BAD_PROTOCOL, "chain inventory anchor missing from locator")
			return
		}
	}
	if remainNum == 0 && rawCount > 0 && ss.handler != nil && peer != nil {
		lastID := rawLastID
		helloHead := ss.handler.peerHelloHead(peer)
		maxAdvNum := ss.handler.peerMaxRecentAdvBlockNum(peer, reqAt)
		if deliveredHead := ss.handler.peerDeliveredHead(peer); deliveredHead > maxAdvNum {
			maxAdvNum = deliveredHead
		}
		var dishonestReason string
		if helloHead > 0 && lastID.Num < helloHead {
			dishonestReason = fmt.Sprintf("inventory tip #%d (remain=0) below hello head #%d", lastID.Num, helloHead)
		} else if maxAdvNum > 0 && lastID.Num+1 < maxAdvNum {
			hasLast := false
			if len(ids) > 0 && ids[len(ids)-1] == lastID {
				hasLast = canonicalKnown[len(ids)-1]
			} else if ss.chain != nil && lastID.Num <= precheckHead.Num {
				if solidNum > 0 && lastID.Num <= solidNum {
					hasLast = true
				} else if existing, ok := ss.chain.BlockIDByNumber(lastID.Num); ok && existing.Hash == lastID.Hash {
					hasLast = true
				}
			}
			if !hasLast && ss.chain != nil {
				hasLast = ss.chain.HasBlockInKhaosDB(lastID.Hash)
			}
			if hasLast {
				dishonestReason = fmt.Sprintf("inventory tip #%d (remain=0) below recent adv block #%d", lastID.Num, maxAdvNum)
			}
		}
		if dishonestReason != "" {
			ss.rejectDishonestSyncPeer(peer, sessionGen, dishonestReason, lastID.Num, helloHead, maxAdvNum)
			return
		}
	}

	// Phase 3: re-acquire ss.mu, verify session/request continuity, and apply.
	ss.mu.Lock()
	if !ss.syncing.Load() || ss.sessionGen != sessionGen {
		ss.mu.Unlock()
		return
	}
	ps := ss.peers[peer.ID()]
	if ps == nil && peer == ss.syncPeer {
		ps = ss.ensurePeerStateLocked(peer)
	}
	if ps == nil || ps.peer != peer || !ps.chainRequested {
		ss.mu.Unlock()
		return
	}
	ps.chainRequested = false
	ps.chainRequestHead = 0
	ps.chainRequestSummary = nil
	if ps.fetchTimer != nil && ps.inflight == 0 {
		ps.fetchSeq++
		ps.fetchTimer.Stop()
		ps.fetchTimer = nil
		ps.fetchDeadline = time.Time{}
		ps.fetchHardDeadline = time.Time{}
	}
	if len(ids) > 0 {
		if ps.advertisedHashes == nil || len(ps.advertisedHashes) > maxChainInventorySize*4 {
			ps.advertisedHashes = make(map[tcommon.Hash]struct{}, len(ids))
		}
		for _, id := range ids {
			ps.advertisedHashes[id.Hash] = struct{}{}
		}
	}
	if len(rawIDs) > 0 {
		ps.inventoryResponses++
		window := syncdl.NewFetchWindow(rawLastID.Num, maxChainInventorySize)
		ps.lastInventoryNum, ps.minFetchNum = window.Max, window.Min
	}
	if ss.handler != nil {
		if rawCount > 0 && (rawLastID.Num > precheckHead.Num || remainNum > 0) {
			if hps := ss.handler.lookupPeerState(peer); hps != nil {
				hps.recordBlockActivity(time.Now())
			}
		}
		if len(rawIDs) > 0 {
			ss.handler.resetSyncTimeout(peer)
		}
	}
	var currentHead types.BlockID
	if ss.chain != nil {
		if head := ss.chain.CurrentBlock(); head != nil {
			currentHead = head.ID()
		}
	}
	if currentSolid := ss.solidBlockNum(); currentSolid > solidNum {
		solidNum = currentSolid
	}
	precheckValid := false
	if ss.chain != nil {
		if currentHead == precheckHead {
			precheckValid = true
		} else if currentHead.Num > precheckHead.Num {
			if solidNum > 0 && precheckHead.Num <= solidNum {
				precheckValid = true
			} else if existing, ok := ss.chain.BlockIDByNumber(precheckHead.Num); ok && existing.Hash == precheckHead.Hash {
				precheckValid = true
			}
		}
	}
	var readyThrough uint64
	if ss.chain != nil {
		if ready := syncdl.ReadStagedBodyReadyDrainLimit(ss.chain.DB(), currentHead.Num+1); ready.Valid() {
			readyThrough = ready.Limit
		}
	}
	candidates := syncdl.BuildInventoryCandidates(ids, &syncInventoryCandidateFactReader{
		readyThrough:  readyThrough,
		service:       ss,
		peerState:     ps,
		headNum:       currentHead.Num,
		solidNum:      solidNum,
		precheckHead:  precheckHead.Num,
		precheckValid: precheckValid,
		ids:           ids,
		canonical:     canonicalKnown,
	})

	now := time.Now()
	var prunedStale []rawdb.SyncStagedBlockDelete
	if remainNum == 0 && currentHead.Num > 0 && len(ss.blockBuffer) > 0 {
		_, prunedStale = ss.pruneStaleBlockBufferLocked(currentHead.Num, now, false)
	}
	sessionApplier := &syncChainInventorySessionRunApplier{
		service:         ss,
		peerState:       ps,
		sessionGen:      sessionGen,
		now:             now,
		inventoryBlocks: len(rawIDs),
		remainNum:       remainNum,
		peerID:          peer.ID(),
	}
	inventorySession := syncdl.ApplyChainInventorySessionRun(syncdl.ChainInventorySessionRunInput{
		Inventory: syncdl.ChainInventoryInput{
			CurrentTarget:  ss.targetHeadNum.Load(),
			MaxTarget:      maxTarget,
			RequestHead:    reqHead,
			HasRequestHead: true,
			ExistingQueued: len(ps.fetchList),
			RemainNum:      remainNum,
			InventoryLimit: maxChainInventorySize,
			Candidates:     candidates,
		},
	}, sessionApplier)
	ss.mu.Unlock()
	if len(prunedStale) > 0 {
		ss.deletePrunedStagedBodies(prunedStale, currentHead.Num, sessionGen)
	}

	if remainNum > 0 && inventorySession.Inventory.Inventory.Done && len(ids) > 0 {
		syncLog.Info("Ignoring non-advancing sync inventory from lagging peer",
			"peer", peer.ID(),
			"requestHead", reqHead,
			"inventoryTip", ids[len(ids)-1].Num,
			"reportedRemain", remainNum)
	}
	syncdl.ApplyChainInventoryPostLockPlan(inventorySession.Inventory.PostLock, syncChainInventoryPostLockApplier{service: ss})
	syncdl.ApplyPostInventoryRunPostLockPlan(inventorySession.PostInventory.Plan, syncFetchRefillDispatchApplier{service: ss, out: sessionApplier.out}, sessionApplier)
}

type syncInventoryCandidateFactReader struct {
	readyThrough  uint64
	service       *SyncService
	peerState     *syncPeerState
	headNum       uint64
	solidNum      uint64
	precheckHead  uint64
	precheckValid bool
	ids           []types.BlockID
	canonical     []bool
	nextIdx       int
}

func (r *syncInventoryCandidateFactReader) HasCanonicalInventoryBlock(id types.BlockID) bool {
	idx := -1
	if r.nextIdx < len(r.ids) && r.ids[r.nextIdx] == id {
		idx = r.nextIdx
		r.nextIdx++
	}
	if r.service == nil || r.service.chain == nil || id.Num > r.headNum {
		return false
	}
	if r.solidNum > 0 && id.Num <= r.solidNum {
		return true
	}
	if r.precheckValid && idx >= 0 && id.Num <= r.precheckHead {
		return r.canonical[idx]
	}
	existing, ok := r.service.chain.BlockIDByNumber(id.Num)
	return ok && existing.Hash == id.Hash
}

func (r syncInventoryCandidateFactReader) HasKhaosInventoryBlock(id types.BlockID) bool {
	if r.service == nil || r.service.chain == nil {
		return false
	}
	return r.service.chain.HasBlockInKhaosDB(id.Hash)
}

func (r syncInventoryCandidateFactReader) HasBufferedInventoryBlock(id types.BlockID) bool {
	if r.service == nil {
		return false
	}
	if r.service.chain != nil && id.Num > r.headNum && id.Num <= r.readyThrough {
		if row, ok, err := rawdb.ReadSyncStagedBlockMetadata(r.service.chain.DB(), id.Num); err == nil && ok && row.Hash == id.Hash {
			return true
		}
	}
	if _, ok := r.service.importingHash[id.Hash]; ok {
		importDuplicateInventoryCounter.Inc(1)
		return true
	}
	if _, ok := r.service.stagingHash[id.Hash]; ok {
		return true
	}
	_, ok := r.service.bufferedHash[id.Hash]
	return ok
}

func (r syncInventoryCandidateFactReader) HasRequestedInventoryBlock(id types.BlockID) bool {
	if r.service == nil {
		return false
	}
	_, ok := r.service.requested[id.Hash]
	return ok
}

func (r syncInventoryCandidateFactReader) PeerRequestedInventoryBlock(id types.BlockID) bool {
	if r.peerState == nil {
		return false
	}
	if _, ok := r.peerState.requestedHashes[id.Hash]; ok {
		return true
	}
	if r.service != nil && r.service.handler != nil && r.peerState.peer != nil {
		return r.service.handler.hasRemoteSyncFetched(r.peerState.peer, id.Hash)
	}
	return false
}

// A locator advertises potential work. Only nextFetchBatchLocked may
// reserve the path, so one idle peer cannot monopolize a whole inventory.
func (r syncInventoryCandidateFactReader) ReserveInventoryBlockPath(_ types.BlockID) bool {
	return r.service != nil
}

type syncChainInventorySessionRunApplier struct {
	service         *SyncService
	peerState       *syncPeerState
	sessionGen      uint64
	now             time.Time
	inventoryBlocks int
	remainNum       int64
	peerID          string
	out             []outboundSyncRequest
}

func (a *syncChainInventorySessionRunApplier) AppendAcceptedInventory(ids []types.BlockID) {
	(&syncChainInventoryApplier{service: a.service, peerState: a.peerState}).AppendAcceptedInventory(ids)
}

func (a *syncChainInventorySessionRunApplier) UpdateInventoryProgress(remainNum int64, target syncdl.InventoryTargetUpdate, hasTarget bool, stageTarget uint64, hasStageTarget bool) {
	(&syncChainInventoryApplier{service: a.service, peerState: a.peerState}).UpdateInventoryProgress(remainNum, target, hasTarget, stageTarget, hasStageTarget)
}

func (a *syncChainInventorySessionRunApplier) MarkInventoryDone() {
	(&syncChainInventoryApplier{service: a.service, peerState: a.peerState}).MarkInventoryDone()
}

func (a *syncChainInventorySessionRunApplier) ResetSyncUnderLock() {
	(syncPostInventorySettlementApplier{service: a.service}).ResetSyncUnderLock()
}

func (a *syncChainInventorySessionRunApplier) MirrorLegacyUnderLock() {
	(syncPostInventorySettlementApplier{service: a.service}).MirrorLegacyUnderLock()
}

func (a *syncChainInventorySessionRunApplier) TryFindSyncPeer() {
	(syncPostInventorySettlementApplier{service: a.service}).TryFindSyncPeer()
}

func (a *syncChainInventorySessionRunApplier) FinishSync() {
	if a.sessionGen != 0 {
		a.service.finishSyncGen(a.sessionGen)
		return
	}
	(syncPostInventorySettlementApplier{service: a.service}).FinishSync()
}

func (a *syncChainInventorySessionRunApplier) ChainInventoryApplied() {
	syncLog.Debug("Chain inventory received",
		"blocks", a.inventoryBlocks, "queued", len(a.peerState.fetchList), "remaining", a.remainNum, "peer", a.peerID)
}

func (a *syncChainInventorySessionRunApplier) RefillFetchSlotsAfterInventory() int {
	a.out = a.service.fillFetchSlotsLocked(a.now)
	return len(a.out)
}

func (a *syncChainInventorySessionRunApplier) PostInventoryRunProgress() syncdl.SessionProgress {
	progress := a.service.sessionProgressLocked()
	if progress.ShouldRestartForStalledRetries() {
		a.service.protectReadyPrefixLocked(&progress)
	}
	return progress
}

func (ss *SyncService) fetchNextBatch() {
	ss.mu.Lock()
	if ss.syncPeer != nil {
		ss.ensurePeerStateLocked(ss.syncPeer)
	}
	out := ss.fillFetchSlotsLocked(ss.nowTime())
	progress := ss.sessionProgressLocked()
	refill := syncdl.ApplyFetchRefillRun(syncdl.FetchRefillRunInput{
		OutboundRequests: len(out),
		Progress:         progress,
	}, syncFetchRefillRunApplier{service: ss})
	ss.mu.Unlock()
	syncdl.ApplyFetchRefillRunPostLockPlan(refill.Plan, syncFetchRefillDispatchApplier{service: ss, out: out})
}

func (ss *SyncService) fillFetchSlotsLocked(now time.Time) []outboundSyncRequest {
	ss.ensureSessionMapsLocked()
	if now.IsZero() {
		now = ss.nowTime()
	}
	var out []outboundSyncRequest
	// Prioritize head-of-line straggler hedges BEFORE far-ahead runahead refills
	// so eligible fast peers never spend their 400ms pacing slot on higher blocks
	// while the lowest-height head-of-line batch is overdue for hedging.
	if ss.backpressureHolding() {
		ss.armBackpressureWait()
		if len(ss.activeHedges) > 0 {
			ss.armHedgeTimerLocked(now)
		}
		return nil
	}
	backpressured := ss.updateFetchBackpressureLocked()
	if backpressured {
		// One recovery batch for the entire session, including timer refills.
		if len(ss.activeHedges) > 0 {
			ss.armHedgeTimerLocked(now)
			return nil
		}
		for _, ps := range ss.peers {
			if ps != nil && ps.inflight > 0 {
				return nil
			}
		}
	}
	if hedgeOut := ss.maybePlanSyncHedgesLocked(now); len(hedgeOut) > 0 {
		out = append(out, hedgeOut...)
	}
	effectiveTipNum := ss.effectiveSyncTipLocked()
	orderedPeers := ss.orderedSessionPeersLocked(now)
	for _, ps := range orderedPeers {
		eligibility := syncdl.FetchSlotEligibilityInput{}
		if ps != nil {
			peerHedges := 0
			if ps.peer != nil {
				peerHedges = ss.peerActiveHedgeCountLocked(ps.peer.ID())
			}
			eligibility.PeerPresent = ps.peer != nil
			eligibility.Done = ps.done
			eligibility.ChainRequested = ps.chainRequested || ss.hasPendingChainProbeLocked(ps.peer)
			eligibility.Inflight = ps.inflight + peerHedges
		}
		applier := &syncFetchSlotRefillApplier{service: ss, peerState: ps, now: now, effectiveTipNum: effectiveTipNum}
		applyResult := syncdl.ApplyFetchSlotRefillOwned(syncdl.FetchSlotRefillInput{Eligibility: eligibility}, applier)
		if !applyResult.Plan.Eligible {
			continue
		}
		if applyResult.RequestInventory {
			out = append(out, outboundSyncRequest{
				peer:       ps.peer,
				peerState:  ps,
				sessionGen: ss.sessionGen,
				reqSeq:     ps.chainSeq,
				chain:      true,
			})
		}
		if applyResult.SendFetch {
			out = append(out, outboundSyncRequest{
				peer:       ps.peer,
				peerState:  ps,
				sessionGen: ss.sessionGen,
				reqSeq:     ps.fetchReqSeq,
				blocks:     applyResult.SlotPlan.Batch,
			})
		}
		// At high water keep exactly one peer feeding the small contiguous
		// anti-starvation strip. Already-requested bodies remain accepted and
		// the local drain continues; arm a wake timer on remaining idle peers
		// so they never stall without a fetchDelayTimer once backpressure clears (#7029).
		if backpressured && applyResult.SendFetch {
			for _, other := range orderedPeers {
				if other != nil && other != ps && other.peer != nil && !other.done &&
					!other.chainRequested && other.inflight == 0 &&
					ss.peerActiveHedgeCountLocked(other.peer.ID()) == 0 &&
					len(other.fetchList) > 0 && other.fetchDelayTimer == nil {
					ss.armPeerDelayTimerLocked(other, minFetchRequestInterval)
				}
			}
			break
		}
	}
	ss.armHedgeTimerLocked(now)
	return out
}

func (ss *SyncService) updateFetchBackpressureLocked() bool {
	if ss.fetchBackpressured {
		if ss.bufferedBytes <= resumeBufferedRunaheadBytes {
			ss.fetchBackpressured = false
		}
	} else if ss.bufferedBytes >= maxBufferedRunaheadBytes {
		ss.fetchBackpressured = true
	}
	return ss.fetchBackpressured
}

func (ss *SyncService) withinRunaheadBudgetLocked(bid types.BlockID, effectiveTipNum uint64) bool {
	if bid.Num <= effectiveTipNum {
		return true
	}
	if bid.Num-effectiveTipNum > maxBufferedRunaheadBlocks {
		return false
	}
	if ss.fetchBackpressured && bid.Num-effectiveTipNum > alwaysFetchRunaheadBlocks {
		return false
	}
	return true
}

func (ss *SyncService) effectiveSyncTipLocked() uint64 {
	var tip uint64
	if ss != nil && ss.chain != nil {
		if head := ss.chain.CurrentBlock(); head != nil {
			tip = head.Number()
		}
	}
	if ss.syncedTipNum > tip {
		tip = ss.syncedTipNum
	}
	return tip
}

func (ss *SyncService) assignRetryLocked(ps *syncPeerState, effectiveTipNum uint64) {
	if len(ss.retryList) == 0 {
		return
	}
	window := syncdl.FetchWindow{Min: ps.minFetchNum, Max: ps.lastInventoryNum}
	plan := syncdl.PlanRetryAssignment(ss.retryList, func(bid types.BlockID) syncdl.RetryCandidateFacts {
		if stopHeight, configured := ss.configuredStopHeight(); configured && bid.Num > stopHeight {
			return syncdl.RetryCandidateFacts{KnownOrRequested: true}
		}
		facts := syncdl.RetryCandidateFacts{KnownOrRequested: ss.hasBlockOrRequestLocked(bid)}
		if facts.KnownOrRequested {
			return facts
		}
		if !ss.withinRunaheadBudgetLocked(bid, effectiveTipNum) {
			return facts
		}
		facts.InWindow = window.Contains(bid)
		if facts.InWindow && (ps.inventoryResponses > 0 || len(ps.advertisedHashes) > 0) {
			if _, advertised := ps.advertisedHashes[bid.Hash]; !advertised {
				facts.InWindow = false
			}
		}
		if facts.InWindow {
			facts.PeerRequested = ss.hasPeerRequestedBlockLocked(ps, bid.Hash)
		}
		if facts.InWindow && !facts.PeerRequested {
			facts.ReservedPath = !ss.blockPath.Conflicts(bid)
		}
		return facts
	})
	syncdl.ApplyRetryAssignmentPlan(plan, syncRetryAssignmentApplier{service: ss, peerState: ps})
}

func (ss *SyncService) hasPeerRequestedBlockLocked(ps *syncPeerState, hash tcommon.Hash) bool {
	if ps == nil {
		return false
	}
	if _, ok := ps.requestedHashes[hash]; ok {
		return true
	}
	if ss != nil && ss.handler != nil && ps.peer != nil {
		return ss.handler.hasRemoteSyncFetched(ps.peer, hash)
	}
	return false
}

func (ss *SyncService) nextFetchBatchLocked(ps *syncPeerState, effectiveTipNum uint64) []types.BlockID {
	if len(ps.fetchList) == 0 {
		return nil
	}
	batch, remaining := syncdl.DrainNextFetchBatchPrefix(ps.fetchList, maxFetchBatch, func(bid types.BlockID) syncdl.FetchCandidateFacts {
		if stopHeight, configured := ss.configuredStopHeight(); configured && bid.Num > stopHeight {
			return syncdl.FetchCandidateFacts{KnownOrRequested: true}
		}
		if !ss.withinRunaheadBudgetLocked(bid, effectiveTipNum) {
			return syncdl.FetchCandidateFacts{Deferred: true}
		}
		if ss.blockPath.Conflicts(bid) && bid.Num > effectiveTipNum {
			// Keep alternatives until the active owner succeeds or leaves.
			if _, buffered := ss.blockBuffer[bid.Num]; !buffered {
				return syncdl.FetchCandidateFacts{Deferred: true}
			}
		}
		facts := syncdl.FetchCandidateFacts{KnownOrRequested: ss.hasBlockOrRequestLocked(bid)}
		if !facts.KnownOrRequested {
			facts.PeerRequested = ss.hasPeerRequestedBlockLocked(ps, bid.Hash)
			if !facts.PeerRequested {
				facts.ReservedPath = ss.reserveBlockPathLocked(bid)
			}
		}
		return facts
	})
	ps.fetchList = remaining
	return batch
}

func (ss *SyncService) hasBlockOrRequestLocked(bid types.BlockID) bool {
	if _, ok := ss.importingHash[bid.Hash]; ok {
		importDuplicateFetchCounter.Inc(1)
		return true
	}
	if ss.blockPath.Conflicts(bid) {
		return true
	}
	if _, ok := ss.requested[bid.Hash]; ok {
		return true
	}
	if _, ok := ss.stagingHash[bid.Hash]; ok {
		return true
	}
	if _, ok := ss.bufferedHash[bid.Hash]; ok {
		return true
	}
	headNum := ss.chain.CurrentBlock().Number()
	if bid.Num <= headNum {
		if solidNum := ss.solidBlockNum(); solidNum > 0 && bid.Num <= solidNum {
			return true
		}
		if existing, ok := ss.chain.BlockIDByNumber(bid.Num); ok && existing.Hash == bid.Hash {
			return true
		}
	}
	return ss.chain.HasBlockInKhaosDB(bid.Hash)
}

func (ss *SyncService) reserveBlockPathLocked(bid types.BlockID) bool {
	var ok bool
	ss.blockPath, ok = ss.blockPath.Reserve(bid)
	return ok
}

func (ss *SyncService) sendOutboundRequests(out []outboundSyncRequest) {
	for _, req := range out {
		if req.peer == nil {
			continue
		}
		if req.chain {
			ss.sendSyncBlockChainForReq(req)
			continue
		}
		if req.hedge != nil {
			ss.sendHedgeFetchBlocksReq(req)
			continue
		}
		ss.sendFetchBlocksReq(req)
	}
}

func (ss *SyncService) sendFetchBlocks(peer *p2p.Peer, batch []types.BlockID) {
	if ss == nil || peer == nil || len(batch) == 0 || ss.stopping.Load() {
		return
	}
	ss.mu.Lock()
	if !ss.syncing.Load() {
		ss.mu.Unlock()
		return
	}
	ps := ss.peers[peer.ID()]
	if ps == nil || ps.peer != peer {
		ss.mu.Unlock()
		return
	}
	if ps.pendingReqSeq == nil {
		ps.pendingReqSeq = make(map[tcommon.Hash]uint64, len(batch))
	}
	var seq uint64
	for _, bid := range batch {
		if s := ps.pendingReqSeq[bid.Hash]; s != 0 {
			seq = s
			break
		}
	}
	if seq == 0 {
		ps.fetchReqSeq++
		seq = ps.fetchReqSeq
		for _, bid := range batch {
			if _, ok := ps.pending[bid.Hash]; ok {
				ps.pendingReqSeq[bid.Hash] = seq
			}
		}
	}
	req := outboundSyncRequest{
		peer:       peer,
		peerState:  ps,
		sessionGen: ss.sessionGen,
		reqSeq:     seq,
		blocks:     batch,
	}
	ss.mu.Unlock()
	ss.sendFetchBlocksReq(req)
}

func (ss *SyncService) sendFetchBlocksReq(req outboundSyncRequest) {
	peer := req.peer
	batch := req.blocks
	if ss == nil || len(batch) == 0 || peer == nil || ss.stopping.Load() {
		return
	}
	if req.sessionGen == 0 || req.peerState == nil || req.reqSeq == 0 {
		return
	}
	// Pre-marshal the common full-batch frame off-lock, then validate ownership
	// and enqueue atomically under ss.mu so timeout failover or reassignment
	// cannot interleave between validation and peerTrySend.
	hashes := make([]tcommon.Hash, len(batch))
	ids := make([][]byte, len(batch))
	for i, bid := range batch {
		hashes[i] = bid.Hash
		ids[i] = hashes[i][:]
	}
	data, _ := proto.Marshal(&corepb.Inventory{
		Type: corepb.Inventory_BLOCK,
		Ids:  ids,
	})

	ss.mu.Lock()
	if ss.stopping.Load() || ss.pause.Paused() || !ss.syncing.Load() || ss.sessionGen != req.sessionGen {
		ss.mu.Unlock()
		return
	}
	ps := ss.peers[peer.ID()]
	if ps == nil || ps != req.peerState || ps.peer != peer {
		ss.mu.Unlock()
		return
	}
	validBatch := make([]types.BlockID, 0, len(batch))
	for _, bid := range batch {
		if _, ok := ps.pending[bid.Hash]; !ok {
			continue
		}
		if ps.pendingReqSeq == nil || ps.pendingReqSeq[bid.Hash] != req.reqSeq {
			continue
		}
		validBatch = append(validBatch, bid)
	}
	if len(validBatch) == 0 {
		ss.mu.Unlock()
		return
	}
	if len(validBatch) != len(batch) {
		hashes = make([]tcommon.Hash, len(validBatch))
		ids = make([][]byte, len(validBatch))
		for i, bid := range validBatch {
			hashes[i] = bid.Hash
			ids[i] = hashes[i][:]
		}
		data, _ = proto.Marshal(&corepb.Inventory{
			Type: corepb.Inventory_BLOCK,
			Ids:  ids,
		})
	}
	req.blocks = validBatch
	if ss.backpressureHolding() {
		ss.rollbackUnsentFetchBatchReqLocked(req)
		ss.armBackpressureWait()
		ss.mu.Unlock()
		return
	}
	sendNow := ss.nowTime()
	if !ps.lastFetchSentAt.IsZero() && sendNow.Sub(ps.lastFetchSentAt) < minFetchRequestInterval {
		ss.rollbackUnsentFetchBatchReqLocked(req)
		wait := minFetchRequestInterval - sendNow.Sub(ps.lastFetchSentAt)
		ss.armPeerDelayTimerLocked(ps, wait)
		ss.mu.Unlock()
		return
	}
	sent := peerTrySend(peer, p2p.MsgFetchInvData, data)
	if !sent {
		ss.rollbackUnsentFetchBatchReqLocked(req)
		ss.mu.Unlock()
		return
	}
	sendNow = ss.nowTime()
	ss.armPeerFetchTimerLocked(ps)
	ps.lastFetchSentAt = sendNow
	if next := sendNow.Add(minFetchRequestInterval); next.After(ps.nextFetchAt) {
		ps.nextFetchAt = next
	}
	ps.batchStartedAt = sendNow
	ps.batchLastProgressAt = sendNow
	ps.batchFirstRecvAt = time.Time{}
	ss.syncSchedulerInFlightLocked(peer.ID())
	ss.armHedgeTimerLocked(sendNow)
	if ss.handler != nil {
		ss.handler.recordRemoteSyncFetchedHashes(peer, hashes)
	}
	ss.mu.Unlock()
	syncLog.Trace("Fetch sent", "blocks", len(validBatch), "peer", peer.ID())
}

func (ss *SyncService) rollbackUnsentFetchBatchReq(req outboundSyncRequest) {
	if ss == nil {
		return
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.rollbackUnsentFetchBatchReqLocked(req)
}

func (ss *SyncService) rollbackUnsentFetchBatchReqLocked(req outboundSyncRequest) {
	peer := req.peer
	batch := req.blocks
	if ss == nil || peer == nil || len(batch) == 0 || req.sessionGen == 0 || req.peerState == nil || req.reqSeq == 0 {
		return
	}
	if !ss.syncing.Load() || ss.sessionGen != req.sessionGen {
		return
	}
	ps := ss.peers[peer.ID()]
	if ps == nil || ps != req.peerState || ps.peer != peer {
		return
	}
	peerID := peer.ID()
	rolled := 0
	for _, bid := range batch {
		if _, ok := ps.pending[bid.Hash]; !ok {
			continue
		}
		if ps.pendingReqSeq == nil || ps.pendingReqSeq[bid.Hash] != req.reqSeq {
			continue
		}
		delete(ps.pending, bid.Hash)
		delete(ps.pendingIDs, bid.Hash)
		delete(ps.pendingReqSeq, bid.Hash)
		delete(ps.requestedHashes, bid.Hash)
		if ss.requested[bid.Hash] == peerID {
			delete(ss.requested, bid.Hash)
		}
		ps.inflight--
		rolled++
		if !ss.hasBlockOrRequestLocked(bid) {
			queued := false
			for _, existing := range ss.retryList {
				if existing.Hash == bid.Hash {
					queued = true
					break
				}
			}
			if !queued {
				ss.retryList = append(ss.retryList, bid)
			}
		}
	}
	if ps.inflight < 0 {
		ps.inflight = 0
	}
	if ps.inflight == 0 && !ps.chainRequested && ps.fetchTimer != nil {
		ps.fetchSeq++
		ps.fetchTimer.Stop()
		ps.fetchTimer = nil
		ps.fetchDeadline = time.Time{}
		ps.fetchHardDeadline = time.Time{}
	}
	if rolled > 0 && !ss.stopping.Load() && !ps.done && ps.fetchDelayTimer == nil {
		ss.armPeerDelayTimerLocked(ps, minFetchRequestInterval)
	}
	ss.syncSchedulerInFlightLocked(peerID)
	ss.mirrorLegacyLocked()
}

func (ss *SyncService) runTimerCallback(fn func()) {
	if ss == nil || fn == nil {
		return
	}
	ss.timerMu.Lock()
	if ss.stopping.Load() {
		ss.timerMu.Unlock()
		return
	}
	ss.timerWG.Add(1)
	ss.timerMu.Unlock()
	defer ss.timerWG.Done()
	fn()
}

func (ss *SyncService) armPeerDelayTimerLocked(ps *syncPeerState, wait time.Duration) {
	if ps == nil || ps.peer == nil || ss.stopping.Load() {
		return
	}
	if ps.fetchDelayTimer != nil {
		ps.fetchDelayTimer.Stop()
	}
	ps.delaySeq++
	delaySeq := ps.delaySeq
	gen := ss.sessionGen
	targetPS := ps
	peerID := ps.peer.ID()
	ps.fetchDelayTimer = time.AfterFunc(wait, func() {
		ss.runTimerCallback(func() {
			ss.onPeerFetchReadyBound(gen, targetPS, delaySeq, peerID)
		})
	})
}

func (ss *SyncService) onPeerFetchReady(peerID string) {
	ss.mu.Lock()
	if ss.stopping.Load() || !ss.syncing.Load() || ss.pause.Paused() {
		ss.mu.Unlock()
		return
	}
	ps := ss.peers[peerID]
	if ps == nil {
		ss.mu.Unlock()
		return
	}
	gen := ss.sessionGen
	delaySeq := ps.delaySeq
	ss.mu.Unlock()
	ss.onPeerFetchReadyBound(gen, ps, delaySeq, peerID)
}

func (ss *SyncService) onPeerFetchReadyBound(gen uint64, targetPS *syncPeerState, delaySeq uint64, peerID string) {
	ss.mu.Lock()
	if ss.stopping.Load() || !ss.syncing.Load() || ss.pause.Paused() || ss.sessionGen != gen {
		ss.mu.Unlock()
		return
	}
	ps := ss.peers[peerID]
	if ps == nil || ps != targetPS || ps.delaySeq != delaySeq {
		ss.mu.Unlock()
		return
	}
	ps.fetchDelayTimer = nil
	out := ss.fillFetchSlotsLocked(ss.nowTime())
	progress := ss.sessionProgressLocked()
	refill := syncdl.ApplyFetchRefillRun(syncdl.FetchRefillRunInput{
		OutboundRequests: len(out),
		Progress:         progress,
	}, syncFetchRefillRunApplier{service: ss})
	ss.mu.Unlock()
	if ss.stopping.Load() {
		return
	}
	syncdl.ApplyFetchRefillRunPostLockPlan(refill.Plan, syncFetchRefillDispatchApplier{service: ss, out: out})
}

// HandleBlock processes a received block during sync.
// Returns true if the block was consumed by sync, false if it should be handled
// as a broadcast. `raw` is the block's exact wire bytes (the decode source);
// the buffer stores those rather than the decoded block. Callers without the
// original bytes may pass nil — they are re-marshaled from `block`.
func (ss *SyncService) HandleBlock(peer *p2p.Peer, block *types.Block, raw []byte) bool {
	if block == nil || block.Timestamp() >= time.Now().UnixMilli()+maxAdvBlockFutureMs {
		return false
	}
	return ss.handleFetchedBlock(peer, block.ID(), block, raw)
}

func (ss *SyncService) handleFetchedBlock(peer *p2p.Peer, id types.BlockID, block *types.Block, raw []byte) (consumed bool) {
	// A live request can outlive its tracker across sync startup.
	if ss.handler != nil && peer != nil {
		defer func() {
			if consumed {
				if ps := ss.handler.lookupPeerState(peer); ps != nil {
					ps.consumeAdvBlockRequest(id.Hash)
				}
				ss.handler.discardNextBlockFetch(id.Hash)
			}
		}()
	}
	if ss.stopping.Load() || peer == nil {
		return true
	}
	ss.mu.Lock()
	if !ss.syncing.Load() {
		ss.mu.Unlock()
		if ss.consumeLateHedgeDuplicate(peer, id, ss.nowTime()) {
			return true
		}
		return false
	}
	ps := ss.peers[peer.ID()]
	if ps == nil && peer == ss.syncPeer {
		ps = ss.ensurePeerStateLocked(peer)
	}
	inPrimary := ps != nil && ps.peer == peer && id.Num != 0 && ps.pending[id.Hash] == id.Num
	hb := ss.findActiveHedgeForPeerBlockLocked(peer, id)
	if !inPrimary && hb == nil {
		now := ss.nowTime()
		if ss.isExpectedLateSyncDuplicateLocked(peer, ps, id, now) {
			if ps != nil && ps.peer == peer {
				ps.remoteResidualUntil = time.Time{}
				ss.syncSchedulerInFlightLocked(peer.ID())
			}
			ss.mu.Unlock()
			return true
		}
		if rejectErr := ss.checkMismatchedHedgeResponseLocked(peer, ps, id); rejectErr != nil {
			out := ss.penalizeInvalidHedgeSenderLocked(peer, id.Num, rejectErr)
			ss.mu.Unlock()
			ss.disconnectInvalidHedgePeer(peer, id.Num, rejectErr)
			if len(out) > 0 {
				ss.sendOutboundRequests(out)
			}
			return true
		}
		ss.mu.Unlock()
		return false
	}
	counterpartHedges := ss.findAllHedgesForBlockLocked(id.Hash)
	if hb != nil || len(counterpartHedges) > 0 {
		return ss.handleHedgedFetchedBlockLocked(peer, ps, id, block, raw, inPrimary, hb)
	}
	receiptApplier := &syncFetchReceiptSessionRunApplier{
		syncFetchReceiptSettlementApplier: &syncFetchReceiptSettlementApplier{
			service:   ss,
			peerState: ps,
			blockHash: id.Hash,
		},
		peer:  peer,
		id:    id,
		block: block,
		raw:   raw,
	}
	receipt := syncdl.AcknowledgeFetchReceipt(syncdl.FetchReceiptState{
		Inflight:   ps.inflight,
		Pending:    ps.pending,
		PendingIDs: ps.pendingIDs,
	}, id.Hash, id.Num)
	receiptApplier.batchDone = receipt.BatchDone
	plan := syncdl.PlanFetchReceiptRun(syncdl.FetchReceiptRunInput{Receipt: receipt})
	syncdl.ApplyFetchReceiptRunLockedPreBufferPlan(plan, receiptApplier)
	if !plan.Settlement.Accepted {
		ss.mu.Unlock()
		return true
	}
	delete(ps.pendingReqSeq, id.Hash)
	delete(ss.retiredIndeterminateHedges, id.Hash)
	ps.blocksReceived++
	recvNow := ss.nowTime()
	if ps.batchStartedAt.IsZero() {
		ps.batchStartedAt = recvNow
	}
	if ps.batchFirstRecvAt.IsZero() {
		ps.batchFirstRecvAt = recvNow
	}
	deliveryElapsed := deliveryInterval(ps, recvNow)
	ps.batchLastProgressAt = recvNow
	ps.batchReceivedCount++
	rawSize := len(raw)
	if rawSize == 0 && block != nil {
		rawSize = proto.Size(block.Proto())
	}
	ss.observeFetchedBlockBytes(rawSize)
	ps.batchDeliveredBytes += int64(rawSize)
	if receipt.BatchDone {
		if !ps.batchFirstRecvAt.IsZero() && !ps.batchStartedAt.IsZero() {
			ss.peerScheduler().RecordRTT(peer.ID(), ps.batchFirstRecvAt.Sub(ps.batchStartedAt), recvNow)
		}

		ss.syncSchedulerInFlightLocked(peer.ID())
	}
	if ss.handler != nil {
		now := time.Now()
		plausibleBlock := block != nil
		if plausibleBlock && ss.chain.HasConsensusEngine() {
			hasSig := len(block.WitnessSignature()) > 0 || block.Proto().GetBlockHeader().GetPqAuthSig() != nil
			if (id.Num > 0 && !hasSig) || block.Timestamp() >= now.UnixMilli()+3000 {
				plausibleBlock = false
			}
		}
		if plausibleBlock {
			if hps := ss.handler.lookupPeerState(peer); hps != nil {
				hps.recordBlockActivity(now)
			}
		}
		ss.handler.resetSyncTimeout(peer)
	}
	bufPlan := receiptApplier.PlanFetchedBlockBuffer(plan)
	plan = syncdl.PlanFetchReceiptRunBuffer(plan, bufPlan)
	if bufPlan.Action != syncdl.FetchedBlockBufferStage {
		bufResult := syncdl.ApplyFetchReceiptRunLockedBufferPlan(plan, receiptApplier).Buffer
		if existing, ok := ss.blockBuffer[id.Num]; ok && existing.Hash == id.Hash && existing.Peer == nil && peer != nil {
			existing.Peer = peer
			ss.blockBuffer[id.Num] = existing
		}
		admitFork := len(bufResult.AppliedActions) == 0 && ss.chain != nil
		if admitFork {
			ss.forkAdmitInFlight.Add(1)
		}
		post := syncdl.ApplyFetchReceiptRunLockedPostBufferPlan(plan, receiptApplier)
		ss.mu.Unlock()
		if admitFork {
			ss.admitSyncForkBlockTracked(peer, id, block, raw)
		}
		syncdl.ApplyFetchReceiptSessionAfterUnlockPlan(plan, post.LockedPostBuffer.OutboundRequests, receiptApplier, syncFetchReceiptDispatchApplier{service: ss, out: receiptApplier.out})
		return true
	}

	// Reserve staging slot under ss.mu tagged with (sessionGen, opToken), then
	// execute Pebble staging I/O off ss.mu (serialized by leaf stageDiskMu) so
	// IsSyncing() and peer handlers never stall behind disk writes and stale
	// completions can never touch replacement session reservations or rows.
	ss.ensureSessionMapsLocked()
	sessionGen := ss.sessionGen
	ss.nextStageOp++
	opToken := ss.nextStageOp
	res := stagingReservation{hash: id.Hash, sessionGen: sessionGen, opToken: opToken}
	ss.stagingNum[id.Num] = res
	ss.stagingHash[id.Hash] = res
	ss.mu.Unlock()

	// Materialize and validate raw bytes STRICTLY BEFORE acquiring stageDiskMu
	// so the locked staging path calls AcceptStagedBodyRaw unconditionally and
	// can never invoke block.Hash() -> hashMu while holding stageDiskMu.
	rawBytes := raw
	var marshalErr error
	if len(rawBytes) == 0 && block != nil {
		rawBytes, marshalErr = proto.Marshal(block.Proto())
	}
	var stageResult syncdl.StagedBodyAcceptance
	stagedOnDisk := false

	if marshalErr != nil {
		stageResult = syncdl.StagedBodyAcceptance{Write: rawdb.SyncStagedBlockWriteResult{
			Number:     id.Num,
			Hash:       id.Hash,
			StageError: fmt.Errorf("sync: marshal staged block %d: %w", id.Num, marshalErr),
		}}
	} else if len(rawBytes) == 0 || id.Hash == (tcommon.Hash{}) {
		stageResult = syncdl.StagedBodyAcceptance{Write: rawdb.SyncStagedBlockWriteResult{
			Number:     id.Num,
			Hash:       id.Hash,
			StageError: fmt.Errorf("sync: cannot stage block %d without raw body and hash", id.Num),
		}}
	} else {
		ss.stageDiskMu.Lock()
		if !ss.stopping.Load() && ss.sessionGenAtomic.Load() == sessionGen {
			stageResult = ss.stageSyncBodyRawLocked(id, rawBytes)
			if !stageResult.Failed() {
				stagedOnDisk = true
				if ss.stagedDiskOwner == nil {
					ss.stagedDiskOwner = make(map[uint64]stagedDiskEntry)
				}
				ss.stagedDiskOwner[id.Num] = stagedDiskEntry{
					hash:       id.Hash,
					sessionGen: sessionGen,
					opToken:    opToken,
				}
			}
		}
		ss.stageDiskMu.Unlock()
	}
	if hook := ss.testAfterStageBodyHook.Load(); hook != nil && *hook != nil {
		(*hook)(id.Num)
	}

	cleanupOwnedOrphan := func() {
		if !stagedOnDisk || ss.stopping.Load() || ss.chain == nil || ss.chain.DB() == nil {
			return
		}
		ss.stageDiskMu.Lock()
		defer ss.stageDiskMu.Unlock()
		if ss.stopping.Load() || ss.preserveStagedOnStop.Load() {
			return
		}
		owner, owned := ss.stagedDiskOwner[id.Num]
		if !owned || owner.sessionGen != sessionGen || owner.opToken != opToken || owner.hash != id.Hash || owner.preserved {
			return
		}
		if row, ok, err := rawdb.ReadSyncStagedBlockMetadata(ss.chain.DB(), id.Num); err == nil && ok && row.Hash == id.Hash {
			if delErr := rawdb.DeleteSyncStagedBlock(ss.chain.DB(), id.Num); delErr == nil {
				delete(ss.stagedDiskOwner, id.Num)
				ss.writeSyncBodiesReadyProgress()
			}
		}
	}

	ss.mu.Lock()
	if cur, ok := ss.stagingNum[id.Num]; ok && cur.sessionGen == sessionGen && cur.opToken == opToken {
		delete(ss.stagingNum, id.Num)
	}
	if cur, ok := ss.stagingHash[id.Hash]; ok && cur.sessionGen == sessionGen && cur.opToken == opToken {
		delete(ss.stagingHash, id.Hash)
	}
	stale := ss.stopping.Load() || !ss.syncing.Load() || ss.sessionGen != sessionGen || ss.pause.Paused()
	if stale {
		ss.mu.Unlock()
		cleanupOwnedOrphan()
		return true
	}
	if ss.settleStagedWriteLocked(ps, id, stageResult) {
		ss.mu.Unlock()
		return true
	}
	alreadyCommitted := false
	if ss.chain != nil {
		if curHead := ss.chain.CurrentBlock(); curHead != nil && id.Num <= curHead.Number() {
			alreadyCommitted = true
		} else if ss.chain.GetBlockByHash(id.Hash) != nil {
			alreadyCommitted = true
		}
	}
	if alreadyCommitted {
		if ss.blockPath[id.Num] == id.Hash {
			ss.blockPath.Release(id.Num)
		}
	} else if existing, exists := ss.blockBuffer[id.Num]; exists {
		if existing.Hash == id.Hash && existing.Peer == nil && peer != nil {
			existing.Peer = peer
			ss.blockBuffer[id.Num] = existing
		}
	} else if _, importing := ss.importingHash[id.Hash]; !importing {
		entry := syncdl.BufferedBlock{
			DeliveryElapsed: deliveryElapsed,
			Raw:             rawBytes,
			Hash:            id.Hash,
			Num:             id.Num,
			Peer:            peer,
		}
		ss.blockBuffer[id.Num] = entry
		ss.bufferedHash[id.Hash] = struct{}{}
		ss.blockPath[id.Num] = id.Hash
		ss.bufferedBytes += int64(len(entry.Raw))
	}
	admitFork := alreadyCommitted && ss.chain != nil
	if admitFork {
		ss.forkAdmitInFlight.Add(1)
	}
	post := syncdl.ApplyFetchReceiptRunLockedPostBufferPlan(plan, receiptApplier)
	ss.mu.Unlock()

	if alreadyCommitted {
		cleanupOwnedOrphan()
		if admitFork {
			ss.admitSyncForkBlockTracked(peer, id, block, rawBytes)
		}
	}
	syncdl.ApplyFetchReceiptSessionAfterUnlockPlan(plan, post.LockedPostBuffer.OutboundRequests, receiptApplier, syncFetchReceiptDispatchApplier{service: ss, out: receiptApplier.out})
	return true
}

// admitSyncForkBlockTracked finishes an in-flight fork-admission reservation
// (decrementing forkAdmitInFlight via defer for panic safety) and kicks drain
// when maybeAdmitSyncForkBlock returns early without scheduling fork drain so
// an EmptyDrain that deferred wedgedIdle check never stalls until watchdog.
func (ss *SyncService) admitSyncForkBlockTracked(peer *p2p.Peer, id types.BlockID, block *types.Block, raw []byte) {
	triggered := false
	defer func() {
		ss.forkAdmitInFlight.Add(-1)
		if !triggered && ss.syncing.Load() && !ss.stopping.Load() {
			ss.triggerDrain()
		}
	}()
	triggered = ss.maybeAdmitSyncForkBlock(peer, id, block, raw)
}

func (ss *SyncService) maybeAdmitSyncForkBlock(peer *p2p.Peer, id types.BlockID, block *types.Block, raw []byte) bool {
	if ss == nil || ss.chain == nil || id.Num == 0 {
		return false
	}
	head := ss.chain.CurrentBlock()
	if head == nil || id.Num > head.Number() {
		return false
	}
	var solid uint64
	if dp := ss.chain.DynProps(); dp != nil && dp.LatestSolidifiedBlockNum() > 0 {
		solid = uint64(dp.LatestSolidifiedBlockNum())
	}
	if id.Num <= solid {
		return false
	}
	if localID, ok := ss.chain.BlockIDByNumber(id.Num); ok && localID.Hash == id.Hash {
		return false
	}
	if ss.chain.HasBlockInKhaosDB(id.Hash) {
		return false
	}
	sizeBytes := int64(len(raw))
	if block == nil {
		if len(raw) == 0 {
			return false
		}
		decoded, err := types.UnmarshalBlock(raw)
		if err != nil {
			return false
		}
		if validator := ss.syncBlockProtoValidator(); validator != nil {
			if err := validator(raw, decoded); err != nil {
				if peer != nil && ss.handler != nil {
					ss.handler.disconnectPeer(peer, corepb.ReasonCode_BAD_BLOCK)
				}
				return false
			}
		}
		decoded.Sanitize()
		block = decoded
	} else {
		block.Sanitize()
		if sizeBytes == 0 {
			sizeBytes = int64(proto.Size(block.Proto()))
		}
	}
	if sizeBytes <= 0 {
		sizeBytes = 1
	}

	ss.forkMu.Lock()
	admitted := ss.insertForkBlockLocked(block, peer, sizeBytes)
	ss.forkMu.Unlock()
	if !admitted {
		return false
	}

	// Drain asynchronously off the peer's TCP read goroutine so a concurrent
	// sync InsertSession holding insertSessionGate.RLock() never stalls peer
	// message ingress.
	ss.triggerForkBlockDrain()
	return true
}

// insertForkBlockLocked inserts blk into ss.forkBlocks under ss.forkMu while
// respecting both count (1024, matching Java KhaosDB) and byte (64 MiB) caps.
// When full, it evicts the highest-number buffered entry if blk has a strictly
// lower block number so critical LCA+1 ancestors are never crowded out by
// out-of-order higher-height blocks.
func (ss *SyncService) insertForkBlockLocked(blk *types.Block, peer *p2p.Peer, sizeBytes int64) bool {
	if blk == nil {
		return false
	}
	if ss.forkBlocks == nil {
		ss.forkBlocks = make(map[tcommon.Hash]bufferedForkBlock)
	}
	h := blk.Hash()
	if prev, exists := ss.forkBlocks[h]; exists {
		ss.forkBlockBytes -= prev.sizeBytes
		ss.forkBlocks[h] = bufferedForkBlock{block: blk, peer: peer, sizeBytes: sizeBytes}
		ss.forkBlockBytes += sizeBytes
		return true
	}
	for len(ss.forkBlocks) >= maxBufferedForkBlocks || (ss.forkBlockBytes+sizeBytes > maxBufferedForkBlockBytes && len(ss.forkBlocks) > 0) {
		var victimHash tcommon.Hash
		var victimNum uint64
		var victimSize int64
		foundVictim := false
		for k, v := range ss.forkBlocks {
			if v.block == nil {
				victimHash = k
				victimSize = v.sizeBytes
				foundVictim = true
				break
			}
			if !foundVictim || v.block.Number() > victimNum {
				victimHash = k
				victimNum = v.block.Number()
				victimSize = v.sizeBytes
				foundVictim = true
			}
		}
		if !foundVictim || (victimNum <= blk.Number() && ss.forkBlocks[victimHash].block != nil) {
			return false
		}
		delete(ss.forkBlocks, victimHash)
		ss.forkBlockBytes -= victimSize
		if ss.forkBlockBytes < 0 {
			ss.forkBlockBytes = 0
		}
	}
	if ss.forkBlockBytes+sizeBytes > maxBufferedForkBlockBytes {
		return false
	}
	ss.forkBlocks[h] = bufferedForkBlock{block: blk, peer: peer, sizeBytes: sizeBytes}
	ss.forkBlockBytes += sizeBytes
	return true
}

func (ss *SyncService) triggerForkBlockDrain() {
	if ss == nil {
		return
	}
	ss.forkMu.Lock()
	if ss.stopping.Load() {
		ss.forkMu.Unlock()
		return
	}
	if ss.forkDrainRunning {
		ss.forkDrainPending = true
		ss.forkMu.Unlock()
		return
	}
	ss.forkDrainRunning = true
	ss.forkDrainPending = false
	ss.forkDrainWG.Add(1)
	ss.forkMu.Unlock()
	go func() {
		defer ss.forkDrainWG.Done()
		for {
			if ss.stopping.Load() {
				ss.forkMu.Lock()
				ss.forkDrainRunning = false
				ss.forkDrainPending = false
				ss.forkMu.Unlock()
				return
			}
			if admitted := ss.drainSyncForkBlocks(); admitted > 0 && !ss.stopping.Load() {
				ss.triggerDrain()
			}
			if hook := ss.testAfterForkDrainScan.Load(); hook != nil && *hook != nil {
				(*hook)()
			}
			ss.forkMu.Lock()
			if ss.forkDrainPending && !ss.stopping.Load() {
				ss.forkDrainPending = false
				ss.forkMu.Unlock()
				continue
			}
			ss.forkDrainRunning = false
			ss.forkDrainPending = false
			ss.forkMu.Unlock()
			return
		}
	}()
}

func (ss *SyncService) drainSyncForkBlocks() int {
	if ss == nil || ss.chain == nil {
		return 0
	}
	ss.forkDrainMu.Lock()
	defer ss.forkDrainMu.Unlock()
	gen := ss.sessionGenAtomic.Load()
	var settled []rawdb.SyncStagedBlockDelete
	defer func() {
		if len(settled) == 0 || ss.stopping.Load() {
			return
		}
		if err := ss.deleteStagedBlocksCheckedForGen(gen, settled); err != nil {
			syncLog.Warn("Clean up settled fork bodies", "err", err)
		}
		ss.stageDiskMu.Lock()
		if gen == ss.sessionGenAtomic.Load() {
			ss.writeSyncBodiesReadyProgress()
		}
		ss.stageDiskMu.Unlock()
	}()
	admitted := 0
	for {
		if ss.stopping.Load() {
			return admitted
		}
		var ready bufferedForkBlock
		ss.forkMu.Lock()
		for _, cand := range ss.forkBlocks {
			if cand.block == nil {
				continue
			}
			pHash := cand.block.ParentHash()
			if ss.chain.GetBlockByHash(pHash) != nil || ss.chain.HasBlockInKhaosDB(pHash) {
				if ready.block == nil || cand.block.Number() < ready.block.Number() {
					ready = cand
				}
			}
		}
		if ready.block != nil {
			delete(ss.forkBlocks, ready.block.Hash())
			ss.forkBlockBytes -= ready.sizeBytes
			if ss.forkBlockBytes < 0 {
				ss.forkBlockBytes = 0
			}
		}
		ss.forkMu.Unlock()
		if ready.block == nil || ss.stopping.Load() {
			return admitted
		}
		err := ss.chain.InsertBlock(ready.block)
		if err == nil || isPeerBlockValidationError(err) || ss.chain.HasBlockInKhaosDB(ready.block.Hash()) {
			settled = append(settled, rawdb.SyncStagedBlockDelete{Number: ready.block.Number(), Hash: ready.block.Hash()})
		}
		if err != nil {
			syncLog.Debug("Sync fork-ancestor insert skipped",
				"number", ready.block.Number(), "hash", ready.block.Hash(), "err", err)
			if ready.peer != nil && isPeerBlockValidationError(err) && ss.handler != nil {
				ss.handler.disconnectPeer(ready.peer, corepb.ReasonCode_BAD_BLOCK)
			}
		} else {
			admitted++
			ss.forkAdmittedCount.Add(1)
		}
	}
}

func (ss *SyncService) stashUnlinkedForkBlocks(blocks []*types.Block, buffered []syncdl.BufferedBlock) {
	if ss == nil || len(blocks) == 0 {
		return
	}
	ss.forkMu.Lock()
	defer ss.forkMu.Unlock()
	for i, blk := range blocks {
		if blk == nil {
			continue
		}
		var srcPeer *p2p.Peer
		var sizeBytes int64
		if i < len(buffered) {
			srcPeer = buffered[i].Peer
			sizeBytes = int64(len(buffered[i].Raw))
		}
		if sizeBytes <= 0 {
			sizeBytes = int64(proto.Size(blk.Proto()))
		}
		if sizeBytes <= 0 {
			sizeBytes = 1
		}
		ss.insertForkBlockLocked(blk, srcPeer, sizeBytes)
	}
}

func (ss *SyncService) rewindSyncedTipToHead(wait types.BlockID, gen uint64) {
	if ss == nil || ss.chain == nil {
		return
	}
	head := ss.chain.CurrentBlock()
	if head == nil {
		return
	}
	ss.mu.Lock()
	if ss.sessionGen != gen {
		ss.mu.Unlock()
		return
	}
	ss.forkWaitID = wait
	if ss.syncedTipNum > head.Number() {
		ss.syncedTipNum = head.Number()
	}
	ss.mu.Unlock()
}

// pruneStaleBlockBufferLocked removes any buffered sync blocks at or below
// currentHead. Concurrent live-gossip inserts, fork switches, or async-commit
// races can advance CurrentBlock past an already-buffered height; because
// contiguous drain only inspects heights >= nextDrainBlockLocked() (> currentHead),
// leaving such entries behind permanently keeps len(blockBuffer) > 0, blocking
// ShouldFinish and wedging the session in syncing=true. Must be called with
// ss.mu held.
func (ss *SyncService) pruneStaleBlockBufferLocked(currentHead uint64, now time.Time, includeImporting bool) (int, []rawdb.SyncStagedBlockDelete) {
	if len(ss.blockBuffer) == 0 || currentHead == 0 {
		return 0, nil
	}
	var prunedCount int
	var stale []rawdb.SyncStagedBlockDelete
	for num, entry := range ss.blockBuffer {
		if num > currentHead {
			continue
		}
		if !includeImporting {
			if _, importing := ss.importingHash[entry.Hash]; importing {
				continue
			}
		}
		delete(ss.blockBuffer, num)
		delete(ss.bufferedHash, entry.Hash)
		if ss.blockPath[num] == entry.Hash {
			ss.blockPath.Release(num)
		}
		ss.bufferedBytes -= int64(len(entry.Raw))
		ss.bufferWait.End(num, now)
		prunedCount++
		stale = append(stale, rawdb.SyncStagedBlockDelete{Number: num, Hash: entry.Hash})
	}
	if ss.bufferedBytes < 0 {
		ss.bufferedBytes = 0
	}
	if len(stale) > 0 {
		// Evicting from in-memory blockBuffer avoids wedging ShouldFinish, but
		// never pass unresolved handoff rows to deletePrunedStagedBodies: their
		// durable deletion must remain gated on canonical revalidation.
		ss.stageDiskMu.Lock()
		if ss.unresolvedHandoffDeleteCount > 0 || len(ss.supersededPendingDeletes) > 0 || len(ss.handoffUnresolvedDiag) > 0 {
			filtered := stale[:0]
			for _, del := range stale {
				if !ss.isProtectedFromOrdinaryStaleDeleteLocked(del.Number, del.Hash) {
					filtered = append(filtered, del)
				}
			}
			stale = filtered
		}
		ss.stageDiskMu.Unlock()
	}
	return prunedCount, stale
}

func (ss *SyncService) deletePrunedStagedBodies(deletes []rawdb.SyncStagedBlockDelete, head uint64, ownerGen uint64) {
	if len(deletes) == 0 {
		return
	}
	syncLog.Debug("Pruned stale buffered sync blocks at or below head",
		"count", len(deletes), "head", head, "sampleBlock", deletes[0].Number)
	if ss == nil || ss.chain == nil {
		return
	}
	db := ss.chain.DB()
	if db == nil {
		return
	}
	// Revalidate canonical lookup OFF-LOCK on a stable even HeadStateSeq() before
	// deleting any pruned staged row so neither a transient canonical read error
	// nor an in-progress odd-generation fork transition destroys a durable staged
	// row without canonical proof; retain unresolved candidates for retry.
	var validated []rawdb.SyncStagedBlockDelete
	var unresolved []rawdb.SyncStagedBlockDelete
	pruneHeadSeq := ss.chain.HeadStateSeq()
	if pruneHeadSeq&1 != 0 {
		unresolved = append(unresolved, deletes...)
	} else {
		stable := true
		for _, del := range deletes {
			if _, ok := ss.chain.BlockIDByNumber(del.Number); !ok {
				if ss.chain.HeadStateSeq() != pruneHeadSeq {
					stable = false
					break
				}
				unresolved = append(unresolved, del)
				continue
			}
			if ss.chain.HeadStateSeq() != pruneHeadSeq {
				stable = false
				break
			}
			validated = append(validated, del)
		}
		if !stable || ss.chain.HeadStateSeq() != pruneHeadSeq {
			validated = nil
			unresolved = append(unresolved[:0], deletes...)
		}
	}
	if hook := ss.testAfterPrunedStaleClassify.Load(); hook != nil && *hook != nil {
		(*hook)()
	}

	var (
		overflow           bool
		overflowEpoch      uint64
		overflowCount      int
		overflowSample     uint64
		rearmAtCap         bool
		rearmValidRetry    bool
		rejectedUnresolved []rawdb.SyncStagedBlockDelete
		rejectedValidated  []rawdb.SyncStagedBlockDelete
		remainingValidated []rawdb.SyncStagedBlockDelete
	)
	ss.stageDiskMu.Lock()
	currentGen := ss.sessionGenAtomic.Load()
	if ownerGen != 0 && currentGen != ownerGen {
		ss.stageDiskMu.Unlock()
		return
	}
	hardPreserving := (ss.preserveStagedOnStop.Load() || ss.pause.Paused() || ss.stopping.Load()) &&
		!ss.isDeferredRecoveryPreserveLocked(currentGen)
	if hardPreserving {
		// Hard preservation is active (pause/stop/preserve without an active
		// same-generation deferred recovery handoff): protect both validated and
		// unresolved rows uniformly, matching flushPendingAsyncStagedDeletesForEpoch.
		ss.stageDiskMu.Unlock()
		return
	}
	if len(unresolved) > 0 {
		deferredPreserve := ss.isDeferredRecoveryPreserveLocked(currentGen)
		addedUnresolved := false
		for _, del := range unresolved {
			if owner, hasOwner := ss.stagedDiskOwner[del.Number]; hasOwner &&
				(owner.hash != del.Hash || (owner.preserved && !deferredPreserve)) {
				continue
			}
			admitted, capHit := ss.tryEnqueuePendingAsyncDeleteLocked(del)
			if admitted {
				// Ordinary stale-buffer pruning protects the durable row from
				// premature deletion without attributing it to a superseded
				// sync import (fromSupersededImport == false), while marking
				// ordinary-prune retry provenance so competing-hash rows are
				// still retried on disk deletion.
				ss.markUnresolvedHandoffDeleteLocked(del, false)
				ss.markOrdinaryPruneRetryLocked(del)
				addedUnresolved = true
				continue
			}
			if capHit {
				overflow = true
				overflowEpoch = ss.pendingAsyncDeleteEpoch
				overflowCount = ss.pendingAsyncBudgetUsedLocked()
				rejectedUnresolved = append(rejectedUnresolved, del)
				if overflowSample == 0 || del.Number < overflowSample {
					overflowSample = del.Number
				}
			}
		}
		if overflow {
			remainingValidated = validated
		} else if addedUnresolved && ss.pendingAsyncBudgetUsedLocked() >= maxPendingAsyncStagedDeletes {
			rearmAtCap = ss.syncing.Load()
		}
	}
	if !overflow {
		deferredPreserve := ss.isDeferredRecoveryPreserveLocked(currentGen)
		deletedAny := false
		for idx, del := range validated {
			if ss.isProtectedFromOrdinaryStaleDeleteLocked(del.Number, del.Hash) {
				continue
			}
			// Recheck pinned pruneHeadSeq under stageDiskMu before deleting
			// each validated row; on canonical drift, route remaining rows to
			// ordinary-prune unresolved retry instead of deleting under stale proof.
			if ss.chain.HeadStateSeq() != pruneHeadSeq {
				for _, rem := range validated[idx:] {
					if owner, hasOwner := ss.stagedDiskOwner[rem.Number]; hasOwner &&
						(owner.hash != rem.Hash || (owner.preserved && !deferredPreserve)) {
						continue
					}
					if admitted, capHit := ss.tryEnqueuePendingAsyncDeleteLocked(rem); admitted {
						ss.markUnresolvedHandoffDeleteLocked(rem, false)
						ss.markOrdinaryPruneRetryLocked(rem)
						rearmValidRetry = ss.syncing.Load()
					} else if capHit {
						overflow = true
						overflowEpoch = ss.pendingAsyncDeleteEpoch
						overflowCount = ss.pendingAsyncBudgetUsedLocked()
						rejectedUnresolved = append(rejectedUnresolved, rem)
						if overflowSample == 0 || rem.Number < overflowSample {
							overflowSample = rem.Number
						}
					}
				}
				break
			}
			if err := ss.deleteOneStagedBlockCheckedLocked(db, del.Number, del.Hash, ownerGen); err != nil {
				syncLog.Warn("Delete pruned stale sync staged block failed", "number", del.Number, "hash", del.Hash, "err", err)
				// Retain failed ordinary stale cleanup for bounded retry WITHOUT
				// superseded-import diagnostic provenance (with ordinary-prune
				// provenance so competing-hash retries are not discarded as
				// nonCanonical); escalate to overflow revalidation / preserving
				// pause if pending backlog is at cap.
				if admitted, capHit := ss.tryEnqueuePendingAsyncDeleteLocked(del); admitted {
					ss.markOrdinaryPruneRetryLocked(del)
					rearmValidRetry = ss.syncing.Load()
				} else if capHit {
					overflow = true
					overflowEpoch = ss.pendingAsyncDeleteEpoch
					overflowCount = ss.pendingAsyncBudgetUsedLocked()
					rejectedValidated = append(rejectedValidated, del)
					if idx+1 < len(validated) {
						remainingValidated = validated[idx+1:]
					}
					if overflowSample == 0 || del.Number < overflowSample {
						overflowSample = del.Number
					}
					break
				}
				continue
			}
			deletedAny = true
		}
		if deletedAny {
			ss.writeSyncBodiesReadyProgress()
		}
	}
	ss.stageDiskMu.Unlock()

	if overflow {
		if hook := ss.testBeforeStaleOverflowRevalidate.Load(); hook != nil && *hook != nil {
			(*hook)()
		}
		// Revalidate backlog under canonical ss.mu -> stageDiskMu before pausing
		// so a concurrent replacement startup cannot be paused by an obsolete prune.
		// Retain rejectedUnresolved, rejectedValidated, and skipped remainingValidated
		// rows across reacquisition: if a concurrent flush freed capacity in the same
		// session/epoch, re-admit rejected candidates and finish validated cleanup
		// instead of dropping work; otherwise enter pauseSyncPreservingStagedLocked.
		ss.mu.Lock()
		ss.stageDiskMu.Lock()
		revalGen := ss.sessionGen
		stillSameSession := (ownerGen == 0 || revalGen == ownerGen) && ss.pendingAsyncDeleteEpoch == overflowEpoch
		if !stillSameSession {
			ss.stageDiskMu.Unlock()
			ss.mu.Unlock()
			return
		}
		hardPreservingReval := (ss.preserveStagedOnStop.Load() || ss.pause.Paused() || ss.stopping.Load()) &&
			!ss.isDeferredRecoveryPreserveLocked(revalGen)
		if hardPreservingReval {
			ss.stageDiskMu.Unlock()
			ss.mu.Unlock()
			return
		}
		deferredPreserveReval := ss.isDeferredRecoveryPreserveLocked(revalGen)
		stillOver := false
		addedRetry := false
		for _, del := range rejectedUnresolved {
			if owner, hasOwner := ss.stagedDiskOwner[del.Number]; hasOwner &&
				(owner.hash != del.Hash || (owner.preserved && !deferredPreserveReval)) {
				continue
			}
			admitted, capHit := ss.tryEnqueuePendingAsyncDeleteLocked(del)
			if admitted {
				ss.markUnresolvedHandoffDeleteLocked(del, false)
				ss.markOrdinaryPruneRetryLocked(del)
				addedRetry = true
				continue
			}
			if capHit {
				stillOver = true
				overflowCount = ss.pendingAsyncBudgetUsedLocked()
				if overflowSample == 0 || del.Number < overflowSample {
					overflowSample = del.Number
				}
			}
		}
		for _, del := range rejectedValidated {
			if owner, hasOwner := ss.stagedDiskOwner[del.Number]; hasOwner &&
				(owner.hash != del.Hash || (owner.preserved && !deferredPreserveReval)) {
				continue
			}
			admitted, capHit := ss.tryEnqueuePendingAsyncDeleteLocked(del)
			if admitted {
				ss.markOrdinaryPruneRetryLocked(del)
				addedRetry = true
				continue
			}
			if capHit {
				stillOver = true
				overflowCount = ss.pendingAsyncBudgetUsedLocked()
				if overflowSample == 0 || del.Number < overflowSample {
					overflowSample = del.Number
				}
			}
		}
		if !stillOver {
			// Capacity reopened in the same epoch and all rejected candidates
			// were re-admitted: finish processing the skipped validated rows.
			deletedAny := false
			for idx, del := range remainingValidated {
				if ss.isProtectedFromOrdinaryStaleDeleteLocked(del.Number, del.Hash) {
					continue
				}
				if ss.chain.HeadStateSeq() != pruneHeadSeq {
					for _, rem := range remainingValidated[idx:] {
						if owner, hasOwner := ss.stagedDiskOwner[rem.Number]; hasOwner &&
							(owner.hash != rem.Hash || (owner.preserved && !deferredPreserveReval)) {
							continue
						}
						if admitted, capHit := ss.tryEnqueuePendingAsyncDeleteLocked(rem); admitted {
							ss.markUnresolvedHandoffDeleteLocked(rem, false)
							ss.markOrdinaryPruneRetryLocked(rem)
							addedRetry = true
						} else if capHit {
							stillOver = true
							overflowCount = ss.pendingAsyncBudgetUsedLocked()
							if overflowSample == 0 || rem.Number < overflowSample {
								overflowSample = rem.Number
							}
							break
						}
					}
					break
				}
				if err := ss.deleteOneStagedBlockCheckedLocked(db, del.Number, del.Hash, ownerGen); err != nil {
					syncLog.Warn("Delete pruned stale sync staged block failed", "number", del.Number, "hash", del.Hash, "err", err)
					if admitted, capHit := ss.tryEnqueuePendingAsyncDeleteLocked(del); admitted {
						ss.markOrdinaryPruneRetryLocked(del)
						addedRetry = true
					} else if capHit {
						stillOver = true
						overflowCount = ss.pendingAsyncBudgetUsedLocked()
						if overflowSample == 0 || del.Number < overflowSample {
							overflowSample = del.Number
						}
						break
					}
					continue
				}
				deletedAny = true
			}
			if deletedAny {
				ss.writeSyncBodiesReadyProgress()
			}
		}
		if !stillOver {
			rearmRetry := addedRetry && ss.syncing.Load()
			ss.stageDiskMu.Unlock()
			ss.mu.Unlock()
			if rearmRetry {
				ss.requestDrainAgain()
			}
			return
		}
		if overflowSample == 0 {
			for num := range ss.pendingAsyncDeletes {
				if overflowSample == 0 || num < overflowSample {
					overflowSample = num
				}
			}
		}
		ss.stageDiskMu.Unlock()
		if !ss.stopping.Load() && !ss.pause.Paused() {
			ss.pauseSyncPreservingStagedLocked(nil, overflowSample, fmt.Errorf("sync: pending async staged-block delete backlog reached cap (%d >= %d)", overflowCount, maxPendingAsyncStagedDeletes))
		}
		ss.mu.Unlock()
		return
	}
	if rearmAtCap || rearmValidRetry {
		ss.requestDrainAgain()
	}
}

// isWedgedIdleSessionLocked reports whether an active sync session with
// attached peers has no queued, in-flight, or pending inventory requests
// anywhere, zero async-commit lag (syncedTipNum <= currentHead), and is not
// finishing, yet still cannot make progress because either:
//   - at least one unfinished peer is parked waiting for currentHead to reach
//     its lastInventoryNum (e.g. multi-peer fork race blocking ancestors),
//   - gap-orphaned entries remain in blockBuffer (> currentHead+1) with no
//     peer able to fetch the missing predecessor, or
//   - stranded retry entries cannot be assigned to any peer.
//
// Sessions with zero attached peers (e.g. startup staged-body restoration prior
// to peer attachment) are not treated as wedged here; peer-removal paths
// already reset zero-peer sessions via PlanPeerFailover. Must be called with
// ss.mu held.
func (ss *SyncService) hasPendingForkWork() bool {
	ss.forkMu.Lock()
	pending := ss.forkDrainRunning || ss.forkDrainPending
	ss.forkMu.Unlock()
	return pending
}

func (ss *SyncService) allFetchesDeferredLocked(ps *syncPeerState) bool {
	if len(ps.fetchList) == 0 {
		return false
	}
	tip := ss.effectiveSyncTipLocked()
	for _, bid := range ps.fetchList {
		if ss.withinRunaheadBudgetLocked(bid, tip) && !ss.blockPath.Conflicts(bid) {
			return false
		}
	}
	return true
}

func (ss *SyncService) isWedgedIdleSessionLocked(finishing bool, outboundRequests int) bool {
	if ss.stopping.Load() || !ss.syncing.Load() || ss.pause.Paused() || finishing || outboundRequests > 0 || ss.backpressureHolding() || len(ss.activeHedges) > 0 || len(ss.stagingNum) > 0 || (!ss.isDraining() && len(ss.importingHash) > 0) || ss.forkAdmitInFlight.Load() > 0 || ss.hasPendingForkWork() || ss.hasBudgetedHandoffRetryLocked() {
		return false
	}
	var currentHead uint64
	if ss.chain != nil && ss.chain.CurrentBlock() != nil {
		currentHead = ss.chain.CurrentBlock().Number()
	}
	if stopHeight, configured := ss.configuredStopHeight(); configured && currentHead >= stopHeight {
		return false
	}
	if ss.syncedTipNum > currentHead {
		return false
	}
	next := ss.nextDrainBlockLocked()
	if _, ok := ss.blockBuffer[next]; ok {
		return false
	}
	if ss.chain != nil && ss.chain.DB() != nil && ss.forkWaitID.Num != next && syncdl.ReadStagedBodyReadyDrainLimit(ss.chain.DB(), next).Valid() {
		return false
	}
	waitingOnLocalHead := ss.started.Load() && len(ss.peers) == 0 && currentHead < ss.targetHeadNum.Load()
	for _, ps := range ss.peers {
		if ps == nil {
			continue
		}
		if ps.inflight > 0 || (len(ps.fetchList) > 0 && !ss.allFetchesDeferredLocked(ps)) || ps.chainRequested {
			return false
		}
		if len(ps.fetchList) > 0 || (!ps.done && ps.lastInventoryNum > currentHead) {
			waitingOnLocalHead = true
		}
	}
	return waitingOnLocalHead || len(ss.blockBuffer) > 0 || len(ss.retryList) > 0
}

func (ss *SyncService) resetIfWedgedIdleSession() {
	ss.mu.Lock()
	if ss.stopping.Load() || !ss.isWedgedIdleSessionLocked(false, 0) {
		ss.mu.Unlock()
		return
	}
	wasDraining := ss.isDraining()
	var headNum uint64
	if ss.chain != nil && ss.chain.CurrentBlock() != nil {
		headNum = ss.chain.CurrentBlock().Number()
	}
	target := ss.targetHeadNum.Load()
	peerCount := len(ss.peers)
	buffered := len(ss.blockBuffer)
	retries := len(ss.retryList)
	ss.doReset()
	// resetIfWedgedIdleSession runs from the drain goroutine after sess.Finish()
	// has settled (isDraining()==true), so doReset's DeleteStagedBodies step
	// skipped DB cleanup. Clear orphaned staged bodies explicitly only on that
	// drain-settled path and never when stopping or preserving staged bodies.
	if wasDraining && !ss.preserveStagedOnStop.Load() && !ss.stopping.Load() {
		ss.deleteAllSyncBodies()
	}
	ss.mu.Unlock()
	syncLog.Info("Resetting wedged sync session with no active fetches",
		"head", headNum, "target", target, "peers", peerCount,
		"buffered", buffered, "retries", retries)
	ss.tryFindSyncPeer(nil)
}

// HandleRawBlock is the wire receive entrypoint used by TronHandler. Sync
// admission and staging need only the BlockID, so decode the small header and
// leave the pointer-rich transaction tree in raw form until the body reaches
// the contiguous import frontier. The importer still performs the same one
// authoritative full decode before any consensus validation or execution.
func (ss *SyncService) HandleRawBlock(peer *p2p.Peer, raw []byte) bool {
	consumed, _ := ss.HandleRawBlockChecked(peer, raw)
	return consumed
}

// HandleRawBlockChecked parses the BlockID from raw and routes it into the sync
// pipeline when it matches an active sync request. Unlike HandleRawBlock, parse
// errors are returned explicitly so TronHandler immediately disconnects peers
// sending malformed sync MsgBlock frames instead of leaking the 30s fetch slot
// (Zellic 3.13 / #7050).
func (ss *SyncService) HandleRawBlockChecked(peer *p2p.Peer, raw []byte) (bool, error) {
	if ss.stopping.Load() {
		return true, nil
	}
	header, err := types.UnmarshalBlockHeader(raw)
	if err != nil {
		return false, err
	}
	if header.Timestamp() >= time.Now().UnixMilli()+maxAdvBlockFutureMs {
		return false, fmt.Errorf("future sync block #%d", header.Number())
	}
	return ss.handleFetchedBlock(peer, header.ID(), nil, raw), nil
}

func (ss *SyncService) isDraining() bool {
	ss.drainMu.Lock()
	defer ss.drainMu.Unlock()
	return ss.draining
}

func (ss *SyncService) triggerDrain() {
	if ss == nil || ss.stopping.Load() {
		return
	}
	if !ss.started.Load() {
		ss.drainBufferedBlocks()
		return
	}
	select {
	case ss.drainWakeCh <- struct{}{}:
	default:
	}
}

func (ss *SyncService) drainWorkerLoop(stopCh <-chan struct{}) {
	defer ss.drainLoopWG.Done()
	for {
		select {
		case <-stopCh:
			return
		case <-ss.drainWakeCh:
			if ss.stopping.Load() {
				return
			}
			ss.drainBufferedBlocks()
		}
	}
}

func (ss *SyncService) drainBufferedBlocks() {
	ss.drainMu.Lock()
	if ss.draining {
		ss.drainAgain = true
		ss.drainMu.Unlock()
		return
	}
	ss.draining = true
	ss.drainMu.Unlock()

	for {
		ss.drainBufferedBlocksOnce()
		ss.drainMu.Lock()
		if !ss.drainAgain {
			ss.draining = false
			pendingStartups := ss.deferredStartups
			ss.deferredStartups = nil
			fallbackNeeded := ss.deferredStartupFallbackNeeded
			ss.deferredStartupFallbackNeeded = false
			if ss.drainCond != nil {
				ss.drainCond.Broadcast()
			}
			ss.drainMu.Unlock()
			if (len(pendingStartups) > 0 || fallbackNeeded) && !ss.stopping.Load() && !ss.pause.Paused() {
				if ss.enterStartOp() {
					go func(candidates []deferredSyncStartup) {
						defer ss.startOpWG.Done()
						ss.runDeferredStartups(candidates)
					}(pendingStartups)
				}
			}
			return
		}
		ss.drainAgain = false
		ss.drainMu.Unlock()
	}
}

func (ss *SyncService) enqueueDeferredStartupLocked(peer *p2p.Peer, reason string) {
	if peer == nil {
		return
	}
	peerID := peer.ID()
	oldLen := len(ss.deferredStartups)
	kept := ss.deferredStartups[:0]
	for _, cand := range ss.deferredStartups {
		if cand.peer == nil || cand.peer.IsClosed() || cand.peer == peer || cand.peer.ID() == peerID {
			continue
		}
		kept = append(kept, cand)
	}
	kept = append(kept, deferredSyncStartup{peer: peer, reason: reason})
	if len(kept) > maxDeferredSyncStartups {
		drop := len(kept) - maxDeferredSyncStartups
		copy(kept, kept[drop:])
		clear(kept[len(kept)-drop:])
		kept = kept[:maxDeferredSyncStartups]
	} else if len(kept) < oldLen {
		clear(ss.deferredStartups[len(kept):oldLen])
	}
	ss.deferredStartups = kept
}

func (ss *SyncService) enqueueDeferredStartupFrontLocked(peer *p2p.Peer, reason string) {
	if peer == nil || peer.IsClosed() {
		return
	}
	peerID := peer.ID()
	kept := ss.deferredStartups[:0]
	for _, cand := range ss.deferredStartups {
		if cand.peer == nil || cand.peer.IsClosed() {
			continue
		}
		kept = append(kept, cand)
	}
	clear(ss.deferredStartups[len(kept):])
	ss.deferredStartups = kept
	for _, cand := range ss.deferredStartups {
		if cand.peer == peer || cand.peer.ID() == peerID {
			return
		}
	}
	if len(ss.deferredStartups) >= maxDeferredSyncStartups {
		return
	}
	ss.deferredStartups = append([]deferredSyncStartup{{peer: peer, reason: reason}}, ss.deferredStartups...)
}

func (ss *SyncService) removeDeferredStartupLocked(peer *p2p.Peer) {
	if peer == nil || len(ss.deferredStartups) == 0 {
		return
	}
	removed := false
	kept := ss.deferredStartups[:0]
	for _, cand := range ss.deferredStartups {
		if cand.peer == nil || cand.peer == peer || cand.peer.IsClosed() {
			removed = true
			continue
		}
		kept = append(kept, cand)
	}
	clear(ss.deferredStartups[len(kept):])
	ss.deferredStartups = kept
	if removed && ss.draining {
		ss.deferredStartupFallbackNeeded = true
	}
}

func (ss *SyncService) runDeferredStartups(candidates []deferredSyncStartup) {
	var lastTried *p2p.Peer
	// Try most-recently deferred candidates first so a higher-head HELLO trigger
	// still wins when viable, while falling back to earlier deferred failover
	// candidates with their original reason if the newest candidate disconnected
	// or became ineligible before drain exit.
	for i := len(candidates) - 1; i >= 0; i-- {
		if ss.stopping.Load() || ss.pause.Paused() || ss.IsSyncing() {
			return
		}
		cand := candidates[i]
		if cand.peer == nil || cand.peer.IsClosed() {
			lastTried = cand.peer
			continue
		}
		if ss.handler != nil && !ss.handler.isCurrentHandshakedPeer(cand.peer) {
			lastTried = cand.peer
			continue
		}
		lastTried = cand.peer
		// Pass candidates[:i] so if a new drain is active, startSyncWithReason
		// transfers earlier untried candidates + cand atomically under drainMu
		// and returns startSyncDeferred; this worker then exits unconditionally
		// without inspecting mutable queue state or prematurely falling back.
		outcome := ss.startSyncWithReason(cand.peer, cand.reason, candidates[:i])
		if hook := ss.testAfterDeferredStartupReturn.Load(); hook != nil && *hook != nil {
			(*hook)(cand.peer, outcome)
		}
		if outcome == startSyncDeferred || outcome == startSyncStarted ||
			ss.IsSyncing() || ss.stopping.Load() || ss.pause.Paused() {
			return
		}
	}
	// Bounded fresh candidate fallback: if every deferred candidate failed
	// revalidation/availability while the service remains idle, unpaused, and
	// running, perform one BestSyncCandidate selection without waiting for a
	// 30s watchdog cycle.
	if !ss.stopping.Load() && !ss.pause.Paused() && !ss.IsSyncing() && ss.handler != nil {
		ss.tryFindSyncPeer(lastTried)
	}
}

// syncSignatureLookahead owns one decoded-but-uncommitted staged-body batch.
// Decoding may overlap the current import. Signature preprocessing starts only
// after the current batch's run finishes, bounding the process to one recovery
// worker pool while still overlapping the remainder of ordered execution.
type syncSignatureLookahead struct {
	batch          syncdl.BufferedBatch
	done           chan struct{}
	selected       bool
	decode         syncdl.BufferedBatchDecodeResult
	prewarm        *core.SignaturePrewarmRun
	prewarmStarted time.Time
}

func snapshotReadableHeadAndDynProps(chain *core.BlockChain) (preSeq uint64, preHead *types.Block, dp *state.DynamicProperties) {
	if chain == nil {
		return 0, nil, nil
	}
	preSeq = chain.HeadStateSeq()
	preHead = chain.ArchiveReadableHead()
	dp = chain.DynProps()
	return preSeq, preHead, dp
}

func isExactReadableParentState(chain *core.BlockChain, block *types.Block, preSeq uint64, preHead *types.Block) bool {
	if chain == nil || block == nil || preHead == nil || (preSeq&1) != 0 {
		return false
	}
	if block.Number() != preHead.Number()+1 || block.ParentHash() != preHead.Hash() {
		return false
	}
	postHead := chain.ArchiveReadableHead()
	postSeq := chain.HeadStateSeq()
	return postSeq == preSeq && postHead != nil && postHead.Hash() == preHead.Hash()
}

func (ss *SyncService) syncBlockProtoValidator() syncdl.BufferedBlockValidator {
	if ss == nil {
		return nil
	}
	chain := ss.chain
	return func(raw []byte, block *types.Block) error {
		if block == nil {
			return fmt.Errorf("proto filter: nil block")
		}
		preSeq, preHead, dp := snapshotReadableHeadAndDynProps(chain)
		if err := checkProtoFilterBlockEnvelopeAndContracts(chain, raw, block.Proto()); err != nil {
			return err
		}
		if isProtoFilterEnabled(chain) && (dp == nil || !dp.AllowPQSignatures()) && blockHasAnyPqAuthSig(block.Proto()) {
			if isExactReadableParentState(chain, block, preSeq, preHead) {
				if err := checkProtoFilterBlockPrePQFields(block.Proto()); err != nil {
					return err
				}
			}
		}
		// Enforce header invariants, tx structure (1 contract, >=80B), and
		// Merkle root BEFORE StartSignaturePrewarm spends CPU on ECDSA recovery
		// (Zellic 3.13, 3.23 / #7066).
		return validateBlockHeaderAndTxs(chain, block)
	}
}

func (ss *SyncService) startSignatureLookahead(previous *core.SignaturePrewarmRun, batchGen uint64) *syncSignatureLookahead {
	if ss == nil || ss.chain == nil || ss.stopping.Load() {
		return nil
	}
	ahead := &syncSignatureLookahead{done: make(chan struct{})}
	go func() {
		defer close(ahead.done)
		// Selection can restore staged bodies from disk. Keep it off the current
		// batch's import start path as well as keeping protobuf decode off-lock,
		// and abort if a replacement session superseded batchGen.
		ss.mu.Lock()
		if !ss.syncing.Load() || ss.pause.Paused() || ss.stopping.Load() || (batchGen != 0 && ss.sessionGen != batchGen) {
			ss.mu.Unlock()
			return
		}
		ahead.batch = ss.runStagedBodyDrainLocked(time.Now()).Batch
		ss.mu.Unlock()
		if len(ahead.batch.Buffered) == 0 {
			return
		}
		ahead.selected = true
		signatureLookaheadBatchesCounter.Inc(1)
		started := time.Now()
		ahead.decode = syncdl.DecodeBufferedBatchWithValidator(&ahead.batch, ss.syncBlockProtoValidator())
		signatureLookaheadDecodeNanosCounter.Inc(time.Since(started).Nanoseconds())
		if len(ahead.batch.Blocks) == 0 {
			return
		}
		// Do not overlap two full signature worker pools. The current run can
		// still overlap its own ordered execution; once it is done, the next
		// run overlaps the remaining state/commit work of the current batch.
		previous.Wait()
		ahead.prewarmStarted = time.Now()
		ahead.prewarm = ss.chain.StartSignaturePrewarm(ahead.batch.Blocks)
	}()
	return ahead
}

func sameBufferedBlock(left, right syncdl.BufferedBlock) bool {
	if left.Num != right.Num || left.Hash != right.Hash || len(left.Raw) != len(right.Raw) {
		return false
	}
	if len(left.Raw) == 0 {
		return true
	}
	// Fast path when both selections alias the same immutable buffered row.
	// Otherwise compare exact raw bytes because TRON block IDs only hash
	// raw_data and do not cover witness_signature, transaction bodies, or
	// unknown protobuf fields.
	if &left.Raw[0] == &right.Raw[0] {
		return true
	}
	return bytes.Equal(left.Raw, right.Raw)
}

func sameBufferedBatch(left, right syncdl.BufferedBatch) bool {
	if len(left.Buffered) == 0 || len(left.Buffered) != len(right.Buffered) {
		return false
	}
	for i := range left.Buffered {
		if !sameBufferedBlock(left.Buffered[i], right.Buffered[i]) {
			return false
		}
	}
	return true
}

func isBufferedBatchPrefix(prefix, full syncdl.BufferedBatch) bool {
	if len(prefix.Buffered) == 0 || len(prefix.Buffered) > len(full.Buffered) {
		return false
	}
	for i := range prefix.Buffered {
		if !sameBufferedBlock(prefix.Buffered[i], full.Buffered[i]) {
			return false
		}
	}
	return true
}

// take returns the lookahead result when a fresh lock-held drain plan matches
// either the full lookahead batch or a non-empty prefix of it with byte-identical
// raw block payloads. A diverged or expanded batch cancels and joins the
// in-flight prewarm before discarding it so the caller decodes normally.
func (a *syncSignatureLookahead) take(batch syncdl.BufferedBatch) (syncdl.BufferedBatch, syncdl.BufferedBatchDecodeResult, *core.SignaturePrewarmRun, time.Time, bool) {
	if a == nil {
		return syncdl.BufferedBatch{}, syncdl.BufferedBatchDecodeResult{}, nil, time.Time{}, false
	}
	<-a.done
	if !a.selected {
		return syncdl.BufferedBatch{}, syncdl.BufferedBatchDecodeResult{}, nil, time.Time{}, false
	}
	if !isBufferedBatchPrefix(batch, a.batch) {
		a.prewarm.Cancel()
		a.prewarm.Wait()
		signatureLookaheadMismatchedCounter.Inc(1)
		return syncdl.BufferedBatch{}, syncdl.BufferedBatchDecodeResult{}, nil, time.Time{}, false
	}
	n := len(batch.Buffered)
	reusedBatch := batch
	if len(a.batch.Blocks) >= n {
		if n == len(a.batch.Buffered) {
			reusedBatch.Blocks = a.batch.Blocks
			signatureLookaheadReusedCounter.Inc(1)
			return reusedBatch, a.decode, a.prewarm, a.prewarmStarted, true
		}
		// Every block in the requested prefix decoded cleanly; any decode error
		// in a.decode occurred at index >= n outside this prefix.
		reusedBatch.Blocks = a.batch.Blocks[:n:n]
		reusedDecode := syncdl.BufferedBatchDecodeResult{Action: syncdl.BufferedBatchDecodeImport}
		signatureLookaheadReusedCounter.Inc(1)
		return reusedBatch, reusedDecode, a.prewarm, a.prewarmStarted, true
	}
	// Decode stopped before n: verify the failure boundary matches the prefix
	// before reusing the decoded prefix and decode error.
	if a.decode.Err == nil || !sameBufferedBlock(a.decode.Dropped, batch.Buffered[len(a.batch.Blocks)]) {
		a.prewarm.Cancel()
		a.prewarm.Wait()
		signatureLookaheadMismatchedCounter.Inc(1)
		return syncdl.BufferedBatch{}, syncdl.BufferedBatchDecodeResult{}, nil, time.Time{}, false
	}
	reusedBatch.Blocks = a.batch.Blocks
	signatureLookaheadReusedCounter.Inc(1)
	return reusedBatch, a.decode, a.prewarm, a.prewarmStarted, true
}

func (a *syncSignatureLookahead) discard() {
	if a == nil {
		return
	}
	<-a.done
	a.prewarm.Cancel()
	a.prewarm.Wait()
	if a.selected {
		signatureLookaheadDiscardedCounter.Inc(1)
	}
}

func (ss *SyncService) drainBufferedBlocksOnce() {
	// Admission happens before a session owns an executor, chainmu, or lifetime
	// gate. Held triggers park cleanly without touching ss.pause; Tier-0
	// NotifyProgress() (or waitForBackpressureRelease fallback) wakes the drain.
	if ready, err := ss.backpressureAdmissionReady(context.Background()); err != nil || !ready {
		if err == nil && !ss.stopping.Load() {
			ss.armBackpressureWait()
		}
		return
	}
	// Only this drain owns decoded imports. Finish below joins async commitment
	// before returning, including paused/failed sessions; peer resets must not
	// release the hashes while the off-lock executor still owns the batch.
	var drainBatchGen uint64
	var drainDeleteEpoch uint64
	var hasDrainDeleteEpoch bool
	defer func() {
		if hasDrainDeleteEpoch {
			ss.stageDiskMu.Lock()
			if ss.pendingAsyncDeleteEpoch == drainDeleteEpoch {
				ss.clearPendingAsyncReservedLocked()
			}
			ss.stageDiskMu.Unlock()
		}
		ss.releaseImportingBlocksForDrain(drainBatchGen, drainDeleteEpoch, hasDrainDeleteEpoch)
	}()
	var out []outboundSyncRequest
	// One drain may consume several small local import chunks. Reuse one
	// canonical executor across all of them so synchronous sync avoids reopening
	// StateDB/CommitScope at every chunk boundary. The synchronous session flushes
	// latest-domain writes after each chunk to retain ordinary InsertBlocks
	// visibility; async sessions keep their shared scope until the final drain
	// barrier. Deep async additionally keeps a buffered worker pipeline full. Defer
	// opening the eager deep session until after any top-of-loop handoff
	// reconciliation passes (immediately before drain selection) so handoff
	// runs with sess == nil while retaining the empty-drain settlement barrier.
	depth := ss.pipelinedCommitDepth
	var sess *core.InsertSession
	deepSessOpened := false
	var lastPeer *p2p.Peer
	var resumePhases []syncdl.ImportStagePhasePlan
	var resumePhasesEpoch uint64
	var pendingAsyncDeletes []rawdb.SyncStagedBlockDelete
	var deferredRejection deferredBadSyncRejection
	paused := false
	staleSessionExit := false
	handoffAttemptedThisPass := false
	pauseBlock := uint64(0)
	sessionAppliedBlocks := uint64(0)
	rotatedSession := false
	yieldedForBackpressure := false
	drainForkRetryPending := false
	var (
		lookahead        *syncSignatureLookahead
		iterForkAdmitted uint64
	)
	defer func() { lookahead.discard() }()
drainLoop:
	for {
		iterForkAdmitted = ss.forkAdmittedCount.Load()
		now := time.Now()
		ss.mu.Lock()
		ss.stageDiskMu.Lock()
		pendingTotal := ss.pendingAsyncDeleteCountWithLocked(pendingAsyncDeletes)
		currentDeleteEpoch := ss.pendingAsyncDeleteEpoch
		handoffNeeded := ss.handoffReconcileNeeded
		ss.stageDiskMu.Unlock()
		if hasDrainDeleteEpoch && currentDeleteEpoch != drainDeleteEpoch {
			// A replacement session startup or full staged-body reset advanced
			// pendingAsyncDeleteEpoch while this drain still held an earlier
			// session's in-flight async state. Finish any open InsertSession,
			// abandon obsolete local deletes and resume phases, and exit this pass
			// so defer releaseImportingBlocksForDrain hands any committed overlap
			// cleanly to the replacement session before a fresh drain pass runs.
			ss.mu.Unlock()
			pendingAsyncDeletes = nil
			resumePhases = nil
			resumePhasesEpoch = 0
			staleSessionExit = true
			if sess != nil {
				ferr := sess.Finish()
				commitBarrier := ss.applyImportDrainCommitBarrier(ferr, paused, lastPeer)
				paused = commitBarrier.Paused
				sess = nil
			}
			if !paused && ss.IsSyncing() && !ss.stopping.Load() && !ss.pause.Paused() {
				ss.requestDrainAgain()
			}
			break drainLoop
		}
		if !hasDrainDeleteEpoch || (sess == nil && len(pendingAsyncDeletes) == 0) {
			drainDeleteEpoch = currentDeleteEpoch
			hasDrainDeleteEpoch = true
			drainBatchGen = ss.sessionGen
		}
		if handoffNeeded && !handoffAttemptedThisPass && sess == nil && !paused && ss.syncing.Load() && !ss.stopping.Load() && !ss.pause.Paused() {
			handoffAttemptedThisPass = true
			ss.mu.Unlock()
			handoffPaused, handoffRetry := ss.reconcileHandoffForEpoch(drainDeleteEpoch, hasDrainDeleteEpoch)
			if handoffPaused {
				paused = true
				break drainLoop
			}
			if handoffRetry {
				// Transient canonical or diagnostic storage error within blocking
				// budget: retain target/identities for the next drain pass and
				// break instead of spinning immediately.
				break drainLoop
			}
			continue drainLoop
		}
		if pendingTotal >= maxPendingAsyncStagedDeletes {
			ss.mu.Unlock()
			var staleEpoch bool
			if sess != nil {
				ferr := sess.Finish()
				if ferr == nil {
					var flushedPaused bool
					flushedPaused, staleEpoch = ss.flushPendingAsyncStagedDeletesForEpoch(&pendingAsyncDeletes, !paused, drainDeleteEpoch, hasDrainDeleteEpoch)
					if flushedPaused {
						paused = true
					}
				}
				commitBarrier := ss.applyImportDrainCommitBarrier(ferr, paused, lastPeer)
				paused = commitBarrier.Paused
				sess = nil
			} else {
				var flushedPaused bool
				flushedPaused, staleEpoch = ss.flushPendingAsyncStagedDeletesForEpoch(&pendingAsyncDeletes, !paused, drainDeleteEpoch, hasDrainDeleteEpoch)
				if flushedPaused {
					paused = true
				}
			}
			if staleEpoch {
				resumePhases = nil
				resumePhasesEpoch = 0
				staleSessionExit = true
				if !paused && ss.IsSyncing() && !ss.stopping.Load() && !ss.pause.Paused() {
					ss.requestDrainAgain()
				}
				break drainLoop
			}
			if paused || ss.pendingAsyncDeletesCount() >= maxPendingAsyncStagedDeletes {
				break drainLoop
			}
			continue drainLoop
		}
		if depth > 2 && sess == nil && !deepSessOpened && ss.syncing.Load() && !ss.stopping.Load() && !ss.pause.Paused() {
			deepSessOpened = true
			ss.mu.Unlock()
			if hook := ss.testBeforeDeepSyncSession.Load(); hook != nil && *hook != nil {
				(*hook)()
			}
			sess = ss.chain.BeginSyncInsertSession()
			continue drainLoop
		}
		batchGen := ss.sessionGen
		if drainBatchGen == 0 {
			drainBatchGen = batchGen
		}
		nextDrain := ss.nextDrainBlockLocked()
		drainMax := ss.drainBatchLimitLocked(nextDrain)
		if depth > 0 {
			// Atomically reserve selection capacity under ss.mu -> stageDiskMu
			// so concurrent stale-prune or superseded-release admission cannot
			// push shared + private localPending past maxPendingAsyncStagedDeletes.
			ss.stageDiskMu.Lock()
			if hasDrainDeleteEpoch && ss.pendingAsyncDeleteEpoch != drainDeleteEpoch {
				ss.stageDiskMu.Unlock()
				ss.mu.Unlock()
				continue drainLoop
			}
			avail := maxPendingAsyncStagedDeletes - ss.pendingAsyncBudgetUsedLocked()
			if avail <= 0 {
				ss.stageDiskMu.Unlock()
				ss.mu.Unlock()
				continue drainLoop
			}
			if avail < drainMax {
				drainMax = avail
			}
			if drainMax > 0 {
				ss.pendingAsyncDrainSlotReserve = drainMax
			}
			ss.stageDiskMu.Unlock()
		} else if pendingTotal > 0 {
			if avail := maxPendingAsyncStagedDeletes - pendingTotal; avail < drainMax {
				drainMax = avail
			}
		}
		if _, stopConfigured := ss.configuredStopHeight(); stopConfigured && drainMax == 0 {
			ss.mu.Unlock()
			break drainLoop
		}
		drainSession := syncdl.ApplyLocalDrainSessionRun(syncdl.LocalDrainSessionRunInput{
			Progress: ss.sessionProgressLocked(),
			Next:     nextDrain,
			Max:      drainMax,
		}, syncLocalDrainSessionRunApplier{service: ss, now: now})
		if depth > 0 {
			ss.stageDiskMu.Lock()
			ss.pendingAsyncDrainSlotReserve = 0
			if !drainSession.StopLoop && !drainSession.EmptyDrain && drainSession.ImportBatch &&
				(!hasDrainDeleteEpoch || ss.pendingAsyncDeleteEpoch == drainDeleteEpoch) {
				for _, item := range drainSession.Batch.Buffered {
					_, _ = ss.reservePendingAsyncDeleteLocked(rawdb.SyncStagedBlockDelete{
						Number: item.Num,
						Hash:   item.Hash,
					})
				}
			}
			ss.stageDiskMu.Unlock()
		}
		switch {
		case drainSession.StopLoop:
			if drainSession.Drain.Failed() {
				drainErr := drainSession.Drain.FailureError()
				ss.pauseSyncPreservingStagedLocked(nil, nextDrain, drainErr)
				ss.mu.Unlock()
				paused = true
				pauseBlock = nextDrain
				break drainLoop
			}
			ss.mu.Unlock()
			break drainLoop
		case drainSession.EmptyDrain:
			if sess != nil {
				ss.mu.Unlock()
				if hook := ss.testBeforeEmptyDrainFinish.Load(); hook != nil && *hook != nil {
					(*hook)()
				}
				ferr := sess.Finish()
				var staleEpoch bool
				if ferr == nil {
					var flushedPaused bool
					flushedPaused, staleEpoch = ss.flushPendingAsyncStagedDeletesForEpoch(&pendingAsyncDeletes, !paused, drainDeleteEpoch, hasDrainDeleteEpoch)
					if flushedPaused {
						paused = true
					}
				}
				commitBarrier := ss.applyImportDrainCommitBarrier(ferr, paused, lastPeer)
				paused = commitBarrier.Paused
				sess = nil
				if staleEpoch {
					resumePhases = nil
					resumePhasesEpoch = 0
					staleSessionExit = true
					if ss.IsSyncing() && !ss.stopping.Load() && !ss.pause.Paused() {
						ss.requestDrainAgain()
					}
				}
				if ferr != nil || paused || staleEpoch {
					break drainLoop
				}
				ss.mu.Lock()
				if ss.sessionGen != batchGen {
					// A session reset occurred while Finish() ran. Only clear
					// resumePhases when pendingAsyncDeleteEpoch also advanced
					// (replacement startup or full staged-body reset); a
					// generation-only peer disconnect keeps the current epoch
					// so the post-loop publisher completes the committed suffix.
					ss.stageDiskMu.Lock()
					epochChanged := hasDrainDeleteEpoch && ss.pendingAsyncDeleteEpoch != drainDeleteEpoch
					ss.stageDiskMu.Unlock()
					if epochChanged {
						resumePhases = nil
						resumePhasesEpoch = 0
						staleSessionExit = true
					}
					requeue := ss.syncing.Load() && !ss.stopping.Load() && !ss.pause.Paused()
					ss.mu.Unlock()
					if requeue {
						ss.requestDrainAgain()
					}
					break drainLoop
				}
				// While ss.mu was released during sess.Finish(), a newly staged
				// block may have landed at nextDrainBlockLocked(). Re-enter the
				// drain loop once with sess == nil rather than treating the
				// frontier block as a wedged buffer entry.
				if _, ready := ss.blockBuffer[ss.nextDrainBlockLocked()]; ready && ss.syncing.Load() && !ss.stopping.Load() && !ss.pause.Paused() {
					ss.mu.Unlock()
					continue drainLoop
				}
			}
			var emptyDrainHead uint64
			if ss.chain != nil && ss.chain.CurrentBlock() != nil {
				emptyDrainHead = ss.chain.CurrentBlock().Number()
			}
			_, prunedStale := ss.pruneStaleBlockBufferLocked(emptyDrainHead, now, true)
			prepareApplier := &syncEmptyDrainPreparationApplier{service: ss, now: now}
			prepareResult := syncdl.ApplyEmptyDrainPreparationLockedRunPlan(syncdl.EmptyDrainPreparationInput{
				Progress: ss.sessionProgressLocked(),
			}, prepareApplier, syncEmptyDrainJoinGate{service: ss, now: now}, syncEmptyDrainRunApplier{service: ss})
			out = append(out, prepareApplier.out...)
			emptyDrain := prepareResult.Run
			wedgedIdle := ss.isWedgedIdleSessionLocked(emptyDrain.Refill.Idle.Finish, len(out))
			ss.mu.Unlock()
			if len(prunedStale) > 0 {
				ss.deletePrunedStagedBodies(prunedStale, emptyDrainHead, batchGen)
			}
			if wedgedIdle {
				admittedFork := ss.drainSyncForkBlocks()
				if admittedFork > 0 || ss.forkAdmittedCount.Load() != iterForkAdmitted {
					ss.requestDrainAgain()
					break drainLoop
				}
				ss.resetIfWedgedIdleSession()
				break drainLoop
			}
			syncdl.ApplyEmptyDrainRunAfterUnlockPlan(emptyDrain, syncIdleDrainApplier{service: ss}, syncFetchRefillDispatchApplier{service: ss, out: out})
			break drainLoop
		case drainSession.ImportBatch:
		default:
			ss.mu.Unlock()
			break drainLoop
		}
		ss.mu.Unlock()
		batch := drainSession.Batch
		var (
			decode         syncdl.BufferedBatchDecodeResult
			prewarm        *core.SignaturePrewarmRun
			prewarmStarted time.Time
			prewarmedAhead bool
		)
		if lookahead != nil {
			ahead := lookahead
			lookahead = nil
			if aheadBatch, aheadDecode, aheadPrewarm, aheadStarted, ok := ahead.take(batch); ok {
				batch = aheadBatch
				decode = aheadDecode
				prewarm = aheadPrewarm
				prewarmStarted = aheadStarted
				prewarmedAhead = true
			}
		}
		if !prewarmedAhead {
			decode = syncdl.DecodeBufferedBatchWithValidator(&batch, ss.syncBlockProtoValidator())
			if len(batch.Blocks) > 0 {
				prewarmStarted = time.Now()
				prewarm = ss.chain.StartSignaturePrewarm(batch.Blocks)
			}
		}
		ss.logDecodeBatchResult(decode)
		if hook := ss.testBeforeDecodeCommit.Load(); hook != nil && *hook != nil {
			(*hook)()
		}
		badPeer, stale, commitErr := ss.commitDecodedBufferedBatchGen(&batch, decode, batchGen, time.Now())
		if commitErr != nil {
			prewarm.Wait()
			if hook := ss.testAfterDecodeCommitErr.Load(); hook != nil && *hook != nil {
				(*hook)()
			}
			failedBlock := decode.Dropped.Num
			if failedBlock == 0 && len(batch.Buffered) > 0 {
				failedBlock = batch.Buffered[0].Num
			}
			if ss.pauseSyncPreservingStagedIfGen(batchGen, badPeer, failedBlock, commitErr) {
				paused = true
				pauseBlock = failedBlock
			}
			break drainLoop
		}
		if stale {
			prewarm.Wait()
			break drainLoop
		}
		if decode.Err != nil {
			// Malformed staged row was deleted once inside commitDecodedBufferedBatchGen
			// while ss.sessionGen == batchGen and ownership were verified.
			if badPeer != nil {
				badPeer.RecordDisconnectCause(fmt.Sprintf("invalid sync block body #%d: %v", decode.Dropped.Num, decode.Err))
				if ss.handler != nil {
					ss.handler.disconnectPeer(badPeer, corepb.ReasonCode_BAD_BLOCK)
					from := ss.handler.peerAdvertisedEndpoint(badPeer)
					ss.handler.quarantineDishonestSyncPeer(badPeer, from)

				} else {
					go badPeer.Close()
				}
			}
		}
		if len(batch.Blocks) == 0 {
			prewarm.Wait()
			ss.mu.Lock()
			sessionStale := !ss.syncing.Load() || ss.stopping.Load() || ss.pause.Paused() || ss.sessionGen != batchGen
			ss.mu.Unlock()
			if sessionStale {
				break drainLoop
			}
			continue drainLoop
		}
		lookahead = ss.startSignatureLookahead(prewarm, batchGen)
		if sess == nil {
			if hook := ss.testBeforeShallowSyncSession.Load(); hook != nil && *hook != nil {
				(*hook)()
			}
			sess = ss.chain.BeginSyncInsertSession()
		}
		var peerRejected bool
		var forkRetryPending bool
		var asyncDeletesPtr *[]rawdb.SyncStagedBlockDelete
		if depth > 0 {
			asyncDeletesPtr = &pendingAsyncDeletes
		}
		if hook := ss.testBeforeImportBatch.Load(); hook != nil && *hook != nil {
			(*hook)()
		}
		importRun := syncdl.ApplyImportBatchRun(batch, syncImportBatchRunApplier{
			service:                ss,
			session:                sess,
			flushLatestAfterInsert: depth == 0,
			prewarm:                prewarm,
			prewarmStarted:         prewarmStarted,
			prewarmedAhead:         prewarmedAhead,
			batchGen:               batchGen,
			batchBuffered:          batch.Buffered,
			pendingAsyncDeletes:    asyncDeletesPtr,
			deleteEpoch:            drainDeleteEpoch,
			checkDeleteEpoch:       hasDrainDeleteEpoch,
			peerRejected:           &peerRejected,
			forkRetryPending:       &forkRetryPending,
			deferredRejection:      &deferredRejection,
		})
		// ExecuteImportBatch normally transfers the handle to core, which joins it
		// before returning. Keep an unconditional caller-side join for downloader
		// plans that stop earlier (for example, a second metadata validation
		// rejecting the batch before Execute); no worker may outlive batch ownership.
		prewarm.Wait()
		if applied := importRun.Run.Outcome.Applied; applied > 0 {
			sessionAppliedBlocks += uint64(applied)
		}
		importLoop := syncdl.PlanImportBatchDrainLoopFinalization(importRun)
		if importLoop.HasLastPeer {
			lastPeer = importLoop.LastPeer
		}
		if importLoop.Pause && !peerRejected && !forkRetryPending {
			paused = true
			pauseBlock = importRun.Run.Outcome.PauseNum
		}
		if peerRejected || forkRetryPending {
			if forkRetryPending {
				drainForkRetryPending = true
				applied := importRun.Run.Outcome.Applied
				var remBuffered []syncdl.BufferedBlock
				if applied < len(batch.Buffered) {
					remBuffered = batch.Buffered[applied:]
				}
				ss.stashUnlinkedForkBlocks(batch.Blocks[applied:], remBuffered)
				ss.rewindSyncedTipToHead(batch.Blocks[applied].ID(), batchGen)
			}
			break drainLoop
		}
		backpressureYield := false
		if sess != nil && !paused && !peerRejected && !forkRetryPending && !ss.stopping.Load() {
			if ss.backpressureShouldYieldFast() {
				backpressureYield = true
			} else if ready, err := ss.backpressureAdmissionReady(context.Background()); err == nil && !ready {
				backpressureYield = true
			}
		}
		rotateSession := sess != nil && !paused && !peerRejected && !forkRetryPending && sessionAppliedBlocks >= syncSessionRotateBlocks
		if importLoop.YieldResumePhase {
			resumePhases = importLoop.ResumePhases
			resumePhasesEpoch = drainDeleteEpoch
			ss.logImportResumePhaseYield(importLoop.ResumePhasePlan)
			// An async session can continue feeding later chunks while the worker
			// finishes this chunk's commitment/finish suffix. The worker commits
			// FIFO, so the final pending suffix at the session barrier proves every
			// earlier chunk too; stopping here would drain the worker after every
			// local chunk and defeat the cross-chunk session. Depth 2 still uses an
			// unbuffered rendezvous queue, so this does not widen its in-flight cap.
			if depth > 0 && !rotateSession && !backpressureYield {
				continue drainLoop
			}
		} else if depth > 0 && importRun.Run.HasRecord && !importRun.Run.RecordProgressFailed() {
			// A later chunk that completed every phase can supersede an older
			// pending suffix: FIFO commitment means its canonical boundary also
			// proves the older one has finished.
			resumePhases = nil
			resumePhasesEpoch = 0
		}
		if backpressureYield {
			yieldedForBackpressure = true
			break drainLoop
		}
		if rotateSession {
			rotatedSession = true
			break drainLoop
		}
		if importLoop.StopLoop {
			break drainLoop
		}
		if importLoop.ContinueLoop {
			continue drainLoop
		}
		continue drainLoop
	}
	commitBarrier := syncdl.PlanImportDrainCommitBarrier(syncdl.ImportDrainCommitBarrierInput{Paused: paused})
	if sess != nil {
		ferr := sess.Finish()
		if ferr == nil {
			flushedPaused, staleEpoch := ss.flushPendingAsyncStagedDeletesForEpoch(&pendingAsyncDeletes, !paused && !deferredRejection.active, drainDeleteEpoch, hasDrainDeleteEpoch)
			if flushedPaused {
				paused = true
			}
			if staleEpoch {
				resumePhases = nil
				resumePhasesEpoch = 0
				staleSessionExit = true
				if ss.IsSyncing() && !ss.stopping.Load() && !ss.pause.Paused() {
					ss.requestDrainAgain()
				}
			}
		}
		commitBarrier = ss.applyImportDrainCommitBarrier(ferr, paused, lastPeer)
		paused = commitBarrier.Paused
		if paused {
			// Preserve uncommitted staged rows across pause and Stop() (whether
			// paused on InsertBlock or sess.Finish()) so restart recovers
			// without refetching, and keep SyncBodiesReady consistent.
			ss.markStagedDiskPreserved()
			ss.stageDiskMu.Lock()
			ss.writeSyncBodiesReadyProgress()
			ss.stageDiskMu.Unlock()
		}
		if hook := ss.testAfterDrainCommitFinish.Load(); hook != nil && *hook != nil {
			(*hook)()
		}
	} else {
		if (len(pendingAsyncDeletes) > 0 || ss.hasPendingAsyncDeletes()) && !paused {
			flushedPaused, staleEpoch := ss.flushPendingAsyncStagedDeletesForEpoch(&pendingAsyncDeletes, !deferredRejection.active, drainDeleteEpoch, hasDrainDeleteEpoch)
			if flushedPaused {
				paused = true
			}
			if staleEpoch {
				resumePhases = nil
				resumePhasesEpoch = 0
				staleSessionExit = true
				if ss.IsSyncing() && !ss.stopping.Load() && !ss.pause.Paused() {
					ss.requestDrainAgain()
				}
			}
		}
		if paused {
			ss.markStagedDiskPreserved()
			ss.stageDiskMu.Lock()
			ss.writeSyncBodiesReadyProgress()
			ss.stageDiskMu.Unlock()
		}
	}
	if deferredRejection.active {
		ss.finalizeDeferredBadSyncRejection(deferredRejection, paused)
	}
	// Drain buffered fork-recovery ancestors ONLY after sess.Finish() has
	// released insertSessionGate.RLock() so InsertBlock cannot self-deadlock.
	admittedFork := ss.drainSyncForkBlocks()
	forkProgressed := admittedFork > 0 || ss.forkAdmittedCount.Load() != iterForkAdmitted
	if forkProgressed && !paused {
		ss.requestDrainAgain()
	} else if drainForkRetryPending && !paused {
		ss.resetIfWedgedIdleSession()
	}
	if commitBarrier.FinishOK && !paused && ss.pauseIfStopHeightReached() {
		paused = true
	}
	// A later chunk may have paused the drain after an earlier chunk's async
	// commitment suffix became pending. Preserve that already-finished prefix
	// when every suffix task is strictly before the failed block, but never
	// publish or pause from a superseded session's stale suffix. Note that
	// finishSyncFromDrain() and same-drain pauseSync advance sessionGen via
	// doReset() without advancing pendingAsyncDeleteEpoch, so epoch equality
	// is the exact replacement-session boundary.
	staleResume := staleSessionExit
	if !staleResume && len(resumePhases) > 0 && hasDrainDeleteEpoch {
		ss.stageDiskMu.Lock()
		if ss.pendingAsyncDeleteEpoch != resumePhasesEpoch {
			staleResume = true
		}
		ss.stageDiskMu.Unlock()
	}
	if staleResume {
		resumePhases = nil
		resumePhasesEpoch = 0
	}
	publishPausedPrefix := paused && syncdl.ImportResumePhaseSuffixPrecedesBlock(resumePhases, pauseBlock)
	resumePublish := ss.publishImportResumePhaseProgressForOwner(resumePhases, commitBarrier.FinishOK, paused && !publishPausedPrefix, resumePhasesEpoch, hasDrainDeleteEpoch)
	if !publishPausedPrefix && !staleResume {
		ss.applyImportResumePhaseDrainContinuationForEpochWithSuppress(resumePublish, lastPeer, resumePhasesEpoch, hasDrainDeleteEpoch, yieldedForBackpressure)
	}
	if yieldedForBackpressure && !paused && !ss.stopping.Load() {
		ss.armBackpressureWait()
	} else if rotatedSession && !paused {
		ss.requestDrainAgain()
	}
}

func (ss *SyncService) applyImportResumePhaseDrainContinuation(run syncdl.ImportResumePhasePublishFinalizationRunApplyResult, lastPeer *p2p.Peer) {
	ss.applyImportResumePhaseDrainContinuationForEpoch(run, lastPeer, 0, false)
}

func (ss *SyncService) applyImportResumePhaseDrainContinuationForEpoch(run syncdl.ImportResumePhasePublishFinalizationRunApplyResult, lastPeer *p2p.Peer, expectedEpoch uint64, checkEpoch bool) {
	ss.applyImportResumePhaseDrainContinuationForEpochWithSuppress(run, lastPeer, expectedEpoch, checkEpoch, false)
}

func (ss *SyncService) applyImportResumePhaseDrainContinuationForEpochWithSuppress(run syncdl.ImportResumePhasePublishFinalizationRunApplyResult, lastPeer *p2p.Peer, expectedEpoch uint64, checkEpoch bool, suppressDrainAgain bool) {
	resumeContinuation := syncdl.PlanImportResumePhaseDrainContinuation(run)
	if resumeContinuation.Pause {
		if checkEpoch {
			if !ss.pauseSyncPreservingStagedIfEpoch(expectedEpoch, lastPeer, resumeContinuation.PauseBlock, resumeContinuation.Err) {
				return
			}
		} else {
			ss.pauseSyncPreservingStaged(lastPeer, resumeContinuation.PauseBlock, resumeContinuation.Err)
		}
		ss.stageDiskMu.Lock()
		ss.writeSyncBodiesReadyProgress()
		ss.stageDiskMu.Unlock()
		return
	}
	if resumeContinuation.DrainAgain && !suppressDrainAgain {
		ss.requestDrainAgain()
	}
}

func (ss *SyncService) pauseSyncPreservingStagedIfEpoch(expectedEpoch uint64, peer *p2p.Peer, num uint64, err error) bool {
	ss.mu.Lock()
	ss.stageDiskMu.Lock()
	epochMatch := ss.pendingAsyncDeleteEpoch == expectedEpoch
	ss.stageDiskMu.Unlock()
	if !epochMatch || ss.stopping.Load() || ss.pause.Paused() {
		ss.mu.Unlock()
		return false
	}
	ss.pauseSyncPreservingStagedLocked(peer, num, err)
	ss.mu.Unlock()
	return true
}

func (ss *SyncService) applyImportDrainCommitBarrier(finishErr error, paused bool, lastPeer *p2p.Peer) syncdl.ImportDrainCommitBarrierPlan {
	pauseBlock := uint64(0)
	if finishErr != nil && !paused {
		pauseBlock = ss.chain.CurrentBlock().Number() + 1
	}
	commitBarrier := syncdl.PlanImportDrainCommitBarrier(syncdl.ImportDrainCommitBarrierInput{
		FinishErr:  finishErr,
		Paused:     paused,
		LastPeer:   lastPeer,
		PauseBlock: pauseBlock,
	})
	if commitBarrier.Pause {
		ss.pauseSyncPreservingStaged(commitBarrier.PausePeer, commitBarrier.PauseBlock, commitBarrier.Err)
	}
	return commitBarrier
}

func (ss *SyncService) logImportResumePhaseYield(plan syncdl.ImportStagePhasePlan) {
	taskCount := len(plan.Tasks)
	if taskCount == 0 {
		syncLog.Debug("Yielding sync import drain to staged scheduler",
			"syncPhase", plan.Phase,
			"syncPhaseCanonicalStage", plan.CanonicalStage,
			"syncPhaseStage", plan.SyncStage,
			"syncPhaseTasks", taskCount)
		return
	}
	first := plan.Tasks[0]
	last := plan.Tasks[taskCount-1]
	syncLog.Debug("Yielding sync import drain to staged scheduler",
		"syncPhase", plan.Phase,
		"syncPhaseCanonicalStage", plan.CanonicalStage,
		"syncPhaseStage", plan.SyncStage,
		"syncPhaseTasks", taskCount,
		"syncPhaseFromBlock", first.BlockNum,
		"syncPhaseFromHash", first.BlockHash,
		"syncPhaseToBlock", last.BlockNum,
		"syncPhaseToHash", last.BlockHash)
}

func (ss *SyncService) publishImportResumePhaseProgress(phases []syncdl.ImportStagePhasePlan, finishOK bool, paused bool) syncdl.ImportResumePhasePublishFinalizationRunApplyResult {
	return ss.publishImportResumePhaseProgressForOwner(phases, finishOK, paused, 0, false)
}

func (ss *SyncService) publishImportResumePhaseProgressForOwner(phases []syncdl.ImportStagePhasePlan, finishOK bool, paused bool, deleteEpoch uint64, checkEpoch bool) syncdl.ImportResumePhasePublishFinalizationRunApplyResult {
	run := syncdl.ApplyImportResumePhasePublishFinalizationRun(syncdl.ImportResumePhasePublishFinalizationInput{
		Phases:   phases,
		FinishOK: finishOK,
		Paused:   paused,
	}, syncImportResumePhasePublishApplier{
		service:     ss,
		deleteEpoch: deleteEpoch,
		checkEpoch:  checkEpoch,
	})
	ss.logImportResumePhasePublishResult(run.Publish.Publish)
	return run
}

func (ss *SyncService) requestDrainAgain() {
	ss.drainMu.Lock()
	ss.drainAgain = true
	ss.drainMu.Unlock()
}

func (ss *SyncService) logImportResumePhasePublishResult(result syncdl.ImportResumePhasePublishApplyResult) {
	if len(result.Plan.Phases) == 0 {
		return
	}
	if !result.Plan.OK {
		for _, decision := range result.Plan.Decisions {
			if decision.Status == syncdl.ImportResumePhasePublishReady {
				continue
			}
			syncLog.Warn("Sync import resume phase not publishable",
				"syncPhase", decision.Phase,
				"syncPhaseCanonicalStage", decision.CanonicalStage,
				"syncPhaseStage", decision.SyncStage,
				"syncPhaseBlock", decision.TargetBlock,
				"syncPhaseHash", decision.TargetHash,
				"syncPhaseStatus", decision.Status.String(),
				"canonicalBlock", decision.CanonicalRow.BlockNum,
				"canonicalHash", decision.CanonicalRow.BlockHash,
				"canonicalHasHash", decision.CanonicalRow.HasBlockHash,
				"canonicalAhead", decision.CanonicalAhead,
				"canonicalProofHash", decision.CanonicalHash,
				"canonicalProofHasHash", decision.HasCanonicalHash,
				"targetCanonicalHash", decision.TargetCanonicalHash,
				"targetCanonicalHasHash", decision.HasTargetCanonicalHash,
				"syncStageBlock", decision.SyncRow.BlockNum,
				"syncStageHash", decision.SyncRow.BlockHash,
				"syncStageHasHash", decision.SyncRow.HasBlockHash,
				"syncUpstreamStage", decision.UpstreamStage,
				"syncUpstreamBlock", decision.UpstreamRow.BlockNum,
				"syncUpstreamHash", decision.UpstreamRow.BlockHash,
				"syncUpstreamHasHash", decision.UpstreamRow.HasBlockHash,
				"err", decision.Err)
			return
		}
		return
	}
	if result.WriteError != nil {
		syncLog.Warn("Persist sync import resume phase failed", "rows", result.Rows, "err", result.WriteError)
		return
	}
	if len(result.Plan.RecoveryPhases) > 0 {
		phase := result.Plan.Phases[0]
		target := phase.Tasks[len(phase.Tasks)-1]
		canonicalAhead := false
		canonicalBlock := target.BlockNum
		for _, decision := range result.Plan.Decisions {
			if decision.CanonicalAhead {
				canonicalAhead = true
				if decision.CanonicalRow.BlockNum > canonicalBlock {
					canonicalBlock = decision.CanonicalRow.BlockNum
				}
			}
		}
		syncLog.Info("Recovered missing sync import phase prefix",
			"resumePhase", phase.Phase,
			"resumeStage", phase.SyncStage,
			"block", target.BlockNum,
			"hash", target.BlockHash,
			"canonicalAhead", canonicalAhead,
			"canonicalBlock", canonicalBlock,
			"recoveredPhases", len(result.Plan.RecoveryPhases),
			"rows", result.Rows)
		return
	}
	syncLog.Debug("Published sync import resume phase",
		"rows", result.Rows,
		"recoveredPhases", len(result.Plan.RecoveryPhases))
}

type syncLocalDrainSessionRunApplier struct {
	service *SyncService
	now     time.Time
}

func (a syncLocalDrainSessionRunApplier) ReadAndApplyStagedBodyDrain(next uint64, max int) syncdl.StagedBodyDrainRunResult {
	// The fork drain already owns the decoded blocks. Its parent check
	// is cheap and independent of disk restoration and signature prewarm.
	ss := a.service
	if wait := ss.forkWaitID; wait.Num != 0 && wait.Num == next {
		ss.forkMu.Lock()
		_, pending := ss.forkBlocks[wait.Hash]
		ss.forkMu.Unlock()
		if entry, ok := ss.blockBuffer[next]; pending && (!ok || entry.Hash == wait.Hash) {
			return syncdl.StagedBodyDrainRunResult{}
		}
		ss.forkWaitID = types.BlockID{}
	}
	max = a.service.clampLimitToStopHeight(next, max)
	var result syncdl.StagedBodyDrainRunResult
	if db := a.service.chain.DB(); db != nil {
		result = syncdl.ReadAndApplyStagedBodyDrainPlan(db, next, max, syncStagedBodyDrainApplier{service: a.service, now: a.now})
	} else {
		result = syncdl.ReadAndApplyStagedBodyDrainPlan(nil, next, max, syncStagedBodyDrainApplier{service: a.service, now: a.now})
	}
	a.service.logStagedBodyReadyDrainLimit(result.Read.Ready)
	return result
}

func (a syncLocalDrainSessionRunApplier) LocalDrainRunProgress() syncdl.SessionProgress {
	return a.service.sessionProgressLocked()
}

type syncEmptyDrainPreparationApplier struct {
	service *SyncService
	now     time.Time
	out     []outboundSyncRequest
}

func (a *syncEmptyDrainPreparationApplier) BeginBufferWait(next uint64) {
	a.service.bufferWait.Begin(next, a.now)
}

func (a *syncEmptyDrainPreparationApplier) RefillFetchSlots() int {
	a.out = append(a.out, a.service.fillFetchSlotsLocked(a.now)...)
	return len(a.out)
}

func (a *syncEmptyDrainPreparationApplier) EmptyDrainRunProgress() syncdl.SessionProgress {
	return a.service.sessionProgressLocked()
}

type syncEmptyDrainJoinGate struct {
	service *SyncService
	now     time.Time
}

func (g syncEmptyDrainJoinGate) CheckJoinAvailablePeers(progress syncdl.SessionProgress) bool {
	return g.service.shouldJoinAvailablePeersLocked(g.now, progress)
}

type syncEmptyDrainRunApplier struct {
	service *SyncService
}

func (a syncEmptyDrainRunApplier) MirrorLegacyUnderLock() {
	a.service.mirrorLegacyLocked()
}

type syncFetchRefillRunApplier struct {
	service *SyncService
}

func (a syncFetchRefillRunApplier) MirrorLegacyUnderLock() {
	a.service.mirrorLegacyLocked()
}

func (ss *SyncService) waitForDrain() {
	ss.drainMu.Lock()
	if ss.draining {
		ss.drainAgain = true
	}
	for ss.draining {
		ss.drainCond.Wait()
	}
	ss.drainMu.Unlock()
}

func (ss *SyncService) importBatchLimitLocked() int {
	if ss == nil {
		return syncdl.ImportBatchLimit(0)
	}
	return syncdl.ImportBatchLimit(ss.importBatchSize)
}

func (ss *SyncService) clampLimitToStopHeight(next uint64, limit int) int {
	if limit <= 0 || ss == nil {
		return 0
	}
	if stopHeight, configured := ss.configuredStopHeight(); configured {
		if next > stopHeight {
			return 0
		}
		if span := stopHeight - next + 1; span < uint64(limit) {
			return int(span)
		}
	}
	return limit
}

func (ss *SyncService) drainBatchLimitLocked(next uint64) int {
	return ss.clampLimitToStopHeight(next, ss.importBatchLimitLocked())
}

func (ss *SyncService) popBufferedSyncBatchLocked(now time.Time) syncdl.BufferedBatch {
	peeked := ss.runStagedBodyDrainLocked(now).Batch
	if len(peeked.Buffered) == 0 {
		return peeked
	}
	batch := syncdl.PopBufferedBatch(ss.blockBuffer, ss.bufferedHash, ss.blockPath, &ss.bufferWait, peeked.Buffered[0].Num, len(peeked.Buffered), now)
	for i := range batch.Buffered {
		ss.bufferedBytes -= int64(len(batch.Buffered[i].Raw))
	}
	if ss.bufferedBytes < 0 {
		ss.bufferedBytes = 0
	}
	wasBackpressured := ss.fetchBackpressured
	if wasBackpressured && !ss.updateFetchBackpressureLocked() {
		for _, ps := range ss.peers {
			if ps != nil && ps.peer != nil && !ps.done && !ps.chainRequested &&
				ps.inflight == 0 && len(ps.fetchList) > 0 && ps.fetchDelayTimer == nil {
				ss.armPeerDelayTimerLocked(ps, 0)
			}
		}
	}
	if n := len(batch.Buffered); n > 0 && batch.Buffered[n-1].Num > ss.syncedTipNum {
		ss.syncedTipNum = batch.Buffered[n-1].Num
	}
	return batch
}

func (ss *SyncService) runStagedBodyDrainLocked(now time.Time) syncdl.StagedBodyDrainRunResult {
	next := ss.nextDrainBlockLocked()
	max := ss.drainBatchLimitLocked(next)
	return syncLocalDrainSessionRunApplier{service: ss, now: now}.ReadAndApplyStagedBodyDrain(next, max)
}

func (ss *SyncService) nextDrainBlockLocked() uint64 {
	current := uint64(0)
	if ss != nil && ss.chain != nil {
		if head := ss.chain.CurrentBlock(); head != nil {
			current = head.Number()
		}
	}
	if ss.syncedTipNum > current {
		return ss.syncedTipNum + 1
	}
	return current + 1
}

func (ss *SyncService) logStagedBodyReadyDrainLimit(ready syncdl.StagedBodyReadyLimit) {
	switch ready.Status {
	case syncdl.StagedBodyReadyLimitProgressReadError:
		syncLog.Warn("Read sync bodies ready stage progress failed", "err", ready.StageError)
	case syncdl.StagedBodyReadyLimitUnbound:
		syncLog.Warn("Ignoring unbound sync bodies ready stage progress", "block", ready.StageRow.BlockNum)
	case syncdl.StagedBodyReadyLimitReadError:
		syncLog.Warn("Read staged block for sync bodies ready limit failed", "block", ready.StageRow.BlockNum, "hash", ready.StageRow.BlockHash, "err", ready.ReadError)
	case syncdl.StagedBodyReadyLimitStagedMissing:
		syncLog.Warn("Ignoring sync bodies ready stage without matching staged block", "block", ready.StageRow.BlockNum, "hash", ready.StageRow.BlockHash)
	case syncdl.StagedBodyReadyLimitNumberMismatch:
		syncLog.Warn("Ignoring sync bodies ready stage block-number mismatch", "block", ready.StageRow.BlockNum, "hash", ready.StageRow.BlockHash, "stagedBlock", ready.StagedRow.Number, "stagedHash", ready.StagedHash)
	case syncdl.StagedBodyReadyLimitHashMismatch:
		syncLog.Warn("Ignoring sync bodies ready stage hash mismatch", "block", ready.StageRow.BlockNum, "hash", ready.StageRow.BlockHash, "stagedHash", ready.StagedHash)
	}
}

type syncStagedBodyDrainApplier struct {
	service *SyncService
	now     time.Time
}

func (a syncStagedBodyDrainApplier) RefreshSyncBodiesReady() syncdl.StagedBodyReadyProgressRefresh {
	a.service.stageDiskMu.Lock()
	defer a.service.stageDiskMu.Unlock()
	return a.service.writeSyncBodiesReadyProgress()
}

func (a syncStagedBodyDrainApplier) RestoreStagedBodies(from uint64, limit int, pruneStaleTail bool) syncdl.StagedBodyRestoreResult {
	return a.service.restoreSyncStagedBodiesLocked(from, limit, pruneStaleTail)
}

func (a syncStagedBodyDrainApplier) PopBufferedBatch(next uint64, limit int) syncdl.BufferedBatch {
	return syncdl.PeekBufferedBatch(a.service.blockBuffer, next, limit)
}

// commitDecodedBufferedBatch completes the second half of staged-body drain.
// The caller decoded batch without ss.mu. Under the lock we verify ownership,
// durably remove only a malformed row, release the decoded prefix, and leave
// the untouched suffix reserved in the buffer. The malformed ID is put back
// on the global retry queue after its path reservation is released.
// The decoded prefix transfers hash ownership to the drain until its final
// insertion barrier; releasing raw storage must not make it fetchable again.
func (ss *SyncService) commitDecodedBufferedBatch(batch *syncdl.BufferedBatch, decode syncdl.BufferedBatchDecodeResult, now time.Time) (*p2p.Peer, error) {
	var gen uint64
	if ss != nil {
		ss.mu.Lock()
		gen = ss.sessionGen
		ss.mu.Unlock()
	}
	badPeer, _, err := ss.commitDecodedBufferedBatchGen(batch, decode, gen, now)
	return badPeer, err
}

func (ss *SyncService) commitDecodedBufferedBatchGen(batch *syncdl.BufferedBatch, decode syncdl.BufferedBatchDecodeResult, batchGen uint64, now time.Time) (*p2p.Peer, bool, error) {
	if ss == nil || batch == nil {
		return nil, false, fmt.Errorf("sync: cannot commit nil decoded buffer batch")
	}
	prefix := len(batch.Blocks)
	if prefix > len(batch.Buffered) {
		return nil, false, fmt.Errorf("sync: decoded prefix %d exceeds buffered batch %d", prefix, len(batch.Buffered))
	}

	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.stopping.Load() || ss.pause.Paused() || ss.sessionGen != batchGen {
		batch.Blocks = nil
		batch.Buffered = nil
		return nil, true, nil
	}
	verifyOwned := func(buffered syncdl.BufferedBlock) error {
		owned, ok := ss.blockBuffer[buffered.Num]
		if !ok {
			return fmt.Errorf("sync: buffered block #%d disappeared before decode commit", buffered.Num)
		}
		if !sameBufferedBlock(owned, buffered) {
			return fmt.Errorf("sync: buffered block #%d changed before decode commit", buffered.Num)
		}
		return nil
	}
	for i := 0; i < prefix; i++ {
		if err := verifyOwned(batch.Buffered[i]); err != nil {
			ss.markStagedDiskPreserved()
			return nil, false, err
		}
	}

	var badPeer *p2p.Peer
	if decode.Err != nil {
		if prefix >= len(batch.Buffered) || batch.Buffered[prefix].Num != decode.Dropped.Num || batch.Buffered[prefix].Hash != decode.Dropped.Hash {
			ss.markStagedDiskPreserved()
			return nil, false, fmt.Errorf("sync: decoded failure is not the buffered prefix boundary: %w", decode.Err)
		}
		if err := verifyOwned(decode.Dropped); err != nil {
			ss.markStagedDiskPreserved()
			return nil, false, err
		}
		if ss.chain == nil || ss.chain.DB() == nil {
			ss.markStagedDiskPreserved()
			return decode.Dropped.Peer, false, fmt.Errorf("sync: cannot delete malformed staged body #%d without database", decode.Dropped.Num)
		}
		ss.stageDiskMu.Lock()
		delErr := ss.deleteOneStagedBlockCheckedLocked(ss.chain.DB(), decode.Dropped.Num, decode.Dropped.Hash, batchGen)
		var refresh syncdl.StagedBodyReadyProgressRefresh
		if delErr == nil {
			refresh = ss.writeSyncBodiesReadyProgress()
		}
		ss.stageDiskMu.Unlock()
		if delErr != nil {
			// Latch preservation immediately under ss.mu (already validated
			// ss.sessionGen == batchGen) so concurrent Stop() during prewarm.Wait()
			// cannot drop unresolved staged rows.
			ss.markStagedDiskPreserved()
			return decode.Dropped.Peer, false, fmt.Errorf("sync: delete malformed staged body #%d: %w", decode.Dropped.Num, delErr)
		}
		if refresh.Failed() {
			refreshErr := refresh.Frontier.Error
			if refreshErr == nil {
				refreshErr = refresh.WriteError
			}
			if refreshErr == nil {
				refreshErr = refresh.DeleteError
			}
			ss.markStagedDiskPreserved()
			return decode.Dropped.Peer, false, fmt.Errorf("sync: refresh bodies-ready after malformed staged body #%d: %w", decode.Dropped.Num, refreshErr)
		}
		badPeer = decode.Dropped.Peer
		if badPeer != nil {
			ss.peerScheduler().RecordInvalidBlock(badPeer.ID(), now)
		}
	}

	release := func(buffered syncdl.BufferedBlock, recordWait bool) {
		wait := ss.bufferWait.End(buffered.Num, now)
		delete(ss.blockBuffer, buffered.Num)
		ss.blockPath.Release(buffered.Num)
		delete(ss.bufferedHash, buffered.Hash)
		ss.bufferedBytes -= int64(len(buffered.Raw))
		if recordWait {
			batch.BufferWaits = append(batch.BufferWaits, wait)
		}
	}
	for i := 0; i < prefix; i++ {
		if ss.importingHash == nil {
			ss.importingHash = make(map[tcommon.Hash]uint64)
		}
		ss.importingHash[batch.Buffered[i].Hash] = batch.Buffered[i].Num
		release(batch.Buffered[i], true)
	}
	importOwnedBlocksGauge.Update(int64(len(ss.importingHash)))
	if prefix > 0 {
		if popped := batch.Buffered[prefix-1].Num; popped > ss.syncedTipNum {
			ss.syncedTipNum = popped
		}
	}
	if decode.Err != nil {
		release(decode.Dropped, false)
		bid := types.BlockID{Hash: decode.Dropped.Hash, Num: decode.Dropped.Num}
		queued := false
		for _, retry := range ss.retryList {
			if retry.Hash == bid.Hash {
				queued = true
				break
			}
		}
		if !queued {
			ss.retryList = append(ss.retryList, bid)
		}
	}
	if ss.bufferedBytes < 0 {
		ss.bufferedBytes = 0
	}
	batch.Buffered = batch.Buffered[:prefix]
	return badPeer, false, nil
}

// releaseImportingBlocks runs after the insertion session has settled. A peer
// reset/restart can restore staged rows while the previous off-lock batch is
// executing. Remove only restored entries that exactly match an imported
// canonical block; preserve failed imports and competing hashes for recovery.
// When an active replacement session owns the matching durable row (or a
// superseded drain committed beyond the replacement's initial restoration
// window), enqueue committed canonical rows into ss.pendingAsyncDeletes and
// flag handoff reconciliation (memory-only, never deleting durable rows here)
// and request another drain pass so the replacement session reconciles disk
// ownership, sync diagnostic stages, and StageSyncBodiesReady under its own epoch.
// This visits at most the current drain's hashes, never the runahead buffer.
func (ss *SyncService) releaseImportingBlocks() {
	ss.releaseImportingBlocksForDrain(0, 0, false)
}

func (ss *SyncService) releaseImportingBlocksForDrain(drainGen uint64, drainEpoch uint64, hasDrainEpoch bool) {
	if hook := ss.testBeforeReleaseImporting.Load(); hook != nil && *hook != nil {
		(*hook)()
	}
	ss.mu.Lock()
	if len(ss.importingHash) == 0 {
		ss.mu.Unlock()
		return
	}
	ownerGen := ss.sessionGen
	ss.stageDiskMu.Lock()
	superseded := (drainGen != 0 && ownerGen != drainGen) || (hasDrainEpoch && ss.pendingAsyncDeleteEpoch != drainEpoch)
	ss.stageDiskMu.Unlock()

	if !superseded {
		// Ordinary non-superseded drain: inspect ONLY hashes overlapping
		// ss.blockBuffer[num] so normal drains incur zero extra canonical lookups.
		var committedOverlaps []rawdb.SyncStagedBlockDelete
		var headNum uint64
		hasHead := false
		for hash, number := range ss.importingHash {
			buffered, ok := ss.blockBuffer[number]
			if !ok || buffered.Hash != hash || ss.chain == nil {
				continue
			}
			if !hasHead {
				head := ss.chain.CurrentBlock()
				if head == nil {
					break
				}
				headNum = head.Number()
				hasHead = true
			}
			if number > headNum {
				continue
			}
			canonical, ok := ss.chain.BlockIDByNumber(number)
			if !ok || canonical.Hash != hash {
				continue
			}
			delete(ss.blockBuffer, number)
			delete(ss.bufferedHash, hash)
			if ss.blockPath[number] == hash {
				ss.blockPath.Release(number)
			}
			ss.bufferedBytes -= int64(len(buffered.Raw))
			ss.bufferWait.End(number, time.Now())
			importRestoredDuplicatesCounter.Inc(1)
			committedOverlaps = append(committedOverlaps, rawdb.SyncStagedBlockDelete{Number: number, Hash: hash})
		}
		ss.importingHash = nil
		importOwnedBlocksGauge.Update(0)
		reconcileNeeded := false
		overflow := false
		var overflowSample uint64
		var overflowCount int
		if len(committedOverlaps) > 0 && ss.syncing.Load() && !ss.stopping.Load() && !ss.pause.Paused() {
			ss.stageDiskMu.Lock()
			for _, del := range committedOverlaps {
				owner, hasOwner := ss.stagedDiskOwner[del.Number]
				if hasOwner && owner.hash == del.Hash && owner.sessionGen == ownerGen {
					if !owner.preserved || ss.isDeferredRecoveryPreserveLocked(ownerGen) {
						admitted, capHit := ss.tryEnqueuePendingAsyncDeleteLocked(del)
						if admitted {
							reconcileNeeded = true
						} else if capHit {
							overflow = true
							overflowCount = ss.pendingAsyncBudgetUsedLocked()
							if overflowSample == 0 || del.Number < overflowSample {
								overflowSample = del.Number
							}
						}
					}
				}
			}
			ss.stageDiskMu.Unlock()
		}
		if overflow && !ss.stopping.Load() && !ss.pause.Paused() {
			ss.pauseSyncPreservingStagedLocked(nil, overflowSample, fmt.Errorf("sync: pending async staged-block delete backlog reached cap (%d >= %d)", overflowCount, maxPendingAsyncStagedDeletes))
			reconcileNeeded = false
		}
		ss.mu.Unlock()
		if reconcileNeeded {
			ss.requestDrainAgain()
		}
		return
	}

	// Superseded drain: copy a snapshot slice while KEEPING ss.importingHash
	// populated across off-lock canonical classification so concurrent terminal
	// CHAIN_INVENTORY pruning (includeImporting=false) cannot delete buffered
	// in-flight rows before unresolved handoff protection is installed.
	snapshot := make([]rawdb.SyncStagedBlockDelete, 0, len(ss.importingHash))
	for hash, number := range ss.importingHash {
		snapshot = append(snapshot, rawdb.SyncStagedBlockDelete{Number: number, Hash: hash})
	}
	ss.mu.Unlock()

	if hook := ss.testDuringSupersededReleaseOffLock.Load(); hook != nil && *hook != nil {
		(*hook)()
	}

	var committed []rawdb.SyncStagedBlockDelete
	var unresolved []rawdb.SyncStagedBlockDelete
	var relHeadSeq uint64
	relStable := false
	if ss.chain != nil {
		relHeadSeq = ss.chain.HeadStateSeq()
		if relHeadSeq&1 != 0 {
			// Odd HeadStateSeq() transition in progress: preserve every snapshot
			// item as unresolved so temporary fork state never discards evidence.
			unresolved = append(unresolved, snapshot...)
		} else if head := ss.chain.CurrentBlock(); head != nil {
			headNum := head.Number()
			relStable = ss.chain.HeadStateSeq() == relHeadSeq
			if relStable {
				for _, item := range snapshot {
					if item.Number > headNum {
						if ss.chain.HeadStateSeq() != relHeadSeq {
							relStable = false
							break
						}
						continue
					}
					canonical, ok := ss.chain.BlockIDByNumber(item.Number)
					if ss.chain.HeadStateSeq() != relHeadSeq {
						relStable = false
						break
					}
					if !ok {
						// Transient canonical lookup failure at or below head: retain as an
						// unresolved handoff candidate so flushPendingAsyncStagedDeletesForEpoch
						// revalidates canonical hash + disk metadata before any deletion.
						unresolved = append(unresolved, item)
						continue
					}
					if canonical.Hash != item.Hash {
						// Proven non-canonical mismatch on stable generation: safely ignore.
						continue
					}
					committed = append(committed, item)
				}
			}
			if !relStable || ss.chain.HeadStateSeq() != relHeadSeq {
				relStable = false
				committed = nil
				unresolved = append(unresolved[:0], snapshot...)
			}
		}
	}

	ss.mu.Lock()
	if relStable && ss.chain != nil && ss.chain.HeadStateSeq() != relHeadSeq {
		// Canonical head drifted after off-lock classification: treat all
		// snapshot items as unresolved instead of evicting blockBuffer or
		// promoting committed targets under stale proof.
		relStable = false
		committed = nil
		unresolved = append(unresolved[:0], snapshot...)
	}
	reconcileNeeded := false
	overflow := false
	var overflowSample uint64
	var overflowCount int
	if !ss.stopping.Load() && !ss.pause.Paused() {
		active := ss.syncing.Load()
		curOwnerGen := ss.sessionGen
		if hook := ss.testBeforeReleaseStageDiskLock.Load(); hook != nil && *hook != nil {
			(*hook)()
		}
		ss.stageDiskMu.Lock()
		if relStable && ss.chain != nil && ss.chain.HeadStateSeq() != relHeadSeq {
			relStable = false
			committed = nil
			unresolved = append(unresolved[:0], snapshot...)
		}
		if active && (len(committed) > 0 || len(unresolved) > 0) {
			deferredPreserve := ss.isDeferredRecoveryPreserveLocked(curOwnerGen)
			allowUnowned := !ss.preserveStagedOnStop.Load() || deferredPreserve
			enqueueCandidates := func(cands []rawdb.SyncStagedBlockDelete, adoptStaleOwner bool, trackUnresolved bool) {
				for _, del := range cands {
					owner, hasOwner := ss.stagedDiskOwner[del.Number]
					eligible := false
					adopt := false
					if hasOwner {
						if owner.hash != del.Hash {
							continue
						}
						if owner.preserved && !deferredPreserve {
							continue
						}
						if owner.sessionGen == curOwnerGen {
							eligible = true
						} else if owner.sessionGen < curOwnerGen && allowUnowned {
							// Beyond-window candidate still carrying a superseded
							// session's owner entry: adopt committed rows into
							// curOwnerGen (leaving unresolved owners untouched until
							// canonical revalidation) while respecting hard preservation.
							eligible = true
							adopt = adoptStaleOwner
						}
					} else if allowUnowned {
						// Beyond-window candidate with no stagedDiskOwner entry:
						// hand it off for hash-verified deletion under H's epoch
						// while respecting hard preservation.
						eligible = true
					}
					if !eligible {
						continue
					}
					admitted, capHit := ss.tryEnqueuePendingAsyncDeleteLocked(del)
					if admitted {
						if adopt {
							owner.sessionGen = curOwnerGen
							ss.stagedDiskOwner[del.Number] = owner
						}
						// Both committed and unresolved superseded-import admissions
						// carry superseded noncanonical-retirement protection until
						// the pending delete itself settles.
						ss.markSupersededPendingDeleteLocked(del)
						if trackUnresolved {
							// Superseded import provenance: true (upgrades any existing false entry).
							ss.markUnresolvedHandoffDeleteLocked(del, true)
						}
						reconcileNeeded = true
					} else if capHit {
						overflow = true
						overflowCount = ss.pendingAsyncBudgetUsedLocked()
						if overflowSample == 0 || del.Number < overflowSample {
							overflowSample = del.Number
						}
					}
				}
			}
			enqueueCandidates(committed, true, false)
			enqueueCandidates(unresolved, false, true)
		}
		// Retain EVERY proven canonical diagnostic target AND unresolved superseded-import
		// diagnostic identity even across an inactive failover interval (active==false)
		// or staged-body resets so replacement startup H2 revalidates and reconciles them,
		// and so lower proven targets survive if a higher target later retires inconclusively.
		for _, item := range committed {
			ss.recordHandoffTargetLocked(item.Number, item.Hash)
		}
		for _, item := range unresolved {
			ss.recordHandoffUnresolvedDiagLocked(item.Number, item.Hash)
		}
		if active && !overflow && (len(committed) > 0 || len(unresolved) > 0) {
			if ss.handoffCommittedNum > 0 || len(ss.handoffProvenTargets) > 0 || len(ss.handoffUnresolvedDiag) > 0 || reconcileNeeded {
				ss.handoffReconcileNeeded = true
				reconcileNeeded = true
			}
		}
		ss.stageDiskMu.Unlock()
	} else if relStable && ss.chain != nil && ss.chain.HeadStateSeq() != relHeadSeq {
		relStable = false
		committed = nil
		unresolved = append(unresolved[:0], snapshot...)
	}
	// Evict matching replacement-session blockBuffer entries ONLY AFTER the final
	// ss.mu -> stageDiskMu HeadStateSeq() verification confirmed relStable so a
	// generation transition between ss.mu and stageDiskMu never discards live memory!
	for _, del := range committed {
		if buffered, ok := ss.blockBuffer[del.Number]; ok && buffered.Hash == del.Hash {
			delete(ss.blockBuffer, del.Number)
			delete(ss.bufferedHash, del.Hash)
			if ss.blockPath[del.Number] == del.Hash {
				ss.blockPath.Release(del.Number)
			}
			ss.bufferedBytes -= int64(len(buffered.Raw))
			ss.bufferWait.End(del.Number, time.Now())
			importRestoredDuplicatesCounter.Inc(1)
		}
	}
	// Clear ss.importingHash ONLY AFTER unresolvedHandoffDeletes protection is installed.
	ss.importingHash = nil
	importOwnedBlocksGauge.Update(0)
	if overflow && !ss.stopping.Load() && !ss.pause.Paused() {
		ss.pauseSyncPreservingStagedLocked(nil, overflowSample, fmt.Errorf("sync: pending async staged-block delete backlog reached cap (%d >= %d)", overflowCount, maxPendingAsyncStagedDeletes))
		reconcileNeeded = false
	}
	ss.mu.Unlock()
	if reconcileNeeded {
		ss.requestDrainAgain()
	}
}

const maxHandoffInconclusiveRetries = 3

// reconcileHandoffForEpoch reconciles sync diagnostic stage progress and flushes
// committed staged-block deletes handed off from a superseded drain pass under
// the current session's epoch before selecting the next import batch.
// Returns (paused, retryPending): retryPending is true when a transient
// canonical/diagnostic storage failure or inconclusive canonical stage evidence
// left the target retained for a later pass.
func (ss *SyncService) reconcileHandoffForEpoch(expectedEpoch uint64, checkEpoch bool) (bool, bool) {
	if ss == nil || ss.chain == nil {
		return false, false
	}
	db := ss.chain.DB()
	bufDB := ss.chain.BufferedDB()
	if db == nil {
		return false, false
	}
	if bufDB == nil {
		bufDB = db
	}
	// Resolve any pre-existing overlap repair obligation FIRST so saved higher
	// pre-overlap rows are restored before target reconciliation reads DB rows.
	diagRetryPending := false
	repairRetryPending := false
	ss.repairOverlappedHandoffSyncRows(db, bufDB, expectedEpoch, checkEpoch, &repairRetryPending)

	ss.stageDiskMu.Lock()
	if checkEpoch && ss.pendingAsyncDeleteEpoch != expectedEpoch {
		ss.stageDiskMu.Unlock()
		return false, false
	}
	if ss.handoffCommittedNum == 0 && len(ss.handoffProvenTargets) > 0 {
		if nextNum, nextHash, ok := ss.popHighestHandoffProvenTargetLocked(); ok {
			ss.handoffCommittedNum = nextNum
			ss.handoffCommittedHash = nextHash
			ss.handoffInconclusiveRetries = 0
			ss.handoffBlockRetries = 0
		}
	}
	targetNum := ss.handoffCommittedNum
	targetHash := ss.handoffCommittedHash
	repairStillPending := ss.handoffRepairSyncRowsNeeded
	unresolvedDiagSnap := ss.snapshotHandoffUnresolvedDiagLocked()
	ss.stageDiskMu.Unlock()

	unresolvedDiagStillPending := false
	if len(unresolvedDiagSnap) > 0 {
		diagHeadSeq := ss.chain.HeadStateSeq()
		if diagHeadSeq&1 != 0 {
			unresolvedDiagStillPending = true
		} else {
			curHeadNum := uint64(0)
			if head := ss.chain.CurrentBlock(); head != nil {
				curHeadNum = head.Number()
			}
			var removeDiag []rawdb.SyncStagedBlockDelete
			var promotedDiags []rawdb.SyncStagedBlockDelete
			diagStable := true
			for _, item := range unresolvedDiagSnap {
				if item.Number > curHeadNum {
					if ss.chain.HeadStateSeq() != diagHeadSeq {
						diagStable = false
						break
					}
					removeDiag = append(removeDiag, item)
					continue
				}
				canonical, ok := ss.chain.BlockIDByNumber(item.Number)
				if !ok {
					if ss.chain.HeadStateSeq() != diagHeadSeq {
						diagStable = false
						break
					}
					unresolvedDiagStillPending = true
					continue
				}
				if ss.chain.HeadStateSeq() != diagHeadSeq {
					diagStable = false
					break
				}
				removeDiag = append(removeDiag, item)
				if canonical.Hash == item.Hash {
					promotedDiags = append(promotedDiags, item)
				}
			}
			if !diagStable || ss.chain.HeadStateSeq() != diagHeadSeq {
				unresolvedDiagStillPending = true
			} else {
				ss.stageDiskMu.Lock()
				if checkEpoch && ss.pendingAsyncDeleteEpoch != expectedEpoch {
					ss.stageDiskMu.Unlock()
					return false, false
				}
				if ss.chain.HeadStateSeq() != diagHeadSeq {
					unresolvedDiagStillPending = true
					ss.stageDiskMu.Unlock()
				} else {
					for _, item := range removeDiag {
						ss.takeHandoffUnresolvedDiagLocked(item.Number, item.Hash)
					}
					for _, item := range promotedDiags {
						ss.recordHandoffTargetLocked(item.Number, item.Hash)
					}
					targetNum = ss.handoffCommittedNum
					targetHash = ss.handoffCommittedHash
					ss.stageDiskMu.Unlock()
				}
			}
		}
	}

	promotedFallback := false
	clearTarget := func(clearFlag bool) {
		ss.stageDiskMu.Lock()
		if (!checkEpoch || ss.pendingAsyncDeleteEpoch == expectedEpoch) &&
			ss.handoffCommittedNum == targetNum && ss.handoffCommittedHash == targetHash {
			if ss.retireHandoffTargetLocked(clearFlag, false, targetNum, targetHash) {
				promotedFallback = true
			}
		}
		ss.stageDiskMu.Unlock()
	}

	recordInconclusive := func() {
		ss.stageDiskMu.Lock()
		if (!checkEpoch || ss.pendingAsyncDeleteEpoch == expectedEpoch) &&
			ss.handoffCommittedNum == targetNum && ss.handoffCommittedHash == targetHash {
			ss.handoffInconclusiveRetries++
			if ss.handoffInconclusiveRetries < maxHandoffInconclusiveRetries {
				diagRetryPending = true
			} else {
				// Only retire the exact abandoned target's superseded attribution,
				// and promote any retained lower fallback target if present.
				if ss.retireHandoffTargetLocked(true, true, targetNum, targetHash) {
					promotedFallback = true
				}
			}
		}
		ss.stageDiskMu.Unlock()
	}

	if targetNum > 0 && targetHash != (tcommon.Hash{}) && !repairStillPending {
		// Pin one stable canonical head-state generation across target proof,
		// canonical stage evidence, sync-row validation, and publication so
		// concurrent fork switches can never mix hashes from competing branches.
		headSeq := ss.chain.HeadStateSeq()
		if headSeq&1 != 0 {
			diagRetryPending = true
		} else {
			curHeadNum := uint64(0)
			if head := ss.chain.CurrentBlock(); head != nil {
				curHeadNum = head.Number()
			}
			if ss.chain.HeadStateSeq() != headSeq {
				diagRetryPending = true
			} else if targetNum > curHeadNum {
				// Above-head target on a stable generation: BlockIDByNumber would
				// deterministically return false; route through bounded inconclusive
				// handling instead of stalling imports forever.
				recordInconclusive()
			} else {
				canonical, ok := ss.chain.BlockIDByNumber(targetNum)
				if ss.chain.HeadStateSeq() != headSeq {
					diagRetryPending = true
				} else if !ok {
					// Transient historical canonical lookup failure: retain target
					// for bounded-blocking retry.
					diagRetryPending = true
				} else if canonical.Hash != targetHash {
					// Definitively non-canonical target on a stable generation: retire immediately.
					clearTarget(true)
				} else {
					stagePairs := [4]struct {
						canonical rawdb.StageID
						sync      rawdb.StageID
					}{
						{rawdb.StageBodies, rawdb.StageSyncImport},
						{rawdb.StageExecution, rawdb.StageSyncExecution},
						{rawdb.StageCommitment, rawdb.StageSyncCommitment},
						{rawdb.StageFinish, rawdb.StageSyncFinish},
					}
					var canonEvidence [4]rawdb.StageProgress
					canonicalProven := true
					transientCanonicalErr := false
					for i, pair := range stagePairs {
						row, rowOK, err := rawdb.ReadStageProgressRow(bufDB, pair.canonical)
						if err != nil {
							canonicalProven = false
							transientCanonicalErr = true
							break
						}
						if ss.chain.HeadStateSeq() != headSeq {
							canonicalProven = false
							transientCanonicalErr = true
							break
						}
						if !rowOK || !row.HasBlockHash || row.BlockNum < targetNum {
							canonicalProven = false
							break
						}
						if row.BlockNum == targetNum {
							if row.BlockHash != targetHash {
								canonicalProven = false
								break
							}
							canonEvidence[i] = row
							continue
						}
						// row.BlockNum > targetNum: distinguish above-head stages
						// (which deterministically fail BlockIDByNumber) from
						// transient historical lookup failures.
						if row.BlockNum > curHeadNum {
							if ss.chain.HeadStateSeq() != headSeq {
								canonicalProven = false
								transientCanonicalErr = true
								break
							}
							canonicalProven = false
							break
						}
						canonAhead, okAhead := ss.chain.BlockIDByNumber(row.BlockNum)
						if ss.chain.HeadStateSeq() != headSeq {
							canonicalProven = false
							transientCanonicalErr = true
							break
						}
						if !okAhead {
							canonicalProven = false
							transientCanonicalErr = true
							break
						}
						if canonAhead.Hash != row.BlockHash {
							canonicalProven = false
							break
						}
						canonEvidence[i] = row
					}
					if transientCanonicalErr || ss.chain.HeadStateSeq() != headSeq {
						diagRetryPending = true
					} else if !canonicalProven {
						// Target's canonical hash matched on a stable generation, yet
						// canonical stage evidence is incomplete or above head: retain
						// & yield up to maxHandoffInconclusiveRetries before retiring.
						recordInconclusive()
					} else {
						// Snapshot existing sync rows and perform ALL canonical
						// BlockIDByNumber validations OFF stageDiskMu so service-level
						// leaf lock stageDiskMu never indirectly acquires Block.hashMu.
						var observed [4]observedSyncStageRow
						readOK := true
						for i, pair := range stagePairs {
							existing, rowOK, err := rawdb.ReadStageProgressRow(db, pair.sync)
							if err != nil {
								readOK = false
								break
							}
							observed[i] = observedSyncStageRow{row: existing, exist: rowOK}
						}
						if !readOK || ss.chain.HeadStateSeq() != headSeq {
							diagRetryPending = true
						} else {
							var desired [4]rawdb.StageProgress
							aheadUnverified := false
							midHook := ss.testMidHandoffRowValidate.Load()
							for i, pair := range stagePairs {
								targetRow := rawdb.StageProgress{
									Stage:        pair.sync,
									BlockNum:     targetNum,
									BlockHash:    targetHash,
									HasBlockHash: true,
								}
								obs := observed[i]
								if !obs.exist || obs.row.BlockNum < targetNum ||
									(obs.row.BlockNum == targetNum && (!obs.row.HasBlockHash || obs.row.BlockHash != targetHash)) {
									desired[i] = targetRow
								} else if obs.row.BlockNum == targetNum {
									desired[i] = obs.row
								} else if !obs.row.HasBlockHash || obs.row.BlockNum > curHeadNum {
									// Unbound or above-head sync row on this stable generation:
									// repair to proven targetRow (never silently acknowledge).
									desired[i] = targetRow
								} else {
									canonRow, okRow := ss.chain.BlockIDByNumber(obs.row.BlockNum)
									if ss.chain.HeadStateSeq() != headSeq {
										aheadUnverified = true
										break
									}
									if !okRow {
										aheadUnverified = true
										break
									}
									if canonRow.Hash != obs.row.BlockHash {
										desired[i] = targetRow
									} else {
										desired[i] = obs.row
									}
								}
								if midHook != nil && *midHook != nil {
									(*midHook)(pair.sync)
								}
							}
							if aheadUnverified || ss.chain.HeadStateSeq() != headSeq {
								diagRetryPending = true
							} else {
								// Enforce ordered 4-stage pipeline invariant using shared
								// highest-supportable prerequisite ceiling + reverse promotion.
								syncStages := [4]rawdb.StageID{
									stagePairs[0].sync,
									stagePairs[1].sync,
									stagePairs[2].sync,
									stagePairs[3].sync,
								}
								desired, _ = resolveOrderedSyncPipeline(
									syncStages,
									desired,
									[4]bool{true, true, true, true},
									canonEvidence,
									[4]bool{true, true, true, true},
								)
								// Explicitly reject any equal-height hash disagreement
								// or height inversion before publication.
								pipelineConsistent := ss.chain.HeadStateSeq() == headSeq
								if pipelineConsistent {
									for i := 0; i < len(desired)-1; i++ {
										if desired[i].BlockNum < desired[i+1].BlockNum ||
											(desired[i].BlockNum == desired[i+1].BlockNum && desired[i].BlockHash != desired[i+1].BlockHash) {
											pipelineConsistent = false
											break
										}
									}
								}
								if !pipelineConsistent {
									diagRetryPending = true
								} else {
									var rowsToWrite []rawdb.StageProgress
									for i := range stagePairs {
										obs := observed[i]
										want := desired[i]
										if !obs.exist || obs.row.BlockNum != want.BlockNum ||
											obs.row.HasBlockHash != want.HasBlockHash || obs.row.BlockHash != want.BlockHash {
											rowsToWrite = append(rowsToWrite, want)
										}
									}
									// Reacquire service-level leaf stageDiskMu ONLY to
									// revalidate epoch, target, stable HeadStateSeq()
									// (lock-free atomic), and unchanged DB rows before
									// publishing the ordered pipeline rows.
									ss.stageDiskMu.Lock()
									if (!checkEpoch || ss.pendingAsyncDeleteEpoch == expectedEpoch) &&
										ss.handoffCommittedNum == targetNum && ss.handoffCommittedHash == targetHash {
										if ss.chain.HeadStateSeq() != headSeq {
											diagRetryPending = true
										} else {
											rowsUnchanged := true
											for i, pair := range stagePairs {
												cur, curOK, err := rawdb.ReadStageProgressRow(db, pair.sync)
												if err != nil {
													rowsUnchanged = false
													break
												}
												obs := observed[i]
												if curOK != obs.exist || (curOK && (cur.BlockNum != obs.row.BlockNum ||
													cur.HasBlockHash != obs.row.HasBlockHash || cur.BlockHash != obs.row.BlockHash)) {
													rowsUnchanged = false
													break
												}
											}
											if !rowsUnchanged {
												diagRetryPending = true
											} else if len(rowsToWrite) == 0 {
												if ss.chain.HeadStateSeq() != headSeq {
													diagRetryPending = true
												} else {
													ss.completeReconciledHandoffTargetLocked(targetNum)
												}
											} else if err := rawdb.WriteStageProgressRows(db, rowsToWrite); err != nil {
												syncLog.Warn("Reconcile handoff sync stage progress failed", "block", targetNum, "hash", targetHash, "err", err)
												diagRetryPending = true
											} else if ss.chain.HeadStateSeq() != headSeq {
												// A canonical head transition overlapped WriteStageProgressRows:
												// latch an explicit sync-row repair obligation and retain the
												// pre-overlap row snapshot so that even if the obsolete target
												// retires on the next stable generation, stale published rows
												// are repaired back to the highest valid canonical pipeline.
												if !ss.handoffRepairSyncRowsNeeded {
													ss.handoffPreOverlapRows = observed
													ss.handoffPreOverlapValid = true
												}
												ss.handoffRepairSyncRowsNeeded = true
												ss.handoffReconcileNeeded = true
												diagRetryPending = true
											} else {
												ss.completeReconciledHandoffTargetLocked(targetNum)
											}
										}
									}
									ss.stageDiskMu.Unlock()
								}
							}
						}
					}
				}
			}
		}
	}

	if !repairStillPending {
		ss.repairOverlappedHandoffSyncRows(db, bufDB, expectedEpoch, checkEpoch, &repairRetryPending)
	}

	paused, staleEpoch := ss.flushPendingAsyncStagedDeletesForEpoch(nil, true, expectedEpoch, checkEpoch)
	blockDrain := false
	promotedNextTarget := promotedFallback
	if !staleEpoch {
		ss.stageDiskMu.Lock()
		if !checkEpoch || ss.pendingAsyncDeleteEpoch == expectedEpoch {
			if ss.handoffCommittedNum == 0 && len(ss.handoffProvenTargets) > 0 {
				if nextNum, nextHash, ok := ss.popHighestHandoffProvenTargetLocked(); ok {
					ss.handoffCommittedNum = nextNum
					ss.handoffCommittedHash = nextHash
					ss.handoffInconclusiveRetries = 0
					ss.handoffBlockRetries = 0
				}
			}
			if ss.handoffCommittedNum == 0 && len(ss.handoffProvenTargets) == 0 && len(ss.handoffUnresolvedDiag) == 0 && !ss.handoffRepairSyncRowsNeeded {
				ss.handoffReconcileNeeded = false
			}
			// Detect target replacement (from fallback promotion OR flush promotion)
			// BEFORE retry accounting and independent of diagRetryPending so an
			// unrelated failing unresolved diagnostic never consumes the newly
			// promoted target's retry budget or hides a newly promoted identity.
			if !promotedNextTarget && ss.handoffCommittedNum > 0 && ss.handoffCommittedHash != (tcommon.Hash{}) &&
				(ss.handoffCommittedNum != targetNum || ss.handoffCommittedHash != targetHash) {
				promotedNextTarget = true
			}
			// Primary target retry accounting (saturated at
			// maxHandoffInconclusiveRetries). When a primary exhausts its
			// blocking allowance with lower proven targets still available (and
			// no pending overlap repair blocking reconciliation), retain the
			// unresolved primary separately in handoffDeferredTargets for the
			// next session and immediately promote the next lower proven target
			// with fresh counters instead of stranding it.
			if promotedNextTarget {
				ss.handoffBlockRetries = 0
			} else if diagRetryPending {
				if ss.handoffBlockRetries < maxHandoffInconclusiveRetries {
					ss.handoffBlockRetries++
				}
				if ss.handoffBlockRetries < maxHandoffInconclusiveRetries {
					blockDrain = true
				} else if !ss.handoffRepairSyncRowsNeeded &&
					ss.handoffCommittedNum > 0 && ss.handoffCommittedHash != (tcommon.Hash{}) &&
					len(ss.handoffProvenTargets) > 0 {
					if ss.deferExhaustedHandoffTargetLocked(ss.handoffCommittedNum, ss.handoffCommittedHash) {
						promotedNextTarget = true
					}
				}
			} else if !ss.handoffReconcileNeeded ||
				(ss.handoffCommittedNum == 0 && len(ss.handoffProvenTargets) == 0) {
				ss.handoffBlockRetries = 0
			}
			// Independent overlap-repair retry accounting (saturated at
			// maxHandoffInconclusiveRetries) so same-pass overlap repair
			// completion never replenishes an unchanged primary's retry count
			// and persistent repair failures remain bounded without livelock.
			if repairRetryPending && ss.handoffRepairSyncRowsNeeded {
				if ss.handoffRepairBlockRetries < maxHandoffInconclusiveRetries {
					ss.handoffRepairBlockRetries++
				}
				if ss.handoffRepairBlockRetries < maxHandoffInconclusiveRetries {
					blockDrain = true
				}
			} else if !ss.handoffRepairSyncRowsNeeded {
				ss.handoffRepairBlockRetries = 0
			}
			// Independent unresolved-diagnostic retry accounting (saturated at
			// maxHandoffInconclusiveRetries) so simultaneous persistent primary
			// and unresolved-diagnostic failures both advance on every attempted
			// pass and never leave an unused counter spinning the drain loop.
			if unresolvedDiagStillPending && len(ss.handoffUnresolvedDiag) > 0 {
				if ss.handoffUnresolvedDiagBlockRetries < maxHandoffInconclusiveRetries {
					ss.handoffUnresolvedDiagBlockRetries++
				}
				if ss.handoffUnresolvedDiagBlockRetries < maxHandoffInconclusiveRetries {
					blockDrain = true
				}
			} else if len(ss.handoffUnresolvedDiag) == 0 {
				ss.handoffUnresolvedDiagBlockRetries = 0
			}
		}
		ss.stageDiskMu.Unlock()
	}
	if !paused && !staleEpoch {
		if promotedNextTarget && ss.syncing.Load() && !ss.stopping.Load() && !ss.pause.Paused() {
			// Yield the current pass before empty-drain ShouldFinish() can
			// deactivate syncing=false, and schedule an immediate next pass
			// (0ms delay via drainAgain) to reconcile the promoted target.
			ss.wakeDrainLoop()
			blockDrain = true
		} else if blockDrain {
			ss.scheduleDelayedDrainRetry()
		}
	}
	if hook := ss.testAfterHandoffReconcile.Load(); hook != nil && *hook != nil {
		(*hook)()
	}
	return paused, blockDrain
}

// repairOverlappedHandoffSyncRows resolves a latched handoffRepairSyncRowsNeeded
// obligation after an earlier WriteStageProgressRows overlapped a canonical head
// transition. Validates BOTH current DB rows AND saved pre-overlap rows plus
// canonical stage evidence off stageDiskMu under one pinned even HeadStateSeq(),
// selects the highest valid canonical row per stage, applies canonical
// prerequisite promotion/capping, and commits all replacements and deletions
// in ONE atomic db.NewBatch() under leaf stageDiskMu with post-read, pre-write,
// and post-write HeadStateSeq() verification.
func (ss *SyncService) repairOverlappedHandoffSyncRows(db ethdb.KeyValueStore, bufDB ethdb.KeyValueReader, expectedEpoch uint64, checkEpoch bool, diagRetryPending *bool) {
	if ss == nil || ss.chain == nil || db == nil {
		return
	}
	if bufDB == nil {
		bufDB = db
	}
	ss.stageDiskMu.Lock()
	if (checkEpoch && ss.pendingAsyncDeleteEpoch != expectedEpoch) || !ss.handoffRepairSyncRowsNeeded {
		ss.stageDiskMu.Unlock()
		return
	}
	preOverlap := ss.handoffPreOverlapRows
	preValid := ss.handoffPreOverlapValid
	ss.stageDiskMu.Unlock()

	repairSeq := ss.chain.HeadStateSeq()
	if repairSeq&1 != 0 {
		*diagRetryPending = true
		return
	}
	curHeadNum := uint64(0)
	if head := ss.chain.CurrentBlock(); head != nil {
		curHeadNum = head.Number()
	}
	if ss.chain.HeadStateSeq() != repairSeq {
		*diagRetryPending = true
		return
	}
	stagePairs := [4]struct {
		canonical rawdb.StageID
		sync      rawdb.StageID
	}{
		{rawdb.StageBodies, rawdb.StageSyncImport},
		{rawdb.StageExecution, rawdb.StageSyncExecution},
		{rawdb.StageCommitment, rawdb.StageSyncCommitment},
		{rawdb.StageFinish, rawdb.StageSyncFinish},
	}
	validateRow := func(obs observedSyncStageRow) (valid bool, transient bool) {
		if !obs.exist || !obs.row.HasBlockHash || obs.row.BlockNum > curHeadNum {
			return false, false
		}
		canon, ok := ss.chain.BlockIDByNumber(obs.row.BlockNum)
		if ss.chain.HeadStateSeq() != repairSeq {
			return false, true
		}
		if !ok {
			return false, true
		}
		return canon.Hash == obs.row.BlockHash, false
	}

	var canonEvidence [4]rawdb.StageProgress
	var canonValid [4]bool
	for i, pair := range stagePairs {
		row, ok, err := rawdb.ReadStageProgressRow(bufDB, pair.canonical)
		if err != nil || ss.chain.HeadStateSeq() != repairSeq {
			*diagRetryPending = true
			return
		}
		if ok {
			valid, transient := validateRow(observedSyncStageRow{row: row, exist: true})
			if transient {
				*diagRetryPending = true
				return
			}
			if valid {
				canonEvidence[i] = row
				canonValid[i] = true
			}
		}
	}

	var curRows [4]observedSyncStageRow
	for i, pair := range stagePairs {
		row, ok, err := rawdb.ReadStageProgressRow(db, pair.sync)
		if err != nil {
			*diagRetryPending = true
			return
		}
		curRows[i] = observedSyncStageRow{row: row, exist: ok}
	}
	if ss.chain.HeadStateSeq() != repairSeq {
		*diagRetryPending = true
		return
	}

	// Select the highest valid canonical row between current DB and pre-overlap
	// snapshot for each stage so valid pre-overlap progress is never regressed.
	var want [4]rawdb.StageProgress
	var keep [4]bool
	for i := range stagePairs {
		okCur, transientCur := validateRow(curRows[i])
		if transientCur {
			*diagRetryPending = true
			return
		}
		var okPre bool
		if preValid && preOverlap[i].exist {
			var transientPre bool
			okPre, transientPre = validateRow(preOverlap[i])
			if transientPre {
				*diagRetryPending = true
				return
			}
		}
		switch {
		case okCur && okPre:
			if preOverlap[i].row.BlockNum > curRows[i].row.BlockNum {
				want[i] = preOverlap[i].row
			} else {
				want[i] = curRows[i].row
			}
			keep[i] = true
		case okCur:
			want[i] = curRows[i].row
			keep[i] = true
		case okPre:
			want[i] = preOverlap[i].row
			keep[i] = true
		default:
			keep[i] = false
		}
	}

	// Enforce ordered 4-stage pipeline invariant using shared highest-supportable
	// prerequisite ceiling + reverse promotion so unsupported higher intermediate
	// candidates clamp to the supported canonical prefix without discarding valid
	// lower downstream progress.
	syncStages := [4]rawdb.StageID{
		stagePairs[0].sync,
		stagePairs[1].sync,
		stagePairs[2].sync,
		stagePairs[3].sync,
	}
	want, keep = resolveOrderedSyncPipeline(syncStages, want, keep, canonEvidence, canonValid)

	// Verify contiguous ordered pipeline invariant before publication.
	if ss.chain.HeadStateSeq() != repairSeq {
		*diagRetryPending = true
		return
	}
	for i := 1; i < len(stagePairs); i++ {
		if !keep[i] {
			continue
		}
		if !keep[i-1] || want[i].BlockNum > want[i-1].BlockNum ||
			(want[i].BlockNum == want[i-1].BlockNum && want[i].BlockHash != want[i-1].BlockHash) {
			*diagRetryPending = true
			return
		}
	}

	var rowsToWrite []rawdb.StageProgress
	var stagesToDelete []rawdb.StageID
	for i, pair := range stagePairs {
		if keep[i] {
			obs := curRows[i]
			if !obs.exist || obs.row.BlockNum != want[i].BlockNum ||
				obs.row.HasBlockHash != want[i].HasBlockHash || obs.row.BlockHash != want[i].BlockHash {
				rowsToWrite = append(rowsToWrite, want[i])
			}
		} else if curRows[i].exist {
			stagesToDelete = append(stagesToDelete, pair.sync)
		}
	}

	ss.stageDiskMu.Lock()
	defer ss.stageDiskMu.Unlock()
	if (checkEpoch && ss.pendingAsyncDeleteEpoch != expectedEpoch) || !ss.handoffRepairSyncRowsNeeded {
		return
	}
	for i, pair := range stagePairs {
		cur, curOK, err := rawdb.ReadStageProgressRow(db, pair.sync)
		if err != nil {
			*diagRetryPending = true
			return
		}
		obs := curRows[i]
		if curOK != obs.exist || (curOK && (cur.BlockNum != obs.row.BlockNum ||
			cur.HasBlockHash != obs.row.HasBlockHash || cur.BlockHash != obs.row.BlockHash)) {
			*diagRetryPending = true
			return
		}
	}
	// Recheck pinned repairSeq AFTER the final 4 row reads and again right
	// before committing the single atomic four-stage batch.
	if ss.chain.HeadStateSeq() != repairSeq {
		*diagRetryPending = true
		return
	}
	if len(rowsToWrite) > 0 || len(stagesToDelete) > 0 {
		batch := db.NewBatch()
		defer batch.Reset()
		if len(rowsToWrite) > 0 {
			if err := rawdb.WriteStageProgressRows(batch, rowsToWrite); err != nil {
				syncLog.Warn("Stage overlapped handoff sync progress writes failed", "err", err)
				*diagRetryPending = true
				return
			}
		}
		for _, st := range stagesToDelete {
			if err := rawdb.DeleteStageProgress(batch, st); err != nil {
				syncLog.Warn("Stage overlapped handoff sync progress delete failed", "stage", st, "err", err)
				*diagRetryPending = true
				return
			}
		}
		if ss.chain.HeadStateSeq() != repairSeq {
			*diagRetryPending = true
			return
		}
		if err := batch.Write(); err != nil {
			syncLog.Warn("Commit atomic overlapped handoff sync stage repair batch failed", "err", err)
			*diagRetryPending = true
			return
		}
	}
	if ss.chain.HeadStateSeq() != repairSeq {
		*diagRetryPending = true
		return
	}
	ss.handoffRepairSyncRowsNeeded = false
	ss.handoffPreOverlapRows = [4]observedSyncStageRow{}
	ss.handoffPreOverlapValid = false
	ss.handoffRepairBlockRetries = 0
	if ss.handoffCommittedNum == 0 && len(ss.handoffProvenTargets) == 0 && len(ss.handoffUnresolvedDiag) == 0 {
		ss.handoffReconcileNeeded = false
	}
}

// resolveOrderedSyncPipeline computes the highest valid contiguous ordered
// 4-stage sync pipeline (SyncImport >= SyncExecution >= SyncCommitment >= SyncFinish)
// supported by validated per-stage candidates (want/keep) and validated canonical
// stage evidence (canonEvidence/canonValid) under one pinned even generation.
//
// Pass 1 clamps each kept downstream stage j to the minimum supported canonical
// prerequisite height prefixMin[j-1] = min_{0<=p<=j-1} max(want[p], canonEvidence[p]),
// dropping downstream stages only when an upstream prerequisite has no support at all.
// Pass 2 reverses i=2..0 to promote any missing or lower upstream stage up to
// want[i+1], which Pass 1 guarantees is supported across all upstream stages 0..i.
func resolveOrderedSyncPipeline(
	syncStages [4]rawdb.StageID,
	want [4]rawdb.StageProgress,
	keep [4]bool,
	canonEvidence [4]rawdb.StageProgress,
	canonValid [4]bool,
) ([4]rawdb.StageProgress, [4]bool) {
	var upper [4]rawdb.StageProgress
	var upperValid [4]bool
	for p := range syncStages {
		switch {
		case keep[p] && canonValid[p]:
			if canonEvidence[p].BlockNum > want[p].BlockNum {
				upper[p] = canonEvidence[p]
			} else {
				upper[p] = want[p]
			}
			upperValid[p] = true
		case keep[p]:
			upper[p] = want[p]
			upperValid[p] = true
		case canonValid[p]:
			upper[p] = canonEvidence[p]
			upperValid[p] = true
		}
	}
	var prefixMin [4]rawdb.StageProgress
	var prefixMinValid [4]bool
	for i := range syncStages {
		if i == 0 {
			prefixMin[0] = upper[0]
			prefixMinValid[0] = upperValid[0]
			continue
		}
		if !prefixMinValid[i-1] || !upperValid[i] {
			prefixMinValid[i] = false
			continue
		}
		prefixMinValid[i] = true
		if upper[i].BlockNum < prefixMin[i-1].BlockNum {
			prefixMin[i] = upper[i]
		} else {
			prefixMin[i] = prefixMin[i-1]
		}
	}
	// Pass 1: clamp each kept downstream stage to its supported prerequisite ceiling.
	for j := 1; j < len(syncStages); j++ {
		if !keep[j] {
			continue
		}
		if !prefixMinValid[j-1] {
			keep[j] = false
			continue
		}
		if want[j].BlockNum > prefixMin[j-1].BlockNum {
			want[j] = rawdb.StageProgress{
				Stage:        syncStages[j],
				BlockNum:     prefixMin[j-1].BlockNum,
				BlockHash:    prefixMin[j-1].BlockHash,
				HasBlockHash: true,
			}
		}
	}
	// Pass 2: promote missing or lower upstream stages up to the clamped downstream height.
	for i := len(syncStages) - 2; i >= 0; i-- {
		if !keep[i+1] {
			continue
		}
		if !keep[i] || want[i].BlockNum < want[i+1].BlockNum {
			want[i] = rawdb.StageProgress{
				Stage:        syncStages[i],
				BlockNum:     want[i+1].BlockNum,
				BlockHash:    want[i+1].BlockHash,
				HasBlockHash: true,
			}
			keep[i] = true
		}
	}
	return want, keep
}

const oddGenDrainRetryDelay = 10 * time.Millisecond

func (ss *SyncService) wakeDrainLoop() {
	if ss == nil || ss.stopping.Load() {
		return
	}
	ss.drainMu.Lock()
	if ss.stopping.Load() {
		ss.drainMu.Unlock()
		return
	}
	if ss.draining || !ss.started.Load() {
		ss.drainAgain = true
		ss.drainMu.Unlock()
		return
	}
	ss.drainMu.Unlock()
	if ss.drainWakeCh != nil {
		select {
		case ss.drainWakeCh <- struct{}{}:
		default:
		}
	}
}

func (ss *SyncService) scheduleDelayedDrainRetry() {
	if ss == nil || ss.stopping.Load() || ss.pause.Paused() || !ss.syncing.Load() {
		return
	}
	delay := oddGenDrainRetryDelay
	if d := ss.testDelayedDrainDelay.Load(); d > 0 {
		delay = time.Duration(d)
	}
	ss.oddGenDrainRetryMu.Lock()
	if ss.stopping.Load() || ss.pause.Paused() || !ss.syncing.Load() {
		ss.oddGenDrainRetryMu.Unlock()
		return
	}
	if ss.oddGenDrainRetryArmed.Load() {
		ss.oddGenDrainRetryMu.Unlock()
		return
	}
	ss.oddGenDrainRetrySeq++
	seq := ss.oddGenDrainRetrySeq
	ss.oddGenDrainRetryArmed.Store(true)
	ss.oddGenDrainRetryTimer = time.AfterFunc(delay, func() {
		ss.runTimerCallback(func() {
			if hook := ss.testOnDelayedDrainCallback.Load(); hook != nil && *hook != nil {
				(*hook)()
			}
			ss.oddGenDrainRetryMu.Lock()
			if ss.oddGenDrainRetrySeq != seq {
				ss.oddGenDrainRetryMu.Unlock()
				return
			}
			ss.oddGenDrainRetryTimer = nil
			ss.oddGenDrainRetryArmed.Store(false)
			ss.oddGenDrainRetryMu.Unlock()
			if ss.stopping.Load() || ss.pause.Paused() || !ss.syncing.Load() {
				return
			}
			ss.wakeDrainLoop()
		})
	})
	ss.oddGenDrainRetryMu.Unlock()
}

func (ss *SyncService) stopDelayedDrainRetry() {
	if ss == nil {
		return
	}
	ss.oddGenDrainRetryMu.Lock()
	ss.oddGenDrainRetrySeq++
	if ss.oddGenDrainRetryTimer != nil {
		ss.oddGenDrainRetryTimer.Stop()
		ss.oddGenDrainRetryTimer = nil
	}
	ss.oddGenDrainRetryArmed.Store(false)
	ss.oddGenDrainRetryMu.Unlock()
}

type syncIdleDrainApplier struct {
	service *SyncService
}

func (a syncIdleDrainApplier) FinishSync() {
	a.service.finishSyncFromDrain()
}

func (a syncIdleDrainApplier) JoinAvailablePeers() {
	a.service.joinAvailablePeers()
}

type syncFetchSlotApplier struct {
	service     *SyncService
	peerState   *syncPeerState
	currentHead uint64
}

type syncFetchSlotRefillApplier struct {
	service         *SyncService
	peerState       *syncPeerState
	now             time.Time
	currentHead     uint64
	effectiveTipNum uint64
}

func (a *syncFetchSlotRefillApplier) AssignRetry() {
	a.service.assignRetryLocked(a.peerState, a.effectiveTipNum)
}

func (a *syncFetchSlotRefillApplier) NextFetchBatch() []types.BlockID {
	return a.service.nextFetchBatchLocked(a.peerState, a.effectiveTipNum)
}

func (a *syncFetchSlotRefillApplier) FetchSlotInput(batch []types.BlockID) syncdl.FetchSlotInput {
	currentHead := uint64(0)
	if len(batch) == 0 {
		currentHead = a.service.chain.CurrentBlock().Number()
	}
	a.currentHead = currentHead
	now := a.now
	if now.IsZero() && a.service != nil {
		now = a.service.nowTime()
	}
	fetchWait := time.Duration(0)
	if len(batch) > 0 {
		effectiveNext := a.peerState.nextFetchAt
		if !a.peerState.lastFetchSentAt.IsZero() {
			if minNext := a.peerState.lastFetchSentAt.Add(minFetchRequestInterval); minNext.After(effectiveNext) {
				effectiveNext = minNext
			}
		}
		if effectiveNext.After(now) {
			fetchWait = effectiveNext.Sub(now)
		}
	}
	inventoryTip := a.peerState.lastInventoryNum
	if a.service != nil && a.peerState.peer != nil {
		if observedTip := a.service.peerRemoteSyncTip[a.peerState.peer]; observedTip > inventoryTip {
			inventoryTip = observedTip
			a.peerState.lastInventoryNum = observedTip
		}
	}
	return syncdl.FetchSlotInput{
		Batch:        batch,
		FetchWait:    fetchWait,
		Done:         a.peerState.done,
		InventoryTip: inventoryTip,
		CurrentHead:  currentHead,
		Now:          now,
		MinInterval:  minFetchRequestInterval,
	}
}

func (a *syncFetchSlotRefillApplier) WaitLocalHead(plan syncdl.FetchSlotPlan) {
	a.fetchSlotApplier().WaitLocalHead(plan)
}

func (a *syncFetchSlotRefillApplier) RequestInventory(plan syncdl.FetchSlotPlan) {
	a.fetchSlotApplier().RequestInventory(plan)
}

func (a *syncFetchSlotRefillApplier) DelayFetch(plan syncdl.FetchSlotPlan) {
	a.fetchSlotApplier().DelayFetch(plan)
}

func (a *syncFetchSlotRefillApplier) SendFetch(plan syncdl.FetchSlotPlan) {
	a.fetchSlotApplier().SendFetch(plan)
}

func (a *syncFetchSlotRefillApplier) fetchSlotApplier() *syncFetchSlotApplier {
	return &syncFetchSlotApplier{
		service:     a.service,
		peerState:   a.peerState,
		currentHead: a.currentHead,
	}
}

func (a *syncFetchSlotApplier) WaitLocalHead(_ syncdl.FetchSlotPlan) {
	// java-tron rejects a follow-up SYNC_BLOCK_CHAIN if the summary tail is
	// below the last inventory tip it sent us on this peer (lastSyncNum >
	// lastNum). Wait until the canonical head catches up before asking this
	// peer for the next 2000-block window.
	if a.peerState.fetchDelayTimer == nil {
		a.service.armPeerDelayTimerLocked(a.peerState, minFetchRequestInterval)
	}
	syncLog.Trace("Sync peer waiting for local head",
		"peer", a.peerState.peer.ID(),
		"head", a.currentHead,
		"inventoryTip", a.peerState.lastInventoryNum)
}

func (a *syncFetchSlotApplier) RequestInventory(_ syncdl.FetchSlotPlan) {
	// Always re-poll once a peer's local queue drains. java-tron may have
	// produced new blocks while we were applying the previous batch; the
	// one-id inventory response is what marks sync done.
	head := a.currentHead
	if head == 0 && a.service != nil && a.service.chain != nil {
		if cur := a.service.chain.CurrentBlock(); cur != nil {
			head = cur.Number()
		}
	}
	a.peerState.chainRequested = true
	a.peerState.chainSeq++
	a.peerState.chainRequestHead = head
	a.peerState.chainRequestAt = time.Time{}
}

func (a *syncFetchSlotApplier) DelayFetch(plan syncdl.FetchSlotPlan) {
	a.peerState.fetchList = append(plan.Batch, a.peerState.fetchList...)
	a.service.armPeerDelayTimerLocked(a.peerState, plan.Wait)
}

func (a *syncFetchSlotApplier) SendFetch(plan syncdl.FetchSlotPlan) {
	request := plan.Request
	a.peerState.inflight = request.Inflight
	a.peerState.pending = request.Pending
	a.peerState.pendingIDs = request.PendingIDs
	a.peerState.fetchReqSeq++
	reqSeq := a.peerState.fetchReqSeq
	if a.peerState.pendingReqSeq == nil {
		a.peerState.pendingReqSeq = make(map[tcommon.Hash]uint64, len(plan.Batch))
	}
	for _, bid := range plan.Batch {
		a.peerState.pendingReqSeq[bid.Hash] = reqSeq
		a.peerState.requestedHashes[bid.Hash] = bid.Num
		a.service.requested[bid.Hash] = a.peerState.peer.ID()
	}
	a.peerState.batchStartedAt = time.Time{}
	a.peerState.batchFirstRecvAt = time.Time{}
	a.peerState.batchLastProgressAt = time.Time{}
	a.peerState.batchRequestCount = len(plan.Batch)
	a.peerState.batchReceivedCount = 0
	a.peerState.batchDeliveredBytes = 0
	a.peerState.batchHedgedBy = nil
	a.peerState.batchStragglerNoted = false
	a.peerState.remoteResidualUntil = time.Time{}
	a.peerState.nextFetchAt = plan.NextFetchAt
	a.service.syncSchedulerInFlightLocked(a.peerState.peer.ID())

}

type syncChainInventoryApplier struct {
	service   *SyncService
	peerState *syncPeerState
}

func (a *syncChainInventoryApplier) AppendAcceptedInventory(ids []types.BlockID) {
	a.peerState.fetchList = append(a.peerState.fetchList, ids...)
}

func (a *syncChainInventoryApplier) UpdateInventoryProgress(remainNum int64, target syncdl.InventoryTargetUpdate, hasTarget bool, stageTarget uint64, hasStageTarget bool) {
	a.peerState.remainNum = remainNum
	if hasTarget {
		// The remote bounds follow the last wire ID, even when stop-at
		// truncates the local target and accepted candidate list.
		if wireTip := a.peerState.lastInventoryNum; wireTip > target.Window.Max {
			target.Window = syncdl.NewFetchWindow(wireTip, maxChainInventorySize)
		}
		a.peerState.lastInventoryNum = target.Window.Max
		a.peerState.minFetchNum = target.Window.Min
		a.service.targetHeadNum.Store(target.Target)
		if a.peerState.minFetchNum > 0 {
			for hash, num := range a.peerState.requestedHashes {
				if num < a.peerState.minFetchNum {
					delete(a.peerState.requestedHashes, hash)
				}
			}
		}
	}
}

func (a *syncChainInventoryApplier) MarkInventoryDone() {
	// java-tron sets `needSyncFromUs = false` on its peer record only when our
	// summary's last block matches its head (lostBlockIds.size == 1). While
	// needSyncFromUs is true, java-tron's InventoryMsgHandler drops every
	// inbound INV, so outbound TRX advertisements never reach the producer's
	// mempool. Mark done only for downloader's one-id completion signal.
	a.peerState.done = true
}

type syncChainInventoryPostLockApplier struct {
	service *SyncService
}

func (a syncChainInventoryPostLockApplier) WriteInventoryStageProgress(stage rawdb.StageID, target uint64) {
	if a.service == nil || a.service.chain == nil || target == 0 {
		return
	}
	db := a.service.chain.DB()
	if db == nil {
		return
	}
	a.service.inventoryStageMu.Lock()
	defer a.service.inventoryStageMu.Unlock()
	if current, ok, err := rawdb.ReadStageProgress(db, stage); err != nil {
		syncLog.Warn("Read sync inventory stage before monotonic update failed", "stage", stage, "err", err)
		return
	} else if ok && current >= target {
		return
	}
	a.service.writeStageProgress(stage, target, tcommon.Hash{}, false)
}

type syncRetryAssignmentApplier struct {
	service   *SyncService
	peerState *syncPeerState
}

func (a syncRetryAssignmentApplier) AppendAssignedRetries(ids []types.BlockID) {
	a.peerState.fetchList = append(a.peerState.fetchList, ids...)
}

func (a syncRetryAssignmentApplier) ReplaceRetryList(ids []types.BlockID) {
	a.service.retryList = ids
}

type syncPostInventorySettlementApplier struct {
	service *SyncService
}

func (a syncPostInventorySettlementApplier) ResetSyncUnderLock() {
	a.service.doReset()
}

func (a syncPostInventorySettlementApplier) MirrorLegacyUnderLock() {
	a.service.mirrorLegacyLocked()
}

func (a syncPostInventorySettlementApplier) TryFindSyncPeer() {
	a.service.tryFindSyncPeer(nil)
}

func (a syncPostInventorySettlementApplier) FinishSync() {
	a.service.finishSync()
}

type syncPeerFailoverApplier struct {
	service *SyncService
	exclude *p2p.Peer
	out     []outboundSyncRequest
}

func (a syncPeerFailoverApplier) ResetSyncUnderLock() {
	a.service.doReset()
}

func (a syncPeerFailoverApplier) MirrorLegacyUnderLock() {
	a.service.mirrorLegacyLocked()
}

func (a syncPeerFailoverApplier) SendOutboundRequests() {
	a.service.sendOutboundRequests(a.out)
}

func (a syncPeerFailoverApplier) TryFindSyncPeer() {
	a.service.tryFindSyncPeer(a.exclude)
}

type syncFetchReceiptSettlementApplier struct {
	service   *SyncService
	peerState *syncPeerState
	blockHash tcommon.Hash
	batchDone bool
	out       []outboundSyncRequest
}

func (a *syncFetchReceiptSettlementApplier) DeleteRequestedHash() {
	delete(a.service.requested, a.blockHash)
}

func (a *syncFetchReceiptSettlementApplier) AdvanceFetchSeq() {
	// Bump seq only when stopping/replacing the timer (batch completion or no
	// live timer yet). On partial receipts with a live timer, we extend
	// fetchDeadline lazily without allocating a new time.AfterFunc timer.
	if a.batchDone || a.peerState.fetchTimer == nil {
		a.peerState.fetchSeq++
	}
}

func (a *syncFetchReceiptSettlementApplier) UpdateInflight(inflight int) {
	a.peerState.inflight = inflight
}

func (a *syncFetchReceiptSettlementApplier) StopFetchTimer() {
	if !a.batchDone && a.peerState.fetchTimer != nil {
		return
	}
	if a.peerState.fetchTimer != nil {
		a.peerState.fetchTimer.Stop()
		a.peerState.fetchTimer = nil
	}
	a.peerState.fetchDeadline = time.Time{}
	a.peerState.fetchHardDeadline = time.Time{}
}

func (a *syncFetchReceiptSettlementApplier) RearmFetchTimer() {
	// Extend the peer-local deadline lazily on partial receipts up to the
	// non-extending batch hard deadline so a peer trickling 1 block per window
	// cannot stall a 100-block batch indefinitely.
	if a.peerState.fetchTimer != nil {
		extended := a.service.nowTime().Add(a.service.fetchTimeout)
		if !a.peerState.fetchHardDeadline.IsZero() && extended.After(a.peerState.fetchHardDeadline) {
			extended = a.peerState.fetchHardDeadline
		}
		a.peerState.fetchDeadline = extended
		return
	}
	a.service.armPeerFetchTimerLocked(a.peerState)
}

func (a *syncFetchReceiptSettlementApplier) FillFetchSlots() int {
	a.out = a.service.fillFetchSlotsLocked(a.service.nowTime())
	return len(a.out)
}

func (a *syncFetchReceiptSettlementApplier) MirrorLegacyLocked() {
	a.service.mirrorLegacyLocked()
}

func (a *syncFetchReceiptSettlementApplier) DrainBuffered() {
	a.service.triggerDrain()
}

type syncFetchReceiptDispatchApplier struct {
	service *SyncService
	out     []outboundSyncRequest
}

func (a syncFetchReceiptDispatchApplier) SendOutboundRequests() {
	a.service.sendOutboundRequests(a.out)
}

type syncFetchRefillDispatchApplier struct {
	service *SyncService
	out     []outboundSyncRequest
}

func (a syncFetchRefillDispatchApplier) SendOutboundRequests() {
	a.service.sendOutboundRequests(a.out)
}

type syncFetchReceiptSessionRunApplier struct {
	*syncFetchReceiptSettlementApplier
	peer  *p2p.Peer
	id    types.BlockID
	block *types.Block
	raw   []byte
}

func (a *syncFetchReceiptSessionRunApplier) PlanFetchedBlockBuffer(_ syncdl.FetchReceiptRunPlan) syncdl.FetchedBlockBufferPlan {
	if a == nil || a.service == nil {
		return syncdl.FetchedBlockBufferPlan{}
	}
	return syncdl.PlanFetchedBlockBufferFromReader(a.id, syncFetchedBlockBufferFactReader{service: a.service})
}

func (a *syncFetchReceiptSessionRunApplier) FetchReceiptRunProgress() syncdl.SessionProgress {
	if a == nil || a.service == nil {
		return syncdl.SessionProgress{}
	}
	return syncdl.SessionProgress{
		Syncing: a.service.IsSyncing(),
		Paused:  a.service.IsPaused(),
	}
}

func (a *syncFetchReceiptSessionRunApplier) DropConflictingFetchedBlock(plan syncdl.FetchedBlockBufferPlan) {
	syncFetchedBlockBufferApplier{service: a.service, peer: a.peer, id: a.id, block: a.block, raw: a.raw}.DropConflictingFetchedBlock(plan)
}

func (a *syncFetchReceiptSessionRunApplier) StageFetchedBlock(plan syncdl.FetchedBlockBufferPlan) syncdl.StagedBodyAcceptance {
	return syncFetchedBlockBufferApplier{service: a.service, peer: a.peer, id: a.id, block: a.block, raw: a.raw}.StageFetchedBlock(plan)
}

type syncFetchedBlockBufferFactReader struct {
	service *SyncService
}

func (r syncFetchedBlockBufferFactReader) CurrentFetchedBlockHead() (uint64, bool) {
	if r.service == nil || r.service.chain == nil {
		return 0, false
	}
	head := r.service.chain.CurrentBlock()
	if head == nil {
		return 0, false
	}
	return head.Number(), true
}

func (r syncFetchedBlockBufferFactReader) ExistingFetchedBlock(number uint64) (syncdl.BufferedBlock, bool) {
	if r.service == nil {
		return syncdl.BufferedBlock{}, false
	}
	if block, ok := r.service.blockBuffer[number]; ok {
		return block, true
	}
	if res, ok := r.service.stagingNum[number]; ok {
		return syncdl.BufferedBlock{Num: number, Hash: res.hash}, true
	}
	return syncdl.BufferedBlock{}, false
}

func (r syncFetchedBlockBufferFactReader) HasFetchedBlockHash(hash tcommon.Hash) bool {
	if r.service == nil {
		return false
	}
	if _, ok := r.service.importingHash[hash]; ok {
		importDuplicateBodyCounter.Inc(1)
		return true
	}
	if _, ok := r.service.stagingHash[hash]; ok {
		return true
	}
	_, ok := r.service.bufferedHash[hash]
	return ok
}

func (r syncFetchedBlockBufferFactReader) ReserveFetchedBlockPath(id types.BlockID) bool {
	if r.service == nil {
		return false
	}
	return r.service.reserveBlockPathLocked(id)
}

type syncFetchedBlockBufferApplier struct {
	service *SyncService
	peer    *p2p.Peer
	id      types.BlockID
	block   *types.Block
	raw     []byte
}

func (a syncFetchedBlockBufferApplier) DropConflictingFetchedBlock(plan syncdl.FetchedBlockBufferPlan) {
	syncLog.Debug("Dropping conflicting buffered sync block",
		"number", plan.ID.Num, "hash", plan.ID.Hash, "kept", plan.Kept, "peer", a.peer.ID())
}

func (a syncFetchedBlockBufferApplier) StageFetchedBlock(plan syncdl.FetchedBlockBufferPlan) syncdl.StagedBodyAcceptance {
	result := a.service.stageSyncBodyID(a.id, a.block, a.raw)
	if result.Failed() {
		return result
	}
	entry := syncdl.BufferedBlock{
		Raw:  syncdl.RawBlockBytes(a.block, a.raw),
		Hash: a.id.Hash,
		Num:  a.id.Num,
		Peer: a.peer,
	}
	a.service.blockBuffer[plan.ID.Num] = entry
	a.service.bufferedHash[plan.ID.Hash] = struct{}{}
	a.service.bufferedBytes += int64(len(entry.Raw))
	return result
}

// logDecodeBatchResult logs decode failures from the off-lock raw-buffer decode
// step. A non-empty decoded prefix is still imported by the caller.
func (ss *SyncService) logDecodeBatchResult(result syncdl.BufferedBatchDecodeResult) {
	if result.Err != nil {
		syncLog.Error("Dropping undecodable buffered sync block",
			"number", result.Dropped.Num, "hash", result.Dropped.Hash, "err", result.Err)
	}
}

type deferredBadSyncRejection struct {
	active           bool
	peer             *p2p.Peer
	blockNum         uint64
	batchGen         uint64
	stale            bool
	resetAndFailover bool
	stagedToDelete   []rawdb.SyncStagedBlockDelete
	recentHashes     []tcommon.Hash
}

type syncImportBatchRunApplier struct {
	service                *SyncService
	session                *core.InsertSession
	flushLatestAfterInsert bool
	prewarm                *core.SignaturePrewarmRun
	prewarmStarted         time.Time
	prewarmedAhead         bool
	batchGen               uint64
	batchBuffered          []syncdl.BufferedBlock
	pendingAsyncDeletes    *[]rawdb.SyncStagedBlockDelete
	deleteEpoch            uint64
	checkDeleteEpoch       bool
	peerRejected           *bool
	forkRetryPending       *bool
	deferredRejection      *deferredBadSyncRejection
}

// syncImportStageHookExecutor selects the sync-only insertion surface. It
// keeps the downloader's small stage-hook interface while ensuring ordinary
// producer/gossip insertion cannot accidentally defer tx lookup rows.
type syncImportStageHookExecutor struct {
	chain   *core.BlockChain
	session *core.InsertSession
	prewarm *core.SignaturePrewarmRun
}

func (e syncImportStageHookExecutor) InsertBlocksWithStageHook(blocks []*types.Block, hook core.StageProgressHook) error {
	if e.session != nil {
		return e.session.InsertBlocksWithStageHookPrewarmed(blocks, hook, e.prewarm)
	}
	if e.chain == nil {
		e.prewarm.Wait()
		return fmt.Errorf("sync: nil chain import executor")
	}
	return e.chain.InsertSyncBlocksWithStageHookPrewarmed(blocks, hook, e.prewarm)
}

func (a syncImportBatchRunApplier) LogDecodeBatchResult(result syncdl.BufferedBatchDecodeResult) {
	a.service.logDecodeBatchResult(result)
}

func (a syncImportBatchRunApplier) PrepareDecodedBlocks(batch syncdl.BufferedBatch) {
	if a.session == nil {
		return
	}
	for i, block := range batch.Blocks {
		encodedBytes := 0
		if i < len(batch.Buffered) {
			encodedBytes = len(batch.Buffered[i].Raw)
		}
		a.session.PrepareDecodedBlock(block, encodedBytes)
	}
}

func (a syncImportBatchRunApplier) RecordBufferWait(wait time.Duration) {
	a.service.stats.AddBufferWait(wait)
}

func (a syncImportBatchRunApplier) ExecuteImportBatch(attempt syncdl.ImportBatchExecutionAttempt) (time.Duration, error) {
	importStarted := time.Now()
	if a.prewarmedAhead && a.prewarm != nil {
		signatureLookaheadLeadNanosCounter.Inc(importStarted.Sub(a.prewarmStarted).Nanoseconds())
		if a.prewarm.Ready() {
			signatureLookaheadReadyCounter.Inc(1)
		} else {
			signatureLookaheadPendingCounter.Inc(1)
		}
	}
	var executor syncdl.ImportBatchStageHookExecutor = syncImportStageHookExecutor{
		chain:   a.service.chain,
		session: a.session,
		prewarm: a.prewarm,
	}
	result := syncdl.RunImportBatchExecutionAttemptWithStageHook(attempt, executor, time.Now)
	if a.prewarmedAhead && a.prewarm != nil && !a.prewarm.Canceled() {
		// Canonical insertion joins the run before returning. This records how
		// long preprocessing remained in flight after ordered import began; it
		// is an upper bound on possible validation-side waiting, not a claim that
		// the serial path blocked for the whole interval.
		finished := a.prewarmStarted.Add(a.prewarm.WallTime())
		if finished.After(importStarted) {
			signatureLookaheadOverlapNanosCounter.Inc(finished.Sub(importStarted).Nanoseconds())
		}
	}
	if a.session != nil && a.flushLatestAfterInsert {
		if flushErr := a.session.FlushLatest(); flushErr != nil {
			if result.Err != nil {
				return result.Elapsed, fmt.Errorf("%w; flush import session latest: %v", result.Err, flushErr)
			}
			return result.Elapsed, fmt.Errorf("flush import session latest: %w", flushErr)
		}
	}
	return result.Elapsed, result.Err
}

func (ss *SyncService) bumpSessionGenLocked() uint64 {
	ss.sessionGen++
	ss.sessionGenAtomic.Store(ss.sessionGen)
	return ss.sessionGen
}

func addSyncDuration(base, extra time.Duration) time.Duration {
	return base + min(max(extra, 0), time.Duration(math.MaxInt64)-base)
}

func deliveryInterval(ps *syncPeerState, received time.Time) time.Duration {
	from := ps.batchLastProgressAt
	if from.IsZero() {
		from = ps.batchStartedAt
	}
	if from.IsZero() {
		return time.Nanosecond
	}
	return max(time.Nanosecond, received.Sub(from))
}

func (a syncImportBatchRunApplier) ApplyImportedBatchRecord(plan syncdl.ImportedBatchRecordPlan) syncdl.ImportedBatchRecordApplyResult {
	// Only the applied prefix passed authoritative verification. Attribute
	// its primary receipts even when another peer completed the fetch.
	type sample struct {
		blocks  int
		bytes   int64
		elapsed time.Duration
	}
	totals := make(map[*p2p.Peer]sample)
	for _, entry := range a.batchBuffered[:min(len(a.batchBuffered), plan.Progress.StatsBlocks)] {
		if entry.Peer == nil || entry.DeliveryElapsed <= 0 {
			continue
		}
		t := totals[entry.Peer]
		t.blocks++
		t.bytes += int64(len(entry.Raw))
		t.elapsed = addSyncDuration(t.elapsed, entry.DeliveryElapsed)
		totals[entry.Peer] = t
	}
	for peer, t := range totals {
		a.service.peerScheduler().RecordVerifiedDelivery(peer.ID(), t.bytes, t.blocks, t.elapsed, a.service.nowTime())
	}
	return a.service.applyImportedBatchRecordWithPendingForEpoch(plan, a.pendingAsyncDeletes, a.deleteEpoch, a.checkDeleteEpoch)
}

func (a syncImportBatchRunApplier) PauseImport(peer *p2p.Peer, blockNum uint64, err error) {
	if hook := a.service.testOnImportBatchErr.Load(); hook != nil && *hook != nil {
		(*hook)(blockNum, err)
	}
	if isPeerBlockValidationError(err) || (errors.Is(err, core.ErrUnlinkedBlock) && !a.service.hasUnsolidifiedForkWindow()) {
		// Reject invalid sync blocks—even when Peer == nil (restored from disk
		// or originating from an already-disconnected peer)—by purging the
		// corrupt staged block and re-fetching rather than latching permanent
		// sticky pauseSync (Zellic 3.13 / #7050 / #7092 / #7093).
		if a.peerRejected != nil {
			*a.peerRejected = true
		}
		var unappliedSuffix []syncdl.BufferedBlock
		for i, entry := range a.batchBuffered {
			if entry.Num >= blockNum {
				unappliedSuffix = a.batchBuffered[i:]
				break
			}
		}
		rej := a.service.prepareBadSyncBlockRejection(peer, blockNum, err, a.batchGen, unappliedSuffix)
		if a.deferredRejection != nil {
			*a.deferredRejection = rej
		} else {
			a.service.finalizeDeferredBadSyncRejection(rej, false)
		}
		return
	}
	if errors.Is(err, core.ErrUnlinkedBlock) && a.service.hasUnsolidifiedForkWindow() {
		// Never call chain.InsertBlock here (this goroutine holds
		// insertSessionGate.RLock via sess) and never enter sticky pauseSync
		// (which freezes block production and sync on routine out-of-order
		// minority-fork recovery). Signal the drain loop to release sess first,
		// then drain buffered fork ancestors outside the session.
		if a.forkRetryPending != nil {
			*a.forkRetryPending = true
		}
		syncLog.Debug("Deferring unlinked fork sync block until session releases gate",
			"block", blockNum, "err", err)
		return
	}
	a.service.pauseSyncPreservingStaged(peer, blockNum, err)
}

func (ss *SyncService) hasUnsolidifiedForkWindow() bool {
	if ss == nil || ss.chain == nil {
		return false
	}
	head := ss.chain.CurrentBlock()
	if head == nil {
		return false
	}
	var solid uint64
	if dp := ss.chain.DynProps(); dp != nil && dp.LatestSolidifiedBlockNum() > 0 {
		solid = uint64(dp.LatestSolidifiedBlockNum())
	}
	return head.Number() > solid
}

func isPeerBlockValidationError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, dpos.ErrInvalidSignature) ||
		errors.Is(err, dpos.ErrInvalidWitness) ||
		errors.Is(err, dpos.ErrInvalidTimestamp) ||
		errors.Is(err, dpos.ErrInvalidParentHash) ||
		errors.Is(err, dpos.ErrInvalidBlockNumber) ||
		errors.Is(err, core.ErrInvalidParent) ||
		errors.Is(err, core.ErrInvalidNumber) ||
		errors.Is(err, core.ErrBadBlockNumber) ||
		errors.Is(err, core.ErrForkBelowSolidified) ||
		errors.Is(err, core.ErrNonCommonBlock) ||
		errors.Is(err, core.ErrTaposBadLength) ||
		errors.Is(err, core.ErrTaposUnknownRef) ||
		errors.Is(err, core.ErrTaposHashMismatch) ||
		errors.Is(err, core.ErrDuplicateTransaction) ||
		errors.Is(err, core.ErrTooManyShieldedTxs) ||
		errors.Is(err, core.ErrNoContract) ||
		errors.Is(err, core.ErrContractSizeNotEqualToOne) ||
		errors.Is(err, core.ErrTransactionHasAuths) ||
		errors.Is(err, core.ErrTransactionRetCount) ||
		errors.Is(err, core.ErrTransactionRetMissing) ||
		errors.Is(err, core.ErrTransactionRetMismatch) ||
		errors.Is(err, core.ErrTransactionTooLarge) ||
		errors.Is(err, core.ErrTransactionExpiration) ||
		errors.Is(err, core.ErrMissingOwnerAddress) ||
		errors.Is(err, core.ErrNoSignature) ||
		errors.Is(err, core.ErrTooManySignatures) ||
		errors.Is(err, core.ErrPermissionNotFound) ||
		errors.Is(err, core.ErrPermissionForbidsType) ||
		errors.Is(err, core.ErrInsufficientWeight) ||
		errors.Is(err, core.ErrUnauthorizedSigner) ||
		errors.Is(err, core.ErrInvalidTxSignature) ||
		errors.Is(err, core.ErrInvalidTxSignatureLength) ||
		errors.Is(err, core.ErrDuplicateSignature) ||
		errors.Is(err, core.ErrSignatureWeightOverflow) ||
		errors.Is(err, core.ErrShieldedUnexpectedSignature) ||
		errors.Is(err, core.ErrTransactionResultTooLarge) ||
		errors.Is(err, core.ErrExchangeRejected) ||
		errors.Is(err, types.ErrInvalidTransactionMerkleRoot) ||
		errors.Is(err, types.ErrBadSignatureLength) ||
		errors.Is(err, types.ErrBadSignatureRecoveryID)
}

func (ss *SyncService) rejectBadSyncBlock(peer *p2p.Peer, blockNum uint64, err error) {
	var gen uint64
	if ss != nil {
		ss.mu.Lock()
		gen = ss.sessionGen
		ss.mu.Unlock()
	}
	rej := ss.prepareBadSyncBlockRejection(peer, blockNum, err, gen, nil)
	ss.finalizeDeferredBadSyncRejection(rej, false)
}

func (ss *SyncService) prepareBadSyncBlockRejection(peer *p2p.Peer, blockNum uint64, err error, batchGen uint64, unappliedSuffix []syncdl.BufferedBlock) deferredBadSyncRejection {
	rej := deferredBadSyncRejection{
		active:   true,
		peer:     peer,
		blockNum: blockNum,
		batchGen: batchGen,
	}
	if ss == nil {
		rej.active = false
		return rej
	}

	seenDel := make(map[uint64]struct{}, len(unappliedSuffix)+1)
	addDelete := func(num uint64, hash tcommon.Hash) {
		if num == 0 {
			return
		}
		if _, exists := seenDel[num]; exists {
			return
		}
		seenDel[num] = struct{}{}
		rej.stagedToDelete = append(rej.stagedToDelete, rawdb.SyncStagedBlockDelete{Number: num, Hash: hash})
	}

	ss.mu.Lock()
	if batchGen != 0 && ss.sessionGen != batchGen {
		rej.stale = true
		ss.mu.Unlock()
		return rej
	}
	var headNum uint64
	if ss.chain != nil && ss.chain.CurrentBlock() != nil {
		headNum = ss.chain.CurrentBlock().Number()
	}
	appliedTip := headNum
	if blockNum > 1 && blockNum-1 > appliedTip {
		// Under async commit, blocks immediately preceding blockNum in the same
		// batch have executed and will commit once sess.Finish() completes.
		appliedTip = blockNum - 1
	}
	frontierInvalidated := blockNum <= appliedTip+1
	if entry, ok := ss.blockBuffer[blockNum]; ok {
		addDelete(blockNum, entry.Hash)
		delete(ss.blockBuffer, blockNum)
		delete(ss.bufferedHash, entry.Hash)
		ss.bufferedBytes -= int64(len(entry.Raw))
	}
	ss.blockPath.Release(blockNum)
	for _, entry := range unappliedSuffix {
		if entry.Num == blockNum || entry.Peer == peer || entry.Peer == nil || frontierInvalidated {
			addDelete(entry.Num, entry.Hash)
			ss.blockPath.Release(entry.Num)
		}
	}
	if _, recorded := seenDel[blockNum]; !recorded {
		addDelete(blockNum, tcommon.Hash{})
	}
	if peer != nil {
		for num, entry := range ss.blockBuffer {
			if entry.Peer == peer {
				delete(ss.blockBuffer, num)
				delete(ss.bufferedHash, entry.Hash)
				ss.bufferedBytes -= int64(len(entry.Raw))
				ss.blockPath.Release(num)
				addDelete(num, entry.Hash)
			}
		}
	}
	if ss.bufferedBytes < 0 {
		ss.bufferedBytes = 0
	}
	if peer != nil {
		ss.peerScheduler().RecordInvalidBlock(peer.ID(), ss.nowTime())
		if ps := ss.peers[peer.ID()]; ps != nil && ps.peer == peer {
			for h := range ps.pendingIDs {
				rej.recentHashes = append(rej.recentHashes, h)
			}
			ss.removePeerStateLocked(peer.ID(), true)
		}
	}
	// Remove bad peer's retry entries at blockNum so remaining honest peers supply canonical #blockNum.
	filtered := ss.retryList[:0]
	for _, bid := range ss.retryList {
		if bid.Num != blockNum {
			filtered = append(filtered, bid)
		}
	}
	ss.retryList = filtered
	rej.resetAndFailover = !(len(ss.peers) > 0 && !frontierInvalidated)
	ss.mu.Unlock()

	if peer != nil {
		syncLog.Warn("Disconnecting peer after invalid sync block",
			"peer", peer.ID(), "block", blockNum, "err", err)
		peer.RecordDisconnectCause(fmt.Sprintf("invalid sync block #%d: %v", blockNum, err))
		if ss.handler != nil {
			ss.handler.disconnectPeer(peer, corepb.ReasonCode_BAD_BLOCK)
			from := ss.handler.peerAdvertisedEndpoint(peer)
			ss.handler.quarantineDishonestSyncPeer(peer, from)
		} else {
			go peer.Close()
		}
	} else {
		syncLog.Warn("Purging invalid unattributed staged sync block",
			"block", blockNum, "err", err)
	}
	return rej
}

// isDeferredRecoveryPreserveLocked reports whether active staged-disk
// preservation belongs solely to ownerGen's initial startup recovery handoff
// (before dispatch clears it and with no newer preservation, stop, or pause).
// Caller must hold ss.stageDiskMu.
func (ss *SyncService) isDeferredRecoveryPreserveLocked(ownerGen uint64) bool {
	return ownerGen != 0 &&
		ss.recoveryPreserveGen == ownerGen &&
		ss.preserveEpoch == ss.recoveryPreserveEpoch &&
		!ss.stopping.Load() &&
		!ss.pause.Paused()
}

// deleteOneStagedBlockCheckedLocked removes one staged block row while holding
// leaf ss.stageDiskMu. Unresolved storage I/O errors during metadata lookup
// preserve the row and return an error so cleanup failures propagate.
// Rows protected only by an active same-generation deferred recovery handoff
// remain deletable when proven malformed or invalid; independently
// hard-preserved rows are never deleted and return an error so callers do not
// treat a skipped delete as successful removal.
func (ss *SyncService) deleteOneStagedBlockCheckedLocked(db ethdb.KeyValueStore, num uint64, expectedHash tcommon.Hash, ownerGen uint64) error {
	if db == nil || num == 0 {
		return nil
	}
	if ownerGen != 0 && ss.sessionGenAtomic.Load() != ownerGen {
		return nil
	}
	if owner, ok := ss.stagedDiskOwner[num]; ok {
		if (ownerGen != 0 && owner.sessionGen != ownerGen) || (expectedHash != (tcommon.Hash{}) && owner.hash != expectedHash) {
			return nil
		}
		if owner.preserved && !ss.isDeferredRecoveryPreserveLocked(ownerGen) {
			return fmt.Errorf("staged block #%d is hard-preserved and cannot be deleted", num)
		}
	}
	if expectedHash != (tcommon.Hash{}) {
		row, ok, readErr := rawdb.ReadSyncStagedBlockMetadata(db, num)
		if readErr != nil {
			if !syncdl.IsCorruptStagedBlockRowError(readErr) {
				return fmt.Errorf("read staged block #%d metadata: %w", num, readErr)
			}
			// Confirmed malformed/corrupt staged row: safe to delete.
		} else if !ok {
			delete(ss.stagedDiskOwner, num)
			ss.removePendingAsyncDeleteByNumLocked(num)
			return nil
		} else if row.Hash != expectedHash {
			ss.removePendingAsyncDeleteLocked(num, expectedHash)
			return nil
		}
	}
	if err := rawdb.DeleteSyncStagedBlock(db, num); err != nil {
		return fmt.Errorf("delete staged block #%d: %w", num, err)
	}
	delete(ss.stagedDiskOwner, num)
	ss.removePendingAsyncDeleteByNumLocked(num)
	return nil
}

func (ss *SyncService) deleteStagedBlocksCheckedForGen(ownerGen uint64, deletes []rawdb.SyncStagedBlockDelete) error {
	if ss == nil || ss.chain == nil || ss.chain.DB() == nil || len(deletes) == 0 {
		return nil
	}
	db := ss.chain.DB()
	ss.stageDiskMu.Lock()
	defer ss.stageDiskMu.Unlock()
	if ownerGen != 0 && ss.sessionGenAtomic.Load() != ownerGen {
		return nil
	}
	var firstErr error
	for _, del := range deletes {
		if err := ss.deleteOneStagedBlockCheckedLocked(db, del.Number, del.Hash, ownerGen); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (ss *SyncService) finalizeDeferredBadSyncRejection(rej deferredBadSyncRejection, paused bool) {
	if ss == nil || !rej.active {
		return
	}
	if ss.handler != nil && rej.peer != nil && len(rej.recentHashes) > 0 {
		ss.handler.recordRecentSyncBlocks(rej.peer, rej.recentHashes)
	}
	if rej.stale {
		return
	}
	// Coordinate generation revalidation, owned suffix deletion, full reset, and
	// disk purge atomically under ss.mu (with leaf stageDiskMu) so no replacement
	// session can be admitted before cleanup finishes and have its rows wiped.
	ss.mu.Lock()
	if (rej.batchGen != 0 && ss.sessionGen != rej.batchGen) || !ss.syncing.Load() || ss.stopping.Load() {
		ss.mu.Unlock()
		return
	}
	if delErr := ss.deleteStagedBlocksCheckedForGen(rej.batchGen, rej.stagedToDelete); delErr != nil {
		ss.pauseSyncPreservingStagedLocked(rej.peer, rej.blockNum, delErr)
		ss.mu.Unlock()
		ss.releaseImportingBlocks()
		return
	}
	if paused || ss.pause.Paused() {
		ss.stageDiskMu.Lock()
		ss.writeSyncBodiesReadyProgress()
		ss.stageDiskMu.Unlock()
		ss.mu.Unlock()
		return
	}
	if ss.chain != nil && ss.chain.CurrentBlock() != nil {
		ss.syncedTipNum = ss.chain.CurrentBlock().Number()
	}
	if !rej.resetAndFailover && len(ss.peers) > 0 {
		out := ss.fillFetchSlotsLocked(ss.nowTime())
		ss.stageDiskMu.Lock()
		ss.writeSyncBodiesReadyProgress()
		ss.stageDiskMu.Unlock()
		ss.mu.Unlock()
		ss.sendOutboundRequests(out)
		return
	}
	// sess.Finish() has already settled and committed any valid prefix, while
	// isDraining() causes doReset().DeleteStagedBodies() to skip disk cleanup;
	// purge remaining staged rows owned by rej.batchGen BEFORE releasing ss.mu
	// so a replacement session can never race the purge.
	resetErr := ss.deleteAllSyncBodiesForGen(rej.batchGen)
	if resetErr != nil {
		ss.pauseSyncPreservingStagedLocked(rej.peer, rej.blockNum, resetErr)
		ss.mu.Unlock()
		ss.releaseImportingBlocks()
		return
	}
	ss.doReset()
	ss.mu.Unlock()
	ss.releaseImportingBlocks()
	ss.tryFindSyncPeer(rej.peer)
}

func (ss *SyncService) applyImportedBatchRecord(plan syncdl.ImportedBatchRecordPlan) syncdl.ImportedBatchRecordApplyResult {
	return ss.applyImportedBatchRecordWithPending(plan, nil)
}

func (ss *SyncService) applyImportedBatchRecordWithPending(plan syncdl.ImportedBatchRecordPlan, pendingAsyncDeletes *[]rawdb.SyncStagedBlockDelete) syncdl.ImportedBatchRecordApplyResult {
	return ss.applyImportedBatchRecordWithPendingForEpoch(plan, pendingAsyncDeletes, 0, false)
}

func (ss *SyncService) applyImportedBatchRecordWithPendingForEpoch(plan syncdl.ImportedBatchRecordPlan, pendingAsyncDeletes *[]rawdb.SyncStagedBlockDelete, deleteEpoch uint64, checkDeleteEpoch bool) syncdl.ImportedBatchRecordApplyResult {
	recordResult := syncdl.ApplyImportedBatchRecordPlan(plan, syncImportedBatchRecordApplier{
		service:             ss,
		pendingAsyncDeletes: pendingAsyncDeletes,
		deleteEpoch:         deleteEpoch,
		checkDeleteEpoch:    checkDeleteEpoch,
	})
	ss.logImportedBatchRecordApplyResult(recordResult)
	return recordResult
}

type syncImportedBatchRecordApplier struct {
	service             *SyncService
	pendingAsyncDeletes *[]rawdb.SyncStagedBlockDelete
	deleteEpoch         uint64
	checkDeleteEpoch    bool
}

func (a syncImportedBatchRecordApplier) ApplyImportedBatchProgress(plan syncdl.ImportedBatchProgressPlan) syncdl.ImportedBatchProgressApplyResult {
	return syncdl.ApplyImportedBatchProgressPlan(plan, syncImportedBatchProgressApplier{
		service:             a.service,
		pendingAsyncDeletes: a.pendingAsyncDeletes,
		deleteEpoch:         a.deleteEpoch,
		checkDeleteEpoch:    a.checkDeleteEpoch,
	})
}

func (a syncImportedBatchRecordApplier) RecordImportedBatchStats(blocks int, txs int, txKinds map[string]int, elapsed time.Duration) syncdl.ImportedBatchStatsRecordResult {
	a.service.stats.AddTxKinds(txKinds)
	// RecordBlocks atomically (under stats.mu) appends the whole range's
	// counters and decides whether the window has elapsed. applyBlock hooks
	// have already contributed phase stats for the same applied range, so
	// recording the range as one unit keeps block counts and phase totals
	// aligned in the emitted sync summary.
	snap, emit := a.service.stats.RecordBlocks(
		blocks,
		txs,
		elapsed,
		time.Now(),
		tsync.StatsReportInterval,
	)
	return syncdl.ImportedBatchStatsRecordResult{Snapshot: snap, Emit: emit}
}

func (a syncImportedBatchRecordApplier) PrepareImportedBatchReport(plan syncdl.ImportedBatchProgressPlan, emit bool) syncdl.ImportedBatchReportPreparation {
	a.service.mu.Lock()
	var diag syncdl.Diagnostics
	if emit {
		diag = a.service.snapshotDiagnosticsLocked().WithImportedBatchProgressPlan(plan)
	}
	remain := a.service.estimatedRemainLocked()
	a.service.mirrorLegacyLocked()
	a.service.mu.Unlock()
	return syncdl.ImportedBatchReportPreparation{Diagnostics: diag, Remaining: remain}
}

func (a syncImportedBatchRecordApplier) ReportImportedBatchSegment(report syncdl.ImportedBatchRecordReport) {
	a.service.reportSegment(report.Snapshot, report.Diagnostics, report.Head, report.Remaining, report.Peer)
}

type syncImportedBatchProgressApplier struct {
	service             *SyncService
	pendingAsyncDeletes *[]rawdb.SyncStagedBlockDelete
	deleteEpoch         uint64
	checkDeleteEpoch    bool
}

type syncImportResumePhasePublishApplier struct {
	service     *SyncService
	deleteEpoch uint64
	checkEpoch  bool
}

func (a syncImportedBatchProgressApplier) WriteImportedSyncProgress(deletes []rawdb.SyncStagedBlockDelete, rows []rawdb.StageProgress) rawdb.SyncImportProgressWriteResult {
	if a.service != nil && a.service.pipelinedCommitDepth > 0 {
		res, _ := a.service.writeAsyncImportedSyncProgressForEpoch(deletes, rows, a.pendingAsyncDeletes, false, a.deleteEpoch, a.checkDeleteEpoch)
		return res
	}
	return a.service.writeImportedSyncProgressForEpoch(deletes, rows, a.deleteEpoch, a.checkDeleteEpoch)
}

// WriteImportedSyncProgressAndReady coalesces imported-body deletion and stage
// progress with the downstream ready state. A synchronous batch whose head is
// already published can write its next frontier; async batches defer staged
// body deletes for rows above the committed canonical head until sess.Finish()
// confirms commitment, while persisting observed stage progress and clearing
// SyncBodiesReady so uncommitted blocks are never lost on async commit failure.
func (a syncImportedBatchProgressApplier) WriteImportedSyncProgressAndReady(deletes []rawdb.SyncStagedBlockDelete, rows []rawdb.StageProgress) (rawdb.SyncImportProgressWriteResult, syncdl.StagedBodyReadyProgressRefresh, bool) {
	if a.service == nil || a.service.chain == nil || len(deletes) == 0 {
		return rawdb.SyncImportProgressWriteResult{}, syncdl.StagedBodyReadyProgressRefresh{}, false
	}
	if len(rows) == 0 && a.service.canonicalSyncDeletesCovered(deletes) {
		return rawdb.SyncImportProgressWriteResult{}, syncdl.StagedBodyReadyProgressRefresh{}, false
	}
	db := a.service.chain.ChainDB()
	if db == nil {
		return rawdb.SyncImportProgressWriteResult{}, syncdl.StagedBodyReadyProgressRefresh{}, false
	}
	if _, ok := any(db).(ethdb.Batcher); !ok {
		return rawdb.SyncImportProgressWriteResult{}, syncdl.StagedBodyReadyProgressRefresh{}, false
	}
	if a.service.pipelinedCommitDepth > 0 {
		res, ready := a.service.writeAsyncImportedSyncProgressForEpoch(deletes, rows, a.pendingAsyncDeletes, true, a.deleteEpoch, a.checkDeleteEpoch)
		return res, ready, true
	}
	head := a.service.chain.CurrentBlock()
	if head == nil {
		return rawdb.SyncImportProgressWriteResult{}, syncdl.StagedBodyReadyProgressRefresh{}, false
	}
	lastDeleted := deletes[len(deletes)-1]
	if head.Number() != lastDeleted.Number || head.Hash() != lastDeleted.Hash {
		return rawdb.SyncImportProgressWriteResult{}, syncdl.StagedBodyReadyProgressRefresh{}, false
	}
	a.service.stageDiskMu.Lock()
	defer a.service.stageDiskMu.Unlock()
	if a.checkDeleteEpoch && a.service.pendingAsyncDeleteEpoch != a.deleteEpoch {
		// Return used=true on obsolete epoch so ApplyImportedBatchProgressPlan
		// skips both the synchronous fallback writer and Ready refresh; the
		// replacement session will reconcile any committed overlap under its epoch.
		return rawdb.SyncImportProgressWriteResult{}, syncdl.StagedBodyReadyProgressRefresh{}, true
	}
	target := a.service.targetHeadNum.Load()
	if a.service.preserveStagedOnStop.Load() || a.service.pause.Paused() || a.service.stopping.Load() {
		target = 0
	}
	ready := syncdl.PlanStagedBodyReadyProgress(db, head.Number()+1, target)
	readyRow, readyOK := ready.ReadyStageProgress()
	if !readyOK {
		return rawdb.SyncImportProgressWriteResult{}, syncdl.StagedBodyReadyProgressRefresh{}, false
	}
	res := rawdb.WriteSyncImportProgressAndReadyBatch(db, deletes, rows, readyRow)
	a.service.clearAtomicImportedStagedDiskOwnersLocked(deletes, res.Deleted, res.DeleteErrors, res.ProgressError)
	return res, ready, true
}

func (ss *SyncService) splitCommittedSyncDeletes(candidates []rawdb.SyncStagedBlockDelete) (committed, uncommitted []rawdb.SyncStagedBlockDelete) {
	committed, uncommitted, _, _, _ = ss.splitSyncDeleteCandidates(candidates)
	return committed, uncommitted
}

// splitSyncDeleteCandidates classifies async delete candidates off stageDiskMu
// against one pinned even BlockChain.HeadStateSeq(). If a canonical transition
// is in progress (odd HeadStateSeq) or occurs mid-split, returns stable=false
// with all candidates kept uncommitted so temporary fork state never destructively
// retires pending/unresolved/diagnostic evidence.
func (ss *SyncService) splitSyncDeleteCandidates(candidates []rawdb.SyncStagedBlockDelete) (committed, uncommitted, nonCanonical []rawdb.SyncStagedBlockDelete, headSeq uint64, stable bool) {
	if len(candidates) == 0 {
		return nil, nil, nil, 0, true
	}
	if ss == nil || ss.chain == nil {
		return nil, candidates, nil, 0, false
	}
	headSeq = ss.chain.HeadStateSeq()
	if headSeq&1 != 0 {
		return nil, candidates, nil, 0, false
	}
	head := ss.chain.CurrentBlock()
	if head == nil || ss.chain.HeadStateSeq() != headSeq {
		return nil, candidates, nil, 0, false
	}
	headNum := head.Number()
	for _, del := range candidates {
		if del.Number <= headNum {
			canonical, ok := ss.chain.BlockIDByNumber(del.Number)
			if ss.chain.HeadStateSeq() != headSeq {
				return nil, candidates, nil, 0, false
			}
			if ok {
				if canonical.Hash == del.Hash {
					committed = append(committed, del)
				} else {
					// Non-canonical (replaced/reorged) entries at or below head on
					// a stable even generation are permanently obsolete.
					nonCanonical = append(nonCanonical, del)
				}
				continue
			}
		} else if ss.chain.HeadStateSeq() != headSeq {
			return nil, candidates, nil, 0, false
		}
		uncommitted = append(uncommitted, del)
	}
	if ss.chain.HeadStateSeq() != headSeq {
		return nil, candidates, nil, 0, false
	}
	return committed, uncommitted, nonCanonical, headSeq, true
}

func (ss *SyncService) writeAsyncImportedSyncProgress(deletes []rawdb.SyncStagedBlockDelete, rows []rawdb.StageProgress, pending *[]rawdb.SyncStagedBlockDelete, clearReady bool) (rawdb.SyncImportProgressWriteResult, syncdl.StagedBodyReadyProgressRefresh) {
	return ss.writeAsyncImportedSyncProgressForEpoch(deletes, rows, pending, clearReady, 0, false)
}

func (ss *SyncService) writeAsyncImportedSyncProgressForEpoch(deletes []rawdb.SyncStagedBlockDelete, rows []rawdb.StageProgress, pending *[]rawdb.SyncStagedBlockDelete, clearReady bool, expectedEpoch uint64, checkEpoch bool) (rawdb.SyncImportProgressWriteResult, syncdl.StagedBodyReadyProgressRefresh) {
	var result rawdb.SyncImportProgressWriteResult
	var ready syncdl.StagedBodyReadyProgressRefresh
	if ss == nil || ss.chain == nil {
		return result, ready
	}
	db := ss.chain.ChainDB()
	if db == nil {
		return result, ready
	}
	ss.stageDiskMu.Lock()
	defer ss.stageDiskMu.Unlock()
	if checkEpoch && ss.pendingAsyncDeleteEpoch != expectedEpoch {
		// A replacement session startup or full staged-body reset reconciled
		// disk and now owns stage progress, Ready, and staged deletion tracking.
		return result, ready
	}
	// Defer ALL staged-body deletes for pipelined/async sessions until
	// sess.Finish() succeeds (sessions are bounded by syncSessionRotateBlocks),
	// so an async commit failure can never lose uncommitted or unflushed blocks.
	// Reserve each deferred item in ss.pendingAsyncReserved before appending so
	// even direct callers bypassing drain selection stay strictly within the
	// unified deduplicated 8,192-entry capacity budget.
	if pending != nil && len(deletes) > 0 {
		for _, del := range deletes {
			if admitted, _ := ss.reservePendingAsyncDeleteLocked(del); admitted {
				*pending = append(*pending, del)
			} else {
				result.DeleteErrors = append(result.DeleteErrors, rawdb.SyncStagedBlockDeleteError{
					Number: del.Number,
					Hash:   del.Hash,
					Err:    fmt.Errorf("sync: pending async staged-block delete reservation backlog reached cap (%d >= %d)", ss.pendingAsyncBudgetUsedLocked(), maxPendingAsyncStagedDeletes),
				})
			}
		}
	}
	if len(rows) > 0 {
		if err := rawdb.WriteStageProgressRows(db, rows); err != nil {
			result.ProgressError = err
			return result, ready
		}
		result.ProgressRows = len(rows)
	}
	if clearReady {
		if ss.preserveStagedOnStop.Load() || ss.pause.Paused() || ss.stopping.Load() {
			ready = ss.refreshPreservedSyncBodiesReadyProgressLocked()
		} else if err := rawdb.DeleteStageProgress(db, rawdb.StageSyncBodiesReady); err != nil {
			ready.DeleteError = err
		} else {
			ready.Deleted = true
		}
	}
	return result, ready
}

func (ss *SyncService) hasPendingAsyncDeletes() bool {
	if ss == nil {
		return false
	}
	ss.stageDiskMu.Lock()
	has := ss.pendingAsyncDeleteCount > 0
	ss.stageDiskMu.Unlock()
	return has
}

func (ss *SyncService) pendingAsyncDeletesCount() int {
	if ss == nil {
		return 0
	}
	ss.stageDiskMu.Lock()
	n := ss.pendingAsyncDeleteCount
	ss.stageDiskMu.Unlock()
	return n
}

// pendingAsyncBudgetUsedLocked returns the unified deduplicated capacity
// consumed across shared ss.pendingAsyncDeletes, private drain reservations
// (ss.pendingAsyncReserved), and active in-progress selection slot reserve.
// Caller must hold ss.stageDiskMu.
func (ss *SyncService) pendingAsyncBudgetUsedLocked() int {
	return ss.pendingAsyncDeleteCount + ss.pendingAsyncReservedUnique + ss.pendingAsyncDrainSlotReserve
}

func (ss *SyncService) hasPendingAsyncDeleteLocked(num uint64, hash tcommon.Hash) bool {
	if hashes := ss.pendingAsyncDeletes[num]; hashes != nil {
		_, exists := hashes[hash]
		return exists
	}
	return false
}

func (ss *SyncService) hasPendingAsyncReservedLocked(num uint64, hash tcommon.Hash) bool {
	if hashes := ss.pendingAsyncReserved[num]; hashes != nil {
		_, exists := hashes[hash]
		return exists
	}
	return false
}

func (ss *SyncService) reservePendingAsyncDeleteLocked(del rawdb.SyncStagedBlockDelete) (bool, bool) {
	if ss.hasPendingAsyncReservedLocked(del.Number, del.Hash) {
		return true, false
	}
	alreadyShared := ss.hasPendingAsyncDeleteLocked(del.Number, del.Hash)
	if !alreadyShared && ss.pendingAsyncBudgetUsedLocked() >= maxPendingAsyncStagedDeletes {
		return false, true
	}
	if ss.pendingAsyncReserved == nil {
		ss.pendingAsyncReserved = make(map[uint64]map[tcommon.Hash]struct{}, 1)
	}
	hashes := ss.pendingAsyncReserved[del.Number]
	if hashes == nil {
		hashes = make(map[tcommon.Hash]struct{}, 1)
		ss.pendingAsyncReserved[del.Number] = hashes
	}
	hashes[del.Hash] = struct{}{}
	if !alreadyShared {
		ss.pendingAsyncReservedUnique++
	}
	return true, false
}

func (ss *SyncService) clearPendingAsyncReservedLocked() {
	clear(ss.pendingAsyncReserved)
	ss.pendingAsyncReservedUnique = 0
	ss.pendingAsyncDrainSlotReserve = 0
}

// pendingAsyncDeleteCountWithLocked returns the exact deduplicated count of
// ss.pendingAsyncDeletes union ss.pendingAsyncReserved union extra plus any
// active selection slot reservation. Caller must hold ss.stageDiskMu.
func (ss *SyncService) pendingAsyncDeleteCountWithLocked(extra []rawdb.SyncStagedBlockDelete) int {
	total := ss.pendingAsyncBudgetUsedLocked()
	if len(extra) == 0 {
		return total
	}
	var seenExtra map[uint64]map[tcommon.Hash]struct{}
	for _, item := range extra {
		if ss.hasPendingAsyncDeleteLocked(item.Number, item.Hash) || ss.hasPendingAsyncReservedLocked(item.Number, item.Hash) {
			continue
		}
		if seenExtra == nil {
			seenExtra = make(map[uint64]map[tcommon.Hash]struct{})
		}
		if hashes := seenExtra[item.Number]; hashes != nil {
			if _, dup := hashes[item.Hash]; dup {
				continue
			}
			hashes[item.Hash] = struct{}{}
		} else {
			seenExtra[item.Number] = map[tcommon.Hash]struct{}{item.Hash: {}}
		}
		total++
	}
	return total
}

// tryEnqueuePendingAsyncDeleteLocked admits a single delete candidate into
// ss.pendingAsyncDeletes while strictly enforcing maxPendingAsyncStagedDeletes
// across the unified shared + private-reserved budget. Existing shared keys
// and already-reserved private drain keys consume 0 net new slots and return
// (true, false); genuinely new keys beyond cap are rejected without modifying
// the map and return (false, true). Caller must hold ss.stageDiskMu.
func (ss *SyncService) tryEnqueuePendingAsyncDeleteLocked(del rawdb.SyncStagedBlockDelete) (bool, bool) {
	if ss.hasPendingAsyncDeleteLocked(del.Number, del.Hash) {
		return true, false
	}
	wasReserved := ss.hasPendingAsyncReservedLocked(del.Number, del.Hash)
	if !wasReserved && ss.pendingAsyncBudgetUsedLocked() >= maxPendingAsyncStagedDeletes {
		return false, true
	}
	if ss.pendingAsyncDeletes == nil {
		ss.pendingAsyncDeletes = make(map[uint64]map[tcommon.Hash]struct{}, 1)
	}
	hashes := ss.pendingAsyncDeletes[del.Number]
	if hashes == nil {
		hashes = make(map[tcommon.Hash]struct{}, 1)
		ss.pendingAsyncDeletes[del.Number] = hashes
	}
	hashes[del.Hash] = struct{}{}
	ss.pendingAsyncDeleteCount++
	if wasReserved && ss.pendingAsyncReservedUnique > 0 {
		ss.pendingAsyncReservedUnique--
	}
	return true, false
}

func (ss *SyncService) mergePendingAsyncDeletesLocked(items []rawdb.SyncStagedBlockDelete) {
	for _, item := range items {
		_, _ = ss.tryEnqueuePendingAsyncDeleteLocked(item)
	}
}

func (ss *SyncService) removePendingAsyncDeleteLocked(num uint64, hash tcommon.Hash) {
	if len(ss.pendingAsyncDeletes) > 0 {
		if hashes, ok := ss.pendingAsyncDeletes[num]; ok {
			if hash == (tcommon.Hash{}) {
				for h := range hashes {
					if ss.hasPendingAsyncReservedLocked(num, h) {
						ss.pendingAsyncReservedUnique++
					}
				}
				ss.pendingAsyncDeleteCount -= len(hashes)
				delete(ss.pendingAsyncDeletes, num)
			} else if _, exists := hashes[hash]; exists {
				delete(hashes, hash)
				ss.pendingAsyncDeleteCount--
				if ss.hasPendingAsyncReservedLocked(num, hash) {
					ss.pendingAsyncReservedUnique++
				}
				if len(hashes) == 0 {
					delete(ss.pendingAsyncDeletes, num)
				}
			}
		}
	}
	ss.removeUnresolvedHandoffDeleteLocked(num, hash)
	ss.removeOrdinaryPruneRetryLocked(num, hash)
	ss.removeSupersededPendingDeleteLocked(num, hash)
}

func (ss *SyncService) removePendingAsyncDeleteByNumLocked(num uint64) {
	if len(ss.pendingAsyncDeletes) > 0 {
		if hashes, ok := ss.pendingAsyncDeletes[num]; ok {
			for h := range hashes {
				if ss.hasPendingAsyncReservedLocked(num, h) {
					ss.pendingAsyncReservedUnique++
				}
			}
			ss.pendingAsyncDeleteCount -= len(hashes)
			delete(ss.pendingAsyncDeletes, num)
		}
	}
	ss.removeUnresolvedHandoffDeleteLocked(num, tcommon.Hash{})
	ss.removeOrdinaryPruneRetryLocked(num, tcommon.Hash{})
	ss.removeSupersededPendingDeleteLocked(num, tcommon.Hash{})
}

func (ss *SyncService) removePendingAsyncDeletesThroughLocked(head uint64) {
	if len(ss.pendingAsyncDeletes) > 0 {
		for num, hashes := range ss.pendingAsyncDeletes {
			if num <= head {
				for h := range hashes {
					if ss.hasPendingAsyncReservedLocked(num, h) {
						ss.pendingAsyncReservedUnique++
					}
				}
				ss.pendingAsyncDeleteCount -= len(hashes)
				delete(ss.pendingAsyncDeletes, num)
			}
		}
	}
	if len(ss.unresolvedHandoffDeletes) > 0 {
		for num, hashes := range ss.unresolvedHandoffDeletes {
			if num <= head {
				ss.unresolvedHandoffDeleteCount -= len(hashes)
				delete(ss.unresolvedHandoffDeletes, num)
			}
		}
	}
	if len(ss.ordinaryPruneRetries) > 0 {
		for num := range ss.ordinaryPruneRetries {
			if num <= head {
				delete(ss.ordinaryPruneRetries, num)
			}
		}
	}
	if len(ss.supersededPendingDeletes) > 0 {
		for num := range ss.supersededPendingDeletes {
			if num <= head {
				delete(ss.supersededPendingDeletes, num)
			}
		}
	}
}

func (ss *SyncService) removePendingAsyncDeletesFromLocked(from uint64) {
	if len(ss.pendingAsyncDeletes) > 0 {
		for num, hashes := range ss.pendingAsyncDeletes {
			if num >= from {
				for h := range hashes {
					if ss.hasPendingAsyncReservedLocked(num, h) {
						ss.pendingAsyncReservedUnique++
					}
				}
				ss.pendingAsyncDeleteCount -= len(hashes)
				delete(ss.pendingAsyncDeletes, num)
			}
		}
	}
	if len(ss.unresolvedHandoffDeletes) > 0 {
		for num, hashes := range ss.unresolvedHandoffDeletes {
			if num >= from {
				ss.unresolvedHandoffDeleteCount -= len(hashes)
				delete(ss.unresolvedHandoffDeletes, num)
			}
		}
	}
	if len(ss.ordinaryPruneRetries) > 0 {
		for num := range ss.ordinaryPruneRetries {
			if num >= from {
				delete(ss.ordinaryPruneRetries, num)
			}
		}
	}
	if len(ss.supersededPendingDeletes) > 0 {
		for num := range ss.supersededPendingDeletes {
			if num >= from {
				delete(ss.supersededPendingDeletes, num)
			}
		}
	}
}

func (ss *SyncService) markSupersededPendingDeleteLocked(del rawdb.SyncStagedBlockDelete) {
	if del.Number == 0 {
		return
	}
	ss.removeOrdinaryPruneRetryLocked(del.Number, del.Hash)
	if !ss.hasPendingAsyncDeleteLocked(del.Number, del.Hash) {
		return
	}
	if ss.supersededPendingDeletes == nil {
		ss.supersededPendingDeletes = make(map[uint64]map[tcommon.Hash]struct{})
	}
	hashes := ss.supersededPendingDeletes[del.Number]
	if hashes == nil {
		hashes = make(map[tcommon.Hash]struct{}, 1)
		ss.supersededPendingDeletes[del.Number] = hashes
	}
	hashes[del.Hash] = struct{}{}
}

func (ss *SyncService) hasSupersededPendingDeleteLocked(num uint64, hash tcommon.Hash) bool {
	if hashes := ss.supersededPendingDeletes[num]; hashes != nil {
		_, exists := hashes[hash]
		return exists
	}
	return false
}

func (ss *SyncService) isProtectedFromOrdinaryStaleDeleteLocked(num uint64, hash tcommon.Hash) bool {
	return ss.hasUnresolvedHandoffDeleteLocked(num, hash) ||
		ss.hasSupersededPendingDeleteLocked(num, hash) ||
		ss.hasHandoffUnresolvedDiagLocked(num, hash)
}

func (ss *SyncService) removeSupersededPendingDeleteLocked(num uint64, hash tcommon.Hash) {
	if len(ss.supersededPendingDeletes) == 0 {
		return
	}
	hashes, ok := ss.supersededPendingDeletes[num]
	if !ok {
		return
	}
	if hash == (tcommon.Hash{}) {
		delete(ss.supersededPendingDeletes, num)
		return
	}
	delete(hashes, hash)
	if len(hashes) == 0 {
		delete(ss.supersededPendingDeletes, num)
	}
}

func (ss *SyncService) markOrdinaryPruneRetryLocked(del rawdb.SyncStagedBlockDelete) {
	if del.Number == 0 || !ss.hasPendingAsyncDeleteLocked(del.Number, del.Hash) ||
		ss.hasSupersededPendingDeleteLocked(del.Number, del.Hash) ||
		ss.hasSupersededUnresolvedHandoffDeleteLocked(del.Number, del.Hash) ||
		ss.hasHandoffUnresolvedDiagLocked(del.Number, del.Hash) {
		return
	}
	if ss.ordinaryPruneRetries == nil {
		ss.ordinaryPruneRetries = make(map[uint64]map[tcommon.Hash]struct{})
	}
	hashes := ss.ordinaryPruneRetries[del.Number]
	if hashes == nil {
		hashes = make(map[tcommon.Hash]struct{}, 1)
		ss.ordinaryPruneRetries[del.Number] = hashes
	}
	hashes[del.Hash] = struct{}{}
}

func (ss *SyncService) hasOrdinaryPruneRetryLocked(num uint64, hash tcommon.Hash) bool {
	if hashes := ss.ordinaryPruneRetries[num]; hashes != nil {
		_, exists := hashes[hash]
		return exists
	}
	return false
}

func (ss *SyncService) removeOrdinaryPruneRetryLocked(num uint64, hash tcommon.Hash) {
	if len(ss.ordinaryPruneRetries) == 0 {
		return
	}
	hashes, ok := ss.ordinaryPruneRetries[num]
	if !ok {
		return
	}
	if hash == (tcommon.Hash{}) {
		delete(ss.ordinaryPruneRetries, num)
		return
	}
	delete(hashes, hash)
	if len(hashes) == 0 {
		delete(ss.ordinaryPruneRetries, num)
	}
}

func (ss *SyncService) putHandoffProvenTargetLocked(num uint64, hash tcommon.Hash) {
	if num == 0 || hash == (tcommon.Hash{}) {
		return
	}
	if existingDeferred, ok := ss.handoffDeferredTargets[num]; ok {
		if existingDeferred == hash {
			return
		}
		delete(ss.handoffDeferredTargets, num)
	}
	if ss.handoffProvenTargets == nil {
		ss.handoffProvenTargets = make(map[uint64]tcommon.Hash)
	}
	if _, exists := ss.handoffProvenTargets[num]; exists {
		ss.handoffProvenTargets[num] = hash
		return
	}
	if len(ss.handoffProvenTargets) >= maxPendingAsyncStagedDeletes {
		var minNum uint64
		for existingNum := range ss.handoffProvenTargets {
			if minNum == 0 || existingNum < minNum {
				minNum = existingNum
			}
		}
		if minNum == 0 || num <= minNum {
			return
		}
		delete(ss.handoffProvenTargets, minNum)
	}
	ss.handoffProvenTargets[num] = hash
}

func (ss *SyncService) putHandoffDeferredTargetLocked(num uint64, hash tcommon.Hash) {
	if num == 0 || hash == (tcommon.Hash{}) {
		return
	}
	if ss.handoffDeferredTargets == nil {
		ss.handoffDeferredTargets = make(map[uint64]tcommon.Hash)
	}
	if _, exists := ss.handoffDeferredTargets[num]; exists {
		ss.handoffDeferredTargets[num] = hash
		return
	}
	if len(ss.handoffDeferredTargets) >= maxPendingAsyncStagedDeletes {
		var minNum uint64
		for existingNum := range ss.handoffDeferredTargets {
			if minNum == 0 || existingNum < minNum {
				minNum = existingNum
			}
		}
		if minNum == 0 || num <= minNum {
			return
		}
		delete(ss.handoffDeferredTargets, minNum)
	}
	ss.handoffDeferredTargets[num] = hash
}

func (ss *SyncService) snapshotHandoffDeferredTargetsLocked() []rawdb.SyncStagedBlockDelete {
	if len(ss.handoffDeferredTargets) == 0 {
		return nil
	}
	snap := make([]rawdb.SyncStagedBlockDelete, 0, len(ss.handoffDeferredTargets))
	for num, hash := range ss.handoffDeferredTargets {
		if num > 0 && hash != (tcommon.Hash{}) {
			snap = append(snap, rawdb.SyncStagedBlockDelete{Number: num, Hash: hash})
		}
	}
	return snap
}

func (ss *SyncService) deferExhaustedHandoffTargetLocked(num uint64, hash tcommon.Hash) bool {
	if num == 0 || hash == (tcommon.Hash{}) || len(ss.handoffProvenTargets) == 0 {
		return false
	}
	nextNum, nextHash, ok := ss.popHighestHandoffProvenTargetLocked()
	if !ok {
		return false
	}
	ss.putHandoffDeferredTargetLocked(num, hash)
	ss.handoffCommittedNum = nextNum
	ss.handoffCommittedHash = nextHash
	ss.handoffInconclusiveRetries = 0
	ss.handoffBlockRetries = 0
	ss.handoffReconcileNeeded = true
	return true
}

func (ss *SyncService) popHighestHandoffProvenTargetLocked() (uint64, tcommon.Hash, bool) {
	if len(ss.handoffProvenTargets) == 0 {
		return 0, tcommon.Hash{}, false
	}
	var maxNum uint64
	var maxHash tcommon.Hash
	for num, hash := range ss.handoffProvenTargets {
		if hash == (tcommon.Hash{}) {
			delete(ss.handoffProvenTargets, num)
			continue
		}
		if num > maxNum {
			maxNum = num
			maxHash = hash
		}
	}
	if maxNum == 0 {
		return 0, tcommon.Hash{}, false
	}
	delete(ss.handoffProvenTargets, maxNum)
	return maxNum, maxHash, true
}

func (ss *SyncService) snapshotHandoffProvenTargetsLocked() []rawdb.SyncStagedBlockDelete {
	if len(ss.handoffProvenTargets) == 0 {
		return nil
	}
	snap := make([]rawdb.SyncStagedBlockDelete, 0, len(ss.handoffProvenTargets))
	for num, hash := range ss.handoffProvenTargets {
		if num > 0 && hash != (tcommon.Hash{}) {
			snap = append(snap, rawdb.SyncStagedBlockDelete{Number: num, Hash: hash})
		}
	}
	return snap
}

func (ss *SyncService) recordHandoffTargetLocked(num uint64, hash tcommon.Hash) {
	if num == 0 || hash == (tcommon.Hash{}) {
		return
	}
	if existingDeferred, ok := ss.handoffDeferredTargets[num]; ok {
		if existingDeferred == hash {
			// Already deferred after exhausting its blocking allowance in this
			// epoch; keep it parked until replacement startup revalidates it so
			// lower proven targets are not ping-ponged back behind it.
			return
		}
		delete(ss.handoffDeferredTargets, num)
	}
	switch {
	case num > ss.handoffCommittedNum:
		if ss.handoffCommittedNum > 0 && ss.handoffCommittedHash != (tcommon.Hash{}) {
			ss.putHandoffProvenTargetLocked(ss.handoffCommittedNum, ss.handoffCommittedHash)
		}
		delete(ss.handoffProvenTargets, num)
		ss.handoffCommittedNum = num
		ss.handoffCommittedHash = hash
		ss.handoffInconclusiveRetries = 0
		ss.handoffBlockRetries = 0
	case num == ss.handoffCommittedNum:
		// Allow newly validated canonical evidence at the same height to replace
		// a conflicting branch hash (resetting retry counters) instead of dropping it.
		if ss.handoffCommittedHash != hash {
			ss.handoffCommittedHash = hash
			ss.handoffInconclusiveRetries = 0
			ss.handoffBlockRetries = 0
		}
		delete(ss.handoffProvenTargets, num)
	default:
		// Retain proven superseded targets strictly below an active higher target
		// in bounded handoffProvenTargets until higher reconciliation succeeds.
		ss.putHandoffProvenTargetLocked(num, hash)
	}
}

func (ss *SyncService) retireHandoffTargetLocked(clearFlag bool, clearExact bool, targetNum uint64, targetHash tcommon.Hash) bool {
	ss.handoffCommittedNum = 0
	ss.handoffCommittedHash = tcommon.Hash{}
	ss.handoffInconclusiveRetries = 0
	ss.handoffBlockRetries = 0
	if clearExact {
		ss.clearSupersededDiagAttributionExactLocked(targetNum, targetHash)
	}
	if nextNum, nextHash, ok := ss.popHighestHandoffProvenTargetLocked(); ok {
		ss.handoffCommittedNum = nextNum
		ss.handoffCommittedHash = nextHash
		ss.handoffReconcileNeeded = true
		return true
	} else if clearFlag && len(ss.handoffUnresolvedDiag) == 0 && !ss.handoffRepairSyncRowsNeeded {
		ss.handoffReconcileNeeded = false
	}
	return false
}

func (ss *SyncService) completeReconciledHandoffTargetLocked(targetNum uint64) {
	ss.handoffCommittedNum = 0
	ss.handoffCommittedHash = tcommon.Hash{}
	ss.handoffInconclusiveRetries = 0
	ss.handoffBlockRetries = 0
	for num := range ss.handoffProvenTargets {
		if num <= targetNum {
			delete(ss.handoffProvenTargets, num)
		}
	}
	for num := range ss.handoffDeferredTargets {
		if num <= targetNum {
			delete(ss.handoffDeferredTargets, num)
		}
	}
	if nextNum, nextHash, ok := ss.popHighestHandoffProvenTargetLocked(); ok {
		ss.handoffCommittedNum = nextNum
		ss.handoffCommittedHash = nextHash
	}
	ss.pruneHandoffUnresolvedDiagThroughLocked(targetNum)
	ss.clearSupersededDiagAttributionThroughLocked(targetNum)
	if ss.handoffCommittedNum == 0 && len(ss.handoffProvenTargets) == 0 && len(ss.handoffUnresolvedDiag) == 0 && !ss.handoffRepairSyncRowsNeeded {
		ss.handoffReconcileNeeded = false
	}
}

func (ss *SyncService) hasSupersededUnresolvedHandoffDeleteLocked(num uint64, hash tcommon.Hash) bool {
	if len(ss.unresolvedHandoffDeletes) == 0 {
		return false
	}
	if hashes := ss.unresolvedHandoffDeletes[num]; hashes != nil {
		return hashes[hash]
	}
	return false
}

func (ss *SyncService) markUnresolvedHandoffDeleteLocked(del rawdb.SyncStagedBlockDelete, fromSupersededImport bool) {
	if del.Number == 0 {
		return
	}
	if fromSupersededImport {
		// Superseded-import provenance takes strict precedence over ordinary-prune
		// retry provenance so mixed-provenance identities never trigger noncanonical
		// disk deletion, even across intervening metadata/batch delete retries.
		ss.markSupersededPendingDeleteLocked(del)
	}
	if ss.unresolvedHandoffDeletes == nil {
		ss.unresolvedHandoffDeletes = make(map[uint64]map[tcommon.Hash]bool)
	}
	hashes := ss.unresolvedHandoffDeletes[del.Number]
	if hashes == nil {
		if ss.unresolvedHandoffDeleteCount >= maxPendingAsyncStagedDeletes {
			return
		}
		hashes = make(map[tcommon.Hash]bool, 1)
		ss.unresolvedHandoffDeletes[del.Number] = hashes
	}
	if prev, exists := hashes[del.Hash]; exists {
		if fromSupersededImport && !prev {
			hashes[del.Hash] = true
		}
		return
	}
	if ss.unresolvedHandoffDeleteCount >= maxPendingAsyncStagedDeletes {
		return
	}
	hashes[del.Hash] = fromSupersededImport
	ss.unresolvedHandoffDeleteCount++
}

func (ss *SyncService) hasUnresolvedHandoffDeleteLocked(num uint64, hash tcommon.Hash) bool {
	if len(ss.unresolvedHandoffDeletes) == 0 {
		return false
	}
	hashes, ok := ss.unresolvedHandoffDeletes[num]
	if !ok {
		return false
	}
	if hash == (tcommon.Hash{}) {
		return len(hashes) > 0
	}
	_, exists := hashes[hash]
	return exists
}

func (ss *SyncService) takeUnresolvedHandoffDeleteLocked(num uint64, hash tcommon.Hash) (bool, bool) {
	if len(ss.unresolvedHandoffDeletes) == 0 {
		return false, false
	}
	hashes, ok := ss.unresolvedHandoffDeletes[num]
	if !ok {
		return false, false
	}
	fromSuperseded, exists := hashes[hash]
	if !exists {
		return false, false
	}
	delete(hashes, hash)
	ss.unresolvedHandoffDeleteCount--
	if len(hashes) == 0 {
		delete(ss.unresolvedHandoffDeletes, num)
	}
	return true, fromSuperseded
}

func (ss *SyncService) removeUnresolvedHandoffDeleteLocked(num uint64, hash tcommon.Hash) {
	if len(ss.unresolvedHandoffDeletes) == 0 {
		return
	}
	hashes, ok := ss.unresolvedHandoffDeletes[num]
	if !ok {
		return
	}
	if hash == (tcommon.Hash{}) {
		ss.unresolvedHandoffDeleteCount -= len(hashes)
		delete(ss.unresolvedHandoffDeletes, num)
		return
	}
	if _, exists := hashes[hash]; exists {
		delete(hashes, hash)
		ss.unresolvedHandoffDeleteCount--
		if len(hashes) == 0 {
			delete(ss.unresolvedHandoffDeletes, num)
		}
	}
}

func (ss *SyncService) clearUnresolvedHandoffDeletesLocked() {
	clear(ss.unresolvedHandoffDeletes)
	ss.unresolvedHandoffDeleteCount = 0
}

func (ss *SyncService) clearSupersededDiagAttributionExactLocked(num uint64, hash tcommon.Hash) {
	if num == 0 || len(ss.unresolvedHandoffDeletes) == 0 {
		return
	}
	hashes, ok := ss.unresolvedHandoffDeletes[num]
	if !ok {
		return
	}
	if fromSup, exists := hashes[hash]; exists && fromSup {
		hashes[hash] = false
	}
}

func (ss *SyncService) clearSupersededDiagAttributionThroughLocked(maxNum uint64) {
	if maxNum == 0 || len(ss.unresolvedHandoffDeletes) == 0 {
		return
	}
	for num, hashes := range ss.unresolvedHandoffDeletes {
		if num <= maxNum {
			for h, fromSup := range hashes {
				if fromSup {
					hashes[h] = false
				}
			}
		}
	}
}

func (ss *SyncService) hasHandoffUnresolvedDiagLocked(num uint64, hash tcommon.Hash) bool {
	if num == 0 || len(ss.handoffUnresolvedDiag) == 0 {
		return false
	}
	existing, ok := ss.handoffUnresolvedDiag[num]
	return ok && (hash == (tcommon.Hash{}) || existing == hash)
}

func (ss *SyncService) recordHandoffUnresolvedDiagLocked(num uint64, hash tcommon.Hash) {
	if num == 0 || hash == (tcommon.Hash{}) {
		return
	}
	ss.markSupersededPendingDeleteLocked(rawdb.SyncStagedBlockDelete{Number: num, Hash: hash})
	if (num == ss.handoffCommittedNum && hash == ss.handoffCommittedHash) ||
		ss.handoffProvenTargets[num] == hash ||
		ss.handoffDeferredTargets[num] == hash {
		return
	}
	if ss.handoffUnresolvedDiag == nil {
		ss.handoffUnresolvedDiag = make(map[uint64]tcommon.Hash)
	}
	if existing, exists := ss.handoffUnresolvedDiag[num]; exists {
		if existing != hash {
			ss.handoffUnresolvedDiag[num] = hash
			ss.handoffUnresolvedDiagBlockRetries = 0
		}
		return
	}
	if len(ss.handoffUnresolvedDiag) >= maxPendingAsyncStagedDeletes {
		var minNum uint64
		for existingNum := range ss.handoffUnresolvedDiag {
			if minNum == 0 || existingNum < minNum {
				minNum = existingNum
			}
		}
		if minNum == 0 || num <= minNum {
			return
		}
		delete(ss.handoffUnresolvedDiag, minNum)
	}
	ss.handoffUnresolvedDiag[num] = hash
	ss.handoffUnresolvedDiagBlockRetries = 0
}

func (ss *SyncService) takeHandoffUnresolvedDiagLocked(num uint64, hash tcommon.Hash) bool {
	if len(ss.handoffUnresolvedDiag) == 0 {
		return false
	}
	if existing, ok := ss.handoffUnresolvedDiag[num]; ok && (hash == (tcommon.Hash{}) || existing == hash) {
		delete(ss.handoffUnresolvedDiag, num)
		if len(ss.handoffUnresolvedDiag) == 0 {
			ss.handoffUnresolvedDiagBlockRetries = 0
		}
		return true
	}
	return false
}

func (ss *SyncService) pruneHandoffUnresolvedDiagThroughLocked(maxNum uint64) {
	if maxNum == 0 || len(ss.handoffUnresolvedDiag) == 0 {
		return
	}
	for num := range ss.handoffUnresolvedDiag {
		if num <= maxNum {
			delete(ss.handoffUnresolvedDiag, num)
		}
	}
	if len(ss.handoffUnresolvedDiag) == 0 {
		ss.handoffUnresolvedDiagBlockRetries = 0
	}
}

func (ss *SyncService) snapshotHandoffUnresolvedDiagLocked() []rawdb.SyncStagedBlockDelete {
	if len(ss.handoffUnresolvedDiag) == 0 {
		return nil
	}
	out := make([]rawdb.SyncStagedBlockDelete, 0, len(ss.handoffUnresolvedDiag))
	for num, hash := range ss.handoffUnresolvedDiag {
		out = append(out, rawdb.SyncStagedBlockDelete{Number: num, Hash: hash})
	}
	return out
}

func (ss *SyncService) snapshotPendingAsyncDeletesLocked() []rawdb.SyncStagedBlockDelete {
	if ss.pendingAsyncDeleteCount <= 0 {
		return nil
	}
	out := make([]rawdb.SyncStagedBlockDelete, 0, ss.pendingAsyncDeleteCount)
	for num, hashes := range ss.pendingAsyncDeletes {
		for hash := range hashes {
			out = append(out, rawdb.SyncStagedBlockDelete{Number: num, Hash: hash})
		}
	}
	slices.SortFunc(out, func(a, b rawdb.SyncStagedBlockDelete) int {
		if c := cmp.Compare(a.Number, b.Number); c != 0 {
			return c
		}
		for i := range a.Hash {
			if c := cmp.Compare(a.Hash[i], b.Hash[i]); c != 0 {
				return c
			}
		}
		return 0
	})
	return out
}

func (ss *SyncService) flushPendingAsyncStagedDeletes(pending *[]rawdb.SyncStagedBlockDelete, refreshReady bool) bool {
	paused, _ := ss.flushPendingAsyncStagedDeletesForEpoch(pending, refreshReady, 0, false)
	return paused
}

func (ss *SyncService) flushPendingAsyncStagedDeletesForEpoch(pending *[]rawdb.SyncStagedBlockDelete, refreshReady bool, expectedEpoch uint64, checkEpoch bool) (bool, bool) {
	if ss == nil || ss.chain == nil {
		return false, false
	}
	db := ss.chain.ChainDB()
	if db == nil {
		return false, false
	}
	if hook := ss.testBeforeFlushAsyncDeletes.Load(); hook != nil && *hook != nil {
		(*hook)()
	}
	if afterHook := ss.testAfterFlushAsyncDeletes.Load(); afterHook != nil && *afterHook != nil {
		defer (*afterHook)()
	}
	ss.stageDiskMu.Lock()
	if checkEpoch && ss.pendingAsyncDeleteEpoch != expectedEpoch {
		// A replacement session startup or full staged-body reset reconciled disk
		// before this delayed drain even entered its first flush; drop obsolete
		// local candidates and skip Ready refresh immediately.
		if pending != nil {
			*pending = nil
		}
		ss.stageDiskMu.Unlock()
		return false, true
	}
	var localPending []rawdb.SyncStagedBlockDelete
	if pending != nil && len(*pending) > 0 {
		localPending = *pending
		*pending = nil
	}
	if ss.pendingAsyncDeleteCount == 0 && len(localPending) == 0 {
		if pending != nil {
			ss.clearPendingAsyncReservedLocked()
		}
		if refreshReady {
			ss.writeSyncBodiesReadyProgress()
		}
		ss.stageDiskMu.Unlock()
		return false, false
	}
	startEpoch := ss.pendingAsyncDeleteEpoch
	// Convert drain-reserved localPending directly into ss.pendingAsyncDeletes
	// (0 net new slots for pre-reserved items) and keep ALL in-flight split
	// candidates bounded strictly by maxPendingAsyncStagedDeletes (<= 8,192).
	// Unreserved local overflow (if any direct caller bypassed drain selection)
	// is NOT appended to combined; it is retried after committed deletions free
	// capacity or triggers preserving pause.
	var localOverflow []rawdb.SyncStagedBlockDelete
	for _, item := range localPending {
		if admitted, capHit := ss.tryEnqueuePendingAsyncDeleteLocked(item); !admitted && capHit {
			localOverflow = append(localOverflow, item)
		}
	}
	if pending != nil {
		ss.clearPendingAsyncReservedLocked()
	}
	combined := ss.snapshotPendingAsyncDeletesLocked()
	ss.testLastSplitCombinedLen.Store(int64(len(combined)))
	ss.stageDiskMu.Unlock()

	committed, uncommitted, nonCanonical, splitHeadSeq, splitStable := ss.splitSyncDeleteCandidates(combined)
	if hook := ss.testAfterSplitAsyncDeletes.Load(); hook != nil && *hook != nil {
		(*hook)()
	}

	var (
		overflow            bool
		overflowCount       int
		sampleNum           uint64
		rearmForHandoff     bool
		rearmForUnstableGen bool
		unstableSplit       bool
	)
	ss.stageDiskMu.Lock()
	if ss.pendingAsyncDeleteEpoch != startEpoch {
		// A replacement session startup or full staged-body reset reconciled disk
		// while we were off stageDiskMu; abandon this obsolete flush before
		// touching committed rows, retry maps, Ready progress, or overflow state.
		ss.stageDiskMu.Unlock()
		return false, true
	}
	if !splitStable || (ss.chain != nil && ss.chain.HeadStateSeq() != splitHeadSeq) {
		// Canonical head was odd or transitioned during split or lock handoff:
		// never retire nonCanonical, delete committed rows, or consume
		// unresolved/diagnostic evidence from temporary or mixed fork state.
		unstableSplit = true
		committed = nil
		nonCanonical = nil
		uncommitted = combined
		if ss.syncing.Load() && !ss.stopping.Load() && !ss.pause.Paused() {
			rearmForUnstableGen = true
		}
	}
	var ordinaryNonCanonDeletes []rawdb.SyncStagedBlockDelete
	for _, del := range nonCanonical {
		if ss.hasOrdinaryPruneRetryLocked(del.Number, del.Hash) &&
			!ss.hasSupersededPendingDeleteLocked(del.Number, del.Hash) &&
			!ss.hasSupersededUnresolvedHandoffDeleteLocked(del.Number, del.Hash) &&
			!ss.hasHandoffUnresolvedDiagLocked(del.Number, del.Hash) {
			// Ordinary stale-prune retry for a competing hash at or below head:
			// route through hash-verified staged-row deletion without promoting
			// sync diagnostics (never dropping the stale disk cleanup obligation).
			// Superseded-import provenance takes strict precedence and retires
			// noncanonical candidates without touching disk.
			ordinaryNonCanonDeletes = append(ordinaryNonCanonDeletes, del)
			continue
		}
		ss.removePendingAsyncDeleteLocked(del.Number, del.Hash)
		ss.takeHandoffUnresolvedDiagLocked(del.Number, del.Hash)
	}
	var verifiedDeletes []rawdb.SyncStagedBlockDelete
	var retryLater []rawdb.SyncStagedBlockDelete
	var promotedCandidates []rawdb.SyncStagedBlockDelete
	if len(committed) > 0 || len(ordinaryNonCanonDeletes) > 0 {
		verifiedDeletes = make([]rawdb.SyncStagedBlockDelete, 0, len(committed)+len(ordinaryNonCanonDeletes))
		currentGen := ss.sessionGenAtomic.Load()
		hardPreserving := (ss.preserveStagedOnStop.Load() || ss.pause.Paused() || ss.stopping.Load()) &&
			!ss.isDeferredRecoveryPreserveLocked(currentGen)
		processDeleteCandidate := func(del rawdb.SyncStagedBlockDelete, allowDiagPromote bool) {
			existed, fromSuperseded := ss.takeUnresolvedHandoffDeleteLocked(del.Number, del.Hash)
			inUnresolvedDiag := ss.takeHandoffUnresolvedDiagLocked(del.Number, del.Hash)
			if allowDiagPromote && ((existed && fromSuperseded) || inUnresolvedDiag) {
				promotedCandidates = append(promotedCandidates, del)
			}
			if hardPreserving {
				// Hard preservation is active (pause/stop/preserve without an
				// active same-generation deferred recovery handoff): protect
				// both owned and unowned committed rows uniformly and retire
				// from pending delete backlog.
				ss.removePendingAsyncDeleteLocked(del.Number, del.Hash)
				return
			}
			owner, hasOwner := ss.stagedDiskOwner[del.Number]
			if hasOwner {
				if owner.hash != del.Hash {
					// Another block hash now owns this height: retire stale candidate
					// without touching disk or the replacement's ownership.
					ss.removePendingAsyncDeleteLocked(del.Number, del.Hash)
					return
				}
				if owner.preserved && !ss.isDeferredRecoveryPreserveLocked(currentGen) {
					// Hard-preserved owned row: do not delete while hard preservation is active.
					ss.removePendingAsyncDeleteLocked(del.Number, del.Hash)
					return
				}
			}
			row, ok, readErr := rawdb.ReadSyncStagedBlockMetadata(db, del.Number)
			if readErr != nil {
				// Unresolved metadata read error: keep candidate for retry without deleting.
				retryLater = append(retryLater, del)
				return
			}
			if !ok {
				// Already absent on disk: retire candidate and clear matching owner.
				if hasOwner && owner.hash == del.Hash {
					delete(ss.stagedDiskOwner, del.Number)
				}
				ss.removePendingAsyncDeleteLocked(del.Number, del.Hash)
				return
			}
			if row.Hash != del.Hash {
				// Disk holds a conflicting staged block at this height: retire stale
				// candidate without deleting the replacement row!
				ss.removePendingAsyncDeleteLocked(del.Number, del.Hash)
				return
			}
			verifiedDeletes = append(verifiedDeletes, del)
		}
		for _, del := range committed {
			processDeleteCandidate(del, true)
		}
		for _, del := range ordinaryNonCanonDeletes {
			processDeleteCandidate(del, false)
		}
	}
	if len(promotedCandidates) > 0 {
		for _, cand := range promotedCandidates {
			ss.recordHandoffTargetLocked(cand.Number, cand.Hash)
		}
		if !ss.stopping.Load() && !ss.pause.Paused() {
			ss.handoffReconcileNeeded = true
			rearmForHandoff = ss.syncing.Load()
		}
	}
	if len(verifiedDeletes) > 0 {
		delRes := rawdb.DeleteSyncStagedBlockBatch(db, verifiedDeletes)
		ss.clearPartialDeletedStagedDiskOwnersLocked(verifiedDeletes, delRes.Deleted, delRes.Errors)
		if len(delRes.Errors) > 0 {
			for _, deleteErr := range delRes.Errors {
				syncLog.Warn("Delete committed async sync staged block failed", "number", deleteErr.Number, "hash", deleteErr.Hash, "err", deleteErr.Err)
			}
			if delRes.Deleted == 0 {
				retryLater = append(retryLater, verifiedDeletes...)
			} else {
				failedNums := make(map[uint64]struct{}, len(delRes.Errors))
				for _, deleteErr := range delRes.Errors {
					failedNums[deleteErr.Number] = struct{}{}
				}
				for _, del := range verifiedDeletes {
					if _, failed := failedNums[del.Number]; failed {
						retryLater = append(retryLater, del)
					}
				}
			}
		}
	}
	// ss.pendingAsyncDeletes remained populated during the split; any existing
	// uncommitted/retryLater item consumes 0 new slots, while any localOverflow
	// item that still could not be deleted attempts to take freed capacity or
	// triggers overflow pause.
	var overflowItems []rawdb.SyncStagedBlockDelete
	capOverflow := false
	for _, del := range uncommitted {
		if admitted, capHit := ss.tryEnqueuePendingAsyncDeleteLocked(del); !admitted && capHit {
			capOverflow = true
			overflowItems = append(overflowItems, del)
			ss.removeUnresolvedHandoffDeleteLocked(del.Number, del.Hash)
			if sampleNum == 0 || del.Number < sampleNum {
				sampleNum = del.Number
			}
		}
	}
	for _, del := range retryLater {
		if admitted, capHit := ss.tryEnqueuePendingAsyncDeleteLocked(del); !admitted && capHit {
			capOverflow = true
			overflowItems = append(overflowItems, del)
			if sampleNum == 0 || del.Number < sampleNum {
				sampleNum = del.Number
			}
		}
	}
	for _, del := range localOverflow {
		if admitted, capHit := ss.tryEnqueuePendingAsyncDeleteLocked(del); !admitted && capHit {
			capOverflow = true
			overflowItems = append(overflowItems, del)
			if sampleNum == 0 || del.Number < sampleNum {
				sampleNum = del.Number
			}
		} else if admitted && ss.syncing.Load() && !ss.stopping.Load() && !ss.pause.Paused() {
			rearmForHandoff = true
		}
	}
	if capOverflow || (!unstableSplit && ss.pendingAsyncDeleteCount >= maxPendingAsyncStagedDeletes) {
		overflow = true
		overflowCount = ss.pendingAsyncBudgetUsedLocked()
		for num := range ss.pendingAsyncDeletes {
			if sampleNum == 0 || num < sampleNum {
				sampleNum = num
			}
		}
	}
	if refreshReady && !overflow {
		ss.writeSyncBodiesReadyProgress()
	}
	ss.stageDiskMu.Unlock()

	if !overflow {
		if rearmForHandoff {
			ss.wakeDrainLoop()
		} else if rearmForUnstableGen {
			curSeq := uint64(0)
			if ss.chain != nil {
				curSeq = ss.chain.HeadStateSeq()
			}
			if curSeq&1 == 0 && curSeq != splitHeadSeq {
				ss.wakeDrainLoop()
			} else {
				ss.scheduleDelayedDrainRetry()
			}
		}
	}

	if overflow {
		if hook := ss.testBeforeOverflowPauseLock.Load(); hook != nil && *hook != nil {
			(*hook)()
		}
		// Revalidate backlog under ss.mu -> stageDiskMu before pausing so an old
		// drain cannot pause a healthy replacement session that already cleaned up.
		// If capacity freed in the same epoch, re-admit any rejected localOverflow
		// items so no uncommitted/retryLater delete is silently dropped.
		rearmAfterReadmit := false
		ss.mu.Lock()
		ss.stageDiskMu.Lock()
		stillOver := false
		if ss.pendingAsyncDeleteEpoch == startEpoch {
			readmitCapHit := false
			for _, del := range overflowItems {
				if admitted, capHit := ss.tryEnqueuePendingAsyncDeleteLocked(del); !admitted && capHit {
					readmitCapHit = true
					if sampleNum == 0 || del.Number < sampleNum {
						sampleNum = del.Number
					}
				} else if admitted {
					rearmAfterReadmit = true
				}
			}
			stillOver = readmitCapHit || (!unstableSplit && ss.pendingAsyncDeleteCount >= maxPendingAsyncStagedDeletes)
			if stillOver {
				overflowCount = ss.pendingAsyncBudgetUsedLocked()
				if sampleNum == 0 {
					for num := range ss.pendingAsyncDeletes {
						if sampleNum == 0 || num < sampleNum {
							sampleNum = num
						}
					}
				}
			}
		}
		ss.stageDiskMu.Unlock()
		if stillOver && !ss.stopping.Load() && !ss.pause.Paused() {
			ss.pauseSyncPreservingStagedLocked(nil, sampleNum, fmt.Errorf("sync: pending async staged-block delete backlog reached cap (%d >= %d)", overflowCount, maxPendingAsyncStagedDeletes))
			ss.mu.Unlock()
			return true, false
		}
		if rearmAfterReadmit && ss.syncing.Load() && !ss.stopping.Load() && !ss.pause.Paused() {
			ss.mu.Unlock()
			if unstableSplit {
				ss.scheduleDelayedDrainRetry()
			} else {
				ss.wakeDrainLoop()
			}
			return false, false
		}
		ss.mu.Unlock()
	}
	return false, false
}

func (a syncImportedBatchProgressApplier) RefreshSyncBodiesReady() syncdl.StagedBodyReadyProgressRefresh {
	a.service.stageDiskMu.Lock()
	defer a.service.stageDiskMu.Unlock()
	if a.checkDeleteEpoch && a.service.pendingAsyncDeleteEpoch != a.deleteEpoch {
		return syncdl.StagedBodyReadyProgressRefresh{}
	}
	return a.service.writeSyncBodiesReadyProgress()
}

func (a syncImportResumePhasePublishApplier) ReadStageProgress(stage rawdb.StageID) (rawdb.StageProgress, bool, error) {
	if a.service == nil || a.service.chain == nil {
		return rawdb.StageProgress{}, false, fmt.Errorf("sync: cannot read resume phase progress without service or chain")
	}
	db := a.service.chain.BufferedDB()
	if db == nil {
		return rawdb.StageProgress{}, false, fmt.Errorf("sync: cannot read resume phase progress without database")
	}
	return rawdb.ReadStageProgressRow(db, stage)
}

func (a syncImportResumePhasePublishApplier) ReadCanonicalHash(number uint64) (tcommon.Hash, bool) {
	if a.service == nil || a.service.chain == nil {
		return tcommon.Hash{}, false
	}
	id, ok := a.service.chain.BlockIDByNumber(number)
	if !ok {
		return tcommon.Hash{}, false
	}
	return id.Hash, true
}

func (a syncImportResumePhasePublishApplier) WriteResumePhaseProgress(rows []rawdb.StageProgress) error {
	if a.service == nil || a.service.chain == nil {
		return fmt.Errorf("sync: cannot publish resume phase progress without service or chain")
	}
	db := a.service.chain.DB()
	if db == nil {
		return fmt.Errorf("sync: cannot publish resume phase progress without database")
	}
	a.service.stageDiskMu.Lock()
	defer a.service.stageDiskMu.Unlock()
	if a.checkEpoch && a.service.pendingAsyncDeleteEpoch != a.deleteEpoch {
		return nil
	}
	return rawdb.WriteStageProgressRows(db, rows)
}

func (ss *SyncService) writeStageProgress(stage rawdb.StageID, blockNum uint64, blockHash tcommon.Hash, hasHash bool) {
	if ss == nil || ss.chain == nil {
		return
	}
	db := ss.chain.DB()
	if db == nil {
		return
	}
	var err error
	if hasHash {
		err = rawdb.WriteStageProgressWithHash(db, stage, blockNum, blockHash)
	} else {
		err = rawdb.WriteStageProgress(db, stage, blockNum)
	}
	if err != nil {
		syncLog.Warn("Persist sync stage progress failed", "stage", stage, "block", blockNum, "err", err)
	}
}

func (ss *SyncService) canonicalSyncDeletesCovered(deletes []rawdb.SyncStagedBlockDelete) bool {
	if ss == nil || ss.chain == nil || len(deletes) == 0 {
		return false
	}
	for _, del := range deletes {
		id, ok := ss.chain.BlockIDByNumber(del.Number)
		if !ok || id.Hash != del.Hash {
			return false
		}
	}
	return true
}

// clearAtomicImportedStagedDiskOwnersLocked removes stagedDiskOwner records
// only when an atomic import batch committed every requested delete without error.
// Must be called with stageDiskMu held.
func (ss *SyncService) clearAtomicImportedStagedDiskOwnersLocked(deletes []rawdb.SyncStagedBlockDelete, deleted int, deleteErrors []rawdb.SyncStagedBlockDeleteError, progressErr error) {
	if progressErr != nil || len(deleteErrors) > 0 || deleted != len(deletes) || len(deletes) == 0 {
		return
	}
	for _, del := range deletes {
		if owner, ok := ss.stagedDiskOwner[del.Number]; ok && (del.Hash == (tcommon.Hash{}) || owner.hash == del.Hash) {
			delete(ss.stagedDiskOwner, del.Number)
		}
		ss.removePendingAsyncDeleteLocked(del.Number, del.Hash)
	}
}

// clearPartialDeletedStagedDiskOwnersLocked removes stagedDiskOwner records
// only for deletes that actually succeeded in a partial-success delete path.
// Must be called with stageDiskMu held.
func (ss *SyncService) clearPartialDeletedStagedDiskOwnersLocked(deletes []rawdb.SyncStagedBlockDelete, deleted int, deleteErrors []rawdb.SyncStagedBlockDeleteError) {
	if deleted == 0 || len(deletes) == 0 {
		return
	}
	var failed map[uint64]struct{}
	if len(deleteErrors) > 0 {
		failed = make(map[uint64]struct{}, len(deleteErrors))
		for _, de := range deleteErrors {
			failed[de.Number] = struct{}{}
		}
	}
	for _, del := range deletes {
		if _, isFailed := failed[del.Number]; isFailed {
			continue
		}
		if owner, ok := ss.stagedDiskOwner[del.Number]; ok && (del.Hash == (tcommon.Hash{}) || owner.hash == del.Hash) {
			delete(ss.stagedDiskOwner, del.Number)
		}
		ss.removePendingAsyncDeleteLocked(del.Number, del.Hash)
	}
}

func (ss *SyncService) writeImportedSyncProgress(deletes []rawdb.SyncStagedBlockDelete, rows []rawdb.StageProgress) rawdb.SyncImportProgressWriteResult {
	return ss.writeImportedSyncProgressForEpoch(deletes, rows, 0, false)
}

func (ss *SyncService) writeImportedSyncProgressForEpoch(deletes []rawdb.SyncStagedBlockDelete, rows []rawdb.StageProgress, expectedEpoch uint64, checkEpoch bool) rawdb.SyncImportProgressWriteResult {
	if (len(deletes) == 0 && len(rows) == 0) || ss == nil || ss.chain == nil {
		return rawdb.SyncImportProgressWriteResult{}
	}
	db := ss.chain.ChainDB()
	if db == nil {
		return rawdb.SyncImportProgressWriteResult{}
	}
	// Evaluate canonical coverage OFF stageDiskMu so BlockIDByNumber -> Block.Hash()
	// never acquires hashMu while leaf lock stageDiskMu is held.
	deletesOnlyCovered := len(rows) == 0 && len(deletes) > 0 && ss.canonicalSyncDeletesCovered(deletes)
	ss.stageDiskMu.Lock()
	defer ss.stageDiskMu.Unlock()
	if checkEpoch && ss.pendingAsyncDeleteEpoch != expectedEpoch {
		// A replacement session startup or full staged-body reset reconciled
		// disk; abandon this obsolete synchronous progress/delete write so the
		// replacement session's staged rows and Ready marker remain intact.
		return rawdb.SyncImportProgressWriteResult{}
	}
	if deletesOnlyCovered {
		delRes := rawdb.DeleteSyncStagedBlockBatch(db, deletes)
		ss.clearPartialDeletedStagedDiskOwnersLocked(deletes, delRes.Deleted, delRes.Errors)
		return rawdb.SyncImportProgressWriteResult{
			Deleted:      delRes.Deleted,
			DeleteErrors: delRes.Errors,
		}
	}
	res := rawdb.WriteSyncImportProgressBatch(db, deletes, rows)
	if _, isBatcher := any(db).(ethdb.Batcher); isBatcher {
		ss.clearAtomicImportedStagedDiskOwnersLocked(deletes, res.Deleted, res.DeleteErrors, res.ProgressError)
	} else if res.ProgressError == nil {
		ss.clearPartialDeletedStagedDiskOwnersLocked(deletes, res.Deleted, res.DeleteErrors)
	}
	return res
}

func (ss *SyncService) logImportedBatchProgressApplyResult(result syncdl.ImportedBatchProgressApplyResult) {
	for _, unknown := range result.UnknownSteps {
		syncLog.Warn("Unknown imported batch progress step", "step", unknown)
	}
	if !result.HasWriteResult {
		return
	}
	for _, deleteErr := range result.WriteResult.DeleteErrors {
		syncLog.Warn("Delete sync staged block failed", "number", deleteErr.Number, "hash", deleteErr.Hash, "err", deleteErr.Err)
	}
	if result.WriteResult.ProgressError != nil {
		syncLog.Warn("Persist sync stage progress rows failed", "rows", result.WriteProgressRows, "err", result.WriteResult.ProgressError)
	}
}

func (ss *SyncService) logImportedBatchRecordApplyResult(result syncdl.ImportedBatchRecordApplyResult) {
	for _, unknown := range result.UnknownSteps {
		syncLog.Warn("Unknown imported batch record step", "step", unknown)
	}
	ss.logImportedBatchProgressApplyResult(result.ProgressApply)
}

func (ss *SyncService) stageSyncBody(block *types.Block, raw []byte) syncdl.StagedBodyAcceptance {
	if block == nil {
		return syncdl.StagedBodyAcceptance{Write: rawdb.SyncStagedBlockWriteResult{
			StageError: fmt.Errorf("sync: cannot stage fetched block without service, chain, or block"),
		}}
	}
	return ss.stageSyncBodyID(block.ID(), block, raw)
}

// settleStagedWriteLocked returns true when a local error prevents
// admission. Keep recoverable failures off the sticky pause path.
func (ss *SyncService) settleStagedWriteLocked(ps *syncPeerState, id types.BlockID, stageResult syncdl.StagedBodyAcceptance) bool {
	ss.requeueCorruptStagedRowLocked(stageResult)
	if stageResult.Failed() {
		if ss.blockPath[id.Num] == id.Hash {
			ss.blockPath.Release(id.Num)
		}
		if hook := ss.testBeforeStagePauseLocked.Load(); hook != nil && *hook != nil {
			(*hook)()
		}
		if ss.retryableStageError(stageResult.FailureError()) {
			ss.retryList = append(ss.retryList, id)
			if ps != nil && ps.peer != nil && ss.peers[ps.peer.ID()] == ps {
				ss.armPeerDelayTimerLocked(ps, minFetchRequestInterval)
			}

			return true
		}
		if syncdl.IsCorruptStagedBlockRowError(stageResult.Ready.Refresh.Frontier.Error) {
			ss.pauseSyncLocked(nil, id.Num, stageResult.FailureError())
		} else {
			ss.pauseSyncPreservingStagedLocked(nil, id.Num, stageResult.FailureError())
		}

		return true
	}
	return false
}

func (ss *SyncService) retryableStageError(err error) bool {
	var temp interface{ Temporary() bool }
	return err != nil && (ss.backpressureHolding() || errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EINTR) || errors.Is(err, syscall.EAGAIN) || (errors.As(err, &temp) && temp.Temporary()))
}

// The ready scan may have pruned a corrupt row beyond the block just
// received. Recover its ID only from a live inventory, never the corrupt row.
func (ss *SyncService) requeueCorruptStagedRowLocked(result syncdl.StagedBodyAcceptance) {
	f := result.Ready.Refresh.Frontier
	if f.ErrorAt == 0 || f.Error != nil || result.Failed() {
		return
	}
	for _, ps := range ss.peers {
		for hash := range ps.advertisedHashes {
			if binary.BigEndian.Uint64(hash[:8]) != f.ErrorAt {
				continue
			}
			bid := types.BlockID{Hash: hash, Num: f.ErrorAt}
			if !ss.hasBlockOrRequestLocked(bid) {
				ss.retryList = append(ss.retryList, bid)
			}
			return
		}
	}
}

// stageSyncBodyRawLocked persists an already-materialized raw block body under
// service-level leaf lock stageDiskMu using AcceptStagedBodyRaw exclusively
// (never accepting a *types.Block or acquiring Block.hashMu).
func (ss *SyncService) stageSyncBodyRawLocked(id types.BlockID, raw []byte) syncdl.StagedBodyAcceptance {
	if ss == nil || ss.chain == nil || len(raw) == 0 || id.Hash == (tcommon.Hash{}) {
		return syncdl.StagedBodyAcceptance{Write: rawdb.SyncStagedBlockWriteResult{
			Number:     id.Num,
			Hash:       id.Hash,
			StageError: fmt.Errorf("sync: cannot stage fetched block without service, chain, hash, or raw body"),
		}}
	}
	db := ss.chain.DB()
	if db == nil {
		return syncdl.StagedBodyAcceptance{Write: rawdb.SyncStagedBlockWriteResult{
			Number:     id.Num,
			Hash:       id.Hash,
			StageError: fmt.Errorf("sync: cannot stage fetched block without database"),
		}}
	}
	head := ss.chain.CurrentBlock()
	if head == nil {
		return syncdl.StagedBodyAcceptance{Write: rawdb.SyncStagedBlockWriteResult{
			Number:     id.Num,
			Hash:       id.Hash,
			StageError: fmt.Errorf("sync: cannot stage fetched block without current head"),
		}}
	}
	if hook := ss.testStageBodyHook.Load(); hook != nil && *hook != nil {
		(*hook)(id.Num)
	}
	result := syncdl.AcceptStagedBodyRaw(db, id, raw, head.Number()+1, ss.targetHeadNum.Load())
	// Retry a failed idempotent write once before giving up the disk lock.
	if (result.Write.StageError != nil || ss.retryableStageError(result.FailureError())) && !ss.stopping.Load() && !ss.backpressureHolding() {
		result = syncdl.AcceptStagedBodyRaw(db, id, raw, head.Number()+1, ss.targetHeadNum.Load())
	}
	if result.Write.StageError != nil {
		syncLog.Warn("Persist sync staged block failed", "number", id.Num, "hash", id.Hash, "err", result.Write.StageError)
		return result
	}
	if result.Write.ProgressReadError != nil {
		syncLog.Warn("Read sync bodies stage progress failed", "err", result.Write.ProgressReadError)
	}
	if result.Write.ProgressWriteError != nil {
		syncLog.Warn("Persist sync stage progress failed", "stage", rawdb.StageSyncBodies, "block", result.Write.Number, "err", result.Write.ProgressWriteError)
	}
	if result.Ready.Refreshed {
		ss.logSyncBodiesReadyRefresh(result.Ready.Refresh)
	}
	return result
}

func (ss *SyncService) stageSyncBodyID(id types.BlockID, block *types.Block, raw []byte) syncdl.StagedBodyAcceptance {
	if block == nil {
		return ss.stageSyncBodyRawLocked(id, raw)
	}
	if ss == nil || ss.chain == nil {
		return syncdl.StagedBodyAcceptance{Write: rawdb.SyncStagedBlockWriteResult{
			StageError: fmt.Errorf("sync: cannot stage fetched block without service, chain, or body"),
		}}
	}
	db := ss.chain.DB()
	if db == nil {
		return syncdl.StagedBodyAcceptance{Write: rawdb.SyncStagedBlockWriteResult{
			StageError: fmt.Errorf("sync: cannot stage fetched block without database"),
		}}
	}
	head := ss.chain.CurrentBlock()
	if head == nil {
		return syncdl.StagedBodyAcceptance{Write: rawdb.SyncStagedBlockWriteResult{
			StageError: fmt.Errorf("sync: cannot stage fetched block without current head"),
		}}
	}
	if hook := ss.testStageBodyHook.Load(); hook != nil && *hook != nil {
		(*hook)(id.Num)
	}
	result := syncdl.AcceptStagedBody(db, block, raw, head.Number()+1, ss.targetHeadNum.Load())
	if result.Write.StageError != nil {
		syncLog.Warn("Persist sync staged block failed", "number", id.Num, "hash", id.Hash, "err", result.Write.StageError)
		return result
	}
	if result.Write.ProgressReadError != nil {
		syncLog.Warn("Read sync bodies stage progress failed", "err", result.Write.ProgressReadError)
	}
	if result.Write.ProgressWriteError != nil {
		syncLog.Warn("Persist sync stage progress failed", "stage", rawdb.StageSyncBodies, "block", result.Write.Number, "err", result.Write.ProgressWriteError)
	}
	if result.Ready.Refreshed {
		ss.logSyncBodiesReadyRefresh(result.Ready.Refresh)
	}
	return result
}

func (ss *SyncService) writeSyncBodiesReadyProgress() syncdl.StagedBodyReadyProgressRefresh {
	return ss.writeSyncBodiesReadyProgressWithTarget(ss.targetHeadNum.Load())
}

func (ss *SyncService) writeSyncBodiesReadyProgressWithTarget(target uint64) syncdl.StagedBodyReadyProgressRefresh {
	if ss == nil || ss.chain == nil {
		return syncdl.StagedBodyReadyProgressRefresh{}
	}
	if ss.preserveStagedOnStop.Load() || ss.pause.Paused() {
		return ss.refreshPreservedSyncBodiesReadyProgressLocked()
	}
	db := ss.chain.DB()
	if db == nil {
		return syncdl.StagedBodyReadyProgressRefresh{}
	}
	head := ss.chain.CurrentBlock()
	if head == nil {
		return syncdl.StagedBodyReadyProgressRefresh{}
	}
	plan := syncdl.PlanStagedBodyReadyProgress(db, head.Number()+1, target)
	if plan.Deleted && !plan.Failed() {
		if _, hadRow, err := rawdb.ReadStageProgressRow(db, rawdb.StageSyncBodiesReady); err == nil && !hadRow {
			plan.Deleted = false
			return plan
		}
	}
	refresh := syncdl.RefreshStagedBodyReadyProgress(db, head.Number()+1, target)
	ss.logSyncBodiesReadyRefresh(refresh)
	return refresh
}

// refreshStartupSyncBodiesReadyProgressLocked runs the uncapped non-destructive
// startup Ready refresh (caller holds ss.stageDiskMu). When the uncapped scan
// encounters a confirmed corrupt staged row beyond a bounded restore window
// (e.g. --sync.stop-at=5 with corrupt #6, or valid #1..#100 with corrupt #101),
// it safely prunes the confirmed corrupt tail and publishes the verified prefix
// frontier; transient non-corrupt storage I/O errors remain strictly
// non-destructive and fail-closed.
func (ss *SyncService) refreshStartupSyncBodiesReadyProgressLocked() syncdl.StagedBodyReadyProgressRefresh {
	return ss.refreshStartupSyncBodiesReadyProgressForHeadSeqLocked(0, false)
}

func (ss *SyncService) refreshStartupSyncBodiesReadyProgressForHeadSeqLocked(expectedHeadSeq uint64, checkHeadSeq bool) syncdl.StagedBodyReadyProgressRefresh {
	plan := ss.refreshPreservedSyncBodiesReadyProgressForHeadSeqLocked(expectedHeadSeq, checkHeadSeq)
	if plan.WriteError != nil || plan.DeleteError != nil || plan.Frontier.Error == nil || !syncdl.IsCorruptStagedBlockRowError(plan.Frontier.Error) {
		return plan
	}
	if ss == nil || ss.chain == nil {
		return plan
	}
	if checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
		plan.DeleteError = errStartupHeadSeqDrifted
		return plan
	}
	db := ss.chain.DB()
	if db == nil {
		return plan
	}
	pruneDB := db
	if checkHeadSeq {
		pruneDB = &headSeqGuardDB{KeyValueStore: db, chain: ss.chain, expectedHeadSeq: expectedHeadSeq}
	}
	pruneRes, pruneErr := rawdb.PruneSyncStagedBlocksFrom(
		pruneDB,
		plan.Frontier.ErrorAt,
		plan.Frontier.Number,
		plan.Frontier.Hash,
		plan.Frontier.Have,
	)
	if pruneErr != nil {
		syncLog.Warn("Prune confirmed corrupt sync staged block tail failed", "from", plan.Frontier.ErrorAt, "err", pruneErr)
		plan.DeleteError = pruneErr
		return plan
	}
	for num := range ss.stagedDiskOwner {
		if num >= plan.Frontier.ErrorAt {
			delete(ss.stagedDiskOwner, num)
		}
	}
	ss.removePendingAsyncDeletesFromLocked(plan.Frontier.ErrorAt)
	if pruneRes.Deleted > 0 {
		ss.startupPruned += pruneRes.Deleted
	}
	if checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
		plan.DeleteError = errStartupHeadSeqDrifted
		return plan
	}
	return ss.refreshPreservedSyncBodiesReadyProgressForHeadSeqLocked(expectedHeadSeq, checkHeadSeq)
}

// refreshPreservedSyncBodiesReadyProgressLocked performs a single-scan,
// non-destructive uncapped StageSyncBodiesReady refresh for preserved
// stop-height and startup recovery (caller holds ss.stageDiskMu). On any scan
// read error, it never deletes or downgrades an existing valid hash-bound
// frontier, and skips redundant writes when the existing row already matches.
func (ss *SyncService) refreshPreservedSyncBodiesReadyProgressLocked() syncdl.StagedBodyReadyProgressRefresh {
	return ss.refreshPreservedSyncBodiesReadyProgressForHeadSeqLocked(0, false)
}

func (ss *SyncService) refreshPreservedSyncBodiesReadyProgressForHeadSeqLocked(expectedHeadSeq uint64, checkHeadSeq bool) syncdl.StagedBodyReadyProgressRefresh {
	if ss == nil || ss.chain == nil {
		return syncdl.StagedBodyReadyProgressRefresh{}
	}
	if checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
		return syncdl.StagedBodyReadyProgressRefresh{WriteError: errStartupHeadSeqDrifted}
	}
	db := ss.chain.DB()
	if db == nil {
		return syncdl.StagedBodyReadyProgressRefresh{}
	}
	head := ss.chain.CurrentBlock()
	if head == nil {
		return syncdl.StagedBodyReadyProgressRefresh{}
	}
	if checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
		return syncdl.StagedBodyReadyProgressRefresh{WriteError: errStartupHeadSeqDrifted}
	}
	writeDB := db
	if checkHeadSeq {
		writeDB = &headSeqGuardDB{KeyValueStore: db, chain: ss.chain, expectedHeadSeq: expectedHeadSeq}
	}
	plan := syncdl.PlanStagedBodyReadyProgress(db, head.Number()+1, 0)
	existing, hasExisting, readExistingErr := rawdb.ReadStageProgressRow(db, rawdb.StageSyncBodiesReady)
	existingValid := readExistingErr == nil && hasExisting && existing.HasBlockHash && existing.BlockNum > head.Number()
	if checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
		plan.WriteError = errStartupHeadSeqDrifted
		return plan
	}
	if plan.Frontier.Error != nil {
		if plan.Frontier.Have && readExistingErr == nil && (!existingValid || plan.Frontier.Number > existing.BlockNum) {
			plan.WriteError = rawdb.WriteStageProgressWithHash(writeDB, rawdb.StageSyncBodiesReady, plan.Frontier.Number, plan.Frontier.Hash)
		}
		ss.logSyncBodiesReadyRefresh(plan)
		return plan
	}
	if plan.Updated {
		if existingValid && existing.BlockNum == plan.Frontier.Number && existing.BlockHash == plan.Frontier.Hash {
			plan.Updated = false
			return plan
		}
		plan.WriteError = rawdb.WriteStageProgressWithHash(writeDB, rawdb.StageSyncBodiesReady, plan.Frontier.Number, plan.Frontier.Hash)
		if plan.WriteError == nil && checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
			plan.WriteError = errStartupHeadSeqDrifted
		}
		ss.logSyncBodiesReadyRefresh(plan)
		return plan
	}
	if plan.Deleted {
		if readExistingErr == nil && !hasExisting {
			plan.Deleted = false
			return plan
		}
		plan.DeleteError = rawdb.DeleteStageProgress(writeDB, rawdb.StageSyncBodiesReady)
		if plan.DeleteError == nil && checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
			plan.DeleteError = errStartupHeadSeqDrifted
		}
		ss.logSyncBodiesReadyRefresh(plan)
	}
	return plan
}

func (ss *SyncService) logSyncBodiesReadyRefresh(refresh syncdl.StagedBodyReadyProgressRefresh) {
	if refresh.Frontier.Error != nil {
		syncLog.Warn("Read sync staged block for ready progress failed", "number", refresh.Frontier.ErrorAt, "err", refresh.Frontier.Error)
	}
	if refresh.DeleteError != nil {
		syncLog.Warn("Delete sync bodies ready stage progress failed", "err", refresh.DeleteError)
	}
	if refresh.WriteError != nil {
		syncLog.Warn("Persist sync bodies ready stage progress failed", "block", refresh.Frontier.Number, "hash", refresh.Frontier.Hash, "err", refresh.WriteError)
	}
}

func (ss *SyncService) deleteImportedSyncBodiesThrough(head uint64) syncdl.ImportedStagedBodyCleanup {
	return ss.deleteImportedSyncBodiesThroughForHeadSeq(head, 0, false)
}

func (ss *SyncService) deleteImportedSyncBodiesThroughForHeadSeq(head uint64, expectedHeadSeq uint64, checkHeadSeq bool) syncdl.ImportedStagedBodyCleanup {
	if ss == nil || ss.chain == nil {
		return syncdl.ImportedStagedBodyCleanup{}
	}
	db := ss.chain.DB()
	if db == nil {
		return syncdl.ImportedStagedBodyCleanup{}
	}
	current := ss.chain.CurrentBlock()
	if current == nil {
		return syncdl.ImportedStagedBodyCleanup{}
	}
	ss.stageDiskMu.Lock()
	var result syncdl.ImportedStagedBodyCleanup
	if checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
		result.DeleteError = errStartupHeadSeqDrifted
		ss.stageDiskMu.Unlock()
		return result
	}
	delDB := db
	if checkHeadSeq {
		delDB = &headSeqGuardDB{KeyValueStore: db, chain: ss.chain, expectedHeadSeq: expectedHeadSeq}
	}
	result.Deleted, result.DeleteError = rawdb.DeleteSyncStagedBlocksThrough(delDB, head)
	if result.DeleteError == nil {
		for num := range ss.stagedDiskOwner {
			if num <= head {
				delete(ss.stagedDiskOwner, num)
			}
		}
		ss.removePendingAsyncDeletesThroughLocked(head)
		if checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
			result.DeleteError = errStartupHeadSeqDrifted
		} else {
			// DeleteImportedBodies runs BEFORE RestoreStagedBodies raises targetHeadNum
			// above head; use uncapped non-destructive refresh so a stale targetHeadNum
			// or transient metadata read error never wipes a valid persisted Ready row.
			result.Ready = ss.refreshPreservedSyncBodiesReadyProgressForHeadSeqLocked(expectedHeadSeq, checkHeadSeq)
		}
	}
	ss.stageDiskMu.Unlock()
	if result.DeleteError != nil {
		syncLog.Warn("Delete imported sync staged blocks failed", "head", head, "err", result.DeleteError)
		return result
	}
	return result
}

func (ss *SyncService) deleteStaleSyncBodiesFromDiskLocked(blockNum uint64, lastRestoredNum uint64, lastRestoredHash tcommon.Hash, haveLastRestored bool) syncdl.StagedBodyTailPrune {
	return ss.deleteStaleSyncBodiesFromDiskForHeadSeqLocked(blockNum, lastRestoredNum, lastRestoredHash, haveLastRestored, 0, false)
}

func (ss *SyncService) deleteStaleSyncBodiesFromDiskForHeadSeqLocked(blockNum uint64, lastRestoredNum uint64, lastRestoredHash tcommon.Hash, haveLastRestored bool, expectedHeadSeq uint64, checkHeadSeq bool) syncdl.StagedBodyTailPrune {
	if ss == nil || ss.chain == nil {
		return syncdl.StagedBodyTailPrune{}
	}
	db := ss.chain.DB()
	if db == nil {
		return syncdl.StagedBodyTailPrune{}
	}
	head := ss.chain.CurrentBlock()
	if head == nil {
		return syncdl.StagedBodyTailPrune{}
	}
	// Caller (restoreSyncStagedBodiesForHeadSeqLocked) already holds ss.mu and ss.stageDiskMu.
	var result syncdl.StagedBodyTailPrune
	if checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
		result.PruneError = errStartupHeadSeqDrifted
		return result
	}
	pruneDB := db
	if checkHeadSeq {
		pruneDB = &headSeqGuardDB{KeyValueStore: db, chain: ss.chain, expectedHeadSeq: expectedHeadSeq}
	}
	result.Prune, result.PruneError = rawdb.PruneSyncStagedBlocksFrom(pruneDB, blockNum, lastRestoredNum, lastRestoredHash, haveLastRestored)
	if result.PruneError != nil {
		syncLog.Warn("Prune stale sync staged blocks failed", "from", blockNum, "err", result.PruneError)
		return result
	}
	for num := range ss.stagedDiskOwner {
		if num >= blockNum {
			delete(ss.stagedDiskOwner, num)
		}
	}
	ss.removePendingAsyncDeletesFromLocked(blockNum)
	if checkHeadSeq && ss.chain.HeadStateSeq() != expectedHeadSeq {
		result.PruneError = errStartupHeadSeqDrifted
		return result
	}
	result.Ready = ss.refreshPreservedSyncBodiesReadyProgressForHeadSeqLocked(expectedHeadSeq, checkHeadSeq)
	if result.Prune.Deleted > 0 {
		ss.startupPruned += result.Prune.Deleted
		if result.Prune.RewoundProgress {
			syncLog.Debug("Deleted stale sync staged block tail", "from", blockNum, "count", result.Prune.Deleted, "rewoundTo", result.Prune.RewindBlock)
			return result
		}
		syncLog.Debug("Deleted stale sync staged block tail", "from", blockNum, "count", result.Prune.Deleted)
	}
	return result
}

func (ss *SyncService) deleteAllSyncBodies() {
	_ = ss.deleteAllSyncBodiesForGen(0)
}

func (ss *SyncService) deleteAllSyncBodiesForGen(expectedGen uint64) error {
	if ss == nil || ss.chain == nil {
		return nil
	}
	db := ss.chain.DB()
	if db == nil {
		return nil
	}
	ss.stageDiskMu.Lock()
	defer ss.stageDiskMu.Unlock()
	if expectedGen != 0 && ss.sessionGenAtomic.Load() != expectedGen {
		return nil
	}
	result := rawdb.ResetSyncStagedBodies(db)
	var firstErr error
	if result.StagedDeleteError != nil {
		syncLog.Warn("Delete sync staged blocks failed", "err", result.StagedDeleteError)
		firstErr = result.StagedDeleteError
	}
	if result.BodiesProgressError != nil {
		syncLog.Warn("Delete sync bodies stage progress failed", "err", result.BodiesProgressError)
		if firstErr == nil {
			firstErr = result.BodiesProgressError
		}
	}
	if result.BodiesReadyProgressError != nil {
		syncLog.Warn("Delete sync bodies ready stage progress failed", "err", result.BodiesReadyProgressError)
		if firstErr == nil {
			firstErr = result.BodiesReadyProgressError
		}
	}
	if firstErr == nil {
		clear(ss.stagedDiskOwner)
		clear(ss.pendingAsyncDeletes)
		ss.pendingAsyncDeleteCount = 0
		ss.clearPendingAsyncReservedLocked()
		ss.clearUnresolvedHandoffDeletesLocked()
		clear(ss.ordinaryPruneRetries)
		clear(ss.supersededPendingDeletes)
		ss.pendingAsyncDeleteEpoch++
		// Staged-body resets do not advance the 4 sync diagnostic stages.
		// Clear handoffReconcileNeeded while inactive, but retain
		// handoffCommittedNum/Hash, handoffProvenTargets, and
		// handoffDeferredTargets so replacement startup revalidates any
		// still-canonical diagnostic gap.
		ss.handoffReconcileNeeded = false
	}
	return firstErr
}

// markStagedDiskPreservedLocked latches staged-disk preservation, advances
// preserveEpoch, and invalidates any pending startup recovery handoff.
// Caller must hold ss.stageDiskMu.
func (ss *SyncService) markStagedDiskPreservedLocked() {
	ss.preserveEpoch++
	ss.recoveryPreserveGen = 0
	ss.recoveryPreserveEpoch = 0
	ss.preserveStagedOnStop.Store(true)
	for num, entry := range ss.stagedDiskOwner {
		entry.preserved = true
		ss.stagedDiskOwner[num] = entry
	}
}

func (ss *SyncService) markStagedDiskPreserved() {
	ss.stageDiskMu.Lock()
	ss.markStagedDiskPreservedLocked()
	ss.stageDiskMu.Unlock()
}

func (ss *SyncService) pauseSyncPreservingStaged(peer *p2p.Peer, num uint64, err error) {
	ss.mu.Lock()
	ss.pauseSyncPreservingStagedLocked(peer, num, err)
	ss.mu.Unlock()
}

func (ss *SyncService) pauseSyncPreservingStagedIfGen(expectedGen uint64, peer *p2p.Peer, num uint64, err error) bool {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.stopping.Load() || ss.pause.Paused() || (expectedGen != 0 && ss.sessionGen != expectedGen) {
		return false
	}
	ss.pauseSyncPreservingStagedLocked(peer, num, err)
	return true
}

func (ss *SyncService) pauseSyncPreservingStagedLocked(peer *p2p.Peer, num uint64, err error) {
	peerID := "<nil>"
	if peer != nil {
		peerID = peer.ID()
	}
	syncLog.Error("Sync paused",
		"number", num,
		"peer", peerID,
		"err", err,
		"hint", tsync.PauseHint(err))
	// Lock order: ss.mu (already held) -> stageDiskMu (leaf) / pause.mu (inner).
	ss.markStagedDiskPreserved()
	ss.pause.Enter(num, err)
	ss.doReset()
}

func (ss *SyncService) pauseSyncLocked(peer *p2p.Peer, num uint64, err error) {
	peerID := "<nil>"
	if peer != nil {
		peerID = peer.ID()
	}
	syncLog.Error("Sync paused",
		"number", num,
		"peer", peerID,
		"err", err,
		"hint", tsync.PauseHint(err))
	// Lock order: ss.mu (already held) -> pause.mu (inner).
	ss.pause.Enter(num, err)
	ss.doReset()
}

func (ss *SyncService) pauseSync(peer *p2p.Peer, num uint64, err error) {
	peerID := "<nil>"
	if peer != nil {
		peerID = peer.ID()
	}
	syncLog.Error("Sync paused",
		"number", num,
		"peer", peerID,
		"err", err,
		"hint", tsync.PauseHint(err))
	// Latch the gate outside ss.mu: lock order is ss.mu (outer) →
	// pause.mu (inner) elsewhere, and Enter is sticky so the brief
	// window between Enter and the doReset() that follows is fine —
	// new sync attempts will already short-circuit on the gate while
	// callers blocked on ss.mu wait their turn.
	ss.pause.Enter(num, err)
	ss.mu.Lock()
	ss.doReset()
	ss.mu.Unlock()
}

func (ss *SyncService) pauseAtStopHeight(height uint64) {
	ss.mu.Lock()
	ss.pauseAtStopHeightLocked(height)
	ss.mu.Unlock()
	syncLog.Info("Sync stopped at configured height", "height", height)
}

func (ss *SyncService) pauseAtStopHeightLocked(height uint64) {
	err := fmt.Errorf("%w: %d", ErrSyncStopHeightReached, height)
	// Publish preservation, enter pause, quiesce, and rebuild uncapped
	// StageSyncBodiesReady atomically under ss.mu -> stageDiskMu / pause.mu so
	// concurrent initSessionLocked or Stop() can never clear preservation, wipe
	// staged rows, or drop the Ready frontier above stopHeight.
	ss.markStagedDiskPreserved()
	ss.pause.Enter(height, err)
	syncdl.ApplySessionResetPlan(syncdl.PlanSessionQuiesce(), syncSessionResetApplier{service: ss})
	ss.stageDiskMu.Lock()
	ss.refreshPreservedSyncBodiesReadyProgressLocked()
	ss.stageDiskMu.Unlock()
}

func (ss *SyncService) estimatedRemainLocked() int64 {
	return ss.sessionProgressLocked().EstimatedRemaining()
}

// Inspect the persisted frontier only on would-be failover, away from
// scheduler snapshots. A settled duplicate is not an importable prefix.
func (ss *SyncService) protectReadyPrefixLocked(progress *syncdl.SessionProgress) {
	if progress.DrainPending || ss.chain == nil || ss.chain.DB() == nil {
		return
	}
	if len(progress.Peers) == 0 && len(ss.stagingNum) == 0 {
		progress.BlockBufferLen = 0
		for num := range ss.blockBuffer {
			if num > progress.CurrentHead {
				progress.BlockBufferLen++
			}
		}
	}
	if progress.BlockBufferLen == 0 && (len(progress.Peers) == 0 || progress.ShouldRestartForStalledRetries()) {
		next := ss.nextDrainBlockLocked()
		if ready := syncdl.ReadStagedBodyReadyDrainLimit(ss.chain.DB(), next); ready.Valid() {
			progress.DrainPending = true
		}
	}
}

func (ss *SyncService) sessionProgressLocked() syncdl.SessionProgress {
	progress := syncdl.SessionProgress{
		Syncing:        ss.syncing.Load(),
		Paused:         ss.pause.Paused(),
		TargetHead:     ss.targetHeadNum.Load(),
		RetryListLen:   len(ss.retryList),
		BlockBufferLen: len(ss.blockBuffer) + len(ss.stagingNum),
		DrainPending:   ss.backpressureHolding() || ss.forkAdmitInFlight.Load() > 0,
	}
	if ss.chain != nil && ss.chain.CurrentBlock() != nil {
		progress.CurrentHead = ss.chain.CurrentBlock().Number()
	}
	if len(ss.peers) > 0 {
		progress.Peers = make([]syncdl.PeerProgress, 0, len(ss.peers))
	}
	for _, ps := range ss.peers {
		if ps == nil {
			continue
		}
		hedgeBlocks := 0
		if ps.peer != nil {
			hedgeBlocks = ss.peerActiveHedgeBlocksLocked(ps.peer.ID())
		}
		progress.Peers = append(progress.Peers, syncdl.PeerProgress{
			FetchListLen:   len(ps.fetchList),
			AllDeferred:    ss.allFetchesDeferredLocked(ps),
			Inflight:       ps.inflight + hedgeBlocks,
			RemainNum:      ps.remainNum,
			ChainRequested: ps.chainRequested || ss.hasPendingChainProbeLocked(ps.peer),
			Done:           ps.done,
		})
	}
	return progress
}

func (ss *SyncService) snapshotDiagnosticsLocked() syncdl.Diagnostics {
	peers := make([]syncdl.PeerDiagnostics, 0, len(ss.peers))
	for id, ps := range ss.peers {
		if ps == nil {
			continue
		}
		peers = append(peers, syncdl.PeerDiagnostics{
			ID:             id,
			Inflight:       ps.inflight + ss.peerActiveHedgeBlocksLocked(id),
			FetchListLen:   len(ps.fetchList),
			PendingLen:     len(ps.pending) + ss.peerActiveHedgeBlocksLocked(id),
			RemainNum:      ps.remainNum,
			ChainRequested: ps.chainRequested,
			Done:           ps.done,
		})
	}
	return syncdl.NewDiagnostics(len(ss.blockBuffer), len(ss.requested), len(ss.retryList), peers)
}

// reportSegment emits the throttled compact "Imported blocks" summary at INFO
// and moves micro-profiling breakdowns to "Sync import diagnostics" at DEBUG.
// Called without ss.mu held.
func (ss *SyncService) reportSegment(s tsync.Snapshot, diag syncdl.Diagnostics, head uint64, remain int64, peer *p2p.Peer) {
	now := time.Now()
	elapsed := now.Sub(s.StartTime)
	if elapsed <= 0 {
		elapsed = 1
	}
	obs := newSyncImportWindowObservation(s, elapsed)
	energyPerSec := formatCompactEnergy(obs.EnergyPerSec)
	updateSyncImportWindowMetrics(now, elapsed, s, obs, diag)
	ss.stats.RecordSpeed(now, s.Blocks, elapsed)

	ctx := []any{
		"head", head,
		"blocks", s.Blocks,
		"txs", s.Txs,
		"blk/s", gtronlog.Rate(obs.BlocksPerSec),
		"tx/s", gtronlog.Rate(obs.TxsPerSec),
		"energy/s", gtronlog.Compact(obs.EnergyPerSec),
	}
	if ss.chain != nil {
		if cur := ss.chain.CurrentBlock(); cur != nil && cur.Timestamp() > 0 {
			blockTime := time.UnixMilli(cur.Timestamp())
			if now.Sub(blockTime) > time.Minute {
				ctx = append(ctx, "age", gtronlog.Age(blockTime))
			}
		}
	}
	if remain > 0 {
		ctx = append(ctx, "remain", remain)
		if diag.Inflight == 0 {
			ctx = append(ctx, "inflight", 0)
		}
	}
	ctx = append(ctx,
		"peers", diag.ActivePeerCount,
		"peersTotal", diag.PeerCount,
		"buf", diag.BlockBufferLen,
	)
	if diag.RetryListLen > 0 {
		ctx = append(ctx, "retries", diag.RetryListLen)
	}
	if obs.BufferWaitRatio > 0.10 {
		ctx = append(ctx, "bufWait", gtronlog.PctRatio(obs.BufferWaitRatio))
	}
	ctx = gtronlog.AppendMemStats(ctx)
	ctx = append(ctx, "elapsed", gtronlog.Duration(elapsed))
	syncLog.Info("Imported blocks", ctx...)

	// Detailed execution diagnostics are intentionally opt-in. Besides keeping
	// the normal operator log compact, this guard avoids building a large field
	// slice on every reporting interval when net/sync debug logging is disabled.
	if !syncLog.DebugEnabled() {
		return
	}
	txTop := tsync.TopTxKindsString(s.TxKinds, 5)
	if txTop == "" {
		txTop = "none"
	}
	stateMutTop := s.ApplyStats.StateCommitDetail.Mutations.TopKindsString(3)
	if stateMutTop == "" {
		stateMutTop = "none"
	}
	stateMutKVTop := s.ApplyStats.StateCommitDetail.Mutations.TopKVDomainsString(3)
	if stateMutKVTop == "" {
		stateMutKVTop = "none"
	}
	detail := []any{
		"blocks", s.Blocks,
		"txs", s.Txs,
		"head", head,
		"elapsed", gtronlog.Duration(elapsed),
		"txsPerBlock", round2(obs.TxsPerBlock),
		"energyPerBlock", formatCompactEnergy(obs.EnergyPerBlock),
		"energyPerTx", formatCompactEnergy(obs.EnergyPerTx),
		"vmTxsPerBlock", round2(obs.VMTransactionsPerBlock),
		"nativeTxsPerBlock", round2(obs.NativeTransactionsPerBlock),
		"vmTxSharePct", round2(obs.VMTransactionShare * 100),
		"rawEnergyPerSec", formatCompactEnergy(obs.RawEnergyPerSec),
		"rawEnergyPerVMTx", formatCompactEnergy(obs.RawEnergyPerVMTransaction),
		"billedToRawEnergyRatio", round2(obs.BilledToRawEnergyRatio),
		"vmMsPerVMTx", round2(obs.VMExecutionMillisPerVMTransaction),
		"vmNsPerRawEnergy", round2(obs.VMExecutionNanosPerRawEnergy),
		"execBusyPct", round2(obs.ExecBusyRatio * 100),
		"bufferWaitPct", round2(obs.BufferWaitRatio * 100),
		"applySamples", s.ApplyBlocks,
		"applyCoveragePct", round2(obs.ApplyCoverageRatio * 100),
		"importMsPerBlock", round2(obs.ImportMillisPerBlock),
		"applyMsPerBlock", round2(obs.ApplyMillisPerBlock),
		"applyP95MsPerBlock", obs.ApplyP95Millis,
		"applyP95Samples", s.ApplyP95Samples,
		"importOverheadMsPerBlock", round2(obs.ImportOverheadMillisPerBlock),
		"outsideTxMsPerBlock", round2(obs.OutsideTxMillisPerBlock),
		"executeFixedMsPerBlock", round2(obs.ExecuteFixedMillisPerBlock),
		"transactionMsPerTx", round2(obs.TransactionMillisPerTx),
		"rewardsMsPerBlock", round2(obs.RewardsMillisPerBlock),
		"blockStatsMsPerBlock", round2(obs.BlockStatsMillisPerBlock),
		"stateCommitMsPerBlock", round2(obs.StateCommitMillisPerBlock),
		"commitmentUpdatesPerBlock", round2(obs.CommitmentUpdatesPerBlock),
		"stateCommitNsPerUpdate", round2(obs.StateCommitNanosPerCommitmentUpdate),
		"persistMsPerBlock", round2(obs.PersistMillisPerBlock),
		"persistMetadataBytesPerBlock", round2(obs.PersistMetadataBytesPerBlock),
		"persistMetadataBytesPerTx", round2(obs.PersistMetadataBytesPerTx),
		"execElapsed", gtronlog.Duration(s.ExecElapsed),
		"applyElapsed", gtronlog.Duration(s.ApplyStats.Total()),
		"bufferWaitElapsed", gtronlog.Duration(s.BufferWaitElapsed),
		"validate", gtronlog.Duration(s.ApplyStats.Validate),
		"execute", gtronlog.Duration(s.ApplyStats.Execute),
		"transactionExecute", gtronlog.Duration(s.ApplyStats.TransactionExecute),
		"accountStateRoot", gtronlog.Duration(s.ApplyStats.AccountStateRoot),
		"adaptiveEnergy", gtronlog.Duration(s.ApplyStats.AdaptiveEnergy),
		"rewards", gtronlog.Duration(s.ApplyStats.Rewards),
		"shieldedFinalize", gtronlog.Duration(s.ApplyStats.ShieldedFinalize),
		"witnessFlush", gtronlog.Duration(s.ApplyStats.WitnessFlush),
		"blockStatistics", gtronlog.Duration(s.ApplyStats.BlockStatistics),
		"energy", formatCompactEnergy(float64(s.ApplyStats.EnergyUsageTotal)),
		"energyPerSec", energyPerSec,
		"vmTransactions", s.ApplyStats.VMTransactions,
		"nativeTransactions", s.ApplyStats.NativeTransactions,
		"vmExecution", gtronlog.Duration(s.ApplyStats.VMExecution),
		"vmRawEnergy", formatCompactEnergy(float64(s.ApplyStats.VMRawEnergyUsage)),
		"maintenance", gtronlog.Duration(s.ApplyStats.Maintenance),
		"stateCommit", gtronlog.Duration(s.ApplyStats.StateCommit),
		"stateCommitMeasured", gtronlog.Duration(s.ApplyStats.StateCommitDetail.Total()),
		"stateCommitPrepare", gtronlog.Duration(s.ApplyStats.StateCommitDetail.Prepare),
		"stateCommitFlatWrite", gtronlog.Duration(s.ApplyStats.StateCommitDetail.FlatWrite),
		"stateCommitFlatFlush", gtronlog.Duration(s.ApplyStats.StateCommitDetail.FlatFlush),
		"stateCommitKVCompute", gtronlog.Duration(s.ApplyStats.StateCommitDetail.KVCompute),
		"stateCommitKVNodes", gtronlog.Duration(s.ApplyStats.StateCommitDetail.KVNodeWrite),
		"stateCommitAccountTrieUpdate", gtronlog.Duration(s.ApplyStats.StateCommitDetail.AccountTrieUpdate),
		"stateCommitAccountTrieMarshal", gtronlog.Duration(s.ApplyStats.StateCommitDetail.AccountTrieMarshal),
		"stateCommitAccountTrieGeneration", gtronlog.Duration(s.ApplyStats.StateCommitDetail.AccountTrieGeneration),
		"stateCommitAccountTrieWrite", gtronlog.Duration(s.ApplyStats.StateCommitDetail.AccountTrieWrite),
		"stateCommitFinalize", gtronlog.Duration(s.ApplyStats.StateCommitDetail.Finalize),
		"stateCommitAccountTrieCommit", gtronlog.Duration(s.ApplyStats.StateCommitDetail.AccountTrieCommit),
		"stateCommitTrieNodes", gtronlog.Duration(s.ApplyStats.StateCommitDetail.TrieNodeWrite),
		"stateCommitTrieFlush", gtronlog.Duration(s.ApplyStats.StateCommitDetail.TrieNodeFlush),
		"stateCommitReopen", gtronlog.Duration(s.ApplyStats.StateCommitDetail.Reopen),
		"stateCommitAccounts", s.ApplyStats.StateCommitDetail.Accounts,
		"stateCommitKVAccounts", s.ApplyStats.StateCommitDetail.KVAccounts,
		"stateCommitKVItems", s.ApplyStats.StateCommitDetail.KVItems,
		"stateCommitDeferredKVAccounts", s.ApplyStats.StateCommitDetail.DeferredKVAccounts,
		"stateCommitDeferredKVItems", s.ApplyStats.StateCommitDetail.DeferredKVItems,
		"stateCommitRebuiltKVAccounts", s.ApplyStats.StateCommitDetail.RebuiltKVAccounts,
		"stateCommitRebuiltKVItems", s.ApplyStats.StateCommitDetail.RebuiltKVItems,
		"stateCommitmentUpdates", s.ApplyStats.StateCommitDetail.CommitmentUpdates,
		"stateMutAccountCreates", s.ApplyStats.StateCommitDetail.Mutations.AccountCreates,
		"stateMutAccountUpdates", s.ApplyStats.StateCommitDetail.Mutations.AccountUpdates,
		"stateMutAccountDeletes", s.ApplyStats.StateCommitDetail.Mutations.AccountDeletes,
		"stateMutCodeUpdates", s.ApplyStats.StateCommitDetail.Mutations.CodeUpdates,
		"stateMutCodeDeletes", s.ApplyStats.StateCommitDetail.Mutations.CodeDeletes,
		"stateMutContractMetaUpdates", s.ApplyStats.StateCommitDetail.Mutations.ContractMetaUpdates,
		"stateMutContractMetaDeletes", s.ApplyStats.StateCommitDetail.Mutations.ContractMetaDeletes,
		"stateMutStoragePuts", s.ApplyStats.StateCommitDetail.Mutations.StoragePuts,
		"stateMutStorageDeletes", s.ApplyStats.StateCommitDetail.Mutations.StorageDeletes,
		"stateMutStorageNoops", s.ApplyStats.StateCommitDetail.Mutations.StorageNoops,
		"stateMutKVPuts", s.ApplyStats.StateCommitDetail.Mutations.KVPutItems,
		"stateMutKVDeletes", s.ApplyStats.StateCommitDetail.Mutations.KVDeleteItems,
		"stateMutKVNoops", s.ApplyStats.StateCommitDetail.Mutations.KVNoopItems,
		"dpUpdate", gtronlog.Duration(s.ApplyStats.DPUpdate),
		"persist", gtronlog.Duration(s.ApplyStats.Persist),
		"persistMetadataRecords", s.ApplyStats.PersistDetail.MetadataRecords,
		"persistMetadataBytes", gtronlog.Bytes(s.ApplyStats.PersistDetail.MetadataBytes),
		"persistTransactionLookupRows", s.ApplyStats.PersistDetail.TransactionLookupRows,
		"persistTraceAccounts", s.ApplyStats.PersistDetail.TraceAccounts,
		"hooks", gtronlog.Duration(s.ApplyStats.Hooks),
		"blockBuffer", diag.BlockBufferLen,
		"inflight", diag.Inflight,
		"requested", diag.RequestedLen,
		"retryList", diag.RetryListLen,
	}
	if phase, phaseElapsed := slowestApplyPhase(s.ApplyStats); phase != "" {
		detail = append(detail, "slowPhase", phase, "slowElapsed", gtronlog.Duration(phaseElapsed))
	}
	if phase, phaseElapsed := slowestStateCommitPhase(s.ApplyStats); phase != "" {
		detail = append(detail, "slowStateCommitPhase", phase, "slowStateCommitElapsed", gtronlog.Duration(phaseElapsed))
	}
	topMutations := s.ApplyStats.StateCommitDetail.Mutations.TopKindsString(10)
	if topMutations == "" {
		topMutations = "none"
	}
	topKVDomains := s.ApplyStats.StateCommitDetail.Mutations.TopKVDomainsString(10)
	if topKVDomains == "" {
		topKVDomains = "none"
	}
	detail = append(detail, "stateMutTop", topMutations, "stateMutKVTop", topKVDomains, "txTop", txTop)
	detail = diag.AppendImportPlanLogFields(detail)
	if peer != nil {
		detail = append(detail, "peer", peer.ID())
	}
	if diag.PeerState != "" {
		detail = append(detail, "peerState", diag.PeerState)
	}
	syncLog.Debug("Sync import diagnostics", detail...)
}

func syncEnergyPerSec(total int64, elapsed time.Duration) float64 {
	if total <= 0 || elapsed <= 0 {
		return 0
	}
	rate := float64(total) * float64(time.Second) / float64(elapsed)
	return round2(rate)
}

func formatSyncEnergyPerSec(total int64, elapsed time.Duration) string {
	return formatCompactEnergy(syncEnergyPerSec(total, elapsed))
}

func round2(f float64) float64 {
	// Trim to 2 decimals for log readability without depending on a printf
	// format directive (slog handlers print floats with full precision).
	return float64(int64(f*100+0.5)) / 100
}

func formatCompactEnergy(value float64) string {
	abs := value
	if abs < 0 {
		abs = -abs
	}
	switch {
	case abs >= 1_000_000_000:
		return fmt.Sprintf("%.2fB", value/1_000_000_000)
	case abs >= 1_000_000:
		return fmt.Sprintf("%.2fM", value/1_000_000)
	case abs >= 1_000:
		return fmt.Sprintf("%.2fk", value/1_000)
	default:
		return fmt.Sprintf("%g", round2(value))
	}
}

func slowestApplyPhase(s core.ApplyStats) (string, time.Duration) {
	phase := ""
	var max time.Duration
	for _, p := range []struct {
		name string
		d    time.Duration
	}{
		{"validate", s.Validate},
		{"execute", s.Execute},
		{"maintenance", s.Maintenance},
		{"stateCommit", s.StateCommit},
		{"dpUpdate", s.DPUpdate},
		{"persist", s.Persist},
		{"hooks", s.Hooks},
	} {
		if p.d > max {
			phase = p.name
			max = p.d
		}
	}
	return phase, max
}

func slowestStateCommitPhase(s core.ApplyStats) (string, time.Duration) {
	phase := ""
	var max time.Duration
	d := s.StateCommitDetail
	type phaseDuration struct {
		name string
		d    time.Duration
	}
	phases := []phaseDuration{
		{"prepare", d.Prepare},
		{"flatWrite", d.FlatWrite},
		{"flatFlush", d.FlatFlush},
		{"kvCompute", d.KVCompute},
		{"kvNodes", d.KVNodeWrite},
		{"finalize", d.Finalize},
		{"accountTrieCommit", d.AccountTrieCommit},
		{"trieNodes", d.TrieNodeWrite},
		{"trieFlush", d.TrieNodeFlush},
		{"reopen", d.Reopen},
	}
	if d.AccountTrieMarshal+d.AccountTrieGeneration+d.AccountTrieWrite > 0 {
		phases = append(phases,
			phaseDuration{"accountTrieMarshal", d.AccountTrieMarshal},
			phaseDuration{"accountTrieGeneration", d.AccountTrieGeneration},
			phaseDuration{"accountTrieWrite", d.AccountTrieWrite},
		)
	} else {
		phases = append(phases, phaseDuration{"accountTrieUpdate", d.AccountTrieUpdate})
	}
	for _, p := range phases {
		if p.d > max {
			phase = p.name
			max = p.d
		}
	}
	return phase, max
}

// doReset clears all sync state. Must be called with ss.mu held.
func (ss *SyncService) doReset() {
	syncdl.ApplySessionResetPlan(syncdl.PlanSessionReset(), syncSessionResetApplier{service: ss})
}

type syncSessionResetApplier struct {
	service *SyncService
}

func (ss *SyncService) recordRecentChainReqLocked(peer *p2p.Peer) {
	if ss == nil || peer == nil {
		return
	}
	now := ss.nowTime()
	if ss.recentChainReqPeers == nil {
		ss.recentChainReqPeers = make(map[*p2p.Peer]time.Time)
	} else if len(ss.recentChainReqPeers) > 256 {
		for p, exp := range ss.recentChainReqPeers {
			if p == nil || p.IsClosed() || !now.Before(exp) {
				delete(ss.recentChainReqPeers, p)
			}
		}
	}
	ss.recentChainReqPeers[peer] = now.Add(2 * time.Minute)
}

func (ss *SyncService) consumeRecentChainReqLocked(peer *p2p.Peer) bool {
	if ss == nil || peer == nil || len(ss.recentChainReqPeers) == 0 {
		return false
	}
	exp, ok := ss.recentChainReqPeers[peer]
	if !ok {
		return false
	}
	delete(ss.recentChainReqPeers, peer)
	return ss.nowTime().Before(exp)
}

func (a syncSessionResetApplier) StopPeerTimers() {
	a.service.stopHedgeTimerLocked()
	for _, ps := range a.service.peers {
		if ps.chainRequested && ps.peer != nil {
			a.service.recordRecentChainReqLocked(ps.peer)
		}
		if ps.fetchTimer != nil {
			ps.fetchSeq++
			ps.fetchTimer.Stop()
			ps.fetchTimer = nil
			ps.fetchDeadline = time.Time{}
		}
		if ps.fetchDelayTimer != nil {
			ps.delaySeq++
			ps.fetchDelayTimer.Stop()
			ps.fetchDelayTimer = nil
		}
	}
}

func (a syncSessionResetApplier) DeactivateSession() {
	if a.service.stats != nil {
		a.service.stats.EndSession(time.Now())
	}
	a.service.bumpSessionGenLocked()
	a.service.syncing.Store(false)
	a.service.forkMu.Lock()
	clear(a.service.forkBlocks)
	a.service.forkBlockBytes = 0
	a.service.forkMu.Unlock()
}

func (a syncSessionResetApplier) ClearLegacyFetchState() {
	a.service.syncPeer = nil
	a.service.fetchList = nil
	a.service.remainNum = 0
	a.service.inflight = 0
	a.service.pending = nil
}

func (a syncSessionResetApplier) AdvanceFetchSequence() {
	a.service.fetchSeq++
}

func (a syncSessionResetApplier) StopLegacyFetchTimer() {
	if a.service.fetchTimer != nil {
		a.service.fetchTimer.Stop()
		a.service.fetchTimer = nil
	}
}

func (a syncSessionResetApplier) ClearPeerState() {
	a.service.peers = nil
	a.service.requested = nil
	a.service.retryList = nil
	a.service.activeHedges = nil
	a.service.retiredIndeterminateHedges = nil
	a.service.peerScheduler().ClearAllInFlight()
}

func (a syncSessionResetApplier) ClearBlockTracking() {
	a.service.forkWaitID = types.BlockID{}
	a.service.blockBuffer = nil
	a.service.bufferedHash = nil
	a.service.stagingNum = nil
	a.service.stagingHash = nil
	a.service.blockPath = nil
	a.service.bufferedBytes = 0
	a.service.fetchBackpressured = false
	a.service.syncedTipNum = 0
}

func (a syncSessionResetApplier) ClearTarget() {
	a.service.targetHeadNum.Store(0)
}

func (a syncSessionResetApplier) ResetBufferWait() {
	a.service.bufferWait.Reset()
}

func (a syncSessionResetApplier) DeleteStagedBodies() {
	if a.service.isDraining() || len(a.service.importingHash) > 0 || a.service.preserveStagedOnStop.Load() {
		return
	}
	a.service.deleteAllSyncBodies()
}

// armFetchTimer arms the fetch-response timeout. Must be called with ss.mu held.
func (ss *SyncService) armFetchTimer() {
	ps := ss.ensurePeerStateLocked(ss.syncPeer)
	if ps == nil {
		return
	}
	ss.armPeerFetchTimerLocked(ps)
	ss.mirrorLegacyLocked()
}

func (ss *SyncService) nowTime() time.Time {
	if ss != nil {
		if fn := ss.testNow.Load(); fn != nil && *fn != nil {
			return (*fn)()
		}
	}
	return time.Now()
}

func (ss *SyncService) armPeerFetchTimerLocked(ps *syncPeerState) {
	if ps == nil || ps.peer == nil || ss.stopping.Load() {
		return
	}
	if ps.fetchTimer != nil {
		ps.fetchTimer.Stop()
	}
	ps.fetchSeq++
	seq := ps.fetchSeq
	gen := ss.sessionGen
	targetPS := ps
	peerID := ps.peer.ID()
	now := ss.nowTime()
	ps.fetchDeadline = now.Add(ss.fetchTimeout)
	hardWindow := time.Duration(math.MaxInt64)
	if ss.fetchTimeout <= math.MaxInt64/4 {
		hardWindow = 4 * ss.fetchTimeout
	}
	ps.fetchHardDeadline = now.Add(hardWindow)
	ps.fetchTimer = time.AfterFunc(ss.fetchTimeout, func() {
		ss.runTimerCallback(func() {
			ss.onFetchTimeoutBound(gen, targetPS, seq, peerID)
		})
	})
}

// armPeerChainTimerLocked arms the tighter 10s SYNC_BLOCK_CHAIN inventory
// response timeout (java-tron #7000) when no block fetch batch is in flight.
func (ss *SyncService) armPeerChainTimerLocked(ps *syncPeerState) {
	if ps == nil || ps.peer == nil || ss.stopping.Load() {
		return
	}
	if ps.inflight > 0 {
		ss.armPeerFetchTimerLocked(ps)
		return
	}
	if ps.fetchTimer != nil {
		ps.fetchTimer.Stop()
	}
	timeout := syncChainRequestTimeout
	if ss.fetchTimeout > 0 && ss.fetchTimeout < timeout {
		timeout = ss.fetchTimeout
	}
	ps.fetchSeq++
	seq := ps.fetchSeq
	gen := ss.sessionGen
	targetPS := ps
	peerID := ps.peer.ID()
	ps.fetchDeadline = ss.nowTime().Add(timeout)
	ps.fetchHardDeadline = ps.fetchDeadline
	ps.fetchTimer = time.AfterFunc(timeout, func() {
		ss.runTimerCallback(func() {
			ss.onFetchTimeoutBound(gen, targetPS, seq, peerID)
		})
	})
}

func (ss *SyncService) onFetchTimeout(seq uint64, peerID string) {
	ss.mu.Lock()
	if ss.stopping.Load() || !ss.syncing.Load() {
		ss.mu.Unlock()
		return
	}
	ps := ss.peers[peerID]
	if ps == nil || ps.fetchSeq != seq {
		ss.mu.Unlock()
		return
	}
	gen := ss.sessionGen
	ss.mu.Unlock()
	ss.onFetchTimeoutBound(gen, ps, seq, peerID)
}

func (ss *SyncService) onFetchTimeoutBound(gen uint64, targetPS *syncPeerState, seq uint64, peerID string) {
	ss.mu.Lock()
	if ss.stopping.Load() || ss.pause.Paused() || !ss.syncing.Load() || ss.sessionGen != gen {
		ss.mu.Unlock()
		return
	}
	ps := ss.peers[peerID]
	if ps == nil || ps != targetPS || ps.fetchSeq != seq || (ps.fetchTimer == nil && ps.inflight == 0 && !ps.chainRequested) {
		ss.mu.Unlock()
		return
	}
	// If partial receipts advanced fetchDeadline past now, re-arm once for the
	// remaining duration instead of timing out an actively streaming peer.
	if ps.inflight > 0 && !ps.fetchDeadline.IsZero() {
		if remaining := ps.fetchDeadline.Sub(ss.nowTime()); remaining > 0 {
			ps.fetchSeq++
			nextSeq := ps.fetchSeq
			ps.fetchTimer = time.AfterFunc(remaining, func() {
				ss.runTimerCallback(func() {
					ss.onFetchTimeoutBound(gen, targetPS, nextSeq, peerID)
				})
			})
			ss.mirrorLegacyLocked()
			ss.mu.Unlock()
			return
		}
	}
	stalePeer := ps.peer
	inflight := ps.inflight
	var unansweredChainFloor uint64
	if ps.chainRequested && len(ps.chainRequestSummary) > 0 {
		unansweredChainFloor = ps.chainRequestHead + maxChainInventorySize
	}
	var recentHashes []tcommon.Hash
	for h := range ps.pendingIDs {
		recentHashes = append(recentHashes, h)
	}
	var localHead uint64
	if ss.chain != nil && ss.chain.CurrentBlock() != nil {
		localHead = ss.chain.CurrentBlock().Number()
	}
	ss.removePeerStateLocked(peerID, true)
	var out []outboundSyncRequest
	remainingPeers := len(ss.peers)
	if remainingPeers > 0 {
		out = ss.fillFetchSlotsLocked(ss.nowTime())
	}
	progress := ss.sessionProgressLocked()
	ss.protectReadyPrefixLocked(&progress)
	plan := syncdl.PlanPeerFailover(syncdl.PeerFailoverInput{
		OutboundRequests: len(out),
		Progress:         progress,
	})
	failoverApplier := syncPeerFailoverApplier{service: ss, exclude: stalePeer, out: out}
	syncdl.ApplyPeerFailoverLockedPlan(plan, failoverApplier)
	finishGen := ss.sessionGen
	shouldFinish := !plan.Reset && len(out) == 0 && progress.ShouldFinish()
	ss.mu.Unlock()
	if shouldFinish {
		ss.finishSyncGen(finishGen)
	} else if !plan.Reset && len(out) == 0 && (progress.BlockBufferLen > 0 || remainingPeers == 0) {
		ss.wakeDrainLoop()
	}

	if ss.stopping.Load() {
		return
	}
	if ss.handler != nil && stalePeer != nil {
		if len(recentHashes) > 0 {
			ss.handler.recordRecentSyncBlocks(stalePeer, recentHashes)
		}
		shouldDisconnect, timeouts, cooldown := ss.handler.recordSyncTimeout(stalePeer, localHead, time.Now(), unansweredChainFloor)
		syncLog.Warn("Fetch timeout, failing over",
			"peer", stalePeer.ID(),
			"timeout", gtronlog.Duration(ss.fetchTimeout),
			"inflight", inflight,
			"timeouts", timeouts,
			"cooldown", gtronlog.Duration(cooldown),
			"disconnect", shouldDisconnect)
		if shouldDisconnect {
			stalePeer.RecordDisconnectCause(fmt.Sprintf("sync fetch timeout (inflight=%d, timeouts=%d)", inflight, timeouts))
			ss.handler.disconnectPeer(stalePeer, corepb.ReasonCode_TIME_OUT)
		}
	} else {
		syncLog.Warn("Fetch timeout, failing over",
			"peer", stalePeer.ID(),
			"timeout", gtronlog.Duration(ss.fetchTimeout),
			"inflight", inflight)
	}
	syncdl.ApplyPeerFailoverDispatchPlan(plan, failoverApplier)
	syncdl.ApplyPeerFailoverAfterDispatchPlan(plan, failoverApplier)
}

// PeerDisconnected is called by the handler when a peer goes away. If that
// peer is the active sync peer, the sync is aborted and we immediately try
// to find a replacement.
func (ss *SyncService) PeerDisconnected(peer *p2p.Peer) {
	ss.peerDisconnectedWithEndpoint(peer, nil)
}

func (ss *SyncService) peerDisconnectedWithEndpoint(peer *p2p.Peer, from *corepb.Endpoint) {
	if peer == nil {
		return
	}
	ss.drainMu.Lock()
	ss.removeDeferredStartupLocked(peer)
	ss.drainMu.Unlock()
	ss.mu.Lock()
	ss.stopPendingChainProbeLocked(peer)
	delete(ss.peerRemoteSyncTip, peer)
	delete(ss.recentChainReqPeers, peer)
	if !ss.syncing.Load() {
		ss.mu.Unlock()
		return
	}
	if ss.syncPeer == peer {
		ss.ensurePeerStateLocked(peer)
	}
	ps, ok := ss.peers[peer.ID()]
	if !ok || ps == nil || ps.peer != peer {
		ss.mu.Unlock()
		return
	}
	unresponsive := ps.initialSyncRequested && ps.inventoryResponses == 0 && ps.blocksReceived == 0
	blocksReceived := ps.blocksReceived
	inflight := ps.inflight
	var recentHashes []tcommon.Hash
	for h := range ps.pendingIDs {
		recentHashes = append(recentHashes, h)
	}
	ss.removePeerStateLocked(peer.ID(), true)
	var out []outboundSyncRequest
	remainingPeers := len(ss.peers)
	if remainingPeers > 0 {
		out = ss.fillFetchSlotsLocked(ss.nowTime())
	}
	progress := ss.sessionProgressLocked()
	ss.protectReadyPrefixLocked(&progress)
	plan := syncdl.PlanPeerFailover(syncdl.PeerFailoverInput{
		OutboundRequests: len(out),
		Progress:         progress,
	})
	failoverApplier := syncPeerFailoverApplier{service: ss, exclude: peer, out: out}
	syncdl.ApplyPeerFailoverLockedPlan(plan, failoverApplier)
	finishGen := ss.sessionGen
	shouldFinish := !plan.Reset && len(out) == 0 && progress.ShouldFinish()
	ss.mu.Unlock()
	if shouldFinish {
		ss.finishSyncGen(finishGen)
	} else if !plan.Reset && len(out) == 0 && (progress.BlockBufferLen > 0 || remainingPeers == 0) {
		ss.wakeDrainLoop()
	}

	if ss.handler != nil && len(recentHashes) > 0 {
		ss.handler.recordRecentSyncBlocks(peer, recentHashes)
	}

	cause := peerDisconnectCause(peer)
	if unresponsive {
		quarantined := false
		if !ss.stopping.Load() && ss.handler != nil {
			quarantined = ss.handler.quarantineSyncPeer(peer, from)
		}
		ss.reportUnresponsiveSyncPeerDisconnect(peer, cause, remainingPeers, quarantined)
	} else {
		syncLog.Info("Sync peer disconnected",
			"peer", peer.ID(),
			"cause", cause,
			"blocksReceived", blocksReceived,
			"inflight", inflight,
			"remainingPeers", remainingPeers)
	}
	syncdl.ApplyPeerFailoverDispatchPlan(plan, failoverApplier)
	syncdl.ApplyPeerFailoverAfterDispatchPlan(plan, failoverApplier)
}

func peerDisconnectCause(peer *p2p.Peer) string {
	if peer == nil {
		return "unknown"
	}
	if cause := peer.DisconnectCause(); cause != "" {
		return cause
	}
	return "unknown"
}

func (ss *SyncService) reportUnresponsiveSyncPeerDisconnect(peer *p2p.Peer, cause string, remainingPeers int, quarantined bool) {
	if ss == nil || peer == nil {
		return
	}
	syncLog.Debug("Sync peer disconnected before initial response",
		"peer", peer.ID(),
		"cause", cause,
		"quarantined", quarantined,
		"remainingPeers", remainingPeers)
	ss.unresponsivePeerDisconnects.Add(1)
	now := time.Now()
	last := ss.lastPeerDisconnectSummary.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < peerDisconnectSummaryInterval {
		return
	}
	if !ss.lastPeerDisconnectSummary.CompareAndSwap(last, now.UnixNano()) {
		return
	}
	count := ss.unresponsivePeerDisconnects.Swap(0)
	syncLog.Info("Unresponsive sync peers disconnected",
		"disconnectedSinceLastReport", count,
		"samplePeer", peer.ID(),
		"sampleCause", cause,
		"quarantined", quarantined,
		"remainingPeers", remainingPeers)
}

func (ss *SyncService) removePeerStateLocked(peerID string, retry bool) {
	ps := ss.peers[peerID]
	if ps == nil {
		return
	}
	if ps.chainRequested && ps.peer != nil {
		ss.recordRecentChainReqLocked(ps.peer)
	}
	if ps.fetchTimer != nil {
		ps.fetchSeq++
		ps.fetchTimer.Stop()
		ps.fetchTimer = nil
		ps.fetchDeadline = time.Time{}
	}
	if ps.fetchDelayTimer != nil {
		ps.delaySeq++
		ps.fetchDelayTimer.Stop()
		ps.fetchDelayTimer = nil
	}
	// Abort any active hedges where peerID was the hedge sender. Blocks whose
	// primary peer is already gone fall back to retryList if no other hedge holds them.
	orphanedFromHedge := ss.abortPeerHedgesLocked(peerID)

	var ownedNums []uint64
	for _, bid := range ps.pendingIDs {
		ownedNums = append(ownedNums, bid.Num)
	}
	for _, bid := range ps.fetchList {
		ownedNums = append(ownedNums, bid.Num)
	}
	for _, bid := range orphanedFromHedge {
		ownedNums = append(ownedNums, bid.Num)
	}
	if retry {
		unhedgedPending := make(map[tcommon.Hash]types.BlockID, len(ps.pendingIDs))
		promotedStashed := false
		for h, bid := range ps.pendingIDs {
			if ownerHedge := ss.firstActiveHedgeForBlockLocked(h); ownerHedge != nil {
				// Keep global requested ownership with the surviving active hedge
				// so duplicate inventory refills do not re-queue a live hedged block.
				ss.requested[h] = ownerHedge.hedgePeerID
				continue
			}
			delete(ss.requested, h)
			if !ss.anyPrimaryHoldsElsewhereLocked(bid, peerID) && ss.tryPromoteRetiredIndeterminateHedgeLocked(bid) {
				promotedStashed = true
				continue
			}
			unhedgedPending[h] = bid
		}
		for _, bid := range orphanedFromHedge {
			delete(ss.requested, bid.Hash)
			if !ss.anyPrimaryHoldsElsewhereLocked(bid, peerID) && ss.tryPromoteRetiredIndeterminateHedgeLocked(bid) {
				promotedStashed = true
				continue
			}
			unhedgedPending[bid.Hash] = bid
		}
		ss.retryList = syncdl.AppendDisconnectedPeerRetries(ss.retryList, unhedgedPending, ps.fetchList, func(bid types.BlockID) bool {
			return !ss.hasBlockOrRequestLocked(bid)
		})
		if promotedStashed && ss.started.Load() && !ss.stopping.Load() {
			select {
			case ss.drainWakeCh <- struct{}{}:
			default:
			}
		}
	}
	for h, entry := range ss.retiredIndeterminateHedges {
		if entry.senderID == peerID {
			delete(ss.retiredIndeterminateHedges, h)
		}
	}
	delete(ss.peers, peerID)
	ss.peerScheduler().SetInFlightBatches(peerID, 0)
	for _, num := range ownedNums {
		if _, buffered := ss.blockBuffer[num]; buffered {
			continue
		}
		if _, staging := ss.stagingNum[num]; staging {
			continue
		}
		inImporting := false
		for _, impNum := range ss.importingHash {
			if impNum == num {
				inImporting = true
				break
			}
		}
		if inImporting {
			continue
		}
		stillHeld := ss.hasActiveHedgeAtHeightLocked(num)
		if !stillHeld {
			for _, other := range ss.peers {
				for _, bid := range other.pendingIDs {
					if bid.Num == num {
						stillHeld = true
						break
					}
				}
				if stillHeld {
					break
				}
			}
		}
		if !stillHeld {
			ss.blockPath.Release(num)
		}
	}
	if ss.syncPeer != nil && ss.syncPeer.ID() == peerID {
		ss.syncPeer = nil
		for _, next := range ss.peers {
			ss.syncPeer = next.peer
			break
		}
	}
	ss.mirrorLegacyLocked()
}

// tryFindSyncPeer picks the best available peer (excluding the failed one) and
// starts a new sync if one exists.
func (ss *SyncService) tryFindSyncPeer(exclude *p2p.Peer) {
	if ss.handler == nil {
		return
	}
	if p := ss.handler.BestSyncCandidate(exclude); p != nil {
		ss.StartSyncWithReason(p, "peer-failover")
	}
}

func (ss *SyncService) rejectDishonestSyncPeer(peer *p2p.Peer, sessionGen uint64, reason string, invTip, helloHead, maxAdvNum uint64) {
	if ss == nil || peer == nil {
		return
	}
	var (
		out            []outboundSyncRequest
		plan           syncdl.PeerFailoverPlan
		shouldFinish   bool
		shouldJoin     bool
		remainingPeers int
		recentHashes   []tcommon.Hash
		removed        bool
	)
	now := time.Now()
	ss.mu.Lock()
	if ss.syncing.Load() && ss.sessionGen == sessionGen {
		if ps := ss.peers[peer.ID()]; ps != nil && ps.peer == peer {
			removed = true
			for h := range ps.pendingIDs {
				recentHashes = append(recentHashes, h)
			}
			ss.removePeerStateLocked(peer.ID(), true)
			remainingPeers = len(ss.peers)
			if remainingPeers > 0 {
				out = ss.fillFetchSlotsLocked(now)
			}
			progress := ss.sessionProgressLocked()
			ss.protectReadyPrefixLocked(&progress)
			plan = syncdl.PlanPeerFailover(syncdl.PeerFailoverInput{
				OutboundRequests: len(out),
				Progress:         progress,
			})
			failoverApplier := syncPeerFailoverApplier{service: ss, exclude: peer, out: out}
			syncdl.ApplyPeerFailoverLockedPlan(plan, failoverApplier)
			if !plan.Reset && len(out) == 0 && progress.ShouldFinish() {
				shouldFinish = true
			}
			if !plan.Reset && !shouldFinish && remainingPeers > 0 && ss.handler != nil &&
				syncdl.PeerJoinCapacity(remainingPeers, maxParallelSyncPeers) > 0 {
				shouldJoin = true
			}
		}
	}
	ss.mu.Unlock()

	peer.RecordDisconnectCause("dishonest sync inventory: " + reason)
	quarantined := false
	if ss.handler != nil {
		if len(recentHashes) > 0 {
			ss.handler.recordRecentSyncBlocks(peer, recentHashes)
		}
		from := ss.handler.peerAdvertisedEndpoint(peer)
		if !ss.stopping.Load() {
			quarantined = ss.handler.quarantineDishonestSyncPeer(peer, from)
		}
		ss.handler.disconnectPeer(peer, corepb.ReasonCode_SYNC_FAIL)
	} else {
		go peer.Close()
	}

	ss.reportDishonestSyncPeerDisconnect(peer, reason, invTip, helloHead, maxAdvNum, quarantined, remainingPeers)

	if !removed {
		return
	}
	failoverApplier := syncPeerFailoverApplier{service: ss, exclude: peer, out: out}
	syncdl.ApplyPeerFailoverDispatchPlan(plan, failoverApplier)
	syncdl.ApplyPeerFailoverAfterDispatchPlan(plan, failoverApplier)
	if shouldFinish {
		ss.finishSyncGen(sessionGen)
		return
	}
	if shouldJoin && !ss.stopping.Load() {
		ss.joinAvailablePeers()
	}
}

// rejectSyncChainPeer disconnects peer with reasonCode on an inconsistent
// CHAIN_INVENTORY reply (#7079), detaching it from the active sync session and
// triggering peer failover / completion without dishonest-quarantining.
func (ss *SyncService) rejectSyncChainPeer(peer *p2p.Peer, sessionGen uint64, reasonCode corepb.ReasonCode, reason string) {
	if ss == nil || peer == nil {
		return
	}
	var (
		out            []outboundSyncRequest
		plan           syncdl.PeerFailoverPlan
		shouldFinish   bool
		shouldJoin     bool
		remainingPeers int
		recentHashes   []tcommon.Hash
		removed        bool
	)
	now := time.Now()
	ss.mu.Lock()
	if ss.syncing.Load() && ss.sessionGen == sessionGen {
		if ps := ss.peers[peer.ID()]; ps != nil && ps.peer == peer {
			removed = true
			for h := range ps.pendingIDs {
				recentHashes = append(recentHashes, h)
			}
			ss.removePeerStateLocked(peer.ID(), true)
			remainingPeers = len(ss.peers)
			if remainingPeers > 0 {
				out = ss.fillFetchSlotsLocked(now)
			}
			progress := ss.sessionProgressLocked()
			ss.protectReadyPrefixLocked(&progress)
			plan = syncdl.PlanPeerFailover(syncdl.PeerFailoverInput{
				OutboundRequests: len(out),
				Progress:         progress,
			})
			failoverApplier := syncPeerFailoverApplier{service: ss, exclude: peer, out: out}
			syncdl.ApplyPeerFailoverLockedPlan(plan, failoverApplier)
			if !plan.Reset && len(out) == 0 && progress.ShouldFinish() {
				shouldFinish = true
			}
			if !plan.Reset && !shouldFinish && remainingPeers > 0 && ss.handler != nil &&
				syncdl.PeerJoinCapacity(remainingPeers, maxParallelSyncPeers) > 0 {
				shouldJoin = true
			}
		}
	}
	ss.mu.Unlock()

	peer.RecordDisconnectCause("sync inventory rejected: " + reason)
	if ss.handler != nil {
		if len(recentHashes) > 0 {
			ss.handler.recordRecentSyncBlocks(peer, recentHashes)
		}
		ss.handler.disconnectPeer(peer, reasonCode)
	} else {
		go peer.Close()
	}

	if !removed {
		return
	}
	failoverApplier := syncPeerFailoverApplier{service: ss, exclude: peer, out: out}
	syncdl.ApplyPeerFailoverDispatchPlan(plan, failoverApplier)
	syncdl.ApplyPeerFailoverAfterDispatchPlan(plan, failoverApplier)
	if shouldFinish {
		ss.finishSyncGen(sessionGen)
		return
	}
	if shouldJoin && !ss.stopping.Load() {
		ss.joinAvailablePeers()
	}
}

func (ss *SyncService) reportDishonestSyncPeerDisconnect(peer *p2p.Peer, reason string, invTip, helloHead, maxAdvNum uint64, quarantined bool, remainingPeers int) {
	if ss == nil || peer == nil {
		return
	}
	syncLog.Debug("Disconnecting dishonest sync peer",
		"peer", peer.ID(),
		"reason", reason,
		"inventoryTip", invTip,
		"helloHead", helloHead,
		"recentAdvHead", maxAdvNum,
		"quarantined", quarantined,
		"remainingPeers", remainingPeers)
	ss.dishonestPeerDisconnects.Add(1)
	now := time.Now()
	if remainingPeers == 0 {
		ss.lastDishonestDisconnectSummary.Store(now.UnixNano())
		count := ss.dishonestPeerDisconnects.Swap(0)
		if count == 0 {
			count = 1
		}
		syncLog.Warn("Dishonest sync peers disconnected",
			"disconnectedSinceLastReport", count,
			"samplePeer", peer.ID(),
			"sampleReason", reason,
			"inventoryTip", invTip,
			"helloHead", helloHead,
			"recentAdvHead", maxAdvNum,
			"quarantined", quarantined,
			"remainingPeers", remainingPeers)
		return
	}
	last := ss.lastDishonestDisconnectSummary.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < peerDisconnectSummaryInterval {
		return
	}
	if !ss.lastDishonestDisconnectSummary.CompareAndSwap(last, now.UnixNano()) {
		return
	}
	count := ss.dishonestPeerDisconnects.Swap(0)
	if count == 0 {
		return
	}
	syncLog.Info("Dishonest sync peers disconnected",
		"disconnectedSinceLastReport", count,
		"samplePeer", peer.ID(),
		"sampleReason", reason,
		"inventoryTip", invTip,
		"helloHead", helloHead,
		"recentAdvHead", maxAdvNum,
		"quarantined", quarantined,
		"remainingPeers", remainingPeers)
}

func (ss *SyncService) finishSync() {
	if ss == nil || ss.stopping.Load() {
		return
	}
	ss.mu.Lock()
	if !ss.syncing.Load() {
		ss.mu.Unlock()
		return
	}
	expectedGen := ss.sessionGen
	ss.mu.Unlock()
	ss.finishSyncGen(expectedGen)
}

func (ss *SyncService) finishSyncGen(expectedGen uint64) {
	if ss == nil || ss.stopping.Load() {
		return
	}
	ss.finishMu.Lock()
	if ss.stopping.Load() {
		ss.finishMu.Unlock()
		return
	}
	if ss.finishRunning {
		if expectedGen > ss.finishGen {
			ss.finishGen = expectedGen
		}
		ss.finishPending = true
		ss.finishMu.Unlock()
		return
	}
	ss.finishRunning = true
	ss.finishPending = false
	ss.finishGen = expectedGen
	ss.finishWG.Add(1)
	ss.finishMu.Unlock()
	go func() {
		defer ss.finishWG.Done()
		gen := expectedGen
		for {
			if ss.stopping.Load() {
				ss.finishMu.Lock()
				ss.finishRunning = false
				ss.finishPending = false
				ss.finishMu.Unlock()
				return
			}
			ss.finishSyncInternalForGen(gen, true)
			ss.finishMu.Lock()
			if ss.finishPending && !ss.stopping.Load() {
				ss.finishPending = false
				gen = ss.finishGen
				ss.finishMu.Unlock()
				continue
			}
			ss.finishRunning = false
			ss.finishPending = false
			ss.finishMu.Unlock()
			return
		}
	}()
}

func (ss *SyncService) waitForFinish() {
	if ss == nil {
		return
	}
	ss.finishWG.Wait()
}

func (ss *SyncService) finishSyncFromDrain() {
	ss.finishSyncInternal(false)
}

func (ss *SyncService) finishSyncInternal(waitDrain bool) {
	if ss == nil || ss.stopping.Load() {
		return
	}
	ss.mu.Lock()
	if !ss.syncing.Load() {
		ss.mu.Unlock()
		return
	}
	expectedGen := ss.sessionGen
	ss.mu.Unlock()
	ss.finishSyncInternalForGen(expectedGen, waitDrain)
}

func (ss *SyncService) hasBudgetedHandoffRetryLocked() bool {
	if ss == nil || ss.stopping.Load() || ss.pause.Paused() {
		return false
	}
	ss.stageDiskMu.Lock()
	defer ss.stageDiskMu.Unlock()
	if !ss.handoffReconcileNeeded {
		return false
	}
	hasPrimary := (ss.handoffCommittedNum > 0 && ss.handoffCommittedHash != (tcommon.Hash{})) ||
		len(ss.handoffProvenTargets) > 0
	if !ss.handoffRepairSyncRowsNeeded && hasPrimary && ss.handoffBlockRetries < maxHandoffInconclusiveRetries {
		return true
	}
	if ss.handoffRepairSyncRowsNeeded && ss.handoffRepairBlockRetries < maxHandoffInconclusiveRetries {
		return true
	}
	if len(ss.handoffUnresolvedDiag) > 0 && ss.handoffUnresolvedDiagBlockRetries < maxHandoffInconclusiveRetries {
		return true
	}
	return false
}

func (ss *SyncService) finishSyncInternalForGen(expectedGen uint64, waitDrain bool) {
	ss.mu.Lock()
	if ss.stopping.Load() || !ss.syncing.Load() || ss.sessionGen != expectedGen || !ss.sessionProgressLocked().ShouldFinish() {
		ss.mu.Unlock()
		return
	}
	if ss.hasBudgetedHandoffRetryLocked() {
		ss.mu.Unlock()
		if hook := ss.testOnFinishDeferredByHandoff.Load(); hook != nil && *hook != nil {
			(*hook)()
		}
		if !ss.oddGenDrainRetryArmed.Load() {
			ss.wakeDrainLoop()
		}
		return
	}
	ss.mu.Unlock()
	if waitDrain {
		if hook := ss.testBeforeFinishWait.Load(); hook != nil && *hook != nil {
			(*hook)()
		}
		ss.waitForDrain()
	}
	ss.mu.Lock()
	if ss.stopping.Load() || !ss.syncing.Load() || ss.sessionGen != expectedGen || !ss.sessionProgressLocked().ShouldFinish() {
		ss.mu.Unlock()
		return
	}
	if ss.hasBudgetedHandoffRetryLocked() {
		ss.mu.Unlock()
		if hook := ss.testOnFinishDeferredByHandoff.Load(); hook != nil && *hook != nil {
			(*hook)()
		}
		if !ss.oddGenDrainRetryArmed.Load() {
			ss.wakeDrainLoop()
		}
		return
	}
	ss.mu.Unlock()
	totalBlocks := ss.stats.TotalBlocks()
	totalTxs := ss.stats.TotalTransactions()
	totalStart := ss.stats.TotalStart()
	if totalStart.IsZero() {
		totalStart = time.Now()
	}
	type peerRecent struct {
		peer   *p2p.Peer
		hashes []tcommon.Hash
	}
	var toRecord []peerRecent
	ss.mu.Lock()
	if ss.stopping.Load() || ss.IsPaused() || !ss.syncing.Load() || ss.sessionGen != expectedGen || !ss.sessionProgressLocked().ShouldFinish() {
		ss.mu.Unlock()
		return
	}
	if ss.hasBudgetedHandoffRetryLocked() {
		ss.mu.Unlock()
		if hook := ss.testOnFinishDeferredByHandoff.Load(); hook != nil && *hook != nil {
			(*hook)()
		}
		if !ss.oddGenDrainRetryArmed.Load() {
			ss.wakeDrainLoop()
		}
		return
	}
	sessionGen := ss.sessionGen
	fromHead := ss.sessionStartHead
	sessionReason := ss.sessionReason
	sessionPeers := len(ss.peers)
	for _, ps := range ss.peers {
		if ps.peer != nil && len(ps.pendingIDs) > 0 {
			hashes := make([]tcommon.Hash, 0, len(ps.pendingIDs))
			for h := range ps.pendingIDs {
				hashes = append(hashes, h)
			}
			toRecord = append(toRecord, peerRecent{peer: ps.peer, hashes: hashes})
		}
	}
	ss.sessionReason = ""
	ss.doReset()
	ss.mu.Unlock()
	if ss.handler != nil {
		for _, pr := range toRecord {
			ss.handler.recordRecentSyncBlocks(pr.peer, pr.hashes)
		}
	}
	if ss.stopping.Load() || ss.IsPaused() {
		return
	}
	ss.notifySyncComplete()
	if ss.handler != nil && !ss.stopping.Load() && !ss.IsPaused() {
		ss.handler.SendPendingSyncAcks()
	}

	totalElapsed := time.Since(totalStart)
	ctx := []any{
		"session", sessionGen,
		"fromHead", fromHead,
		"head", ss.chain.CurrentBlock().Number(),
		"totalBlocks", totalBlocks,
		"totalTxs", totalTxs,
	}
	if sessionReason != "" {
		ctx = append(ctx, "reason", sessionReason)
	}
	if sessionPeers > 0 {
		ctx = append(ctx, "peers", sessionPeers)
	}
	if totalElapsed > 0 && totalBlocks > 0 {
		rate := float64(totalBlocks) * float64(time.Second) / float64(totalElapsed)
		ctx = append(ctx, "blk/s", gtronlog.Rate(rate))
	}
	ctx = append(ctx, "elapsed", gtronlog.Duration(totalElapsed))
	syncLog.Info("Sync complete", ctx...)
}

// PeerScheduler returns the bulk-sync EWMA + p95-RTT remote-queue peer scheduler.
func (ss *SyncService) PeerScheduler() *tsync.PeerScheduler {
	return ss.peerScheduler()
}

func (ss *SyncService) peerScheduler() *tsync.PeerScheduler {
	if ss == nil {
		return nil
	}
	if s := ss.scheduler.Load(); s != nil {
		return s
	}
	var fresh *tsync.PeerScheduler
	if ss.handler != nil {
		fresh = ss.handler.SyncScheduler()
	}
	if fresh == nil {
		fresh = tsync.NewPeerScheduler()
	}
	if ss.scheduler.CompareAndSwap(nil, fresh) {
		return fresh
	}
	return ss.scheduler.Load()
}

func (ss *SyncService) setPeerScheduler(sched *tsync.PeerScheduler) {
	if ss == nil || sched == nil {
		return
	}
	ss.scheduler.Store(sched)
}

// HedgesTriggered returns the total number of bulk-sync straggler hedges dispatched.
func (ss *SyncService) HedgesTriggered() uint64 {
	if ss == nil {
		return 0
	}
	return ss.hedgesTriggered.Load()
}

// HedgesWon returns the count of hedged blocks delivered and verified by a hedge
// peer ahead of the stalling/trickling primary peer.
func (ss *SyncService) HedgesWon() uint64 {
	if ss == nil {
		return 0
	}
	return ss.hedgesWon.Load()
}

// HedgesRejected returns the count of invalid hedged blocks rejected by
// Verify-Before-Cancel before touching primary in-flight state.
func (ss *SyncService) HedgesRejected() uint64 {
	if ss == nil {
		return 0
	}
	return ss.hedgesRejected.Load()
}

func (ss *SyncService) peerSeedRTT(peer *p2p.Peer) time.Duration {
	if peer == nil {
		return 0
	}
	if ss != nil && ss.handler != nil {
		if ps := ss.handler.lookupPeerState(peer); ps != nil {
			if ms := ps.blockFetchLatencyMs(peer); ms > 0 {
				return time.Duration(ms) * time.Millisecond
			}
		}
	}
	if ms := peer.AvgLatencyMs(); ms > 0 {
		return time.Duration(ms) * time.Millisecond
	}
	return 0
}

func (ss *SyncService) peerHedgeDelayLocked(peer *p2p.Peer) time.Duration {
	if peer == nil {
		return tsync.MinSyncHedgeDelay
	}
	return ss.peerScheduler().HedgeDelayWithSeed(peer.ID(), ss.peerSeedRTT(peer))
}

func (ss *SyncService) peerHardHedgeDelayLocked(peer *p2p.Peer) time.Duration {
	if peer == nil {
		return tsync.MaxSyncHedgeDelay
	}
	return ss.peerScheduler().HardHedgeDelay(peer.ID(), ss.peerSeedRTT(peer))
}

func (ss *SyncService) peerRemoteQueueBatchesLocked(ps *syncPeerState, now time.Time) int {
	if ps == nil || ps.peer == nil {
		return 0
	}
	batches := 0
	if ps.inflight > 0 {
		batches++
	}
	batches += ss.peerActiveHedgeCountLocked(ps.peer.ID())
	if batches == 0 && !ps.remoteResidualUntil.IsZero() && now.Before(ps.remoteResidualUntil) {
		batches++
	}
	return batches
}

func (ss *SyncService) syncSchedulerInFlightLocked(peerID string) {
	if ss == nil || peerID == "" {
		return
	}
	now := ss.nowTime()
	ps := ss.peers[peerID]
	if ps == nil {
		ss.peerScheduler().SetInFlightBatches(peerID, ss.peerActiveHedgeCountLocked(peerID))
		return
	}
	var until time.Time
	if ps.inflight == 0 && ss.peerActiveHedgeCountLocked(peerID) == 0 {
		until = ps.remoteResidualUntil
	}
	ss.peerScheduler().SetInFlightUntil(peerID, ss.peerRemoteQueueBatchesLocked(ps, now), until)
}

func (ss *SyncService) observeFetchedBlockBytes(rawSize int) {
	if ss == nil || rawSize <= 0 {
		return
	}
	sample := int64(rawSize)
	for {
		cur := ss.observedBlockBytes.Load()
		var next int64
		if cur <= 0 {
			next = sample
		} else {
			next = (3*cur + sample) / 4
		}
		if next < 64 {
			next = 64
		}
		if ss.observedBlockBytes.CompareAndSwap(cur, next) {
			return
		}
	}
}

func (ss *SyncService) estimateBatchTargetBytes(blockCount int) int64 {
	if blockCount <= 0 {
		blockCount = maxFetchBatch
	}
	perBlock := int64(tsync.DefaultBatchTargetBytes / maxFetchBatch)
	if ss != nil {
		if obs := ss.observedBlockBytes.Load(); obs > 0 {
			perBlock = obs
		}
	}
	est := perBlock * int64(blockCount)
	if est < 512 {
		est = 512
	}
	return est
}

func (ss *SyncService) peerExpectedCompletionLocked(ps *syncPeerState, targetBytes int64, now time.Time) time.Duration {
	if ps == nil || ps.peer == nil {
		return tsync.SchedulerTimeoutPenaltyMax * 4
	}
	inFlight := ss.peerRemoteQueueBatchesLocked(ps, now)
	return ss.peerScheduler().ExpectedCompletionAt(ps.peer.ID(), targetBytes, inFlight, ss.peerSeedRTT(ps.peer), now)
}

func (ss *SyncService) orderedSessionPeersLocked(now time.Time) []*syncPeerState {
	if len(ss.peers) == 0 {
		return nil
	}
	type scoredPeer struct {
		ps        *syncPeerState
		ec        time.Duration
		latencyMs int64
		id        string
	}
	scored := make([]scoredPeer, 0, len(ss.peers))
	for id, ps := range ss.peers {
		if ps == nil || ps.peer == nil {
			continue
		}
		scored = append(scored, scoredPeer{
			ps:        ps,
			ec:        ss.peerExpectedCompletionLocked(ps, ss.estimateBatchTargetBytes(maxFetchBatch), now),
			latencyMs: ps.peer.AvgLatencyMs(),
			id:        id,
		})
	}
	sort.Slice(scored, func(i, j int) bool {
		if scored[i].ec != scored[j].ec {
			return scored[i].ec < scored[j].ec
		}
		if scored[i].latencyMs != scored[j].latencyMs {
			return scored[i].latencyMs < scored[j].latencyMs
		}
		return scored[i].id < scored[j].id
	})
	out := make([]*syncPeerState, len(scored))
	for i, s := range scored {
		out[i] = s.ps
	}
	return out
}

func (ss *SyncService) peerActiveHedgeCountLocked(peerID string) int {
	if peerID == "" || len(ss.activeHedges) == 0 {
		return 0
	}
	count := 0
	for _, hb := range ss.activeHedges {
		if hb != nil && hb.hedgePeerID == peerID && len(hb.pending) > 0 {
			count++
		}
	}
	return count
}

func (ss *SyncService) peerActiveHedgeBlocksLocked(peerID string) int {
	if peerID == "" || len(ss.activeHedges) == 0 {
		return 0
	}
	blocks := 0
	for _, hb := range ss.activeHedges {
		if hb != nil && hb.hedgePeerID == peerID {
			blocks += len(hb.pending)
		}
	}
	return blocks
}

func (ss *SyncService) findActiveHedgeForPeerBlockLocked(peer *p2p.Peer, id types.BlockID) *syncHedgeBatch {
	if peer == nil || len(ss.activeHedges) == 0 {
		return nil
	}
	for _, hb := range ss.activeHedges {
		if hb == nil || hb.hedgePeer != peer {
			continue
		}
		if bid, ok := hb.pending[id.Hash]; ok && bid.Num == id.Num {
			return hb
		}
	}
	return nil
}

func (ss *SyncService) anyPrimaryHoldsLocked(id types.BlockID) bool {
	return ss.anyPrimaryHoldsElsewhereLocked(id, "")
}

func (ss *SyncService) anyPrimaryHoldsElsewhereLocked(id types.BlockID, excludePeerID string) bool {
	for pid, pState := range ss.peers {
		if pid == excludePeerID {
			continue
		}
		if pState != nil && pState.pending[id.Hash] == id.Num {
			return true
		}
	}
	return false
}

func (ss *SyncService) stashRetiredIndeterminateHedgeLocked(id types.BlockID, rawBytes []byte, peer *p2p.Peer) {
	if ss == nil || peer == nil || len(rawBytes) == 0 {
		return
	}
	if ss.retiredIndeterminateHedges == nil {
		ss.retiredIndeterminateHedges = make(map[tcommon.Hash]retiredIndeterminateHedge)
	}
	if _, exists := ss.retiredIndeterminateHedges[id.Hash]; !exists && len(ss.retiredIndeterminateHedges) >= maxRetiredIndeterminateHedges {
		var evictHash tcommon.Hash
		var evictNum uint64 = math.MaxUint64
		for kh, kv := range ss.retiredIndeterminateHedges {
			if kv.id.Num < evictNum {
				evictNum = kv.id.Num
				evictHash = kh
			}
		}
		if evictNum != math.MaxUint64 {
			delete(ss.retiredIndeterminateHedges, evictHash)
		}
	}
	ss.retiredIndeterminateHedges[id.Hash] = retiredIndeterminateHedge{
		id:         id,
		raw:        rawBytes,
		senderPeer: peer,
		senderID:   peer.ID(),
	}
}

func (ss *SyncService) tryPromoteRetiredIndeterminateHedgeLocked(bid types.BlockID) bool {
	if ss == nil || len(ss.retiredIndeterminateHedges) == 0 {
		return false
	}
	stashed, ok := ss.retiredIndeterminateHedges[bid.Hash]
	if !ok {
		return false
	}
	delete(ss.retiredIndeterminateHedges, bid.Hash)
	if len(stashed.raw) == 0 || ss.isBlockAlreadyAcceptedLocked(bid) {
		return false
	}
	senderPS := ss.peers[stashed.senderID]
	if senderPS == nil || senderPS.peer == nil || senderPS.peer != stashed.senderPeer {
		return false
	}
	ss.ensureSessionMapsLocked()
	if existing, exists := ss.blockBuffer[bid.Num]; exists {
		if existing.Hash == bid.Hash {
			if existing.Peer == nil && stashed.senderPeer != nil {
				existing.Peer = stashed.senderPeer
				ss.blockBuffer[bid.Num] = existing
			}
			return true
		}
		return false
	}
	if ss.chain != nil && bid.Num <= ss.chain.CurrentBlock().Number() {
		// Never stage a competing ancestor over the canonical prefix.
		return ss.maybeAdmitSyncForkBlock(stashed.senderPeer, bid, nil, stashed.raw)
	}
	if ss.backpressureHolding() {
		return false
	}
	ss.stageDiskMu.Lock()
	if ss.stopping.Load() || ss.stageSyncBodyRawLocked(bid, stashed.raw).Failed() {
		ss.stageDiskMu.Unlock()
		return false
	}
	if ss.stagedDiskOwner == nil {
		ss.stagedDiskOwner = make(map[uint64]stagedDiskEntry)
	}
	ss.nextStageOp++
	ss.stagedDiskOwner[bid.Num] = stagedDiskEntry{hash: bid.Hash, sessionGen: ss.sessionGen, opToken: ss.nextStageOp}
	ss.stageDiskMu.Unlock()
	entry := syncdl.BufferedBlock{
		Raw:  stashed.raw,
		Hash: bid.Hash,
		Num:  bid.Num,
		Peer: stashed.senderPeer,
	}
	ss.blockBuffer[bid.Num] = entry
	ss.bufferedHash[bid.Hash] = struct{}{}
	ss.blockPath[bid.Num] = bid.Hash
	ss.bufferedBytes += int64(len(entry.Raw))
	return true
}

func (ss *SyncService) reconcileOrphanedHedgeBlockLocked(bid types.BlockID) bool {
	if ss == nil {
		return false
	}
	if ss.anyPrimaryHoldsLocked(bid) || ss.firstActiveHedgeForBlockLocked(bid.Hash) != nil || ss.isBlockAlreadyAcceptedLocked(bid) {
		return false
	}
	delete(ss.requested, bid.Hash)
	if ss.tryPromoteRetiredIndeterminateHedgeLocked(bid) {
		if ss.started.Load() && !ss.stopping.Load() {
			select {
			case ss.drainWakeCh <- struct{}{}:
			default:
			}
		}
		return false
	}
	for _, existing := range ss.retryList {
		if existing.Hash == bid.Hash {
			return false
		}
	}
	ss.retryList = append(ss.retryList, bid)
	return true
}

func (ss *SyncService) reconcileOrphanedHedgeBlocksLocked(pending map[tcommon.Hash]types.BlockID) int {
	if ss == nil || len(pending) == 0 {
		return 0
	}
	requeued := 0
	for _, bid := range pending {
		if ss.reconcileOrphanedHedgeBlockLocked(bid) {
			requeued++
		}
	}
	return requeued
}

func (ss *SyncService) firstActiveHedgeForBlockLocked(hash tcommon.Hash) *syncHedgeBatch {
	for _, hb := range ss.activeHedges {
		if hb != nil {
			if _, ok := hb.pending[hash]; ok {
				return hb
			}
		}
	}
	return nil
}

func (ss *SyncService) findAllHedgesForBlockLocked(hash tcommon.Hash) []*syncHedgeBatch {
	if len(ss.activeHedges) == 0 {
		return nil
	}
	var matches []*syncHedgeBatch
	for _, hb := range ss.activeHedges {
		if hb != nil {
			if _, ok := hb.pending[hash]; ok {
				matches = append(matches, hb)
			}
		}
	}
	return matches
}

func (ss *SyncService) hasActiveHedgeAtHeightLocked(num uint64) bool {
	for _, hb := range ss.activeHedges {
		if hb == nil {
			continue
		}
		for _, bid := range hb.pending {
			if bid.Num == num {
				return true
			}
		}
	}
	return false
}

func (ss *SyncService) abortPeerHedgesLocked(hedgePeerID string) []types.BlockID {
	if hedgePeerID == "" || len(ss.activeHedges) == 0 {
		return nil
	}
	var orphaned []types.BlockID
	for id, hb := range ss.activeHedges {
		if hb == nil || hb.hedgePeerID != hedgePeerID {
			continue
		}
		delete(ss.activeHedges, id)
		primaryPS := ss.peers[hb.primaryPeerID]
		if primaryPS != nil && primaryPS.batchHedgedBy != nil {
			delete(primaryPS.batchHedgedBy, hedgePeerID)
		}
		for hash, bid := range hb.pending {
			primaryHolds := primaryPS != nil && primaryPS.pending[hash] == bid.Num
			otherHedgeHolds := ss.firstActiveHedgeForBlockLocked(hash) != nil
			if !primaryHolds && !otherHedgeHolds && !ss.isBlockAlreadyAcceptedLocked(bid) {
				orphaned = append(orphaned, bid)
			}
		}
	}
	ss.syncSchedulerInFlightLocked(hedgePeerID)
	return orphaned
}

func (ss *SyncService) allowLateHedgeDuplicate(peerID string, hash tcommon.Hash, now time.Time) {
	if ss == nil || peerID == "" || hash == (tcommon.Hash{}) {
		return
	}
	if now.IsZero() {
		now = ss.nowTime()
	}
	ttl := max(2*ss.fetchTimeout, lateHedgeDuplicateTTL)
	exp := now.Add(ttl)
	key := lateSyncDupKey{peerID: peerID, hash: hash}

	ss.lateHedgeMu.Lock()
	defer ss.lateHedgeMu.Unlock()
	if ss.lateHedgeAllowed == nil {
		ss.lateHedgeAllowed = make(map[lateSyncDupKey]time.Time)
	}
	if len(ss.lateHedgeAllowed) >= maxLateHedgeDuplicates {
		for k, ts := range ss.lateHedgeAllowed {
			if !now.Before(ts) {
				delete(ss.lateHedgeAllowed, k)
			}
		}
		if len(ss.lateHedgeAllowed) >= maxLateHedgeDuplicates {
			for k := range ss.lateHedgeAllowed {
				delete(ss.lateHedgeAllowed, k)
				break
			}
		}
	}
	ss.lateHedgeAllowed[key] = exp
}

func (ss *SyncService) consumeLateHedgeDuplicate(peer *p2p.Peer, id types.BlockID, now time.Time) bool {
	if ss == nil || peer == nil || id.Hash == (tcommon.Hash{}) {
		return false
	}
	if now.IsZero() {
		now = ss.nowTime()
	}
	key := lateSyncDupKey{peerID: peer.ID(), hash: id.Hash}
	ss.lateHedgeMu.Lock()
	exp, ok := ss.lateHedgeAllowed[key]
	if ok {
		delete(ss.lateHedgeAllowed, key)
	}
	ss.lateHedgeMu.Unlock()
	return ok && now.Before(exp)
}

func (ss *SyncService) isExpectedLateSyncDuplicateLocked(peer *p2p.Peer, ps *syncPeerState, id types.BlockID, now time.Time) bool {
	if peer == nil {
		return false
	}
	if ss.consumeLateHedgeDuplicate(peer, id, now) {
		return true
	}
	if ps != nil && ps.peer == peer {
		if reqNum, ok := ps.requestedHashes[id.Hash]; ok && reqNum == id.Num {
			return true
		}
	}
	if ss.handler != nil && ss.handler.hasRemoteSyncFetched(peer, id.Hash) {
		return true
	}
	return false
}

func (ss *SyncService) isBlockAlreadyAcceptedAtHeadLocked(bid types.BlockID, localHead uint64) bool {
	if bid.Num <= localHead && ss.chain != nil {
		if bid.Num <= ss.solidBlockNum() || ss.chain.HasBlockInKhaosDB(bid.Hash) {
			return true
		}
		if canonical, ok := ss.chain.BlockIDByNumber(bid.Num); ok && canonical.Hash == bid.Hash {
			return true
		}
	}
	if existing, ok := ss.blockBuffer[bid.Num]; ok && existing.Hash == bid.Hash {
		return true
	}
	if _, ok := ss.bufferedHash[bid.Hash]; ok {
		return true
	}
	if _, ok := ss.stagingHash[bid.Hash]; ok {
		return true
	}
	if _, ok := ss.importingHash[bid.Hash]; ok {
		return true
	}
	return false
}

func (ss *SyncService) isBlockAlreadyAcceptedLocked(bid types.BlockID) bool {
	var localHead uint64
	if ss.chain != nil {
		if head := ss.chain.CurrentBlock(); head != nil {
			localHead = head.Number()
		}
	}
	return ss.isBlockAlreadyAcceptedAtHeadLocked(bid, localHead)
}

func (ss *SyncService) findHeadOfLineInFlightBatchLocked() (*syncPeerState, []types.BlockID) {
	var localHead uint64
	if ss.chain != nil && ss.chain.CurrentBlock() != nil {
		localHead = ss.chain.CurrentBlock().Number()
	}
	var (
		holPS      *syncPeerState
		holMissing []types.BlockID
	)
	for _, ps := range ss.peers {
		if ps == nil || ps.peer == nil || ps.peer.IsClosed() || ps.inflight <= 0 || len(ps.pendingIDs) == 0 {
			continue
		}
		missing := make([]types.BlockID, 0, len(ps.pendingIDs))
		for _, bid := range ps.pendingIDs {
			if ss.isBlockAlreadyAcceptedAtHeadLocked(bid, localHead) {
				continue
			}
			missing = append(missing, bid)
		}
		if len(missing) == 0 {
			continue
		}
		slices.SortFunc(missing, func(a, b types.BlockID) int {
			return cmp.Compare(a.Num, b.Num)
		})
		if holPS == nil || missing[0].Num < holMissing[0].Num ||
			(missing[0].Num == holMissing[0].Num && ps.peer.ID() < holPS.peer.ID()) {
			holPS = ps
			holMissing = missing
		}
	}
	return holPS, holMissing
}

func (ss *SyncService) isBatchStragglerDueLocked(ps *syncPeerState, missingCount int, now time.Time) bool {
	if ps == nil || ps.peer == nil || ps.batchStartedAt.IsZero() {
		return false
	}
	hedgeAfter := ss.peerHedgeDelayLocked(ps.peer)
	hardAfter := ss.peerHardHedgeDelayLocked(ps.peer)
	batchAge := now.Sub(ps.batchStartedAt)
	idleAge := now.Sub(ps.batchLastProgressAt)
	reqCount := max(ps.batchRequestCount, missingCount+ps.batchReceivedCount, 1)
	if idleAge >= hedgeAfter {
		return true
	}
	if batchAge >= hedgeAfter && ps.batchReceivedCount*2 < reqCount {
		return true
	}
	return batchAge >= hardAfter
}

func (ss *SyncService) hasOverdueHolBatchLocked(now time.Time) bool {
	holPS, holMissing := ss.findHeadOfLineInFlightBatchLocked()
	if holPS == nil || len(holMissing) == 0 {
		return false
	}
	return ss.isBatchStragglerDueLocked(holPS, len(holMissing), now)
}

func (ss *SyncService) canPeerHedgeRangeLocked(candPS *syncPeerState, batchStart, batchEnd uint64, missing []types.BlockID) bool {
	if candPS == nil || candPS.peer == nil || candPS.peer.IsClosed() || candPS.done || candPS.chainRequested {
		return false
	}
	if ss.hasPendingChainProbeLocked(candPS.peer) {
		return false
	}
	if candPS.inflight > 0 || ss.peerActiveHedgeCountLocked(candPS.peer.ID()) > 0 {
		return false
	}
	if candPS.inventoryResponses == 0 || candPS.lastInventoryNum < batchEnd || batchStart < candPS.minFetchNum {
		return false
	}
	for _, bid := range missing {
		if _, ok := candPS.advertisedHashes[bid.Hash]; !ok {
			return false
		}
	}
	for _, bid := range missing {
		if ss.hasPeerRequestedBlockLocked(candPS, bid.Hash) {
			return false
		}
	}
	return true
}

func (ss *SyncService) maybePlanSyncHedgesLocked(now time.Time) []outboundSyncRequest {
	if ss == nil || !ss.syncing.Load() || ss.stopping.Load() || ss.pause.Paused() {
		return nil
	}
	if now.IsZero() {
		now = ss.nowTime()
	}
	if len(ss.activeHedges) >= tsync.MaxConcurrentSyncHedges {
		return nil
	}
	primaryPS, holMissing := ss.findHeadOfLineInFlightBatchLocked()
	if primaryPS == nil || len(holMissing) == 0 {
		return nil
	}
	if len(holMissing) > maxFetchBatch {
		holMissing = holMissing[:maxFetchBatch]
	}
	if primaryPS.batchStartedAt.IsZero() {
		// Reserved but not yet sent.
		return nil
	}
	if !ss.isBatchStragglerDueLocked(primaryPS, len(holMissing), now) {
		return nil
	}

	primaryID := primaryPS.peer.ID()
	activeForBatch := 0
	for _, hb := range ss.activeHedges {
		if hb == nil || hb.primaryPeerID != primaryID || hb.primaryReqSeq != primaryPS.fetchReqSeq || len(hb.pending) == 0 {
			continue
		}
		activeForBatch++
		refTime := hb.sentAt
		if refTime.IsZero() {
			refTime = hb.plannedAt
		}
		if now.Sub(refTime) < ss.peerHedgeDelayLocked(hb.hedgePeer) {
			return nil
		}
	}
	if activeForBatch >= 2 {
		return nil
	}

	batchAge := now.Sub(primaryPS.batchStartedAt)
	if !primaryPS.batchStragglerNoted {
		primaryPS.batchStragglerNoted = true
		ss.peerScheduler().RecordStraggler(primaryID, batchAge, primaryPS.batchDeliveredBytes, now)
	}

	batchStart := holMissing[0].Num
	batchEnd := holMissing[len(holMissing)-1].Num
	targetBytes := ss.estimateBatchTargetBytes(len(holMissing))
	primaryEffectiveScore := addSyncDuration(ss.peerExpectedCompletionLocked(primaryPS, targetBytes, now), batchAge)

	var (
		bestCand  *syncPeerState
		bestScore time.Duration
		bestLat   int64
	)
	for candID, candPS := range ss.peers {
		if candID == primaryID || candPS == nil || candPS.peer == nil {
			continue
		}
		if primaryPS.batchHedgedBy != nil {
			if _, already := primaryPS.batchHedgedBy[candID]; already {
				continue
			}
		}
		if now.Before(candPS.nextFetchAt) {
			continue
		}
		if !candPS.lastFetchSentAt.IsZero() && now.Sub(candPS.lastFetchSentAt) < minFetchRequestInterval {
			continue
		}
		if !ss.canPeerHedgeRangeLocked(candPS, batchStart, batchEnd, holMissing) {
			continue
		}
		candScore := ss.peerExpectedCompletionLocked(candPS, targetBytes, now)
		if candScore >= primaryEffectiveScore {
			continue
		}
		candLat := candPS.peer.AvgLatencyMs()
		if bestCand == nil || candScore < bestScore ||
			(candScore == bestScore && (candLat < bestLat || (candLat == bestLat && candID < bestCand.peer.ID()))) {
			bestCand = candPS
			bestScore = candScore
			bestLat = candLat
		}
	}
	if bestCand == nil {
		return nil
	}

	ss.ensureSessionMapsLocked()
	ss.nextHedgeID++
	hedgeID := ss.nextHedgeID
	bestCandID := bestCand.peer.ID()

	expectedByNum := make(map[uint64]tcommon.Hash, len(holMissing))
	for _, bid := range holMissing {
		expectedByNum[bid.Num] = bid.Hash
	}

	hb := &syncHedgeBatch{
		id:              hedgeID,
		sessionGen:      ss.sessionGen,
		primaryPeerID:   primaryID,
		primaryReqSeq:   primaryPS.fetchReqSeq,
		hedgePeer:       bestCand.peer,
		hedgePeerID:     bestCandID,
		plannedAt:       now,
		prevNextFetchAt: bestCand.nextFetchAt,
		batchStart:      batchStart,
		batchEnd:        batchEnd,
		pending:         make(map[tcommon.Hash]types.BlockID, len(holMissing)),
		expectedByNum:   expectedByNum,
		addedRequested:  make([]tcommon.Hash, 0, len(holMissing)),
	}
	if bestCand.requestedHashes == nil {
		bestCand.requestedHashes = make(map[tcommon.Hash]uint64, len(holMissing))
	}
	if primaryPS.requestedHashes == nil {
		primaryPS.requestedHashes = make(map[tcommon.Hash]uint64, len(holMissing))
	}
	// Register all hedged hashes in hedgePeer.requestedHashes BEFORE wire send,
	// preserve primaryPeer.requestedHashes, and whitelist single-use late
	// duplicates on both peers so neither honest peer can be falsely penalized.
	for _, bid := range holMissing {
		hb.pending[bid.Hash] = bid
		if _, exists := bestCand.requestedHashes[bid.Hash]; !exists {
			bestCand.requestedHashes[bid.Hash] = bid.Num
			hb.addedRequested = append(hb.addedRequested, bid.Hash)
		}
		primaryPS.requestedHashes[bid.Hash] = bid.Num
		ss.allowLateHedgeDuplicate(primaryID, bid.Hash, now)
		ss.allowLateHedgeDuplicate(bestCandID, bid.Hash, now)
	}
	if primaryPS.batchHedgedBy == nil {
		primaryPS.batchHedgedBy = make(map[string]struct{}, 2)
	}
	primaryPS.batchHedgedBy[bestCandID] = struct{}{}
	bestCand.nextFetchAt = now.Add(minFetchRequestInterval)
	ss.activeHedges[hb.id] = hb
	ss.syncSchedulerInFlightLocked(bestCandID)

	return []outboundSyncRequest{{
		peer:       bestCand.peer,
		peerState:  bestCand,
		sessionGen: ss.sessionGen,
		blocks:     append([]types.BlockID(nil), holMissing...),
		hedge:      hb,
	}}
}

func (ss *SyncService) rollbackUnsentHedgeReqLocked(hb *syncHedgeBatch, ps *syncPeerState) int {
	if ss == nil || hb == nil {
		return 0
	}
	delete(ss.activeHedges, hb.id)
	if ps != nil {
		for _, h := range hb.addedRequested {
			delete(ps.requestedHashes, h)
		}
		if ps.lastFetchSentAt.IsZero() || hb.prevNextFetchAt.After(ps.lastFetchSentAt.Add(minFetchRequestInterval)) {
			ps.nextFetchAt = hb.prevNextFetchAt
		} else {
			ps.nextFetchAt = ps.lastFetchSentAt.Add(minFetchRequestInterval)
		}
	}
	if primaryPS := ss.peers[hb.primaryPeerID]; primaryPS != nil && primaryPS.batchHedgedBy != nil {
		delete(primaryPS.batchHedgedBy, hb.hedgePeerID)
	}
	orphaned := ss.reconcileOrphanedHedgeBlocksLocked(hb.pending)
	ss.syncSchedulerInFlightLocked(hb.hedgePeerID)
	return orphaned
}

func (ss *SyncService) sendHedgeFetchBlocksReq(req outboundSyncRequest) {
	peer := req.peer
	hb := req.hedge
	batch := req.blocks
	if ss == nil || peer == nil || hb == nil || len(batch) == 0 || ss.stopping.Load() {
		return
	}
	hashes := make([]tcommon.Hash, len(batch))
	ids := make([][]byte, len(batch))
	for i, bid := range batch {
		hashes[i] = bid.Hash
		ids[i] = hashes[i][:]
	}
	data, _ := proto.Marshal(&corepb.Inventory{
		Type: corepb.Inventory_BLOCK,
		Ids:  ids,
	})

	ss.mu.Lock()
	if ss.stopping.Load() || ss.pause.Paused() || !ss.syncing.Load() || ss.sessionGen != req.sessionGen {
		ss.mu.Unlock()
		return
	}
	activeHB := ss.activeHedges[hb.id]
	ps := ss.peers[peer.ID()]
	if activeHB == nil || activeHB != hb || ps == nil || ps != req.peerState || ps.peer != peer {
		ss.mu.Unlock()
		return
	}
	sendNow := ss.nowTime()
	if !ps.lastFetchSentAt.IsZero() && sendNow.Sub(ps.lastFetchSentAt) < minFetchRequestInterval {
		wait := minFetchRequestInterval - sendNow.Sub(ps.lastFetchSentAt)
		orphaned := ss.rollbackUnsentHedgeReqLocked(hb, ps)
		ss.armHedgeTimerWithWaitLocked(wait)
		var out []outboundSyncRequest
		if orphaned > 0 {
			out = ss.fillFetchSlotsLocked(sendNow)
		}
		ss.mu.Unlock()
		if len(out) > 0 {
			ss.sendOutboundRequests(out)
		}
		return
	}

	validBatch := make([]types.BlockID, 0, len(batch))
	for _, bid := range batch {
		if _, stillPending := hb.pending[bid.Hash]; !stillPending {
			continue
		}
		if ss.isBlockAlreadyAcceptedLocked(bid) {
			delete(hb.pending, bid.Hash)
			continue
		}
		validBatch = append(validBatch, bid)
	}
	if len(validBatch) == 0 {
		orphaned := ss.rollbackUnsentHedgeReqLocked(hb, ps)
		ss.armHedgeTimerLocked(sendNow)
		var out []outboundSyncRequest
		if orphaned > 0 {
			out = ss.fillFetchSlotsLocked(sendNow)
		}
		ss.mu.Unlock()
		if len(out) > 0 {
			ss.sendOutboundRequests(out)
		}
		return
	}
	if len(validBatch) != len(batch) {
		validSet := make(map[tcommon.Hash]struct{}, len(validBatch))
		hashes = make([]tcommon.Hash, len(validBatch))
		ids = make([][]byte, len(validBatch))
		for i, bid := range validBatch {
			validSet[bid.Hash] = struct{}{}
			hashes[i] = bid.Hash
			ids[i] = hashes[i][:]
		}
		keptAdded := hb.addedRequested[:0]
		for _, h := range hb.addedRequested {
			if _, keep := validSet[h]; keep {
				keptAdded = append(keptAdded, h)
			} else {
				delete(ps.requestedHashes, h)
			}
		}
		hb.addedRequested = keptAdded
		data, _ = proto.Marshal(&corepb.Inventory{
			Type: corepb.Inventory_BLOCK,
			Ids:  ids,
		})
	}
	for _, bid := range validBatch {
		ps.requestedHashes[bid.Hash] = bid.Num
	}
	sent := !ss.backpressureHolding() && !ss.fetchBackpressured && peerTrySend(peer, p2p.MsgFetchInvData, data)
	if !sent {
		orphaned := ss.rollbackUnsentHedgeReqLocked(hb, ps)
		if ps.nextFetchAt.Before(sendNow.Add(minFetchRequestInterval)) {
			ps.nextFetchAt = sendNow.Add(minFetchRequestInterval)
		}
		ss.armHedgeTimerLocked(sendNow)
		var out []outboundSyncRequest
		if orphaned > 0 {
			out = ss.fillFetchSlotsLocked(sendNow)
		}
		ss.mu.Unlock()
		if len(out) > 0 {
			ss.sendOutboundRequests(out)
		}
		return
	}
	sendNow = ss.nowTime()
	hb.dispatched = true
	hb.sentAt = sendNow
	ps.lastFetchSentAt = sendNow
	ps.nextFetchAt = sendNow.Add(minFetchRequestInterval)
	ss.hedgesTriggered.Add(1)
	ss.syncSchedulerInFlightLocked(peer.ID())
	ss.armHedgeTimerLocked(sendNow)
	if ss.handler != nil {
		ss.handler.recordRemoteSyncFetchedHashes(peer, hashes)
	}
	ss.mu.Unlock()
	syncLog.Debug("Dispatched hedged sync block fetch",
		"hedgePeer", peer.ID(),
		"primaryPeer", hb.primaryPeerID,
		"fromBlock", validBatch[0].Num,
		"toBlock", validBatch[len(validBatch)-1].Num,
		"missingBlocks", len(validBatch))
}

func (ss *SyncService) stopHedgeTimerLocked() {
	ss.hedgeSeq++
	if ss.hedgeTimer != nil {
		ss.hedgeTimer.Stop()
		ss.hedgeTimer = nil
	}
	ss.hedgeTimerDeadline = time.Time{}
}

func (ss *SyncService) armHedgeTimerWithWaitLocked(wait time.Duration) {
	if ss == nil || ss.stopping.Load() || !ss.syncing.Load() || ss.pause.Paused() {
		ss.stopHedgeTimerLocked()
		return
	}
	if wait < 5*time.Millisecond {
		wait = 5 * time.Millisecond
	}
	if wait > tsync.MaxSyncHedgeDelay {
		wait = tsync.MaxSyncHedgeDelay
	}
	deadline := time.Now().Add(wait)
	// Do not push back an already-armed earlier hedge wakeup (e.g. an
	// already-expired active hedge waiting for retirement in 5ms). Every
	// sessionGen bump routes through stopHedgeTimerLocked, zeroing deadline.
	if ss.hedgeTimer != nil && !ss.hedgeTimerDeadline.IsZero() && !ss.hedgeTimerDeadline.After(deadline) {
		return
	}
	if ss.hedgeTimer != nil {
		ss.hedgeTimer.Stop()
	}
	ss.hedgeSeq++
	seq := ss.hedgeSeq
	gen := ss.sessionGen
	ss.hedgeTimerDeadline = deadline
	ss.hedgeTimer = time.AfterFunc(wait, func() {
		ss.runTimerCallback(func() {
			ss.onHedgeTimerBound(gen, seq)
		})
	})
}

func (ss *SyncService) armHedgeTimerLocked(now time.Time) {
	if ss == nil || ss.stopping.Load() || !ss.syncing.Load() || ss.pause.Paused() {
		ss.stopHedgeTimerLocked()
		return
	}
	if now.IsZero() {
		now = ss.nowTime()
	}
	holPS, holMissing := ss.findHeadOfLineInFlightBatchLocked()
	if holPS == nil && len(ss.activeHedges) == 0 {
		ss.stopHedgeTimerLocked()
		return
	}

	var (
		earliestHedgeTimeout time.Duration
		hasHedgeTimeout      bool
	)
	if ss.fetchTimeout > 0 {
		for _, hb := range ss.activeHedges {
			if hb == nil || !hb.dispatched {
				continue
			}
			ref := hb.sentAt
			if ref.IsZero() {
				continue
			}
			rem := ss.fetchTimeout - now.Sub(ref)
			if rem < 0 {
				rem = 0
			}
			if !hasHedgeTimeout || rem < earliestHedgeTimeout {
				earliestHedgeTimeout = rem
				hasHedgeTimeout = true
			}
		}
	}

	wait := tsync.MaxSyncHedgeDelay
	if hasHedgeTimeout && earliestHedgeTimeout < wait {
		wait = earliestHedgeTimeout
	}

	if !ss.fetchBackpressured && !ss.backpressureHolding() && holPS != nil && len(holMissing) > 0 && !holPS.batchStartedAt.IsZero() {
		if len(holMissing) > maxFetchBatch {
			holMissing = holMissing[:maxFetchBatch]
		}
		if !ss.isBatchStragglerDueLocked(holPS, len(holMissing), now) {
			hedgeAfter := ss.peerHedgeDelayLocked(holPS.peer)
			hardAfter := ss.peerHardHedgeDelayLocked(holPS.peer)
			reqCount := max(holPS.batchRequestCount, len(holMissing)+holPS.batchReceivedCount, 1)
			dueAt := holPS.batchLastProgressAt.Add(hedgeAfter)
			if hardDue := holPS.batchStartedAt.Add(hardAfter); hardDue.Before(dueAt) {
				dueAt = hardDue
			}
			if holPS.batchReceivedCount*2 < reqCount {
				if softDue := holPS.batchStartedAt.Add(hedgeAfter); softDue.Before(dueAt) {
					dueAt = softDue
				}
			}
			if dueAt.After(now) {
				if rem := dueAt.Sub(now); rem < wait {
					wait = rem
				}
			} else if tsync.SyncHedgeCheckInterval < wait {
				wait = tsync.SyncHedgeCheckInterval
			}
		} else {
			// Head-of-line batch is already due. Avoid 20 Hz timer spin when
			// capped, cooling down, or lacking any eligible idle candidate peer.
			primaryID := holPS.peer.ID()
			activeForBatch := 0
			var cooldownRem time.Duration
			for _, hb := range ss.activeHedges {
				if hb == nil || hb.primaryPeerID != primaryID || hb.primaryReqSeq != holPS.fetchReqSeq || len(hb.pending) == 0 {
					continue
				}
				activeForBatch++
				refTime := hb.sentAt
				if refTime.IsZero() {
					refTime = hb.plannedAt
				}
				if !refTime.IsZero() {
					if rem := ss.peerHedgeDelayLocked(hb.hedgePeer) - now.Sub(refTime); rem > cooldownRem {
						cooldownRem = rem
					}
				}
			}
			if len(ss.activeHedges) >= tsync.MaxConcurrentSyncHedges || activeForBatch >= 2 {
				// Wait for the earliest active hedge timeout (already in wait).
			} else if cooldownRem > 0 {
				if cooldownRem < wait {
					wait = cooldownRem
				}
			} else {
				batchStart := holMissing[0].Num
				batchEnd := holMissing[len(holMissing)-1].Num
				targetBytes := ss.estimateBatchTargetBytes(len(holMissing))
				primaryEffectiveScore := addSyncDuration(ss.peerExpectedCompletionLocked(holPS, targetBytes, now), now.Sub(holPS.batchStartedAt))
				var earliest time.Duration
				for id, candPS := range ss.peers {
					if id == primaryID || candPS == nil || candPS.peer == nil {
						continue
					}
					if holPS.batchHedgedBy != nil {
						if _, already := holPS.batchHedgedBy[id]; already {
							continue
						}
					}
					if !ss.canPeerHedgeRangeLocked(candPS, batchStart, batchEnd, holMissing) {
						continue
					}
					if candScore := ss.peerExpectedCompletionLocked(candPS, targetBytes, now); candScore >= primaryEffectiveScore {
						continue
					}
					candNext := candPS.nextFetchAt
					if !candPS.lastFetchSentAt.IsZero() {
						if minNext := candPS.lastFetchSentAt.Add(minFetchRequestInterval); minNext.After(candNext) {
							candNext = minNext
						}
					}
					if !candNext.After(now) {
						continue
					}
					rem := candNext.Sub(now)
					if earliest == 0 || rem < earliest {
						earliest = rem
					}
				}
				if earliest > 0 {
					if earliest < wait {
						wait = earliest
					}
				} else if idleWait := 500 * time.Millisecond; idleWait < wait {
					// No faster paced candidate is awaiting 400ms clearance; recheck calmly.
					wait = idleWait
				}
			}
		}
	}
	ss.armHedgeTimerWithWaitLocked(wait)
}

func (ss *SyncService) onHedgeTimerBound(gen, seq uint64) {
	ss.mu.Lock()
	if ss.stopping.Load() || ss.pause.Paused() || !ss.syncing.Load() || ss.sessionGen != gen || ss.hedgeSeq != seq {
		ss.mu.Unlock()
		return
	}
	ss.hedgeTimer = nil
	ss.hedgeTimerDeadline = time.Time{}
	now := ss.nowTime()

	// Retire any individual hedge batch that exceeded fetchTimeout without completing.
	retiredAnyHedge := false
	for id, hb := range ss.activeHedges {
		if hb == nil {
			delete(ss.activeHedges, id)
			continue
		}
		ref := hb.sentAt
		if ref.IsZero() {
			ref = hb.plannedAt
		}
		if hb.dispatched && ss.fetchTimeout > 0 && !ref.IsZero() && now.Sub(ref) >= ss.fetchTimeout {
			retiredAnyHedge = true
			delete(ss.activeHedges, id)
			ss.peerScheduler().RecordTimeout(hb.hedgePeerID, ss.fetchTimeout, now)
			primaryPS := ss.peers[hb.primaryPeerID]
			if primaryPS != nil && primaryPS.batchHedgedBy != nil {
				delete(primaryPS.batchHedgedBy, hb.hedgePeerID)
			}
			ss.reconcileOrphanedHedgeBlocksLocked(hb.pending)
			ss.syncSchedulerInFlightLocked(hb.hedgePeerID)
		}
	}

	out := ss.fillFetchSlotsLocked(now)
	needJoin := len(out) == 0 &&
		len(ss.peers) < maxParallelSyncPeers &&
		ss.hasOverdueHolBatchLocked(now) &&
		(ss.lastPeerJoinAttempt.IsZero() || now.Sub(ss.lastPeerJoinAttempt) >= peerJoinAttemptInterval)
	if needJoin {
		ss.lastPeerJoinAttempt = now
	}
	needDrainWake := retiredAnyHedge && len(out) == 0
	ss.mu.Unlock()

	if ss.stopping.Load() {
		return
	}
	if len(out) > 0 {
		ss.sendOutboundRequests(out)
	}
	if needJoin && ss.handler != nil {
		ss.joinAvailablePeers()
	}
	if needDrainWake {
		ss.triggerDrain()
	}
}

func (ss *SyncService) checkMismatchedHedgeResponseLocked(peer *p2p.Peer, ps *syncPeerState, id types.BlockID) error {
	if peer == nil {
		return nil
	}
	peerID := peer.ID()
	var mismatchErr error
	for _, hb := range ss.activeHedges {
		if hb == nil || hb.hedgePeerID != peerID || hb.hedgePeer != peer {
			continue
		}
		for _, expected := range hb.pending {
			if expected.Num == id.Num && expected.Hash != id.Hash {
				mismatchErr = fmt.Errorf("hedged sync block #%d hash mismatch: got %x, want %x", id.Num, id.Hash, expected.Hash)
				break
			}
		}
		if mismatchErr != nil {
			break
		}
		if id.Num >= hb.batchStart && id.Num <= hb.batchEnd {
			if expHash, ok := hb.expectedByNum[id.Num]; ok && expHash != id.Hash {
				mismatchErr = fmt.Errorf("hedged sync block #%d hash mismatch: got %x, want %x", id.Num, id.Hash, expHash)
				break
			}
		}
	}
	if mismatchErr == nil && ps != nil && ps.peer == peer && ps.inflight > 0 {
		for _, expected := range ps.pendingIDs {
			if expected.Num == id.Num && expected.Hash != id.Hash && ss.firstActiveHedgeForBlockLocked(expected.Hash) != nil {
				mismatchErr = fmt.Errorf("primary sync block #%d hash mismatch under active hedge: got %x, want %x", id.Num, id.Hash, expected.Hash)
				break
			}
		}
	}
	if mismatchErr == nil {
		return nil
	}
	if ss.handler != nil && ss.handler.hasPeerAdvBlockRequest(peer, id.Hash) {
		return nil
	}
	return mismatchErr
}

func (ss *SyncService) expectedContinuityForHedgedBlockLocked(id types.BlockID, _ *syncHedgeBatch) (expectedParent tcommon.Hash, hasExpectedParent bool, expectedChildParent tcommon.Hash, hasExpectedChildParent bool) {
	// Only derive continuity anchors from verified local canonical/solidified
	// chain state. Never consult unverified peer-supplied inventory reservations
	// (blockPath / expectedByNum / stagingNum) or unverified raw blockBuffer
	// entries, which a Byzantine peer could poison to get an honest peer
	// penalized and quarantined with BAD_BLOCK.
	if ss == nil || ss.chain == nil {
		return tcommon.Hash{}, false, tcommon.Hash{}, false
	}
	head := ss.chain.CurrentBlock()
	if head == nil {
		return tcommon.Hash{}, false, tcommon.Hash{}, false
	}
	solidNum := ss.solidBlockNum()
	noUnsolidifiedForkWindow := !ss.hasUnsolidifiedForkWindow()
	if id.Num > 0 {
		prevNum := id.Num - 1
		if prevNum <= head.Number() && (prevNum == 0 || prevNum <= solidNum || noUnsolidifiedForkWindow) {
			if canonPrev, ok := ss.chain.BlockIDByNumber(prevNum); ok && canonPrev.Hash != (tcommon.Hash{}) {
				expectedParent = canonPrev.Hash
				hasExpectedParent = true
			}
		}
	}
	nextNum := id.Num + 1
	if nextNum <= head.Number() && (nextNum <= solidNum || noUnsolidifiedForkWindow) {
		if canonNext := ss.chain.GetBlockByNumber(nextNum); canonNext != nil {
			if childParent := canonNext.ParentHash(); childParent != (tcommon.Hash{}) {
				expectedChildParent = childParent
				hasExpectedChildParent = true
			}
		}
	}
	return expectedParent, hasExpectedParent, expectedChildParent, hasExpectedChildParent
}

func recoverHedgedBlockWitnessWithMode(block *types.Block, strict bool) (tcommon.Address, error) {
	if block == nil || block.Proto() == nil || block.Proto().GetBlockHeader() == nil || block.Proto().GetBlockHeader().GetRawData() == nil {
		return tcommon.Address{}, dpos.ErrInvalidSignature
	}
	if strict {
		sigLen := len(block.WitnessSignature())
		if sigLen < 65 || sigLen > 68 {
			return tcommon.Address{}, dpos.ErrInvalidSignature
		}
	}
	recoverySig, err := types.SignatureForRecovery(block.WitnessSignature())
	if err != nil {
		return tcommon.Address{}, dpos.ErrInvalidSignature
	}
	data, err := proto.Marshal(block.Proto().BlockHeader.RawData)
	if err != nil {
		return tcommon.Address{}, err
	}
	hash := sha256.Sum256(data)
	if strict {
		return crypto.SigToAddressStrictJava(hash[:], recoverySig)
	}
	return crypto.SigToAddressJavaCompat(hash[:], recoverySig)
}

func (ss *SyncService) verifyHedgedBlockConsensusOffLock(decoded *types.Block, preSeq uint64, preHead *types.Block, dp *state.DynamicProperties) (bool, error) {
	if ss == nil || ss.chain == nil || !ss.chain.HasConsensusEngine() || decoded == nil || decoded.Number() == 0 {
		return true, nil
	}
	header := decoded.Proto().GetBlockHeader()
	if header == nil || header.GetRawData() == nil {
		return false, dpos.ErrInvalidSignature
	}
	isExactParentNow := func() bool {
		return isExactReadableParentState(ss.chain, decoded, preSeq, preHead)
	}

	hasLegacy := len(header.GetWitnessSignature()) != 0
	hasPQField := header.GetPqAuthSig() != nil
	pqActive := dp != nil && dp.AllowPQSignatures()

	validateLegacyStateless := func() error {
		strict := dp != nil && dp.AllowStrictEcdsaValidation()
		if strict {
			sigLen := len(decoded.WitnessSignature())
			if sigLen < 65 || sigLen > 68 {
				return dpos.ErrInvalidSignature
			}
		}
		if _, recErr := decoded.CachedRecoveredWitnessMode(strict, func(b *types.Block) (tcommon.Address, error) {
			return recoverHedgedBlockWitnessWithMode(b, strict)
		}); recErr != nil {
			return dpos.ErrInvalidSignature
		}
		return nil
	}

	switch {
	case !hasLegacy && !hasPQField:
		return false, dpos.ErrInvalidSignature
	case hasLegacy && hasPQField:
		// Under consensus/dpos/verify.go:200-207, PQ1 makes witness_signature
		// and pq_auth_sig mutually exclusive once AllowPQSignatures activates,
		// while before PQ activates an inert pq_auth_sig tag is ignored as an
		// unknown field on a valid legacy ECDSA block.
		if pqActive {
			return false, dpos.ErrInvalidSignature
		}
		if err := validateLegacyStateless(); err != nil {
			return false, err
		}
		if !isExactParentNow() {
			// PQ could activate in an unexecuted intermediate block, turning a
			// hybrid header invalid at sequential import: defer without BAD_BLOCK.
			return false, nil
		}
	case hasLegacy:
		if err := validateLegacyStateless(); err != nil {
			return false, err
		}
	default: // !hasLegacy && hasPQField
		auth := header.GetPqAuthSig()
		rawHeaderBytes, mErr := proto.Marshal(header.GetRawData())
		if mErr != nil {
			return false, dpos.ErrInvalidSignature
		}
		digest := sha256.Sum256(rawHeaderBytes)
		derivedAddr, aErr := pq.Address(auth.GetScheme(), auth.GetPublicKey())
		if aErr != nil {
			return false, dpos.ErrInvalidSignature
		}
		if vErr := pq.Validate(auth, derivedAddr, digest[:]); vErr != nil {
			return false, dpos.ErrInvalidSignature
		}
		if !pqActive {
			if isExactParentNow() {
				return false, dpos.ErrInvalidSignature
			}
			return false, nil
		}
	}

	if advErr := ss.chain.VerifyAdvBlockSignature(decoded); advErr != nil {
		if isExactParentNow() && !(dp != nil && dp.AllowMultiSign() && ss.chain.HasPermissionUpdatedOwner(decoded.WitnessAddress())) {
			return false, advErr
		}
		// Ahead-of-head bulk-sync block (intermediate WitnessCreate /
		// AccountPermissionUpdate / fork activation not yet in committed state)
		// or recent unsolidified permission rotation: never falsely BAD_BLOCK
		// the peer and never let an unverified hedge cancel a live primary.
		return false, nil
	}
	if hasLegacy && hasPQField && !isExactParentNow() {
		return false, nil
	}
	return true, nil
}

func (ss *SyncService) verifyHedgedBlockOffLock(id types.BlockID, block *types.Block, raw []byte, expectedParent tcommon.Hash, hasExpectedParent bool, expectedChildParent tcommon.Hash, hasExpectedChildParent bool) (*types.Block, []byte, error) {
	decoded, rawBytes, _, err := ss.verifyHedgedBlockOffLockWithSigStatus(
		id, block, raw,
		expectedParent, hasExpectedParent,
		expectedChildParent, hasExpectedChildParent,
	)
	return decoded, rawBytes, err
}

func (ss *SyncService) verifyHedgedBlockOffLockWithSigStatus(id types.BlockID, block *types.Block, raw []byte, expectedParent tcommon.Hash, hasExpectedParent bool, expectedChildParent tcommon.Hash, hasExpectedChildParent bool) (*types.Block, []byte, bool, error) {
	rawBytes := raw
	if len(rawBytes) == 0 && block != nil {
		var err error
		rawBytes, err = proto.Marshal(block.Proto())
		if err != nil {
			return nil, nil, false, fmt.Errorf("marshal hedged block #%d: %w", id.Num, err)
		}
	}
	if len(rawBytes) == 0 {
		return nil, nil, false, fmt.Errorf("empty hedged block #%d payload", id.Num)
	}
	if binary.BigEndian.Uint64(id.Hash[:8]) != id.Num {
		return nil, nil, false, fmt.Errorf("hedged block #%d id height prefix mismatch", id.Num)
	}
	decoded, err := types.UnmarshalBlock(rawBytes)
	if err != nil {
		return nil, nil, false, fmt.Errorf("unmarshal hedged block #%d: %w", id.Num, err)
	}
	preSeq, preHead, dp := snapshotReadableHeadAndDynProps(ss.chain)
	deferProtoPQCheck := false
	if ss != nil && ss.chain != nil {
		if err := checkProtoFilterBlockEnvelopeAndContracts(ss.chain, rawBytes, decoded.Proto()); err != nil {
			return nil, nil, false, fmt.Errorf("proto filter hedged block #%d: %w", id.Num, err)
		}
		if isProtoFilterEnabled(ss.chain) && (dp == nil || !dp.AllowPQSignatures()) && blockHasAnyPqAuthSig(decoded.Proto()) {
			if isExactReadableParentState(ss.chain, decoded, preSeq, preHead) {
				if err := checkProtoFilterBlockPrePQFields(decoded.Proto()); err != nil {
					return nil, nil, false, fmt.Errorf("proto filter hedged block #%d: %w", id.Num, err)
				}
			} else {
				// Ahead-of-head block while proto filter is enabled at pre-PQ
				// committed head: an intermediate block may activate PQ before
				// this height, so do not BAD_BLOCK; defer PQ activation gate to
				// sequential import while keeping primary request alive.
				deferProtoPQCheck = true
			}
		}
	}
	decoded.Sanitize()
	if decoded.Number() != id.Num || decoded.Hash() != id.Hash {
		return nil, nil, false, fmt.Errorf("hedged block id mismatch: got #%d %x, want #%d %x", decoded.Number(), decoded.Hash(), id.Num, id.Hash)
	}
	if err := validateBlockHeaderAndTxs(ss.chain, decoded); err != nil {
		return nil, nil, false, fmt.Errorf("validate hedged block #%d: %w", id.Num, err)
	}
	if len(decoded.Proto().GetTransactions()) > 0 && len(decoded.Proto().BlockHeader.RawData.TxTrieRoot) == 0 {
		if err := decoded.ValidateTransactionMerkleRoot(); err != nil {
			return nil, nil, false, fmt.Errorf("validate hedged block #%d tx merkle root: %w", id.Num, err)
		}
	}
	sigVerified, sigErr := ss.verifyHedgedBlockConsensusOffLock(decoded, preSeq, preHead, dp)
	if sigErr != nil {
		return nil, nil, false, sigErr
	}
	if deferProtoPQCheck {
		sigVerified = false
	}
	parentHash := decoded.ParentHash()
	if hasExpectedParent && expectedParent != (tcommon.Hash{}) && parentHash != expectedParent {
		return nil, nil, false, fmt.Errorf("%w: hedged block #%d parent %x != expected %x", core.ErrInvalidParent, id.Num, parentHash, expectedParent)
	}
	if hasExpectedChildParent && expectedChildParent != (tcommon.Hash{}) && expectedChildParent != id.Hash {
		return nil, nil, false, fmt.Errorf("%w: next canonical block #%d expects parent %x, got #%d %x", core.ErrInvalidParent, id.Num+1, expectedChildParent, id.Num, id.Hash)
	}
	return decoded, rawBytes, sigVerified, nil
}

func (ss *SyncService) penalizeInvalidHedgeSenderLocked(badPeer *p2p.Peer, blockNum uint64, err error) []outboundSyncRequest {
	if ss == nil || badPeer == nil {
		return nil
	}
	now := ss.nowTime()
	badID := badPeer.ID()
	if ps := ss.peers[badID]; ps == nil || ps.peer != badPeer {
		return nil
	}
	ss.hedgesRejected.Add(1)
	ss.peerScheduler().RecordInvalidBlock(badID, now)
	// Remove badPeer's active hedges and session peer state while preserving
	// surviving primary / counterpart hedge ownership and blockPath reservations.
	ss.removePeerStateLocked(badID, true)
	syncLog.Warn("Rejected invalid hedged sync block (Verify-Before-Cancel preserved counterpart)",
		"badPeer", badID, "block", blockNum, "err", err)
	out := ss.fillFetchSlotsLocked(now)
	progress := ss.sessionProgressLocked()
	ss.protectReadyPrefixLocked(&progress)
	plan := syncdl.PlanPeerFailover(syncdl.PeerFailoverInput{OutboundRequests: len(out), Progress: progress})
	syncdl.ApplyPeerFailoverLockedPlan(plan, syncPeerFailoverApplier{service: ss, exclude: badPeer, out: out})
	if !plan.Reset && len(out) == 0 {
		if progress.ShouldFinish() {
			ss.finishSyncGen(ss.sessionGen)
		} else {
			ss.wakeDrainLoop()
		}
	}
	return out
}

func (ss *SyncService) disconnectInvalidHedgePeer(badPeer *p2p.Peer, blockNum uint64, err error) {
	if badPeer == nil {
		return
	}
	badPeer.RecordDisconnectCause(fmt.Sprintf("invalid hedged sync block #%d: %v", blockNum, err))
	if ss != nil && ss.handler != nil {
		ss.handler.disconnectPeer(badPeer, corepb.ReasonCode_BAD_BLOCK)
		from := ss.handler.peerAdvertisedEndpoint(badPeer)
		ss.handler.quarantineDishonestSyncPeer(badPeer, from)
		if !ss.syncing.Load() && !ss.stopping.Load() {
			ss.tryFindSyncPeer(badPeer)
		}
	} else {
		go badPeer.Close()
	}
}

func (ss *SyncService) completeHedgeBatchLocked(hb *syncHedgeBatch, now time.Time) {
	if ss == nil || hb == nil {
		return
	}
	delete(ss.activeHedges, hb.id)
	if primaryPS := ss.peers[hb.primaryPeerID]; primaryPS != nil && primaryPS.batchHedgedBy != nil {
		delete(primaryPS.batchHedgedBy, hb.hedgePeerID)
	}
	if hb.verifiedBlocks > 0 {
		refStart := hb.sentAt
		if refStart.IsZero() {
			refStart = hb.plannedAt
		}
		endAt := hb.lastRecvAt
		if endAt.IsZero() {
			endAt = now
		}
		ss.peerScheduler().RecordVerifiedDelivery(hb.hedgePeerID, hb.verifiedBytes, hb.verifiedBlocks, endAt.Sub(refStart), now)
	}
	ss.syncSchedulerInFlightLocked(hb.hedgePeerID)
}

func (ss *SyncService) settleVerifiedHedgedBlockLocked(winnerPeer *p2p.Peer, winnerPS *syncPeerState, id types.BlockID, rawSize int, inPrimary bool, winnerHB *syncHedgeBatch, sigVerified bool) []*p2p.Peer {
	now := ss.nowTime()
	winnerID := winnerPeer.ID()
	var loserPeers []*p2p.Peer

	if winnerHB != nil {
		if sigVerified {
			refStart := winnerHB.sentAt
			if refStart.IsZero() {
				refStart = winnerHB.plannedAt
			}
			if winnerHB.firstRecvAt.IsZero() {
				winnerHB.firstRecvAt = now
				if !refStart.IsZero() && now.After(refStart) {
					ss.peerScheduler().RecordRTT(winnerID, now.Sub(refStart), now)
				}
			}
			winnerHB.lastRecvAt = now
			winnerHB.verifiedBlocks++
			winnerHB.verifiedBytes += int64(rawSize)
		}
		delete(winnerHB.pending, id.Hash)
		if winnerPS != nil {
			winnerPS.blocksReceived++
		}
	}

	// Cancel counterpart active hedges holding id.Hash.
	for _, otherHB := range ss.findAllHedgesForBlockLocked(id.Hash) {
		if otherHB == winnerHB {
			continue
		}
		delete(otherHB.pending, id.Hash)
		ss.allowLateHedgeDuplicate(otherHB.hedgePeerID, id.Hash, now)
		if otherHB.hedgePeer != nil && otherHB.hedgePeer != winnerPeer {
			loserPeers = append(loserPeers, otherHB.hedgePeer)
		}
		if len(otherHB.pending) == 0 {
			ss.completeHedgeBatchLocked(otherHB, now)
		}
	}

	// Settle or cancel primary peer tracking for id.Hash.
	if inPrimary && winnerPS != nil {
		receipt := syncdl.AcknowledgeFetchReceipt(syncdl.FetchReceiptState{
			Inflight:   winnerPS.inflight,
			Pending:    winnerPS.pending,
			PendingIDs: winnerPS.pendingIDs,
		}, id.Hash, id.Num)
		applier := &syncFetchReceiptSettlementApplier{
			service:   ss,
			peerState: winnerPS,
			blockHash: id.Hash,
			batchDone: receipt.BatchDone,
		}
		plan := syncdl.PlanFetchReceiptRun(syncdl.FetchReceiptRunInput{Receipt: receipt})
		syncdl.ApplyFetchReceiptRunLockedPreBufferPlan(plan, applier)
		delete(winnerPS.pendingReqSeq, id.Hash)
		winnerPS.blocksReceived++
		if winnerPS.batchStartedAt.IsZero() {
			winnerPS.batchStartedAt = now
		}
		if winnerPS.batchFirstRecvAt.IsZero() {
			winnerPS.batchFirstRecvAt = now
		}
		winnerPS.batchLastProgressAt = now
		winnerPS.batchReceivedCount++
		winnerPS.batchDeliveredBytes += int64(rawSize)
		if receipt.BatchDone {
			if !winnerPS.batchFirstRecvAt.IsZero() && !winnerPS.batchStartedAt.IsZero() {
				ss.peerScheduler().RecordRTT(winnerID, winnerPS.batchFirstRecvAt.Sub(winnerPS.batchStartedAt), now)
			}

			ss.syncSchedulerInFlightLocked(winnerID)
		}
	} else {
		// Hedge peer won: cancel id.Hash from whichever primary peer holds it,
		// while preserving primaryPS.requestedHashes and whitelisting its late
		// duplicate response so the slower honest primary peer is never banned.
		for _, pState := range ss.peers {
			if pState == nil || pState.pending[id.Hash] != id.Num {
				continue
			}
			ss.hedgesWon.Add(1)
			delete(pState.pending, id.Hash)
			delete(pState.pendingIDs, id.Hash)
			delete(pState.pendingReqSeq, id.Hash)
			if pState.requestedHashes == nil {
				pState.requestedHashes = make(map[tcommon.Hash]uint64)
			}
			pState.requestedHashes[id.Hash] = id.Num
			if pState.peer != nil {
				ss.allowLateHedgeDuplicate(pState.peer.ID(), id.Hash, now)
				if pState.peer != winnerPeer {
					loserPeers = append(loserPeers, pState.peer)
				}
			}
			if pState.inflight > 0 {
				pState.inflight--
			}
			if pState.inflight == 0 {
				if pState.fetchTimer != nil {
					pState.fetchSeq++
					pState.fetchTimer.Stop()
					pState.fetchTimer = nil
				}
				pState.fetchDeadline = time.Time{}
				pState.fetchHardDeadline = time.Time{}
				residualWindow := min(ss.fetchTimeout, 2*tsync.MaxSyncHedgeDelay)
				if residualWindow <= 0 {
					residualWindow = 2 * tsync.MaxSyncHedgeDelay
				}
				if pState.peer != nil && !pState.batchFirstRecvAt.IsZero() && !pState.batchStartedAt.IsZero() {
					ss.peerScheduler().RecordRTT(pState.peer.ID(), pState.batchFirstRecvAt.Sub(pState.batchStartedAt), now)
				}
				pState.remoteResidualUntil = now.Add(residualWindow)
				if pState.peer != nil {
					ss.syncSchedulerInFlightLocked(pState.peer.ID())
				}
			}
		}
		delete(ss.requested, id.Hash)
	}

	if winnerHB != nil && len(winnerHB.pending) == 0 {
		ss.completeHedgeBatchLocked(winnerHB, now)
	}
	return loserPeers
}

func (ss *SyncService) handleHedgedFetchedBlockLocked(peer *p2p.Peer, ps *syncPeerState, id types.BlockID, block *types.Block, raw []byte, inPrimary bool, hb *syncHedgeBatch) bool {
	if ss.isBlockAlreadyAcceptedLocked(id) {
		now := ss.nowTime()
		for _, other := range ss.findAllHedgesForBlockLocked(id.Hash) {
			delete(other.pending, id.Hash)
			if other != hb {
				ss.allowLateHedgeDuplicate(other.hedgePeerID, id.Hash, now)
			}
			if len(other.pending) == 0 {
				ss.completeHedgeBatchLocked(other, now)
			}
		}
		// A duplicate can arrive on the hedge connection before the
		// primary. Retire the primary request in either ordering.
		for _, primary := range ss.peers {
			if primary == nil || primary.pending[id.Hash] != id.Num {
				continue
			}
			if primary.peer != peer {
				ss.allowLateHedgeDuplicate(primary.peer.ID(), id.Hash, now)
			}
			ps := primary
			delete(ps.pending, id.Hash)
			delete(ps.pendingIDs, id.Hash)
			delete(ps.pendingReqSeq, id.Hash)
			if ps.inflight > 0 {
				ps.inflight--
			}
			if ps.inflight == 0 {
				ps.fetchSeq++
				if ps.fetchTimer != nil {
					ps.fetchTimer.Stop()
				}
				ps.fetchTimer = nil
				ps.fetchDeadline = time.Time{}
				ps.fetchHardDeadline = time.Time{}
				ss.syncSchedulerInFlightLocked(ps.peer.ID())
			}
		}
		delete(ss.requested, id.Hash)
		out := ss.fillFetchSlotsLocked(now)
		ss.mirrorLegacyLocked()
		ss.mu.Unlock()
		ss.triggerDrain()
		if len(out) > 0 {
			ss.sendOutboundRequests(out)
		}
		return true
	}

	// Verify-Before-Cancel: capture verified local chain continuity anchors under
	// ss.mu without cancelling primary or hedge tracking, then validate block ID,
	// header, tx Merkle root, consensus witness signature, and verified parent-hash
	// continuity off-lock before settling ownership.
	expectedParent, hasExpectedParent, expectedChildParent, hasExpectedChildParent := ss.expectedContinuityForHedgedBlockLocked(id, hb)
	sessionGen := ss.sessionGen
	var reqSeq uint64
	if inPrimary {
		reqSeq = ps.pendingReqSeq[id.Hash]
	}
	ss.mu.Unlock()

	verifiedBlk, rawBytes, sigVerified, verifyErr := ss.verifyHedgedBlockOffLockWithSigStatus(
		id, block, raw,
		expectedParent, hasExpectedParent,
		expectedChildParent, hasExpectedChildParent,
	)

	ss.mu.Lock()
	if ss.stopping.Load() || !ss.syncing.Load() || ss.sessionGen != sessionGen || ss.pause.Paused() {
		ss.mu.Unlock()
		return true
	}
	if ss.peers[peer.ID()] != ps || ps == nil || ps.peer != peer ||
		(hb != nil && ss.findActiveHedgeForPeerBlockLocked(peer, id) != hb) ||
		(inPrimary && (ps.pending[id.Hash] != id.Num || ps.pendingReqSeq[id.Hash] != reqSeq)) {
		ss.mu.Unlock()
		return true
	}
	if verifyErr != nil {
		out := ss.penalizeInvalidHedgeSenderLocked(peer, id.Num, verifyErr)
		ss.mu.Unlock()
		ss.disconnectInvalidHedgePeer(peer, id.Num, verifyErr)
		if len(out) > 0 {
			ss.sendOutboundRequests(out)
		}
		return true
	}

	ps = ss.peers[peer.ID()]
	inPrimary = ps != nil && ps.peer == peer && ps.pending[id.Hash] == id.Num
	hb = ss.findActiveHedgeForPeerBlockLocked(peer, id)
	if !inPrimary && hb == nil {
		ss.mu.Unlock()
		return true
	}
	if !sigVerified && !inPrimary && ss.anyPrimaryHoldsLocked(id) {
		// Fallback when full witness-permission verification against committed
		// head state is temporarily ambiguous (e.g. ahead-of-head witness or
		// permission change, or unsolidified permission rotation) AND a live
		// primary still holds id.Hash: retire only this hedge copy without
		// penalizing the sender and without clearing requestedHashes or
		// connection-lifetime remoteSyncFetched (preserving java-tron #6966),
		// keeping the live primary request intact until sequential import.
		// Stash rawBytes in bounded retiredIndeterminateHedges so if the live
		// primary subsequently disconnects leaving this hedge peer as the sole
		// surviving peer, removePeerStateLocked promotes it directly without
		// stalling on RetryKeep.
		now := ss.nowTime()
		ss.stashRetiredIndeterminateHedgeLocked(id, rawBytes, peer)
		if hb != nil {
			delete(hb.pending, id.Hash)
			if len(hb.pending) == 0 {
				ss.completeHedgeBatchLocked(hb, now)
			}
		}
		out := ss.fillFetchSlotsLocked(now)
		ss.mirrorLegacyLocked()
		ss.mu.Unlock()
		if len(out) > 0 {
			ss.sendOutboundRequests(out)
		}
		return true
	}

	delete(ss.retiredIndeterminateHedges, id.Hash)
	ss.observeFetchedBlockBytes(len(rawBytes))
	var deliveryElapsed time.Duration
	if inPrimary {
		deliveryElapsed = deliveryInterval(ps, ss.nowTime())
	}
	loserPeers := ss.settleVerifiedHedgedBlockLocked(peer, ps, id, len(rawBytes), inPrimary, hb, sigVerified)
	if ss.handler != nil {
		now := ss.nowTime()
		if hps := ss.handler.lookupPeerState(peer); hps != nil {
			hps.recordBlockActivity(now)
		}
		ss.handler.resetSyncTimeout(peer)
	}

	bufPlan := syncdl.PlanFetchedBlockBufferFromReader(id, syncFetchedBlockBufferFactReader{service: ss})
	if bufPlan.Action != syncdl.FetchedBlockBufferStage {
		if bufPlan.Action == syncdl.FetchedBlockBufferConflict {
			syncFetchedBlockBufferApplier{service: ss, peer: peer, id: id, block: verifiedBlk, raw: rawBytes}.DropConflictingFetchedBlock(bufPlan)
		}
		if existing, ok := ss.blockBuffer[id.Num]; ok && existing.Hash == id.Hash && existing.Peer == nil && peer != nil {
			existing.Peer = peer
			ss.blockBuffer[id.Num] = existing
		}
		admitFork := bufPlan.Action == syncdl.FetchedBlockBufferIgnore && ss.chain != nil
		if admitFork {
			ss.forkAdmitInFlight.Add(1)
		}
		out := ss.fillFetchSlotsLocked(ss.nowTime())
		ss.mirrorLegacyLocked()
		ss.mu.Unlock()
		if ss.handler != nil {
			for _, lp := range loserPeers {
				ss.handler.recordRecentSyncBlocks(lp, []tcommon.Hash{id.Hash})
			}
		}
		if admitFork {
			ss.admitSyncForkBlockTracked(peer, id, verifiedBlk, rawBytes)
		}
		ss.triggerDrain()
		if len(out) > 0 {
			ss.sendOutboundRequests(out)
		}
		return true
	}

	ss.ensureSessionMapsLocked()
	ss.nextStageOp++
	opToken := ss.nextStageOp
	res := stagingReservation{hash: id.Hash, sessionGen: sessionGen, opToken: opToken}
	ss.stagingNum[id.Num] = res
	ss.stagingHash[id.Hash] = res
	ss.mu.Unlock()

	var stageResult syncdl.StagedBodyAcceptance
	stagedOnDisk := false
	ss.stageDiskMu.Lock()
	if !ss.stopping.Load() && ss.sessionGenAtomic.Load() == sessionGen {
		stageResult = ss.stageSyncBodyRawLocked(id, rawBytes)
		if !stageResult.Failed() {
			stagedOnDisk = true
			if ss.stagedDiskOwner == nil {
				ss.stagedDiskOwner = make(map[uint64]stagedDiskEntry)
			}
			ss.stagedDiskOwner[id.Num] = stagedDiskEntry{
				hash:       id.Hash,
				sessionGen: sessionGen,
				opToken:    opToken,
			}
		}
	}
	ss.stageDiskMu.Unlock()

	if hook := ss.testAfterStageBodyHook.Load(); hook != nil && *hook != nil {
		(*hook)(id.Num)
	}

	cleanupOwnedOrphan := func() {
		if !stagedOnDisk || ss.stopping.Load() || ss.chain == nil || ss.chain.DB() == nil {
			return
		}
		ss.stageDiskMu.Lock()
		defer ss.stageDiskMu.Unlock()
		if ss.stopping.Load() || ss.preserveStagedOnStop.Load() {
			return
		}
		owner, owned := ss.stagedDiskOwner[id.Num]
		if !owned || owner.sessionGen != sessionGen || owner.opToken != opToken || owner.hash != id.Hash || owner.preserved {
			return
		}
		if row, ok, err := rawdb.ReadSyncStagedBlockMetadata(ss.chain.DB(), id.Num); err == nil && ok && row.Hash == id.Hash {
			if delErr := rawdb.DeleteSyncStagedBlock(ss.chain.DB(), id.Num); delErr == nil {
				delete(ss.stagedDiskOwner, id.Num)
				ss.writeSyncBodiesReadyProgress()
			}
		}
	}

	ss.mu.Lock()
	if cur, ok := ss.stagingNum[id.Num]; ok && cur.sessionGen == sessionGen && cur.opToken == opToken {
		delete(ss.stagingNum, id.Num)
	}
	if cur, ok := ss.stagingHash[id.Hash]; ok && cur.sessionGen == sessionGen && cur.opToken == opToken {
		delete(ss.stagingHash, id.Hash)
	}
	stale := ss.stopping.Load() || !ss.syncing.Load() || ss.sessionGen != sessionGen || ss.pause.Paused()
	if stale {
		ss.mu.Unlock()
		cleanupOwnedOrphan()
		return true
	}
	if ss.settleStagedWriteLocked(ps, id, stageResult) {
		ss.mu.Unlock()
		return true
	}
	alreadyCommitted := false
	if ss.chain != nil {
		if curHead := ss.chain.CurrentBlock(); curHead != nil && id.Num <= curHead.Number() {
			alreadyCommitted = true
		} else if ss.chain.GetBlockByHash(id.Hash) != nil {
			alreadyCommitted = true
		}
	}
	if alreadyCommitted {
		if ss.blockPath[id.Num] == id.Hash {
			ss.blockPath.Release(id.Num)
		}
	} else if existing, exists := ss.blockBuffer[id.Num]; exists {
		if existing.Hash == id.Hash && existing.Peer == nil && peer != nil {
			existing.Peer = peer
			ss.blockBuffer[id.Num] = existing
		}
	} else if _, importing := ss.importingHash[id.Hash]; !importing {
		entry := syncdl.BufferedBlock{
			DeliveryElapsed: deliveryElapsed,
			Raw:             rawBytes,
			Hash:            id.Hash,
			Num:             id.Num,
			Peer:            peer,
		}
		ss.blockBuffer[id.Num] = entry
		ss.bufferedHash[id.Hash] = struct{}{}
		ss.blockPath[id.Num] = id.Hash
		ss.bufferedBytes += int64(len(entry.Raw))
	}
	admitFork := alreadyCommitted && ss.chain != nil
	if admitFork {
		ss.forkAdmitInFlight.Add(1)
	}
	out := ss.fillFetchSlotsLocked(ss.nowTime())
	ss.mirrorLegacyLocked()
	ss.mu.Unlock()

	if ss.handler != nil {
		for _, lp := range loserPeers {
			ss.handler.recordRecentSyncBlocks(lp, []tcommon.Hash{id.Hash})
		}
	}
	if alreadyCommitted {
		cleanupOwnedOrphan()
		if admitFork {
			ss.admitSyncForkBlockTracked(peer, id, verifiedBlk, rawBytes)
		}
	}
	ss.triggerDrain()
	if len(out) > 0 {
		ss.sendOutboundRequests(out)
	}
	return true
}
