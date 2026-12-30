package core

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime/debug"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/actuator"
	tcommon "github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/consensus"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/calltrace"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/core/zksnark"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

var (
	log      = gtronlog.NewModule("core/chain")
	dposLog  = gtronlog.NewModule("core/dpos")
	forksLog = gtronlog.NewModule("core/forks")
)

var (
	ErrKnownBlock          = errors.New("block already known")
	ErrInvalidParent       = errors.New("parent block not found")
	ErrInvalidNumber       = errors.New("invalid block number")
	ErrBlockChainClosed    = errors.New("blockchain closed")
	ErrForkBelowSolidified = errors.New("fork common ancestor is below solidified block")
)

// InsertBlocksError reports the first block that failed inside InsertBlocks.
// Blocks before Index were applied successfully; Index and later blocks were
// not applied.
type InsertBlocksError struct {
	Index       int
	BlockNumber uint64
	Err         error
}

func (e *InsertBlocksError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("insert block range index %d block %d: %v", e.Index, e.BlockNumber, e.Err)
}

func (e *InsertBlocksError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// ApplyStats reports execution telemetry collected inside applyBlock: phase
// wall-clock time plus non-duration work counters such as VM energy usage.
//
// Subscribers should treat ApplyStats as read-only. The fields are exported so
// callers (sync summary line, future metrics surface) can aggregate without
// reaching back into core internals.
//
//   - Validate: header verification (signature recovery, scheduled-witness
//     match, post-fork timestamp alignment) plus parent linkage.
//   - Execute: transaction execution + reward + BLOCK_FILLED_SLOTS update.
//     Includes the in-memory state mutations; does NOT include the flat
//     commitment update (that lives in StateCommit). TransactionExecute and
//     the other execution-detail fields below are nested telemetry slices of
//     Execute and therefore are not added again by Total.
//   - Maintenance: doMaintenance work on cycle boundaries (proposals, vote
//     tally, active-set rotation, reward VI). Zero on non-maintenance blocks.
//   - StateCommit: statedb.Commit — flat latest-domain writes plus
//     CommitmentDomain root update. StateCommitDetail splits this phase into
//     the latest-state and commitment subphases for sync diagnostics.
//   - DPUpdate: dynamic-properties writes (latest_block_header_*,
//     solidified, fork-vote tally) into the buffer.
//   - Persist: WriteBlock + WriteTaposRef + tx info persist + the final
//     buffer flushBufferUpToSolidified that lands committed layers on disk.
//   - Hooks: post-apply callback fan-out (PBFT, broadcaster, etc.).
type ApplyStats struct {
	Validate time.Duration
	Execute  time.Duration

	// TransactionExecute covers transaction-dependent preparation, the
	// canonical transaction loop, and its synchronous post-processing. The
	// remaining Execute time is the fixed/per-block execution tail.
	TransactionExecute time.Duration
	AccountStateRoot   time.Duration
	AdaptiveEnergy     time.Duration
	Rewards            time.Duration
	ShieldedFinalize   time.Duration
	WitnessFlush       time.Duration
	BlockStatistics    time.Duration

	// EnergyUsageTotal is the sum of receipt.energy_usage_total for every
	// successfully executed transaction in the applied block. It is telemetry
	// only; unlike the duration fields it is a work counter, not part of Total.
	EnergyUsageTotal int64
	// VMTransactions and NativeTransactions classify canonical block
	// transactions by whether they entered TVM. VMExecution is the sum of the
	// adopted top-level TVM call durations, and VMRawEnergyUsage is their
	// pre-dynamic-factor execution energy. These fields are process-local
	// telemetry and never affect receipts or consensus state.
	VMTransactions     int
	NativeTransactions int
	VMExecution        time.Duration
	VMRawEnergyUsage   int64

	Maintenance       time.Duration
	StateCommit       time.Duration
	StateCommitDetail state.CommitStats
	DPUpdate          time.Duration
	Persist           time.Duration
	PersistDetail     PersistStats
	Hooks             time.Duration
}

func transactionInfosEnergyUsageTotal(infos []*corepb.TransactionInfo) int64 {
	var total int64
	for _, info := range infos {
		if info != nil && info.GetReceipt() != nil {
			total += info.GetReceipt().GetEnergyUsageTotal()
		}
	}
	return total
}

// Total returns the sum of every phase.
func (s ApplyStats) Total() time.Duration {
	return s.Validate + s.Execute + s.Maintenance + s.StateCommit + s.DPUpdate + s.Persist + s.Hooks
}

// applyStats is the in-flight accumulator used by applyBlock. The mark cursor
// is advanced at phase boundaries; the snapshot is published to subscribers
// only on the success path.
type applyStats struct {
	last time.Time
	ApplyStats
}

// mark accumulates the elapsed time since the previous mark into *phase and
// advances the cursor. Accumulation (rather than assignment) lets a phase be
// split across non-contiguous code blocks — e.g. persist runs both before
// and after the hook callbacks.
func (s *applyStats) mark(phase *time.Duration) {
	now := time.Now()
	*phase += now.Sub(s.last)
	s.last = now
}

func traceBlockApplied(block *types.Block, stats *applyStats, total time.Duration) {
	if !log.TraceEnabled() {
		return
	}
	log.Trace("Block applied",
		"number", block.Number(),
		"hash", block.Hash(),
		"txs", len(block.Transactions()),
		"validate", gtronlog.Duration(stats.Validate),
		"execute", gtronlog.Duration(stats.Execute),
		"maintenance", gtronlog.Duration(stats.Maintenance),
		"stateCommit", gtronlog.Duration(stats.StateCommit),
		"stateCommitKVCompute", gtronlog.Duration(stats.StateCommitDetail.KVCompute),
		"stateCommitKVNodes", gtronlog.Duration(stats.StateCommitDetail.KVNodeWrite),
		"stateCommitDeferredKVItems", stats.StateCommitDetail.DeferredKVItems,
		"stateCommitRebuiltKVItems", stats.StateCommitDetail.RebuiltKVItems,
		"stateCommitAccountMarshal", gtronlog.Duration(stats.StateCommitDetail.AccountTrieMarshal),
		"stateCommitAccountTrieWrite", gtronlog.Duration(stats.StateCommitDetail.AccountTrieWrite),
		"stateCommitTrieCommit", gtronlog.Duration(stats.StateCommitDetail.AccountTrieCommit),
		"stateCommitTrieNodes", gtronlog.Duration(stats.StateCommitDetail.TrieNodeWrite+stats.StateCommitDetail.TrieNodeFlush),
		"vmTransactions", stats.VMTransactions,
		"nativeTransactions", stats.NativeTransactions,
		"vmExecution", gtronlog.Duration(stats.VMExecution),
		"vmRawEnergy", stats.VMRawEnergyUsage,
		"dpUpdate", gtronlog.Duration(stats.DPUpdate),
		"persist", gtronlog.Duration(stats.Persist),
		"hooks", gtronlog.Duration(stats.Hooks),
		"total", gtronlog.Duration(total),
	)
}

// Compile-time guarantee that blockbuffer.HotHistoryView implements
// state.HotStateHistoryReader for zero-gap [blockbuffer -> ArchiveJournal] reads.
var _ state.HotStateHistoryReader = (*blockbuffer.HotHistoryView)(nil)

// BlockChainConfig configures optional Phase 2 direct-to-cold storage and
// maintenance hooks attached to BlockChain at construction time.
type BlockChainConfig struct {
	SnapshotManager        *snapshots.Manager
	Ancient                rawdb.AncientReader
	DisableUnfrozenTxIndex bool
	ArchiveJournal         *archivejournal.Journal
	ColdStateCovered       uint64
	ColdCallTraceCovered   uint64
	OnSolidifiedFlushed    func(flushedUpTo uint64)
	allowRestoreInProgress bool
}

func hasAttachedAncient(ancient rawdb.AncientReader) bool {
	if ancient == nil {
		return false
	}
	if _, isNoop := ancient.(rawdb.NoopAncient); isNoop {
		return false
	}
	return true
}

// BlockChain manages the canonical chain and provides block insertion.
//
// db vs chaindb split (freezer slice-2): every WRITE goes through bc.db
// directly — writes never touch ancient. READS of chain data that has
// ancient fall-through (ReadBlock, ReadBlockStateRoot, tx-info accessors)
// go through bc.chaindb so frozen blocks resolve transparently. Reads of
// non-frozen state (DP, genesis state root, witness store, etc.) stay on
// bc.db because their accessors take ethdb.KeyValueReader, not *ChainDB.
// New code adding a rawdb.Read* call must pick bc.chaindb iff the
// accessor's signature is *ChainDB-typed (i.e. has ancient fall-through).
type BlockChain struct {
	blackholeAddr          tcommon.Address
	durableSolidifiedFloor atomic.Uint64
	forkSwitching          atomic.Bool
	resetArchive           func()
	pbftFence              func() func()
	pbftRewind             func(uint64, []int64)
	seedOnly               bool
	db                     ethdb.KeyValueStore
	chaindb                *rawdb.ChainDB // composite (db + freezer reader); slice-2 freezer plumbing
	stateDB                *state.Database
	config                 *params.ChainConfig

	stateCodeColdHistory        state.StateCodeColdHistoryAtOrBefore
	stateOpenHook               func(tcommon.Hash)
	stateCommitScopeHook        func()
	stateTxRangeSeedHook        func(uint64)
	transactionLookupETLOptions etl.Options
	stateHistoryIndexETLOptions etl.Options
	// transactionLookupStageMu serializes snapshot-based tx-lookup passes while
	currentBlock atomic.Pointer[types.Block]
	// headStateSeq is a seqlock incremented to odd before mutating bc.buffer or
	// bc.currentBlock (CommitBlock, CommitInflight, switchFork, RestartSync) and
	// incremented to even once currentBlock + dynPropsCache settle. Lock-free
	// head-state caches (e.g. TronBackend.headDPCache) verify even, unchanged
	// headStateSeq across reads so concurrent transitions can never poison them.
	// Nested transitions (e.g. switchFork -> replayForkLCALocked -> applyBlockWithPlan,
	// or RestartSyncFromHeight -> replayBlocks) are reference-counted so inner
	// calls never flip headStateSeq back to even mid-transition.
	headStateSeq             atomic.Uint64
	headStateTransitionMu    sync.Mutex
	headStateTransitionDepth int
	// archiveHead is the newest block whose async state layer has been fully
	// promoted. Historical readers may lag CurrentBlock briefly, but can capture
	// this boundary without draining the commit pipeline.
	archiveHead atomic.Pointer[types.Block]
	// insertSessionGate serializes mutable sessions, standalone insertion
	// and branch rotation. A session holds it until Finish closes its scope,
	// while chainmu can still be yielded between blocks for readers.
	//
	// Lock order is always insertSessionGate -> chainmu. In particular, a
	// rotation must never hold chainmu while waiting for a session to Finish:
	// Finish itself needs chainmu in order to drain and close the executor.
	insertSessionGate sync.RWMutex
	chainmu           sync.Mutex // serializes block insertion
	// archiveSnapshotMu decouples read-only MVCC archive snapshot capture from
	// chainmu (which is held across PostingPruneWorker chunks and block VM
	// execution). Only destructive/non-monotonic mutations (Close, switchFork,
	// RestartSyncFromHeight) take the write side after chainmu.
	// Lock order is strictly chainmu -> archiveSnapshotMu; readers holding
	// archiveSnapshotMu.RLock() must never acquire chainmu.
	archiveSnapshotMu sync.RWMutex
	// reorgEpoch increments under archiveSnapshotMu.Lock() on every canonical
	// fork switch or offline rewind. solidifiedReorgEpoch additionally
	// increments when the reorg/rewind can affect heights <= solidified
	// (offline RestartSyncFromHeight or finality-fence-disabled tests).
	reorgEpoch           atomic.Uint64
	solidifiedReorgEpoch atomic.Uint64
	lastInsertNano       atomic.Int64
	closed               atomic.Bool
	closeErr             error
	sidecars             *rawdb.PersistentSidecars

	// Fast-path cache for StageChainBlockExpiry so LowestBlockNum() avoids
	// repeated uncached negative Pebble lookups on snap/archive/blocks nodes.
	lowestBlockMu        sync.Mutex
	lowestBlockStageInit atomic.Bool
	lowestBlockStageGen  atomic.Uint64
	lowestBlockStageTail atomic.Uint64

	genesisBlock            *types.Block
	genesisWitnesses        []consensus.GenesisWitnessInfo
	activeWitnesses         atomic.Value // []tcommon.Address
	previousActiveWitnesses atomic.Value // []tcommon.Address
	// dynPropsCacheMu keeps readers on the published immutable snapshot until
	// they finish copying/reading it. Async snapshots can then be recycled only
	// after replacement, eliminating their per-block map allocations without
	// racing PBFT hooks or range-boundary readers. Snapshots installed by other
	// paths are never recycled because their ownership may remain external.
	dynPropsCacheMu                       sync.RWMutex
	pendingTxIndex                        pendingTxIndex
	unfrozenTxIndex                       atomic.Pointer[UnfrozenTxIndex]
	unfrozenTxIndexEpoch                  atomic.Uint64
	unfrozenChainBytes                    atomic.Uint64
	archiveJournal                        *archivejournal.Journal
	replaySuppressJournalStateThrough     uint64
	replaySuppressJournalCallTraceThrough uint64
	resetReplayTestHook                   func(stage string) error
	onSolidifiedFlushedMu                 sync.RWMutex
	onSolidifiedFlushedHooks              []func(uint64)
	recentTxBloom                         recentTxBloom
	nonDeferredTxLookupMaxBlock           atomic.Uint64
	permUpdatedOwners                     permUpdatedOwnerSet
	dynPropsCache                         *state.DynamicProperties
	dynPropsCacheReusable                 bool
	dynPropsCopyPool                      []*state.DynamicProperties
	standbyPayCache                       *standbyWitnessPaySet
	rewardAcctCache                       map[tcommon.Address]*state.AccountSnapshot
	systemAcctCache                       *state.AccountSnapshot
	rewardAcctSeen                        map[tcommon.Address]struct{}
	rewardAcctAddrs                       []tcommon.Address
	witnessBlockCache                     map[tcommon.Address]int64
	forkStatsCache                        map[int32][]byte
	// stateForkController is the rooted-state controller used by canonical
	// block execution. The pipeline is serialized by chainmu, so its typed
	// store can be rebound to each range's current StateDB instead of allocating
	// a controller/store pair for every block.
	stateForkStatsStore cachedForkStatsStore
	stateForkController *forks.ForkController
	cycleRewards        *cycleRewardAccumulator
	// proposalCache skips re-reading already-resolved proposals during the
	// per-maintenance ProcessProposals scan. Node-local; reset on reorg /
	// failed apply. See proposalScanCache.
	proposalCache *proposalScanCache
	// versionPassCache skips the per-tx fork-stats read + vote tally for SR fork
	// versions: passed results persist across blocks, while processBlock derives
	// a disposable scope for pending results. Node-local; reset on reorg / failed
	// apply (same discipline as proposalCache). See forks.VersionPassCache.
	versionPassCache *forks.VersionPassCache
	fc               *forks.ForkController
	oldRewardVICache *state.OldRewardVICache
	readAheadCaches  *state.ReadAheadSharedCaches
	readAheadDPFlags atomic.Uint32

	// engine validates block headers (signature, witness scheduling, timestamp
	// alignment) when applyBlock runs. Wired post-construction via SetEngine
	// because dpos.New(bc) requires bc to exist first. nil ⇒ header
	// verification is skipped — used only by tests that build unsigned blocks
	// to exercise the state-machine path in isolation. Every production
	// callsite must call SetEngine before the first InsertBlock.
	engine consensus.Engine

	khaosDB *KhaosDB

	// buffer holds legacy rawdb-shaped mirror writes from applyBlock that must
	// be rewindable on switchFork. Layered per applyBlock; switchFork drops
	// orphan-branch layers. Rooted state is authoritative for consensus state,
	// while BufferedDB keeps legacy readers aligned with unflushed mirrors.
	buffer *blockbuffer.Buffer

	// Async-flush plumbing. applyBlock posts the new solidified cutoff to
	// flushQueue via a non-blocking send; a worker goroutine drains the
	// channel and runs the disk flush off the chainmu critical path. The
	// buffer's internal RWMutex keeps PendingBlocks/Get/Has safe to call
	// concurrently with the worker (single-writer contract still holds:
	// only the worker and an inline fallback ever call FlushUpTo, and
	// Close serialises against both).
	//
	// flushPending counts in-flight cutoffs so callers (Close, tests,
	// switchFork, external observers via WaitForFlushSettled) can wait for
	// the queue to drain. The cond-var design tolerates concurrent post
	// (from applyBlock) and wait (from anywhere), which sync.WaitGroup
	// forbids. flushWorkerWg tracks the worker goroutine's lifetime so
	// Close can join it after closing the channel.
	//
	// flushErr is set fail-fast when an async flush returns an error; the
	// next applyBlock surfaces it before doing any work. Mirrors today's
	// sync error severity — a write failure at this layer corrupts the
	// chain regardless of timing.
	flushQueue             chan uint64
	flushExpedite          chan struct{}
	flushPending           *flushBarrier
	flushWorkerWg          sync.WaitGroup
	flushClosed            bool
	flushErr               atomic.Pointer[error]
	flushSolidifiedOnClose atomic.Bool
	disableUnfrozenTxIndex bool
	pauseColdWorkers       atomic.Pointer[func() func()]
	bufferSoftBytes        atomic.Int64
	bufferHardBytes        atomic.Int64

	// Async-commit plumbing (default OFF — see SetAsyncCommit). When enabled,
	// applyBlockWithPlan runs only the foreground half (exec + maintenance +
	// latest-domain capture into the in-memory scope) and hands the commitment
	// fold + ordered publish tail (root write, head advance, hooks, CommitBlock,
	// solidified flush) to one scheduler. Its persistent first-nibble owners keep
	// same-lane block order while allowing different lanes to advance into later
	// blocks, and publication remains FIFO. The buffer's multi-active-layer
	// support lets commitment workers write older layers while the foreground
	// writes the newest. Lifecycle control remains a rendezvous handoff, a
	// cond-var barrier (post/wait), a fail-fast error pointer, and a WaitGroup.
	//
	// With asyncCommit false (the default) the guard in applyBlockWithPlan is not
	// taken and the synchronous commit path runs unchanged — byte-identical.
	asyncCommit bool
	// Node-local TransactionInfo persistence flags. All default to false,
	// preserving gtron's historical receipt shape and matching java-tron's
	// vm.save* defaults; operators may opt in to richer internal records.
	saveInternalTx                 bool
	saveFeaturedInternalTx         bool
	saveCancelAllUnfreezeV2Details bool
	// rangeExecutorAbortTestHook injects a cleanup failure after Abort performs
	// its real cleanup. Production leaves it nil.
	rangeExecutorAbortTestHook func() error
	commitDepth                int // resolved at NewBlockChain (GTRON_ASYNC_COMMIT_DEPTH), ≥2
	commitQueue                chan *commitJob
	commitSlots                chan struct{}
	commitPending              *flushBarrier
	commitWorkerWg             sync.WaitGroup
	commitClosed               bool
	commitErr                  atomic.Pointer[error]
	commitTailTestHook         func(string, *commitJob) error
	suppressReplayHooks        bool
	unwindCleanupTestHook      func() error
	// txInfoBatches survives individual InsertBlocks/range executors. Receipt
	// slots own reusable VM result arenas and log shells, so scoping this pool
	// to a short sync batch would discard their warmed high-water storage at
	// every batch boundary. Its channel remains bounded by commitDepth.
	txInfoBatches *transactionInfoBatchPool

	blockHookMu         sync.Mutex
	blockHooks          []func(*types.Block) // called after each successful InsertBlock
	tipBlockHookMu      sync.Mutex
	tipBlockHooks       []func(*types.Block) // called once per pushBlock tip advancement (including switchFork newHead)
	blockReceivedHookMu sync.Mutex
	blockReceivedHooks  []func(*types.Block) // called after pre-admission, before KhaosDB.Push (mirrors Manager.pushBlock -> consensus.receiveBlock)
	reorgHookMu         sync.Mutex
	reorgHooks          []func(dropped, applied []*types.Block) // called after switchFork commits cleanly
	prepareFilterReorg  func([]*types.Block) func([]*types.Block)

	pbftBlockHookMu sync.Mutex
	pbftBlockHooks  []func(*types.Block, int64, bool) // fired with exact java-tron PBFT epoch and isSwitch flag

	maintHookMu sync.Mutex
	maintHooks  []func(*types.Block, []tcommon.Address) // fired after a maintenance block

	pbftMaintHookMu sync.Mutex
	pbftMaintHooks  []func(*types.Block, []tcommon.Address, int64, bool) // fired with post-maint epoch and isSwitch flag

	deferredForkHookMu sync.Mutex
	deferredForkHooks  []deferredBlockHookEvent

	witnessSetObserver func(previous, current []tcommon.Address)

	applyStatsHookMu     sync.Mutex
	nextApplyStatsHookID uint64
	applyStatsHooks      []applyStatsHookEntry // fired after each successful applyBlock with per-block execution telemetry
}

type applyStatsHookEntry struct {
	id uint64
	fn func(*types.Block, ApplyStats)
}

// SetEngine wires the consensus engine used for header verification in
// applyBlock. Must be called once, after NewBlockChain and before any
// InsertBlock — typically `bc.SetEngine(dpos.New(bc))` in cmd/gtron. Tests
// that bypass header verification (unsigned block builders, fork-rewind
// state-machine fixtures) simply omit the call.
func (bc *BlockChain) SetEngine(eng consensus.Engine) {
	bc.engine = eng
}

// SetInternalTransactionPersistence configures the node-local TransactionInfo
// view. Filtering happens before metadata persistence.
func (bc *BlockChain) SetInternalTransactionPersistence(saveInternal, saveFeatured, saveCancelDetails bool) {
	bc.saveInternalTx = saveInternal
	bc.saveFeaturedInternalTx = saveFeatured
	bc.saveCancelAllUnfreezeV2Details = saveCancelDetails
}

// headerSigPrewarmer returns the consensus engine as a headerSignaturePrewarmer
// for the parallel signature pre-pass, or nil when no engine is wired (test
// path) or the engine doesn't implement header-signature prewarming. When nil,
// the shared pre-pass can still warm transaction and body facts; header recovery
// happens inline. Mirrors the bc.engine != nil guard that gates
// VerifyHeaderWithDynProps.
func (bc *BlockChain) headerSigPrewarmer() headerSignaturePrewarmer {
	if bc.engine == nil {
		return nil
	}
	pw, _ := bc.engine.(headerSignaturePrewarmer)
	return pw
}

// AddBlockHook registers a callback called after each successfully inserted block.
func (bc *BlockChain) AddBlockHook(fn func(*types.Block)) {
	bc.blockHookMu.Lock()
	bc.blockHooks = append(bc.blockHooks, fn)
	bc.blockHookMu.Unlock()
}

// AddTipBlockHook registers a callback invoked once per newly advanced tip block
// (matching java-tron Manager.pushBlock -> onBlockApplied(newBlock), which fires
// once for newHead after switchFork rather than k times across re-applied blocks).
func (bc *BlockChain) AddTipBlockHook(fn func(*types.Block)) {
	bc.tipBlockHookMu.Lock()
	bc.tipBlockHooks = append(bc.tipBlockHooks, fn)
	bc.tipBlockHookMu.Unlock()
}

// AddBlockReceivedHook registers a callback invoked for every authenticated
// block admitted into InsertBlock (including equal-height side-chain blocks),
// mirroring java-tron Manager.pushBlock -> consensus.receiveBlock.
func (bc *BlockChain) AddBlockReceivedHook(fn func(*types.Block)) {
	bc.blockReceivedHookMu.Lock()
	bc.blockReceivedHooks = append(bc.blockReceivedHooks, fn)
	bc.blockReceivedHookMu.Unlock()
}

// AddReorgHook registers a callback invoked after switchFork successfully
// commits a new canonical branch, receiving the dropped old-branch blocks
// (tip-down) and newly applied canonical blocks (oldest-first).
func (bc *BlockChain) AddReorgHook(fn func(dropped, applied []*types.Block)) {
	bc.reorgHookMu.Lock()
	bc.reorgHooks = append(bc.reorgHooks, fn)
	bc.reorgHookMu.Unlock()
}

// AddPBFTBlockHook registers a PBFT callback invoked with the exact java-tron
// MaintenanceManager.applyBlock PBFT epoch (pre-maintenance nextMaintenanceTime
// on maintenance blocks != #1, post-update nextMaintenanceTime on block #1) and
// whether the block was applied during switchFork.
func (bc *BlockChain) AddPBFTBlockHook(fn func(block *types.Block, epoch int64, isSwitch bool)) {
	bc.pbftBlockHookMu.Lock()
	bc.pbftBlockHooks = append(bc.pbftBlockHooks, fn)
	bc.pbftBlockHookMu.Unlock()
}

// SetStateCodeColdHistory wires content-addressed CodeDomain snapshots into
// live StateDB code reads after hot state-code rows have been pruned.
func (bc *BlockChain) SetStateCodeColdHistory(source state.StateCodeColdHistoryAtOrBefore) {
	bc.stateCodeColdHistory = source
}

// AddApplyStatsHook registers a callback invoked after each successful
// applyBlock with the per-phase wall-clock breakdown. Subscribers must treat
// the ApplyStats value as read-only and return quickly. Synchronous blocks call
// back on the apply goroutine; async-commit blocks call back on whichever of
// the foreground or commit worker completes second, after both timing halves
// have been joined. Used by the sync summary line and metrics surface.
func (bc *BlockChain) AddApplyStatsHook(fn func(*types.Block, ApplyStats)) {
	_ = bc.AddApplyStatsHookWithCancel(fn)
}

// AddApplyStatsHookWithCancel registers a per-block execution telemetry hook
// and returns an idempotent unsubscribe closure so stopped services (e.g.
// SyncService) remove their entry instead of growing applyStatsHooks unboundedly.
func (bc *BlockChain) AddApplyStatsHookWithCancel(fn func(*types.Block, ApplyStats)) func() {
	if bc == nil || fn == nil {
		return func() {}
	}
	bc.applyStatsHookMu.Lock()
	bc.nextApplyStatsHookID++
	id := bc.nextApplyStatsHookID
	bc.applyStatsHooks = append(bc.applyStatsHooks, applyStatsHookEntry{id: id, fn: fn})
	bc.applyStatsHookMu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			bc.applyStatsHookMu.Lock()
			for i, entry := range bc.applyStatsHooks {
				if entry.id == id {
					next := make([]applyStatsHookEntry, 0, len(bc.applyStatsHooks)-1)
					next = append(next, bc.applyStatsHooks[:i]...)
					next = append(next, bc.applyStatsHooks[i+1:]...)
					bc.applyStatsHooks = next
					break
				}
			}
			bc.applyStatsHookMu.Unlock()
		})
	}
}

func (bc *BlockChain) publishApplyStats(block *types.Block, stats ApplyStats) {
	bc.applyStatsHookMu.Lock()
	hooks := bc.applyStatsHooks
	bc.applyStatsHookMu.Unlock()
	for _, h := range hooks {
		h.fn(block, stats)
	}
}

// AddMaintenanceHook registers a callback fired after each successfully
// inserted block whose timestamp crossed the maintenance boundary. The new
// active-witness set (post-rotation) is passed alongside the block. Mirrors
// java-tron MaintenanceManager.applyBlock's `pbftManager.srPrePrepare` trigger
// (consensus/src/main/java/org/tron/consensus/dpos/MaintenanceManager.java:72).
func (bc *BlockChain) AddMaintenanceHook(fn func(*types.Block, []tcommon.Address)) {
	bc.maintHookMu.Lock()
	bc.maintHooks = append(bc.maintHooks, fn)
	bc.maintHookMu.Unlock()
}

// AddPBFTMaintenanceHook registers a PBFT SRL callback invoked after a
// maintenance block (!= #1) with the post-rotation active witnesses, the new
// nextMaintenanceTime epoch, and whether the block was applied during switchFork.
func (bc *BlockChain) AddPBFTMaintenanceHook(fn func(block *types.Block, newWitnesses []tcommon.Address, epoch int64, isSwitch bool)) {
	bc.pbftMaintHookMu.Lock()
	bc.pbftMaintHooks = append(bc.pbftMaintHooks, fn)
	bc.pbftMaintHookMu.Unlock()
}

// SetColdWorkersPauser wires an optional barrier that pauses background
// HistoryColdWorker / CallTraceColdWorker / ColdMaintenanceWorker steps across
// live fork-LCA replay and offline restart-sync rewinds so cold publication or
// journal reclamation cannot race full-chain state reconstruction.
func (bc *BlockChain) SetColdWorkersPauser(fn func() func()) {
	if bc == nil {
		return
	}
	if fn == nil {
		bc.pauseColdWorkers.Store(nil)
		return
	}
	bc.pauseColdWorkers.Store(&fn)
}

func (bc *BlockChain) acquireColdWorkersPause() func() {
	if bc == nil {
		return func() {}
	}
	if fnPtr := bc.pauseColdWorkers.Load(); fnPtr != nil && *fnPtr != nil {
		if resume := (*fnPtr)(); resume != nil {
			return resume
		}
	}
	return func() {}
}

type cacheInvalidatingBatch struct {
	ethdb.Batch
	buf      *blockbuffer.Buffer
	keys     [][]byte
	clearAll bool
}

func newCacheInvalidatingBatch(inner ethdb.Batch, buf *blockbuffer.Buffer) *cacheInvalidatingBatch {
	return &cacheInvalidatingBatch{Batch: inner, buf: buf}
}

func (b *cacheInvalidatingBatch) Put(key, value []byte) error {
	if b.buf != nil && len(key) > 0 {
		b.keys = append(b.keys, append([]byte(nil), key...))
	}
	return b.Batch.Put(key, value)
}

func (b *cacheInvalidatingBatch) Delete(key []byte) error {
	if b.buf != nil && len(key) > 0 {
		b.keys = append(b.keys, append([]byte(nil), key...))
	}
	return b.Batch.Delete(key)
}

func (b *cacheInvalidatingBatch) DeleteRange(start, end []byte) error {
	if err := b.Batch.DeleteRange(start, end); err != nil {
		return err
	}
	b.clearAll = true
	return nil
}

func (b *cacheInvalidatingBatch) Write() error {
	if err := b.Batch.Write(); err != nil {
		return err
	}
	if b.buf != nil && b.clearAll {
		b.buf.InvalidateBaseReadCache()
	} else if b.buf != nil {
		for _, k := range b.keys {
			b.buf.InvalidateBaseReadCacheKey(k)
		}
	}
	return nil
}

func (b *cacheInvalidatingBatch) Reset() {
	b.keys = b.keys[:0]
	b.clearAll = false
	b.Batch.Reset()
}

// SetWitnessSetObserver wires a node-local observer for committed witness
// membership changes. Configure it before the chain starts accepting blocks.
func (bc *BlockChain) SetWitnessSetObserver(observe func(previous, current []tcommon.Address)) {
	bc.witnessSetObserver = observe
}

// flushBarrier counts in-flight async flushes and supports concurrent
// post (Add) + wait (Wait), which sync.WaitGroup explicitly forbids
// ("Add called concurrently with Wait" panics). postFlush runs on the
// chainmu-holding applyBlock path; WaitForFlushSettled is exported for
// external observers who must not need to coordinate against the writer.
// The cond-var design lets both proceed independently without races.
type flushBarrier struct {
	mu      sync.Mutex
	cond    *sync.Cond
	pending int
}

func newFlushBarrier() *flushBarrier {
	b := &flushBarrier{}
	b.cond = sync.NewCond(&b.mu)
	return b
}

func (b *flushBarrier) post() {
	b.mu.Lock()
	b.pending++
	b.mu.Unlock()
}

func (b *flushBarrier) done() {
	b.mu.Lock()
	b.pending--
	if b.pending == 0 {
		b.cond.Broadcast()
	}
	b.mu.Unlock()
}

func (b *flushBarrier) wait() {
	b.mu.Lock()
	for b.pending > 0 {
		b.cond.Wait()
	}
	b.mu.Unlock()
}

// flushQueueCap caps the in-flight async-flush cutoffs the worker will
// buffer ahead of itself. Reverses the earlier 2026-10-17 cap=8 setting
// (docs/archive/specs/2026-10-17-flush-queue-pressure.md): byte-level
// backpressure (bufferSoftBytes/bufferHardBytes = 256/512 MiB) and
// flushPending/WaitForFlushSettled now bound buffered memory and durability,
// whereas cap=8 overflowed in 23–32 ms at 250–340 blk/s whenever the ~1.92s
// coalesced background FlushUpTo (including ArchiveJournal.Sync() + Pebble
// Batch.Commit) ran >32 ms, forcing foreground flushInlineFull stalls.
// 1024 uint64 slots (8 KiB) gives ~3–4s of burst absorption while preserving
// inline fallback when the queue is actually saturated.
const flushQueueCap = 1024

// flushCoalesceWait gives a caught-up worker one bounded window to collect
// newly solidified cutoffs. Production attribution showed that the old 120 ms
// cadence produced exactly one Pebble group per flush call and only about six
// layers per group: the 32 MiB blockbuffer merge bound was never reached. The
// first 480 ms canary raised this to 18-19 layers but still averaged only about
// 19 MiB of source data, leaving the output-bounded extension unused. The
// 960 ms canary reached 40 layers and exercised that path in 46/49 groups, yet
// its final batch still averaged only about 12 MiB. A sixteen-times larger
// window uses more of both bounds while projecting comfortably below 32 MiB
// final / 128 MiB source at the measured import rate. Reads resolve retained
// layers through the buffer, shutdown interrupts the wait immediately, and
// crash recovery has only this bounded sub-two-second extra tail.
const flushCoalesceWait = 1920 * time.Millisecond

// NewBlockChain creates a new BlockChain, loading head from DB.
func NewBlockChain(db ethdb.KeyValueStore, stateDB *state.Database, config *params.ChainConfig) (*BlockChain, error) {
	return NewBlockChainWithAncient(db, stateDB, config, rawdb.NoopAncient{})
}

// NewBlockChainWithAncient creates a BlockChain with an explicit ancient
// reader. Production startup passes the freezer reader here so block and
// transaction-info accessors can transparently fall through to frozen data.
func NewBlockChainWithAncient(db ethdb.KeyValueStore, stateDB *state.Database, config *params.ChainConfig, ancient rawdb.AncientReader) (*BlockChain, error) {
	return NewBlockChainWithConfig(db, stateDB, config, BlockChainConfig{Ancient: ancient})
}

// NewBlockChainWithConfig creates a BlockChain with optional direct-to-cold
// ArchiveJournal, ancient freezer reader, and solidified-flush callbacks.
func NewBlockChainWithConfig(db ethdb.KeyValueStore, stateDB *state.Database, config *params.ChainConfig, cfg BlockChainConfig) (*BlockChain, error) {
	ancient := cfg.Ancient
	if ancient == nil {
		ancient = rawdb.NoopAncient{}
	}
	db, sidecars := rawdb.EnablePersistentSidecars(db, rawdb.DefaultPersistentSidecarOptions())
	chaindb := rawdb.NewChainDB(db, ancient)
	buffer := blockbuffer.New(db)
	buffer.SetBlockHashReader(chainDBBlockHashReader{db: chaindb})
	if cfg.ArchiveJournal != nil {
		buffer.SetArchiveJournal(cfg.ArchiveJournal)
	}
	// Resolve the async-commit pipeline depth ONCE here. The handoff remains
	// unbuffered because the ordered scheduler owns the D-1 pending slots itself;
	// a second buffered queue would exceed the blockbuffer's D in-flight bound.
	commitDepth := resolveCommitPipelineDepth()
	bc := &BlockChain{
		db:                     db,
		chaindb:                chaindb,
		stateDB:                stateDB,
		config:                 config,
		buffer:                 buffer,
		sidecars:               sidecars,
		archiveJournal:         cfg.ArchiveJournal,
		flushQueue:             make(chan uint64, flushQueueCap),
		flushExpedite:          make(chan struct{}, 1),
		flushPending:           newFlushBarrier(),
		commitDepth:            commitDepth,
		commitQueue:            make(chan *commitJob, max(0, commitDepth-2)),
		commitSlots:            make(chan struct{}, max(1, commitDepth-1)),
		commitPending:          newFlushBarrier(),
		txInfoBatches:          newTransactionInfoBatchPool(commitDepth),
		rewardAcctCache:        make(map[tcommon.Address]*state.AccountSnapshot),
		rewardAcctSeen:         make(map[tcommon.Address]struct{}),
		rewardAcctAddrs:        make([]tcommon.Address, 0, 128),
		witnessBlockCache:      make(map[tcommon.Address]int64),
		forkStatsCache:         make(map[int32][]byte, len(forks.KnownVersions)),
		proposalCache:          newProposalScanCache(),
		versionPassCache:       forks.NewVersionPassCache(),
		oldRewardVICache:       state.NewOldRewardVICache(),
		readAheadCaches:        state.NewReadAheadSharedCaches(),
		disableUnfrozenTxIndex: cfg.DisableUnfrozenTxIndex,
	}
	if cfg.SnapshotManager != nil {
		bc.stateCodeColdHistory = cfg.SnapshotManager
		chaindb.SetCallTraceColdReader(cfg.SnapshotManager)
	}
	if cfg.OnSolidifiedFlushed != nil {
		bc.onSolidifiedFlushedHooks = append(bc.onSolidifiedFlushedHooks, cfg.OnSolidifiedFlushed)
	}
	buffer.SetOnSolidifiedFlushed(bc.handleSolidifiedFlushed)
	if hasAttachedAncient(ancient) && !cfg.DisableUnfrozenTxIndex {
		bc.unfrozenTxIndex.Store(NewUnfrozenTxIndex(bc.ancientTxIndexCoverage()))
	}
	bc.stateForkStatsStore.cache = bc.forkStatsCache
	var err error
	bc.cycleRewards, err = newCycleRewardAccumulator(buffer)
	if err != nil {
		return nil, fmt.Errorf("load cycle reward pending accumulator: %w", err)
	}
	bc.lastInsertNano.Store(time.Now().UnixNano())
	softLimit, hardLimit := BlockBufferBackpressureLimitsForHeapLimit(debug.SetMemoryLimit(-1))
	bc.SetBufferBackpressureLimits(softLimit, hardLimit)

	// Load genesis
	genesisBlock, ok, err := rawdb.ReadBlockStrict(chaindb, 0)
	if err != nil {
		return nil, fmt.Errorf("read genesis block: %w", err)
	}
	if !ok {
		return nil, errors.New("genesis block not found in database")
	}
	bc.genesisBlock = genesisBlock
	bc.blackholeAddr, err = genesisBlackhole(db, genesisBlock)
	if err != nil {
		return nil, err
	}
	nile := bc.effectiveGenesisHash() == params.NileGenesisHash
	bc.fc = forks.NewForkController(buffer, nile)
	bc.fc.SetEnergyLimitForkBlockNum(config.EnergyLimitForkBlockNum())
	bc.stateForkController = forks.NewForkControllerFromStore(&bc.stateForkStatsStore, nile)
	bc.stateForkController.SetEnergyLimitForkBlockNum(config.EnergyLimitForkBlockNum())

	genesisWitnesses, _, err := rawdb.ReadGenesisWitnessesStrict(db)
	if err != nil {
		return nil, fmt.Errorf("read genesis witnesses: %w", err)
	}
	for _, gw := range genesisWitnesses {
		bc.genesisWitnesses = append(bc.genesisWitnesses, consensus.GenesisWitnessInfo{
			Address:   gw.Address,
			VoteCount: gw.VoteCount,
		})
	}

	// Trust the persisted head. Every per-block write (LastBlock pointer,
	// applied dynamic properties, commitment root, account-KV, commitment
	// branches) lands in the same blockbuffer layer and is flushed to disk
	// atomically per layer, so the on-disk image is always self-consistent at
	// a block boundary — whether the node was closed cleanly (full buffer
	// flush to head) or crashed (last async flush to a solidified block).
	// Block bodies written ahead of the flushed head are harmless orphans that
	// re-sync re-applies. No startup state rebuild is required.
	head, err := loadStoredHeadBlockWithJournal(chaindb, bc.genesisBlock, cfg, cfg.allowRestoreInProgress)
	if err != nil {
		return nil, err
	}
	bc.currentBlock.Store(head)
	bc.archiveHead.Store(head)
	if err := bc.reloadRuntimeCaches(head); err != nil {
		return nil, err
	}
	bc.advanceSolidifiedFloor(bc.cachedDynProps().LatestSolidifiedBlockNum(), head.Number())
	if err := bc.cleanupOrphanedMetadataAboveHead(head.Number()); err != nil {
		return nil, fmt.Errorf("cleanup orphaned metadata: %w", err)
	}
	if err := bc.ensureCanonicalStageHead(head); err != nil {
		return nil, err
	}
	bc.recentTxBloom.ResetAfter(head.Number())
	if idx := bc.loadUnfrozenTxIndex(); idx != nil {
		var solid uint64
		if dp := bc.cachedDynProps(); dp != nil && dp.LatestSolidifiedBlockNum() > 0 {
			solid = uint64(dp.LatestSolidifiedBlockNum())
			if solid > head.Number() {
				solid = head.Number()
			}
		}
		if err := bc.hydrateUnfrozenTxIndexIntoLocked(idx, solid); err != nil {
			return nil, err
		}
	} else {
		if err := bc.ensureTransactionLookupStageLocked(); err != nil {
			return nil, err
		}
		if err := bc.hydratePendingTxIndexLocked(); err != nil {
			return nil, err
		}
	}

	if bc.config != nil && bc.config.HistoryEnabled && bc.archiveJournal == nil {
		if err := bc.ensureStateHistoryIndexStageLocked(); err != nil {
			return nil, err
		}
	}

	// Initialize KhaosDB with the current head.
	bc.khaosDB = NewKhaosDB()
	bc.khaosDB.Start(bc.currentBlock.Load())
	bc.khaosDB.SetCanonicalHead(bc.currentBlock.Load())

	// Load the active witness list from the rooted system-KV at the head root.
	// Genesis seeds it (genesisBlockAndStateRoot selects from the genesis
	// witnesses) and every maintenance block re-roots it, so any head that has
	// run genesis carries it — no derive-from-index fallback is needed.
	bc.startFlushWorker()
	bc.startCommitWorker()

	return bc, nil
}

type chainDBBlockHashReader struct {
	db *rawdb.ChainDB
}

func (r chainDBBlockHashReader) BlockHashByNumber(number uint64) (tcommon.Hash, bool) {
	block := rawdb.ReadBlock(r.db, number)
	if block == nil {
		return tcommon.Hash{}, false
	}
	return block.Hash(), true
}

func (r chainDBBlockHashReader) BlockHashByNumberStrict(number uint64) (tcommon.Hash, bool, error) {
	block, ok, err := rawdb.ReadBlockStrict(r.db, number)
	if err != nil || !ok {
		return tcommon.Hash{}, ok, err
	}
	return block.Hash(), true, nil
}

func (bc *BlockChain) ensureCanonicalStageHead(head *types.Block) error {
	if bc == nil {
		return errors.New("canonical stage startup repair: nil blockchain")
	}
	if head == nil {
		return errors.New("canonical stage startup repair: nil head")
	}
	hash := head.Hash()
	if err := verifyCanonicalStagePipelineHead(bc.db, head.Number(), hash); err == nil {
		return nil
	} else {
		log.Debug("Repairing canonical stage progress to stored head",
			"head", head.Number(), "hash", hash, "err", err)
	}
	if err := rewindCanonicalStagePipeline(bc.db, head.Number(), hash); err != nil {
		return fmt.Errorf("repair canonical stage progress to stored head %d: %w", head.Number(), err)
	}
	return nil
}

func loadStoredHeadBlock(chaindb *rawdb.ChainDB, genesis *types.Block) (*types.Block, error) {
	return loadStoredHeadBlockWithJournal(chaindb, genesis, BlockChainConfig{}, false)
}

func verifyJournalTraceHead(chain *rawdb.ChainDB, j *archivejournal.Journal, head rawdb.StateCommitmentHead) error {
	cv, release := j.PinCallTraceView(head.BlockNum)
	defer release()
	_, last, ok := cv.Bounds()
	if !ok {
		return nil
	}
	hdr, _, ok, err := cv.ReadBlock(last)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("missing recovered call trace %d", last)
	}
	want := head.BlockHash
	if last != head.BlockNum {
		want, ok, err = rawdb.ReadBlockHashByNumberStrict(chain, last)
		if err != nil {
			return err
		}
	}
	if !ok || hdr.BlockHash != want {
		return fmt.Errorf("recovered call trace %d canonical hash mismatch", last)
	}
	return nil
}

func loadStoredHeadBlockWithJournal(chaindb *rawdb.ChainDB, genesis *types.Block, cfg BlockChainConfig, allowRestoreInProgress bool) (*types.Block, error) {
	if pending, err := rawdb.StateCommitmentUnwindCleanupPending(chaindb); err != nil {
		return nil, err
	} else if pending {
		if _, live := failedUnwindOwners.Load(reflect.ValueOf(chaindb.KeyValueStore)); live {
			return nil, fmt.Errorf("%w: close failed unwind writer before recovery", rawdb.ErrStateCommitmentHead)
		}
		if err := ResumeUnwindCleanup(chaindb.KeyValueStore, cfg, cfg.SnapshotManager, nil); err != nil {
			return nil, fmt.Errorf("resume unwind cleanup: %w", err)
		}
	}
	if !allowRestoreInProgress {
		if pending, err := rawdb.StateCommitmentRestoreInProgress(chaindb); err != nil {
			return nil, err
		} else if pending {
			return nil, fmt.Errorf("%w: interrupted state reset/replay in progress; re-run --sync.restart-from or restore from snapshot", rawdb.ErrStateCommitmentHead)
		}
	}
	head, present, err := rawdb.ReadStateCommitmentHead(chaindb)
	if err != nil {
		return nil, fmt.Errorf("load durable commitment HEAD: %w", err)
	}
	if !present || head.BlockHash == (tcommon.Hash{}) {
		return nil, rawdb.ErrStateCommitmentHead
	}
	root, present, err := rawdb.ReadLatestDomainCommitmentRoot(chaindb)
	if err != nil {
		return nil, err
	}
	if !present || root != head.Root {
		return nil, fmt.Errorf("%w: latest root mismatch", rawdb.ErrStateCommitmentHead)
	}
	headHash := head.BlockHash
	num, ok, err := rawdb.ReadBlockNumberStrict(chaindb, headHash)
	if err != nil {
		return nil, fmt.Errorf("load stored head %x block number: %w", headHash, err)
	}
	if !ok {
		return nil, fmt.Errorf("stored head %x has no block number", headHash)
	}
	block, ok, err := rawdb.ReadBlockStrict(chaindb, num)
	if err != nil {
		return nil, fmt.Errorf("load stored head block %d (%x): %w", num, headHash, err)
	}
	if !ok {
		return nil, fmt.Errorf("stored head block %d (%x) not found", num, headHash)
	}
	if num != head.BlockNum {
		return nil, fmt.Errorf("durable commitment HEAD number mismatch")
	}
	anchor, ok, err := rawdb.ReadBlockStateRootStrict(chaindb, headHash)
	if num == 0 {
		anchor, ok, err = rawdb.ReadGenesisStateRootStrict(chaindb)
	}
	if err != nil {
		return nil, err
	}
	if !ok || anchor != head.Root {
		return nil, fmt.Errorf("durable commitment HEAD block root mismatch")
	}
	if block.ParentHash() != head.ParentHash {
		return nil, fmt.Errorf("durable commitment HEAD parent mismatch")
	}
	if block.Hash() != headHash {
		return nil, fmt.Errorf("stored head block %d hash mismatch: have %x want %x", num, block.Hash(), headHash)
	}
	if cfg.ArchiveJournal != nil {
		if allowRestoreInProgress {
			return block, nil
		}
		if err := cfg.ArchiveJournal.Recover(num, cfg.ColdStateCovered, cfg.ColdCallTraceCovered); err != nil {
			return nil, fmt.Errorf("recover archive journal at head %d: %w", num, err)
		}
		if err := verifyJournalTraceHead(chaindb, cfg.ArchiveJournal, head); err != nil {
			return nil, err
		}
		var (
			tr       *rawdb.StateTxRange
			hasRange bool
		)
		sv, release := cfg.ArchiveJournal.PinStateView(num)
		tr, hasRange, err = sv.ReadStateTxRange(num)
		release()
		if err != nil {
			return nil, err
		}
		if !hasRange {
			tr, hasRange, err = rawdb.ReadStateTxRange(chaindb, num)
			if err != nil {
				return nil, err
			}
		}
		if hasRange && (tr.BlockHash != head.BlockHash || tr.EndTxNum != head.TxNum) {
			return nil, fmt.Errorf("durable commitment HEAD transaction cut mismatch")
		}
		if !hasRange && head.TxNum != 0 && num > cfg.ColdStateCovered {
			return nil, fmt.Errorf("durable commitment HEAD transaction cut missing")
		}
		return block, nil
	}
	tr, hasRange, err := rawdb.ReadStateTxRange(chaindb, num)
	if err != nil {
		return nil, err
	}
	if hasRange && (tr.BlockHash != head.BlockHash || tr.EndTxNum != head.TxNum) {
		return nil, fmt.Errorf("durable commitment HEAD transaction cut mismatch")
	}
	if !hasRange && head.TxNum != 0 {
		return nil, fmt.Errorf("durable commitment HEAD transaction cut missing")
	}
	return block, nil
}

func syncKeyValueStore(db ethdb.KeyValueStore) error {
	type keyValueSyncer interface {
		SyncKeyValue() error
	}
	cur := db
	for depth := 0; depth < 8 && cur != nil; depth++ {
		if syncer, ok := cur.(keyValueSyncer); ok {
			return syncer.SyncKeyValue()
		}
		unwrapper, ok := cur.(interface{ Unwrap() ethdb.KeyValueStore })
		if !ok {
			break
		}
		next := unwrapper.Unwrap()
		if next == nil || next == cur {
			break
		}
		cur = next
	}
	return nil
}

// CurrentBlock returns the head of the canonical chain.
func (bc *BlockChain) CurrentBlock() *types.Block {
	return bc.currentBlock.Load()
}

// ArchiveReadableHead returns the newest block whose complete state overlay is
// committed and safe to read off-lock (matching openCommittedHeadStateView).
func (bc *BlockChain) ArchiveReadableHead() *types.Block {
	if bc == nil {
		return nil
	}
	if bc.buffer == nil {
		return bc.CurrentBlock()
	}
	return bc.archiveReadableHead()
}

// archiveReadableHead returns the newest block whose complete state overlay is
// safe to pin. The synchronous path publishes atomically under chainmu, so its
// current head is already safe. Async commit publishes archiveHead only after
// CommitInflight has promoted the block's layer.
func (bc *BlockChain) archiveReadableHead() *types.Block {
	if !bc.asyncCommit {
		return bc.CurrentBlock()
	}
	if head := bc.archiveHead.Load(); head != nil {
		return head
	}
	return bc.CurrentBlock()
}

// GetBlockByNumber retrieves a block by its number.
func (bc *BlockChain) GetBlockByNumber(number uint64) *types.Block {
	if current := bc.CurrentBlock(); current != nil && number > current.Number() {
		return nil
	}
	return rawdb.ReadBlock(bc.chaindb, number)
}

// LowestBlockNum returns the lowest retained non-genesis block height when
// direct block-history expiry (full/minimal mode) has discarded blocks
// [1, tail), or 0 when full block history from genesis is retained. Matches
// java-tron HelloMessage.lowestBlockNum semantics. Takes the maximum of the
// persisted StageChainBlockExpiry row and the ancient store's effective tail so
// a crash between ancient expiry and stage persistence never advertises stale 0.
func (bc *BlockChain) LowestBlockNum() uint64 {
	if bc == nil || bc.db == nil {
		return 0
	}
	gen := rawdb.ChainBlockExpiryStageGeneration()
	var stageTail uint64
	if bc.lowestBlockStageInit.Load() && bc.lowestBlockStageGen.Load() == gen {
		stageTail = bc.lowestBlockStageTail.Load()
	} else {
		bc.lowestBlockMu.Lock()
		curGen := rawdb.ChainBlockExpiryStageGeneration()
		if bc.lowestBlockStageInit.Load() && bc.lowestBlockStageGen.Load() == curGen {
			stageTail = bc.lowestBlockStageTail.Load()
		} else {
			if tail, ok, err := rawdb.ReadChainBlockExpiryTail(bc.db); err == nil && ok {
				stageTail = tail
			}
			bc.lowestBlockStageTail.Store(stageTail)
			bc.lowestBlockStageGen.Store(curGen)
			bc.lowestBlockStageInit.Store(true)
		}
		bc.lowestBlockMu.Unlock()
	}
	lowest := stageTail
	if bc.chaindb != nil {
		if tail, err := bc.chaindb.AncientTail(); err == nil && tail > lowest {
			lowest = tail
		}
	}
	return lowest
}

// BlockIDByNumber retrieves only the canonical BlockID at number. Sync
// summaries and inventory checks use this instead of deserializing the complete
// block (including every transaction) merely to compare its hash. The head is
// already resident; older blocks use rawdb's recent-hash ring or allocation-
// light raw-header scan with ancient fallback.
func (bc *BlockChain) BlockIDByNumber(number uint64) (types.BlockID, bool) {
	if current := bc.CurrentBlock(); current != nil {
		if number > current.Number() {
			return types.BlockID{}, false
		}
		if number == current.Number() {
			return current.ID(), true
		}
	}
	hash, ok := rawdb.ReadBlockHash(bc.chaindb, number)
	if !ok {
		return types.BlockID{}, false
	}
	return types.BlockID{Hash: hash, Num: number}, true
}

// GetBlockByHash retrieves a block by its hash.
func (bc *BlockChain) GetBlockByHash(hash tcommon.Hash) *types.Block {
	num := rawdb.ReadBlockNumber(bc.chaindb, hash)
	if num == nil {
		return nil
	}
	if current := bc.CurrentBlock(); current != nil && *num > current.Number() {
		return nil
	}
	block := rawdb.ReadBlock(bc.chaindb, *num)
	if block == nil || block.Hash() != hash {
		return nil
	}
	return block
}

// HasBlockInKhaosDB reports whether KhaosDB holds the block in either the
// linked store or the unlinked-orphan store.
func (bc *BlockChain) HasBlockInKhaosDB(hash tcommon.Hash) bool {
	return bc.khaosDB.ContainsBlock(hash)
}

// GetBlockFromKhaosDB retrieves a recent unsolidified or side-chain block from
// KhaosDB by hash, returning nil if absent. Used by FetchInvData(BLOCK) so
// advertised blocks remain servable across brief SR forks.
func (bc *BlockChain) GetBlockFromKhaosDB(hash tcommon.Hash) *types.Block {
	if bc == nil || bc.khaosDB == nil {
		return nil
	}
	return bc.khaosDB.GetBlock(hash)
}

// GenesisTimestamp returns the genesis block timestamp.
func (bc *BlockChain) GenesisTimestamp() int64 {
	return bc.genesisBlock.Timestamp()
}

// Config returns the chain config.
func (bc *BlockChain) Config() *params.ChainConfig {
	return bc.config
}

// SetStateLatestCacheSize configures only the generic durable state cache.
// Configure before concurrent insertion; overlays and flushed writes preserve
// the existing generic cache invalidation semantics.
func (bc *BlockChain) SetStateLatestCacheSize(sizeBytes int) {
	if bc != nil && bc.buffer != nil {
		bc.buffer.SetBaseReadCacheSize(sizeBytes)
	}
}

func (bc *BlockChain) stateCommitOptions(_ *types.Block, _ bool) state.CommitOptions {
	return state.CommitOptions{}
}

// ForkController returns the chain's fork controller.
func (bc *BlockChain) ForkController() *forks.ForkController {
	if statedb := bc.sysKVAt(bc.HeadStateRoot()); statedb != nil {
		fc := forks.NewForkControllerFromState(statedb, bc.effectiveGenesisHash() == params.NileGenesisHash)
		if bc.config != nil {
			fc.SetEnergyLimitForkBlockNum(bc.config.EnergyLimitForkBlockNum())
		}
		return fc
	}
	return bc.fc
}

type checkedHeadWriter struct {
	ethdb.KeyValueWriter
	err error
}

func (w *checkedHeadWriter) Put(k, v []byte) error { w.err = w.KeyValueWriter.Put(k, v); return w.err }

func writeHeadHashChecked(db ethdb.KeyValueWriter, h tcommon.Hash) error {
	w := &checkedHeadWriter{KeyValueWriter: db}
	rawdb.WriteHeadBlockHash(w, h)
	return w.err
}

func validBlockEnvelope(b *types.Block) bool {
	return b != nil && b.Proto().GetBlockHeader().GetRawData() != nil
}

// InsertBlockWithoutVerify seeds a test chain for header and network tests.
// No execution or commitment is fabricated. Reopen before verified insertion.
func (bc *BlockChain) InsertBlockWithoutVerify(block *types.Block) error {
	if !validBlockEnvelope(block) {
		return ErrInvalidNumber
	}
	bc.insertSessionGate.Lock()
	defer bc.insertSessionGate.Unlock()
	bc.chainmu.Lock()
	defer bc.chainmu.Unlock()
	if bc.closed.Load() {
		return ErrBlockChainClosed
	}
	bc.WaitForCommitSettled()
	if p := bc.commitErr.Load(); p != nil {
		return *p
	}
	if err := bc.settleFlush(); err != nil {
		return err
	}
	current := bc.CurrentBlock()

	if block.Number() != current.Number()+1 {
		return ErrInvalidNumber
	}
	if block.ParentHash() != current.Hash() {
		return ErrInvalidParent
	}

	batch := bc.db.NewBatch()
	defer batch.Close()
	if err := rawdb.WriteBlock(batch, block); err != nil {
		return err
	}
	if err := writeHeadHashChecked(batch, block.Hash()); err != nil {
		return err
	}
	if err := batch.Write(); err != nil {
		return err
	}
	bc.beginHeadStateTransition()
	bc.seedOnly = true
	bc.khaosDB.SetCanonicalHead(block)
	bc.khaosDB.SetHead(block)
	if idx := bc.loadUnfrozenTxIndex(); idx != nil {
		idx.AddBlock(block.Number(), block.Transactions())
	} else {
		bc.pendingTxIndex.AddBlock(block.Number(), block.Transactions())
	}
	bc.currentBlock.Store(block)
	bc.lastInsertNano.Store(time.Now().UnixNano())
	bc.endHeadStateTransition()

	return nil
}

// InsertBlock inserts a block with full state processing.
// It accepts blocks on competing forks: if the incoming block makes the KhaosDB
// head longer than the current canonical tip and on a different branch, switchFork
// is invoked to rewind and replay state on top of the lowest common ancestor.
// This mirrors java-tron Manager.pushBlock.
//
// Visibility guarantees on a successful return:
//
//   - State for the inserted block is in the BlockChain's buffer overlay:
//     reads through bc.DynProps(), bc.BufferedDPInt64(), bc.BufferedDB() and
//     any accessor that consults bc.buffer see the applied state.
//   - bc.CurrentBlock() has advanced to the inserted block.
//   - Block bytes (rawdb.WriteBlock + WriteTaposRef) and tx-info records
//     are persisted to disk.
//
// NOT guaranteed at return time:
//
//   - The buffer flush at the new solidified line runs on a background
//     worker (postFlush → flushBufferUpToSolidified). Disk-side counters
//     written into the buffer — dynamic properties, witness statistics,
//     fork-vote tallies — are visible through bc.buffer but may not yet
//     be on disk. On mainnet (27 SRs) the solidified line itself lags
//     head by ≥19 blocks, so any direct-disk reader was already observing
//     stale data; the async flush adds a few extra milliseconds on top.
//
// Callers that need synchronous disk-side visibility — typically tests
// or external observers reading bc.DB() directly — must call
// bc.WaitForFlushSettled() before reading. Production code reading
// through the buffer overlay is unaffected.
func (bc *BlockChain) InsertBlock(block *types.Block) error {
	_, err := bc.InsertBlockTimed(block)
	return err
}

// InsertBlockTimed inserts a single block and returns the execution duration
// measured while holding bc.chainmu (excluding any lock-wait time before
// acquiring chainmu).
func (bc *BlockChain) InsertBlockTimed(block *types.Block) (time.Duration, error) {
	if block == nil {
		return 0, errors.New("block is nil")
	}
	exitFence := maintenance.EnterForegroundBlockInsert()
	defer exitFence()

	// Enforce lock order insertSessionGate -> chainmu so gossip/producer single-
	// block inserts serialize cleanly against any active cross-batch InsertSession
	// (preventing interleaved execution or CommitBlock popping an async-commit
	// worker's inflight layer).
	bc.insertSessionGate.Lock()
	defer bc.insertSessionGate.Unlock()
	bc.chainmu.Lock()
	defer bc.chainmu.Unlock()
	if bc.closed.Load() {
		return 0, ErrBlockChainClosed
	}
	if bc.asyncCommit {
		bc.WaitForCommitSettled()
		if errPtr := bc.commitErr.Load(); errPtr != nil {
			return 0, fmt.Errorf("async commit failed before block insert: %w", *errPtr)
		}
	}

	start := time.Now()
	err := bc.insertBlockLocked(block)
	return time.Since(start), err
}

// InsertBlocks applies a fetched canonical range through the same staged block
// pipeline while holding the chain lock once for the whole range. Each block
// still commits independently today; this entry point is the range-shaped
// surface sync can move onto while execution is collapsed toward shared domain
// transactions.
func (bc *BlockChain) InsertBlocks(blocks []*types.Block) error {
	return bc.InsertBlocksWithStageHook(blocks, nil)
}

// InsertBlocksWithStageHook applies a fetched canonical range and calls hook
// after each canonical stage row is advanced. The hook is intended for staged
// sync/import diagnostics that need to mirror the real canonical stage
// boundary without registering a global BlockChain callback.
func (bc *BlockChain) InsertBlocksWithStageHook(blocks []*types.Block, hook StageProgressHook) error {
	return bc.insertBlocksWithStageHook(blocks, hook, false)
}

// InsertSyncBlocksWithStageHook applies a bulk-sync range while deferring its
// rebuildable tx-hash lookup and state-history posting rows. Authoritative
// TransactionRet and temporal changeset rows remain on the canonical path.
// SyncService advances both sorted derived stages after the range settles.
func (bc *BlockChain) InsertSyncBlocksWithStageHook(blocks []*types.Block, hook StageProgressHook) error {
	return bc.insertBlocksWithStageHookPrewarmed(blocks, hook, true, nil)
}

func (bc *BlockChain) insertBlocksWithStageHook(blocks []*types.Block, hook StageProgressHook, deferTransactionLookup bool) error {
	return bc.insertBlocksWithStageHookPrewarmed(blocks, hook, deferTransactionLookup, nil)
}

// InsertSyncBlocksWithStageHookPrewarmed is the bulk-sync insertion surface for
// a batch whose immutable signature/decoding work was started by the downloader.
// The handle is reused only when it matches the batch; canonical ordered
// validation remains unchanged and still owns every accept/reject decision.
func (bc *BlockChain) InsertSyncBlocksWithStageHookPrewarmed(blocks []*types.Block, hook StageProgressHook, prewarm *SignaturePrewarmRun) error {
	return bc.insertBlocksWithStageHookPrewarmed(blocks, hook, true, prewarm)
}

func (bc *BlockChain) insertBlocksWithStageHookPrewarmed(blocks []*types.Block, hook StageProgressHook, deferTransactionLookup bool, prewarm *SignaturePrewarmRun) error {
	if len(blocks) == 0 {
		prewarm.Wait()
		return nil
	}
	exitFence := maintenance.EnterForegroundBlockInsert()
	defer exitFence()
	// Also cover early returns before the locked insertion helper takes
	// ownership (notably a concurrently closed chain). The inner successful
	// path joins the same WaitGroup; a second Wait is safe and immediate.
	defer prewarm.Wait()
	bc.insertSessionGate.Lock()
	defer bc.insertSessionGate.Unlock()
	bc.chainmu.Lock()
	defer bc.chainmu.Unlock()
	if bc.closed.Load() {
		return ErrBlockChainClosed
	}
	if bc.asyncCommit {
		bc.WaitForCommitSettled()
		if errPtr := bc.commitErr.Load(); errPtr != nil {
			return fmt.Errorf("async commit failed before batch insert: %w", *errPtr)
		}
	}

	return bc.insertBlocksLockedWithOptionsPrewarmed(blocks, hook, deferTransactionLookup, prewarm)
}

// insertBlocksLocked applies a contiguous range through insertBlockLocked.
// Callers must hold bc.chainmu.
func (bc *BlockChain) insertBlocksLocked(blocks []*types.Block, hooks ...StageProgressHook) (err error) {
	var hook StageProgressHook
	if len(hooks) > 0 {
		hook = hooks[0]
	}
	return bc.insertBlocksLockedWithOptions(blocks, hook, false)
}

func (bc *BlockChain) insertBlocksLockedSync(blocks []*types.Block) (err error) {
	return bc.insertBlocksLockedInternal(blocks, nil, false, nil, true)
}

func (bc *BlockChain) insertBlocksLockedWithOptions(blocks []*types.Block, hook StageProgressHook, deferTransactionLookup bool) (err error) {
	return bc.insertBlocksLockedInternal(blocks, hook, deferTransactionLookup, nil, false)
}

func (bc *BlockChain) insertBlocksLockedWithOptionsPrewarmed(blocks []*types.Block, hook StageProgressHook, deferTransactionLookup bool, prewarm *SignaturePrewarmRun) (err error) {
	return bc.insertBlocksLockedInternal(blocks, hook, deferTransactionLookup, prewarm, false)
}

func (bc *BlockChain) insertBlocksLockedInternal(blocks []*types.Block, hook StageProgressHook, deferTransactionLookup bool, prewarm *SignaturePrewarmRun, forceSync bool) (err error) {
	defer func() {
		if flushErr := bc.settleFlush(); flushErr != nil {
			err = errors.Join(err, flushErr)
		}
	}()
	if deferTransactionLookup && bc.loadUnfrozenTxIndex() == nil && (bc.archiveJournal != nil || bc.disableUnfrozenTxIndex) {
		deferTransactionLookup = false
	}
	// Explicit staged imports can defer the watermark across one range.
	// Settle the last durable range here when no external index is attached.
	if deferTransactionLookup && bc.loadUnfrozenTxIndex() == nil {
		row, ok, e := rawdb.ReadStageProgressRow(bc.db, rawdb.StageTxLookup)
		if e != nil {
			return e
		}
		ceiling, _, has, e := bc.durableStageFinishCeilingLocked()
		if e != nil {
			return e
		}
		if has && (!ok || row.BlockNum < ceiling) && ceiling > 0 {
			if e := bc.backfillLookupLocked(row.BlockNum, ceiling); e != nil {
				return e
			}
		}
	}
	if deferTransactionLookup && bc.config != nil && bc.config.HistoryEnabled && bc.archiveJournal == nil {
		if err := bc.ensureStateHistoryIndexStageLocked(); err != nil {
			return err
		}
	}
	// Parallel immutable preprocessing: start transaction decode/size/sender and
	// block Merkle/witness work, then overlap later-block jobs with ordered state
	// execution. Pure cache warming — the serial path (envelope and header
	// validation) still owns every accept/reject decision and reads identical
	// memoized values, waiting/computing inline on a miss.
	// An engine-less offline replay deliberately skips both header and envelope
	// validation, so no ordered consumer can observe these memos; avoid spending
	// a full ECDSA recovery pass solely to discard it.
	var sigPrewarm *SignaturePrewarmRun
	if bc.engine != nil {
		sigPrewarm = bc.signaturePrewarmForBlocksWithDupPrecheck(blocks, prewarm, deferTransactionLookup)
	} else {
		prewarm.Wait()
	}
	defer sigPrewarm.Wait()

	executor := newCanonicalRangeExecutorWithOptions(bc, true, hook, deferTransactionLookup)
	executor.forceSync = forceSync
	if deferTransactionLookup {
		executor.txDupPrewarm = sigPrewarm
		executor.enableStateReadAhead()
		executor.PrepareReadAhead(blocks)
	}
	if bc.asyncCommit && !forceSync {
		// Async commit: settle the range at its boundary in one ordered defer so
		// the persistent state matches the synchronous path exactly. The
		// per-block flush lags by one (the in-flight layer's scope rows are not
		// flushable yet), so the final block would otherwise be left in the
		// buffer; here we drain, flush the scope into the committed layers, and
		// then flush buffer layers up to the head's solidified height — for a
		// single-SR chain (solidified == head) that flushes the final layer too,
		// converging to the synchronous on-disk image so a subsequent reorg
		// discards/rewinds identical state. For multi-SR the extra flush is a
		// no-op (already flushed ≤ solidified; the unsolidified tail stays
		// rewindable in the buffer, same as sync). Also bounds the worker's lag
		// to one range and guarantees the next range reads a fresh dynPropsCache.
		defer func() {
			bc.WaitForCommitSettled()
			if errPtr := bc.commitErr.Load(); errPtr != nil {
				if cur := bc.CurrentBlock(); cur != nil {
					bc.rewindTxIndexAfter(cur.Number())
					bc.recentTxBloom.RewindAfter(cur.Number())
					bc.alignKhaosHead()
				}
				err = errors.Join(err, fmt.Errorf("async commit failed: %w", *errPtr))
			}
			if closeErr := executor.Close(); closeErr != nil && err == nil {
				err = closeErr
			}
			if err == nil {
				if solidified := bc.cachedDynProps().LatestSolidifiedBlockNum(); solidified > 0 {
					if flushErr := bc.postFlush(solidified); flushErr != nil {
						err = flushErr
					}
				}
			}
		}()
	} else {
		defer func() {
			if closeErr := executor.Close(); closeErr != nil {
				if err == nil {
					err = closeErr
				} else {
					err = fmt.Errorf("%w; close range executor: %v", err, closeErr)
				}
			}
		}()
	}
	for i, block := range blocks {
		if err := bc.insertBlockLockedWithExecutor(block, executor); err != nil {
			var blockNum uint64
			if block != nil {
				blockNum = block.Number()
			}
			return &InsertBlocksError{Index: i, BlockNumber: blockNum, Err: err}
		}
	}
	return nil
}

// insertBlockLocked is InsertBlock's body. Callers must hold bc.chainmu.
func (bc *BlockChain) insertBlockLocked(block *types.Block) error {
	executor := newCanonicalRangeExecutor(bc, false)
	defer executor.Close()
	return bc.insertBlockLockedWithExecutor(block, executor)
}

// insertBlockLockedWithExecutor is insertBlockLocked with a range executor that
// owns reusable StateDB, CommitScope, and StateTxRange allocation. Callers must
// hold bc.chainmu.
func (bc *BlockChain) insertBlockLockedWithExecutor(block *types.Block, executor *canonicalRangeExecutor) error {
	if !validBlockEnvelope(block) {
		return dpos.ErrInvalidParentHash
	}
	if bc.seedOnly {
		return errors.New("cannot execute on a header-only test chain")
	}
	if p := bc.commitErr.Load(); p != nil {
		return fmt.Errorf("canonical commit previously failed: %w", *p)
	}
	if p := bc.flushErr.Load(); p != nil {
		return fmt.Errorf("canonical flush previously failed: %w", *p)
	}
	if block == nil {
		return errors.New("block is nil")
	}
	if bc.closed.Load() {
		return ErrBlockChainClosed
	}
	// Fork-detection runs against the range-local tip, not bc.CurrentBlock().
	// With async commit off they are identical (executor.tip() defaults to
	// bc.CurrentBlock() and the foreground advances currentBlock synchronously);
	// with async commit on the published currentBlock lags the executed tip, so
	// the duplicate / nothing-to-apply / parent-mismatch checks below must use
	// the tip the executor actually built on.
	current := bc.CurrentBlock()
	if executor != nil {
		current = executor.tip()
	}

	// Duplicate check: already committed on the canonical chain.
	if block.Number() <= current.Number() && bc.khaosDB.ContainsInMiniStore(block.Hash()) {
		return nil
	}

	bc.blockReceivedHookMu.Lock()
	recvHooks := bc.blockReceivedHooks
	bc.blockReceivedHookMu.Unlock()

	// Pre-admission checks matching java-tron Manager.pushBlock +
	// TronNetDelegate.validBlock: reject malformed or unauthenticated blocks
	// before admitting them into KhaosDB or firing DUP_WITNESS hooks.
	sigVerified, err := bc.validateBlockPreAdmission(block, current, len(recvHooks) > 0)
	if err != nil {
		return err
	}

	// Notify received-block observers (notably Producer.ObserveBlock for
	// DUP_WITNESS double-signing detection) ONLY after the block signature has
	// been authenticated, preventing unauthenticated peer headers from pausing
	// SR production for 81s. Mirrors java-tron TronNetDelegate.validBlock ->
	// Manager.pushBlock (lines 1315-1318).
	if sigVerified {
		for _, h := range recvHooks {
			h(block)
		}
	}

	// Push to KhaosDB — validates parent linkage and block number.
	// Returns the current global KhaosDB head (highest block seen across all branches).
	newHead, err := bc.khaosDB.Push(block)
	if err != nil {
		return err
	}

	// If the global KhaosDB head didn't surpass canonical, nothing to apply.
	if newHead.Number() <= current.Number() {
		return nil
	}

	// The global head advanced. If it doesn't extend the canonical tip → fork.
	if newHead.ParentHash() != current.Hash() {
		// Fully settle a deferred (session/deep) executor before the rewind so
		// switchFork sees exactly the precondition the per-call path gives it: a
		// quiesced worker and an empty range executor whose blocks are committed +
		// flushed to the same on-disk image the synchronous reorg rewinds. A
		// cross-batch InsertSession reuses ONE executor across forward batches and
		// defers the drain/flush to Finish; if a reorg interrupts mid-session that
		// executor still holds applied-but-unflushed latest-domain rows (open
		// scope) and an advanced range tip, which would leak (non-deterministically
		// with the worker's flush progress) into the re-applied branch. Replicate
		// insertBlocksLocked's async settle here: drain → Close (flush scope into
		// the committed layers) → postFlush(solidified) → Reset. No-op when the
		// executor never applied a block in this range (commit == nil) — the common
		// case where the competing branch was all nothing-to-apply until its
		// heavier tip, so the per-call path is byte-identical.
		if executor != nil && executor.commit != nil {
			if bc.asyncCommit && !executor.forceSync {
				bc.WaitForCommitSettled()
				if errPtr := bc.commitErr.Load(); errPtr != nil {
					return fmt.Errorf("async commit failed before fork: %w", *errPtr)
				}
			}
			if err := executor.Close(); err != nil {
				return fmt.Errorf("settle executor scope before fork: %w", err)
			}
			if bc.asyncCommit && !executor.forceSync {
				if solidified := bc.cachedDynProps().LatestSolidifiedBlockNum(); solidified > 0 {
					if err := bc.postFlush(solidified); err != nil {
						return fmt.Errorf("flush before fork: %w", err)
					}
				}
			}
			executor.Reset()
		}
		if err := bc.switchFork(newHead); err != nil {
			if cur := bc.CurrentBlock(); cur == nil || cur.Hash() != newHead.Hash() {
				bc.khaosDB.RemoveBlk(block.Hash())
			}
			return fmt.Errorf("switchFork: %w", err)
		}
		if executor != nil {
			executor.Reset()
		}
		return nil
	}

	// Normal linear extension: the pushed block IS the new global head.
	if executor == nil {
		executor = newCanonicalRangeExecutor(bc, false)
		defer executor.Close()
	}
	if err := executor.Apply(block); err != nil {
		if cur := bc.CurrentBlock(); cur != nil && cur.Hash() == block.Hash() {
			// Post-enqueue flush failure after the async worker already committed
			// and promoted block as canonical head: keep KhaosDB aligned with
			// CurrentBlock() and settle (rather than abort) CommitScope.
			bc.khaosDB.SetCanonicalHead(block)
			if closeErr := executor.Close(); closeErr != nil {
				return fmt.Errorf("%w; close range executor: %w", err, closeErr)
			}
			return err
		}
		bc.khaosDB.RemoveBlk(block.Hash())
		if abortErr := executor.Abort(); abortErr != nil {
			return fmt.Errorf("%w; abort range executor: %w", err, abortErr)
		}
		return err
	}
	// Push tracks the speculative tip. Pin only after promotion.
	if !executor.useAsyncCommit() || bc.CurrentBlock() == block {
		bc.khaosDB.SetCanonicalHead(block)
	}
	return nil
}

// applyBlock executes, commits, and persists a single block on top of the
// current canonical tip (bc.CurrentBlock()). It updates currentBlock on success.
// Callers must hold bc.chainmu.
func (bc *BlockChain) applyBlock(block *types.Block) (retErr error) {
	executor := newCanonicalRangeExecutor(bc, false)
	defer executor.Close()
	return executor.Apply(block)
}

// headerParentChainReader pins CurrentBlock() to a specific parent block for
// header verification. Under async commit the published bc.CurrentBlock() is
// advanced off the critical path by the ordered commit scheduler, so it lags the
// executor's range-local tip by up to one block (see range_executor.go tip()).
// Verifying a block's number / parent-hash / slot linkage against that lagging
// head spuriously rejects the 2nd+ block of an InsertBlocks range with
// ErrInvalidBlockNumber. The other ChainReader reads VerifyHeaderWithDynProps
// performs — GenesisTimestamp (immutable) and ActiveWitnesses (changes only at a
// maintenance boundary, advanced synchronously in the foreground) — are not
// worker-lagged, so they delegate to the embedded BlockChain unchanged.
type headerParentChainReader struct {
	consensus.ChainReader
	parent *types.Block
	// state is the parent's post-state (= the pre-state of the block being
	// verified), used to resolve a witness's delegated block-signing key during
	// signature validation under AllowMultiSign. nil ⇒ WitnessPermissionSigner
	// falls back to the witness address, matching a non-delegating witness.
	state         *state.StateDB
	nilePQ1Active bool
}

func (r headerParentChainReader) CurrentBlock() *types.Block { return r.parent }

func (r headerParentChainReader) IsNilePQ1Active() bool { return r.nilePQ1Active }

// WitnessPermissionSigner resolves the address authorized to sign blocks for
// witnessAddr from the parent state — java-tron
// AccountCapsule.getWitnessPermissionAddress. dpos.VerifyHeaderWithDynProps
// consults it (via an optional interface) only when AllowMultiSign is active.
func (r headerParentChainReader) WitnessPermissionSigner(witnessAddr tcommon.Address) tcommon.Address {
	if r.state == nil {
		return witnessAddr
	}
	return r.state.WitnessPermissionAddress(witnessAddr)
}

// applyBlockWithPlan executes, commits, and persists one linear-extension
// block from a range-owned execution plan. If plan.state is non-nil, it must
// already represent the current canonical head's post-state; on success the
// same object represents the new head and can be reused by the next block in a
// canonicalRangeExecutor.
func (bc *BlockChain) applyBlockWithPlan(block *types.Block, plan *canonicalBlockExecution) (retErr error) {
	// The parent this block builds on is the range-local tip captured in the
	// plan, NOT bc.CurrentBlock() (which lags under async commit). Falls back to
	// the live head for callers that did not plan a parent; with async commit
	// off the two are identical.
	current := plan.parent
	if current == nil {
		current = bc.CurrentBlock()
	}
	if errPtr := bc.flushErr.Load(); errPtr != nil {
		return fmt.Errorf("async buffer flush failed: %w", *errPtr)
	}
	if errPtr := bc.commitErr.Load(); errPtr != nil {
		return fmt.Errorf("async commit failed: %w", *errPtr)
	}
	historyEnabled := bc.config != nil && bc.config.HistoryEnabled
	balanceTraceEnabled := bc.config != nil && bc.config.BalanceTraceEnabled
	if err := plan.Validate(block, historyEnabled); err != nil {
		return err
	}

	// When this block runs maintenance, ProcessProposals records terminal
	// proposal marks against the state it produces. If the apply then fails,
	// that state is abandoned, so the marks may no longer match committed
	// canonical state — drop the whole cache (it rebuilds lazily next boundary).
	maintenanceProcessed := false
	defer func() {
		if retErr != nil {
			// A pass memoized while executing this (now-abandoned) block stays
			// valid — the gate reads the committed-parent bitmap, which the
			// revert restores — but reset anyway to mirror proposalCache's
			// failed-apply discipline and stay robust to future mid-block
			// fork-stats writers. Cheap: the cache rebuilds lazily.
			bc.versionPassCache.Reset()
			if maintenanceProcessed {
				bc.proposalCache.reset()
			}
		}
	}()

	stats := applyStats{last: time.Now()}
	applyStatsDeferred := false
	applyStart := stats.last
	var (
		maintLogPending   bool
		maintLogCycle     int64
		maintLogWitnesses int
		maintLogChanged   int
		maintLogElapsed   time.Duration
		forkLogPending    bool
		forkLogVersion    int32
		forkLogPrev       int32
	)
	defer func() {
		if retErr != nil {
			return
		}
		if maintLogPending {
			dposLog.Info("Maintenance cycle completed",
				"number", block.Number(),
				"cycle", maintLogCycle,
				"witnesses", maintLogWitnesses,
				"changed", maintLogChanged,
				"elapsed", gtronlog.Duration(maintLogElapsed))
		}
		if forkLogPending {
			forksLog.Info("Fork version activated",
				"version", forkLogVersion,
				"prevVersion", forkLogPrev,
				"number", block.Number())
		}
		total := time.Since(applyStart)
		traceBlockApplied(block, &stats, total)
		// Publish the per-phase breakdown to subscribers (sync summary line,
		// metrics surface). Snapshot the hook slice under the mutex; invoke
		// without holding it so a slow subscriber can't wedge applyBlock.
		if !applyStatsDeferred {
			bc.publishApplyStats(block, stats.ApplyStats)
		}
	}()

	// Open StateDB from parent's state root. State roots live in a side
	// store keyed by block hash, not on the block proto, so blocks coming
	// in from java-tron (which has empty account_state_root) round-trip
	// without losing wire-format identity. Genesis falls back to the
	// dedicated post-genesis-state-root key.
	//
	// This block (parentRoot + statedb + dp load) is hoisted above
	// VerifyHeader so the buffer-overlay dp can be threaded into header
	// verification, removing the redundant LoadDynamicProperties that
	// chain.DynProps() used to perform inside VerifyHeader.
	statedb := plan.state
	stagePipeline := plan.pipeline
	if err := bc.prepareOpenState(statedb); err != nil {
		return fmt.Errorf("prepare reusable state: %w", err)
	}
	statedb.SetOldRewardVICache(bc.oldRewardVICache)
	bc.preloadSystemAccount(statedb)
	// HistoryEnabled on the live block path now means flat temporal domain
	// capture. The legacy SHI journal flag stays off here; StateDomainChange
	// rows below carry the per-block/per-tx history used by archive reads.

	// Load dynamic properties through the buffer so that DP keys written by
	// pending (not-yet-flushed) layers are visible to this applyBlock — e.g.
	// `current_cycle_number` advanced by an unflushed maintenance boundary
	// must be readable here. Slice 2 of the fork-rewind fix.
	//
	// Loading here (before BeginBlock) is safe: BeginBlock just stacks a new
	// empty layer; no DP writes happen until ProcessBlock runs. The load also
	// feeds VerifyHeaderWithDynProps below, replacing the redundant
	// chain.DynProps() scan that the legacy VerifyHeader entry point would
	// otherwise perform on the same buffer.
	// Async commit threads the previous block's finalized dynamic properties
	// directly into this block (decision-b): the commit worker publishes
	// dynPropsCache lazily, so reading the cache here could observe a stale,
	// not-yet-published value from several blocks back. The range executor owns
	// parentDynProps exclusively after the previous block's worker snapshot has
	// been taken, so transfer that object instead of deep-copying the complete
	// ~130-key property maps again. A block-level undo frame below preserves the
	// old value if this speculative apply fails. With async off, parentDynProps
	// is nil and this reads the head cache exactly as before — byte-identical.
	var dynProps *state.DynamicProperties
	dynPropsTransferred := plan.parentDynProps != nil
	if dynPropsTransferred {
		dynProps = plan.parentDynProps
	} else {
		dynProps = bc.cachedDynProps()
	}

	// Header verification (signature recovery, scheduled-witness match, and
	// post-fork timestamp alignment) runs here rather than at the top of
	// InsertBlock because:
	//   - applyBlock is the single chokepoint for state application from both
	//     linear extension and switchFork's re-apply loop;
	//   - the parent-linkage and "ts > parent.ts" checks must run against the
	//     block's true parent — the range-local executor tip captured in
	//     `current` (= plan.parent), NOT bc.CurrentBlock(). Under async commit the
	//     ordered commit scheduler publishes bc.CurrentBlock() off the critical path,
	//     so it lags `current` by up to one block; verifying the 2nd+ block of a
	//     range against that stale head would reject it with ErrInvalidBlockNumber
	//     (the block-101 sync stall). headerParentChainReader pins CurrentBlock()
	//     to `current` — with async off the two are identical, so it is a no-op
	//     there and during a fork rewind;
	//   - bad blocks may briefly enter the KhaosDB mini-store but never reach
	//     state — KhaosDB's size bound caps the DoS surface, and the orphan is
	//     pruned by the caller on the returned error.
	// Skipped when bc.engine is nil (test path; see SetEngine).
	// Enforce Mainnet post-Proposal-100 proto-filter unknown-field semantics for
	// pre-PQ pq_auth_sig against the exact execution-parent dynProps, catching
	// any ahead-of-head buffered sync block whose pre-PQ check was deferred
	// during batch decode before intermediate blocks executed. When
	// AllowProtoFilterNum() == 0, pre-Proposal-100 unknown-field tolerance
	// (TestVerifyHeader_IgnoresPrePQEmptyField) remains intact.
	if dynProps != nil && dynProps.AllowProtoFilterNum() == 1 && !dynProps.AllowPQSignatures() {
		if block.Proto().GetBlockHeader().GetPqAuthSig() != nil {
			return fmt.Errorf("%w: block %d: header contains pre-PQ pq_auth_sig under allow_proto_filter_num=1", dpos.ErrInvalidSignature, block.Number())
		}
		for i, tx := range block.Transactions() {
			if tx != nil && tx.Proto().GetPqAuthSig() != nil {
				return fmt.Errorf("%w: block %d tx %d: transaction contains pre-PQ pq_auth_sig under allow_proto_filter_num=1", ErrInvalidTxSignature, block.Number(), i)
			}
		}
	}
	if bc.engine != nil {
		if err := block.ValidateTransactionMerkleRoot(); err != nil {
			return err
		}
		nilePQ1Active := bc.effectiveGenesisHash() == params.NileGenesisHash &&
			statedb != nil &&
			forks.PassVersionFromStore(statedb, 37, current.Timestamp(), dynProps.MaintenanceTimeInterval(), true)
		if err := bc.engine.VerifyHeaderWithDynProps(headerParentChainReader{bc, current, statedb, nilePQ1Active}, block, dynProps); err != nil {
			return err
		}
	}
	stats.mark(&stats.Validate)

	// From here onward block execution mutates dynamic properties. An async
	// range reuses the previous block's finalized object in place; retain its
	// pre-block image with the existing lazy journal so every error path restores
	// the executor's last good value. processBlock and transaction snapshots nest
	// inside this frame, and a successful apply clears the merged journal here.
	published := false
	if dynPropsTransferred {
		dynPropsSnapshot := dynProps.Snapshot()
		defer func() {
			if retErr != nil {
				if published {
					bc.WaitForCommitSettled()
					if bc.commitErr.Load() == nil {
						dynProps.CommitSnapshot(dynPropsSnapshot)
						return
					}
				}
				dynProps.RevertToSnapshot(dynPropsSnapshot)
				return
			}
			dynProps.CommitSnapshot(dynPropsSnapshot)
		}()
	}

	// Open a fresh buffer layer for this block. The layer holds legacy
	// rawdb-shaped mirror writes so that switchFork can drop orphan-branch
	// layers via DiscardBlock. On any error path the active layer is discarded;
	// on success it is promoted via CommitBlock.
	bc.buffer.BeginBlock(block.Hash(), block.Number())
	if bc.cycleRewards == nil {
		bc.cycleRewards = newEmptyCycleRewardAccumulator()
	}
	rewardSnap := bc.cycleRewards.BeginRollback()
	statedb.SetCycleRewardSink(bc.cycleRewards)
	defer func() {
		statedb.SetCycleRewardSink(nil)
		if retErr != nil {
			if published {
				bc.WaitForCommitSettled()
				if bc.commitErr.Load() == nil {
					bc.cycleRewards.CommitRollback(rewardSnap)
					return
				}
				if cur := bc.CurrentBlock(); cur != nil {
					bc.rewindTxIndexAfter(cur.Number())
					bc.recentTxBloom.RewindAfter(cur.Number())
					bc.alignKhaosHead()
				}
			}
			statedb.ClearBalanceTrace()
			// Async commit: a foreground failure (e.g. exec of a speculative
			// block) can race in-flight commits of earlier blocks. Quiesce the
			// worker first so currentBlock/HeadStateRoot reflect every committed
			// block and their layers are promoted; only this failed block's layer
			// then remains in flight for DiscardActive to drop, and the witness
			// reload reads the correct (caught-up) head root.
			if !published && bc.asyncCommit && (plan == nil || !plan.forceSync) {
				bc.WaitForCommitSettled()
			}
			if bc.cycleRewards != nil {
				bc.cycleRewards.Restore(rewardSnap)
			}
			if !published {
				bc.buffer.DiscardActive()
			}
			bc.clearSystemAccountCache()
			bc.clearWitnessBlockCache()
			bc.clearForkStatsCache()
			// SetActiveWitnesses may have mutated the in-memory atomic before
			// the failure. Its rooted write was on the now-discarded statedb
			// (never committed), so reload the atomic from the system-KV at the
			// head root — still the parent here, the state this block never
			// advanced past.
			bc.reloadActiveWitnesses(bc.HeadStateRoot())
			return
		}
		bc.cycleRewards.CommitRollback(rewardSnap)
	}()
	if err := stagePipeline.Advance(rawdb.StageHeaders, rawdb.StageBodies); err != nil {
		return err
	}

	// Enforce java-tron Manager.pushBlock's SHIELDED_TRANS_IN_BLOCK_COUNTS (1)
	// limit per block unconditionally so crafted blocks carrying multiple
	// ShieldedTransferContract transactions are rejected before execution.
	{
		shieldedTxCount := 0
		for _, tx := range block.Transactions() {
			if tx.ContractType() == corepb.Transaction_Contract_ShieldedTransferContract {
				shieldedTxCount++
				if shieldedTxCount > params.ShieldedTransInBlockCounts {
					return fmt.Errorf("block %d: %w (max %d)", block.Number(), ErrTooManyShieldedTxs, params.ShieldedTransInBlockCounts)
				}
			}
		}
	}

	// PQ1 bounds expensive post-quantum transactions independently of block
	// byte size. java-tron rejects any received block containing more than
	// 1000 transactions with at least one pq_auth_sig entry.
	if dynProps.AllowPQSignatures() {
		pqTxCount := 0
		for _, tx := range block.Proto().GetTransactions() {
			if len(tx.GetPqAuthSig()) != 0 {
				pqTxCount++
				if pqTxCount > 1000 {
					return fmt.Errorf("post-quantum transaction count exceeds 1000")
				}
			}
		}
	}

	// Sapling commitment-tree lifecycle: java-tron performs this pair for
	// every block, including all pre-activation transparent blocks. That makes
	// MerkleTreeIndexStore dense from genesis. The previous activation gate
	// omitted tens of millions of index rows and could not compare equal.
	shieldedRequired := shouldRequireShieldedBackend(dynProps, block)
	shieldedMerkleAvailable := zksnark.Available()
	if !shieldedMerkleAvailable && shieldedRequired {
		return fmt.Errorf("shielded merkle tree backend unavailable: %w", zksnark.ErrPedersenUnimplemented)
	}
	if shieldedMerkleAvailable {
		if err := zksnark.NewMerkleContainer(statedb).ResetCurrent(); err != nil {
			return fmt.Errorf("reset shielded merkle tree: %w", err)
		}
	}

	// Capture old-head timestamp BEFORE ProcessBlock; needed by ApplyBlockStatistics
	// to compute slot offset against the chain head as it stood pre-insert
	// (matches java-tron StatisticManager.applyBlock semantics).
	previousHeadTimestamp := current.Timestamp()
	// state_flag is 1 iff the previous applied block triggered maintenance.
	// java-tron's `lastHeadBlockIsMaintenance` reads this flag; recomputing
	// it from `previousHeadTimestamp >= NextMaintenanceTime` would always
	// be false (NextMaintenanceTime was just advanced past the prev block)
	// and miss the +MAINTENANCE_SKIP_SLOTS adjustment, over-counting
	// totalMissed once per maintenance cycle.
	prevIsMaintenance := dynProps.StateFlag() == 1

	// Process block (execute transactions, pay reward — does not commit).
	// Mutable state writes go through StateDB typed stores; bc.buffer is still
	// passed for non-rooted chain/runtime data visible during execution (TAPOS,
	// genesis witness metadata, and similar compatibility reads).
	rawBlockRoot := block.RawAccountStateRoot()
	// Match java-tron's AccountStateCallBack.preExecute: account-state-root
	// generation and validation are controlled by proposal parameter #25, not
	// by whether an individual producer put a root in the block header. Mainnet
	// contains isolated pre-activation headers with this field populated; Java
	// nodes ignore them while the dynamic property is disabled.
	accountStateRootEnabled := dynProps.AllowAccountStateRoot()
	var txInfos []*corepb.TransactionInfo
	var javaAccountStateRoot tcommon.Hash
	var err error
	energyLimitForkBlockNum := bc.config.EnergyLimitForkBlockNum()
	var standbyPaySet *standbyWitnessPaySet
	standbyWitnessVersion := statedb.StandbyWitnessVersion()
	if dynProps.ChangeDelegation() && dynProps.Witness127PayPerBlock() > 0 {
		standbyPaySet = bc.cachedStandbyPaySet(statedb, dynProps.CurrentCycleNumber(), dynProps.ConsensusLogicOptimization())
	}
	rewardAcctAddrs := bc.rewardAccountAddresses(block.WitnessAddress(), standbyPaySet)
	bc.preloadRewardAccounts(statedb, rewardAcctAddrs)
	defer func() {
		if retErr != nil && len(rewardAcctAddrs) > 0 {
			bc.clearRewardAccountCache()
		}
	}()
	suppressJournalState := bc.archiveJournal != nil && bc.replaySuppressJournalStateThrough > 0 && block.Number() <= bc.replaySuppressJournalStateThrough
	suppressJournalCallTrace := bc.archiveJournal != nil && bc.replaySuppressJournalCallTraceThrough > 0 && block.Number() <= bc.replaySuppressJournalCallTraceThrough

	var domainChangeStage *state.DomainChangeStage
	if historyEnabled && !suppressJournalState {
		var stageWriter ethdb.KeyValueWriter = bc.buffer
		if bc.archiveJournal != nil {
			stageWriter = state.NewArchiveJournalCaptureWriter(block.Number())
		}
		plan.singlePassDomainStage = true
		domainChangeStage, err = plan.BeginDomainChangeStage(stageWriter)
		if err != nil {
			return fmt.Errorf("begin domain change stage: %w", err)
		}
	}
	if balanceTraceEnabled {
		statedb.BeginBalanceTrace(int64(block.Number()), block.Hash().Bytes(), block.Timestamp())
	}
	precheckSlots := plan.txDupPrecheck
	precheckGen := plan.txDupPrecheckGen
	precheckCursor := 0
	deferTxLookup := plan.deferTransactionLookup
	processorOptions := processBlockOptions{
		canonicalStorageReadScope:      true,
		saveInternalTx:                 bc.saveInternalTx,
		saveFeaturedInternalTx:         bc.saveFeaturedInternalTx,
		saveCancelAllUnfreezeV2Details: bc.saveCancelAllUnfreezeV2Details,
		storageLearner:                 plan.readAhead,
		cycleRewards:                   bc.cycleRewards,
		oldRewardVICache:               bc.oldRewardVICache,
		txExists: func(tx *types.Transaction) (bool, error) {
			var slot *txDupPrecheckSlot
			if precheckCursor < len(precheckSlots) {
				slot = &precheckSlots[precheckCursor]
				precheckCursor++
			}
			return bc.hasTransactionForTxBeforeWithPrecheck(tx, block.Number(), deferTxLookup, precheckGen, slot)
		},
	}
	var callTraceBlockCollector *calltrace.BlockCollector
	if bc.config != nil && bc.config.CallTracesEnabled && !suppressJournalCallTrace {
		callTraceBlockCollector = new(calltrace.BlockCollector)
		processorOptions.callTraceCollector = callTraceBlockCollector
	}
	processorTiming := processBlockTiming{}
	processorOptions.timing = &processorTiming
	blockHashMemo := plan.blockHashMemo
	if blockHashMemo == nil {
		blockHashMemo = &vmBlockHashMemo{}
	}
	blockHashMemo.prepareBlock(block.Number(), block.ParentHash())
	plan.taposRing.prepareBlock(block.Number(), block.ParentHash())
	vmStore := bc.vmKVWithExecutionCaches(bc.buffer, blockHashMemo, plan.taposRing)
	if accountStateRootEnabled {
		parentRoot := current.AccountStateRoot()
		txInfos, javaAccountStateRoot, err = processBlockWithOptions(statedb, dynProps, block, vmStore, bc.ActiveWitnesses(), bc.GenesisTimestamp(), energyLimitForkBlockNum, bc.engine != nil, bc.effectiveGenesisHash(), &parentRoot, standbyPaySet, domainChangeStage, bc.versionPassCache, plan.txInfoBatch, true, -1, nil, processorOptions)
	} else {
		txInfos, _, err = processBlockWithOptions(statedb, dynProps, block, vmStore, bc.ActiveWitnesses(), bc.GenesisTimestamp(), energyLimitForkBlockNum, bc.engine != nil, bc.effectiveGenesisHash(), nil, standbyPaySet, domainChangeStage, bc.versionPassCache, plan.txInfoBatch, true, -1, nil, processorOptions)
	}
	if statedb.StandbyWitnessVersion() != standbyWitnessVersion {
		// The reward path rebuilt from the post-transaction witness view. Drop
		// the chain-level copy so the next block starts with that same view,
		// including when each InsertBlock owns a fresh StateDB instance.
		bc.invalidateStandbyPayCache()
	}
	if err != nil {
		return fmt.Errorf("process block: %w", err)
	}
	stats.TransactionExecute = processorTiming.Transactions
	stats.AccountStateRoot = processorTiming.AccountStateRoot
	stats.AdaptiveEnergy = processorTiming.AdaptiveEnergy
	stats.Rewards = processorTiming.Rewards
	stats.EnergyUsageTotal = transactionInfosEnergyUsageTotal(txInfos)
	stats.VMTransactions = processorTiming.VMTransactions
	stats.NativeTransactions = processorTiming.NativeTransactions
	stats.VMExecution = processorTiming.VMExecution
	stats.VMRawEnergyUsage = processorTiming.VMRawEnergyUsage

	// Promote CURRENT_TREE to LAST_TREE + index by root + blockNum after
	// every block, matching java-tron Manager.processBlock. This keeps the
	// MerkleTreeIndexStore-equivalent dense for wallet/voucher lookups even
	// across blocks that do not append receive commitments.
	// Mirrors java-tron Manager.processBlock → MerkleContainer.saveCurrentMerkleTreeAsBestMerkleTree.
	//
	if shieldedMerkleAvailable {
		phaseStart := time.Now()
		if err := zksnark.NewMerkleContainer(statedb).SaveCurrentAsBest(int64(block.Number())); err != nil {
			return fmt.Errorf("save shielded merkle tree: %w", err)
		}
		stats.ShieldedFinalize = time.Since(phaseStart)
	}

	// Drain the in-memory witness deltas (VoteCount from VoteWitness /
	// UnfreezeBalance / contract URL changes) into bc.buffer BEFORE
	// ApplyBlockStatistics. ApplyBlockStatistics reads the witness record
	// from the buffer to bump TotalProduced/TotalMissed, then writes it
	// back — so the merge order here ensures both the actuator-driven
	// VoteCount and the consensus-driven counter updates land together
	// instead of one overwriting the other. (D-2.c root-cause fix.)
	phaseStart := time.Now()
	statedb.FlushWitnesses()
	stats.WitnessFlush = time.Since(phaseStart)

	// Match java-tron Manager.java:2254-2256 (`getNextMaintenanceTime() <= block.getTimeStamp()`):
	// do not gate on NextMaintenanceTime() > 0 so deterministic private/exported
	// chains seeded with next_maintenance_time=0 still trigger Block #1 boundary
	// advancement identically to java-tron.
	atBoundary := block.Timestamp() >= dynProps.NextMaintenanceTime()
	// Process expired proposals BEFORE ApplyBlockStatistics, matching java-tron
	// Manager.processBlock order (proposalController.processProposals() at
	// Manager.java:1921 before consensus.applyBlock() -> statisticManager.applyBlock()
	// -> maintenanceManager.applyBlock()). Block #1 has no proposals and skips
	// doMaintenance.
	if atBoundary && block.Number() != 1 {
		if err := ProcessProposals(bc.buffer, statedb, dynProps, bc.ActiveWitnesses(), dynProps.NextMaintenanceTime(), bc.forkControllerForState(statedb), bc.proposalCache, bc.effectiveGenesisHash()); err != nil {
			return fmt.Errorf("process proposals: %w", err)
		}
		// ProcessProposals may have recorded terminal marks against state
		// that this block's apply could still abandon on a later error.
		// Drop them if so (handled by the deferred reset below).
		maintenanceProcessed = true
	}

	// Update witness production counters + BLOCK_FILLED_SLOTS rolling window
	// (mirrors java-tron StatisticManager.applyBlock). The per-witness
	// counter writes go through bc.buffer so switchFork can rewind them on
	// reorgs (slice 1 of the fork-rewind fix). The BLOCK_FILLED_SLOTS ring is
	// updated on dynProps in-memory and, like every other consensus dynamic
	// property, lands in the rooted SystemDynamicProperty KV via
	// dynProps.FlushRooted below (before state Commit) — so it enters the
	// internal full-state root and rewinds with it on reorgs. This supersedes
	// the old fork-rewind "slice 2 / move the writer onto bc.buffer" plan
	// (docs/superpowers/specs/2026-04-30-fork-rewind-fix-design.md): the rooted
	// refactor rewinds these keys via the state root, not a buffer layer.
	phaseStart = time.Now()
	dpos.ApplyBlockStatistics(statedb, dynProps, block, previousHeadTimestamp,
		bc.ActiveWitnesses(), bc.GenesisTimestamp(), prevIsMaintenance)
	stats.BlockStatistics = time.Since(phaseStart)
	stats.mark(&stats.Execute)
	if err := stagePipeline.Advance(rawdb.StageExecution); err != nil {
		return err
	}

	// Run maintenance if at boundary (before commit so allowances are included).
	// Capture next_maintenance_time BEFORE maintenance advances it so PBFT
	// BLOCK PREPREPARE uses the outgoing epoch on maintenance blocks != #1
	// (matching java-tron MaintenanceManager.applyBlock lines 61-82).
	preMaintNextMaint := dynProps.NextMaintenanceTime()
	wasMaintenanceBlock := false
	var maintOldWitnesses, maintNewWitnesses []tcommon.Address
	var pendingActiveWitnesses, pendingPrevWitnesses []tcommon.Address
	var hasPendingActive, hasPendingPrev bool
	if atBoundary {
		// java-tron parity (MaintenanceManager.applyBlock lines 62-75): when
		// the first block crosses the genesis-seeded boundary, advance
		// next_maintenance_time but skip doMaintenance entirely. Block #1
		// must NOT pay legacy standby allowance, rotate the active set, run
		// proposal processing, or accumulate cycle 0 VI — Nile's deployed
		// chain depends on the GR set staying intact through block #1 and
		// the first real maintenance running on block #2+ at the advanced
		// grid. The state flag is still set per `flag` so the next block's
		// missed-slot math sees this as a maintenance block.
		if block.Number() == 1 {
			interval := dynProps.MaintenanceTimeInterval()
			nextMaint := dpos.CalcNextMaintenanceTime(block.Timestamp(), dynProps.NextMaintenanceTime(), interval)
			dynProps.SetNextMaintenanceTime(nextMaint)
			wasMaintenanceBlock = true
		} else {
			if bc.asyncCommit {
				bc.WaitForCommitSettled()
				if errPtr := bc.commitErr.Load(); errPtr != nil {
					return fmt.Errorf("async commit failed before maintenance at block %d: %w", block.Number(), *errPtr)
				}
			}
			maintStart := time.Now()
			maintCycleBefore := dynProps.CurrentCycleNumber()
			prevWitnesses := bc.ActiveWitnesses()
			bc.loadWitnessesIntoState(statedb)
			adapter := &chainHeaderAdapter{
				statedb:          statedb,
				dynProps:         dynProps,
				genesisWitnesses: bc.genesisWitnesses,
			}
			allWitnesses := bc.gatherWitnessVotes(statedb)
			if err := statedb.Error(); err != nil {
				return fmt.Errorf("load witnesses before maintenance at block %d: %w", block.Number(), err)
			}
			if err := dpos.TryRemoveThePowerOfTheGr(adapter, allWitnesses); err != nil {
				return fmt.Errorf("remove power of gr at block %d: %w", block.Number(), err)
			}
			if err := statedb.Error(); err != nil {
				return fmt.Errorf("state error during tryRemoveThePowerOfTheGr at block %d: %w", block.Number(), err)
			}
			// tryRemoveThePowerOfTheGr mutates witness VoteCount before the
			// java-tron reward-VI step. The earlier FlushWitnesses ran before
			// maintenance, so drain this mutation now.
			statedb.FlushWitnesses()

			// java-tron accumulates reward VI before VotesStore old/new deltas
			// are folded into WitnessStore, then snapshots cycle vote counts
			// after those deltas are applied.
			if bc.cycleRewards != nil {
				if err := bc.cycleRewards.FlushCycleToState(statedb, dynProps.CurrentCycleNumber()); err != nil {
					return fmt.Errorf("flush current-cycle rewards: %w", err)
				}
			}
			applyRewardVI(bc.buffer, statedb, dynProps)
			hasPendingVotes, err := applyPendingVotes(statedb)
			if err != nil {
				return fmt.Errorf("apply pending votes: %w", err)
			}
			statedb.FlushWitnesses()
			maintNewWitnesses = bc.ActiveWitnesses()
			if hasPendingVotes {
				allWitnesses = bc.gatherWitnessVotes(statedb)

				sortOpt := dynProps.ConsensusLogicOptimization()
				sorted := dpos.SortWitnessesByVotesWithOptimization(allWitnesses, sortOpt)
				if !dynProps.ChangeDelegation() {
					dpos.DistributeLegacyStandby(adapter, sorted)
				}
				newActive := dpos.SelectActiveWitnessesWithOptimization(allWitnesses, sortOpt)
				// java-tron MaintenanceManager flips is_jobs after reward
				// distribution, before the active set is swapped — bc.ActiveWitnesses()
				// still holds the outgoing set here.
				flipWitnessIsJobs(statedb, bc.ActiveWitnesses(), newActive)
				if bc.witnessSetObserver != nil {
					maintOldWitnesses = maintNewWitnesses
				}
				prevForDB := append([]tcommon.Address(nil), maintNewWitnesses...)
				if err := statedb.WriteActiveWitnesses(newActive); err != nil {
					return err
				}
				pendingActiveWitnesses = newActive
				hasPendingActive = true
				if len(prevForDB) > 0 {
					pendingPrevWitnesses = prevForDB
					hasPendingPrev = true
					if bc.buffer != nil {
						_ = rawdb.WritePreviousShuffledWitnesses(bc.buffer, prevForDB)
					}
				}
				maintNewWitnesses = newActive
			} else if len(maintNewWitnesses) > 0 {
				// No votes changed at this maintenance boundary, yet a new epoch
				// begins: rotate active -> previous so retired SRs from prior
				// cycles cannot remain valid indefinitely.
				prevCopy := append([]tcommon.Address(nil), maintNewWitnesses...)
				pendingPrevWitnesses = prevCopy
				hasPendingPrev = true
				if bc.buffer != nil {
					_ = rawdb.WritePreviousShuffledWitnesses(bc.buffer, prevCopy)
				}
			}

			applyRewardCycleSnapshot(bc.buffer, statedb, dynProps)
			nextMaint := dpos.CalcNextMaintenanceTime(block.Timestamp(), dynProps.NextMaintenanceTime(), dynProps.MaintenanceTimeInterval())
			dynProps.SetNextMaintenanceTime(nextMaint)
			bc.invalidateStandbyPayCache()
			wasMaintenanceBlock = true
			// Defer maintenance logging until applyBlock returns nil (after state
			// root validation; synchronous on single-block gossip/producer paths,
			// or after async commit handoff during bulk sync).
			maintLogPending = true
			maintLogCycle = maintCycleBefore
			maintLogWitnesses = len(maintNewWitnesses)
			maintLogChanged = countWitnessSetDelta(prevWitnesses, maintNewWitnesses)
			maintLogElapsed = time.Since(maintStart)
		}
	}
	// Record whether this block triggered maintenance; the next block will
	// read this via `dynProps.StateFlag()` to decide whether to add the
	// MAINTENANCE_SKIP_SLOTS offset when computing missed slots. java-tron
	// sets the state flag from `flag` regardless of blockNum (line 76), so
	// a block-#1 boundary still flips the flag even though doMaintenance is
	// skipped.
	effectiveActive := bc.ActiveWitnesses()
	if hasPendingActive {
		effectiveActive = pendingActiveWitnesses
	}
	if wasMaintenanceBlock {
		dynProps.SetStateFlag(1)
		// java Manager.processBlock calls forkController.reset() BEFORE
		// updateDynamicProperties, so reset's pass() check reads the PREVIOUS
		// block's timestamp (latest_block_header_timestamp is updated to this
		// block only at line 1159 below). Passing block.Timestamp() here used the
		// CURRENT block's time, so at the maintenance boundary that first crosses
		// a version's aligned hard-fork time, gtron KEPT a vote bitmap java CLEARS
		// (pass(currentTs)=true vs pass(prevTs)=false) — a ~1-cycle pass(version)
		// divergence at activation boundaries (e.g. exchange's pass(33)).
		bc.forkControllerForState(statedb).ResetAtBlock(
			dynProps.LatestBlockHeaderNumber(),
			dynProps.LatestBlockHeaderTimestamp(),
			dynProps.MaintenanceTimeInterval(),
			len(effectiveActive),
		)
	} else {
		dynProps.SetStateFlag(0)
	}
	stats.mark(&stats.Maintenance)

	// Java validates a populated header root only while proposal parameter #25
	// is enabled. A producer-supplied root before activation is consensus-opaque.
	if accountStateRootEnabled {
		if err := defaultStateRootAdapter.ValidateJavaAccountStateRootBytes(rawBlockRoot, javaAccountStateRoot); err != nil {
			return err
		}
	}

	// Update dynamic properties and fork-vote state before Commit. Non-derived
	// dynamic properties and fork votes enter the full internal state root;
	// head-pointer DP keys plus replay-derived TAPOS/metric rows are staged
	// into the active buffer below and intentionally stay outside the root.
	dynProps.SetLatestBlockHeaderNumber(int64(block.Number()))
	dynProps.SetLatestBlockHeaderTimestamp(block.Timestamp())
	dynProps.SetLatestBlockHeaderHash(block.Hash())
	bc.updateSolidifiedBlockWithWitnesses(statedb, block.WitnessAddress(), int64(block.Number()), dynProps, effectiveActive)
	if updatedVer, prevVer, activated := bc.updateForkWithWitnesses(statedb, block, dynProps, effectiveActive); activated {
		forkLogPending = true
		forkLogVersion = updatedVer
		forkLogPrev = prevVer
	}
	if err := rawdb.WriteTaposRef(bc.buffer, block.Number(), block.Hash()); err != nil {
		return fmt.Errorf("stage tapos ref: %w", err)
	}
	// Stage the block body alongside the TAPOS row so BLOCKHASH lookups from
	// the NEXT blocks of an insert range resolve through the buffer. The
	// durable b-<num> row is written by writeBlockMetadataBatch, but under
	// async commit that batch runs on the commit worker, so block N+1's
	// execution raced it and read blockhash(N) as 0 while java-tron always
	// serves the parent hash — Nile 10,552,292 stalled exactly here (OneSwap
	// derives limit-order ids from blockhash(block.number-1) ^ tx.origin, so
	// the zero hash silently diverged the order book at placement). Layered
	// staging keeps the row fork-rewindable, like the TAPOS ref above. Normal
	// imports keep one immutable encoding for the durable metadata tail as well:
	// the buffer takes a read-only alias instead of copying it, and neither side
	// mutates it. Offline stored replay already has the body durably preserved and
	// stages only the indexes needed by subsequent execution.
	blockData, err := block.MarshalReusable()
	if err != nil {
		return fmt.Errorf("marshal staged block body: %w", err)
	}
	if err := rawdb.WriteBlockEncoded(bc.buffer, block, blockData); err != nil {
		return fmt.Errorf("stage block body: %w", err)
	}
	if n := len(block.Transactions()); n > 0 {
		count := rawdb.ReadTotalTransactionCount(bc.buffer)
		rawdb.WriteTotalTransactionCount(bc.buffer, count+int64(n))
	}
	// Unify the async-commit predicate ONCE before deferring any block-final
	// work (CallTraces, state-domain history, etc.) so maintenance blocks that
	// rotate active witnesses never collect deferred work and then fall through
	// to the synchronous commit tail without publishing it. Unchanged-set
	// maintenance rotations (hasPendingPrev only) stay on the async commit path
	// and publish previousActiveWitnesses atomically with head promotion.
	asyncCommitPath := bc.asyncCommit && plan.commit != nil && !plan.forceSync && !hasPendingActive
	var deferredCallTrace *rawdb.CallTraceBlockRecord
	var syncCallTrace *rawdb.CallTraceBlockRecord
	if callTraceBlockCollector != nil {
		rawCallTrace := callTraceBlockCollector.TakeRawRecord()
		// Keep fork-switch CallTraces synchronous so any staging error aborts
		// cleanly before commitAsync and triggers restoreOldBranch.
		if asyncCommitPath && !plan.isForkSwitch {
			deferredCallTrace = rawCallTrace
		} else if bc.archiveJournal != nil {
			if asyncCommitPath {
				// Fork-switch on async commit: pre-validate CallTrace beginTxNum
				// synchronously so any error aborts before commitAsync, then hand
				// off to the async commit worker to attach alongside StateFrame.
				if plan.txRange == nil {
					if _, err := bc.resolveCallTraceBeginTxNumForJournal(rawCallTrace.BlockNum); err != nil {
						return fmt.Errorf("resolve calltrace begin txNum block %d: %w", rawCallTrace.BlockNum, err)
					}
				}
				deferredCallTrace = rawCallTrace
			} else {
				syncCallTrace = rawCallTrace
			}
		} else {
			if err := bc.stageCallTrace(bc.buffer, rawCallTrace, block.Hash()); err != nil {
				return err
			}
		}
	}

	// Stage non-derived dynamic properties into the system account's KV BEFORE
	// Commit so they enter the internal full-state root (and thus rewind with it).
	if err := dynProps.FlushRooted(statedb); err != nil {
		return fmt.Errorf("flush rooted dynamic properties: %w", err)
	}
	var deferredHist *deferredHistoryFlush
	historyHandedOff := false
	defer func() {
		if !historyHandedOff && deferredHist != nil && deferredHist.release != nil {
			deferredHist.release()
		}
	}()
	if bc.archiveJournal != nil {
		if asyncCommitPath {
			if domainChangeStage != nil {
				changes, pubCfg, releaseArena, ok, collectErr := domainChangeStage.CollectFinal()
				if collectErr != nil {
					return fmt.Errorf("collect block-final domain changes: %w", collectErr)
				}
				if !ok {
					return fmt.Errorf("collect block-final domain changes: archive journal stage cannot use custom publisher")
				}
				deferredHist = &deferredHistoryFlush{
					txRange:    plan.txRange,
					changes:    changes,
					cfg:        pubCfg,
					release:    releaseArena,
					hasChanges: len(changes) > 0,
				}
			}
		} else {
			var (
				changes      []*rawdb.StateDomainChange
				releaseArena func()
				stateRange   *rawdb.StateTxRange
			)
			if domainChangeStage != nil {
				var ok bool
				changes, _, releaseArena, ok, err = domainChangeStage.CollectFinal()
				if err != nil {
					return fmt.Errorf("collect block-final domain changes: %w", err)
				}
				if !ok {
					return fmt.Errorf("collect block-final domain changes: archive journal stage cannot use custom publisher")
				}
				if releaseArena != nil {
					defer releaseArena()
				}
				stateRange = plan.txRange
			}
			if stateRange != nil || syncCallTrace != nil {
				layerHist, err := buildLayerHistoryData(block, stateRange, changes, syncCallTrace, bc.resolveCallTraceBeginTxNumForJournal)
				if err != nil {
					return fmt.Errorf("encode archive journal block %d: %w", block.Number(), err)
				}
				if err := bc.buffer.SetActiveHistoryData(layerHist); err != nil {
					return fmt.Errorf("attach layer history block %d: %w", block.Number(), err)
				}
			}
		}
	} else if domainChangeStage != nil {
		deferrable := false
		if asyncCommitPath {
			changes, pubCfg, releaseArena, ok, collectErr := domainChangeStage.CollectFinal()
			if collectErr != nil {
				return fmt.Errorf("collect block-final domain changes: %w", collectErr)
			}
			if ok {
				deferrable = true
				deferredHist = &deferredHistoryFlush{
					txRange:    plan.txRange,
					changes:    changes,
					cfg:        pubCfg,
					release:    releaseArena,
					hasChanges: len(changes) > 0,
				}
			}
		}
		if !deferrable {
			if err := domainChangeStage.FlushFinal(); err != nil {
				return fmt.Errorf("flush block-final domain changes: %w", err)
			}
		}
	}
	var balanceTraceData *blockBalanceTraceData
	if balanceTraceEnabled {
		trace, accountBalances := statedb.FinishBalanceTrace()
		if trace != nil {
			balanceTraceData = &blockBalanceTraceData{
				trace:           trace,
				accountBalances: accountBalances,
			}
		}
	}

	// dynProps is now finalized for this block. Carry it forward so the next
	// block in an async range threads it directly (decision-b) instead of
	// reading the lazily-published dynPropsCache.
	plan.finalDynProps = dynProps

	// Commit state (includes both tx execution and maintenance changes).
	commitOpts := bc.stateCommitOptions(block, wasMaintenanceBlock)

	// Async commit: hand the fold + ordered publish tail to the serial commit
	// worker so it overlaps the next block's execution. The foreground has
	// finished every shared step (exec, maintenance, rooted-DP flush, TAPOS/tx
	// count) and the latest-domain rows are written into the in-memory scope;
	// only the commitment fold and the publish tail remain, and they are
	// severable (see commitAsync).
	//
	// Gated on plan.commit != nil — i.e. the shared-commit RANGE path
	// (InsertBlocks / fork re-apply), which reuses one executor so the previous
	// block's finalized dynProps can be threaded forward (decision-b). The
	// single-block path (producer, gossip, restart) builds a fresh executor per
	// block with no DP to thread, and is out of the async scope (bulk sync only);
	// it falls through to the synchronous commit below. With async off this guard
	// is skipped entirely and the synchronous commit runs unchanged —
	// byte-identical.
	pbftBlockEpoch := preMaintNextMaint
	if block.Number() == 1 {
		pbftBlockEpoch = dynProps.NextMaintenanceTime()
	}
	pbftMaintEpoch := dynProps.NextMaintenanceTime()

	if asyncCommitPath {
		// The worker owns the commitment fold and publish tail. It combines
		// those durations with the foreground snapshot and publishes exactly
		// once after both halves complete; the foreground defer must not expose
		// a partial per-block sample.
		applyStatsDeferred = true
		historyHandedOff = true
		return bc.commitAsync(&published, block, blockData, plan, statedb, dynProps, &stats, commitOpts, wasMaintenanceBlock, maintOldWitnesses, maintNewWitnesses, hasPendingPrev, pendingPrevWitnesses, pbftBlockEpoch, pbftMaintEpoch, rewardAcctAddrs, txInfos, balanceTraceData, deferredHist, deferredCallTrace)
	}

	// Preserve deep-pipeline durability checks on a shared range writer even
	// when a witness-rotating maintenance block falls back to synchronous commit.
	if plan.commit != nil && !plan.forceSync && bc.pipelinedCommit() {
		commitOpts.DeepAsync = true
	}
	commitResult, err := plan.CommitState(block, commitOpts)
	if err != nil {
		return err
	}
	newRoot := commitResult.Root
	stats.StateCommitDetail = commitResult.Stats
	bc.updateSystemAccountCache(statedb)
	bc.updateRewardAccountCache(statedb, rewardAcctAddrs)

	stats.mark(&stats.StateCommit)

	// Mirror the derived runtime DP keys to the flat dp- store. dynProps.Flush
	// writes ONLY the four derived keys (latest_block_header_number/timestamp/
	// hash and latest_solidified_block_num) for startup, crash recovery, and
	// diagnostic point reads. Every non-derived DP key — block_filled_slots,
	// burn_trx_amount, total_create_witness_cost, maintenance-touched keys, etc.
	// — was already staged into the rooted SystemDynamicProperty KV by
	// FlushRooted above.
	dynProps.Flush(bc.buffer)
	if bc.cycleRewards != nil {
		if err := bc.cycleRewards.Write(bc.buffer); err != nil {
			return fmt.Errorf("stage cycle reward pending accumulator: %w", err)
		}
	}

	stats.mark(&stats.DPUpdate)

	// Record this block in the TAPOS recent-block ring so future txs can
	// reference it. java-tron's Manager.updateRecentBlock runs unconditionally
	// at the head of pushBlockInner; doing it here (after the block is fully
	// committed) preserves the same observable ordering: the next block's
	// txs see this block's slot, and a fork-rewind that discards this block
	// will write a different value into the same slot when the alternate
	// branch's block #N applies — overwrite, not delete, matches java's
	// ring semantics.
	// Stage canonical progress into the active buffer layer BEFORE writing
	// durable block metadata so a writeBlockMetadataBatch failure can discard
	// the active buffer layer cleanly and a stage error never leaves durable
	// metadata orphaned ahead of staged progress.
	if err := stagePipeline.Advance(rawdb.StageFinish); err != nil {
		return err
	}
	if bc.loadUnfrozenTxIndex() == nil {
		if err := plan.AdvanceTransactionLookupStage(bc.buffer, bc.buffer, block); err != nil {
			return err
		}
	}
	if historyEnabled && bc.archiveJournal == nil {
		if err := plan.AdvanceStateHistoryIndexStage(bc.buffer, bc.buffer, block); err != nil {
			return err
		}
	}

	persistDetail, err := bc.writeBlockMetadataBatch(block, blockData, newRoot, txInfos, balanceTraceData, !plan.deferTransactionLookup)
	if err != nil {
		return err
	}
	stats.PersistDetail.Add(persistDetail)
	// The block body and TAPOS row above are intentionally retained in the
	// buffer overlay for in-range BLOCKHASH/TAPOS reads and fork rewind. The
	// metadata batch just made their identical disk rows durable, so mark them
	// to avoid writing the same bytes again when a solidified layer flushes.
	if err := bc.buffer.MarkActiveWritesDurable(blockMetadataOverlayKeys(block)...); err != nil {
		return fmt.Errorf("mark durable block metadata overlay writes: %w", err)
	}
	rawdb.WriteHeadBlockHash(bc.buffer, block.Hash())

	publishCopy := dynPropsTransferred || (bc.asyncCommit && !plan.forceSync) || (plan != nil && plan.commit != nil)
	publishedDynProps := dynProps
	if publishCopy {
		// canonicalRangeExecutor retains plan.finalDynProps (= dynProps) in
		// e.lastDynProps across range blocks (and deferred CommitSnapshot may
		// still run on return), so publish an independent pooled copy into
		// dynPropsCache instead of aliasing the mutable range-owned object.
		publishedDynProps = bc.copyDynPropsForCommit(dynProps)
	}
	// Promote the buffer layer to the layered stack. Slice 1 introduced the
	// layered stack; slice 2 adds the flush-at-solidified policy below.
	if !plan.isForkSwitch {
		bc.beginHeadStateTransition()
	}
	bc.buffer.CommitBlock()
	published = true
	bc.recentTxBloom.AddBlock(block.Number(), block.Transactions())
	if idx := bc.loadUnfrozenTxIndex(); idx != nil {
		idx.AddBlock(block.Number(), block.Transactions())
	} else if plan.deferTransactionLookup {
		bc.pendingTxIndex.AddBlock(block.Number(), block.Transactions())
	} else {
		bc.noteNonDeferredTxLookupBlock(block.Number())
		bc.pendingTxIndex.BumpPruneGeneration()
	}
	bc.permUpdatedOwners.RecordBlock(block.Number(), block.Transactions())
	bc.invalidateReadAheadForBlock(block.Number(), block.Transactions(), plan.commit != nil)
	// Publish the new head, dynProps, and any rotated active/previous witness
	// lists inside the same HeadStateSeq transition so concurrent readers
	// (Producer.tryProduceBlock, PBFT, RPC) never observe torn (head, DP,
	// activeWitnesses) triples across a maintenance boundary.
	if hasPendingPrev {
		bc.previousActiveWitnesses.Store(pendingPrevWitnesses)
	}
	if hasPendingActive {
		bc.activeWitnesses.Store(pendingActiveWitnesses)
	}
	bc.currentBlock.Store(block)
	bc.lastInsertNano.Store(time.Now().UnixNano())

	if publishCopy {
		bc.storeReusableDynPropsCache(publishedDynProps)
	} else {
		bc.storeDynPropsCache(publishedDynProps)
	}
	if !plan.isForkSwitch {
		bc.advanceSolidifiedFloor(dynProps.LatestSolidifiedBlockNum(), block.Number())
		bc.endHeadStateTransition()
		bc.updateKhaosWindow(block.Number(), dynProps.LatestSolidifiedBlockNum())
	}
	stats.mark(&stats.Persist)

	if !bc.suppressReplayHooks {
		bc.dispatchBlockHooks(deferredBlockHookEvent{
			block:             block,
			wasMaintenance:    wasMaintenanceBlock,
			maintOldWitnesses: maintOldWitnesses,
			maintNewWitnesses: maintNewWitnesses,
			pbftBlockEpoch:    pbftBlockEpoch,
			pbftMaintEpoch:    pbftMaintEpoch,
			isForkSwitch:      plan.isForkSwitch,
		})
	}
	stats.mark(&stats.Hooks)
	bc.archiveHead.Store(block)

	// Hand every layer at or below the new solidified-block number to the
	// async flusher. During switchFork, defer postFlush until the entire new
	// branch succeeds so a mid-reorg failure never flushes partial new-branch
	// layers before restoreOldBranch can discard them in memory.
	if !plan.isForkSwitch {
		cutoff := dynProps.LatestSolidifiedBlockNum()
		if nc, ok := bc.buffer.NewestCommittedNumber(); ok && int64(nc) < cutoff {
			cutoff = int64(nc)
		}
		if err := plan.FlushLatestUpTo(cutoff); err != nil {
			failure := fmt.Errorf("committed block %d storage flush failed: %w", block.Number(), err)
			bc.flushErr.CompareAndSwap(nil, &failure)
			return failure
		}
		if err := bc.postFlush(cutoff); err != nil {
			failure := fmt.Errorf("committed block %d flush scheduling failed: %w", block.Number(), err)
			bc.flushErr.CompareAndSwap(nil, &failure)
			return failure
		}
	}
	stats.mark(&stats.Persist)
	return nil
}

type stateTxRangeAllocator struct {
	enabled        bool
	parentEndTxNum uint64
}

func (bc *BlockChain) newStateTxRangeAllocator(parentBlockNum uint64) (*stateTxRangeAllocator, error) {
	if bc.config == nil || !bc.config.HistoryEnabled {
		return &stateTxRangeAllocator{}, nil
	}
	if bc.stateTxRangeSeedHook != nil {
		bc.stateTxRangeSeedHook(parentBlockNum)
	}
	if bc.archiveJournal != nil {
		parentEndTxNum, err := bc.resolveParentEndTxNumForJournal(parentBlockNum)
		if err != nil {
			return nil, fmt.Errorf("read state tx range seed at block %d: %w", parentBlockNum, err)
		}
		return &stateTxRangeAllocator{
			enabled:        true,
			parentEndTxNum: parentEndTxNum,
		}, nil
	}
	parentEndTxNum, err := snapshots.StateDomainHistoryTxNumAtBlockEnd(bc.buffer, parentBlockNum)
	if err != nil {
		return nil, fmt.Errorf("read state tx range seed at block %d: %w", parentBlockNum, err)
	}
	return &stateTxRangeAllocator{
		enabled:        true,
		parentEndTxNum: parentEndTxNum,
	}, nil
}

func (bc *BlockChain) resolveParentEndTxNumForJournal(parentBlockNum uint64) (uint64, error) {
	if parentBlockNum == 0 {
		if h, ok := bc.buffer.LayerHistoryByBlock(0); ok && h.HasState() {
			return h.EndTxNum, nil
		}
		if bc.archiveJournal != nil {
			sv, release := bc.archiveJournal.PinStateView(0)
			row, ok, err := sv.ReadStateTxRange(0)
			release()
			if err != nil {
				return 0, err
			}
			if ok && row != nil {
				return row.EndTxNum, nil
			}
		}
		return 0, nil
	}
	if h, ok := bc.buffer.LayerHistoryByBlock(parentBlockNum); ok && h.HasState() {
		return h.EndTxNum, nil
	}
	if bc.archiveJournal != nil {
		sv, release := bc.archiveJournal.PinStateView(parentBlockNum)
		row, ok, err := sv.ReadStateTxRange(parentBlockNum)
		release()
		if err != nil {
			return 0, err
		}
		if ok && row != nil {
			return row.EndTxNum, nil
		}
	}
	if snapMgr := bc.rewindSnapshotManager(); snapMgr != nil {
		if coldRow, ok, err := snapMgr.StateTxRangeForBlock(parentBlockNum); err != nil {
			return 0, err
		} else if ok && coldRow != nil {
			return coldRow.EndTxNum, nil
		}
	}
	if head, hasHead, headErr := rawdb.ReadStateCommitmentHead(bc.buffer); headErr == nil && hasHead && head.BlockNum == parentBlockNum {
		return head.TxNum, nil
	}
	return snapshots.StateDomainHistoryTxNumAtBlockEnd(bc.buffer, parentBlockNum)
}

func (a *stateTxRangeAllocator) next(block *types.Block) (*rawdb.StateTxRange, error) {
	if a == nil || !a.enabled || block == nil {
		return nil, nil
	}
	beginTxNum, endTxNum, err := rawdb.NextStateTxRange(a.parentEndTxNum, uint64(len(block.Transactions())))
	if err != nil {
		return nil, err
	}
	a.parentEndTxNum = endTxNum
	return &rawdb.StateTxRange{
		BlockNum:   block.Number(),
		BlockHash:  block.Hash(),
		BeginTxNum: beginTxNum,
		EndTxNum:   endTxNum,
	}, nil
}

// blockMetadataBatchSizeHint bounds the encoded Pebble batch representation
// before any metadata writer appends to it. Pebble's default batch starts
// small and grows geometrically; transaction receipts and balance traces made
// that growth account for roughly 4% of full-sync allocations. Values below
// are exact protobuf sizes where available, plus enough per-record room for
// every metadata key and Pebble's kind/varint framing.
func blockMetadataBatchSizeHint(block *types.Block, blockData []byte, txInfos []*corepb.TransactionInfo, balanceTrace *blockBalanceTraceData, writeTransactionLookup bool) int {
	const (
		pebbleBatchHeaderSize       = 12
		metadataRecordSizeAllowance = 96
		accountTraceValueAllowance  = 12
	)
	if block == nil {
		return 0
	}
	bodySize := len(blockData)
	if bodySize == 0 {
		bodySize = proto.Size(block.Proto())
	}
	// State root, block body plus its two indexes, and per-block
	// TransactionRet are always present.
	records := 5
	values := 32 + bodySize + 8 + 32
	blockTimestamp := int64(0)
	if len(txInfos) != 0 && txInfos[0] != nil {
		blockTimestamp = txInfos[0].BlockTimeStamp
	}
	values += proto.Size(&corepb.TransactionRet{
		BlockNumber:     int64(block.Number()),
		BlockTimeStamp:  blockTimestamp,
		Transactioninfo: txInfos,
	})
	if writeTransactionLookup {
		txCount := len(block.Proto().GetTransactions())
		records += txCount
		values += 8 * txCount
	}
	if balanceTrace != nil {
		if balanceTrace.trace != nil {
			records++
			values += proto.Size(balanceTrace.trace)
		}
		records += len(balanceTrace.accountBalances)
		// AccountTrace contains one int64 field: one tag plus at most ten
		// varint bytes. Keep one spare byte so the estimate stays a bound.
		values += accountTraceValueAllowance * len(balanceTrace.accountBalances)
	}
	hint := pebbleBatchHeaderSize + values + metadataRecordSizeAllowance*records
	if hint < 0 { // Defensive overflow fallback for malformed oversized input.
		return 0
	}
	return hint
}

func (bc *BlockChain) writeBlockMetadataBatch(block *types.Block, blockData []byte, stateRoot tcommon.Hash, txInfos []*corepb.TransactionInfo, balanceTrace *blockBalanceTraceData, writeTransactionLookup bool) (PersistStats, error) {
	writeHotTxLookup := writeTransactionLookup && bc.loadUnfrozenTxIndex() == nil && !rawdb.HasAncientTransactionIndex(bc.chaindb, block.Number())
	batch := bc.db.NewBatchWithSize(blockMetadataBatchSizeHint(block, blockData, txInfos, balanceTrace, writeHotTxLookup))
	defer batch.Close()
	// The always-present batch shape is one state-root row, three block rows
	// (body plus two indexes), and one per-block receipt row.
	stats := PersistStats{MetadataRecords: 5}
	// The root stays out-of-band so the wire block remains byte-identical to the
	// java-tron payload.
	if err := rawdb.WriteBlockStateRoot(batch, block.Hash(), stateRoot); err != nil {
		return PersistStats{}, fmt.Errorf("write block state root: %w", err)
	}
	if len(blockData) > 0 {
		if err := rawdb.WriteBlockEncoded(batch, block, blockData); err != nil {
			return PersistStats{}, fmt.Errorf("write block: %w", err)
		}
	} else if err := rawdb.WriteBlock(batch, block); err != nil {
		return PersistStats{}, fmt.Errorf("write block: %w", err)
	}

	if err := rawdb.WriteCompactTransactionInfosByBlock(batch, block.Number(), txInfos); err != nil {
		return PersistStats{}, fmt.Errorf("write block tx infos: %w", err)
	}
	if writeHotTxLookup {
		txs := block.Transactions()
		if len(txs) > 0 {
			if err := rawdb.WriteTransactionIndices(batch, txs, block.Number()); err != nil {
				return PersistStats{}, fmt.Errorf("write tx index: %w", err)
			}
			rowCount := uint64(rawdb.CountTransactionIndexRows(txs))
			stats.MetadataRecords += rowCount
			stats.TransactionLookupRows += rowCount
		}
	}
	if balanceTrace != nil {
		if balanceTrace.trace != nil {
			if err := rawdb.WriteBlockBalanceTrace(batch, int64(block.Number()), balanceTrace.trace); err != nil {
				return PersistStats{}, fmt.Errorf("write block balance trace: %w", err)
			}
			stats.MetadataRecords++
		}
		addrs := make([]tcommon.Address, 0, len(balanceTrace.accountBalances))
		for addr := range balanceTrace.accountBalances {
			addrs = append(addrs, addr)
		}
		slices.SortFunc(addrs, func(a, b tcommon.Address) int { return bytes.Compare(a[:], b[:]) })
		for _, addr := range addrs {
			if err := rawdb.WriteAccountTrace(batch, addr.Bytes(), int64(block.Number()), balanceTrace.accountBalances[addr]); err != nil {
				return PersistStats{}, fmt.Errorf("write account trace: %w", err)
			}
			stats.MetadataRecords++
			stats.TraceAccounts++
		}
	}
	stats.MetadataBytes = uint64(batch.ValueSize())
	if err := batch.Write(); err != nil {
		return PersistStats{}, fmt.Errorf("write block metadata batch: %w", err)
	}
	bc.unfrozenChainBytes.Add(stats.MetadataBytes)
	return stats, nil
}

// Capture rawdb's two index keys without duplicating its physical schema.
type blockIndexKeys [][]byte

func (k *blockIndexKeys) Put(key, _ []byte) error { *k = append(*k, bytes.Clone(key)); return nil }

func (*blockIndexKeys) Delete([]byte) error { return errors.New("unexpected block index delete") }

// blockMetadataOverlayKeys returns the buffered rows that writeBlockMetadataBatch
// persists directly. Keeping those rows in a buffer layer is necessary for
// in-range execution and reorg visibility; marking them durable later prevents
// the solidified-layer flusher from writing their identical bytes twice.
func blockMetadataOverlayKeys(block *types.Block) [][]byte {
	if block == nil {
		return nil
	}
	keys := blockIndexKeys{rawdb.BlockStorageKey(block.Number())}
	_ = rawdb.WriteBlockIndexes(&keys, block)
	return keys
}

// flushBufferUpToSolidified drains every committed buffer layer whose block
// number is <= solidified to bc.db (oldest-first), then drops those layers
// from the buffer. Higher layers remain in memory and rewindable on
// switchFork. Slice 2 of the fork-rewind fix.
//
// On a single-SR chain (and many small testnets) solidified == head, so
// every block flushes immediately. On mainnet (27 SRs) solidified lags
// head by at least 19 blocks, giving switchFork plenty of headroom.
func (bc *BlockChain) flushBufferUpToSolidified(solidified int64) error {
	if solidified <= 0 {
		return nil
	}
	return bc.buffer.FlushUpTo(uint64(solidified), bc.db)
}

// startFlushWorker spawns the background goroutine that drains flushQueue
// and runs flushBufferUpToSolidified off the chainmu critical path. Called
// once at the end of NewBlockChain — strictly after every error-returning
// step, so a constructor failure can never leak this goroutine. Close
// drives a graceful shutdown by closing the channel and joining
// flushWorkerWg.
func (bc *BlockChain) startFlushWorker() {
	bc.flushWorkerWg.Add(1)
	go func() {
		defer bc.flushWorkerWg.Done()
		timer := time.NewTimer(flushCoalesceWait)
		if !timer.Stop() {
			<-timer.C
		}
		for {
			cutoff, ok := <-bc.flushQueue
			if !ok {
				return
			}
			// A sync range can publish several monotonically cumulative
			// solidified cutoffs before this worker is scheduled. Snapshot the
			// queue depth and collapse only those already-waiting requests into
			// the highest cutoff. FlushUpTo(highest) covers every earlier cutoff
			// atomically, lets blockbuffer merge overwritten keys across the
			// newly-solidified layers, and avoids one large Pebble batch per
			// block. Bounding the drain to the initial depth prevents a steady
			// producer from starving the actual disk flush.
			// When already caught up, collect posts for one short bounded window.
			// A closed queue wakes the select immediately and is reported back so
			// the collected cutoff is flushed before the worker exits.
			var wait <-chan time.Time
			if len(bc.flushQueue) == 0 {
				timer.Reset(flushCoalesceWait)
				wait = timer.C
			}
			cutoff, pending, closed := collectFlushCutoffsWithExpedite(bc.flushQueue, cutoff, wait, bc.flushExpedite)
			if wait != nil && !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			bc.runFlushCutoffs(cutoff, pending)
			if closed {
				return
			}
		}
	}()
}

// collectFlushCutoffs folds cutoffs arriving throughout one optional bounded
// wait window plus the queue depth observed afterwards into the highest
// cumulative cutoff. wait is nil when work was already queued; tests pass a
// controllable channel to pin the delayed-arrival behaviour without sleeping.
func collectFlushCutoffs(queue <-chan uint64, cutoff uint64, wait <-chan time.Time) (uint64, int, bool) {
	return collectFlushCutoffsWithExpedite(queue, cutoff, wait, nil)
}

func collectFlushCutoffsWithExpedite(queue <-chan uint64, cutoff uint64, wait <-chan time.Time, expedite <-chan struct{}) (uint64, int, bool) {
	pending := 1
	collectionEnd := flushCollectionQueued
	expedited := false
	for wait != nil {
		select {
		case next, ok := <-queue:
			if !ok {
				flushCollectionCounters[flushCollectionClosed].Inc(1)
				return cutoff, pending, true
			}
			pending++
			if next > cutoff {
				cutoff = next
			}
		case <-expedite:
			expedited = true
			wait = nil
		case <-wait:
			collectionEnd = flushCollectionTimeout
			wait = nil
		}
	}
	for queued := len(queue); queued > 0; queued-- {
		next, ok := <-queue
		if !ok {
			flushCollectionCounters[flushCollectionClosed].Inc(1)
			return cutoff, pending, true
		}
		pending++
		if next > cutoff {
			cutoff = next
		}
	}
	if expedited {
		flushCollectionExpeditedCounter.Inc(1)
	} else {
		flushCollectionCounters[collectionEnd].Inc(1)
	}
	return cutoff, pending, false
}

// runFlushCutoff is the body of one flush iteration shared by the worker
// loop and the inline fallback. It runs the flush, records a fail-fast
// error (first one wins), and decrements the pending WaitGroup.
//
// Errors are not panicked or logged-and-swallowed here: the next applyBlock
// surfaces flushErr at its top, matching the severity of an inline error.
// We still log so operators see the failure when it happens, not only when
// the next block tries to advance.
func (bc *BlockChain) runFlushCutoff(cutoff uint64) {
	bc.runFlushCutoffs(cutoff, 1)
}

// runFlushCutoffs executes one cumulative flush on behalf of pending posted
// cutoffs. Every post owns one flushPending count, including cutoffs collapsed
// by the worker, so all counts are released only after their shared durable
// flush finishes.
func (bc *BlockChain) runFlushCutoffs(cutoff uint64, pending int) {
	defer func() {
		for ; pending > 0; pending-- {
			bc.flushPending.done()
		}
	}()
	if err := bc.flushBufferUpToSolidified(int64(cutoff)); err != nil {
		wrapped := fmt.Errorf("flush buffer up to solidified: %w", err)
		// First failure wins. A later flush attempt that also fails (e.g.
		// because the underlying store is gone) doesn't displace the
		// original — the original is the actionable signal for operators
		// and applyBlock callers.
		bc.flushErr.CompareAndSwap(nil, &wrapped)
		log.Error("Async buffer flush failed", "cutoff", cutoff, "err", err)
	} else {
		bc.clearNonDeferredTxLookupFlushed(cutoff)
	}
}

// postFlush hands the cutoff to the async worker. The non-blocking send
// is the fast path — empty channel, single sync.WaitGroup.Add(1). If the
// queue is full (worker backlog under sustained load) the call falls back
// to a synchronous flush so we never lose a cutoff.
//
// Callers hold chainmu (applyBlock only). The fail-fast check at the top
// of applyBlock catches errors raised on either path; for the inline-
// fallback path we additionally surface the error to the caller so the
// current applyBlock unwinds (same observable behaviour as the pre-async
// inline flush).
const (
	defaultBufferBackpressureSoftBytes = int64(256 << 20)
	defaultBufferBackpressureHardBytes = int64(512 << 20)
	minBufferBackpressureSoftBytes     = int64(32 << 20)
	minBufferBackpressureHardBytes     = int64(64 << 20)
	bufferBackpressureFullHeapLimit    = int64(8 << 30)
)

// BlockBufferBackpressureLimitsForHeapLimit derives soft (expedite async flush)
// and hard (bounded inline solidified flush) byte thresholds for committed
// blockbuffer layers from the process GOMEMLIMIT. High-memory hosts (>= 8 GiB
// or unconstrained) retain 256 MiB / 512 MiB; constrained heaps scale down to
// 1/32 and 1/16 of GOMEMLIMIT with 32 MiB / 64 MiB floors.
func BlockBufferBackpressureLimitsForHeapLimit(heapLimitBytes int64) (softBytes, hardBytes int64) {
	if heapLimitBytes <= 0 || heapLimitBytes == math.MaxInt64 || heapLimitBytes >= bufferBackpressureFullHeapLimit {
		return defaultBufferBackpressureSoftBytes, defaultBufferBackpressureHardBytes
	}
	soft := heapLimitBytes / 32
	if soft < minBufferBackpressureSoftBytes {
		soft = minBufferBackpressureSoftBytes
	} else if soft > defaultBufferBackpressureSoftBytes {
		soft = defaultBufferBackpressureSoftBytes
	}
	hard := heapLimitBytes / 16
	if hard < minBufferBackpressureHardBytes {
		hard = minBufferBackpressureHardBytes
	} else if hard > defaultBufferBackpressureHardBytes {
		hard = defaultBufferBackpressureHardBytes
	}
	if hard < soft*2 {
		hard = soft * 2
	}
	return soft, hard
}

// SetBufferBackpressureLimits configures the soft/hard byte thresholds for
// blockbuffer solidified-layer flush backpressure. Zero disables that tier.
// Only solidified layers (<= latest_solidified_block_num) are ever flushed,
// strictly preserving multi-SR finality and fork rewindability.
func (bc *BlockChain) SetBufferBackpressureLimits(softBytes, hardBytes int64) {
	if bc == nil {
		return
	}
	if softBytes < 0 {
		softBytes = 0
	}
	if hardBytes < 0 {
		hardBytes = 0
	}
	bc.bufferSoftBytes.Store(softBytes)
	bc.bufferHardBytes.Store(hardBytes)
	bufferBackpressureSoftLimitGauge.Update(softBytes)
	bufferBackpressureHardLimitGauge.Update(hardBytes)
}

func (bc *BlockChain) signalFlushExpedite() {
	if bc.flushExpedite == nil {
		return
	}
	select {
	case bc.flushExpedite <- struct{}{}:
	default:
	}
}

func (bc *BlockChain) advanceSolidifiedFloor(solid int64, head uint64) {
	if solid <= 0 {
		return
	}
	n := min(uint64(solid), head)
	for old := bc.durableSolidifiedFloor.Load(); old < n; old = bc.durableSolidifiedFloor.Load() {
		if bc.durableSolidifiedFloor.CompareAndSwap(old, n) {
			return
		}
	}
}

func (bc *BlockChain) settleFlush() error {
	bc.signalFlushExpedite()
	bc.WaitForFlushSettled()
	if p := bc.flushErr.Load(); p != nil {
		return fmt.Errorf("canonical flush failed: %w", *p)
	}
	return nil
}

func (bc *BlockChain) postFlush(solidified int64) error {
	if solidified <= 0 {
		if p := bc.flushErr.Load(); p != nil {
			return *p
		}
		return nil
	}
	cutoff := uint64(solidified)
	bc.flushPending.post()
	if bc.flushClosed || bc.flushQueue == nil {
		flushInlineUnavailable.Inc(1)
		bc.runFlushCutoff(cutoff)
		if errPtr := bc.flushErr.Load(); errPtr != nil {
			return *errPtr
		}
		return nil
	}
	// Byte-size backpressure over committed layers. In normal steady state
	// totalBytes < softLimit, costing one atomic load. Under heavy block bursts
	// or constrained GOMEMLIMIT:
	//  - Hard limit on solidified bytes forces a synchronous flush (strictly
	//    <= cutoff so unsolidified blocks never flush early).
	//  - Soft limit on buffered bytes wakes the flush worker out of its
	//    1920ms coalesce window immediately so solidified layers drain promptly.
	softLimit := bc.bufferSoftBytes.Load()
	hardLimit := bc.bufferHardBytes.Load()
	expedite := false
	if (softLimit > 0 || hardLimit > 0) && bc.buffer != nil {
		totalBytes := bc.buffer.BufferedLayersBytes()
		if (softLimit > 0 && totalBytes >= softLimit) || (hardLimit > 0 && totalBytes >= hardLimit) {
			solidBytes := bc.buffer.SolidifiedBufferedBytes(cutoff)
			unsolid := totalBytes - solidBytes
			if unsolid < 0 {
				unsolid = 0
			}
			bufferBackpressureUnsolidGauge.Update(unsolid)
			if hardLimit > 0 && solidBytes >= hardLimit {
				started := time.Now()
				bufferBackpressureSyncCount.Inc(1)
				bc.runFlushCutoff(cutoff)
				bufferBackpressureSyncNanos.Inc(time.Since(started).Nanoseconds())
				if errPtr := bc.flushErr.Load(); errPtr != nil {
					return *errPtr
				}
				return nil
			}
			if softLimit > 0 && solidBytes > 0 {
				expedite = true
			}
		}
	}
	select {
	case bc.flushQueue <- cutoff:
		if p := bc.flushErr.Load(); p != nil {
			return *p
		}
		if expedite {
			bufferBackpressureExpediteCount.Inc(1)
			bc.signalFlushExpedite()
		}
		return nil
	default:
		flushInlineFull.Inc(1)
		// Queue full: drop back to sync flush. runFlushCutoff balances
		// the Add(1) above via its deferred Done().
		bc.runFlushCutoff(cutoff)
		if errPtr := bc.flushErr.Load(); errPtr != nil {
			return *errPtr
		}
		return nil
	}
}

// WaitForFlushSettled blocks until every in-flight async-flush cutoff
// posted by applyBlock has finished draining to disk.
//
// Call this only when you need synchronous disk-side visibility — typically
// tests, or production observers that read bc.DB() directly (e.g. a CLI
// dump, an external indexer that opened the same Pebble store read-only,
// or a graceful-shutdown path that needs the on-disk image to reflect
// every applied block before swapping in a new database handle).
//
// Production code reading through bc.buffer / bc.DynProps() /
// bc.BufferedDPInt64() / other accessors that consult the buffer overlay
// does NOT need this — the overlay serves the latest applied state
// regardless of flush state. See the InsertBlock godoc for the precise
// return-time guarantees.
//
// Cheap to call when the queue is empty (one mutex acquire on a zero
// counter). Close drives the same drain plus a final synchronous flush,
// so a Close caller does not need to call WaitForFlushSettled first.
func (bc *BlockChain) WaitForFlushSettled() {
	bc.flushPending.wait()
}

// Close performs a graceful shutdown of the BlockChain: it drains the async
// flush worker, flushes every pending buffer layer to disk, and persists the
// head pointer. Because the head pointer, applied dynamic properties, and the
// commitment root all live in the same buffer layer and flush atomically per
// layer, the on-disk image is self-consistent at the head block after Close —
// and equally self-consistent at the last async-flushed block after a crash,
// so startup can trust the persisted head without any state rebuild.
func (bc *BlockChain) Close() error {
	// A sync InsertSession may be between batch calls with chainmu free while
	// still owning an open StateDB/CommitScope. Wait for Finish before the final
	// buffer Discard and database close. Keep the same writer-gate -> chainmu
	// order as branch rotation; lifecycle shutdown must stop/finish sync first.
	bc.insertSessionGate.Lock()
	defer bc.insertSessionGate.Unlock()
	bc.chainmu.Lock()
	defer bc.chainmu.Unlock()
	bc.archiveSnapshotMu.Lock()
	archiveSnapshotLocked := true
	releaseArchiveSnapshot := func() {
		if archiveSnapshotLocked {
			archiveSnapshotLocked = false
			bc.archiveSnapshotMu.Unlock()
		}
	}
	defer releaseArchiveSnapshot()
	if bc.closed.Swap(true) {
		return bc.closeErr
	}
	bc.SetSignerCacheSource(nil)
	var closeErr error
	defer func() {
		if bc.sidecars != nil {
			bc.sidecars.Detach()
		}
		bc.closeErr = closeErr
		failedUnwindOwners.CompareAndDelete(reflect.ValueOf(bc.db), bc)
	}()
	// Drain the commit worker first: each completed commit posts a solidified
	// flush, so commits must settle before we wait on the flush queue.
	bc.WaitForCommitSettled()
	bc.WaitForFlushSettled()
	bc.stopCommitWorkerLocked()
	bc.stopFlushWorkerLocked()

	head := bc.CurrentBlock()
	persistedHead := head
	allowFullFlush := true
	if errPtr := bc.commitErr.Load(); errPtr != nil {
		closeErr = fmt.Errorf("close: async commit failed: %w", *errPtr)
		allowFullFlush = false
	} else if errPtr := bc.flushErr.Load(); errPtr != nil {
		closeErr = fmt.Errorf("close: async buffer flush failed: %w", *errPtr)
		allowFullFlush = false
	} else if bc.flushSolidifiedOnClose.Load() && head != nil && len(bc.ActiveWitnesses()) > 1 {
		// On live multi-SR nodes, flush only up to max(latest_solidified_block_num,
		// durable StateCommitmentHead) so graceful restart never cements
		// unsolidified blocks into durable storage while ALSO never deleting
		// metadata at or below an already-durable commitment head (e.g. a second
		// shutdown right after restart before solid advances past the stored head).
		allowFullFlush = false
		dp := bc.cachedDynProps()
		if dp == nil {
			closeErr = errors.New("close: dynamic properties unavailable for solidified-only shutdown")
		} else if durableHead, hasDurable, durableErr := rawdb.ReadStateCommitmentHead(bc.db); durableErr != nil {
			closeErr = fmt.Errorf("close: read durable state commitment head: %w", durableErr)
		} else {
			var cut uint64
			if solid := dp.LatestSolidifiedBlockNum(); solid > 0 {
				cut = uint64(solid)
			}
			if hasDurable && durableHead.BlockNum > cut {
				cut = durableHead.BlockNum
			}
			if cut >= head.Number() {
				allowFullFlush = true
			} else if cutBlock, ok, err := rawdb.ReadBlockStrict(bc.chaindb, cut); err != nil {
				closeErr = fmt.Errorf("close: read solidified cutoff block %d: %w", cut, err)
			} else if !ok || cutBlock == nil {
				closeErr = fmt.Errorf("close: solidified cutoff block %d missing", cut)
			} else {
				if cut > 0 {
					if err := bc.buffer.FlushUpTo(cut, bc.db); err != nil {
						closeErr = fmt.Errorf("close: flush solidified buffer up to %d: %w", cut, err)
					}
				}
				if closeErr == nil {
					bc.beginHeadStateTransition()
					bc.buffer.Discard()
					if err := bc.reloadRuntimeCaches(cutBlock); err != nil {
						bc.endHeadStateTransition()
						closeErr = err
					} else if err := bc.cleanupOrphanedMetadataAboveHead(cut); err != nil {
						bc.endHeadStateTransition()
						closeErr = fmt.Errorf("close: cleanup unsolidified metadata above %d: %w", cut, err)
					} else {
						bc.currentBlock.Store(cutBlock)
						bc.archiveHead.Store(cutBlock)
						bc.khaosDB.ResetTo(cutBlock)
						bc.rewindTxIndexAfter(cut)
						bc.recentTxBloom.RewindAfter(cut)
						bc.endHeadStateTransition()
						persistedHead = cutBlock
					}
				}
			}
		}
	}
	if closeErr == nil && allowFullFlush {
		if err := bc.buffer.Flush(bc.db); err != nil {
			closeErr = fmt.Errorf("close: flush pending buffer: %w", err)
		} else {
			bc.buffer.Discard()
		}
	}
	// Always release state-database caches/mmap resources after worker shutdown,
	// even if solidified cutoff validation or buffer flushing failed.
	if bc.stateDB != nil {
		if err := bc.stateDB.Close(); err != nil {
			closeErr = errors.Join(closeErr, fmt.Errorf("close: state trie database: %w", err))
		}
	}
	if closeErr != nil {
		return closeErr
	}
	if persistedHead != nil {
		if closeErr = writeHeadHashChecked(bc.db, persistedHead.Hash()); closeErr != nil {
			return closeErr
		}
		if err := syncKeyValueStore(bc.db); err != nil {
			closeErr = fmt.Errorf("close: sync head: %w", err)
			return closeErr
		}
		if bc.sidecars != nil {
			bc.sidecars.SaveAndClose(bc.db)
		}
		log.Info("Clean shutdown",
			"head", persistedHead.Number(), "root", rawdb.ReadBlockStateRoot(bc.chaindb, persistedHead.Hash()))
	} else if bc.sidecars != nil {
		bc.sidecars.SaveAndClose(bc.db)
	}
	return nil
}

// stopFlushWorkerLocked closes the async worker channel and joins the worker.
// Callers must hold chainmu and must have waited for pending flushes first, so
// no producer can be racing a send into the channel.
func (bc *BlockChain) stopFlushWorkerLocked() {
	if bc.flushQueue != nil && !bc.flushClosed {
		close(bc.flushQueue)
		bc.flushClosed = true
	}
	bc.flushWorkerWg.Wait()
}

// SetPbftForkFence coordinates canonical proof writers with branch
// replacement. The lock must precede canonical reads by the publisher.
// onRewind runs under the fence before replacement hooks, without re-entry.
func (bc *BlockChain) SetPbftForkFence(lock func() func(), onRewind func(uint64, []int64)) {
	bc.chainmu.Lock()
	defer bc.chainmu.Unlock()
	bc.pbftFence, bc.pbftRewind = lock, onRewind
}

// Use rawdb's deletion accessors to enumerate exactly the same physical
// keys as cleanup. Capture original bytes (including unknown proto fields)
// into an uncommitted batch which is written only on rollback.
type pbftUndo struct {
	ethdb.Batch
	db          ethdb.KeyValueStore
	epochPrefix int
	epochs      []int64
}

func (u *pbftUndo) NewIterator(prefix, start []byte) ethdb.Iterator {
	u.epochPrefix = len(prefix)
	return u.db.NewIterator(prefix, start)
}

func (u *pbftUndo) Delete(k []byte) error {
	if u.epochPrefix > 0 {
		epoch, err := strconv.ParseInt(string(k[u.epochPrefix:]), 10, 64)
		if err != nil {
			return err
		}
		u.epochs = append(u.epochs, epoch)
	}
	present, err := u.db.Has(k)
	if err != nil {
		return err
	}
	if !present {
		return u.Batch.Delete(bytes.Clone(k))
	}
	data, err := u.db.Get(k)
	if err != nil {
		return err
	}
	return u.Batch.Put(bytes.Clone(k), bytes.Clone(data))
}

func (bc *BlockChain) capturePbftUndo(lca *types.Block, old []*types.Block) (*pbftUndo, error) {
	u := &pbftUndo{Batch: bc.db.NewBatch(), db: bc.db}
	fail := func(err error) (*pbftUndo, error) { u.Close(); return nil, err }
	if _, ok, err := rawdb.ReadLatestPbftBlockNumStrict(bc.db); err != nil {
		return fail(err)
	} else if ok {
		if err := rawdb.DeleteLatestPbftBlockNum(u); err != nil {
			return fail(err)
		}
	} else if err := rawdb.DeleteLatestPbftBlockNum(u.Batch); err != nil {
		return fail(err)
	}
	for _, b := range old {
		n := int64(b.Number())
		if ok, err := rawdb.HasBlockSignDataStrict(bc.db, n); err != nil {
			return fail(err)
		} else if ok {
			if err := rawdb.DeleteBlockSignData(u, n); err != nil {
				return fail(err)
			}
		}
	}
	// The epoch key is the next maintenance time. Save a superset here
	// because the exact ancestor DP is only available after materialization.
	if _, err := rawdb.DeleteSrSignDataAbove(u, u, lca.Timestamp()); err != nil {
		return fail(err)
	}
	return u, nil
}

func (bc *BlockChain) alignKhaosHead() {
	if cur := bc.CurrentBlock(); cur != nil && bc.khaosDB != nil {
		bc.khaosDB.SetCanonicalHead(cur)
		bc.khaosDB.SetHead(cur)
	}
}

func (bc *BlockChain) IsForkSwitchInProgress() bool { return bc != nil && bc.forkSwitching.Load() }

// SetArchiveCacheReset registers a non-reentrant invalidator for offline
// rewinds and replays that bypass normal filter notifications.
func (bc *BlockChain) SetArchiveCacheReset(fn func()) {
	bc.chainmu.Lock()
	defer bc.chainmu.Unlock()
	bc.resetArchive = fn
}

func (bc *BlockChain) invalidateArchiveCaches() {
	if bc.resetArchive != nil {
		bc.resetArchive()
	} else if bc.prepareFilterReorg != nil {
		// Existing backends register this combined invalidation/event hook.
		finish := bc.prepareFilterReorg(nil)
		if finish != nil {
			finish(nil)
		}
	}
}

// switchFork replaces the canonical branch under chainmu.
func (bc *BlockChain) switchFork(newHead *types.Block) error {
	reorgStart := time.Now()
	// Drain the async commit worker before anything else: an in-flight commit
	// still owns an uncommitted buffer layer (it folds + publishes block N),
	// and currentBlock/HeadStateRoot may still be lagging the executed tip.
	// Waiting here quiesces the worker so every executed block is committed and
	// its layer promoted before the rewind reads the tip and discards orphan
	// layers. Mirrors the flush-drain rationale below. Safe (no deadlock): the
	// worker takes only the buffer's internal mu and the barriers, never chainmu.
	bc.WaitForCommitSettled()
	if errPtr := bc.commitErr.Load(); errPtr != nil {
		if cur := bc.CurrentBlock(); cur != nil {
			bc.khaosDB.SetHead(cur)
		}
		return fmt.Errorf("async commit failed before fork rewind: %w", *errPtr)
	}
	// Drain any in-flight async flushes before rewinding buffer layers.
	// Without this, the worker may still be holding solidified-but-not-yet-
	// flushed layers in bc.buffer when DiscardBlock runs; DiscardBlock would
	// pop them, silently losing finalised state — violating the "forks must
	// not pop past solidified" invariant the synchronous flush used to
	// enforce by emptying those layers out of the buffer before applyBlock
	// returned. We wait on the chainmu-holding caller's path; the flush
	// worker holds only the buffer's internal mu, so this can't deadlock.
	bc.flushPending.wait()
	if errPtr := bc.flushErr.Load(); errPtr != nil {
		if cur := bc.CurrentBlock(); cur != nil {
			bc.khaosDB.SetHead(cur)
		}
		return fmt.Errorf("async buffer flush failed before fork rewind: %w", *errPtr)
	}

	var unlockProofs func()
	if bc.pbftFence != nil {
		unlockProofs = bc.pbftFence()
	}
	releaseProofs := func() {
		if unlockProofs != nil {
			unlockProofs()
			unlockProofs = nil
		}
	}
	defer releaseProofs()
	bc.archiveSnapshotMu.Lock()
	archiveSnapshotLocked := true
	releaseArchiveSnapshot := func() {
		if archiveSnapshotLocked {
			archiveSnapshotLocked = false
			bc.archiveSnapshotMu.Unlock()
		}
	}
	defer releaseArchiveSnapshot()

	bc.beginHeadStateTransition()
	defer bc.endHeadStateTransition()
	bc.forkSwitching.Store(true)
	defer bc.forkSwitching.Store(false)
	current := bc.CurrentBlock()
	if current == nil {
		return errors.New("current block is nil")
	}
	currentHash := current.Hash()
	if err := verifyCanonicalStagePipelineHead(bc.buffer, current.Number(), currentHash); err != nil {
		bc.khaosDB.SetHead(current)
		return fmt.Errorf("verify canonical stage head before fork rewind: %w", err)
	}
	// Check whether any new-branch block can be discarded cleanly before we
	// mutate canonical state.
	newBranch, oldBranch, err := bc.khaosDB.GetBranch(newHead.Hash(), currentHash)
	if err != nil {
		// Can't find LCA: discard the entire new branch from KhaosDB.
		tmp := newHead
		for tmp != nil {
			bc.khaosDB.RemoveBlk(tmp.Hash())
			tmp = bc.khaosDB.GetBlock(tmp.ParentHash())
		}
		bc.khaosDB.SetHead(current)
		return err
	}

	removeNewBranch := func() {
		for _, kb := range newBranch {
			bc.khaosDB.RemoveBlk(kb.block.Hash())
		}
	}

	// Determine LCA block hash.
	var lcaHash tcommon.Hash
	if len(oldBranch) == 0 {
		// newHead is a direct descendant of currentHash (shouldn't reach switchFork,
		// but handle defensively).
		lcaHash = currentHash
	} else {
		lcaHash = oldBranch[len(oldBranch)-1].ParentHash()
	}
	lcaTarget, _, err := loadForkLCABlockAndRoot(bc.chaindb, bc.db, lcaHash)
	if err != nil {
		removeNewBranch()
		bc.khaosDB.SetHead(current)
		return err
	}

	// Enforce DPoS finality fence matching java-tron Manager.switchFork: never
	// reorganize below latest_solidified_block_num. Rejected before any
	// canonical state or metadata mutation so the canonical chain stays intact.
	if bc.enforceFinalityFence() {
		solidified := max(bc.durableSolidifiedFloor.Load(), uint64(max(0, bc.cachedDynProps().LatestSolidifiedBlockNum())))
		if lcaTarget.Number() < solidified {
			removeNewBranch()
			bc.khaosDB.SetHead(current)
			return fmt.Errorf("%w: ancestor %d < solidified %d", ErrForkBelowSolidified, lcaTarget.Number(), solidified)
		}
	}

	bc.reorgEpoch.Add(1)
	if !bc.enforceFinalityFence() {
		bc.solidifiedReorgEpoch.Add(1)
	}

	// Block bodies at an orphaned height will be overwritten by the replacement
	// branch below, but their hash-keyed metadata will not. Capture the small
	// history-mode account-trace key set before dropping the buffer layers, then
	// remove the old direct rows before the rewind changes canonical state. A
	// replacement block rewrites its numbered rows and any shared tx- lookup.
	orphanBlocks := make([]*types.Block, 0, len(oldBranch))
	for _, kb := range oldBranch {
		orphanBlocks = append(orphanBlocks, kb.block)
	}
	if bc.suppressReplayHooks {
		bc.invalidateArchiveCaches()
	}
	var filterReplacement []*types.Block
	if bc.prepareFilterReorg != nil && !bc.suppressReplayHooks {
		finish := bc.prepareFilterReorg(orphanBlocks)
		defer func() { finish(filterReplacement) }()
	}
	undo, err := bc.capturePbftUndo(lcaTarget, orphanBlocks)
	if err != nil {
		removeNewBranch()
		bc.alignKhaosHead()
		return fmt.Errorf("capture PBFT proofs: %w", err)
	}
	defer undo.Close()
	oldEpoch := bc.cachedDynProps().NextMaintenanceTime()
	lcaBlock, err := bc.rewindToLCALocked(lcaTarget, orphanBlocks, 0)
	if err != nil {
		removeNewBranch()
		bc.alignKhaosHead()
		return err
	}

	ancestorDP := bc.cachedDynProps()
	removedEpochs := slices.DeleteFunc(undo.epochs, func(epoch int64) bool { return epoch <= ancestorDP.NextMaintenanceTime() })
	// A maintenance slot can be live in memory before quorum is persisted.
	if oldEpoch > ancestorDP.NextMaintenanceTime() {
		removedEpochs = append(removedEpochs, oldEpoch)
		next, interval := ancestorDP.NextMaintenanceTime(), ancestorDP.MaintenanceTimeInterval()
		for i := len(orphanBlocks) - 1; i >= 0 && interval > 0; i-- {
			if ts := orphanBlocks[i].Timestamp(); ts >= next {
				next = dpos.CalcNextMaintenanceTime(ts, next, interval)
				if next <= oldEpoch {
					removedEpochs = append(removedEpochs, next)
				}
			}
		}
	}
	slices.Sort(removedEpochs)
	removedEpochs = slices.Compact(removedEpochs)
	// Apply new branch blocks in order LCA+1 → newHead.
	reversed := make([]*types.Block, len(newBranch))
	for i, kb := range newBranch {
		reversed[len(newBranch)-1-i] = kb.block
	}
	oldForward := make([]*types.Block, len(oldBranch))
	for i, kb := range oldBranch {
		oldForward[len(oldBranch)-1-i] = kb.block
	}

	// restoreOldBranch unwinds any partially-applied new-branch prefix back to
	// lcaBlock and synchronously replays oldBranch so a failed fork switch leaves
	// canonical state, DB metadata, and KhaosDB intact (matching java-tron
	// Manager.switchFork's recovery path).
	restoreOldBranch := func(forkExecutor *canonicalRangeExecutor, appliedNew []*types.Block, cause error) error {
		bc.clearDeferredForkHooks()
		// Mirror java-tron Manager.switchFork (Manager.java:1322,1335-1337):
		// retain already-validated prefix blocks in KhaosDB and remove only the
		// failing/unprocessed tail of newBranch so a competing extension off the
		// valid prefix does not need a full re-sync.
		appliedSet := make(map[tcommon.Hash]struct{}, len(appliedNew))
		for _, b := range appliedNew {
			appliedSet[b.Hash()] = struct{}{}
		}
		for _, kb := range newBranch {
			if _, ok := appliedSet[kb.block.Hash()]; !ok {
				bc.khaosDB.RemoveBlk(kb.block.Hash())
			}
		}
		if bc.asyncCommit {
			bc.WaitForCommitSettled()
			if errPtr := bc.commitErr.Load(); errPtr != nil {
				forkExecutor.Reset()
				if cur := bc.CurrentBlock(); cur != nil {
					bc.khaosDB.SetHead(cur)
				} else {
					bc.alignKhaosHead()
				}
				return fmt.Errorf("%w; async commit failed: %v", cause, *errPtr)
			}
		}
		bc.flushPending.wait()
		if errPtr := bc.flushErr.Load(); errPtr != nil {
			forkExecutor.Reset()
			if cur := bc.CurrentBlock(); cur != nil {
				bc.khaosDB.SetHead(cur)
			} else {
				bc.alignKhaosHead()
			}
			return fmt.Errorf("%w; async flush failed: %v", cause, *errPtr)
		}
		forkExecutor.Reset()

		var appliedDesc []*types.Block
		if len(appliedNew) > 0 {
			appliedDesc = make([]*types.Block, len(appliedNew))
			for i, b := range appliedNew {
				appliedDesc[len(appliedNew)-1-i] = b
			}
			if _, unwindErr := bc.rewindToLCALocked(lcaBlock, appliedDesc, current.Number()); unwindErr != nil {
				fatalErr := fmt.Errorf("%w; unwind partial fork prefix: %v", cause, unwindErr)
				bc.commitErr.CompareAndSwap(nil, &fatalErr)
				bc.alignKhaosHead()
				return fatalErr
			}
		}

		if len(oldForward) > 0 {
			oldSuppress := bc.suppressReplayHooks
			bc.suppressReplayHooks = true
			restoreExecutor := newCanonicalRangeExecutor(bc, true)
			restoreExecutor.forceSync = true
			restoreExecutor.isForkSwitch = true
			var restoreErr error
			for _, ob := range oldForward {
				if err := restoreExecutor.Apply(ob); err != nil {
					restoreErr = fmt.Errorf("replay old block %d: %w", ob.Number(), err)
					restoreExecutor.Reset()
					break
				}
			}
			if restoreErr == nil {
				if err := restoreExecutor.Close(); err != nil {
					restoreErr = fmt.Errorf("close old-branch restore executor: %w", err)
				}
			}
			bc.suppressReplayHooks = oldSuppress
			if restoreErr != nil {
				fatalErr := fmt.Errorf("%w; restore old branch failed: %v", cause, restoreErr)
				bc.commitErr.CompareAndSwap(nil, &fatalErr)
				bc.alignKhaosHead()
				return fatalErr
			}
		}
		// The authenticated prefix remains a valid side branch. Only its
		// rejected suffix was removed above.
		bc.alignKhaosHead()
		if err := undo.Write(); err != nil {
			failure := fmt.Errorf("%w; restore PBFT proofs: %w", cause, err)
			bc.recordCommitFailure(failure)
			return failure
		}
		releaseProofs()
		if dp := bc.cachedDynProps(); dp != nil {
			bc.updateKhaosWindow(current.Number(), dp.LatestSolidifiedBlockNum())
		}
		releaseArchiveSnapshot()
		if len(appliedDesc) > 0 {
			bc.reorgHookMu.Lock()
			reorgHooks := bc.reorgHooks
			bc.reorgHookMu.Unlock()
			for _, h := range reorgHooks {
				h(appliedDesc, oldForward)
			}
		}
		return cause
	}

	bc.clearDeferredForkHooks()
	forkExecutor := newCanonicalRangeExecutor(bc, true)
	forkExecutor.isForkSwitch = true
	forkExecutor.forceSync = true
	appliedNew := make([]*types.Block, 0, len(reversed))
	if len(reversed) > 0 {
		for _, b := range reversed {
			if applyErr := forkExecutor.Apply(b); applyErr != nil {
				return restoreOldBranch(forkExecutor, appliedNew, fmt.Errorf("apply fork block %d: %w", b.Number(), applyErr))
			}
			appliedNew = append(appliedNew, b)
		}
	}
	// Drain the commit worker before closing the fork executor's scope, so the
	// re-applied branch is fully committed (head/root caught up) and the scope
	// FlushLatest below sees a quiesced buffer. switchFork must return a settled
	// canonical state, matching the synchronous re-apply it replaces.
	if bc.asyncCommit {
		bc.WaitForCommitSettled()
		if errPtr := bc.commitErr.Load(); errPtr != nil {
			return restoreOldBranch(forkExecutor, appliedNew, fmt.Errorf("async commit failed during fork re-apply: %w", *errPtr))
		}
	}
	if err := forkExecutor.Close(); err != nil {
		return restoreOldBranch(forkExecutor, appliedNew, err)
	}
	bc.advanceSolidifiedFloor(bc.cachedDynProps().LatestSolidifiedBlockNum(), newHead.Number())
	bc.khaosDB.SetCanonicalHead(newHead)
	bc.updateKhaosWindow(newHead.Number(), bc.cachedDynProps().LatestSolidifiedBlockNum())
	if bc.pbftRewind != nil {
		bc.pbftRewind(lcaBlock.Number(), removedEpochs)
	}
	releaseProofs()
	releaseArchiveSnapshot()
	bc.flushDeferredForkHooks()
	filterReplacement = reversed
	bc.reorgHookMu.Lock()
	reorgHooks := bc.reorgHooks
	bc.reorgHookMu.Unlock()
	for _, h := range reorgHooks {
		h(orphanBlocks, reversed)
	}
	if dp := bc.cachedDynProps(); dp != nil {
		cutoff := dp.LatestSolidifiedBlockNum()
		if nc, ok := bc.buffer.NewestCommittedNumber(); ok && int64(nc) < cutoff {
			cutoff = int64(nc)
		}
		if cutoff > 0 {
			if err := bc.postFlush(cutoff); err != nil {
				failure := fmt.Errorf("fork switch flush scheduling failed: %w", err)
				bc.flushErr.CompareAndSwap(nil, &failure)
				return failure
			}
		}
	}
	reorgFields := []any{
		"lca", lcaBlock.Number(),
		"oldHead", current.Number(),
		"oldHash", currentHash,
		"newHead", newHead.Number(),
		"newHash", newHead.Hash(),
		"dropped", len(oldBranch),
		"added", len(newBranch),
		"elapsed", gtronlog.Duration(time.Since(reorgStart)),
	}
	if len(oldBranch) >= 3 {
		log.Warn("Chain reorg", reorgFields...)
	} else {
		log.Info("Chain reorg", reorgFields...)
	}
	return nil
}

// enforceFinalityFence reports whether strict DPoS finality enforcement
// (refusing forks below latest_solidified_block_num and tightening KhaosDB's
// window to [solidified..head]) applies. Always true in production (where
// bc.engine is set) and on multi-SR chains; skipped only for synthetic 1-SR
// storage tests running without a consensus engine that intentionally exercise
// durable-boundary materializeForkLCA recovery.
func (bc *BlockChain) enforceFinalityFence() bool {
	return bc.engine != nil || len(bc.ActiveWitnesses()) > 1
}

// updateKhaosWindow tightens KhaosDB's sliding window to track the active
// unfinalized tail [solidified..head], matching java-tron's
// Manager.updateDynamicProperties -> khaosDb.setMaxSize(head - solid + 1).
// Because KhaosDB evicts blocks with num <= effectiveHead - maxCapacity on
// insert, maxCapacity = head - solid + 2 guarantees that pushing head+1 evicts
// strictly below solid while retaining the solidified anchor and parent block.
func (bc *BlockChain) updateKhaosWindow(blockNum uint64, solidified int64) {
	if !bc.enforceFinalityFence() || solidified < 0 {
		return
	}
	solidNum := uint64(solidified)
	var window uint64 = 2
	if blockNum >= solidNum {
		window = blockNum - solidNum + 2
	}
	if window > 1<<20 {
		window = 1 << 20
	}
	bc.khaosDB.SetMaxSize(int(window))
}

func countShieldedTransfers(block *types.Block) int {
	if block == nil {
		return 0
	}
	count := 0
	for _, tx := range block.Transactions() {
		if tx.ContractType() == corepb.Transaction_Contract_ShieldedTransferContract {
			count++
		}
	}
	return count
}

// forkBranchContainsContractForOwner reports whether any block on the
// KhaosDB branches between parentHash and currentHash contains a contract
// matching pred owned by targetOwner. Used by validateBlockPreAdmission to
// handle cross-branch witness permission updates and witness creations
// (Zellic 3.12 / 3.14) without accepting arbitrary unauthenticated blocks.
func (bc *BlockChain) forkBranchContainsContractForOwner(parentHash, currentHash tcommon.Hash, targetOwner tcommon.Address, pred func(corepb.Transaction_Contract_ContractType) bool) bool {
	if bc == nil || bc.khaosDB == nil || parentHash == currentHash {
		return false
	}
	newBranch, oldBranch, err := bc.khaosDB.GetBranch(parentHash, currentHash)
	if err != nil {
		return false
	}
	scanBranch := func(branch []*KhaosBlock) bool {
		for _, kb := range branch {
			if kb == nil || !validBlockEnvelope(kb.block) {
				continue
			}
			for _, tx := range kb.block.Transactions() {
				if tx == nil || !pred(tx.ContractType()) {
					continue
				}
				if ownerBytes, _, err := tx.ContractOwnerAddress(); err == nil && len(ownerBytes) == tcommon.AddressLength {
					if tcommon.BytesToAddress(ownerBytes) == targetOwner {
						return true
					}
				}
			}
		}
		return false
	}
	return scanBranch(newBranch) || scanBranch(oldBranch)
}

func (bc *BlockChain) isKnownWitnessInState(witnessAddr tcommon.Address, statedb *state.StateDB) bool {
	for _, w := range bc.ActiveWitnesses() {
		if w == witnessAddr {
			return true
		}
	}
	return statedb != nil && statedb.GetWitness(witnessAddr) != nil
}

// validateBlockPreAdmission enforces stateless and (for non-linear side-chain
// blocks) block-signature & witness-existence admission checks before a block
// is admitted into KhaosDB. Mirrors java-tron Manager.pushBlock +
// TronNetDelegate.validBlock so malformed, non-witness, or unauthenticated
// side-chain blocks cannot occupy KhaosDB or evict canonical head (Zellic 3.1,
// 3.12, 3.14, 3.23).
// VerifyAdvBlockSignature verifies an advertised block's structural invariants
// and witness signature against current head state before peer-head updates,
// relay broadcast, or insertion (matching java-tron TronNetDelegate.validAdvBlock).
// HasConsensusEngine reports whether a DPoS/consensus engine is attached.
func (bc *BlockChain) HasConsensusEngine() bool {
	return bc != nil && bc.engine != nil
}

func (bc *BlockChain) VerifyAdvBlockSignature(block *types.Block) error {
	if bc == nil || block == nil {
		return nil
	}
	sigVerified, err := bc.validateBlockPreAdmissionWithLockMode(block, bc.CurrentBlock(), true, true)
	if err != nil {
		return err
	}
	if !sigVerified && bc.engine != nil {
		return dpos.ErrInvalidSignature
	}
	return nil
}

func (bc *BlockChain) validateBlockPreAdmission(block, current *types.Block, verifyLinearSig bool) (bool, error) {
	return bc.validateBlockPreAdmissionWithLockMode(block, current, verifyLinearSig, false)
}

func (bc *BlockChain) validateBlockPreAdmissionWithLockMode(block, current *types.Block, verifyLinearSig, offLock bool) (bool, error) {
	if !validBlockEnvelope(block) {
		return false, dpos.ErrInvalidParentHash
	}
	if bc.engine == nil {
		if shieldedCount := countShieldedTransfers(block); shieldedCount > params.ShieldedTransInBlockCounts {
			return false, fmt.Errorf("block %d: %w (max %d)", block.Number(), ErrTooManyShieldedTxs, params.ShieldedTransInBlockCounts)
		}
		return false, nil
	}
	rawHeader := block.Proto().BlockHeader.RawData
	if rawHeader.Number <= 0 {
		return false, fmt.Errorf("%w: non-positive block number %d", ErrBadBlockNumber, rawHeader.Number)
	}
	if len(rawHeader.ParentHash) != tcommon.HashLength {
		return false, fmt.Errorf("%w: parent_hash length %d, want %d", dpos.ErrInvalidParentHash, len(rawHeader.ParentHash), tcommon.HashLength)
	}
	if parentNum := binary.BigEndian.Uint64(rawHeader.ParentHash[:8]); parentNum != uint64(rawHeader.Number)-1 {
		return false, fmt.Errorf("%w: parent_hash height %d != %d", ErrBadBlockNumber, parentNum, uint64(rawHeader.Number)-1)
	}
	if len(rawHeader.WitnessAddress) != tcommon.AddressLength {
		return false, fmt.Errorf("%w: witness_address length %d, want %d", dpos.ErrInvalidWitness, len(rawHeader.WitnessAddress), tcommon.AddressLength)
	}
	if err := block.ValidateTransactionMerkleRoot(); err != nil {
		return false, err
	}
	if shieldedCount := countShieldedTransfers(block); shieldedCount > params.ShieldedTransInBlockCounts {
		return false, fmt.Errorf("block %d: %w (max %d)", block.Number(), ErrTooManyShieldedTxs, params.ShieldedTransInBlockCounts)
	}
	isLinear := current != nil && block.ParentHash() == current.Hash()
	if !isLinear || verifyLinearSig || bc.HasPermissionUpdatedOwner(block.WitnessAddress()) {
		dp := bc.cachedDynProps()
		witnessAddr := block.WitnessAddress()
		var statedb *state.StateDB
		var releaseView func()
		if offLock {
			sdb, _, rel, err := bc.openCommittedHeadStateView()
			if err != nil {
				return false, err
			}
			statedb, releaseView = sdb, rel
		} else {
			sdb, err := bc.openCurrentState()
			if err != nil {
				return false, err
			}
			statedb = sdb
		}
		if releaseView != nil {
			defer releaseView()
		}
		// Reject blocks claiming a non-witness address before KhaosDB admission
		// (Zellic 3.1 / 3.14), allowing witnesses created on a linked fork
		// branch so legitimate WitnessCreateContract forks remain switchable.
		isWitness := bc.isKnownWitnessInState(witnessAddr, statedb)
		if !isWitness && !isLinear && current != nil {
			isWitness = bc.forkBranchContainsContractForOwner(block.ParentHash(), current.Hash(), witnessAddr, func(ct corepb.Transaction_Contract_ContractType) bool {
				return ct == corepb.Transaction_Contract_WitnessCreateContract
			})
		}
		if !isWitness {
			return false, fmt.Errorf("%w: unknown witness %x", dpos.ErrInvalidWitness, witnessAddr[:])
		}

		expectedSigner := witnessAddr
		accountMissing := false
		if dp != nil && dp.AllowMultiSign() {
			if statedb == nil {
				return false, fmt.Errorf("%w: head state unavailable for multisig witness verification", dpos.ErrInvalidSignature)
			}
			if !statedb.AccountExists(witnessAddr) {
				accountMissing = true
			} else {
				expectedSigner = statedb.WitnessPermissionAddress(witnessAddr)
			}
		}
		if !isLinear && current != nil && dp != nil && dp.AllowMultiSign() && bc.forkBranchContainsContractForOwner(block.ParentHash(), current.Hash(), witnessAddr, isPermissionMutatingContract) {
			signer, err := bc.branchWitnessSigner(block.ParentHash(), current.Hash(), witnessAddr)
			if err != nil {
				return false, err
			}
			expectedSigner = signer
			accountMissing = false
		}
		if accountMissing {
			return false, fmt.Errorf("%w: witness account %x not found", dpos.ErrInvalidSignature, witnessAddr[:])
		}
		if statedb != nil && statedb.Error() != nil {
			return false, statedb.Error()
		}
		nilePQ1Active := bc.effectiveGenesisHash() == params.NileGenesisHash &&
			statedb != nil &&
			current != nil &&
			dp != nil &&
			forks.PassVersionFromStore(statedb, 37, current.Timestamp(), dp.MaintenanceTimeInterval(), true)
		if statedb != nil && statedb.Error() != nil {
			return false, statedb.Error()
		}
		if err := dpos.VerifyBlockSignatureOnNetwork(block, expectedSigner, nilePQ1Active, dp); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

// rewindToLCALocked rewinds canonical DB metadata, buffer layers, consensus
// caches, currentBlock/archiveHead, and stage progress back to lcaTarget,
// dropping dropBlocks (ordered tip-down toward LCA). If deleteBodiesAbove > 0,
// canonical block body rows strictly above deleteBodiesAbove are also deleted
// (used when unwinding a failed fork prefix taller than the restored branch).
// Resolve the latest candidate permission in parent-to-ancestor order.
// Full replay validates the update itself against the branch state.
func (bc *BlockChain) branchWitnessSigner(parent, current tcommon.Hash, w tcommon.Address) (tcommon.Address, error) {
	branch, old, err := bc.khaosDB.GetBranch(parent, current)
	if err != nil {
		return w, err
	}
	for _, kb := range branch {
		if kb == nil || !validBlockEnvelope(kb.block) {
			return w, dpos.ErrInvalidSignature
		}
		txs := kb.block.Transactions()
		for i := len(txs) - 1; i >= 0; i-- {
			tx := txs[i]
			if tx == nil || tx.ContractType() != corepb.Transaction_Contract_AccountPermissionUpdateContract {
				continue
			}
			var upd contractpb.AccountPermissionUpdateContract
			if err := proto.Unmarshal(tx.Contract().GetParameter().GetValue(), &upd); err != nil {
				return w, err
			}
			if !bytes.Equal(upd.OwnerAddress, w[:]) {
				continue
			}
			keys := upd.GetWitness().GetKeys()
			if len(keys) != 1 || len(keys[0].GetAddress()) != tcommon.AddressLength {
				return w, dpos.ErrInvalidSignature
			}
			return tcommon.BytesToAddress(keys[0].Address), nil
		}
	}
	if len(old) == 0 {
		return w, dpos.ErrInvalidSignature
	}
	lca, root, err := loadForkLCABlockAndRoot(bc.chaindb, bc.db, old[len(old)-1].ParentHash())
	if err != nil {
		return w, err
	}
	view, _, err := bc.buffer.NewCommittedReadViewThroughDynamic(func() (uint64, bool) { return lca.Number(), true })
	if err != nil {
		return w, err
	}
	defer view.Close()
	if h, ok, err := rawdb.ReadStateCommitmentHead(view); err != nil {
		return w, err
	} else if !ok || h.BlockHash != lca.Hash() {
		return w, dpos.ErrInvalidSignature
	}
	sdb, err := bc.openState(root)
	if err != nil {
		return w, err
	}
	sdb.SetAccountKVIndexStore(view)
	signer := sdb.WitnessPermissionAddress(w)
	return signer, sdb.Error()
}

func (bc *BlockChain) rewindToLCALocked(lcaTarget *types.Block, dropBlocks []*types.Block, deleteBodiesAbove uint64) (_ *types.Block, retErr error) {
	if bc.chaindb != nil && bc.chaindb.AncientReader != nil {
		if v2, ok := bc.chaindb.AncientReader.(interface{ V2Coverage() uint64 }); ok {
			if cov := v2.V2Coverage(); cov > 0 && lcaTarget != nil && lcaTarget.Number() < cov-1 {
				return nil, fmt.Errorf("cannot rewind fork to LCA %d below immutable ancient V2 coverage %d", lcaTarget.Number(), cov)
			}
		}
	}
	orphaned, err := bc.planOrphanedBlockMetadata(dropBlocks)
	if err != nil {
		return nil, fmt.Errorf("plan orphaned block metadata cleanup: %w", err)
	}
	if err := bc.materializeForkLCA(lcaTarget); err != nil {
		return nil, fmt.Errorf("materialize fork LCA: %w", err)
	}
	defer func() {
		if retErr != nil {
			bc.recordCommitFailure(retErr)
			bc.alignKhaosHead()
		}
	}()
	lcaBlock, lcaRoot, err := loadForkLCABlockAndRoot(bc.chaindb, bc.db, lcaTarget.Hash())
	if err != nil {
		return nil, err
	}
	if bc.chaindb != nil && bc.chaindb.AncientReader != nil {
		if v2, ok := bc.chaindb.AncientReader.(interface{ V2Coverage() uint64 }); ok {
			if cov := v2.V2Coverage(); cov > 0 && lcaBlock.Number() < cov-1 {
				return nil, fmt.Errorf("cannot rewind fork to LCA %d below immutable ancient V2 coverage %d", lcaBlock.Number(), cov)
			}
		}
	}

	// Drop the buffer layers belonging to dropped blocks BEFORE reloading
	// consensus caches and BEFORE deleting orphaned bsr-<oldHeadHash> rows so
	// off-lock head readers never observe oldHead after its bsr- row vanishes.
	c, err := bc.readRuntimeCaches(lcaBlock, lcaRoot)
	if err != nil {
		return nil, err
	}
	for _, b := range dropBlocks {
		bc.buffer.DiscardBlock(b.Hash())
	}
	bc.installRuntimeCaches(c)
	bc.invalidateStandbyPayCache()
	bc.clearSystemAccountCache()
	bc.clearRewardAccountCache()
	bc.clearWitnessBlockCache()
	bc.clearForkStatsCache()
	bc.rewindTxIndexAfter(lcaBlock.Number())
	bc.recentTxBloom.RewindAfter(lcaBlock.Number())
	bc.permUpdatedOwners.RecordDroppedBlocks(lcaBlock.Number(), dropBlocks)
	bc.proposalCache.reset()
	bc.versionPassCache.Reset()
	if bc.oldRewardVICache != nil {
		bc.oldRewardVICache.Reset()
	}
	if bc.readAheadCaches != nil {
		bc.readAheadCaches.Reset()
	}
	bc.currentBlock.Store(lcaBlock)
	bc.archiveHead.Store(lcaBlock)

	if err := bc.deleteOrphanedBlockMetadataWithExcess(orphaned, deleteBodiesAbove); err != nil {
		return nil, fmt.Errorf("delete orphaned block metadata: %w", err)
	}
	// Invalidate any signature-lookahead prefetch that captured pruneGen after
	// RewindAfter(lca) while orphaned tx-* rows were still readable on disk.
	if bc.loadUnfrozenTxIndex() == nil {
		bc.pendingTxIndex.BumpPruneGeneration()
	}
	if dp := bc.cachedDynProps(); dp != nil && dp.NextMaintenanceTime() > 0 {
		if _, err := rawdb.DeleteSrSignDataAbove(bc.db, bc.db, dp.NextMaintenanceTime()); err != nil {
			return nil, fmt.Errorf("delete orphaned PBFT SRL sign data above %d: %w", dp.NextMaintenanceTime(), err)
		}
	}
	if row, ok, stageErr := rawdb.ReadStageProgressRow(bc.db, rawdb.StageFinish); stageErr != nil {
		return nil, fmt.Errorf("read durable StageFinish before rewind to LCA %d: %w", lcaBlock.Number(), stageErr)
	} else if ok && (row.BlockNum > lcaBlock.Number() || (row.BlockNum == lcaBlock.Number() && row.BlockHash != lcaBlock.Hash())) {
		if err := rewindCanonicalStagePipeline(bc.db, lcaBlock.Number(), lcaBlock.Hash()); err != nil {
			return nil, fmt.Errorf("rewind canonical stage progress to LCA %d: %w", lcaBlock.Number(), err)
		}
	}
	if err := rawdb.ClampLatestPbftBlockNum(bc.db, bc.db, int64(lcaBlock.Number())); err != nil {
		return nil, fmt.Errorf("clamp PBFT block num to LCA %d: %w", lcaBlock.Number(), err)
	}
	if bc.loadUnfrozenTxIndex() == nil {
		if err := bc.rewindTransactionLookupStageLocked(lcaBlock.Number(), lcaBlock.Hash()); err != nil {
			return nil, fmt.Errorf("rewind tx lookup stage progress to LCA %d: %w", lcaBlock.Number(), err)
		}
	}
	if bc.archiveJournal == nil {
		if err := bc.rewindStateHistoryIndexStageLocked(lcaBlock.Number(), lcaBlock.Hash()); err != nil {
			return nil, fmt.Errorf("rewind state history index stage progress to LCA %d: %w", lcaBlock.Number(), err)
		}
	}
	if err := bc.recomputeUnfrozenChainBytesLocked(); err != nil {
		return nil, err
	}
	return lcaBlock, nil
}

func countWitnessSetDelta(prev, next []tcommon.Address) int {
	if len(prev) == 0 {
		return len(next)
	}
	if len(next) == 0 {
		return len(prev)
	}
	prevSet := make(map[tcommon.Address]struct{}, len(prev))
	for _, addr := range prev {
		prevSet[addr] = struct{}{}
	}
	nextSet := make(map[tcommon.Address]struct{}, len(next))
	added := 0
	for _, addr := range next {
		nextSet[addr] = struct{}{}
		if _, ok := prevSet[addr]; !ok {
			added++
		}
	}
	removed := 0
	for _, addr := range prev {
		if _, ok := nextSet[addr]; !ok {
			removed++
		}
	}
	return max(added, removed)
}

type orphanedBlockMetadata struct {
	block              *types.Block
	accountTraceOwners map[tcommon.Address]struct{}
}

// planOrphanedBlockMetadata reads the history rows while the orphan layers are
// still visible, so their account-trace keys can be deleted before the layers
// are dropped.
func (bc *BlockChain) planOrphanedBlockMetadata(blocks []*types.Block) ([]orphanedBlockMetadata, error) {
	if bc == nil || bc.db == nil {
		return nil, errors.New("blockchain unavailable")
	}
	plans := make([]orphanedBlockMetadata, 0, len(blocks))
	for _, block := range blocks {
		if block == nil {
			return nil, errors.New("nil orphan block")
		}
		owners, err := bc.accountTraceOwnersAtBlock(block)
		if err != nil {
			return nil, err
		}
		plans = append(plans, orphanedBlockMetadata{block: block, accountTraceOwners: owners})
	}
	return plans, nil
}

func (bc *BlockChain) accountTraceOwnersAtBlock(block *types.Block) (map[tcommon.Address]struct{}, error) {
	owners := make(map[tcommon.Address]struct{})
	if bc == nil || bc.config == nil || !bc.config.HistoryEnabled || block == nil {
		return owners, nil
	}
	blockNum := block.Number()
	blockHash := block.Hash()
	if bc.archiveJournal != nil {
		if h, ok := bc.buffer.LayerHistoryByBlock(blockNum); ok && h.HasState() {
			if h.BlockNum != blockNum || h.BlockHash != blockHash {
				return nil, fmt.Errorf("layer history belongs to block %d (%x), want %d (%x)", h.BlockNum, h.BlockHash, blockNum, blockHash)
			}
			if err := h.IterateStateChanges(func(change *rawdb.StateDomainChange) (bool, error) {
				if change.BlockNum != blockNum {
					return false, fmt.Errorf("state change belongs to block %d, want %d", change.BlockNum, blockNum)
				}
				if change.FlatDomain == rawdb.StateFlatDomainAccountLatest {
					owners[change.Owner] = struct{}{}
				}
				return true, nil
			}); err != nil {
				return nil, fmt.Errorf("read layer state changes for block %d: %w", blockNum, err)
			}
			return owners, nil
		}
		sv, release := bc.archiveJournal.PinStateView(blockNum)
		defer release()
		txRange, ok, err := sv.ReadStateTxRange(blockNum)
		if err != nil {
			return nil, fmt.Errorf("read journal state tx range for block %d: %w", blockNum, err)
		}
		if !ok {
			return nil, fmt.Errorf("missing journal state tx range for block %d", blockNum)
		}
		if txRange.BlockNum != blockNum || txRange.BlockHash != blockHash {
			return nil, fmt.Errorf("journal state tx range belongs to block %d (%x), want %d (%x)", txRange.BlockNum, txRange.BlockHash, blockNum, blockHash)
		}
		if err := sv.IterateBlockChanges(blockNum, func(change *rawdb.StateDomainChange) (bool, error) {
			if change.BlockNum != blockNum {
				return false, fmt.Errorf("state change belongs to block %d, want %d", change.BlockNum, blockNum)
			}
			if change.FlatDomain == rawdb.StateFlatDomainAccountLatest {
				owners[change.Owner] = struct{}{}
			}
			return true, nil
		}); err != nil {
			return nil, fmt.Errorf("read journal state changes for block %d: %w", blockNum, err)
		}
		return owners, nil
	}
	txRange, ok, err := rawdb.ReadStateTxRange(bc.buffer, blockNum)
	if err != nil {
		return nil, fmt.Errorf("read state tx range for block %d: %w", blockNum, err)
	}
	if !ok {
		return nil, fmt.Errorf("missing state tx range for block %d", blockNum)
	}
	if txRange.BlockNum != blockNum || txRange.BlockHash != blockHash {
		return nil, fmt.Errorf("state tx range belongs to block %d (%x), want %d (%x)", txRange.BlockNum, txRange.BlockHash, blockNum, blockHash)
	}
	if err := rawdb.IterateStateDomainChanges(bc.buffer, blockNum, func(change *rawdb.StateDomainChange) (bool, error) {
		if change.BlockNum != blockNum {
			return false, fmt.Errorf("state change belongs to block %d, want %d", change.BlockNum, blockNum)
		}
		if change.FlatDomain == rawdb.StateFlatDomainAccountLatest {
			owners[change.Owner] = struct{}{}
		}
		return true, nil
	}); err != nil {
		return nil, fmt.Errorf("read state changes for block %d: %w", blockNum, err)
	}
	return owners, nil
}

// deleteOrphanedBlockMetadata removes direct, canonical-only metadata that is
// not covered by replacing numbered block rows during a fork switch. The
// caller invokes it before the buffer layers are dropped and before applying
// the replacement branch, so any storage failure leaves the canonical head
// unchanged.
func (bc *BlockChain) deleteOrphanedBlockMetadata(orphaned []orphanedBlockMetadata) error {
	return bc.deleteOrphanedBlockMetadataWithExcess(orphaned, 0)
}

func (bc *BlockChain) deleteOrphanedBlockMetadataWithExcess(orphaned []orphanedBlockMetadata, deleteBodiesAbove uint64) error {
	if len(orphaned) == 0 {
		return nil
	}
	if bc == nil || bc.db == nil {
		return errors.New("blockchain unavailable")
	}
	batch := newCacheInvalidatingBatch(bc.db.NewBatch(), bc.buffer)
	defer batch.Close()

	// Delete ALL persisted hot per-account balance-trace rows (atrace-) for the
	// orphaned block heights BEFORE removing btrace-/tib-, regardless of whether
	// HistoryEnabled is set or whether an account had a non-zero balance op
	// (e.g., zero-balance contract self-destruction via DeleteAccount).
	orphanNumSet := make(map[uint64]struct{}, len(orphaned))
	var minOrphan, maxOrphan uint64
	for i, orphan := range orphaned {
		num := orphan.block.Number()
		orphanNumSet[num] = struct{}{}
		if i == 0 || num < minOrphan {
			minOrphan = num
		}
		if i == 0 || num > maxOrphan {
			maxOrphan = num
		}
	}
	if len(orphanNumSet) > 0 && maxOrphan <= math.MaxInt64 {
		if err := rawdb.IterateAccountTraceRows(bc.db, int64(minOrphan), int64(maxOrphan), func(owner []byte, blockNum int64, _ int64) (bool, error) {
			if _, ok := orphanNumSet[uint64(blockNum)]; !ok {
				return true, nil
			}
			if err := rawdb.DeleteAccountTrace(batch, owner, blockNum); err != nil {
				return false, fmt.Errorf("delete account trace for block %d owner %x: %w", blockNum, owner, err)
			}
			return true, nil
		}); err != nil {
			return fmt.Errorf("iterate orphan account traces [%d,%d]: %w", minOrphan, maxOrphan, err)
		}
	}

	for _, orphan := range orphaned {
		block := orphan.block
		blockNum := block.Number()
		blockHash := block.Hash()
		if deleteBodiesAbove > 0 && blockNum > deleteBodiesAbove {
			if err := rawdb.DeleteBlockBody(batch, blockNum); err != nil {
				return fmt.Errorf("delete excess block body %d (%x): %w", blockNum, blockHash, err)
			}
		}
		if err := rawdb.DeleteBlockNumber(batch, blockHash); err != nil {
			return fmt.Errorf("delete block number %d (%x): %w", blockNum, blockHash, err)
		}
		if err := rawdb.DeleteBlockNumberHash(batch, blockNum); err != nil {
			return fmt.Errorf("delete block number hash %d (%x): %w", blockNum, blockHash, err)
		}
		rawdb.DeleteBlockStateRoot(batch, blockHash)
		if err := rawdb.DeleteTransactionInfosByBlock(batch, blockNum); err != nil {
			return fmt.Errorf("delete transaction infos for block %d: %w", blockNum, err)
		}
		if err := rawdb.DeleteBlockBalanceTrace(batch, int64(blockNum)); err != nil {
			return fmt.Errorf("delete balance trace for block %d: %w", blockNum, err)
		}
		if err := rawdb.DeleteBlockSignData(batch, int64(blockNum)); err != nil {
			return fmt.Errorf("delete PBFT sign data for block %d: %w", blockNum, err)
		}
		var txKeyBuf [64]byte
		for _, tx := range block.Transactions() {
			hashes, n := rawdb.TransactionIndexHashes(tx)
			for i := 0; i < n; i++ {
				txHash := hashes[i]
				// ti- is no longer written for new blocks, but deleting it keeps a
				// reorg correct for databases created by prior releases.
				if err := rawdb.DeleteTransactionInfoInto(batch, txKeyBuf[:], txHash[:]); err != nil {
					return fmt.Errorf("delete transaction info %x: %w", txHash, err)
				}
				if err := rawdb.DeleteTransactionIndexInto(batch, txKeyBuf[:], txHash[:]); err != nil {
					return fmt.Errorf("delete transaction index %x: %w", txHash, err)
				}
			}
		}
		for owner := range orphan.accountTraceOwners {
			if err := rawdb.DeleteAccountTrace(batch, owner.Bytes(), int64(blockNum)); err != nil {
				return fmt.Errorf("delete account trace for block %d owner %x: %w", blockNum, owner, err)
			}
		}
	}
	if err := batch.Write(); err != nil {
		return fmt.Errorf("write orphan metadata delete batch: %w", err)
	}
	return nil
}

func loadForkLCABlockAndRoot(chain *rawdb.ChainDB, db ethdb.KeyValueReader, lcaHash tcommon.Hash) (*types.Block, tcommon.Hash, error) {
	num, ok, err := rawdb.ReadBlockNumberStrict(chain, lcaHash)
	if err != nil {
		return nil, tcommon.Hash{}, fmt.Errorf("load LCA block %x number: %w", lcaHash, err)
	}
	if !ok {
		return nil, tcommon.Hash{}, fmt.Errorf("LCA block %x has no block number", lcaHash)
	}
	block, ok, err := rawdb.ReadBlockStrict(chain, num)
	if err != nil {
		return nil, tcommon.Hash{}, fmt.Errorf("load LCA block %d (%x): %w", num, lcaHash, err)
	}
	if !ok {
		return nil, tcommon.Hash{}, fmt.Errorf("LCA block %d (%x) not found in DB", num, lcaHash)
	}
	if block.Hash() != lcaHash {
		return nil, tcommon.Hash{}, fmt.Errorf("LCA block %d hash mismatch: have %x want %x", num, block.Hash(), lcaHash)
	}
	root, ok, err := rawdb.ReadBlockStateRootStrict(chain, lcaHash)
	if err != nil {
		return nil, tcommon.Hash{}, fmt.Errorf("load LCA block %d (%x) state root: %w", num, lcaHash, err)
	}
	if ok {
		return block, root, nil
	}
	if num == 0 {
		root, ok, err := rawdb.ReadGenesisStateRootStrict(db)
		if err != nil {
			return nil, tcommon.Hash{}, fmt.Errorf("load LCA genesis state root: %w", err)
		}
		if !ok || root == (tcommon.Hash{}) {
			return nil, tcommon.Hash{}, errors.New("load LCA genesis state root: missing")
		}
		return block, root, nil
	}
	return nil, tcommon.Hash{}, errors.New("LCA internal state root missing; fresh-genesis resync required")
}

// LastInsertTime returns when the last block was successfully inserted.
func (bc *BlockChain) LastInsertTime() time.Time {
	return time.Unix(0, bc.lastInsertNano.Load())
}

// StateDB returns the state database for reading state.
func (bc *BlockChain) StateDB() *state.Database {
	return bc.stateDB
}

// StateRootAtBlock returns the post-apply state root for the block at the
// given number, or the zero hash if either the block or its state root is
// missing. Used by the solid / PBFT HTTP variants to open StateDB at the
// solid / PBFT-confirmed head rather than the live head — without this,
// /walletsolidity/getaccount returns live (possibly-reorgable) balances,
// which is the bug the audit's "Solidity API isolation" P1 called out.
func (bc *BlockChain) StateRootAtBlock(num uint64) tcommon.Hash {
	root, ok, err := bc.stateRootAtBlockStrict(num)
	if err == nil && ok {
		return root
	}
	return tcommon.Hash{}
}

func (bc *BlockChain) stateRootAtBlockStrict(num uint64) (tcommon.Hash, bool, error) {
	if bc == nil {
		return tcommon.Hash{}, false, errors.New("state root at block: nil blockchain")
	}
	if current := bc.CurrentBlock(); current != nil && num > current.Number() {
		return tcommon.Hash{}, false, nil
	}
	block, ok, err := rawdb.ReadBlockStrict(bc.chaindb, num)
	if err != nil {
		return tcommon.Hash{}, false, fmt.Errorf("read block %d for state root: %w", num, err)
	}
	if !ok {
		return tcommon.Hash{}, false, nil
	}
	return bc.stateRootForKnownBlockStrict(block)
}

func (bc *BlockChain) stateRootForKnownBlockStrict(block *types.Block) (tcommon.Hash, bool, error) {
	if bc == nil {
		return tcommon.Hash{}, false, errors.New("state root for block: nil blockchain")
	}
	if block == nil {
		return tcommon.Hash{}, false, errors.New("state root for block: nil block")
	}
	root, ok, err := rawdb.ReadBlockStateRootStrict(bc.chaindb, block.Hash())
	if err != nil {
		return tcommon.Hash{}, false, fmt.Errorf("state root for block %d (%x): %w", block.Number(), block.Hash(), err)
	}
	if ok {
		return root, true, nil
	}
	if block.Number() == 0 {
		root, ok, err := rawdb.ReadGenesisStateRootStrict(bc.db)
		if err != nil {
			return tcommon.Hash{}, false, fmt.Errorf("state root for genesis block: %w", err)
		}
		if !ok || root == (tcommon.Hash{}) {
			return tcommon.Hash{}, false, nil
		}
		return root, true, nil
	}
	return tcommon.Hash{}, false, nil
}

// HeadStateRoot returns the post-apply state root of the canonical head
// block. The block proto itself no longer carries `account_state_root`
// (java-tron parity), so callers that want to open a StateDB at head
// must use this helper rather than `block.AccountStateRoot()`.
func (bc *BlockChain) HeadStateRoot() tcommon.Hash {
	head := bc.CurrentBlock()
	if root := rawdb.ReadBlockStateRoot(bc.chaindb, head.Hash()); root != (tcommon.Hash{}) {
		return root
	}
	if head.Number() == 0 {
		return rawdb.ReadGenesisStateRoot(bc.db)
	}
	return tcommon.Hash{}
}

// DB returns the underlying key-value store.
func (bc *BlockChain) DB() ethdb.KeyValueStore {
	return bc.db
}

// ChainDB returns the composite chain database (hot KV store + ancient
// reader). Callers that need to read chain accessors migrated by the
// slice-2 freezer work (`rawdb.ReadBlock`, `rawdb.ReadBlockNumber`,
// `rawdb.ReadTransactionInfo*`, `rawdb.ReadBlockStateRoot`) should use
// this handle so frozen blocks fall through to the ancient store.
//
// Reads on the freezer pass under no chain mutex — the freezer is
// append-only and threadsafe. Slice-2 ships with a `NoopAncient` reader,
// so behavior is byte-identical to a plain KV until slice 3 attaches a
// real `*freezer.Freezer`.
func (bc *BlockChain) ChainDB() *rawdb.ChainDB {
	return bc.chaindb
}

// BufferedDB returns a read-only view that consults the in-memory applyBlock
// buffer first, then falls through to the disk store. Legacy rawdb-shaped
// mirrors can remain buffered until their block is solidified, so non-rooted
// compatibility readers use this view to observe the canonical head.
func (bc *BlockChain) BufferedDB() ethdb.KeyValueReader {
	return bc.buffer
}

// BufferedDPInt64 reads a single DynamicProperties int64 key through the
// in-memory buffer overlay so DP changes from prior blocks not yet flushed
// to disk are visible. Falls back to state.DefaultDPInt64 when the key is
// absent in both buffer and disk, mirroring the per-key branch in
// state.LoadDynamicProperties.
//
// Hot callers (PBFT BlockHook) use this in place of a bare
// rawdb.ReadDynamicProperty(bc.db, ...) so they see the just-applied block's
// DP writes. It reads the in-memory head snapshot (refreshed each block under
// chainmu), which is as fresh as the buffer AND carries the rooted keys that
// Phase 3b moved out of the flat dp- store into the system-account KV — a
// dp- point read would now miss every rooted key (allow_pbft,
// next_maintenance_time, …) and silently return the default. The stored
// snapshot is immutable after storage, so the no-copy Get is race-free.
func (bc *BlockChain) BufferedDPInt64(name string) int64 {
	bc.dynPropsCacheMu.RLock()
	dp := bc.dynPropsCache
	if dp != nil {
		if val, found := dp.Get(name); found {
			bc.dynPropsCacheMu.RUnlock()
			return val
		}
	}
	bc.dynPropsCacheMu.RUnlock()
	def, _ := state.DefaultDPInt64(name)
	return def
}

// ActiveWitnesses returns the current active witness list.
func (bc *BlockChain) ActiveWitnesses() []tcommon.Address {
	v := bc.activeWitnesses.Load()
	if v == nil {
		return nil
	}
	return slices.Clone(v.([]tcommon.Address))
}

// PreviousActiveWitnesses returns the previous active witness list captured
// prior to the most recent maintenance rotation (nil if none recorded yet).
func (bc *BlockChain) PreviousActiveWitnesses() []tcommon.Address {
	v := bc.previousActiveWitnesses.Load()
	if v == nil {
		return nil
	}
	return slices.Clone(v.([]tcommon.Address))
}

// SetActiveWitnesses updates the active witness list in memory and stages it
// into the rooted system-KV on statedb (Phase 3c). java-tron keeps the active
// set in a revoking store (WitnessScheduleStore extends TronStoreWithRevoking),
// so it must rewind with the rest of consensus state on a fork rewind across a
// maintenance boundary; rooting it into the block's state root gives that
// rewindability plus historical-height recovery. The in-memory atomic is the
// fast read path for ActiveWitnesses(); switchFork and the applyBlock error
// defer reload it from the system-KV at the rewound root.
//
// The sole production caller is applyBlock's maintenance branch, with statedb
// open at the block being applied (the write is committed by applyBlock's
// statedb.Commit, alongside the rooted dynprops).
func (bc *BlockChain) SetActiveWitnesses(statedb *state.StateDB, witnesses []tcommon.Address) error {
	if prev := bc.ActiveWitnesses(); len(prev) > 0 {
		bc.previousActiveWitnesses.Store(append([]tcommon.Address(nil), prev...))
	}
	bc.activeWitnesses.Store(slices.Clone(witnesses))
	return statedb.WriteActiveWitnesses(witnesses)
}

// WitnessPermissionAddress resolves the delegated witness-signing key for addr
// at the current chain head when allow_multi_sign == 1. Fails closed on state
// open or lookup errors.
func (bc *BlockChain) WitnessPermissionAddress(addr tcommon.Address) (tcommon.Address, bool) {
	if bc == nil {
		return tcommon.Address{}, false
	}
	if bc.BufferedDPInt64("allow_multi_sign") != 1 {
		return addr, true
	}
	statedb, _, releaseView, err := bc.openCommittedHeadStateView()
	if err != nil || statedb == nil {
		return tcommon.Address{}, false
	}
	defer releaseView()
	if !statedb.AccountExists(addr) {
		return tcommon.Address{}, false
	}
	perm, err := statedb.AccountPermissionByID(addr, 1)
	if err != nil {
		return tcommon.Address{}, false
	}
	if perm != nil && len(perm.GetKeys()) != 0 {
		return tcommon.BytesToAddress(perm.GetKeys()[0].GetAddress()), true
	}
	return statedb.WitnessPermissionAddress(addr), true
}

// SetActiveWitnessesForTest overwrites the in-memory active-witness atomic only
// (no rooted write). TEST-ONLY: lets tests stage an active set without applying
// a real block, mirroring SetDynPropsCacheForTest.
func (bc *BlockChain) SetActiveWitnessesForTest(witnesses []tcommon.Address) {
	bc.activeWitnesses.Store(slices.Clone(witnesses))
}

func (bc *BlockChain) recordCommitFailure(err error) {
	if err != nil {
		bc.commitErr.CompareAndSwap(nil, &err)
	}
}

type chainRuntimeCaches struct {
	active, previous []tcommon.Address
	dp               *state.DynamicProperties
	rewards          *cycleRewardAccumulator
}

// A root alone does not restrict flat latest-domain reads to the ancestor.
func (bc *BlockChain) readRuntimeCaches(head *types.Block, root tcommon.Hash) (*chainRuntimeCaches, error) {
	if root == (tcommon.Hash{}) {
		return nil, errors.New("missing state root for runtime caches")
	}
	view, _, err := bc.buffer.NewCommittedReadViewThroughDynamic(func() (uint64, bool) { return head.Number(), true })
	if err != nil {
		return nil, err
	}
	defer view.Close()
	sdb, err := bc.openState(root)
	if err != nil {
		return nil, err
	}
	sdb.SetAccountKVIndexStore(view)
	sdb.SetStateCodeReader(view)
	active := sdb.ReadActiveWitnesses()
	if err := sdb.Error(); err != nil {
		return nil, err
	}
	prevReader := &witnessScheduleReader{scheduleStore: view}
	prev := rawdb.ReadPreviousShuffledWitnesses(prevReader)
	if prevReader.err != nil {
		return nil, prevReader.err
	}
	dp, err := state.LoadDynamicPropertiesStrict(view, sdb)
	if err != nil {
		return nil, err
	}
	if err := sdb.Error(); err != nil {
		return nil, err
	}
	rewards, err := newCycleRewardAccumulator(view)
	if err != nil {
		return nil, fmt.Errorf("load cycle reward pending accumulator: %w", err)
	}
	return &chainRuntimeCaches{active, prev, dp, rewards}, nil
}

type scheduleStore interface {
	ethdb.KeyValueReader
	IsKeyNotFound(error) bool
}
type witnessScheduleReader struct {
	scheduleStore
	err error
}

func (r *witnessScheduleReader) Get(k []byte) ([]byte, error) {
	v, err := r.scheduleStore.Get(k)
	if err != nil && !r.IsKeyNotFound(err) {
		r.err = err
	}
	if len(v)%tcommon.AddressLength != 0 {
		r.err = errors.New("invalid previous witness schedule length")
	}
	return v, err
}

func (bc *BlockChain) installRuntimeCaches(c *chainRuntimeCaches) {
	bc.activeWitnesses.Store(c.active)
	bc.previousActiveWitnesses.Store(c.previous)
	bc.storeDynPropsCache(c.dp)
	bc.cycleRewards = c.rewards
}

func (bc *BlockChain) reloadRuntimeCaches(head *types.Block) error {
	root, err := readRestartSyncStateRoot(bc.chaindb, head)
	if err != nil {
		return err
	}
	c, err := bc.readRuntimeCaches(head, root)
	if err != nil {
		return fmt.Errorf("reload head %d: %w", head.Number(), err)
	}
	bc.installRuntimeCaches(c)
	return nil
}

func (bc *BlockChain) reloadActiveWitnesses(root tcommon.Hash) {
	sdb := bc.sysKVAt(root)
	if sdb == nil {
		return
	}
	active := sdb.ReadActiveWitnesses()
	if err := sdb.Error(); err != nil {
		bc.recordCommitFailure(err)
		return
	}
	reader := &witnessScheduleReader{scheduleStore: bc.buffer}
	previous := rawdb.ReadPreviousShuffledWitnesses(reader)
	if reader.err != nil {
		bc.recordCommitFailure(reader.err)
		return
	}
	bc.activeWitnesses.Store(active)
	bc.previousActiveWitnesses.Store(previous)
}

func (bc *BlockChain) sysKVAt(root tcommon.Hash) *state.StateDB {
	if root == (tcommon.Hash{}) {
		bc.recordCommitFailure(errors.New("missing system state root"))
		return nil
	}
	sdb, err := bc.openState(root)
	if err != nil {
		bc.recordCommitFailure(err)
		return nil
	}
	return sdb
}

func (bc *BlockChain) openState(root tcommon.Hash) (*state.StateDB, error) {
	if bc.stateOpenHook != nil {
		bc.stateOpenHook(root)
	}
	statedb, err := state.New(root, bc.stateDB)
	if err != nil {
		return nil, err
	}
	if err := bc.prepareOpenState(statedb); err != nil {
		return nil, err
	}
	return statedb, nil
}

func (bc *BlockChain) openCommittedHeadStateView() (*state.StateDB, ethdb.KeyValueReader, func(), error) {
	return bc.committedStateView(nil)
}

func (bc *BlockChain) committedStateView(out **types.Block) (*state.StateDB, ethdb.KeyValueReader, func(), error) {
	if bc == nil || bc.closed.Load() {
		return nil, nil, nil, ErrBlockChainClosed
	}
	if bc.buffer != nil {
		bc.archiveSnapshotMu.RLock()
		if bc.closed.Load() {
			bc.archiveSnapshotMu.RUnlock()
			return nil, nil, nil, ErrBlockChainClosed
		}
		if errPtr := bc.commitErr.Load(); errPtr != nil {
			bc.archiveSnapshotMu.RUnlock()
			return nil, nil, nil, fmt.Errorf("settle head state snapshot: %w", *errPtr)
		}
		var capturedHead *types.Block
		snap, _, snapErr := bc.buffer.NewCommittedReadViewThroughDynamic(func() (uint64, bool) {
			h := bc.archiveReadableHead()
			if h == nil {
				return 0, false
			}
			capturedHead = h
			return h.Number(), true
		})
		if snapErr == nil && snap != nil && capturedHead != nil {
			chainView := bc.chaindb.CloneWithKeyValueStore(readOnlySnapshotKVStore{snap})
			root, ok, err := stateRootForKnownBlockStrictInView(chainView, snap, capturedHead)
			if err != nil || !ok {
				_ = snap.Close()
				bc.archiveSnapshotMu.RUnlock()
				if err != nil {
					return nil, nil, nil, err
				}
				return nil, nil, nil, fmt.Errorf("state root for committed head block %d not available", capturedHead.Number())
			}
			sdb, err := bc.openState(root)
			if err != nil {
				_ = snap.Close()
				bc.archiveSnapshotMu.RUnlock()
				return nil, nil, nil, err
			}
			sdb.SetStateCodeReader(snap)
			sdb.SetAccountKVIndexStore(snap)
			sdb.SetShortLivedReadView()
			if out != nil {
				// Admission also consults the live duplicate indexes. Keep
				// them on the same branch as this view until validation ends.
				*out = capturedHead
				return sdb, snap, func() { _ = snap.Close(); bc.archiveSnapshotMu.RUnlock() }, nil
			}
			bc.archiveSnapshotMu.RUnlock()
			return sdb, snap, func() { _ = snap.Close() }, nil
		}
		if snap != nil {
			_ = snap.Close()
		}
		bc.archiveSnapshotMu.RUnlock()
		if snapErr == nil {
			snapErr = errors.New("committed head state view unavailable")
		}
		return nil, nil, nil, snapErr
	}
	if out != nil {
		*out = bc.CurrentBlock()
	}
	sdb, err := bc.openState(bc.HeadStateRoot())
	if err != nil {
		return nil, nil, nil, err
	}
	sdb.SetShortLivedReadView()
	return sdb, bc.buffer, func() {}, nil
}

func (bc *BlockChain) openCurrentState() (*state.StateDB, error) {
	current := bc.CurrentBlock()
	root, ok, err := bc.stateRootForKnownBlockStrict(current)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("state root for current block %d not available", current.Number())
	}
	return bc.openState(root)
}

func (bc *BlockChain) prepareOpenState(statedb *state.StateDB) error {
	if setter, ok := any(statedb).(interface{ SetBlackholeAddress(tcommon.Address) }); ok {
		setter.SetBlackholeAddress(bc.BlackholeAddress())
	}
	if err := bc.configureStateCodeColdHistory(statedb); err != nil {
		return err
	}
	// Code rows are immutable and content-addressed. Read them through the
	// blockbuffer so repeated calls share its bounded durable-base cache; keep
	// writes on StateDB's existing durable writer.
	statedb.SetStateCodeReader(bc.buffer)
	statedb.SetAccountKVIndexStore(bc.buffer)
	return nil
}

func (bc *BlockChain) configureStateCodeColdHistory(statedb *state.StateDB) error {
	if statedb == nil || bc.stateCodeColdHistory == nil {
		return nil
	}
	head := bc.CurrentBlock()
	if head == nil {
		return nil
	}
	// Canonical-head contract bytecode is strictly content-addressed by keccak256.
	// Passing math.MaxUint64 ensures cold CodeDomain fallback never misses cold
	// segments published during a long StateDB reuse range and never degrades to
	// head.Number() when head's state-tx-range row is still buffered or pruned.
	// Historical archive readers override this cutoff explicitly per query block.
	statedb.SetCodeColdHistory(bc.stateCodeColdHistory, math.MaxUint64)
	return nil
}

// SetFlushSolidifiedOnClose configures Close() to flush only up to
// latest_solidified_block_num on multi-SR chains so graceful restarts never
// cement unsolidified blocks into durable storage.
func (bc *BlockChain) SetFlushSolidifiedOnClose(enabled bool) {
	if bc == nil {
		return
	}
	bc.flushSolidifiedOnClose.Store(enabled)
}

type deferredBlockHookEvent struct {
	block             *types.Block
	wasMaintenance    bool
	maintOldWitnesses []tcommon.Address
	maintNewWitnesses []tcommon.Address
	pbftBlockEpoch    int64
	pbftMaintEpoch    int64
	isForkSwitch      bool
}

func (bc *BlockChain) dispatchBlockHooks(ev deferredBlockHookEvent) {
	ev.maintOldWitnesses = slices.Clone(ev.maintOldWitnesses)
	ev.maintNewWitnesses = slices.Clone(ev.maintNewWitnesses)
	if ev.isForkSwitch {
		bc.deferredForkHookMu.Lock()
		bc.deferredForkHooks = append(bc.deferredForkHooks, ev)
		bc.deferredForkHookMu.Unlock()
		return
	}
	bc.fireBlockHooks(ev, true)
}

func (bc *BlockChain) clearDeferredForkHooks() {
	bc.deferredForkHookMu.Lock()
	bc.deferredForkHooks = nil
	bc.deferredForkHookMu.Unlock()
}

func (bc *BlockChain) flushDeferredForkHooks() {
	bc.deferredForkHookMu.Lock()
	pending := bc.deferredForkHooks
	bc.deferredForkHooks = nil
	bc.deferredForkHookMu.Unlock()
	for i, ev := range pending {
		bc.fireBlockHooks(ev, i == len(pending)-1)
	}
}

func (bc *BlockChain) fireBlockHooks(ev deferredBlockHookEvent, isTip bool) {
	// Fire maintenance hooks first so the SRL PBFT message goes out before
	// the block PREPREPARE — matches java-tron MaintenanceManager.applyBlock
	// ordering (srPrePrepare at line 72, blockPrePrepare at line 81). Block
	// #1 advances the grid but doesn't run doMaintenance, so java skips
	// srPrePrepare too (line 70 guard `if (blockNum != 1)`).
	if ev.wasMaintenance && ev.block.Number() != 1 {
		if bc.witnessSetObserver != nil && ev.maintOldWitnesses != nil {
			bc.witnessSetObserver(slices.Clone(ev.maintOldWitnesses), slices.Clone(ev.maintNewWitnesses))
		}
		bc.maintHookMu.Lock()
		mhooks := bc.maintHooks
		bc.maintHookMu.Unlock()
		for _, h := range mhooks {
			h(ev.block, slices.Clone(ev.maintNewWitnesses))
		}
		bc.pbftMaintHookMu.Lock()
		pmhooks := bc.pbftMaintHooks
		bc.pbftMaintHookMu.Unlock()
		for _, h := range pmhooks {
			h(ev.block, slices.Clone(ev.maintNewWitnesses), ev.pbftMaintEpoch, ev.isForkSwitch)
		}
	}

	bc.blockHookMu.Lock()
	hooks := bc.blockHooks
	bc.blockHookMu.Unlock()
	for _, h := range hooks {
		h(ev.block)
	}
	if isTip {
		bc.tipBlockHookMu.Lock()
		tipHooks := bc.tipBlockHooks
		bc.tipBlockHookMu.Unlock()
		for _, h := range tipHooks {
			h(ev.block)
		}
	}
	bc.pbftBlockHookMu.Lock()
	pbhooks := bc.pbftBlockHooks
	bc.pbftBlockHookMu.Unlock()
	for _, h := range pbhooks {
		h(ev.block, ev.pbftBlockEpoch, ev.isForkSwitch)
	}
}

// cleanupOrphanedMetadataAboveHead removes canonical-only metadata rows written
// directly to bc.db ahead of the durable HEAD (e.g. from writeBlockMetadataBatch
// before a SIGKILL crash or solidified-only graceful close). Stored block bodies
// (b-) are preserved for offline stored-replay workflows, while stale tx-/ti-/
// bsr-/bh-/bnh-/tib-/btrace- rows above headNum are deleted so a subsequent fork
// never hits a false ErrDuplicateTransaction or stale hash lookup.
func (bc *BlockChain) cleanupOrphanedMetadataAboveHead(headNum uint64) error {
	if bc == nil || bc.db == nil {
		return nil
	}
	orphanNums, err := rawdb.HotTransactionInfoBlockNumbersAbove(bc.db, headNum)
	if err != nil {
		return err
	}
	batch := newCacheInvalidatingBatch(bc.db.NewBatch(), bc.buffer)
	defer batch.Close()
	deletedAccountTraces := 0
	// Delete ALL persisted hot per-account balance-trace rows (atrace-) above
	// headNum BEFORE removing bnh-/btrace-/tib-. Walking atrace- directly also
	// removes accounts touched without a non-zero balance operation (such as
	// zero-balance contract self-destruction) and any rows left after partial
	// crash recovery.
	if headNum < math.MaxInt64 {
		if err := rawdb.IterateAccountTraceRows(bc.db, int64(headNum+1), math.MaxInt64, func(owner []byte, blockNum int64, _ int64) (bool, error) {
			if err := rawdb.DeleteAccountTrace(batch, owner, blockNum); err != nil {
				return false, fmt.Errorf("delete orphaned account trace for block %d owner %x: %w", blockNum, owner, err)
			}
			deletedAccountTraces++
			return true, nil
		}); err != nil {
			return fmt.Errorf("iterate orphaned account traces above %d: %w", headNum, err)
		}
	}
	deletedPbftBlockSigns := 0
	if dp := bc.cachedDynProps(); dp != nil && dp.NextMaintenanceTime() > 0 {
		n, err := rawdb.DeleteSrSignDataAbove(bc.db, batch, dp.NextMaintenanceTime())
		if err != nil {
			return err
		}
		deletedPbftBlockSigns += n
	}
	if headNum < math.MaxInt64 {
		n, err := rawdb.DeleteBlockSignDataAbove(bc.db, batch, int64(headNum))
		if err != nil {
			return fmt.Errorf("delete orphaned pbft block sign data above %d: %w", headNum, err)
		}
		deletedPbftBlockSigns += n
		if curPbft, _, err := rawdb.ReadLatestPbftBlockNumStrict(bc.db); err != nil {
			return err
		} else if curPbft > int64(headNum) {
			if err := rawdb.ClampLatestPbftBlockNum(bc.db, batch, int64(headNum)); err != nil {
				return fmt.Errorf("clamp latest pbft block num above %d: %w", headNum, err)
			}
			deletedPbftBlockSigns++
		}
	}
	if idx := bc.loadUnfrozenTxIndex(); idx != nil {
		idx.RewindAfter(headNum)
	}
	deletedOrphanedHistory := 0
	var cleanedOrphanedCallTraces bool
	clampedDerivedStages := 0
	if bc.archiveJournal == nil {
		if n, err := rawdb.CleanupOrphanedStateHistoryAbove(bc.db, headNum); err != nil {
			return fmt.Errorf("cleanup orphaned state history above %d: %w", headNum, err)
		} else {
			deletedOrphanedHistory = n
		}
		var err error
		cleanedOrphanedCallTraces, err = rawdb.CleanupOrphanedCallTracesAbove(bc.db, headNum)
		if err != nil {
			return fmt.Errorf("cleanup orphaned call traces above %d: %w", headNum, err)
		}
		for _, stage := range []rawdb.StageID{rawdb.StageStateHistoryIndex, rawdb.StageCallTraceIndex} {
			row, present, sErr := rawdb.ReadStageProgressRow(bc.db, stage)
			if sErr != nil {
				return fmt.Errorf("read %s stage progress during post-head cleanup: %w", stage, sErr)
			}
			if present && row.BlockNum > headNum {
				headHash, hasHeadHash, hErr := rawdb.ReadBlockHashByNumberStrict(bc.chaindb, headNum)
				if hErr != nil {
					return fmt.Errorf("read head hash %d for %s clamp: %w", headNum, stage, hErr)
				}
				if hasHeadHash && headHash != (tcommon.Hash{}) {
					if err := rawdb.WriteStageProgressWithHash(batch, stage, headNum, headHash); err != nil {
						return fmt.Errorf("clamp %s above %d: %w", stage, headNum, err)
					}
				} else if err := rawdb.WriteStageProgress(batch, stage, headNum); err != nil {
					return fmt.Errorf("clamp %s above %d: %w", stage, headNum, err)
				}
				clampedDerivedStages++
			}
		}
	}
	if len(orphanNums) == 0 && deletedAccountTraces == 0 && deletedPbftBlockSigns == 0 && deletedOrphanedHistory == 0 && !cleanedOrphanedCallTraces && clampedDerivedStages == 0 {
		return nil
	}
	deletedTxIndexes := 0
	for _, num := range orphanNums {
		block, foundBlock, err := rawdb.ReadBlockStrict(bc.chaindb, num)
		if err != nil {
			return fmt.Errorf("read orphaned block %d: %w", num, err)
		}
		if foundBlock && block != nil && block.Number() == num {
			blockHash := block.Hash()
			if err := rawdb.DeleteBlockNumber(batch, blockHash); err != nil {
				return fmt.Errorf("delete orphaned block number %d (%x): %w", num, blockHash, err)
			}
			rawdb.DeleteBlockStateRoot(batch, blockHash)
			if err := rawdb.DeleteBlockNumberHash(batch, num); err != nil {
				return fmt.Errorf("delete orphaned block number hash %d: %w", num, err)
			}
			var txKeyBuf [64]byte
			for _, tx := range block.Transactions() {
				hashes, n := rawdb.TransactionIndexHashes(tx)
				for i := 0; i < n; i++ {
					txHash := hashes[i]
					txNum, found, err := rawdb.ReadHotTransactionIndexStrict(bc.db, txHash[:])
					if err != nil {
						return fmt.Errorf("read orphaned tx index %x: %w", txHash, err)
					}
					if found && txNum > headNum {
						if err := rawdb.DeleteTransactionIndexInto(batch, txKeyBuf[:], txHash[:]); err != nil {
							return fmt.Errorf("delete orphaned tx index %x: %w", txHash, err)
						}
						if err := rawdb.DeleteTransactionInfoInto(batch, txKeyBuf[:], txHash[:]); err != nil {
							return fmt.Errorf("delete orphaned tx info %x: %w", txHash, err)
						}
						deletedTxIndexes++
					}
				}
			}
		}
		if err := rawdb.DeleteBlockBalanceTrace(batch, int64(num)); err != nil {
			return fmt.Errorf("delete orphaned balance trace for block %d: %w", num, err)
		}
		// Delete the discovery key (tib-) last so a failed cleanup never drops
		// the marker needed to retry on the next startup.
		if err := rawdb.DeleteTransactionInfosByBlock(batch, num); err != nil {
			return fmt.Errorf("delete orphaned tx infos for block %d: %w", num, err)
		}
	}
	if err := batch.Write(); err != nil {
		return fmt.Errorf("write orphaned post-head metadata cleanup batch: %w", err)
	}
	log.Info("Cleaned orphaned post-head block metadata",
		"head", headNum, "orphanBlocks", len(orphanNums), "deletedTxIndexes", deletedTxIndexes)
	return nil
}

// HeadStateSeq returns the current head-state seqlock counter. Odd values
// indicate a head/buffer state transition is in progress; even values are
// stable generations.
func (bc *BlockChain) HeadStateSeq() uint64 {
	if bc == nil {
		return 0
	}
	return bc.headStateSeq.Load()
}

func (bc *BlockChain) beginHeadStateTransition() {
	bc.headStateTransitionMu.Lock()
	if bc.headStateTransitionDepth == 0 {
		bc.headStateSeq.Add(1)
	}
	bc.headStateTransitionDepth++
	bc.headStateTransitionMu.Unlock()
}

func (bc *BlockChain) endHeadStateTransition() {
	bc.headStateTransitionMu.Lock()
	if bc.headStateTransitionDepth > 0 {
		bc.headStateTransitionDepth--
		if bc.headStateTransitionDepth == 0 {
			bc.headStateSeq.Add(1)
		}
	}
	bc.headStateTransitionMu.Unlock()
}

func (bc *BlockChain) cachedDynProps() *state.DynamicProperties {
	bc.dynPropsCacheMu.RLock()
	if bc.dynPropsCache != nil {
		dp := bc.dynPropsCache.Copy()
		bc.dynPropsCacheMu.RUnlock()
		return dp
	}
	bc.dynPropsCacheMu.RUnlock()
	return bc.loadRuntimeDynProps(bc.HeadStateRoot())
}

func (bc *BlockChain) storeDynPropsCache(dp *state.DynamicProperties) {
	if dp == nil {
		return
	}
	bc.storeDynPropsCacheWithReuse(dp.Copy(), false)
}

func (bc *BlockChain) copyDynPropsForCommit(src *state.DynamicProperties) *state.DynamicProperties {
	bc.dynPropsCacheMu.Lock()
	var dst *state.DynamicProperties
	if n := len(bc.dynPropsCopyPool); n > 0 {
		dst = bc.dynPropsCopyPool[n-1]
		bc.dynPropsCopyPool[n-1] = nil
		bc.dynPropsCopyPool = bc.dynPropsCopyPool[:n-1]
	}
	bc.dynPropsCacheMu.Unlock()
	return src.CopyInto(dst)
}

func (bc *BlockChain) storeReusableDynPropsCache(dp *state.DynamicProperties) {
	bc.storeDynPropsCacheWithReuse(dp, true)
}

func (bc *BlockChain) storeDynPropsCacheWithReuse(dp *state.DynamicProperties, reusable bool) {
	if dp == nil {
		return
	}
	var flags uint32
	if dp.AllowSameTokenName() {
		flags |= readAheadDPFlagAllowSameTokenName
	}
	if dp.AllowOptimizeTvmStorage() || dp.AllowOptimizeTvmStorageKey() {
		flags |= readAheadDPFlagUseOptimizedStorage
	}
	if dp.SupportUnfreezeDelay() {
		flags |= readAheadDPFlagAllowStakeV2
	}
	bc.readAheadDPFlags.Store(flags)
	bc.dynPropsCacheMu.Lock()
	old := bc.dynPropsCache
	oldReusable := bc.dynPropsCacheReusable
	bc.dynPropsCache = dp
	bc.dynPropsCacheReusable = reusable
	if oldReusable && old != dp && len(bc.dynPropsCopyPool) < maxCommitPipelineDepth+1 {
		bc.dynPropsCopyPool = append(bc.dynPropsCopyPool, old)
	}
	bc.dynPropsCacheMu.Unlock()
}

// SetDynPropsCacheForTest overwrites the in-memory dynamic-properties head
// snapshot. TEST-ONLY: production refreshes the cache through applyBlock; this
// lets participation / maintenance tests stage a specific DP value (including
// rooted keys that no longer live in flat dp-) without applying real blocks.
func (bc *BlockChain) SetDynPropsCacheForTest(dp *state.DynamicProperties) {
	bc.storeDynPropsCache(dp)
}

// reloadDynPropsCache rebuilds the head dynprops snapshot after a fork rewind.
// rootAt is the LCA state root: derived keys come from the (already rewound)
// buffer, rooted keys from the system-KV at that root. It must be passed
// explicitly because the caller rewinds currentBlock AFTER this runs, so
// HeadStateRoot() would still point at the pre-switch head.
func (bc *BlockChain) reloadDynPropsCache(rootAt tcommon.Hash) {
	bc.storeDynPropsCache(bc.loadRuntimeDynProps(rootAt))
}

func (bc *BlockChain) loadRuntimeDynProps(rootAt tcommon.Hash) *state.DynamicProperties {
	sdb := bc.sysKVAt(rootAt)
	if sdb == nil {
		return nil
	}
	dp, err := state.LoadDynamicPropertiesStrict(bc.buffer, sdb)
	if err = errors.Join(err, sdb.Error()); err != nil {
		bc.recordCommitFailure(err)
		return nil
	}
	return dp
}

func (bc *BlockChain) reloadCycleRewardsFromBuffer() error {
	acc, err := newCycleRewardAccumulator(bc.buffer)
	if err != nil {
		return err
	}
	bc.cycleRewards = acc
	return nil
}

// BlackholeAddress is immutable, even when account names can be reassigned.
func (bc *BlockChain) BlackholeAddress() tcommon.Address {
	if bc != nil && bc.blackholeAddr != (tcommon.Address{}) {
		return bc.blackholeAddr
	}
	return params.BlackholeAddress
}

func genesisBlackhole(db ethdb.KeyValueReader, block *types.Block) (tcommon.Address, error) {
	switch block.Hash() {
	case params.MainnetGenesisHash:
		return params.BlackholeAddress, nil
	case params.NileGenesisHash:
		return tcommon.BytesToAddress(tcommon.FromHex("412576ed42ef309f840211bae07c859ef1f2c2dabd")), nil
	}
	if addr, ok, err := rawdb.ReadGenesisBlackholeAddressStrict(db); err != nil {
		return tcommon.Address{}, err
	} else if ok {
		return addr, nil
	}
	hash, payload, ok, err := rawdb.ReadStateGenesisRecipe(db)
	if err != nil {
		return tcommon.Address{}, err
	}
	if ok && hash == block.Hash() {
		var gen params.Genesis
		if err := json.Unmarshal(payload, &gen); err != nil {
			return tcommon.Address{}, err
		}
		return gen.BlackholeAddress(), nil
	}
	for _, tx := range block.Transactions() {
		if tx == nil || tx.ContractType() != corepb.Transaction_Contract_TransferContract {
			continue
		}
		var tr contractpb.TransferContract
		if err := proto.Unmarshal(tx.Contract().GetParameter().GetValue(), &tr); err == nil && tr.Amount == math.MinInt64 && len(tr.ToAddress) == tcommon.AddressLength {
			return tcommon.BytesToAddress(tr.ToAddress), nil
		}
	}
	return params.BlackholeAddress, nil
}

func (bc *BlockChain) effectiveGenesisHash() tcommon.Hash {
	if bc.config != nil && bc.config.GenesisHash != (tcommon.Hash{}) {
		return bc.config.GenesisHash
	}
	if bc.genesisBlock != nil {
		return bc.genesisBlock.Hash()
	}
	return tcommon.Hash{}
}

func (bc *BlockChain) cachedStandbyPaySet(statedb *state.StateDB, cycle int64, sortOpt bool) *standbyWitnessPaySet {
	if bc.standbyPayCache == nil || bc.standbyPayCache.cycle != cycle {
		bc.standbyPayCache = buildStandbyWitnessPaySet(bc.buffer, statedb, cycle, sortOpt)
	}
	if bc.standbyPayCache != nil {
		// Cache validity across StateDB instances is maintained by explicit
		// invalidation after ranking mutations. Rebind the diagnostic generation
		// to this block's execution view so in-block mutations are still caught.
		bc.standbyPayCache.stateVersion = statedb.StandbyWitnessVersion()
	}
	return bc.standbyPayCache
}

func (bc *BlockChain) invalidateStandbyPayCache() {
	bc.standbyPayCache = nil
}

func (bc *BlockChain) rewardAccountAddresses(blockWitness tcommon.Address, standby *standbyWitnessPaySet) []tcommon.Address {
	for addr := range bc.rewardAcctSeen {
		delete(bc.rewardAcctSeen, addr)
	}
	addrs := bc.rewardAcctAddrs[:0]
	if blockWitness != (tcommon.Address{}) {
		bc.rewardAcctSeen[blockWitness] = struct{}{}
		addrs = append(addrs, blockWitness)
	}
	if standby != nil {
		for _, w := range standby.witnesses {
			if _, ok := bc.rewardAcctSeen[w.addr]; ok {
				continue
			}
			bc.rewardAcctSeen[w.addr] = struct{}{}
			addrs = append(addrs, w.addr)
		}
	}
	bc.rewardAcctAddrs = addrs
	return addrs
}

func (bc *BlockChain) preloadRewardAccounts(statedb *state.StateDB, addrs []tcommon.Address) {
	if len(addrs) == 0 || len(bc.rewardAcctCache) == 0 {
		return
	}
	for _, addr := range addrs {
		if snapshot := bc.rewardAcctCache[addr]; snapshot != nil {
			statedb.LoadAccountSnapshotReference(snapshot)
		}
	}
}

func (bc *BlockChain) updateRewardAccountCache(statedb *state.StateDB, addrs []tcommon.Address) {
	if len(addrs) == 0 {
		bc.clearRewardAccountCache()
		return
	}
	for addr := range bc.rewardAcctCache {
		if _, ok := bc.rewardAcctSeen[addr]; !ok {
			delete(bc.rewardAcctCache, addr)
		}
	}
	for _, addr := range addrs {
		if snapshot := statedb.AccountSnapshotReferenceInto(addr, bc.rewardAcctCache[addr]); snapshot != nil {
			bc.rewardAcctCache[addr] = snapshot
		} else {
			delete(bc.rewardAcctCache, addr)
		}
	}
}

func (bc *BlockChain) clearRewardAccountCache() {
	bc.rewardAcctCache = make(map[tcommon.Address]*state.AccountSnapshot)
}

func (bc *BlockChain) preloadSystemAccount(statedb *state.StateDB) {
	if bc.systemAcctCache != nil {
		statedb.LoadAccountSnapshotReference(bc.systemAcctCache)
	}
}

// updateSystemAccountCache keeps the hot system-account envelope in memory
// across successful linear block applications. Rooted reward, dynamic-property,
// fork and schedule domains all hang off this account's KV root.
func (bc *BlockChain) updateSystemAccountCache(statedb *state.StateDB) {
	bc.systemAcctCache = statedb.AccountSnapshotReferenceInto(tcommon.SystemAccountAddress, bc.systemAcctCache)
}

func (bc *BlockChain) clearSystemAccountCache() {
	bc.systemAcctCache = nil
}

func (bc *BlockChain) cachedWitnessLatestBlock(statedb *state.StateDB, addr tcommon.Address) int64 {
	if bc.witnessBlockCache == nil {
		bc.witnessBlockCache = make(map[tcommon.Address]int64)
	}
	if num, ok := bc.witnessBlockCache[addr]; ok {
		return num
	}
	num := statedb.ReadWitnessLatestBlock(addr)
	bc.witnessBlockCache[addr] = num
	return num
}

func (bc *BlockChain) clearWitnessBlockCache() {
	bc.witnessBlockCache = make(map[tcommon.Address]int64)
}

// loadWitnessesIntoState warms witness records for maintenance-only code that
// mutates vote counts through StateDB. Ordinary replay does lazy native-domain
// lookups instead, avoiding a full witness scan on every block.
func (bc *BlockChain) loadWitnessesIntoState(statedb *state.StateDB) {
	witnessAddrs := statedb.ReadWitnessIndex()
	for _, addr := range witnessAddrs {
		_ = statedb.GetWitness(addr)
	}
}

func (bc *BlockChain) updateFork(statedb *state.StateDB, block *types.Block, dynProps *state.DynamicProperties) (updatedVersion, prevVersion int32, activated bool) {
	return bc.updateForkWithWitnesses(statedb, block, dynProps, bc.ActiveWitnesses())
}

func (bc *BlockChain) updateForkWithWitnesses(statedb *state.StateDB, block *types.Block, dynProps *state.DynamicProperties, active []tcommon.Address) (updatedVersion, prevVersion int32, activated bool) {
	slot := -1
	for i, witness := range active {
		if witness == block.WitnessAddress() {
			slot = i
			break
		}
	}
	if slot < 0 {
		return 0, 0, false
	}
	latestVersion := int32(dynProps.VersionNumber())
	updatedVersion, advanced := bc.forkControllerForState(statedb).UpdateJavaAtBlock(
		block.Version(), slot, len(active), latestVersion,
		dynProps.LatestBlockHeaderNumber(),
		dynProps.LatestBlockHeaderTimestamp(), dynProps.MaintenanceTimeInterval(),
	)
	if advanced {
		dynProps.SetVersionNumber(int64(updatedVersion))
		return updatedVersion, latestVersion, true
	}
	return 0, 0, false
}

// NextMaintenanceTime returns the next scheduled maintenance time from dynamic
// properties. Reads the in-memory head snapshot (next_maintenance_time is a
// rooted key; the cache is the freshest committed-head view and avoids a
// system-KV trie open per call).
func (bc *BlockChain) NextMaintenanceTime() int64 {
	return bc.cachedDynProps().NextMaintenanceTime()
}

// ValidateTransaction runs the tx-envelope checks (signature recovery,
// permission lookup, weight summation, operation-bitmask) against the
// current head state. Callers that admit user-supplied transactions —
// HTTP/JSON-RPC backend, peer-tx gossip handler — invoke this before
// pool.Add so a malformed tx never enters the txpool.
//
// Gated on bc.engine for symmetry with the applyBlock-side check: tests
// that don't wire an engine accept unsigned txs into the pool without
// fuss. Production binaries wire the engine and get full validation.
// HasEngine reports whether a consensus engine is wired to this BlockChain
// (always true in production; nil only in lightweight engine-less unit tests).
func (bc *BlockChain) HasEngine() bool {
	return bc != nil && bc.engine != nil
}

// ValidateTransaction performs provisional, stateless TxPool admission at
// one committed head. Pending transactions do not reserve funds or resources.
// buildBlockLocked and InsertBlock run deterministic stateful execution.
func (bc *BlockChain) ValidateTransaction(tx *types.Transaction) error {
	if bc == nil || bc.closed.Load() {
		return ErrBlockChainClosed
	}
	if err := ValidateContractCount(tx); err != nil {
		return err
	}
	if err := ValidateTxAuths(tx); err != nil {
		return err
	}
	if err := ValidateTxAccountCreateType(tx); err != nil {
		return err
	}
	if _, err := actuator.CreateActuator(tx); err != nil {
		return err
	}
	if tx.ContractType() == corepb.Transaction_Contract_ShieldedTransferContract && !zksnark.Available() {
		return fmt.Errorf("shielded merkle tree backend unavailable: %w", zksnark.ErrPedersenUnimplemented)
	}
	var head *types.Block
	permToken := bc.permUpdatedOwners.CurrentToken()
	statedb, taposReader, releaseView, err := bc.committedStateView(&head)
	if err != nil {
		return fmt.Errorf("open head state for tx validation: %w", err)
	}
	defer releaseView()
	dynProps, err := state.LoadDynamicPropertiesStrict(taposReader, statedb)
	if err != nil {
		return err
	}
	if err := statedb.Error(); err != nil {
		return err
	}
	if dynProps.AllowProtoFilterNum() == 1 {
		if err := checkAdmissionProto(tx); err != nil {
			return err
		}
	}
	if bc.engine == nil {
		return nil
	}
	if err := ValidateTxCommon(tx, head.Timestamp()); err != nil {
		return err
	}
	// Reject oversized/undersized ECDSA signatures on transaction pool/API
	// ingress (Zellic 3.20 / java-tron #7001 SignUtils.isValidLength: 65..68B).
	for _, sig := range tx.Signatures() {
		if !ValidateTxSignatureLength(sig) {
			return ErrInvalidTxSignatureLength
		}
	}
	if exists, err := bc.hasTransactionAt(tx, head); err != nil {
		return err
	} else if exists {
		return ErrDuplicateTransaction
	}
	if err := ValidateTxCloseExchange(tx.ContractType(), dynProps); err != nil {
		return err
	}
	isNile := bc.effectiveGenesisHash() == params.NileGenesisHash
	nilePQ1Active := isNile && forks.PassVersionFromStore(statedb, 37,
		dynProps.LatestBlockHeaderTimestamp(), dynProps.MaintenanceTimeInterval(), true)
	multiSigByAddress := forks.PassVersionFromStore(statedb, 27,
		dynProps.LatestBlockHeaderTimestamp(), dynProps.MaintenanceTimeInterval(), isNile)
	if err := ValidateTxEnvelopeOnNetwork(tx, statedb, multiSigByAddress, nilePQ1Active, dynProps); err != nil {
		return err
	}
	// TAPOS reads the recent-block ring from the pinned committed view (no
	// race with in-flight executing buffer layers).
	if err := ValidateTAPOS(tx, taposReader); err != nil {
		return err
	}
	if err := statedb.Error(); err != nil {
		return err
	}
	tx.SetValidatedPermToken(permToken)
	return nil
}

func hasUnknownProto(m protoreflect.Message) bool {
	if !m.IsValid() {
		return false
	}
	if len(m.GetUnknown()) > 0 {
		return true
	}
	found := false
	m.Range(func(f protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case f.IsMap():
			if f.MapValue().Kind() == protoreflect.MessageKind {
				v.Map().Range(func(_ protoreflect.MapKey, v protoreflect.Value) bool {
					found = hasUnknownProto(v.Message())
					return !found
				})
			}
		case f.Kind() == protoreflect.MessageKind && f.IsList():
			list := v.List()
			for i := 0; i < list.Len() && !found; i++ {
				found = hasUnknownProto(list.Get(i).Message())
			}
		case f.Kind() == protoreflect.MessageKind:
			found = hasUnknownProto(v.Message())
		}
		return !found
	})
	return found
}

func checkAdmissionProto(tx *types.Transaction) error {
	if hasUnknownProto(tx.Proto().ProtoReflect()) {
		return errors.New("transaction contains unknown protobuf fields")
	}
	// Decode the original Any bytes with the full protobuf decoder. Execution
	// fast paths may skip unknown wire fields.
	param := tx.Contract().GetParameter()
	if param == nil {
		return errors.New("missing transaction parameter")
	}
	msg, err := param.UnmarshalNew()
	if err != nil {
		return err
	}
	if hasUnknownProto(msg.ProtoReflect()) {
		return errors.New("transaction parameter contains unknown protobuf fields")
	}
	return nil
}

// txLookupHashes returns up to two distinct lookup hashes for tx: its wire
// hash tx.Hash() and, when non-zero and distinct, its Java-canonical hash
// types.CanonicalJavaTransactionHash(tx).
func txLookupHashes(tx *types.Transaction) (rawHash, canonHash tcommon.Hash, hasCanon bool) {
	if tx == nil {
		return tcommon.Hash{}, tcommon.Hash{}, false
	}
	rawHash = tx.Hash()
	canon := types.CanonicalJavaTransactionHash(tx)
	if canon != (tcommon.Hash{}) && canon != rawHash {
		return rawHash, canon, true
	}
	return rawHash, tcommon.Hash{}, false
}

// HasTransaction reports whether txHash has already been included in any
// canonical block up through the current chain head (including in-flight async
// commits and deferred TxLookup sync ranges). Mirrors java-tron
// Manager.containsTransaction / validateDup.
func (bc *BlockChain) HasTransaction(h tcommon.Hash) bool {
	ok, _ := bc.HasTransactionStrict(h)
	return ok
}

// HasTransactionStrict reports duplicate lookup errors to callers that
// cannot safely treat storage failures as a missing transaction.
func (bc *BlockChain) HasTransactionStrict(h tcommon.Hash) (bool, error) {
	if bc == nil {
		return false, nil
	}
	head := bc.CurrentBlock()
	if head == nil {
		return false, nil
	}
	return bc.hasTransactionBefore(h, head.Number()+1)
}

func (bc *BlockChain) HasTransactionTx(tx *types.Transaction) bool {
	ok, _ := bc.HasTransactionTxStrict(tx)
	return ok
}

// HasTransactionTxStrict checks both wire and canonical transaction hashes.
func (bc *BlockChain) HasTransactionTxStrict(tx *types.Transaction) (bool, error) {
	if bc == nil {
		return false, nil
	}
	return bc.hasTransactionAt(tx, bc.CurrentBlock())
}

func (bc *BlockChain) hasTransactionAt(tx *types.Transaction, head *types.Block) (bool, error) {
	if tx == nil || head == nil {
		return false, nil
	}
	h, c, alias := txLookupHashes(tx)
	return bc.hasTransactionBeforeHashes(h, c, alias, head.Number()+1)
}

func (bc *BlockChain) noteNonDeferredTxLookupBlock(blockNum uint64) {
	if bc == nil || blockNum == 0 {
		return
	}
	for {
		cur := bc.nonDeferredTxLookupMaxBlock.Load()
		if cur >= blockNum {
			return
		}
		if bc.nonDeferredTxLookupMaxBlock.CompareAndSwap(cur, blockNum) {
			return
		}
	}
}

func (bc *BlockChain) clearNonDeferredTxLookupFlushed(cutoff uint64) {
	if bc == nil {
		return
	}
	for {
		cur := bc.nonDeferredTxLookupMaxBlock.Load()
		if cur == 0 || cutoff < cur {
			return
		}
		// Bump pruneGen BEFORE clearing nonDeferredTxLookupMaxBlock so any
		// concurrent foreground reader observing nonDeferredTxLookupMaxBlock == 0
		// is guaranteed to see the newer generation and fall back to chaindb
		// instead of trusting a precheck captured while cur > 0.
		bc.pendingTxIndex.BumpPruneGeneration()
		if bc.nonDeferredTxLookupMaxBlock.CompareAndSwap(cur, 0) {
			return
		}
	}
}

func (bc *BlockChain) hasTransactionBefore(txHash tcommon.Hash, blockNum uint64) (bool, error) {
	return bc.hasTransactionBeforeHashes(txHash, tcommon.Hash{}, false, blockNum)
}

func (bc *BlockChain) hasTransactionBeforeHashes(rawHash, canonHash tcommon.Hash, hasCanon bool, blockNum uint64) (bool, error) {
	return bc.hasTransactionBeforeWithPrecheckHashes(rawHash, canonHash, hasCanon, blockNum, false, 0, nil)
}

func (bc *BlockChain) hasTransactionBeforeWithPrecheck(txHash tcommon.Hash, blockNum uint64, deferTxLookup bool, precheckGen uint64, slot *txDupPrecheckSlot) (bool, error) {
	return bc.hasTransactionBeforeWithPrecheckHashes(txHash, tcommon.Hash{}, false, blockNum, deferTxLookup, precheckGen, slot)
}

func (bc *BlockChain) hasTransactionForTxBeforeWithPrecheck(tx *types.Transaction, blockNum uint64, deferTxLookup bool, precheckGen uint64, slot *txDupPrecheckSlot) (bool, error) {
	rawHash, canonHash, hasCanon := txLookupHashes(tx)
	return bc.hasTransactionBeforeWithPrecheckHashes(rawHash, canonHash, hasCanon, blockNum, deferTxLookup, precheckGen, slot)
}

func (bc *BlockChain) hasTransactionBeforeWithPrecheckHashes(rawHash, canonHash tcommon.Hash, hasCanon bool, blockNum uint64, deferTxLookup bool, precheckGen uint64, slot *txDupPrecheckSlot) (bool, error) {
	if bc == nil || blockNum == 0 {
		return false, nil
	}
	slotMatches := func(s *txDupPrecheckSlot) bool {
		return s != nil && s.hash == rawHash && s.hasCanon == hasCanon && (!hasCanon || s.canonHash == canonHash)
	}
	if bc.loadUnfrozenTxIndex() != nil {
		// Check [frozenCov, blockNum-1] against recentTxBloom in foreground
		// before consuming a durable precheck slot. Unfrozen bloom hits count
		// as +1 fg_hits/+1 hits independently of any worker durable precheck hit
		// (+1 precheck_hits/+1 hits) to preserve legacy aggregate hits while
		// distinguishing per-stage savings.
		found, bloomHit, err := bc.probeUnfrozenTransactionBeforeHashes(rawHash, canonHash, hasCanon, blockNum)
		if err != nil || found {
			return found, err
		}
		if bc.chaindb == nil {
			return false, nil
		}
		if slot != nil && slot.source == txDupPrecheckSourceUnfrozen && bc.txIndexGeneration() == precheckGen {
			switch slot.state.Load() {
			case txDupPrecheckMiss:
				if slotMatches(slot) {
					txDupPrecheckHitsCounter.Inc(1)
					return false, nil
				}
			case txDupPrecheckHit:
				if slotMatches(slot) {
					txDupPrecheckHitsCounter.Inc(1)
					return slot.foundBlock < blockNum, nil
				}
			}
		}
		if slot != nil {
			txDupPrecheckFallbacksCounter.Inc(1)
		}
		return bc.hasTransactionInChainDBBeforeHashes(rawHash, canonHash, hasCanon, blockNum, bloomHit)
	}
	for i, h := range [...]tcommon.Hash{rawHash, canonHash} {
		if i == 1 && !hasCanon {
			break
		}
		if n, found := bc.pendingTxIndex.Lookup(h); found && n < blockNum {
			// A standalone duplicate precheck can run against just the indexes
			// before a chain is attached. Its exact hash hit is definitive.
			// Every live chain also verifies the referenced canonical body.
			if bc.buffer == nil && bc.CurrentBlock() == nil {
				return true, nil
			}
			blk, ok, err := bc.readBlockForTxVerify(n)
			if err != nil {
				return false, err
			}
			if !ok || blk == nil {
				return false, fmt.Errorf("pending transaction index references missing canonical block %d", n)
			}
			return true, nil
		}
	}
	if bc.chaindb == nil {
		return false, nil
	}
	if deferTxLookup && slot != nil && slot.source == txDupPrecheckSourcePending &&
		bc.nonDeferredTxLookupMaxBlock.Load() == 0 && bc.pendingTxIndex.PruneGeneration() == precheckGen {
		switch slot.state.Load() {
		case txDupPrecheckMiss:
			if slotMatches(slot) {
				txDupPrecheckHitsCounter.Inc(1)
				return false, nil
			}
		case txDupPrecheckHit:
			if slotMatches(slot) {
				txDupPrecheckHitsCounter.Inc(1)
				return slot.foundBlock < blockNum, nil
			}
		}
	}
	if deferTxLookup && slot != nil {
		txDupPrecheckFallbacksCounter.Inc(1)
	}
	return bc.hasTransactionInChainDBBeforeHashes(rawHash, canonHash, hasCanon, blockNum, false)
}

// ArchiveJournal returns the attached dual-stream ArchiveJournal, or nil in
// legacy hot-Pebble history mode.
func (bc *BlockChain) ArchiveJournal() *archivejournal.Journal {
	if bc == nil {
		return nil
	}
	return bc.archiveJournal
}

func (bc *BlockChain) loadUnfrozenTxIndex() *UnfrozenTxIndex {
	if bc == nil {
		return nil
	}
	return bc.unfrozenTxIndex.Load()
}

// setUnfrozenTxIndex atomically replaces the active UnfrozenTxIndex while
// advancing unfrozenTxIndexEpoch through an odd->even seqlock transition so
// concurrent txIndexGeneration() readers never observe a generation regression
// or a race.
func (bc *BlockChain) setUnfrozenTxIndex(idx *UnfrozenTxIndex) {
	if bc == nil {
		return
	}
	bc.unfrozenTxIndexEpoch.Add(1)
	bc.unfrozenTxIndex.Store(idx)
	bc.unfrozenTxIndexEpoch.Add(1)
}

// UnfrozenTxIndex returns the in-memory pointer-free unfrozen transaction index
// when an ancient store is attached, or nil when freezer is disabled.
func (bc *BlockChain) UnfrozenTxIndex() *UnfrozenTxIndex {
	return bc.loadUnfrozenTxIndex()
}

// UnfrozenChainBytes returns the lock-free approximate byte backlog of unfrozen
// hot chain metadata (b-/tib-/bh-/bsr-) for EpochRunner.ChainEpochBacklog().
func (bc *BlockChain) UnfrozenChainBytes() uint64 {
	if bc == nil {
		return 0
	}
	return bc.unfrozenChainBytes.Load()
}

// OnEpochFrozen notifies BlockChain after a 65,536-block chain epoch has been
// durably published to Ancient V2 + tx-index V4 (and reclaimed from chaindata).
// It advances UnfrozenTxIndex coverage and subtracts reclaimedChainBytes from
// unfrozenChainBytes with saturation at zero.
func (bc *BlockChain) OnEpochFrozen(newTxIndexCoverage, reclaimedChainBytes uint64) {
	if bc == nil {
		return
	}
	if idx := bc.loadUnfrozenTxIndex(); idx != nil {
		idx.AdvanceFrozenCoverage(newTxIndexCoverage)
	}
	if reclaimedChainBytes > 0 {
		for {
			cur := bc.unfrozenChainBytes.Load()
			var next uint64
			if cur > reclaimedChainBytes {
				next = cur - reclaimedChainBytes
			}
			if bc.unfrozenChainBytes.CompareAndSwap(cur, next) {
				break
			}
		}
	}
}

// AddOnSolidifiedFlushed registers a callback invoked after blockbuffer
// FlushUpTo/Flush durably persists solidified layers up to flushedUpTo.
func (bc *BlockChain) AddOnSolidifiedFlushed(fn func(flushedUpTo uint64)) {
	if bc == nil || fn == nil {
		return
	}
	bc.onSolidifiedFlushedMu.Lock()
	bc.onSolidifiedFlushedHooks = append(bc.onSolidifiedFlushedHooks, fn)
	bc.onSolidifiedFlushedMu.Unlock()
}

func (bc *BlockChain) handleSolidifiedFlushed(flushedUpTo uint64) {
	if bc == nil {
		return
	}
	if idx := bc.loadUnfrozenTxIndex(); idx != nil {
		idx.SealUpTo(min(flushedUpTo, bc.durableSolidifiedFloor.Load()))
	}
	bc.onSolidifiedFlushedMu.RLock()
	hooks := append(([]func(uint64))(nil), bc.onSolidifiedFlushedHooks...)
	bc.onSolidifiedFlushedMu.RUnlock()
	for _, fn := range hooks {
		if fn != nil {
			fn(flushedUpTo)
		}
	}
}

func (bc *BlockChain) ancientTxIndexCoverage() uint64 {
	if bc == nil || bc.chaindb == nil || bc.chaindb.AncientReader == nil {
		return 0
	}
	if idx, ok := bc.chaindb.AncientReader.(rawdb.AncientTransactionIndexReader); ok {
		return idx.TransactionIndexCoverage()
	}
	return 0
}

func (bc *BlockChain) ancientFrozenBlocksCoverage() uint64 {
	if bc == nil || bc.chaindb == nil || bc.chaindb.AncientReader == nil {
		return 0
	}
	if v2, ok := bc.chaindb.AncientReader.(interface{ V2Coverage() uint64 }); ok {
		if cov := v2.V2Coverage(); cov > 0 {
			return cov
		}
	}
	if cnt, err := bc.chaindb.AncientReader.AncientCount(rawdb.AncientBlocksTable); err == nil {
		return cnt
	}
	return 0
}

func (bc *BlockChain) hydrateUnfrozenTxIndexIntoLocked(idx *UnfrozenTxIndex, solid uint64) error {
	if bc == nil || idx == nil || bc.chaindb == nil {
		return nil
	}
	head := bc.CurrentBlock()
	if head == nil || head.Number() == 0 {
		bc.unfrozenChainBytes.Store(0)
		return nil
	}
	if solid > head.Number() {
		solid = head.Number()
	}
	frozenTxCov := idx.FrozenCoverage()
	frozenBlkCov := bc.ancientFrozenBlocksCoverage()
	lowest := bc.LowestBlockNum()

	startTx := max(uint64(1), frozenTxCov, lowest)
	startBytes := max(uint64(1), frozenBlkCov, lowest)
	start := min(startTx, startBytes)
	if start > head.Number() {
		bc.unfrozenChainBytes.Store(0)
		return nil
	}
	var approxUnfrozenBytes uint64
	for n := start; n <= head.Number(); n++ {
		rawBlk, found, err := rawdb.ReadBlockRawStrict(bc.chaindb, n)
		if err != nil {
			return fmt.Errorf("hydrate unfrozen tx index block %d: %w", n, err)
		}
		if !found {
			return fmt.Errorf("hydrate unfrozen tx index: missing canonical block %d", n)
		}
		if n >= startBytes {
			approxUnfrozenBytes += uint64(len(rawBlk)) + 96
		}
		if n >= startTx {
			blk, err := types.UnmarshalBlock(rawBlk)
			if err != nil {
				return fmt.Errorf("hydrate unfrozen tx index decode block %d: %w", n, err)
			}
			if n >= startBytes {
				approxUnfrozenBytes += uint64(len(blk.Transactions())) * 128
			}
			idx.AddBlock(n, blk.Transactions())
			if n <= solid && (n+1)%unfrozenSubEpochBlocks == 0 {
				idx.SealUpTo(n)
			}
		}
	}
	if solid > 0 {
		idx.SealUpTo(solid)
	}
	bc.unfrozenChainBytes.Store(approxUnfrozenBytes)
	return nil
}

func (bc *BlockChain) recomputeUnfrozenChainBytesLocked() error {
	if bc == nil || bc.loadUnfrozenTxIndex() == nil || bc.chaindb == nil {
		return nil
	}
	head := bc.CurrentBlock()
	if head == nil || head.Number() == 0 {
		bc.unfrozenChainBytes.Store(0)
		return nil
	}
	startBytes := max(uint64(1), bc.ancientFrozenBlocksCoverage(), bc.LowestBlockNum())
	if startBytes > head.Number() {
		bc.unfrozenChainBytes.Store(0)
		return nil
	}
	var approxUnfrozenBytes uint64
	for n := startBytes; n <= head.Number(); n++ {
		rawBlk, found, err := rawdb.ReadBlockRawStrict(bc.chaindb, n)
		if err != nil {
			return fmt.Errorf("recompute unfrozen chain bytes block %d: %w", n, err)
		}
		if !found {
			return fmt.Errorf("recompute unfrozen chain bytes: missing canonical block %d", n)
		}
		blk, err := types.UnmarshalBlock(rawBlk)
		if err != nil {
			return err
		}
		approxUnfrozenBytes += uint64(len(rawBlk)) + 96 + uint64(len(blk.Transactions()))*128
	}
	bc.unfrozenChainBytes.Store(approxUnfrozenBytes)
	return nil
}

func (bc *BlockChain) txIndexGeneration() uint64 {
	if bc == nil {
		return 0
	}
	for {
		e1 := bc.unfrozenTxIndexEpoch.Load()
		idx := bc.unfrozenTxIndex.Load()
		if idx == nil {
			if e1 == bc.unfrozenTxIndexEpoch.Load() && (e1&1) == 0 {
				return bc.pendingTxIndex.PruneGeneration()
			}
			continue
		}
		gen := idx.Generation()
		e2 := bc.unfrozenTxIndexEpoch.Load()
		if e1 == e2 && (e1&1) == 0 {
			return ((e1 >> 1) << 32) | (gen & 0xffffffff)
		}
	}
}

func (bc *BlockChain) rewindTxIndexAfter(keepBlock uint64) {
	if bc == nil {
		return
	}
	if idx := bc.loadUnfrozenTxIndex(); idx != nil {
		idx.RewindAfter(keepBlock)
		return
	}
	bc.pendingTxIndex.RewindAfter(keepBlock)
}

func (bc *BlockChain) removeTxIndexBlock(blockNum uint64) {
	if bc == nil {
		return
	}
	if idx := bc.loadUnfrozenTxIndex(); idx != nil {
		idx.RemoveBlock(blockNum)
		return
	}
	bc.pendingTxIndex.RemoveBlock(blockNum)
}

func (bc *BlockChain) readBlockForTxVerify(blockNum uint64) (*types.Block, bool, error) {
	if bc == nil {
		return nil, false, nil
	}
	if bc.buffer != nil {
		if data, present, err := bc.buffer.GetWithPresence(rawdb.BlockStorageKey(blockNum)); err != nil {
			return nil, false, err
		} else if present && len(data) > 0 {
			blk, err := types.UnmarshalBlock(data)
			if err != nil {
				return nil, false, fmt.Errorf("decode buffered block %d: %w", blockNum, err)
			}
			if blk.Number() != blockNum {
				return nil, false, fmt.Errorf("buffered block row %d contains block number %d", blockNum, blk.Number())
			}
			return blk, true, nil
		}
	}
	if bc.chaindb == nil {
		return nil, false, nil
	}
	return rawdb.ReadBlockStrict(bc.chaindb, blockNum)
}

func (bc *BlockChain) hasUnfrozenTransactionBeforeHashes(rawHash, canonHash tcommon.Hash, hasCanon bool, blockNum uint64) (bool, error) {
	found, _, err := bc.probeUnfrozenTransactionBeforeHashes(rawHash, canonHash, hasCanon, blockNum)
	return found, err
}

// bloomHit records a skipped unfrozen lookup. The durable lookup still needs
// its own coverage check over a potentially different block range.
func (bc *BlockChain) probeUnfrozenTransactionBeforeHashes(rawHash, canonHash tcommon.Hash, hasCanon bool, blockNum uint64) (found, bloomHit bool, err error) {
	if bc == nil || blockNum == 0 {
		return false, false, nil
	}
	idx := bc.loadUnfrozenTxIndex()
	if idx == nil {
		return false, false, nil
	}
	frozenCov := idx.FrozenCoverage()
	if frozenCov >= blockNum {
		return false, false, nil
	}
	// Dual-hash live recentTxBloom short-circuit (ported from
	// hasTransactionInChainDBBeforeHashes) over exact inclusive
	// [frozenCov, blockNum-1]. Never clamp frozenCov up to coveredFrom: if the
	// bloom does not cover every block from frozenCov through blockNum-1,
	// MayContainInRange returns covered=false and falls through to
	// UnfrozenTxIndex.LookupCandidates. Never short-circuit unless EVERY
	// candidate hash (both rawHash and canonHash when distinct) misses.
	needRaw := true
	needCanon := hasCanon
	rawCovered, rawMay := bc.recentTxBloom.MayContainInRange(rawHash, frozenCov, blockNum-1)
	canonCovered, canonMay := true, false
	if hasCanon {
		canonCovered, canonMay = bc.recentTxBloom.MayContainInRange(canonHash, frozenCov, blockNum-1)
	}
	if rawCovered && !rawMay {
		needRaw = false
	}
	if hasCanon && canonCovered && !canonMay {
		needCanon = false
	}
	if !needRaw && !needCanon {
		txDupBloomHitsCounter.Inc(1)
		txDupBloomFgHitsCounter.Inc(1)
		return false, true, nil
	}
	if (rawCovered && rawMay) || (hasCanon && canonCovered && canonMay) {
		txDupBloomFallthroughCounter.Inc(1)
		txDupBloomFgFallthroughCounter.Inc(1)
	}
	if needRaw {
		if found, err := bc.hasUnfrozenTransactionBefore(rawHash, blockNum); err != nil || found {
			return found, false, err
		}
	}
	if needCanon {
		if found, err := bc.hasUnfrozenTransactionBefore(canonHash, blockNum); err != nil || found {
			return found, false, err
		}
	}
	return false, false, nil
}

func (bc *BlockChain) hasUnfrozenTransactionBefore(txHash tcommon.Hash, blockNum uint64) (bool, error) {
	idx := bc.loadUnfrozenTxIndex()
	if bc == nil || idx == nil || blockNum == 0 {
		return false, nil
	}
	var stackBuf [4]UnfrozenTxLocation
	cands := idx.LookupCandidates(txHash, 0, blockNum-1, stackBuf[:0])
	if len(cands) == 0 {
		return false, nil
	}
	for _, loc := range cands {
		blk, ok, err := bc.readBlockForTxVerify(loc.BlockNum)
		if err != nil {
			return false, err
		}
		if !ok || blk == nil {
			return false, fmt.Errorf("unfrozen transaction index references missing canonical block %d", loc.BlockNum)
		}
		txs := blk.Transactions()
		if int(loc.TxIndex) < len(txs) {
			if cand := txs[loc.TxIndex]; cand != nil && (cand.Hash() == txHash || types.CanonicalJavaTransactionHash(cand) == txHash) {
				return true, nil
			}
		}
		for _, cand := range txs {
			if cand != nil && (cand.Hash() == txHash || types.CanonicalJavaTransactionHash(cand) == txHash) {
				return true, nil
			}
		}
	}
	return false, nil
}

func (bc *BlockChain) resolveCallTraceBeginTxNumForJournal(blockNum uint64) (uint64, error) {
	if bc == nil {
		return blockNum << 20, nil
	}
	if bc.config != nil && bc.config.HistoryEnabled {
		if h, ok := bc.buffer.LayerHistoryByBlock(blockNum); ok && h.HasState() {
			return h.BeginTxNum, nil
		}
		if bc.archiveJournal != nil {
			sv, release := bc.archiveJournal.PinStateView(blockNum)
			row, ok, err := sv.ReadStateTxRange(blockNum)
			release()
			if err != nil {
				return 0, err
			}
			if ok && row != nil {
				return row.BeginTxNum, nil
			}
		}
		if snapMgr := bc.rewindSnapshotManager(); snapMgr != nil {
			if coldRow, ok, err := snapMgr.StateTxRangeForBlock(blockNum); err != nil {
				return 0, err
			} else if ok && coldRow != nil {
				return coldRow.BeginTxNum, nil
			}
		}
		return bc.resolveCallTraceBlockBeginTxNum(blockNum)
	}
	return blockNum << 20, nil
}

func buildLayerHistoryData(
	block *types.Block,
	txRange *rawdb.StateTxRange,
	changes []*rawdb.StateDomainChange,
	callTrace *rawdb.CallTraceBlockRecord,
	resolveCTBeginTx func(uint64) (uint64, error),
) (*blockbuffer.LayerHistoryData, error) {
	if block == nil || (txRange == nil && callTrace == nil) {
		return nil, nil
	}
	h := &blockbuffer.LayerHistoryData{
		BlockNum:  block.Number(),
		BlockHash: block.Hash(),
	}
	if txRange != nil {
		frame, err := archivejournal.EncodeStateBlockFrame(txRange, changes)
		if err != nil {
			return nil, fmt.Errorf("encode state block frame %d: %w", block.Number(), err)
		}
		var prevBytes uint64
		for _, c := range changes {
			if c != nil {
				prevBytes += uint64(len(c.Prev))
			}
		}
		h.BeginTxNum = txRange.BeginTxNum
		h.EndTxNum = txRange.EndTxNum
		h.StateFrame = frame
		h.StateRowCount = uint32(len(changes))
		h.LogicalPrevBytes = prevBytes
	}
	if callTrace != nil {
		callTrace.Entries = rawdb.NormalizeCallTraceBlockEntries(callTrace.Entries)
		var (
			ctBeginTx uint64
			err       error
		)
		if txRange != nil {
			ctBeginTx = txRange.BeginTxNum
		} else if resolveCTBeginTx != nil {
			ctBeginTx, err = resolveCTBeginTx(callTrace.BlockNum)
			if err != nil {
				return nil, fmt.Errorf("resolve calltrace begin txNum block %d: %w", callTrace.BlockNum, err)
			}
		} else {
			ctBeginTx = callTrace.BlockNum << 20
		}
		ctFrame, err := archivejournal.EncodeNormalizedCallTraceBlockFrame(callTrace, block.Hash(), ctBeginTx)
		if err != nil {
			return nil, fmt.Errorf("encode calltrace block frame %d: %w", block.Number(), err)
		}
		h.CallTraceFrame = ctFrame
		h.CallTraceBeginTx = ctBeginTx
		h.CallTraceRec = callTrace
		h.CallTraceCount = uint32(len(callTrace.Entries))
	}
	return h, nil
}

func (bc *BlockChain) hasTransactionInChainDBBefore(txHash tcommon.Hash, blockNum uint64) (bool, error) {
	return bc.hasTransactionInChainDBBeforeHashes(txHash, tcommon.Hash{}, false, blockNum, false)
}

func (bc *BlockChain) hasTransactionInChainDBBeforeHashes(rawHash, canonHash tcommon.Hash, hasCanon bool, blockNum uint64, bloomHitCounted bool) (bool, error) {
	// A non-expired transaction cannot originate from blocks older than the
	// 24h expiration / 65,536-block TAPOS window. Bound ancient tx-index and
	// cold chain-index lookups to [blockNum-recentTxWindowBlocks, coverage) so
	// block execution never scans historical runs back to genesis on misses.
	var minBlock uint64
	if blockNum > recentTxWindowBlocks {
		minBlock = blockNum - recentTxWindowBlocks
	}
	needRaw := true
	needCanon := hasCanon
	if blockNum > 0 {
		rawCovered, rawMay := bc.recentTxBloom.MayContainInRange(rawHash, minBlock, blockNum-1)
		canonCovered, canonMay := true, false
		if hasCanon {
			canonCovered, canonMay = bc.recentTxBloom.MayContainInRange(canonHash, minBlock, blockNum-1)
		}
		if rawCovered && !rawMay {
			needRaw = false
		}
		if hasCanon && canonCovered && !canonMay {
			needCanon = false
		}
		// Never short-circuit on a bloom miss unless EVERY candidate hash misses.
		if !needRaw && !needCanon {
			if !bloomHitCounted {
				txDupBloomHitsCounter.Inc(1)
				txDupBloomFgHitsCounter.Inc(1)
			}
			return false, nil
		}
		if (rawCovered && rawMay) || (hasCanon && canonCovered && canonMay) {
			txDupBloomFallthroughCounter.Inc(1)
			txDupBloomFgFallthroughCounter.Inc(1)
		}
	}
	if needRaw {
		num, found, err := rawdb.ReadTransactionIndexSinceStrict(bc.chaindb, rawHash[:], minBlock)
		if err != nil {
			return false, err
		}
		if found && num < blockNum {
			return true, nil
		}
	}
	if needCanon {
		num, found, err := rawdb.ReadTransactionIndexSinceStrict(bc.chaindb, canonHash[:], minBlock)
		if err != nil {
			return false, err
		}
		if found && num < blockNum {
			return true, nil
		}
	}
	return false, nil
}

// ColdStateTxRangeForBlock resolves blockNum's StateTxRange from the attached
// cold snapshot manager, if any.
func (bc *BlockChain) ColdStateTxRangeForBlock(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	if snapMgr := bc.rewindSnapshotManager(); snapMgr != nil {
		return snapMgr.StateTxRangeForBlock(blockNum)
	}
	return nil, false, nil
}

// DynProps returns a snapshot of the current dynamic properties. Reads the
// in-memory head snapshot (a Copy), which applyBlock refreshes each block
// under chainmu — strictly fresher than the solidified-flush boundary and
// avoiding a system-KV trie open for the rooted keys on every RPC/admission
// call.
func (bc *BlockChain) DynProps() *state.DynamicProperties {
	return bc.cachedDynProps()
}

// blockContainsShieldedTransfer reports whether any tx in the block is a
// ShieldedTransferContract. It determines when a build without the Sapling
// backend must stop rather than accepting a block it cannot validate.
func blockContainsShieldedTransfer(block *types.Block) bool {
	for _, tx := range block.Transactions() {
		if tx.ContractType() == corepb.Transaction_Contract_ShieldedTransferContract {
			return true
		}
	}
	return false
}

// shouldRequireShieldedBackend reports whether proceeding without the Sapling
// backend would become consensus-unsafe. Builds with the backend still run the
// reset/save lifecycle for every block to mirror java-tron exactly.
func shouldRequireShieldedBackend(dp *state.DynamicProperties, block *types.Block) bool {
	return dp.AllowShieldedTransaction() || blockContainsShieldedTransfer(block)
}

// chainHeaderAdapter adapts StateDB + DynProps to consensus.ChainHeaderWriter.
type chainHeaderAdapter struct {
	statedb          *state.StateDB
	dynProps         *state.DynamicProperties
	genesisWitnesses []consensus.GenesisWitnessInfo
}

func (a *chainHeaderAdapter) GetWitness(addr tcommon.Address) *types.Witness {
	return a.statedb.GetWitness(addr)
}

func (a *chainHeaderAdapter) PutWitness(w *types.Witness) {
	a.statedb.PutWitness(w.Address(), w.URL())
	a.statedb.AddWitnessVoteCount(w.Address(), w.VoteCount())
}

func (a *chainHeaderAdapter) AddWitnessVoteCount(addr tcommon.Address, delta int64) {
	a.statedb.AddWitnessVoteCount(addr, delta)
}

func (a *chainHeaderAdapter) AddAllowance(addr tcommon.Address, amount int64) {
	a.statedb.AddAllowance(addr, amount)
}

func (a *chainHeaderAdapter) NextMaintenanceTime() int64 {
	return a.dynProps.NextMaintenanceTime()
}

func (a *chainHeaderAdapter) SetNextMaintenanceTime(t int64) {
	a.dynProps.SetNextMaintenanceTime(t)
}

func (a *chainHeaderAdapter) WitnessPayPerBlock() int64 {
	return a.dynProps.WitnessPayPerBlock()
}

func (a *chainHeaderAdapter) WitnessStandbyAllowance() int64 {
	return a.dynProps.WitnessStandbyAllowance()
}

func (a *chainHeaderAdapter) ChangeDelegation() bool {
	return a.dynProps.ChangeDelegation()
}

func (a *chainHeaderAdapter) MaintenanceTimeInterval() int64 {
	return a.dynProps.MaintenanceTimeInterval()
}

func (a *chainHeaderAdapter) GenesisWitnesses() []consensus.GenesisWitnessInfo {
	return a.genesisWitnesses
}

func (a *chainHeaderAdapter) RemoveThePowerOfTheGr() int64 {
	return a.dynProps.RemoveThePowerOfTheGr()
}

func (a *chainHeaderAdapter) SetRemoveThePowerOfTheGr(v int64) {
	a.dynProps.SetRemoveThePowerOfTheGr(v)
}

// updateSolidifiedBlock updates the per-witness latest-block cache and
// recomputes the solidified block number using the java-tron algorithm:
//
//	sort all active witnesses by their latest produced block number and
//	take nums[floor(N * 0.3)] as the new solidified block (SOLIDIFIED_THRESHOLD = 0.7).
//
// For a single-SR chain (N=1) this means floor(1*0.3)=0, so the solidified
// number always equals that SR's latest block (i.e. the current head).
// Mirrors java-tron Manager.updateSolidifiedBlock().
func (bc *BlockChain) updateSolidifiedBlock(statedb *state.StateDB, producerAddr tcommon.Address, blockNum int64, dynProps *state.DynamicProperties) {
	bc.updateSolidifiedBlockWithWitnesses(statedb, producerAddr, blockNum, dynProps, bc.ActiveWitnesses())
}

func (bc *BlockChain) updateSolidifiedBlockWithWitnesses(statedb *state.StateDB, producerAddr tcommon.Address, blockNum int64, dynProps *state.DynamicProperties, active []tcommon.Address) {
	if bc.witnessBlockCache == nil {
		bc.witnessBlockCache = make(map[tcommon.Address]int64)
	}
	bc.witnessBlockCache[producerAddr] = blockNum

	n := len(active)
	if n == 0 {
		return
	}

	var numsStorage [params.MaxActiveWitnessNum]int64
	nums := numsStorage[:0]
	if n > len(numsStorage) {
		// Defensive fallback for tests or non-standard networks. Mainnet and
		// Nile cap the active schedule at params.MaxActiveWitnessNum.
		nums = make([]int64, 0, n)
	}
	for _, addr := range active {
		nums = append(nums, bc.cachedWitnessLatestBlock(statedb, addr))
	}
	slices.Sort(nums)

	pos := int(float64(n) * 0.3) // SOLIDIFIED_THRESHOLD = 0.7 → position = floor(N*0.3)
	if pos >= n {
		pos = n - 1
	}
	solidified := nums[pos]
	if solidified >= dynProps.LatestSolidifiedBlockNum() {
		dynProps.SetLatestSolidifiedBlockNum(solidified)
	}
}

// flipWitnessIsJobs mirrors java-tron MaintenanceManager.applyBlock: when the
// active witness set rotates at a maintenance boundary, clear is_jobs on every
// outgoing member and set it on every incoming member. java-tron guards this
// on order-independent set inequality of currentWits vs newWits, so an
// unchanged cycle rewrites nothing.
func flipWitnessIsJobs(statedb *state.StateDB, oldActive, newActive []tcommon.Address) {
	if sameAddressSet(oldActive, newActive) {
		return
	}
	for _, addr := range oldActive {
		setWitnessIsJobs(statedb, addr, false)
	}
	for _, addr := range newActive {
		setWitnessIsJobs(statedb, addr, true)
	}
}

func setWitnessIsJobs(statedb *state.StateDB, addr tcommon.Address, v bool) {
	w := statedb.GetWitness(addr)
	if w == nil {
		return
	}
	w = w.Copy()
	w.SetIsJobs(v)
	_ = statedb.SetWitnessCapsule(w)
}

func sameAddressSet(a, b []tcommon.Address) bool {
	if len(a) != len(b) {
		return false
	}
	set := make(map[tcommon.Address]struct{}, len(a))
	for _, x := range a {
		set[x] = struct{}{}
	}
	for _, x := range b {
		if _, ok := set[x]; !ok {
			return false
		}
	}
	return true
}

// gatherWitnessVotes collects all witnesses and their vote counts from the
// rooted witness index and rooted witness capsules on the same *StateDB the
// actuator appends to, so witnesses created earlier in this block are visible
// at maintenance.
func (bc *BlockChain) gatherWitnessVotes(statedb *state.StateDB) []dpos.WitnessVote {
	addrs := statedb.ReadWitnessIndex()
	var result []dpos.WitnessVote
	for _, addr := range addrs {
		w := statedb.GetWitness(addr)
		if w != nil {
			result = append(result, dpos.WitnessVote{
				Address: w.Address(),
				Votes:   w.VoteCount(),
			})
		}
	}
	return result
}

// vmKVStore augments a block-processing KV view (chain buffer, build buffer,
// or a validation layer) with the ancient-aware block-hash lookup the VM
// needs (rawdb.BlockHashReader). The slice-3 freezer prunes hot b-<num> rows
// past (solidified - margin), which sits inside BLOCKHASH's 256-block window
// and eventually covers genesis (CHAINID); the fall-through below keeps both
// opcodes resolving after pruning. Plain KV reads and writes pass through to
// the wrapped view unchanged.
type vmBlockHashEntry struct {
	gen    uint64
	number uint64
	hash   tcommon.Hash
	found  bool
}

// vmBlockHashMemo caches strictly-authenticated ancestor block hashes
// (number < blockNum) across contiguous linear blocks on a canonical executor.
// Historical block rows strictly below the executing block number are
// immutable along a verified parentHash chain; the first lookup for each height
// runs full strict verification (catching corrupt rows), and repeated BLOCKHASH
// opcodes resolve in O(1) without cloning or re-comparing raw block bytes.
type vmBlockHashMemo struct {
	mu        sync.Mutex
	gen       uint64
	blockNum  uint64
	headBlock uint64
	headHash  tcommon.Hash
	hasHead   bool
	entries   [256]vmBlockHashEntry
}

func (m *vmBlockHashMemo) resetLocked(blockNum uint64) {
	m.gen++
	if m.gen == 0 {
		clear(m.entries[:])
		m.gen = 1
	}
	m.blockNum = blockNum
	m.headBlock = 0
	m.headHash = tcommon.Hash{}
	m.hasHead = false
}

func (m *vmBlockHashMemo) reset(blockNum uint64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.resetLocked(blockNum)
	m.mu.Unlock()
}

// prepareBlock advances the 256-slot canonical ring across contiguous linear
// blocks (where parentHash cryptographically matches the previously applied
// canonical head) and invalidates the entire ring on any discontinuity, fork,
// or first block.
func (m *vmBlockHashMemo) prepareBlock(blockNum uint64, parentHash tcommon.Hash) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if blockNum > 0 && m.hasHead && blockNum == m.headBlock+1 && parentHash == m.headHash {
		m.hasHead = false
		m.blockNum = blockNum
		m.entries[(blockNum-1)&255] = vmBlockHashEntry{
			gen:    m.gen,
			number: blockNum - 1,
			hash:   parentHash,
			found:  true,
		}
		m.mu.Unlock()
		return
	}
	m.resetLocked(blockNum)
	m.mu.Unlock()
}

// markApplied records a successfully applied canonical block so the immediate
// child block can retain the ring in O(1) without re-verifying ancestor rows.
func (m *vmBlockHashMemo) markApplied(blockNum uint64, blockHash tcommon.Hash) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if m.gen == 0 {
		m.gen = 1
	}
	m.headBlock = blockNum
	m.headHash = blockHash
	m.hasHead = true
	m.entries[blockNum&255] = vmBlockHashEntry{
		gen:    m.gen,
		number: blockNum,
		hash:   blockHash,
		found:  true,
	}
	m.mu.Unlock()
}

func (m *vmBlockHashMemo) lookup(number uint64) (tcommon.Hash, bool, bool) {
	if m == nil {
		return tcommon.Hash{}, false, false
	}
	m.mu.Lock()
	if number >= m.blockNum {
		m.mu.Unlock()
		return tcommon.Hash{}, false, false
	}
	e := m.entries[number&255]
	gen := m.gen
	m.mu.Unlock()
	if e.gen == gen && e.number == number {
		return e.hash, e.found, true
	}
	return tcommon.Hash{}, false, false
}

func (m *vmBlockHashMemo) remember(number uint64, hash tcommon.Hash, found bool) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if number < m.blockNum {
		m.entries[number&255] = vmBlockHashEntry{
			gen:    m.gen,
			number: number,
			hash:   hash,
			found:  found,
		}
	}
	m.mu.Unlock()
}

type vmKVStore struct {
	actuator.BufferedKVStore
	chaindb       *rawdb.ChainDB
	blockHashMemo *vmBlockHashMemo
	taposRing     *vmTaposRing
}

type cachedNoCopyKeyPartsReader interface {
	GetNoCopyCachedKeyParts(first, second []byte) ([]byte, error)
}

type cachedNoCopyKeyReader interface {
	GetNoCopyCached(key []byte) ([]byte, error)
}

type cachedNoCopyStateAccountLatestReader interface {
	GetNoCopyCachedStateAccountLatest(prefix []byte, accountID tcommon.AccountID) ([]byte, error)
}

type cachedNoCopyStateKVLatestReader interface {
	GetNoCopyCachedStateKVLatest(prefix []byte, accountID tcommon.AccountID, generation uint64, domain uint16, logicalKey []byte) ([]byte, error)
}

type keyNotFoundClassifier interface {
	IsKeyNotFound(error) bool
}

// GetNoCopyCached preserves the blockbuffer's shared durable-state cache
// through the VM wrapper. State prefetch runs against vmKVStore; without this
// forwarding method its reads warmed only Pebble's block cache instead of the
// exact in-process cache probed by canonical execution.
func (s vmKVStore) GetNoCopyCached(key []byte) ([]byte, error) {
	if reader, ok := s.BufferedKVStore.(cachedNoCopyKeyReader); ok {
		return reader.GetNoCopyCached(key)
	}
	return s.BufferedKVStore.Get(key)
}

func (s vmKVStore) GetNoCopyCachedStateAccountLatest(prefix []byte, accountID tcommon.AccountID) ([]byte, error) {
	if reader, ok := s.BufferedKVStore.(cachedNoCopyStateAccountLatestReader); ok {
		return reader.GetNoCopyCachedStateAccountLatest(prefix, accountID)
	}
	key := make([]byte, 0, len(prefix)+tcommon.AccountIDLength)
	key = append(key, prefix...)
	key = append(key, accountID[:]...)
	return s.BufferedKVStore.Get(key)
}

func (s vmKVStore) GetNoCopyCachedStateKVLatest(prefix []byte, accountID tcommon.AccountID, generation uint64, domain uint16, logicalKey []byte) ([]byte, error) {
	if reader, ok := s.BufferedKVStore.(cachedNoCopyStateKVLatestReader); ok {
		return reader.GetNoCopyCachedStateKVLatest(prefix, accountID, generation, domain, logicalKey)
	}
	key := make([]byte, 0, len(prefix)+tcommon.AccountIDLength+10+len(logicalKey))
	key = append(key, prefix...)
	key = append(key, accountID[:]...)
	var numeric [10]byte
	binary.BigEndian.PutUint64(numeric[:8], generation)
	binary.BigEndian.PutUint16(numeric[8:], domain)
	key = append(key, numeric[:]...)
	key = append(key, logicalKey...)
	return s.BufferedKVStore.Get(key)
}

func (s vmKVStore) IsKeyNotFound(err error) bool {
	classifier, ok := s.BufferedKVStore.(keyNotFoundClassifier)
	return ok && classifier.IsKeyNotFound(err)
}

// GetNoCopyCachedKeyParts preserves optional split-read capabilities across
// the VM block-hash wrapper. Block replay passes vmKVStore to transaction
// validation, so without this forwarding method TAPOS reads fall back to
// materialising their physical key and copying the buffered value per tx.
func (s vmKVStore) GetNoCopyCachedKeyParts(first, second []byte) ([]byte, error) {
	if reader, ok := s.BufferedKVStore.(cachedNoCopyKeyPartsReader); ok {
		return reader.GetNoCopyCachedKeyParts(first, second)
	}
	key := make([]byte, 0, len(first)+len(second))
	key = append(key, first...)
	key = append(key, second...)
	return s.BufferedKVStore.Get(key)
}

// ReadTaposRefFast serves canonical TAPOS lookups from the 65,536-slot ring
// cache when attached to a canonical range executor, falling back to the
// underlying layered store on cold slots and never caching transient I/O errors.
func (s vmKVStore) ReadTaposRefFast(slot uint16) ([8]byte, bool, bool) {
	if s.taposRing == nil {
		return [8]byte{}, false, false
	}
	if hash, found, hit := s.taposRing.lookup(slot); hit {
		return hash, found, true
	}
	prefix := rawdb.TaposPrefixBytes()
	var ref [2]byte
	binary.BigEndian.PutUint16(ref[:], slot)
	v, err := s.GetNoCopyCachedKeyParts(prefix[:], ref[:])
	if err != nil {
		if s.IsKeyNotFound(err) {
			s.taposRing.remember(slot, [8]byte{}, false)
			return [8]byte{}, false, true
		}
		return [8]byte{}, false, false
	}
	if len(v) != 8 {
		s.taposRing.remember(slot, [8]byte{}, false)
		return [8]byte{}, false, true
	}
	var h [8]byte
	copy(h[:], v)
	s.taposRing.remember(slot, h, true)
	return h, true, true
}

func (s vmKVStore) BlockHashByNumber(number uint64) (tcommon.Hash, bool) {
	// Hot path: the wrapped view (buffer layers fall through to Pebble),
	// covering everything the freezer has not pruned, including blocks of
	// an in-flight insert batch that only exist in the buffer.
	if hash, ok := rawdb.ReadBlockHashKV(s.BufferedKVStore, number); ok {
		return hash, true
	}
	// Frozen / legacy path: recent BlockID ring first, then raw ancient body.
	return rawdb.ReadBlockHash(s.chaindb, number)
}

func (s vmKVStore) BlockHashByNumberStrict(number uint64) (tcommon.Hash, bool, error) {
	if hash, found, hit := s.blockHashMemo.lookup(number); hit {
		return hash, found, nil
	}
	// Hot/buffered path first. Buffer implements the strict variant, so
	// malformed staged rows fail before execution can silently push hash 0.
	if reader, ok := s.BufferedKVStore.(rawdb.BlockHashReaderStrict); ok {
		if hash, found, err := reader.BlockHashByNumberStrict(number); err != nil || found {
			if err == nil {
				s.blockHashMemo.remember(number, hash, found)
			}
			return hash, found, err
		}
	} else if reader, ok := s.BufferedKVStore.(rawdb.BlockHashReader); ok {
		if hash, found := reader.BlockHashByNumber(number); found {
			s.blockHashMemo.remember(number, hash, true)
			return hash, true, nil
		}
	}
	block, found, err := rawdb.ReadBlockStrict(s.chaindb, number)
	if err != nil || !found {
		if err == nil {
			s.blockHashMemo.remember(number, tcommon.Hash{}, false)
		}
		return tcommon.Hash{}, found, err
	}
	hash := block.Hash()
	s.blockHashMemo.remember(number, hash, true)
	return hash, true, nil
}

// vmKV wraps a processing view for handoff to the actuator/VM layer.
func (bc *BlockChain) vmKV(view actuator.BufferedKVStore) vmKVStore {
	return vmKVStore{BufferedKVStore: view, chaindb: bc.chaindb}
}

func (bc *BlockChain) vmKVWithBlockHashMemo(view actuator.BufferedKVStore, memo *vmBlockHashMemo) vmKVStore {
	return vmKVStore{BufferedKVStore: view, chaindb: bc.chaindb, blockHashMemo: memo}
}

func (bc *BlockChain) vmKVWithExecutionCaches(view actuator.BufferedKVStore, memo *vmBlockHashMemo, taposRing *vmTaposRing) vmKVStore {
	return vmKVStore{BufferedKVStore: view, chaindb: bc.chaindb, blockHashMemo: memo, taposRing: taposRing}
}
