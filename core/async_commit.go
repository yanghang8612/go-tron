package core

import (
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/metrics"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// Async-commit pipeline depth D bounds how many blocks the exec foreground may
// run ahead of the ordered commitment scheduler. The worker owns one job, its handoff queue owns at most D-2 jobs, and the
// foreground owns one executing layer, exactly matching SetMaxInflight(D).
//
// D == 2 retains one submitted fold plus one executing block. D > 2 lets
// the foreground execute ahead of the serial accumulator fold. Enabled ops-only,
// never wire-observable.
//
// The depth is resolved ONCE at NewBlockChain (so the commit worker, started in
// the constructor, ranges a correctly-sized channel and is never orphaned by a
// later re-make). SetAsyncCommit only toggles the buffer's in-flight cap.
const (
	minCommitPipelineDepth     = 2
	defaultCommitPipelineDepth = 4
	maxCommitPipelineDepth     = 16
)

var (
	asyncCommitEnabledGauge             = metrics.NewRegisteredGauge("core/async_commit/enabled", nil)
	asyncCommitDepthGauge               = metrics.NewRegisteredGauge("core/async_commit/depth", nil)
	asyncCommitEnqueueCounter           = metrics.NewRegisteredCounter("core/async_commit/enqueue", nil)
	asyncCommitBackpressureCounter      = metrics.NewRegisteredCounter("core/async_commit/backpressure", nil)
	asyncCommitBackpressureNanosCounter = metrics.NewRegisteredCounter("core/async_commit/backpressure/nanos", nil)
)

// resolveCommitPipelineDepth reads the ops-only GTRON_ASYNC_COMMIT_DEPTH override,
// clamped to [minCommitPipelineDepth, maxCommitPipelineDepth]. Unset or
// unparseable values use defaultCommitPipelineDepth (4, aligned with mainnet
// production tuning); explicit values below the floor clamp to 2. It is never
// gated on chain config / proposals — it changes only the internal commit schedule.
func resolveCommitPipelineDepth() int {
	v := os.Getenv("GTRON_ASYNC_COMMIT_DEPTH")
	if v == "" {
		return defaultCommitPipelineDepth
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return defaultCommitPipelineDepth
	}
	if n < minCommitPipelineDepth {
		return minCommitPipelineDepth
	}
	if n > maxCommitPipelineDepth {
		return maxCommitPipelineDepth
	}
	return n
}

// commitJob is one block's deferred commit: the captured commitment fold plus
// the inputs the publish tail consumes. Everything here is either immutable
// (block, blockData, txInfos, root-to-be) or a deep snapshot taken at handoff
// (dynProps, cycleRewards) so the worker never reads foreground-mutable state
// of a LATER block — see commitAsync. blockData aliases the staged layer value;
// both the worker and buffer only read it.
type deferredHistoryFlush struct {
	txRange       *rawdb.StateTxRange
	changes       []*rawdb.StateDomainChange
	cfg           state.StateDomainChangePublicationConfig
	release       func()
	hasChanges    bool
	stagingHasher *rawdb.HistoryStagingBlockHasher
	stagingEpoch  uint64
	beginTxNum    uint64
	endTxNum      uint64
}

type commitJob struct {
	plan              *canonicalBlockExecution
	block             *types.Block
	blockData         []byte
	captured          *state.CapturedCommit
	layer             blockbuffer.InflightHandle
	index             blockbuffer.LayerView
	dynProps          *state.DynamicProperties
	cycleRewards      cycleRewardAccumulatorSnapshot
	txInfos           []*corepb.TransactionInfo
	txInfoBatch       *transactionInfoBatch
	txInfoBatchPool   *transactionInfoBatchPool
	balanceTrace      *blockBalanceTraceData
	deferredHistory   *deferredHistoryFlush
	deferredCallTrace *rawdb.CallTraceBlockRecord
	wasMaintenance    bool
	maintOldWitnesses []tcommon.Address
	maintNewWitnesses []tcommon.Address
	hasPendingPrev    bool
	pendingPrev       []tcommon.Address
	pbftBlockEpoch    int64
	pbftMaintEpoch    int64
	isForkSwitch      bool
	suppressHooks     bool
	holdsCommitSlot   bool

	// Async telemetry is joined without making either half wait: foreground
	// commit capture/flush and worker fold/publish mark completion under this
	// mutex, and the second side publishes one complete ApplyStats snapshot.
	telemetryMu                 sync.Mutex
	telemetry                   *applyStats
	telemetryForegroundComplete bool
	telemetryWorkerComplete     bool
	telemetryPublish            bool
	telemetryPublished          bool
	deferredStateCommit         time.Duration
	deferredDPUpdate            time.Duration
	deferredPersist             time.Duration
	deferredPersistDetail       PersistStats
	deferredHooks               time.Duration
}

// SetAsyncCommit enables (or disables) the async/pipelined commit path. It must
// be called before the chain starts inserting blocks (e.g. immediately after
// NewBlockChain), never concurrently with insertion. Default OFF — the
// synchronous, byte-identical commit path runs unless this is set true.
//
// Enabling raises the buffer to bc.commitDepth in-flight layers so the worker can
// write committing blocks' layers while the foreground writes later ones (depth 2
// = today: one committing, one executing). The depth itself was resolved at
// NewBlockChain and the commit queue sized to depth-2 there, so this only flips
// the buffer's in-flight cap. It is deliberately NOT wired to any chain-config /
// proposal value: async commit only changes the internal commit *schedule*, never
// any wire-observable byte, so it must never be visible on the network.
func (bc *BlockChain) SetAsyncCommit(enabled bool) {
	bc.asyncCommit = enabled
	if enabled {
		asyncCommitEnabledGauge.Update(1)
		asyncCommitDepthGauge.Update(int64(bc.commitDepth))
		bc.buffer.SetMaxInflight(bc.commitDepth)
	} else {
		asyncCommitEnabledGauge.Update(0)
		asyncCommitDepthGauge.Update(0)
		bc.buffer.SetMaxInflight(1)
	}
}

// PipelinedCommitDepth returns the configured async-commit pipeline depth (>=2)
// when async commit is enabled, else 0. The sync drain reuses an InsertSession
// across contiguous chunks in every mode; depth > 2 additionally buffers the
// commit worker to overlap more than one pending commitment suffix.
func (bc *BlockChain) PipelinedCommitDepth() int {
	if !bc.asyncCommit {
		return 0
	}
	return bc.commitDepth
}

// pipelinedCommit reports whether the deep/amortized path is active (async commit
// on AND depth > 2). At depth 2 the legacy per-range path runs unchanged.
func (bc *BlockChain) pipelinedCommit() bool {
	return bc.asyncCommit && bc.commitDepth > 2
}

// commitFoldHook, when non-nil, is invoked by the commit worker for each block
// just before the fold; a non-nil error it returns is treated as a worker fold
// failure (fail-fast + DiscardInflight). TEST-ONLY (set via
// SetCommitFoldHookForTest); nil in production.
var commitFoldHook func(blockNum uint64) error

// SetCommitFoldHookForTest installs the commit-worker fold hook. Pass nil to
// clear. TEST-ONLY — production never calls this.
func SetCommitFoldHookForTest(fn func(blockNum uint64) error) { commitFoldHook = fn }

// startCommitWorker spawns the ordered commit scheduler. Like the flush worker
// it is started once construction can no longer fail. It is idle (blocked on
// the channel) until async commit is enabled and a job is enqueued, so it costs
// nothing when async commit is off. The first job uses the established serial
// fold for branch-state validation/repair; later jobs may overlap by root lane.
func (bc *BlockChain) startCommitWorker() {
	bc.commitWorkerWg.Add(1)
	go func() {
		defer bc.commitWorkerWg.Done()
		maxBatch := max(1, bc.commitDepth-1)
		batch := make([]*commitJob, 0, maxBatch)
		for job := range bc.commitQueue {
			if maxBatch <= 1 || bc.commitTailTestHook != nil {
				bc.runCommitJob(job)
				continue
			}
			batch = append(batch[:0], job)
		drainReady:
			for len(batch) < maxBatch {
				select {
				case next, ok := <-bc.commitQueue:
					if !ok {
						break drainReady
					}
					batch = append(batch, next)
				default:
					break drainReady
				}
			}
			if len(batch) == 1 {
				bc.runCommitJob(batch[0])
			} else {
				bc.runCommitBatch(batch)
			}
			clear(batch)
		}
	}()
}

// commitAsync is the async-commit foreground half, invoked from
// applyBlockWithPlan once every shared step (exec, maintenance, rooted-DP flush,
// TAPOS/tx-count) has run. It writes the latest-domain rows into the in-memory
// scope and captures the commitment-fold inputs WITHOUT folding, snapshots the
// foreground-mutable state the publish tail will consume, hands the job to the
// ordered commit scheduler, and runs the (scope-owned, solidified-lagging)
// latest + buffer-layer flushes itself. Returns once the scheduler accepts the
// job; it produces roots concurrently by lane but advances heads, fires hooks,
// and commits layers strictly in block order.
//
// Callers hold chainmu.
func (bc *BlockChain) commitAsync(
	published *bool,
	block *types.Block,
	blockData []byte,
	plan *canonicalBlockExecution,
	statedb *state.StateDB,
	dynProps *state.DynamicProperties,
	stats *applyStats,
	commitOpts state.CommitOptions,
	wasMaintenanceBlock bool,
	maintOldWitnesses []tcommon.Address,
	maintNewWitnesses []tcommon.Address,
	hasPendingPrev bool,
	pendingPrevWitnesses []tcommon.Address,
	pbftBlockEpoch int64,
	pbftMaintEpoch int64,
	rewardAcctAddrs []tcommon.Address,
	txInfos []*corepb.TransactionInfo,
	balanceTrace *blockBalanceTraceData,
	deferredHistory *deferredHistoryFlush,
	deferredCallTrace *rawdb.CallTraceBlockRecord,
) (retErr error) {
	historyHandedOff := false
	defer func() {
		if !historyHandedOff && deferredHistory != nil && deferredHistory.release != nil {
			deferredHistory.release()
		}
	}()
	// 1. Write latest-domain rows to the scope + capture the fold inputs. On the
	//    deep pipeline (depth>2) tag the scoped latest writer so its prunePending
	//    verifies durability before dropping read-your-writes overlay entries — the
	//    guard against a lost write if an entry's block tag ever diverges from the
	//    buffer layer its op bound to. Depth 2 keeps the fast byte-identical prune.
	commitOpts.DeepAsync = bc.pipelinedCommit()
	commitStats, err := plan.CommitStateCapture(block, commitOpts)
	if err != nil {
		return err
	}
	captured := statedb.TakeCapturedFold()
	if captured == nil {
		return fmt.Errorf("async commit: deferred commit produced no captured fold")
	}
	capturedHandedOff := false
	defer func() {
		if !capturedHandedOff {
			captured.Release()
		}
	}()
	stats.StateCommitDetail = commitStats
	stats.mark(&stats.StateCommit)

	// 2. Refresh the system/reward account caches FOREGROUND, reading the
	//    StateDB as of THIS block before the next block mutates the reused
	//    StateDB. (The synchronous path does this after the fold; the fold does
	//    not change account values, so reading here is value-identical.)
	bc.updateSystemAccountCache(statedb)
	bc.updateRewardAccountCache(statedb, rewardAcctAddrs)

	// 3. Capture the in-flight layer this block owns. The job embeds its bound
	//    view so the stage pipeline and worker fold can share it without two
	//    separately allocated LayerView wrappers.
	hN, ok := bc.buffer.NewestInflight()
	if !ok {
		return fmt.Errorf("async commit: no in-flight buffer layer to commit")
	}

	// 4. Snapshot the foreground-mutable in-memory state the publish tail reads,
	//    so the worker never observes a LATER block's value:
	//      - dynProps: a Copy (decision-(b)); the worker also publishes it to
	//        dynPropsCache, so ProcessOnBlock(N) reads block N's DP.
	//      - cycleRewards: a deep snapshot of the pending accumulator.
	//    block / blockData / root / txInfos are immutable.
	job := &commitJob{
		plan:              plan,
		block:             block,
		blockData:         blockData,
		captured:          captured,
		layer:             hN,
		dynProps:          bc.copyDynPropsForCommit(dynProps),
		cycleRewards:      bc.cycleRewards.Snapshot(),
		txInfos:           txInfos,
		balanceTrace:      balanceTrace,
		deferredHistory:   deferredHistory,
		deferredCallTrace: deferredCallTrace,
		wasMaintenance:    wasMaintenanceBlock,
		maintOldWitnesses: maintOldWitnesses,
		maintNewWitnesses: maintNewWitnesses,
		hasPendingPrev:    hasPendingPrev,
		pendingPrev:       pendingPrevWitnesses,
		pbftBlockEpoch:    pbftBlockEpoch,
		pbftMaintEpoch:    pbftMaintEpoch,
		isForkSwitch:      plan.isForkSwitch,
		suppressHooks:     bc.suppressReplayHooks,
		telemetry:         stats,
	}
	defer func() {
		bc.completeAsyncApplyTelemetry(job, false, retErr == nil)
	}()
	job.txInfoBatch = plan.txInfoBatch
	job.txInfoBatchPool = plan.txInfoBatchPool
	bc.buffer.ViewLayerInto(hN, &job.index)
	// The worker's post-execution stage advances (StageCommitment, StageFinish)
	// must land in THIS block's layer rather than whatever layer is newest then.
	plan.pipeline.SetWriter(&job.index)

	// 5. Hand the fold + publish tail to the ordered commit scheduler. Record
	//    unfrozenTxIndex / pendingTxIndex, permUpdatedOwners, and KhaosDB window
	//    only after CommitStateCapture and NewestInflight have succeeded so a
	//    foreground commit error never leaks partial mutations into those caches.
	bc.recentTxBloom.AddBlock(block.Number(), block.Transactions())
	if idx := bc.loadUnfrozenTxIndex(); idx != nil {
		idx.AddBlock(block.Number(), block.Transactions())
	} else {
		bc.pendingTxIndex.AddBlock(block.Number(), block.Transactions())
	}
	bc.permUpdatedOwners.RecordBlock(block.Number(), block.Transactions())
	bc.invalidateReadAheadForBlock(block.Number(), block.Transactions(), plan.commit != nil)
	bc.updateKhaosWindow(block.Number(), dynProps.LatestSolidifiedBlockNum())
	plan.txInfoBatchHandedOff = true
	capturedHandedOff = true
	historyHandedOff = true
	if published != nil {
		*published = true
	}
	bc.enqueueCommit(job)

	// 6. Flush the scope's latest-domain rows + drop solidified buffer layers,
	//    both in the foreground (the foreground owns the scope; the worker never
	//    touches it). During switchFork, defer postFlush until the entire new
	//    branch succeeds so a mid-reorg failure can unwind cleanly in memory.
	if !plan.isForkSwitch {
		cutoff := dynProps.LatestSolidifiedBlockNum()
		maxFlushable := int64(block.Number()) - 1
		if bc.pipelinedCommit() {
			if n, ok := bc.buffer.NewestCommittedNumber(); ok {
				maxFlushable = int64(n)
			} else {
				maxFlushable = 0
			}
			// CommitInflight and archiveHead publication are separate atomic steps.
			// Never let the durable base advance through the tiny interval between
			// them, otherwise a reader pinned to the previous archive head could see
			// future flat-latest rows from Pebble.
			if head := bc.archiveReadableHead(); head != nil && int64(head.Number()) < maxFlushable {
				maxFlushable = int64(head.Number())
			}
		}
		if cutoff > maxFlushable {
			cutoff = maxFlushable
		}
		if cutoff > 0 {
			if err := plan.FlushLatestUpTo(cutoff); err != nil {
				failure := fmt.Errorf("async committed block %d storage flush failed: %w", block.Number(), err)
				bc.flushErr.CompareAndSwap(nil, &failure)
				return failure
			}
			if err := bc.postFlush(cutoff); err != nil {
				failure := fmt.Errorf("async committed block %d flush scheduling failed: %w", block.Number(), err)
				bc.flushErr.CompareAndSwap(nil, &failure)
				return failure
			}
		}
	}
	stats.mark(&stats.Persist)
	return nil
}

// completeAsyncApplyTelemetry joins the foreground and worker portions of one
// block's timing without adding a dependency edge to the commit pipeline. The
// caller that arrives second publishes; inline-worker fallback is therefore
// safe as well as the normal concurrent path.
func (bc *BlockChain) completeAsyncApplyTelemetry(job *commitJob, worker, publish bool) {
	if job == nil || job.telemetry == nil {
		return
	}
	job.telemetryMu.Lock()
	if worker {
		job.telemetryWorkerComplete = true
	} else {
		job.telemetryForegroundComplete = true
		job.telemetryPublish = publish
	}
	ready := job.telemetryForegroundComplete && job.telemetryWorkerComplete && job.telemetryPublish && !job.telemetryPublished
	var snapshot ApplyStats
	if ready {
		snapshot = job.telemetry.ApplyStats
		snapshot.StateCommit += job.deferredStateCommit
		snapshot.DPUpdate += job.deferredDPUpdate
		snapshot.Persist += job.deferredPersist
		snapshot.PersistDetail.Add(job.deferredPersistDetail)
		snapshot.Hooks += job.deferredHooks
		job.telemetryPublished = true
	}
	job.telemetryMu.Unlock()
	if ready {
		bc.publishApplyStats(job.block, snapshot)
	}
}

// enqueueCommit posts the pending-commit barrier and hands the job to the
// scheduler. The send blocks on the unbuffered queue until the scheduler owns
// the job; its depth-1 pending bound provides backpressure. Callers hold
// chainmu.
func (bc *BlockChain) enqueueCommit(job *commitJob) {
	bc.commitPending.post()
	if bc.commitClosed || bc.commitQueue == nil {
		// Worker stopped (Close in progress): run inline so the job is not lost
		// and the barrier is balanced.
		bc.runCommitJob(job)
		return
	}
	backpressured := false
	var bpStart time.Time
	if bc.commitSlots != nil {
		select {
		case bc.commitSlots <- struct{}{}:
			job.holdsCommitSlot = true
		default:
			backpressured = true
			asyncCommitBackpressureCounter.Inc(1)
			bpStart = time.Now()
			bc.commitSlots <- struct{}{}
			job.holdsCommitSlot = true
		}
	}
	asyncCommitEnqueueCounter.Inc(1)
	select {
	case bc.commitQueue <- job:
		if backpressured {
			asyncCommitBackpressureNanosCounter.Inc(time.Since(bpStart).Nanoseconds())
		}
		return
	default:
	}
	if !backpressured {
		asyncCommitBackpressureCounter.Inc(1)
		bpStart = time.Now()
	}
	bc.commitQueue <- job
	asyncCommitBackpressureNanosCounter.Inc(time.Since(bpStart).Nanoseconds())
}

func (bc *BlockChain) releaseCommitSlot(job *commitJob) {
	if job != nil && job.holdsCommitSlot && bc.commitSlots != nil {
		job.holdsCommitSlot = false
		<-bc.commitSlots
	}
}

// runCommitBatch folds and finalizes 2+ consecutive queued commit jobs together
// using Montgomery simultaneous batch inversion (MuHashBatchSession ->
// muhash3072.FinalizeSnapshots), paying one 3072-bit modular inverse across the
// drained batch while preserving 100% of per-block bsr-<hash> rows, layer
// commitment HEADs, hooks, and error-unwind semantics.
func (bc *BlockChain) runCommitBatch(jobs []*commitJob) {
	if len(jobs) == 0 {
		return
	}
	if len(jobs) == 1 {
		bc.runCommitJob(jobs[0])
		return
	}
	if errPtr := bc.commitErr.Load(); errPtr != nil {
		for _, j := range jobs {
			bc.discardCommitJob(j)
		}
		return
	}

	contiguous := true
	for i := 1; i < len(jobs); i++ {
		if jobs[i] == nil || jobs[i-1] == nil || jobs[i].block == nil || jobs[i-1].block == nil ||
			jobs[i].block.Number() != jobs[i-1].block.Number()+1 ||
			jobs[i].block.ParentHash() != jobs[i-1].block.Hash() {
			contiguous = false
			break
		}
	}
	if !contiguous {
		for _, j := range jobs {
			bc.runCommitJob(j)
		}
		return
	}

	targets := make([]domains.CommitmentDB, len(jobs))
	for i, j := range jobs {
		targets[i] = &j.index
	}
	sess := domains.BeginMuHashBatch(targets...)
	defer sess.Close()

	failedIdx := -1
	var failedErr error
	for i, j := range jobs {
		foldStarted := time.Now()
		if commitFoldHook != nil {
			if err := commitFoldHook(j.block.Number()); err != nil {
				j.deferredStateCommit += time.Since(foldStarted)
				failedIdx = i
				failedErr = err
				break
			}
		}
		_, err := j.captured.Fold(&j.index)
		j.deferredStateCommit += time.Since(foldStarted)
		if err != nil {
			failedIdx = i
			failedErr = err
			break
		}
	}

	if failedIdx == 0 {
		sess.Close()
		bc.finishCommitJob(jobs[0], tcommon.Hash{}, failedErr)
		for i := 1; i < len(jobs); i++ {
			bc.discardCommitJob(jobs[i])
		}
		return
	}

	validCount := len(jobs)
	if failedIdx > 0 {
		validCount = failedIdx
		sess.Truncate(validCount)
	}

	finalizeStarted := time.Now()
	roots, finErr := sess.Finalize()
	finalizeShare := time.Since(finalizeStarted) / time.Duration(validCount)
	for i := 0; i < validCount; i++ {
		jobs[i].deferredStateCommit += finalizeShare
	}
	if finErr != nil {
		bc.finishCommitJob(jobs[0], tcommon.Hash{}, finErr)
		for i := 1; i < len(jobs); i++ {
			bc.discardCommitJob(jobs[i])
		}
		return
	}

	for i := 0; i < validCount; i++ {
		bc.finishCommitJob(jobs[i], roots[i], nil)
	}
	if failedIdx > 0 {
		bc.finishCommitJob(jobs[failedIdx], tcommon.Hash{}, failedErr)
		for i := failedIdx + 1; i < len(jobs); i++ {
			bc.discardCommitJob(jobs[i])
		}
	}
}

// runCommitJob runs the deferred fold + ordered publish tail for one block on
// the serial fallback path. It mirrors the synchronous tail of
// applyBlockWithPlan, writing through a buffer LayerView bound to the block's
// in-flight layer and consuming the captured snapshots. The first error is
// recorded fail-fast in commitErr (surfaced by the next applyBlockWithPlan and
// by switchFork/Close) and the block's in-flight layer is discarded.
//
// KEEP IN SYNC with applyBlockWithPlan's synchronous commit tail.
func (bc *BlockChain) runCommitJob(job *commitJob) {
	if errPtr := bc.commitErr.Load(); errPtr != nil {
		bc.discardCommitJob(job)
		return
	}

	index := &job.index

	foldStarted := time.Now()
	// Test seam: simulate a worker-side fold failure for a specific block, to
	// exercise the speculative-exec unwind without a real disk error. Nil in
	// production (zero cost).
	if commitFoldHook != nil {
		if err := commitFoldHook(job.block.Number()); err != nil {
			bc.finishCommitJob(job, tcommon.Hash{}, err)
			return
		}
	}

	// Fold (the ~55% commit cost), producing this block's internal state root.
	root, err := job.captured.Fold(index)
	job.deferredStateCommit += time.Since(foldStarted)
	bc.finishCommitJob(job, root, err)
}

func (bc *BlockChain) discardCommitJob(job *commitJob) {
	defer bc.commitPending.done()
	defer bc.releaseCommitSlot(job)
	if job != nil && job.block != nil {
		bc.removeTxIndexBlock(job.block.Number())
	}
	if cur := bc.CurrentBlock(); cur != nil && bc.khaosDB != nil {
		bc.khaosDB.SetCanonicalHead(cur)
		bc.khaosDB.SetHead(cur)
	}
	job.txInfoBatchPool.release(job.txInfoBatch)
	job.captured.Release()
	if job.deferredHistory != nil && job.deferredHistory.release != nil {
		job.deferredHistory.release()
	}
	bc.buffer.DiscardInflight(job.layer)
}

func (bc *BlockChain) finishCommitJob(job *commitJob, root tcommon.Hash, foldErr error) {
	defer bc.commitPending.done()
	defer bc.releaseCommitSlot(job)
	defer job.txInfoBatchPool.release(job.txInfoBatch)
	defer job.captured.Release()
	if job.deferredHistory != nil && job.deferredHistory.release != nil {
		defer job.deferredHistory.release()
	}
	if errPtr := bc.commitErr.Load(); errPtr != nil {
		if job != nil && job.block != nil {
			bc.removeTxIndexBlock(job.block.Number())
		}
		bc.buffer.DiscardInflight(job.layer)
		return
	}
	if foldErr != nil {
		bc.failCommit(job, fmt.Errorf("async commit fold block %d: %w", job.block.Number(), foldErr))
		return
	}

	index := &job.index
	// Publish StageCommitment only after the fold succeeds.
	phaseStarted := time.Now()
	if err := job.plan.finishCommitState(); err != nil {
		bc.failCommit(job, fmt.Errorf("async commit finish state block %d: %w", job.block.Number(), err))
		return
	}
	if bc.archiveJournal != nil {
		if job.deferredCallTrace != nil && bc.commitTailTestHook != nil {
			if err := bc.commitTailTestHook("calltrace", job); err != nil {
				bc.failCommit(job, err)
				return
			}
		}
		var (
			stateRange *rawdb.StateTxRange
			changes    []*rawdb.StateDomainChange
		)
		if h := job.deferredHistory; h != nil {
			stateRange = h.txRange
			changes = h.changes
		}
		if stateRange != nil || job.deferredCallTrace != nil {
			layerHist, err := buildLayerHistoryData(job.block, stateRange, changes, job.deferredCallTrace, bc.resolveCallTraceBeginTxNumForJournal)
			if err != nil {
				bc.failCommit(job, fmt.Errorf("async commit archive journal encode block %d: %w", job.block.Number(), err))
				return
			}
			if err := bc.buffer.SetInflightHistoryData(job.layer, layerHist); err != nil {
				bc.failCommit(job, fmt.Errorf("async commit attach layer history block %d: %w", job.block.Number(), err))
				return
			}
		}
	} else {
		if h := job.deferredHistory; h != nil {
			layerWriter := &asyncCommitHistoryLayerWriter{
				LayerView: index,
				buffer:    bc.buffer,
				layer:     job.layer,
			}
			var stageWriter ethdb.KeyValueWriter = layerWriter
			if h.stagingHasher != nil {
				stageWriter = &historyStagingLayerWriter{
					asyncCommitHistoryLayerWriter: layerWriter,
					hasher:                        h.stagingHasher,
				}
			}
			if h.hasChanges {
				runner := state.NewStateDomainChangeRunner(stageWriter, h.cfg)
				if err := runner.PublishStateDomainChangeBlock(h.changes); err != nil {
					bc.failCommit(job, fmt.Errorf("async commit flush domain changes block %d: %w", job.block.Number(), err))
					return
				}
			}
			if h.stagingHasher != nil {
				complete, err := h.stagingHasher.Finish(job.block.Hash(), h.stagingEpoch, h.beginTxNum, h.endTxNum)
				if err != nil {
					bc.failCommit(job, fmt.Errorf("async commit history staging finish block %d: %w", job.block.Number(), err))
					return
				}
				if err := rawdb.WriteHistoryStagingBlockComplete(index, complete); err != nil {
					bc.failCommit(job, fmt.Errorf("async commit history staging complete block %d: %w", job.block.Number(), err))
					return
				}
			}
		}
		if job.deferredCallTrace != nil {
			if bc.commitTailTestHook != nil {
				if err := bc.commitTailTestHook("calltrace", job); err != nil {
					bc.failCommit(job, err)
					return
				}
			}
			// Write CallTraces through the bare LayerView (never stageWriter) so
			// CallTraces never enter the history-staging block hash and always
			// route via DirectHistoryStore into history/ on flush.
			if err := bc.stageCallTrace(index, job.deferredCallTrace, job.block.Hash()); err != nil {
				bc.failCommit(job, fmt.Errorf("async commit calltrace block %d: %w", job.block.Number(), err))
				return
			}
		}
	}
	job.deferredStateCommit += time.Since(phaseStarted)

	// Derived DP keys + cycle-reward pending accumulator (captured snapshots).
	phaseStarted = time.Now()
	job.dynProps.Flush(index)
	if err := job.cycleRewards.Write(index); err != nil {
		bc.failCommit(job, fmt.Errorf("async commit cycle rewards block %d: %w", job.block.Number(), err))
		return
	}
	job.deferredDPUpdate += time.Since(phaseStarted)

	// Out-of-band metadata batch to disk (block, state root, TAPOS, per-block
	// tx infos, and normally tx lookup) — durable BEFORE the head pointer advances, preserving the
	// head=N ⟹ root[N] durable invariant for off-lock readers.
	phaseStarted = time.Now()
	persistDetail, err := bc.writeBlockMetadataBatch(job.block, job.blockData, root, job.txInfos, job.balanceTrace, !job.plan.deferTransactionLookup)
	if err != nil {
		bc.failCommit(job, fmt.Errorf("async commit metadata block %d: %w", job.block.Number(), err))
		return
	}
	if bc.loadUnfrozenTxIndex() == nil && !job.plan.deferTransactionLookup {
		// Only prune all earlier pendingTxIndex heights when durable
		// StageTxLookup is confirmed contiguous up through job.block.Number();
		// during an async fork switch after deferred-TxLookup sync, removing
		// only this block preserves duplicate-tx protection for surviving
		// unindexed canonical ancestors.
		if row, ok, stageErr := rawdb.ReadStageProgressRow(bc.db, rawdb.StageTxLookup); stageErr == nil && ok && row.BlockNum >= job.block.Number() {
			bc.pendingTxIndex.PruneUpTo(row.BlockNum)
		} else {
			bc.pendingTxIndex.RemoveBlock(job.block.Number())
		}
	}
	job.deferredPersistDetail.Add(persistDetail)
	// Keep the body/TAPOS rows in this layer for foreground reads and potential
	// rewind, while skipping their duplicate write when the committed layer is
	// eventually flushed to Pebble.
	if err := bc.buffer.MarkInflightWritesDurable(job.layer, blockMetadataOverlayKeys(job.block)...); err != nil {
		bc.failCommit(job, fmt.Errorf("async commit mark durable metadata block %d: %w", job.block.Number(), err))
		return
	}
	rawdb.WriteHeadBlockHash(index, job.block.Hash())

	if bc.commitTailTestHook != nil {
		if err := bc.commitTailTestHook("finish", job); err != nil {
			bc.failCommit(job, err)
			return
		}
	}
	if err := job.plan.pipeline.Advance(rawdb.StageFinish); err != nil {
		bc.failCommit(job, fmt.Errorf("async commit stage finish block %d: %w", job.block.Number(), err))
		return
	}
	if bc.loadUnfrozenTxIndex() == nil {
		if bc.commitTailTestHook != nil {
			if err := bc.commitTailTestHook("lookup", job); err != nil {
				bc.failCommit(job, err)
				return
			}
		}
		if err := job.plan.AdvanceTransactionLookupStage(bc.buffer, index, job.block); err != nil {
			bc.failCommit(job, fmt.Errorf("async commit tx lookup stage block %d: %w", job.block.Number(), err))
			return
		}
	}
	if bc.config != nil && bc.config.HistoryEnabled && bc.archiveJournal == nil {
		if bc.commitTailTestHook != nil {
			if err := bc.commitTailTestHook("history", job); err != nil {
				bc.failCommit(job, err)
				return
			}
		}
		if err := job.plan.AdvanceStateHistoryIndexStage(bc.buffer, index, job.block); err != nil {
			bc.failCommit(job, fmt.Errorf("async commit state history index stage block %d: %w", job.block.Number(), err))
			return
		}
	}

	// Promote this block's layer onto the committed stack (FIFO; the worker
	// commits in fold order, so this is always the oldest in-flight layer).
	if bc.commitTailTestHook != nil {
		if err := bc.commitTailTestHook("promotion", job); err != nil {
			bc.failCommit(job, err)
			return
		}
	}
	bc.beginHeadStateTransition()
	if err := bc.buffer.CommitInflight(job.layer); err != nil {
		bc.endHeadStateTransition()
		bc.failCommit(job, fmt.Errorf("async commit promote layer block %d: %w", job.block.Number(), err))
		return
	}
	// Publish the new head, then the DP snapshot, in that order.
	if job.hasPendingPrev {
		bc.previousActiveWitnesses.Store(job.pendingPrev)
	}
	bc.currentBlock.Store(job.block)
	bc.lastInsertNano.Store(time.Now().UnixNano())
	bc.storeReusableDynPropsCache(job.dynProps)
	bc.endHeadStateTransition()
	job.deferredPersist += time.Since(phaseStarted)

	// Fire maintenance hooks before block hooks so the SRL PBFT message precedes
	// the block PREPREPARE (java-tron MaintenanceManager.applyBlock ordering).
	// dynPropsCache was just set to block N's DP, so ProcessOnBlock(N) reads the
	// correct epoch (decision-(b)).
	phaseStarted = time.Now()
	if !job.suppressHooks {
		bc.dispatchBlockHooks(deferredBlockHookEvent{
			block:             job.block,
			wasMaintenance:    job.wasMaintenance,
			maintOldWitnesses: job.maintOldWitnesses,
			maintNewWitnesses: job.maintNewWitnesses,
			pbftBlockEpoch:    job.pbftBlockEpoch,
			pbftMaintEpoch:    job.pbftMaintEpoch,
			isForkSwitch:      job.isForkSwitch,
		})
	}
	job.deferredHooks += time.Since(phaseStarted)

	phaseStarted = time.Now()
	bc.archiveHead.Store(job.block)
	job.deferredPersist += time.Since(phaseStarted)
	bc.completeAsyncApplyTelemetry(job, true, true)
}

// failCommit records the first commit-worker error fail-fast and discards the
// failed block's in-flight buffer layer so it cannot be promoted or flushed.
// The error is surfaced at the next applyBlockWithPlan and by switchFork/Close;
// the foreground's error path drains the worker and rewinds.
func (bc *BlockChain) failCommit(job *commitJob, err error) {
	bc.commitErr.CompareAndSwap(nil, &err)
	if job != nil && job.block != nil {
		bc.removeTxIndexBlock(job.block.Number())
	}
	if cur := bc.CurrentBlock(); cur != nil && bc.khaosDB != nil {
		bc.khaosDB.SetCanonicalHead(cur)
		bc.khaosDB.SetHead(cur)
	}
	bc.buffer.DiscardInflight(job.layer)
	log.Error("Async commit failed", "number", job.block.Number(), "hash", job.block.Hash(), "err", err)
}

// WaitForCommitSettled blocks until every enqueued commit job has finished
// (the worker is idle). Exported-style helper used by Close and switchFork, and
// available to tests. Safe to call off chainmu.
func (bc *BlockChain) WaitForCommitSettled() {
	bc.commitPending.wait()
}

// stopCommitWorkerLocked closes the commit channel and joins the worker.
// Callers must hold chainmu and must have drained pending commits first
// (WaitForCommitSettled), so no producer is racing a send.
func (bc *BlockChain) stopCommitWorkerLocked() {
	if bc.commitQueue != nil && !bc.commitClosed {
		close(bc.commitQueue)
		bc.commitClosed = true
	}
	bc.commitWorkerWg.Wait()
}
