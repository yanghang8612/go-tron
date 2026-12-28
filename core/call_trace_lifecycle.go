package core

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/params"
)

var callTraceLog = gtronlog.NewModule("core/calltrace")

const (
	// CallTraceColdStepBlocks aligns immutable cold .cti segments with Ancient V2
	// and hot epoch boundaries (65,536 blocks).
	CallTraceColdStepBlocks uint64 = rawdb.CallTracePostingEpochBlocks

	// callTraceMaxCompactionSteps caps power-of-2 cold .cti merges at 16 * 65,536
	// = 1,048,576 blocks (~100 segments across 89M mainnet blocks).
	callTraceMaxCompactionSteps uint64 = 16
)

// CallTracesEnabled reports whether online CallTraces capture is enabled on bc.
func (bc *BlockChain) CallTracesEnabled() bool {
	return bc != nil && bc.config != nil && bc.config.CallTracesEnabled
}

type callTraceStageStore interface {
	ethdb.KeyValueReader
	ethdb.KeyValueWriter
}

// stageCallTrace normalizes rec in place, persists call-trace-block-v1 into
// store, and initializes call-trace-meta-v1-hot-coverage on the first captured
// block. Callers must invoke this strictly in canonical block order (either
// synchronously under chainmu after settling async commits, or on the single
// serial FIFO async-commit worker via the bare LayerView).
func (bc *BlockChain) stageCallTrace(store callTraceStageStore, rec *rawdb.CallTraceBlockRecord, blockHash tcommon.Hash) error {
	if rec == nil {
		return nil
	}
	rec.Entries = rawdb.NormalizeCallTraceBlockEntries(rec.Entries)
	if err := rawdb.WriteNormalizedCallTraceBlock(store, rec); err != nil {
		return fmt.Errorf("stage call-trace block %d: %w", rec.BlockNum, err)
	}
	if _, hasCov, covErr := rawdb.ReadCallTraceHotCoverage(store); covErr != nil {
		return fmt.Errorf("read call-trace hot coverage: %w", covErr)
	} else if !hasCov {
		if err := rawdb.WriteCallTraceHotCoverage(store, rawdb.CallTraceHotCoverageMeta{
			FromBlock: rec.BlockNum,
			FromHash:  blockHash,
		}); err != nil {
			return fmt.Errorf("stage call-trace hot coverage: %w", err)
		}
	}
	return nil
}

// resolveCallTraceBlockBeginTxNum returns the first global txNum of blockNum.
// When temporal StateTxRange is present (standard full/archive nodes), it reads
// the exact canonical BeginTxNum; when HistoryEnabled is true, missing
// StateTxRange fails closed instead of fabricating a synthetic txNum. On
// lightweight dev/unit-test chains with HistoryEnabled=false it synthesizes a
// monotonic per-block slot (blockNum * (1<<20)).
func (bc *BlockChain) resolveCallTraceBlockBeginTxNum(blockNum uint64) (uint64, error) {
	return bc.resolveCallTraceBlockBeginTxNumWithSnapshots(blockNum, nil)
}

func (bc *BlockChain) resolveCallTraceBlockBeginTxNumWithSnapshots(blockNum uint64, extraMgr *snapshots.Manager) (uint64, error) {
	if bc == nil || bc.chaindb == nil {
		return 0, fmt.Errorf("calltrace: nil blockchain")
	}
	if bc.buffer != nil {
		tr, ok, err := rawdb.ReadStateTxRange(bc.buffer, blockNum)
		if err != nil {
			return 0, fmt.Errorf("calltrace: read buffered StateTxRange for block %d: %w", blockNum, err)
		}
		if ok {
			return tr.BeginTxNum, nil
		}
	}
	tr, ok, err := rawdb.ReadStateTxRange(bc.chaindb, blockNum)
	if err != nil {
		return 0, fmt.Errorf("calltrace: read StateTxRange for block %d: %w", blockNum, err)
	}
	if ok {
		return tr.BeginTxNum, nil
	}
	if mgr := bc.stateCodeColdHistory; mgr != nil {
		if m, ok := mgr.(*snapshots.Manager); ok {
			tr, found, err := m.StateTxRangeForBlock(blockNum)
			if err != nil {
				return 0, fmt.Errorf("calltrace: read cold StateTxRange for block %d: %w", blockNum, err)
			}
			if found && tr != nil {
				return tr.BeginTxNum, nil
			}
		}
	}
	if extraMgr != nil {
		tr, found, err := extraMgr.StateTxRangeForBlock(blockNum)
		if err != nil {
			return 0, fmt.Errorf("calltrace: read snapshot StateTxRange for block %d: %w", blockNum, err)
		}
		if found && tr != nil {
			return tr.BeginTxNum, nil
		}
	}
	if bc.config != nil && bc.config.HistoryEnabled {
		return 0, fmt.Errorf("calltrace: missing StateTxRange for block %d", blockNum)
	}
	// Fallback for lightweight dev/unit-test chains without StateTxRange.
	return blockNum << 20, nil
}

// callTraceDurableFrontier returns the highest canonical block whose block
// data and CallTraces rows are durably flushed to bc.db, capped at solidified.
func (bc *BlockChain) callTraceDurableFrontier(solidified uint64) (uint64, bool, error) {
	if bc == nil || bc.db == nil {
		return 0, false, nil
	}
	finish, exists, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageFinish, bc.readCanonicalHashStrict)
	if err != nil {
		return 0, false, fmt.Errorf("calltrace: verify durable StageFinish: %w", err)
	}
	if !exists {
		return 0, false, nil
	}
	if finish > solidified {
		finish = solidified
	}
	return finish, true, nil
}

func (bc *BlockChain) resolveCallTraceBlockHash(blockNum uint64) (tcommon.Hash, error) {
	if blk := bc.GetBlockByNumber(blockNum); blk != nil {
		return blk.Hash(), nil
	}
	return tcommon.Hash{}, fmt.Errorf("calltrace: canonical block %d not found", blockNum)
}

// CallTraceMaintenanceStats summarizes one CallTraceMaintenancePass run.
type CallTraceMaintenanceStats struct {
	HotIndexedBlocks    uint64
	ColdSegmentsBuilt   int
	ColdSegmentsMerged  int
	RoutingRebuilt      bool
	HotEpochsPruned     int
	RetiredFilesDeleted int
	RetiredBytesDeleted uint64
	RetiredTrimmed      int
	MoreColdPending     bool
	GateDeferred        bool
	RetryAfter          time.Duration
}

// CallTraceMaintenanceOptions controls sync-time vs steady-state behavior for
// CallTraceMaintenancePassWithOptions.
type CallTraceMaintenanceOptions struct {
	// SyncActive indicates bulk sync is currently in progress. When true:
	//   - Complete 65,536-block epochs still freeze straight from
	//     call-trace-block-v1 into cold .cti segments and get reclaimed in O(1)
	//     via DeleteRange so history/ Pebble stays bounded during 0->HEAD sync.
	//   - Hot call-trace-posting-v1 materialization and global GTCTRT01 (.ctr)
	//     routing rebuilds are deferred until sync completes, avoiding tens of
	//     GiB of transient Pebble write amplification and redundant routing
	//     rebuilds across 1,300+ historical epochs.
	SyncActive bool
	// MaxColdEpochsPerPass bounds how many 65,536-block epochs one pass builds
	// before publishing and pruning (default 4 during sync, unlimited otherwise).
	// When HeavyWorkGate is attached, each lease executes at most one bounded
	// heavy step (one epoch build or one compaction merge) so the shared gate
	// token is never monopolized.
	MaxColdEpochsPerPass int
	// HeavyWorkGate optionally coordinates heavy cold builds/merges/routing/hot
	// posting passes against other archive maintenance lifecycles without
	// blocking O(1) hot epoch DeleteRange pruning.
	HeavyWorkGate *maintenance.HeavyWorkGate
}

// CallTraceMaintenancePass runs one ordered cold-freeze → compaction →
// routing → O(1) epoch DeleteRange prune → hot-posting pass using steady-state
// defaults (SyncActive=false).
func CallTraceMaintenancePass(ctx context.Context, bc *BlockChain, snapshotDir string, snapshotMgr *snapshots.Manager) (CallTraceMaintenanceStats, error) {
	return CallTraceMaintenancePassWithOptions(ctx, bc, snapshotDir, snapshotMgr, CallTraceMaintenanceOptions{})
}

// CallTraceMaintenancePassWithOptions runs one CallTraces maintenance pass.
func CallTraceMaintenancePassWithOptions(ctx context.Context, bc *BlockChain, snapshotDir string, snapshotMgr *snapshots.Manager, opts CallTraceMaintenanceOptions) (CallTraceMaintenanceStats, error) {
	var stats CallTraceMaintenanceStats
	if bc == nil || !bc.CallTracesEnabled() {
		return stats, nil
	}
	dp := bc.DynProps()
	if dp == nil || dp.LatestSolidifiedBlockNum() <= 0 {
		return stats, nil
	}
	solidified := uint64(dp.LatestSolidifiedBlockNum())
	if head := bc.CurrentBlock(); head != nil && head.Number() < solidified {
		solidified = head.Number()
	}
	durableFinish, hasDurable, err := bc.callTraceDurableFrontier(solidified)
	if err != nil {
		return stats, err
	}
	if !hasDurable {
		return stats, nil
	}
	resolveBeginTx := func(blk uint64) (uint64, error) {
		return bc.resolveCallTraceBlockBeginTxNumWithSnapshots(blk, snapshotMgr)
	}

	hotMeta, hasHot, err := rawdb.ReadCallTraceHotCoverage(bc.db)
	if err != nil {
		return stats, err
	}

	var (
		hasCold bool
		coldTo  uint64
	)

	workCtx := ctx
	if workCtx == nil {
		workCtx = context.Background()
	}
	if !opts.SyncActive && opts.HeavyWorkGate != nil {
		workCtx, _ = snapshots.WithForegroundYield(workCtx, opts.HeavyWorkGate.PriorityFence())
	}
	acquireHeavyStep := func() (func(), bool) {
		if opts.HeavyWorkGate == nil {
			return func() {}, true
		}
		release, ok := opts.HeavyWorkGate.TryAcquireNamed(maintenance.HeavyWorkCallTrace)
		if ok {
			return release, true
		}
		stats.GateDeferred = true
		stats.MoreColdPending = true
		retry := opts.HeavyWorkGate.CooldownRemaining()
		if retry <= 0 {
			if fgDelay := opts.HeavyWorkGate.ForegroundRetryDelay(); fgDelay > 0 {
				retry = fgDelay
			} else {
				retry = 3 * time.Second
			}
		}
		stats.RetryAfter = retry
		return nil, false
	}
	heavyStepExecuted := false

	// 1. Archive cold publication + power-of-2 compaction + GTCTRT01 routing + O(1) hot prune.
	if snapshotDir != "" && snapshotMgr != nil && bc.config.EffectiveHistoryMode() == params.HistoryModeArchive {
		manifest := snapshotMgr.Manifest()
		if manifest != nil {
			coldSegs := manifest.CallTraceIndexSegments()
			var nextColdFrom uint64
			hasStart := false
			if len(coldSegs) > 0 {
				nextColdFrom = coldSegs[len(coldSegs)-1].ToTxNum + 1
				hasStart = true
			} else if hasHot {
				// Align first cold segment to the start of hot coverage (typically 0 or 1,
				// or the next aligned epoch boundary after online cutover).
				nextColdFrom = hotMeta.FromBlock
				hasStart = true
			}

			if hasStart {
				maxEpochs := opts.MaxColdEpochsPerPass
				if opts.HeavyWorkGate != nil {
					// Bound each shared-gate lease to one 65,536-block epoch so
					// CallTraces never starves EventLog V8 / History V7 / Direct V2.
					maxEpochs = 1
				} else if maxEpochs <= 0 && opts.SyncActive {
					maxEpochs = 4
				}
				// Only freeze complete aligned 65,536-block epochs that are both
				// below durable StageFinish/solidified AND completely settled out
				// of bc.buffer so unflushed hot rows are never skipped.
				nextEpochEnd := ((nextColdFrom/CallTraceColdStepBlocks)+1)*CallTraceColdStepBlocks - 1
				canBuildEpoch := nextEpochEnd <= durableFinish && nextColdFrom <= nextEpochEnd &&
					bc.buffer != nil && bc.buffer.HistoryPrefixSettled(nextEpochEnd)
				var builtRefs []snapshots.SegmentRef
				if canBuildEpoch {
					if release, ok := acquireHeavyStep(); ok {
						heavyStepExecuted = true
						buildErr := func() error {
							defer release()
							for nextEpochEnd <= durableFinish && nextColdFrom <= nextEpochEnd {
								if bc.buffer == nil || !bc.buffer.HistoryPrefixSettled(nextEpochEnd) {
									break
								}
								if maxEpochs > 0 && len(builtRefs) >= maxEpochs {
									stats.MoreColdPending = true
									break
								}
								if err := workCtx.Err(); err != nil {
									return err
								}
								ref, err := snapshots.BuildCallTraceSegmentFromRawDB(
									workCtx,
									bc.db,
									snapshotDir,
									nextColdFrom,
									nextEpochEnd,
									resolveBeginTx,
									bc.resolveCallTraceBlockHash,
								)
								if err != nil {
									return fmt.Errorf("calltrace: build cold segment [%d,%d]: %w", nextColdFrom, nextEpochEnd, err)
								}
								builtRefs = append(builtRefs, ref)
								stats.ColdSegmentsBuilt++
								nextColdFrom = nextEpochEnd + 1
								nextEpochEnd = nextColdFrom + CallTraceColdStepBlocks - 1
							}
							if len(builtRefs) > 0 {
								allSegs := append(append([]snapshots.SegmentRef(nil), coldSegs...), builtRefs...)
								var routingRefs []snapshots.SegmentRef
								if !opts.SyncActive && len(allSegs) > 0 && len(allSegs) <= 2048 {
									rref, err := snapshots.BuildCallTraceRoutingShard(workCtx, snapshotDir, allSegs)
									if err != nil {
										return fmt.Errorf("calltrace: build routing shard: %w", err)
									}
									routingRefs = []snapshots.SegmentRef{rref}
									stats.RoutingRebuilt = true
								}
								updated, err := snapshots.PublishCallTraceSegments(snapshotDir, builtRefs, routingRefs)
								if err != nil {
									return fmt.Errorf("calltrace: publish cold segments: %w", err)
								}
								lastRef := builtRefs[len(builtRefs)-1]
								if h, err := bc.resolveCallTraceBlockHash(lastRef.ToTxNum); err == nil {
									_ = rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageSnapshotCallTraceBuild, lastRef.ToTxNum, h)
								}
								manifest = updated
								coldSegs = manifest.CallTraceIndexSegments()
							}
							return nil
						}()
						if buildErr != nil {
							return stats, buildErr
						}
					}
				}

				// Power-of-2 background compaction: merge adjacent same-step pairs up to 16 steps (1M blocks).
				// When gated, defer compaction to the next lease if this pass already built a cold epoch.
				hasMergePair := -1
				for i := 0; i+1 < len(coldSegs); i++ {
					a, b := coldSegs[i], coldSegs[i+1]
					stepsA := a.AggregationSteps
					if stepsA == 0 {
						stepsA = 1
					}
					stepsB := b.AggregationSteps
					if stepsB == 0 {
						stepsB = 1
					}
					if stepsA == stepsB && stepsA*2 <= callTraceMaxCompactionSteps && b.FromTxNum == a.ToTxNum+1 {
						hasMergePair = i
						break
					}
				}
				if hasMergePair >= 0 {
					if opts.HeavyWorkGate != nil && (heavyStepExecuted || stats.GateDeferred) {
						stats.MoreColdPending = true
					} else if release, ok := acquireHeavyStep(); ok {
						heavyStepExecuted = true
						mergeErr := func() error {
							defer release()
							i := hasMergePair
							a, b := coldSegs[i], coldSegs[i+1]
							merged, err := snapshots.MergeCallTraceSegments(workCtx, snapshotDir, []snapshots.SegmentRef{a, b})
							if err != nil {
								return fmt.Errorf("calltrace: merge [%d,%d]+[%d,%d]: %w", a.FromTxNum, a.ToTxNum, b.FromTxNum, b.ToTxNum, err)
							}
							newAll := make([]snapshots.SegmentRef, 0, len(coldSegs)-1)
							newAll = append(newAll, coldSegs[:i]...)
							newAll = append(newAll, merged)
							newAll = append(newAll, coldSegs[i+2:]...)
							var routingRefs []snapshots.SegmentRef
							if !opts.SyncActive && len(newAll) <= 2048 {
								if rref, rerr := snapshots.BuildCallTraceRoutingShard(workCtx, snapshotDir, newAll); rerr == nil {
									routingRefs = []snapshots.SegmentRef{rref}
									stats.RoutingRebuilt = true
								}
							}
							updated, err := snapshots.PublishCallTraceSegments(snapshotDir, []snapshots.SegmentRef{merged}, routingRefs)
							if err != nil {
								return err
							}
							manifest = updated
							coldSegs = manifest.CallTraceIndexSegments()
							stats.ColdSegmentsMerged++
							// Check if another mergeable pair remains so caller can re-wake.
							for j := 0; j+1 < len(coldSegs); j++ {
								sa := coldSegs[j].AggregationSteps
								if sa == 0 {
									sa = 1
								}
								sb := coldSegs[j+1].AggregationSteps
								if sb == 0 {
									sb = 1
								}
								if sa == sb && sa*2 <= callTraceMaxCompactionSteps && coldSegs[j+1].FromTxNum == coldSegs[j].ToTxNum+1 {
									stats.MoreColdPending = true
									break
								}
							}
							return nil
						}()
						if mergeErr != nil {
							return stats, mergeErr
						}
					}
				}

				// Once sync completes (or if routing is missing/stale in steady state),
				// materialize one fresh GTCTRT01 routing shard over all active .cti files.
				if !opts.SyncActive && !stats.RoutingRebuilt && len(coldSegs) > 0 && len(coldSegs) <= 2048 {
					if !snapshots.ManifestCallTraceRoutingUpToDate(snapshotDir, manifest) {
						if opts.HeavyWorkGate != nil && (heavyStepExecuted || stats.GateDeferred) {
							stats.MoreColdPending = true
						} else if release, ok := acquireHeavyStep(); ok {
							heavyStepExecuted = true
							routeErr := func() error {
								defer release()
								rref, err := snapshots.BuildCallTraceRoutingShard(workCtx, snapshotDir, coldSegs)
								if err != nil {
									return fmt.Errorf("calltrace: build catchup routing shard: %w", err)
								}
								updated, err := snapshots.PublishCallTraceSegments(snapshotDir, nil, []snapshots.SegmentRef{rref})
								if err != nil {
									return fmt.Errorf("calltrace: publish catchup routing shard: %w", err)
								}
								manifest = updated
								stats.RoutingRebuilt = true
								return nil
							}()
							if routeErr != nil {
								return stats, routeErr
							}
						}
					}
				}
			}

			// Reclaim verified cold-covered hot epochs in O(1) via DeleteRange.
			if cFrom, cTo, cHas, err := snapshotMgr.CallTraceColdCoverage(); err == nil && cHas {
				hasCold = true
				coldTo = cTo
				pruneThrough := coldTo
				if pruneThrough > durableFinish {
					pruneThrough = durableFinish
				}
				if pruneThrough > 0 && bc.buffer != nil && bc.buffer.HistoryPrefixSettled(pruneThrough) {
					dropped, err := rawdb.PruneHotCallTraceEpochsFrom(bc.db, cFrom, pruneThrough)
					if err != nil {
						return stats, err
					}
					if dropped > 0 {
						stats.HotEpochsPruned = dropped
						if h, err := bc.resolveCallTraceBlockHash(pruneThrough); err == nil {
							_ = rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageCallTraceHotPrune, pruneThrough, h)
						}
					}
				}
			}

			// Reclaim obsolete retired CallTraces (.cti / .ctr) files inline
			// after verifying their active compacted replacements so multi-step
			// power-of-2 merges do not retain 5x disk space while syncing.
			if snapshots.ManifestHasRetiredCallTraces(manifest) {
				reclaimRes, rerr := snapshots.ReclaimRetiredCallTraceSegments(ctx, snapshotDir)
				if rerr != nil {
					callTraceLog.Warn("CallTraces retired segment reclaim failed", "err", rerr)
				} else if reclaimRes != nil {
					stats.RetiredFilesDeleted = reclaimRes.FilesDeleted
					stats.RetiredBytesDeleted = reclaimRes.BytesDeleted
					stats.RetiredTrimmed = reclaimRes.RetiredTrimmed
				}
			}
		}
	}

	// 2. Materialize hot epoch-prefixed call-trace-posting-v1 frames for the
	// live tail above coldTo up to the settled durable frontier (deferred during
	// bulk sync to avoid transient Pebble write amplification on epochs about to
	// freeze).
	if !opts.SyncActive && hasHot && durableFinish >= hotMeta.FromBlock {
		stageRow, hasStage, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageCallTraceIndex)
		if err != nil {
			return stats, err
		}
		startBlk := hotMeta.FromBlock
		if hasCold && coldTo+1 > startBlk {
			startBlk = coldTo + 1
		}
		if hasStage && stageRow.BlockNum+1 > startBlk {
			startBlk = stageRow.BlockNum + 1
		}
		if startBlk <= durableFinish && bc.buffer != nil && bc.buffer.HistoryPrefixSettled(durableFinish) {
			if opts.HeavyWorkGate != nil && (heavyStepExecuted || stats.GateDeferred) {
				stats.MoreColdPending = true
			} else if release, ok := acquireHeavyStep(); ok {
				var n uint64
				postErr := func() error {
					defer release()
					var err error
					n, err = rawdb.BuildHotCallTracePostingsStrict(
						workCtx,
						bc.db,
						startBlk,
						durableFinish,
						resolveBeginTx,
						bc.resolveCallTraceBlockHash,
					)
					return err
				}()
				if postErr != nil {
					return stats, postErr
				}
				stats.HotIndexedBlocks = n
			}
		}
	}
	if heavyStepExecuted && stats.MoreColdPending && stats.RetryAfter == 0 && opts.HeavyWorkGate != nil {
		if cooldown := opts.HeavyWorkGate.CooldownRemaining(); cooldown > 0 {
			stats.RetryAfter = cooldown
		}
	}
	return stats, nil
}

// CallTraceLifecycleOptions configures background CallTraces maintenance.
type CallTraceLifecycleOptions struct {
	Interval             time.Duration
	SyncActive           func() bool
	MaxColdEpochsPerPass int
	HeavyWorkGate        *maintenance.HeavyWorkGate
}

// CallTraceLifecycle runs periodic and wake-driven CallTraces maintenance
// (cold .cti/.ctr publication, compaction, O(1) epoch DeleteRange pruning,
// and steady-state hot posting ETL) under node.Lifecycle.
type CallTraceLifecycle struct {
	bc            *BlockChain
	snapshotDir   string
	snapshotMgr   *snapshots.Manager
	interval      time.Duration
	syncActive    func() bool
	maxEpochs     int
	heavyWorkGate *maintenance.HeavyWorkGate

	ctx     context.Context
	cancel  context.CancelFunc
	wake    chan struct{}
	done    chan struct{}
	mu      sync.Mutex
	started bool
	closed  bool
}

func NewCallTraceLifecycle(bc *BlockChain, snapshotDir string, snapshotMgr *snapshots.Manager, interval time.Duration) *CallTraceLifecycle {
	return NewCallTraceLifecycleWithOptions(bc, snapshotDir, snapshotMgr, CallTraceLifecycleOptions{
		Interval: interval,
	})
}

func NewCallTraceLifecycleWithOptions(bc *BlockChain, snapshotDir string, snapshotMgr *snapshots.Manager, opts CallTraceLifecycleOptions) *CallTraceLifecycle {
	if opts.Interval <= 0 {
		opts.Interval = 15 * time.Second
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &CallTraceLifecycle{
		bc:            bc,
		snapshotDir:   snapshotDir,
		snapshotMgr:   snapshotMgr,
		interval:      opts.Interval,
		syncActive:    opts.SyncActive,
		maxEpochs:     opts.MaxColdEpochsPerPass,
		heavyWorkGate: opts.HeavyWorkGate,
		ctx:           ctx,
		cancel:        cancel,
		wake:          make(chan struct{}, 1),
		done:          make(chan struct{}),
	}
}

func (l *CallTraceLifecycle) Start() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.started || l.closed {
		return nil
	}
	if l.bc == nil || !l.bc.CallTracesEnabled() {
		l.closed = true
		close(l.done)
		return nil
	}
	l.started = true
	go l.loop()
	callTraceLog.Info("CallTraces index lifecycle started", "interval", gtronlog.Duration(l.interval))
	return nil
}

func (l *CallTraceLifecycle) Stop() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	wasStarted := l.started
	if !l.started && !l.closed {
		l.closed = true
		close(l.done)
	}
	l.mu.Unlock()
	l.cancel()
	if wasStarted {
		<-l.done
	}
	return nil
}

func (l *CallTraceLifecycle) RequestPass() {
	if l == nil {
		return
	}
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

func (l *CallTraceLifecycle) loop() {
	defer close(l.done)
	ticker := time.NewTicker(l.interval)
	defer ticker.Stop()
	for {
		select {
		case <-l.ctx.Done():
			return
		case <-ticker.C:
		case <-l.wake:
		}
		syncing := l.syncActive != nil && l.syncActive()
		stats, err := CallTraceMaintenancePassWithOptions(l.ctx, l.bc, l.snapshotDir, l.snapshotMgr, CallTraceMaintenanceOptions{
			SyncActive:           syncing,
			MaxColdEpochsPerPass: l.maxEpochs,
			HeavyWorkGate:        l.heavyWorkGate,
		})
		if err != nil && l.ctx.Err() == nil {
			callTraceLog.Warn("CallTraces maintenance pass failed", "err", err)
			continue
		}
		if stats.HotIndexedBlocks > 0 || stats.ColdSegmentsBuilt > 0 || stats.ColdSegmentsMerged > 0 || stats.RoutingRebuilt || stats.HotEpochsPruned > 0 || stats.RetiredFilesDeleted > 0 || stats.RetiredTrimmed > 0 {
			callTraceLog.Info("CallTraces maintenance pass completed",
				"syncing", syncing,
				"hotIndexedBlocks", stats.HotIndexedBlocks,
				"coldBuilt", stats.ColdSegmentsBuilt,
				"coldMerged", stats.ColdSegmentsMerged,
				"routingRebuilt", stats.RoutingRebuilt,
				"hotEpochsPruned", stats.HotEpochsPruned,
				"retiredDeleted", stats.RetiredFilesDeleted,
				"retiredBytes", gtronlog.Bytes(stats.RetiredBytesDeleted),
				"retiredTrimmed", stats.RetiredTrimmed,
				"moreColdPending", stats.MoreColdPending)
		}
		if stats.MoreColdPending && l.ctx.Err() == nil {
			delay := time.Second
			if stats.RetryAfter > 0 {
				delay = stats.RetryAfter
			}
			// Yield briefly to avoid starving sync I/O or spinning against
			// HeavyWorkGate recovery cooldowns, then continue draining epochs.
			select {
			case <-l.ctx.Done():
				return
			case <-time.After(delay):
				l.RequestPass()
			}
		}
	}
}
