package snapshots

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tronprotocol/go-tron/core/maintenance"
)

const (
	// Tier-1 LaneColdCompaction defaults per #9.
	DefaultMaintSyncMinStep1Leaves       = 16
	DefaultMaintSyncHistoryMemBytes      = uint64(512 << 20)
	DefaultMaintSyncHistoryCPUWorkers    = 2
	DefaultMaintIdleHistoryMemBytes      = uint64(1536 << 20)
	DefaultMaintIdleHistoryCPUWorkers    = 6
	DefaultMaintCallTraceMergeMemBytes   = uint64(256 << 20)
	DefaultMaintCallTraceMergeCPUWorkers = 2
	DefaultMaintCallTraceMaxSteps        = uint64(16) // 16 * 65,536 = 1,048,576 blocks
	DefaultMaintRoutingMemBytes          = uint64(512 << 20)
	DefaultMaintRoutingCPUWorkers        = 2
	DefaultMaintRetiredPruneMemBytes     = uint64(64 << 20)
	DefaultMaintRetiredPruneCPUWorkers   = 1

	DefaultMaintPollInterval        = 500 * time.Millisecond
	DefaultMaintYieldCheckInterval  = 10 * time.Millisecond
	DefaultMaintHistoryMaxSteps     = defaultCompactionMaxSteps
	DefaultMaintRoutingMaxNewSource = accountRoutingShardMaxSources
)

// ColdMaintenanceWorkerConfig configures ColdMaintenanceWorker running on
// Tier-1 maintenance.LaneColdCompaction and maintenance.LaneMaintenanceAux.
type ColdMaintenanceWorkerConfig struct {
	Dir        string
	Scheduler  *maintenance.ResourceScheduler
	Publisher  *ManifestPublisher
	SyncActive func() bool
	TipFence   *maintenance.BlockInsertPriorityFence

	// Optional active-manifest verifier passed to PruneRetiredSegmentFilesContextWithVerifier.
	// When nil, NewColdMaintenanceWorker defaults to NewScopedCachedActiveManifestVerifier
	// so retiring .cti or small V7 segments never re-verifies unrelated active archives.
	VerifyActive ActiveManifestVerifier

	// RetainObsoleteSegments disables retired physical file deletion when true.
	RetainObsoleteSegments bool

	// History V7+V13 compaction controls.
	SyncMinStep1Leaves    int    // 0 -> DefaultMaintSyncMinStep1Leaves (16)
	CompactMaxSteps       uint64 // 0 -> DefaultMaintHistoryMaxSteps (1024)
	SyncHistoryMemBytes   uint64 // 0 -> 512 MiB
	SyncHistoryCPUWorkers int    // 0 -> 2
	IdleHistoryMemBytes   uint64 // 0 -> 1536 MiB
	IdleHistoryCPUWorkers int    // 0 -> 6
	SyncHistoryMaxSources uint64 // 0 -> busyHistoryCompactionSources
	IdleHistoryMaxSources uint64 // 0 -> idleHistoryCompactionMaxSources
	SyncHistoryMaxInputB  uint64 // 0 -> busyHistoryCompactionInputBytes
	IdleHistoryMaxInputB  uint64 // 0 -> idleHistoryCompactionMaxInputBytes
	SyncHistoryMaxRecords uint64 // 0 -> busyHistoryCompactionInputRecords
	IdleHistoryMaxRecords uint64 // 0 -> idleHistoryCompactionMaxInputRecords

	// CallTrace .cti power-of-2 compaction controls.
	CallTraceMaxSteps        uint64 // 0 -> DefaultMaintCallTraceMaxSteps (16)
	CallTraceMergeMemBytes   uint64 // 0 -> 256 MiB
	CallTraceMergeCPUWorkers int    // 0 -> 2

	// CompactRouting V2/V3 & .ctr refresh controls (strictly deferred while SyncActive).
	DisableRoutingRefresh bool
	RoutingMemBytes       uint64 // 0 -> 512 MiB
	RoutingCPUWorkers     int    // 0 -> 2
	RoutingMaxNewSources  int    // 0 -> 2048

	// Retired-file unlink & metadata trim controls (LaneMaintenanceAux).
	DisableRetiredPrune   bool
	DisableRetiredTrim    bool
	RetiredPruneMemBytes  uint64 // 0 -> 64 MiB
	RetiredPruneCPUWorker int    // 0 -> 1

	PollInterval       time.Duration // 0 -> 500ms
	YieldCheckInterval time.Duration // 0 -> 10ms
}

func (c ColdMaintenanceWorkerConfig) withDefaults() ColdMaintenanceWorkerConfig {
	if c.SyncMinStep1Leaves <= 0 {
		c.SyncMinStep1Leaves = DefaultMaintSyncMinStep1Leaves
	}
	if c.CompactMaxSteps == 0 {
		c.CompactMaxSteps = DefaultMaintHistoryMaxSteps
	}
	if c.SyncHistoryMemBytes == 0 {
		c.SyncHistoryMemBytes = DefaultMaintSyncHistoryMemBytes
	}
	if c.SyncHistoryCPUWorkers <= 0 {
		c.SyncHistoryCPUWorkers = DefaultMaintSyncHistoryCPUWorkers
	}
	if c.IdleHistoryMemBytes == 0 {
		c.IdleHistoryMemBytes = DefaultMaintIdleHistoryMemBytes
	}
	if c.IdleHistoryCPUWorkers <= 0 {
		c.IdleHistoryCPUWorkers = DefaultMaintIdleHistoryCPUWorkers
	}
	if c.SyncHistoryMaxSources == 0 {
		c.SyncHistoryMaxSources = busyHistoryCompactionSources
	}
	if c.IdleHistoryMaxSources == 0 {
		c.IdleHistoryMaxSources = idleHistoryCompactionMaxSources
	}
	if c.SyncHistoryMaxInputB == 0 {
		c.SyncHistoryMaxInputB = busyHistoryCompactionInputBytes
	}
	if c.IdleHistoryMaxInputB == 0 {
		c.IdleHistoryMaxInputB = idleHistoryCompactionMaxInputBytes
	}
	if c.SyncHistoryMaxRecords == 0 {
		c.SyncHistoryMaxRecords = busyHistoryCompactionInputRecords
	}
	if c.IdleHistoryMaxRecords == 0 {
		c.IdleHistoryMaxRecords = idleHistoryCompactionMaxInputRecords
	}
	if c.CallTraceMaxSteps == 0 {
		c.CallTraceMaxSteps = DefaultMaintCallTraceMaxSteps
	}
	if c.CallTraceMergeMemBytes == 0 {
		c.CallTraceMergeMemBytes = DefaultMaintCallTraceMergeMemBytes
	}
	if c.CallTraceMergeCPUWorkers <= 0 {
		c.CallTraceMergeCPUWorkers = DefaultMaintCallTraceMergeCPUWorkers
	}
	if c.RoutingMemBytes == 0 {
		c.RoutingMemBytes = DefaultMaintRoutingMemBytes
	}
	if c.RoutingCPUWorkers <= 0 {
		c.RoutingCPUWorkers = DefaultMaintRoutingCPUWorkers
	}
	if c.RoutingMaxNewSources <= 0 {
		c.RoutingMaxNewSources = DefaultMaintRoutingMaxNewSource
	}
	if c.RetiredPruneMemBytes == 0 {
		c.RetiredPruneMemBytes = DefaultMaintRetiredPruneMemBytes
	}
	if c.RetiredPruneCPUWorker <= 0 {
		c.RetiredPruneCPUWorker = DefaultMaintRetiredPruneCPUWorkers
	}
	if c.PollInterval <= 0 {
		c.PollInterval = DefaultMaintPollInterval
	}
	if c.YieldCheckInterval <= 0 {
		c.YieldCheckInterval = DefaultMaintYieldCheckInterval
	}
	return c
}

// ColdMaintenancePassResult describes the work completed in one StepOnce pass.
type ColdMaintenancePassResult struct {
	HistoryMerged          bool
	CallTraceMerged        bool
	CallTraceRoutingBuilt  bool
	HistoryRoutingBuilt    bool
	HistoryRoutingKind     SegmentKind
	RetiredFilesDeleted    int
	RetiredMetadataTrimmed int
	Preempted              bool
}

// ColdMaintenanceWorkerStats snapshots cumulative Tier-1 maintenance activity.
type ColdMaintenanceWorkerStats struct {
	HistoryMerges          uint64
	CallTraceMerges        uint64
	CallTraceRoutingBuilds uint64
	HistoryRoutingBuilds   uint64
	RetiredFilesDeleted    uint64
	RetiredBytesDeleted    uint64
	RetiredMetadataTrimmed uint64
	Preemptions            uint64
	LastError              string
}

// ColdMaintenanceWorker runs opportunistic Tier-1 maintenance on
// maintenance.LaneColdCompaction and maintenance.LaneMaintenanceAux:
//   - V7+V13 leaf merges (during sync: only when step=1 leaves >= 16, 512 MiB / 2 CPU;
//     idle: 1536 MiB / 6 CPU),
//   - CallTrace .cti power-of-2 merges (256 MiB / 2 CPU),
//   - CompactRouting V2/V3 & .ctr refresh (strictly deferred while SyncActive == true),
//   - Retired-file unlink & absent retired metadata trim.
//
// All manifest mutations flow through ManifestPublisher, and every long-running
// job cooperatively yields via ResourceLease.ShouldYield() / YieldIfNeeded().
type ColdMaintenanceWorker struct {
	cfg ColdMaintenanceWorkerConfig

	mu             sync.Mutex
	steps          coldStepGate
	started        bool
	cancel         context.CancelFunc
	doneCh         chan struct{}
	wakeCh         chan struct{}
	routingIdleGen uint64
	ctRouteIdleGen uint64
	retiredCursor  retiredMetadataSweepCursor
	stats          ColdMaintenanceWorkerStats
}

// NewColdMaintenanceWorker validates cfg and returns an unstarted worker.
func NewColdMaintenanceWorker(cfg ColdMaintenanceWorkerConfig) (*ColdMaintenanceWorker, error) {
	if cfg.Dir == "" {
		return nil, errors.New("snapshots: ColdMaintenanceWorker requires non-empty Dir")
	}
	if cfg.Publisher == nil {
		return nil, errors.New("snapshots: ColdMaintenanceWorker requires non-nil ManifestPublisher")
	}
	cfg = cfg.withDefaults()
	if cfg.VerifyActive == nil {
		cfg.VerifyActive = NewScopedCachedActiveManifestVerifier()
	}
	return &ColdMaintenanceWorker{
		cfg:    cfg,
		wakeCh: make(chan struct{}, 1),
	}, nil
}

// Start launches the background Tier-1 maintenance loop (node.Lifecycle).
func (w *ColdMaintenanceWorker) Start() error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started {
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	doneCh := make(chan struct{})
	w.started = true
	w.cancel = cancel
	w.doneCh = doneCh
	go w.loop(ctx, doneCh)
	return nil
}

// Stop halts the background loop and waits for completion (node.Lifecycle).
func (w *ColdMaintenanceWorker) Stop() error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	if !w.started {
		w.mu.Unlock()
		return nil
	}
	cancel := w.cancel
	doneCh := w.doneCh
	w.started = false
	w.cancel = nil
	w.doneCh = nil
	w.mu.Unlock()

	cancel()
	<-doneCh
	return nil
}

// NotifyWork wakes the maintenance loop early (e.g. after sync finishes).
func (w *ColdMaintenanceWorker) NotifyWork() {
	if w == nil {
		return
	}
	select {
	case w.wakeCh <- struct{}{}:
	default:
	}
}

// Pause preempts any in-flight StepOnce pass and prevents new passes from
// starting until the returned resume closure is invoked.
func (w *ColdMaintenanceWorker) Pause() func() {
	if w == nil {
		return func() {}
	}
	return w.steps.pause()
}

// Stats returns a point-in-time snapshot of maintenance statistics.
func (w *ColdMaintenanceWorker) Stats() ColdMaintenanceWorkerStats {
	if w == nil {
		return ColdMaintenanceWorkerStats{}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stats
}

func (w *ColdMaintenanceWorker) isSyncActive() bool {
	return w.cfg.SyncActive != nil && w.cfg.SyncActive()
}

func (w *ColdMaintenanceWorker) recordError(err error) {
	w.mu.Lock()
	if err == nil {
		w.stats.LastError = ""
	} else {
		w.stats.LastError = err.Error()
	}
	w.mu.Unlock()
}

func (w *ColdMaintenanceWorker) loop(ctx context.Context, done chan struct{}) {
	defer close(done)
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()

	for {
		res, err := w.StepOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if !errors.Is(err, context.Canceled) {
				w.recordError(err)
				coldSnapshotLog.Warn("ColdMaintenanceWorker step failed; will retry", "err", err)
			}
		} else {
			w.recordError(nil)
			if (res.HistoryMerged || res.CallTraceMerged || res.CallTraceRoutingBuilt ||
				res.HistoryRoutingBuilt || res.RetiredFilesDeleted > 0 || res.RetiredMetadataTrimmed > 0) &&
				!res.Preempted {
				continue
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-w.wakeCh:
		case <-ticker.C:
		}
	}
}

// StepOnce runs at most one bounded opportunistic Tier-1 pass across:
//  1. Retired-file unlink & absent retired metadata trim (LaneMaintenanceAux),
//  2. V7+V13 leaf/coarse compaction (LaneColdCompaction),
//  3. CallTrace .cti power-of-2 compaction (LaneColdCompaction),
//  4. CompactRouting V2/V3 & .ctr refresh (LaneColdCompaction, idle ONLY).
func (w *ColdMaintenanceWorker) StepOnce(ctx context.Context) (ColdMaintenancePassResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ColdMaintenancePassResult{}, err
	}
	ctx, finish, err := w.steps.begin(ctx)
	if err != nil {
		return ColdMaintenancePassResult{}, err
	}
	defer finish()

	var out ColdMaintenancePassResult
	manifest, err := loadProductionManifestReadOnly(w.cfg.Dir)
	if err != nil {
		if os.IsNotExist(err) {
			return out, nil
		}
		return out, err
	}
	syncing := w.isSyncActive()

	// 1. Retired-file unlink & metadata trim (LaneMaintenanceAux) so disk usage
	// stays bounded during both sync and idle.
	if !w.cfg.DisableRetiredPrune && !w.cfg.RetainObsoleteSegments && len(manifest.Retired) > 0 {
		deleted, trimmed, preempted, pruneErr := w.tryPruneRetired(ctx, manifest, syncing)
		if pruneErr != nil {
			return out, pruneErr
		}
		out.RetiredFilesDeleted = deleted
		out.RetiredMetadataTrimmed = trimmed
		if preempted {
			out.Preempted = true
			return out, nil
		}
		if deleted > 0 || trimmed > 0 {
			return out, nil
		}
	}

	// 2. V7+V13 leaf/coarse merges (LaneColdCompaction).
	merged, preempted, err := w.tryCompactHistory(ctx, manifest, syncing)
	if err != nil {
		return out, err
	}
	if preempted {
		out.Preempted = true
		return out, nil
	}
	if merged {
		out.HistoryMerged = true
		return out, nil
	}

	// 3. CallTrace .cti power-of-2 merges (LaneColdCompaction).
	ctMerged, preempted, err := w.tryCompactCallTraces(ctx, manifest, syncing)
	if err != nil {
		return out, err
	}
	if preempted {
		out.Preempted = true
		return out, nil
	}
	if ctMerged {
		out.CallTraceMerged = true
		return out, nil
	}

	// 4. CompactRouting V2/V3 & .ctr refresh — STRICTLY DEFERRED while SyncActive == true.
	if syncing || w.cfg.DisableRoutingRefresh {
		return out, nil
	}

	ctRouteBuilt, preempted, err := w.tryRefreshCallTraceRouting(ctx, manifest)
	if err != nil {
		return out, err
	}
	if preempted {
		out.Preempted = true
		return out, nil
	}
	if ctRouteBuilt {
		out.CallTraceRoutingBuilt = true
		return out, nil
	}

	routeKind, routeBuilt, preempted, err := w.tryRefreshHistoryRouting(ctx, manifest)
	if err != nil {
		return out, err
	}
	if preempted {
		out.Preempted = true
		return out, nil
	}
	if routeBuilt {
		out.HistoryRoutingBuilt = true
		out.HistoryRoutingKind = routeKind
		return out, nil
	}
	return out, nil
}

// withTier1PreemptionContext runs a scoped cooperative preemption monitor on
// lease while a Tier-1 build executes. If Tier-0 needs budget or backpressure
// engages, lease.YieldIfNeeded returns ErrTier1Preempted and cancels workCtx
// so inner snapshot loops unwind and release the Tier-1 lease immediately.
func (w *ColdMaintenanceWorker) withTier1PreemptionContext(
	parent context.Context,
	lease *maintenance.ResourceLease,
	syncing bool,
) (workCtx context.Context, stop func(), preempted func() bool) {
	baseCtx := parent
	if !syncing && w.cfg.TipFence != nil {
		baseCtx, _ = WithForegroundYield(baseCtx, w.cfg.TipFence)
	}
	workCtx, cancel := context.WithCancel(baseCtx)
	var wasPreempted atomic.Bool

	if lease == nil || lease.Lane().Tier() == 0 {
		return workCtx, cancel, wasPreempted.Load
	}

	watchStop := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		ticker := time.NewTicker(w.cfg.YieldCheckInterval)
		defer ticker.Stop()
		for {
			if lease.ShouldYield() {
				if err := lease.YieldIfNeeded(workCtx); errors.Is(err, maintenance.ErrTier1Preempted) {
					wasPreempted.Store(true)
					cancel()
					return
				}
			}
			select {
			case <-watchStop:
				return
			case <-workCtx.Done():
				return
			case <-ticker.C:
			}
		}
	}()

	var once sync.Once
	stop = func() {
		once.Do(func() {
			close(watchStop)
			<-watchDone
			cancel()
		})
	}
	return workCtx, stop, wasPreempted.Load
}

func (w *ColdMaintenanceWorker) recordPreemption() {
	w.mu.Lock()
	w.stats.Preemptions++
	w.mu.Unlock()
}

func (w *ColdMaintenanceWorker) tryCompactHistory(ctx context.Context, manifest *Manifest, syncing bool) (merged bool, preempted bool, err error) {
	historyCfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok || !historyCfg.HasHistory {
		return false, false, nil
	}
	if manifest.HistoryStagingResetEpoch != 0 {
		historyCfg.HistoryPathStem = fmt.Sprintf("history-staging-epoch-%d/%s", manifest.HistoryStagingResetEpoch, historyCfg.HistoryPathStem)
	}
	candidates := historyCompactionCandidates(manifest, historyCfg)
	if len(candidates) < 2 {
		return false, false, nil
	}

	var (
		req    maintenance.ResourceRequest
		cmpCfg CompactionConfig
	)
	if syncing {
		step1Leaves := 0
		for _, c := range candidates {
			if c.history.effectiveAggregationSteps() == 1 {
				step1Leaves++
			}
		}
		if step1Leaves < w.cfg.SyncMinStep1Leaves {
			return false, false, nil
		}
		req = maintenance.ResourceRequest{
			Lane:          maintenance.LaneColdCompaction,
			MemoryBytes:   w.cfg.SyncHistoryMemBytes,
			CPUWorkers:    w.cfg.SyncHistoryCPUWorkers,
			MinCPUWorkers: 1,
		}
		cmpCfg = CompactionConfig{
			MaxSteps:             w.cfg.CompactMaxSteps,
			BusyLeafOnly:         true,
			MaxInputBytes:        w.cfg.SyncHistoryMaxInputB,
			MaxInputLogicalBytes: busyHistoryCompactionLogicalBytes,
			MaxInputRecords:      w.cfg.SyncHistoryMaxRecords,
			MaxSources:           w.cfg.SyncHistoryMaxSources,
		}
	} else {
		req = maintenance.ResourceRequest{
			Lane:          maintenance.LaneColdCompaction,
			MemoryBytes:   w.cfg.IdleHistoryMemBytes,
			CPUWorkers:    w.cfg.IdleHistoryCPUWorkers,
			MinCPUWorkers: 1,
		}
		cmpCfg = CompactionConfig{
			MaxSteps:        w.cfg.CompactMaxSteps,
			MaxInputBytes:   w.cfg.IdleHistoryMaxInputB,
			MaxInputRecords: w.cfg.IdleHistoryMaxRecords,
			MaxSources:      w.cfg.IdleHistoryMaxSources,
		}
	}

	lease, granted := w.cfg.Scheduler.TryAcquire(req)
	if !granted {
		return false, false, nil
	}
	defer lease.Release()

	if lease.ShouldYield() {
		if yerr := lease.YieldIfNeeded(ctx); errors.Is(yerr, maintenance.ErrTier1Preempted) {
			w.recordPreemption()
			return false, true, nil
		} else if yerr != nil {
			return false, false, yerr
		}
	}

	workCtx, stopWatch, wasPreempted := w.withTier1PreemptionContext(ctx, lease, syncing)
	defer stopWatch()

	readCost := func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
		return readHistoryCompactionInputCost(workCtx, w.cfg.Dir, c)
	}

	var (
		selection historyCompactionSelection
		selected  bool
	)
	if syncing {
		selection, selected, err = selectBudgetedHistoryCompactionLeaves(workCtx, candidates, cmpCfg, readCost)
	} else {
		selection, selected, err = selectBudgetedCoarseHistoryCompactionRun(workCtx, candidates, 2, w.cfg.CompactMaxSteps, cmpCfg, readCost)
	}
	if err != nil {
		if wasPreempted() {
			w.recordPreemption()
			return false, true, nil
		}
		return false, false, err
	}
	if !selected {
		return false, false, nil
	}
	selection.sourceWorkers = min(2, lease.CPUWorkers())
	selection.compressionWorkers = lease.CPUWorkers()

	buildCtx, releasePending := withPendingOutputScope(workCtx, w.cfg.Dir)
	defer releasePending()

	refs, buildErr := compactStateDomainChangeBinaryHistoryRunContext(buildCtx, w.cfg.Dir, historyCfg, selection)
	stopWatch()
	if buildErr != nil {
		created := pendingOutputScopeFromContext(buildCtx).ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(w.cfg.Dir, manifest, created...)
		if wasPreempted() {
			w.recordPreemption()
			return false, true, nil
		}
		return false, false, buildErr
	}
	if wasPreempted() || lease.ShouldYield() {
		if yerr := lease.YieldIfNeeded(ctx); errors.Is(yerr, maintenance.ErrTier1Preempted) || wasPreempted() {
			created := pendingOutputScopeFromContext(buildCtx).ReleaseForCleanup()
			reclaimUnreferencedBuiltOutputs(w.cfg.Dir, manifest, created...)
			w.recordPreemption()
			return false, true, nil
		}
	}

	priority := PublishImmediate
	if syncing {
		priority = PublishCoalesce
	}
	_, pubErr := w.cfg.Publisher.Publish(ctx, ManifestMutation{
		Lane:            maintenance.LaneColdCompaction,
		Kind:            MutationCompactHistory,
		Priority:        priority,
		NewSegments:     refs,
		RequireExisting: true,
		Validate: func(current *Manifest) error {
			return validateHistoryCompactionTarget(manifest, current, SegmentDatasetStateDomainChange, selection, refs)
		},
		Apply: func(next *Manifest) error {
			return applyHistoryCompactionReplacement(next, selection, refs)
		},
	})
	if pubErr != nil {
		if !isManifestPostRenameSyncError(pubErr) {
			created := pendingOutputScopeFromContext(buildCtx).ReleaseForCleanup()
			reclaimUnreferencedBuiltOutputs(w.cfg.Dir, manifest, created...)
		}
		return false, false, fmt.Errorf("snapshots: publish compacted V7 history [%d,%d]: %w", selection.fromTxNum, selection.toTxNum, pubErr)
	}
	releasePending()

	w.mu.Lock()
	w.stats.HistoryMerges++
	w.mu.Unlock()
	return true, false, nil
}

func applyHistoryCompactionReplacement(next *Manifest, selection historyCompactionSelection, replacementRefs []SegmentRef) error {
	if next == nil || len(replacementRefs) == 0 {
		return errors.New("snapshots: empty history compaction replacement")
	}
	retireSet := make(map[segmentRefKey]struct{}, len(selection.candidates)*2)
	for _, cand := range selection.candidates {
		retireSet[makeSegmentRefKey(cand.history)] = struct{}{}
		for _, comp := range cand.companions {
			retireSet[makeSegmentRefKey(comp)] = struct{}{}
		}
	}
	kept := make([]SegmentRef, 0, len(next.Segments)-len(retireSet)+len(replacementRefs))
	for _, ref := range next.Segments {
		if _, retiring := retireSet[makeSegmentRefKey(ref)]; retiring {
			next.Retired = append(next.Retired, ref)
			continue
		}
		kept = append(kept, ref)
	}
	next.Segments = append(kept, replacementRefs...)
	next.Retired = dedupeSegmentRefsInPlace(next.Retired)
	return nil
}

func (w *ColdMaintenanceWorker) tryCompactCallTraces(ctx context.Context, manifest *Manifest, syncing bool) (merged bool, preempted bool, err error) {
	coldSegs := manifest.CallTraceIndexSegments()
	if len(coldSegs) < 2 {
		return false, false, nil
	}
	pairIdx := -1
	for i := 0; i+1 < len(coldSegs); i++ {
		a, b := coldSegs[i], coldSegs[i+1]
		sa := a.effectiveAggregationSteps()
		sb := b.effectiveAggregationSteps()
		if sa == sb && sa*2 <= w.cfg.CallTraceMaxSteps && b.FromTxNum == a.ToTxNum+1 {
			pairIdx = i
			break
		}
	}
	if pairIdx < 0 {
		return false, false, nil
	}
	a, b := coldSegs[pairIdx], coldSegs[pairIdx+1]

	lease, granted := w.cfg.Scheduler.TryAcquire(maintenance.ResourceRequest{
		Lane:          maintenance.LaneColdCompaction,
		MemoryBytes:   w.cfg.CallTraceMergeMemBytes,
		CPUWorkers:    w.cfg.CallTraceMergeCPUWorkers,
		MinCPUWorkers: 1,
	})
	if !granted {
		return false, false, nil
	}
	defer lease.Release()

	if lease.ShouldYield() {
		if yerr := lease.YieldIfNeeded(ctx); errors.Is(yerr, maintenance.ErrTier1Preempted) {
			w.recordPreemption()
			return false, true, nil
		} else if yerr != nil {
			return false, false, yerr
		}
	}

	workCtx, stopWatch, wasPreempted := w.withTier1PreemptionContext(ctx, lease, syncing)
	defer stopWatch()

	localPending := newPendingOutputScope(w.cfg.Dir)
	endBuild := beginPendingSnapshotBuild(w.cfg.Dir)
	mergedRef, mergeErr := MergeCallTraceSegmentsWithWorkers(withExistingPendingOutputScope(workCtx, localPending), w.cfg.Dir, []SegmentRef{a, b}, lease.CPUWorkers())
	endBuild()
	stopWatch()
	cleanupBuilt := func() {
		created := localPending.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(w.cfg.Dir, manifest, created...)
	}
	if mergeErr != nil {
		localPending.Release()
		if wasPreempted() {
			w.recordPreemption()
			return false, true, nil
		}
		return false, false, mergeErr
	}
	if wasPreempted() || lease.ShouldYield() {
		if yerr := lease.YieldIfNeeded(ctx); errors.Is(yerr, maintenance.ErrTier1Preempted) || wasPreempted() {
			cleanupBuilt()
			w.recordPreemption()
			return false, true, nil
		}
	}

	priority := PublishImmediate
	if syncing {
		priority = PublishCoalesce
	}
	_, pubErr := w.cfg.Publisher.Publish(ctx, ManifestMutation{
		Lane:            maintenance.LaneColdCompaction,
		Kind:            MutationCompactCallTrace,
		Priority:        priority,
		NewSegments:     []SegmentRef{mergedRef},
		RequireExisting: true,
		Validate: func(current *Manifest) error {
			if current == nil {
				return errors.New("snapshots: missing manifest for calltrace merge")
			}
			active := current.CallTraceIndexSegments()
			hasA, hasB := false, false
			for _, ref := range active {
				if ref == a {
					hasA = true
				}
				if ref == b {
					hasB = true
				}
			}
			if !hasA || !hasB {
				return errors.New("snapshots: calltrace merge sources changed concurrently")
			}
			return nil
		},
		Apply: func(next *Manifest) error {
			return applyCallTraceManifestUpdate(next, []SegmentRef{mergedRef}, nil)
		},
	})
	if pubErr != nil {
		if !isManifestPostRenameSyncError(pubErr) {
			cleanupBuilt()
		} else {
			localPending.Release()
		}
		return false, false, fmt.Errorf("snapshots: publish merged calltrace [%d,%d]: %w", mergedRef.FromTxNum, mergedRef.ToTxNum, pubErr)
	}
	localPending.Release()

	w.mu.Lock()
	w.stats.CallTraceMerges++
	w.mu.Unlock()
	return true, false, nil
}

func (w *ColdMaintenanceWorker) tryRefreshCallTraceRouting(ctx context.Context, manifest *Manifest) (built bool, preempted bool, err error) {
	w.mu.Lock()
	idleGen := w.ctRouteIdleGen
	w.mu.Unlock()
	if idleGen != 0 && idleGen == manifest.Generation {
		return false, false, nil
	}

	coldSegs := manifest.CallTraceIndexSegments()
	if len(coldSegs) == 0 || len(coldSegs) > callTraceRoutingMaxSources || ManifestCallTraceRoutingUpToDate(w.cfg.Dir, manifest) {
		w.mu.Lock()
		w.ctRouteIdleGen = manifest.Generation
		w.mu.Unlock()
		return false, false, nil
	}

	lease, granted := w.cfg.Scheduler.TryAcquire(maintenance.ResourceRequest{
		Lane:          maintenance.LaneColdCompaction,
		MemoryBytes:   w.cfg.CallTraceMergeMemBytes,
		CPUWorkers:    w.cfg.CallTraceMergeCPUWorkers,
		MinCPUWorkers: 1,
	})
	if !granted {
		return false, false, nil
	}
	defer lease.Release()

	workCtx, stopWatch, wasPreempted := w.withTier1PreemptionContext(ctx, lease, false)
	defer stopWatch()

	localPending := newPendingOutputScope(w.cfg.Dir)
	endBuild := beginPendingSnapshotBuild(w.cfg.Dir)
	rref, buildErr := BuildCallTraceRoutingShard(withExistingPendingOutputScope(workCtx, localPending), w.cfg.Dir, coldSegs)
	endBuild()
	stopWatch()
	cleanupBuilt := func() {
		created := localPending.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(w.cfg.Dir, manifest, created...)
	}
	if buildErr != nil {
		localPending.Release()
		if wasPreempted() {
			w.recordPreemption()
			return false, true, nil
		}
		return false, false, buildErr
	}
	if wasPreempted() || lease.ShouldYield() {
		if yerr := lease.YieldIfNeeded(ctx); errors.Is(yerr, maintenance.ErrTier1Preempted) || wasPreempted() {
			cleanupBuilt()
			w.recordPreemption()
			return false, true, nil
		}
	}

	_, pubErr := w.cfg.Publisher.Publish(ctx, ManifestMutation{
		Lane:            maintenance.LaneColdCompaction,
		Kind:            MutationUpdateRouting,
		Priority:        PublishImmediate,
		NewSegments:     []SegmentRef{rref},
		RequireExisting: true,
		Validate: func(current *Manifest) error {
			if current == nil || !slices.Equal(current.CallTraceIndexSegments(), coldSegs) {
				return errors.New("snapshots: active calltrace segments changed during .ctr routing build")
			}
			return nil
		},
		Apply: func(next *Manifest) error {
			return applyCallTraceManifestUpdate(next, nil, []SegmentRef{rref})
		},
	})
	if pubErr != nil {
		if !isManifestPostRenameSyncError(pubErr) {
			cleanupBuilt()
		} else {
			localPending.Release()
		}
		return false, false, fmt.Errorf("snapshots: publish calltrace routing shard: %w", pubErr)
	}
	localPending.Release()

	w.mu.Lock()
	w.ctRouteIdleGen = 0
	w.stats.CallTraceRoutingBuilds++
	w.mu.Unlock()
	return true, false, nil
}

func (w *ColdMaintenanceWorker) tryRefreshHistoryRouting(ctx context.Context, manifest *Manifest) (kind SegmentKind, built bool, preempted bool, err error) {
	w.mu.Lock()
	idleGen := w.routingIdleGen
	w.mu.Unlock()
	if idleGen != 0 && idleGen == manifest.Generation {
		return "", false, false, nil
	}

	hasHistory := false
	for _, ref := range manifest.Segments {
		if ref.normalizedDataset() == SegmentDatasetStateDomainChange && ref.Kind == SegmentHistory {
			hasHistory = true
			break
		}
	}
	if !hasHistory {
		w.mu.Lock()
		w.routingIdleGen = manifest.Generation
		w.mu.Unlock()
		return "", false, false, nil
	}

	lease, granted := w.cfg.Scheduler.TryAcquire(maintenance.ResourceRequest{
		Lane:          maintenance.LaneColdCompaction,
		MemoryBytes:   w.cfg.RoutingMemBytes,
		CPUWorkers:    w.cfg.RoutingCPUWorkers,
		MinCPUWorkers: 1,
	})
	if !granted {
		return "", false, false, nil
	}
	defer lease.Release()

	if lease.ShouldYield() {
		if yerr := lease.YieldIfNeeded(ctx); errors.Is(yerr, maintenance.ErrTier1Preempted) {
			w.recordPreemption()
			return "", false, true, nil
		} else if yerr != nil {
			return "", false, false, yerr
		}
	}

	workCtx, stopWatch, wasPreempted := w.withTier1PreemptionContext(ctx, lease, false)
	defer stopWatch()

	buildCtx, releasePending := withPendingOutputScope(workCtx, w.cfg.Dir)
	defer releasePending()

	type routingFamilyBuilder struct {
		kind  SegmentKind
		build func(context.Context, string, *Manifest, int) (SegmentRef, bool, error)
	}
	families := []routingFamilyBuilder{
		{SegmentSmallSystemHistoryRouting, BuildSmallSystemHistoryRoutingContext},
		{SegmentMetadataHistoryRouting, nil},
		{SegmentAccountHistoryRouting, BuildAccountHistoryRoutingContext},
		{SegmentStorageHistoryRouting, BuildStorageHistoryRoutingContext},
		{SegmentAuxiliaryKVHistoryRouting, BuildAuxKVHistoryRoutingContext},
	}

	var builtRefs []SegmentRef
	var builtKind SegmentKind
	for _, fam := range families {
		if wasPreempted() || lease.ShouldYield() {
			if yerr := lease.YieldIfNeeded(ctx); errors.Is(yerr, maintenance.ErrTier1Preempted) || wasPreempted() {
				created := pendingOutputScopeFromContext(buildCtx).ReleaseForCleanup()
				queueOrReclaimUnreferencedBuiltOutputs(ctx, w.cfg.Dir, manifest, created...)
				w.recordPreemption()
				return "", false, true, nil
			}
		}
		var buildErr error
		maxNew := w.cfg.RoutingMaxNewSources
		if fam.kind == SegmentMetadataHistoryRouting {
			builtRefs, buildErr = buildMaintenanceMetadataPages(buildCtx, w.cfg.Dir, manifest, maxNew)
		} else {
			if fam.kind == SegmentSmallSystemHistoryRouting {
				maxNew = min(maxNew, systemHistoryRoutingMaxNewSources)
			}
			ref, ok, err := fam.build(buildCtx, w.cfg.Dir, manifest, maxNew)
			buildErr = err
			if ok {
				builtRefs = []SegmentRef{ref}
			}
		}
		if buildErr != nil {
			created := pendingOutputScopeFromContext(buildCtx).ReleaseForCleanup()
			queueOrReclaimUnreferencedBuiltOutputs(ctx, w.cfg.Dir, manifest, created...)
			if wasPreempted() {
				w.recordPreemption()
				return "", false, true, nil
			}
			return "", false, false, buildErr
		}
		if len(builtRefs) > 0 {
			builtKind = fam.kind
			break
		}
	}
	stopWatch()

	if builtKind == "" {
		w.mu.Lock()
		w.routingIdleGen = manifest.Generation
		w.mu.Unlock()
		return "", false, false, nil
	}
	if wasPreempted() {
		created := pendingOutputScopeFromContext(buildCtx).ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(w.cfg.Dir, manifest, created...)
		w.recordPreemption()
		return "", false, true, nil
	}

	from, to := builtRefs[0].FromTxNum, builtRefs[len(builtRefs)-1].ToTxNum
	expectedHistoryRefs := overlappingActiveStateHistoryRefs(manifest, from, to)
	_, pubErr := w.cfg.Publisher.Publish(ctx, ManifestMutation{
		Lane:            maintenance.LaneColdCompaction,
		Kind:            MutationUpdateRouting,
		Priority:        PublishImmediate,
		NewSegments:     builtRefs,
		RequireExisting: true,
		Validate: func(current *Manifest) error {
			if current == nil {
				return errors.New("snapshots: missing manifest for history routing publish")
			}
			got := overlappingActiveStateHistoryRefs(current, from, to)
			if !slices.Equal(got, expectedHistoryRefs) {
				return fmt.Errorf("snapshots: active state-history segments in [%d,%d] changed during %s routing build",
					from, to, builtKind)
			}
			return nil
		},
		Apply: func(next *Manifest) error {
			for _, ref := range builtRefs {
				if err := applyHistoryRoutingUpdate(next, ref); err != nil {
					return err
				}
			}
			return nil
		},
	})
	if pubErr != nil {
		if !isManifestPostRenameSyncError(pubErr) {
			created := pendingOutputScopeFromContext(buildCtx).ReleaseForCleanup()
			reclaimUnreferencedBuiltOutputs(w.cfg.Dir, manifest, created...)
		}
		return "", false, false, fmt.Errorf("snapshots: publish %s routing shard: %w", builtKind, pubErr)
	}
	releasePending()

	w.mu.Lock()
	w.routingIdleGen = 0
	w.stats.HistoryRoutingBuilds++
	w.mu.Unlock()
	return builtKind, true, false, nil
}

func overlappingActiveStateHistoryRefs(m *Manifest, fromTx, toTx uint64) []SegmentRef {
	if m == nil {
		return nil
	}
	var out []SegmentRef
	for _, ref := range m.Segments {
		if ref.normalizedDataset() != SegmentDatasetStateDomainChange {
			continue
		}
		if ref.Kind != SegmentHistory && ref.Kind != SegmentAccessor {
			continue
		}
		if ref.FromTxNum <= toTx && fromTx <= ref.ToTxNum {
			out = append(out, ref)
		}
	}
	sortSegments(out)
	return out
}

func applyHistoryRoutingUpdate(next *Manifest, ref SegmentRef) error {
	if next == nil {
		return errors.New("snapshots: nil manifest for routing update")
	}
	if !isHistoryRoutingSegmentKind(ref.Kind) {
		return fmt.Errorf("snapshots: unexpected routing segment kind %q", ref.Kind)
	}
	if ref.FromTxNum < next.VisibleTxStart || ref.ToTxNum > next.VisibleTxEnd {
		return fmt.Errorf("snapshots: routing shard [%d,%d] outside visible range [%d,%d]",
			ref.FromTxNum, ref.ToTxNum, next.VisibleTxStart, next.VisibleTxEnd)
	}
	incoming := []SegmentRef{ref}
	kept := make([]SegmentRef, 0, len(next.Segments)+1)
	for _, existing := range next.Segments {
		if segmentOverlapsAnyFamily(existing, incoming) {
			next.Retired = append(next.Retired, existing)
			continue
		}
		kept = append(kept, existing)
	}
	next.Segments = append(kept, ref)
	next.Retired = dedupeSegmentRefsInPlace(next.Retired)
	return nil
}

func (w *ColdMaintenanceWorker) tryPruneRetired(ctx context.Context, manifest *Manifest, syncing bool) (deleted int, trimmed int, preempted bool, err error) {
	lease, granted := w.cfg.Scheduler.TryAcquire(maintenance.ResourceRequest{
		Lane:          maintenance.LaneMaintenanceAux,
		MemoryBytes:   w.cfg.RetiredPruneMemBytes,
		CPUWorkers:    w.cfg.RetiredPruneCPUWorker,
		MinCPUWorkers: 1,
	})
	if !granted {
		return 0, 0, false, nil
	}
	defer lease.Release()

	if lease.ShouldYield() {
		if yerr := lease.YieldIfNeeded(ctx); errors.Is(yerr, maintenance.ErrTier1Preempted) {
			w.recordPreemption()
			return 0, 0, true, nil
		} else if yerr != nil {
			return 0, 0, false, yerr
		}
	}

	workCtx, stopWatch, wasPreempted := w.withTier1PreemptionContext(ctx, lease, syncing)
	defer stopWatch()

	pruneRes, pruneErr := PruneRetiredSegmentFilesContextWithVerifier(workCtx, w.cfg.Dir, w.cfg.VerifyActive)
	stopWatch()
	if pruneErr != nil {
		if wasPreempted() {
			w.recordPreemption()
			return 0, 0, true, nil
		}
		return 0, 0, false, pruneErr
	}
	if pruneRes != nil && pruneRes.FilesDeleted > 0 {
		deleted = pruneRes.FilesDeleted
		w.mu.Lock()
		w.stats.RetiredFilesDeleted += uint64(pruneRes.FilesDeleted)
		w.stats.RetiredBytesDeleted += pruneRes.BytesDeleted
		w.mu.Unlock()
	}

	if err := ctx.Err(); err != nil {
		return deleted, 0, false, err
	}
	if w.cfg.DisableRetiredTrim || wasPreempted() {
		return deleted, 0, wasPreempted(), nil
	}

	// Trim confirmed-absent retired metadata entries from manifest.Retired via
	// ManifestPublisher so manifest.json stays compact over long rolling runs.
	w.mu.Lock()
	cursor := w.retiredCursor
	w.mu.Unlock()

	// Re-read the manifest after physical deletion before sweeping absent
	// retired entries, then strictly revalidate root, parent dirs, pending pins,
	// and ENOENT under manifestPublicationMu inside Publish.Apply.
	sweepManifest := manifest
	if deleted > 0 {
		if fresh, ferr := loadProductionManifestReadOnly(w.cfg.Dir); ferr == nil {
			sweepManifest = fresh
		}
	}
	sweep, sweepErr := prepareRetiredMetadataSweep(ctx, w.cfg.Dir, sweepManifest, cursor)
	if sweepErr != nil {
		return deleted, 0, false, sweepErr
	}
	if sweep.Removed == 0 || sweep.Manifest == nil {
		w.mu.Lock()
		w.retiredCursor = sweep.Next
		w.mu.Unlock()
		return deleted, 0, false, nil
	}

	priority := PublishImmediate
	if syncing {
		priority = PublishCoalesce
	}
	var (
		actualRemoved int
		allVerified   bool
	)
	_, pubErr := w.cfg.Publisher.Publish(ctx, ManifestMutation{
		Lane:            maintenance.LaneMaintenanceAux,
		Kind:            MutationTrimRetired,
		Priority:        priority,
		RequireExisting: true,
		Apply: func(next *Manifest) error {
			if next == nil {
				return errors.New("snapshots: nil manifest for retired metadata trim")
			}
			// Revalidate root and required parent directory identities strictly
			// under manifestPublicationMu (matching retired_metadata_gc.go).
			root, deferred := retiredMetadataRootGuard(w.cfg.Dir, retiredMetadataOS)
			if deferred != "" || sweep.root == nil || root == nil || !os.SameFile(sweep.root, root) {
				return errNoHistoryToExpire
			}
			canonRoot, rErr := resolveSnapshotRootStrict(w.cfg.Dir)
			if rErr != nil {
				return errNoHistoryToExpire
			}
			for parent, before := range sweep.requiredParents {
				after, lErr := retiredMetadataOS.lstat(parent)
				if lErr != nil || after == nil || !after.IsDir() || after.Mode()&os.ModeSymlink != 0 || !os.SameFile(before, after) {
					return errNoHistoryToExpire
				}
			}

			activePaths := make(map[string]struct{}, len(next.Segments))
			for _, seg := range next.Segments {
				if seg.Path != "" {
					activePaths[seg.Path] = struct{}{}
				}
			}

			pins, reason := publishedRetiredMetadataPins(w.cfg.Dir, retiredMetadataOS)
			if reason != "" {
				return errNoHistoryToExpire
			}
			verifiedRemoved := make(map[string]struct{}, len(sweep.removedPaths))
			allVerified = true
			for _, relPath := range sweep.removedPaths {
				if _, stillActive := activePaths[relPath]; stillActive || pins[relPath] {
					allVerified = false
					continue
				}
				if wantPhys := sweep.physPaths[relPath]; wantPhys != "" {
					if _, _, postPhys, pErr := resolveValidatedSnapshotPath(canonRoot, relPath); pErr != nil || postPhys != wantPhys {
						allVerified = false
						continue
					}
				}
				if hasCompetingPendingPin(canonRoot, relPath, nil, 0) {
					allVerified = false
					continue
				}
				abs := filepath.Join(w.cfg.Dir, filepath.FromSlash(relPath))
				if _, statErr := retiredMetadataOS.lstat(abs); !os.IsNotExist(statErr) {
					allVerified = false
					continue
				}
				verifiedRemoved[relPath] = struct{}{}
			}
			if len(verifiedRemoved) == 0 {
				return errNoHistoryToExpire
			}

			kept := make([]SegmentRef, 0, len(next.Retired))
			actualRemoved = 0
			for _, ref := range next.Retired {
				if _, ok := verifiedRemoved[ref.Path]; ok {
					actualRemoved++
					continue
				}
				kept = append(kept, ref)
			}
			if actualRemoved == 0 {
				return errNoHistoryToExpire
			}
			next.Retired = kept
			return nil
		},
	})
	if errors.Is(pubErr, errNoHistoryToExpire) {
		return deleted, 0, false, nil
	}
	if pubErr != nil {
		return deleted, 0, false, pubErr
	}

	w.mu.Lock()
	if allVerified {
		w.retiredCursor = sweep.Next
	}
	w.stats.RetiredMetadataTrimmed += uint64(actualRemoved)
	w.mu.Unlock()
	return deleted, actualRemoved, false, nil
}

// --- Cached Scoped Active-Manifest Verifier for Retired-File Pruning (P1-09) ---

type scopedVerifiedIdentity struct {
	size     uint64
	checksum string
	fp       verifiedSnapshotFileFingerprint
}

// NewScopedCachedActiveManifestVerifier constructs an ActiveManifestVerifier
// that scopes retired-file preflight strictly to the overlapping active
// replacements of present retired files and caches verified immutable segment
// identities by (path, size, checksum, lstat fingerprint). Any out-of-band file
// modification invalidates the cached fingerprint and triggers full re-verification.
func NewScopedCachedActiveManifestVerifier() ActiveManifestVerifier {
	var (
		mu            sync.Mutex
		verified      = make(map[string]scopedVerifiedIdentity)
		evCachesByDir = make(map[string]*ChainFreezerVerificationCache)
	)

	statIdentity := func(dir string, ref SegmentRef) (scopedVerifiedIdentity, error) {
		abs := filepath.Join(dir, filepath.FromSlash(ref.Path))
		st, err := os.Lstat(abs)
		if err != nil {
			return scopedVerifiedIdentity{}, err
		}
		if st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
			return scopedVerifiedIdentity{}, fmt.Errorf("snapshots: active segment %q is not a regular file", ref.Path)
		}
		if ref.Size > 0 && uint64(st.Size()) != ref.Size {
			return scopedVerifiedIdentity{}, fmt.Errorf("snapshots: active segment %q size %d != manifest %d", ref.Path, st.Size(), ref.Size)
		}
		return scopedVerifiedIdentity{
			size:     uint64(st.Size()),
			checksum: ref.Checksum,
			fp:       snapshotFileFingerprint(st),
		}, nil
	}

	cacheKey := func(dir, relPath string) string {
		return dir + "\x00" + relPath
	}

	isCached := func(dir string, ref SegmentRef) (scopedVerifiedIdentity, bool, error) {
		id, err := statIdentity(dir, ref)
		if err != nil {
			return scopedVerifiedIdentity{}, false, err
		}
		mu.Lock()
		prev, ok := verified[cacheKey(dir, ref.Path)]
		mu.Unlock()
		return id, ok && prev.size == id.size && prev.checksum == id.checksum && prev.fp.hasChangeTime && id.fp.hasChangeTime && prev.fp.same(id.fp), nil
	}

	recordCached := func(dir string, ref SegmentRef, id scopedVerifiedIdentity) {
		mu.Lock()
		verified[cacheKey(dir, ref.Path)] = id
		mu.Unlock()
	}

	getEventLogCache := func(dir string) *ChainFreezerVerificationCache {
		mu.Lock()
		defer mu.Unlock()
		c := evCachesByDir[dir]
		if c == nil && dir != "" {
			c = NewChainFreezerVerificationCache(dir)
			evCachesByDir[dir] = c
		}
		return c
	}

	pruneStaleCache := func(dir string, manifest *Manifest) {
		mu.Lock()
		defer mu.Unlock()
		if len(verified) <= len(manifest.Segments)+128 {
			return
		}
		prefix := dir + "\x00"
		active := make(map[string]struct{}, len(manifest.Segments))
		for _, ref := range manifest.Segments {
			active[prefix+ref.Path] = struct{}{}
		}
		for k := range verified {
			if len(k) > len(prefix) && k[:len(prefix)] == prefix {
				if _, ok := active[k]; !ok {
					delete(verified, k)
				}
			}
		}
	}

	return func(ctx context.Context, dir string, manifest *Manifest) error {
		if ctx == nil {
			ctx = context.Background()
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if manifest == nil {
			return errors.New("snapshots: nil manifest for scoped active verifier")
		}
		if err := manifest.Validate(); err != nil {
			return err
		}
		if err := manifest.ValidateProduction(); err != nil {
			return err
		}

		candidates := presentRetiredSegmentRefsForDir(dir, manifest)
		if len(candidates) == 0 {
			return nil
		}

		var (
			retiredStateHistory []SegmentRef
			retiredEventLogs    []SegmentRef
			retiredRouting      []SegmentRef
			retiredCallTraces   []SegmentRef
			hasOther            bool
		)
		for _, ref := range candidates {
			switch ref.normalizedDataset() {
			case SegmentDatasetStateDomainChange:
				switch ref.Kind {
				case SegmentHistory, SegmentAccessor, SegmentInverted:
					retiredStateHistory = append(retiredStateHistory, ref)
				case SegmentSmallSystemHistoryRouting, SegmentSystemHistoryRouting,
					SegmentAccountHistoryRouting, SegmentStorageHistoryRouting,
					SegmentAuxiliaryKVHistoryRouting, SegmentMetadataHistoryRouting:
					retiredRouting = append(retiredRouting, ref)
				default:
					hasOther = true
				}
			case SegmentDatasetEventLog:
				switch ref.Kind {
				case SegmentEventLog, SegmentEventLogIndex:
					retiredEventLogs = append(retiredEventLogs, ref)
				default:
					hasOther = true
				}
			case SegmentDatasetCallTraces:
				switch ref.Kind {
				case SegmentCallTraceIndex, SegmentCallTraceRouting:
					retiredCallTraces = append(retiredCallTraces, ref)
				default:
					hasOther = true
				}
			default:
				hasOther = true
			}
		}

		if hasOther {
			_, err := VerifyLoadedManifestFiles(dir, manifest, VerifyManifestOptions{Context: ctx})
			return err
		}

		// 1. Scoped cached StateHistory V7+V13 verification.
		if len(retiredStateHistory) > 0 {
			histCfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
			if !ok {
				return errors.New("snapshots: missing state-domain-change domain config")
			}
			activeHistories := make([]SegmentRef, 0, len(manifest.Segments)/2)
			for _, ref := range manifest.Segments {
				if ref.normalizedDataset() == SegmentDatasetStateDomainChange && ref.Kind == SegmentHistory {
					activeHistories = append(activeHistories, ref)
				}
			}
			sortSegments(activeHistories)

			var replaced []SegmentRef
			expired := false
			for _, ref := range retiredStateHistory {
				if ref.ToTxNum < manifest.VisibleTxStart {
					expired = true
					continue
				}
				if ref.FromTxNum > manifest.VisibleTxEnd || manifest.VisibleTxEnd == 0 {
					continue
				}
				ref.FromTxNum = max(ref.FromTxNum, manifest.VisibleTxStart)
				ref.ToTxNum = min(ref.ToTxNum, manifest.VisibleTxEnd)
				replaced = append(replaced, ref)
			}
			if !TxRangesCoverAll(replaced, activeHistories) {
				return errors.New("snapshots: uncovered retired state-history range")
			}
			targets := FilterOverlappingRefs(activeHistories, replaced)
			if expired && len(activeHistories) > 0 && !slices.Contains(targets, activeHistories[0]) {
				targets = append(targets, activeHistories[0])
			}
			for _, href := range targets {
				if err := ctx.Err(); err != nil {
					return err
				}
				accRef, hasAcc := histCfg.HistoryAccessorRef(manifest, href)
				if !hasAcc {
					return fmt.Errorf("snapshots: active state history %q missing required accessor", href.Path)
				}
				idxRef, hasIdx := histCfg.HistoryIndexRef(manifest, href)
				if !hasIdx && !accRef.SelfIndexed {
					return fmt.Errorf("snapshots: active state history %q missing required index", href.Path)
				}
				hID, hCached, err := isCached(dir, href)
				if err != nil {
					return err
				}
				aID, aCached, err := isCached(dir, accRef)
				if err != nil {
					return err
				}
				var iID scopedVerifiedIdentity
				iCached := true
				if hasIdx {
					iID, iCached, err = isCached(dir, idxRef)
					if err != nil {
						return err
					}
				}
				if hCached && aCached && iCached {
					continue
				}
				if err := verifyStateDomainChangeBinaryCompanionsAgainstSegmentContext(ctx, dir, href, idxRef, accRef); err != nil {
					return err
				}
				recordCached(dir, href, hID)
				recordCached(dir, accRef, aID)
				if hasIdx {
					recordCached(dir, idxRef, iID)
				}
			}
		}

		// 2. Scoped cached CallTraces (.cti / .ctr) verification.
		if len(retiredCallTraces) > 0 {
			var retiredCTI, retiredCTR []SegmentRef
			for _, ref := range retiredCallTraces {
				if ref.Kind == SegmentCallTraceIndex {
					retiredCTI = append(retiredCTI, ref)
				} else if ref.Kind == SegmentCallTraceRouting {
					retiredCTR = append(retiredCTR, ref)
				}
			}
			if len(retiredCTI) > 0 {
				activeCTI := manifest.CallTraceIndexSegments()
				targets, err := retiredCallTraceTargets(retiredCTI, activeCTI)
				if err != nil {
					return err
				}
				for _, ref := range targets {
					if err := ctx.Err(); err != nil {
						return err
					}
					id, cached, err := isCached(dir, ref)
					if err != nil {
						return err
					}
					if cached {
						continue
					}
					if err := CheckCallTraceSegment(dir, ref); err != nil {
						return err
					}
					recordCached(dir, ref, id)
				}
			}
			if len(retiredCTR) > 0 {
				activeCTR := manifest.CallTraceRoutingSegments()
				targets := FilterOverlappingRefs(activeCTR, retiredCTR)
				for _, ref := range targets {
					if err := ctx.Err(); err != nil {
						return err
					}
					id, cached, err := isCached(dir, ref)
					if err != nil {
						return err
					}
					if cached {
						continue
					}
					if err := CheckCallTraceRouting(dir, ref); err != nil {
						return err
					}
					recordCached(dir, ref, id)
				}
			}
		}

		// 3. Scoped History Routing verification.
		if len(retiredRouting) > 0 {
			var uncachedRetiredRouting []SegmentRef
			activeByKind := make(map[SegmentKind][]SegmentRef)
			for _, ref := range manifest.Segments {
				if isHistoryRoutingSegmentKind(ref.Kind) && ref.normalizedDataset() == SegmentDatasetStateDomainChange {
					activeByKind[ref.Kind] = append(activeByKind[ref.Kind], ref)
				}
			}
			for _, rref := range retiredRouting {
				overlaps := FilterOverlappingRefs(activeByKind[rref.Kind], []SegmentRef{rref})
				allCached := len(overlaps) > 0
				for _, aref := range overlaps {
					_, cached, err := isCached(dir, aref)
					if err != nil {
						return err
					}
					if !cached {
						allCached = false
						break
					}
				}
				if !allCached {
					uncachedRetiredRouting = append(uncachedRetiredRouting, rref)
				}
			}
			if len(uncachedRetiredRouting) > 0 {
				if err := VerifyActiveHistoryRoutingForRetiredContext(ctx, dir, manifest, uncachedRetiredRouting); err != nil {
					return err
				}
				for _, rref := range uncachedRetiredRouting {
					for _, aref := range FilterOverlappingRefs(activeByKind[rref.Kind], []SegmentRef{rref}) {
						if id, err := statIdentity(dir, aref); err == nil {
							recordCached(dir, aref, id)
						}
					}
				}
			}
		}

		// 4. Scoped cached EventLog verification.
		if len(retiredEventLogs) > 0 {
			if err := VerifyActiveEventLogsForRetiredContext(ctx, dir, manifest, retiredEventLogs, getEventLogCache(dir)); err != nil {
				return err
			}
		}

		pruneStaleCache(dir, manifest)
		return nil
	}
}

func presentRetiredSegmentRefsForDir(dir string, manifest *Manifest) []SegmentRef {
	if manifest == nil || len(manifest.Retired) == 0 {
		return nil
	}
	activePaths := make(map[string]struct{}, len(manifest.Segments))
	for _, ref := range manifest.Segments {
		activePaths[ref.Path] = struct{}{}
	}
	seen := make(map[string]struct{}, len(manifest.Retired))
	var (
		present   []SegmentRef
		nonActive []SegmentRef
	)
	for _, ref := range manifest.Retired {
		if _, ok := activePaths[ref.Path]; ok {
			continue
		}
		if _, ok := seen[ref.Path]; ok {
			continue
		}
		seen[ref.Path] = struct{}{}
		nonActive = append(nonActive, ref)
		if dir != "" {
			if st, err := os.Lstat(filepath.Join(dir, filepath.FromSlash(ref.Path))); err == nil && !st.IsDir() {
				present = append(present, ref)
			}
		}
	}
	if len(present) > 0 {
		return present
	}
	return nonActive
}
