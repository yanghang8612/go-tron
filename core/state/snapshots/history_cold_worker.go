package snapshots

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
)

const (
	// Production Tier-0 LaneStateHistory resource defaults per #9.
	DefaultHistoryColdMemoryBytes   uint64 = 1536 << 20
	DefaultHistoryColdCPUWorkers           = 4
	DefaultHistoryColdMinCPUWorkers        = 1

	// Production Tier-0 LaneCallTraces resource defaults per #9.
	DefaultCallTraceColdMemoryBytes   uint64 = 512 << 20
	DefaultCallTraceColdCPUWorkers           = 2
	DefaultCallTraceColdMinCPUWorkers        = 1

	// Live-tip micro-seal thresholds when SyncActive == false.
	DefaultLiveTipMicroSealBlocks uint64 = 256
	DefaultLiveTipMicroSealAge           = 60 * time.Second

	DefaultColdWorkerPollInterval   = 250 * time.Millisecond
	DefaultColdWorkerExpiryInterval = 30 * time.Second
)

// HistoryColdWorkerConfig configures HistoryColdWorker (Tier-0 LaneStateHistory).
type HistoryColdWorkerConfig struct {
	Dir          string
	Journal      *archivejournal.Journal
	Scheduler    *maintenance.ResourceScheduler
	Publisher    *ManifestPublisher
	Backpressure *maintenance.BackpressureController
	SyncActive   func() bool

	// Non-archive rolling history retention window in blocks (0 = archive mode).
	// When > 0, sealed extents strictly older than CurrentSolidifiedBlock() - HistoryWindowBlocks
	// are fast-dropped in O(1) without V7+V13 construction, and published V7+V13
	// segments older than the window are expired via ExpireHistoryBeforeBlock.
	HistoryWindowBlocks    uint64
	CurrentSolidifiedBlock func() uint64

	// SyncChainData optionally flushes/fsyncs chaindata/ Pebble WAL strictly
	// BEFORE publishing a sealed extent to ManifestPublisher (or reclaiming on
	// fast-drop / crash-resume), guaranteeing DurableChaindataHEAD >=
	// DurableColdCoverage under power loss even when chaindata uses pebble.NoSync.
	SyncChainData func() error

	// OnStageSnapshotBuild optionally persists monotonic StageSnapshotBuild
	// progress strictly AFTER ManifestPublisher.Publish succeeds and BEFORE
	// Journal.ReclaimStateUpTo unlinks the extent.
	OnStageSnapshotBuild func(toBlock uint64, toBlockHash common.Hash, toTxNum uint64) error

	// OnExtentProcessed is an optional diagnostic/test callback invoked after
	// each extent is durably published (or fast-dropped) and reclaimed.
	OnExtentProcessed func(meta archivejournal.ExtentMeta, fastDropped bool, refs []SegmentRef)

	// Live-tip micro-sealing when !SyncActive.
	LiveTipMicroSealBlocks uint64        // 0 -> DefaultLiveTipMicroSealBlocks (256)
	LiveTipMicroSealAge    time.Duration // 0 -> DefaultLiveTipMicroSealAge (60s)
	DisableLiveTipSeals    bool

	PollInterval   time.Duration // 0 -> DefaultColdWorkerPollInterval
	ExpiryInterval time.Duration // 0 -> DefaultColdWorkerExpiryInterval

	// ResourceScheduler reservation overrides (0 -> production defaults per #9).
	MemoryBytes   uint64
	CPUWorkers    int
	MinCPUWorkers int

	BuildOptions []V7JournalBuildOption
	Now          func() time.Time
}

func (c HistoryColdWorkerConfig) withDefaults() HistoryColdWorkerConfig {
	if c.MemoryBytes == 0 {
		c.MemoryBytes = DefaultHistoryColdMemoryBytes
	}
	if c.CPUWorkers <= 0 {
		c.CPUWorkers = DefaultHistoryColdCPUWorkers
	}
	if c.MinCPUWorkers <= 0 {
		c.MinCPUWorkers = min(DefaultHistoryColdMinCPUWorkers, c.CPUWorkers)
	}
	if c.LiveTipMicroSealBlocks == 0 {
		c.LiveTipMicroSealBlocks = DefaultLiveTipMicroSealBlocks
	}
	if c.LiveTipMicroSealAge == 0 {
		c.LiveTipMicroSealAge = DefaultLiveTipMicroSealAge
	}
	if c.PollInterval <= 0 {
		c.PollInterval = DefaultColdWorkerPollInterval
	}
	if c.ExpiryInterval <= 0 {
		c.ExpiryInterval = DefaultColdWorkerExpiryInterval
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	return c
}

// HistoryColdWorkerStats snapshots cumulative Tier-0 state-history coldification activity.
type HistoryColdWorkerStats struct {
	ExtentsBuilt       uint64
	ExtentsFastDropped uint64
	ExtentsResumed     uint64
	MicroSeals         uint64
	ExpiredSegments    uint64
	ReclaimedExtents   uint64
	ReclaimedBytes     uint64
	LastPublishedBlock uint64
	LastPublishedTxNum uint64
	LastError          string
}

// coldStepGate serializes passes. Admission and cancellation registration
// are atomic with respect to pause. A paused worker can still observe Stop.
type coldStepGate struct {
	mu            sync.Mutex
	done, resumed chan struct{}
	cancel        context.CancelFunc
	pauses        int
}

func (g *coldStepGate) begin(ctx context.Context) (context.Context, func(), error) {
	for {
		g.mu.Lock()
		if err := ctx.Err(); err != nil {
			g.mu.Unlock()
			return nil, nil, err
		}
		wait := g.resumed
		if wait == nil {
			wait = g.done
		}
		if wait == nil {
			step, cancel := context.WithCancel(ctx)
			g.cancel = cancel
			g.done = make(chan struct{})
			g.mu.Unlock()
			return step, func() {
				cancel()
				g.mu.Lock()
				close(g.done)
				g.done, g.cancel = nil, nil
				g.mu.Unlock()
			}, nil
		}
		g.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-wait:
		}
	}
}

func (g *coldStepGate) pause() func() {
	g.mu.Lock()
	if g.pauses == 0 {
		g.resumed = make(chan struct{})
	}
	g.pauses++
	done, cancel := g.done, g.cancel
	g.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
	return sync.OnceFunc(func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.pauses--
		if g.pauses == 0 {
			close(g.resumed)
			g.resumed = nil
		}
	})
}

// HistoryColdWorker is an independent Tier-0 node.Lifecycle worker on
// maintenance.LaneStateHistory running at 100% duty with zero cooldowns.
type HistoryColdWorker struct {
	cfg HistoryColdWorkerConfig

	mu              sync.Mutex
	steps           coldStepGate
	started         bool
	cancel          context.CancelFunc
	doneCh          chan struct{}
	wakeCh          chan struct{}
	activeFirstSeen time.Time
	lastExpiryAt    time.Time
	stats           HistoryColdWorkerStats
}

// NewHistoryColdWorker validates cfg and returns an unstarted HistoryColdWorker.
func NewHistoryColdWorker(cfg HistoryColdWorkerConfig) (*HistoryColdWorker, error) {
	if cfg.Dir == "" {
		return nil, errors.New("snapshots: HistoryColdWorker requires non-empty Dir")
	}
	if cfg.Journal == nil {
		return nil, errors.New("snapshots: HistoryColdWorker requires non-nil Journal")
	}
	if cfg.Publisher == nil {
		return nil, errors.New("snapshots: HistoryColdWorker requires non-nil ManifestPublisher")
	}
	cfg = cfg.withDefaults()
	return &HistoryColdWorker{
		cfg:    cfg,
		wakeCh: make(chan struct{}, 1),
	}, nil
}

// Start launches the background Tier-0 state-history drain loop (node.Lifecycle).
func (w *HistoryColdWorker) Start() error {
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

// Stop halts the background loop and waits for any in-flight step to unwind (node.Lifecycle).
func (w *HistoryColdWorker) Stop() error {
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

// NotifyWork wakes the worker immediately when new sealed state extents arrive.
func (w *HistoryColdWorker) NotifyWork() {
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
func (w *HistoryColdWorker) Pause() func() {
	if w == nil {
		return func() {}
	}
	return w.steps.pause()
}

// Stats returns a point-in-time copy of worker statistics.
func (w *HistoryColdWorker) Stats() HistoryColdWorkerStats {
	if w == nil {
		return HistoryColdWorkerStats{}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stats
}

func (w *HistoryColdWorker) isSyncActive() bool {
	return w.cfg.SyncActive != nil && w.cfg.SyncActive()
}

func hasCompetingSchedulerLane(sched *maintenance.ResourceScheduler, self maintenance.LaneID) bool {
	if sched == nil {
		return true
	}
	st := sched.Stats()
	if st.Tier0Waiters > 0 {
		return true
	}
	for id, lane := range st.Lanes {
		if maintenance.LaneID(id) != self && lane.Active {
			return true
		}
	}
	return false
}

func (w *HistoryColdWorker) publishPriority() PublishPriority {
	if !w.isSyncActive() {
		return PublishImmediate
	}
	if w.cfg.Backpressure != nil && w.cfg.Backpressure.HoldingFast() {
		return PublishImmediate
	}
	if !hasCompetingSchedulerLane(w.cfg.Scheduler, maintenance.LaneStateHistory) {
		return PublishImmediate
	}
	return PublishCoalesce
}

func (w *HistoryColdWorker) ensureManifestDirSynced(ctx context.Context, force bool) (bool, error) {
	if w.cfg.Publisher != nil {
		return w.cfg.Publisher.ensureDirSyncedWithForce(ctx, force)
	}
	if err := EnsureManifestDirSynced(w.cfg.Dir); err != nil {
		return false, err
	}
	return false, nil
}

func (w *HistoryColdWorker) syncChainData() error {
	if w.cfg.SyncChainData == nil {
		return nil
	}
	return w.cfg.SyncChainData()
}

func (w *HistoryColdWorker) recordError(err error) {
	w.mu.Lock()
	if err == nil {
		w.stats.LastError = ""
	} else {
		w.stats.LastError = err.Error()
	}
	w.mu.Unlock()
}

func (w *HistoryColdWorker) loop(ctx context.Context, done chan struct{}) {
	defer close(done)
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()

	for {
		progressed, err := w.StepOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if !errors.Is(err, context.Canceled) {
				w.recordError(err)
				coldSnapshotLog.Warn("HistoryColdWorker step failed; will retry", "err", err)
			}
		} else {
			w.recordError(nil)
			if progressed {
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

// StepOnce performs one bounded unit of work:
//  1. If a sealed state extent is queued, processes it (fast-drop, crash-resume,
//     or full V7+V13 build -> ManifestPublisher -> StageSnapshotBuild ->
//     Journal.ReclaimStateUpTo -> Backpressure.NotifyProgress).
//  2. Otherwise, if !SyncActive, evaluates live-tip micro-sealing (>= 256 blocks
//     or >= 60s age) via Journal.SealActiveStateIfNonEmpty.
//  3. In non-archive modes (HistoryWindowBlocks > 0), runs rolling V7+V13 expiry
//     when due.
//
// Returns progressed=true if work occurred and the caller should immediately
// re-poll without sleeping.
func (w *HistoryColdWorker) StepOnce(ctx context.Context) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	ctx, finish, err := w.steps.begin(ctx)
	if err != nil {
		return false, err
	}
	defer finish()

	if handle, ok := w.cfg.Journal.NextSealedStateExtent(); ok {
		if err := w.processSealedStateExtent(ctx, handle); err != nil {
			return false, err
		}
		if w.cfg.HistoryWindowBlocks > 0 {
			if err := w.maybeRunRollingExpiry(ctx, true); err != nil {
				return true, err
			}
		}
		return true, nil
	}

	if !w.isSyncActive() && !w.cfg.DisableLiveTipSeals {
		sealed, err := w.maybeMicroSealLiveTip()
		if err != nil {
			return false, err
		}
		if sealed {
			return true, nil
		}
	}

	if w.cfg.HistoryWindowBlocks > 0 {
		if err := w.maybeRunRollingExpiry(ctx, false); err != nil {
			return false, err
		}
	}
	return false, nil
}

func (w *HistoryColdWorker) processSealedStateExtent(ctx context.Context, handle *archivejournal.ExtentHandle) error {
	released := false
	releaseHandle := func() {
		if !released {
			released = true
			handle.Release()
		}
	}
	defer releaseHandle()

	meta := handle.Meta()
	var lastBlockHash common.Hash
	if dir := handle.BlockDir(); len(dir) > 0 {
		lastBlockHash = dir[len(dir)-1].BlockHash
	}

	// Non-archive fast-drop: if the entire sealed extent already fell behind the
	// retention window during bulk sync, drop it in O(1) with zero V7 build CPU.
	// If a manifest already exists on disk with VisibleTxStart <= meta.ToTxNum
	// (or active history segments <= meta.ToTxNum), atomically advance
	// VisibleTxStart past meta.ToTxNum and retire those obsolete segments via
	// ManifestPublisher BEFORE reclaiming the journal extent so no coverage hole
	// can ever appear between earlier and later active segments.
	if w.cfg.HistoryWindowBlocks > 0 && w.cfg.CurrentSolidifiedBlock != nil {
		solid := w.cfg.CurrentSolidifiedBlock()
		if solid > w.cfg.HistoryWindowBlocks && meta.ToBlock < solid-w.cfg.HistoryWindowBlocks {
			if err := w.syncChainData(); err != nil {
				return fmt.Errorf("snapshots: fast-drop sync chaindata block %d: %w", meta.ToBlock, err)
			}
			if err := w.advanceManifestForFastDrop(ctx, meta.ToTxNum); err != nil {
				return fmt.Errorf("snapshots: fast-drop manifest advance through tx %d: %w", meta.ToTxNum, err)
			}
			releaseHandle()
			if w.cfg.OnStageSnapshotBuild != nil {
				if err := w.cfg.OnStageSnapshotBuild(meta.ToBlock, lastBlockHash, meta.ToTxNum); err != nil {
					return fmt.Errorf("snapshots: fast-drop stage update block %d: %w", meta.ToBlock, err)
				}
			}
			removed, freed, err := w.cfg.Journal.ReclaimStateUpTo(meta.ToBlock)
			if err != nil {
				return fmt.Errorf("snapshots: fast-drop reclaim state extent up to block %d: %w", meta.ToBlock, err)
			}
			w.cfg.Backpressure.NotifyProgress()
			w.cfg.Scheduler.NotifyBudgetChanged()

			w.mu.Lock()
			w.stats.ExtentsFastDropped++
			w.stats.ReclaimedExtents += uint64(removed)
			w.stats.ReclaimedBytes += freed
			w.stats.LastPublishedBlock = max(w.stats.LastPublishedBlock, meta.ToBlock)
			w.stats.LastPublishedTxNum = max(w.stats.LastPublishedTxNum, meta.ToTxNum)
			w.mu.Unlock()
			if w.cfg.OnExtentProcessed != nil {
				w.cfg.OnExtentProcessed(meta, true, nil)
			}
			return nil
		}
	}

	// Ensure any prior post-rename manifest.json dirsync has succeeded durably
	// BEFORE trusting on-disk manifest coverage to skip publish, advance stage,
	// or reclaim journal extents (P0-03).
	didDirSync, err := w.ensureManifestDirSynced(ctx, false)
	if err != nil {
		return fmt.Errorf("snapshots: ensure manifest dir synced before state history check blk %d..%d: %w",
			meta.FromBlock, meta.ToBlock, err)
	}

	// Crash-idempotent check: if manifest.json already durably covers this extent
	// (e.g., crashed after ManifestPublisher.Publish returned and before
	// ReclaimStateUpTo ran), skip rebuilding and finish stage + reclaim cleanly.
	if covered, err := manifestCoversStateHistoryRange(w.cfg.Dir, meta.FromTxNum, meta.ToTxNum); err != nil {
		return err
	} else if covered {
		if !didDirSync {
			if _, err := w.ensureManifestDirSynced(ctx, true); err != nil {
				return fmt.Errorf("snapshots: sync manifest dir before crash-resume reclaim blk %d..%d: %w",
					meta.FromBlock, meta.ToBlock, err)
			}
		}
		if err := w.syncChainData(); err != nil {
			return fmt.Errorf("snapshots: crash-resume sync chaindata block %d: %w", meta.ToBlock, err)
		}
		releaseHandle()
		if w.cfg.OnStageSnapshotBuild != nil {
			if err := w.cfg.OnStageSnapshotBuild(meta.ToBlock, lastBlockHash, meta.ToTxNum); err != nil {
				return fmt.Errorf("snapshots: crash-resume stage update block %d: %w", meta.ToBlock, err)
			}
		}
		removed, freed, err := w.cfg.Journal.ReclaimStateUpTo(meta.ToBlock)
		if err != nil {
			return fmt.Errorf("snapshots: crash-resume reclaim state extent up to block %d: %w", meta.ToBlock, err)
		}
		w.cfg.Backpressure.NotifyProgress()
		w.cfg.Scheduler.NotifyBudgetChanged()

		w.mu.Lock()
		w.stats.ExtentsResumed++
		w.stats.ReclaimedExtents += uint64(removed)
		w.stats.ReclaimedBytes += freed
		w.stats.LastPublishedBlock = max(w.stats.LastPublishedBlock, meta.ToBlock)
		w.stats.LastPublishedTxNum = max(w.stats.LastPublishedTxNum, meta.ToTxNum)
		w.mu.Unlock()
		if w.cfg.OnExtentProcessed != nil {
			w.cfg.OnExtentProcessed(meta, false, nil)
		}
		return nil
	}

	// Acquire Tier-0 LaneStateHistory lease (100% duty, 0 cooldown).
	lease, err := w.cfg.Scheduler.Acquire(ctx, maintenance.ResourceRequest{
		Lane:          maintenance.LaneStateHistory,
		MemoryBytes:   w.cfg.MemoryBytes,
		CPUWorkers:    w.cfg.CPUWorkers,
		MinCPUWorkers: w.cfg.MinCPUWorkers,
	})
	if err != nil {
		return err
	}
	defer lease.Release()

	buildCtx, releasePending := withPendingOutputScope(ctx, w.cfg.Dir)
	defer releasePending()

	refs, err := BuildV7HistoryFromJournalExtent(buildCtx, handle, w.cfg.Dir, lease.CPUWorkers(), w.cfg.BuildOptions...)
	if err != nil {
		return err
	}

	// Release extent handle AND scheduler CPU/RAM lease BEFORE SyncChainData and
	// ManifestPublisher.Publish so sibling lanes never block while we fsync/publish.
	releaseHandle()
	lease.Release()

	// Guarantee DurableChaindataHEAD >= DurableColdCoverage before publishing
	// cold coverage to manifest.json (P1-03).
	if err := w.syncChainData(); err != nil {
		created := pendingOutputScopeFromContext(buildCtx).ReleaseForCleanup()
		queueOrReclaimUnreferencedBuiltOutputs(ctx, w.cfg.Dir, nil, created...)
		return fmt.Errorf("snapshots: sync chaindata before publish V7 state history [%d,%d] (blk %d..%d): %w",
			meta.FromTxNum, meta.ToTxNum, meta.FromBlock, meta.ToBlock, err)
	}

	priority := w.publishPriority()

	published, pubErr := w.cfg.Publisher.Publish(ctx, ManifestMutation{
		Lane:         maintenance.LaneStateHistory,
		Kind:         MutationAddHistory,
		Priority:     priority,
		NewSegments:  refs,
		VisibleTxEnd: meta.ToTxNum,
		Apply: func(next *Manifest) error {
			return applyAddStateHistoryRefs(next, refs, meta.FromTxNum, meta.ToTxNum, w.cfg.HistoryWindowBlocks > 0)
		},
	})
	if pubErr != nil {
		if !isManifestPostRenameSyncError(pubErr) {
			created := pendingOutputScopeFromContext(buildCtx).ReleaseForCleanup()
			queueOrReclaimUnreferencedBuiltOutputs(ctx, w.cfg.Dir, nil, created...)
		}
		return fmt.Errorf("snapshots: publish V7 state history [%d,%d] (blk %d..%d): %w",
			meta.FromTxNum, meta.ToTxNum, meta.FromBlock, meta.ToBlock, pubErr)
	}
	finishHistoryPublication(ctx, w.cfg.Dir, pendingOutputScopeFromContext(buildCtx), published, refs)

	// Strictly AFTER durable manifest publication: update stage progress,
	// reclaim journal extent in O(1), and notify backpressure & scheduler.
	if w.cfg.OnStageSnapshotBuild != nil {
		if err := w.cfg.OnStageSnapshotBuild(meta.ToBlock, lastBlockHash, meta.ToTxNum); err != nil {
			return fmt.Errorf("snapshots: post-publish stage snapshot build block %d: %w", meta.ToBlock, err)
		}
	}
	removed, freed, err := w.cfg.Journal.ReclaimStateUpTo(meta.ToBlock)
	if err != nil {
		return fmt.Errorf("snapshots: reclaim state extent up to block %d: %w", meta.ToBlock, err)
	}
	w.cfg.Backpressure.NotifyProgress()
	w.cfg.Scheduler.NotifyBudgetChanged()

	w.mu.Lock()
	w.stats.ExtentsBuilt++
	w.stats.ReclaimedExtents += uint64(removed)
	w.stats.ReclaimedBytes += freed
	w.stats.LastPublishedBlock = max(w.stats.LastPublishedBlock, meta.ToBlock)
	w.stats.LastPublishedTxNum = max(w.stats.LastPublishedTxNum, meta.ToTxNum)
	w.mu.Unlock()

	if w.cfg.OnExtentProcessed != nil {
		w.cfg.OnExtentProcessed(meta, false, refs)
	}
	return nil
}

func (w *HistoryColdWorker) advanceManifestForFastDrop(ctx context.Context, throughTxNum uint64) error {
	didDirSync, err := w.ensureManifestDirSynced(ctx, false)
	if err != nil {
		return err
	}
	current, err := loadProductionManifestReadOnly(w.cfg.Dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	needsUpdate := current.VisibleTxStart <= throughTxNum
	if !needsUpdate {
		for _, ref := range current.Segments {
			if ref.normalizedDataset() == SegmentDatasetStateDomainChange && ref.Kind == SegmentHistory && ref.ToTxNum <= throughTxNum {
				needsUpdate = true
				break
			}
		}
	}
	if !needsUpdate {
		if !didDirSync {
			if _, err := w.ensureManifestDirSynced(ctx, true); err != nil {
				return err
			}
		}
		return nil
	}

	priority := w.publishPriority()
	var applied *HistoryExpiryResult
	_, pubErr := w.cfg.Publisher.Publish(ctx, ManifestMutation{
		Lane:            maintenance.LaneStateHistory,
		Kind:            MutationExpireHistory,
		Priority:        priority,
		RequireExisting: true,
		Apply: func(next *Manifest) error {
			prevEnd := next.VisibleTxEnd
			res, applyErr := ApplyFastDropHistoryThroughTx(next, throughTxNum)
			if applyErr != nil {
				return applyErr
			}
			if res.RetiredSegments == 0 && res.NewVisibleTxStart == res.PreviousVisibleTxStart && res.NewVisibleTxEnd == prevEnd {
				return errNoHistoryToExpire
			}
			applied = res
			return nil
		},
	})
	if errors.Is(pubErr, errNoHistoryToExpire) || os.IsNotExist(pubErr) {
		return nil
	}
	if pubErr != nil {
		return pubErr
	}
	if applied != nil && applied.ExpiredHistorySegments > 0 {
		w.mu.Lock()
		w.stats.ExpiredSegments += uint64(applied.ExpiredHistorySegments)
		w.mu.Unlock()
	}
	return nil
}

func (w *HistoryColdWorker) maybeMicroSealLiveTip() (bool, error) {
	if _, steps := w.cfg.Journal.StateJournalBacklog(); steps > 0 {
		return false, nil
	}

	view, release := w.cfg.Journal.PinStateView(math.MaxUint64)
	fromBlk, toBlk, ok := view.Bounds()
	release()

	if !ok || toBlk < fromBlk {
		w.mu.Lock()
		w.activeFirstSeen = time.Time{}
		w.mu.Unlock()
		return false, nil
	}

	now := w.cfg.Now()
	w.mu.Lock()
	if w.activeFirstSeen.IsZero() {
		w.activeFirstSeen = now
	}
	firstSeen := w.activeFirstSeen
	w.mu.Unlock()

	activeBlocks := toBlk - fromBlk + 1
	shouldSeal := (w.cfg.LiveTipMicroSealBlocks > 0 && activeBlocks >= w.cfg.LiveTipMicroSealBlocks) ||
		(w.cfg.LiveTipMicroSealAge > 0 && !now.Before(firstSeen) && now.Sub(firstSeen) >= w.cfg.LiveTipMicroSealAge)
	if !shouldSeal {
		return false, nil
	}
	if _, steps := w.cfg.Journal.StateJournalBacklog(); steps > 0 {
		return false, nil
	}

	h, sealed, err := w.cfg.Journal.SealActiveStateIfNonEmpty()
	if errors.Is(err, archivejournal.ErrUnpublishedPending) {
		// FlushUpTo is mid-commit between AppendBlockFrames and PublishAppended;
		// retry cleanly on the next tick.
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !sealed {
		return false, nil
	}
	// Release immediately and let NextSealedStateExtent pick up the strictly
	// oldest sealed extent in chronological order.
	h.Release()

	w.mu.Lock()
	w.activeFirstSeen = time.Time{}
	w.stats.MicroSeals++
	w.mu.Unlock()
	return true, nil
}

func (w *HistoryColdWorker) maybeRunRollingExpiry(ctx context.Context, force bool) error {
	if w.cfg.HistoryWindowBlocks == 0 || w.cfg.CurrentSolidifiedBlock == nil {
		return nil
	}
	solid := w.cfg.CurrentSolidifiedBlock()
	if solid <= w.cfg.HistoryWindowBlocks {
		return nil
	}
	now := w.cfg.Now()
	w.mu.Lock()
	due := force || w.lastExpiryAt.IsZero() || now.Sub(w.lastExpiryAt) >= w.cfg.ExpiryInterval
	w.mu.Unlock()
	if !due {
		return nil
	}

	if w.cfg.SyncChainData != nil {
		if err := w.cfg.SyncChainData(); err != nil {
			return fmt.Errorf("snapshots: sync chaindata before rolling history expiry: %w", err)
		}
	}
	priority := w.publishPriority()
	res, err := ExpireHistoryBeforeBlock(ctx, w.cfg.Dir, w.cfg.Publisher, solid-w.cfg.HistoryWindowBlocks, priority)
	if err != nil {
		return err
	}
	w.mu.Lock()
	if res == nil || !res.SkippedStale {
		w.lastExpiryAt = now
	}
	if res != nil && res.ExpiredHistorySegments > 0 {
		w.stats.ExpiredSegments += uint64(res.ExpiredHistorySegments)
	}
	w.mu.Unlock()
	return nil
}

func manifestCoversStateHistoryRange(dir string, fromTxNum, toTxNum uint64) (bool, error) {
	m, err := loadProductionManifestReadOnly(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	if m.VisibleTxStart > toTxNum {
		return true, nil
	}
	var active []SegmentRef
	for _, ref := range m.Segments {
		if ref.normalizedDataset() == SegmentDatasetStateDomainChange && ref.Kind == SegmentHistory {
			active = append(active, ref)
		}
	}
	if len(active) == 0 {
		return false, nil
	}
	return TxRangesCoverAll([]SegmentRef{{FromTxNum: fromTxNum, ToTxNum: toTxNum}}, active), nil
}

func applyAddStateHistoryRefs(next *Manifest, refs []SegmentRef, fromTxNum, toTxNum uint64, rollingWindow bool) error {
	if next == nil || len(refs) == 0 {
		return errors.New("snapshots: empty state history mutation")
	}
	if next.VisibleTxStart > fromTxNum {
		return fmt.Errorf("snapshots: state history range [%d,%d] precedes manifest VisibleTxStart %d",
			fromTxNum, toTxNum, next.VisibleTxStart)
	}
	// Check idempotency or overlap with active state-domain-change history segments.
	var activeHist []SegmentRef
	for _, ref := range next.Segments {
		if ref.normalizedDataset() == SegmentDatasetStateDomainChange && ref.Kind == SegmentHistory {
			activeHist = append(activeHist, ref)
		}
	}
	if TxRangesCoverAll([]SegmentRef{{FromTxNum: fromTxNum, ToTxNum: toTxNum}}, activeHist) {
		return nil
	}
	if rollingWindow && len(activeHist) == 0 && fromTxNum > next.VisibleTxStart {
		next.VisibleTxStart = fromTxNum
		if next.VisibleTxEnd < next.VisibleTxStart {
			next.VisibleTxEnd = next.VisibleTxStart
		}
	}
	next.Segments = append(next.Segments, refs...)
	if toTxNum > next.VisibleTxEnd {
		next.VisibleTxEnd = toTxNum
	}
	if next.Progress == nil {
		next.Progress = &Progress{}
	}
	if toTxNum > next.Progress.HistoryBuildTxNum {
		next.Progress.HistoryBuildTxNum = toTxNum
	}
	if toTxNum > next.Progress.AccessorBuildTxNum {
		next.Progress.AccessorBuildTxNum = toTxNum
	}
	return nil
}

// --- CallTraceColdWorker (Tier-0 LaneCallTraces) ---

// CallTraceColdWorkerConfig configures CallTraceColdWorker (Tier-0 LaneCallTraces).
type CallTraceColdWorkerConfig struct {
	Dir          string
	Journal      *archivejournal.Journal
	Scheduler    *maintenance.ResourceScheduler
	Publisher    *ManifestPublisher
	Backpressure *maintenance.BackpressureController
	SyncActive   func() bool

	// SyncChainData optionally flushes/fsyncs chaindata/ Pebble WAL strictly
	// BEFORE publishing a sealed CallTrace epoch to ManifestPublisher (or
	// reclaiming on crash-resume), guaranteeing DurableChaindataHEAD >=
	// DurableColdCoverage under power loss even with pebble.NoSync.
	SyncChainData func() error

	// OnStageCallTraceBuild optionally persists monotonic StageSnapshotCallTraceBuild
	// strictly AFTER durable manifest publication and BEFORE Journal.ReclaimCallTraceUpTo.
	OnStageCallTraceBuild func(toBlock uint64, toBlockHash common.Hash) error

	// OnEpochProcessed is an optional diagnostic/test callback invoked after each
	// 65,536-block epoch is durably published and reclaimed.
	OnEpochProcessed func(epoch uint64, ref SegmentRef)

	PollInterval  time.Duration // 0 -> DefaultColdWorkerPollInterval
	MemoryBytes   uint64        // 0 -> DefaultCallTraceColdMemoryBytes (512 MiB)
	CPUWorkers    int           // 0 -> DefaultCallTraceColdCPUWorkers (2)
	MinCPUWorkers int           // 0 -> DefaultCallTraceColdMinCPUWorkers (1)
}

func (c CallTraceColdWorkerConfig) withDefaults() CallTraceColdWorkerConfig {
	if c.MemoryBytes == 0 {
		c.MemoryBytes = DefaultCallTraceColdMemoryBytes
	}
	if c.CPUWorkers <= 0 {
		c.CPUWorkers = DefaultCallTraceColdCPUWorkers
	}
	if c.MinCPUWorkers <= 0 {
		c.MinCPUWorkers = min(DefaultCallTraceColdMinCPUWorkers, c.CPUWorkers)
	}
	if c.PollInterval <= 0 {
		c.PollInterval = DefaultColdWorkerPollInterval
	}
	return c
}

// CallTraceColdWorkerStats snapshots cumulative Tier-0 CallTrace coldification activity.
type CallTraceColdWorkerStats struct {
	EpochsBuilt        uint64
	EpochsResumed      uint64
	ReclaimedExtents   uint64
	ReclaimedBytes     uint64
	LastPublishedBlock uint64
	LastError          string
}

// CallTraceColdWorker is an independent Tier-0 node.Lifecycle worker on
// maintenance.LaneCallTraces running at 100% duty with zero cooldowns.
type CallTraceColdWorker struct {
	cfg CallTraceColdWorkerConfig

	mu      sync.Mutex
	steps   coldStepGate
	started bool
	cancel  context.CancelFunc
	doneCh  chan struct{}
	wakeCh  chan struct{}
	stats   CallTraceColdWorkerStats
}

// NewCallTraceColdWorker validates cfg and returns an unstarted CallTraceColdWorker.
func NewCallTraceColdWorker(cfg CallTraceColdWorkerConfig) (*CallTraceColdWorker, error) {
	if cfg.Dir == "" {
		return nil, errors.New("snapshots: CallTraceColdWorker requires non-empty Dir")
	}
	if cfg.Journal == nil {
		return nil, errors.New("snapshots: CallTraceColdWorker requires non-nil Journal")
	}
	if cfg.Publisher == nil {
		return nil, errors.New("snapshots: CallTraceColdWorker requires non-nil ManifestPublisher")
	}
	cfg = cfg.withDefaults()
	return &CallTraceColdWorker{
		cfg:    cfg,
		wakeCh: make(chan struct{}, 1),
	}, nil
}

// Start launches the background Tier-0 CallTrace drain loop (node.Lifecycle).
func (w *CallTraceColdWorker) Start() error {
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
func (w *CallTraceColdWorker) Stop() error {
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

// NotifyWork wakes the worker immediately when a complete CallTrace epoch seals.
func (w *CallTraceColdWorker) NotifyWork() {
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
func (w *CallTraceColdWorker) Pause() func() {
	if w == nil {
		return func() {}
	}
	return w.steps.pause()
}

// Stats returns a point-in-time copy of CallTraceColdWorker statistics.
func (w *CallTraceColdWorker) Stats() CallTraceColdWorkerStats {
	if w == nil {
		return CallTraceColdWorkerStats{}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stats
}

func (w *CallTraceColdWorker) isSyncActive() bool {
	return w.cfg.SyncActive != nil && w.cfg.SyncActive()
}

func (w *CallTraceColdWorker) publishPriority() PublishPriority {
	if !w.isSyncActive() {
		return PublishImmediate
	}
	if w.cfg.Backpressure != nil && w.cfg.Backpressure.HoldingFast() {
		return PublishImmediate
	}
	if !hasCompetingSchedulerLane(w.cfg.Scheduler, maintenance.LaneCallTraces) {
		return PublishImmediate
	}
	return PublishCoalesce
}

func (w *CallTraceColdWorker) ensureManifestDirSynced(ctx context.Context, force bool) (bool, error) {
	if w.cfg.Publisher != nil {
		return w.cfg.Publisher.ensureDirSyncedWithForce(ctx, force)
	}
	if err := EnsureManifestDirSynced(w.cfg.Dir); err != nil {
		return false, err
	}
	return false, nil
}

func (w *CallTraceColdWorker) syncChainData() error {
	if w.cfg.SyncChainData == nil {
		return nil
	}
	return w.cfg.SyncChainData()
}

func (w *CallTraceColdWorker) recordError(err error) {
	w.mu.Lock()
	if err == nil {
		w.stats.LastError = ""
	} else {
		w.stats.LastError = err.Error()
	}
	w.mu.Unlock()
}

func (w *CallTraceColdWorker) loop(ctx context.Context, done chan struct{}) {
	defer close(done)
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()

	for {
		progressed, err := w.StepOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if !errors.Is(err, context.Canceled) {
				w.recordError(err)
				coldSnapshotLog.Warn("CallTraceColdWorker step failed; will retry", "err", err)
			}
		} else {
			w.recordError(nil)
			if progressed {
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

// StepOnce drains one complete sealed 65,536-block CallTrace epoch if ready.
func (w *CallTraceColdWorker) StepOnce(ctx context.Context) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	ctx, finish, err := w.steps.begin(ctx)
	if err != nil {
		return false, err
	}
	defer finish()
	epoch, handles, ok := w.cfg.Journal.NextSealedCallTraceEpoch()
	if !ok {
		return false, nil
	}
	if err := w.processSealedEpoch(ctx, epoch, handles); err != nil {
		return false, err
	}
	return true, nil
}

func (w *CallTraceColdWorker) processSealedEpoch(ctx context.Context, epoch uint64, handles []*archivejournal.ExtentHandle) error {
	released := false
	releaseAll := func() {
		if !released {
			released = true
			for _, h := range handles {
				h.Release()
			}
		}
	}
	defer releaseAll()

	if len(handles) == 0 {
		return nil
	}
	fromBlock := handles[0].Meta().FromBlock
	lastHandle := handles[len(handles)-1]
	toBlock := lastHandle.Meta().ToBlock
	var toBlockHash common.Hash
	if bdir := lastHandle.BlockDir(); len(bdir) > 0 {
		toBlockHash = bdir[len(bdir)-1].BlockHash
	}

	// Ensure any prior post-rename manifest.json dirsync has succeeded durably
	// BEFORE trusting on-disk manifest coverage to skip publish, advance stage,
	// or reclaim journal extents (P0-03).
	didDirSync, err := w.ensureManifestDirSynced(ctx, false)
	if err != nil {
		return fmt.Errorf("snapshots: ensure manifest dir synced before calltrace check epoch %d [%d,%d]: %w",
			epoch, fromBlock, toBlock, err)
	}

	// Crash-idempotent check: if manifest already covers [fromBlock, toBlock],
	// skip rebuilding and finish stage update + reclamation cleanly.
	if covered, err := manifestCoversCallTraceRange(w.cfg.Dir, fromBlock, toBlock); err != nil {
		return err
	} else if covered {
		if !didDirSync {
			if _, err := w.ensureManifestDirSynced(ctx, true); err != nil {
				return fmt.Errorf("snapshots: sync manifest dir before calltrace crash-resume reclaim epoch %d [%d,%d]: %w",
					epoch, fromBlock, toBlock, err)
			}
		}
		if err := w.syncChainData(); err != nil {
			return fmt.Errorf("snapshots: crash-resume calltrace sync chaindata block %d: %w", toBlock, err)
		}
		releaseAll()
		if w.cfg.OnStageCallTraceBuild != nil {
			if err := w.cfg.OnStageCallTraceBuild(toBlock, toBlockHash); err != nil {
				return fmt.Errorf("snapshots: crash-resume calltrace stage update block %d: %w", toBlock, err)
			}
		}
		removed, freed, err := w.cfg.Journal.ReclaimCallTraceUpTo(toBlock)
		if err != nil {
			return fmt.Errorf("snapshots: crash-resume reclaim calltrace up to block %d: %w", toBlock, err)
		}
		w.cfg.Backpressure.NotifyProgress()
		w.cfg.Scheduler.NotifyBudgetChanged()

		w.mu.Lock()
		w.stats.EpochsResumed++
		w.stats.ReclaimedExtents += uint64(removed)
		w.stats.ReclaimedBytes += freed
		w.stats.LastPublishedBlock = max(w.stats.LastPublishedBlock, toBlock)
		w.mu.Unlock()
		return nil
	}

	lease, err := w.cfg.Scheduler.Acquire(ctx, maintenance.ResourceRequest{
		Lane:          maintenance.LaneCallTraces,
		MemoryBytes:   w.cfg.MemoryBytes,
		CPUWorkers:    w.cfg.CPUWorkers,
		MinCPUWorkers: w.cfg.MinCPUWorkers,
	})
	if err != nil {
		return err
	}
	defer lease.Release()

	localPending := newPendingOutputScope(w.cfg.Dir)
	endBuild := beginPendingSnapshotBuild(w.cfg.Dir)
	ref, err := BuildCallTraceSegmentFromJournalEpoch(withExistingPendingOutputScope(ctx, localPending), epoch, handles, w.cfg.Dir, lease.CPUWorkers())
	endBuild()
	if err != nil {
		localPending.Release()
		return err
	}
	cleanupBuilt := func() {
		created := localPending.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(w.cfg.Dir, nil, created...)
	}
	if err := CheckCallTraceSegment(w.cfg.Dir, ref); err != nil {
		cleanupBuilt()
		return fmt.Errorf("snapshots: built calltrace segment self-check failed: %w", err)
	}

	// Release all handles AND scheduler CPU/RAM lease BEFORE SyncChainData and
	// ManifestPublisher.Publish so sibling lanes never block while we fsync/publish.
	releaseAll()
	lease.Release()

	// Guarantee DurableChaindataHEAD >= DurableColdCoverage before publishing
	// cold coverage to manifest.json (P1-03).
	if err := w.syncChainData(); err != nil {
		cleanupBuilt()
		return fmt.Errorf("snapshots: sync chaindata before publish calltrace epoch %d [%d,%d]: %w", epoch, fromBlock, toBlock, err)
	}

	priority := w.publishPriority()
	_, pubErr := w.cfg.Publisher.Publish(ctx, ManifestMutation{
		Lane:        maintenance.LaneCallTraces,
		Kind:        MutationAddCallTrace,
		Priority:    priority,
		NewSegments: []SegmentRef{ref},
		Apply: func(next *Manifest) error {
			return applyCallTraceManifestUpdate(next, []SegmentRef{ref}, nil)
		},
	})
	if pubErr != nil {
		if !isManifestPostRenameSyncError(pubErr) {
			cleanupBuilt()
		} else {
			localPending.Release()
		}
		return fmt.Errorf("snapshots: publish calltrace epoch %d [%d,%d]: %w", epoch, fromBlock, toBlock, pubErr)
	}
	localPending.Release()

	// Strictly AFTER durable manifest publication: update stage, reclaim extents
	// + live-tip chunks, and notify backpressure & scheduler.
	if w.cfg.OnStageCallTraceBuild != nil {
		if err := w.cfg.OnStageCallTraceBuild(toBlock, toBlockHash); err != nil {
			return fmt.Errorf("snapshots: post-publish calltrace stage block %d: %w", toBlock, err)
		}
	}
	removed, freed, err := w.cfg.Journal.ReclaimCallTraceUpTo(toBlock)
	if err != nil {
		return fmt.Errorf("snapshots: reclaim calltrace up to block %d: %w", toBlock, err)
	}
	w.cfg.Backpressure.NotifyProgress()
	w.cfg.Scheduler.NotifyBudgetChanged()

	w.mu.Lock()
	w.stats.EpochsBuilt++
	w.stats.ReclaimedExtents += uint64(removed)
	w.stats.ReclaimedBytes += freed
	w.stats.LastPublishedBlock = max(w.stats.LastPublishedBlock, toBlock)
	w.mu.Unlock()

	if w.cfg.OnEpochProcessed != nil {
		w.cfg.OnEpochProcessed(epoch, ref)
	}
	return nil
}

func manifestCoversCallTraceRange(dir string, fromBlock, toBlock uint64) (bool, error) {
	m, err := loadProductionManifestReadOnly(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	segs := m.CallTraceIndexSegments()
	if len(segs) == 0 {
		return false, nil
	}
	return TxRangesCoverAll([]SegmentRef{{FromTxNum: fromBlock, ToTxNum: toBlock}}, segs), nil
}

// applyCallTraceManifestUpdate merges new .cti index refs and/or .ctr routing
// refs into next with exact PublishCallTraceSegments retirement semantics:
// overlapping .cti refs are retired only if fully covered by newIndexRefs, and
// any stale overlapping .ctr shards are retired whenever active .cti segments
// are replaced without a fresh routing shard in the same commit.
func applyCallTraceManifestUpdate(next *Manifest, newIndexRefs, newRoutingRefs []SegmentRef) error {
	if next == nil {
		return errors.New("snapshots: nil manifest for call-trace update")
	}
	if len(newIndexRefs) == 0 && len(newRoutingRefs) == 0 {
		return errors.New("snapshots: empty call-trace update")
	}
	overlaps := func(a, b SegmentRef) bool {
		return a.FromTxNum <= b.ToTxNum && b.FromTxNum <= a.ToTxNum
	}
	existingRetired := make(map[SegmentRef]struct{}, len(next.Retired))
	for _, r := range next.Retired {
		existingRetired[r] = struct{}{}
	}
	appendRetired := func(ref SegmentRef) {
		if _, dup := existingRetired[ref]; dup {
			return
		}
		existingRetired[ref] = struct{}{}
		next.Retired = append(next.Retired, ref)
	}

	replaceKind := func(kind SegmentKind, incoming []SegmentRef) []SegmentRef {
		if len(incoming) == 0 {
			return nil
		}
		kept := next.Segments[:0]
		var replaced []SegmentRef
		for _, existing := range next.Segments {
			if existing.Kind == kind && existing.normalizedDataset() == SegmentDatasetCallTraces {
				isReplaced := false
				for _, inc := range incoming {
					if overlaps(existing, inc) {
						isReplaced = true
						break
					}
				}
				if isReplaced {
					appendRetired(existing)
					replaced = append(replaced, existing)
					continue
				}
			}
			kept = append(kept, existing)
		}
		next.Segments = append(kept, incoming...)
		return replaced
	}

	retiredIndexes := replaceKind(SegmentCallTraceIndex, newIndexRefs)
	for _, rIdx := range retiredIndexes {
		covered := append([]SegmentRef(nil), newIndexRefs...)
		sort.Slice(covered, func(i, j int) bool {
			if covered[i].FromTxNum != covered[j].FromTxNum {
				return covered[i].FromTxNum < covered[j].FromTxNum
			}
			return covered[i].ToTxNum < covered[j].ToTxNum
		})
		cursor := rIdx.FromTxNum
		fullyCovered := false
		for _, inc := range covered {
			if inc.ToTxNum < cursor {
				continue
			}
			if inc.FromTxNum > cursor {
				break
			}
			if inc.ToTxNum >= rIdx.ToTxNum {
				fullyCovered = true
				break
			}
			cursor = inc.ToTxNum + 1
		}
		if !fullyCovered {
			return fmt.Errorf("snapshots: partial call-trace index publish would retire active segment %q [%d,%d] without full replacement coverage",
				rIdx.Path, rIdx.FromTxNum, rIdx.ToTxNum)
		}
	}

	if len(newRoutingRefs) > 0 {
		// Retire all prior routing shards whenever a replacement global routing
		// shard is published.
		kept := next.Segments[:0]
		for _, existing := range next.Segments {
			if existing.Kind == SegmentCallTraceRouting && existing.normalizedDataset() == SegmentDatasetCallTraces {
				appendRetired(existing)
				continue
			}
			kept = append(kept, existing)
		}
		next.Segments = append(kept, newRoutingRefs...)
	} else if len(retiredIndexes) > 0 {
		kept := next.Segments[:0]
		for _, existing := range next.Segments {
			if existing.Kind == SegmentCallTraceRouting && existing.normalizedDataset() == SegmentDatasetCallTraces {
				stale := false
				for _, rIdx := range retiredIndexes {
					if overlaps(existing, rIdx) {
						stale = true
						break
					}
				}
				if stale {
					appendRetired(existing)
					continue
				}
			}
			kept = append(kept, existing)
		}
		next.Segments = kept
	}
	return nil
}

// A concurrently published compaction may already cover the extent under
// different paths. Reclaim only files that this builder actually created.
func finishHistoryPublication(ctx context.Context, dir string, pending *pendingOutputScope, published *Manifest, refs []SegmentRef) {
	if requireBuiltSegmentsActive(published, refs) != nil {
		created := pending.ReleaseForCleanup()
		queueOrReclaimUnreferencedBuiltOutputs(ctx, dir, published, created...)
	} else {
		pending.Release()
	}

}
