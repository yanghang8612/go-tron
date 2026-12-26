package pruning

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
)

var lifecycleLog = gtronlog.NewModule("state/lifecycle")

var errRetiredPruneDeferredForCatchup = errors.New("pruning: retired-file verification deferred for sync catch-up")
var errStateChangeIndexPruneDeferredForCatchup = errors.New("pruning: state-change index sweep deferred for sync catch-up")

// SnapshotLifecycleConfig wires the Erigon-style cold/hot lifecycle together:
// build and publish cold history files, prune verified covered hot data, then
// perform optional merges and dependent maintenance.
type SnapshotLifecycleConfig struct {
	// ReadersOnly holds publication and every dependent maintenance stage during
	// a reader-first format rollout. Hot capture and immutable readers are wired
	// independently. Keep this false for ordinary operation.
	ReadersOnly       bool
	Snapshot          snapshots.Config
	Pruner            PrunerConfig
	ChainFreezerBuild ChainFreezerBuildFunc
	ChainLookupPrune  ChainLookupPruneFunc
	SectionBloomPrune SectionBloomPruneFunc
	BalanceTracePrune BalanceTracePruneFunc
	// StateChangeIndexPrune performs the infrequent sequential reclamation of
	// immutable posting frames after cold history and hot pruning have caught
	// up. It is never admitted while historical sync is active.
	StateChangeIndexPrune StateChangeIndexPruneFunc
	RetiredPrune          RetiredPruneFunc
	// DeferRetiredPruneWhileSyncing postpones the full active-manifest
	// verification and retired-file deletion gate while historical sync is
	// active. The sync-complete lifecycle wake runs it once the importer is idle.
	DeferRetiredPruneWhileSyncing bool
	// DeferPruneOnSyncHistoryDeferral postpones hot and derived pruning when the
	// cold builder deliberately yields to an active foreground importer. A cold
	// build admitted by capacity or forced by its hard backlog cap still runs the
	// ordered prune stages in the same pass, bounding hot duplicate growth.
	DeferPruneOnSyncHistoryDeferral bool
	Interval                        time.Duration
}

type ChainLookupPruneFunc func() (*snapshots.PruneHotChainLookupResult, error)
type SectionBloomPruneFunc func() (*snapshots.PruneHotSectionBloomResult, error)
type BalanceTracePruneFunc func() (*snapshots.PruneHotBalanceTraceResult, error)
type StateChangeIndexPruneFunc func(context.Context) (*rawdb.StateChangePostingPruneResult, error)
type RetiredPruneFunc func(context.Context, snapshots.ActiveManifestVerifier) (*snapshots.PruneRetiredSegmentFilesResult, error)
type ChainFreezerBuildFunc func(context.Context) (snapshots.ChainFreezerSnapshotPassResult, error)

// SnapshotLifecyclePass is the result of one ordered lifecycle pass.
type SnapshotLifecyclePass struct {
	Snapshot                 snapshots.PassResult
	ChainFreezerBuild        snapshots.ChainFreezerSnapshotPassResult
	Prune                    Stats
	ChainLookupPrune         *snapshots.PruneHotChainLookupResult
	SectionBloomPrune        *snapshots.PruneHotSectionBloomResult
	BalanceTracePrune        *snapshots.PruneHotBalanceTraceResult
	StateChangeIndexPrune    *rawdb.StateChangePostingPruneResult
	StateChangeIndexDeferred bool
	RetiredPrune             *snapshots.PruneRetiredSegmentFilesResult
	RetiredDeferred          bool
	PruneDeferred            bool
}

// SnapshotLifecycle owns the state snapshot builder/compactor and hot pruner
// under one node.Lifecycle, so their progress advances in one ordered pass
// instead of via independent background loops.
type SnapshotLifecycle struct {
	readersOnly           bool
	builder               *snapshots.Runner
	pruner                *Pruner
	chainFreezerBuild     ChainFreezerBuildFunc
	chainLookupPrune      ChainLookupPruneFunc
	sectionBloomPrune     SectionBloomPruneFunc
	balanceTracePrune     BalanceTracePruneFunc
	stateChangeIndexPrune StateChangeIndexPruneFunc
	retiredPrune          RetiredPruneFunc
	deferRetiredPrune     bool
	deferPruneOnHistory   bool

	interval time.Duration
	ctx      context.Context
	cancel   context.CancelFunc
	wake     chan struct{}
	quit     chan struct{}
	done     chan struct{}
	once     sync.Once
	startMu  sync.Mutex
	started  bool
	stopped  bool
	doneOnce sync.Once

	hookMu    sync.Mutex
	passHooks []func()

	failureLogMu sync.Mutex
	failureLog   snapshotLifecycleFailureLogState
}

func NewSnapshotLifecycle(chain ChainSource, cfg SnapshotLifecycleConfig) *SnapshotLifecycle {
	ctx, cancel := context.WithCancel(context.Background())
	interval := cfg.Interval
	if interval <= 0 {
		interval = cfg.Pruner.Interval
	}
	if interval <= 0 {
		interval = cfg.Snapshot.Interval
	}
	if interval <= 0 {
		interval = defaultInterval
	}

	var builder *snapshots.Runner
	if cfg.Snapshot.Enabled {
		if cfg.Snapshot.MaxCompactionPasses == 0 {
			cfg.Snapshot.MaxCompactionPasses = 1
		}
		builder = snapshots.NewRunner(snapshotChainSource{chain: chain}, cfg.Snapshot)
	}
	return &SnapshotLifecycle{
		readersOnly:           cfg.ReadersOnly,
		builder:               builder,
		pruner:                NewPruner(chain, cfg.Pruner),
		chainFreezerBuild:     cfg.ChainFreezerBuild,
		chainLookupPrune:      cfg.ChainLookupPrune,
		sectionBloomPrune:     cfg.SectionBloomPrune,
		balanceTracePrune:     cfg.BalanceTracePrune,
		stateChangeIndexPrune: cfg.StateChangeIndexPrune,
		retiredPrune:          cfg.RetiredPrune,
		deferRetiredPrune:     cfg.DeferRetiredPruneWhileSyncing,
		deferPruneOnHistory:   cfg.DeferPruneOnSyncHistoryDeferral,
		interval:              interval,
		ctx:                   ctx,
		cancel:                cancel,
		wake:                  make(chan struct{}, 1),
		quit:                  make(chan struct{}),
		done:                  make(chan struct{}),
	}
}

func (l *SnapshotLifecycle) closeDone() {
	l.doneOnce.Do(func() { close(l.done) })
}

func (l *SnapshotLifecycle) Start() error {
	if l == nil {
		return nil
	}
	l.startMu.Lock()
	if l.stopped {
		l.startMu.Unlock()
		l.closeDone()
		return errors.New("state lifecycle: already stopped")
	}
	if l.started {
		l.startMu.Unlock()
		return nil
	}
	l.started = true
	l.startMu.Unlock()
	if l.readersOnly {
		l.closeDone()
		lifecycleLog.Info("Reader-first rollout holds cold publication and pruning")
		return nil
	}
	if l.pruner == nil || l.pruner.chain == nil || l.pruner.chain.DB() == nil {
		l.closeDone()
		return nil
	}
	if err := l.pruner.cfg.Policy.Validate(); err != nil {
		l.closeDone()
		return err
	}
	if l.builder != nil {
		if err := l.builder.Prepare(); err != nil {
			l.closeDone()
			return err
		}
	}
	go l.loop()
	lifecycleLog.Info("State lifecycle started",
		"mode", l.pruner.cfg.Policy.Mode,
		"interval", gtronlog.Duration(l.interval),
		"snapshots", l.builder != nil,
		"dir", l.pruner.cfg.SnapshotDir)
	lifecycleLog.Debug("State lifecycle details",
		"chainFreezerBuild", l.chainFreezerBuild != nil,
		"chainLookupPrune", l.chainLookupPrune != nil,
		"sectionBloomPrune", l.sectionBloomPrune != nil,
		"balanceTracePrune", l.balanceTracePrune != nil,
		"stateChangeIndexPrune", l.stateChangeIndexPrune != nil,
		"retiredPrune", l.retiredPrune != nil,
		"deferRetiredPruneWhileSyncing", l.deferRetiredPrune,
		"deferPruneOnSyncHistoryDeferral", l.deferPruneOnHistory,
		"deferStateCodePruneWhileSyncing", l.pruner.cfg.DeferStateCodePruneWhileSyncing)
	return nil
}

// PostingPruneBoundary returns only a successful hot-prune permission observed
// in this process. It avoids reloading the full manifest for each small chunk.
func (l *SnapshotLifecycle) PostingPruneBoundary() PostingPruneBoundary {
	if l != nil && l.pruner != nil {
		if boundary := l.pruner.postingPruneBoundary.Load(); boundary != nil {
			return *boundary
		}
	}
	return PostingPruneBoundary{}
}

func (l *SnapshotLifecycle) Stop() error {
	if l == nil {
		return nil
	}
	l.startMu.Lock()
	wasStarted := l.started
	l.stopped = true
	l.startMu.Unlock()
	l.once.Do(func() {
		l.cancel()
		if l.builder != nil {
			l.builder.CancelBusyHistoryObservation()
		}
		close(l.quit)
	})
	if !wasStarted {
		l.closeDone()
	}
	<-l.done
	lifecycleLog.Info("Domain state snapshot/prune lifecycle stopped")
	return nil
}

// RequestPass schedules one lifecycle pass without waiting for it. Requests
// coalesce while a pass is pending, which makes this suitable for sync and
// freezer completion notifications.
func (l *SnapshotLifecycle) RequestPass() {
	if l == nil {
		return
	}
	select {
	case <-l.quit:
		return
	default:
	}
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

// AddPassCompleteHook registers a callback after a full successful lifecycle
// pass. Hooks run without lifecycle locks held and must return promptly; they
// are intended to wake dependent maintenance stages.
func (l *SnapshotLifecycle) AddPassCompleteHook(hook func()) {
	if l == nil || hook == nil {
		return
	}
	l.hookMu.Lock()
	l.passHooks = append(l.passHooks, hook)
	l.hookMu.Unlock()
}

func (l *SnapshotLifecycle) notifyPassComplete() {
	l.hookMu.Lock()
	hooks := append([]func(){}, l.passHooks...)
	l.hookMu.Unlock()
	for _, hook := range hooks {
		hook()
	}
}

func (l *SnapshotLifecycle) OnePass() (out SnapshotLifecyclePass, passErr error) {
	if l == nil {
		return SnapshotLifecyclePass{}, nil
	}
	if l.readersOnly {
		return SnapshotLifecyclePass{PruneDeferred: true}, nil
	}
	if l.builder != nil {
		// Preflight may fail before the runner is entered. A fresh full pass
		// must invalidate any observation left by the preceding pass first.
		l.builder.CancelBusyHistoryObservation()
	}
	started := time.Now()
	defer func() {
		if l.builder != nil {
			l.builder.CompleteHistoryMaintenance(&out.Snapshot, started, passErr)
		}
	}()
	var stopErr error
	prunedBeforeMerge := false
	recordedPublished := false
	if l.builder != nil {
		if err := l.builder.PreflightCatalogWithCutFreezerGate(l.chainFreezerBuild != nil); err != nil {
			return out, err
		}
		var beforeMergeMetadata, beforeMergeHistoryGC time.Duration
		result, err := l.builder.OnePassWithDeferredMaintenanceContext(l.ctx, func(ctx context.Context, published snapshots.PassResult) error {
			metadataStarted := time.Now()
			if hasStateDomainHistoryRef(published.Segments) {
				if err := l.pruner.RecordTrustedSnapshotSegments(published.Segments); err != nil {
					return err
				}
				recordedPublished = true
			}
			// The trusted path checks active refs and file identities; it does
			// not re-read segment content. Current hot-prune content verification
			// stays in row work; the independent shared-GC phase is timed separately.
			beforeMergeMetadata += time.Since(metadataStarted)
			// Respect an occupied heavy-work lease. Deliberate importer yielding
			// must not indefinitely strand an already published cold prefix; the
			// normal pruner still enforces every coverage and sync-policy gate.
			if published.HistoryGateDeferred {
				return nil
			}
			coveredAhead := l.pruner != nil && published.PublishedBlock > l.pruner.lastDomainChangePrunedThrough.Load()
			pureSidecarCatchup := published.DerivedSidecarCatchup && !published.Built
			deferPureSidecar := pureSidecarCatchup && l.pruner != nil && l.pruner.postingBoundaryReadyForSidecarDefer()
			out.PruneDeferred = l.deferPruneOnHistory && (published.HistoryDeferred || deferPureSidecar) && l.pruner != nil && l.pruner.syncActive() && !coveredAhead && !published.HistorySpaceDeferred
			if l.pruner == nil || out.PruneDeferred {
				return nil
			}
			prunedBeforeMerge = true
			var err error
			out.Prune, err = l.pruner.PrunePassContext(ctx)
			if err == nil {
				beforeMergeMetadata += out.Prune.HistoryMetadataDuration
				beforeMergeHistoryGC += out.Prune.HistoryChunkGCDuration
			}
			return err
		})
		if err == nil {
			result.BeforeMergeMetadataDuration = beforeMergeMetadata
			result.BeforeMergeHistoryGCDuration = beforeMergeHistoryGC
		}
		// Preserve admission and retry metadata even when an admitted history
		// build fails. Forced-busy work may already have consumed significant
		// importer resources, so the loop must honor its recovery deadline rather
		// than retrying immediately or waiting only for the coarse lifecycle tick.
		out.Snapshot = result
		if err != nil {
			return out, err
		}
		var trusted []snapshots.SegmentRef
		if !recordedPublished && hasStateDomainHistoryRef(result.Segments) {
			trusted = append(trusted, result.Segments...)
		}
		if hasStateDomainHistoryRef(result.Compaction.Segments) {
			trusted = append(trusted, result.Compaction.Segments...)
		}
		if len(trusted) > 0 {
			if err := l.pruner.RecordTrustedSnapshotSegments(trusted); err != nil {
				return out, err
			}
		}
		// A resource-deferred history pass means another heavy stage owns the
		// shared admission window. A rate-limited pass, however, deliberately
		// leaves capacity for chain-freezer snapshots and ordered pruning, whose
		// own lazy gate prevents overlap and starts a recovery cooldown.
		if result.HistoryGateDeferred {
			return out, nil
		}
	}
	if l.chainFreezerBuild != nil && !out.Snapshot.HistorySpaceDeferred {
		result, err := l.chainFreezerBuild(l.ctx)
		if err != nil {
			return out, err
		}
		out.ChainFreezerBuild = result
	}
	if l.pruner != nil && !prunedBeforeMerge && !out.PruneDeferred {
		stats, err := l.pruner.PrunePassContext(l.ctx)
		if err != nil {
			return out, err
		}
		out.Prune = stats
	}
	// Packed posting frames are immutable and intentionally remain after the
	// per-block hot changeset prune. Sweep them only after the cold builder has
	// reached its verified cutoff and network catch-up is idle. If sync becomes
	// active during the scan, cancel promptly; partial frame deletions are
	// idempotent and the durable manifest cursor advances only on full success.
	if l.stateChangeIndexPrune != nil && l.builder != nil &&
		!out.Snapshot.HistoryDeferred && !out.Snapshot.HistoryGateDeferred &&
		out.Snapshot.EligibleCutoffBlock > 0 &&
		out.Snapshot.PublishedBlock >= out.Snapshot.EligibleCutoffBlock {
		out.StateChangeIndexDeferred = l.pruner != nil && l.pruner.syncActive()
		if !out.StateChangeIndexDeferred {
			pruneCtx := l.ctx
			stopPruneWatch := func() {}
			if l.pruner != nil {
				pruneCtx, stopPruneWatch = l.pruner.contextWithSyncActiveCancellation(l.ctx, errStateChangeIndexPruneDeferredForCatchup)
			}
			result, err := l.stateChangeIndexPrune(pruneCtx)
			stopPruneWatch()
			if err != nil {
				if errors.Is(err, context.Canceled) && errors.Is(context.Cause(pruneCtx), errStateChangeIndexPruneDeferredForCatchup) {
					out.StateChangeIndexDeferred = true
				} else if !errors.Is(err, context.Canceled) || l.ctx.Err() == nil {
					return out, err
				} else {
					stopErr = err
				}
			} else {
				out.StateChangeIndexPrune = result
			}
		}
	}
	if l.chainLookupPrune != nil && !out.PruneDeferred {
		result, err := l.chainLookupPrune()
		if err != nil {
			return out, err
		}
		out.ChainLookupPrune = result
	}
	if l.sectionBloomPrune != nil && !out.PruneDeferred {
		result, err := l.sectionBloomPrune()
		if err != nil {
			return out, err
		}
		out.SectionBloomPrune = result
	}
	if l.balanceTracePrune != nil && !out.PruneDeferred {
		result, err := l.balanceTracePrune()
		if err != nil {
			return out, err
		}
		out.BalanceTracePrune = result
	}
	if l.retiredPrune != nil && l.deferRetiredPrune && l.pruner != nil {
		out.RetiredDeferred = l.pruner.syncActive()
	}
	if l.retiredPrune != nil && !out.RetiredDeferred {
		retiredCtx := l.ctx
		stopRetiredWatch := func() {}
		if l.deferRetiredPrune && l.pruner != nil {
			retiredCtx, stopRetiredWatch = l.pruner.contextWithSyncActiveCancellation(l.ctx, errRetiredPruneDeferredForCatchup)
		}
		var verifyActive snapshots.ActiveManifestVerifier
		if l.pruner != nil {
			verifyActive = l.pruner.verifyActiveSnapshotManifest
		}
		result, err := l.retiredPrune(retiredCtx, verifyActive)
		stopRetiredWatch()
		if err != nil {
			if errors.Is(err, context.Canceled) && errors.Is(context.Cause(retiredCtx), errRetiredPruneDeferredForCatchup) {
				out.RetiredDeferred = true
				l.pruner.recordRetiredVerificationCanceled()
			} else if !errors.Is(err, context.Canceled) || l.ctx.Err() == nil {
				return out, err
			} else {
				// Retired-file inspection is read-only until its final deletion
				// loop, so it is safe to cancel during shutdown. Still publish any
				// manifest changes made by the ordered build/prune stages above.
				stopErr = err
			}
		} else {
			out.RetiredPrune = result
		}
	}
	skipCatalogForChainFreezer := l.chainFreezerBuild != nil &&
		(out.Snapshot.HistorySpaceDeferred ||
			out.ChainFreezerBuild.ResourceDeferred ||
			out.ChainFreezerBuild.CutCoverageIncomplete)
	if l.builder != nil && !skipCatalogForChainFreezer {
		published, err := l.builder.PublishCatalogIfManifestChangedWithCutFreezerGate(l.chainFreezerBuild != nil)
		if err != nil {
			return out, err
		}
		out.Snapshot.CatalogPublished = published
		if published {
			lifecycleLog.Info("Signed snapshot catalog published")
		}
	}
	if stopErr != nil {
		return out, stopErr
	}
	if err := l.ctx.Err(); err != nil {
		return out, err
	}
	if l.builder != nil {
		// Complete before publishing the full-pass hook. The error-safe defer
		// remains installed, and duplicate completion is an explicit no-op.
		l.builder.CompleteHistoryMaintenance(&out.Snapshot, started, nil)
	}
	latestBlock := uint64(0)
	if l.builder != nil {
		latestBlock = l.builder.Snapshot().LastLatestBuildBlock
	}
	if ctx, changed := snapshotLifecyclePassLogContext(out, latestBlock, time.Since(started)); changed {
		lifecycleLog.Info("Domain state lifecycle maintenance completed", ctx...)
	}
	l.notifyPassComplete()
	return out, nil
}

func snapshotLifecyclePassLogContext(pass SnapshotLifecyclePass, latestBlock uint64, elapsed time.Duration) ([]any, bool) {
	ctx := []any{"elapsed", elapsed.Round(time.Millisecond)}
	changed := false
	if pass.Snapshot.LatestBuilt {
		changed = true
		ctx = append(ctx, "latestSnapshotBuilt", true, "latestSnapshotBlock", latestBlock, "latestSnapshotElapsed", pass.Snapshot.LatestDuration.Round(time.Millisecond))
	}
	if pass.ChainFreezerBuild.Built || pass.ChainFreezerBuild.EventLogBuilt {
		changed = true
		ctx = append(ctx, "chainFreezerSnapshotBuilt", pass.ChainFreezerBuild.Built, "chainFreezerEventLogBuilt", pass.ChainFreezerBuild.EventLogBuilt)
		if pass.ChainFreezerBuild.Built {
			ctx = append(ctx,
				"chainFreezerFromBlock", pass.ChainFreezerBuild.FromBlock,
				"chainFreezerToBlock", pass.ChainFreezerBuild.ToBlock)
		}
		if pass.ChainFreezerBuild.EventLogBuilt {
			ctx = append(ctx,
				"chainFreezerEventLogFromBlock", pass.ChainFreezerBuild.EventLogFromBlock,
				"chainFreezerEventLogToBlock", pass.ChainFreezerBuild.EventLogToBlock)
		}
	}
	if result := pass.ChainLookupPrune; result != nil && result.HasRange {
		changed = true
		ctx = append(ctx,
			"chainLookupFromBlock", result.FromBlock,
			"chainLookupToBlock", result.ToBlock,
			"chainLookupBlockIndexesDeleted", result.BlockIndexesDeleted,
			"chainLookupStateRootsDeleted", result.StateRootsDeleted,
			"chainLookupTxIndexesDeleted", result.TxIndexesDeleted,
			"chainLookupTxInfosDeleted", result.TxInfosDeleted)
	}
	if result := pass.SectionBloomPrune; result != nil && result.HasRange {
		changed = true
		ctx = append(ctx,
			"sectionBloomFromSection", result.FromSection,
			"sectionBloomToSection", result.ToSection,
			"sectionBloomRowsDeleted", result.RowsDeleted)
	}
	if result := pass.BalanceTracePrune; result != nil && result.HasRange {
		changed = true
		ctx = append(ctx,
			"balanceTraceFromBlock", result.FromBlock,
			"balanceTraceToBlock", result.ToBlock,
			"balanceTraceBlocksDeleted", result.BlockTracesDeleted,
			"balanceTraceAccountsDeleted", result.AccountTracesDeleted)
	}
	if result := pass.StateChangeIndexPrune; result != nil && (result.PostingRowsDeleted > 0 || result.DirectoryRowsDeleted > 0) {
		changed = true
		ctx = append(ctx,
			"stateChangePostingRowsDeleted", result.PostingRowsDeleted,
			"stateChangeDirectoryRowsDeleted", result.DirectoryRowsDeleted)
	}
	if result := pass.RetiredPrune; result != nil && (result.FilesDeleted > 0 || result.FilesMissing > 0) {
		changed = true
		ctx = append(ctx,
			"retiredSnapshotFilesDeleted", result.FilesDeleted,
			"retiredSnapshotFilesMissing", result.FilesMissing,
			"retiredSnapshotBytesDeleted", result.BytesDeleted)
	}
	return ctx, changed
}

func (l *SnapshotLifecycle) loop() {
	var observer busyHistoryResourceObserver
	if l.builder != nil {
		observer = l.builder
	}
	l.runLoop(l.OnePass, observer)
}

// Keep the full ordered pass separate from the short resource observation. The
// latter must never run preflight, manifest verification, pruning or a freezer.
type busyHistoryResourceObserver interface {
	CancelBusyHistoryObservation()
	ObserveBusyHistoryResources(context.Context) (wake bool, retryAfter time.Duration)
}

func (l *SnapshotLifecycle) runLoop(pass func() (SnapshotLifecyclePass, error), observer busyHistoryResourceObserver) {
	defer l.closeDone()
	var ticks <-chan time.Time
	var observationTimer *time.Timer
	var observation <-chan time.Time
	cancelObservation := func() {
		if observationTimer != nil && !observationTimer.Stop() {
			select {
			case <-observationTimer.C:
			default:
			}
		}
		observation = nil
	}
	scheduleObservation := func(after time.Duration) {
		cancelObservation()
		if after <= 0 {
			return
		}
		if observationTimer == nil {
			observationTimer = time.NewTimer(after)
		} else {
			observationTimer.Reset(after)
		}
		observation = observationTimer.C
	}
	defer func() {
		cancelObservation()
		if observer != nil {
			observer.CancelBusyHistoryObservation()
		}
	}()
	var retryTimer *time.Timer
	var retry <-chan time.Time
	cancelRetry := func() {
		if retryTimer != nil && !retryTimer.Stop() {
			select {
			case <-retryTimer.C:
			default:
			}
		}
		retry = nil
	}
	scheduleRetry := func(after time.Duration) {
		if after <= 0 {
			return
		}
		if retryTimer == nil {
			retryTimer = time.NewTimer(after)
		} else {
			if !retryTimer.Stop() {
				select {
				case <-retryTimer.C:
				default:
				}
			}
			retryTimer.Reset(after)
		}
		retry = retryTimer.C
	}
	defer func() {
		if retryTimer != nil {
			retryTimer.Stop()
		}
	}()
	runPass := func(reason string) {
		cancelObservation()
		// A ticker/retry and an already queued observation wake share this
		// pass. Requests arriving during the pass still schedule its successor.
		select {
		case <-l.wake:
		default:
		}
		select {
		case <-ticks:
		default:
		}
		cancelRetry()
		result, err := pass()
		if err != nil {
			if observer != nil {
				observer.CancelBusyHistoryObservation()
			}
			if errors.Is(err, context.Canceled) && l.ctx.Err() != nil {
				return
			}
			l.logPassFailure(reason, err, time.Now())
			if after := result.Snapshot.MaintenanceRetryRemaining(time.Now()); after > 0 {
				scheduleRetry(after)
			}
			return
		}
		l.logPassRecovery(time.Now())
		if observer != nil && (result.Snapshot.HistoryBusyResourceDeferred || result.Snapshot.HistoryRecoveryObservation) {
			scheduleObservation(snapshots.BusyHistoryObservationInterval)
		}
		// Erigon's background aggregator drains every ready immutable step in
		// one run. Preserve go-tron's smaller build/publish/prune transaction
		// boundary, but coalesce an immediate next pass while verified lag
		// remains instead of sleeping for a full maintenance interval.
		if result.Snapshot.NeedsCatchup() {
			l.RequestPass()
		} else if after := result.Snapshot.MaintenanceRetryRemaining(time.Now()); after > 0 {
			scheduleRetry(after)
		} else if result.ChainFreezerBuild.ResourceDeferred || result.ChainFreezerBuild.CutCoverageIncomplete {
			after := result.ChainFreezerBuild.RetryAfter
			if after <= 0 {
				after = snapshots.BusyHistoryObservationInterval
			}
			scheduleRetry(after)
		}
	}
	runPass("initial")
	ticker := time.NewTicker(l.interval)
	ticks = ticker.C
	defer ticker.Stop()
	for {
		// A pass can take longer than the shutdown request. Do not let its
		// coalesced follow-up win over Stop once the in-flight ordered pass has
		// completed.
		select {
		case <-l.quit:
			return
		default:
		}
		select {
		case <-ticks:
			runPass("interval")
		case <-l.wake:
			runPass("requested")
		case <-retry:
			retry = nil
			runPass("resource-retry")
		case <-observation:
			observation = nil
			wake, after := observer.ObserveBusyHistoryResources(l.ctx)
			if l.ctx.Err() != nil {
				continue
			}
			if wake {
				l.RequestPass()
			} else if after > 0 {
				scheduleObservation(after)
			}
		case <-l.quit:
			return
		}
	}
}

type snapshotChainSource struct {
	chain ChainSource
}

func (s snapshotChainSource) DB() snapshots.AggregatorDB {
	if s.chain == nil {
		return nil
	}
	return s.chain.DB()
}

func (s snapshotChainSource) AcquireStateHistorySourceView(ctx context.Context) (snapshots.AggregatorDB, func() error, error) {
	if s.chain == nil || s.chain.DB() == nil {
		return nil, nil, errors.New("pruning: unavailable history source")
	}
	if source, ok := s.chain.(interface {
		AcquireStateHistorySourceView(context.Context) (snapshots.AggregatorDB, func() error, error)
	}); ok {
		return source.AcquireStateHistorySourceView(ctx)
	}
	if _, staged, err := rawdb.ReadHistoryStagingIdentity(s.chain.DB()); err != nil {
		return nil, nil, err
	} else if staged {
		return nil, nil, errors.New("pruning: staged history source lacks a routed view")
	}
	return rawdb.AcquireStateHistoryReadView(s.chain.DB())
}

type eventLogDBSource interface {
	EventLogDB() *rawdb.ChainDB
}

func (s snapshotChainSource) EventLogDB() *rawdb.ChainDB {
	if s.chain == nil {
		return nil
	}
	if source, ok := s.chain.(eventLogDBSource); ok {
		return source.EventLogDB()
	}
	if db, ok := s.chain.DB().(*rawdb.ChainDB); ok {
		return db
	}
	return nil
}

func (s snapshotChainSource) LatestSolidifiedBlockNum() int64 {
	if s.chain == nil {
		return 0
	}
	return s.chain.LatestSolidifiedBlockNum()
}

func (s snapshotChainSource) SyncRemainingBlocks() (uint64, bool) {
	if s.chain == nil {
		return 0, false
	}
	source, ok := s.chain.(syncRemainingSource)
	if !ok {
		return 0, false
	}
	return source.SyncRemainingBlocks()
}

func (s snapshotChainSource) CanonicalBlockHash(blockNum uint64) (common.Hash, bool) {
	return canonicalBlockHashFromChainSource(s.chain, blockNum)
}

func (s snapshotChainSource) CanonicalBlockHashStrict(blockNum uint64) (common.Hash, bool, error) {
	return canonicalBlockHashLookupFromChainSource(s.chain, blockNum)
}

func hasStateDomainHistoryRef(refs []snapshots.SegmentRef) bool {
	for _, ref := range refs {
		if ref.NormalizedDataset() == snapshots.SegmentDatasetStateDomainChange && ref.Kind == snapshots.SegmentHistory {
			return true
		}
	}
	return false
}

var _ snapshots.ChainSource = snapshotChainSource{}

func (s snapshotChainSource) AcquireStateLatestSnapshot(ctx context.Context) (pointread.KeyValueSnapshot, rawdb.StateCommitmentHead, error) {
	source, ok := s.chain.(interface {
		AcquireStateLatestSnapshot(context.Context) (pointread.KeyValueSnapshot, rawdb.StateCommitmentHead, error)
	})
	if !ok {
		return nil, rawdb.StateCommitmentHead{}, errors.New("snapshots: coherent latest source/HEAD pin unavailable")
	}
	return source.AcquireStateLatestSnapshot(ctx)
}
