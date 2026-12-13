package snapshots

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/tronprotocol/go-tron/core/rawdb"
)

const defaultCompactionMaxSteps = uint64(1024)
const irregularCompactionMaxSources = 64
const idleStep1BacklogPriorityThreshold = 256

// CompactionConfig controls history segment compaction.
type CompactionConfig struct {
	// ReferenceContainer opts into R1 output. False rewrites R1 inputs through
	// the normal streaming codec, so disabling R1 also applies to compaction.
	ReferenceContainer bool
	MaxSteps           uint64
	// MinSteps defers small merges until an aligned run reaches this logical
	// span. Zero keeps the normal two-step minimum. Catch-up builders set it to
	// MaxSteps so fresh sync writes each frozen range once instead of rewriting
	// the same leaves through every geometric level.
	MinSteps       uint64
	DeleteObsolete bool
	// BusyLeafOnly coalesces original leaves once, without rewriting earlier
	// merge outputs. Budgets count physical history plus companion bytes,
	// uncompressed history body bytes, and canonical records independently.
	BusyLeafOnly         bool
	MaxInputBytes        uint64
	MaxInputLogicalBytes uint64
	MaxInputRecords      uint64
	MaxSources           uint64
	// Optional performance tuning plumbed by idle/busy Stage-2 callers. Zero
	// values preserve standalone defaults (1 source worker, 64 MiB ETL buffer,
	// historyCompressionConcurrency() compression workers).
	SourceWorkers      int
	ETLBufferLimit     int
	CompressionWorkers int
	// Runner-owned admission metadata, only used by the busy streaming path.
	inputCostCache *historyCompactionCostCache
	outerMetrics   *historyCompactionOuterMetrics
}

// HistoryCompactionResult describes a registered history-domain compaction pass.
type HistoryCompactionResult struct {
	Merged bool
	// RoutingBuilt publishes only an exact auxiliary absence index; canonical
	// rows and pruning frontiers are unchanged.
	RoutingBuilt bool
	// EventLogsCompacted reports that an idle/gated pass merged legacy or small
	// event-log pairs into V5+V3 segments.
	EventLogsCompacted bool
	EventLogCompaction EventLogCompactionResult
	// MergePasses is one for CompactHistoryDomain. Runner summaries may drain
	// multiple ready ranges and aggregate every emitted output for work metrics.
	MergePasses       int
	Dataset           SegmentDataset
	FromTxNum         uint64
	ToTxNum           uint64
	AggregationSteps  uint64
	SegmentsMerged    int
	Segments          []SegmentRef
	Deferred          bool
	DeferReason       string
	InputBytes        uint64
	InputLogicalBytes uint64
	InputRecords      uint64
	InputSources      uint64
	Recovery          time.Duration
	RetryAfter        time.Duration
	// RetryDeadline schedules only another optional merge opportunity. It must
	// never replace or shorten the deadline for new history publication.
	RetryDeadline time.Time
}

type historyCompactionCandidate struct {
	history    SegmentRef
	companions []SegmentRef
}

type historyCompactionSelection struct {
	candidates           []historyCompactionCandidate
	fromTxNum            uint64
	toTxNum              uint64
	aggregationSteps     uint64
	inputBytes           uint64
	inputLogicalBytes    uint64
	inputRecords         uint64
	referenceDeferReason string
	outputMode           historyCompactionOutputMode
	sourceWorkers        int
	etlBufferLimit       int
	compressionWorkers   int
}

type historyCompactionOutputMode uint8

const (
	historyCompactionOutputAuto historyCompactionOutputMode = iota
	historyCompactionOutputReference
	historyCompactionOutputStreaming
)

var testBeforeCompactionIntegrateHook func(dir string)

// CompactHistoryDomain merges the frontmost continuous run of binary history
// segments for a registered history domain and publishes the replacement refs.
func CompactHistoryDomain(dir string, dataset SegmentDataset, cfg CompactionConfig) (HistoryCompactionResult, error) {
	return CompactHistoryDomainContext(context.Background(), dir, dataset, cfg)
}

// CompactHistoryDomainContext cancels preparation before the manifest commit.
// Once integration starts, finish that atomic publication and its bookkeeping;
// cancellation must never remove files already referenced by the manifest.
func CompactHistoryDomainContext(ctx context.Context, dir string, dataset SegmentDataset, cfg CompactionConfig) (HistoryCompactionResult, error) {
	return compactHistoryDomainContextWithOverride(ctx, dir, dataset, cfg, nil)
}

func compactHistoryDomainContextWithOverride(ctx context.Context, dir string, dataset SegmentDataset, cfg CompactionConfig, overrideCfg *DomainCfg) (HistoryCompactionResult, error) {
	return compactHistoryDomainContextWithSync(ctx, dir, dataset, cfg, overrideCfg, syncSnapshotDir)
}

func compactHistoryDomainContextWithSync(ctx context.Context, dir string, dataset SegmentDataset, cfg CompactionConfig, overrideCfg *DomainCfg, syncDir func(string) error) (HistoryCompactionResult, error) {
	if syncDir == nil {
		syncDir = syncSnapshotDir
	}
	if ctx == nil {
		ctx = context.Background()
	}
	outer := cfg.outerMetrics.begin()
	defer outer.finish()
	if err := ctx.Err(); err != nil {
		return HistoryCompactionResult{}, err
	}
	if dir == "" {
		return HistoryCompactionResult{}, errors.New("snapshots: compaction directory is empty")
	}
	if dataset == SegmentDatasetStateDomainChange {
		if binding, present := historyStagingRetentionFor(dir); present && !binding.isReady() {
			// A prior G+1 publication may have survived while its hot binding
			// Sync failed. Repair that transition before selecting or writing
			// another merge; the published manifest is now the source of truth.
			if err := reconcileHistoryStagingColdDependenciesWithSync(ctx, dir, syncDir); err != nil {
				return HistoryCompactionResult{}, err
			}
		}
	}
	maxSteps := cfg.MaxSteps
	if maxSteps == 0 {
		maxSteps = defaultCompactionMaxSteps
	}
	minSteps := cfg.MinSteps
	if minSteps < 2 {
		minSteps = 2
	}
	if minSteps > maxSteps {
		minSteps = maxSteps
	}

	outer.setPhase(historyCompactionOuterManifest)
	manifest, err := loadProductionManifestReadOnly(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return HistoryCompactionResult{}, nil
		}
		return HistoryCompactionResult{}, err
	}
	var (
		historyCfg DomainCfg
		ok         bool
	)
	if overrideCfg != nil {
		historyCfg, ok = *overrideCfg, true
	} else {
		historyCfg, ok = DefaultDomainRegistry().Dataset(dataset)
	}
	if !ok || !historyCfg.HasHistory {
		return HistoryCompactionResult{}, nil
	}
	if dataset == SegmentDatasetStateDomainChange && manifest.HistoryStagingResetEpoch != 0 {
		// A reset retired old trios without deleting published catalogs or
		// pinned readers. Every replacement, including a later merge of new
		// leaves, needs an epoch-private path to avoid overwriting those files.
		historyCfg.HistoryPathStem = filepath.Join(fmt.Sprintf("history-staging-epoch-%d", manifest.HistoryStagingResetEpoch), historyCfg.HistoryPathStem)
	}
	if historyCfg.CompactHistoryContext == nil && historyCfg.CompactHistory == nil && (historyCfg.OpenHistory == nil || historyCfg.WriteHistory == nil) {
		return HistoryCompactionResult{}, fmt.Errorf("snapshots: history domain %s missing compaction codec", historyCfg.Dataset)
	}
	// Both probes are immutable per-source observations for this selection.
	// Group subdivision and final input accounting reuse them rather than
	// reopening source headers for every attempted combination.
	outer.setPhase(historyCompactionOuterCandidates)
	costCache := make(map[SegmentRef]historyCompactionInputCost)
	var sharedCosts *historyCompactionCostCache
	if !cfg.ReferenceContainer && dataset == SegmentDatasetStateDomainChange && cfg.inputCostCache != nil {
		sharedCosts = cfg.inputCostCache
		outer.observeCosts(sharedCosts)
		if err := sharedCosts.bind(ctx, dir, manifest.HistoryStagingResetEpoch); err != nil {
			return HistoryCompactionResult{}, err
		}
	}
	readCost := func(candidate historyCompactionCandidate) (historyCompactionInputCost, error) {
		if cost, ok := costCache[candidate.history]; ok {
			return cost, nil
		}
		var cost historyCompactionInputCost
		var err error
		if sharedCosts != nil {
			cost, err = sharedCosts.read(ctx, candidate, readHistoryCompactionInputCost)
		} else {
			cost, err = readHistoryCompactionInputCost(ctx, dir, candidate)
		}
		if err == nil {
			costCache[candidate.history] = cost
		}
		return cost, err
	}
	var readReference historyReferenceCompactionBudgetRead
	if historyCfg.Dataset == SegmentDatasetStateDomainChange && cfg.ReferenceContainer {
		cache := make(map[SegmentRef]historyReferenceCompactionInputBudget)
		readReference = func(candidate historyCompactionCandidate) (historyReferenceCompactionInputBudget, error) {
			if input, ok := cache[candidate.history]; ok {
				return input, nil
			}
			input, err := readHistoryReferenceCompactionInputBudget(ctx, dir, candidate)
			if err == nil {
				cache[candidate.history] = input
			}
			return input, err
		}
	}
	candidates := historyCompactionCandidates(manifest, historyCfg)
	if dataset == SegmentDatasetStateDomainChange {
		candidates = filterHistoryProofProtectedCandidates(dir, candidates)
	}
	outer.setCandidates(len(candidates))
	outer.setPhase(historyCompactionOuterSelect)
	var selection historyCompactionSelection
	if cfg.BusyLeafOnly {
		selection, ok, err = selectBudgetedHistoryCompactionLeaves(ctx, candidates, cfg, readCost, readReference)
	} else if readReference != nil {
		selection, ok, err = selectReferenceBudgetedHistoryCompactionRun(ctx, candidates, minSteps, maxSteps, readReference)
	} else if cfg.MaxInputBytes > 0 || cfg.MaxInputLogicalBytes > 0 || cfg.MaxInputRecords > 0 || cfg.MaxSources > 0 {
		selection, ok, err = selectBudgetedCoarseHistoryCompactionRun(ctx, candidates, minSteps, maxSteps, cfg, readCost)
	} else {
		selection, ok = selectHistoryCompactionCandidatesRunAtLeast(candidates, minSteps, maxSteps)
	}
	if err != nil {
		return HistoryCompactionResult{}, err
	}
	if !ok {
		reason := selection.referenceDeferReason
		if reason == "" {
			reason = historyCompactionNoSelectionReason(cfg)
		}
		return HistoryCompactionResult{Dataset: historyCfg.Dataset, Deferred: cfg.BusyLeafOnly || selection.referenceDeferReason != "", DeferReason: reason}, nil
	}
	if !cfg.ReferenceContainer {
		selection.outputMode = historyCompactionOutputStreaming
	} else if selection.outputMode == historyCompactionOutputAuto {
		selection.outputMode = historyCompactionOutputReference
	}
	selection.sourceWorkers = cfg.SourceWorkers
	selection.etlBufferLimit = cfg.ETLBufferLimit
	selection.compressionWorkers = cfg.CompressionWorkers
	if sharedCosts != nil {
		outer.setPhase(historyCompactionOuterRevalidate)
		valid, err := revalidateHistoryCompactionCosts(ctx, sharedCosts, selection, cfg, costCache)
		if err != nil {
			return HistoryCompactionResult{}, err
		}
		if !valid {
			return HistoryCompactionResult{Dataset: historyCfg.Dataset, Deferred: true, DeferReason: "input-cost-changed"}, nil
		}
	}

	if dataset == SegmentDatasetStateDomainChange {
		outer.setPhase(historyCompactionOuterClaim)
		release, admitted, claimErr := claimHistoryProofRange(dir, selection.fromTxNum, selection.toTxNum, true)
		if claimErr != nil {
			return HistoryCompactionResult{}, claimErr
		}
		if !admitted {
			return HistoryCompactionResult{Dataset: dataset, Deferred: true, DeferReason: "staging-proof"}, nil
		}
		defer release()
	}
	if !cfg.BusyLeafOnly && (cfg.MaxInputBytes > 0 || cfg.MaxInputLogicalBytes > 0 || cfg.MaxInputRecords > 0 || cfg.MaxSources > 0) &&
		selection.inputBytes == 0 && selection.inputLogicalBytes == 0 && selection.inputRecords == 0 {
		outer.setPhase(historyCompactionOuterRevalidate)
		for _, candidate := range selection.candidates {
			cost, err := readCost(candidate)
			if err != nil {
				return HistoryCompactionResult{}, err
			}
			if cost.bytes > math.MaxUint64-selection.inputBytes || cost.logicalBytes > math.MaxUint64-selection.inputLogicalBytes || cost.records > math.MaxUint64-selection.inputRecords {
				return HistoryCompactionResult{}, errors.New("snapshots: compaction input cost overflows")
			}
			selection.inputBytes += cost.bytes
			selection.inputLogicalBytes += cost.logicalBytes
			selection.inputRecords += cost.records
		}
		if !historyCompactionWithinBudget(cfg, selection.inputBytes, selection.inputLogicalBytes, selection.inputRecords, uint64(len(selection.candidates))) {
			return HistoryCompactionResult{Dataset: historyCfg.Dataset, Deferred: true, DeferReason: "input-budget", InputBytes: selection.inputBytes, InputLogicalBytes: selection.inputLogicalBytes, InputRecords: selection.inputRecords, InputSources: uint64(len(selection.candidates))}, nil
		}
	}

	outer.setPhase(historyCompactionOuterInner)
	ctx, releasePending := withPendingOutputScope(ctx, dir)
	defer releasePending()
	var refs []SegmentRef
	if historyCfg.CompactHistoryContext != nil {
		refs, err = historyCfg.CompactHistoryContext(ctx, dir, historyCfg, selection)
		if err != nil {
			return HistoryCompactionResult{}, err
		}
	} else if historyCfg.CompactHistory != nil {
		refs, err = func() ([]SegmentRef, error) {
			endDirBuild := beginPendingSnapshotBuild(dir)
			defer endDirBuild()
			built, buildErr := historyCfg.CompactHistory(dir, historyCfg, selection)
			if buildErr == nil {
				pendingOutputScopeFromContext(ctx).PinRefs(built...)
			}
			return built, buildErr
		}()
		if err != nil {
			return HistoryCompactionResult{}, err
		}
	} else {
		var changes []*rawdb.StateDomainChange
		for _, candidate := range selection.candidates {
			if err := ctx.Err(); err != nil {
				return HistoryCompactionResult{}, err
			}
			segmentChanges, err := historyCfg.OpenHistory(dir, candidate.history)
			if err != nil {
				return HistoryCompactionResult{}, err
			}
			for _, change := range segmentChanges {
				changes = append(changes, cloneStateDomainChangeForSegment(change))
			}
		}
		refs, err = func() ([]SegmentRef, error) {
			endDirBuild := beginPendingSnapshotBuild(dir)
			defer endDirBuild()
			segRef, idxRef, accessorRef, buildErr := historyCfg.WriteHistory(dir, SegmentRef{
				Dataset:          historyCfg.Dataset,
				Kind:             SegmentHistory,
				FromTxNum:        selection.fromTxNum,
				ToTxNum:          selection.toTxNum,
				AggregationSteps: selection.aggregationSteps,
				Path:             historyCfg.HistoryPath(selection.fromTxNum, selection.toTxNum),
			}, changes)
			if buildErr != nil {
				return nil, buildErr
			}
			built := nonZeroSegmentRefs(segRef, accessorRef, idxRef)
			pendingOutputScopeFromContext(ctx).PinRefs(built...)
			return built, nil
		}()
		if err != nil {
			return HistoryCompactionResult{}, err
		}
	}

	if err := ctx.Err(); err != nil {
		// Release only THIS build's pending pins before coordinated cleanup while
		// atomically transferring reserved slots and ownership pins.
		created := pendingOutputScopeFromContext(ctx).ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(dir, manifest, created...)
		return HistoryCompactionResult{}, err
	}
	outer.setPhase(historyCompactionOuterIntegrate)
	manifestPublished := false
	if err := func() error {
		var stagingBinding *historyStagingRetentionBinding
		if historyCfg.Dataset == SegmentDatasetStateDomainChange {
			if bound, present := historyStagingRetentionFor(dir); present {
				// Only the short publication/rebind phase excludes new snapshot
				// captures. The expensive merge build above admits readers.
				releasePublication, err := bound.publication.acquireWrite(ctx)
				if err != nil {
					return err
				}
				defer releasePublication()
				bound.mu.Lock()
				defer bound.mu.Unlock()
				if !bound.ready {
					return errors.New("snapshots: history staging cold dependencies not reconciled")
				}
				stagingBinding = bound
			}
		}
		if hook := testBeforeCompactionIntegrateHook; hook != nil {
			hook(dir)
		}
		prevStagingReady := false
		_, err := NewAggregator(dir).integrateWithPhysicalCheckCoordinatedAndSync(
			selection.fromTxNum,
			selection.toTxNum,
			refs,
			syncDir,
			stagingBinding != nil,
			func(current *Manifest) error {
				// Reject if a first-time staging binding appeared after our
				// pre-lock check so compaction never publishes unreconciled state.
				if historyCfg.Dataset == SegmentDatasetStateDomainChange && stagingBinding == nil && historyStagingColdRetentionActive(dir) {
					return errors.New("snapshots: history staging cold binding registered concurrently during compaction")
				}
				if err := validateHistoryCompactionTarget(manifest, current, historyCfg.Dataset, selection, refs); err != nil {
					return err
				}
				// Mark staging cold dependencies unready while holding
				// bound.mu -> manifestPublicationMu before manifest rename so
				// uncertain post-rename failures (or panics) fail closed;
				// definitive pre-rename failures restore prevStagingReady below.
				if stagingBinding != nil {
					prevStagingReady = stagingBinding.ready
					stagingBinding.setReadyLocked(false)
				}
				return nil
			},
			func(mergedManifest *Manifest) error {
				manifestPublished = true
				// Drop only performance hints after publication, independently of GC/rebind.
				if sharedCosts != nil {
					sharedCosts.forgetRetired(selection.candidates)
				}
				if stagingBinding != nil {
					if err := reconcileHistoryStagingColdDependencies(ctx, dir, mergedManifest, stagingBinding.manager); err != nil {
						return fmt.Errorf("snapshots: merged manifest published but staging cold rebind pending: %w", err)
					}
					ready, isoErr := stagingBinding.verifyReadyForManifest(ctx, mergedManifest)
					if isoErr != nil || !ready {
						stagingBinding.setReadyLocked(false)
						if isoErr != nil {
							return fmt.Errorf("snapshots: merged manifest failed staging readiness verification: %w", isoErr)
						}
						return errors.New("snapshots: merged manifest lost reset cold isolation")
					}
					stagingBinding.setReadyLocked(true)
				}
				return nil
			},
		)
		if err != nil {
			if stagingBinding != nil && prevStagingReady && !manifestPublished && !isManifestPostRenameSyncError(err) {
				stagingBinding.setReadyLocked(prevStagingReady)
			}
			return err
		}
		return nil
	}(); err != nil {
		if !manifestPublished && !isManifestPostRenameSyncError(err) {
			created := pendingOutputScopeFromContext(ctx).ReleaseForCleanup()
			reclaimUnreferencedBuiltOutputs(dir, manifest, created...)
		} else {
			releasePending()
		}
		return HistoryCompactionResult{}, err
	}

	result := HistoryCompactionResult{
		Merged:            true,
		MergePasses:       1,
		Dataset:           historyCfg.Dataset,
		FromTxNum:         selection.fromTxNum,
		ToTxNum:           selection.toTxNum,
		AggregationSteps:  selection.aggregationSteps,
		SegmentsMerged:    len(selection.candidates),
		Segments:          refs,
		InputBytes:        selection.inputBytes,
		InputLogicalBytes: selection.inputLogicalBytes,
		InputRecords:      selection.inputRecords,
		InputSources:      uint64(len(selection.candidates)),
	}
	outer.setPhase(historyCompactionOuterCleanup)
	if cfg.DeleteObsolete {
		if err := deleteObsoleteHistoryCompactionFilesWithSync(dir, selection.candidates, refs, syncDir); err != nil {
			return result, err
		}
	}
	return result, nil
}

func selectHistoryCompactionRun(manifest *Manifest, cfg DomainCfg, maxSteps uint64) (historyCompactionSelection, bool) {
	return selectHistoryCompactionRunAtLeast(manifest, cfg, 2, maxSteps)
}

func selectHistoryCompactionRunAtLeast(manifest *Manifest, cfg DomainCfg, minSteps, maxSteps uint64) (historyCompactionSelection, bool) {
	if manifest == nil {
		return historyCompactionSelection{}, false
	}
	candidates := historyCompactionCandidates(manifest, cfg)
	return selectHistoryCompactionCandidatesRunAtLeast(candidates, minSteps, maxSteps)
}

func selectHistoryCompactionCandidatesRunAtLeast(candidates []historyCompactionCandidate, minSteps, maxSteps uint64) (historyCompactionSelection, bool) {
	return selectHistoryCompactionCandidatesRunBounded(candidates, minSteps, maxSteps, 0)
}

func selectHistoryCompactionCandidatesRunBounded(candidates []historyCompactionCandidate, minSteps, maxSteps, maxSources uint64) (historyCompactionSelection, bool) {
	if len(candidates) < 2 {
		return historyCompactionSelection{}, false
	}
	if maxSteps == 0 {
		maxSteps = defaultCompactionMaxSteps
	}
	if minSteps < 2 {
		minSteps = 2
	}
	if minSteps > maxSteps {
		minSteps = maxSteps
	}

	// Erigon merges the earliest maximally aligned power-of-two step range and
	// caps immutable files at stepsInFrozenFile. Transaction density varies per
	// TRON block, so the manifest carries logical aggregation steps rather than
	// pretending that a block batch is a fixed transaction-number span.
	for runStart := 0; runStart < len(candidates); {
		runEnd := runStart + 1
		for runEnd < len(candidates) && historySegmentsAreContiguous(candidates[runEnd-1].history, candidates[runEnd].history) {
			runEnd++
		}
		run := candidates[runStart:runEnd]
		if selection, ok := selectAlignedHistoryCompactionRunBounded(run, minSteps, maxSteps, maxSources); ok {
			return selection, true
		}
		if selection, ok := selectIrregularHistoryCompactionRunAtLeast(run, minSteps, maxSteps); ok {
			if maxSources == 0 || uint64(len(selection.candidates)) <= maxSources {
				return selection, true
			}
		}
		runStart = runEnd
	}
	return historyCompactionSelection{}, false
}

func isPowerOfTwoSteps(v uint64) bool {
	return v > 0 && (v&(v-1)) == 0
}

// selectIrregularHistoryCompactionRunAtLeast recovers contiguous runs whose
// BusyLeafOnly merges produced non-power-of-two step counts (e.g. 3, 5, 6, 7, 9)
// that break strict binary boundary alignment in selectAlignedHistoryCompactionRunAtLeast.
// Pure power-of-two catalogs never enter this fallback.
func selectIrregularHistoryCompactionRunAtLeast(candidates []historyCompactionCandidate, minSteps, maxSteps uint64) (historyCompactionSelection, bool) {
	if len(candidates) < 2 || maxSteps == 0 {
		return historyCompactionSelection{}, false
	}
	hasIrregular := false
	for _, c := range candidates {
		if !isPowerOfTwoSteps(c.history.effectiveAggregationSteps()) {
			hasIrregular = true
			break
		}
	}
	if !hasIrregular {
		return historyCompactionSelection{}, false
	}
	for start := 0; start < len(candidates)-1; start++ {
		var sum uint64
		end := start
		for end < len(candidates) && end-start < irregularCompactionMaxSources {
			steps := candidates[end].history.effectiveAggregationSteps()
			if steps > maxSteps-sum {
				break
			}
			sum += steps
			end++
		}
		if end-start >= 2 && sum >= minSteps {
			selected := append([]historyCompactionCandidate(nil), candidates[start:end]...)
			return historyCompactionSelection{
				candidates:       selected,
				fromTxNum:        selected[0].history.FromTxNum,
				toTxNum:          selected[len(selected)-1].history.ToTxNum,
				aggregationSteps: sum,
			}, true
		}
	}
	return historyCompactionSelection{}, false
}

// selectBudgetedCoarseHistoryCompactionRun applies Stage-2 coarse compaction
// with explicit byte/record/source safety bounds. When the earliest aligned
// selection fits within budget it is used unchanged; when a pair of already-large
// segments exceeds the safety budget, selection shrinks or advances past that
// boundary instead of deadlocking compaction of smaller trailing segments.
func selectBudgetedCoarseHistoryCompactionRun(
	ctx context.Context,
	candidates []historyCompactionCandidate,
	minSteps, maxSteps uint64,
	cfg CompactionConfig,
	readCost func(historyCompactionCandidate) (historyCompactionInputCost, error),
) (historyCompactionSelection, bool, error) {
	if err := contextError(ctx); err != nil {
		return historyCompactionSelection{}, false, err
	}
	if len(candidates) < 2 {
		return historyCompactionSelection{}, false, nil
	}
	if maxSteps == 0 {
		maxSteps = defaultCompactionMaxSteps
	}
	if minSteps < 2 {
		minSteps = 2
	}
	if minSteps > maxSteps {
		minSteps = maxSteps
	}
	measure := func(sel historyCompactionSelection) (historyCompactionSelection, bool, error) {
		if cfg.MaxSources > 0 && uint64(len(sel.candidates)) > cfg.MaxSources {
			return historyCompactionSelection{}, false, nil
		}
		if cfg.MaxInputBytes > 0 {
			var manifestBytes uint64
			for _, c := range sel.candidates {
				b := candidateManifestBytes(c)
				if b > cfg.MaxInputBytes-manifestBytes {
					return historyCompactionSelection{}, false, nil
				}
				manifestBytes += b
			}
		}
		var totalBytes, totalLogical, totalRecords uint64
		for _, c := range sel.candidates {
			if err := contextError(ctx); err != nil {
				return historyCompactionSelection{}, false, err
			}
			cost, err := readCost(c)
			if err != nil {
				return historyCompactionSelection{}, false, err
			}
			if cost.bytes > math.MaxUint64-totalBytes || cost.logicalBytes > math.MaxUint64-totalLogical || cost.records > math.MaxUint64-totalRecords {
				return historyCompactionSelection{}, false, nil
			}
			totalBytes += cost.bytes
			totalLogical += cost.logicalBytes
			totalRecords += cost.records
			if !historyCompactionWithinBudget(cfg, totalBytes, totalLogical, totalRecords, uint64(len(sel.candidates))) {
				return historyCompactionSelection{}, false, nil
			}
		}
		sel.inputBytes = totalBytes
		sel.inputLogicalBytes = totalLogical
		sel.inputRecords = totalRecords
		return sel, true, nil
	}

	selectAlignedBudgeted := func(slice []historyCompactionCandidate) (historyCompactionSelection, bool, error) {
		for offset := 0; offset < len(slice)-1; {
			primary, ok := selectHistoryCompactionCandidatesRunBounded(slice[offset:], minSteps, maxSteps, cfg.MaxSources)
			if !ok {
				break
			}
			if measured, fits, err := measure(primary); err != nil {
				return historyCompactionSelection{}, false, err
			} else if fits {
				return measured, true, nil
			}
			if len(primary.candidates) > 2 && primary.aggregationSteps > minSteps {
				for subMax := primary.aggregationSteps / 2; subMax >= minSteps; subMax /= 2 {
					sub, subOK := selectHistoryCompactionCandidatesRunBounded(primary.candidates, minSteps, subMax, cfg.MaxSources)
					if !subOK {
						break
					}
					if measured, fits, err := measure(sub); err != nil {
						return historyCompactionSelection{}, false, err
					} else if fits {
						return measured, true, nil
					}
					if subMax == minSteps {
						break
					}
				}
			}
			// Locate primary's span in slice[offset:] and advance past it so
			// later smaller runs can still compact cleanly under Erigon alignment.
			firstPath := primary.candidates[0].history.Path
			lastPath := primary.candidates[len(primary.candidates)-1].history.Path
			endIdx := -1
			for i := offset; i < len(slice); i++ {
				if slice[i].history.Path == lastPath {
					endIdx = i + 1
					break
				}
			}
			if endIdx <= offset {
				// Fallback safety: advance past firstPath.
				advanced := false
				for i := offset; i < len(slice); i++ {
					if slice[i].history.Path == firstPath {
						offset = i + 1
						advanced = true
						break
					}
				}
				if !advanced {
					break
				}
				continue
			}
			offset = endIdx
		}
		return historyCompactionSelection{}, false, nil
	}

	// Under a heavy step=1 backlog, prioritize draining contiguous pure-step=1
	// power-of-two runs before re-compacting already-merged step >= 2 segments
	// (e.g. 64+64 -> 128). Once step=1 drops below the threshold (or no pure
	// step=1 run fits the budget), resume normal oldest-first alignment.
	step1Count := 0
	for _, c := range candidates {
		if c.history.effectiveAggregationSteps() == 1 {
			step1Count++
		}
	}
	if step1Count >= idleStep1BacklogPriorityThreshold {
		for runStart := 0; runStart < len(candidates); {
			if candidates[runStart].history.effectiveAggregationSteps() != 1 {
				runStart++
				continue
			}
			runEnd := runStart + 1
			for runEnd < len(candidates) &&
				candidates[runEnd].history.effectiveAggregationSteps() == 1 &&
				historySegmentsAreContiguous(candidates[runEnd-1].history, candidates[runEnd].history) {
				runEnd++
			}
			if runEnd-runStart >= 2 {
				if sel, ok, err := selectAlignedBudgeted(candidates[runStart:runEnd]); err != nil || ok {
					return sel, ok, err
				}
			}
			runStart = runEnd
		}
	}

	// Try aligned/irregular selection (bounded by cfg.MaxSources so
	// step=1 catalogs pick a clean power-of-two run immediately instead of
	// probing oversized spans across the entire manifest). If the selected run
	// exceeds byte/record caps, bisect its power-of-two step cap before treating
	// an oversized boundary as frozen and advancing past it.
	if sel, ok, err := selectAlignedBudgeted(candidates); err != nil || ok {
		return sel, ok, err
	}

	// Secondary fallback: if an irregular/budget-clipped run still exists where
	// every segment is below half the byte/record cap, take the earliest fitting
	// contiguous prefix of >= 2 segments without dragging in an already-giant file.
	for runStart := 0; runStart < len(candidates); {
		runEnd := runStart + 1
		for runEnd < len(candidates) && historySegmentsAreContiguous(candidates[runEnd-1].history, candidates[runEnd].history) {
			runEnd++
		}
		run := candidates[runStart:runEnd]
		for start := 0; start < len(run)-1; start++ {
			var sumSteps, totalBytes, totalLogical, totalRecords uint64
			end := start
			for end < len(run) {
				if err := contextError(ctx); err != nil {
					return historyCompactionSelection{}, false, err
				}
				steps := run[end].history.effectiveAggregationSteps()
				if steps > maxSteps-sumSteps {
					break
				}
				cost, err := readCost(run[end])
				if err != nil {
					return historyCompactionSelection{}, false, err
				}
				// Never drag an already-large (>= half budget) segment into a
				// fallback prefix merge.
				if (cfg.MaxInputBytes > 0 && cost.bytes >= cfg.MaxInputBytes/2) ||
					(cfg.MaxInputRecords > 0 && cost.records >= cfg.MaxInputRecords/2) {
					break
				}
				if cost.bytes > math.MaxUint64-totalBytes || cost.logicalBytes > math.MaxUint64-totalLogical || cost.records > math.MaxUint64-totalRecords {
					break
				}
				if !historyCompactionWithinBudget(cfg, totalBytes+cost.bytes, totalLogical+cost.logicalBytes, totalRecords+cost.records, uint64(end-start+1)) {
					break
				}
				sumSteps += steps
				totalBytes += cost.bytes
				totalLogical += cost.logicalBytes
				totalRecords += cost.records
				end++
			}
			if end-start >= 2 && sumSteps >= minSteps {
				selected := append([]historyCompactionCandidate(nil), run[start:end]...)
				return historyCompactionSelection{
					candidates:        selected,
					fromTxNum:         selected[0].history.FromTxNum,
					toTxNum:           selected[len(selected)-1].history.ToTxNum,
					aggregationSteps:  sumSteps,
					inputBytes:        totalBytes,
					inputLogicalBytes: totalLogical,
					inputRecords:      totalRecords,
				}, true, nil
			}
		}
		runStart = runEnd
	}
	return historyCompactionSelection{}, false, nil
}

func selectAlignedHistoryCompactionRun(candidates []historyCompactionCandidate, maxSteps uint64) (historyCompactionSelection, bool) {
	return selectAlignedHistoryCompactionRunAtLeast(candidates, 2, maxSteps)
}

func selectAlignedHistoryCompactionRunAtLeast(candidates []historyCompactionCandidate, minSteps, maxSteps uint64) (historyCompactionSelection, bool) {
	return selectAlignedHistoryCompactionRunBounded(candidates, minSteps, maxSteps, 0)
}

func selectAlignedHistoryCompactionRunBounded(candidates []historyCompactionCandidate, minSteps, maxSteps, maxSources uint64) (historyCompactionSelection, bool) {
	if len(candidates) < 2 || maxSteps == 0 {
		return historyCompactionSelection{}, false
	}
	boundary := map[uint64]int{0: 0}
	var logicalEnd uint64
	bestStart, bestEnd := -1, -1
	var bestLogicalStart, bestSteps uint64
	for i, candidate := range candidates {
		steps := candidate.history.effectiveAggregationSteps()
		if steps > math.MaxUint64-logicalEnd {
			break
		}
		logicalEnd += steps
		span := logicalEnd & (^logicalEnd + 1) // rightmost set bit
		if span > maxSteps {
			span = maxSteps
		}
		for span >= minSteps {
			logicalStart := logicalEnd - span
			if start, aligned := boundary[logicalStart]; aligned && i+1-start >= 2 {
				if maxSources == 0 || uint64(i+1-start) <= maxSources {
					// Match Erigon's earliest-first rule while allowing a later endpoint
					// with the same start to widen and absorb an inner candidate.
					if bestStart < 0 || logicalStart <= bestLogicalStart {
						bestStart, bestEnd = start, i+1
						bestLogicalStart, bestSteps = logicalStart, span
					}
					break
				}
			}
			if maxSources == 0 {
				break
			}
			span >>= 1
		}
		boundary[logicalEnd] = i + 1
		if bestStart == 0 && (logicalEnd >= maxSteps || (maxSources > 0 && uint64(i+1) >= maxSources)) {
			break
		}
	}
	if bestStart < 0 {
		return historyCompactionSelection{}, false
	}
	selected := append([]historyCompactionCandidate(nil), candidates[bestStart:bestEnd]...)
	return historyCompactionSelection{
		candidates:       selected,
		fromTxNum:        selected[0].history.FromTxNum,
		toTxNum:          selected[len(selected)-1].history.ToTxNum,
		aggregationSteps: bestSteps,
	}, true
}

func historyCompactionCandidates(manifest *Manifest, cfg DomainCfg) []historyCompactionCandidate {
	// This local view never escapes or indexes an externally mutable object in
	// place. One path index replaces two catalog scans per history segment.
	manifest = manifestLookupView(manifest)
	out := make([]historyCompactionCandidate, 0)
	for _, ref := range manifest.Segments {
		if ref.normalizedDataset() != cfg.Dataset || ref.Kind != SegmentHistory || !cfg.IsHistoryBinarySegmentPath(ref.Path) {
			continue
		}
		var companions []SegmentRef
		if cfg.HasHistoryInvertedIndex {
			idxRef, ok := cfg.HistoryIndexRef(manifest, ref)
			if !ok {
				continue
			}
			companions = append(companions, idxRef)
		}
		if cfg.HasHistoryAccessor {
			accessorRef, ok := cfg.HistoryAccessorRef(manifest, ref)
			if !ok {
				continue
			}
			companions = append(companions, accessorRef)
		}
		out = append(out, historyCompactionCandidate{
			history:    ref,
			companions: companions,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].history.FromTxNum != out[j].history.FromTxNum {
			return out[i].history.FromTxNum < out[j].history.FromTxNum
		}
		if out[i].history.ToTxNum != out[j].history.ToTxNum {
			return out[i].history.ToTxNum < out[j].history.ToTxNum
		}
		return out[i].history.Path < out[j].history.Path
	})
	return out
}

func historySegmentsAreContiguous(prev, next SegmentRef) bool {
	return prev.ToTxNum != math.MaxUint64 && next.FromTxNum == prev.ToTxNum+1
}

func deleteObsoleteHistoryCompactionFiles(dir string, candidates []historyCompactionCandidate, newRefs []SegmentRef) error {
	return deleteObsoleteHistoryCompactionFilesWithSync(dir, candidates, newRefs, syncSnapshotDir)
}

func deleteObsoleteHistoryCompactionFilesWithSync(dir string, candidates []historyCompactionCandidate, newRefs []SegmentRef, syncDir func(string) error) error {
	if syncDir == nil {
		syncDir = syncSnapshotDir
	}
	binding, staging := historyStagingRetentionFor(dir)
	if staging {
		binding.mu.Lock()
		defer binding.mu.Unlock()
		if !binding.ready {
			return nil
		}
	}
	release, ok := tryHistoryRetirement()
	if !ok {
		return nil // retired metadata retains the files for a later GC pass
	}
	defer release()
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return err
	}
	if !staging && historyStagingColdRetentionActive(canonRoot) {
		return nil
	}
	rootInfo, rootErr := os.Lstat(canonRoot)
	if rootErr != nil {
		return rootErr
	}
	if !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("snapshots: snapshot root %q is not a physical directory", canonRoot)
	}
	manifestInfoBefore, me := os.Lstat(filepath.Join(canonRoot, ManifestFile))
	if me != nil {
		return me
	}
	manifestBeforeFP := snapshotFileFingerprint(manifestInfoBefore)
	manifest, err := loadProductionManifestReadOnly(canonRoot)
	if err != nil {
		return err
	}
	// Capture candidate physical paths and original fingerprints BEFORE syncDir
	// so a same-size replacement or external tier symlink redirect occurring
	// during syncDir cannot be adopted as the deletion target.
	type preSyncTarget struct {
		normRel  string
		physPath string
		fp       verifiedSnapshotFileFingerprint
		exists   bool
	}
	preSyncTargets := make(map[string]preSyncTarget, len(candidates)*3)
	for _, candidate := range candidates {
		for _, ref := range append([]SegmentRef{candidate.history}, candidate.companions...) {
			if ref.Path == "" {
				continue
			}
			if _, seen := preSyncTargets[ref.Path]; seen {
				continue
			}
			normRel, _, physPath, pathErr := resolveValidatedSnapshotPath(canonRoot, ref.Path)
			if pathErr != nil {
				return fmt.Errorf("snapshots: validate obsolete segment %q before sync: %w", ref.Path, pathErr)
			}
			info, statErr := os.Lstat(physPath)
			if os.IsNotExist(statErr) {
				preSyncTargets[ref.Path] = preSyncTarget{normRel: normRel, physPath: physPath, exists: false}
				continue
			}
			if statErr != nil {
				return fmt.Errorf("snapshots: stat obsolete segment %q before sync: %w", ref.Path, statErr)
			}
			if !info.Mode().IsRegular() || (ref.Size > 0 && uint64(info.Size()) != ref.Size) {
				preSyncTargets[ref.Path] = preSyncTarget{normRel: normRel, physPath: physPath, exists: false}
				continue
			}
			preSyncTargets[ref.Path] = preSyncTarget{
				normRel:  normRel,
				physPath: physPath,
				fp:       snapshotFileFingerprint(info),
				exists:   true,
			}
		}
	}

	if err := syncDir(canonRoot); err != nil {
		return err
	}
	if err := syncPublishedSnapshotManifestsDir(canonRoot); err != nil {
		return fmt.Errorf("snapshots: sync published manifests before compaction cleanup: %w", err)
	}
	if curCanon, rErr := resolveSnapshotRootStrict(dir); rErr != nil || curCanon != canonRoot {
		return nil
	}
	if curRoot, rErr := os.Lstat(canonRoot); rErr != nil || !curRoot.IsDir() || curRoot.Mode()&os.ModeSymlink != 0 || !os.SameFile(rootInfo, curRoot) {
		return nil
	}
	if manifestInfoAfter, mErr := os.Lstat(filepath.Join(canonRoot, ManifestFile)); mErr != nil || !snapshotFileIdentityMatches(manifestBeforeFP, snapshotFileFingerprint(manifestInfoAfter)) {
		return nil
	}
	if hasPendingSnapshotBuild(canonRoot) {
		return nil
	}
	keep := make(map[string]struct{}, len(manifest.Segments)+len(newRefs))
	keepPhys := make(map[string]struct{}, len(manifest.Segments)+len(newRefs))
	keepByBase := make(map[string][]os.FileInfo, len(manifest.Segments)+len(newRefs))
	keepDirCache := make(map[string]string, 8)
	var allBindings []protectedManifestDirBinding
	addKeep := func(ref SegmentRef) error {
		if ref.Path == "" {
			return nil
		}
		keep[ref.Path] = struct{}{}
		phys, leafInfo, physErr := resolveRefPhysicalPathStrictCachedWithInfo(canonRoot, ref.Path, keepDirCache, &allBindings)
		if physErr != nil {
			return fmt.Errorf("snapshots: resolve active segment %q before compaction cleanup: %w", ref.Path, physErr)
		}
		keepPhys[phys] = struct{}{}
		if leafInfo != nil {
			base := protectedManifestBaseKey(ref.Path)
			keepByBase[base] = append(keepByBase[base], leafInfo)
		}
		return nil
	}
	for _, ref := range manifest.Segments {
		if err := addKeep(ref); err != nil {
			return err
		}
	}
	for _, ref := range newRefs {
		if err := addKeep(ref); err != nil {
			return err
		}
	}
	// A published immutable manifest is an active downloader lease even after
	// the live manifest has retired its input segments. Compaction may unlink
	// only files that are absent from every retained catalog generation; the
	// regular retired-file pass reclaims them after the lease grace expires.
	published, err := LoadPublishedSnapshotManifests(canonRoot)
	if err != nil {
		return fmt.Errorf("snapshots: load published manifest leases before compaction cleanup: %w", err)
	}
	for _, generation := range published {
		for _, ref := range generation.Manifest.Segments {
			if err := addKeep(ref); err != nil {
				return err
			}
		}
	}
	var retiredIDs map[string][32]byte
	var stateHistoryPhysIDs map[string][][32]byte
	var stateHistoryPhysUnknown map[string]bool
	if staging {
		retiredIDs, _, err = retiredHistoryStagingTrios(manifest)
		if err != nil {
			return err
		}
		stateHistoryPhysIDs = make(map[string][][32]byte)
		stateHistoryPhysUnknown = make(map[string]bool)
		for _, ref := range manifest.Retired {
			if ref.NormalizedDataset() == SegmentDatasetStateDomainChange && (ref.Kind == SegmentHistory || ref.Kind == SegmentInverted || ref.Kind == SegmentAccessor) {
				phys, physErr := resolveRefPhysicalPathStrictCached(canonRoot, ref.Path, keepDirCache, &allBindings)
				if physErr != nil {
					return fmt.Errorf("snapshots: resolve retired staged segment %q before compaction cleanup: %w", ref.Path, physErr)
				}
				if id, known := retiredIDs[ref.Path]; known {
					dup := false
					for _, existing := range stateHistoryPhysIDs[phys] {
						if existing == id {
							dup = true
							break
						}
					}
					if !dup {
						stateHistoryPhysIDs[phys] = append(stateHistoryPhysIDs[phys], id)
					}
				} else {
					stateHistoryPhysUnknown[phys] = true
				}
			}
		}
	}
	deletedDirs := make(map[string]struct{})
	deletedDirInfos := make(map[string]os.FileInfo)
	recordDeletedDirs := func(normRel, physPath string) {
		physDir := filepath.Clean(filepath.Dir(physPath))
		logDir := filepath.Clean(filepath.Dir(filepath.Join(canonRoot, filepath.FromSlash(normRel))))
		for _, d := range []string{physDir, logDir} {
			deletedDirs[d] = struct{}{}
			if _, ok := deletedDirInfos[d]; !ok {
				if st, stErr := os.Lstat(d); stErr == nil && st.IsDir() && st.Mode()&os.ModeSymlink == 0 {
					deletedDirInfos[d] = st
				}
			}
		}
	}
	verifyBeforeRemove := func(relPath, normRel, wantPhys string, wantFP verifiedSnapshotFileFingerprint) bool {
		if hook := testAfterEvictBeforeRemoveHook; hook != nil {
			hook(canonRoot, normRel, wantPhys)
		}
		if curCanon, rErr := resolveSnapshotRootStrict(dir); rErr != nil || curCanon != canonRoot {
			return false
		}
		if curRoot, rErr := os.Lstat(canonRoot); rErr != nil || !curRoot.IsDir() || curRoot.Mode()&os.ModeSymlink != 0 || !os.SameFile(rootInfo, curRoot) {
			return false
		}
		if curManifest, mErr := os.Lstat(filepath.Join(canonRoot, ManifestFile)); mErr != nil || !snapshotFileIdentityMatches(manifestBeforeFP, snapshotFileFingerprint(curManifest)) {
			return false
		}
		dirsOK, dirErr := verifySnapshotDirBindings(canonRoot, allBindings)
		if dirErr != nil || !dirsOK {
			return false
		}
		_, _, curPhys, pathErr := resolveValidatedSnapshotPath(canonRoot, relPath)
		if pathErr != nil || curPhys != wantPhys {
			return false
		}
		curInfo, statErr := os.Lstat(wantPhys)
		if statErr != nil || !curInfo.Mode().IsRegular() {
			return false
		}
		if fileInfoMatchesAny(curInfo, keepByBase[protectedManifestBaseKey(normRel)]) {
			return false
		}
		return snapshotFileIdentityMatches(wantFP, snapshotFileFingerprint(curInfo))
	}
	var loopErr error
	for _, candidate := range candidates {
		if loopErr != nil {
			break
		}
		for _, ref := range append([]SegmentRef{candidate.history}, candidate.companions...) {
			if ref.Path == "" {
				continue
			}
			if _, ok := keep[ref.Path]; ok {
				continue
			}
			pre, hasPre := preSyncTargets[ref.Path]
			if !hasPre || !pre.exists {
				continue
			}
			normRel, _, physPath, pathErr := resolveValidatedSnapshotPath(canonRoot, ref.Path)
			if pathErr != nil {
				loopErr = fmt.Errorf("snapshots: validate obsolete segment %q before remove: %w", ref.Path, pathErr)
				break
			}
			if physPath != pre.physPath {
				continue
			}
			if _, ok := keepPhys[physPath]; ok {
				continue
			}
			afterSyncInfo, statErr := os.Lstat(physPath)
			if os.IsNotExist(statErr) {
				continue
			}
			if statErr != nil {
				loopErr = fmt.Errorf("snapshots: stat obsolete segment %q before remove: %w", ref.Path, statErr)
				break
			}
			if !afterSyncInfo.Mode().IsRegular() || (ref.Size > 0 && uint64(afterSyncInfo.Size()) != ref.Size) {
				continue
			}
			if !snapshotFileIdentityMatches(pre.fp, snapshotFileFingerprint(afterSyncInfo)) {
				continue
			}
			if fileInfoMatchesAny(afterSyncInfo, keepByBase[protectedManifestBaseKey(normRel)]) {
				continue
			}
			beforeFP := pre.fp
			if err := func() error {
				endDelete, canDelete := beginPendingOutputDelete(canonRoot, normRel)
				if !canDelete {
					return nil
				}
				defer endDelete()
				if staging && (ref.NormalizedDataset() == SegmentDatasetStateDomainChange || len(stateHistoryPhysIDs[physPath]) > 0 || stateHistoryPhysUnknown[physPath]) {
					if stateHistoryPhysUnknown[physPath] {
						return nil
					}
					ids := append([][32]byte(nil), stateHistoryPhysIDs[physPath]...)
					if ref.NormalizedDataset() == SegmentDatasetStateDomainChange {
						id, known := retiredIDs[ref.Path]
						if !known {
							return nil
						}
						dup := false
						for _, existing := range ids {
							if existing == id {
								dup = true
								break
							}
						}
						if !dup {
							ids = append(ids, id)
						}
					}
					if len(ids) == 0 {
						return nil
					}
					var unlinked bool
					removed, err := withColdGCLeases(binding.manager, ids, func() error {
						finishEvict := beginEvictImmutableReadCachesForPath(canonRoot, normRel)
						defer finishEvict()
						if !verifyBeforeRemove(ref.Path, normRel, physPath, beforeFP) {
							return nil
						}
						recordDeletedDirs(normRel, physPath)
						if err := os.Remove(physPath); err != nil {
							if os.IsNotExist(err) {
								return nil
							}
							return err
						}
						unlinked = true
						return nil
					})
					if err != nil {
						return fmt.Errorf("snapshots: remove obsolete segment %q: %w", ref.Path, err)
					}
					if removed && unlinked {
						recordDeletedDirs(normRel, physPath)
					}
					return nil
				}
				finishEvict := beginEvictImmutableReadCachesForPath(canonRoot, normRel)
				defer finishEvict()
				if !verifyBeforeRemove(ref.Path, normRel, physPath, beforeFP) {
					return nil
				}
				recordDeletedDirs(normRel, physPath)
				if err := os.Remove(physPath); err != nil {
					if os.IsNotExist(err) {
						return nil
					}
					return fmt.Errorf("snapshots: remove obsolete segment %q: %w", ref.Path, err)
				}
				return nil
			}(); err != nil {
				loopErr = err
				break
			}
		}
	}
	if _, syncErr := flushDeletedDirsWithSyncTracking(canonRoot, deletedDirs, deletedDirInfos, syncDir); syncErr != nil {
		wrappedSync := fmt.Errorf("snapshots: sync compaction cleanup directory: %w", syncErr)
		if loopErr != nil {
			return errors.Join(loopErr, wrappedSync)
		}
		return wrappedSync
	}
	return loopErr
}

func nonZeroSegmentRefs(refs ...SegmentRef) []SegmentRef {
	out := make([]SegmentRef, 0, len(refs))
	for _, ref := range refs {
		if ref.Kind != "" || ref.Path != "" || ref.Dataset != "" {
			out = append(out, ref)
		}
	}
	return out
}

func normalizedCompactionSegmentKey(ref SegmentRef) SegmentRef {
	ref.Dataset = ref.normalizedDataset()
	return ref
}

// validateHistoryCompactionTarget verifies under manifestPublicationMu that
// every selected history trio is still active in current, the staging reset
// epoch and chain identity have not drifted, and no concurrent wider or
// overlapping replacement of the target kinds exists in [fromTxNum, toTxNum].
func validateHistoryCompactionTarget(baseManifest, current *Manifest, dataset SegmentDataset, selection historyCompactionSelection, replacementRefs []SegmentRef) error {
	if current == nil {
		return errors.New("snapshots: history compaction target manifest disappeared before publication")
	}
	if baseManifest != nil {
		if current.HistoryStagingResetEpoch != baseManifest.HistoryStagingResetEpoch {
			return fmt.Errorf("snapshots: history compaction staging reset epoch changed concurrently (%d -> %d)", baseManifest.HistoryStagingResetEpoch, current.HistoryStagingResetEpoch)
		}
		if baseManifest.Chain != nil {
			if current.Chain == nil {
				return errors.New("snapshots: history compaction chain identity cleared concurrently")
			}
			want := *baseManifest.Chain
			got := *current.Chain
			normalizeChainIdentity(&want)
			normalizeChainIdentity(&got)
			if want != got {
				return fmt.Errorf("snapshots: history compaction chain identity changed concurrently at generation %d", current.Generation)
			}
		}
	}
	activeSet := make(map[SegmentRef]struct{}, len(current.Segments))
	for _, ref := range current.Segments {
		activeSet[normalizedCompactionSegmentKey(ref)] = struct{}{}
	}
	selectedSet := make(map[SegmentRef]struct{}, len(selection.candidates)*3)
	replacedKinds := map[SegmentKind]struct{}{SegmentHistory: {}}
	for _, ref := range replacementRefs {
		if ref.Kind != "" {
			replacedKinds[ref.Kind] = struct{}{}
		}
	}
	for _, candidate := range selection.candidates {
		hKey := normalizedCompactionSegmentKey(candidate.history)
		if _, ok := activeSet[hKey]; !ok {
			return fmt.Errorf("snapshots: history compaction source %q [%d,%d] no longer active at manifest generation %d",
				candidate.history.Path, candidate.history.FromTxNum, candidate.history.ToTxNum, current.Generation)
		}
		selectedSet[hKey] = struct{}{}
		replacedKinds[hKey.Kind] = struct{}{}
		for _, comp := range candidate.companions {
			cKey := normalizedCompactionSegmentKey(comp)
			if _, ok := activeSet[cKey]; !ok {
				return fmt.Errorf("snapshots: history compaction companion %q [%d,%d] no longer active at manifest generation %d",
					comp.Path, comp.FromTxNum, comp.ToTxNum, current.Generation)
			}
			selectedSet[cKey] = struct{}{}
			replacedKinds[cKey.Kind] = struct{}{}
		}
	}
	targetDataset := dataset
	if targetDataset == "" {
		targetDataset = SegmentDatasetStateDomainChange
	}
	for _, ref := range current.Segments {
		if ref.normalizedDataset() != targetDataset {
			continue
		}
		if _, isTargetKind := replacedKinds[ref.Kind]; !isTargetKind {
			continue
		}
		if ref.FromTxNum <= selection.toTxNum && ref.ToTxNum >= selection.fromTxNum {
			if _, selected := selectedSet[normalizedCompactionSegmentKey(ref)]; !selected {
				return fmt.Errorf("snapshots: active history segment %q [%d,%d] overlaps compaction range [%d,%d] concurrently at manifest generation %d",
					ref.Path, ref.FromTxNum, ref.ToTxNum, selection.fromTxNum, selection.toTxNum, current.Generation)
			}
		}
	}
	return nil
}
