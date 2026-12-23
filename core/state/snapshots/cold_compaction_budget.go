package snapshots

import (
	"context"
	"errors"
	"math"
	"os"
	"runtime"
	"sort"
	"time"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/maintenance"
)

const (
	busyHistoryCompactionInputBytes          = uint64(256 << 20)
	busyHistoryCompactionLogicalBytes        = uint64(1024 << 20)
	busyHistoryCompactionInputRecords        = uint64(8_000_000)
	busyHistoryCompactionSources             = uint64(16)
	busyHistoryCompactionSourceWorkers       = 2
	busyHistoryCompactionNoCandidateRetry    = 30 * time.Second
	idleHistoryCompactionMaxInputBytes       = uint64(4 << 30)
	idleHistoryCompactionMaxInputRecords     = uint64(128_000_000)
	idleHistoryCompactionMaxSources          = uint64(64)
	idleHistoryCompactionSourceWorkers       = 6
	idleHistoryCompactionCompressionWorkers  = 6
	idleHeavyStep1BacklogThreshold           = 1024
	idleHeavyStep1BacklogMaxPasses           = uint64(2)
	idleHistoryCompactionBurstCooldown       = time.Second
	busyEventLogCompactionMaxSourceMainBytes = uint64(128 << 20)
	idleEventLogCompactionMaxSourceSegments  = 256
	idleEventLogCompactionMaxSourceMainBytes = uint64(512 << 20)
	eventLogCompactionFairShareInterval      = 1
	idleEventLogCompactionFairShareInterval  = 6
	routingCompactionFairShareInterval       = 1
	idleRoutingCompactionFairShareInterval   = 2
	heavyRoutingCompactionFairShareInterval  = 1
	heavyRoutingLightFairShareInterval       = 1
)

// Protected by Runner.passMu. A merge recovery belongs to optional compaction,
// independently of the deadline for publishing and pruning new cold history.
type historyCompactionBudgetState struct {
	notBefore                      time.Time
	pending                        bool
	pendingAt                      time.Time
	inputCosts                     *historyCompactionCostCache
	outerMetrics                   *historyCompactionOuterMetrics
	routingRetiredCursor           retiredMetadataSweepCursor
	systemRouting                  systemRoutingRefreshState
	preferMetadata                 bool
	heavyRoutingTurn               int
	lightRoutingSinceHeavy         int
	nonEventCompactionTurns        int
	routingCompactionTurns         int
	heavyRoutingCompactionTurns    int
	eventLogCompactHintBlk         uint64
	eventLogCompactMaxToHint       uint64
	eventLogCompactIdleGen         uint64
	eventLogCompactLastBusy        bool
	sectionBloomCompactIdleGen     uint64
	historyCompactIdleGen          uint64
	accessorV12UpgradeIdleGen      uint64
	accessorV12Skipped             map[string]struct{}
	v12IndexPruneIdleGen           uint64
	v12IndexPruneSkipped           map[string]struct{}
	routingV2UpgradeIdleGen        uint64
	routingV2UpgradeSkipped        map[string]struct{}
	historyV7UpgradeIdleGen        uint64
	historyV7UpgradeSkipped        map[string]struct{}
	pendingEventLogRetiredTrim     []string
	pendingEventLogRetiredTrimRefs map[string]SegmentRef
}

// Consume one priority opportunity, never a history admission deadline. Without
// this handoff a three-second history recovery could win the shared gate before
// the pending merge on every wake. The caller skips one build opportunity and
// calls compactHistory under the same pass lock; that attempt either makes
// progress or clears/re-arms its own bounded deferral.
func (r *Runner) shouldPrioritizePendingCompaction(now time.Time) bool {
	if r == nil {
		return false
	}
	s := &r.compactionBudget
	if !r.throughputCatchup() {
		s.pending = false
		return false
	}
	if !s.pending || now.Before(s.pendingAt) || now.Before(s.notBefore) || !r.historyLoadPermitsMerge() {
		return false
	}
	s.pending = false
	return true
}

// This readiness hint uses only the already published manifest. No checksum,
// accessor header or compressed body read is allowed before the heavy lease.
// Waiting for the source target can leave a small record/logical-limited run
// pending briefly, but avoids prioritizing an empty merge for every two leaves.
func (r *Runner) hasPotentialBusyCompaction() (bool, error) {
	manifest, err := loadProductionManifestReadOnly(r.cfg.Dir)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	cfg, ok := DefaultDomainRegistry().Dataset(r.cfg.HistoryDataset)
	maxSources := busyHistoryCompactionSources
	if r.cfg.CompactMaxSteps > 0 {
		maxSources = min(maxSources, r.cfg.CompactMaxSteps)
	}
	if ok && maxSources >= 2 {
		var sources, bytes uint64
		var previous SegmentRef
		for _, candidate := range filterHistoryProofProtectedCandidates(r.cfg.Dir, historyCompactionCandidates(manifest, cfg)) {
			if candidate.history.effectiveAggregationSteps() != 1 {
				sources, bytes = 0, 0
				continue
			}
			if sources > 0 && !historySegmentsAreContiguous(previous, candidate.history) {
				sources, bytes = 0, 0
			}
			size := candidate.history.Size
			for _, companion := range candidate.companions {
				if companion.Size > math.MaxUint64-size {
					size = math.MaxUint64
					break
				}
				size += companion.Size
			}
			if size > busyHistoryCompactionInputBytes-bytes {
				if sources >= 2 {
					return true, nil
				}
				sources, bytes = 0, 0
			}
			if size > busyHistoryCompactionInputBytes {
				continue
			}
			sources++
			bytes += size
			previous = candidate.history
			if sources >= 2 && (sources >= maxSources || bytes == busyHistoryCompactionInputBytes) {
				return true, nil
			}
		}
	}
	return r.hasPotentialEventLogCompaction(manifest, true), nil
}

func hasPotentialIdleHistoryMerge(candidates []historyCompactionCandidate, maxSteps uint64, applyIdleCaps bool) bool {
	if len(candidates) < 2 {
		return false
	}
	if maxSteps == 0 {
		maxSteps = defaultCompactionMaxSteps
	}
	if !applyIdleCaps {
		_, ok := selectHistoryCompactionCandidatesRunAtLeast(candidates, 2, maxSteps)
		return ok
	}
	_, ok, _ := selectCoarseHistoryCompactionCore(
		context.Background(),
		candidates,
		2,
		maxSteps,
		CompactionConfig{
			MaxSteps:      maxSteps,
			MaxInputBytes: idleHistoryCompactionMaxInputBytes,
			MaxSources:    idleHistoryCompactionMaxSources,
		},
		nil,
		nil,
	)
	return ok
}

func hasPotentialIdleHistoryRouting(manifest *Manifest, now, systemNotBefore time.Time) bool {
	if manifest == nil {
		return false
	}
	var historyCount int
	var minHistoryFrom uint64 = ^uint64(0)
	var maxHistoryTo uint64
	var smallSeen, metaSeen, sysSeen, accSeen, storSeen, auxSeen bool
	var smallMaxTo, metaMaxTo, sysMaxTo, accMaxTo, storMaxTo, auxMaxTo uint64
	var metaMinFrom uint64 = ^uint64(0)
	var accMinFrom uint64 = ^uint64(0)
	var storMinFrom uint64 = ^uint64(0)
	var auxMinFrom uint64 = ^uint64(0)
	var metaShards [][2]uint64
	var accShards [][2]uint64
	var storShards [][2]uint64
	var auxShards [][2]uint64
	for _, ref := range manifest.Segments {
		if ref.normalizedDataset() != SegmentDatasetStateDomainChange {
			continue
		}
		switch ref.Kind {
		case SegmentHistory:
			historyCount++
			if ref.FromTxNum < minHistoryFrom {
				minHistoryFrom = ref.FromTxNum
			}
			if ref.ToTxNum > maxHistoryTo {
				maxHistoryTo = ref.ToTxNum
			}
		case SegmentSmallSystemHistoryRouting:
			smallSeen = true
			if ref.ToTxNum > smallMaxTo {
				smallMaxTo = ref.ToTxNum
			}
		case SegmentMetadataHistoryRouting:
			metaSeen = true
			if ref.FromTxNum < metaMinFrom {
				metaMinFrom = ref.FromTxNum
			}
			if ref.ToTxNum > metaMaxTo {
				metaMaxTo = ref.ToTxNum
			}
			metaShards = append(metaShards, [2]uint64{ref.FromTxNum, ref.ToTxNum})
		case SegmentSystemHistoryRouting:
			sysSeen = true
			if ref.ToTxNum > sysMaxTo {
				sysMaxTo = ref.ToTxNum
			}
		case SegmentAccountHistoryRouting:
			accSeen = true
			if ref.FromTxNum < accMinFrom {
				accMinFrom = ref.FromTxNum
			}
			if ref.ToTxNum > accMaxTo {
				accMaxTo = ref.ToTxNum
			}
			accShards = append(accShards, [2]uint64{ref.FromTxNum, ref.ToTxNum})
		case SegmentStorageHistoryRouting:
			storSeen = true
			if ref.FromTxNum < storMinFrom {
				storMinFrom = ref.FromTxNum
			}
			if ref.ToTxNum > storMaxTo {
				storMaxTo = ref.ToTxNum
			}
			storShards = append(storShards, [2]uint64{ref.FromTxNum, ref.ToTxNum})
		case SegmentAuxiliaryKVHistoryRouting:
			auxSeen = true
			if ref.FromTxNum < auxMinFrom {
				auxMinFrom = ref.FromTxNum
			}
			if ref.ToTxNum > auxMaxTo {
				auxMaxTo = ref.ToTxNum
			}
			auxShards = append(auxShards, [2]uint64{ref.FromTxNum, ref.ToTxNum})
		}
	}
	if historyCount == 0 {
		return false
	}
	familyPending := func(seen bool, maxTo uint64) bool {
		return (!seen && historyCount >= systemHistoryRoutingMaxNewSources) || (seen && maxTo < maxHistoryTo)
	}
	shardsHaveUncoveredGap := func(shards [][2]uint64) bool {
		if len(shards) <= 1 {
			return false
		}
		sort.Slice(shards, func(i, j int) bool { return shards[i][0] < shards[j][0] })
		for _, ref := range manifest.Segments {
			if ref.Kind != SegmentHistory || ref.normalizedDataset() != SegmentDatasetStateDomainChange {
				continue
			}
			idx := sort.Search(len(shards), func(i int) bool { return shards[i][1] >= ref.FromTxNum })
			if idx == len(shards) || shards[idx][0] > ref.FromTxNum || shards[idx][1] < ref.ToTxNum {
				return true
			}
		}
		return false
	}
	metaPending := familyPending(metaSeen, metaMaxTo) ||
		(metaSeen && metaMinFrom > minHistoryFrom) ||
		shardsHaveUncoveredGap(metaShards) ||
		metadataRoutingMergeableSmallPages(manifest) >= metadataRoutingCoalesceMinExcess
	accountPending := (!accSeen && historyCount >= systemHistoryRoutingMaxNewSources) ||
		(accSeen && (accMaxTo < maxHistoryTo || accMinFrom > minHistoryFrom)) ||
		shardsHaveUncoveredGap(accShards)
	storagePending := (!storSeen && historyCount >= systemHistoryRoutingMaxNewSources) ||
		(storSeen && (storMaxTo < maxHistoryTo || storMinFrom > minHistoryFrom)) ||
		shardsHaveUncoveredGap(storShards)
	auxKVPending := (!auxSeen && historyCount >= systemHistoryRoutingMaxNewSources) ||
		(auxSeen && (auxMaxTo < maxHistoryTo || auxMinFrom > minHistoryFrom)) ||
		shardsHaveUncoveredGap(auxShards)
	if familyPending(smallSeen, smallMaxTo) || metaPending || accountPending || storagePending || auxKVPending {
		return true
	}
	return !now.Before(systemNotBefore) && familyPending(sysSeen, sysMaxTo)
}

func manifestHasUpgradeableAccountRoutingV1Shard(dir string, manifest *Manifest) bool {
	if dir == "" || manifest == nil {
		return false
	}
	shards := accountRoutingShards(manifest)
	if len(shards) == 0 {
		return false
	}
	var historySpans [][2]uint64
	historyLoaded := false
	hasContainedHistory := func(fromTx, toTx uint64) bool {
		if !historyLoaded {
			for _, ref := range manifest.Segments {
				if ref.Kind == SegmentHistory && ref.normalizedDataset() == SegmentDatasetStateDomainChange {
					historySpans = append(historySpans, [2]uint64{ref.FromTxNum, ref.ToTxNum})
				}
			}
			historyLoaded = true
		}
		for _, span := range historySpans {
			if span[0] >= fromTx && span[1] <= toTx {
				return true
			}
		}
		return false
	}
	for i := len(shards) - 1; i >= 0; i-- {
		shard := shards[i]
		if isVerifiedAccountRoutingV2(shard.LookupRoot) {
			continue
		}
		if !hasContainedHistory(shard.FromTxNum, shard.ToTxNum) {
			continue
		}
		ver, err := accountRoutingShardVersion(context.Background(), dir, shard)
		if err == nil && ver == accountRoutingVersionV1 {
			return true
		}
	}
	return false
}

func hasPotentialIdleHistoryRoutingWithDir(dir string, manifest *Manifest, now, systemNotBefore time.Time) bool {
	if hasPotentialIdleHistoryRouting(manifest, now, systemNotBefore) {
		return true
	}
	return manifestHasUpgradeableAccountRoutingV1Shard(dir, manifest)
}

func manifestHasHeavyRoutingOrStep1Backlog(manifest *Manifest, canCompact bool) bool {
	if manifest == nil {
		return false
	}
	type histSpan struct {
		from, to uint64
		step1    bool
	}
	var history []histSpan
	var accShards, storShards, auxShards [][2]uint64
	sorted := true
	for _, ref := range manifest.Segments {
		if ref.normalizedDataset() != SegmentDatasetStateDomainChange {
			continue
		}
		switch ref.Kind {
		case SegmentHistory:
			if len(history) > 0 && ref.FromTxNum < history[len(history)-1].from {
				sorted = false
			}
			history = append(history, histSpan{
				from:  ref.FromTxNum,
				to:    ref.ToTxNum,
				step1: ref.effectiveAggregationSteps() == 1,
			})
		case SegmentAccountHistoryRouting:
			accShards = append(accShards, [2]uint64{ref.FromTxNum, ref.ToTxNum})
		case SegmentStorageHistoryRouting:
			storShards = append(storShards, [2]uint64{ref.FromTxNum, ref.ToTxNum})
		case SegmentAuxiliaryKVHistoryRouting:
			auxShards = append(auxShards, [2]uint64{ref.FromTxNum, ref.ToTxNum})
		}
	}
	if len(history) == 0 {
		return false
	}
	if !sorted {
		sort.Slice(history, func(i, j int) bool { return history[i].from < history[j].from })
	}
	if canCompact {
		mergeableStep1 := 0
		for i := range history {
			if !history[i].step1 {
				continue
			}
			left := i > 0 && history[i-1].step1 && history[i-1].to != math.MaxUint64 && history[i].from == history[i-1].to+1
			right := i+1 < len(history) && history[i+1].step1 && history[i].to != math.MaxUint64 && history[i+1].from == history[i].to+1
			if left || right {
				mergeableStep1++
				if mergeableStep1 >= systemHistoryRoutingMaxNewSources {
					return true
				}
			}
		}
	}
	shardsHaveBacklog := func(shards [][2]uint64) bool {
		if len(shards) == 0 {
			return len(history) >= systemHistoryRoutingMaxNewSources
		}
		sort.Slice(shards, func(i, j int) bool { return shards[i][0] < shards[j][0] })
		uncovered := 0
		sIdx := 0
		for _, h := range history {
			for sIdx < len(shards) && shards[sIdx][1] < h.from {
				sIdx++
			}
			if sIdx == len(shards) || shards[sIdx][0] > h.from || shards[sIdx][1] < h.to {
				uncovered++
				if uncovered >= smallSystemHistoryRoutingIdleTipHysteresis {
					return true
				}
			}
		}
		return false
	}
	return shardsHaveBacklog(accShards) || shardsHaveBacklog(storShards) || shardsHaveBacklog(auxShards)
}

func (r *Runner) smallSystemRoutingMinTipSources(busy bool) (int, error) {
	if busy {
		return 0, nil
	}
	manifest, err := loadProductionManifestReadOnly(r.cfg.Dir)
	if os.IsNotExist(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	canCompact := r.cfg.CompactMaxSteps == 0 || r.cfg.CompactMaxSteps >= 2
	if manifestHasHeavyRoutingOrStep1Backlog(manifest, canCompact) {
		return smallSystemHistoryRoutingIdleTipHysteresis, nil
	}
	return 0, nil
}

// hasPotentialIdleCompaction performs a manifest-only readiness check for idle
// Stage-2 history merges, routing catch-up, or event-log compaction without
// opening any segment, accessor, or routing files before acquiring the gate.
func (r *Runner) hasPotentialIdleCompaction(now time.Time) (bool, error) {
	manifest, err := loadProductionManifestReadOnly(r.cfg.Dir)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	cfg, ok := DefaultDomainRegistry().Dataset(r.cfg.HistoryDataset)
	maxSteps := r.cfg.CompactMaxSteps
	if maxSteps == 0 {
		maxSteps = defaultCompactionMaxSteps
	}
	if ok && maxSteps >= 2 && (r.compactionBudget.historyCompactIdleGen == 0 || r.compactionBudget.historyCompactIdleGen != manifest.Generation) {
		candidates := filterHistoryProofProtectedCandidates(r.cfg.Dir, historyCompactionCandidates(manifest, cfg))
		applyIdleCaps := !r.cfg.HistoryReferenceContainer && r.cfg.HistoryDataset == SegmentDatasetStateDomainChange
		if hasPotentialIdleHistoryMerge(candidates, maxSteps, applyIdleCaps) {
			return true, nil
		}
	}
	if r.cfg.HistoryDataset == SegmentDatasetStateDomainChange && hasPotentialIdleHistoryRoutingWithDir(r.cfg.Dir, manifest, now, r.compactionBudget.systemRouting.notBefore) {
		return true, nil
	}
	if r.hasPotentialEventLogCompaction(manifest, false) {
		return true, nil
	}
	if r.hasPotentialSectionBloomCompaction(manifest, false) {
		return true, nil
	}
	if r.hasPotentialHistoryAccessorV12Upgrade(manifest, false) {
		return true, nil
	}
	if r.hasPotentialHistoryV12IndexPrune(manifest, false) {
		return true, nil
	}
	if r.hasPotentialRoutingV2Upgrade(manifest, false) {
		return true, nil
	}
	return r.hasPotentialHistoryV7Upgrade(manifest, false), nil
}

func (r *Runner) syncEventLogCompactionMode(busy bool) {
	if r.compactionBudget.eventLogCompactLastBusy != busy {
		r.compactionBudget.eventLogCompactIdleGen = 0
		if !busy {
			// Transitioning from busy (128 MiB cap) to idle (256 MiB cap) can
			// settle earlier partial merges into full 65k-block segments.
			r.compactionBudget.eventLogCompactHintBlk = 0
			r.compactionBudget.eventLogCompactMaxToHint = 0
		}
		r.compactionBudget.eventLogCompactLastBusy = busy
	}
}

func (r *Runner) effectiveEventLogCompactionConfig(busy bool) EventLogCompactionConfig {
	evCfg := r.cfg.EventLogCompaction.withDefaults()
	if r.cfg.EventLogCompaction.TargetVersion == 0 && (r.cfg.EventLogVersion == EventLogSegmentV6Version || r.cfg.EventLogVersion == EventLogSegmentV7Version || r.cfg.EventLogVersion == EventLogSegmentV8Version) {
		evCfg.TargetVersion = r.cfg.EventLogVersion
	}
	evCfg.RetainObsoleteSegments = r.cfg.RetainObsoleteSegments
	if evCfg.VerificationCache == nil {
		evCfg.VerificationCache = r.cfg.ColdChainVerificationCache
	}
	if evCfg.TxHashResolver == nil && r.cfg.EventLogTxHashResolver != nil {
		evCfg.TxHashResolver = r.cfg.EventLogTxHashResolver
	}
	evCfg.NewestFirst = true
	evCfg.PreferLegacy = true
	if evCfg.MinFromBlockHint == 0 {
		evCfg.MinFromBlockHint = r.compactionBudget.eventLogCompactHintBlk
	}
	if evCfg.MaxToBlockHint == 0 {
		evCfg.MaxToBlockHint = r.compactionBudget.eventLogCompactMaxToHint
	}
	if busy && evCfg.MaxSourceMainBytes > busyEventLogCompactionMaxSourceMainBytes {
		evCfg.MaxSourceMainBytes = busyEventLogCompactionMaxSourceMainBytes
	}
	if !busy {
		if r.cfg.EventLogCompaction.MaxSourceSegments == 0 && evCfg.MaxSourceSegments < idleEventLogCompactionMaxSourceSegments {
			evCfg.MaxSourceSegments = idleEventLogCompactionMaxSourceSegments
		}
		if r.cfg.EventLogCompaction.MaxSourceMainBytes == 0 && evCfg.MaxSourceMainBytes < idleEventLogCompactionMaxSourceMainBytes {
			evCfg.MaxSourceMainBytes = idleEventLogCompactionMaxSourceMainBytes
		}
	}
	return evCfg
}

func (r *Runner) hasPotentialEventLogCompaction(manifest *Manifest, busy bool) bool {
	if !r.cfg.CompactEventLogs || !r.cfg.BuildEventLogs || manifest == nil {
		return false
	}
	sameMode := r.compactionBudget.eventLogCompactLastBusy == busy
	if sameMode && r.compactionBudget.eventLogCompactIdleGen == manifest.Generation {
		return false
	}
	return len(eventLogRefs(manifest)) > 0
}

func (r *Runner) tryCompactEventLogs(ctx context.Context, busy bool) (EventLogCompactionResult, bool, error) {
	if !r.cfg.CompactEventLogs || !r.cfg.BuildEventLogs {
		return EventLogCompactionResult{}, false, nil
	}
	r.syncEventLogCompactionMode(busy)
	if r.compactionBudget.eventLogCompactIdleGen != 0 && len(r.compactionBudget.pendingEventLogRetiredTrimRefs) == 0 {
		manifest, err := loadProductionManifestReadOnly(r.cfg.Dir)
		if err == nil && manifest.Generation == r.compactionBudget.eventLogCompactIdleGen {
			r.compactionBudget.nonEventCompactionTurns = 0
			return EventLogCompactionResult{Generation: manifest.Generation}, false, nil
		}
	}
	evCfg := r.effectiveEventLogCompactionConfig(busy)
	evCfg.DeferRetiredTrim = !busy
	evCfg.PendingRetiredTrim = r.compactionBudget.pendingEventLogRetiredTrim
	evCfg.pendingRetiredTrimRefs = r.compactionBudget.pendingEventLogRetiredTrimRefs
	evRes, evErr := CompactEventLogsContext(ctx, r.cfg.Dir, evCfg)
	if evErr != nil {
		if errors.Is(evErr, errPendingHistoryMigrationJournal) {
			return EventLogCompactionResult{}, false, nil
		}
		// If the compacted manifest was already published before cleanup/trim
		// failed, preserve every returned unlinked/retryable ref so subsequent
		// passes retry trimming them and never mark this generation idle.
		if evRes.Compacted {
			mergedRefs := make(map[string]SegmentRef, len(evRes.retryableRetiredTrimRefs)+len(evRes.unlinkedRefs))
			for p, ref := range evRes.retryableRetiredTrimRefs {
				mergedRefs[p] = ref
			}
			for p, ref := range evRes.unlinkedRefs {
				mergedRefs[p] = ref
			}
			if len(mergedRefs) > 0 {
				paths := make([]string, 0, len(mergedRefs))
				for p := range mergedRefs {
					paths = append(paths, p)
				}
				sort.Strings(paths)
				r.compactionBudget.pendingEventLogRetiredTrim = paths
				r.compactionBudget.pendingEventLogRetiredTrimRefs = mergedRefs
			} else {
				r.compactionBudget.pendingEventLogRetiredTrim = nil
				r.compactionBudget.pendingEventLogRetiredTrimRefs = nil
			}
			r.compactionBudget.eventLogCompactIdleGen = 0
			r.compactionBudget.nonEventCompactionTurns = 0
			return evRes, true, evErr
		}
		return EventLogCompactionResult{}, false, evErr
	}
	if evRes.Compacted {
		// Merge any retryable retired trims from prior generations with newly
		// unlinked refs from this compaction so retryable sync failures are
		// never silently overwritten or lost.
		mergedRefs := make(map[string]SegmentRef, len(evRes.retryableRetiredTrimRefs)+len(evRes.unlinkedRefs))
		for p, ref := range evRes.retryableRetiredTrimRefs {
			mergedRefs[p] = ref
		}
		for p, ref := range evRes.unlinkedRefs {
			mergedRefs[p] = ref
		}
		if len(mergedRefs) > 0 {
			paths := make([]string, 0, len(mergedRefs))
			for p := range mergedRefs {
				paths = append(paths, p)
			}
			sort.Strings(paths)
			r.compactionBudget.pendingEventLogRetiredTrim = paths
			r.compactionBudget.pendingEventLogRetiredTrimRefs = mergedRefs
		} else {
			r.compactionBudget.pendingEventLogRetiredTrim = nil
			r.compactionBudget.pendingEventLogRetiredTrimRefs = nil
		}
		r.compactionBudget.eventLogCompactIdleGen = 0
		r.compactionBudget.nonEventCompactionTurns = 0
		resolved := evCfg.withDefaults()
		span := evRes.ToBlock - evRes.FromBlock + 1
		if evRes.ToBlock-evRes.FromBlock == math.MaxUint64 {
			span = math.MaxUint64
		}
		settled := span >= resolved.TargetBlocks || evRes.NewMainBytes >= resolved.MaxSourceMainBytes/2
		if resolved.NewestFirst {
			if settled {
				if evRes.FromBlock > 0 {
					r.compactionBudget.eventLogCompactMaxToHint = evRes.FromBlock - 1
				} else {
					r.compactionBudget.eventLogCompactMaxToHint = 0
				}
			} else {
				r.compactionBudget.eventLogCompactMaxToHint = evRes.ToBlock
			}
		} else if settled {
			if evRes.ToBlock < math.MaxUint64 {
				r.compactionBudget.eventLogCompactHintBlk = evRes.ToBlock + 1
			} else {
				r.compactionBudget.eventLogCompactHintBlk = evRes.ToBlock
			}
		} else {
			r.compactionBudget.eventLogCompactHintBlk = evRes.FromBlock
		}
		fields := []any{
			"from", evRes.FromBlock,
			"to", evRes.ToBlock,
			"sources", evRes.SourceSegments,
			"before", gtronlog.Bytes(evRes.SourceMainBytes + evRes.SourceIndexBytes),
			"after", gtronlog.Bytes(evRes.NewMainBytes + evRes.NewIndexBytes),
			"saved", gtronlog.Bytes(evRes.BytesSaved),
			"deletedFiles", evRes.DeletedFiles,
			"busy", busy,
		}
		if evRes.RetiredTrimmed > 0 {
			fields = append(fields, "retiredTrimmed", evRes.RetiredTrimmed)
		}
		coldSnapshotLog.Info("Compacted event-log segments", fields...)
		return evRes, true, nil
	}
	if len(r.compactionBudget.pendingEventLogRetiredTrim) > 0 || len(r.compactionBudget.pendingEventLogRetiredTrimRefs) > 0 {
		pending := make(map[string]struct{}, len(r.compactionBudget.pendingEventLogRetiredTrim)+len(r.compactionBudget.pendingEventLogRetiredTrimRefs))
		for _, p := range r.compactionBudget.pendingEventLogRetiredTrim {
			if p != "" {
				pending[p] = struct{}{}
			}
		}
		for p := range r.compactionBudget.pendingEventLogRetiredTrimRefs {
			if p != "" {
				pending[p] = struct{}{}
			}
		}
		trimmed, retryable, err := trimUnlinkedEventLogRetiredManifestWithRefsAndRetry(r.cfg.Dir, pending, r.compactionBudget.pendingEventLogRetiredTrimRefs)
		if err != nil {
			// Preserve existing pendingEventLogRetiredTrimRefs and keep
			// eventLogCompactIdleGen cleared so the next pass retries cleanly.
			r.compactionBudget.eventLogCompactIdleGen = 0
			return evRes, false, err
		}
		evRes.RetiredTrimmed += trimmed
		if len(retryable) > 0 {
			// Preserve retryable failures (e.g. dir-sync errors) and keep the
			// generation non-idle so subsequent passes retry trimming.
			paths := make([]string, 0, len(retryable))
			for p := range retryable {
				paths = append(paths, p)
			}
			sort.Strings(paths)
			r.compactionBudget.pendingEventLogRetiredTrim = paths
			r.compactionBudget.pendingEventLogRetiredTrimRefs = retryable
			r.compactionBudget.eventLogCompactIdleGen = 0
			r.compactionBudget.nonEventCompactionTurns = 0
			return evRes, false, nil
		}
		r.compactionBudget.pendingEventLogRetiredTrim = nil
		r.compactionBudget.pendingEventLogRetiredTrimRefs = nil
		if m, err := loadProductionManifestReadOnly(r.cfg.Dir); err == nil {
			evRes.Generation = m.Generation
		}
	}
	if evRes.Generation > 0 && len(r.compactionBudget.pendingEventLogRetiredTrimRefs) == 0 {
		r.compactionBudget.eventLogCompactIdleGen = evRes.Generation
		r.compactionBudget.eventLogCompactMaxToHint = 0
	}
	r.compactionBudget.nonEventCompactionTurns = 0
	return evRes, false, nil
}

func (r *Runner) hasPotentialSectionBloomCompaction(manifest *Manifest, busy bool) bool {
	if busy || !r.cfg.BuildSectionBlooms || manifest == nil {
		return false
	}
	if r.compactionBudget.sectionBloomCompactIdleGen != 0 && r.compactionBudget.sectionBloomCompactIdleGen == manifest.Generation {
		return false
	}
	if _, ok := selectSectionBloomCompactionRun(manifest, SectionBloomCompactionConfig{
		MinSourceSegments: idleSectionBloomCompactionMinSources,
	}); ok {
		return true
	}
	r.compactionBudget.sectionBloomCompactIdleGen = manifest.Generation
	return false
}

func (r *Runner) tryCompactSectionBlooms(ctx context.Context, busy bool) (SectionBloomCompactionResult, bool, error) {
	if busy || !r.cfg.BuildSectionBlooms {
		return SectionBloomCompactionResult{}, false, nil
	}
	manifest, err := loadProductionManifestReadOnly(r.cfg.Dir)
	if err != nil {
		if os.IsNotExist(err) {
			return SectionBloomCompactionResult{}, false, nil
		}
		return SectionBloomCompactionResult{}, false, err
	}
	if r.compactionBudget.sectionBloomCompactIdleGen != 0 && r.compactionBudget.sectionBloomCompactIdleGen == manifest.Generation {
		return SectionBloomCompactionResult{}, false, nil
	}
	res, err := CompactSectionBloomsContext(ctx, r.cfg.Dir, SectionBloomCompactionConfig{
		MinSourceSegments:      idleSectionBloomCompactionMinSources,
		ETL:                    r.cfg.ETL,
		RetainObsoleteSegments: r.cfg.RetainObsoleteSegments,
	})
	if err != nil {
		if errors.Is(err, errPendingHistoryMigrationJournal) {
			return SectionBloomCompactionResult{}, false, nil
		}
		return SectionBloomCompactionResult{}, false, err
	}
	if res.Compacted {
		r.compactionBudget.sectionBloomCompactIdleGen = 0
		r.compactionBudget.nonEventCompactionTurns++
		coldSnapshotLog.Info("Compacted section-bloom segments",
			"from", res.FromBlock,
			"to", res.ToBlock,
			"sources", res.SourceSegments,
			"before", gtronlog.Bytes(res.SourceBytes),
			"after", gtronlog.Bytes(res.NewBytes),
			"rows", res.Rows,
			"deletedFiles", res.DeletedFiles,
			"retiredTrimmed", res.RetiredTrimmed,
			"elapsed", res.ElapsedDuration.Round(time.Millisecond),
		)
		return res, true, nil
	}
	if res.Generation > 0 {
		r.compactionBudget.sectionBloomCompactIdleGen = res.Generation
	}
	return res, false, nil
}

func (r *Runner) hasPotentialHistoryAccessorV12Upgrade(manifest *Manifest, busy bool) bool {
	if busy || !r.cfg.UpgradeHistoryAccessorsV12 || r.cfg.HistoryReferenceContainer ||
		r.cfg.HistoryDataset != SegmentDatasetStateDomainChange || manifest == nil {
		return false
	}
	if r.compactionBudget.accessorV12UpgradeIdleGen != 0 && r.compactionBudget.accessorV12UpgradeIdleGen == manifest.Generation {
		return false
	}
	has, err := hasEligibleHistoryAccessorV12(r.cfg.Dir, manifest, r.compactionBudget.accessorV12Skipped)
	if err != nil {
		return false
	}
	if !has {
		r.compactionBudget.accessorV12UpgradeIdleGen = manifest.Generation
	}
	return has
}

func (r *Runner) tryUpgradeHistoryAccessorV12(ctx context.Context, busy bool) (HistoryAccessorV12UpgradeResult, bool, error) {
	if busy || !r.cfg.UpgradeHistoryAccessorsV12 || r.cfg.HistoryReferenceContainer ||
		r.cfg.HistoryDataset != SegmentDatasetStateDomainChange {
		return HistoryAccessorV12UpgradeResult{}, false, nil
	}
	manifest, err := loadProductionManifestReadOnly(r.cfg.Dir)
	if err != nil {
		if os.IsNotExist(err) {
			return HistoryAccessorV12UpgradeResult{}, false, nil
		}
		return HistoryAccessorV12UpgradeResult{}, false, err
	}
	if r.compactionBudget.accessorV12UpgradeIdleGen != 0 && r.compactionBudget.accessorV12UpgradeIdleGen == manifest.Generation {
		return HistoryAccessorV12UpgradeResult{}, false, nil
	}
	res, err := UpgradeHistoryAccessorsV12Context(ctx, r.cfg.Dir, HistoryAccessorV12UpgradeOptions{
		Workers:           1,
		MaxSegments:       1,
		MinSavingsPercent: 1,
		RetainObsolete:    r.cfg.RetainObsoleteSegments,
		SkipAccessorPaths: r.compactionBudget.accessorV12Skipped,
	})
	if err != nil {
		if errors.Is(err, errPendingHistoryMigrationJournal) {
			return HistoryAccessorV12UpgradeResult{}, false, nil
		}
		return HistoryAccessorV12UpgradeResult{}, false, err
	}
	if res == nil {
		return HistoryAccessorV12UpgradeResult{}, false, nil
	}
	if len(res.SkippedPaths) > 0 {
		if r.compactionBudget.accessorV12Skipped == nil {
			r.compactionBudget.accessorV12Skipped = make(map[string]struct{}, len(res.SkippedPaths))
		}
		for _, p := range res.SkippedPaths {
			r.compactionBudget.accessorV12Skipped[p] = struct{}{}
		}
	}
	if res.Upgraded > 0 {
		r.compactionBudget.accessorV12UpgradeIdleGen = 0
		r.compactionBudget.historyCompactIdleGen = 0
		r.compactionBudget.nonEventCompactionTurns++
		coldSnapshotLog.Info("Upgraded cold history accessor to V12",
			"fromTx", res.LastFromTxNum,
			"toTx", res.LastToTxNum,
			"before", gtronlog.Bytes(res.BytesBefore),
			"after", gtronlog.Bytes(res.BytesAfter),
			"saved", gtronlog.Bytes(res.BytesSaved),
			"remaining", res.RemainingEligible,
			"elapsed", time.Duration(res.ElapsedSeconds*float64(time.Second)).Round(time.Millisecond),
		)
		return *res, true, nil
	}
	if res.RemainingEligible == 0 {
		r.compactionBudget.accessorV12UpgradeIdleGen = manifest.Generation
	}
	return *res, false, nil
}

func (r *Runner) hasPotentialHistoryV12IndexPrune(manifest *Manifest, busy bool) bool {
	if busy || !r.cfg.OmitV12HistoryIndex || r.cfg.HistoryReferenceContainer ||
		r.cfg.HistoryDataset != SegmentDatasetStateDomainChange || manifest == nil {
		return false
	}
	if r.compactionBudget.v12IndexPruneIdleGen != 0 && r.compactionBudget.v12IndexPruneIdleGen == manifest.Generation {
		return false
	}
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		return false
	}
	for _, c := range historyCompactionCandidates(manifest, cfg) {
		if !isStateDomainChangeBinarySegmentPath(c.history.Path) {
			continue
		}
		if _, skipped := r.compactionBudget.v12IndexPruneSkipped[c.history.Path]; skipped {
			continue
		}
		if _, hasIdx := historyCompactionCompanion(c, SegmentInverted); hasIdx {
			return true
		}
	}
	r.compactionBudget.v12IndexPruneIdleGen = manifest.Generation
	return false
}

func (r *Runner) tryPruneHistoryV12Indexes(ctx context.Context, busy bool) (HistoryV12IndexPruneResult, bool, error) {
	if busy || !r.cfg.OmitV12HistoryIndex || r.cfg.HistoryReferenceContainer ||
		r.cfg.HistoryDataset != SegmentDatasetStateDomainChange {
		return HistoryV12IndexPruneResult{}, false, nil
	}
	manifest, err := loadProductionManifestReadOnly(r.cfg.Dir)
	if err != nil {
		if os.IsNotExist(err) {
			return HistoryV12IndexPruneResult{}, false, nil
		}
		return HistoryV12IndexPruneResult{}, false, err
	}
	if r.compactionBudget.v12IndexPruneIdleGen != 0 && r.compactionBudget.v12IndexPruneIdleGen == manifest.Generation {
		return HistoryV12IndexPruneResult{}, false, nil
	}
	res, err := PruneV12IndexesContext(ctx, r.cfg.Dir, HistoryV12IndexPruneOptions{
		MaxSegments:      8,
		RetainObsolete:   r.cfg.RetainObsoleteSegments,
		SkipHistoryPaths: r.compactionBudget.v12IndexPruneSkipped,
	})
	if err != nil {
		if errors.Is(err, errPendingHistoryMigrationJournal) {
			return HistoryV12IndexPruneResult{}, false, nil
		}
		return HistoryV12IndexPruneResult{}, false, err
	}
	if res == nil {
		return HistoryV12IndexPruneResult{}, false, nil
	}
	if len(res.SkippedPaths) > 0 {
		if r.compactionBudget.v12IndexPruneSkipped == nil {
			r.compactionBudget.v12IndexPruneSkipped = make(map[string]struct{}, len(res.SkippedPaths))
		}
		for _, p := range res.SkippedPaths {
			r.compactionBudget.v12IndexPruneSkipped[p] = struct{}{}
		}
	}
	if res.Pruned > 0 {
		r.compactionBudget.v12IndexPruneIdleGen = 0
		r.compactionBudget.historyCompactIdleGen = 0
		r.compactionBudget.nonEventCompactionTurns++
		coldSnapshotLog.Info("Pruned redundant V12 history .idx companions",
			"pruned", res.Pruned,
			"freed", gtronlog.Bytes(res.IndexBytesFreed),
			"reclaimable", gtronlog.Bytes(res.IndexBytesReclaimable),
			"remaining", res.RemainingEligible,
			"elapsed", time.Duration(res.ElapsedSeconds*float64(time.Second)).Round(time.Millisecond),
		)
		return *res, true, nil
	}
	if res.RemainingEligible == 0 && res.Deferred == 0 {
		r.compactionBudget.v12IndexPruneIdleGen = manifest.Generation
	}
	return *res, false, nil
}

func (r *Runner) hasPotentialRoutingV2Upgrade(manifest *Manifest, busy bool) bool {
	if busy || !r.cfg.CompactRoutingV2 || r.cfg.HistoryDataset != SegmentDatasetStateDomainChange || manifest == nil {
		return false
	}
	if r.compactionBudget.routingV2UpgradeIdleGen != 0 && r.compactionBudget.routingV2UpgradeIdleGen == manifest.Generation {
		return false
	}
	for _, ref := range manifest.Segments {
		if ref.normalizedDataset() != SegmentDatasetStateDomainChange {
			continue
		}
		switch ref.Kind {
		case SegmentStorageHistoryRouting, SegmentAuxiliaryKVHistoryRouting, SegmentAccountHistoryRouting:
			if _, skipped := r.compactionBudget.routingV2UpgradeSkipped[ref.Path]; skipped {
				continue
			}
			return true
		}
	}
	r.compactionBudget.routingV2UpgradeIdleGen = manifest.Generation
	return false
}

func (r *Runner) tryUpgradeRoutingV2(ctx context.Context, busy bool) (RoutingV2UpgradeResult, bool, error) {
	if busy || !r.cfg.CompactRoutingV2 || r.cfg.HistoryDataset != SegmentDatasetStateDomainChange {
		return RoutingV2UpgradeResult{}, false, nil
	}
	manifest, err := loadProductionManifestReadOnly(r.cfg.Dir)
	if err != nil {
		if os.IsNotExist(err) {
			return RoutingV2UpgradeResult{}, false, nil
		}
		return RoutingV2UpgradeResult{}, false, err
	}
	if r.compactionBudget.routingV2UpgradeIdleGen != 0 && r.compactionBudget.routingV2UpgradeIdleGen == manifest.Generation {
		return RoutingV2UpgradeResult{}, false, nil
	}
	res, err := UpgradeRoutingV2Context(ctx, r.cfg.Dir, RoutingV2UpgradeOptions{
		MaxShards:      1,
		RetainObsolete: r.cfg.RetainObsoleteSegments,
		SkipShardPaths: r.compactionBudget.routingV2UpgradeSkipped,
	})
	if err != nil {
		if errors.Is(err, errPendingHistoryMigrationJournal) {
			return RoutingV2UpgradeResult{}, false, nil
		}
		return RoutingV2UpgradeResult{}, false, err
	}
	if res == nil {
		return RoutingV2UpgradeResult{}, false, nil
	}
	if len(res.SkippedPaths) > 0 {
		if r.compactionBudget.routingV2UpgradeSkipped == nil {
			r.compactionBudget.routingV2UpgradeSkipped = make(map[string]struct{}, len(res.SkippedPaths))
		}
		for _, p := range res.SkippedPaths {
			r.compactionBudget.routingV2UpgradeSkipped[p] = struct{}{}
		}
	}
	if res.Upgraded > 0 {
		r.compactionBudget.routingV2UpgradeIdleGen = 0
		r.compactionBudget.nonEventCompactionTurns++
		coldSnapshotLog.Info("Upgraded cold history routing shard to compact V2/V3",
			"before", gtronlog.Bytes(res.BytesBefore),
			"after", gtronlog.Bytes(res.BytesAfter),
			"saved", gtronlog.Bytes(uint64(max(int64(0), res.BytesSaved))),
			"remaining", res.RemainingEligible,
			"elapsed", time.Duration(res.ElapsedSeconds*float64(time.Second)).Round(time.Millisecond),
		)
		return *res, true, nil
	}
	if res.RemainingEligible == 0 {
		r.compactionBudget.routingV2UpgradeIdleGen = manifest.Generation
	}
	return *res, false, nil
}

func (r *Runner) hasPotentialHistoryV7Upgrade(manifest *Manifest, busy bool) bool {
	if busy || !r.cfg.UpgradeHistoryV7 || r.cfg.HistoryReferenceContainer ||
		r.cfg.HistoryDataset != SegmentDatasetStateDomainChange || manifest == nil {
		return false
	}
	if r.compactionBudget.historyV7UpgradeIdleGen != 0 && r.compactionBudget.historyV7UpgradeIdleGen == manifest.Generation {
		return false
	}
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		return false
	}
	for _, c := range historyCompactionCandidates(manifest, cfg) {
		if !isStateDomainChangeBinarySegmentPath(c.history.Path) {
			continue
		}
		if _, skipped := r.compactionBudget.historyV7UpgradeSkipped[c.history.Path]; skipped {
			continue
		}
		accRef, okAcc := historyCompactionCompanion(c, SegmentAccessor)
		if !okAcc {
			continue
		}
		// Quick manifest/header hint: any paired history segment not yet skipped
		// warrants checking eligibility once per manifest generation.
		segMagic, okMagic, err := probeHistorySegmentMagic(r.cfg.Dir, c.history)
		if err != nil {
			continue
		}
		if !okMagic || segMagic == historyKeyClusteredSegmentMagic || string(segMagic[:]) == historyReferenceMagic {
			continue
		}
		accVer, isRawKV, err := probeHistoryAccessorV12Version(r.cfg.Dir, accRef)
		if err != nil {
			continue
		}
		if isRawKV && isStateDomainChangeKeyAccessor(accVer) && !isHistoryKeyClusteredAccessor(accVer) {
			return true
		}
	}
	r.compactionBudget.historyV7UpgradeIdleGen = manifest.Generation
	return false
}

func (r *Runner) tryUpgradeHistoryV7(ctx context.Context, busy bool) (HistoryV7UpgradeResult, bool, error) {
	if busy || !r.cfg.UpgradeHistoryV7 || r.cfg.HistoryReferenceContainer ||
		r.cfg.HistoryDataset != SegmentDatasetStateDomainChange {
		return HistoryV7UpgradeResult{}, false, nil
	}
	manifest, err := loadProductionManifestReadOnly(r.cfg.Dir)
	if err != nil {
		if os.IsNotExist(err) {
			return HistoryV7UpgradeResult{}, false, nil
		}
		return HistoryV7UpgradeResult{}, false, err
	}
	if r.compactionBudget.historyV7UpgradeIdleGen != 0 && r.compactionBudget.historyV7UpgradeIdleGen == manifest.Generation {
		return HistoryV7UpgradeResult{}, false, nil
	}
	res, err := UpgradeHistoryV7Context(ctx, r.cfg.Dir, HistoryV7UpgradeOptions{
		Workers:           1,
		MaxSegments:       1,
		MinSavingsPercent: 1,
		ETLBufferLimit:    r.cfg.ETL.BufferLimit,
		RetainObsolete:    r.cfg.RetainObsoleteSegments,
		SkipHistoryPaths:  r.compactionBudget.historyV7UpgradeSkipped,
	})
	if err != nil {
		if errors.Is(err, errPendingHistoryMigrationJournal) {
			return HistoryV7UpgradeResult{}, false, nil
		}
		return HistoryV7UpgradeResult{}, false, err
	}
	if res == nil {
		return HistoryV7UpgradeResult{}, false, nil
	}
	if len(res.SkippedPaths) > 0 {
		if r.compactionBudget.historyV7UpgradeSkipped == nil {
			r.compactionBudget.historyV7UpgradeSkipped = make(map[string]struct{}, len(res.SkippedPaths))
		}
		for _, p := range res.SkippedPaths {
			r.compactionBudget.historyV7UpgradeSkipped[p] = struct{}{}
		}
	}
	if res.Upgraded > 0 {
		r.compactionBudget.historyV7UpgradeIdleGen = 0
		r.compactionBudget.historyCompactIdleGen = 0
		r.compactionBudget.nonEventCompactionTurns++
		saved := uint64(0)
		if res.BytesSaved > 0 {
			saved = uint64(res.BytesSaved)
		}
		coldSnapshotLog.Info("Upgraded history segment to key-clustered V7+V13",
			"upgraded", res.Upgraded,
			"fromTx", res.LastFromTxNum,
			"toTx", res.LastToTxNum,
			"before", gtronlog.Bytes(res.BytesBefore),
			"after", gtronlog.Bytes(res.BytesAfter),
			"saved", gtronlog.Bytes(saved),
			"remaining", res.RemainingEligible,
			"elapsed", time.Duration(res.ElapsedSeconds*float64(time.Second)).Round(time.Millisecond),
		)
		return *res, true, nil
	}
	if res.RemainingEligible == 0 && res.Deferred == 0 {
		r.compactionBudget.historyV7UpgradeIdleGen = manifest.Generation
	}
	return *res, false, nil
}

func historyCompactionRecovery(work time.Duration, failed bool) time.Duration {
	recovery := time.Duration(math.MaxInt64)
	if work <= time.Duration(math.MaxInt64)/4 {
		recovery = max(3*time.Second, work*4)
	}
	if failed {
		recovery = max(recovery, time.Minute)
	}
	return recovery
}

func (r *Runner) accountRoutingHealthy(now time.Time) bool {
	p := r.historyLoad.sample
	return r.historyLoad.level == 3 && r.historyLoad.reasons == 0 && r.historyLoad.cpuBurstReady(now) &&
		p.L0CompactionThreshold > 0 && p.L0Sublevels < p.L0CompactionThreshold
}

// This is an allowance for a busy, already admitted optional merge. The
// independent metadata probe and CPU/memory check run only when a dictionary
// would exceed the ordinary budget. They never open or extend the heavy lease.
func (r *Runner) accountRoutingExpansion(busy bool) func() bool {
	if !busy || r.cfg.HistoryRecoveryLoadProbe == nil || r.cfg.BusyHistoryBuildReady == nil ||
		!r.accountRoutingHealthy(time.Now()) {
		return nil
	}
	return func() bool {
		p := r.cfg.HistoryRecoveryLoadProbe()
		r.refreshHistoryLoadFromProbe(time.Now(), func() maintenance.StoragePressure { return p })
		return r.accountRoutingHealthy(time.Now()) && r.cfg.BusyHistoryBuildReady() &&
			r.accountRoutingHealthy(time.Now())
	}
}

func (r *Runner) refreshHeavyHistoryRouting(ctx context.Context, busy bool, routingLimits accountRoutingRefreshLimits) (built bool, expansionDenied bool, err error) {
	ctx = withCompactRoutingV2(ctx, r.cfg.CompactRoutingV2)
	r.compactionBudget.systemRouting.initMetrics(r.cfg.MetricsNamespace)
	runSystem := func() (bool, bool, error) {
		b, e := refreshSystemHistoryRoutingWithStateContext(ctx, r.cfg.Dir, busy, &r.compactionBudget.systemRouting, time.Now())
		return b, false, e
	}
	runAccount := func() (bool, bool, error) {
		denied := false
		permitExtra := r.accountRoutingExpansion(busy)
		if permitExtra != nil {
			check := permitExtra
			permitExtra = func() bool {
				denied = !check()
				return !denied
			}
		}
		b, e := refreshAccountHistoryRoutingWithExpansionContext(ctx, r.cfg.Dir, busy, permitExtra, routingLimits)
		if e != nil {
			return false, denied, e
		}
		if b {
			return true, false, nil
		}
		return false, denied, nil
	}
	runStorage := func() (bool, bool, error) {
		b, e := refreshStorageHistoryRoutingContext(ctx, r.cfg.Dir, busy)
		return b, false, e
	}
	runAuxKV := func() (bool, bool, error) {
		b, e := refreshAuxKVHistoryRoutingContext(ctx, r.cfg.Dir, busy)
		return b, false, e
	}
	// Round-robin sharded account, slot-level storage, and auxiliary-KV routing
	// FIRST so none starves while deep-cold history backlog drains. Only fall
	// back to legacy system-routing (capped at 64 MiB / 1M keys and superseded
	// by small-system + metadata + account + storage + auxiliary-kv) when all
	// three primary sharded families have no immediate work. Respect a fresh
	// expansion denial immediately rather than starting another heavy routing
	// job in the same pass.
	primary := []func() (bool, bool, error){runAccount, runStorage, runAuxKV}
	start := r.compactionBudget.heavyRoutingTurn % len(primary)
	for i := 0; i < len(primary); i++ {
		idx := (start + i) % len(primary)
		b, denied, e := primary[idx]()
		if e != nil {
			return false, denied, e
		}
		if b {
			r.compactionBudget.heavyRoutingTurn = (idx + 1) % len(primary)
			return true, false, nil
		}
		if denied {
			return false, true, nil
		}
	}
	return runSystem()
}

func (r *Runner) compactHistory(ctx context.Context, catchingUp bool) (HistoryCompactionResult, error) {
	return r.compactHistoryWithRoutingLimits(ctx, catchingUp, defaultAccountRoutingRefreshLimits())
}

func (r *Runner) compactHistoryWithRoutingLimits(ctx context.Context, catchingUp bool, routingLimits accountRoutingRefreshLimits) (total HistoryCompactionResult, err error) {
	if r == nil || !r.cfg.Enabled {
		return total, nil
	}
	if err := contextError(ctx); err != nil {
		return total, err
	}
	r.compactionBudget.pending = false
	// Network sync can briefly become idle while cold history is still far
	// behind. That transition must not admit an unbounded catch-up merge.
	busy := r.throughputCatchup() && (catchingUp || r.historySyncBudgetActive())
	if busy && !r.historyLoadPermitsMerge() {
		if !r.historyLoad.hard && !time.Now().Before(r.compactionBudget.notBefore) {
			potential, err := r.hasPotentialBusyCompaction()
			if err != nil {
				return total, err
			}
			if potential {
				r.compactionBudget.pending = true
				r.compactionBudget.pendingAt = r.compactionBudget.notBefore
			}
		}
		return HistoryCompactionResult{Deferred: true, DeferReason: "import-load"}, nil
	}
	now := time.Now()
	if now.Before(r.compactionBudget.notBefore) {
		return HistoryCompactionResult{Deferred: true, DeferReason: "merge-recovery", RetryAfter: r.compactionBudget.notBefore.Sub(now), RetryDeadline: r.compactionBudget.notBefore}, nil
	}
	// Compaction runs after the builder's lease has been released. It must take
	// its own lease instead of overlapping a freezer job that won that window.
	var release func()
	var admitted bool
	idleThroughputCooldown := time.Duration(0)
	if busy {
		release, admitted = r.cfg.HeavyWorkGate.TryAcquireWithCooldown(3 * time.Second)
	} else if r.throughputCatchup() && r.cfg.CatchupHeavyWorkCooldown > 0 && r.historyLoadPermitsMerge() {
		idleThroughputCooldown = r.cfg.CatchupHeavyWorkCooldown
		if r.historyLoad.cpuBurstReady(time.Now()) {
			idleThroughputCooldown = min(idleThroughputCooldown, idleHistoryCompactionBurstCooldown)
		}
		release, admitted = r.cfg.HeavyWorkGate.TryAcquireWithReleaseCooldown(func(_ time.Duration, defaultCooldown time.Duration) time.Duration {
			if defaultCooldown == 0 {
				return 0
			}
			return min(defaultCooldown, idleThroughputCooldown)
		})
	} else {
		release, admitted = r.cfg.HeavyWorkGate.TryAcquire()
	}
	if !admitted {
		if busy {
			potential, err := r.hasPotentialBusyCompaction()
			if err != nil {
				return total, err
			}
			if !potential {
				return HistoryCompactionResult{Deferred: true, DeferReason: "leaf-target"}, nil
			}
		}
		retry := r.cfg.HeavyWorkGate.CooldownRemaining()
		if retry <= 0 {
			retry = 3 * time.Second
		}
		now := time.Now()
		deadline := now.Add(retry)
		if busy {
			r.compactionBudget.pending = true
			r.compactionBudget.pendingAt = deadline
		} else if r.throughputCatchup() {
			potential, err := r.hasPotentialIdleCompaction(now)
			if err != nil {
				return total, err
			}
			if !potential {
				return HistoryCompactionResult{Deferred: true, DeferReason: "heavy-work-gate"}, nil
			}
			r.compactionBudget.pending = true
			r.compactionBudget.pendingAt = deadline
		}
		return HistoryCompactionResult{Deferred: true, DeferReason: "heavy-work-gate", RetryAfter: retry, RetryDeadline: deadline}, nil
	}
	started := time.Now()
	defer func() {
		// Release the heavy-work lease before recording recovery/retry
		// deadlines so CooldownRemaining reflects the newly installed pause.
		release()
		if busy && (total.Merged || total.RoutingBuilt || total.EventLogsCompacted || err != nil || total.Deferred) {
			total.Recovery = historyCompactionRecovery(time.Since(started), err != nil)
			if err == nil && !total.Merged && !total.RoutingBuilt && !total.EventLogsCompacted && total.DeferReason != "import-load" {
				// The cheap manifest hint cannot see oversized logical values or
				// record counts. Do not prioritize the same empty selection after
				// every newly published leaf when the detailed budget rejects it.
				total.Recovery = busyHistoryCompactionNoCandidateRetry
			}
			r.compactionBudget.notBefore = historyRecoveryDeadline(time.Now(), total.Recovery)
			total.RetryAfter = total.Recovery
			total.RetryDeadline = r.compactionBudget.notBefore
		} else if !busy && err == nil && (total.Merged || total.RoutingBuilt || total.EventLogsCompacted || total.SectionBloomsCompacted || total.AccessorsUpgradedV12 || total.V12IndexesPruned || total.RoutingUpgradedV2 || total.HistoryUpgradedV7) &&
			r.throughputCatchup() && r.cfg.CatchupHeavyWorkCooldown > 0 {
			// In idle drain with MaxCompactionPasses=1 (or after one bounded
			// event-log/routing turn), schedule the next bounded compaction
			// pass after the gate cooldown instead of sleeping for the full
			// one-minute maintenance interval.
			retry := r.cfg.HeavyWorkGate.CooldownRemaining()
			if retry <= 0 {
				retry = idleThroughputCooldown
			}
			if retry <= 0 {
				retry = r.cfg.CatchupHeavyWorkCooldown
			}
			deadline := historyRecoveryDeadline(time.Now(), retry)
			total.RetryAfter = retry
			total.RetryDeadline = deadline
		}
	}()
	// Fair-share turn: give cold event-log compaction a periodic slot even while
	// state-history routing refreshes and leaf merges have pending backlog.
	eventLogInterval := eventLogCompactionFairShareInterval
	if !busy {
		eventLogInterval = idleEventLogCompactionFairShareInterval
	}
	if r.cfg.CompactEventLogs && r.cfg.BuildEventLogs && r.compactionBudget.nonEventCompactionTurns >= eventLogInterval {
		evRes, compacted, evErr := r.tryCompactEventLogs(ctx, busy)
		if evErr != nil {
			return total, evErr
		}
		if compacted {
			total.Dataset = r.cfg.HistoryDataset
			total.EventLogsCompacted = true
			total.EventLogCompaction = evRes
			return total, nil
		}
	}
	// Compact fragmented small section-bloom files before heavy routing or
	// history merges: merging thousands of 48B section-bloom segments takes
	// under a second per batch and shrinks manifest.json dramatically, speeding
	// up every subsequent routing/history/A1/A2 publication. Once compacted,
	// sectionBloomCompactIdleGen makes this check O(1) until new fragmentation.
	if !busy {
		sbRes, sbCompacted, sbErr := r.tryCompactSectionBlooms(ctx, busy)
		if sbErr != nil {
			return total, sbErr
		}
		if sbCompacted {
			total.Dataset = r.cfg.HistoryDataset
			total.SectionBloomsCompacted = true
			total.SectionBloomCompaction = sbRes
			return total, nil
		}
	}
	// The small singleton routing index removes cross-segment negative reads
	// without rewriting canonical rows or enlarging streaming merge budgets.
	// During busy catch-up, also yield after each lightweight routing turn so
	// continuous leaf publication cannot permanently starve history merges.
	// Yield after bounded routing turns in both busy and idle modes so
	// continuous routing catch-up cannot starve Stage-2 history merges.
	// Idle mode allows two routing turns (e.g. one light + one heavy) before
	// yielding a guaranteed history compaction slot.
	lightRoutingLimit := routingCompactionFairShareInterval
	if !busy {
		lightRoutingLimit = idleRoutingCompactionFairShareInterval
	}
	deferLightRouting := r.compactionBudget.routingCompactionTurns >= lightRoutingLimit
	deferHeavyRouting := deferLightRouting || r.compactionBudget.heavyRoutingCompactionTurns >= heavyRoutingCompactionFairShareInterval
	runLightRouting := func() (bool, error) {
		// Alternate the two lightweight families. Returning after every
		// successful small batch used to starve metadata until all sources
		// were covered, leaving expensive query fallback for hours.
		small := func() (bool, error) {
			minTip, minTipErr := r.smallSystemRoutingMinTipSources(busy)
			if minTipErr != nil {
				return false, minTipErr
			}
			return refreshSmallSystemHistoryRoutingWithMinTipContext(ctx, r.cfg.Dir, busy, minTip)
		}
		metadata := func() (bool, error) { return refreshMetadataHistoryRoutingContext(ctx, r.cfg.Dir, busy) }
		families := []func() (bool, error){small, metadata}
		if r.compactionBudget.preferMetadata {
			families[0], families[1] = families[1], families[0]
		}
		for _, refresh := range families {
			built, routeErr := refresh()
			if routeErr != nil {
				return false, routeErr
			}
			if built {
				r.compactionBudget.preferMetadata = !r.compactionBudget.preferMetadata
				r.compactionBudget.lightRoutingSinceHeavy++
				r.compactionBudget.routingCompactionTurns++
				r.compactionBudget.nonEventCompactionTurns++
				return true, nil
			}
		}
		return false, nil
	}
	runHeavyRouting := func() (bool, bool, error) {
		built, expansionDenied, routeErr := r.refreshHeavyHistoryRouting(ctx, busy, routingLimits)
		if routeErr != nil {
			return false, expansionDenied, routeErr
		}
		if built {
			r.compactionBudget.lightRoutingSinceHeavy = 0
			r.compactionBudget.heavyRoutingCompactionTurns++
			r.compactionBudget.routingCompactionTurns++
			r.compactionBudget.nonEventCompactionTurns++
			return true, false, nil
		}
		return false, expansionDenied, nil
	}
	if r.cfg.HistoryDataset == SegmentDatasetStateDomainChange {
		if !r.cfg.RetainObsoleteSegments {
			pruned, pruneErr := pruneRetiredHistoryRoutingContext(ctx, r.cfg.Dir, r.compactionBudget.routingRetiredCursor)
			if pruneErr != nil {
				return total, pruneErr
			}
			r.compactionBudget.routingRetiredCursor = pruned.Next
		}
		// Give heavy/sharded account routing a guaranteed fair-share slot after
		// heavyRoutingLightFairShareInterval light-routing turns so an ongoing
		// light-routing backlog cannot permanently starve account-routing catch-up.
		preferHeavyNow := !deferHeavyRouting && r.compactionBudget.lightRoutingSinceHeavy >= heavyRoutingLightFairShareInterval
		if preferHeavyNow {
			built, expansionDenied, routeErr := runHeavyRouting()
			if routeErr != nil {
				return total, routeErr
			}
			if built {
				return HistoryCompactionResult{Dataset: SegmentDatasetStateDomainChange, RoutingBuilt: true}, nil
			}
			if expansionDenied {
				return HistoryCompactionResult{Deferred: true, DeferReason: "import-load"}, nil
			}
			r.compactionBudget.lightRoutingSinceHeavy = 0
		}
		if !deferLightRouting {
			built, routeErr := runLightRouting()
			if routeErr != nil {
				return total, routeErr
			}
			if built {
				return HistoryCompactionResult{Dataset: SegmentDatasetStateDomainChange, RoutingBuilt: true}, nil
			}
		}
		if !deferHeavyRouting && !preferHeavyNow {
			built, expansionDenied, routeErr := runHeavyRouting()
			if routeErr != nil {
				return total, routeErr
			}
			if built {
				return HistoryCompactionResult{Dataset: SegmentDatasetStateDomainChange, RoutingBuilt: true}, nil
			}
			if expansionDenied {
				// A fresh storage or CPU/memory rejection supersedes this pass's
				// initial admission. Do not start a different heavy job.
				return HistoryCompactionResult{Deferred: true, DeferReason: "import-load"}, nil
			}
		}
	}
	if r.compactionBudget.outerMetrics == nil {
		r.compactionBudget.outerMetrics = newHistoryCompactionOuterMetrics(r.cfg.MetricsNamespace)
	}
	cfg := CompactionConfig{
		outerMetrics:       r.compactionBudget.outerMetrics,
		ReferenceContainer: r.cfg.HistoryReferenceContainer,
		MaxSteps:           r.cfg.CompactMaxSteps,
		DeleteObsolete:     !r.cfg.RetainObsoleteSegments,
		ETLBufferLimit:     r.cfg.ETL.BufferLimit,
	}
	drain := !catchingUp
	idleHealthy := false
	if busy {
		cfg.BusyLeafOnly = true
		cfg.MaxInputBytes = busyHistoryCompactionInputBytes
		cfg.MaxInputLogicalBytes = busyHistoryCompactionLogicalBytes
		cfg.MaxInputRecords = busyHistoryCompactionInputRecords
		cfg.MaxSources = busyHistoryCompactionSources
		cfg.SourceWorkers = busyHistoryCompactionSourceWorkers
		if !cfg.ReferenceContainer {
			if r.compactionBudget.inputCosts == nil {
				r.compactionBudget.inputCosts = newHistoryCompactionCostCache()
			}
			cfg.inputCostCache = r.compactionBudget.inputCosts
		}
		drain = false
	} else {
		if catchingUp {
			cfg.MinSteps = r.cfg.CompactMaxSteps
		}
		idleHealthy = r.historyLoadPermitsMerge()
		if !cfg.ReferenceContainer && r.cfg.HistoryDataset == SegmentDatasetStateDomainChange {
			cfg.MaxInputBytes = idleHistoryCompactionMaxInputBytes
			cfg.MaxInputRecords = idleHistoryCompactionMaxInputRecords
			cfg.MaxSources = idleHistoryCompactionMaxSources
			if idleHealthy {
				cfg.SourceWorkers = idleHistoryCompactionSourceWorkers
				cfg.CompressionWorkers = min(idleHistoryCompactionCompressionWorkers, max(1, runtime.GOMAXPROCS(0)))
			} else {
				cfg.SourceWorkers = busyHistoryCompactionSourceWorkers
			}
			if r.compactionBudget.inputCosts == nil {
				r.compactionBudget.inputCosts = newHistoryCompactionCostCache()
			}
			cfg.inputCostCache = r.compactionBudget.inputCosts
		}
	}
	effectiveMaxPasses := r.cfg.MaxCompactionPasses
	if !busy && drain && idleHealthy && r.cfg.HistoryDataset == SegmentDatasetStateDomainChange &&
		effectiveMaxPasses > 0 && effectiveMaxPasses < idleHeavyStep1BacklogMaxPasses {
		step1Count, err := r.manifestStep1HistoryCount()
		if err != nil {
			return total, err
		}
		if step1Count >= idleHeavyStep1BacklogThreshold {
			effectiveMaxPasses = idleHeavyStep1BacklogMaxPasses
		}
	}
	for {
		if err := contextError(ctx); err != nil {
			return total, err
		}
		result, err := CompactHistoryDomainContext(withOmitV12HistoryIndex(ctx, r.cfg.OmitV12HistoryIndex), r.cfg.Dir, r.cfg.HistoryDataset, cfg)
		if err != nil {
			return total, err
		}
		if !result.Merged {
			if !busy && drain && !result.Deferred && result.DeferReason == "" && !result.proofFiltered && result.manifestGeneration > 0 {
				r.compactionBudget.historyCompactIdleGen = result.manifestGeneration
			}
			if !total.Merged && !total.RoutingBuilt {
				if (deferLightRouting || deferHeavyRouting) && r.cfg.HistoryDataset == SegmentDatasetStateDomainChange {
					r.compactionBudget.historyCompactIdleGen = 0
					r.compactionBudget.routingCompactionTurns = 0
					r.compactionBudget.heavyRoutingCompactionTurns = 0
					if deferLightRouting {
						built, routeErr := runLightRouting()
						if routeErr != nil {
							return total, routeErr
						}
						if built {
							return HistoryCompactionResult{Dataset: SegmentDatasetStateDomainChange, RoutingBuilt: true}, nil
						}
					}
					built, expansionDenied, routeErr := r.refreshHeavyHistoryRouting(ctx, busy, routingLimits)
					if routeErr != nil {
						return total, routeErr
					}
					if built {
						r.compactionBudget.nonEventCompactionTurns++
						return HistoryCompactionResult{Dataset: SegmentDatasetStateDomainChange, RoutingBuilt: true}, nil
					}
					if expansionDenied {
						return HistoryCompactionResult{Deferred: true, DeferReason: "import-load"}, nil
					}
				}
				evRes, compacted, evErr := r.tryCompactEventLogs(ctx, busy)
				if evErr != nil {
					return total, evErr
				}
				if compacted {
					total.EventLogsCompacted = true
					total.EventLogCompaction = evRes
				}
				if !total.EventLogsCompacted && !busy {
					v12Res, upgraded, v12Err := r.tryUpgradeHistoryAccessorV12(ctx, busy)
					if v12Err != nil {
						return total, v12Err
					}
					if upgraded {
						total.Dataset = r.cfg.HistoryDataset
						total.AccessorsUpgradedV12 = true
						total.AccessorUpgradeV12 = v12Res
					} else {
						pruneRes, pruned, pruneErr := r.tryPruneHistoryV12Indexes(ctx, busy)
						if pruneErr != nil {
							return total, pruneErr
						}
						if pruned {
							total.Dataset = r.cfg.HistoryDataset
							total.V12IndexesPruned = true
							total.V12IndexPrune = pruneRes
						} else {
							routeRes, routeUpgraded, routeErr := r.tryUpgradeRoutingV2(ctx, busy)
							if routeErr != nil {
								return total, routeErr
							}
							if routeUpgraded {
								total.Dataset = r.cfg.HistoryDataset
								total.RoutingUpgradedV2 = true
								total.RoutingUpgradeV2 = routeRes
							} else {
								v7Res, v7Upgraded, v7Err := r.tryUpgradeHistoryV7(ctx, busy)
								if v7Err != nil {
									return total, v7Err
								}
								if v7Upgraded {
									total.Dataset = r.cfg.HistoryDataset
									total.HistoryUpgradedV7 = true
									total.HistoryUpgradeV7 = v7Res
								}
							}
						}
					}
				}
			}
			if !total.Merged {
				if total.EventLogsCompacted || total.SectionBloomsCompacted || total.AccessorsUpgradedV12 || total.V12IndexesPruned || total.RoutingUpgradedV2 || total.HistoryUpgradedV7 {
					total.DeferReason = ""
					return total, nil
				}
				total = result
			}
			return total, nil
		}
		r.compactionBudget.historyCompactIdleGen = 0
		r.compactionBudget.routingCompactionTurns = 0
		r.compactionBudget.heavyRoutingCompactionTurns = 0
		r.compactionBudget.nonEventCompactionTurns++
		mergeHistoryCompactionResult(&total, result)
		if !drain || effectiveMaxPasses > 0 && uint64(total.MergePasses) >= effectiveMaxPasses {
			return total, nil
		}
		// Any bonus merge pass under heavy step=1 backlog must re-verify
		// cancellation, live sync status, and storage headroom before starting.
		if r.cfg.MaxCompactionPasses > 0 && uint64(total.MergePasses) >= r.cfg.MaxCompactionPasses {
			if err := contextError(ctx); err != nil {
				return total, err
			}
			if r.syncActive() || r.historySyncBudgetActive() || !r.historyLoadPermitsMerge() {
				return total, nil
			}
		}
	}
}

func (r *Runner) manifestStep1HistoryCount() (int, error) {
	manifest, err := loadProductionManifestReadOnly(r.cfg.Dir)
	if os.IsNotExist(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	historyCfg, ok := DefaultDomainRegistry().Dataset(r.cfg.HistoryDataset)
	if !ok {
		return 0, nil
	}
	count := 0
	for _, ref := range manifest.Segments {
		if ref.normalizedDataset() == historyCfg.Dataset &&
			ref.Kind == SegmentHistory &&
			historyCfg.IsHistoryBinarySegmentPath(ref.Path) &&
			ref.effectiveAggregationSteps() == 1 {
			count++
		}
	}
	return count, nil
}
