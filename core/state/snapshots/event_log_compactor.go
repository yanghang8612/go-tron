package snapshots

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/common"
)

const (
	defaultEventLogCompactionTargetBlocks       = uint64(65_536)
	defaultEventLogCompactionMaxSourceSegments  = 128
	defaultEventLogCompactionMaxSourceMainBytes = uint64(256 << 20)
	defaultEventLogCompactionMinV5MergeSegments = 16
	defaultEventLogCompactionMaxSpan            = uint64(320_000)
	eventLogCompactionMetricsPrefix             = defaultColdSnapshotMetrics + "event_log_compaction/"
	maxEventLogGuardActiveBindingsPerRetired    = 16
)

var (
	eventLogCompactionMergesCounter       = metrics.NewRegisteredCounter(eventLogCompactionMetricsPrefix+"merges", nil)
	eventLogCompactionSourceSegsCounter   = metrics.NewRegisteredCounter(eventLogCompactionMetricsPrefix+"source_segments", nil)
	eventLogCompactionBytesBeforeCounter  = metrics.NewRegisteredCounter(eventLogCompactionMetricsPrefix+"bytes_before", nil)
	eventLogCompactionBytesAfterCounter   = metrics.NewRegisteredCounter(eventLogCompactionMetricsPrefix+"bytes_after", nil)
	eventLogCompactionBytesSavedCounter   = metrics.NewRegisteredCounter(eventLogCompactionMetricsPrefix+"bytes_saved", nil)
	eventLogCompactionDeletedFilesCounter = metrics.NewRegisteredCounter(eventLogCompactionMetricsPrefix+"deleted_files", nil)
	eventLogCompactionLastDurationGauge   = metrics.NewRegisteredGauge(eventLogCompactionMetricsPrefix+"last_duration_ns", nil)

	testEventLogCleanupGuardActiveChecks    atomic.Int64
	testEventLogCleanupGuardManifestReads   atomic.Int64
	testBeforeEventLogCompactionCleanupHook func(dir string, published []SegmentRef, sources []SegmentRef)
)

// eventLogCleanupGuard enforces lock-bound manifest generation + digest,
// per-file O(1) active V8 replacement identity bindings, and exact verified
// retired source identity bindings inside deleteObsoleteEventLogCompactionFilesWithGuard.
type eventLogCleanupGuard struct {
	expectedGen                uint64
	expectedDigest             [32]byte
	activeByRetired            map[string][]verifiedActiveV8Binding
	verifiedSources            map[string]verifiedActiveV8Binding
	requireVerifiedMainSources bool
}

// EventLogCompactionConfig controls bounded compaction of cold V8+V3 event-log
// pairs into 65k-block V8 main segments + V3 split-block bloom filter sidecars.
type EventLogCompactionConfig struct {
	TargetBlocks           uint64
	MaxSourceSegments      int
	MaxSourceMainBytes     uint64
	MinV5MergeSegments     int
	RetainObsoleteSegments bool
	DryRun                 bool
	VerificationCache      *ChainFreezerVerificationCache
	// TxHashResolver is optionally attached to the pinned rewrite reader.
	TxHashResolver EventLogTxHashResolver
	// MinFromBlockHint lets a long-lived runner skip already-settled V8+V3 prefixes
	// without reopening their file headers on every pass.
	MinFromBlockHint uint64
	// NewestFirst selects the highest-block eligible run first (sweeping down
	// from dense high blocks) instead of ascending from block 0.
	NewestFirst bool
	// MaxToBlockHint bounds NewestFirst probes below already-settled high blocks.
	MaxToBlockHint uint64
	// AuthenticatedFrontier prevents merging anchored segments at or below the
	// local authenticated chain frontier with anchored segments ahead of that
	// frontier so compaction never replaces a locally verifiable SourceBlockHash
	// anchor with an ahead-of-chain anchor.
	HasAuthenticatedFrontier bool
	AuthenticatedFrontier    uint64
	// DeferRetiredTrim skips the second manifest publish after unlinking
	// replaced event-log files and returns the unlinked paths in
	// EventLogCompactionResult.UnlinkedPaths so the caller can piggyback their
	// retired-list removal onto the next compaction publish.
	DeferRetiredTrim bool
	// PendingRetiredTrim carries previously unlinked event-log paths to prune
	// from manifest.Retired inside this compaction's atomic manifest publish.
	PendingRetiredTrim []string
	// PendingRetiredTrimRefs carries the exact previously unlinked SegmentRefs
	// (returned in EventLogCompactionResult.UnlinkedRefs) proving deletion
	// identity before removing matching entries from manifest.Retired.
	PendingRetiredTrimRefs []SegmentRef
	pendingRetiredTrimRefs map[string]SegmentRef
}

func (c EventLogCompactionConfig) withDefaults() EventLogCompactionConfig {
	if c.TargetBlocks == 0 {
		c.TargetBlocks = defaultEventLogCompactionTargetBlocks
	}
	if c.TargetBlocks > defaultEventLogCompactionMaxSpan {
		c.TargetBlocks = defaultEventLogCompactionMaxSpan
	}
	if c.MaxSourceSegments <= 0 {
		c.MaxSourceSegments = defaultEventLogCompactionMaxSourceSegments
	}
	if c.MaxSourceMainBytes == 0 {
		c.MaxSourceMainBytes = defaultEventLogCompactionMaxSourceMainBytes
	}
	if c.MinV5MergeSegments <= 0 {
		c.MinV5MergeSegments = defaultEventLogCompactionMinV5MergeSegments
	}
	return c
}

// EventLogCompactionResult summarizes one bounded event-log compaction pass.
type EventLogCompactionResult struct {
	Compacted                bool                  `json:"compacted"`
	DryRun                   bool                  `json:"dryRun"`
	FromBlock                uint64                `json:"fromBlock"`
	ToBlock                  uint64                `json:"toBlock"`
	SourceSegments           int                   `json:"sourceSegments"`
	SourceIndexSegments      int                   `json:"sourceIndexSegments"`
	SourceMainBytes          uint64                `json:"sourceMainBytes"`
	SourceIndexBytes         uint64                `json:"sourceIndexBytes"`
	NewMainBytes             uint64                `json:"newMainBytes"`
	NewIndexBytes            uint64                `json:"newIndexBytes"`
	BytesSaved               int64                 `json:"bytesSaved"`
	DeletedFiles             int                   `json:"deletedFiles"`
	RetiredTrimmed           int                   `json:"retiredTrimmed"`
	UnlinkedPaths            []string              `json:"-"`
	UnlinkedRefs             []SegmentRef          `json:"-"`
	RetryableRetiredTrimRefs []SegmentRef          `json:"-"`
	unlinkedRefs             map[string]SegmentRef `json:"-"`
	retryableRetiredTrimRefs map[string]SegmentRef `json:"-"`
	Generation               uint64                `json:"generation"`
	Segments                 []SegmentRef          `json:"segments,omitempty"`
}

type eventLogCompactionSelection struct {
	sources         []SegmentRef
	replacedIndexes []SegmentRef
	fromBlock       uint64
	toBlock         uint64
	sourceMainBytes uint64
	sourceIdxBytes  uint64
}

// HasPotentialEventLogCompaction performs a cheap manifest + 8-byte magic probe
// to report whether at least one event-log compaction batch is ready.
func HasPotentialEventLogCompaction(dir string, cfg EventLogCompactionConfig) (bool, error) {
	manifest, err := loadProductionManifestReadOnly(dir)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_, ok, err := selectEventLogCompactionRun(dir, manifest, cfg.withDefaults())
	return ok, err
}

// CompactEventLogs compacts one bounded contiguous run of legacy/small event-log
// segments into a verified V5 main segment + V3 bloom filter sidecar.
func CompactEventLogs(dir string, cfg EventLogCompactionConfig) (EventLogCompactionResult, error) {
	return CompactEventLogsContext(context.Background(), dir, cfg)
}

// CompactEventLogsContext is the cancellable form of CompactEventLogs.
func CompactEventLogsContext(ctx context.Context, dir string, cfg EventLogCompactionConfig) (EventLogCompactionResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return EventLogCompactionResult{}, err
	}
	if dir == "" {
		return EventLogCompactionResult{}, errors.New("snapshots: event-log compaction directory is empty")
	}
	cfg = cfg.withDefaults()
	pendingTrimPaths, pendingTrimRefMap, err := resolvePendingRetiredTrimInput(cfg.PendingRetiredTrim, cfg.PendingRetiredTrimRefs, cfg.pendingRetiredTrimRefs)
	if err != nil {
		return EventLogCompactionResult{}, err
	}
	if !cfg.DryRun {
		if pending, jErr := hasPendingHistoryMigrationJournal(dir); jErr != nil {
			return EventLogCompactionResult{}, jErr
		} else if pending {
			return EventLogCompactionResult{}, errPendingHistoryMigrationJournal
		}
	}
	started := time.Now()

	manifest, err := loadProductionManifestReadOnly(dir)
	if err != nil {
		return EventLogCompactionResult{}, err
	}
	sel, ok, err := selectEventLogCompactionRun(dir, manifest, cfg)
	if err != nil {
		return EventLogCompactionResult{}, err
	}
	if !ok {
		return EventLogCompactionResult{Generation: manifest.Generation}, nil
	}
	if cfg.DryRun {
		return EventLogCompactionResult{
			Compacted:           false,
			DryRun:              true,
			FromBlock:           sel.fromBlock,
			ToBlock:             sel.toBlock,
			SourceSegments:      len(sel.sources),
			SourceIndexSegments: len(sel.replacedIndexes),
			SourceMainBytes:     sel.sourceMainBytes,
			SourceIndexBytes:    sel.sourceIdxBytes,
			Generation:          manifest.Generation,
		}, nil
	}
	if err := ctx.Err(); err != nil {
		return EventLogCompactionResult{}, err
	}

	pinned := newPinnedManager(dir, manifestLookupView(manifest), cfg.VerificationCache)
	if cfg.TxHashResolver != nil {
		pinned.SetEventLogTxHashResolver(cfg.TxHashResolver)
	}
	reader, release, err := pinEventLogRewriteReader(pinned)
	if err != nil {
		return EventLogCompactionResult{}, err
	}
	released := false
	releaseReader := func() {
		if !released {
			released = true
			release()
		}
	}
	defer releaseReader()

	pending := newPendingOutputScope(dir)
	compacted := false
	postRenameUncertain := false
	defer func() {
		if compacted || postRenameUncertain {
			pending.Release()
			return
		}
		created := pending.ReleaseForCleanup()
		releaseReader()
		reclaimUnreferencedBuiltOutputs(dir, manifest, created...)
	}()
	endBuild := beginPendingSnapshotBuild(dir)
	defer endBuild()
	v8Ref, idxRef, verifiedSourceBindings, err := buildAnchoredEventLogCompactPairContextWithProofAndScope(ctx, reader, dir, sel.fromBlock, sel.toBlock, sel.sources, pending)
	if err == nil {
		pending.PinRefs(v8Ref, idxRef)
	}
	endBuild()
	releaseReader()
	if err != nil {
		return EventLogCompactionResult{}, err
	}

	var maxSourceSteps uint64
	for _, s := range sel.sources {
		if s.AggregationSteps > maxSourceSteps {
			maxSourceSteps = s.AggregationSteps
		}
	}
	nextSteps := maxSourceSteps + 1
	v8Ref.AggregationSteps = nextSteps
	idxRef.AggregationSteps = nextSteps
	if err := ctx.Err(); err != nil {
		return EventLogCompactionResult{}, err
	}
	if err := verifyEventLogIndexSegmentAgainstEventLogs(dir, idxRef, []SegmentRef{v8Ref}); err != nil {
		return EventLogCompactionResult{}, fmt.Errorf("snapshots: verify compacted V8+V3 event-log pair: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return EventLogCompactionResult{}, err
	}

	publishRefs := []SegmentRef{v8Ref, idxRef}
	beforeTotal := sel.sourceMainBytes + sel.sourceIdxBytes
	afterTotal := v8Ref.Size + idxRef.Size
	saved := signedByteSavings(beforeTotal, afterTotal)
	buildCommittedResult := func(gen uint64, deletedFiles int, retiredTrimmed int, unlinkedMap map[string]SegmentRef, retryMap map[string]SegmentRef) EventLogCompactionResult {
		var uPaths []string
		var uSlice []SegmentRef
		if len(unlinkedMap) > 0 {
			uPaths = make([]string, 0, len(unlinkedMap))
			for p := range unlinkedMap {
				uPaths = append(uPaths, p)
			}
			sort.Strings(uPaths)
			uSlice = make([]SegmentRef, 0, len(uPaths))
			for _, p := range uPaths {
				uSlice = append(uSlice, unlinkedMap[p])
			}
		}
		var rSlice []SegmentRef
		if len(retryMap) > 0 {
			rKeys := make([]string, 0, len(retryMap))
			for p := range retryMap {
				rKeys = append(rKeys, p)
			}
			sort.Strings(rKeys)
			rSlice = make([]SegmentRef, 0, len(rKeys))
			for _, p := range rKeys {
				rSlice = append(rSlice, retryMap[p])
			}
		}
		return EventLogCompactionResult{
			Compacted:                true,
			FromBlock:                sel.fromBlock,
			ToBlock:                  sel.toBlock,
			SourceSegments:           len(sel.sources),
			SourceIndexSegments:      len(sel.replacedIndexes),
			SourceMainBytes:          sel.sourceMainBytes,
			SourceIndexBytes:         sel.sourceIdxBytes,
			NewMainBytes:             v8Ref.Size,
			NewIndexBytes:            idxRef.Size,
			BytesSaved:               saved,
			DeletedFiles:             deletedFiles,
			RetiredTrimmed:           retiredTrimmed,
			UnlinkedPaths:            uPaths,
			UnlinkedRefs:             uSlice,
			RetryableRetiredTrimRefs: rSlice,
			unlinkedRefs:             unlinkedMap,
			retryableRetiredTrimRefs: retryMap,
			Generation:               gen,
			Segments:                 publishRefs,
		}
	}
	published, publishedDigest, publishedBindings, pendingTrimmed, retryableTrimRefs, err := publishEventLogCompactionManifestWithPendingTrimRefsLocked(dir, sel, publishRefs, pendingTrimPaths, pendingTrimRefMap)
	if err != nil {
		if published != nil {
			compacted = true
			pending.Release()
			return buildCommittedResult(published.Generation, 0, pendingTrimmed, nil, retryableTrimRefs), err
		}
		if isManifestPostRenameSyncError(err) {
			postRenameUncertain = true
			uncertainRes := EventLogCompactionResult{
				retryableRetiredTrimRefs: retryableTrimRefs,
			}
			if len(retryableTrimRefs) > 0 {
				rKeys := make([]string, 0, len(retryableTrimRefs))
				for p := range retryableTrimRefs {
					rKeys = append(rKeys, p)
				}
				sort.Strings(rKeys)
				uncertainRes.RetryableRetiredTrimRefs = make([]SegmentRef, 0, len(rKeys))
				for _, p := range rKeys {
					uncertainRes.RetryableRetiredTrimRefs = append(uncertainRes.RetryableRetiredTrimRefs, retryableTrimRefs[p])
				}
			}
			return uncertainRes, err
		}
		return EventLogCompactionResult{}, err
	}
	compacted = true
	pending.Release()
	if cfg.VerificationCache != nil {
		if err := cfg.VerificationCache.recordTrustedEventLogs(dir, idxRef, []SegmentRef{v8Ref}); err != nil {
			return buildCommittedResult(published.Generation, 0, pendingTrimmed, nil, retryableTrimRefs), fmt.Errorf("snapshots: record compacted event-log verification proof: %w", err)
		}
		var obsoleteIndexes []SegmentRef
		for _, oldIdx := range sel.replacedIndexes {
			if oldIdx.Path != idxRef.Path {
				obsoleteIndexes = append(obsoleteIndexes, oldIdx)
			}
		}
		if len(obsoleteIndexes) > 0 {
			cfg.VerificationCache.pruneEventLogIndexRecords(obsoleteIndexes)
		}
	}

	var deletedFiles int
	retiredTrimmed := pendingTrimmed
	publishedGen := published.Generation
	var unlinkedRefs map[string]SegmentRef
	if !cfg.RetainObsoleteSegments {
		if hook := testBeforeEventLogCompactionCleanupHook; hook != nil {
			hook(dir, publishRefs, sel.sources)
		}
		var replacementBindings []verifiedActiveV8Binding
		if b, ok := publishedBindings[v8Ref.Path]; ok {
			replacementBindings = append(replacementBindings, b)
		}
		if b, ok := publishedBindings[idxRef.Path]; ok && idxRef.Path != v8Ref.Path {
			replacementBindings = append(replacementBindings, b)
		}
		activeByRetired := make(map[string][]verifiedActiveV8Binding, len(sel.sources)+len(sel.replacedIndexes))
		if len(replacementBindings) > 0 {
			for _, src := range sel.sources {
				if src.Path != "" {
					activeByRetired[src.Path] = replacementBindings
				}
			}
			for _, oldIdx := range sel.replacedIndexes {
				if oldIdx.Path != "" {
					activeByRetired[oldIdx.Path] = replacementBindings
				}
			}
		}
		cleanupGuard := &eventLogCleanupGuard{
			expectedGen:                published.Generation,
			expectedDigest:             publishedDigest,
			activeByRetired:            activeByRetired,
			verifiedSources:            verifiedSourceBindings,
			requireVerifiedMainSources: true,
		}
		deletedRefs, derr := deleteObsoleteEventLogCompactionFilesWithGuard(dir, sel.sources, sel.replacedIndexes, publishRefs, syncSnapshotOutputDirHook, cleanupGuard)
		deletedFiles = len(deletedRefs)
		if derr != nil {
			return buildCommittedResult(publishedGen, deletedFiles, retiredTrimmed, deletedRefs, retryableTrimRefs), derr
		}
		if deletedFiles > 0 {
			if cfg.DeferRetiredTrim {
				unlinkedRefs = deletedRefs
			} else {
				deletedPaths := make(map[string]struct{}, len(deletedRefs))
				for p := range deletedRefs {
					deletedPaths[p] = struct{}{}
				}
				trimmedManifest, trimmedNow, retryNow, err := trimUnlinkedEventLogRetiredManifestCore(dir, false, 0, deletedPaths, deletedRefs)
				if trimmedManifest != nil {
					publishedGen = trimmedManifest.Generation
				}
				retiredTrimmed += trimmedNow
				if err != nil {
					mergedRetry := make(map[string]SegmentRef, len(retryableTrimRefs)+len(retryNow)+len(deletedRefs))
					for p, r := range retryableTrimRefs {
						mergedRetry[p] = r
					}
					for p, r := range retryNow {
						mergedRetry[p] = r
					}
					for p, r := range deletedRefs {
						mergedRetry[p] = r
					}
					return buildCommittedResult(publishedGen, deletedFiles, retiredTrimmed, deletedRefs, mergedRetry), err
				}
				if len(retryNow) > 0 {
					if retryableTrimRefs == nil {
						retryableTrimRefs = make(map[string]SegmentRef, len(retryNow))
					}
					for p, r := range retryNow {
						retryableTrimRefs[p] = r
					}
				}
			}
		}
	}

	res := buildCommittedResult(publishedGen, deletedFiles, retiredTrimmed, unlinkedRefs, retryableTrimRefs)
	eventLogCompactionMergesCounter.Inc(1)
	eventLogCompactionSourceSegsCounter.Inc(int64(res.SourceSegments))
	eventLogCompactionBytesBeforeCounter.Inc(coldSnapshotUintGauge(beforeTotal))
	eventLogCompactionBytesAfterCounter.Inc(coldSnapshotUintGauge(afterTotal))
	if saved > 0 {
		eventLogCompactionBytesSavedCounter.Inc(saved)
	}
	if deletedFiles > 0 {
		eventLogCompactionDeletedFilesCounter.Inc(int64(deletedFiles))
	}
	eventLogCompactionLastDurationGauge.Update(coldSnapshotPhaseDuration(started).Nanoseconds())
	return res, nil
}

func buildAnchoredEventLogCompactPairContextWithProofAndScope(ctx context.Context, reader rawdbEventLogReaderWithAnchor, dir string, fromBlock, toBlock uint64, sources []SegmentRef, ownerScope *pendingOutputScope) (SegmentRef, SegmentRef, map[string]verifiedActiveV8Binding, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return SegmentRef{}, SegmentRef{}, nil, err
	}
	requireAnchor := false
	for _, ref := range sources {
		if ref.SourceBlockHash != "" {
			requireAnchor = true
			break
		}
	}
	var anchor common.Hash
	if requireAnchor {
		var err error
		anchor, err = requireEventLogReaderAnchor(reader, fromBlock, toBlock)
		if err != nil {
			return SegmentRef{}, SegmentRef{}, nil, err
		}
	}
	var (
		verifiedSources map[string]verifiedActiveV8Binding
		mergeProofs     []*eventLogMergeSourceProof
		err             error
	)
	if len(sources) > 0 {
		mergeProofs, err = verifyEventLogSourcesBeforeV8Build(ctx, dir, sources)
		if err != nil {
			return SegmentRef{}, SegmentRef{}, nil, err
		}
		defer closeEventLogMergeSourceProofs(mergeProofs)
		verifiedSources = make(map[string]verifiedActiveV8Binding, len(mergeProofs))
		for _, p := range mergeProofs {
			verifiedSources[p.checksum.ref.Path] = p.checksum.binding()
		}
		if binder, ok := reader.(eventLogVerifiedSourceBinder); ok {
			binder.setVerifiedEventLogSourceBindings(verifiedSources)
			defer binder.setVerifiedEventLogSourceBindings(nil)
		}
		if hook := testAfterVerifyV8MergeSourcesBeforeBuildHook; hook != nil {
			hook(dir, sources)
		}
	}
	evRef, idxRef, err := buildEventLogCompactPairFromReaderWorkersContextWithScope(ctx, reader, dir, fromBlock, toBlock, eventLogPayloadWorkers(), ownerScope)
	if err == nil && len(mergeProofs) > 0 {
		err = verifyEventLogMergeSourcesAfterBuild(ctx, mergeProofs)
	}
	if err != nil {
		return SegmentRef{}, SegmentRef{}, nil, err
	}
	if requireAnchor {
		current, err := requireEventLogReaderAnchor(reader, fromBlock, toBlock)
		if err != nil {
			return SegmentRef{}, SegmentRef{}, nil, err
		}
		if current != anchor {
			return SegmentRef{}, SegmentRef{}, nil, fmt.Errorf("snapshots: event-log compaction terminal source changed at block %d", toBlock)
		}
		evRef.SourceBlockHash = anchor.Hex()
	}
	return evRef, idxRef, verifiedSources, nil
}

type rawdbEventLogReaderWithAnchor interface {
	EventLogRangeCovered(fromBlock, toBlock uint64) (bool, error)
	IterateEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) error
}

func selectEventLogCompactionRun(dir string, manifest *Manifest, cfg EventLogCompactionConfig) (eventLogCompactionSelection, bool, error) {
	if manifest == nil {
		return eventLogCompactionSelection{}, false, nil
	}
	refs := eventLogRefs(manifest)
	if len(refs) == 0 {
		return eventLogCompactionSelection{}, false, nil
	}
	idxRefs := eventLogIndexRefs(manifest)

	mainVersionCache := make(map[int]uint32)
	mainVersion := func(i int) (uint32, error) {
		if v, ok := mainVersionCache[i]; ok {
			return v, nil
		}
		v, err := eventLogSegmentVersionFast(dir, refs[i])
		if err != nil {
			return 0, err
		}
		mainVersionCache[i] = v
		return v, nil
	}
	idxVersionCache := make(map[string]uint32)
	idxVersion := func(ref SegmentRef) (uint32, error) {
		if v, ok := idxVersionCache[ref.Path]; ok {
			return v, nil
		}
		v, err := eventLogIndexVersionFast(dir, ref)
		if err != nil {
			return 0, err
		}
		idxVersionCache[ref.Path] = v
		return v, nil
	}

	pairSpanCap := min(cfg.TargetBlocks*2, defaultEventLogCompactionMaxSpan)

	isSettled := func(i int) (bool, error) {
		if _, err := mainVersion(i); err != nil {
			return false, err
		}
		overlapping := eventLogRefsForIndex(idxRefs, refs[i])
		if len(overlapping) != 1 || overlapping[0].FromTxNum != refs[i].FromTxNum || overlapping[0].ToTxNum != refs[i].ToTxNum {
			return false, nil
		}
		if _, err := idxVersion(overlapping[0]); err != nil {
			return false, err
		}
		span := refs[i].ToTxNum - refs[i].FromTxNum + 1
		if refs[i].ToTxNum-refs[i].FromTxNum == math.MaxUint64 {
			span = math.MaxUint64
		}
		return span >= cfg.TargetBlocks || refs[i].Size >= cfg.MaxSourceMainBytes/2, nil
	}

	needsIndexRepair := func(start, end int) (bool, []SegmentRef, error) {
		fromBlock, toBlock := refs[start].FromTxNum, refs[end].ToTxNum
		overlapping := eventLogRefsForIndex(idxRefs, SegmentRef{FromTxNum: fromBlock, ToTxNum: toBlock})
		for _, idx := range overlapping {
			if _, err := idxVersion(idx); err != nil {
				return false, nil, err
			}
		}
		missing := len(overlapping) == 0 || !eventLogRangeCoveredByRefs(overlapping, fromBlock, toBlock)
		return missing, overlapping, nil
	}

	finalizeSelection := func(start, end int) (eventLogCompactionSelection, bool, error) {
		var sumBytes uint64
		for i := start; i <= end; i++ {
			sumBytes += refs[i].Size
			if _, err := mainVersion(i); err != nil {
				return eventLogCompactionSelection{}, false, err
			}
		}
		missingIdx, overlapping, err := needsIndexRepair(start, end)
		if err != nil {
			return eventLogCompactionSelection{}, false, err
		}
		fromBlock, toBlock := refs[start].FromTxNum, refs[end].ToTxNum
		count := end - start + 1
		if !missingIdx {
			span := toBlock - fromBlock + 1
			if toBlock-fromBlock == math.MaxUint64 {
				span = math.MaxUint64
			}
			if count < 2 {
				return eventLogCompactionSelection{}, false, nil
			}
			if count < cfg.MinV5MergeSegments && span < cfg.TargetBlocks/2 && sumBytes < cfg.MaxSourceMainBytes/2 {
				return eventLogCompactionSelection{}, false, nil
			}
		}

		sel := eventLogCompactionSelection{
			sources:         append([]SegmentRef(nil), refs[start:end+1]...),
			replacedIndexes: append([]SegmentRef(nil), overlapping...),
			fromBlock:       fromBlock,
			toBlock:         toBlock,
			sourceMainBytes: sumBytes,
		}
		for _, idx := range overlapping {
			sel.sourceIdxBytes += idx.Size
		}
		return sel, true, nil
	}

	if cfg.NewestFirst {
		selectNewestFirst := func(highIdx, lowIdx int) (eventLogCompactionSelection, bool, error) {
			for end := highIdx; end >= lowIdx; end-- {
				settled, err := isSettled(end)
				if err != nil {
					return eventLogCompactionSelection{}, false, err
				}
				if settled || crossesEndingIndexBoundary(idxRefs, refs[end].ToTxNum) {
					continue
				}
				start := end
				sumBytes := refs[end].Size
				anchored := refs[end].SourceBlockHash != ""
				for prev := end - 1; prev >= 0; prev-- {
					if end-prev+1 > cfg.MaxSourceSegments {
						break
					}
					if refs[prev].ToTxNum == math.MaxUint64 || refs[prev+1].FromTxNum != refs[prev].ToTxNum+1 {
						break
					}
					if (refs[prev].SourceBlockHash != "") != anchored {
						break
					}
					if anchored && cfg.HasAuthenticatedFrontier &&
						(refs[prev].ToTxNum <= cfg.AuthenticatedFrontier) != (refs[end].ToTxNum <= cfg.AuthenticatedFrontier) {
						break
					}
					prevSettled, err := isSettled(prev)
					if err != nil {
						return eventLogCompactionSelection{}, false, err
					}
					if prevSettled {
						break
					}
					spanMinusOne := refs[end].ToTxNum - refs[prev].FromTxNum
					if spanMinusOne >= cfg.TargetBlocks {
						if start != end || spanMinusOne >= pairSpanCap {
							break
						}
					}
					if sumBytes >= cfg.MaxSourceMainBytes || refs[prev].Size > cfg.MaxSourceMainBytes-sumBytes {
						break
					}
					start = prev
					sumBytes += refs[prev].Size
					if spanMinusOne >= cfg.TargetBlocks {
						break
					}
				}
				for start <= end {
					fromBlock := refs[start].FromTxNum
					crossed := false
					for _, idx := range eventLogRefsForIndex(idxRefs, SegmentRef{FromTxNum: fromBlock, ToTxNum: refs[end].ToTxNum}) {
						if idx.FromTxNum < fromBlock || idx.ToTxNum > refs[end].ToTxNum {
							crossed = true
							break
						}
					}
					if !crossed {
						break
					}
					start++
				}
				if start > end {
					continue
				}
				if sel, ok, err := finalizeSelection(start, end); err != nil || ok {
					return sel, ok, err
				}
			}
			return eventLogCompactionSelection{}, false, nil
		}

		endLimit := len(refs) - 1
		if cfg.MaxToBlockHint > 0 {
			pos := sort.Search(len(refs), func(i int) bool {
				return refs[i].ToTxNum > cfg.MaxToBlockHint
			})
			endLimit = pos - 1
		}
		if endLimit >= 0 {
			if sel, ok, err := selectNewestFirst(endLimit, 0); err != nil || ok {
				return sel, ok, err
			}
		}
		if endLimit < len(refs)-1 {
			return selectNewestFirst(len(refs)-1, endLimit+1)
		}
		return eventLogCompactionSelection{}, false, nil
	}

	startIdx := 0
	if cfg.MinFromBlockHint > 0 {
		startIdx = sort.Search(len(refs), func(i int) bool {
			return refs[i].FromTxNum >= cfg.MinFromBlockHint
		})
	}

	for start := startIdx; start < len(refs); start++ {
		settled, err := isSettled(start)
		if err != nil {
			return eventLogCompactionSelection{}, false, err
		}
		if settled || crossesStartingIndexBoundary(idxRefs, refs[start].FromTxNum) {
			continue
		}
		end := start
		sumBytes := refs[start].Size
		anchored := refs[start].SourceBlockHash != ""
		if _, err := mainVersion(start); err != nil {
			return eventLogCompactionSelection{}, false, err
		}

		for next := start + 1; next < len(refs); next++ {
			if next-start+1 > cfg.MaxSourceSegments {
				break
			}
			if refs[next-1].ToTxNum == math.MaxUint64 || refs[next].FromTxNum != refs[next-1].ToTxNum+1 {
				break
			}
			if (refs[next].SourceBlockHash != "") != anchored {
				break
			}
			if anchored && cfg.HasAuthenticatedFrontier &&
				(refs[next].ToTxNum <= cfg.AuthenticatedFrontier) != (refs[start].ToTxNum <= cfg.AuthenticatedFrontier) {
				break
			}
			nextSettled, err := isSettled(next)
			if err != nil {
				return eventLogCompactionSelection{}, false, err
			}
			if nextSettled {
				break
			}
			spanMinusOne := refs[next].ToTxNum - refs[start].FromTxNum
			if spanMinusOne >= cfg.TargetBlocks {
				if end != start || spanMinusOne >= pairSpanCap {
					break
				}
			}
			if sumBytes >= cfg.MaxSourceMainBytes || refs[next].Size > cfg.MaxSourceMainBytes-sumBytes {
				break
			}
			end = next
			sumBytes += refs[next].Size
			if spanMinusOne >= cfg.TargetBlocks {
				break
			}
		}

		for end >= start {
			toBlock := refs[end].ToTxNum
			crossed := false
			for _, idx := range eventLogRefsForIndex(idxRefs, SegmentRef{FromTxNum: refs[start].FromTxNum, ToTxNum: toBlock}) {
				if idx.FromTxNum < refs[start].FromTxNum || idx.ToTxNum > toBlock {
					crossed = true
					break
				}
			}
			if !crossed {
				break
			}
			end--
		}
		if end < start {
			continue
		}
		if sel, ok, err := finalizeSelection(start, end); err != nil || ok {
			return sel, ok, err
		}
	}
	return eventLogCompactionSelection{}, false, nil
}

func crossesStartingIndexBoundary(idxRefs []SegmentRef, fromBlock uint64) bool {
	pos := sort.Search(len(idxRefs), func(i int) bool {
		return idxRefs[i].ToTxNum >= fromBlock
	})
	for i := pos; i < len(idxRefs) && idxRefs[i].FromTxNum < fromBlock; i++ {
		if idxRefs[i].ToTxNum >= fromBlock {
			return true
		}
	}
	return false
}

func crossesEndingIndexBoundary(idxRefs []SegmentRef, toBlock uint64) bool {
	pos := sort.Search(len(idxRefs), func(i int) bool {
		return idxRefs[i].ToTxNum > toBlock
	})
	for i := pos; i < len(idxRefs) && idxRefs[i].FromTxNum <= toBlock; i++ {
		if idxRefs[i].ToTxNum > toBlock {
			return true
		}
	}
	return false
}

func eventLogSegmentVersionFast(dir string, ref SegmentRef) (uint32, error) {
	f, err := os.Open(filepath.Join(dir, ref.Path))
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var magic [8]byte
	if _, err := io.ReadFull(f, magic[:]); err != nil {
		return 0, err
	}
	if magic == eventLogMagicV8 {
		return EventLogSegmentV8Version, nil
	}
	return 0, unsupportedEventLogMagicError(magic, ref.Path)
}

func eventLogIndexVersionFast(dir string, ref SegmentRef) (uint32, error) {
	f, err := os.Open(filepath.Join(dir, ref.Path))
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var magic [8]byte
	if _, err := io.ReadFull(f, magic[:]); err != nil {
		return 0, err
	}
	if magic == eventLogIndexMagicV3 {
		return EventLogIndexV3Version, nil
	}
	return 0, unsupportedEventLogIndexMagicError(magic, ref.Path)
}

func signedByteSavings(current, candidate uint64) int64 {
	if current >= candidate {
		delta := current - candidate
		if delta > uint64(^uint64(0)>>1) {
			return int64(^uint64(0) >> 1)
		}
		return int64(delta)
	}
	delta := candidate - current
	if delta > uint64(^uint64(0)>>1) {
		return -int64(^uint64(0)>>1) - 1
	}
	return -int64(delta)
}

func publishEventLogCompactionManifest(dir string, sel eventLogCompactionSelection, publishRefs []SegmentRef) (*Manifest, error) {
	m, _, _, err := publishEventLogCompactionManifestWithPendingTrimRefs(dir, sel, publishRefs, nil, nil)
	return m, err
}

func publishEventLogCompactionManifestWithPendingTrim(dir string, sel eventLogCompactionSelection, publishRefs []SegmentRef, pendingRetiredTrim []string) (*Manifest, int, error) {
	m, trimmed, _, err := publishEventLogCompactionManifestWithPendingTrimRefs(dir, sel, publishRefs, pendingRetiredTrim, nil)
	return m, trimmed, err
}

type eventLogRetiredTrimVerifier struct {
	canonRoot      string
	allowTrim      bool
	activePaths    map[string]struct{}
	activePhys     map[string]struct{}
	publishedPaths map[string]struct{}
	publishedPhys  map[string]struct{}
	expectedRefs   map[string]SegmentRef
	syncedDirs     map[string]struct{}
}

// newEventLogRetiredTrimVerifier builds fail-closed protection sets under
// manifestPublicationMu so postponed or immediate event-log retired trimming
// verifies deletion identity, active/published non-membership, physical
// absence (ENOENT), parent directory presence, and containing-directory fsync
// before dropping any retired metadata row.
func newEventLogRetiredTrimVerifier(canonRoot string, activeSegments []SegmentRef, expectedRefs map[string]SegmentRef) *eventLogRetiredTrimVerifier {
	v := &eventLogRetiredTrimVerifier{
		canonRoot:      canonRoot,
		allowTrim:      true,
		activePaths:    make(map[string]struct{}, len(activeSegments)),
		activePhys:     make(map[string]struct{}, len(activeSegments)),
		publishedPaths: make(map[string]struct{}),
		publishedPhys:  make(map[string]struct{}),
		expectedRefs:   expectedRefs,
		syncedDirs:     make(map[string]struct{}, 4),
	}
	dirCache := make(map[string]string, 8)
	for _, ref := range activeSegments {
		if ref.Path == "" {
			continue
		}
		v.activePaths[ref.Path] = struct{}{}
		phys, err := resolveRefPhysicalPathStrictCached(canonRoot, ref.Path, dirCache, nil)
		if err != nil {
			v.allowTrim = false
			return v
		}
		v.activePhys[phys] = struct{}{}
	}
	// Preserve retired refs whenever a legacy catalog exists or published
	// manifest leases cannot be loaded cleanly.
	if catInfo, catErr := os.Lstat(filepath.Join(canonRoot, SnapshotCatalogFile)); catErr == nil {
		if !catInfo.Mode().IsRegular() {
			v.allowTrim = false
			return v
		}
		if cat, err := LoadSnapshotCatalog(canonRoot); err != nil || cat.ManifestPath == ManifestFile {
			v.allowTrim = false
			return v
		}
	} else if !os.IsNotExist(catErr) {
		v.allowTrim = false
		return v
	}
	published, err := LoadPublishedSnapshotManifests(canonRoot)
	if err != nil {
		v.allowTrim = false
		return v
	}
	for _, gen := range published {
		if gen.Manifest == nil {
			continue
		}
		for _, ref := range gen.Manifest.Segments {
			if ref.Path == "" {
				continue
			}
			v.publishedPaths[ref.Path] = struct{}{}
			phys, physErr := resolveRefPhysicalPathStrictCached(canonRoot, ref.Path, dirCache, nil)
			if physErr != nil {
				v.allowTrim = false
				return v
			}
			v.publishedPhys[phys] = struct{}{}
		}
	}
	return v
}

func resolvePendingRetiredTrimInput(paths []string, refsSlice []SegmentRef, refsMap map[string]SegmentRef) ([]string, map[string]SegmentRef, error) {
	merged := make(map[string]SegmentRef, len(refsSlice)+len(refsMap))
	for p, r := range refsMap {
		normKey, err := validateEventLogCanonicalRelPath(p)
		if err != nil {
			return nil, nil, fmt.Errorf("snapshots: invalid pending retired trim map key %q: %w", p, err)
		}
		normRef, err := validateEventLogCanonicalRelPath(r.Path)
		if err != nil {
			return nil, nil, fmt.Errorf("snapshots: invalid pending retired trim ref path %q: %w", r.Path, err)
		}
		if normKey != normRef {
			return nil, nil, fmt.Errorf("snapshots: mismatched pending retired trim key %q and ref path %q", p, r.Path)
		}
		merged[normKey] = r
	}
	for _, r := range refsSlice {
		normRef, err := validateEventLogCanonicalRelPath(r.Path)
		if err != nil {
			return nil, nil, fmt.Errorf("snapshots: invalid pending retired trim ref path %q: %w", r.Path, err)
		}
		merged[normRef] = r
	}
	if len(paths) == 0 && len(merged) == 0 {
		return nil, nil, nil
	}
	pathSet := make(map[string]struct{}, len(paths)+len(merged))
	for _, p := range paths {
		normPath, err := validateEventLogCanonicalRelPath(p)
		if err != nil {
			return nil, nil, fmt.Errorf("snapshots: invalid pending retired trim path %q: %w", p, err)
		}
		pathSet[normPath] = struct{}{}
	}
	for p := range merged {
		pathSet[p] = struct{}{}
	}
	outPaths := make([]string, 0, len(pathSet))
	for p := range pathSet {
		outPaths = append(outPaths, p)
	}
	sort.Strings(outPaths)
	return outPaths, merged, nil
}

func (v *eventLogRetiredTrimVerifier) canTrim(ref SegmentRef) (ok bool, retryable bool) {
	if v == nil || ref.Path == "" {
		return false, false
	}
	// Require a positively matched deletion identity: nil or missing
	// expectedRefs MUST NEVER authorize trimming a retired entry.
	if len(v.expectedRefs) == 0 {
		return false, false
	}
	expected, hasExpected := v.expectedRefs[ref.Path]
	if !hasExpected || ref != expected {
		return false, false
	}
	if !v.allowTrim {
		return false, true
	}
	if _, isActive := v.activePaths[ref.Path]; isActive {
		return false, false
	}
	if _, isPub := v.publishedPaths[ref.Path]; isPub {
		return false, false
	}
	normRel, _, physPath, pathErr := resolveValidatedSnapshotPath(v.canonRoot, ref.Path)
	if pathErr != nil {
		if isPermanentInvalidSnapshotPathError(pathErr) {
			return false, false
		}
		return false, true
	}
	if _, isActive := v.activePhys[physPath]; isActive {
		return false, false
	}
	if _, isPub := v.publishedPhys[physPath]; isPub {
		return false, false
	}
	if isPendingSnapshotOutput(v.canonRoot, normRel) {
		return false, true
	}
	// Confirm the file is currently absent on disk (a recreated file that was
	// subsequently retired again MUST keep its retired metadata).
	if _, statErr := os.Lstat(physPath); statErr == nil {
		return false, false
	} else if !os.IsNotExist(statErr) {
		return false, true
	}
	// Confirm the authenticated physical containing directory exists (allowing
	// documented external storage tier symlinks like state-snapshots/log ->
	// /cold/gtron/log, while still rejecting missing/unmounted tiers) and sync
	// it durably before forgetting retired metadata.
	physDir := filepath.Clean(filepath.Dir(physPath))
	physDirInfo, physDirErr := os.Lstat(physDir)
	if physDirErr != nil || !physDirInfo.IsDir() || physDirInfo.Mode()&os.ModeSymlink != 0 {
		return false, true
	}
	dirsToCheck := []struct {
		path string
		info os.FileInfo
	}{{path: physDir, info: physDirInfo}}
	lexDir := filepath.Clean(filepath.Dir(filepath.Join(v.canonRoot, filepath.FromSlash(normRel))))
	if lexDir != physDir {
		lexInfo, lexErr := os.Lstat(lexDir)
		if lexErr != nil {
			return false, true
		}
		if lexInfo.Mode()&os.ModeSymlink == 0 {
			if !lexInfo.IsDir() {
				return false, true
			}
			if !os.SameFile(physDirInfo, lexInfo) {
				dirsToCheck = append(dirsToCheck, struct {
					path string
					info os.FileInfo
				}{path: lexDir, info: lexInfo})
			}
		}
	}
	for _, entry := range dirsToCheck {
		d := entry.path
		if _, synced := v.syncedDirs[d]; !synced {
			observedGen, hadPending := observePendingDeletedDirSyncGen(v.canonRoot, d)
			if err := syncSnapshotOutputDirHook(d); err != nil {
				recordPendingDeletedDirSyncWithInfo(v.canonRoot, map[string]os.FileInfo{d: entry.info}, d)
				return false, true
			}
			clearPendingDeletedDirSyncIfGen(v.canonRoot, d, observedGen, hadPending)
			v.syncedDirs[d] = struct{}{}
		}
	}
	// Reconfirm lexical-to-physical binding and file absence after directory sync.
	if _, _, postPhys, postPathErr := resolveValidatedSnapshotPath(v.canonRoot, ref.Path); postPathErr != nil || postPhys != physPath {
		return false, true
	}
	if _, postStatErr := os.Lstat(physPath); postStatErr == nil {
		return false, false
	} else if !os.IsNotExist(postStatErr) {
		return false, true
	}
	return true, false
}

func publishEventLogCompactionManifestWithPendingTrimRefs(dir string, sel eventLogCompactionSelection, publishRefs []SegmentRef, pendingRetiredTrim []string, pendingRetiredTrimRefs map[string]SegmentRef) (*Manifest, int, map[string]SegmentRef, error) {
	m, _, _, trimmed, retryable, err := publishEventLogCompactionManifestWithPendingTrimRefsLocked(dir, sel, publishRefs, pendingRetiredTrim, pendingRetiredTrimRefs)
	return m, trimmed, retryable, err
}

func publishEventLogCompactionManifestWithPendingTrimRefsLocked(dir string, sel eventLogCompactionSelection, publishRefs []SegmentRef, pendingRetiredTrim []string, pendingRetiredTrimRefs map[string]SegmentRef) (*Manifest, [32]byte, map[string]verifiedActiveV8Binding, int, map[string]SegmentRef, error) {
	var zeroDigest [32]byte
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()

	guard, err := verifyAndSyncPhysicalSegmentRefsWithGuard(dir, publishRefs, nil)
	if err != nil {
		return nil, zeroDigest, nil, 0, nil, err
	}
	canonRoot := guard.canonRoot
	if pending, jErr := hasPendingHistoryMigrationJournal(canonRoot); jErr != nil {
		return nil, zeroDigest, nil, 0, nil, jErr
	} else if pending {
		return nil, zeroDigest, nil, 0, nil, errPendingHistoryMigrationJournal
	}
	current, err := loadProductionManifestReadOnly(canonRoot)
	if err != nil {
		return nil, zeroDigest, nil, 0, nil, err
	}
	currentEvents := eventLogRefsInRange(current, sel.fromBlock, sel.toBlock)
	currentIndexes := eventLogIndexRefsInRange(current, sel.fromBlock, sel.toBlock)
	if !reflect.DeepEqual(currentEvents, sel.sources) || !reflect.DeepEqual(currentIndexes, sel.replacedIndexes) {
		return nil, zeroDigest, nil, 0, nil, fmt.Errorf("snapshots: event-log refs in [%d,%d] changed concurrently at manifest generation %d", sel.fromBlock, sel.toBlock, current.Generation)
	}

	replacedSet := make(map[string]struct{}, len(sel.sources)+len(sel.replacedIndexes))
	for _, ref := range sel.sources {
		replacedSet[ref.Path] = struct{}{}
	}
	for _, ref := range sel.replacedIndexes {
		replacedSet[ref.Path] = struct{}{}
	}
	var pendingTrimSet map[string]struct{}
	if len(pendingRetiredTrim) > 0 {
		pendingTrimSet = make(map[string]struct{}, len(pendingRetiredTrim))
		for _, p := range pendingRetiredTrim {
			if p != "" {
				pendingTrimSet[p] = struct{}{}
			}
		}
	}

	segments := make([]SegmentRef, 0, len(current.Segments)+len(publishRefs))
	var newlyRetired []SegmentRef
	for _, ref := range current.Segments {
		if _, remove := replacedSet[ref.Path]; remove {
			newlyRetired = append(newlyRetired, ref)
			continue
		}
		segments = append(segments, ref)
	}
	segments = append(segments, publishRefs...)

	var trimVerifier *eventLogRetiredTrimVerifier
	if pendingTrimSet != nil {
		trimVerifier = newEventLogRetiredTrimVerifier(canonRoot, segments, pendingRetiredTrimRefs)
	}
	retired := make([]SegmentRef, 0, len(current.Retired)+len(newlyRetired))
	pendingTrimmed := 0
	var retryable map[string]SegmentRef
	for _, ref := range current.Retired {
		if pendingTrimSet != nil {
			if _, drop := pendingTrimSet[ref.Path]; drop {
				canDrop, canRetry := trimVerifier.canTrim(ref)
				if canDrop {
					pendingTrimmed++
					continue
				}
				if canRetry {
					if retryable == nil {
						retryable = make(map[string]SegmentRef)
					}
					retryable[ref.Path] = ref
				}
			}
		}
		retired = append(retired, ref)
	}
	// Preserve carried-over current.Retired multiplicity intact (matching
	// Aggregator.Integrate so bounded duplicate-row GC budgets are never
	// silently bypassed by unrelated event compaction); deduplicate only
	// newlyRetired rows against existing retired entries and themselves.
	existingRetired := make(map[SegmentRef]struct{}, len(retired))
	for _, ref := range retired {
		existingRetired[ref] = struct{}{}
	}
	for _, ref := range newlyRetired {
		if _, exists := existingRetired[ref]; exists {
			continue
		}
		existingRetired[ref] = struct{}{}
		retired = append(retired, ref)
	}
	sortSegments(retired)

	next := &Manifest{
		Version:                  CurrentManifestVersion,
		CommitmentScheme:         current.CommitmentScheme,
		ElementVersion:           current.ElementVersion,
		Generation:               current.Generation + 1,
		PublishedUnix:            time.Now().Unix(),
		VisibleTxStart:           current.VisibleTxStart,
		VisibleTxEnd:             current.VisibleTxEnd,
		LatestStateTxNum:         current.LatestStateTxNum,
		HistoryStagingResetEpoch: current.HistoryStagingResetEpoch,
		PagedDelegationCertified: current.PagedDelegationCertified,
		SourceRows:               current.SourceRows,
		Chain:                    cloneChainIdentity(current.Chain),
		Progress:                 cloneProgress(current.Progress),
		Segments:                 segments,
		Retired:                  retired,
	}
	publishedDigest, err := publishManifestLockedWithGuardAndDigest(dir, next, guard)
	if err != nil {
		if isManifestPostRenameSyncError(err) {
			var postRenameRetry map[string]SegmentRef
			if len(pendingRetiredTrimRefs) > 0 {
				postRenameRetry = make(map[string]SegmentRef, len(pendingRetiredTrimRefs))
				for p, ref := range pendingRetiredTrimRefs {
					postRenameRetry[p] = ref
				}
			}
			return nil, zeroDigest, nil, 0, postRenameRetry, err
		}
		return nil, zeroDigest, nil, 0, nil, err
	}
	publishedBindings := activeV8BindingsFromPublicationGuard(publishRefs, guard)
	return next, publishedDigest, publishedBindings, pendingTrimmed, retryable, nil
}

func eventLogRefsInRange(manifest *Manifest, fromBlock, toBlock uint64) []SegmentRef {
	var out []SegmentRef
	for _, ref := range eventLogRefs(manifest) {
		if ref.ToTxNum < fromBlock || ref.FromTxNum > toBlock {
			continue
		}
		out = append(out, ref)
	}
	return out
}

func eventLogIndexRefsInRange(manifest *Manifest, fromBlock, toBlock uint64) []SegmentRef {
	var out []SegmentRef
	for _, ref := range eventLogIndexRefs(manifest) {
		if ref.ToTxNum < fromBlock || ref.FromTxNum > toBlock {
			continue
		}
		out = append(out, ref)
	}
	return out
}

func deleteObsoleteEventLogCompactionFiles(dir string, sources, replacedIndexes, newRefs []SegmentRef) (map[string]SegmentRef, error) {
	return deleteObsoleteEventLogCompactionFilesWithSync(dir, sources, replacedIndexes, newRefs, syncSnapshotOutputDirHook)
}

func deleteObsoleteEventLogCompactionFilesWithSync(dir string, sources, replacedIndexes, newRefs []SegmentRef, syncDir func(string) error) (map[string]SegmentRef, error) {
	return deleteObsoleteEventLogCompactionFilesWithGuard(dir, sources, replacedIndexes, newRefs, syncDir, nil)
}

func deleteObsoleteEventLogCompactionFilesWithGuard(dir string, sources, replacedIndexes, newRefs []SegmentRef, syncDir func(string) error, cleanupGuard *eventLogCleanupGuard) (map[string]SegmentRef, error) {
	if syncDir == nil {
		syncDir = syncSnapshotDir
	}
	// Fast non-blocking probe: avoid Phase 1 full-catalog strict leaf validation
	// when a reader already holds a history read lease.
	probeRelease, ok := tryHistoryRetirement()
	if !ok {
		return nil, nil
	}
	probeRelease()

	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return nil, err
	}
	rootInfo, rootErr := os.Lstat(canonRoot)
	if rootErr != nil {
		return nil, rootErr
	}
	if !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("snapshots: snapshot root %q is not a physical directory", canonRoot)
	}
	if hasPendingSnapshotBuild(canonRoot) {
		return nil, nil
	}
	// Phase 1 (outside historyReadLeaseGate & manifestPublicationMu):
	// Strictly validate every active, new, and published segment leaf (preserving
	// R11-P1-03 fail-closed active leaf symlink rejection) and capture parent-dir
	// metadata for O(P + D) Phase 2 authentication.
	prot, stale, err := prepareRetirementProtection(canonRoot, retirementPrepareOptions{
		extraActive: newRefs,
		operation:   "event-log cleanup",
	})
	if err != nil {
		return nil, err
	}
	if stale {
		return nil, nil
	}

	// Phase 2: acquire exclusive gate + publication lock, sync durability,
	// authenticate Phase 1 protection in O(P + D) syscalls, then unlink.
	release, ok := tryHistoryRetirement()
	if !ok {
		return nil, nil
	}
	defer release()
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()
	if curCanon, rErr := resolveSnapshotRootStrict(dir); rErr != nil || curCanon != canonRoot {
		return nil, nil
	}
	if curRoot, rErr := os.Lstat(canonRoot); rErr != nil || !curRoot.IsDir() || curRoot.Mode()&os.ModeSymlink != 0 || !os.SameFile(rootInfo, curRoot) {
		return nil, nil
	}
	// Capture candidate physical paths and original fingerprints BEFORE syncDir
	// so a same-size replacement or external tier redirect occurring during
	// syncDir cannot be adopted as the deletion target.
	type preSyncEventTarget struct {
		normRel  string
		physPath string
		fp       verifiedSnapshotFileFingerprint
		exists   bool
	}
	allObsRefs := append(append([]SegmentRef(nil), sources...), replacedIndexes...)
	preSyncTargets := make(map[string]preSyncEventTarget, len(allObsRefs))
	for _, ref := range allObsRefs {
		if ref.Path == "" {
			continue
		}
		if _, seen := preSyncTargets[ref.Path]; seen {
			continue
		}
		normRel, _, physPath, pathErr := resolveValidatedSnapshotPath(canonRoot, ref.Path)
		if pathErr != nil {
			return nil, fmt.Errorf("snapshots: validate obsolete event-log file %q before sync: %w", ref.Path, pathErr)
		}
		info, statErr := os.Lstat(physPath)
		if os.IsNotExist(statErr) {
			preSyncTargets[ref.Path] = preSyncEventTarget{normRel: normRel, physPath: physPath, exists: false}
			continue
		}
		if statErr != nil {
			return nil, fmt.Errorf("snapshots: stat obsolete event-log file %q before sync: %w", ref.Path, statErr)
		}
		if !info.Mode().IsRegular() || (ref.Size > 0 && uint64(info.Size()) != ref.Size) {
			preSyncTargets[ref.Path] = preSyncEventTarget{normRel: normRel, physPath: physPath, exists: false}
			continue
		}
		preSyncTargets[ref.Path] = preSyncEventTarget{
			normRel:  normRel,
			physPath: physPath,
			fp:       snapshotFileFingerprint(info),
			exists:   true,
		}
	}

	if err := syncDir(canonRoot); err != nil {
		return nil, err
	}
	if err := syncPublishedSnapshotManifestsDir(canonRoot); err != nil {
		return nil, fmt.Errorf("snapshots: sync published manifests before event-log cleanup: %w", err)
	}
	if curCanon, rErr := resolveSnapshotRootStrict(dir); rErr != nil || curCanon != canonRoot {
		return nil, nil
	}
	if curRoot, rErr := os.Lstat(canonRoot); rErr != nil || !curRoot.IsDir() || curRoot.Mode()&os.ModeSymlink != 0 || !os.SameFile(rootInfo, curRoot) {
		return nil, nil
	}
	if hasPendingSnapshotBuild(canonRoot) {
		return nil, nil
	}
	if valid, needFallback := verifyRetirementProtectionValidLocked(canonRoot, prot); !valid {
		if !needFallback {
			return nil, nil
		}
		fallbackProt, fallbackStale, fallbackErr := prepareRetirementProtection(canonRoot, retirementPrepareOptions{
			extraActive: newRefs,
			operation:   "event-log cleanup",
		})
		if fallbackErr != nil {
			return nil, fallbackErr
		}
		if fallbackStale || fallbackProt.batchSnap.prodRawDigest != prot.batchSnap.prodRawDigest {
			return nil, nil
		}
		prot = fallbackProt
	}
	manifestBeforeFP := prot.batchSnap.prodFileFP
	allBindings := prot.allBindings
	var lockedManifestFP verifiedSnapshotFileFingerprint
	if cleanupGuard != nil {
		testEventLogCleanupGuardManifestReads.Add(1)
		curSnap, curDigest, curMFP, loadErr := readManifestSnapshotStrict(canonRoot)
		if loadErr != nil {
			return nil, loadErr
		}
		if curSnap.Generation != cleanupGuard.expectedGen || curDigest != cleanupGuard.expectedDigest {
			return nil, fmt.Errorf("snapshots: event-log cleanup manifest changed concurrently before unlink (gen=%d want=%d)", curSnap.Generation, cleanupGuard.expectedGen)
		}
		lockedManifestFP = curMFP
		manifestBeforeFP = curMFP
	}

	var loopErr error
	deleted := make(map[string]SegmentRef, len(allObsRefs))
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
	for _, ref := range allObsRefs {
		if loopErr != nil {
			break
		}
		if ref.Path == "" {
			continue
		}
		if prot.isProtectedPath(ref.Path) {
			continue
		}
		if cleanupGuard != nil && len(cleanupGuard.activeByRetired[ref.Path]) > maxEventLogGuardActiveBindingsPerRetired {
			continue
		}
		if cleanupGuard != nil && cleanupGuard.requireVerifiedMainSources && ref.Kind == SegmentEventLog && ref.normalizedDataset() == SegmentDatasetEventLog {
			if _, ok := cleanupGuard.verifiedSources[ref.Path]; !ok {
				loopErr = fmt.Errorf("snapshots: missing verified source binding for event-log segment %q before unlink", ref.Path)
				break
			}
		}
		pre, hasPre := preSyncTargets[ref.Path]
		if !hasPre || !pre.exists {
			if cleanupGuard != nil {
				if _, mustMatch := cleanupGuard.verifiedSources[ref.Path]; mustMatch {
					// If the file disappeared vs changed size/type, distinguish ENOENT cleanly.
					if _, stErr := os.Lstat(pre.physPath); stErr == nil {
						loopErr = fmt.Errorf("snapshots: retired event-log source %q changed identity after verification", ref.Path)
						break
					}
				}
			}
			continue
		}
		normRel, _, physPath, pathErr := resolveValidatedSnapshotPath(canonRoot, ref.Path)
		if pathErr != nil {
			loopErr = fmt.Errorf("snapshots: validate obsolete event-log file %q before remove: %w", ref.Path, pathErr)
			break
		}
		if physPath != pre.physPath {
			if cleanupGuard != nil {
				if _, mustMatch := cleanupGuard.verifiedSources[ref.Path]; mustMatch {
					loopErr = fmt.Errorf("snapshots: retired event-log source %q changed path after verification", ref.Path)
					break
				}
			}
			continue
		}
		if prot.isProtectedPhys(physPath) {
			continue
		}
		afterSyncInfo, statErr := os.Lstat(physPath)
		if os.IsNotExist(statErr) {
			continue
		}
		if statErr != nil {
			loopErr = fmt.Errorf("snapshots: stat obsolete event-log file %q before remove: %w", ref.Path, statErr)
			break
		}
		if !afterSyncInfo.Mode().IsRegular() || (ref.Size > 0 && uint64(afterSyncInfo.Size()) != ref.Size) {
			if cleanupGuard != nil {
				if _, mustMatch := cleanupGuard.verifiedSources[ref.Path]; mustMatch {
					loopErr = fmt.Errorf("snapshots: retired event-log source %q changed identity after verification", ref.Path)
					break
				}
			}
			continue
		}
		if !snapshotFileIdentityMatches(pre.fp, snapshotFileFingerprint(afterSyncInfo)) {
			if cleanupGuard != nil {
				if _, mustMatch := cleanupGuard.verifiedSources[ref.Path]; mustMatch {
					loopErr = fmt.Errorf("snapshots: retired event-log source %q changed identity after verification", ref.Path)
					break
				}
			}
			continue
		}
		if cleanupGuard != nil {
			if wantSrc, mustMatch := cleanupGuard.verifiedSources[ref.Path]; mustMatch {
				if physPath != wantSrc.physPath || !os.SameFile(wantSrc.stat, afterSyncInfo) || !snapshotFileIdentityMatches(wantSrc.fp, snapshotFileFingerprint(afterSyncInfo)) {
					loopErr = fmt.Errorf("snapshots: retired event-log source %q changed identity after verification", ref.Path)
					break
				}
			}
		}
		if prot.matchesProtectedBase(protectedManifestBaseKey(normRel), afterSyncInfo) {
			continue
		}
		beforeFP := pre.fp
		if err := func() error {
			endDelete, canDelete := beginPendingOutputDelete(canonRoot, normRel)
			if !canDelete {
				return nil
			}
			defer endDelete()
			finishEvict := beginEvictImmutableReadCachesForPath(canonRoot, normRel)
			defer finishEvict()
			if hook := testAfterEvictBeforeRemoveHook; hook != nil {
				hook(canonRoot, normRel, physPath)
			}
			if cleanupGuard != nil {
				// P2-05: O(1) per-file manifest stat check (re-read only on change).
				curMStat, mErr := os.Lstat(filepath.Join(canonRoot, ManifestFile))
				if mErr != nil || !curMStat.Mode().IsRegular() || !snapshotFileIdentityMatches(lockedManifestFP, snapshotFileFingerprint(curMStat)) {
					testEventLogCleanupGuardManifestReads.Add(1)
					curSnap, curDigest, curMFP, loadErr := readManifestSnapshotStrict(canonRoot)
					if loadErr != nil {
						return fmt.Errorf("snapshots: event-log cleanup manifest changed concurrently before unlink: %w", loadErr)
					}
					if curSnap.Generation != cleanupGuard.expectedGen || curDigest != cleanupGuard.expectedDigest {
						return fmt.Errorf("snapshots: event-log cleanup manifest changed concurrently before unlink (gen=%d want=%d)", curSnap.Generation, cleanupGuard.expectedGen)
					}
					lockedManifestFP = curMFP
					manifestBeforeFP = curMFP
				}
				// P1-01 + P1-02 + P2-05: O(1) check of ONLY the overlapping
				// active replacement binding(s) for THIS retired file.
				repLabel := "active event-log replacement"
				if cleanupGuard.requireVerifiedMainSources {
					repLabel = "active V8 replacement"
				}
				for _, b := range cleanupGuard.activeByRetired[ref.Path] {
					testEventLogCleanupGuardActiveChecks.Add(1)
					_, _, curActPhys, actPathErr := resolveValidatedSnapshotPath(canonRoot, b.ref.Path)
					if actPathErr != nil || curActPhys != b.physPath {
						return fmt.Errorf("snapshots: %s %q changed path before retired cleanup", repLabel, b.ref.Path)
					}
					curActStat, actStatErr := os.Lstat(curActPhys)
					if actStatErr != nil || !curActStat.Mode().IsRegular() || !os.SameFile(b.stat, curActStat) || !snapshotFileIdentityMatches(b.fp, snapshotFileFingerprint(curActStat)) {
						return fmt.Errorf("snapshots: %s %q changed identity before retired cleanup", repLabel, b.ref.Path)
					}
				}
			}
			if curCanon, rErr := resolveSnapshotRootStrict(dir); rErr != nil || curCanon != canonRoot {
				return nil
			}
			if curRoot, rErr := os.Lstat(canonRoot); rErr != nil || !curRoot.IsDir() || curRoot.Mode()&os.ModeSymlink != 0 || !os.SameFile(rootInfo, curRoot) {
				return nil
			}
			if curManifest, mErr := os.Lstat(filepath.Join(canonRoot, ManifestFile)); mErr != nil || !snapshotFileIdentityMatches(manifestBeforeFP, snapshotFileFingerprint(curManifest)) {
				return nil
			}
			dirsOK, bindErr := verifySnapshotDirBindings(canonRoot, allBindings)
			_, _, curPhys, curErr := resolveValidatedSnapshotPath(canonRoot, ref.Path)
			curInfo, curStatErr := os.Lstat(physPath)
			if cleanupGuard != nil {
				if wantSrc, mustMatch := cleanupGuard.verifiedSources[ref.Path]; mustMatch {
					if curErr != nil || curPhys != wantSrc.physPath || curStatErr != nil || !curInfo.Mode().IsRegular() ||
						!os.SameFile(wantSrc.stat, curInfo) || !snapshotFileIdentityMatches(wantSrc.fp, snapshotFileFingerprint(curInfo)) {
						return fmt.Errorf("snapshots: retired event-log source %q changed identity before unlink", ref.Path)
					}
				}
			}
			if bindErr != nil || !dirsOK || curErr != nil || curPhys != physPath || curStatErr != nil ||
				!curInfo.Mode().IsRegular() ||
				prot.matchesProtectedBase(protectedManifestBaseKey(normRel), curInfo) ||
				!snapshotFileIdentityMatches(beforeFP, snapshotFileFingerprint(curInfo)) {
				return nil
			}
			recordDeletedDirs(normRel, physPath)
			if err := os.Remove(physPath); err != nil {
				if os.IsNotExist(err) {
					return nil
				}
				return fmt.Errorf("snapshots: remove obsolete event-log file %q: %w", ref.Path, err)
			}
			deleted[ref.Path] = ref
			return nil
		}(); err != nil {
			loopErr = err
			break
		}
	}
	if _, syncErr := flushDeletedDirsWithSyncTracking(canonRoot, deletedDirs, deletedDirInfos, syncDir); syncErr != nil {
		wrappedSync := fmt.Errorf("snapshots: sync event-log cleanup directory: %w", syncErr)
		if loopErr != nil {
			return deleted, errors.Join(loopErr, wrappedSync)
		}
		return deleted, wrappedSync
	}
	if loopErr != nil {
		return deleted, loopErr
	}
	return deleted, nil
}

func trimUnlinkedEventLogRetiredManifest(dir string, deletedPaths map[string]struct{}) (int, error) {
	return trimUnlinkedEventLogRetiredManifestWithRefs(dir, deletedPaths, nil)
}

func trimUnlinkedEventLogRetiredManifestWithRefs(dir string, deletedPaths map[string]struct{}, deletedRefs map[string]SegmentRef) (int, error) {
	trimmed, _, err := trimUnlinkedEventLogRetiredManifestWithRefsAndRetry(dir, deletedPaths, deletedRefs)
	return trimmed, err
}

func trimUnlinkedEventLogRetiredManifestWithRefsAndRetry(dir string, deletedPaths map[string]struct{}, deletedRefs map[string]SegmentRef) (int, map[string]SegmentRef, error) {
	_, trimmed, retryable, err := trimUnlinkedEventLogRetiredManifestCore(dir, false, 0, deletedPaths, deletedRefs)
	return trimmed, retryable, err
}

func trimUnlinkedEventLogRetiredManifestExpectedGen(dir string, expectedGen uint64, deletedPaths map[string]struct{}, deletedRefs map[string]SegmentRef) (*Manifest, int, map[string]SegmentRef, error) {
	return trimUnlinkedEventLogRetiredManifestCore(dir, true, expectedGen, deletedPaths, deletedRefs)
}

func trimUnlinkedEventLogRetiredManifestCore(dir string, checkExpectedGen bool, expectedGen uint64, deletedPaths map[string]struct{}, deletedRefs map[string]SegmentRef) (*Manifest, int, map[string]SegmentRef, error) {
	if len(deletedPaths) == 0 && len(deletedRefs) == 0 {
		return nil, 0, nil, nil
	}
	for p := range deletedPaths {
		if _, err := validateEventLogCanonicalRelPath(p); err != nil {
			return nil, 0, nil, fmt.Errorf("snapshots: invalid retired trim path %q: %w", p, err)
		}
	}
	for p, r := range deletedRefs {
		if _, err := validateEventLogCanonicalRelPath(p); err != nil {
			return nil, 0, nil, fmt.Errorf("snapshots: invalid retired trim ref key %q: %w", p, err)
		}
		if _, err := validateEventLogCanonicalRelPath(r.Path); err != nil {
			return nil, 0, nil, fmt.Errorf("snapshots: invalid retired trim ref path %q: %w", r.Path, err)
		}
	}
	if len(deletedRefs) == 0 {
		// Fail closed without positively matched deletion identities.
		return nil, 0, nil, nil
	}
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()

	guard, err := captureManifestRootBindingGuard(dir)
	if err != nil {
		return nil, 0, nil, err
	}
	canonRoot := guard.canonRoot
	if pending, jErr := hasPendingHistoryMigrationJournal(canonRoot); jErr != nil {
		return nil, 0, nil, jErr
	} else if pending {
		return nil, 0, nil, errPendingHistoryMigrationJournal
	}
	current, err := loadProductionManifestReadOnly(canonRoot)
	if err != nil {
		return nil, 0, nil, err
	}
	if checkExpectedGen && current.Generation != expectedGen {
		return nil, 0, nil, fmt.Errorf("snapshots: event-log retired trim manifest generation changed concurrently from %d to %d", expectedGen, current.Generation)
	}
	trimVerifier := newEventLogRetiredTrimVerifier(canonRoot, current.Segments, deletedRefs)
	keptRetired := make([]SegmentRef, 0, len(current.Retired))
	trimmed := 0
	var retryable map[string]SegmentRef
	for _, ref := range current.Retired {
		wasDeleted := false
		if deletedPaths != nil {
			_, wasDeleted = deletedPaths[ref.Path]
		} else {
			_, wasDeleted = deletedRefs[ref.Path]
		}
		if wasDeleted {
			canDrop, canRetry := trimVerifier.canTrim(ref)
			if canDrop {
				trimmed++
				continue
			}
			if canRetry {
				if retryable == nil {
					retryable = make(map[string]SegmentRef)
				}
				retryable[ref.Path] = ref
			}
		}
		keptRetired = append(keptRetired, ref)
	}
	if trimmed == 0 {
		return current, 0, retryable, nil
	}
	sortSegments(keptRetired)
	next := cloneManifest(current)
	next.Generation = current.Generation + 1
	next.PublishedUnix = time.Now().Unix()
	next.Retired = keptRetired
	if err := publishManifestLockedWithGuard(dir, next, guard); err != nil {
		return nil, 0, retryable, err
	}
	return next, trimmed, retryable, nil
}
