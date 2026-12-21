package snapshots

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"time"

	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

const (
	defaultSectionBloomCompactionTargetSections = uint64(4096) // 8,388,608 blocks per compacted segment
	defaultSectionBloomCompactionMaxSources     = 4096
	defaultSectionBloomCompactionMinSources     = 2
	defaultSectionBloomCompactionMaxSourceBytes = uint64(64 << 20)
	idleSectionBloomCompactionMinSources        = 16
)

// SectionBloomCompactionConfig controls lossless compaction of adjacent small
// section-bloom V1 segments into wider multi-section V1 segments.
type SectionBloomCompactionConfig struct {
	TargetSections         uint64
	MaxSourceSegments      int
	MinSourceSegments      int
	MaxSourceBytes         uint64
	ETL                    RestoreETLOptions
	RetainObsoleteSegments bool
	DryRun                 bool
}

func (c SectionBloomCompactionConfig) withDefaults() SectionBloomCompactionConfig {
	if c.TargetSections == 0 {
		c.TargetSections = defaultSectionBloomCompactionTargetSections
	}
	if c.MaxSourceSegments <= 0 {
		c.MaxSourceSegments = defaultSectionBloomCompactionMaxSources
	}
	if c.MinSourceSegments < 2 {
		c.MinSourceSegments = defaultSectionBloomCompactionMinSources
	}
	if c.MaxSourceBytes == 0 {
		c.MaxSourceBytes = defaultSectionBloomCompactionMaxSourceBytes
	}
	return c
}

// SectionBloomCompactionResult reports one bounded section-bloom compaction batch.
type SectionBloomCompactionResult struct {
	Compacted       bool   `json:"compacted"`
	DryRun          bool   `json:"dryRun,omitempty"`
	FromBlock       uint64 `json:"fromBlock"`
	ToBlock         uint64 `json:"toBlock"`
	SourceSegments  int    `json:"sourceSegments"`
	SourceBytes     uint64 `json:"sourceBytes"`
	NewBytes        uint64 `json:"newBytes"`
	Rows            uint64 `json:"rows"`
	DeletedFiles    int    `json:"deletedFiles"`
	RetiredTrimmed  int    `json:"retiredTrimmed"`
	Generation      uint64 `json:"generation"`
	ElapsedDuration time.Duration
}

type sectionBloomCompactionSelection struct {
	fromBlock   uint64
	toBlock     uint64
	sources     []SegmentRef
	sourceBytes uint64
}

func sectionBloomSegmentSectionCount(ref SegmentRef) (uint64, bool) {
	if validateSectionBloomFullSectionRange(ref) != nil {
		return 0, false
	}
	blocksPerSection := uint64(rawdb.SectionBloomBlockPerSection)
	fromSec := ref.FromTxNum / blocksPerSection
	toSec := ref.ToTxNum / blocksPerSection
	if toSec < fromSec {
		return 0, false
	}
	return toSec - fromSec + 1, true
}

func sectionBloomRefsByFromAsc(manifest *Manifest) []SegmentRef {
	if manifest == nil {
		return nil
	}
	refs := make([]SegmentRef, 0)
	for _, ref := range manifest.Segments {
		if ref.Kind != SegmentSectionBloom || ref.normalizedDataset() != SegmentDatasetSectionBloom {
			continue
		}
		refs = append(refs, ref)
	}
	sort.Slice(refs, func(i, j int) bool {
		if refs[i].FromTxNum != refs[j].FromTxNum {
			return refs[i].FromTxNum < refs[j].FromTxNum
		}
		if refs[i].ToTxNum != refs[j].ToTxNum {
			return refs[i].ToTxNum < refs[j].ToTxNum
		}
		return refs[i].Path < refs[j].Path
	})
	return refs
}

func sectionBloomRefsInRange(manifest *Manifest, fromBlock, toBlock uint64) []SegmentRef {
	var out []SegmentRef
	for _, ref := range sectionBloomRefsByFromAsc(manifest) {
		if ref.ToTxNum < fromBlock || ref.FromTxNum > toBlock {
			continue
		}
		out = append(out, ref)
	}
	return out
}

func selectSectionBloomCompactionRun(manifest *Manifest, cfg SectionBloomCompactionConfig) (sectionBloomCompactionSelection, bool) {
	cfg = cfg.withDefaults()
	refs := sectionBloomRefsByFromAsc(manifest)
	if len(refs) < cfg.MinSourceSegments {
		return sectionBloomCompactionSelection{}, false
	}
	hasPrev := false
	var maxPrevTo uint64
	for i := 0; i < len(refs); {
		secCount, ok := sectionBloomSegmentSectionCount(refs[i])
		overlapsPrev := hasPrev && maxPrevTo >= refs[i].FromTxNum
		overlapsNext := i+1 < len(refs) && refs[i+1].FromTxNum <= refs[i].ToTxNum
		if !ok || secCount >= cfg.TargetSections || refs[i].Size > cfg.MaxSourceBytes || overlapsPrev || overlapsNext {
			if !hasPrev || refs[i].ToTxNum > maxPrevTo {
				maxPrevTo = refs[i].ToTxNum
				hasPrev = true
			}
			i++
			continue
		}
		run := []SegmentRef{refs[i]}
		totalSections := secCount
		totalBytes := refs[i].Size
		j := i + 1
		for j < len(refs) && len(run) < cfg.MaxSourceSegments {
			cur := refs[j]
			prev := run[len(run)-1]
			if prev.ToTxNum == ^uint64(0) || cur.FromTxNum != prev.ToTxNum+1 {
				break
			}
			// If the following segment overlaps cur, stop before cur so we
			// never consume an ambiguous overlap pair.
			if j+1 < len(refs) && refs[j+1].FromTxNum <= cur.ToTxNum {
				break
			}
			curSections, curOK := sectionBloomSegmentSectionCount(cur)
			if !curOK || curSections >= cfg.TargetSections {
				break
			}
			if totalSections+curSections > cfg.TargetSections {
				break
			}
			if totalBytes+cur.Size > cfg.MaxSourceBytes {
				break
			}
			run = append(run, cur)
			totalSections += curSections
			totalBytes += cur.Size
			j++
		}
		if len(run) >= cfg.MinSourceSegments {
			return sectionBloomCompactionSelection{
				fromBlock:   run[0].FromTxNum,
				toBlock:     run[len(run)-1].ToTxNum,
				sources:     run,
				sourceBytes: totalBytes,
			}, true
		}
		for k := i; k < j; k++ {
			if !hasPrev || refs[k].ToTxNum > maxPrevTo {
				maxPrevTo = refs[k].ToTxNum
				hasPrev = true
			}
		}
		i = j
	}
	return sectionBloomCompactionSelection{}, false
}

// CompactSectionBloomsContext merges one bounded contiguous run of small V1
// section-bloom segments into a single reader-compatible multi-section V1
// segment, atomically updates manifest.json, and optionally unlinks + trims the
// retired source files.
func CompactSectionBloomsContext(ctx context.Context, dir string, cfg SectionBloomCompactionConfig) (SectionBloomCompactionResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return SectionBloomCompactionResult{}, err
	}
	if dir == "" {
		return SectionBloomCompactionResult{}, errors.New("snapshots: section-bloom compaction directory is empty")
	}
	cfg = cfg.withDefaults()
	if !cfg.DryRun {
		if pending, jErr := hasPendingHistoryMigrationJournal(dir); jErr != nil {
			return SectionBloomCompactionResult{}, jErr
		} else if pending {
			return SectionBloomCompactionResult{}, errPendingHistoryMigrationJournal
		}
	}
	started := time.Now()

	manifest, err := loadProductionManifestReadOnly(dir)
	if err != nil {
		return SectionBloomCompactionResult{}, err
	}
	sel, ok := selectSectionBloomCompactionRun(manifest, cfg)
	if !ok {
		return SectionBloomCompactionResult{Generation: manifest.Generation}, nil
	}
	if cfg.DryRun {
		return SectionBloomCompactionResult{
			Compacted:      false,
			DryRun:         true,
			FromBlock:      sel.fromBlock,
			ToBlock:        sel.toBlock,
			SourceSegments: len(sel.sources),
			SourceBytes:    sel.sourceBytes,
			Generation:     manifest.Generation,
		}, nil
	}

	pending := newPendingOutputScope(dir)
	compacted := false
	postRenameUncertain := false
	defer func() {
		if compacted || postRenameUncertain {
			pending.Release()
			return
		}
		created := pending.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(dir, manifest, created...)
	}()

	endBuild := beginPendingSnapshotBuild(dir)
	defer endBuild()

	mergedRef, rowCount, err := buildMergedSectionBloomSegmentWithScope(ctx, dir, sel, cfg.ETL, pending)
	if err == nil {
		pending.PinRefs(mergedRef)
	}
	endBuild()
	if err != nil {
		return SectionBloomCompactionResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return SectionBloomCompactionResult{}, err
	}
	if err := CheckSectionBloomSegment(dir, mergedRef); err != nil {
		return SectionBloomCompactionResult{}, fmt.Errorf("snapshots: verify compacted section-bloom [%d,%d]: %w", sel.fromBlock, sel.toBlock, err)
	}
	if err := ctx.Err(); err != nil {
		return SectionBloomCompactionResult{}, err
	}

	published, err := publishSectionBloomCompactionManifest(dir, sel, mergedRef)
	if err != nil {
		if isManifestPostRenameSyncError(err) {
			postRenameUncertain = true
		}
		return SectionBloomCompactionResult{}, err
	}
	compacted = true
	pending.Release()

	deletedFiles := 0
	retiredTrimmed := 0
	if !cfg.RetainObsoleteSegments {
		unlinked, delErr := deleteObsoleteEventLogCompactionFiles(dir, sel.sources, nil, []SegmentRef{mergedRef})
		deletedFiles = len(unlinked)
		if delErr == nil && len(unlinked) > 0 {
			paths := make(map[string]struct{}, len(unlinked))
			for p := range unlinked {
				paths[p] = struct{}{}
			}
			if trimmed, _, trimErr := trimUnlinkedEventLogRetiredManifestWithRefsAndRetry(dir, paths, unlinked); trimErr == nil {
				retiredTrimmed = trimmed
			}
		}
	}

	return SectionBloomCompactionResult{
		Compacted:       true,
		FromBlock:       sel.fromBlock,
		ToBlock:         sel.toBlock,
		SourceSegments:  len(sel.sources),
		SourceBytes:     sel.sourceBytes,
		NewBytes:        mergedRef.Size,
		Rows:            rowCount,
		DeletedFiles:    deletedFiles,
		RetiredTrimmed:  retiredTrimmed,
		Generation:      published.Generation,
		ElapsedDuration: time.Since(started),
	}, nil
}

func buildMergedSectionBloomSegmentWithScope(ctx context.Context, dir string, sel sectionBloomCompactionSelection, opts RestoreETLOptions, ownerScope *pendingOutputScope) (SegmentRef, uint64, error) {
	ref := SegmentRef{
		Dataset:   SegmentDatasetSectionBloom,
		Kind:      SegmentSectionBloom,
		FromTxNum: sel.fromBlock,
		ToTxNum:   sel.toBlock,
		Path:      filepath.ToSlash(SectionBloomSegmentPath(sel.fromBlock, sel.toBlock)),
	}
	if err := validateSectionBloomRef(ref); err != nil {
		return SegmentRef{}, 0, err
	}
	collector, err := etl.NewCollector(opts.collectorOptions())
	if err != nil {
		return SegmentRef{}, 0, err
	}
	defer collector.Close()

	var rowCount uint64
	var maxSteps uint64
	for _, src := range sel.sources {
		if err := ctx.Err(); err != nil {
			return SegmentRef{}, 0, err
		}
		if src.AggregationSteps > maxSteps {
			maxSteps = src.AggregationSteps
		}
		seg, err := OpenSectionBloomSegment(dir, src)
		if err != nil {
			return SegmentRef{}, 0, fmt.Errorf("snapshots: open source section-bloom %q: %w", src.Path, err)
		}
		var iterErr error
		if seg.header.rowCount > 0 {
			iterErr = seg.IterateRows(func(section, bitIndex uint64, raw []byte) error {
				if err := putSectionBloomRowToETL(collector, section, bitIndex, raw); err != nil {
					return err
				}
				rowCount++
				return nil
			})
		}
		closeErr := seg.Close()
		if iterErr != nil {
			return SegmentRef{}, 0, fmt.Errorf("snapshots: read source section-bloom %q: %w", src.Path, iterErr)
		}
		if closeErr != nil {
			return SegmentRef{}, 0, closeErr
		}
	}
	out, err := writeSectionBloomSegmentFromETLWithScope(dir, ref, collector, rowCount, ownerScope)
	if err != nil {
		return SegmentRef{}, 0, err
	}
	out.AggregationSteps = maxSteps + 1
	return out, rowCount, nil
}

func publishSectionBloomCompactionManifest(dir string, sel sectionBloomCompactionSelection, mergedRef SegmentRef) (*Manifest, error) {
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()

	guard, err := verifyAndSyncPhysicalSegmentRefsWithGuard(dir, []SegmentRef{mergedRef}, nil)
	if err != nil {
		return nil, err
	}
	canonRoot := guard.canonRoot
	if pending, jErr := hasPendingHistoryMigrationJournal(canonRoot); jErr != nil {
		return nil, jErr
	} else if pending {
		return nil, errPendingHistoryMigrationJournal
	}
	current, err := loadProductionManifestReadOnly(canonRoot)
	if err != nil {
		return nil, err
	}
	currentInRange := sectionBloomRefsInRange(current, sel.fromBlock, sel.toBlock)
	if !reflect.DeepEqual(currentInRange, sel.sources) {
		return nil, fmt.Errorf("snapshots: section-bloom refs in [%d,%d] changed concurrently at manifest generation %d", sel.fromBlock, sel.toBlock, current.Generation)
	}

	replacedSet := make(map[string]struct{}, len(sel.sources))
	for _, ref := range sel.sources {
		replacedSet[ref.Path] = struct{}{}
	}
	segments := make([]SegmentRef, 0, len(current.Segments)-len(sel.sources)+1)
	var newlyRetired []SegmentRef
	for _, ref := range current.Segments {
		if _, remove := replacedSet[ref.Path]; remove {
			newlyRetired = append(newlyRetired, ref)
			continue
		}
		segments = append(segments, ref)
	}
	segments = append(segments, mergedRef)

	retired := make([]SegmentRef, 0, len(current.Retired)+len(newlyRetired))
	existingRetired := make(map[SegmentRef]struct{}, len(current.Retired)+len(newlyRetired))
	for _, ref := range current.Retired {
		retired = append(retired, ref)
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
	if err := publishManifestLockedWithGuard(dir, next, guard); err != nil {
		return nil, err
	}
	return next, nil
}
