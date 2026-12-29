package snapshots

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"

	"github.com/tronprotocol/go-tron/core/maintenance"
)

var errNoHistoryToExpire = errors.New("snapshots: no cold state-history segments older than expiry cutoff")

func txSpanOverlapsAny(fromTx, toTx uint64, spans []SegmentRef) bool {
	for _, s := range spans {
		if fromTx <= s.ToTxNum && s.FromTxNum <= toTx {
			return true
		}
	}
	return false
}

// HistoryExpiryResult summarizes one rolling V7+V13 expiry mutation applied to
// manifest.json for non-archive modes (full / blocks / minimal).
type HistoryExpiryResult struct {
	ExpiredHistorySegments int
	RetiredSegments        int
	RetiredRoutingSegments int
	PreviousVisibleTxStart uint64
	NewVisibleTxStart      uint64
	NewVisibleTxEnd        uint64
	ExpiredThroughBlock    uint64
	HasExpiredThroughBlock bool
	// SkippedStale is true when Phase 1 found qualifying expired segments but
	// Phase 2 observed a concurrent manifest rewrite before publication, so
	// callers should retry promptly rather than advancing their expiry timer.
	SkippedStale bool
	Manifest     *Manifest
}

// readHistorySegmentBlockBounds reads the first and last StateTxRange entries
// from a V7 (.seg) state-history segment without scanning its data pages.
func readHistorySegmentBlockBounds(ctx context.Context, dir string, ref SegmentRef) (stateTxRangeSegmentBounds, error) {
	if err := contextError(ctx); err != nil {
		return stateTxRangeSegmentBounds{}, err
	}
	if ref.normalizedDataset() != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return stateTxRangeSegmentBounds{}, fmt.Errorf("snapshots: history block bounds require state-domain-change history segment, got %s/%s", ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return stateTxRangeSegmentBounds{}, err
	}
	segFile, segSize, segHdr, err := openHistorySegmentForReadWithCacheLimitContext(ctx, dir, ref, 0)
	if err != nil {
		return stateTxRangeSegmentBounds{}, err
	}
	defer segFile.Close()

	count, payloadOffset, err := stateDomainChangeBinaryTxRangeTableBoundsAt(segFile, segSize, ref, segHdr)
	if err != nil {
		return stateTxRangeSegmentBounds{}, err
	}
	if count == 0 {
		return stateTxRangeSegmentBounds{}, nil
	}
	if payloadOffset > math.MaxInt64 {
		return stateTxRangeSegmentBounds{}, fmt.Errorf("snapshots: history segment %q tx range table exceeds int64", ref.Path)
	}
	firstRow, err := readStateDomainChangeBinaryTxRangeAt(segFile, ref, segHdr.version, 0)
	if err != nil {
		return stateTxRangeSegmentBounds{}, err
	}
	lastRow := firstRow
	if count > 1 {
		lastRow, err = readStateDomainChangeBinaryTxRangeAt(segFile, ref, segHdr.version, count-1)
		if err != nil {
			return stateTxRangeSegmentBounds{}, err
		}
	}
	if lastRow.BlockNum < firstRow.BlockNum {
		return stateTxRangeSegmentBounds{}, fmt.Errorf("snapshots: history segment %q tx ranges are not sorted", ref.Path)
	}
	return stateTxRangeSegmentBounds{
		firstBlock: firstRow.BlockNum,
		lastBlock:  lastRow.BlockNum,
		hasBlocks:  true,
	}, nil
}

// ApplyRollingHistoryExpiry mutates next in place to expire the oldest
// contiguous prefix of cold V7+V13 state-domain-change history pairs whose
// entire block span lies strictly below expireBeforeBlock (lastBlock < expireBeforeBlock).
//
// Expired history segments, their matching V13 (.kv) / legacy companions, and
// any active history routing shards with FromTxNum < newVisibleTxStart are
// moved from next.Segments into next.Retired, and next.VisibleTxStart advances
// monotonically to preserve manifest v4 invariants.
//
// boundsByPath optionally provides precomputed block bounds keyed by segment
// Path (used by ExpireHistoryBeforeBlock to keep disk I/O outside
// manifestPublicationMu). When boundsByPath is nil and dir != "", bounds are
// probed directly from disk.
func ApplyRollingHistoryExpiry(
	dir string,
	next *Manifest,
	expireBeforeBlock uint64,
	boundsByPath map[string]stateTxRangeSegmentBounds,
) (*HistoryExpiryResult, error) {
	if next == nil {
		return nil, errors.New("snapshots: nil manifest for rolling history expiry")
	}
	res := &HistoryExpiryResult{
		PreviousVisibleTxStart: next.VisibleTxStart,
		NewVisibleTxStart:      next.VisibleTxStart,
		NewVisibleTxEnd:        next.VisibleTxEnd,
	}
	if expireBeforeBlock == 0 || len(next.Segments) == 0 {
		return res, nil
	}

	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		return nil, errors.New("snapshots: state-domain-change domain missing from registry")
	}

	var historyRefs []SegmentRef
	for _, ref := range next.Segments {
		if ref.normalizedDataset() == SegmentDatasetStateDomainChange && ref.Kind == SegmentHistory {
			historyRefs = append(historyRefs, ref)
		}
	}
	if len(historyRefs) == 0 {
		return res, nil
	}
	sort.Slice(historyRefs, func(i, j int) bool {
		if historyRefs[i].FromTxNum != historyRefs[j].FromTxNum {
			return historyRefs[i].FromTxNum < historyRefs[j].FromTxNum
		}
		return historyRefs[i].ToTxNum < historyRefs[j].ToTxNum
	})

	// Expire only a contiguous prefix from the oldest active history segment so
	// [VisibleTxStart, VisibleTxEnd] stays gap-free and monotonic. Segments with
	// an empty StateTxRange table (count == 0 -> !bounds.hasBlocks) contain
	// nothing to retain and are expired without blocking subsequent segments.
	expiredCount := 0
	var maxExpiredBlock uint64
	hasExpiredBlock := false
	for _, href := range historyRefs {
		var (
			bounds stateTxRangeSegmentBounds
			found  bool
		)
		if boundsByPath != nil {
			bounds, found = boundsByPath[href.Path]
		} else if dir != "" {
			var err error
			bounds, err = readHistorySegmentBlockBounds(context.Background(), dir, href)
			if err != nil {
				if expiredCount > 0 {
					break
				}
				return nil, err
			}
			found = true
		}
		if !found {
			break
		}
		if bounds.hasBlocks {
			if bounds.lastBlock >= expireBeforeBlock {
				break
			}
			if !hasExpiredBlock || bounds.lastBlock > maxExpiredBlock {
				maxExpiredBlock = bounds.lastBlock
				hasExpiredBlock = true
			}
		}
		expiredCount++
	}
	if expiredCount == 0 {
		return res, nil
	}

	expiredHistory := historyRefs[:expiredCount]
	remainingHistory := historyRefs[expiredCount:]

	// Determine the new monotonic VisibleTxStart.
	newVisibleStart := next.VisibleTxStart
	newVisibleEnd := next.VisibleTxEnd
	if len(remainingHistory) > 0 {
		if remainingHistory[0].FromTxNum > newVisibleStart {
			newVisibleStart = remainingHistory[0].FromTxNum
		}
	} else {
		maxExpiredTo := expiredHistory[len(expiredHistory)-1].ToTxNum
		target := maxExpiredTo
		if target < math.MaxUint64 {
			target++
		}
		if target > newVisibleStart {
			newVisibleStart = target
		}
		if newVisibleEnd < newVisibleStart {
			newVisibleEnd = newVisibleStart
		}
	}

	// Build exact identity sets for expired history segments and their companions.
	retireSet := make(map[segmentRefKey]struct{}, expiredCount*2)
	for _, href := range expiredHistory {
		retireSet[makeSegmentRefKey(href)] = struct{}{}
		if accRef, ok := cfg.HistoryAccessorRef(next, href); ok {
			retireSet[makeSegmentRefKey(accRef)] = struct{}{}
		}
		if idxRef, ok := cfg.HistoryIndexRef(next, href); ok {
			retireSet[makeSegmentRefKey(idxRef)] = struct{}{}
		}
	}

	// Any active history routing shard that begins below newVisibleStart (or
	// overlaps an expired history segment) must also retire so manifest
	// validation (seg.FromTxNum >= VisibleTxStart) remains valid and readers
	// never consult stale routing covering retired segments.
	var retiredRouting int
	for _, ref := range next.Segments {
		if !isHistoryRoutingSegmentKind(ref.Kind) || ref.normalizedDataset() != SegmentDatasetStateDomainChange {
			continue
		}
		if ref.FromTxNum < newVisibleStart || txSpanOverlapsAny(ref.FromTxNum, ref.ToTxNum, expiredHistory) {
			retireSet[makeSegmentRefKey(ref)] = struct{}{}
			retiredRouting++
		}
	}

	// Defensive guard: never advance VisibleTxStart past any surviving active
	// non-latest, non-block-numbered segment (outside state-domain-change).
	registry := DefaultDomainRegistry()
	for _, ref := range next.Segments {
		if _, retiring := retireSet[makeSegmentRefKey(ref)]; retiring {
			continue
		}
		if isBlockNumberedSegmentKind(ref.Kind) {
			continue
		}
		if dcfg, ok := registry.ConfigForRef(ref); ok && dcfg.HasLatest && next.LatestStateTxNum > 0 &&
			(ref.Kind == SegmentLatest || ref.Kind == SegmentAccessor || ref.Kind == SegmentBTree) {
			continue
		}
		if ref.FromTxNum < newVisibleStart {
			newVisibleStart = ref.FromTxNum
		}
	}
	if newVisibleStart < next.VisibleTxStart {
		newVisibleStart = next.VisibleTxStart
	}

	kept := make([]SegmentRef, 0, len(next.Segments)-len(retireSet))
	var movedToRetired int
	for _, ref := range next.Segments {
		if _, retiring := retireSet[makeSegmentRefKey(ref)]; retiring {
			next.Retired = append(next.Retired, ref)
			movedToRetired++
			continue
		}
		kept = append(kept, ref)
	}
	next.Segments = kept
	next.Retired = dedupeSegmentRefsInPlace(next.Retired)
	next.VisibleTxStart = newVisibleStart
	next.VisibleTxEnd = newVisibleEnd

	res.ExpiredHistorySegments = expiredCount
	res.RetiredSegments = movedToRetired
	res.RetiredRoutingSegments = retiredRouting
	res.NewVisibleTxStart = newVisibleStart
	res.NewVisibleTxEnd = newVisibleEnd
	res.ExpiredThroughBlock = maxExpiredBlock
	res.HasExpiredThroughBlock = hasExpiredBlock
	return res, nil
}

// ExpireHistoryBeforeBlock expires all cold V7+V13 state-domain-change history
// segments strictly older than expireBeforeBlock via publisher.
//
// Disk probes of segment StateTxRange bounds execute outside manifestPublicationMu;
// inside the publisher's serialized commit, ApplyRollingHistoryExpiry re-checks
// the live manifest so concurrent compaction or publication is handled safely.
func ExpireHistoryBeforeBlock(
	ctx context.Context,
	dir string,
	publisher *ManifestPublisher,
	expireBeforeBlock uint64,
	priority PublishPriority,
) (*HistoryExpiryResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if dir == "" {
		return nil, errors.New("snapshots: empty snapshot directory for history expiry")
	}
	if publisher == nil {
		return nil, errors.New("snapshots: nil ManifestPublisher for history expiry")
	}
	if expireBeforeBlock == 0 {
		return &HistoryExpiryResult{}, nil
	}

	// Phase 1: Read-only manifest load & O(1) header/tx-range bounds probe outside lock.
	current, err := loadProductionManifestReadOnly(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return &HistoryExpiryResult{}, nil
		}
		return nil, err
	}
	var historyRefs []SegmentRef
	for _, ref := range current.Segments {
		if ref.normalizedDataset() == SegmentDatasetStateDomainChange && ref.Kind == SegmentHistory {
			historyRefs = append(historyRefs, ref)
		}
	}
	if len(historyRefs) == 0 {
		return &HistoryExpiryResult{
			PreviousVisibleTxStart: current.VisibleTxStart,
			NewVisibleTxStart:      current.VisibleTxStart,
			NewVisibleTxEnd:        current.VisibleTxEnd,
			Manifest:               current,
		}, nil
	}
	sort.Slice(historyRefs, func(i, j int) bool {
		if historyRefs[i].FromTxNum != historyRefs[j].FromTxNum {
			return historyRefs[i].FromTxNum < historyRefs[j].FromTxNum
		}
		return historyRefs[i].ToTxNum < historyRefs[j].ToTxNum
	})

	boundsByPath := make(map[string]stateTxRangeSegmentBounds)
	qualifying := 0
	for _, href := range historyRefs {
		bounds, berr := readHistorySegmentBlockBounds(ctx, dir, href)
		if berr != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			// Stop prefix on boundary probe error without discarding already-proven
			// expired prefix segments (e.g. concurrent compaction replaced the next segment).
			if qualifying > 0 {
				break
			}
			return nil, fmt.Errorf("snapshots: probe history bounds for expiry %q: %w", href.Path, berr)
		}
		boundsByPath[href.Path] = bounds
		if bounds.hasBlocks && bounds.lastBlock >= expireBeforeBlock {
			break
		}
		qualifying++
	}
	if qualifying == 0 {
		return &HistoryExpiryResult{
			PreviousVisibleTxStart: current.VisibleTxStart,
			NewVisibleTxStart:      current.VisibleTxStart,
			NewVisibleTxEnd:        current.VisibleTxEnd,
			Manifest:               current,
		}, nil
	}

	// Phase 2: Durable atomic manifest mutation via ManifestPublisher.
	var applied *HistoryExpiryResult
	published, err := publisher.Publish(ctx, ManifestMutation{
		Lane:            maintenance.LaneStateHistory,
		Kind:            MutationExpireHistory,
		Priority:        priority,
		RequireExisting: true,
		Apply: func(next *Manifest) error {
			res, applyErr := ApplyRollingHistoryExpiry("", next, expireBeforeBlock, boundsByPath)
			if applyErr != nil {
				return applyErr
			}
			if res.ExpiredHistorySegments == 0 {
				return errNoHistoryToExpire
			}
			applied = res
			return nil
		},
	})
	if errors.Is(err, errNoHistoryToExpire) {
		return &HistoryExpiryResult{
			PreviousVisibleTxStart: current.VisibleTxStart,
			NewVisibleTxStart:      current.VisibleTxStart,
			NewVisibleTxEnd:        current.VisibleTxEnd,
			SkippedStale:           true,
		}, nil
	}
	if err != nil {
		return nil, err
	}
	if applied == nil {
		applied = &HistoryExpiryResult{}
	}
	applied.Manifest = published
	return applied, nil
}

// ApplyFastDropHistoryThroughTx mutates next in place when a non-archive node
// fast-drops a sealed journal extent covering [.., throughTxNum]. It retires
// all active state-domain-change history segments (and their companions and
// overlapping/preceding history routing shards) with ToTxNum <= throughTxNum
// and advances next.VisibleTxStart to at least throughTxNum+1 (clamping
// next.VisibleTxEnd >= next.VisibleTxStart) so manifest.json never advertises
// an uncovered gap between an earlier active segment and a later retained extent.
func ApplyFastDropHistoryThroughTx(next *Manifest, throughTxNum uint64) (*HistoryExpiryResult, error) {
	if next == nil {
		return nil, errors.New("snapshots: nil manifest for fast-drop history expiry")
	}
	res := &HistoryExpiryResult{
		PreviousVisibleTxStart: next.VisibleTxStart,
		NewVisibleTxStart:      next.VisibleTxStart,
		NewVisibleTxEnd:        next.VisibleTxEnd,
	}
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		return nil, errors.New("snapshots: state-domain-change domain missing from registry")
	}

	targetStart := throughTxNum
	if targetStart < math.MaxUint64 {
		targetStart++
	}
	newVisibleStart := max(next.VisibleTxStart, targetStart)
	newVisibleEnd := max(next.VisibleTxEnd, newVisibleStart)

	var expiredHistory []SegmentRef
	for _, ref := range next.Segments {
		if ref.normalizedDataset() == SegmentDatasetStateDomainChange && ref.Kind == SegmentHistory && ref.ToTxNum <= throughTxNum {
			expiredHistory = append(expiredHistory, ref)
		}
	}

	retireSet := make(map[segmentRefKey]struct{}, len(expiredHistory)*2)
	for _, href := range expiredHistory {
		retireSet[makeSegmentRefKey(href)] = struct{}{}
		if accRef, ok := cfg.HistoryAccessorRef(next, href); ok {
			retireSet[makeSegmentRefKey(accRef)] = struct{}{}
		}
		if idxRef, ok := cfg.HistoryIndexRef(next, href); ok {
			retireSet[makeSegmentRefKey(idxRef)] = struct{}{}
		}
	}

	var retiredRouting int
	for _, ref := range next.Segments {
		if !isHistoryRoutingSegmentKind(ref.Kind) || ref.normalizedDataset() != SegmentDatasetStateDomainChange {
			continue
		}
		if ref.FromTxNum < newVisibleStart || txSpanOverlapsAny(ref.FromTxNum, ref.ToTxNum, expiredHistory) {
			retireSet[makeSegmentRefKey(ref)] = struct{}{}
			retiredRouting++
		}
	}

	// Defensive guard: never advance VisibleTxStart past any surviving active
	// non-latest, non-block-numbered segment.
	registry := DefaultDomainRegistry()
	for _, ref := range next.Segments {
		if _, retiring := retireSet[makeSegmentRefKey(ref)]; retiring {
			continue
		}
		if isBlockNumberedSegmentKind(ref.Kind) {
			continue
		}
		if dcfg, ok := registry.ConfigForRef(ref); ok && dcfg.HasLatest && next.LatestStateTxNum > 0 &&
			(ref.Kind == SegmentLatest || ref.Kind == SegmentAccessor || ref.Kind == SegmentBTree) {
			continue
		}
		if ref.FromTxNum < newVisibleStart {
			newVisibleStart = ref.FromTxNum
		}
	}
	if newVisibleStart < next.VisibleTxStart {
		newVisibleStart = next.VisibleTxStart
	}
	if newVisibleEnd < newVisibleStart {
		newVisibleEnd = newVisibleStart
	}

	if len(retireSet) == 0 && newVisibleStart == next.VisibleTxStart && newVisibleEnd == next.VisibleTxEnd {
		return res, nil
	}

	kept := make([]SegmentRef, 0, len(next.Segments)-len(retireSet))
	var movedToRetired int
	for _, ref := range next.Segments {
		if _, retiring := retireSet[makeSegmentRefKey(ref)]; retiring {
			next.Retired = append(next.Retired, ref)
			movedToRetired++
			continue
		}
		kept = append(kept, ref)
	}
	next.Segments = kept
	next.Retired = dedupeSegmentRefsInPlace(next.Retired)
	next.VisibleTxStart = newVisibleStart
	next.VisibleTxEnd = newVisibleEnd

	res.ExpiredHistorySegments = len(expiredHistory)
	res.RetiredSegments = movedToRetired
	res.RetiredRoutingSegments = retiredRouting
	res.NewVisibleTxStart = newVisibleStart
	res.NewVisibleTxEnd = newVisibleEnd
	return res, nil
}
