package snapshots

import (
	"context"
	"errors"
	"runtime"
	"sort"
	"sync"
	"time"
)

const maxRetiredEventLogVerifyWorkers = 4

type mergedTxRange struct {
	from uint64
	to   uint64
}

func mergeSegmentTxRanges(refs []SegmentRef) ([]mergedTxRange, bool) {
	if len(refs) == 0 {
		return nil, false
	}
	ranges := make([]mergedTxRange, 0, len(refs))
	for _, ref := range refs {
		if ref.ToTxNum < ref.FromTxNum {
			return nil, false
		}
		ranges = append(ranges, mergedTxRange{from: ref.FromTxNum, to: ref.ToTxNum})
	}
	sort.Slice(ranges, func(i, j int) bool {
		if ranges[i].from != ranges[j].from {
			return ranges[i].from < ranges[j].from
		}
		return ranges[i].to < ranges[j].to
	})
	merged := ranges[:1]
	for _, cur := range ranges[1:] {
		last := &merged[len(merged)-1]
		if cur.from <= last.to || (last.to < ^uint64(0) && cur.from == last.to+1) {
			if cur.to > last.to {
				last.to = cur.to
			}
			continue
		}
		merged = append(merged, cur)
	}
	return merged, true
}

type mergedTxRangeSet struct {
	ranges []mergedTxRange
}

func newMergedTxRangeSet(refs []SegmentRef) (mergedTxRangeSet, bool) {
	merged, ok := mergeSegmentTxRanges(refs)
	if !ok {
		return mergedTxRangeSet{}, false
	}
	return mergedTxRangeSet{ranges: merged}, true
}

func (s mergedTxRangeSet) empty() bool {
	return len(s.ranges) == 0
}

func (s mergedTxRangeSet) coversRef(ref SegmentRef) bool {
	if ref.ToTxNum < ref.FromTxNum || len(s.ranges) == 0 {
		return false
	}
	idx := sort.Search(len(s.ranges), func(i int) bool {
		return s.ranges[i].from > ref.FromTxNum
	}) - 1
	return idx >= 0 && s.ranges[idx].to >= ref.ToTxNum
}

func (s mergedTxRangeSet) coversAll(refs []SegmentRef) bool {
	if len(refs) == 0 {
		return true
	}
	if len(s.ranges) == 0 {
		return false
	}
	for _, ref := range refs {
		if !s.coversRef(ref) {
			return false
		}
	}
	return true
}

func (s mergedTxRangeSet) overlapsRef(ref SegmentRef) bool {
	if ref.ToTxNum < ref.FromTxNum || len(s.ranges) == 0 {
		return false
	}
	idx := sort.Search(len(s.ranges), func(i int) bool {
		return s.ranges[i].to >= ref.FromTxNum
	})
	return idx < len(s.ranges) && s.ranges[idx].from <= ref.ToTxNum
}

func (s mergedTxRangeSet) filterOverlapping(candidates []SegmentRef) []SegmentRef {
	if len(candidates) == 0 || len(s.ranges) == 0 {
		return nil
	}
	out := make([]SegmentRef, 0, min(len(candidates), len(s.ranges)*2))
	for _, ref := range candidates {
		if s.overlapsRef(ref) {
			out = append(out, ref)
		}
	}
	return out
}

// TxRangesCoverAll reports whether every segment in retired has its
// [FromTxNum, ToTxNum] interval completely covered by the union of intervals
// in active. Adjacent intervals ([a,b] and [b+1,c]) coalesce as continuous
// coverage, matching compaction splits and merges.
func TxRangesCoverAll(retired, active []SegmentRef) bool {
	if len(retired) == 0 {
		return true
	}
	set, ok := newMergedTxRangeSet(active)
	if !ok || set.empty() {
		return false
	}
	return set.coversAll(retired)
}

// FilterOverlappingRefs returns every segment in candidates whose
// [FromTxNum, ToTxNum] interval intersects at least one segment in targets,
// preserving candidates' original order.
func FilterOverlappingRefs(candidates, targets []SegmentRef) []SegmentRef {
	if len(candidates) == 0 || len(targets) == 0 {
		return nil
	}
	set, ok := newMergedTxRangeSet(targets)
	if !ok || set.empty() {
		return nil
	}
	return set.filterOverlapping(candidates)
}

// VerifyActiveEventLogsForRetiredContext authenticates the active event-log
// and event-log-index replacements before retired event-log files may be
// deleted. When every retired ref's range is completely covered by active
// replacements (compaction), verification is scoped to the overlapping active
// replacements rather than scanning the entire 400+ GiB historical archive.
// Every touched companion set is re-hashed via SHA-256 from disk even when its
// semantic proof hits cache.
func VerifyActiveEventLogsForRetiredContext(
	ctx context.Context,
	dir string,
	manifest *Manifest,
	retiredEventRefs []SegmentRef,
	cache *ChainFreezerVerificationCache,
) error {
	return verifyActiveEventLogsForRetiredInternal(ctx, dir, manifest, retiredEventRefs, cache, false)
}

func verifyActiveEventLogsForRetiredInternal(
	ctx context.Context,
	dir string,
	manifest *Manifest,
	retiredEventRefs []SegmentRef,
	cache *ChainFreezerVerificationCache,
	allowMarkedUnverified bool,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if manifest == nil || len(retiredEventRefs) == 0 {
		return nil
	}
	_ = allowMarkedUnverified
	started := time.Now()
	manifest = manifestLookupView(manifest)

	var (
		activeEvents   []SegmentRef
		activeIndexes  []SegmentRef
		retiredEvents  []SegmentRef
		retiredIndexes []SegmentRef
	)
	for _, ref := range manifest.Segments {
		if ref.normalizedDataset() != SegmentDatasetEventLog {
			continue
		}
		switch ref.Kind {
		case SegmentEventLog:
			activeEvents = append(activeEvents, ref)
		case SegmentEventLogIndex:
			activeIndexes = append(activeIndexes, ref)
		}
	}
	for _, ref := range retiredEventRefs {
		switch ref.Kind {
		case SegmentEventLog:
			retiredEvents = append(retiredEvents, ref)
		case SegmentEventLogIndex:
			retiredIndexes = append(retiredIndexes, ref)
		}
	}

	activeEventRangeSet, activeEventsOK := newMergedTxRangeSet(activeEvents)
	scoped := activeEventsOK && activeEventRangeSet.coversAll(retiredEventRefs)
	if scoped && (len(retiredIndexes) > 0 || len(activeIndexes) > 0) {
		activeIndexRangeSet, activeIndexesOK := newMergedTxRangeSet(activeIndexes)
		scoped = activeIndexesOK && activeIndexRangeSet.coversAll(retiredEventRefs)
	}
	// Preserve safety if retired event refs exist without active event coverage.
	if len(retiredEvents) > 0 && len(activeEvents) == 0 {
		scoped = false
	}

	targetIndexes := activeIndexes
	targetEvents := activeEvents
	if scoped {
		retiredRangeSet, retiredOK := newMergedTxRangeSet(retiredEventRefs)
		if retiredOK {
			targetIndexes = retiredRangeSet.filterOverlapping(activeIndexes)
			targetEvents = retiredRangeSet.filterOverlapping(activeEvents)
		} else {
			targetIndexes = nil
			targetEvents = nil
		}
	}

	type indexJob struct {
		indexRef  SegmentRef
		eventRefs []SegmentRef
	}
	jobs := make([]indexJob, 0, len(targetIndexes))
	verifiedEventPaths := make(map[string]struct{}, len(targetEvents))
	for _, indexRef := range targetIndexes {
		if err := ctx.Err(); err != nil {
			return err
		}
		var covering []SegmentRef
		if _, err := visitEventSourceRefs(manifest, indexRef.FromTxNum, indexRef.ToTxNum, func(ev SegmentRef) (bool, error) {
			covering = append(covering, ev)
			return true, nil
		}); err != nil {
			return err
		}
		for _, ev := range covering {
			verifiedEventPaths[ev.Path] = struct{}{}
		}
		jobs = append(jobs, indexJob{indexRef: indexRef, eventRefs: covering})
	}

	if len(jobs) > 0 {
		workers := min(runtime.GOMAXPROCS(0), maxRetiredEventLogVerifyWorkers, len(jobs))
		workCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		jobCh := make(chan indexJob)
		var (
			wg       sync.WaitGroup
			errOnce  sync.Once
			firstErr error
		)
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				for {
					select {
					case <-workCtx.Done():
						return
					case job, ok := <-jobCh:
						if !ok {
							return
						}
						if _, err := cache.verifyEventLogIndexReauthenticatedContext(workCtx, dir, job.indexRef, job.eventRefs); err != nil {
							errOnce.Do(func() {
								firstErr = err
								cancel()
							})
							return
						}
					}
				}
			}()
		}
	send:
		for _, job := range jobs {
			select {
			case <-workCtx.Done():
				break send
			case jobCh <- job:
			}
		}
		close(jobCh)
		wg.Wait()
		if firstErr != nil {
			return firstErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	for _, eventRef := range targetEvents {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, already := verifiedEventPaths[eventRef.Path]; already {
			continue
		}
		if err := CheckEventLogSegment(dir, eventRef); err != nil {
			return err
		}
	}

	cache.persistPendingAdvisory()
	coldSnapshotLog.Info("Verified active event-log segments",
		"indexes", len(targetIndexes),
		"events", len(targetEvents),
		"totalEvents", len(activeEvents),
		"scoped", scoped,
		"elapsed", time.Since(started).Round(time.Millisecond))
	return nil
}

// VerifyActiveHistoryRoutingForRetiredContext authenticates active derived
// history-routing files corresponding to the retired routing kinds being
// removed. Each active routing file is re-read and SHA-256-authenticated from
// disk against its manifest checksum and decoded structurally, avoiding an
// O(all history accessors) full rebuild on every routine routing refresh.
func VerifyActiveHistoryRoutingForRetiredContext(
	ctx context.Context,
	dir string,
	manifest *Manifest,
	retiredRoutingRefs []SegmentRef,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if manifest == nil || len(retiredRoutingRefs) == 0 {
		return nil
	}
	started := time.Now()
	var (
		wantSmall      bool
		wantSystem     bool
		retiredAccount []SegmentRef
		retiredStorage []SegmentRef
		retiredAuxKV   []SegmentRef
		retiredMeta    []SegmentRef
	)
	for _, ref := range retiredRoutingRefs {
		switch ref.Kind {
		case SegmentSmallSystemHistoryRouting:
			wantSmall = true
		case SegmentSystemHistoryRouting:
			wantSystem = true
		case SegmentAccountHistoryRouting:
			retiredAccount = append(retiredAccount, ref)
		case SegmentStorageHistoryRouting:
			retiredStorage = append(retiredStorage, ref)
		case SegmentAuxiliaryKVHistoryRouting:
			retiredAuxKV = append(retiredAuxKV, ref)
		case SegmentMetadataHistoryRouting:
			retiredMeta = append(retiredMeta, ref)
		default:
			return errors.New("snapshots: unexpected non-routing segment in retired routing verifier")
		}
	}

	var activeAccount []SegmentRef
	var activeStorage []SegmentRef
	var activeAuxKV []SegmentRef
	var activeMeta []SegmentRef
	verified := 0
	for _, ref := range manifest.Segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		if ref.normalizedDataset() != SegmentDatasetStateDomainChange {
			continue
		}
		switch ref.Kind {
		case SegmentSmallSystemHistoryRouting:
			if !wantSmall {
				continue
			}
			if _, err := readSmallSystemHistoryRouting(ctx, dir, ref); err != nil {
				return err
			}
			verified++
		case SegmentSystemHistoryRouting:
			if !wantSystem {
				continue
			}
			if _, err := readSystemHistoryRouting(ctx, dir, ref); err != nil {
				return err
			}
			verified++
		case SegmentAccountHistoryRouting:
			if len(retiredAccount) > 0 {
				activeAccount = append(activeAccount, ref)
			}
		case SegmentStorageHistoryRouting:
			if len(retiredStorage) > 0 {
				activeStorage = append(activeStorage, ref)
			}
		case SegmentAuxiliaryKVHistoryRouting:
			if len(retiredAuxKV) > 0 {
				activeAuxKV = append(activeAuxKV, ref)
			}
		case SegmentMetadataHistoryRouting:
			if len(retiredMeta) > 0 {
				activeMeta = append(activeMeta, ref)
			}
		}
	}

	if len(retiredAccount) > 0 {
		// Account routing shards are independent range-partitioned derived
		// filters. Authenticate only overlapping active replacements rather than
		// re-hashing multi-gigabyte unrelated shards on every tail refresh.
		targetAccount := FilterOverlappingRefs(activeAccount, retiredAccount)
		for _, ref := range targetAccount {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := checkSegmentFileMetadataContext(ctx, dir, ref, true); err != nil {
				return err
			}
			reader, err := openAccountHistoryRouting(ctx, dir, ref)
			if err != nil {
				return err
			}
			_ = reader.Close()
			verified++
		}
	}

	if len(retiredStorage) > 0 {
		targetStorage := FilterOverlappingRefs(activeStorage, retiredStorage)
		for _, ref := range targetStorage {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := checkSegmentFileMetadataContext(ctx, dir, ref, true); err != nil {
				return err
			}
			reader, err := openStorageHistoryRouting(ctx, dir, ref)
			if err != nil {
				return err
			}
			_ = reader.Close()
			verified++
		}
	}

	if len(retiredAuxKV) > 0 {
		targetAuxKV := FilterOverlappingRefs(activeAuxKV, retiredAuxKV)
		for _, ref := range targetAuxKV {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := checkSegmentFileMetadataContext(ctx, dir, ref, true); err != nil {
				return err
			}
			reader, err := openAuxKVHistoryRouting(ctx, dir, ref)
			if err != nil {
				return err
			}
			_ = reader.Close()
			verified++
		}
	}

	if len(retiredMeta) > 0 {
		// Metadata routing pages are independent per-range derived filters;
		// rebuilding a compacted sub-range retires the old page while
		// intentionally letting uncovered neighbors fall back to canonical
		// history accessors. Authenticate every overlapping active replacement
		// without re-reading tens of thousands of unrelated pages.
		targetMeta := FilterOverlappingRefs(activeMeta, retiredMeta)
		for _, ref := range targetMeta {
			if err := ctx.Err(); err != nil {
				return err
			}
			if _, err := readMetadataHistoryRouting(ctx, dir, ref); err != nil {
				return err
			}
			verified++
		}
	}

	coldSnapshotLog.Info("Verified active history-routing files",
		"verified", verified,
		"totalMeta", len(activeMeta),
		"retired", len(retiredRoutingRefs),
		"elapsed", time.Since(started).Round(time.Millisecond))
	return nil
}

// VerifyActiveCallTracesForRetiredContext authenticates the active CallTraces
// (.cti / .ctr) replacements before retired CallTraces files may be unlinked.
// When retired .cti ranges are completely covered by active compacted .cti
// replacements, verification scopes strictly to the overlapping active .cti
// segments and active .ctr routing shards rather than re-hashing unrelated
// multi-terabyte history or event-log archives.
func VerifyActiveCallTracesForRetiredContext(
	ctx context.Context,
	dir string,
	manifest *Manifest,
	retiredCallTraceRefs []SegmentRef,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if manifest == nil || len(retiredCallTraceRefs) == 0 {
		return nil
	}
	started := time.Now()
	var (
		retiredIndexes  []SegmentRef
		retiredRoutings []SegmentRef
	)
	for _, ref := range retiredCallTraceRefs {
		if ref.normalizedDataset() != SegmentDatasetCallTraces {
			return errors.New("snapshots: unexpected non-call-trace segment in retired call-trace verifier")
		}
		switch ref.Kind {
		case SegmentCallTraceIndex:
			retiredIndexes = append(retiredIndexes, ref)
		case SegmentCallTraceRouting:
			retiredRoutings = append(retiredRoutings, ref)
		default:
			return errors.New("snapshots: unexpected segment kind in retired call-trace verifier")
		}
	}

	activeIndexes := manifest.CallTraceIndexSegments()
	activeRoutings := manifest.CallTraceRoutingSegments()

	verifiedIndexes := 0
	if len(retiredIndexes) > 0 {
		targetIndexes, err := retiredCallTraceTargets(retiredIndexes, activeIndexes)
		if err != nil {
			return err
		}
		for _, ref := range targetIndexes {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := CheckCallTraceSegment(dir, ref); err != nil {
				return err
			}
			verifiedIndexes++
		}
	}

	verifiedRoutings := 0
	if len(retiredRoutings) > 0 {
		targetRoutings := FilterOverlappingRefs(activeRoutings, retiredRoutings)
		for _, ref := range targetRoutings {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := CheckCallTraceRouting(dir, ref); err != nil {
				return err
			}
			verifiedRoutings++
		}
	}

	coldSnapshotLog.Info("Verified active call-trace files",
		"indexes", verifiedIndexes,
		"routings", verifiedRoutings,
		"retired", len(retiredCallTraceRefs),
		"elapsed", time.Since(started).Round(time.Millisecond))
	return nil
}

// Call traces have their own block axis. Expiry and rewind can legitimately
// discard the prefix and suffix, but never an interior interval.
func retiredCallTraceTargets(retired, active []SegmentRef) ([]SegmentRef, error) {
	if len(active) == 0 {
		return nil, nil
	}
	lo, hi := active[0].FromTxNum, active[0].ToTxNum
	for _, ref := range active {
		lo = min(lo, ref.FromTxNum)
		hi = max(hi, ref.ToTxNum)
	}
	var kept []SegmentRef
	for _, ref := range retired {
		if ref.ToTxNum < lo || ref.FromTxNum > hi {
			continue
		}
		ref.FromTxNum = max(lo, ref.FromTxNum)
		ref.ToTxNum = min(hi, ref.ToTxNum)
		kept = append(kept, ref)
	}
	if !TxRangesCoverAll(kept, active) {
		return nil, errors.New("snapshots: uncovered retired call-trace range")
	}
	if len(kept) == 0 {
		return active, nil
	}
	return FilterOverlappingRefs(active, kept), nil
}
