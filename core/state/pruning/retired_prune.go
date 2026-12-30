package pruning

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
)

var log = gtronlog.NewModule("state/pruning")

const maxRetiredHistoryVerifyWorkers = 8

// PruneRetiredSnapshotFilesContext removes retired snapshot files through the
// content-addressed active-history verification cache. Persistent hits are
// always re-authenticated by hashing the active history, inverted-index, and
// accessor files before deletion; a missing or invalid cache safely falls back
// to exhaustive semantic verification.
func PruneRetiredSnapshotFilesContext(ctx context.Context, dir string) (*snapshots.PruneRetiredSegmentFilesResult, error) {
	cache := newSnapshotCoverageVerificationCache(dir)
	if err := cache.LoadError(); err != nil {
		log.Warn("Ignoring invalid domain snapshot verification cache", "err", err)
	}
	var eventLogCacheOnce sync.Once
	var eventLogCache *snapshots.ChainFreezerVerificationCache
	getEventLogCache := func() *snapshots.ChainFreezerVerificationCache {
		eventLogCacheOnce.Do(func() {
			if dir != "" {
				eventLogCache = snapshots.NewChainFreezerVerificationCache(dir)
			}
		})
		return eventLogCache
	}
	verifyActive := func(ctx context.Context, verifyDir string, manifest *snapshots.Manifest) error {
		return verifyActiveSnapshotManifest(ctx, verifyDir, manifest, cache, getEventLogCache)
	}
	return snapshots.PruneRetiredSegmentFilesContextWithVerifier(ctx, dir, verifyActive)
}

func verifyActiveSnapshotManifest(
	ctx context.Context,
	dir string,
	manifest *snapshots.Manifest,
	cache *snapshotCoverageVerificationCache,
	eventLogCache func() *snapshots.ChainFreezerVerificationCache,
) error {
	if cache == nil {
		_, err := snapshots.VerifyLoadedManifestFiles(dir, manifest, snapshots.VerifyManifestOptions{Context: ctx})
		return err
	}
	companions := snapshots.NewHistoryCompanionView(manifest)
	active := make(map[snapshotHistoryVerificationKey]struct{})
	var activeMu sync.Mutex
	verifyHistory := func(ctx context.Context, dir string, manifest *snapshots.Manifest, ref snapshots.SegmentRef) error {
		key, _, err := cache.verifyHistoryWithView(ctx, dir, manifest, ref, companions, true, "retired active-view gate")
		if err != nil {
			return err
		}
		activeMu.Lock()
		active[key] = struct{}{}
		activeMu.Unlock()
		return nil
	}

	candidates, err := presentRetiredSegmentRefs(dir, manifest)
	if err != nil {
		return err
	}
	retiredStateHistory, retiredEventLogs, retiredRouting, retiredCallTraces, hasOther := partitionRetiredSegmentRefs(candidates)
	retainFullHistory := false
	if len(candidates) == 0 || hasOther {
		_, err = snapshots.VerifyLoadedManifestFiles(dir, manifest, snapshots.VerifyManifestOptions{
			Context:                    ctx,
			StateDomainHistoryVerifier: verifyHistory,
		})
		retainFullHistory = true
	} else {
		if len(retiredStateHistory) > 0 {
			activeHistories := make([]snapshots.SegmentRef, 0, len(manifest.Segments)/3)
			for _, ref := range manifest.Segments {
				if ref.NormalizedDataset() != snapshots.SegmentDatasetStateDomainChange || ref.Kind != snapshots.SegmentHistory {
					continue
				}
				activeHistories = append(activeHistories, ref)
			}
			scoped := snapshots.TxRangesCoverAll(retiredStateHistory, activeHistories)
			targetRefs := activeHistories
			if scoped {
				targetRefs = snapshots.FilterOverlappingRefs(activeHistories, retiredStateHistory)
			} else {
				retainFullHistory = true
			}
			workers := min(runtime.GOMAXPROCS(0), maxRetiredHistoryVerifyWorkers, len(targetRefs))
			if len(targetRefs) > 1 {
				log.Info("Verifying active snapshot histories",
					"operation", "retired active-view gate",
					"segments", len(targetRefs),
					"totalSegments", len(activeHistories),
					"scoped", scoped,
					"workers", workers)
			}
			err = verifySnapshotHistoryRefsConcurrently(ctx, targetRefs, workers, func(ctx context.Context, ref snapshots.SegmentRef) error {
				return verifyHistory(ctx, dir, manifest, ref)
			})
		}
		if err == nil && len(retiredEventLogs) > 0 {
			var evCache *snapshots.ChainFreezerVerificationCache
			if eventLogCache != nil {
				evCache = eventLogCache()
			}
			err = snapshots.VerifyActiveEventLogsForRetiredContext(ctx, dir, manifest, retiredEventLogs, evCache)
		}
		if err == nil && len(retiredRouting) > 0 {
			err = snapshots.VerifyActiveHistoryRoutingForRetiredContext(ctx, dir, manifest, retiredRouting)
		}
		if err == nil && len(retiredCallTraces) > 0 {
			err = snapshots.VerifyActiveCallTracesForRetiredContext(ctx, dir, manifest, retiredCallTraces)
		}
	}
	if err == nil && retainFullHistory {
		cache.retain(active)
	}
	if err == nil {
		cache.flush()
	}
	return err
}

func presentRetiredSegmentRefs(dir string, manifest *snapshots.Manifest) ([]snapshots.SegmentRef, error) {
	if manifest == nil || len(manifest.Retired) == 0 {
		return nil, nil
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	activePaths := make(map[string]struct{}, len(manifest.Segments))
	for _, ref := range manifest.Segments {
		activePaths[ref.Path] = struct{}{}
	}
	seen := make(map[string]struct{}, len(manifest.Retired))
	var (
		present   []snapshots.SegmentRef
		nonActive []snapshots.SegmentRef
	)
	for _, ref := range manifest.Retired {
		if !filepath.IsLocal(ref.Path) || filepath.Clean(ref.Path) != ref.Path || ref.Path == "." {
			return nil, fmt.Errorf("pruning: invalid retired path %q", ref.Path)
		}
		if _, ok := activePaths[ref.Path]; ok {
			continue
		}
		if _, ok := seen[ref.Path]; ok {
			continue
		}
		seen[ref.Path] = struct{}{}
		nonActive = append(nonActive, ref)
		st, err := root.Lstat(ref.Path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("pruning: stat retired segment %q: %w", ref.Path, err)
		}
		if !st.Mode().IsRegular() {
			return nil, fmt.Errorf("pruning: retired segment %q is not a regular file", ref.Path)
		}
		present = append(present, ref)
	}
	if len(present) > 0 {
		return present, nil
	}
	return nonActive, nil
}

func partitionRetiredSegmentRefs(refs []snapshots.SegmentRef) (stateHistory, eventLogs, routing, callTraces []snapshots.SegmentRef, hasOther bool) {
	for _, ref := range refs {
		switch ref.NormalizedDataset() {
		case snapshots.SegmentDatasetStateDomainChange:
			switch ref.Kind {
			case snapshots.SegmentHistory, snapshots.SegmentAccessor, snapshots.SegmentInverted:
				stateHistory = append(stateHistory, ref)
			case snapshots.SegmentSmallSystemHistoryRouting, snapshots.SegmentSystemHistoryRouting,
				snapshots.SegmentAccountHistoryRouting, snapshots.SegmentStorageHistoryRouting,
				snapshots.SegmentAuxiliaryKVHistoryRouting, snapshots.SegmentMetadataHistoryRouting:
				routing = append(routing, ref)
			default:
				hasOther = true
			}
		case snapshots.SegmentDatasetEventLog:
			switch ref.Kind {
			case snapshots.SegmentEventLog, snapshots.SegmentEventLogIndex:
				eventLogs = append(eventLogs, ref)
			default:
				hasOther = true
			}
		case snapshots.SegmentDatasetCallTraces:
			switch ref.Kind {
			case snapshots.SegmentCallTraceIndex, snapshots.SegmentCallTraceRouting:
				callTraces = append(callTraces, ref)
			default:
				hasOther = true
			}
		default:
			hasOther = true
		}
	}
	return stateHistory, eventLogs, routing, callTraces, hasOther
}

func verifySnapshotHistoryRefsConcurrently(ctx context.Context, refs []snapshots.SegmentRef, workers int, verify func(context.Context, snapshots.SegmentRef) error) error {
	if len(refs) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if verify == nil {
		return errors.New("pruning: nil state-history verifier")
	}
	workers = min(max(workers, 1), len(refs))
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan snapshots.SegmentRef)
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
				case ref, ok := <-jobs:
					if !ok {
						return
					}
					if err := verify(workCtx, ref); err != nil {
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
	for _, ref := range refs {
		select {
		case <-workCtx.Done():
			break send
		case jobs <- ref:
		}
	}
	close(jobs)
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}
