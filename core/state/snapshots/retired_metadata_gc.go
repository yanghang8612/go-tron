package snapshots

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const retiredMetadataSweepLimit = 1024

const (
	retiredMetadataDeferredSnapshotRoot = "snapshot-root"
	retiredMetadataDeferredMigration    = "migration-journal"
	retiredMetadataDeferredCatalog      = "snapshot-catalog"
	retiredMetadataDeferredPublished    = "published-manifest"
)

// retiredMetadataSweepCursor is deliberately process-local. A restart begins
// at the front again, which is safe because a missing retired ref is forgotten
// only by a successful ordinary manifest publication.
//
// Offset counts already inspected rows within Key's sortSegments equivalence
// group. sortSegments has no identity tie-break after Path, so using an exact
// SegmentRef as the cursor would be unsafe for a group containing multiple
// metadata identities for the same immutable path. All rows in one group have
// the same path and therefore the same fresh filesystem and active-lease
// classification; an offset remains meaningful even if equal rows reorder.
type retiredMetadataSweepCursor struct {
	Key    retiredMetadataSortKey
	Offset int
	Valid  bool
}

type retiredMetadataSortKey struct {
	Dataset SegmentDataset
	Domain  uint16
	Kind    SegmentKind
	From    uint64
	To      uint64
	Path    string
}

type retiredMetadataSweepResult struct {
	Manifest        *Manifest
	Next            retiredMetadataSweepCursor
	Scanned         int
	Removed         int
	Deferred        string
	root            os.FileInfo
	removedPaths    []string
	requiredParents map[string]os.FileInfo
	physPaths       map[string]string
}

func segmentRefMultisetsEqual(a, b []SegmentRef) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) == 0 {
		return true
	}
	counts := make(map[SegmentRef]int, len(a))
	for _, r := range a {
		counts[r]++
	}
	for _, r := range b {
		n := counts[r]
		if n <= 0 {
			return false
		}
		if n == 1 {
			delete(counts, r)
		} else {
			counts[r] = n - 1
		}
	}
	return len(counts) == 0
}

type retiredMetadataSweepFS struct {
	lstat   func(string) (os.FileInfo, error)
	readDir func(string) ([]os.DirEntry, error)
	syncDir func(string) error
}

var retiredMetadataOS = retiredMetadataSweepFS{
	lstat:   os.Lstat,
	readDir: os.ReadDir,
}

// prepareRetiredMetadataSweep removes no files and publishes nothing. It
// returns a detached manifest view only when bounded, fresh checks prove that
// one or more old retired refs name absent objects. The caller must advance to
// Next only after its normal manifest publication succeeds.
func prepareRetiredMetadataSweep(ctx context.Context, dir string, old *Manifest, cursor retiredMetadataSweepCursor) (retiredMetadataSweepResult, error) {
	return prepareRetiredMetadataSweepWithFS(ctx, dir, old, cursor, retiredMetadataSweepLimit, retiredMetadataOS)
}

func (r *Runner) integrateWithRetiredMetadataSweep(ctx context.Context, aggregator *Aggregator, visibleStart, visibleEnd uint64, refs []SegmentRef, old *Manifest) (*Manifest, retiredMetadataSweepResult, error) {
	return r.integrateWithRetiredMetadataSweepOptions(ctx, aggregator, visibleStart, visibleEnd, refs, old, retiredMetadataOS, false, nil)
}

func (r *Runner) integrateWithRetiredMetadataSweepValidated(ctx context.Context, aggregator *Aggregator, visibleStart, visibleEnd uint64, refs []SegmentRef, old *Manifest, validate func(*Manifest) error) (*Manifest, retiredMetadataSweepResult, error) {
	return r.integrateWithRetiredMetadataSweepOptions(ctx, aggregator, visibleStart, visibleEnd, refs, old, retiredMetadataOS, old != nil, validate)
}

func (r *Runner) integrateWithRetiredMetadataSweepFS(ctx context.Context, aggregator *Aggregator, visibleStart, visibleEnd uint64, refs []SegmentRef, old *Manifest, fs retiredMetadataSweepFS) (*Manifest, retiredMetadataSweepResult, error) {
	return r.integrateWithRetiredMetadataSweepOptions(ctx, aggregator, visibleStart, visibleEnd, refs, old, fs, false, nil)
}

func (r *Runner) integrateWithRetiredMetadataSweepOptions(ctx context.Context, aggregator *Aggregator, visibleStart, visibleEnd uint64, refs []SegmentRef, old *Manifest, fs retiredMetadataSweepFS, requireExisting bool, validate func(*Manifest) error) (*Manifest, retiredMetadataSweepResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	sweep, err := prepareRetiredMetadataSweepWithFS(ctx, r.cfg.Dir, old, r.retiredMetadataCursor, retiredMetadataSweepLimit, fs)
	if err != nil {
		return nil, sweep, err
	}
	if err := ctx.Err(); err != nil {
		return nil, sweep, err
	}
	// Recheck the cheap guards immediately before the existing publication.
	// Runtime cold work is serialized by Runner.passMu and offline reference
	// migration requires the node to be stopped; this is a fail-closed boundary,
	// not a cross-process compare-and-swap protocol.
	root, deferred := sweep.root, ""
	if sweep.Scanned > 0 {
		root, deferred = retiredMetadataSweepGuard(r.cfg.Dir, fs)
	}
	if sweep.Scanned > 0 && (deferred != "" || sweep.root == nil || root == nil || !os.SameFile(sweep.root, root)) {
		sweep.Manifest = old
		sweep.Next = r.retiredMetadataCursor
		sweep.Removed = 0
		if deferred == "" {
			deferred = retiredMetadataDeferredSnapshotRoot
		}
		sweep.Deferred = deferred
	}
	// Revalidate sweep root/parent guards, candidate leaf absence, and pending
	// ownership UNDER manifestPublicationMu inside integration so a concurrent
	// immutable file recreation or pending pin cannot lose its retired metadata.
	sweepBase := sweep.Manifest
	adjustBaseLocked := func(canonRoot string, disk, reconciled *Manifest) (*Manifest, error) {
		if sweep.Removed == 0 {
			return reconciled, nil
		}
		// If reconciliation adopted a newer/divergent disk generation instead of
		// sweep's detached manifest, verify exact retired multiset equality before
		// committing removal counts or advancing the sweep cursor.
		if reconciled != sweepBase && (reconciled == nil || sweepBase == nil || !segmentRefMultisetsEqual(reconciled.Retired, sweepBase.Retired)) {
			sweep.Manifest = old
			sweep.Next = r.retiredMetadataCursor
			sweep.Removed = 0
			sweep.Deferred = retiredMetadataDeferredSnapshotRoot
			return reconciled, nil
		}
		valid := true
		deferReason := ""
		root, deferred := retiredMetadataSweepGuard(r.cfg.Dir, fs)
		if deferred != "" || sweep.root == nil || root == nil || !os.SameFile(sweep.root, root) {
			valid = false
			deferReason = deferred
		}
		if valid {
			for parent, before := range sweep.requiredParents {
				after, lErr := fs.lstat(parent)
				if lErr != nil || after == nil || !after.IsDir() || after.Mode()&os.ModeSymlink != 0 || !os.SameFile(before, after) {
					valid = false
					break
				}
			}
		}
		if valid {
			var activeDisk map[string]struct{}
			if disk != nil && len(disk.Segments) > 0 {
				activeDisk = make(map[string]struct{}, len(disk.Segments))
				for _, seg := range disk.Segments {
					if seg.Path != "" {
						activeDisk[seg.Path] = struct{}{}
					}
				}
			}
			for _, relPath := range sweep.removedPaths {
				if activeDisk != nil {
					if _, active := activeDisk[relPath]; active {
						valid = false
						break
					}
				}
				if wantPhys := sweep.physPaths[relPath]; wantPhys != "" {
					if _, _, postPhys, pErr := resolveValidatedSnapshotPath(canonRoot, relPath); pErr != nil || postPhys != wantPhys {
						valid = false
						break
					}
				}
				if hasCompetingPendingPin(canonRoot, relPath, nil, 0) {
					valid = false
					break
				}
				abs := filepath.Join(r.cfg.Dir, filepath.FromSlash(relPath))
				if _, statErr := fs.lstat(abs); !os.IsNotExist(statErr) {
					valid = false
					break
				}
			}
		}
		if valid {
			return reconciled, nil
		}
		sweep.Manifest = old
		sweep.Next = r.retiredMetadataCursor
		sweep.Removed = 0
		if deferReason == "" {
			deferReason = retiredMetadataDeferredSnapshotRoot
		}
		sweep.Deferred = deferReason
		if disk != nil {
			return reconcileIntegrateBaseManifest(old, disk)
		}
		return old, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, sweep, err
	}
	manifest, err := aggregator.integrateWithManifestInternalWithBaseAdjust(visibleStart, visibleEnd, refs, sweep.Manifest, requireExisting, validate, adjustBaseLocked)
	if err != nil {
		return nil, sweep, err
	}
	r.retiredMetadataCursor = sweep.Next
	return manifest, sweep, nil
}

func prepareRetiredMetadataSweepWithFS(ctx context.Context, dir string, old *Manifest, cursor retiredMetadataSweepCursor, limit int, fs retiredMetadataSweepFS) (retiredMetadataSweepResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	result := retiredMetadataSweepResult{Manifest: old, Next: cursor}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if old == nil || len(old.Retired) == 0 || limit <= 0 || fs.lstat == nil || fs.readDir == nil {
		if old != nil && len(old.Retired) == 0 {
			result.Next = retiredMetadataSweepCursor{}
		}
		return result, nil
	}
	rootInfo, deferred := retiredMetadataSweepGuard(dir, fs)
	if deferred != "" {
		result.Deferred = deferred
		return result, nil
	}
	result.root = rootInfo

	chunks, next := retiredMetadataSweepChunks(old.Retired, cursor, limit)
	result.Next = next
	for _, chunk := range chunks {
		result.Scanned += chunk.end - chunk.start
	}
	if result.Scanned == 0 {
		return result, nil
	}

	canonRoot, canonErr := resolveSnapshotRootStrict(dir)
	if canonErr != nil {
		canonRoot = filepath.Clean(dir)
	}
	unverifiedRetained, urErr := loadEventLogV8UnverifiedRetained(canonRoot)
	if urErr != nil {
		result.Deferred = retiredMetadataDeferredSnapshotRoot
		result.Next = cursor
		return result, nil
	}
	missingByPath := make(map[string]bool, len(chunks))
	parentsByPath := make(map[string][]string, len(chunks))
	physPathByRel := make(map[string]string)
	parentCache := make(map[string]os.FileInfo, len(chunks))
	probeCount := 0
	probeMissingWithParents := func(relPath string) (bool, []string, error) {
		if relPath == "" {
			return false, nil, nil
		}
		if len(unverifiedRetained) > 0 {
			if _, protected := unverifiedRetained[filepath.ToSlash(filepath.Clean(relPath))]; protected {
				return false, nil, nil
			}
		}
		if missingByPath[relPath] {
			return true, parentsByPath[relPath], nil
		}
		if hasCompetingPendingPin(canonRoot, relPath, nil, 0) {
			return false, nil, nil
		}
		probeCount++
		abs := filepath.Join(dir, filepath.FromSlash(relPath))
		info, err := fs.lstat(abs)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return false, nil, ctxErr
		}
		if err == nil {
			// Regular files, symlinks (including dangling ones), directories and
			// every other existing object remain represented in retired metadata.
			_ = info
			return false, nil, nil
		}
		if !os.IsNotExist(err) {
			return false, nil, nil
		}
		parents, physPath, ok := retiredMetadataParentsPresent(ctx, dir, canonRoot, relPath, fs.lstat, parentCache)
		if err := ctx.Err(); err != nil {
			return false, nil, err
		}
		if !ok {
			return false, nil, nil
		}
		if physPath != "" {
			physPathByRel[relPath] = physPath
		}
		return true, parents, nil
	}

	// On staging-bound directories, state-domain-change history retired metadata
	// MUST be retired atomically by concrete 3-path trio (using contentID solely
	// for CanGCCold authorization) and charged against the SAME per-sweep budget
	// as ordinary refs so bounded sweeps neither bisect trios nor exceed limit.
	stagingBinding, staged := historyStagingRetentionFor(dir)
	var stagedTriosByPath map[string]*historyStagingConcreteTrio
	stagedReady := false
	if staged && stagingBinding != nil && stagingBinding.manager != nil && stagingBinding.isReady() {
		if trios, trioErr := retiredHistoryStagingConcreteTrios(old); trioErr == nil {
			stagedTriosByPath = trios
			stagedReady = true
		}
	}
	stagedEvaluatedTrios := make(map[historyStagingTrioKey]bool)
	stagedEligibleTrios := make(map[historyStagingTrioKey]*historyStagingConcreteTrio)
	stagedShedDuplicateBudget := make(map[historyStagingTrioKey]int)
	stagedPathToTrio := make(map[string]historyStagingTrioKey)
	canGCColdCache := make(map[[32]byte]bool)
	var firstDeferredKey retiredMetadataSortKey
	hasDeferredKey := false
	noteDeferred := func(key retiredMetadataSortKey) {
		if !hasDeferredKey {
			firstDeferredKey = key
			hasDeferredKey = true
		}
	}
	hasNonStagedMissing := false
	plannedRemovals := 0
	probeLimit := max(3, limit)

	for _, chunk := range chunks {
		if err := ctx.Err(); err != nil {
			return retiredMetadataSweepResult{Manifest: old, Next: cursor, Scanned: result.Scanned}, err
		}
		sampleRef := old.Retired[chunk.start]
		isStagedHistory := staged && sampleRef.NormalizedDataset() == SegmentDatasetStateDomainChange && isHistoryCoverageFamilyRef(sampleRef)
		if isStagedHistory {
			if !stagedReady {
				continue
			}
			trio, known := stagedTriosByPath[sampleRef.Path]
			if !known {
				// Incomplete or incompatible retired trio remains protected; never bisect or drop.
				continue
			}
			if _, seen := stagedEvaluatedTrios[trio.key]; seen {
				continue
			}
			width := trio.physicalWidth()
			trioRows := trio.rowCount
			if trioRows < width {
				trioRows = width
			}
			// Hard removal budget & atomic trio/pair policy:
			// - When trioRows <= limit, the group drops atomically only if it fits
			//   within the remaining removal and leaf-probe budgets.
			// - When trioRows > limit and trioRows > width (identical duplicate rows
			//   exist across the group's legs), shed at most min(trioRows-width,
			//   limit-plannedRemovals) redundant duplicate copies while keeping
			//   at least one complete copy of all physical legs intact in Retired so the
			//   next sweep removes the final group atomically.
			// - When trioRows == width and limit < width, defer cleanly without bisecting
			//   the group or exceeding limit.
			fullDrop := trioRows <= limit
			shedBudget := 0
			if fullDrop {
				if plannedRemovals+trioRows > limit || probeCount+width > probeLimit {
					noteDeferred(chunk.key)
					continue
				}
			} else {
				if trioRows <= width {
					noteDeferred(chunk.key)
					continue
				}
				remainingBudget := limit - plannedRemovals
				if remainingBudget <= 0 || probeCount+width > probeLimit {
					noteDeferred(chunk.key)
					continue
				}
				shedBudget = min(trioRows-width, remainingBudget)
			}
			stagedEvaluatedTrios[trio.key] = true
			canGC, cached := canGCColdCache[trio.contentID]
			if !cached {
				var gcErr error
				canGC, gcErr = stagingBinding.manager.CanGCCold(trio.contentID)
				if gcErr != nil {
					canGC = false
				}
				canGCColdCache[trio.contentID] = canGC
			}
			if !canGC {
				continue
			}
			var legParents [3][]string
			allAbsent := true
			for idx, leg := range trio.refs {
				if historyStagingSlotOmitted(trio.refs, idx) {
					continue
				}
				absent, parents, checkErr := probeMissingWithParents(leg.Path)
				if checkErr != nil {
					return retiredMetadataSweepResult{Manifest: old, Next: cursor, Scanned: result.Scanned}, checkErr
				}
				if !absent {
					allAbsent = false
					break
				}
				legParents[idx] = parents
			}
			if !allAbsent {
				continue
			}
			if fullDrop {
				stagedEligibleTrios[trio.key] = trio
				plannedRemovals += trioRows
			} else {
				stagedShedDuplicateBudget[trio.key] = shedBudget
				plannedRemovals += shedBudget
				noteDeferred(chunk.key)
			}
			for idx, leg := range trio.refs {
				if historyStagingSlotOmitted(trio.refs, idx) {
					continue
				}
				missingByPath[leg.Path] = true
				parentsByPath[leg.Path] = legParents[idx]
				stagedPathToTrio[leg.Path] = trio.key
			}
			continue
		}
		chunkLen := chunk.end - chunk.start
		if plannedRemovals+chunkLen > limit || probeCount+1 > probeLimit {
			noteDeferred(chunk.key)
			continue
		}
		absent, parents, checkErr := probeMissingWithParents(sampleRef.Path)
		if checkErr != nil {
			return retiredMetadataSweepResult{Manifest: old, Next: cursor, Scanned: result.Scanned}, checkErr
		}
		if absent {
			missingByPath[sampleRef.Path] = true
			parentsByPath[sampleRef.Path] = parents
			hasNonStagedMissing = true
			plannedRemovals += chunkLen
		}
	}
	if !hasNonStagedMissing && len(stagedEligibleTrios) == 0 && len(stagedShedDuplicateBudget) == 0 {
		if hasDeferredKey {
			result.Next = retiredMetadataSweepCursor{Key: firstDeferredKey, Valid: true}
		}
		return result, nil
	}
	// Retired and active path uniqueness is not a Manifest.Validate invariant.
	// Protect any bounded missing candidate that is still active, without
	// allocating an unbounded active-path map.
	for _, ref := range old.Segments {
		if err := ctx.Err(); err != nil {
			return retiredMetadataSweepResult{Manifest: old, Next: cursor, Scanned: result.Scanned}, err
		}
		if missingByPath[ref.Path] {
			delete(missingByPath, ref.Path)
			delete(parentsByPath, ref.Path)
			if trioKey, inTrio := stagedPathToTrio[ref.Path]; inTrio {
				trio, hasFull := stagedEligibleTrios[trioKey]
				_, hasShed := stagedShedDuplicateBudget[trioKey]
				if hasFull || hasShed {
					if trio == nil {
						trio = stagedTriosByPath[ref.Path]
					}
					delete(stagedEligibleTrios, trioKey)
					delete(stagedShedDuplicateBudget, trioKey)
					if trio != nil {
						for idx, leg := range trio.refs {
							if historyStagingSlotOmitted(trio.refs, idx) {
								continue
							}
							delete(missingByPath, leg.Path)
							delete(parentsByPath, leg.Path)
						}
					}
				}
			}
			if len(missingByPath) == 0 {
				if hasDeferredKey {
					result.Next = retiredMetadataSweepCursor{Key: firstDeferredKey, Valid: true}
				}
				return result, nil
			}
		}
	}
	requiredParents := make(map[string]os.FileInfo, len(parentsByPath))
	for _, parents := range parentsByPath {
		for _, parent := range parents {
			requiredParents[parent] = parentCache[parent]
		}
	}
	// Persist unlinks in every containing physical directory BEFORE forgetting
	// missing retired metadata so a crash cannot resurrect an un-synced entry
	// after its retired tracking row has been dropped. Documented external
	// storage tier symlinks (e.g. history -> /cold/gtron/history) sync their
	// authenticated physical target directory, deduplicated via os.SameFile.
	syncDirFn := fs.syncDir
	if syncDirFn == nil {
		syncDirFn = syncSnapshotOutputDirHook
	}
	syncDirSet := make(map[string]string, len(missingByPath))
	var syncedDirIDs snapshotFileIdentitySet
	for relPath := range missingByPath {
		var containDir, canonContainDir string
		if physPath := physPathByRel[relPath]; physPath != "" {
			containDir = filepath.Clean(filepath.Dir(physPath))
			canonContainDir = containDir
		} else {
			containDir = filepath.Clean(filepath.Dir(filepath.Join(dir, filepath.FromSlash(relPath))))
			canonContainDir = filepath.Clean(filepath.Dir(filepath.Join(canonRoot, filepath.FromSlash(relPath))))
		}
		if _, seen := syncDirSet[containDir]; seen {
			continue
		}
		info := parentCache[containDir]
		if info != nil {
			if syncedDirIDs.contains(info) {
				continue
			}
			syncedDirIDs.add(info)
		}
		syncDirSet[containDir] = canonContainDir
	}
	syncDirs := make([]string, 0, len(syncDirSet))
	for syncDir := range syncDirSet {
		syncDirs = append(syncDirs, syncDir)
	}
	sort.Strings(syncDirs)
	for _, syncDir := range syncDirs {
		if err := ctx.Err(); err != nil {
			return retiredMetadataSweepResult{Manifest: old, Next: cursor, Scanned: result.Scanned}, err
		}
		canonContainDir := syncDirSet[syncDir]
		observedGen, hadPending := observePendingDeletedDirSyncGen(canonRoot, canonContainDir)
		if err := syncDirFn(syncDir); err != nil {
			recordPendingDeletedDirSyncWithInfo(canonRoot, map[string]os.FileInfo{canonContainDir: parentCache[syncDir]}, canonContainDir)
			result.Next = cursor
			result.Deferred = retiredMetadataDeferredSnapshotRoot
			return result, nil
		}
		clearPendingDeletedDirSyncIfGen(canonRoot, canonContainDir, observedGen, hadPending)
	}
	// Detect a root replacement/unmount, parent replacement, tier symlink
	// retargeting, candidate recreation during syncDir, or newly acquired
	// pending pin before forgetting retired metadata.
	finalRoot, err := fs.lstat(dir)
	if err != nil || finalRoot == nil || !finalRoot.IsDir() || finalRoot.Mode()&os.ModeSymlink != 0 || !os.SameFile(rootInfo, finalRoot) {
		result.Next = cursor
		result.Deferred = retiredMetadataDeferredSnapshotRoot
		return result, nil
	}
	for parent, before := range requiredParents {
		if err := ctx.Err(); err != nil {
			return retiredMetadataSweepResult{Manifest: old, Next: cursor, Scanned: result.Scanned}, err
		}
		after, err := fs.lstat(parent)
		if err != nil || after == nil || !after.IsDir() || after.Mode()&os.ModeSymlink != 0 || !os.SameFile(before, after) {
			result.Next = cursor
			result.Deferred = retiredMetadataDeferredSnapshotRoot
			return result, nil
		}
	}
	removedPaths := make([]string, 0, len(missingByPath))
	for relPath := range missingByPath {
		removedPaths = append(removedPaths, relPath)
	}
	sort.Strings(removedPaths)
	var sweepPhysPaths map[string]string
	for _, relPath := range removedPaths {
		if err := ctx.Err(); err != nil {
			return retiredMetadataSweepResult{Manifest: old, Next: cursor, Scanned: result.Scanned}, err
		}
		if wantPhys := physPathByRel[relPath]; wantPhys != "" {
			if _, _, postPhys, pErr := resolveValidatedSnapshotPath(canonRoot, relPath); pErr != nil || postPhys != wantPhys {
				result.Next = cursor
				result.Deferred = retiredMetadataDeferredSnapshotRoot
				return result, nil
			}
			if sweepPhysPaths == nil {
				sweepPhysPaths = make(map[string]string)
			}
			sweepPhysPaths[relPath] = wantPhys
		}
		if hasCompetingPendingPin(canonRoot, relPath, nil, 0) {
			result.Next = cursor
			result.Deferred = retiredMetadataDeferredSnapshotRoot
			return result, nil
		}
		abs := filepath.Join(dir, filepath.FromSlash(relPath))
		if _, statErr := fs.lstat(abs); !os.IsNotExist(statErr) {
			result.Next = cursor
			result.Deferred = retiredMetadataDeferredSnapshotRoot
			return result, nil
		}
	}
	result.removedPaths = removedPaths
	result.requiredParents = requiredParents
	result.physPaths = sweepPhysPaths

	remove := make(map[int]struct{}, plannedRemovals)
	for _, chunk := range chunks {
		sampleRef := old.Retired[chunk.start]
		if staged && sampleRef.NormalizedDataset() == SegmentDatasetStateDomainChange && isHistoryCoverageFamilyRef(sampleRef) {
			continue
		}
		if !missingByPath[sampleRef.Path] {
			continue
		}
		for i := chunk.start; i < chunk.end; i++ {
			remove[i] = struct{}{}
		}
	}
	if len(stagedEligibleTrios) > 0 || len(stagedShedDuplicateBudget) > 0 {
		keptShedLeg := make(map[string]bool, len(stagedShedDuplicateBudget)*3)
		for i, ref := range old.Retired {
			if i%retiredMetadataSweepLimit == 0 {
				if err := ctx.Err(); err != nil {
					return retiredMetadataSweepResult{Manifest: old, Next: cursor, Scanned: result.Scanned}, err
				}
			}
			if ref.NormalizedDataset() != SegmentDatasetStateDomainChange || !isHistoryCoverageFamilyRef(ref) {
				continue
			}
			if trio, known := stagedTriosByPath[ref.Path]; known {
				if _, drop := stagedEligibleTrios[trio.key]; drop {
					remove[i] = struct{}{}
					continue
				}
				if rem := stagedShedDuplicateBudget[trio.key]; rem > 0 {
					if !keptShedLeg[ref.Path] {
						// Always keep at least one complete copy of every leg in Retired.
						keptShedLeg[ref.Path] = true
						continue
					}
					remove[i] = struct{}{}
					stagedShedDuplicateBudget[trio.key] = rem - 1
				}
			}
		}
	}
	if len(remove) == 0 {
		if hasDeferredKey {
			result.Next = retiredMetadataSweepCursor{Key: firstDeferredKey, Valid: true}
		}
		return result, nil
	}
	filtered := make([]SegmentRef, 0, len(old.Retired)-len(remove))
	for i, ref := range old.Retired {
		if i%retiredMetadataSweepLimit == 0 {
			if err := ctx.Err(); err != nil {
				return retiredMetadataSweepResult{Manifest: old, Next: cursor, Scanned: result.Scanned}, err
			}
		}
		if _, drop := remove[i]; !drop {
			filtered = append(filtered, ref)
		}
	}
	detached := *old
	detached.lookup = nil
	detached.Retired = filtered
	result.Manifest = &detached
	result.Removed = len(remove)

	last := chunks[len(chunks)-1]
	if hasDeferredKey {
		result.Next = retiredMetadataSweepCursor{Key: firstDeferredKey, Valid: true}
	} else if last.end < last.groupEnd {
		// Removed rows shift the remaining same-path group to its beginning.
		// Recheck it next time rather than applying an offset to the new slice.
		result.Next = retiredMetadataSweepCursor{Key: last.key, Valid: true}
	}
	return result, nil
}

func retiredMetadataSweepGuard(dir string, fs retiredMetadataSweepFS) (os.FileInfo, string) {
	rootInfo, err := fs.lstat(dir)
	if err != nil || rootInfo == nil || !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		return nil, retiredMetadataDeferredSnapshotRoot
	}
	// A pending journal binds exact before/after manifest bytes and old retired
	// refs. Its mere presence, including a dangling symlink, forbids metadata GC.
	for _, journal := range []string{historyReferenceMigrationJournalFile, historyCDCMigrationJournalFile} {
		if _, err := fs.lstat(filepath.Join(dir, journal)); err == nil || !os.IsNotExist(err) {
			return rootInfo, retiredMetadataDeferredMigration
		}
	}
	// A legacy catalog leases mutable manifest.json. Immutable catalogs also
	// have a published generation below, but treating any catalog presence as a
	// conservative defer closes incomplete-upgrade and catalog-check-error gaps.
	if _, err := fs.lstat(filepath.Join(dir, SnapshotCatalogFile)); err == nil || !os.IsNotExist(err) {
		return rootInfo, retiredMetadataDeferredCatalog
	}
	if publishedRetiredMetadataLeasePresent(dir, fs) {
		return rootInfo, retiredMetadataDeferredPublished
	}
	return rootInfo, ""
}

func publishedRetiredMetadataLeasePresent(dir string, fs retiredMetadataSweepFS) bool {
	root := filepath.Join(dir, SnapshotPublishedDir)
	info, err := fs.lstat(root)
	if os.IsNotExist(err) {
		return false
	}
	if err != nil || info == nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return true
	}
	entries, err := fs.readDir(root)
	if err != nil {
		return true
	}
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, "manifest-") && strings.HasSuffix(name, ".json") {
			// Do not decode every retained generation on each cold pass. Any
			// possible immutable generation conservatively pauses metadata GC.
			return true
		}
	}
	return false
}

func retiredMetadataParentsPresent(ctx context.Context, root, canonRoot, rel string, lstat func(string) (os.FileInfo, error), cache map[string]os.FileInfo) ([]string, string, bool) {
	var checked []string
	var resolvedPhysPath string
	parent := filepath.Dir(filepath.FromSlash(rel))
	for parent != "." && parent != string(filepath.Separator) {
		if ctx.Err() != nil {
			return nil, "", false
		}
		abs := filepath.Join(root, parent)
		if info, ok := cache[abs]; ok {
			if info == nil {
				return nil, "", false
			}
			checked = append(checked, abs)
			parent = filepath.Dir(parent)
			continue
		}
		info, err := lstat(abs)
		if err != nil || info == nil {
			return nil, "", false
		}
		if info.Mode()&os.ModeSymlink != 0 {
			// Documented external storage tiers (e.g. state-snapshots/history ->
			// /cold/gtron/history or state-snapshots/log -> /cold/gtron/log) are
			// directory symlinks outside canonRoot. Authenticate via
			// resolveValidatedSnapshotPath (which rejects intra-root symlink
			// aliases, dangling symlinks, and non-directory targets) and bind
			// the real physical containing directory instead of rejecting.
			if resolvedPhysPath == "" {
				_, _, physPath, pathErr := resolveValidatedSnapshotPath(canonRoot, rel)
				if pathErr != nil {
					return nil, "", false
				}
				resolvedPhysPath = physPath
			}
			physDir := filepath.Clean(filepath.Dir(resolvedPhysPath))
			physInfo, cachedPhys := cache[physDir]
			if !cachedPhys {
				var pErr error
				physInfo, pErr = lstat(physDir)
				if pErr != nil || physInfo == nil || !physInfo.IsDir() || physInfo.Mode()&os.ModeSymlink != 0 {
					return nil, "", false
				}
				cache[physDir] = physInfo
			}
			checked = append(checked, physDir)
			next := filepath.Dir(parent)
			if next == parent {
				return nil, "", false
			}
			parent = next
			continue
		}
		if !info.IsDir() {
			return nil, "", false
		}
		cache[abs] = info
		checked = append(checked, abs)
		next := filepath.Dir(parent)
		if next == parent {
			return nil, "", false
		}
		parent = next
	}
	return checked, resolvedPhysPath, true
}

type retiredMetadataSweepChunk struct {
	key                              retiredMetadataSortKey
	start, end, groupStart, groupEnd int
}

func retiredMetadataSweepChunks(retired []SegmentRef, cursor retiredMetadataSweepCursor, limit int) ([]retiredMetadataSweepChunk, retiredMetadataSweepCursor) {
	if len(retired) == 0 || limit <= 0 {
		return nil, retiredMetadataSweepCursor{}
	}
	start := 0
	if cursor.Valid {
		start = sort.Search(len(retired), func(i int) bool {
			return compareRetiredMetadataKey(retiredMetadataKey(retired[i]), cursor.Key) >= 0
		})
		if start < len(retired) && compareRetiredMetadataKey(retiredMetadataKey(retired[start]), cursor.Key) == 0 {
			groupEnd := sort.Search(len(retired), func(i int) bool {
				return compareRetiredMetadataKey(retiredMetadataKey(retired[i]), cursor.Key) > 0
			})
			start += min(cursor.Offset, groupEnd-start)
			if start >= groupEnd {
				start = groupEnd
			}
		}
		if start >= len(retired) {
			start = 0
		}
	}
	remaining := min(limit, len(retired)-start)
	if remaining == 0 {
		return nil, cursor
	}
	chunks := make([]retiredMetadataSweepChunk, 0, min(remaining, 16))
	pos := start
	for remaining > 0 {
		key := retiredMetadataKey(retired[pos])
		groupStart := sort.Search(len(retired), func(i int) bool {
			return compareRetiredMetadataKey(retiredMetadataKey(retired[i]), key) >= 0
		})
		groupEnd := sort.Search(len(retired), func(i int) bool {
			return compareRetiredMetadataKey(retiredMetadataKey(retired[i]), key) > 0
		})
		end := min(groupEnd, pos+remaining)
		chunks = append(chunks, retiredMetadataSweepChunk{key: key, start: pos, end: end, groupStart: groupStart, groupEnd: groupEnd})
		remaining -= end - pos
		pos = end
		if pos >= len(retired) {
			break
		}
	}
	last := chunks[len(chunks)-1]
	next := retiredMetadataSweepCursor{Key: last.key, Offset: last.end - last.groupStart, Valid: true}
	return chunks, next
}

func retiredMetadataKey(ref SegmentRef) retiredMetadataSortKey {
	return retiredMetadataSortKey{
		Dataset: ref.normalizedDataset(),
		Domain:  uint16(ref.Domain),
		Kind:    ref.Kind,
		From:    ref.FromTxNum,
		To:      ref.ToTxNum,
		Path:    ref.Path,
	}
}

func compareRetiredMetadataKey(a, b retiredMetadataSortKey) int {
	if a.Dataset != b.Dataset {
		return strings.Compare(string(a.Dataset), string(b.Dataset))
	}
	if a.Domain != b.Domain {
		return int(a.Domain) - int(b.Domain)
	}
	if a.Kind != b.Kind {
		return strings.Compare(string(a.Kind), string(b.Kind))
	}
	if a.From < b.From {
		return -1
	}
	if a.From > b.From {
		return 1
	}
	if a.To < b.To {
		return -1
	}
	if a.To > b.To {
		return 1
	}
	return strings.Compare(a.Path, b.Path)
}
