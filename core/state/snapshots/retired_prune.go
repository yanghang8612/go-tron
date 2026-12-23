package snapshots

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

var testBeforeRetiredPruneRemoveHook func(canonRoot, physPath string)

type PruneRetiredSegmentFilesResult struct {
	DeferredForReaders    bool
	DeferredForStaging    bool
	RetiredSegments       int
	FilesDeleted          int
	FilesMissing          int
	FilesSkippedActive    int
	FilesSkippedPublished int
	FilesSkippedRetained  int
	BytesDeleted          uint64
	DeletedPaths          []string
}

type RetiredSegmentFile struct {
	Path     string
	Size     uint64
	physPath string
	fp       verifiedSnapshotFileFingerprint
}

type RetiredSegmentFileInspection struct {
	RetiredSegments       int
	FilesPresent          int
	FilesMissing          int
	FilesSkippedActive    int
	FilesSkippedPublished int
	FilesSkippedRetained  int
	BytesPresent          uint64
	PresentFiles          []RetiredSegmentFile
}

// ActiveManifestVerifier is the destructive retired-file gate. Implementations
// must authenticate every active object and all required sidecar semantics
// before the caller may remove any retired fallback object.
type ActiveManifestVerifier func(context.Context, string, *Manifest) error

// InspectRetiredSegmentFiles reports physical files that are still present for
// manifest-retired segment refs without deleting anything.
func InspectRetiredSegmentFiles(dir string) (*RetiredSegmentFileInspection, error) {
	return inspectRetiredSegmentFiles(context.Background(), dir, "retired inspect", nil)
}

// PruneRetiredSegmentFiles removes physical files referenced only by the
// manifest's retired list. It leaves manifest.json and snapshot-catalog.json
// untouched so already signed catalogs keep authenticating the active view.
func PruneRetiredSegmentFiles(dir string) (*PruneRetiredSegmentFilesResult, error) {
	return PruneRetiredSegmentFilesContext(context.Background(), dir)
}

// PruneRetiredSegmentFilesContext is the cancellable lifecycle variant. A
// cancellation during active-view verification returns before any retired file
// is removed, preserving the deletion gate's all-or-nothing safety property.
func PruneRetiredSegmentFilesContext(ctx context.Context, dir string) (*PruneRetiredSegmentFilesResult, error) {
	return PruneRetiredSegmentFilesContextWithVerifier(ctx, dir, nil)
}

// PruneRetiredSegmentFilesContextWithVerifier lets the composed lifecycle
// supply a content-addressed active-view verifier while preserving the same
// all-or-nothing deletion boundary as the exhaustive default.
func PruneRetiredSegmentFilesContextWithVerifier(ctx context.Context, dir string, verifyActive ActiveManifestVerifier) (*PruneRetiredSegmentFilesResult, error) {
	return pruneRetiredSegmentFilesContextWithVerifierAndSync(ctx, dir, verifyActive, syncSnapshotDir)
}

// withColdGCLeases acquires a single non-nested cold GC lease on manager.
// Go's sync.RWMutex is non-reentrant, so nesting WithColdGCLease calls on the
// same manager would self-deadlock if a writer queued between acquisitions.
// When a physical file aliases multiple distinct retired staging content IDs,
// fail closed by deferring deletion (returning false, nil) instead of nesting.
func withColdGCLeases(manager interface {
	WithColdGCLease([32]byte, func() error) (bool, error)
}, ids [][32]byte, fn func() error) (bool, error) {
	if len(ids) != 1 {
		return false, nil
	}
	return manager.WithColdGCLease(ids[0], fn)
}

func pruneRetiredSegmentFilesContextWithVerifierAndSync(ctx context.Context, dir string, verifyActive ActiveManifestVerifier, syncDir func(string) error) (res *PruneRetiredSegmentFilesResult, retErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if syncDir == nil {
		syncDir = syncSnapshotDir
	}
	defer func() {
		if retErr == nil && res != nil && !res.DeferredForReaders && !res.DeferredForStaging && dir != "" {
			drainAbandonedBuiltOutputs(dir)
		}
	}()
	binding, staging := historyStagingRetentionFor(dir)
	if staging {
		if !binding.isReady() {
			if err := reconcileHistoryStagingColdDependenciesWithSync(ctx, dir, syncDir); err != nil {
				return &PruneRetiredSegmentFilesResult{DeferredForStaging: true}, err
			}
		}
		// Check readiness without holding binding.mu across caller-supplied
		// active-manifest verification so a verifyActive callback calling
		// AcquireHistoryStagingPublicationRead cannot self-deadlock.
		if !binding.isReady() {
			return &PruneRetiredSegmentFilesResult{DeferredForStaging: true}, nil
		}
	}
	// Fast non-blocking probe: avoid running active-view verification when a
	// reader already holds a lease, then release immediately so RPC readers are
	// not blocked while inspectRetiredSegmentFiles / verifyActive runs.
	probeRelease, ok := tryHistoryRetirement()
	if !ok {
		return &PruneRetiredSegmentFilesResult{DeferredForReaders: true}, nil
	}
	probeRelease()

	if dir == "" {
		return nil, errors.New("snapshots: retired segment prune directory is empty")
	}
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
	// Read manifest.json ONCE into a single immutable snapshot and derive
	// the digest, inspected manifest, and staging retirement identities from
	// that exact snapshot (eliminating multi-read A -> B -> A mismatch).
	snapshotManifest, manifestDigest, _, err := readManifestSnapshotStrict(canonRoot)
	if err != nil {
		if errors.Is(err, errManifestSnapshotChanged) {
			return &PruneRetiredSegmentFilesResult{DeferredForReaders: true}, nil
		}
		return nil, err
	}

	inspection, err := inspectRetiredSegmentFilesFromManifest(ctx, canonRoot, snapshotManifest, "retired prune", verifyActive)
	if err != nil {
		return nil, err
	}
	result := &PruneRetiredSegmentFilesResult{
		RetiredSegments:       inspection.RetiredSegments,
		FilesMissing:          inspection.FilesMissing,
		FilesSkippedActive:    inspection.FilesSkippedActive,
		FilesSkippedPublished: inspection.FilesSkippedPublished,
		FilesSkippedRetained:  inspection.FilesSkippedRetained,
	}
	if len(inspection.PresentFiles) == 0 {
		// Retry any previously failed nested-directory fsyncs even when all
		// already-unlinked retired files now report ENOENT.
		if syncErr := flushDeletedDirsWithSync(canonRoot, nil, syncDir); syncErr != nil {
			return result, fmt.Errorf("snapshots: sync retired prune directory: %w", syncErr)
		}
		return result, nil
	}
	// Phase 1 (outside historyReadLeaseGate & manifestPublicationMu, and AFTER
	// verifyActive finishes so any temporary verification scratch dirs under
	// canonRoot have already been cleaned up): build strictly-validated
	// protection maps and capture fresh manifest, published-lease, and
	// parent-directory fingerprints for O(P + D) Phase 2 authentication.
	prot, stale, err := prepareRetirementProtection(canonRoot, retirementPrepareOptions{
		includeStagedRetired: staging,
		wantPathsByBase:      true,
		operation:            "retired prune",
	})
	if err != nil {
		return result, err
	}
	if stale || prot.batchSnap.prodRawDigest != manifestDigest {
		result.DeferredForReaders = true
		return result, nil
	}

	// Phase 2: Reacquire binding.mu (when staged) BEFORE historyRetirement ->
	// manifestPublicationMu (strictly preserving acyclic lock ordering),
	// revalidate readiness, durability, pending output reservations, and
	// authenticate Phase 1 protection in O(P + D) syscalls, then perform unlinks.
	if staging {
		binding.mu.Lock()
		defer binding.mu.Unlock()
		if !binding.ready {
			result.DeferredForStaging = true
			return result, nil
		}
	}
	release, ok := tryHistoryRetirement()
	if !ok {
		result.DeferredForReaders = true
		return result, nil
	}
	defer release()
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()
	if !staging && historyStagingColdRetentionActive(canonRoot) {
		result.DeferredForStaging = true
		return result, nil
	}
	if curCanon, rErr := resolveSnapshotRootStrict(dir); rErr != nil || curCanon != canonRoot {
		result.DeferredForReaders = true
		return result, nil
	}
	if curRoot, rErr := os.Lstat(canonRoot); rErr != nil || !curRoot.IsDir() || curRoot.Mode()&os.ModeSymlink != 0 || !os.SameFile(rootInfo, curRoot) {
		result.DeferredForReaders = true
		return result, nil
	}
	// Confirm the authoritative on-disk manifest is durably synced BEFORE
	// authenticating Phase 1 protection maps and unlinking any retired inputs,
	// covering both staged and non-staged dirs after a prior post-rename syncDir failure.
	if err := syncDir(canonRoot); err != nil {
		return result, err
	}
	if err := syncPublishedSnapshotManifestsDir(canonRoot); err != nil {
		return result, fmt.Errorf("snapshots: sync published manifests before retired prune: %w", err)
	}
	if hasPendingSnapshotBuild(canonRoot) {
		result.DeferredForReaders = true
		return result, nil
	}
	if valid, needFallback := verifyRetirementProtectionValidLocked(canonRoot, prot); !valid {
		if !needFallback {
			result.DeferredForReaders = true
			return result, nil
		}
		fallbackProt, fallbackStale, fallbackErr := prepareRetirementProtection(canonRoot, retirementPrepareOptions{
			includeStagedRetired: staging,
			wantPathsByBase:      true,
			operation:            "retired prune",
		})
		if fallbackErr != nil {
			return result, fallbackErr
		}
		if fallbackStale || fallbackProt.batchSnap.prodRawDigest != manifestDigest {
			result.DeferredForReaders = true
			return result, nil
		}
		prot = fallbackProt
	}
	allBindings := prot.allBindings
	liveActive := prot.liveActive
	liveActivePhys := prot.liveActivePhys
	liveActiveByBase := prot.liveActiveByBase
	liveActivePathsByBase := prot.liveActivePathsByBase
	publishedActive := prot.publishedActive
	publishedActivePhys := prot.publishedActivePhys
	publishedActiveByBase := prot.publishedActiveByBase
	publishedActivePathsByBase := prot.publishedActivePathsByBase
	retiredIDs := prot.retiredIDs
	stateHistoryPaths := prot.stateHistoryPaths
	stateHistoryPhysIDs := prot.stateHistoryPhysIDs
	stateHistoryPhysUnknown := prot.stateHistoryPhysUnknown
	phase2UnverifiedRetainedSnap, retainedErr := loadEventLogV8UnverifiedRetainedSnapshot(canonRoot)
	if retainedErr != nil {
		return result, fmt.Errorf("snapshots: load event-log V8 unverified-retained protection before retired prune: %w", retainedErr)
	}

	deletedDirs := make(map[string]struct{})
	deletedDirInfos := make(map[string]os.FileInfo)
	recordDeletedDirs := func(normRel, physPath string) {
		physDir := filepath.Clean(filepath.Dir(physPath))
		logParent := filepath.Clean(filepath.Dir(filepath.Join(canonRoot, filepath.FromSlash(normRel))))
		for _, d := range []string{physDir, logParent} {
			deletedDirs[d] = struct{}{}
			if _, ok := deletedDirInfos[d]; !ok {
				if st, stErr := os.Lstat(d); stErr == nil && st.IsDir() && st.Mode()&os.ModeSymlink == 0 {
					deletedDirInfos[d] = st
				}
			}
		}
	}
	// verifyBeforeRemove runs AFTER beginEvictImmutableReadCachesForPath and
	// immediately before os.Remove. Returns (ok, missing).
	verifyBeforeRemove := func(relPath, normRel, wantPhys string, wantFP verifiedSnapshotFileFingerprint) (bool, bool) {
		if hook := testAfterEvictBeforeRemoveHook; hook != nil {
			hook(canonRoot, normRel, wantPhys)
		}
		if hook := testBeforeRetiredPruneRemoveHook; hook != nil {
			hook(canonRoot, wantPhys)
		}
		if curCanon, rErr := resolveSnapshotRootStrict(dir); rErr != nil || curCanon != canonRoot {
			return false, false
		}
		if curRoot, rErr := os.Lstat(canonRoot); rErr != nil || !curRoot.IsDir() || curRoot.Mode()&os.ModeSymlink != 0 || !os.SameFile(rootInfo, curRoot) {
			return false, false
		}
		dirsOK, dirErr := verifySnapshotDirBindings(canonRoot, allBindings)
		if dirErr != nil || !dirsOK {
			return false, false
		}
		_, _, curPhys, pathErr := resolveValidatedSnapshotPath(canonRoot, relPath)
		if pathErr != nil || curPhys != wantPhys {
			return false, false
		}
		curInfo, statErr := os.Lstat(wantPhys)
		if os.IsNotExist(statErr) {
			return false, true
		}
		if statErr != nil || !curInfo.Mode().IsRegular() {
			return false, false
		}
		if wantFP.info != nil && !snapshotFileIdentityMatches(wantFP, snapshotFileFingerprint(curInfo)) {
			return false, false
		}
		base := protectedManifestBaseKey(normRel)
		if bps := liveActivePathsByBase[base]; len(bps) > 0 {
			infos, ok, err := verifyProtectedBasePathsWithCache(canonRoot, bps, nil)
			if err != nil || !ok || fileInfoMatchesAny(curInfo, infos) {
				return false, false
			}
		}
		if bps := publishedActivePathsByBase[base]; len(bps) > 0 {
			infos, ok, err := verifyProtectedBasePathsWithCache(canonRoot, bps, nil)
			if err != nil || !ok || fileInfoMatchesAny(curInfo, infos) {
				return false, false
			}
		}
		if protected, rErr := phase2UnverifiedRetainedSnap.protectsFresh(canonRoot, relPath, wantPhys, curInfo); rErr != nil || protected {
			return false, false
		}
		return true, false
	}

	var loopErr error
	for _, file := range inspection.PresentFiles {
		if err := ctx.Err(); err != nil {
			loopErr = err
			break
		}
		if _, activeNow := liveActive[file.Path]; activeNow {
			result.FilesSkippedActive++
			continue
		}
		if _, protected := publishedActive[file.Path]; protected {
			result.FilesSkippedPublished++
			continue
		}
		normRel, _, physPath, pathErr := resolveValidatedSnapshotPath(canonRoot, file.Path)
		if pathErr != nil {
			loopErr = fmt.Errorf("snapshots: validate retired segment %q before remove: %w", file.Path, pathErr)
			break
		}
		// Reject any tier-symlink substitution between inspection and deletion
		// (e.g. tierB redirected to extC during syncDir or active verification).
		if file.physPath != "" && physPath != file.physPath {
			result.DeferredForReaders = true
			continue
		}
		if _, activeNow := liveActivePhys[physPath]; activeNow {
			result.FilesSkippedActive++
			continue
		}
		if _, protected := publishedActivePhys[physPath]; protected {
			result.FilesSkippedPublished++
			continue
		}
		if protected, rErr := phase2UnverifiedRetainedSnap.protectsFresh(canonRoot, file.Path, physPath, file.fp.info); rErr != nil {
			loopErr = fmt.Errorf("snapshots: check event-log V8 unverified-retained protection before remove: %w", rErr)
			break
		} else if protected {
			result.FilesSkippedRetained++
			continue
		}
		baseKey := protectedManifestBaseKey(normRel)
		if file.fp.info != nil {
			if fileInfoMatchesAny(file.fp.info, liveActiveByBase[baseKey]) {
				result.FilesSkippedActive++
				continue
			}
			if fileInfoMatchesAny(file.fp.info, publishedActiveByBase[baseKey]) {
				result.FilesSkippedPublished++
				continue
			}
		}
		if err := func() error {
			endDelete, canDelete := beginPendingOutputDelete(canonRoot, normRel)
			if !canDelete {
				result.DeferredForReaders = true
				return nil
			}
			defer endDelete()
			if staging {
				_, isLexHistory := stateHistoryPaths[file.Path]
				physIDs := stateHistoryPhysIDs[physPath]
				if isLexHistory || len(physIDs) > 0 || stateHistoryPhysUnknown[physPath] {
					if stateHistoryPhysUnknown[physPath] {
						result.DeferredForStaging = true
						return nil
					}
					ids := append([][32]byte(nil), physIDs...)
					if isLexHistory {
						id, known := retiredIDs[file.Path]
						if !known {
							result.DeferredForStaging = true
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
						result.DeferredForStaging = true
						return nil
					}
					var missing bool
					var bindingChanged bool
					removed, err := withColdGCLeases(binding.manager, ids, func() error {
						finishEvict := beginEvictImmutableReadCachesForPath(canonRoot, normRel)
						defer finishEvict()
						ok, gone := verifyBeforeRemove(file.Path, normRel, physPath, file.fp)
						if gone {
							missing = true
							return nil
						}
						if !ok {
							bindingChanged = true
							return nil
						}
						if err := os.Remove(physPath); err != nil {
							if os.IsNotExist(err) {
								missing = true
								return nil
							}
							return err
						}
						return nil
					})
					if err != nil {
						return fmt.Errorf("snapshots: remove retired segment %q: %w", file.Path, err)
					}
					if bindingChanged {
						result.DeferredForStaging = true
						return nil
					}
					if missing {
						result.FilesMissing++
						return nil
					}
					if !removed {
						result.DeferredForStaging = true
						return nil
					}
					recordDeletedDirs(normRel, physPath)
					result.FilesDeleted++
					result.BytesDeleted += file.Size
					result.DeletedPaths = append(result.DeletedPaths, file.Path)
					return nil
				}
			}
			finishEvict := beginEvictImmutableReadCachesForPath(canonRoot, normRel)
			defer finishEvict()
			ok, gone := verifyBeforeRemove(file.Path, normRel, physPath, file.fp)
			if gone {
				result.FilesMissing++
				return nil
			}
			if !ok {
				result.DeferredForReaders = true
				return nil
			}
			if err := os.Remove(physPath); err != nil {
				if os.IsNotExist(err) {
					result.FilesMissing++
					return nil
				}
				return fmt.Errorf("snapshots: remove retired segment %q: %w", file.Path, err)
			}
			recordDeletedDirs(normRel, physPath)
			result.FilesDeleted++
			result.BytesDeleted += file.Size
			result.DeletedPaths = append(result.DeletedPaths, file.Path)
			return nil
		}(); err != nil {
			loopErr = err
			break
		}
	}
	if _, syncErr := flushDeletedDirsWithSyncTracking(canonRoot, deletedDirs, deletedDirInfos, syncDir); syncErr != nil {
		wrappedSync := fmt.Errorf("snapshots: sync retired prune directory: %w", syncErr)
		if loopErr != nil {
			return result, errors.Join(loopErr, wrappedSync)
		}
		return result, wrappedSync
	}
	if loopErr != nil {
		return result, loopErr
	}
	return result, nil
}

func inspectRetiredSegmentFiles(ctx context.Context, dir, operation string, verifyActive ActiveManifestVerifier) (*RetiredSegmentFileInspection, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if dir == "" {
		return nil, errors.New("snapshots: retired segment prune directory is empty")
	}
	manifest, err := loadProductionManifestReadOnly(dir)
	if err != nil {
		return nil, err
	}
	return inspectRetiredSegmentFilesFromManifest(ctx, dir, manifest, operation, verifyActive)
}

func inspectRetiredSegmentFilesFromManifest(ctx context.Context, dir string, manifest *Manifest, operation string, verifyActive ActiveManifestVerifier) (*RetiredSegmentFileInspection, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if dir == "" {
		return nil, errors.New("snapshots: retired segment prune directory is empty")
	}
	if manifest == nil {
		return nil, errors.New("snapshots: nil manifest for retired inspection")
	}
	result := &RetiredSegmentFileInspection{RetiredSegments: len(manifest.Retired)}
	if len(manifest.Retired) == 0 {
		return result, nil
	}

	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return nil, err
	}
	unverifiedRetained, err := loadEventLogV8UnverifiedRetainedProtection(canonRoot)
	if err != nil {
		return nil, fmt.Errorf("snapshots: load event-log V8 unverified-retained protection before %s: %w", operation, err)
	}
	skippedRetainedPaths := make(map[string]struct{})

	active := make(map[string]struct{}, len(manifest.Segments))
	activePhys := make(map[string]struct{}, len(manifest.Segments))
	activeByBase := make(map[string][]os.FileInfo, len(manifest.Segments))
	activeDirCache := make(map[string]string, 8)
	for _, ref := range manifest.Segments {
		if ref.Path == "" {
			continue
		}
		active[ref.Path] = struct{}{}
		phys, leafInfo, physErr := resolveRefPhysicalPathStrictCachedWithInfo(canonRoot, ref.Path, activeDirCache, nil)
		if physErr != nil {
			return nil, fmt.Errorf("snapshots: resolve active segment %q before %s: %w", ref.Path, operation, physErr)
		}
		activePhys[phys] = struct{}{}
		if leafInfo != nil {
			base := protectedManifestBaseKey(ref.Path)
			activeByBase[base] = append(activeByBase[base], leafInfo)
		}
	}
	publishedActive := make(map[string]struct{})
	publishedActivePhys := make(map[string]struct{})
	publishedByBase := make(map[string][]os.FileInfo)
	published, err := LoadPublishedSnapshotManifests(canonRoot)
	if err != nil {
		return nil, fmt.Errorf("snapshots: load published manifest leases before %s: %w", operation, err)
	}
	pubDirCache := make(map[string]string, 8)
	for _, generation := range published {
		for _, ref := range generation.Manifest.Segments {
			if ref.Path == "" {
				continue
			}
			publishedActive[ref.Path] = struct{}{}
			phys, leafInfo, physErr := resolveRefPhysicalPathStrictCachedWithInfo(canonRoot, ref.Path, pubDirCache, nil)
			if physErr != nil {
				return nil, fmt.Errorf("snapshots: resolve published segment %q before %s: %w", ref.Path, operation, physErr)
			}
			publishedActivePhys[phys] = struct{}{}
			if leafInfo != nil {
				base := protectedManifestBaseKey(ref.Path)
				publishedByBase[base] = append(publishedByBase[base], leafInfo)
			}
		}
	}

	seenRetired := make(map[string]struct{}, len(manifest.Retired))
	seenRetiredPhys := make(map[string]struct{}, len(manifest.Retired))
	for _, ref := range manifest.Retired {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, ok := active[ref.Path]; ok {
			result.FilesSkippedActive++
			continue
		}
		if _, ok := publishedActive[ref.Path]; ok {
			result.FilesSkippedPublished++
			continue
		}
		_, _, physPath, pathErr := resolveValidatedSnapshotPath(canonRoot, ref.Path)
		if pathErr != nil {
			return result, fmt.Errorf("snapshots: validate retired segment %q before %s: %w", ref.Path, operation, pathErr)
		}
		if _, ok := activePhys[physPath]; ok {
			result.FilesSkippedActive++
			continue
		}
		if _, ok := publishedActivePhys[physPath]; ok {
			result.FilesSkippedPublished++
			continue
		}
		if _, ok := seenRetired[ref.Path]; ok {
			continue
		}
		if _, ok := seenRetiredPhys[physPath]; ok {
			continue
		}
		seenRetired[ref.Path] = struct{}{}
		seenRetiredPhys[physPath] = struct{}{}

		stat, err := os.Lstat(physPath)
		if os.IsNotExist(err) {
			result.FilesMissing++
			continue
		}
		if err != nil {
			return result, fmt.Errorf("snapshots: stat retired segment %q: %w", ref.Path, err)
		}
		if stat.IsDir() {
			return result, fmt.Errorf("snapshots: retired segment %q is a directory", ref.Path)
		}
		base := protectedManifestBaseKey(ref.Path)
		if fileInfoMatchesAny(stat, activeByBase[base]) {
			result.FilesSkippedActive++
			continue
		}
		if fileInfoMatchesAny(stat, publishedByBase[base]) {
			result.FilesSkippedPublished++
			continue
		}
		if unverifiedRetained.protects(ref.Path, physPath, stat) {
			result.FilesSkippedRetained++
			skippedRetainedPaths[ref.Path] = struct{}{}
			continue
		}
		result.FilesPresent++
		size := uint64(stat.Size())
		result.BytesPresent += size
		result.PresentFiles = append(result.PresentFiles, RetiredSegmentFile{
			Path:     ref.Path,
			Size:     size,
			physPath: physPath,
			fp:       snapshotFileFingerprint(stat),
		})
	}
	// Full companion verification is a deletion gate, not a periodic scrub.
	// SnapshotLifecycle calls this after every bounded catch-up build, so doing
	// an active-view scan when there is nothing to delete turns incremental
	// sync into an O(number of active history records) maintenance loop. Keep
	// the strict preflight immediately before returning deletion candidates.
	if len(result.PresentFiles) > 0 {
		var err error
		if verifyActive != nil {
			cloned := cloneManifest(manifest)
			if len(skippedRetainedPaths) > 0 || !unverifiedRetained.empty() {
				filtered := make([]SegmentRef, 0, len(cloned.Retired))
				for _, r := range cloned.Retired {
					if _, skipped := skippedRetainedPaths[r.Path]; skipped || unverifiedRetained.protects(r.Path, "", nil) {
						continue
					}
					filtered = append(filtered, r)
				}
				cloned.Retired = filtered
			}
			verifyManifest := manifestLookupView(cloned)
			err = verifyActive(ctx, dir, verifyManifest)
		} else {
			verifyManifest := manifestLookupView(manifest)
			_, err = VerifyLoadedManifestFiles(dir, verifyManifest, VerifyManifestOptions{Context: ctx})
		}
		if err != nil {
			return nil, fmt.Errorf("snapshots: active segment preflight failed before %s: %w", operation, err)
		}
	}
	return result, nil
}
