package snapshots

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

type PruneRetiredSegmentFilesResult struct {
	DeferredForReaders    bool
	DeferredForStaging    bool
	RetiredSegments       int
	FilesDeleted          int
	FilesMissing          int
	FilesSkippedActive    int
	FilesSkippedPublished int
	BytesDeleted          uint64
	DeletedPaths          []string
}

type RetiredSegmentFile struct {
	Path string
	Size uint64
}

type RetiredSegmentFileInspection struct {
	RetiredSegments       int
	FilesPresent          int
	FilesMissing          int
	FilesSkippedActive    int
	FilesSkippedPublished int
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

func pruneRetiredSegmentFilesContextWithVerifierAndSync(ctx context.Context, dir string, verifyActive ActiveManifestVerifier, syncDir func(string) error) (*PruneRetiredSegmentFilesResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if syncDir == nil {
		syncDir = syncSnapshotDir
	}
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
	// Read manifest.json ONCE into a single immutable byte snapshot and derive
	// the digest, inspected manifest, and staging retirement identities from
	// that exact snapshot (eliminating multi-read A -> B -> A mismatch).
	rawManifest, err := os.ReadFile(filepath.Join(dir, ManifestFile))
	if err != nil {
		return nil, err
	}
	manifestDigest := sha256.Sum256(rawManifest)
	snapshotManifest, err := decodeProductionManifest(rawManifest)
	if err != nil {
		return nil, err
	}

	inspection, err := inspectRetiredSegmentFilesFromManifest(ctx, dir, snapshotManifest, "retired prune", verifyActive)
	if err != nil {
		return nil, err
	}
	result := &PruneRetiredSegmentFilesResult{
		RetiredSegments:       inspection.RetiredSegments,
		FilesMissing:          inspection.FilesMissing,
		FilesSkippedActive:    inspection.FilesSkippedActive,
		FilesSkippedPublished: inspection.FilesSkippedPublished,
	}
	if len(inspection.PresentFiles) == 0 {
		return result, nil
	}
	var retiredIDs map[string][32]byte
	var stateHistoryPaths map[string]struct{}
	if staging {
		retiredIDs, _, err = retiredHistoryStagingTrios(snapshotManifest)
		if err != nil {
			return result, err
		}
		stateHistoryPaths = make(map[string]struct{})
		for _, ref := range snapshotManifest.Retired {
			if ref.NormalizedDataset() == SegmentDatasetStateDomainChange && (ref.Kind == SegmentHistory || ref.Kind == SegmentInverted || ref.Kind == SegmentAccessor) {
				stateHistoryPaths[ref.Path] = struct{}{}
			}
		}
	}

	// Reacquire binding.mu (when staged) BEFORE historyRetirement ->
	// manifestPublicationMu (strictly preserving acyclic lock ordering),
	// revalidate readiness, manifest identity, active paths, durability, and
	// pending output reservations, then perform physical unlinks.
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
	if !staging && historyStagingColdRetentionActive(dir) {
		result.DeferredForStaging = true
		return result, nil
	}
	currentRawManifest, err := os.ReadFile(filepath.Join(dir, ManifestFile))
	if err != nil || sha256.Sum256(currentRawManifest) != manifestDigest {
		result.DeferredForReaders = true
		return result, nil
	}
	liveManifest, err := decodeProductionManifest(currentRawManifest)
	if err != nil {
		result.DeferredForReaders = true
		return result, nil
	}
	liveActive := make(map[string]struct{}, len(liveManifest.Segments))
	for _, ref := range liveManifest.Segments {
		if ref.Path != "" {
			liveActive[ref.Path] = struct{}{}
		}
	}
	// Confirm the authoritative on-disk manifest is durably synced before
	// unlinking any retired inputs, covering both staged and non-staged dirs
	// after a prior post-rename syncDir failure.
	if err := syncDir(dir); err != nil {
		return result, err
	}
	if err := syncPublishedSnapshotManifestsDir(dir); err != nil {
		return result, fmt.Errorf("snapshots: sync published manifests before retired prune: %w", err)
	}
	if hasPendingSnapshotBuild(dir) {
		result.DeferredForReaders = true
		return result, nil
	}
	publishedActive := make(map[string]struct{})
	published, err := LoadPublishedSnapshotManifests(dir)
	if err != nil {
		return result, fmt.Errorf("snapshots: recheck published manifest leases before retired prune: %w", err)
	}
	for _, generation := range published {
		for _, ref := range generation.Manifest.Segments {
			publishedActive[ref.Path] = struct{}{}
		}
	}

	for _, file := range inspection.PresentFiles {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		if _, activeNow := liveActive[file.Path]; activeNow {
			result.FilesSkippedActive++
			continue
		}
		if _, protected := publishedActive[file.Path]; protected {
			result.FilesSkippedPublished++
			continue
		}
		if err := func() error {
			endDelete, canDelete := beginPendingOutputDelete(dir, file.Path)
			if !canDelete {
				result.DeferredForReaders = true
				return nil
			}
			defer endDelete()
			if staging {
				if _, isHistory := stateHistoryPaths[file.Path]; isHistory {
					id, known := retiredIDs[file.Path]
					if !known {
						result.DeferredForStaging = true
						return nil
					}
					var missing bool
					removed, err := binding.manager.WithColdGCLease(id, func() error {
						finishEvict := beginEvictImmutableReadCachesForPath(dir, file.Path)
						defer finishEvict()
						if err := os.Remove(filepath.Join(dir, file.Path)); err != nil {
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
					if missing {
						result.FilesMissing++
						return nil
					}
					if !removed {
						result.DeferredForStaging = true
						return nil
					}
					result.FilesDeleted++
					result.BytesDeleted += file.Size
					result.DeletedPaths = append(result.DeletedPaths, file.Path)
					return nil
				}
			}
			finishEvict := beginEvictImmutableReadCachesForPath(dir, file.Path)
			defer finishEvict()
			if err := os.Remove(filepath.Join(dir, file.Path)); err != nil {
				if os.IsNotExist(err) {
					result.FilesMissing++
					return nil
				}
				return fmt.Errorf("snapshots: remove retired segment %q: %w", file.Path, err)
			}
			result.FilesDeleted++
			result.BytesDeleted += file.Size
			result.DeletedPaths = append(result.DeletedPaths, file.Path)
			return nil
		}(); err != nil {
			return result, err
		}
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

	active := make(map[string]struct{}, len(manifest.Segments))
	for _, ref := range manifest.Segments {
		active[ref.Path] = struct{}{}
	}
	publishedActive := make(map[string]struct{})
	published, err := LoadPublishedSnapshotManifests(dir)
	if err != nil {
		return nil, fmt.Errorf("snapshots: load published manifest leases before %s: %w", operation, err)
	}
	for _, generation := range published {
		for _, ref := range generation.Manifest.Segments {
			publishedActive[ref.Path] = struct{}{}
		}
	}

	seenRetired := make(map[string]struct{}, len(manifest.Retired))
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
		if _, ok := seenRetired[ref.Path]; ok {
			continue
		}
		seenRetired[ref.Path] = struct{}{}

		abs := filepath.Join(dir, ref.Path)
		stat, err := os.Lstat(abs)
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
		result.FilesPresent++
		size := uint64(stat.Size())
		result.BytesPresent += size
		result.PresentFiles = append(result.PresentFiles, RetiredSegmentFile{Path: ref.Path, Size: size})
	}
	// Full companion verification is a deletion gate, not a periodic scrub.
	// SnapshotLifecycle calls this after every bounded catch-up build, so doing
	// an active-view scan when there is nothing to delete turns incremental
	// sync into an O(number of active history records) maintenance loop. Keep
	// the strict preflight immediately before returning deletion candidates.
	if len(result.PresentFiles) > 0 {
		verifyManifest := manifestLookupView(manifest)
		var err error
		if verifyActive != nil {
			err = verifyActive(ctx, dir, verifyManifest)
		} else {
			_, err = VerifyLoadedManifestFiles(dir, verifyManifest, VerifyManifestOptions{Context: ctx})
		}
		if err != nil {
			return nil, fmt.Errorf("snapshots: active segment preflight failed before %s: %w", operation, err)
		}
	}
	return result, nil
}
