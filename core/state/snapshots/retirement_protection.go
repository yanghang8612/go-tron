package snapshots

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// errManifestSnapshotChanged indicates that manifest.json was atomically
// replaced by a concurrent publication while Phase 1 was reading it outside
// manifestPublicationMu; callers should defer cleanly rather than fail hard.
var errManifestSnapshotChanged = errors.New("snapshots: manifest changed while reading")

// testAfterManifestPreStatHook is a test-only seam invoked between the pre-read
// Lstat and os.ReadFile in readManifestSnapshotStrict to exercise concurrent
// manifest publication deferral.
var testAfterManifestPreStatHook func(canonRoot string)

// testBeforeRetirementLockVerifyHook is a test-only seam invoked inside the
// exclusive historyReadLeaseGate + manifestPublicationMu critical section right
// before verifying the pre-built retirement protection snapshot.
var testBeforeRetirementLockVerifyHook func(canonRoot string)

// testAfterRetirementPrepareHook is a test-only seam invoked after Phase 1
// (outside historyReadLeaseGate) finishes building the strict retirement
// protection snapshot and before Phase 2 acquires the exclusive lock.
var testAfterRetirementPrepareHook func(canonRoot string)

type trackedRetirementDir struct {
	path string
	fp   verifiedSnapshotFileFingerprint
}

// retirementProtectionSnapshot holds the strictly-validated protection maps
// built in Phase 1 (outside historyReadLeaseGate) together with the manifest,
// published-generation, and parent-directory metadata required to authenticate
// them in O(P + D) syscalls during Phase 2 under historyReadLeaseGate.Lock().
type retirementProtectionSnapshot struct {
	canonRoot string
	manifest  *Manifest
	batchSnap protectedManifestBatchSnapshot

	allBindings []protectedManifestDirBinding
	trackedDirs []trackedRetirementDir

	liveActive            map[string]struct{}
	liveActivePhys        map[string]struct{}
	liveActiveByBase      map[string][]os.FileInfo
	liveActivePathsByBase map[string][]protectedManifestBasePath

	publishedActive            map[string]struct{}
	publishedActivePhys        map[string]struct{}
	publishedActiveByBase      map[string][]os.FileInfo
	publishedActivePathsByBase map[string][]protectedManifestBasePath

	retiredIDs              map[string][32]byte
	stateHistoryPaths       map[string]struct{}
	stateHistoryPhysIDs     map[string][][32]byte
	stateHistoryPhysUnknown map[string]bool
}

type retirementPrepareOptions struct {
	// Optional pre-loaded manifest snapshot (used by PruneRetiredSegmentFiles
	// to reuse its single immutable manifest.json read). When manifest != nil,
	// prodWriteEpoch/pubEpoch/prodFileFP/prodDigest must have been captured
	// from that exact read.
	manifest       *Manifest
	prodWriteEpoch uint64
	pubEpoch       uint64
	prodFileFP     verifiedSnapshotFileFingerprint
	prodDigest     [32]byte

	// extraActive holds additional active references (such as compaction's
	// newRefs) that must also be strictly validated and protected.
	extraActive []SegmentRef

	// includeStagedRetired resolves staging state-domain-change retired refs
	// and derives their content IDs from the same manifest snapshot.
	includeStagedRetired bool

	// wantPathsByBase records per-basename relative/physical path lists needed
	// by PruneRetiredSegmentFiles's post-eviction verifyBeforeRemove recheck.
	wantPathsByBase bool

	// operation names the calling cleanup path for error messages.
	operation string
}

// readManifestSnapshotStrict reads canonRoot/manifest.json once and returns the
// decoded manifest along with its SHA-256 digest and verified file fingerprint.
// Fails if the file is not a regular file or changes identity during the read.
func readManifestSnapshotStrict(canonRoot string) (*Manifest, [32]byte, verifiedSnapshotFileFingerprint, error) {
	var zero [32]byte
	manifestPath := filepath.Join(canonRoot, ManifestFile)
	preInfo, err := os.Lstat(manifestPath)
	if err != nil {
		return nil, zero, verifiedSnapshotFileFingerprint{}, err
	}
	if !preInfo.Mode().IsRegular() {
		return nil, zero, verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: manifest %q is not a regular file", manifestPath)
	}
	preFP := snapshotFileFingerprint(preInfo)
	if hook := testAfterManifestPreStatHook; hook != nil {
		hook(canonRoot)
	}
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return nil, zero, verifiedSnapshotFileFingerprint{}, err
	}
	postInfo, err := os.Lstat(manifestPath)
	if err != nil {
		return nil, zero, verifiedSnapshotFileFingerprint{}, err
	}
	postFP := snapshotFileFingerprint(postInfo)
	if !snapshotFileIdentityMatches(preFP, postFP) {
		return nil, zero, verifiedSnapshotFileFingerprint{}, fmt.Errorf("%w: %q", errManifestSnapshotChanged, manifestPath)
	}
	manifest, err := decodeProductionManifest(raw)
	if err != nil {
		return nil, zero, verifiedSnapshotFileFingerprint{}, err
	}
	return manifest, sha256.Sum256(raw), postFP, nil
}

// loadPublishedSnapshotManifestsWithStamps loads all retained immutable
// published manifests and captures directory + per-file fingerprints and
// digests in a single pass so Phase 2 can authenticate them without re-decoding.
func loadPublishedSnapshotManifestsWithStamps(canonRoot string) (
	published []PublishedSnapshotManifest,
	pubDirExists bool,
	pubDirFP verifiedSnapshotFileFingerprint,
	stamps []cachedPublishedManifestStamp,
	stale bool,
	err error,
) {
	pubRoot := filepath.Join(canonRoot, SnapshotPublishedDir)
	preDirInfo, statErr := os.Lstat(pubRoot)
	if os.IsNotExist(statErr) {
		return nil, false, verifiedSnapshotFileFingerprint{}, nil, false, nil
	}
	if statErr != nil {
		return nil, false, verifiedSnapshotFileFingerprint{}, nil, false, statErr
	}
	if !preDirInfo.IsDir() || preDirInfo.Mode()&os.ModeSymlink != 0 {
		return nil, false, verifiedSnapshotFileFingerprint{}, nil, false, fmt.Errorf("snapshots: published manifests dir %q is not a physical directory", pubRoot)
	}
	pubDirExists = true
	pubDirFP = snapshotFileFingerprint(preDirInfo)

	entries, err := os.ReadDir(pubRoot)
	if os.IsNotExist(err) {
		return nil, false, verifiedSnapshotFileFingerprint{}, nil, true, nil
	}
	if err != nil {
		return nil, false, verifiedSnapshotFileFingerprint{}, nil, false, err
	}
	published = make([]PublishedSnapshotManifest, 0, len(entries))
	stamps = make([]cachedPublishedManifestStamp, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), "manifest-") || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		rel := filepath.ToSlash(filepath.Join(SnapshotPublishedDir, entry.Name()))
		if err := validateSnapshotCatalogManifestPath(rel); err != nil {
			return nil, false, verifiedSnapshotFileFingerprint{}, nil, false, err
		}
		abs := filepath.Join(pubRoot, entry.Name())
		preInfo, sErr := os.Lstat(abs)
		if os.IsNotExist(sErr) {
			return nil, false, verifiedSnapshotFileFingerprint{}, nil, true, nil
		}
		if sErr != nil {
			return nil, false, verifiedSnapshotFileFingerprint{}, nil, false, sErr
		}
		if !preInfo.Mode().IsRegular() {
			return nil, false, verifiedSnapshotFileFingerprint{}, nil, false, fmt.Errorf("snapshots: published manifest %q is not a regular file", rel)
		}
		preFP := snapshotFileFingerprint(preInfo)
		data, rErr := os.ReadFile(abs)
		if os.IsNotExist(rErr) {
			return nil, false, verifiedSnapshotFileFingerprint{}, nil, true, nil
		}
		if rErr != nil {
			return nil, false, verifiedSnapshotFileFingerprint{}, nil, false, rErr
		}
		postInfo, sErr := os.Lstat(abs)
		if os.IsNotExist(sErr) {
			return nil, false, verifiedSnapshotFileFingerprint{}, nil, true, nil
		}
		if sErr != nil {
			return nil, false, verifiedSnapshotFileFingerprint{}, nil, false, sErr
		}
		postFP := snapshotFileFingerprint(postInfo)
		if !snapshotFileIdentityMatches(preFP, postFP) {
			return nil, false, verifiedSnapshotFileFingerprint{}, nil, true, nil
		}
		manifest, dErr := decodeProductionManifest(data)
		if dErr != nil {
			return nil, false, verifiedSnapshotFileFingerprint{}, nil, false, fmt.Errorf("snapshots: decode published manifest %q: %w", rel, dErr)
		}
		want, pErr := publishedSnapshotManifestPath(manifest.Generation, checksumBytes(data))
		if pErr != nil {
			return nil, false, verifiedSnapshotFileFingerprint{}, nil, false, pErr
		}
		if rel != want {
			return nil, false, verifiedSnapshotFileFingerprint{}, nil, false, fmt.Errorf("snapshots: published manifest path %q does not match contents, want %q", rel, want)
		}
		published = append(published, PublishedSnapshotManifest{Path: rel, Manifest: manifest})
		stamps = append(stamps, cachedPublishedManifestStamp{
			name:    entry.Name(),
			info:    postInfo,
			size:    postInfo.Size(),
			modUnix: postInfo.ModTime().UnixNano(),
			fp:      postFP,
			digest:  sha256.Sum256(data),
			hasHash: true,
		})
	}
	sort.Slice(published, func(i, j int) bool {
		if published[i].Manifest.Generation == published[j].Manifest.Generation {
			return published[i].Path < published[j].Path
		}
		return published[i].Manifest.Generation < published[j].Manifest.Generation
	})
	sort.Slice(stamps, func(i, j int) bool {
		return stamps[i].name < stamps[j].name
	})

	postDirInfo, statErr := os.Lstat(pubRoot)
	if statErr != nil {
		return nil, false, verifiedSnapshotFileFingerprint{}, nil, true, nil
	}
	postDirFP := snapshotFileFingerprint(postDirInfo)
	if pubDirFP.hasChangeTime && postDirFP.hasChangeTime {
		if !pubDirFP.sameDir(postDirFP) {
			return nil, false, verifiedSnapshotFileFingerprint{}, nil, true, nil
		}
	} else if !postDirInfo.IsDir() || postDirInfo.Mode()&os.ModeSymlink != 0 || !os.SameFile(preDirInfo, postDirInfo) {
		return nil, false, verifiedSnapshotFileFingerprint{}, nil, true, nil
	}
	return published, pubDirExists, pubDirFP, stamps, false, nil
}

// prepareRetirementProtection performs Phase 1 strict protection validation
// outside historyReadLeaseGate.Lock(). Every active, extraActive, published,
// and (when requested) staged retired reference undergoes strict leaf Lstat
// validation (preserving R11-P1-03 fail-closed active leaf symlink rejection),
// while recording each unique resolved parent directory's fingerprint BEFORE
// inspecting leaves inside it so Phase 2 can authenticate namespace stability
// in O(P + D) syscalls under lock.
//
// Returns (nil, true, nil) when a concurrent publication/directory race is
// observed during Phase 1 and the caller should defer cleanly.
func prepareRetirementProtection(canonRoot string, opts retirementPrepareOptions) (*retirementProtectionSnapshot, bool, error) {
	op := opts.operation
	if op == "" {
		op = "retirement cleanup"
	}

	manifest := opts.manifest
	prodWriteEpoch := opts.prodWriteEpoch
	pubEpoch := opts.pubEpoch
	prodFP := opts.prodFileFP
	prodDigest := opts.prodDigest
	if manifest == nil {
		prodWriteEpoch = productionManifestWriteEpoch.Load()
		pubEpoch = publishedManifestCacheEpoch.Load()
		var err error
		manifest, prodDigest, prodFP, err = readManifestSnapshotStrict(canonRoot)
		if err != nil {
			if errors.Is(err, errManifestSnapshotChanged) {
				return nil, true, nil
			}
			return nil, false, err
		}
	}

	published, pubDirExists, pubDirFP, pubStamps, stale, err := loadPublishedSnapshotManifestsWithStamps(canonRoot)
	if err != nil {
		return nil, false, fmt.Errorf("snapshots: load published manifest leases before %s: %w", op, err)
	}
	if stale {
		return nil, true, nil
	}

	prot := &retirementProtectionSnapshot{
		canonRoot: canonRoot,
		manifest:  manifest,
		batchSnap: protectedManifestBatchSnapshot{
			prodExists:     true,
			prodWriteEpoch: prodWriteEpoch,
			prodFileFP:     prodFP,
			prodRawDigest:  prodDigest,
			prodHasDigest:  true,
			pubDirExists:   pubDirExists,
			pubEpoch:       pubEpoch,
			pubDirFP:       pubDirFP,
			pubStamps:      pubStamps,
		},
		liveActive:            make(map[string]struct{}, len(manifest.Segments)+len(opts.extraActive)),
		liveActivePhys:        make(map[string]struct{}, len(manifest.Segments)+len(opts.extraActive)),
		liveActiveByBase:      make(map[string][]os.FileInfo, len(manifest.Segments)+len(opts.extraActive)),
		publishedActive:       make(map[string]struct{}),
		publishedActivePhys:   make(map[string]struct{}),
		publishedActiveByBase: make(map[string][]os.FileInfo),
	}
	if opts.wantPathsByBase {
		prot.liveActivePathsByBase = make(map[string][]protectedManifestBasePath, len(manifest.Segments)+len(opts.extraActive))
		prot.publishedActivePathsByBase = make(map[string][]protectedManifestBasePath)
	}

	dirCache := make(map[string]string, 8)
	trackedSet := make(map[string]struct{}, 8)
	trackDir := func(resolvedDir string) error {
		if _, ok := trackedSet[resolvedDir]; ok {
			return nil
		}
		info, dErr := os.Lstat(resolvedDir)
		if dErr != nil {
			return fmt.Errorf("snapshots: stat resolved directory %q before %s: %w", resolvedDir, op, dErr)
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("snapshots: resolved directory %q is not a physical directory", resolvedDir)
		}
		trackedSet[resolvedDir] = struct{}{}
		prot.trackedDirs = append(prot.trackedDirs, trackedRetirementDir{
			path: resolvedDir,
			fp:   snapshotFileFingerprint(info),
		})
		return nil
	}
	// Always track canonRoot itself so top-level symlink or directory changes
	// (e.g., tierB -> extC redirects) are detected immediately in Phase 2.
	if err := trackDir(canonRoot); err != nil {
		return nil, false, err
	}

	ensureDirTracked := func(relPath string) error {
		if strings.ContainsRune(relPath, '\x00') {
			return nil
		}
		normRel := filepath.ToSlash(filepath.Clean(relPath))
		if normRel == "" || normRel == "." || filepath.IsAbs(normRel) || strings.HasPrefix(normRel, "/") || hasParentDir(normRel) {
			return nil
		}
		dirPart := filepath.Dir(filepath.FromSlash(normRel))
		if _, ok := dirCache[dirPart]; ok {
			return nil
		}
		var resolvedDir string
		var isExtSym bool
		if dirPart == "." || dirPart == "" {
			resolvedDir = canonRoot
		} else {
			protectedManifestCacheDirResolutions.Add(1)
			var rErr error
			resolvedDir, isExtSym, rErr = resolveValidatedSnapshotDir(canonRoot, filepath.ToSlash(dirPart))
			if rErr != nil {
				return fmt.Errorf("snapshots: resolve manifest reference directory %q: %w", filepath.ToSlash(dirPart), rErr)
			}
		}
		if err := trackDir(resolvedDir); err != nil {
			return err
		}
		dirCache[dirPart] = resolvedDir
		prot.allBindings = append(prot.allBindings, protectedManifestDirBinding{
			relDir:            filepath.ToSlash(dirPart),
			resolved:          resolvedDir,
			isExternalSymlink: isExtSym,
		})
		return nil
	}

	addLive := func(ref SegmentRef) error {
		if ref.Path == "" {
			return nil
		}
		prot.liveActive[ref.Path] = struct{}{}
		if err := ensureDirTracked(ref.Path); err != nil {
			return fmt.Errorf("snapshots: resolve active segment %q before %s: %w", ref.Path, op, err)
		}
		phys, leafInfo, physErr := resolveRefPhysicalPathStrictCachedWithInfo(canonRoot, ref.Path, dirCache, &prot.allBindings)
		if physErr != nil {
			return fmt.Errorf("snapshots: resolve active segment %q before %s: %w", ref.Path, op, physErr)
		}
		prot.liveActivePhys[phys] = struct{}{}
		base := protectedManifestBaseKey(ref.Path)
		if opts.wantPathsByBase {
			prot.liveActivePathsByBase[base] = append(prot.liveActivePathsByBase[base], protectedManifestBasePath{relPath: ref.Path, physPath: phys})
		}
		if leafInfo != nil {
			prot.liveActiveByBase[base] = append(prot.liveActiveByBase[base], leafInfo)
		}
		return nil
	}

	for _, ref := range manifest.Segments {
		if err := addLive(ref); err != nil {
			return nil, false, err
		}
	}
	for _, ref := range opts.extraActive {
		if err := addLive(ref); err != nil {
			return nil, false, err
		}
	}
	for _, generation := range published {
		for _, ref := range generation.Manifest.Segments {
			if ref.Path == "" {
				continue
			}
			prot.publishedActive[ref.Path] = struct{}{}
			if err := ensureDirTracked(ref.Path); err != nil {
				return nil, false, fmt.Errorf("snapshots: resolve published segment %q before %s: %w", ref.Path, op, err)
			}
			phys, leafInfo, physErr := resolveRefPhysicalPathStrictCachedWithInfo(canonRoot, ref.Path, dirCache, &prot.allBindings)
			if physErr != nil {
				return nil, false, fmt.Errorf("snapshots: resolve published segment %q before %s: %w", ref.Path, op, physErr)
			}
			prot.publishedActivePhys[phys] = struct{}{}
			base := protectedManifestBaseKey(ref.Path)
			if opts.wantPathsByBase {
				prot.publishedActivePathsByBase[base] = append(prot.publishedActivePathsByBase[base], protectedManifestBasePath{relPath: ref.Path, physPath: phys})
			}
			if leafInfo != nil {
				prot.publishedActiveByBase[base] = append(prot.publishedActiveByBase[base], leafInfo)
			}
		}
	}

	if opts.includeStagedRetired {
		retiredIDs, _, rErr := retiredHistoryStagingTrios(manifest)
		if rErr != nil {
			return nil, false, rErr
		}
		prot.retiredIDs = retiredIDs
		prot.stateHistoryPaths = make(map[string]struct{})
		prot.stateHistoryPhysIDs = make(map[string][][32]byte)
		prot.stateHistoryPhysUnknown = make(map[string]bool)
		for _, ref := range manifest.Retired {
			if ref.NormalizedDataset() == SegmentDatasetStateDomainChange && (ref.Kind == SegmentHistory || ref.Kind == SegmentInverted || ref.Kind == SegmentAccessor) {
				prot.stateHistoryPaths[ref.Path] = struct{}{}
				if err := ensureDirTracked(ref.Path); err != nil {
					return nil, false, fmt.Errorf("snapshots: resolve retired staged segment %q before %s: %w", ref.Path, op, err)
				}
				phys, physErr := resolveRefPhysicalPathStrictCached(canonRoot, ref.Path, dirCache, &prot.allBindings)
				if physErr != nil {
					return nil, false, fmt.Errorf("snapshots: resolve retired staged segment %q before %s: %w", ref.Path, op, physErr)
				}
				if id, known := retiredIDs[ref.Path]; known {
					dup := false
					for _, existing := range prot.stateHistoryPhysIDs[phys] {
						if existing == id {
							dup = true
							break
						}
					}
					if !dup {
						prot.stateHistoryPhysIDs[phys] = append(prot.stateHistoryPhysIDs[phys], id)
					}
				} else {
					prot.stateHistoryPhysUnknown[phys] = true
				}
			}
		}
	}

	if hook := testAfterRetirementPrepareHook; hook != nil {
		hook(canonRoot)
	}
	return prot, false, nil
}

// verifyRetirementProtectionValidLocked authenticates a Phase 1 protection
// snapshot under historyReadLeaseGate.Lock() + manifestPublicationMu.Lock() in
// O(P + D) syscalls (P = retained published manifests, D = unique parent dirs).
//
// Returns:
//   - valid=true: manifest.json, published/manifests, every directory binding,
//     and every unique resolved parent directory's change-time metadata are
//     unchanged since Phase 1's strict full-catalog leaf validation.
//   - valid=false, needStrictFallback=true: OS/FS lacks directory change-time
//     metadata (hasChangeTime==false), so the caller must fail closed by
//     re-running strict validation under lock.
//   - valid=false, needStrictFallback=false: manifest, published lease set, or
//     a tracked directory changed since Phase 1; caller must defer cleanup.
func verifyRetirementProtectionValidLocked(canonRoot string, prot *retirementProtectionSnapshot) (valid bool, needStrictFallback bool) {
	if prot == nil || prot.canonRoot != canonRoot {
		return false, false
	}
	if hook := testBeforeRetirementLockVerifyHook; hook != nil {
		hook(canonRoot)
	}
	if !verifyProtectedManifestBatchStillValidLocked(canonRoot, &prot.batchSnap) {
		return false, false
	}
	dirsOK, dirErr := verifySnapshotDirBindings(canonRoot, prot.allBindings)
	if dirErr != nil || !dirsOK {
		return false, false
	}
	for _, tracked := range prot.trackedDirs {
		curInfo, err := os.Lstat(tracked.path)
		if err != nil || !curInfo.IsDir() || curInfo.Mode()&os.ModeSymlink != 0 {
			return false, false
		}
		curFP := snapshotFileFingerprint(curInfo)
		if !tracked.fp.hasChangeTime || !curFP.hasChangeTime {
			return false, true
		}
		if !tracked.fp.sameDir(curFP) {
			return false, false
		}
	}
	return true, false
}

func (p *retirementProtectionSnapshot) isProtectedPath(relPath string) bool {
	if _, ok := p.liveActive[relPath]; ok {
		return true
	}
	_, ok := p.publishedActive[relPath]
	return ok
}

func (p *retirementProtectionSnapshot) isProtectedPhys(physPath string) bool {
	if _, ok := p.liveActivePhys[physPath]; ok {
		return true
	}
	_, ok := p.publishedActivePhys[physPath]
	return ok
}

func (p *retirementProtectionSnapshot) matchesProtectedBase(base string, info os.FileInfo) bool {
	if info == nil {
		return false
	}
	if fileInfoMatchesAny(info, p.liveActiveByBase[base]) {
		return true
	}
	return fileInfoMatchesAny(info, p.publishedActiveByBase[base])
}
