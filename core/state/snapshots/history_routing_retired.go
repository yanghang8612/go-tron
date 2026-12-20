package snapshots

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// testAfterEvictBeforeRemoveHook is a test-only seam invoked immediately after
// beginEvictImmutableReadCachesForPath and immediately before final binding
// revalidation + os.Remove across destructive cleanup paths.
var testAfterEvictBeforeRemoveHook func(canonRoot, normRel, physPath string)

func isHistoryRoutingSegmentKind(kind SegmentKind) bool {
	switch kind {
	case SegmentMetadataHistoryRouting,
		SegmentSmallSystemHistoryRouting,
		SegmentSystemHistoryRouting,
		SegmentAccountHistoryRouting,
		SegmentStorageHistoryRouting,
		SegmentAuxiliaryKVHistoryRouting:
		return true
	default:
		return false
	}
}

// resolveRefPhysicalPathSelectiveCached resolves ref's parent directory via
// dirCache (strictly validating directory symlinks once per unique dir) and
// computes its physical leaf path without incurring per-ref leaf Lstat across
// tens of thousands of unrelated catalog entries. Strict leaf Lstat is still
// enforced whenever needLeafLstat is true (routing refs, .route suffixes, or
// refs sharing a candidate basename).
func resolveRefPhysicalPathSelectiveCached(canonRoot, relPath string, dirCache map[string]string, bindings *[]protectedManifestDirBinding, needLeafLstat bool) (string, error) {
	phys, _, err := resolveRefPhysicalPathSelectiveCachedWithInfo(canonRoot, relPath, dirCache, bindings, needLeafLstat)
	return phys, err
}

func resolveRefPhysicalPathSelectiveCachedWithInfo(canonRoot, relPath string, dirCache map[string]string, bindings *[]protectedManifestDirBinding, needLeafLstat bool) (string, os.FileInfo, error) {
	if strings.ContainsRune(relPath, '\x00') {
		return "", nil, fmt.Errorf("snapshots: invalid manifest reference path %q", relPath)
	}
	normRel := filepath.ToSlash(filepath.Clean(relPath))
	if normRel == "" || normRel == "." || filepath.IsAbs(normRel) || strings.HasPrefix(normRel, "/") || hasParentDir(normRel) {
		return "", nil, fmt.Errorf("snapshots: invalid manifest reference path %q", relPath)
	}
	dirPart := filepath.Dir(filepath.FromSlash(normRel))
	basePart := filepath.Base(filepath.FromSlash(normRel))
	resolvedDir, ok := dirCache[dirPart]
	if !ok {
		var err error
		var isExtSym bool
		if dirPart == "." || dirPart == "" {
			resolvedDir = canonRoot
		} else {
			protectedManifestCacheDirResolutions.Add(1)
			resolvedDir, isExtSym, err = resolveValidatedSnapshotDir(canonRoot, filepath.ToSlash(dirPart))
			if err != nil {
				return "", nil, fmt.Errorf("snapshots: resolve manifest reference directory %q: %w", filepath.ToSlash(dirPart), err)
			}
		}
		dirCache[dirPart] = resolvedDir
		if bindings != nil {
			*bindings = append(*bindings, protectedManifestDirBinding{
				relDir:            filepath.ToSlash(dirPart),
				resolved:          resolvedDir,
				isExternalSymlink: isExtSym,
			})
		}
	}
	leafPath := filepath.Clean(filepath.Join(resolvedDir, basePart))
	var leafInfo os.FileInfo
	if needLeafLstat {
		protectedManifestCacheLeafStats.Add(1)
		info, lErr := os.Lstat(leafPath)
		if lErr == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				return "", nil, fmt.Errorf("snapshots: refusing symlink leaf component %q in snapshot path %q", normRel, relPath)
			}
			leafInfo = info
		} else if !os.IsNotExist(lErr) {
			return "", nil, fmt.Errorf("snapshots: inspect manifest reference leaf %q: %w", normRel, lErr)
		}
	}
	return leafPath, leafInfo, nil
}

type protectedRoutingLeaf struct {
	relPath  string
	physPath string
	baseKey  string
	exists   bool
	fp       verifiedSnapshotFileFingerprint
	info     os.FileInfo
}

func verifyProtectedRoutingLeaves(leaves []protectedRoutingLeaf) (*snapshotFileIdentitySet, bool) {
	if len(leaves) == 0 {
		return nil, true
	}
	freshSet := &snapshotFileIdentitySet{}
	for _, leaf := range leaves {
		protectedManifestCacheLeafStats.Add(1)
		curInfo, lErr := os.Lstat(leaf.physPath)
		if os.IsNotExist(lErr) {
			if leaf.exists {
				return nil, false
			}
			continue
		}
		if lErr != nil {
			return nil, false
		}
		if curInfo.Mode()&os.ModeSymlink != 0 || !curInfo.Mode().IsRegular() {
			return nil, false
		}
		if !leaf.exists {
			return nil, false
		}
		if !snapshotFileIdentityMatches(leaf.fp, snapshotFileFingerprint(curInfo)) {
			return nil, false
		}
		freshSet.add(curInfo)
	}
	return freshSet, true
}

const historyRoutingRetiredScanLimit = 2048
const historyRoutingRetiredFileLimit = 512
const historyRoutingPublishedBudget = 1 << 30

type historyRoutingRetiredResult struct {
	Next         retiredMetadataSweepCursor
	Scanned      int
	FilesDeleted int
	BytesDeleted uint64
	Deferred     bool
}

// These objects contain no before-images or canonical state. Deleting an
// unpublished retired routing object never removes a fallback source. Keep
// canonical retirement's exhaustive authentication gate entirely separate.
func historyRoutingRetiredObject(ref SegmentRef) bool {
	if ref.normalizedDataset() != SegmentDatasetStateDomainChange {
		return false
	}
	digest, ok := snapshotChecksumDigest(ref.Checksum)
	if !ok || len(digest) != 64 || !strings.HasPrefix(ref.Checksum, "sha256:") {
		return false
	}
	prefix := ""
	switch ref.Kind {
	case SegmentMetadataHistoryRouting:
		prefix = "metadata-routing"
	case SegmentSmallSystemHistoryRouting:
		prefix = "small-system-routing"
	case SegmentSystemHistoryRouting:
		prefix = "system-routing"
	case SegmentAccountHistoryRouting:
		prefix = "account-routing"
	case SegmentStorageHistoryRouting:
		prefix = "storage-routing"
	case SegmentAuxiliaryKVHistoryRouting:
		prefix = "aux-kv-routing"
	default:
		return false
	}
	return ref.Path == fmt.Sprintf("history/%s-%d-%d-%s.route", prefix, ref.FromTxNum, ref.ToTxNum, digest)
}

// Caller holds Runner.passMu and the heavy-work lease. A cursor bounds metadata
// work; at most sixteen files are unlinked. Missing rows remain in Retired for
// the existing bounded metadata sweep. No manifest/frontier/commitment changes.
func pruneRetiredHistoryRoutingContext(ctx context.Context, dir string, cursor retiredMetadataSweepCursor) (result historyRoutingRetiredResult, err error) {
	return pruneRetiredHistoryRoutingCandidatesContext(ctx, dir, cursor, nil)
}

// pruneSpecificRetiredHistoryRoutingContext runs the exact same protected
// retirement validation and unlink pipeline targeting only the explicitly
// provided newly retired routing refs, bypassing the 2048-entry cursor window.
func pruneSpecificRetiredHistoryRoutingContext(ctx context.Context, dir string, targetRefs ...SegmentRef) (result historyRoutingRetiredResult, err error) {
	if len(targetRefs) == 0 {
		return result, nil
	}
	return pruneRetiredHistoryRoutingCandidatesContext(ctx, dir, retiredMetadataSweepCursor{}, targetRefs)
}

func pruneRetiredHistoryRoutingCandidatesContext(ctx context.Context, dir string, cursor retiredMetadataSweepCursor, targetRefs []SegmentRef) (result historyRoutingRetiredResult, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	result.Next = cursor
	if err = contextError(ctx); err != nil {
		return result, err
	}
	release, acquired := tryHistoryRetirement()
	if !acquired {
		result.Deferred = true
		return result, nil
	}
	defer release()
	if !manifestPublicationMu.TryLock() {
		result.Deferred = true
		return result, nil
	}
	defer manifestPublicationMu.Unlock()
	root, e := os.Lstat(dir)
	parent, pe := os.Lstat(filepath.Join(dir, "history"))
	if e != nil || pe != nil || !root.IsDir() || !parent.IsDir() || root.Mode()&os.ModeSymlink != 0 || parent.Mode()&os.ModeSymlink != 0 {
		result.Deferred = true
		return result, nil
	}
	for _, name := range []string{historyReferenceMigrationJournalFile, historyCDCMigrationJournalFile} {
		if _, e := os.Lstat(filepath.Join(dir, name)); !os.IsNotExist(e) {
			result.Deferred = true
			return result, nil
		}
	}
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		result.Deferred = true
		return result, err
	}
	manifestInfoBefore, me := os.Lstat(filepath.Join(canonRoot, ManifestFile))
	if os.IsNotExist(me) {
		return result, nil
	}
	if me != nil {
		return result, me
	}
	manifestBeforeFP := snapshotFileFingerprint(manifestInfoBefore)
	manifest, err := loadProductionManifestReadOnly(canonRoot)
	if os.IsNotExist(err) {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	var next retiredMetadataSweepCursor
	candidates := make(map[string]SegmentRef)
	if len(targetRefs) > 0 {
		wanted := make(map[string]SegmentRef, len(targetRefs))
		for _, ref := range targetRefs {
			if historyRoutingRetiredObject(ref) {
				wanted[ref.Path] = ref
			}
		}
		for _, ref := range manifest.Retired {
			if want, ok := wanted[ref.Path]; ok && want == ref {
				candidates[ref.Path] = ref
				result.Scanned++
			}
		}
		next = cursor
	} else {
		chunks, cursorNext := retiredMetadataSweepChunks(manifest.Retired, cursor, historyRoutingRetiredScanLimit)
		next = cursorNext
		for _, chunk := range chunks {
			result.Scanned += chunk.end - chunk.start
			for _, ref := range manifest.Retired[chunk.start:chunk.end] {
				if historyRoutingRetiredObject(ref) {
					candidates[ref.Path] = ref
				}
			}
		}
	}
	// Fast path: when there are zero routing retirement candidates in this
	// bounded cursor window, flush any previously failed nested-dir syncs and
	// return immediately without walking or stat'ing the full segment catalog.
	if len(candidates) == 0 {
		if syncErr := flushDeletedDirsWithSync(canonRoot, nil, syncSnapshotDir); syncErr != nil {
			return result, syncErr
		}
		result.Next = next
		return result, nil
	}
	// Lexical exclusion in RAM before any directory or leaf filesystem probes.
	for _, ref := range manifest.Segments {
		if ref.Path != "" {
			delete(candidates, ref.Path)
		}
	}
	for _, ref := range manifest.Retired {
		if ref.Path != "" && !historyRoutingRetiredObject(ref) {
			delete(candidates, ref.Path)
		}
	}
	if len(candidates) == 0 {
		if syncErr := flushDeletedDirsWithSync(canonRoot, nil, syncSnapshotDir); syncErr != nil {
			return result, syncErr
		}
		result.Next = next
		return result, nil
	}
	candBasenames := make(map[string]struct{}, len(candidates))
	for p := range candidates {
		candBasenames[protectedManifestBaseKey(p)] = struct{}{}
	}
	protectedPhys := make(map[string]struct{})
	var protectedBindings []protectedManifestDirBinding
	var protectedLeaves []protectedRoutingLeaf
	seenProtectedLeaves := make(map[string]struct{})
	protDirCache := make(map[string]string, 8)
	addProtected := func(ref SegmentRef) error {
		if ref.Path == "" {
			return nil
		}
		delete(candidates, ref.Path)
		baseKey := protectedManifestBaseKey(ref.Path)
		_, sameBase := candBasenames[baseKey]
		relevant := sameBase || isHistoryRoutingSegmentKind(ref.Kind) || strings.HasSuffix(baseKey, ".route")
		if !relevant {
			return nil
		}
		phys, leafInfo, physErr := resolveRefPhysicalPathSelectiveCachedWithInfo(canonRoot, ref.Path, protDirCache, &protectedBindings, true)
		if physErr != nil {
			return fmt.Errorf("snapshots: resolve protected segment %q before routing retirement: %w", ref.Path, physErr)
		}
		protectedPhys[phys] = struct{}{}
		if _, seen := seenProtectedLeaves[phys]; !seen {
			seenProtectedLeaves[phys] = struct{}{}
			protectedLeaves = append(protectedLeaves, protectedRoutingLeaf{
				relPath:  ref.Path,
				physPath: phys,
				baseKey:  baseKey,
				exists:   leafInfo != nil,
				fp:       snapshotFileFingerprint(leafInfo),
				info:     leafInfo,
			})
		}
		return nil
	}
	for _, ref := range manifest.Segments {
		if err := addProtected(ref); err != nil {
			result.Deferred = true
			return result, err
		}
	}
	// Even a malformed duplicate retired identity cannot authorize deletion of
	// a canonical recovery object that happens to use the same path or physical file.
	for _, ref := range manifest.Retired {
		if !historyRoutingRetiredObject(ref) {
			if err := addProtected(ref); err != nil {
				result.Deferred = true
				return result, err
			}
		}
	}
	if ok, e := protectPublishedRoutingObjects(ctx, canonRoot, candidates, candBasenames, protectedPhys, protDirCache, &protectedBindings, &protectedLeaves, seenProtectedLeaves); e != nil || !ok {
		result.Deferred = true
		return result, e
	}
	protectedLeafIDs := &snapshotFileIdentitySet{}
	for _, leaf := range protectedLeaves {
		protectedLeafIDs.add(leaf.info)
	}
	if len(candidates) > 0 {
		if err := syncSnapshotDir(canonRoot); err != nil {
			result.Deferred = true
			return result, err
		}
	}
	type readyRoutingCandidate struct {
		path        string
		normRel     string
		physPath    string
		ref         SegmentRef
		beforeFP    verifiedSnapshotFileFingerprint
		endDelete   func()
		finishEvict func()
	}
	var ready []readyRoutingCandidate
	defer func() {
		for i := len(ready) - 1; i >= 0; i-- {
			if ready[i].finishEvict != nil {
				ready[i].finishEvict()
			}
			if ready[i].endDelete != nil {
				ready[i].endDelete()
			}
		}
	}()

	var loopErr error
	for path, ref := range candidates {
		if len(ready) >= historyRoutingRetiredFileLimit {
			break
		}
		if err := contextError(ctx); err != nil {
			loopErr = err
			break
		}
		normRel, _, physPath, pathErr := resolveValidatedSnapshotPath(canonRoot, path)
		if pathErr != nil {
			result.Deferred = true
			loopErr = fmt.Errorf("snapshots: validate retired routing %q before remove: %w", path, pathErr)
			break
		}
		if _, keep := protectedPhys[physPath]; keep {
			continue
		}
		if isPendingSnapshotOutput(canonRoot, normRel) {
			result.Deferred = true
			continue
		}
		before, e := os.Lstat(physPath)
		if os.IsNotExist(e) {
			continue
		}
		if e != nil {
			loopErr = e
			break
		}
		if !before.Mode().IsRegular() || before.Size() < 8 || uint64(before.Size()) != ref.Size {
			continue
		}
		// Reject filesystem aliases (e.g. case-insensitive FS or hardlinks)
		// matching any protected routing/same-basename leaf.
		// Reject filesystem aliases (e.g. case-insensitive FS or hardlinks)
		// matching any protected routing/same-basename leaf in O(1).
		if protectedLeafIDs.contains(before) {
			continue
		}
		f, e := os.Open(physPath)
		if e != nil {
			loopErr = e
			break
		}
		var magic [8]byte
		_, readErr := io.ReadFull(f, magic[:])
		inspected, statErr := f.Stat()
		closeErr := f.Close()
		if readErr != nil || statErr != nil || closeErr != nil || !os.SameFile(before, inspected) || !historyRoutingMagicMatches(ref.Kind, magic[:]) {
			continue
		}
		beforeFP := snapshotFileFingerprint(before)
		if err := contextError(ctx); err != nil {
			loopErr = err
			break
		}
		endDelete, canDelete := beginPendingOutputDelete(canonRoot, normRel)
		if !canDelete {
			result.Deferred = true
			continue
		}
		finishEvict := beginEvictImmutableReadCachesForPath(canonRoot, normRel)
		if hook := testAfterEvictBeforeRemoveHook; hook != nil {
			hook(canonRoot, normRel, physPath)
		}
		ready = append(ready, readyRoutingCandidate{
			path:        path,
			normRel:     normRel,
			physPath:    physPath,
			ref:         ref,
			beforeFP:    beforeFP,
			endDelete:   endDelete,
			finishEvict: finishEvict,
		})
	}

	deletedDirs := make(map[string]struct{})
	deletedDirInfos := make(map[string]os.FileInfo)
	if len(ready) > 0 && loopErr == nil {
		currentRoot, re := os.Lstat(dir)
		currentParent, de := os.Lstat(filepath.Join(dir, "history"))
		manifestInfoAfter, mie := os.Lstat(filepath.Join(canonRoot, ManifestFile))
		dirsOK, bindErr := verifyProtectedDirBindings(canonRoot, protectedBindings)
		freshLeafSet, leavesOK := verifyProtectedRoutingLeaves(protectedLeaves)
		if re != nil || de != nil || mie != nil || bindErr != nil || !dirsOK || !leavesOK ||
			!os.SameFile(root, currentRoot) || !os.SameFile(parent, currentParent) ||
			!snapshotFileIdentityMatches(manifestBeforeFP, snapshotFileFingerprint(manifestInfoAfter)) {
			result.Deferred = true
		} else {
			for i, r := range ready {
				if err := contextError(ctx); err != nil {
					loopErr = err
					break
				}
				// Under exclusive retirement + publication admission, Phase 2 has
				// already authenticated all protectedBindings and protectedLeaves
				// as a batch; for subsequent candidates keep checks strictly O(1).
				if i > 0 {
					curRoot, rErr := os.Lstat(dir)
					curManifest, mErr := os.Lstat(filepath.Join(canonRoot, ManifestFile))
					if rErr != nil || mErr != nil || !os.SameFile(root, curRoot) ||
						!snapshotFileIdentityMatches(manifestBeforeFP, snapshotFileFingerprint(curManifest)) {
						result.Deferred = true
						break
					}
				}
				_, _, curPhys, curPathErr := resolveValidatedSnapshotPath(canonRoot, r.path)
				after, lErr := os.Lstat(r.physPath)
				if curPathErr != nil || curPhys != r.physPath || lErr != nil ||
					!snapshotFileIdentityMatches(r.beforeFP, snapshotFileFingerprint(after)) ||
					freshLeafSet.contains(after) {
					result.Deferred = true
					break
				}
				physDir := filepath.Clean(filepath.Dir(r.physPath))
				histDir := filepath.Clean(filepath.Join(dir, "history"))
				if _, ok := deletedDirInfos[physDir]; !ok {
					if st, stErr := os.Lstat(physDir); stErr == nil && st.IsDir() {
						deletedDirInfos[physDir] = st
					}
				}
				if _, ok := deletedDirInfos[histDir]; !ok {
					deletedDirInfos[histDir] = currentParent
				}
				if err := os.Remove(r.physPath); err != nil {
					loopErr = err
					break
				}
				deletedDirs[physDir] = struct{}{}
				deletedDirs[histDir] = struct{}{}
				result.FilesDeleted++
				result.BytesDeleted += r.ref.Size
			}
		}
	}
	if _, syncErr := flushDeletedDirsWithSyncTracking(canonRoot, deletedDirs, deletedDirInfos, syncSnapshotDir); syncErr != nil {
		if loopErr != nil {
			return result, errors.Join(loopErr, syncErr)
		}
		return result, syncErr
	}
	if loopErr != nil {
		return result, loopErr
	}
	if !result.Deferred {
		result.Next = next
	}
	return result, nil
}

// Decode one bounded immutable generation at a time. Validate its entire JSON
// and content-addressed name before trusting absence. A legacy mutable catalog
// or an oversized collection defers this optional cleanup without weakening
// the ordinary snapshot/retirement verifier.
func protectPublishedRoutingObjects(ctx context.Context, canonRoot string, candidates map[string]SegmentRef, candBasenames map[string]struct{}, protectedPhys map[string]struct{}, dirCache map[string]string, bindings *[]protectedManifestDirBinding, protectedLeaves *[]protectedRoutingLeaf, seenLeaves map[string]struct{}) (bool, error) {
	catalogPath, catalogChecksum := "", ""
	if data, within, err := readRoutingRetiredMetadata(ctx, filepath.Join(canonRoot, SnapshotCatalogFile), 1<<20); err == nil {
		if !within {
			return false, nil
		}
		var catalog SnapshotCatalog
		if err := json.Unmarshal(data, &catalog); err != nil {
			return false, err
		}
		if err := catalog.Validate(); err != nil {
			return false, err
		}
		if catalog.ManifestPath == ManifestFile {
			return false, nil
		}
		catalogPath, catalogChecksum = catalog.ManifestPath, catalog.ManifestChecksum
	} else if !os.IsNotExist(err) {
		return false, err
	}
	root := filepath.Join(canonRoot, SnapshotPublishedDir)
	rootInfo, err := os.Lstat(root)
	if os.IsNotExist(err) {
		return catalogPath == "", nil
	}
	if err != nil {
		return false, err
	}
	if err := syncPublishedSnapshotManifestsDir(canonRoot); err != nil {
		return false, err
	}
	if !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		return false, nil
	}
	directory, err := os.Open(root)
	if os.IsNotExist(err) {
		return catalogPath == "", nil
	}
	if err != nil {
		return false, err
	}
	openedInfo, statErr := directory.Stat()
	if statErr != nil || !os.SameFile(rootInfo, openedInfo) {
		directory.Close()
		return false, statErr
	}
	entries, err := directory.ReadDir(65)
	closeErr := directory.Close()
	if err != nil && err != io.EOF {
		return false, err
	}
	if closeErr != nil || len(entries) > 64 {
		return false, closeErr
	}
	remaining := int64(historyRoutingPublishedBudget)
	catalogFound := catalogPath == ""
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), "manifest-") || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		if err := contextError(ctx); err != nil {
			return false, err
		}
		info, err := entry.Info()
		if err != nil {
			return false, err
		}
		if !info.Mode().IsRegular() || info.Size() < 0 || info.Size() > remaining {
			return false, nil
		}
		remaining -= info.Size()
		data, within, err := readRoutingRetiredMetadata(ctx, filepath.Join(root, entry.Name()), info.Size())
		if err != nil {
			return false, err
		}
		if !within || int64(len(data)) != info.Size() {
			return false, nil
		}
		m, err := decodeProductionManifest(data)
		if err != nil {
			return false, err
		}
		want, err := publishedSnapshotManifestPath(m.Generation, checksumBytes(data))
		if err != nil || want != filepath.ToSlash(filepath.Join(SnapshotPublishedDir, entry.Name())) {
			return false, fmt.Errorf("snapshots: routing retirement encountered an invalid published generation")
		}
		if want == catalogPath {
			if checksumBytes(data) != catalogChecksum {
				return false, fmt.Errorf("snapshots: routing retirement catalog checksum mismatch")
			}
			catalogFound = true
		}
		for _, ref := range m.Segments {
			if ref.Path == "" {
				continue
			}
			delete(candidates, ref.Path)
			if protectedPhys != nil {
				baseKey := protectedManifestBaseKey(ref.Path)
				relevant := candBasenames == nil || isHistoryRoutingSegmentKind(ref.Kind) || strings.HasSuffix(baseKey, ".route")
				if !relevant {
					_, relevant = candBasenames[baseKey]
				}
				if !relevant {
					continue
				}
				phys, leafInfo, physErr := resolveRefPhysicalPathSelectiveCachedWithInfo(canonRoot, ref.Path, dirCache, bindings, true)
				if physErr != nil {
					return false, fmt.Errorf("snapshots: resolve published segment %q before routing retirement: %w", ref.Path, physErr)
				}
				protectedPhys[phys] = struct{}{}
				if protectedLeaves != nil {
					if _, seen := seenLeaves[phys]; !seen {
						if seenLeaves != nil {
							seenLeaves[phys] = struct{}{}
						}
						*protectedLeaves = append(*protectedLeaves, protectedRoutingLeaf{
							relPath:  ref.Path,
							physPath: phys,
							baseKey:  baseKey,
							exists:   leafInfo != nil,
							fp:       snapshotFileFingerprint(leafInfo),
							info:     leafInfo,
						})
					}
				}
			}
		}
	}
	return catalogFound, nil
}

func readRoutingRetiredMetadata(ctx context.Context, path string, limit int64) ([]byte, bool, error) {
	before, err := os.Lstat(path)
	if err != nil {
		return nil, false, err
	}
	if !before.Mode().IsRegular() {
		return nil, false, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, false, err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil || !os.SameFile(before, opened) {
		return nil, false, err
	}
	data, err := io.ReadAll(io.LimitReader(contextReader{ctx: ctx, r: f}, limit+1))
	return data, int64(len(data)) <= limit, err
}

type builtOutputReclaimOutcome int

const (
	builtOutputReclaimDone builtOutputReclaimOutcome = iota
	builtOutputReclaimRetry
)

// removeUnreferencedBuiltRoutingFile unlinks a freshly built segment or routing
// file after context cancellation or Integrate failure ONLY after proving under
// manifestPublicationMu that neither the pre-build manifest, the live on-disk
// production manifest, any retained published snapshot manifest, nor any
// subsequent identical-byte adopter owns ref.Path. Transient deferrals (such as
// a busy PinHistoryReadView lease or active peer build) retain the candidate in
// the retryable abandoned-output queue drained by subsequent cleanups and
// PruneRetiredSegmentFiles passes.
func removeUnreferencedBuiltRoutingFile(dir string, manifest *Manifest, ref SegmentRef) {
	if ref.Path == "" {
		return
	}
	reclaimUnreferencedBuiltOutput(dir, manifest, builtOutputCleanupCandidate{ref: ref})
}

func isPermanentInvalidSnapshotPathError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "empty snapshot root or relative path") ||
		strings.Contains(msg, "invalid relative snapshot path") ||
		strings.Contains(msg, "escapes root")
}

func attemptRemoveUnreferencedBuiltOutput(dir string, manifest *Manifest, cand builtOutputCleanupCandidate) builtOutputReclaimOutcome {
	outcomes := attemptRemoveUnreferencedBuiltOutputsBatch(dir, manifest, []builtOutputCleanupCandidate{cand})
	if len(outcomes) == 0 {
		return builtOutputReclaimDone
	}
	return outcomes[0]
}

func attemptRemoveUnreferencedBuiltOutputsBatch(dir string, manifest *Manifest, candidates []builtOutputCleanupCandidate) []builtOutputReclaimOutcome {
	outcomes, _ := attemptRemoveUnreferencedBuiltOutputsBatchWithStatus(dir, manifest, candidates)
	return outcomes
}

// attemptRemoveUnreferencedBuiltOutputsBatchWithStatus reclaims a batch of
// abandoned output candidates under ONE retirement-gate + manifestPublicationMu
// acquisition, ONE root/published dir sync, and ONE authenticated batch
// protection index (sharing both success and batch-wide error outcomes across
// all Q candidates, revalidating protection bindings and candidate identity
// after hashing and cache eviction immediately before os.Remove, and preserving
// nested-directory sync durability across errors/retries).
func attemptRemoveUnreferencedBuiltOutputsBatchWithStatus(dir string, manifest *Manifest, candidates []builtOutputCleanupCandidate) ([]builtOutputReclaimOutcome, bool) {
	outcomes := make([]builtOutputReclaimOutcome, len(candidates))
	if dir == "" || len(candidates) == 0 {
		return outcomes, false
	}
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return outcomes, false
		}
		for i := range outcomes {
			outcomes[i] = builtOutputReclaimRetry
		}
		return outcomes, true
	}
	rootInfo, rootStatErr := os.Lstat(canonRoot)
	if os.IsNotExist(rootStatErr) {
		for _, cand := range candidates {
			if cand.physKey != "" {
				clearOutputOwnershipIfMatch(canonRoot, cand.physKey, cand.ownerEpoch)
			}
		}
		return outcomes, false
	} else if rootStatErr != nil || !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		for i := range outcomes {
			outcomes[i] = builtOutputReclaimRetry
		}
		return outcomes, true
	}

	var preManifestPaths map[string]struct{}
	var preManifestPhys map[string]struct{}
	preManifestFailed := false
	if manifest != nil {
		preManifestPaths = make(map[string]struct{}, len(manifest.Segments)+len(manifest.Retired))
		preManifestPhys = make(map[string]struct{}, len(manifest.Segments)+len(manifest.Retired))
		preDirCache := make(map[string]string, 8)
		addPre := func(existing SegmentRef) {
			if existing.Path == "" {
				return
			}
			preManifestPaths[existing.Path] = struct{}{}
			if existingPhys, physErr := resolveRefPhysicalPathStrictCached(canonRoot, existing.Path, preDirCache, nil); physErr == nil {
				preManifestPhys[existingPhys] = struct{}{}
			} else {
				preManifestFailed = true
			}
		}
		for _, existing := range manifest.Segments {
			addPre(existing)
		}
		for _, existing := range manifest.Retired {
			addPre(existing)
		}
	}

	type preparedCandidate struct {
		idx      int
		cand     builtOutputCleanupCandidate
		normRel  string
		physPath string
	}
	prepared := make([]preparedCandidate, 0, len(candidates))
	for i, cand := range candidates {
		ref := cand.ref
		if ref.Path == "" {
			continue
		}
		normRel, _, physPath, pathErr := resolveValidatedSnapshotPath(canonRoot, ref.Path)
		if pathErr != nil {
			if isPermanentInvalidSnapshotPathError(pathErr) {
				outcomes[i] = builtOutputReclaimDone
			} else {
				outcomes[i] = builtOutputReclaimRetry
			}
			continue
		}
		if cand.physKey != "" && physPath != cand.physKey {
			// Directory symlink retargeted away from the originally created file.
			outcomes[i] = builtOutputReclaimDone
			continue
		}
		if manifest != nil {
			if preManifestFailed {
				outcomes[i] = builtOutputReclaimRetry
				continue
			}
			if _, ok := preManifestPaths[normRel]; ok {
				outcomes[i] = builtOutputReclaimDone
				continue
			}
			if _, ok := preManifestPhys[physPath]; ok {
				outcomes[i] = builtOutputReclaimDone
				continue
			}
		}
		if !isOutputOwnershipReclaimable(canonRoot, physPath, cand.ownerEpoch) {
			outcomes[i] = builtOutputReclaimDone
			continue
		}
		prepared = append(prepared, preparedCandidate{
			idx:      i,
			cand:     cand,
			normRel:  normRel,
			physPath: physPath,
		})
	}
	if len(prepared) == 0 {
		return outcomes, false
	}

	// Fast batch-level deferral when a directory-wide pending build is active:
	// avoid manifest reads, directory resolutions, and repeated queue drains.
	if hasPendingSnapshotBuild(canonRoot) {
		for _, p := range prepared {
			outcomes[p.idx] = builtOutputReclaimRetry
		}
		return outcomes, true
	}

	// Require exclusive history retirement admission before inspecting/unlinking
	// so pinned historical readers (PinHistoryReadView) cannot lose files after
	// a complete-manifest replacement. Preserves historyRetirement -> manifestPublicationMu.
	releaseRetirement, acquired := tryHistoryRetirement()
	if !acquired {
		for _, p := range prepared {
			outcomes[p.idx] = builtOutputReclaimRetry
		}
		return outcomes, true
	}
	defer releaseRetirement()
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()

	if hasPendingSnapshotBuild(canonRoot) {
		for _, p := range prepared {
			outcomes[p.idx] = builtOutputReclaimRetry
		}
		return outcomes, true
	}

	// Confirm root manifest and published-manifest directory durability ONCE
	// before trusting absence of any candidate in the batch.
	if err := syncSnapshotDir(canonRoot); err != nil {
		if os.IsNotExist(err) {
			for _, p := range prepared {
				clearOutputOwnershipIfMatch(canonRoot, p.physPath, p.cand.ownerEpoch)
			}
			return outcomes, false
		}
		for _, p := range prepared {
			outcomes[p.idx] = builtOutputReclaimRetry
		}
		return outcomes, true
	}
	if err := syncPublishedSnapshotManifestsDir(canonRoot); err != nil {
		for _, p := range prepared {
			outcomes[p.idx] = builtOutputReclaimRetry
		}
		return outcomes, true
	}

	// Build ONE authenticated batch protection snapshot (covering both
	// production and published manifests) shared across all Q candidates.
	// Any metadata instability or batch-wide protection error fails closed
	// immediately without rebuilding the index per candidate.
	batchSnap, batchErr := refreshProtectedManifestBatchLocked(canonRoot)
	if batchErr != nil {
		for _, p := range prepared {
			outcomes[p.idx] = builtOutputReclaimRetry
		}
		return outcomes, true
	}
	batchIndex := batchSnap.index

	type unlinkedCandidate struct {
		idx        int
		physPath   string
		ownerEpoch uint64
		physDir    string
		logDir     string
	}
	type readyAbandonedCandidate struct {
		p           preparedCandidate
		baseKey     string
		physDir     string
		logDir      string
		fileFP      verifiedSnapshotFileFingerprint
		endDelete   func()
		finishEvict func()
	}
	var unlinked []unlinkedCandidate
	deletedDirs := make(map[string]struct{})
	deletedDirInfos := make(map[string]os.FileInfo)
	recordDirInfo := func(d string) {
		if d == "" {
			return
		}
		if _, ok := deletedDirInfos[d]; ok {
			return
		}
		if st, stErr := os.Lstat(d); stErr == nil && st.IsDir() && st.Mode()&os.ModeSymlink == 0 {
			deletedDirInfos[d] = st
		}
	}
	var ready []readyAbandonedCandidate
	defer func() {
		for i := len(ready) - 1; i >= 0; i-- {
			if ready[i].finishEvict != nil {
				ready[i].finishEvict()
			}
			if ready[i].endDelete != nil {
				ready[i].endDelete()
			}
		}
	}()
	touchedBases := make(map[string]struct{})
	batchBlocked := false

	// Phase 1: Authenticate candidate identity, hash content, acquire delete +
	// cache-eviction pins across eligible candidates in the batch.
	for i, p := range prepared {
		cand := p.cand
		ref := cand.ref
		if len(batchIndex.prodByPath[p.normRel]) > 0 || len(batchIndex.prodByPhys[p.physPath]) > 0 ||
			len(batchIndex.pubByPath[p.normRel]) > 0 || len(batchIndex.pubByPhys[p.physPath]) > 0 {
			outcomes[p.idx] = builtOutputReclaimDone
			continue
		}
		if !isOutputOwnershipReclaimable(canonRoot, p.physPath, cand.ownerEpoch) {
			outcomes[p.idx] = builtOutputReclaimDone
			continue
		}
		physDir := filepath.Clean(filepath.Dir(p.physPath))
		logDir := filepath.Clean(filepath.Dir(filepath.Join(canonRoot, filepath.FromSlash(p.normRel))))
		endDelete, ok, buildBlocked := beginPendingOutputDeleteWithReason(canonRoot, p.normRel)
		if buildBlocked {
			for j := i; j < len(prepared); j++ {
				outcomes[prepared[j].idx] = builtOutputReclaimRetry
			}
			batchBlocked = true
			break
		}
		if !ok {
			outcomes[p.idx] = builtOutputReclaimRetry
			continue
		}
		_, _, curPhys, pathErr := resolveValidatedSnapshotPath(canonRoot, p.normRel)
		if pathErr != nil {
			endDelete()
			if isPermanentInvalidSnapshotPathError(pathErr) {
				outcomes[p.idx] = builtOutputReclaimDone
			} else {
				outcomes[p.idx] = builtOutputReclaimRetry
			}
			continue
		}
		if curPhys != p.physPath {
			endDelete()
			outcomes[p.idx] = builtOutputReclaimDone
			continue
		}
		// Authenticate on-disk file identity under beginPendingOutputDelete so an
		// ownership ABA race cannot unlink another writer's output.
		info, statErr := os.Lstat(curPhys)
		if os.IsNotExist(statErr) {
			endDelete()
			if hasPendingDeletedDirSync(canonRoot, physDir) || hasPendingDeletedDirSync(canonRoot, logDir) {
				recordDirInfo(physDir)
				recordDirInfo(logDir)
				deletedDirs[physDir] = struct{}{}
				deletedDirs[logDir] = struct{}{}
				unlinked = append(unlinked, unlinkedCandidate{
					idx: p.idx, physPath: p.physPath, ownerEpoch: cand.ownerEpoch, physDir: physDir, logDir: logDir,
				})
				outcomes[p.idx] = builtOutputReclaimDone
			} else {
				clearOutputOwnershipIfMatch(canonRoot, curPhys, cand.ownerEpoch)
				outcomes[p.idx] = builtOutputReclaimDone
			}
			continue
		}
		if statErr != nil {
			endDelete()
			outcomes[p.idx] = builtOutputReclaimRetry
			continue
		}
		if !info.Mode().IsRegular() || (ref.Size > 0 && uint64(info.Size()) != ref.Size) {
			endDelete()
			outcomes[p.idx] = builtOutputReclaimDone
			continue
		}
		fileFP := snapshotFileFingerprint(info)
		if strings.TrimSpace(ref.Checksum) != "" {
			actualSize, actualChecksum, hashedFP, _, metaErr := hashImmutableSnapshotFileWithFingerprint(curPhys)
			if metaErr != nil {
				endDelete()
				if os.IsNotExist(metaErr) {
					if hasPendingDeletedDirSync(canonRoot, physDir) || hasPendingDeletedDirSync(canonRoot, logDir) {
						recordDirInfo(physDir)
						recordDirInfo(logDir)
						deletedDirs[physDir] = struct{}{}
						deletedDirs[logDir] = struct{}{}
						unlinked = append(unlinked, unlinkedCandidate{
							idx: p.idx, physPath: p.physPath, ownerEpoch: cand.ownerEpoch, physDir: physDir, logDir: logDir,
						})
					} else {
						clearOutputOwnershipIfMatch(canonRoot, curPhys, cand.ownerEpoch)
					}
					outcomes[p.idx] = builtOutputReclaimDone
				} else {
					outcomes[p.idx] = builtOutputReclaimRetry
				}
				continue
			}
			if (ref.Size > 0 && actualSize != ref.Size) || !strings.EqualFold(actualChecksum, ref.Checksum) {
				endDelete()
				outcomes[p.idx] = builtOutputReclaimDone
				continue
			}
			fileFP = hashedFP
		}
		finishEvict := beginEvictImmutableReadCachesForPath(canonRoot, p.normRel)
		if hook := testAfterEvictBeforeRemoveHook; hook != nil {
			hook(canonRoot, p.normRel, curPhys)
		}
		baseKey := protectedManifestBaseKey(p.normRel)
		touchedBases[baseKey] = struct{}{}
		ready = append(ready, readyAbandonedCandidate{
			p:           p,
			baseKey:     baseKey,
			physDir:     physDir,
			logDir:      logDir,
			fileFP:      fileFP,
			endDelete:   endDelete,
			finishEvict: finishEvict,
		})
	}

	// Phase 2: Re-authenticate root, manifest/published protection snapshot,
	// AND every unique protected same-basename bucket ONCE across the batch
	// (strictly O(R + Q), eliminating O(Q * R) repeated basename work while
	// capturing fresh os.FileInfo for case-insensitive / hardlink alias checks).
	if len(ready) > 0 {
		phase2OK := true
		if curCanon, rootErr := resolveSnapshotRootStrict(dir); rootErr != nil || curCanon != canonRoot {
			phase2OK = false
		}
		if phase2OK {
			curRootInfo, rootErr := os.Lstat(canonRoot)
			if rootErr != nil || !curRootInfo.IsDir() || curRootInfo.Mode()&os.ModeSymlink != 0 || !os.SameFile(rootInfo, curRootInfo) {
				phase2OK = false
			}
		}
		if phase2OK && !verifyProtectedManifestBatchStillValidLocked(canonRoot, batchSnap) {
			phase2OK = false
		}
		protSetsByBase := make(map[string]*snapshotFileIdentitySet, len(touchedBases))
		if phase2OK {
			sharedDirCache := make(map[string]string, 16)
			for baseKey := range touchedBases {
				if prodBP := batchIndex.prodPathsByBase[baseKey]; len(prodBP) > 0 {
					infos, ok, err := verifyProtectedBasePathsWithCache(canonRoot, prodBP, sharedDirCache)
					if err != nil || !ok {
						invalidateProtectedManifestPathCacheLocked(canonRoot)
						phase2OK = false
						break
					}
					if len(infos) > 0 {
						set := protSetsByBase[baseKey]
						if set == nil {
							set = &snapshotFileIdentitySet{}
							protSetsByBase[baseKey] = set
						}
						for _, info := range infos {
							set.add(info)
						}
					}
				}
				if pubBP := batchIndex.pubPathsByBase[baseKey]; len(pubBP) > 0 {
					infos, ok, err := verifyProtectedBasePathsWithCache(canonRoot, pubBP, sharedDirCache)
					if err != nil || !ok {
						invalidateProtectedManifestPathCacheLocked(canonRoot)
						phase2OK = false
						break
					}
					if len(infos) > 0 {
						set := protSetsByBase[baseKey]
						if set == nil {
							set = &snapshotFileIdentitySet{}
							protSetsByBase[baseKey] = set
						}
						for _, info := range infos {
							set.add(info)
						}
					}
				}
			}
		}
		if !phase2OK {
			for _, r := range ready {
				outcomes[r.p.idx] = builtOutputReclaimRetry
			}
			batchBlocked = true
		} else {
			// Phase 3: Tight per-candidate O(1) generation + identity + alias check + os.Remove.
			for i, r := range ready {
				if i > 0 && !verifyProtectedManifestBatchFastLocked(canonRoot, batchSnap) {
					for j := i; j < len(ready); j++ {
						outcomes[ready[j].p.idx] = builtOutputReclaimRetry
					}
					batchBlocked = true
					break
				}
				if _, _, finalPhys, finalPathErr := resolveValidatedSnapshotPath(canonRoot, r.p.normRel); finalPathErr != nil || finalPhys != r.p.physPath {
					outcomes[r.p.idx] = builtOutputReclaimRetry
					continue
				}
				finalInfo, finalStatErr := os.Lstat(r.p.physPath)
				if os.IsNotExist(finalStatErr) {
					if hasPendingDeletedDirSync(canonRoot, r.physDir) || hasPendingDeletedDirSync(canonRoot, r.logDir) {
						recordDirInfo(r.physDir)
						recordDirInfo(r.logDir)
						deletedDirs[r.physDir] = struct{}{}
						deletedDirs[r.logDir] = struct{}{}
						unlinked = append(unlinked, unlinkedCandidate{
							idx: r.p.idx, physPath: r.p.physPath, ownerEpoch: r.p.cand.ownerEpoch, physDir: r.physDir, logDir: r.logDir,
						})
					} else {
						clearOutputOwnershipIfMatch(canonRoot, r.p.physPath, r.p.cand.ownerEpoch)
					}
					outcomes[r.p.idx] = builtOutputReclaimDone
					continue
				}
				if finalStatErr != nil || !snapshotFileIdentityMatches(r.fileFP, snapshotFileFingerprint(finalInfo)) {
					outcomes[r.p.idx] = builtOutputReclaimRetry
					continue
				}
				if protSetsByBase[r.baseKey].contains(finalInfo) {
					// Case-insensitive filesystem alias or hardlink to a protected file.
					outcomes[r.p.idx] = builtOutputReclaimDone
					continue
				}
				recordDirInfo(r.physDir)
				recordDirInfo(r.logDir)
				if rmErr := os.Remove(r.p.physPath); rmErr != nil && !os.IsNotExist(rmErr) {
					outcomes[r.p.idx] = builtOutputReclaimRetry
					continue
				}
				deletedDirs[r.physDir] = struct{}{}
				deletedDirs[r.logDir] = struct{}{}
				unlinked = append(unlinked, unlinkedCandidate{
					idx: r.p.idx, physPath: r.p.physPath, ownerEpoch: r.p.cand.ownerEpoch, physDir: r.physDir, logDir: r.logDir,
				})
				outcomes[r.p.idx] = builtOutputReclaimDone
			}
		}
	}

	// Release eviction and delete pins before flushing directory syncs.
	for i := len(ready) - 1; i >= 0; i-- {
		if ready[i].finishEvict != nil {
			ready[i].finishEvict()
			ready[i].finishEvict = nil
		}
		if ready[i].endDelete != nil {
			ready[i].endDelete()
			ready[i].endDelete = nil
		}
	}

	failedSyncDirs, _ := flushDeletedDirsWithSyncTracking(canonRoot, deletedDirs, deletedDirInfos, syncSnapshotOutputDirHook)
	for _, u := range unlinked {
		_, physFailed := failedSyncDirs[u.physDir]
		_, logFailed := failedSyncDirs[u.logDir]
		if physFailed || logFailed {
			outcomes[u.idx] = builtOutputReclaimRetry
			continue
		}
		clearOutputOwnershipIfMatch(canonRoot, u.physPath, u.ownerEpoch)
	}
	return outcomes, batchBlocked
}

func historyRoutingMagicMatches(kind SegmentKind, magic []byte) bool {
	if len(magic) != 8 {
		return false
	}
	switch kind {
	case SegmentMetadataHistoryRouting:
		return bytes.Equal(magic, metadataRoutingMagic[:])
	case SegmentSmallSystemHistoryRouting:
		return bytes.Equal(magic, smallSystemHistoryRoutingMagic[:])
	case SegmentAccountHistoryRouting:
		return bytes.Equal(magic, accountRoutingMagic[:]) || bytes.Equal(magic, accountRoutingMagicV2[:]) || bytes.Equal(magic, accountRoutingMagicV3[:])
	case SegmentStorageHistoryRouting:
		return bytes.Equal(magic, storageRoutingMagic[:]) || bytes.Equal(magic, storageRoutingMagicV2[:])
	case SegmentAuxiliaryKVHistoryRouting:
		return bytes.Equal(magic, auxKVRoutingMagic[:]) || bytes.Equal(magic, auxKVRoutingMagicV2[:])
	case SegmentSystemHistoryRouting:
		return bytes.Equal(magic, systemHistoryRoutingMagic[:])
	default:
		return false
	}
}

func parseHistoryRoutingFilename(name string) (SegmentKind, bool) {
	if !strings.HasSuffix(name, ".route") {
		return "", false
	}
	stem := strings.TrimSuffix(name, ".route")
	specs := []struct {
		prefix string
		kind   SegmentKind
	}{
		{"account-routing-", SegmentAccountHistoryRouting},
		{"storage-routing-", SegmentStorageHistoryRouting},
		{"aux-kv-routing-", SegmentAuxiliaryKVHistoryRouting},
		{"system-routing-", SegmentSystemHistoryRouting},
		{"metadata-routing-", SegmentMetadataHistoryRouting},
		{"small-system-routing-", SegmentSmallSystemHistoryRouting},
	}
	for _, spec := range specs {
		if !strings.HasPrefix(stem, spec.prefix) {
			continue
		}
		rest := strings.TrimPrefix(stem, spec.prefix)
		parts := strings.Split(rest, "-")
		if len(parts) != 3 || len(parts[2]) != 64 {
			return "", false
		}
		from, err1 := strconv.ParseUint(parts[0], 10, 64)
		to, err2 := strconv.ParseUint(parts[1], 10, 64)
		if err1 != nil || err2 != nil || from == 0 || to < from {
			return "", false
		}
		for i := 0; i < len(parts[2]); i++ {
			c := parts[2][i]
			if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
				return "", false
			}
		}
		return spec.kind, true
	}
	return "", false
}

// CleanupOrphanRoutingFiles removes stale auxiliary *.route files in
// <dir>/history/ that are absent from the production manifest (both Segments
// and Retired) and absent from all published immutable snapshot generations.
// Intended to run fail-closed at startup before opening snapshot builders.
func CleanupOrphanRoutingFiles(ctx context.Context, dir string, olderThan time.Duration) (result StaleTempCleanupResult, err error) {
	if dir == "" {
		return result, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err = contextError(ctx); err != nil {
		return result, err
	}
	release, acquired := tryHistoryRetirement()
	if !acquired {
		return result, nil
	}
	defer release()
	if !manifestPublicationMu.TryLock() {
		return result, nil
	}
	defer manifestPublicationMu.Unlock()

	root, e := os.Lstat(dir)
	histDir := filepath.Join(dir, "history")
	parent, pe := os.Lstat(histDir)
	if os.IsNotExist(e) || os.IsNotExist(pe) {
		return result, nil
	}
	if e != nil || pe != nil || !root.IsDir() || !parent.IsDir() || root.Mode()&os.ModeSymlink != 0 || parent.Mode()&os.ModeSymlink != 0 {
		return result, nil
	}
	for _, name := range []string{historyReferenceMigrationJournalFile, historyCDCMigrationJournalFile} {
		if _, e := os.Lstat(filepath.Join(dir, name)); !os.IsNotExist(e) {
			return result, nil
		}
	}
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return result, err
	}
	manifestInfoBefore, me := os.Lstat(filepath.Join(canonRoot, ManifestFile))
	if os.IsNotExist(me) {
		return result, nil
	}
	if me != nil {
		return result, me
	}
	manifest, err := loadProductionManifestReadOnly(canonRoot)
	if os.IsNotExist(err) {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	protected := make(map[string]struct{}, len(manifest.Segments)+len(manifest.Retired))
	for _, ref := range manifest.Segments {
		if ref.Path != "" {
			protected[ref.Path] = struct{}{}
		}
	}
	for _, ref := range manifest.Retired {
		if ref.Path != "" {
			protected[ref.Path] = struct{}{}
		}
	}

	entries, err := os.ReadDir(histDir)
	if err != nil {
		if os.IsNotExist(err) {
			return result, nil
		}
		return result, err
	}
	cutoff := time.Now().Add(-olderThan)
	candidates := make(map[string]SegmentRef)
	for _, entry := range entries {
		if entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
			continue
		}
		name := entry.Name()
		kind, ok := parseHistoryRoutingFilename(name)
		if !ok {
			continue
		}
		rel := "history/" + name
		if _, keep := protected[rel]; keep {
			continue
		}
		info, ie := entry.Info()
		if ie != nil {
			if os.IsNotExist(ie) {
				continue
			}
			return result, ie
		}
		if !info.Mode().IsRegular() || info.Size() < 8 || (olderThan > 0 && info.ModTime().After(cutoff)) {
			continue
		}
		candidates[rel] = SegmentRef{
			Dataset: SegmentDatasetStateDomainChange,
			Kind:    kind,
			Path:    rel,
			Size:    uint64(info.Size()),
		}
	}
	if len(candidates) == 0 {
		if syncErr := flushDeletedDirsWithSync(canonRoot, nil, syncSnapshotDir); syncErr != nil {
			return result, syncErr
		}
		return result, nil
	}
	manifestBeforeFP := snapshotFileFingerprint(manifestInfoBefore)
	candBasenames := make(map[string]struct{}, len(candidates))
	for rel := range candidates {
		candBasenames[protectedManifestBaseKey(rel)] = struct{}{}
	}
	protectedPhys := make(map[string]struct{}, len(manifest.Segments)+len(manifest.Retired))
	var protectedBindings []protectedManifestDirBinding
	var protectedLeaves []protectedRoutingLeaf
	seenProtectedLeaves := make(map[string]struct{})
	protDirCache := make(map[string]string, 8)
	addProtected := func(ref SegmentRef) error {
		if ref.Path == "" {
			return nil
		}
		baseKey := protectedManifestBaseKey(ref.Path)
		_, sameBase := candBasenames[baseKey]
		relevant := sameBase || isHistoryRoutingSegmentKind(ref.Kind) || strings.HasSuffix(baseKey, ".route")
		if !relevant {
			return nil
		}
		phys, leafInfo, physErr := resolveRefPhysicalPathSelectiveCachedWithInfo(canonRoot, ref.Path, protDirCache, &protectedBindings, true)
		if physErr != nil {
			return fmt.Errorf("snapshots: resolve protected segment %q before orphan routing cleanup: %w", ref.Path, physErr)
		}
		protectedPhys[phys] = struct{}{}
		if _, seen := seenProtectedLeaves[phys]; !seen {
			seenProtectedLeaves[phys] = struct{}{}
			protectedLeaves = append(protectedLeaves, protectedRoutingLeaf{
				relPath:  ref.Path,
				physPath: phys,
				baseKey:  baseKey,
				exists:   leafInfo != nil,
				fp:       snapshotFileFingerprint(leafInfo),
				info:     leafInfo,
			})
		}
		return nil
	}
	for _, ref := range manifest.Segments {
		if err := addProtected(ref); err != nil {
			return result, err
		}
	}
	for _, ref := range manifest.Retired {
		if err := addProtected(ref); err != nil {
			return result, err
		}
	}
	if ok, e := protectPublishedRoutingObjects(ctx, canonRoot, candidates, candBasenames, protectedPhys, protDirCache, &protectedBindings, &protectedLeaves, seenProtectedLeaves); e != nil || !ok {
		return result, e
	}
	protectedLeafIDs := &snapshotFileIdentitySet{}
	for _, leaf := range protectedLeaves {
		protectedLeafIDs.add(leaf.info)
	}
	if len(candidates) > 0 {
		if err := syncSnapshotDir(canonRoot); err != nil {
			return result, err
		}
	}
	type readyOrphanCandidate struct {
		rel         string
		normRel     string
		physPath    string
		ref         SegmentRef
		beforeFP    verifiedSnapshotFileFingerprint
		endDelete   func()
		finishEvict func()
	}
	var ready []readyOrphanCandidate
	defer func() {
		for i := len(ready) - 1; i >= 0; i-- {
			if ready[i].finishEvict != nil {
				ready[i].finishEvict()
			}
			if ready[i].endDelete != nil {
				ready[i].endDelete()
			}
		}
	}()
	var loopErr error
	for rel, ref := range candidates {
		if err := contextError(ctx); err != nil {
			loopErr = err
			break
		}
		normRel, _, physPath, pathErr := resolveValidatedSnapshotPath(canonRoot, rel)
		if pathErr != nil {
			loopErr = fmt.Errorf("snapshots: validate orphan routing %q before remove: %w", rel, pathErr)
			break
		}
		if _, keep := protectedPhys[physPath]; keep {
			continue
		}
		if isPendingSnapshotOutput(canonRoot, normRel) {
			continue
		}
		before, e := os.Lstat(physPath)
		if os.IsNotExist(e) {
			continue
		}
		if e != nil {
			loopErr = e
			break
		}
		if !before.Mode().IsRegular() || before.Size() < 8 || uint64(before.Size()) != ref.Size {
			continue
		}
		// Reject filesystem aliases (e.g. case-insensitive FS or hardlinks)
		// matching any protected routing/same-basename leaf in O(1).
		if protectedLeafIDs.contains(before) {
			continue
		}
		f, e := os.Open(physPath)
		if e != nil {
			if os.IsNotExist(e) {
				continue
			}
			loopErr = e
			break
		}
		var header [8]byte
		_, readErr := io.ReadFull(f, header[:])
		inspected, statErr := f.Stat()
		closeErr := f.Close()
		if readErr != nil || statErr != nil || closeErr != nil || !os.SameFile(before, inspected) || !historyRoutingMagicMatches(ref.Kind, header[:]) {
			continue
		}
		beforeFP := snapshotFileFingerprint(before)
		endDelete, canDelete := beginPendingOutputDelete(canonRoot, normRel)
		if !canDelete {
			continue
		}
		finishEvict := beginEvictImmutableReadCachesForPath(canonRoot, normRel)
		if hook := testAfterEvictBeforeRemoveHook; hook != nil {
			hook(canonRoot, normRel, physPath)
		}
		ready = append(ready, readyOrphanCandidate{
			rel:         rel,
			normRel:     normRel,
			physPath:    physPath,
			ref:         ref,
			beforeFP:    beforeFP,
			endDelete:   endDelete,
			finishEvict: finishEvict,
		})
	}
	deletedDirs := make(map[string]struct{})
	deletedDirInfos := make(map[string]os.FileInfo)
	if len(ready) > 0 && loopErr == nil {
		currentRoot, re := os.Lstat(dir)
		currentParent, de := os.Lstat(histDir)
		manifestInfoAfter, mie := os.Lstat(filepath.Join(canonRoot, ManifestFile))
		dirsOK, bindErr := verifyProtectedDirBindings(canonRoot, protectedBindings)
		freshLeafSet, leavesOK := verifyProtectedRoutingLeaves(protectedLeaves)
		if re == nil && de == nil && mie == nil && bindErr == nil && dirsOK && leavesOK &&
			os.SameFile(root, currentRoot) && os.SameFile(parent, currentParent) &&
			snapshotFileIdentityMatches(manifestBeforeFP, snapshotFileFingerprint(manifestInfoAfter)) {
			for i, r := range ready {
				if err := contextError(ctx); err != nil {
					loopErr = err
					break
				}
				// Phase 2 already batch-authenticated all protectedBindings and
				// protectedLeaves under exclusive retirement + publication locks;
				// keep per-candidate checks O(1).
				if i > 0 {
					curRoot, rErr := os.Lstat(dir)
					curManifest, mErr := os.Lstat(filepath.Join(canonRoot, ManifestFile))
					if rErr != nil || mErr != nil || !os.SameFile(root, curRoot) ||
						!snapshotFileIdentityMatches(manifestBeforeFP, snapshotFileFingerprint(curManifest)) {
						break
					}
				}
				_, _, curPhys, curPathErr := resolveValidatedSnapshotPath(canonRoot, r.rel)
				after, lErr := os.Lstat(r.physPath)
				if curPathErr != nil || curPhys != r.physPath || lErr != nil ||
					!snapshotFileIdentityMatches(r.beforeFP, snapshotFileFingerprint(after)) ||
					freshLeafSet.contains(after) {
					break
				}
				physDir := filepath.Clean(filepath.Dir(r.physPath))
				cleanHist := filepath.Clean(histDir)
				if _, ok := deletedDirInfos[physDir]; !ok {
					if st, stErr := os.Lstat(physDir); stErr == nil && st.IsDir() {
						deletedDirInfos[physDir] = st
					}
				}
				if _, ok := deletedDirInfos[cleanHist]; !ok {
					deletedDirInfos[cleanHist] = currentParent
				}
				if err := os.Remove(r.physPath); err != nil {
					if os.IsNotExist(err) {
						continue
					}
					loopErr = err
					break
				}
				deletedDirs[physDir] = struct{}{}
				deletedDirs[cleanHist] = struct{}{}
				result.Files++
				result.Bytes += r.ref.Size
			}
		}
	}
	if _, syncErr := flushDeletedDirsWithSyncTracking(canonRoot, deletedDirs, deletedDirInfos, syncSnapshotDir); syncErr != nil {
		if loopErr != nil {
			return result, errors.Join(loopErr, syncErr)
		}
		return result, syncErr
	}
	if loopErr != nil {
		return result, loopErr
	}
	return result, nil
}
