package snapshots

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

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
	manifest, err := loadProductionManifestReadOnly(canonRoot)
	if os.IsNotExist(err) {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	chunks, next := retiredMetadataSweepChunks(manifest.Retired, cursor, historyRoutingRetiredScanLimit)
	candidates := make(map[string]SegmentRef)
	for _, chunk := range chunks {
		result.Scanned += chunk.end - chunk.start
		for _, ref := range manifest.Retired[chunk.start:chunk.end] {
			if historyRoutingRetiredObject(ref) {
				candidates[ref.Path] = ref
			}
		}
	}
	protectedPhys := make(map[string]struct{})
	var protectedBindings []protectedManifestDirBinding
	protDirCache := make(map[string]string, 8)
	addProtected := func(ref SegmentRef) error {
		if ref.Path == "" {
			return nil
		}
		delete(candidates, ref.Path)
		phys, physErr := resolveRefPhysicalPathStrictCached(canonRoot, ref.Path, protDirCache, &protectedBindings)
		if physErr != nil {
			return fmt.Errorf("snapshots: resolve protected segment %q before routing retirement: %w", ref.Path, physErr)
		}
		protectedPhys[phys] = struct{}{}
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
	if len(candidates) == 0 {
		result.Next = next
		return result, nil
	}
	if ok, e := protectPublishedRoutingObjects(ctx, canonRoot, candidates, protectedPhys, protDirCache, &protectedBindings); e != nil || !ok {
		result.Deferred = true
		return result, e
	}
	if len(candidates) > 0 {
		if err := syncSnapshotDir(canonRoot); err != nil {
			result.Deferred = true
			return result, err
		}
	}
	for path, ref := range candidates {
		if result.FilesDeleted >= historyRoutingRetiredFileLimit {
			break
		}
		if err := contextError(ctx); err != nil {
			return result, err
		}
		normRel, _, physPath, pathErr := resolveValidatedSnapshotPath(canonRoot, path)
		if pathErr != nil {
			result.Deferred = true
			return result, fmt.Errorf("snapshots: validate retired routing %q before remove: %w", path, pathErr)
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
			return result, e
		}
		if !before.Mode().IsRegular() || before.Size() < 8 || uint64(before.Size()) != ref.Size {
			continue
		}
		f, e := os.Open(physPath)
		if e != nil {
			return result, e
		}
		var magic [8]byte
		_, readErr := io.ReadFull(f, magic[:])
		inspected, statErr := f.Stat()
		closeErr := f.Close()
		if readErr != nil || statErr != nil || closeErr != nil || !os.SameFile(before, inspected) || !historyRoutingMagicMatches(ref.Kind, magic[:]) {
			continue
		}
		after, e := os.Lstat(physPath)
		currentRoot, re := os.Lstat(dir)
		currentParent, de := os.Lstat(filepath.Join(dir, "history"))
		dirsOK, bindErr := verifySnapshotDirBindings(canonRoot, protectedBindings)
		_, _, curPhys, curPathErr := resolveValidatedSnapshotPath(canonRoot, path)
		if e != nil || re != nil || de != nil || bindErr != nil || !dirsOK || curPathErr != nil || curPhys != physPath ||
			!os.SameFile(before, after) || !os.SameFile(root, currentRoot) || !os.SameFile(parent, currentParent) {
			result.Deferred = true
			return result, nil
		}
		if err := contextError(ctx); err != nil {
			return result, err
		}
		deleted, e := func() (bool, error) {
			endDelete, canDelete := beginPendingOutputDelete(canonRoot, normRel)
			if !canDelete {
				return false, nil
			}
			defer endDelete()
			finishEvict := beginEvictImmutableReadCachesForPath(canonRoot, normRel)
			defer finishEvict()
			if err := os.Remove(physPath); err != nil {
				return false, err
			}
			return true, nil
		}()
		if e != nil {
			return result, e
		}
		if !deleted {
			result.Deferred = true
			continue
		}
		result.FilesDeleted++
		result.BytesDeleted += ref.Size
	}
	if result.FilesDeleted > 0 {
		if err := syncSnapshotDir(filepath.Join(dir, "history")); err != nil {
			return result, err
		}
	}
	result.Next = next
	return result, nil
}

// Decode one bounded immutable generation at a time. Validate its entire JSON
// and content-addressed name before trusting absence. A legacy mutable catalog
// or an oversized collection defers this optional cleanup without weakening
// the ordinary snapshot/retirement verifier.
func protectPublishedRoutingObjects(ctx context.Context, canonRoot string, candidates map[string]SegmentRef, protectedPhys map[string]struct{}, dirCache map[string]string, bindings *[]protectedManifestDirBinding) (bool, error) {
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
				phys, physErr := resolveRefPhysicalPathStrictCached(canonRoot, ref.Path, dirCache, bindings)
				if physErr != nil {
					return false, fmt.Errorf("snapshots: resolve published segment %q before routing retirement: %w", ref.Path, physErr)
				}
				protectedPhys[phys] = struct{}{}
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

// attemptRemoveUnreferencedBuiltOutputsBatch reclaims a batch of abandoned
// output candidates under ONE retirement-gate + manifestPublicationMu
// acquisition, ONE root/published dir sync, and ONE forced manifest index
// refresh (avoiding O(Q * R) manifest re-indexing during saturation drains).
func attemptRemoveUnreferencedBuiltOutputsBatch(dir string, manifest *Manifest, candidates []builtOutputCleanupCandidate) []builtOutputReclaimOutcome {
	outcomes := make([]builtOutputReclaimOutcome, len(candidates))
	if dir == "" || len(candidates) == 0 {
		return outcomes
	}
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return outcomes
		}
		for i := range outcomes {
			outcomes[i] = builtOutputReclaimRetry
		}
		return outcomes
	}
	if rootInfo, rootStatErr := os.Lstat(canonRoot); os.IsNotExist(rootStatErr) {
		for _, cand := range candidates {
			if cand.physKey != "" {
				clearOutputOwnershipIfMatch(canonRoot, cand.physKey, cand.ownerEpoch)
			}
		}
		return outcomes
	} else if rootStatErr != nil || !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		for i := range outcomes {
			outcomes[i] = builtOutputReclaimRetry
		}
		return outcomes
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
		return outcomes
	}

	// Require exclusive history retirement admission before inspecting/unlinking
	// so pinned historical readers (PinHistoryReadView) cannot lose files after
	// a complete-manifest replacement. Preserves historyRetirement -> manifestPublicationMu.
	releaseRetirement, acquired := tryHistoryRetirement()
	if !acquired {
		for _, p := range prepared {
			outcomes[p.idx] = builtOutputReclaimRetry
		}
		return outcomes
	}
	defer releaseRetirement()
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()

	// Confirm root manifest and published-manifest directory durability ONCE
	// before trusting absence of any candidate in the batch.
	if err := syncSnapshotDir(canonRoot); err != nil {
		if os.IsNotExist(err) {
			for _, p := range prepared {
				clearOutputOwnershipIfMatch(canonRoot, p.physPath, p.cand.ownerEpoch)
			}
			return outcomes
		}
		for _, p := range prepared {
			outcomes[p.idx] = builtOutputReclaimRetry
		}
		return outcomes
	}
	if err := syncPublishedSnapshotManifestsDir(canonRoot); err != nil {
		for _, p := range prepared {
			outcomes[p.idx] = builtOutputReclaimRetry
		}
		return outcomes
	}

	refreshed := false
	deletedDirs := make(map[string]struct{})
	for _, p := range prepared {
		cand := p.cand
		ref := cand.ref
		refs, lookupErr := lookupProtectedPathRefsLocked(canonRoot, p.normRel, !refreshed)
		if lookupErr != nil {
			outcomes[p.idx] = builtOutputReclaimRetry
			continue
		}
		refreshed = true
		if len(refs) > 0 {
			outcomes[p.idx] = builtOutputReclaimDone
			continue
		}
		if !isOutputOwnershipReclaimable(canonRoot, p.physPath, cand.ownerEpoch) {
			outcomes[p.idx] = builtOutputReclaimDone
			continue
		}
		outcomes[p.idx] = func() builtOutputReclaimOutcome {
			endDelete, ok := beginPendingOutputDelete(canonRoot, p.normRel)
			if !ok {
				return builtOutputReclaimRetry
			}
			defer endDelete()
			_, _, curPhys, pathErr := resolveValidatedSnapshotPath(canonRoot, p.normRel)
			if pathErr != nil {
				if isPermanentInvalidSnapshotPathError(pathErr) {
					return builtOutputReclaimDone
				}
				return builtOutputReclaimRetry
			}
			if curPhys != p.physPath {
				return builtOutputReclaimDone
			}
			// Authenticate on-disk file identity under beginPendingOutputDelete so an
			// ownership ABA race (another writer installing replacement bytes at normRel
			// between releasing this builder's pending pin and acquiring delete
			// ownership) can never unlink the other writer's output.
			info, statErr := os.Lstat(curPhys)
			if os.IsNotExist(statErr) {
				clearOutputOwnershipIfMatch(canonRoot, curPhys, cand.ownerEpoch)
				return builtOutputReclaimDone
			}
			if statErr != nil {
				return builtOutputReclaimRetry
			}
			if !info.Mode().IsRegular() {
				return builtOutputReclaimDone
			}
			if ref.Size > 0 && uint64(info.Size()) != ref.Size {
				return builtOutputReclaimDone
			}
			if strings.TrimSpace(ref.Checksum) != "" {
				actualSize, actualChecksum, _, _, metaErr := hashImmutableSnapshotFileWithFingerprint(curPhys)
				if metaErr != nil {
					if os.IsNotExist(metaErr) {
						clearOutputOwnershipIfMatch(canonRoot, curPhys, cand.ownerEpoch)
						return builtOutputReclaimDone
					}
					return builtOutputReclaimRetry
				}
				if (ref.Size > 0 && actualSize != ref.Size) || !strings.EqualFold(actualChecksum, ref.Checksum) {
					return builtOutputReclaimDone
				}
			}
			finishEvict := beginEvictImmutableReadCachesForPath(canonRoot, p.normRel)
			defer finishEvict()
			if rmErr := os.Remove(curPhys); rmErr != nil && !os.IsNotExist(rmErr) {
				return builtOutputReclaimRetry
			}
			deletedDirs[filepath.Clean(filepath.Dir(curPhys))] = struct{}{}
			deletedDirs[filepath.Clean(filepath.Dir(filepath.Join(canonRoot, filepath.FromSlash(p.normRel))))] = struct{}{}
			clearOutputOwnershipIfMatch(canonRoot, curPhys, cand.ownerEpoch)
			return builtOutputReclaimDone
		}()
	}
	for d := range deletedDirs {
		_ = syncSnapshotDir(d)
	}
	return outcomes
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
		return bytes.Equal(magic, accountRoutingMagic[:]) || bytes.Equal(magic, accountRoutingMagicV2[:])
	case SegmentStorageHistoryRouting:
		return bytes.Equal(magic, storageRoutingMagic[:])
	case SegmentAuxiliaryKVHistoryRouting:
		return bytes.Equal(magic, auxKVRoutingMagic[:])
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
	protectedPhys := make(map[string]struct{}, len(manifest.Segments)+len(manifest.Retired))
	var protectedBindings []protectedManifestDirBinding
	protDirCache := make(map[string]string, 8)
	addProtected := func(ref SegmentRef) error {
		if ref.Path == "" {
			return nil
		}
		protected[ref.Path] = struct{}{}
		phys, physErr := resolveRefPhysicalPathStrictCached(canonRoot, ref.Path, protDirCache, &protectedBindings)
		if physErr != nil {
			return fmt.Errorf("snapshots: resolve protected segment %q before orphan routing cleanup: %w", ref.Path, physErr)
		}
		protectedPhys[phys] = struct{}{}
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
		return result, nil
	}
	if ok, e := protectPublishedRoutingObjects(ctx, canonRoot, candidates, protectedPhys, protDirCache, &protectedBindings); e != nil || !ok {
		return result, e
	}
	if len(candidates) > 0 {
		if err := syncSnapshotDir(canonRoot); err != nil {
			return result, err
		}
	}
	for rel, ref := range candidates {
		if err := contextError(ctx); err != nil {
			return result, err
		}
		normRel, _, physPath, pathErr := resolveValidatedSnapshotPath(canonRoot, rel)
		if pathErr != nil {
			return result, fmt.Errorf("snapshots: validate orphan routing %q before remove: %w", rel, pathErr)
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
			return result, e
		}
		if !before.Mode().IsRegular() || before.Size() < 8 || uint64(before.Size()) != ref.Size {
			continue
		}
		f, e := os.Open(physPath)
		if e != nil {
			if os.IsNotExist(e) {
				continue
			}
			return result, e
		}
		var header [8]byte
		_, readErr := io.ReadFull(f, header[:])
		inspected, statErr := f.Stat()
		closeErr := f.Close()
		if readErr != nil || statErr != nil || closeErr != nil || !os.SameFile(before, inspected) || !historyRoutingMagicMatches(ref.Kind, header[:]) {
			continue
		}
		after, e := os.Lstat(physPath)
		currentRoot, re := os.Lstat(dir)
		currentParent, de := os.Lstat(histDir)
		manifestInfoAfter, mie := os.Lstat(filepath.Join(canonRoot, ManifestFile))
		dirsOK, bindErr := verifySnapshotDirBindings(canonRoot, protectedBindings)
		_, _, curPhys, curPathErr := resolveValidatedSnapshotPath(canonRoot, rel)
		if e != nil || re != nil || de != nil || mie != nil || bindErr != nil || !dirsOK || curPathErr != nil || curPhys != physPath ||
			!os.SameFile(before, after) || !os.SameFile(root, currentRoot) || !os.SameFile(parent, currentParent) ||
			!os.SameFile(manifestInfoBefore, manifestInfoAfter) || manifestInfoBefore.Size() != manifestInfoAfter.Size() || !manifestInfoBefore.ModTime().Equal(manifestInfoAfter.ModTime()) {
			return result, nil
		}
		deleted, e := func() (bool, error) {
			endDelete, canDelete := beginPendingOutputDelete(canonRoot, normRel)
			if !canDelete {
				return false, nil
			}
			defer endDelete()
			finishEvict := beginEvictImmutableReadCachesForPath(canonRoot, normRel)
			defer finishEvict()
			if err := os.Remove(physPath); err != nil {
				if os.IsNotExist(err) {
					return false, nil
				}
				return false, err
			}
			return true, nil
		}()
		if e != nil {
			return result, e
		}
		if !deleted {
			continue
		}
		result.Files++
		result.Bytes += ref.Size
	}
	if result.Files > 0 {
		if err := syncSnapshotDir(histDir); err != nil {
			return result, err
		}
	}
	return result, nil
}
