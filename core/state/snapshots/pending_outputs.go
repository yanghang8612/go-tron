package snapshots

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// pendingSnapshotOutputs coordinates in-flight deterministic immutable outputs
// between finalization (os.Rename) and manifest publication or abandonment so
// concurrent retired-file pruning, compaction cleanup, or a cancelled peer
// builder cannot unlink a deterministic path before publication.
//
// Lock ordering (strictly leaf below manifestPublicationMu):
//
//	binding.mu -> historyRetirement -> manifestPublicationMu -> pendingOutputScope.mu -> pendingSnapshotOutputs.mu
var pendingSnapshotOutputs struct {
	mu          sync.Mutex
	cond        *sync.Cond
	byDir       map[string]map[string]int
	activeBuild map[string]int
	deleting    map[string]map[string]int
}

func pendingSnapshotOutputsCondLocked() *sync.Cond {
	if pendingSnapshotOutputs.cond == nil {
		pendingSnapshotOutputs.cond = sync.NewCond(&pendingSnapshotOutputs.mu)
	}
	return pendingSnapshotOutputs.cond
}

type pendingOutputScopeKey struct{}

type pendingOutputScope struct {
	dir string

	mu       sync.Mutex
	paths    []string
	released bool
}

func newPendingOutputScope(dir string) *pendingOutputScope {
	return &pendingOutputScope{dir: normalizeImmutableReadCacheDir(dir)}
}

func withPendingOutputScope(ctx context.Context, dir string) (context.Context, func()) {
	if ctx == nil {
		ctx = context.Background()
	}
	scope := newPendingOutputScope(dir)
	return context.WithValue(ctx, pendingOutputScopeKey{}, scope), scope.Release
}

func withExistingPendingOutputScope(ctx context.Context, scope *pendingOutputScope) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if scope == nil {
		return ctx
	}
	return context.WithValue(ctx, pendingOutputScopeKey{}, scope)
}

func pendingOutputScopeFromContext(ctx context.Context) *pendingOutputScope {
	if ctx == nil {
		return nil
	}
	scope, _ := ctx.Value(pendingOutputScopeKey{}).(*pendingOutputScope)
	return scope
}

type deferredFailedOutputCleanupKey struct{}

// deferredFailedOutputCleanup collects failed freshly built outputs so callers
// holding a shared history read lease (historyReadLeaseGate.RLock or a pinned
// history source view) can reclaim them AFTER releasing both their pending
// output scope and their own shared read lease.
type deferredFailedOutputCleanup struct {
	mu       sync.Mutex
	dir      string
	manifest *Manifest
	refs     []SegmentRef
}

func withDeferredFailedOutputCleanup(ctx context.Context, cleanup *deferredFailedOutputCleanup) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if cleanup == nil {
		return ctx
	}
	return context.WithValue(ctx, deferredFailedOutputCleanupKey{}, cleanup)
}

func deferredFailedOutputCleanupFromContext(ctx context.Context) *deferredFailedOutputCleanup {
	if ctx == nil {
		return nil
	}
	cleanup, _ := ctx.Value(deferredFailedOutputCleanupKey{}).(*deferredFailedOutputCleanup)
	return cleanup
}

func (c *deferredFailedOutputCleanup) Add(manifest *Manifest, refs ...SegmentRef) {
	if c == nil || len(refs) == 0 {
		return
	}
	c.mu.Lock()
	if c.manifest == nil && manifest != nil {
		c.manifest = manifest
	}
	for _, ref := range refs {
		if ref.Path != "" {
			c.refs = append(c.refs, ref)
		}
	}
	c.mu.Unlock()
}

func (c *deferredFailedOutputCleanup) Run() {
	if c == nil {
		return
	}
	c.mu.Lock()
	dir := c.dir
	manifest := c.manifest
	refs := c.refs
	c.refs = nil
	c.mu.Unlock()
	if dir == "" || len(refs) == 0 {
		return
	}
	seen := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		if ref.Path == "" {
			continue
		}
		if _, dup := seen[ref.Path]; dup {
			continue
		}
		seen[ref.Path] = struct{}{}
		removeUnreferencedBuiltRoutingFile(dir, manifest, ref)
	}
}

// queueOrRemoveUnreferencedBuiltOutput defers reclamation to an enclosing
// read-lease-holding caller when ctx carries a deferredFailedOutputCleanup for
// dir, or executes coordinated removal immediately otherwise.
func queueOrRemoveUnreferencedBuiltOutput(ctx context.Context, dir string, manifest *Manifest, ref SegmentRef) {
	if ref.Path == "" {
		return
	}
	if cleanup := deferredFailedOutputCleanupFromContext(ctx); cleanup != nil {
		if cleanup.dir == "" || normalizeImmutableReadCacheDir(cleanup.dir) == normalizeImmutableReadCacheDir(dir) {
			cleanup.Add(manifest, ref)
			return
		}
	}
	removeUnreferencedBuiltRoutingFile(dir, manifest, ref)
}

func pinPendingOutputFromContext(ctx context.Context, dir, relPath string) {
	if relPath == "" {
		return
	}
	if scope := pendingOutputScopeFromContext(ctx); scope != nil {
		if scope.dir == "" || scope.dir == normalizeImmutableReadCacheDir(dir) {
			scope.Pin(relPath)
		}
	}
}

func (s *pendingOutputScope) Pin(relPath string) {
	if s == nil || s.dir == "" || relPath == "" {
		return
	}
	for {
		s.mu.Lock()
		if s.released {
			s.mu.Unlock()
			return
		}
		pendingSnapshotOutputs.mu.Lock()
		if pendingSnapshotOutputs.deleting[s.dir][relPath] == 0 {
			if pendingSnapshotOutputs.byDir == nil {
				pendingSnapshotOutputs.byDir = make(map[string]map[string]int)
			}
			set := pendingSnapshotOutputs.byDir[s.dir]
			if set == nil {
				set = make(map[string]int)
				pendingSnapshotOutputs.byDir[s.dir] = set
			}
			set[relPath]++
			s.paths = append(s.paths, relPath)
			pendingSnapshotOutputs.mu.Unlock()
			s.mu.Unlock()
			return
		}
		// Release s.mu before waiting on cond so concurrent Release() cannot
		// block behind an in-flight unlink; lock order stays strictly
		// s.mu -> pendingSnapshotOutputs.mu.
		s.mu.Unlock()
		pendingSnapshotOutputsCondLocked().Wait()
		pendingSnapshotOutputs.mu.Unlock()
	}
}

func (s *pendingOutputScope) pinCountLocked(relPath string) int {
	if s == nil || relPath == "" {
		return 0
	}
	count := 0
	for _, p := range s.paths {
		if p == relPath {
			count++
		}
	}
	return count
}

func (s *pendingOutputScope) EnsurePinned(relPath string) {
	if s == nil || s.dir == "" || relPath == "" {
		return
	}
	for {
		s.mu.Lock()
		if s.released || s.pinCountLocked(relPath) > 0 {
			s.mu.Unlock()
			return
		}
		pendingSnapshotOutputs.mu.Lock()
		if pendingSnapshotOutputs.deleting[s.dir][relPath] == 0 {
			if pendingSnapshotOutputs.byDir == nil {
				pendingSnapshotOutputs.byDir = make(map[string]map[string]int)
			}
			set := pendingSnapshotOutputs.byDir[s.dir]
			if set == nil {
				set = make(map[string]int)
				pendingSnapshotOutputs.byDir[s.dir] = set
			}
			set[relPath]++
			s.paths = append(s.paths, relPath)
			pendingSnapshotOutputs.mu.Unlock()
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()
		pendingSnapshotOutputsCondLocked().Wait()
		pendingSnapshotOutputs.mu.Unlock()
	}
}

func (s *pendingOutputScope) PinRefs(refs ...SegmentRef) {
	if s == nil {
		return
	}
	for _, ref := range refs {
		if ref.Path != "" {
			s.Pin(ref.Path)
		}
	}
}

func (s *pendingOutputScope) Release() {
	if s == nil || s.dir == "" {
		return
	}
	s.mu.Lock()
	if s.released {
		s.mu.Unlock()
		return
	}
	s.released = true
	paths := s.paths
	s.paths = nil
	if len(paths) > 0 {
		pendingSnapshotOutputs.mu.Lock()
		if set := pendingSnapshotOutputs.byDir[s.dir]; set != nil {
			for _, p := range paths {
				if n := set[p]; n <= 1 {
					delete(set, p)
				} else {
					set[p] = n - 1
				}
			}
			if len(set) == 0 {
				delete(pendingSnapshotOutputs.byDir, s.dir)
			}
		}
		pendingSnapshotOutputs.mu.Unlock()
	}
	s.mu.Unlock()
}

// beginPendingSnapshotBuild guards the short build-to-PinRefs window when a
// deterministic finalizer renames into dir before handing the resulting
// SegmentRefs back to its caller's pendingOutputScope. Callers MUST pin the
// finalized refs into their scope BEFORE invoking the returned end func so
// protection overlaps with zero gap, and MUST defer the returned end func
// immediately so recovered panics never leak the directory-wide guard.
func beginPendingSnapshotBuild(dir string) func() {
	norm := normalizeImmutableReadCacheDir(dir)
	if norm == "" {
		return func() {}
	}
	pendingSnapshotOutputs.mu.Lock()
	for len(pendingSnapshotOutputs.deleting[norm]) > 0 {
		pendingSnapshotOutputsCondLocked().Wait()
	}
	if pendingSnapshotOutputs.activeBuild == nil {
		pendingSnapshotOutputs.activeBuild = make(map[string]int)
	}
	pendingSnapshotOutputs.activeBuild[norm]++
	pendingSnapshotOutputs.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			pendingSnapshotOutputs.mu.Lock()
			if n := pendingSnapshotOutputs.activeBuild[norm]; n <= 1 {
				delete(pendingSnapshotOutputs.activeBuild, norm)
			} else {
				pendingSnapshotOutputs.activeBuild[norm] = n - 1
			}
			pendingSnapshotOutputs.mu.Unlock()
		})
	}
}

// beginPendingOutputDelete atomically checks that relPath is neither guarded by
// an active build nor pinned by any pendingOutputScope, then marks relPath as
// actively unlinking until the returned finish callback executes. Any peer
// builder attempting to Pin(relPath) or beginPendingSnapshotBuild(dir) waits
// until finish runs, eliminating stale-decision unlink vs concurrent-rename
// races without holding pendingSnapshotOutputs.mu across cache locks or I/O.
func beginPendingOutputDelete(dir, relPath string) (func(), bool) {
	norm := normalizeImmutableReadCacheDir(dir)
	if norm == "" || relPath == "" {
		return func() {}, true
	}
	pendingSnapshotOutputs.mu.Lock()
	if pendingSnapshotOutputs.activeBuild[norm] > 0 || pendingSnapshotOutputs.byDir[norm][relPath] > 0 {
		pendingSnapshotOutputs.mu.Unlock()
		return nil, false
	}
	if pendingSnapshotOutputs.deleting == nil {
		pendingSnapshotOutputs.deleting = make(map[string]map[string]int)
	}
	set := pendingSnapshotOutputs.deleting[norm]
	if set == nil {
		set = make(map[string]int)
		pendingSnapshotOutputs.deleting[norm] = set
	}
	set[relPath]++
	pendingSnapshotOutputs.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			pendingSnapshotOutputs.mu.Lock()
			if dset := pendingSnapshotOutputs.deleting[norm]; dset != nil {
				if n := dset[relPath]; n <= 1 {
					delete(dset, relPath)
				} else {
					dset[relPath] = n - 1
				}
				if len(dset) == 0 {
					delete(pendingSnapshotOutputs.deleting, norm)
				}
			}
			if pendingSnapshotOutputs.cond != nil {
				pendingSnapshotOutputs.cond.Broadcast()
			}
			pendingSnapshotOutputs.mu.Unlock()
		})
	}, true
}

func hasPendingSnapshotBuild(dir string) bool {
	norm := normalizeImmutableReadCacheDir(dir)
	if norm == "" {
		return false
	}
	pendingSnapshotOutputs.mu.Lock()
	active := pendingSnapshotOutputs.activeBuild[norm] > 0
	pendingSnapshotOutputs.mu.Unlock()
	return active
}

func isPendingSnapshotOutput(dir, relPath string) bool {
	norm := normalizeImmutableReadCacheDir(dir)
	if norm == "" || relPath == "" {
		return false
	}
	pendingSnapshotOutputs.mu.Lock()
	pinned := pendingSnapshotOutputs.activeBuild[norm] > 0 || pendingSnapshotOutputs.byDir[norm][relPath] > 0
	pendingSnapshotOutputs.mu.Unlock()
	return pinned
}

// beginPendingOutputInstall waits for any active unlink of relPath to finish
// and registers a short-lived install pin in byDir so no concurrent deleter can
// unlink relPath between inspection, rename/reuse, and ownerScope pinning.
func beginPendingOutputInstall(dir, relPath string) func() {
	norm := normalizeImmutableReadCacheDir(dir)
	if norm == "" || relPath == "" {
		return func() {}
	}
	pendingSnapshotOutputs.mu.Lock()
	for pendingSnapshotOutputs.deleting[norm][relPath] > 0 {
		pendingSnapshotOutputsCondLocked().Wait()
	}
	if pendingSnapshotOutputs.byDir == nil {
		pendingSnapshotOutputs.byDir = make(map[string]map[string]int)
	}
	set := pendingSnapshotOutputs.byDir[norm]
	if set == nil {
		set = make(map[string]int)
		pendingSnapshotOutputs.byDir[norm] = set
	}
	set[relPath]++
	pendingSnapshotOutputs.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			pendingSnapshotOutputs.mu.Lock()
			if set := pendingSnapshotOutputs.byDir[norm]; set != nil {
				if n := set[relPath]; n <= 1 {
					delete(set, relPath)
				} else {
					set[relPath] = n - 1
				}
				if len(set) == 0 {
					delete(pendingSnapshotOutputs.byDir, norm)
				}
			}
			pendingSnapshotOutputs.mu.Unlock()
		})
	}
}

// hasCompetingPendingPin reports whether any pendingOutputScope other than
// ownerScope currently pins relPath in dir. Unlike isPendingSnapshotOutput, it
// deliberately excludes directory-wide activeBuild counts so a builder never
// self-obstructs replacing an unreferenced orphan file during retries.
func hasCompetingPendingPin(dir, relPath string, ownerScope *pendingOutputScope, extraOwnPins int) bool {
	norm := normalizeImmutableReadCacheDir(dir)
	if norm == "" || relPath == "" {
		return false
	}
	ownPins := extraOwnPins
	if ownerScope != nil && (ownerScope.dir == "" || ownerScope.dir == norm) {
		ownerScope.mu.Lock()
		if !ownerScope.released {
			ownPins += ownerScope.pinCountLocked(relPath)
		}
		pendingSnapshotOutputs.mu.Lock()
		total := pendingSnapshotOutputs.byDir[norm][relPath]
		pendingSnapshotOutputs.mu.Unlock()
		ownerScope.mu.Unlock()
		return total > ownPins
	}
	pendingSnapshotOutputs.mu.Lock()
	total := pendingSnapshotOutputs.byDir[norm][relPath]
	pendingSnapshotOutputs.mu.Unlock()
	return total > ownPins
}

// isProtectedImmutablePathLocked reports (under manifestPublicationMu) whether
// relPath is referenced by the live production manifest (Segments or Retired),
// any retained published snapshot generation, or a competing pendingOutputScope.
// Fails closed on metadata read errors.
func isProtectedImmutablePathLocked(dir, relPath string, ownerScope *pendingOutputScope, extraOwnPins int) bool {
	manifestHasPath := func(m *Manifest) bool {
		if m == nil {
			return false
		}
		for _, existing := range m.Segments {
			if existing.Path == relPath {
				return true
			}
		}
		for _, existing := range m.Retired {
			if existing.Path == relPath {
				return true
			}
		}
		return false
	}
	if current, err := loadProductionManifestReadOnly(dir); err == nil {
		if manifestHasPath(current) {
			return true
		}
	} else if !os.IsNotExist(err) {
		return true
	}
	published, err := LoadPublishedSnapshotManifests(dir)
	if err != nil {
		return true
	}
	for _, generation := range published {
		if manifestHasPath(generation.Manifest) {
			return true
		}
	}
	return hasCompetingPendingPin(dir, relPath, ownerScope, extraOwnPins)
}

// testBeforeImmutableCompanionRenameHook is a test-only seam invoked under
// manifestPublicationMu inside installImmutableSnapshotFile immediately before
// os.Rename so tests can deterministically prove atomic check-and-rename
// serialization.
var testBeforeImmutableCompanionRenameHook func(dir, relPath string)

// installImmutableSnapshotFile atomically installs srcTmp at dir/relPath under
// manifestPublicationMu without overwriting an existing immutable file owned by
// the live production manifest (active or retired), any published generation,
// or a competing pendingOutputScope. Identical-byte existing files are reused
// after re-syncing their directory ancestry. When installed, ownerScope (if
// non-nil) is pinned before releasing manifestPublicationMu so ownership holds
// with zero gap. Returns installed=true whenever dir/relPath holds the target
// file on disk (even if post-rename directory sync fails, so callers can track
// and clean up the finalized path).
func installImmutableSnapshotFile(dir, relPath, srcTmp string, size uint64, checksum string, ownerScope *pendingOutputScope) (bool, error) {
	if dir == "" || relPath == "" {
		return false, errors.New("snapshots: empty snapshot output directory or relative path")
	}
	relPath = filepath.ToSlash(filepath.Clean(relPath))
	if filepath.IsAbs(relPath) || relPath == "." || hasParentDir(relPath) {
		return false, fmt.Errorf("snapshots: invalid relative snapshot output path %q", relPath)
	}
	finalAbs := filepath.Join(dir, relPath)
	if err := os.MkdirAll(filepath.Dir(finalAbs), 0o755); err != nil {
		return false, err
	}
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()

	endInstall := beginPendingOutputInstall(dir, relPath)
	defer endInstall()

	if info, err := os.Lstat(finalAbs); err == nil {
		if !info.Mode().IsRegular() {
			return false, fmt.Errorf("snapshots: refusing to overwrite non-regular snapshot destination %q", relPath)
		}
		existingSize, existingChecksum, metaErr := stateDomainChangeBinaryFileMetadata(finalAbs)
		if metaErr != nil {
			return false, fmt.Errorf("snapshots: inspect existing snapshot file %q before install: %w", relPath, metaErr)
		}
		if checksum != "" && existingSize == size && strings.EqualFold(existingChecksum, checksum) {
			if ownerScope != nil {
				ownerScope.EnsurePinned(relPath)
			}
			if err := syncSnapshotOutputDirWithSync(dir, finalAbs, nil); err != nil {
				return true, err
			}
			_ = os.Remove(srcTmp)
			return true, nil
		}
		if isProtectedImmutablePathLocked(dir, relPath, ownerScope, 1) {
			return false, fmt.Errorf("snapshots: refusing to overwrite immutable snapshot file %q with different bytes (existing size=%d checksum=%s, new size=%d checksum=%s)",
				relPath, existingSize, existingChecksum, size, checksum)
		}
	} else if !os.IsNotExist(err) {
		return false, err
	}
	if hook := testBeforeImmutableCompanionRenameHook; hook != nil {
		hook(dir, relPath)
	}
	if err := os.Rename(srcTmp, finalAbs); err != nil {
		return false, err
	}
	if ownerScope != nil {
		ownerScope.EnsurePinned(relPath)
	}
	if err := syncSnapshotOutputDirWithSync(dir, finalAbs, nil); err != nil {
		return true, err
	}
	return true, nil
}

// checkImmutableDestinationAvailable verifies under manifestPublicationMu that
// an existing file at dir/relPath does not conflict with a protected live,
// retired, published, or peer-pending immutable file before starting expensive
// remote download work. Returns alreadyPresent=true when an identical-byte file
// is already on disk and its directory ancestry is durably synced.
func checkImmutableDestinationAvailable(dir, relPath string, size uint64, checksum string, ownerScope *pendingOutputScope) (alreadyPresent bool, err error) {
	if dir == "" || relPath == "" {
		return false, errors.New("snapshots: empty snapshot destination")
	}
	relPath = filepath.ToSlash(filepath.Clean(relPath))
	if filepath.IsAbs(relPath) || relPath == "." || hasParentDir(relPath) {
		return false, fmt.Errorf("snapshots: invalid relative snapshot path %q", relPath)
	}
	finalAbs := filepath.Join(dir, relPath)
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()

	endInstall := beginPendingOutputInstall(dir, relPath)
	defer endInstall()

	info, statErr := os.Lstat(finalAbs)
	if os.IsNotExist(statErr) {
		return false, nil
	}
	if statErr != nil {
		return false, statErr
	}
	if !info.Mode().IsRegular() {
		return false, fmt.Errorf("snapshots: refusing to overwrite non-regular snapshot destination %q", relPath)
	}
	existingSize, existingChecksum, metaErr := stateDomainChangeBinaryFileMetadata(finalAbs)
	if metaErr != nil {
		return false, fmt.Errorf("snapshots: inspect existing snapshot file %q: %w", relPath, metaErr)
	}
	sizeMatches := size == 0 || existingSize == size
	if checksum != "" && sizeMatches && strings.EqualFold(existingChecksum, checksum) {
		if ownerScope != nil {
			ownerScope.EnsurePinned(relPath)
		}
		if err := syncSnapshotOutputDirWithSync(dir, finalAbs, nil); err != nil {
			return false, err
		}
		return true, nil
	}
	if isProtectedImmutablePathLocked(dir, relPath, ownerScope, 1) {
		return false, fmt.Errorf("snapshots: refusing to overwrite immutable snapshot file %q with different bytes (existing size=%d checksum=%s, want size=%d checksum=%s)",
			relPath, existingSize, existingChecksum, size, checksum)
	}
	return false, nil
}

// errPendingOutputPhysicalCheck identifies a terminal physical-output mismatch
// (missing file, non-regular entry, or size mismatch) during locked
// pre-publication verification so waiting callers (such as prepared latest
// cuts) can invalidate and rebuild instead of retrying a dead cut forever.
var errPendingOutputPhysicalCheck = errors.New("snapshots: built output failed physical verification")

// verifyPhysicalSegmentRefsExist confirms under manifestPublicationMu that
// every non-empty output ref physically exists as a regular file of the
// expected size on disk before manifest publication makes it active.
func verifyPhysicalSegmentRefsExist(dir string, refs []SegmentRef) error {
	for _, ref := range refs {
		if ref.Path == "" {
			continue
		}
		info, err := os.Lstat(filepath.Join(dir, ref.Path))
		if err != nil {
			return fmt.Errorf("%w: %q unavailable at publication: %w", errPendingOutputPhysicalCheck, ref.Path, err)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%w: %q is not a regular file", errPendingOutputPhysicalCheck, ref.Path)
		}
		if ref.Size > 0 && uint64(info.Size()) != ref.Size {
			return fmt.Errorf("%w: %q size %d does not match expected %d", errPendingOutputPhysicalCheck, ref.Path, info.Size(), ref.Size)
		}
	}
	return nil
}

// syncSnapshotOutputDirHook is the directory-fsync function used for nested
// segment output directories (trace/, log/, chain/, latest/, history/v8/,
// epoch dirs). Production always uses syncSnapshotDir; tests may override it
// to deterministically verify nested-directory durability barriers before
// manifest publication.
var syncSnapshotOutputDirHook = syncSnapshotDir

// syncSnapshotOutputDirWithSync durably synchronizes finalAbs's parent
// directory and any intermediate nested directories up to rootDir so renames
// inside trace/, log/, chain/, latest/, history/v8/, or epoch subdirectories
// are crash-durable before manifest publication.
func syncSnapshotOutputDirWithSync(rootDir, finalAbs string, syncDir func(string) error) error {
	if syncDir == nil {
		syncDir = syncSnapshotOutputDirHook
	}
	cleanRoot := ""
	if rootDir != "" {
		cleanRoot = filepath.Clean(rootDir)
	}
	dir := filepath.Clean(filepath.Dir(finalAbs))
	if dir == "" || dir == "." {
		return nil
	}
	for {
		if err := syncDir(dir); err != nil {
			return err
		}
		if cleanRoot == "" || dir == cleanRoot {
			break
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		rel, err := filepath.Rel(cleanRoot, parent)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			break
		}
		dir = parent
	}
	return nil
}

// syncSegmentOutputDirsWithSync durably synchronizes every unique nested output
// directory (and intermediate ancestors below rootDir) for refs before
// manifest publication commits rootDir/manifest.json.
func syncSegmentOutputDirsWithSync(rootDir string, refs []SegmentRef, syncDir func(string) error) error {
	if syncDir == nil {
		syncDir = syncSnapshotOutputDirHook
	}
	if rootDir == "" {
		return nil
	}
	cleanRoot := filepath.Clean(rootDir)
	synced := make(map[string]struct{}, 4)
	for _, ref := range refs {
		if ref.Path == "" {
			continue
		}
		dir := filepath.Clean(filepath.Dir(filepath.Join(cleanRoot, ref.Path)))
		for {
			if dir == "" || dir == "." || dir == cleanRoot {
				break
			}
			if _, done := synced[dir]; done {
				break
			}
			if err := syncDir(dir); err != nil {
				return err
			}
			synced[dir] = struct{}{}
			parent := filepath.Dir(dir)
			if parent == dir {
				break
			}
			rel, err := filepath.Rel(cleanRoot, parent)
			if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				break
			}
			dir = parent
		}
	}
	return nil
}

func verifyAndSyncPhysicalSegmentRefs(dir string, refs []SegmentRef) error {
	return verifyAndSyncPhysicalSegmentRefsWithSync(dir, refs, nil)
}

func verifyAndSyncPhysicalSegmentRefsWithSync(dir string, refs []SegmentRef, syncDir func(string) error) error {
	if err := verifyPhysicalSegmentRefsExist(dir, refs); err != nil {
		return err
	}
	return syncSegmentOutputDirsWithSync(dir, refs, syncDir)
}
