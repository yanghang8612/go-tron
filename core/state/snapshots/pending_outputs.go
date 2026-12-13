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

// canonicalSnapshotPath resolves path to a clean absolute physical path,
// evaluating directory symlinks along the longest existing ancestor and
// re-joining any not-yet-created suffix components. Used consistently across
// pending output scopes, cache registries, fetch destination locks, and
// history staging bindings so symlink aliases share identical coordination keys.
func canonicalSnapshotPath(path string) string {
	if path == "" {
		return ""
	}
	abs := filepath.Clean(path)
	if a, err := filepath.Abs(abs); err == nil {
		abs = filepath.Clean(a)
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return filepath.Clean(resolved)
	}
	var tail []string
	cur := abs
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return abs
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			parts := make([]string, 0, 1+len(tail))
			parts = append(parts, filepath.Clean(resolved))
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Clean(filepath.Join(parts...))
		}
	}
}

type pendingOutputScopeKey struct{}

type pendingOutputScope struct {
	dir string

	mu        sync.Mutex
	pinCounts map[string]int
	created   map[string]struct{}
	released  bool
}

func newPendingOutputScope(dir string) *pendingOutputScope {
	return &pendingOutputScope{dir: canonicalSnapshotPath(dir)}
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
			if s.pinCounts == nil {
				s.pinCounts = make(map[string]int)
			}
			s.pinCounts[relPath]++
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
	return s.pinCounts[relPath]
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
			if s.pinCounts == nil {
				s.pinCounts = make(map[string]int)
			}
			s.pinCounts[relPath]++
			pendingSnapshotOutputs.mu.Unlock()
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()
		pendingSnapshotOutputsCondLocked().Wait()
		pendingSnapshotOutputs.mu.Unlock()
	}
}

// RecordCreated marks relPath as newly created (rather than reused from an
// identical pre-existing file) by this scope so failed-output cleanup reclaims
// only outputs this build actually created.
func (s *pendingOutputScope) RecordCreated(relPath string) {
	if s == nil || relPath == "" {
		return
	}
	s.mu.Lock()
	if !s.released {
		if s.created == nil {
			s.created = make(map[string]struct{})
		}
		s.created[relPath] = struct{}{}
	}
	s.mu.Unlock()
}

// CreatedRefs returns SegmentRef stubs for every path newly created within s.
func (s *pendingOutputScope) CreatedRefs() []SegmentRef {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	out := make([]SegmentRef, 0, len(s.created))
	for p := range s.created {
		out = append(out, SegmentRef{Path: p})
	}
	s.mu.Unlock()
	return out
}

// WasCreated reports whether relPath was newly created within s.
func (s *pendingOutputScope) WasCreated(relPath string) bool {
	if s == nil || relPath == "" {
		return false
	}
	s.mu.Lock()
	_, ok := s.created[relPath]
	s.mu.Unlock()
	return ok
}

// handoffPendingOutputsToContext transfers both pending pins and newly-created
// provenance from localScope into any enclosing parent scope in ctx before
// localScope releases, maintaining zero-gap ownership and creation provenance.
func handoffPendingOutputsToContext(ctx context.Context, dir string, localScope *pendingOutputScope, refs ...SegmentRef) {
	parent := pendingOutputScopeFromContext(ctx)
	if parent == nil {
		return
	}
	norm := canonicalSnapshotPath(dir)
	if parent.dir != "" && parent.dir != norm {
		return
	}
	for _, ref := range refs {
		if ref.Path == "" {
			continue
		}
		parent.EnsurePinned(ref.Path)
		if localScope != nil && localScope.WasCreated(ref.Path) {
			parent.RecordCreated(ref.Path)
		}
	}
	if localScope != nil {
		for _, createdRef := range localScope.CreatedRefs() {
			parent.EnsurePinned(createdRef.Path)
			parent.RecordCreated(createdRef.Path)
		}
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
	counts := s.pinCounts
	s.pinCounts = nil
	if len(counts) > 0 {
		pendingSnapshotOutputs.mu.Lock()
		if set := pendingSnapshotOutputs.byDir[s.dir]; set != nil {
			for p, c := range counts {
				if n := set[p]; n <= c {
					delete(set, p)
				} else {
					set[p] = n - c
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

// immutableInstallOutcome distinguishes newly created files from reused
// identical-byte files and tracks whether srcTmp was already moved or removed
// so failed-output cleanup reclaims ONLY newly created outputs and never leaks
// srcTmp on identical-byte reuse followed by a directory-sync failure.
type immutableInstallOutcome struct {
	Created     bool
	Reused      bool
	SrcConsumed bool
}

func (o immutableInstallOutcome) Installed() bool {
	return o.Created || o.Reused
}

// checkMissingReferencedPathLocked verifies under manifestPublicationMu that
// if a missing relPath is still referenced by the live production manifest
// (Segments or Retired) or any retained published generation, incoming
// (size, checksum) agrees with every referenced entry's metadata. Fails closed
// on metadata read errors.
func checkMissingReferencedPathLocked(dir, relPath string, size uint64, checksum string) error {
	checkManifest := func(m *Manifest) error {
		if m == nil {
			return nil
		}
		checkSlice := func(refs []SegmentRef) error {
			for _, existing := range refs {
				if existing.Path != relPath {
					continue
				}
				if existing.Size > 0 && size > 0 && existing.Size != size {
					return fmt.Errorf("snapshots: refusing to install missing referenced file %q with size %d (manifest expects %d)", relPath, size, existing.Size)
				}
				if existing.Checksum != "" && (checksum == "" || !strings.EqualFold(existing.Checksum, checksum)) {
					return fmt.Errorf("snapshots: refusing to install missing referenced file %q with checksum %s (manifest expects %s)", relPath, checksum, existing.Checksum)
				}
			}
			return nil
		}
		if err := checkSlice(m.Segments); err != nil {
			return err
		}
		return checkSlice(m.Retired)
	}
	if current, err := loadProductionManifestReadOnly(dir); err == nil {
		if err := checkManifest(current); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("snapshots: load production manifest before installing %q: %w", relPath, err)
	}
	published, err := LoadPublishedSnapshotManifests(dir)
	if err != nil {
		return fmt.Errorf("snapshots: load published manifests before installing %q: %w", relPath, err)
	}
	for _, generation := range published {
		if err := checkManifest(generation.Manifest); err != nil {
			return err
		}
	}
	return nil
}

// installImmutableSnapshotFile atomically installs srcTmp at dir/relPath under
// manifestPublicationMu without overwriting an existing immutable file owned by
// the live production manifest (active or retired), any published generation,
// a competing pendingOutputScope, or an active PinHistoryReadView reader.
// Differing-byte replacement acquires locks in strict canonical order
// (historyRetirement -> manifestPublicationMu -> ownerScope.mu -> pendingSnapshotOutputs.mu)
// and establishes root + published-manifest directory durability before trusting
// manifest omission. Identical-byte existing files are reused after removing
// srcTmp and re-syncing their directory ancestry.
func installImmutableSnapshotFile(dir, relPath, srcTmp string, size uint64, checksum string, ownerScope *pendingOutputScope) (immutableInstallOutcome, error) {
	if dir == "" || relPath == "" {
		return immutableInstallOutcome{}, errors.New("snapshots: empty snapshot output directory or relative path")
	}
	relPath = filepath.ToSlash(filepath.Clean(relPath))
	if filepath.IsAbs(relPath) || relPath == "." || hasParentDir(relPath) {
		return immutableInstallOutcome{}, fmt.Errorf("snapshots: invalid relative snapshot output path %q", relPath)
	}
	finalAbs := filepath.Join(dir, relPath)
	if err := os.MkdirAll(filepath.Dir(finalAbs), 0o755); err != nil {
		return immutableInstallOutcome{}, err
	}

	// Fast path (new file or identical-byte reuse): holds manifestPublicationMu
	// without touching historyReadLeaseGate. Falls back to the canonical
	// historyRetirement -> manifestPublicationMu path ONLY when an existing
	// regular file has differing bytes.
	needsDifferingReplace := false
	fastOutcome, fastErr := func() (immutableInstallOutcome, error) {
		manifestPublicationMu.Lock()
		defer manifestPublicationMu.Unlock()

		endInstall := beginPendingOutputInstall(dir, relPath)
		defer endInstall()

		if info, err := os.Lstat(finalAbs); err == nil {
			if !info.Mode().IsRegular() {
				return immutableInstallOutcome{}, fmt.Errorf("snapshots: refusing to overwrite non-regular snapshot destination %q", relPath)
			}
			existingSize, existingChecksum, metaErr := stateDomainChangeBinaryFileMetadata(finalAbs)
			if metaErr != nil {
				return immutableInstallOutcome{}, fmt.Errorf("snapshots: inspect existing snapshot file %q before install: %w", relPath, metaErr)
			}
			if checksum != "" && existingSize == size && strings.EqualFold(existingChecksum, checksum) {
				// Always remove owned srcTmp on identical-byte reuse before
				// syncing ancestry so sync failures never leak srcTmp.
				_ = os.Remove(srcTmp)
				if ownerScope != nil {
					ownerScope.EnsurePinned(relPath)
				}
				if err := syncSnapshotOutputDirWithSync(dir, finalAbs, nil); err != nil {
					return immutableInstallOutcome{Reused: true, SrcConsumed: true}, err
				}
				return immutableInstallOutcome{Reused: true, SrcConsumed: true}, nil
			}
			if isProtectedImmutablePathLocked(dir, relPath, ownerScope, 1) {
				return immutableInstallOutcome{}, fmt.Errorf("snapshots: refusing to overwrite immutable snapshot file %q with different bytes (existing size=%d checksum=%s, new size=%d checksum=%s)",
					relPath, existingSize, existingChecksum, size, checksum)
			}
			needsDifferingReplace = true
			return immutableInstallOutcome{}, nil
		} else if !os.IsNotExist(err) {
			return immutableInstallOutcome{}, err
		}
		if err := checkMissingReferencedPathLocked(dir, relPath, size, checksum); err != nil {
			return immutableInstallOutcome{}, err
		}
		if hook := testBeforeImmutableCompanionRenameHook; hook != nil {
			hook(dir, relPath)
		}
		if err := os.Rename(srcTmp, finalAbs); err != nil {
			return immutableInstallOutcome{}, err
		}
		if ownerScope != nil {
			ownerScope.EnsurePinned(relPath)
			ownerScope.RecordCreated(relPath)
		}
		if err := syncSnapshotOutputDirWithSync(dir, finalAbs, nil); err != nil {
			return immutableInstallOutcome{Created: true, SrcConsumed: true}, err
		}
		return immutableInstallOutcome{Created: true, SrcConsumed: true}, nil
	}()
	if !needsDifferingReplace {
		return fastOutcome, fastErr
	}

	// Differing-byte replacement path: acquire exclusive retirement admission
	// BEFORE manifestPublicationMu (strictly preserving historyRetirement ->
	// manifestPublicationMu) so active PinHistoryReadView readers are protected,
	// and confirm root + published-manifest durability before trusting omission.
	releaseRetirement, acquired := tryHistoryRetirement()
	if !acquired {
		return immutableInstallOutcome{}, fmt.Errorf("snapshots: refusing to replace differing snapshot file %q while history read lease is active", relPath)
	}
	defer releaseRetirement()

	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()

	endInstall := beginPendingOutputInstall(dir, relPath)
	defer endInstall()

	if err := syncSnapshotOutputDirWithSync(dir, filepath.Join(dir, ManifestFile), nil); err != nil {
		return immutableInstallOutcome{}, fmt.Errorf("snapshots: sync root directory before replacing differing file %q: %w", relPath, err)
	}
	if err := syncPublishedSnapshotManifestsDir(dir); err != nil {
		return immutableInstallOutcome{}, fmt.Errorf("snapshots: sync published manifests before replacing differing file %q: %w", relPath, err)
	}

	if info, err := os.Lstat(finalAbs); err == nil {
		if !info.Mode().IsRegular() {
			return immutableInstallOutcome{}, fmt.Errorf("snapshots: refusing to overwrite non-regular snapshot destination %q", relPath)
		}
		existingSize, existingChecksum, metaErr := stateDomainChangeBinaryFileMetadata(finalAbs)
		if metaErr != nil {
			return immutableInstallOutcome{}, fmt.Errorf("snapshots: inspect existing snapshot file %q before replace: %w", relPath, metaErr)
		}
		if checksum != "" && existingSize == size && strings.EqualFold(existingChecksum, checksum) {
			_ = os.Remove(srcTmp)
			if ownerScope != nil {
				ownerScope.EnsurePinned(relPath)
			}
			if err := syncSnapshotOutputDirWithSync(dir, finalAbs, nil); err != nil {
				return immutableInstallOutcome{Reused: true, SrcConsumed: true}, err
			}
			return immutableInstallOutcome{Reused: true, SrcConsumed: true}, nil
		}
		if isProtectedImmutablePathLocked(dir, relPath, ownerScope, 1) {
			return immutableInstallOutcome{}, fmt.Errorf("snapshots: refusing to overwrite immutable snapshot file %q with different bytes (existing size=%d checksum=%s, new size=%d checksum=%s)",
				relPath, existingSize, existingChecksum, size, checksum)
		}
	} else if os.IsNotExist(err) {
		if err := checkMissingReferencedPathLocked(dir, relPath, size, checksum); err != nil {
			return immutableInstallOutcome{}, err
		}
	} else {
		return immutableInstallOutcome{}, err
	}
	if hook := testBeforeImmutableCompanionRenameHook; hook != nil {
		hook(dir, relPath)
	}
	if err := os.Rename(srcTmp, finalAbs); err != nil {
		return immutableInstallOutcome{}, err
	}
	if ownerScope != nil {
		ownerScope.EnsurePinned(relPath)
		ownerScope.RecordCreated(relPath)
	}
	if err := syncSnapshotOutputDirWithSync(dir, finalAbs, nil); err != nil {
		return immutableInstallOutcome{Created: true, SrcConsumed: true}, err
	}
	return immutableInstallOutcome{Created: true, SrcConsumed: true}, nil
}

// checkImmutableDestinationAvailable verifies under manifestPublicationMu that
// an existing or missing destination at dir/relPath does not conflict with a
// protected live, retired, published, peer-pending, or pinned-reader immutable
// file before starting expensive remote download work. Returns
// alreadyPresent=true when an identical-byte file is already on disk and its
// directory ancestry is durably synced.
func checkImmutableDestinationAvailable(dir, relPath string, size uint64, checksum string, ownerScope *pendingOutputScope) (alreadyPresent bool, err error) {
	if dir == "" || relPath == "" {
		return false, errors.New("snapshots: empty snapshot destination")
	}
	relPath = filepath.ToSlash(filepath.Clean(relPath))
	if filepath.IsAbs(relPath) || relPath == "." || hasParentDir(relPath) {
		return false, fmt.Errorf("snapshots: invalid relative snapshot path %q", relPath)
	}
	finalAbs := filepath.Join(dir, relPath)
	needsDifferingCheck := false
	present, fastErr := func() (bool, error) {
		manifestPublicationMu.Lock()
		defer manifestPublicationMu.Unlock()

		endInstall := beginPendingOutputInstall(dir, relPath)
		defer endInstall()

		info, statErr := os.Lstat(finalAbs)
		if os.IsNotExist(statErr) {
			if err := checkMissingReferencedPathLocked(dir, relPath, size, checksum); err != nil {
				return false, err
			}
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
		needsDifferingCheck = true
		return false, nil
	}()
	if !needsDifferingCheck {
		return present, fastErr
	}
	// Differing existing file: verify no pinned history read lease is active and
	// root/published metadata are durable before permitting download & replace.
	releaseRetirement, acquired := tryHistoryRetirement()
	if !acquired {
		return false, fmt.Errorf("snapshots: refusing to replace differing snapshot file %q while history read lease is active", relPath)
	}
	defer releaseRetirement()
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()
	endInstall := beginPendingOutputInstall(dir, relPath)
	defer endInstall()
	if err := syncSnapshotOutputDirWithSync(dir, filepath.Join(dir, ManifestFile), nil); err != nil {
		return false, fmt.Errorf("snapshots: sync root directory before checking differing destination %q: %w", relPath, err)
	}
	if err := syncPublishedSnapshotManifestsDir(dir); err != nil {
		return false, fmt.Errorf("snapshots: sync published manifests before checking differing destination %q: %w", relPath, err)
	}
	info, statErr := os.Lstat(finalAbs)
	if os.IsNotExist(statErr) {
		if err := checkMissingReferencedPathLocked(dir, relPath, size, checksum); err != nil {
			return false, err
		}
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
	if dir == "" {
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
