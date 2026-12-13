package snapshots

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

type immutableFileIdentity struct {
	size     uint64
	checksum string
}

func normalizeImmutableIdentity(size uint64, checksum string) immutableFileIdentity {
	return immutableFileIdentity{
		size:     size,
		checksum: strings.ToLower(strings.TrimSpace(checksum)),
	}
}

// pendingSnapshotOutputs coordinates in-flight deterministic immutable outputs
// between finalization (os.Rename) and manifest publication or abandonment so
// concurrent retired-file pruning, compaction cleanup, or a cancelled peer
// builder cannot unlink a deterministic path before publication.
//
// Lock ordering (strictly leaf below manifestPublicationMu):
//
//	binding.mu -> historyRetirement -> manifestPublicationMu -> pendingOutputScope.mu -> pendingSnapshotOutputs.mu
var pendingSnapshotOutputs struct {
	mu           sync.Mutex
	cond         *sync.Cond
	byDir        map[string]map[string]int
	pinIdents    map[string]map[string]map[immutableFileIdentity]int
	verifiedStat map[string]map[string]map[immutableFileIdentity]os.FileInfo
	activeBuild  map[string]int
	deleting     map[string]map[string]int
}

const maxVerifiedStatPathsPerDir = 8192

func pendingOutputPathKey(canonRoot, relPath string) string {
	normRel := filepath.ToSlash(filepath.Clean(relPath))
	if canonRoot == "" || normRel == "" || normRel == "." {
		return normRel
	}
	return canonicalSnapshotPath(filepath.Join(canonRoot, filepath.FromSlash(normRel)))
}

func recordVerifiedSnapshotFileStat(dir, relPath string, size uint64, checksum string, info os.FileInfo) {
	if dir == "" || relPath == "" || info == nil || !info.Mode().IsRegular() {
		return
	}
	id := normalizeImmutableIdentity(size, checksum)
	if id.checksum == "" {
		return
	}
	norm := normalizeImmutableReadCacheDir(dir)
	if norm == "" {
		return
	}
	pathKey := pendingOutputPathKey(norm, relPath)
	pendingSnapshotOutputs.mu.Lock()
	if pendingSnapshotOutputs.verifiedStat == nil {
		pendingSnapshotOutputs.verifiedStat = make(map[string]map[string]map[immutableFileIdentity]os.FileInfo)
	}
	byPath := pendingSnapshotOutputs.verifiedStat[norm]
	if byPath == nil {
		byPath = make(map[string]map[immutableFileIdentity]os.FileInfo)
		pendingSnapshotOutputs.verifiedStat[norm] = byPath
	} else if len(byPath) >= maxVerifiedStatPathsPerDir {
		if _, exists := byPath[pathKey]; !exists {
			byPath = make(map[string]map[immutableFileIdentity]os.FileInfo)
			pendingSnapshotOutputs.verifiedStat[norm] = byPath
		}
	}
	byPath[pathKey] = map[immutableFileIdentity]os.FileInfo{id: info}
	pendingSnapshotOutputs.mu.Unlock()
}

func lookupVerifiedSnapshotFileStat(dir, relPath string, size uint64, checksum string) os.FileInfo {
	id := normalizeImmutableIdentity(size, checksum)
	if dir == "" || relPath == "" || id.checksum == "" {
		return nil
	}
	norm := normalizeImmutableReadCacheDir(dir)
	if norm == "" {
		return nil
	}
	pathKey := pendingOutputPathKey(norm, relPath)
	pendingSnapshotOutputs.mu.Lock()
	var info os.FileInfo
	if byPath := pendingSnapshotOutputs.verifiedStat[norm]; byPath != nil {
		if byID := byPath[pathKey]; byID != nil {
			info = byID[id]
		}
	}
	pendingSnapshotOutputs.mu.Unlock()
	return info
}

func invalidateVerifiedSnapshotFileStat(dir, relPath string) {
	if dir == "" || relPath == "" {
		return
	}
	norm := normalizeImmutableReadCacheDir(dir)
	if norm == "" {
		return
	}
	pathKey := pendingOutputPathKey(norm, relPath)
	pendingSnapshotOutputs.mu.Lock()
	if byPath := pendingSnapshotOutputs.verifiedStat[norm]; byPath != nil {
		delete(byPath, pathKey)
		if len(byPath) == 0 {
			delete(pendingSnapshotOutputs.verifiedStat, norm)
		}
	}
	pendingSnapshotOutputs.mu.Unlock()
}

func pendingSnapshotOutputsCondLocked() *sync.Cond {
	if pendingSnapshotOutputs.cond == nil {
		pendingSnapshotOutputs.cond = sync.NewCond(&pendingSnapshotOutputs.mu)
	}
	return pendingSnapshotOutputs.cond
}

// resolveSnapshotPathStrict resolves path to a clean absolute physical path.
// It fails closed on dangling symlinks, non-directory ancestors, and any
// non-ENOENT EvalSymlinks/Lstat error so callers never fall back to divergent
// registry or lock keys.
func resolveSnapshotPathStrict(path string, requireDir bool) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", errors.New("snapshots: empty snapshot path")
	}
	abs, err := filepath.Abs(filepath.Clean(path))
	if err != nil {
		return "", fmt.Errorf("snapshots: resolve absolute path %q: %w", path, err)
	}
	abs = filepath.Clean(abs)
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		resolved = filepath.Clean(resolved)
		if requireDir {
			info, statErr := os.Stat(resolved)
			if statErr != nil {
				return "", fmt.Errorf("snapshots: stat snapshot root %q: %w", path, statErr)
			}
			if !info.IsDir() {
				return "", fmt.Errorf("snapshots: snapshot root %q is not a directory", path)
			}
		}
		return resolved, nil
	} else if !os.IsNotExist(err) {
		return "", fmt.Errorf("snapshots: resolve snapshot path %q: %w", path, err)
	}
	var tail []string
	cur := abs
	for {
		_, lstatErr := os.Lstat(cur)
		if lstatErr == nil {
			resolved, evalErr := filepath.EvalSymlinks(cur)
			if evalErr != nil {
				return "", fmt.Errorf("snapshots: refusing dangling or unresolvable symlink %q in snapshot path %q: %w", cur, path, evalErr)
			}
			resolved = filepath.Clean(resolved)
			if requireDir || len(tail) > 0 {
				info, statErr := os.Stat(resolved)
				if statErr != nil {
					return "", fmt.Errorf("snapshots: stat snapshot ancestor %q: %w", cur, statErr)
				}
				if !info.IsDir() {
					return "", fmt.Errorf("snapshots: snapshot path ancestor %q is not a directory", cur)
				}
			}
			parts := make([]string, 0, 1+len(tail))
			parts = append(parts, resolved)
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Clean(filepath.Join(parts...)), nil
		}
		if !os.IsNotExist(lstatErr) {
			return "", fmt.Errorf("snapshots: inspect snapshot path %q: %w", cur, lstatErr)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", fmt.Errorf("snapshots: cannot resolve snapshot path %q", path)
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

func resolveSnapshotRootStrict(dir string) (string, error) {
	return resolveSnapshotPathStrict(dir, true)
}

// validateNoSymlinkRelativePath validates that relPath is a clean relative path
// under canonRoot and walks every existing path component underneath canonRoot
// with os.Lstat. It rejects dangling symlinks, leaf symlinks, non-directory
// intermediate components, and intra-root directory symlink aliases (such as
// dir/alternate -> dir/latest or dir/loop -> dir). External tiered-storage
// directory symlinks (such as dir/history -> /mnt/hdd/cold-history, resolving
// outside canonRoot) are permitted and resolved consistently through physical
// path keys across pending outputs, fetch locks, and manifest protection.
func validateNoSymlinkRelativePath(canonRoot, relPath string) (string, string, error) {
	if canonRoot == "" || relPath == "" {
		return "", "", errors.New("snapshots: empty snapshot root or relative path")
	}
	if strings.ContainsRune(relPath, '\x00') {
		return "", "", fmt.Errorf("snapshots: invalid relative snapshot path %q", relPath)
	}
	normRel := filepath.ToSlash(filepath.Clean(relPath))
	if normRel == "" || normRel == "." || filepath.IsAbs(normRel) || strings.HasPrefix(normRel, "/") || hasParentDir(normRel) {
		return "", "", fmt.Errorf("snapshots: invalid relative snapshot path %q", relPath)
	}
	if rootInfo, err := os.Lstat(canonRoot); err == nil {
		if rootInfo.Mode()&os.ModeSymlink != 0 || !rootInfo.IsDir() {
			return "", "", fmt.Errorf("snapshots: snapshot root %q is not a physical directory", canonRoot)
		}
	} else if !os.IsNotExist(err) {
		return "", "", fmt.Errorf("snapshots: inspect snapshot root %q: %w", canonRoot, err)
	}
	parts := strings.Split(normRel, "/")
	cur := canonRoot
	for i, part := range parts {
		if part == "" || part == "." || part == ".." {
			return "", "", fmt.Errorf("snapshots: invalid relative snapshot path %q", relPath)
		}
		cur = filepath.Join(cur, part)
		info, err := os.Lstat(cur)
		if os.IsNotExist(err) {
			break
		}
		if err != nil {
			return "", "", fmt.Errorf("snapshots: inspect snapshot path component %q: %w", filepath.ToSlash(strings.Join(parts[:i+1], "/")), err)
		}
		isLeaf := i == len(parts)-1
		if info.Mode()&os.ModeSymlink != 0 {
			if isLeaf {
				return "", "", fmt.Errorf("snapshots: refusing symlink leaf component %q in snapshot path %q", filepath.ToSlash(strings.Join(parts[:i+1], "/")), normRel)
			}
			resolvedDir, evalErr := filepath.EvalSymlinks(cur)
			if evalErr != nil {
				return "", "", fmt.Errorf("snapshots: refusing dangling or unresolvable symlink component %q in snapshot path %q: %w", filepath.ToSlash(strings.Join(parts[:i+1], "/")), normRel, evalErr)
			}
			resolvedDir = filepath.Clean(resolvedDir)
			targetInfo, statErr := os.Stat(resolvedDir)
			if statErr != nil || !targetInfo.IsDir() {
				return "", "", fmt.Errorf("snapshots: symlink component %q in snapshot path %q does not target a directory", filepath.ToSlash(strings.Join(parts[:i+1], "/")), normRel)
			}
			relToRoot, relErr := filepath.Rel(canonRoot, resolvedDir)
			if relErr == nil && relToRoot != ".." && !strings.HasPrefix(relToRoot, ".."+string(filepath.Separator)) {
				return "", "", fmt.Errorf("snapshots: refusing intra-root symlink alias component %q in snapshot path %q", filepath.ToSlash(strings.Join(parts[:i+1], "/")), normRel)
			}
			cur = resolvedDir
			continue
		}
		if !isLeaf && !info.IsDir() {
			return "", "", fmt.Errorf("snapshots: non-directory component %q in snapshot path %q", filepath.ToSlash(strings.Join(parts[:i+1], "/")), normRel)
		}
	}
	finalAbs := filepath.Join(canonRoot, filepath.FromSlash(normRel))
	relCheck, err := filepath.Rel(canonRoot, finalAbs)
	if err != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) || filepath.ToSlash(relCheck) != normRel {
		return "", "", fmt.Errorf("snapshots: snapshot path %q escapes root %q", relPath, canonRoot)
	}
	if _, strictErr := resolveSnapshotPathStrict(finalAbs, false); strictErr != nil {
		return "", "", strictErr
	}
	return normRel, finalAbs, nil
}

// canonicalSnapshotPath resolves path to a clean absolute physical path,
// evaluating directory symlinks along the longest existing ancestor and
// re-joining any not-yet-created suffix components. Used consistently across
// pending output scopes, cache registries, fetch destination locks, and
// history staging bindings so symlink aliases share identical coordination keys.
func canonicalSnapshotPath(path string) string {
	if resolved, err := resolveSnapshotPathStrict(path, false); err == nil {
		return resolved
	}
	if path == "" {
		return ""
	}
	abs := filepath.Clean(path)
	if a, err := filepath.Abs(abs); err == nil {
		abs = filepath.Clean(a)
	}
	return abs
}

type pendingOutputScopeKey struct{}

type pendingOutputScope struct {
	dir string

	mu        sync.Mutex
	pinCounts map[string]int
	pinIdents map[string]map[immutableFileIdentity]int
	created   map[string]immutableFileIdentity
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
	byPath := make(map[string]SegmentRef, len(refs))
	order := make([]string, 0, len(refs))
	for _, ref := range refs {
		if ref.Path == "" {
			continue
		}
		if existing, dup := byPath[ref.Path]; dup {
			if existing.Checksum == "" && ref.Checksum != "" {
				byPath[ref.Path] = ref
			}
			continue
		}
		byPath[ref.Path] = ref
		order = append(order, ref.Path)
	}
	for _, p := range order {
		removeUnreferencedBuiltRoutingFile(dir, manifest, byPath[p])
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

func addPendingPinIdentLocked(dir, relPath string, id immutableFileIdentity) {
	if pendingSnapshotOutputs.byDir == nil {
		pendingSnapshotOutputs.byDir = make(map[string]map[string]int)
	}
	set := pendingSnapshotOutputs.byDir[dir]
	if set == nil {
		set = make(map[string]int)
		pendingSnapshotOutputs.byDir[dir] = set
	}
	set[relPath]++
	if pendingSnapshotOutputs.pinIdents == nil {
		pendingSnapshotOutputs.pinIdents = make(map[string]map[string]map[immutableFileIdentity]int)
	}
	byPath := pendingSnapshotOutputs.pinIdents[dir]
	if byPath == nil {
		byPath = make(map[string]map[immutableFileIdentity]int)
		pendingSnapshotOutputs.pinIdents[dir] = byPath
	}
	byID := byPath[relPath]
	if byID == nil {
		byID = make(map[immutableFileIdentity]int)
		byPath[relPath] = byID
	}
	byID[id]++
}

func subPendingPinIdentLocked(dir, relPath string, id immutableFileIdentity, count int) {
	if count <= 0 {
		return
	}
	if byPath := pendingSnapshotOutputs.pinIdents[dir]; byPath != nil {
		if byID := byPath[relPath]; byID != nil {
			if n := byID[id]; n <= count {
				delete(byID, id)
			} else {
				byID[id] = n - count
			}
			if len(byID) == 0 {
				delete(byPath, relPath)
			}
		}
		if len(byPath) == 0 {
			delete(pendingSnapshotOutputs.pinIdents, dir)
		}
	}
}

func (s *pendingOutputScope) Pin(relPath string) {
	s.PinWithIdentity(relPath, 0, "")
}

func (s *pendingOutputScope) PinWithIdentity(relPath string, size uint64, checksum string) {
	if s == nil || s.dir == "" || relPath == "" {
		return
	}
	pathKey := pendingOutputPathKey(s.dir, relPath)
	id := normalizeImmutableIdentity(size, checksum)
	for {
		s.mu.Lock()
		if s.released {
			s.mu.Unlock()
			return
		}
		pendingSnapshotOutputs.mu.Lock()
		if pendingSnapshotOutputs.deleting[s.dir][pathKey] == 0 {
			addPendingPinIdentLocked(s.dir, pathKey, id)
			if s.pinCounts == nil {
				s.pinCounts = make(map[string]int)
			}
			s.pinCounts[pathKey]++
			if s.pinIdents == nil {
				s.pinIdents = make(map[string]map[immutableFileIdentity]int)
			}
			byID := s.pinIdents[pathKey]
			if byID == nil {
				byID = make(map[immutableFileIdentity]int)
				s.pinIdents[pathKey] = byID
			}
			byID[id]++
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

func (s *pendingOutputScope) pinCountLocked(pathKey string) int {
	if s == nil || pathKey == "" {
		return 0
	}
	return s.pinCounts[pathKey]
}

func (s *pendingOutputScope) EnsurePinned(relPath string) {
	s.EnsurePinnedWithIdentity(relPath, 0, "")
}

func (s *pendingOutputScope) EnsurePinnedWithIdentity(relPath string, size uint64, checksum string) {
	if s == nil || s.dir == "" || relPath == "" {
		return
	}
	pathKey := pendingOutputPathKey(s.dir, relPath)
	id := normalizeImmutableIdentity(size, checksum)
	for {
		s.mu.Lock()
		if s.released {
			s.mu.Unlock()
			return
		}
		if s.pinCountLocked(pathKey) > 0 {
			if id.checksum == "" || s.pinIdents[pathKey][id] > 0 {
				s.mu.Unlock()
				return
			}
			// Upgrade an anonymous pin held by this scope to an authenticated
			// identity pin when the exact (size, checksum) becomes known.
			pendingSnapshotOutputs.mu.Lock()
			if pendingSnapshotOutputs.deleting[s.dir][pathKey] == 0 {
				var anon immutableFileIdentity
				if s.pinIdents[pathKey][anon] > 0 {
					s.pinIdents[pathKey][anon]--
					if s.pinIdents[pathKey][anon] == 0 {
						delete(s.pinIdents[pathKey], anon)
					}
					s.pinIdents[pathKey][id]++
					subPendingPinIdentLocked(s.dir, pathKey, anon, 1)
					if pendingSnapshotOutputs.pinIdents == nil {
						pendingSnapshotOutputs.pinIdents = make(map[string]map[string]map[immutableFileIdentity]int)
					}
					byPath := pendingSnapshotOutputs.pinIdents[s.dir]
					if byPath == nil {
						byPath = make(map[string]map[immutableFileIdentity]int)
						pendingSnapshotOutputs.pinIdents[s.dir] = byPath
					}
					byID := byPath[pathKey]
					if byID == nil {
						byID = make(map[immutableFileIdentity]int)
						byPath[pathKey] = byID
					}
					byID[id]++
				} else {
					addPendingPinIdentLocked(s.dir, pathKey, id)
					s.pinCounts[pathKey]++
					if s.pinIdents[pathKey] == nil {
						s.pinIdents[pathKey] = make(map[immutableFileIdentity]int)
					}
					s.pinIdents[pathKey][id]++
				}
				pendingSnapshotOutputs.mu.Unlock()
				s.mu.Unlock()
				return
			}
			s.mu.Unlock()
			pendingSnapshotOutputsCondLocked().Wait()
			pendingSnapshotOutputs.mu.Unlock()
			continue
		}
		pendingSnapshotOutputs.mu.Lock()
		if pendingSnapshotOutputs.deleting[s.dir][pathKey] == 0 {
			addPendingPinIdentLocked(s.dir, pathKey, id)
			if s.pinCounts == nil {
				s.pinCounts = make(map[string]int)
			}
			s.pinCounts[pathKey]++
			if s.pinIdents == nil {
				s.pinIdents = make(map[string]map[immutableFileIdentity]int)
			}
			byID := s.pinIdents[pathKey]
			if byID == nil {
				byID = make(map[immutableFileIdentity]int)
				s.pinIdents[pathKey] = byID
			}
			byID[id]++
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
	s.RecordCreatedWithIdentity(relPath, 0, "")
}

func (s *pendingOutputScope) RecordCreatedWithIdentity(relPath string, size uint64, checksum string) {
	if s == nil || relPath == "" {
		return
	}
	relPath = filepath.ToSlash(filepath.Clean(relPath))
	id := normalizeImmutableIdentity(size, checksum)
	s.mu.Lock()
	if !s.released {
		if s.created == nil {
			s.created = make(map[string]immutableFileIdentity)
		}
		existing, exists := s.created[relPath]
		if !exists || (existing.checksum == "" && id.checksum != "") || id.checksum != "" {
			s.created[relPath] = id
		}
	}
	s.mu.Unlock()
}

// CreatedRefs returns SegmentRefs (including authenticated size/checksum
// identity when recorded) for every path newly created within s.
func (s *pendingOutputScope) CreatedRefs() []SegmentRef {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	out := make([]SegmentRef, 0, len(s.created))
	for p, id := range s.created {
		out = append(out, SegmentRef{
			Path:     p,
			Size:     id.size,
			Checksum: id.checksum,
		})
	}
	s.mu.Unlock()
	return out
}

// WasCreated reports whether relPath was newly created within s.
func (s *pendingOutputScope) WasCreated(relPath string) bool {
	if s == nil || relPath == "" {
		return false
	}
	relPath = filepath.ToSlash(filepath.Clean(relPath))
	s.mu.Lock()
	_, ok := s.created[relPath]
	s.mu.Unlock()
	return ok
}

func (s *pendingOutputScope) createdIdentity(relPath string) (immutableFileIdentity, bool) {
	if s == nil || relPath == "" {
		return immutableFileIdentity{}, false
	}
	relPath = filepath.ToSlash(filepath.Clean(relPath))
	s.mu.Lock()
	id, ok := s.created[relPath]
	s.mu.Unlock()
	return id, ok
}

// handoffPendingOutputsToContext transfers both pending pins and newly-created
// provenance (including authenticated file identities) from localScope into
// any enclosing parent scope in ctx before localScope releases, maintaining
// zero-gap ownership and creation provenance.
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
		parent.EnsurePinnedWithIdentity(ref.Path, ref.Size, ref.Checksum)
		if localScope != nil {
			if id, ok := localScope.createdIdentity(ref.Path); ok {
				size, checksum := id.size, id.checksum
				if checksum == "" && ref.Checksum != "" {
					size, checksum = ref.Size, ref.Checksum
				}
				parent.RecordCreatedWithIdentity(ref.Path, size, checksum)
			}
		}
	}
	if localScope != nil {
		for _, createdRef := range localScope.CreatedRefs() {
			parent.EnsurePinnedWithIdentity(createdRef.Path, createdRef.Size, createdRef.Checksum)
			parent.RecordCreatedWithIdentity(createdRef.Path, createdRef.Size, createdRef.Checksum)
		}
	}
}

func (s *pendingOutputScope) PinRefs(refs ...SegmentRef) {
	if s == nil {
		return
	}
	for _, ref := range refs {
		if ref.Path != "" {
			s.PinWithIdentity(ref.Path, ref.Size, ref.Checksum)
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
	idents := s.pinIdents
	s.pinCounts = nil
	s.pinIdents = nil
	if len(counts) > 0 || len(idents) > 0 {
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
		for p, byID := range idents {
			for id, c := range byID {
				subPendingPinIdentLocked(s.dir, p, id, c)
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
	pathKey := pendingOutputPathKey(norm, relPath)
	pendingSnapshotOutputs.mu.Lock()
	if pendingSnapshotOutputs.activeBuild[norm] > 0 || pendingSnapshotOutputs.byDir[norm][pathKey] > 0 {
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
	set[pathKey]++
	if byPath := pendingSnapshotOutputs.verifiedStat[norm]; byPath != nil {
		delete(byPath, pathKey)
		if len(byPath) == 0 {
			delete(pendingSnapshotOutputs.verifiedStat, norm)
		}
	}
	pendingSnapshotOutputs.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			pendingSnapshotOutputs.mu.Lock()
			if dset := pendingSnapshotOutputs.deleting[norm]; dset != nil {
				if n := dset[pathKey]; n <= 1 {
					delete(dset, pathKey)
				} else {
					dset[pathKey] = n - 1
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
	pathKey := pendingOutputPathKey(norm, relPath)
	pendingSnapshotOutputs.mu.Lock()
	pinned := pendingSnapshotOutputs.activeBuild[norm] > 0 || pendingSnapshotOutputs.byDir[norm][pathKey] > 0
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
	pathKey := pendingOutputPathKey(norm, relPath)
	pendingSnapshotOutputs.mu.Lock()
	for pendingSnapshotOutputs.deleting[norm][pathKey] > 0 {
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
	set[pathKey]++
	pendingSnapshotOutputs.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			pendingSnapshotOutputs.mu.Lock()
			if set := pendingSnapshotOutputs.byDir[norm]; set != nil {
				if n := set[pathKey]; n <= 1 {
					delete(set, pathKey)
				} else {
					set[pathKey] = n - 1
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
	pathKey := pendingOutputPathKey(norm, relPath)
	ownPins := extraOwnPins
	if ownerScope != nil && (ownerScope.dir == "" || ownerScope.dir == norm) {
		ownerScope.mu.Lock()
		if !ownerScope.released {
			ownPins += ownerScope.pinCountLocked(pathKey)
		}
		pendingSnapshotOutputs.mu.Lock()
		total := pendingSnapshotOutputs.byDir[norm][pathKey]
		pendingSnapshotOutputs.mu.Unlock()
		ownerScope.mu.Unlock()
		return total > ownPins
	}
	pendingSnapshotOutputs.mu.Lock()
	total := pendingSnapshotOutputs.byDir[norm][pathKey]
	pendingSnapshotOutputs.mu.Unlock()
	return total > ownPins
}

// checkCompetingPendingPinForMissingLocked checks under manifestPublicationMu
// whether any competing pendingOutputScope currently pins relPath in dir. If
// competing pins exist, installation into a missing destination is allowed ONLY
// when every competing pin carries an explicit authenticated checksum matching
// (size, checksum); anonymous or conflicting competing pins fail closed.
func checkCompetingPendingPinForMissingLocked(dir, relPath string, size uint64, checksum string, ownerScope *pendingOutputScope, extraOwnPins int) error {
	norm := normalizeImmutableReadCacheDir(dir)
	if norm == "" || relPath == "" {
		return nil
	}
	pathKey := pendingOutputPathKey(norm, relPath)
	wantID := normalizeImmutableIdentity(size, checksum)
	ownTotal := extraOwnPins
	ownMatching := 0

	var total int
	var totalMatching int
	if ownerScope != nil && (ownerScope.dir == "" || ownerScope.dir == norm) {
		ownerScope.mu.Lock()
		if !ownerScope.released {
			ownTotal += ownerScope.pinCountLocked(pathKey)
			if wantID.checksum != "" {
				ownMatching = ownerScope.pinIdents[pathKey][wantID]
			}
		}
		pendingSnapshotOutputs.mu.Lock()
		total = pendingSnapshotOutputs.byDir[norm][pathKey]
		if wantID.checksum != "" {
			totalMatching = pendingSnapshotOutputs.pinIdents[norm][pathKey][wantID]
		}
		pendingSnapshotOutputs.mu.Unlock()
		ownerScope.mu.Unlock()
	} else {
		pendingSnapshotOutputs.mu.Lock()
		total = pendingSnapshotOutputs.byDir[norm][pathKey]
		if wantID.checksum != "" {
			totalMatching = pendingSnapshotOutputs.pinIdents[norm][pathKey][wantID]
		}
		pendingSnapshotOutputs.mu.Unlock()
	}

	competingTotal := total - ownTotal
	if competingTotal <= 0 {
		return nil
	}
	competingMatching := totalMatching - ownMatching
	if wantID.checksum != "" && competingMatching == competingTotal {
		return nil
	}
	return fmt.Errorf("snapshots: refusing to install missing pending-pinned snapshot file %q (size=%d checksum=%s conflicts with competing pending owner)",
		relPath, size, checksum)
}

type cachedPublishedManifestStamp struct {
	name    string
	info    os.FileInfo
	size    int64
	modUnix int64
}

type protectedManifestDirIndex struct {
	prodManifest *Manifest
	prodByPath   map[string][]SegmentRef
	prodByPhys   map[string][]SegmentRef

	pubValid  bool
	pubEpoch  uint64
	pubStamps []cachedPublishedManifestStamp
	pubByPath map[string][]SegmentRef
	pubByPhys map[string][]SegmentRef
}

const maxProtectedManifestIndexDirs = 64

var (
	publishedManifestCacheEpoch        atomic.Uint64
	protectedManifestCachePublishedOps atomic.Uint64
	protectedManifestPathCache         = struct {
		byDir map[string]*protectedManifestDirIndex
	}{}
)

func invalidatePublishedManifestPathCache() {
	publishedManifestCacheEpoch.Add(1)
}

func resolveRefPhysicalPathCached(canonRoot, relPath string, dirCache map[string]string) string {
	normRel := filepath.ToSlash(filepath.Clean(relPath))
	dirPart := filepath.Dir(filepath.FromSlash(normRel))
	basePart := filepath.Base(filepath.FromSlash(normRel))
	resolvedDir, ok := dirCache[dirPart]
	if !ok {
		absDir := canonRoot
		if dirPart != "." && dirPart != "" {
			absDir = filepath.Join(canonRoot, dirPart)
		}
		resolvedDir = canonicalSnapshotPath(absDir)
		dirCache[dirPart] = resolvedDir
	}
	return filepath.Clean(filepath.Join(resolvedDir, basePart))
}

func indexManifestRefsByPath(canonRoot string, m *Manifest) (map[string][]SegmentRef, map[string][]SegmentRef) {
	if m == nil || (len(m.Segments) == 0 && len(m.Retired) == 0) {
		return nil, nil
	}
	byPath := make(map[string][]SegmentRef, len(m.Segments)+len(m.Retired))
	byPhys := make(map[string][]SegmentRef, len(m.Segments)+len(m.Retired))
	dirCache := make(map[string]string, 8)
	addRef := func(ref SegmentRef) {
		if ref.Path == "" {
			return
		}
		byPath[ref.Path] = append(byPath[ref.Path], ref)
		phys := resolveRefPhysicalPathCached(canonRoot, ref.Path, dirCache)
		byPhys[phys] = append(byPhys[phys], ref)
	}
	for _, ref := range m.Segments {
		addRef(ref)
	}
	for _, ref := range m.Retired {
		addRef(ref)
	}
	return byPath, byPhys
}

func snapshotPublishedManifestStamps(dir string) ([]cachedPublishedManifestStamp, bool, error) {
	root := filepath.Join(dir, SnapshotPublishedDir)
	entries, err := os.ReadDir(root)
	if os.IsNotExist(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	stamps := make([]cachedPublishedManifestStamp, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), "manifest-") || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		info, statErr := os.Lstat(filepath.Join(root, entry.Name()))
		if statErr != nil {
			return nil, false, statErr
		}
		stamps = append(stamps, cachedPublishedManifestStamp{
			name:    entry.Name(),
			info:    info,
			size:    info.Size(),
			modUnix: info.ModTime().UnixNano(),
		})
	}
	sort.Slice(stamps, func(i, j int) bool { return stamps[i].name < stamps[j].name })
	return stamps, true, nil
}

func publishedManifestStampsMatch(a, b []cachedPublishedManifestStamp) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].name != b[i].name || a[i].size != b[i].size || a[i].modUnix != b[i].modUnix ||
			!a[i].info.Mode().IsRegular() || !b[i].info.Mode().IsRegular() || !os.SameFile(a[i].info, b[i].info) {
			return false
		}
	}
	return true
}

// lookupProtectedPathRefsLocked returns (under manifestPublicationMu) every
// SegmentRef matching relPath across the live production manifest (Segments +
// Retired) and all retained published generations. It maintains a per-directory
// path-to-identity index keyed on the authenticated read-only production
// manifest pointer and the immutable published-manifest directory listing +
// publication/prune epoch so fresh installs run in O(1) without repeated O(M)
// scans or JSON decodes. Destructive / differing-replacement callers pass
// forceRefreshPublished=true to re-authenticate published manifests from disk.
func lookupProtectedPathRefsLocked(canonRoot, relPath string, forceRefreshPublished bool) ([]SegmentRef, error) {
	if protectedManifestPathCache.byDir == nil {
		protectedManifestPathCache.byDir = make(map[string]*protectedManifestDirIndex)
	}
	entry := protectedManifestPathCache.byDir[canonRoot]
	if entry == nil {
		if len(protectedManifestPathCache.byDir) >= maxProtectedManifestIndexDirs {
			protectedManifestPathCache.byDir = make(map[string]*protectedManifestDirIndex)
		}
		entry = &protectedManifestDirIndex{}
		protectedManifestPathCache.byDir[canonRoot] = entry
	}

	// Production manifest: loadProductionManifestReadOnly authenticates the
	// current manifest.json bytes and returns the exact cached *Manifest
	// pointer on hits, allowing O(1) path lookup without scanning M refs.
	current, err := loadProductionManifestReadOnly(canonRoot)
	if err != nil {
		if os.IsNotExist(err) {
			entry.prodManifest = nil
			entry.prodByPath = nil
			entry.prodByPhys = nil
		} else {
			return nil, fmt.Errorf("snapshots: load production manifest before inspecting %q: %w", relPath, err)
		}
	} else if entry.prodManifest != current {
		entry.prodManifest = current
		entry.prodByPath, entry.prodByPhys = indexManifestRefsByPath(canonRoot, current)
	}

	// Published manifests: content-addressed immutable files under
	// published/manifests. Re-authenticate whenever epoch advanced, the
	// directory listing/stat changed, or caller requires fresh authentication.
	curPubEpoch := publishedManifestCacheEpoch.Load()
	stamps, _, stampErr := snapshotPublishedManifestStamps(canonRoot)
	if stampErr != nil {
		entry.pubValid = false
		return nil, fmt.Errorf("snapshots: inspect published manifests before inspecting %q: %w", relPath, stampErr)
	}
	if forceRefreshPublished || !entry.pubValid || entry.pubEpoch != curPubEpoch || !publishedManifestStampsMatch(entry.pubStamps, stamps) {
		protectedManifestCachePublishedOps.Add(1)
		published, pubErr := LoadPublishedSnapshotManifests(canonRoot)
		if pubErr != nil {
			entry.pubValid = false
			return nil, fmt.Errorf("snapshots: load published manifests before inspecting %q: %w", relPath, pubErr)
		}
		var pubByPath map[string][]SegmentRef
		var pubByPhys map[string][]SegmentRef
		if len(published) > 0 {
			pubByPath = make(map[string][]SegmentRef)
			pubByPhys = make(map[string][]SegmentRef)
			dirCache := make(map[string]string, 8)
			addPubRef := func(ref SegmentRef) {
				if ref.Path == "" {
					return
				}
				pubByPath[ref.Path] = append(pubByPath[ref.Path], ref)
				phys := resolveRefPhysicalPathCached(canonRoot, ref.Path, dirCache)
				pubByPhys[phys] = append(pubByPhys[phys], ref)
			}
			for _, generation := range published {
				if generation.Manifest == nil {
					continue
				}
				for _, ref := range generation.Manifest.Segments {
					addPubRef(ref)
				}
				for _, ref := range generation.Manifest.Retired {
					addPubRef(ref)
				}
			}
		}
		entry.pubValid = true
		entry.pubEpoch = curPubEpoch
		entry.pubStamps = stamps
		entry.pubByPath = pubByPath
		entry.pubByPhys = pubByPhys
	}

	physKey := pendingOutputPathKey(canonRoot, relPath)
	prodMatches := entry.prodByPath[relPath]
	if len(prodMatches) == 0 {
		prodMatches = entry.prodByPhys[physKey]
	}
	pubMatches := entry.pubByPath[relPath]
	if len(pubMatches) == 0 {
		pubMatches = entry.pubByPhys[physKey]
	}
	if len(prodMatches) == 0 && len(pubMatches) == 0 {
		return nil, nil
	}
	out := make([]SegmentRef, 0, len(prodMatches)+len(pubMatches))
	out = append(out, prodMatches...)
	out = append(out, pubMatches...)
	return out, nil
}

// isProtectedImmutablePathLocked reports (under manifestPublicationMu) whether
// relPath is referenced by the live production manifest (Segments or Retired),
// any retained published snapshot generation, or a competing pendingOutputScope.
// Fails closed on metadata read errors.
func isProtectedImmutablePathLocked(canonRoot, relPath string, ownerScope *pendingOutputScope, extraOwnPins int, forceRefreshPublished bool) bool {
	refs, err := lookupProtectedPathRefsLocked(canonRoot, relPath, forceRefreshPublished)
	if err != nil || len(refs) > 0 {
		return true
	}
	return hasCompetingPendingPin(canonRoot, relPath, ownerScope, extraOwnPins)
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
// (Segments or Retired), any retained published generation, or a competing
// pendingOutputScope, incoming (size, checksum) strictly matches every
// authenticated identity. Checksum-less referenced manifest entries and
// anonymous/mismatched competing pending pins fail closed.
func checkMissingReferencedPathLocked(canonRoot, relPath string, size uint64, checksum string, ownerScope *pendingOutputScope, extraOwnPins int, forceRefreshPublished bool) error {
	refs, err := lookupProtectedPathRefsLocked(canonRoot, relPath, forceRefreshPublished)
	if err != nil {
		return err
	}
	for _, existing := range refs {
		if existing.Checksum == "" {
			return fmt.Errorf("snapshots: refusing to install missing referenced file %q without authenticated manifest checksum", relPath)
		}
		if existing.Size > 0 && size != existing.Size {
			return fmt.Errorf("snapshots: refusing to install missing referenced file %q with size %d (manifest expects %d)", relPath, size, existing.Size)
		}
		if checksum == "" || !strings.EqualFold(existing.Checksum, checksum) {
			return fmt.Errorf("snapshots: refusing to install missing referenced file %q with checksum %s (manifest expects %s)", relPath, checksum, existing.Checksum)
		}
	}
	return checkCompetingPendingPinForMissingLocked(canonRoot, relPath, size, checksum, ownerScope, extraOwnPins)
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
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return immutableInstallOutcome{}, err
	}
	normRel, finalAbs, err := validateNoSymlinkRelativePath(canonRoot, relPath)
	if err != nil {
		return immutableInstallOutcome{}, err
	}
	srcInfo, srcErr := os.Lstat(srcTmp)
	if srcErr != nil {
		return immutableInstallOutcome{}, fmt.Errorf("snapshots: inspect staged temp file %q before install: %w", srcTmp, srcErr)
	}
	if !srcInfo.Mode().IsRegular() {
		return immutableInstallOutcome{}, fmt.Errorf("snapshots: refusing to install non-regular staged temp file %q", srcTmp)
	}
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

		var pathErr error
		normRel, finalAbs, pathErr = validateNoSymlinkRelativePath(canonRoot, normRel)
		if pathErr != nil {
			return immutableInstallOutcome{}, pathErr
		}

		endInstall := beginPendingOutputInstall(canonRoot, normRel)
		defer endInstall()

		if info, err := os.Lstat(finalAbs); err == nil {
			if !info.Mode().IsRegular() {
				return immutableInstallOutcome{}, fmt.Errorf("snapshots: refusing to overwrite non-regular snapshot destination %q", normRel)
			}
			existingSize, existingChecksum, metaErr := stateDomainChangeBinaryFileMetadata(finalAbs)
			if metaErr != nil {
				return immutableInstallOutcome{}, fmt.Errorf("snapshots: inspect existing snapshot file %q before install: %w", normRel, metaErr)
			}
			if checksum != "" && existingSize == size && strings.EqualFold(existingChecksum, checksum) {
				// Report SrcConsumed ONLY after srcTmp is removed or confirmed absent.
				if rmErr := os.Remove(srcTmp); rmErr != nil && !os.IsNotExist(rmErr) {
					return immutableInstallOutcome{Reused: true, SrcConsumed: false}, fmt.Errorf("snapshots: remove duplicate staged temp file %q after identical-byte reuse of %q: %w", srcTmp, normRel, rmErr)
				}
				recordVerifiedSnapshotFileStat(canonRoot, normRel, existingSize, existingChecksum, info)
				if ownerScope != nil {
					ownerScope.EnsurePinnedWithIdentity(normRel, existingSize, existingChecksum)
				}
				if err := syncSnapshotOutputDirWithSync(canonRoot, finalAbs, nil); err != nil {
					return immutableInstallOutcome{Reused: true, SrcConsumed: true}, err
				}
				return immutableInstallOutcome{Reused: true, SrcConsumed: true}, nil
			}
			if isProtectedImmutablePathLocked(canonRoot, normRel, ownerScope, 1, false) {
				return immutableInstallOutcome{}, fmt.Errorf("snapshots: refusing to overwrite immutable snapshot file %q with different bytes (existing size=%d checksum=%s, new size=%d checksum=%s)",
					normRel, existingSize, existingChecksum, size, checksum)
			}
			needsDifferingReplace = true
			return immutableInstallOutcome{}, nil
		} else if !os.IsNotExist(err) {
			return immutableInstallOutcome{}, err
		}
		if err := checkMissingReferencedPathLocked(canonRoot, normRel, size, checksum, ownerScope, 1, false); err != nil {
			return immutableInstallOutcome{}, err
		}
		if hook := testBeforeImmutableCompanionRenameHook; hook != nil {
			hook(canonRoot, normRel)
		}
		invalidateVerifiedSnapshotFileStat(canonRoot, normRel)
		if err := os.Rename(srcTmp, finalAbs); err != nil {
			return immutableInstallOutcome{}, err
		}
		if postInfo, statErr := os.Lstat(finalAbs); statErr == nil && postInfo.Mode().IsRegular() {
			recordVerifiedSnapshotFileStat(canonRoot, normRel, size, checksum, postInfo)
		}
		if ownerScope != nil {
			ownerScope.EnsurePinnedWithIdentity(normRel, size, checksum)
			ownerScope.RecordCreatedWithIdentity(normRel, size, checksum)
		}
		if err := syncSnapshotOutputDirWithSync(canonRoot, finalAbs, nil); err != nil {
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
		return immutableInstallOutcome{}, fmt.Errorf("snapshots: refusing to replace differing snapshot file %q while history read lease is active", normRel)
	}
	defer releaseRetirement()

	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()

	normRel, finalAbs, err = validateNoSymlinkRelativePath(canonRoot, normRel)
	if err != nil {
		return immutableInstallOutcome{}, err
	}

	endInstall := beginPendingOutputInstall(canonRoot, normRel)
	defer endInstall()

	if err := syncSnapshotOutputDirWithSync(canonRoot, filepath.Join(canonRoot, ManifestFile), nil); err != nil {
		return immutableInstallOutcome{}, fmt.Errorf("snapshots: sync root directory before replacing differing file %q: %w", normRel, err)
	}
	if err := syncPublishedSnapshotManifestsDir(canonRoot); err != nil {
		return immutableInstallOutcome{}, fmt.Errorf("snapshots: sync published manifests before replacing differing file %q: %w", normRel, err)
	}

	if info, err := os.Lstat(finalAbs); err == nil {
		if !info.Mode().IsRegular() {
			return immutableInstallOutcome{}, fmt.Errorf("snapshots: refusing to overwrite non-regular snapshot destination %q", normRel)
		}
		existingSize, existingChecksum, metaErr := stateDomainChangeBinaryFileMetadata(finalAbs)
		if metaErr != nil {
			return immutableInstallOutcome{}, fmt.Errorf("snapshots: inspect existing snapshot file %q before replace: %w", normRel, metaErr)
		}
		if checksum != "" && existingSize == size && strings.EqualFold(existingChecksum, checksum) {
			if rmErr := os.Remove(srcTmp); rmErr != nil && !os.IsNotExist(rmErr) {
				return immutableInstallOutcome{Reused: true, SrcConsumed: false}, fmt.Errorf("snapshots: remove duplicate staged temp file %q after identical-byte reuse of %q: %w", srcTmp, normRel, rmErr)
			}
			recordVerifiedSnapshotFileStat(canonRoot, normRel, existingSize, existingChecksum, info)
			if ownerScope != nil {
				ownerScope.EnsurePinnedWithIdentity(normRel, existingSize, existingChecksum)
			}
			if err := syncSnapshotOutputDirWithSync(canonRoot, finalAbs, nil); err != nil {
				return immutableInstallOutcome{Reused: true, SrcConsumed: true}, err
			}
			return immutableInstallOutcome{Reused: true, SrcConsumed: true}, nil
		}
		if isProtectedImmutablePathLocked(canonRoot, normRel, ownerScope, 1, true) {
			return immutableInstallOutcome{}, fmt.Errorf("snapshots: refusing to overwrite immutable snapshot file %q with different bytes (existing size=%d checksum=%s, new size=%d checksum=%s)",
				normRel, existingSize, existingChecksum, size, checksum)
		}
	} else if os.IsNotExist(err) {
		if err := checkMissingReferencedPathLocked(canonRoot, normRel, size, checksum, ownerScope, 1, true); err != nil {
			return immutableInstallOutcome{}, err
		}
	} else {
		return immutableInstallOutcome{}, err
	}
	if hook := testBeforeImmutableCompanionRenameHook; hook != nil {
		hook(canonRoot, normRel)
	}
	invalidateVerifiedSnapshotFileStat(canonRoot, normRel)
	if err := os.Rename(srcTmp, finalAbs); err != nil {
		return immutableInstallOutcome{}, err
	}
	if postInfo, statErr := os.Lstat(finalAbs); statErr == nil && postInfo.Mode().IsRegular() {
		recordVerifiedSnapshotFileStat(canonRoot, normRel, size, checksum, postInfo)
	}
	if ownerScope != nil {
		ownerScope.EnsurePinnedWithIdentity(normRel, size, checksum)
		ownerScope.RecordCreatedWithIdentity(normRel, size, checksum)
	}
	if err := syncSnapshotOutputDirWithSync(canonRoot, finalAbs, nil); err != nil {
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
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return false, err
	}
	normRel, finalAbs, err := validateNoSymlinkRelativePath(canonRoot, relPath)
	if err != nil {
		return false, err
	}
	needsDifferingCheck := false
	present, fastErr := func() (bool, error) {
		manifestPublicationMu.Lock()
		defer manifestPublicationMu.Unlock()

		var pathErr error
		normRel, finalAbs, pathErr = validateNoSymlinkRelativePath(canonRoot, normRel)
		if pathErr != nil {
			return false, pathErr
		}

		endInstall := beginPendingOutputInstall(canonRoot, normRel)
		defer endInstall()

		info, statErr := os.Lstat(finalAbs)
		if os.IsNotExist(statErr) {
			if err := checkMissingReferencedPathLocked(canonRoot, normRel, size, checksum, ownerScope, 1, false); err != nil {
				return false, err
			}
			return false, nil
		}
		if statErr != nil {
			return false, statErr
		}
		if !info.Mode().IsRegular() {
			return false, fmt.Errorf("snapshots: refusing to overwrite non-regular snapshot destination %q", normRel)
		}
		existingSize, existingChecksum, metaErr := stateDomainChangeBinaryFileMetadata(finalAbs)
		if metaErr != nil {
			return false, fmt.Errorf("snapshots: inspect existing snapshot file %q: %w", normRel, metaErr)
		}
		sizeMatches := size == 0 || existingSize == size
		if checksum != "" && sizeMatches && strings.EqualFold(existingChecksum, checksum) {
			recordVerifiedSnapshotFileStat(canonRoot, normRel, existingSize, existingChecksum, info)
			if ownerScope != nil {
				ownerScope.EnsurePinnedWithIdentity(normRel, existingSize, existingChecksum)
			}
			if err := syncSnapshotOutputDirWithSync(canonRoot, finalAbs, nil); err != nil {
				return false, err
			}
			return true, nil
		}
		if isProtectedImmutablePathLocked(canonRoot, normRel, ownerScope, 1, false) {
			return false, fmt.Errorf("snapshots: refusing to overwrite immutable snapshot file %q with different bytes (existing size=%d checksum=%s, want size=%d checksum=%s)",
				normRel, existingSize, existingChecksum, size, checksum)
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
		return false, fmt.Errorf("snapshots: refusing to replace differing snapshot file %q while history read lease is active", normRel)
	}
	defer releaseRetirement()
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()
	normRel, finalAbs, err = validateNoSymlinkRelativePath(canonRoot, normRel)
	if err != nil {
		return false, err
	}
	endInstall := beginPendingOutputInstall(canonRoot, normRel)
	defer endInstall()
	if err := syncSnapshotOutputDirWithSync(canonRoot, filepath.Join(canonRoot, ManifestFile), nil); err != nil {
		return false, fmt.Errorf("snapshots: sync root directory before checking differing destination %q: %w", normRel, err)
	}
	if err := syncPublishedSnapshotManifestsDir(canonRoot); err != nil {
		return false, fmt.Errorf("snapshots: sync published manifests before checking differing destination %q: %w", normRel, err)
	}
	info, statErr := os.Lstat(finalAbs)
	if os.IsNotExist(statErr) {
		if err := checkMissingReferencedPathLocked(canonRoot, normRel, size, checksum, ownerScope, 1, true); err != nil {
			return false, err
		}
		return false, nil
	}
	if statErr != nil {
		return false, statErr
	}
	if !info.Mode().IsRegular() {
		return false, fmt.Errorf("snapshots: refusing to overwrite non-regular snapshot destination %q", normRel)
	}
	existingSize, existingChecksum, metaErr := stateDomainChangeBinaryFileMetadata(finalAbs)
	if metaErr != nil {
		return false, fmt.Errorf("snapshots: inspect existing snapshot file %q: %w", normRel, metaErr)
	}
	sizeMatches := size == 0 || existingSize == size
	if checksum != "" && sizeMatches && strings.EqualFold(existingChecksum, checksum) {
		recordVerifiedSnapshotFileStat(canonRoot, normRel, existingSize, existingChecksum, info)
		if ownerScope != nil {
			ownerScope.EnsurePinnedWithIdentity(normRel, existingSize, existingChecksum)
		}
		if err := syncSnapshotOutputDirWithSync(canonRoot, finalAbs, nil); err != nil {
			return false, err
		}
		return true, nil
	}
	if isProtectedImmutablePathLocked(canonRoot, normRel, ownerScope, 1, true) {
		return false, fmt.Errorf("snapshots: refusing to overwrite immutable snapshot file %q with different bytes (existing size=%d checksum=%s, want size=%d checksum=%s)",
			normRel, existingSize, existingChecksum, size, checksum)
	}
	return false, nil
}

// errPendingOutputPhysicalCheck identifies a terminal physical-output mismatch
// (missing file, non-regular entry, symlink component, size or content mismatch)
// during locked pre-publication verification so waiting callers (such as
// prepared latest cuts) can invalidate and rebuild instead of retrying forever.
var errPendingOutputPhysicalCheck = errors.New("snapshots: built output failed physical verification")

// verifyPhysicalSegmentRefsExist confirms under manifestPublicationMu that
// every non-empty output ref physically exists as a non-symlink regular file
// of the expected size and authenticated content identity on disk before
// manifest publication makes it active. Uninterrupted inode identity confirmed
// by installImmutableSnapshotFile / checkSegmentFileMetadataContext takes an
// O(1) Lstat+SameFile fast path; any unverified or swapped inode falls back to
// full SHA-256 verification against ref.Checksum.
func verifyPhysicalSegmentRefsExist(dir string, refs []SegmentRef) error {
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return fmt.Errorf("%w: %v", errPendingOutputPhysicalCheck, err)
	}
	for _, ref := range refs {
		if ref.Path == "" {
			continue
		}
		normRel, finalAbs, pathErr := validateNoSymlinkRelativePath(canonRoot, ref.Path)
		if pathErr != nil {
			return fmt.Errorf("%w: %v", errPendingOutputPhysicalCheck, pathErr)
		}
		info, err := os.Lstat(finalAbs)
		if err != nil {
			return fmt.Errorf("%w: %q unavailable at publication: %w", errPendingOutputPhysicalCheck, normRel, err)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%w: %q is not a regular file", errPendingOutputPhysicalCheck, normRel)
		}
		if ref.Size > 0 && uint64(info.Size()) != ref.Size {
			return fmt.Errorf("%w: %q size %d does not match expected %d", errPendingOutputPhysicalCheck, normRel, info.Size(), ref.Size)
		}
		if strings.TrimSpace(ref.Checksum) != "" {
			verified := lookupVerifiedSnapshotFileStat(canonRoot, normRel, uint64(info.Size()), ref.Checksum)
			if verified != nil && os.SameFile(verified, info) && verified.Size() == info.Size() && verified.ModTime().Equal(info.ModTime()) {
				continue
			}
			actualSize, actualChecksum, metaErr := stateDomainChangeBinaryFileMetadata(finalAbs)
			if metaErr != nil {
				return fmt.Errorf("%w: inspect %q at publication: %w", errPendingOutputPhysicalCheck, normRel, metaErr)
			}
			if (ref.Size > 0 && actualSize != ref.Size) || !strings.EqualFold(actualChecksum, ref.Checksum) {
				return fmt.Errorf("%w: %q content mismatch at publication (got size=%d checksum=%s, want size=%d checksum=%s)",
					errPendingOutputPhysicalCheck, normRel, actualSize, actualChecksum, ref.Size, ref.Checksum)
			}
			recordVerifiedSnapshotFileStat(canonRoot, normRel, actualSize, actualChecksum, info)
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
