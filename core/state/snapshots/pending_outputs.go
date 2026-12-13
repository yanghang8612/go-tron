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

func pendingOutputScopeFromContext(ctx context.Context) *pendingOutputScope {
	if ctx == nil {
		return nil
	}
	scope, _ := ctx.Value(pendingOutputScopeKey{}).(*pendingOutputScope)
	return scope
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
