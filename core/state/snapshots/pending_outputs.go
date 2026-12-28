package snapshots

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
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

// verifiedSnapshotFileFingerprint captures OS inode, size, mode, mtime, and
// OS change time (ctime) so in-place equal-length overwrites with restored
// mtime cannot bypass verification cache checks.
type verifiedSnapshotFileFingerprint struct {
	info          os.FileInfo
	size          int64
	modTime       time.Time
	mode          os.FileMode
	changeTime    [2]int64
	hasChangeTime bool
}

var testForceNoChangeTime atomic.Bool

func snapshotFileChangeTime(info os.FileInfo) ([2]int64, bool) {
	value := reflect.ValueOf(info.Sys())
	if value.Kind() == reflect.Pointer && !value.IsNil() {
		value = value.Elem()
	}
	if value.Kind() != reflect.Struct {
		return [2]int64{}, false
	}
	for _, name := range []string{"Ctim", "Ctimespec"} {
		stamp := value.FieldByName(name)
		if !stamp.IsValid() || stamp.Kind() != reflect.Struct {
			continue
		}
		sec, nsec := stamp.FieldByName("Sec"), stamp.FieldByName("Nsec")
		if sec.IsValid() && nsec.IsValid() && sec.CanInt() && nsec.CanInt() {
			return [2]int64{sec.Int(), nsec.Int()}, true
		}
	}
	return [2]int64{}, false
}

func snapshotFileFingerprint(info os.FileInfo) verifiedSnapshotFileFingerprint {
	if info == nil {
		return verifiedSnapshotFileFingerprint{}
	}
	ct, hasCT := snapshotFileChangeTime(info)
	if testForceNoChangeTime.Load() {
		ct = [2]int64{}
		hasCT = false
	}
	return verifiedSnapshotFileFingerprint{
		info:          info,
		size:          info.Size(),
		modTime:       info.ModTime(),
		mode:          info.Mode(),
		changeTime:    ct,
		hasChangeTime: hasCT,
	}
}

func (a verifiedSnapshotFileFingerprint) same(b verifiedSnapshotFileFingerprint) bool {
	return a.hasChangeTime && b.hasChangeTime &&
		a.info != nil && b.info != nil &&
		a.info.Mode().IsRegular() && b.info.Mode().IsRegular() &&
		os.SameFile(a.info, b.info) &&
		a.size == b.size &&
		a.modTime.Equal(b.modTime) &&
		a.mode == b.mode &&
		a.changeTime == b.changeTime
}

func (a verifiedSnapshotFileFingerprint) sameDir(b verifiedSnapshotFileFingerprint) bool {
	return a.hasChangeTime && b.hasChangeTime &&
		a.info != nil && b.info != nil &&
		a.info.IsDir() && b.info.IsDir() &&
		a.info.Mode()&os.ModeSymlink == 0 && b.info.Mode()&os.ModeSymlink == 0 &&
		os.SameFile(a.info, b.info) &&
		a.size == b.size &&
		a.modTime.Equal(b.modTime) &&
		a.mode == b.mode &&
		a.changeTime == b.changeTime
}

var testDuringImmutableFileHashHook func(abs string)

func snapshotFileIdentityMatches(a, b verifiedSnapshotFileFingerprint) bool {
	if a.info == nil || b.info == nil ||
		!a.info.Mode().IsRegular() || !b.info.Mode().IsRegular() ||
		!os.SameFile(a.info, b.info) ||
		a.size != b.size ||
		!a.modTime.Equal(b.modTime) ||
		a.mode != b.mode {
		return false
	}
	if a.hasChangeTime || b.hasChangeTime {
		return a.hasChangeTime && b.hasChangeTime && a.changeTime == b.changeTime
	}
	return true
}

// hashImmutableSnapshotFileWithFingerprint hashes a regular non-symlink file
// and verifies pre-hash FD stat == post-hash FD stat == post-hash Lstat.
// Any observed stat/lstat failure or identity/ctime change during hashing
// returns an error (never a silent success). stable is false ONLY when the OS
// does not expose change-time metadata (so verifiedStat caching is skipped
// while the verified hash itself remains valid).
func hashImmutableSnapshotFileWithFingerprint(abs string) (uint64, string, verifiedSnapshotFileFingerprint, bool, error) {
	lstatPre, err := os.Lstat(abs)
	if err != nil {
		return 0, "", verifiedSnapshotFileFingerprint{}, false, err
	}
	if !lstatPre.Mode().IsRegular() {
		return 0, "", verifiedSnapshotFileFingerprint{}, false, fmt.Errorf("snapshots: %q is not a regular file", abs)
	}
	f, err := os.Open(abs)
	if err != nil {
		return 0, "", verifiedSnapshotFileFingerprint{}, false, err
	}
	defer f.Close()
	preStat, err := f.Stat()
	if err != nil {
		return 0, "", verifiedSnapshotFileFingerprint{}, false, err
	}
	if !preStat.Mode().IsRegular() || !os.SameFile(lstatPre, preStat) {
		return 0, "", verifiedSnapshotFileFingerprint{}, false, fmt.Errorf("snapshots: file %q changed identity before hashing", abs)
	}
	preFP := snapshotFileFingerprint(preStat)
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return 0, "", verifiedSnapshotFileFingerprint{}, false, err
	}
	if hook := testDuringImmutableFileHashHook; hook != nil {
		hook(abs)
	}
	checksum := "sha256:" + hex.EncodeToString(h.Sum(nil))
	postStat, postErr := f.Stat()
	lstatPost, lErr := os.Lstat(abs)
	if postErr != nil || lErr != nil {
		return 0, "", verifiedSnapshotFileFingerprint{}, false, fmt.Errorf("snapshots: file %q changed or disappeared during hashing: %w", abs, errors.Join(postErr, lErr))
	}
	postFP := snapshotFileFingerprint(postStat)
	lFP := snapshotFileFingerprint(lstatPost)
	if !snapshotFileIdentityMatches(preFP, postFP) || !snapshotFileIdentityMatches(postFP, lFP) {
		return 0, "", verifiedSnapshotFileFingerprint{}, false, fmt.Errorf("snapshots: file %q changed identity during hashing", abs)
	}
	stable := preFP.hasChangeTime && postFP.hasChangeTime && lFP.hasChangeTime
	return uint64(n), checksum, lFP, stable, nil
}

type verifiedStatLRUEntry struct {
	pathKey string
	id      immutableFileIdentity
	fp      verifiedSnapshotFileFingerprint
}

type verifiedStatDirLRU struct {
	order *list.List
	items map[string]*list.Element
}

func newVerifiedStatDirLRU() *verifiedStatDirLRU {
	return &verifiedStatDirLRU{
		order: list.New(),
		items: make(map[string]*list.Element),
	}
}

func (l *verifiedStatDirLRU) get(pathKey string, id immutableFileIdentity) (verifiedSnapshotFileFingerprint, bool) {
	if l == nil {
		return verifiedSnapshotFileFingerprint{}, false
	}
	elem, ok := l.items[pathKey]
	if !ok {
		return verifiedSnapshotFileFingerprint{}, false
	}
	entry := elem.Value.(*verifiedStatLRUEntry)
	if entry.id != id {
		return verifiedSnapshotFileFingerprint{}, false
	}
	l.order.MoveToFront(elem)
	return entry.fp, true
}

func (l *verifiedStatDirLRU) put(pathKey string, id immutableFileIdentity, fp verifiedSnapshotFileFingerprint, capLimit int, evictIfFull bool) {
	if capLimit < 1 {
		capLimit = 1
	}
	if elem, ok := l.items[pathKey]; ok {
		entry := elem.Value.(*verifiedStatLRUEntry)
		entry.id = id
		entry.fp = fp
		l.order.MoveToFront(elem)
		return
	}
	for l.order.Len() >= capLimit {
		if !evictIfFull {
			return
		}
		back := l.order.Back()
		if back == nil {
			break
		}
		l.order.Remove(back)
		delete(l.items, back.Value.(*verifiedStatLRUEntry).pathKey)
	}
	elem := l.order.PushFront(&verifiedStatLRUEntry{pathKey: pathKey, id: id, fp: fp})
	l.items[pathKey] = elem
}

func (l *verifiedStatDirLRU) remove(pathKey string) {
	if l == nil {
		return
	}
	elem, ok := l.items[pathKey]
	if !ok {
		return
	}
	l.order.Remove(elem)
	delete(l.items, pathKey)
}

func (l *verifiedStatDirLRU) len() int {
	if l == nil {
		return 0
	}
	return len(l.items)
}

type outputOwnershipState struct {
	epoch  uint64
	reused bool
}

type outputOwnershipLRUEntry struct {
	pathKey string
	state   outputOwnershipState
}

type outputOwnershipDirLRU struct {
	order *list.List
	items map[string]*list.Element
}

func newOutputOwnershipDirLRU() *outputOwnershipDirLRU {
	return &outputOwnershipDirLRU{
		order: list.New(),
		items: make(map[string]*list.Element),
	}
}

func (l *outputOwnershipDirLRU) get(pathKey string) (outputOwnershipState, bool) {
	if l == nil {
		return outputOwnershipState{}, false
	}
	elem, ok := l.items[pathKey]
	if !ok {
		return outputOwnershipState{}, false
	}
	l.order.MoveToFront(elem)
	return elem.Value.(*outputOwnershipLRUEntry).state, true
}

func (l *outputOwnershipDirLRU) set(pathKey string, state outputOwnershipState, capLimit int) {
	if capLimit < 1 {
		capLimit = 1
	}
	if elem, ok := l.items[pathKey]; ok {
		elem.Value.(*outputOwnershipLRUEntry).state = state
		l.order.MoveToFront(elem)
		return
	}
	for l.order.Len() >= capLimit {
		back := l.order.Back()
		if back == nil {
			break
		}
		l.order.Remove(back)
		delete(l.items, back.Value.(*outputOwnershipLRUEntry).pathKey)
	}
	elem := l.order.PushFront(&outputOwnershipLRUEntry{pathKey: pathKey, state: state})
	l.items[pathKey] = elem
}

func (l *outputOwnershipDirLRU) remove(pathKey string) {
	if l == nil {
		return
	}
	elem, ok := l.items[pathKey]
	if !ok {
		return
	}
	l.order.Remove(elem)
	delete(l.items, pathKey)
}

func (l *outputOwnershipDirLRU) len() int {
	if l == nil {
		return 0
	}
	return len(l.items)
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
	mu                      sync.Mutex
	cond                    *sync.Cond
	byDir                   map[string]map[string]int
	pinIdents               map[string]map[string]map[immutableFileIdentity]int
	verifiedStat            map[string]*verifiedStatDirLRU
	ownership               map[string]*outputOwnershipDirLRU
	pinnedOwnership         map[string]map[string]outputOwnershipState
	pinnedOwnershipRefCount map[string]map[string]int
	activeBuild             map[string]int
	deleting                map[string]map[string]int
}

var (
	maxVerifiedStatPathsPerDir        = 65536
	maxOutputOwnershipPathsPerDir     = 65536
	outputOwnershipEpoch              atomic.Uint64
	verifiedStatFallbackHashes        atomic.Uint64
	productionManifestWriteEpoch      atomic.Uint64
	protectedManifestCacheProdReads   atomic.Uint64
	protectedManifestCachePubDirScans atomic.Uint64
	protectedManifestCacheLeafStats   atomic.Uint64
)

// pendingDeletedDirSyncs retains containing directories whose post-unlink
// fsync failed or was interrupted so subsequent retries, cleanup drains, and
// metadata GC never forget an outstanding nested-directory durability barrier
// after the unlinked file starts returning ENOENT, including when the directory
// is renamed or replaced while the snapshot root remains live.
// Strict leaf lock: never held across filesystem I/O or any other mutex.
//
// Each recorded failure bumps a monotonic generation token so a concurrent
// sync that began before a newer failure can NEVER clear the newer obligation.
// Retained directory file descriptors are refcounted so concurrent clears defer
// os.File.Close until every in-flight FD sync releases its lease.
type pendingDeletedDirFD struct {
	file   *os.File
	refs   int
	closed bool
}

type pendingDeletedDirEntry struct {
	dir       string
	parentDir string
	rootInfo  os.FileInfo
	dirInfo   os.FileInfo
	fd        *pendingDeletedDirFD
	gen       uint64
}

const maxPendingDeletedDirFDs = 32

var (
	syncPendingDeletedDirFDHook = func(f *os.File) error {
		if f == nil {
			return os.ErrInvalid
		}
		return f.Sync()
	}
	testDisablePendingDeletedDirFD      atomic.Bool
	testAfterDirSyncBeforeClearHook     func(canonRoot, dir string)
	testDuringPendingDirFDSyncHook      func(canonRoot, dir string)
	testBeforeRetryDirFailureRecordHook func(canonRoot, dir string)
)

var pendingDeletedDirSyncs struct {
	mu      sync.Mutex
	byDir   map[string]map[string]*pendingDeletedDirEntry
	nextGen uint64
	openFDs int
}

func openPendingDeletedDirFD(dir string, expected os.FileInfo) (*os.File, os.FileInfo) {
	if dir == "" || testDisablePendingDeletedDirFD.Load() {
		return nil, expected
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, expected
	}
	if expected != nil && !os.SameFile(expected, info) {
		return nil, expected
	}
	f, err := os.Open(dir)
	if err != nil {
		return nil, info
	}
	fInfo, err := f.Stat()
	if err != nil || !fInfo.IsDir() || !os.SameFile(info, fInfo) {
		_ = f.Close()
		return nil, info
	}
	return f, fInfo
}

func detachPendingDeletedDirFDLocked(entry *pendingDeletedDirEntry) *os.File {
	if entry == nil || entry.fd == nil {
		return nil
	}
	holder := entry.fd
	entry.fd = nil
	holder.closed = true
	if holder.refs == 0 && holder.file != nil {
		f := holder.file
		holder.file = nil
		if pendingDeletedDirSyncs.openFDs > 0 {
			pendingDeletedDirSyncs.openFDs--
		}
		return f
	}
	return nil
}

func releasePendingDeletedDirFD(holder *pendingDeletedDirFD) {
	if holder == nil {
		return
	}
	var toClose *os.File
	pendingDeletedDirSyncs.mu.Lock()
	if holder.refs > 0 {
		holder.refs--
	}
	if holder.closed && holder.refs == 0 && holder.file != nil {
		toClose = holder.file
		holder.file = nil
		if pendingDeletedDirSyncs.openFDs > 0 {
			pendingDeletedDirSyncs.openFDs--
		}
	}
	pendingDeletedDirSyncs.mu.Unlock()
	if toClose != nil {
		_ = toClose.Close()
	}
}

func recordPendingDeletedDirSync(canonRoot string, dirs ...string) {
	recordPendingDeletedDirSyncWithInfo(canonRoot, nil, dirs...)
}

func recordPendingDeletedDirSyncWithInfo(canonRoot string, dirInfos map[string]os.FileInfo, dirs ...string) {
	if canonRoot == "" {
		return
	}
	rootInfo, _ := os.Lstat(canonRoot)
	for _, d := range dirs {
		if d == "" {
			continue
		}
		clean := filepath.Clean(d)
		var wantInfo os.FileInfo
		if dirInfos != nil {
			wantInfo = dirInfos[clean]
		}
		if wantInfo == nil {
			if st, err := os.Lstat(clean); err == nil && st.IsDir() && st.Mode()&os.ModeSymlink == 0 {
				wantInfo = st
			}
		}
		pendingDeletedDirSyncs.mu.Lock()
		existingHasFD := false
		if set := pendingDeletedDirSyncs.byDir[canonRoot]; set != nil {
			if existing := set[clean]; existing != nil && existing.fd != nil && !existing.fd.closed && existing.fd.file != nil {
				existingHasFD = true
			}
		}
		canOpenFD := !existingHasFD && pendingDeletedDirSyncs.openFDs < maxPendingDeletedDirFDs
		pendingDeletedDirSyncs.mu.Unlock()

		var openedFD *os.File
		if canOpenFD {
			openedFD, wantInfo = openPendingDeletedDirFD(clean, wantInfo)
		}

		var closeExtra *os.File
		pendingDeletedDirSyncs.mu.Lock()
		if pendingDeletedDirSyncs.byDir == nil {
			pendingDeletedDirSyncs.byDir = make(map[string]map[string]*pendingDeletedDirEntry)
		}
		set := pendingDeletedDirSyncs.byDir[canonRoot]
		if set == nil {
			set = make(map[string]*pendingDeletedDirEntry)
			pendingDeletedDirSyncs.byDir[canonRoot] = set
		}
		pendingDeletedDirSyncs.nextGen++
		gen := pendingDeletedDirSyncs.nextGen
		entry := set[clean]
		if entry == nil {
			entry = &pendingDeletedDirEntry{
				dir:       clean,
				parentDir: filepath.Dir(clean),
				rootInfo:  rootInfo,
				dirInfo:   wantInfo,
				gen:       gen,
			}
			set[clean] = entry
		} else {
			entry.gen = gen
			if entry.rootInfo == nil && rootInfo != nil {
				entry.rootInfo = rootInfo
			}
			if entry.dirInfo == nil && wantInfo != nil {
				entry.dirInfo = wantInfo
			}
		}
		if openedFD != nil {
			if entry.fd == nil && pendingDeletedDirSyncs.openFDs < maxPendingDeletedDirFDs {
				entry.fd = &pendingDeletedDirFD{file: openedFD}
				pendingDeletedDirSyncs.openFDs++
			} else {
				closeExtra = openedFD
			}
		}
		pendingDeletedDirSyncs.mu.Unlock()
		if closeExtra != nil {
			_ = closeExtra.Close()
		}
	}
}

func recordPendingDeletedDirSyncRetryIfGen(canonRoot string, dirInfos map[string]os.FileInfo, dir string, observedGen uint64, hadEntry bool) bool {
	if canonRoot == "" || dir == "" || !hadEntry {
		return false
	}
	clean := filepath.Clean(dir)
	pendingDeletedDirSyncs.mu.Lock()
	var entry *pendingDeletedDirEntry
	if set := pendingDeletedDirSyncs.byDir[canonRoot]; set != nil {
		entry = set[clean]
	}
	if entry == nil {
		pendingDeletedDirSyncs.mu.Unlock()
		return false
	}
	if entry.gen != observedGen {
		// Another concurrent failure already superseded observedGen; do not
		// overwrite or allocate anything, but report that dir is still pending.
		pendingDeletedDirSyncs.mu.Unlock()
		return true
	}
	needRootInfo := entry.rootInfo == nil
	savedDirInfo := entry.dirInfo
	needDirInfo := savedDirInfo == nil
	existingHasFD := entry.fd != nil && !entry.fd.closed && entry.fd.file != nil
	canOpenFD := !existingHasFD && pendingDeletedDirSyncs.openFDs < maxPendingDeletedDirFDs
	if !needRootInfo && !needDirInfo && !canOpenFD {
		pendingDeletedDirSyncs.mu.Unlock()
		return true
	}
	pendingDeletedDirSyncs.mu.Unlock()

	var rootInfo os.FileInfo
	if needRootInfo {
		rootInfo, _ = os.Lstat(canonRoot)
	}
	var wantInfo os.FileInfo
	if needDirInfo || canOpenFD {
		wantInfo = savedDirInfo
		if wantInfo == nil && dirInfos != nil {
			wantInfo = dirInfos[clean]
		}
		if wantInfo == nil {
			if st, err := os.Lstat(clean); err == nil && st.IsDir() && st.Mode()&os.ModeSymlink == 0 {
				wantInfo = st
			}
		}
	}
	var openedFD *os.File
	if canOpenFD {
		openedFD, wantInfo = openPendingDeletedDirFD(clean, wantInfo)
	}

	var closeExtra *os.File
	stillPending := false
	pendingDeletedDirSyncs.mu.Lock()
	if set := pendingDeletedDirSyncs.byDir[canonRoot]; set != nil {
		if cur := set[clean]; cur != nil {
			stillPending = true
			if cur.gen == observedGen {
				if cur.rootInfo == nil && rootInfo != nil {
					cur.rootInfo = rootInfo
				}
				if cur.dirInfo == nil && wantInfo != nil {
					cur.dirInfo = wantInfo
				}
				if openedFD != nil {
					if cur.fd == nil && pendingDeletedDirSyncs.openFDs < maxPendingDeletedDirFDs {
						cur.fd = &pendingDeletedDirFD{file: openedFD}
						pendingDeletedDirSyncs.openFDs++
					} else {
						closeExtra = openedFD
					}
				}
			} else if openedFD != nil {
				closeExtra = openedFD
			}
		} else if openedFD != nil {
			closeExtra = openedFD
		}
	} else if openedFD != nil {
		closeExtra = openedFD
	}
	pendingDeletedDirSyncs.mu.Unlock()
	if closeExtra != nil {
		_ = closeExtra.Close()
	}
	return stillPending
}

func observePendingDeletedDirSyncGen(canonRoot, dir string) (uint64, bool) {
	if canonRoot == "" || dir == "" {
		return 0, false
	}
	clean := filepath.Clean(dir)
	pendingDeletedDirSyncs.mu.Lock()
	var gen uint64
	var ok bool
	if set := pendingDeletedDirSyncs.byDir[canonRoot]; set != nil {
		if entry := set[clean]; entry != nil {
			gen = entry.gen
			ok = true
		}
	}
	pendingDeletedDirSyncs.mu.Unlock()
	return gen, ok
}

func clearPendingDeletedDirSync(canonRoot, dir string) {
	if canonRoot == "" || dir == "" {
		return
	}
	clean := filepath.Clean(dir)
	var toClose *os.File
	pendingDeletedDirSyncs.mu.Lock()
	if set := pendingDeletedDirSyncs.byDir[canonRoot]; set != nil {
		if entry := set[clean]; entry != nil {
			toClose = detachPendingDeletedDirFDLocked(entry)
		}
		delete(set, clean)
		if len(set) == 0 {
			delete(pendingDeletedDirSyncs.byDir, canonRoot)
		}
	}
	pendingDeletedDirSyncs.mu.Unlock()
	if toClose != nil {
		_ = toClose.Close()
	}
}

func clearPendingDeletedDirSyncIfGen(canonRoot, dir string, observedGen uint64, hadEntry bool) {
	if canonRoot == "" || dir == "" || !hadEntry {
		return
	}
	clean := filepath.Clean(dir)
	var toClose *os.File
	pendingDeletedDirSyncs.mu.Lock()
	if set := pendingDeletedDirSyncs.byDir[canonRoot]; set != nil {
		if entry := set[clean]; entry != nil && entry.gen == observedGen {
			toClose = detachPendingDeletedDirFDLocked(entry)
			delete(set, clean)
			if len(set) == 0 {
				delete(pendingDeletedDirSyncs.byDir, canonRoot)
			}
		}
	}
	pendingDeletedDirSyncs.mu.Unlock()
	if toClose != nil {
		_ = toClose.Close()
	}
}

func acquirePendingDeletedDirEntry(canonRoot, dir string) (rootInfo, dirInfo os.FileInfo, fd *os.File, parentDir string, gen uint64, ok bool, releaseFD func()) {
	releaseFD = func() {}
	if canonRoot == "" || dir == "" {
		return nil, nil, nil, "", 0, false, releaseFD
	}
	clean := filepath.Clean(dir)
	var holder *pendingDeletedDirFD
	pendingDeletedDirSyncs.mu.Lock()
	if set := pendingDeletedDirSyncs.byDir[canonRoot]; set != nil {
		if entry := set[clean]; entry != nil {
			rootInfo = entry.rootInfo
			dirInfo = entry.dirInfo
			parentDir = entry.parentDir
			gen = entry.gen
			ok = true
			if entry.fd != nil && !entry.fd.closed && entry.fd.file != nil {
				holder = entry.fd
				holder.refs++
				fd = holder.file
			}
		}
	}
	pendingDeletedDirSyncs.mu.Unlock()
	if holder != nil {
		releaseFD = func() {
			releasePendingDeletedDirFD(holder)
		}
	}
	return rootInfo, dirInfo, fd, parentDir, gen, ok, releaseFD
}

func snapshotPendingDeletedDirSyncs(canonRoot string) []string {
	if canonRoot == "" {
		return nil
	}
	pendingDeletedDirSyncs.mu.Lock()
	set := pendingDeletedDirSyncs.byDir[canonRoot]
	if len(set) == 0 {
		pendingDeletedDirSyncs.mu.Unlock()
		return nil
	}
	out := make([]string, 0, len(set))
	for d := range set {
		out = append(out, d)
	}
	pendingDeletedDirSyncs.mu.Unlock()
	sort.Strings(out)
	return out
}

func hasPendingDeletedDirSync(canonRoot, dir string) bool {
	if canonRoot == "" || dir == "" {
		return false
	}
	clean := filepath.Clean(dir)
	pendingDeletedDirSyncs.mu.Lock()
	_, ok := pendingDeletedDirSyncs.byDir[canonRoot][clean]
	pendingDeletedDirSyncs.mu.Unlock()
	return ok
}

// flushDeletedDirsWithSync durably syncs every directory in deletedDirs plus
// any previously failed pendingDeletedDirSyncs for canonRoot. Directories that
// fail to sync remain recorded in pendingDeletedDirSyncs (with their original
// directory identity and open descriptor when available) for retry, while
// already-synced directories are cleared only for their observed generation so
// concurrent newer failures are never discarded. Returning ENOENT while
// canonRoot still exists NEVER silently drops the durability obligation: it
// either durably syncs the refcounted retained original directory descriptor
// plus parent directory, or fails closed and preserves the pending obligation.
func flushDeletedDirsWithSync(canonRoot string, deletedDirs map[string]struct{}, syncDir func(string) error) error {
	_, err := flushDeletedDirsWithSyncTracking(canonRoot, deletedDirs, nil, syncDir)
	return err
}

func flushDeletedDirsWithSyncTracking(canonRoot string, deletedDirs map[string]struct{}, dirInfos map[string]os.FileInfo, syncDir func(string) error) (map[string]struct{}, error) {
	if syncDir == nil {
		syncDir = syncSnapshotDir
	}
	failed := make(map[string]struct{})
	if canonRoot == "" && len(deletedDirs) == 0 {
		return failed, nil
	}
	deletedClean := make(map[string]struct{}, len(deletedDirs))
	merged := make(map[string]struct{}, len(deletedDirs))
	for d := range deletedDirs {
		if d != "" {
			clean := filepath.Clean(d)
			deletedClean[clean] = struct{}{}
			merged[clean] = struct{}{}
		}
	}
	for _, d := range snapshotPendingDeletedDirSyncs(canonRoot) {
		merged[d] = struct{}{}
	}
	if len(merged) == 0 {
		return failed, nil
	}
	dirs := make([]string, 0, len(merged))
	for d := range merged {
		dirs = append(dirs, d)
	}
	sort.Strings(dirs)
	var firstErr error
	recordFailure := func(d string, fromDeletedDirs bool, observedGen uint64, hadEntry bool, err error) {
		// If this goroutine was ONLY retrying an existing pending entry,
		// check-and-update atomically under pendingDeletedDirSyncs.mu so a
		// concurrently cleared entry can never be resurrected as a zombie
		// obligation without an FD.
		if !fromDeletedDirs {
			if hook := testBeforeRetryDirFailureRecordHook; hook != nil {
				hook(canonRoot, d)
			}
			if !recordPendingDeletedDirSyncRetryIfGen(canonRoot, dirInfos, d, observedGen, hadEntry) {
				return
			}
		} else {
			recordPendingDeletedDirSyncWithInfo(canonRoot, dirInfos, d)
		}
		failed[d] = struct{}{}
		if firstErr == nil {
			firstErr = err
		}
	}
	clearObserved := func(d string, observedGen uint64, hadEntry bool) {
		if hook := testAfterDirSyncBeforeClearHook; hook != nil {
			hook(canonRoot, d)
		}
		clearPendingDeletedDirSyncIfGen(canonRoot, d, observedGen, hadEntry)
	}
	for _, d := range dirs {
		_, fromDeletedDirs := deletedClean[d]
		func() {
			_, savedDirInfo, savedFD, savedParent, observedGen, hadEntry, releaseFD := acquirePendingDeletedDirEntry(canonRoot, d)
			defer releaseFD()
			if !fromDeletedDirs && !hadEntry {
				// Another concurrent flusher already discharged this retry-only entry.
				return
			}
			// Check whether canonRoot itself has been torn down (e.g. test temp dir removed).
			if canonRoot != "" {
				if _, rootErr := os.Lstat(canonRoot); os.IsNotExist(rootErr) {
					clearObserved(d, observedGen, hadEntry)
					return
				}
			}
			expectedDirInfo := savedDirInfo
			if expectedDirInfo == nil && dirInfos != nil {
				expectedDirInfo = dirInfos[d]
			}
			curInfo, statErr := os.Lstat(d)
			dirReplaced := false
			if statErr == nil && expectedDirInfo != nil && (!curInfo.IsDir() || curInfo.Mode()&os.ModeSymlink != 0 || !os.SameFile(expectedDirInfo, curInfo)) {
				dirReplaced = true
			}
			if os.IsNotExist(statErr) || dirReplaced {
				// Original directory was renamed, removed, or replaced at path d while
				// canonRoot is still live. First check whether syncDir(d) reports an
				// explicit non-ENOENT error (e.g. injected I/O failure).
				if err := syncDir(d); err != nil && !os.IsNotExist(err) {
					recordFailure(d, fromDeletedDirs, observedGen, hadEntry, err)
					return
				}
				// We can only discharge the original directory's durability barrier by
				// syncing its refcounted retained file descriptor AND its parent directory.
				if savedFD == nil {
					var missErr error
					if os.IsNotExist(statErr) {
						missErr = fmt.Errorf("snapshots: pending deleted directory %q disappeared while snapshot root %q still exists: %w", d, canonRoot, statErr)
					} else {
						missErr = fmt.Errorf("snapshots: pending deleted directory %q changed identity without retained descriptor", d)
					}
					recordFailure(d, fromDeletedDirs, observedGen, hadEntry, missErr)
					return
				}
				if hook := testDuringPendingDirFDSyncHook; hook != nil {
					hook(canonRoot, d)
				}
				if fdErr := syncPendingDeletedDirFDHook(savedFD); fdErr != nil {
					recordFailure(d, fromDeletedDirs, observedGen, hadEntry, fmt.Errorf("snapshots: sync retained descriptor for renamed/missing directory %q: %w", d, fdErr))
					return
				}
				parent := savedParent
				if parent == "" {
					parent = filepath.Dir(d)
				}
				if parent != "" && parent != d {
					if pErr := syncDir(parent); pErr != nil {
						recordFailure(d, fromDeletedDirs, observedGen, hadEntry, fmt.Errorf("snapshots: sync parent directory %q for renamed/missing directory %q: %w", parent, d, pErr))
						return
					}
				}
				clearObserved(d, observedGen, hadEntry)
				return
			}
			if err := syncDir(d); err != nil {
				if os.IsNotExist(err) {
					// Directory disappeared right between Lstat and syncDir while canonRoot exists.
					if canonRoot != "" {
						if _, rootErr := os.Lstat(canonRoot); os.IsNotExist(rootErr) {
							clearObserved(d, observedGen, hadEntry)
							return
						}
					}
					if savedFD != nil {
						if hook := testDuringPendingDirFDSyncHook; hook != nil {
							hook(canonRoot, d)
						}
						if fdErr := syncPendingDeletedDirFDHook(savedFD); fdErr == nil {
							parent := savedParent
							if parent == "" {
								parent = filepath.Dir(d)
							}
							if parent == "" || parent == d || syncDir(parent) == nil {
								clearObserved(d, observedGen, hadEntry)
								return
							}
						}
					}
					recordFailure(d, fromDeletedDirs, observedGen, hadEntry, fmt.Errorf("snapshots: pending deleted directory %q disappeared during sync: %w", d, err))
					return
				}
				recordFailure(d, fromDeletedDirs, observedGen, hadEntry, err)
				return
			}
			clearObserved(d, observedGen, hadEntry)
		}()
	}
	return failed, firstErr
}

func bumpProductionManifestWriteEpoch() {
	productionManifestWriteEpoch.Add(1)
}

func pendingOutputPathKey(canonRoot, relPath string) string {
	normRel := filepath.ToSlash(filepath.Clean(relPath))
	if canonRoot == "" || normRel == "" || normRel == "." {
		return normRel
	}
	return canonicalSnapshotPath(filepath.Join(canonRoot, filepath.FromSlash(normRel)))
}

func recordVerifiedSnapshotFileFingerprint(dir, relPath string, size uint64, checksum string, fp verifiedSnapshotFileFingerprint, evictIfFull bool) {
	if dir == "" || relPath == "" || !fp.hasChangeTime || fp.info == nil || !fp.info.Mode().IsRegular() {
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
		pendingSnapshotOutputs.verifiedStat = make(map[string]*verifiedStatDirLRU)
	}
	lru := pendingSnapshotOutputs.verifiedStat[norm]
	if lru == nil {
		lru = newVerifiedStatDirLRU()
		pendingSnapshotOutputs.verifiedStat[norm] = lru
	}
	lru.put(pathKey, id, fp, maxVerifiedStatPathsPerDir, evictIfFull)
	pendingSnapshotOutputs.mu.Unlock()
}

func recordVerifiedSnapshotFileStat(dir, relPath string, size uint64, checksum string, info os.FileInfo) {
	recordVerifiedSnapshotFileFingerprint(dir, relPath, size, checksum, snapshotFileFingerprint(info), true)
}

func lookupVerifiedSnapshotFileFingerprint(dir, relPath string, size uint64, checksum string) (verifiedSnapshotFileFingerprint, bool) {
	id := normalizeImmutableIdentity(size, checksum)
	if dir == "" || relPath == "" || id.checksum == "" {
		return verifiedSnapshotFileFingerprint{}, false
	}
	norm := normalizeImmutableReadCacheDir(dir)
	if norm == "" {
		return verifiedSnapshotFileFingerprint{}, false
	}
	pathKey := pendingOutputPathKey(norm, relPath)
	pendingSnapshotOutputs.mu.Lock()
	fp, ok := pendingSnapshotOutputs.verifiedStat[norm].get(pathKey, id)
	pendingSnapshotOutputs.mu.Unlock()
	return fp, ok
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
	if lru := pendingSnapshotOutputs.verifiedStat[norm]; lru != nil {
		lru.remove(pathKey)
		if lru.len() == 0 {
			delete(pendingSnapshotOutputs.verifiedStat, norm)
		}
	}
	pendingSnapshotOutputs.mu.Unlock()
}

func recordCreatedOutputOwnership(canonRoot, physKey string) uint64 {
	return recordCreatedOutputOwnershipInternal(canonRoot, physKey, false)
}

func recordCreatedOutputOwnershipAndPin(canonRoot, physKey string) uint64 {
	return recordCreatedOutputOwnershipInternal(canonRoot, physKey, true)
}

func recordCreatedOutputOwnershipInternal(canonRoot, physKey string, pin bool) uint64 {
	if canonRoot == "" || physKey == "" {
		return 0
	}
	epoch := outputOwnershipEpoch.Add(1)
	state := outputOwnershipState{epoch: epoch, reused: false}
	pendingSnapshotOutputs.mu.Lock()
	if pendingSnapshotOutputs.ownership == nil {
		pendingSnapshotOutputs.ownership = make(map[string]*outputOwnershipDirLRU)
	}
	lru := pendingSnapshotOutputs.ownership[canonRoot]
	if lru == nil {
		lru = newOutputOwnershipDirLRU()
		pendingSnapshotOutputs.ownership[canonRoot] = lru
	}
	lru.set(physKey, state, maxOutputOwnershipPathsPerDir)
	if pinned := pendingSnapshotOutputs.pinnedOwnership[canonRoot]; pinned != nil {
		if _, exists := pinned[physKey]; exists {
			pinned[physKey] = state
		}
	}
	if pin {
		pinOutputOwnershipLocked(canonRoot, physKey, epoch)
	}
	pendingSnapshotOutputs.mu.Unlock()
	return epoch
}

func recordReusedOutputOwnership(canonRoot, physKey string, ownerScope *pendingOutputScope, normRel string) {
	if canonRoot == "" || physKey == "" {
		return
	}
	var ownEpoch uint64
	if ownerScope != nil && (ownerScope.dir == "" || ownerScope.dir == canonRoot) {
		if rec, ok := ownerScope.createdRecord(normRel); ok && rec.ownerEpoch > 0 {
			ownEpoch = rec.ownerEpoch
		}
	}
	pendingSnapshotOutputs.mu.Lock()
	if pendingSnapshotOutputs.ownership == nil {
		pendingSnapshotOutputs.ownership = make(map[string]*outputOwnershipDirLRU)
	}
	lru := pendingSnapshotOutputs.ownership[canonRoot]
	if lru == nil {
		lru = newOutputOwnershipDirLRU()
		pendingSnapshotOutputs.ownership[canonRoot] = lru
	}
	cur, ok := lru.get(physKey)
	if !ok {
		if pinned := pendingSnapshotOutputs.pinnedOwnership[canonRoot]; pinned != nil {
			cur, ok = pinned[physKey]
		}
	}
	if ok && ownEpoch > 0 && cur.epoch == ownEpoch && !cur.reused {
		pendingSnapshotOutputs.mu.Unlock()
		return
	}
	epoch := outputOwnershipEpoch.Add(1)
	state := outputOwnershipState{epoch: epoch, reused: true}
	lru.set(physKey, state, maxOutputOwnershipPathsPerDir)
	if pinned := pendingSnapshotOutputs.pinnedOwnership[canonRoot]; pinned != nil {
		if _, exists := pinned[physKey]; exists {
			pinned[physKey] = state
		}
	}
	pendingSnapshotOutputs.mu.Unlock()
}

func pinOutputOwnershipLocked(canonRoot, physKey string, ownerEpoch uint64) {
	if canonRoot == "" || physKey == "" || ownerEpoch == 0 {
		return
	}
	if pendingSnapshotOutputs.pinnedOwnership == nil {
		pendingSnapshotOutputs.pinnedOwnership = make(map[string]map[string]outputOwnershipState)
	}
	if pendingSnapshotOutputs.pinnedOwnershipRefCount == nil {
		pendingSnapshotOutputs.pinnedOwnershipRefCount = make(map[string]map[string]int)
	}
	pinned := pendingSnapshotOutputs.pinnedOwnership[canonRoot]
	if pinned == nil {
		pinned = make(map[string]outputOwnershipState)
		pendingSnapshotOutputs.pinnedOwnership[canonRoot] = pinned
	}
	refs := pendingSnapshotOutputs.pinnedOwnershipRefCount[canonRoot]
	if refs == nil {
		refs = make(map[string]int)
		pendingSnapshotOutputs.pinnedOwnershipRefCount[canonRoot] = refs
	}
	if _, already := pinned[physKey]; !already {
		if state, ok := pendingSnapshotOutputs.ownership[canonRoot].get(physKey); ok {
			pinned[physKey] = state
		} else {
			// Ownership already evicted from LRU before pin: preserve fail-closed
			// sentinel only if no record exists, OR if this is called immediately
			// after creation it is always in the LRU.
			pinned[physKey] = outputOwnershipState{epoch: 0, reused: true}
		}
	}
	refs[physKey]++
}

func pinOutputOwnership(canonRoot, physKey string, ownerEpoch uint64) {
	if canonRoot == "" || physKey == "" || ownerEpoch == 0 {
		return
	}
	pendingSnapshotOutputs.mu.Lock()
	pinOutputOwnershipLocked(canonRoot, physKey, ownerEpoch)
	pendingSnapshotOutputs.mu.Unlock()
}

func unpinOutputOwnershipLocked(canonRoot, physKey string) {
	if canonRoot == "" || physKey == "" {
		return
	}
	if refs := pendingSnapshotOutputs.pinnedOwnershipRefCount[canonRoot]; refs != nil {
		if n := refs[physKey]; n <= 1 {
			delete(refs, physKey)
			if len(refs) == 0 {
				delete(pendingSnapshotOutputs.pinnedOwnershipRefCount, canonRoot)
			}
			if pinned := pendingSnapshotOutputs.pinnedOwnership[canonRoot]; pinned != nil {
				if state, ok := pinned[physKey]; ok {
					// Unconditionally promote to MRU front of ownership LRU on
					// unpin (even when already present at the LRU tail) so an
					// entry released from pin is never immediately evicted.
					if state.epoch > 0 {
						if pendingSnapshotOutputs.ownership == nil {
							pendingSnapshotOutputs.ownership = make(map[string]*outputOwnershipDirLRU)
						}
						lru := pendingSnapshotOutputs.ownership[canonRoot]
						if lru == nil {
							lru = newOutputOwnershipDirLRU()
							pendingSnapshotOutputs.ownership[canonRoot] = lru
						}
						lru.set(physKey, state, maxOutputOwnershipPathsPerDir)
					}
					delete(pinned, physKey)
				}
				if len(pinned) == 0 {
					delete(pendingSnapshotOutputs.pinnedOwnership, canonRoot)
				}
			}
		} else {
			refs[physKey] = n - 1
		}
	}
}

func unpinOutputOwnership(canonRoot, physKey string) {
	if canonRoot == "" || physKey == "" {
		return
	}
	pendingSnapshotOutputs.mu.Lock()
	unpinOutputOwnershipLocked(canonRoot, physKey)
	pendingSnapshotOutputs.mu.Unlock()
}

func isOutputOwnershipReclaimable(canonRoot, physKey string, ownerEpoch uint64) bool {
	if canonRoot == "" || physKey == "" {
		return true
	}
	pendingSnapshotOutputs.mu.Lock()
	var state outputOwnershipState
	var ok bool
	if pinned := pendingSnapshotOutputs.pinnedOwnership[canonRoot]; pinned != nil {
		state, ok = pinned[physKey]
	}
	if !ok {
		state, ok = pendingSnapshotOutputs.ownership[canonRoot].get(physKey)
	}
	pendingSnapshotOutputs.mu.Unlock()
	if ownerEpoch > 0 {
		return ok && state.epoch == ownerEpoch && !state.reused
	}
	if ok && state.reused {
		return false
	}
	return true
}

func clearOutputOwnershipIfMatch(canonRoot, physKey string, ownerEpoch uint64) {
	if canonRoot == "" || physKey == "" {
		return
	}
	pendingSnapshotOutputs.mu.Lock()
	if lru := pendingSnapshotOutputs.ownership[canonRoot]; lru != nil {
		if cur, ok := lru.get(physKey); ok && (ownerEpoch == 0 || cur.epoch == ownerEpoch) {
			lru.remove(physKey)
			if lru.len() == 0 {
				delete(pendingSnapshotOutputs.ownership, canonRoot)
			}
		}
	}
	if pinned := pendingSnapshotOutputs.pinnedOwnership[canonRoot]; pinned != nil {
		if cur, ok := pinned[physKey]; ok && (ownerEpoch == 0 || cur.epoch == ownerEpoch) {
			pinned[physKey] = outputOwnershipState{epoch: 0, reused: true}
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

type authenticatedSnapshotRootBinding struct {
	suppliedDir string
	canonRoot   string
	rootInfo    os.FileInfo
}

func captureAuthenticatedSnapshotRootBinding(dir string) (authenticatedSnapshotRootBinding, error) {
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return authenticatedSnapshotRootBinding{}, err
	}
	rootInfo, err := os.Lstat(canonRoot)
	if err != nil {
		return authenticatedSnapshotRootBinding{}, err
	}
	if !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		return authenticatedSnapshotRootBinding{}, fmt.Errorf("snapshots: snapshot root %q is not a physical directory", canonRoot)
	}
	return authenticatedSnapshotRootBinding{
		suppliedDir: dir,
		canonRoot:   canonRoot,
		rootInfo:    rootInfo,
	}, nil
}

func (b authenticatedSnapshotRootBinding) verify(label string) error {
	if b.canonRoot == "" {
		return nil
	}
	if b.suppliedDir != "" {
		curCanon, err := resolveSnapshotRootStrict(b.suppliedDir)
		if err != nil {
			return fmt.Errorf("snapshots: %s root %q failed binding check: %w", label, b.suppliedDir, err)
		}
		if curCanon != b.canonRoot {
			return fmt.Errorf("snapshots: %s root %q changed canonical target (%q -> %q)", label, b.suppliedDir, b.canonRoot, curCanon)
		}
	}
	if b.rootInfo != nil {
		curInfo, err := os.Lstat(b.canonRoot)
		if err != nil {
			return fmt.Errorf("snapshots: %s root %q unavailable: %w", label, b.canonRoot, err)
		}
		if !curInfo.IsDir() || curInfo.Mode()&os.ModeSymlink != 0 || !os.SameFile(b.rootInfo, curInfo) {
			return fmt.Errorf("snapshots: %s root %q changed directory identity", label, b.canonRoot)
		}
	}
	return nil
}

func openSnapshotRegularFileStrictBound(binding authenticatedSnapshotRootBinding, relPath string) (*os.File, string, string, os.FileInfo, error) {
	if err := binding.verify(relPath); err != nil {
		return nil, "", "", nil, err
	}
	normRel, _, physPath, err := resolveValidatedSnapshotPath(binding.canonRoot, relPath)
	if err != nil {
		return nil, "", "", nil, err
	}
	lstatInfo, err := os.Lstat(physPath)
	if err != nil {
		return nil, "", "", nil, err
	}
	if !lstatInfo.Mode().IsRegular() {
		return nil, "", "", nil, fmt.Errorf("snapshots: %q is not a regular file", normRel)
	}
	f, err := os.Open(physPath)
	if err != nil {
		return nil, "", "", nil, err
	}
	statInfo, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, "", "", nil, err
	}
	if !statInfo.Mode().IsRegular() || !os.SameFile(lstatInfo, statInfo) {
		_ = f.Close()
		return nil, "", "", nil, fmt.Errorf("snapshots: file %q changed identity while opening", normRel)
	}
	return f, normRel, physPath, statInfo, nil
}

func openSnapshotRegularFileStrict(dir, relPath string) (*os.File, string, string, string, os.FileInfo, error) {
	binding, err := captureAuthenticatedSnapshotRootBinding(dir)
	if err != nil {
		return nil, "", "", "", nil, err
	}
	f, normRel, physPath, statInfo, err := openSnapshotRegularFileStrictBound(binding, relPath)
	if err != nil {
		return nil, "", "", "", nil, err
	}
	return f, binding.canonRoot, normRel, physPath, statInfo, nil
}

func verifyAuthenticatedOpenFileUnchanged(f *os.File, preStat os.FileInfo, preFP verifiedSnapshotFileFingerprint, label string) error {
	if f == nil || preStat == nil {
		return nil
	}
	postStat, err := f.Stat()
	if err != nil {
		return err
	}
	if !postStat.Mode().IsRegular() || !os.SameFile(preStat, postStat) || postStat.Size() != preStat.Size() {
		return fmt.Errorf("snapshots: %q changed identity during verification", label)
	}
	postFP := snapshotFileFingerprint(postStat)
	if !snapshotFileIdentityMatches(preFP, postFP) {
		return fmt.Errorf("snapshots: %q changed identity during verification", label)
	}
	return nil
}

func verifyAuthenticatedSnapshotPathStillBound(canonRoot, normRel, physPath string, preStat os.FileInfo, label string) error {
	_, _, postPhys, postErr := resolveValidatedSnapshotPath(canonRoot, normRel)
	if postErr != nil || postPhys != physPath {
		return fmt.Errorf("snapshots: %q changed physical binding during verification (%q -> %q, err=%v)", label, physPath, postPhys, postErr)
	}
	postLstat, err := os.Lstat(physPath)
	if err != nil {
		return err
	}
	if !postLstat.Mode().IsRegular() || (preStat != nil && !os.SameFile(preStat, postLstat)) {
		return fmt.Errorf("snapshots: %q changed file identity during verification", label)
	}
	return nil
}

func resolveSnapshotRootStrict(dir string) (string, error) {
	return resolveSnapshotPathStrict(dir, true)
}

// resolveValidatedSnapshotPath validates that relPath is a clean relative path
// under canonRoot, walks every existing path component underneath canonRoot
// with os.Lstat, rejects dangling symlinks, leaf symlinks, non-directory
// intermediate components, and intra-root directory symlink aliases (such as
// dir/alternate -> dir/latest or dir/loop -> dir), and returns the normalized
// relative path, lexical absolute path, and authenticated physical path.
// External tiered-storage directory symlinks (such as dir/history ->
// /mnt/hdd/cold-history, resolving outside canonRoot) are permitted and
// resolved consistently through physPath across pending outputs, fetch locks,
// retirement, cache eviction, and manifest protection.
func resolveValidatedSnapshotPath(canonRoot, relPath string) (string, string, string, error) {
	if canonRoot == "" || relPath == "" {
		return "", "", "", errors.New("snapshots: empty snapshot root or relative path")
	}
	if strings.ContainsRune(relPath, '\x00') {
		return "", "", "", fmt.Errorf("snapshots: invalid relative snapshot path %q", relPath)
	}
	normRel := filepath.ToSlash(filepath.Clean(relPath))
	if normRel == "" || normRel == "." || filepath.IsAbs(normRel) || strings.HasPrefix(normRel, "/") || hasParentDir(normRel) {
		return "", "", "", fmt.Errorf("snapshots: invalid relative snapshot path %q", relPath)
	}
	if rootInfo, err := os.Lstat(canonRoot); err == nil {
		if rootInfo.Mode()&os.ModeSymlink != 0 || !rootInfo.IsDir() {
			return "", "", "", fmt.Errorf("snapshots: snapshot root %q is not a physical directory", canonRoot)
		}
	} else if !os.IsNotExist(err) {
		return "", "", "", fmt.Errorf("snapshots: inspect snapshot root %q: %w", canonRoot, err)
	}
	parts := strings.Split(normRel, "/")
	cur := canonRoot
	for i, part := range parts {
		if part == "" || part == "." || part == ".." {
			return "", "", "", fmt.Errorf("snapshots: invalid relative snapshot path %q", relPath)
		}
		cur = filepath.Join(cur, part)
		info, err := os.Lstat(cur)
		if os.IsNotExist(err) {
			if i+1 < len(parts) {
				cur = filepath.Join(append([]string{cur}, parts[i+1:]...)...)
			}
			break
		}
		if err != nil {
			return "", "", "", fmt.Errorf("snapshots: inspect snapshot path component %q: %w", filepath.ToSlash(strings.Join(parts[:i+1], "/")), err)
		}
		isLeaf := i == len(parts)-1
		if info.Mode()&os.ModeSymlink != 0 {
			if isLeaf {
				return "", "", "", fmt.Errorf("snapshots: refusing symlink leaf component %q in snapshot path %q", filepath.ToSlash(strings.Join(parts[:i+1], "/")), normRel)
			}
			resolvedDir, evalErr := filepath.EvalSymlinks(cur)
			if evalErr != nil {
				return "", "", "", fmt.Errorf("snapshots: refusing dangling or unresolvable symlink component %q in snapshot path %q: %w", filepath.ToSlash(strings.Join(parts[:i+1], "/")), normRel, evalErr)
			}
			resolvedDir = filepath.Clean(resolvedDir)
			targetInfo, statErr := os.Stat(resolvedDir)
			if statErr != nil || !targetInfo.IsDir() {
				return "", "", "", fmt.Errorf("snapshots: symlink component %q in snapshot path %q does not target a directory", filepath.ToSlash(strings.Join(parts[:i+1], "/")), normRel)
			}
			relToRoot, relErr := filepath.Rel(canonRoot, resolvedDir)
			if relErr == nil && relToRoot != ".." && !strings.HasPrefix(relToRoot, ".."+string(filepath.Separator)) {
				return "", "", "", fmt.Errorf("snapshots: refusing intra-root symlink alias component %q in snapshot path %q", filepath.ToSlash(strings.Join(parts[:i+1], "/")), normRel)
			}
			cur = resolvedDir
			continue
		}
		if !isLeaf && !info.IsDir() {
			return "", "", "", fmt.Errorf("snapshots: non-directory component %q in snapshot path %q", filepath.ToSlash(strings.Join(parts[:i+1], "/")), normRel)
		}
	}
	finalAbs := filepath.Join(canonRoot, filepath.FromSlash(normRel))
	relCheck, err := filepath.Rel(canonRoot, finalAbs)
	if err != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) || filepath.ToSlash(relCheck) != normRel {
		return "", "", "", fmt.Errorf("snapshots: snapshot path %q escapes root %q", relPath, canonRoot)
	}
	strictPhys, strictErr := resolveSnapshotPathStrict(finalAbs, false)
	if strictErr != nil {
		return "", "", "", strictErr
	}
	physPath := filepath.Clean(cur)
	if strictPhys != physPath {
		return "", "", "", fmt.Errorf("snapshots: snapshot path %q changed resolution during validation (%q != %q)", normRel, physPath, strictPhys)
	}
	return normRel, finalAbs, physPath, nil
}

func validateNoSymlinkRelativePath(canonRoot, relPath string) (string, string, error) {
	normRel, finalAbs, _, err := resolveValidatedSnapshotPath(canonRoot, relPath)
	return normRel, finalAbs, err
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

type createdOutputRecord struct {
	id         immutableFileIdentity
	ownerEpoch uint64
	physKey    string
	slot       *abandonedSlotReservation
	pinnedOwn  bool
}

type builtOutputCleanupCandidate struct {
	ref        SegmentRef
	ownerEpoch uint64
	physKey    string
	slot       *abandonedSlotReservation
	ownPinDir  string
}

func (c *builtOutputCleanupCandidate) releaseResources() {
	if c == nil {
		return
	}
	if c.ownPinDir != "" && c.physKey != "" {
		unpinOutputOwnership(c.ownPinDir, c.physKey)
		c.ownPinDir = ""
	}
	if c.slot != nil {
		c.slot.release()
		c.slot = nil
	}
}

func releaseCleanupCandidates(candidates []builtOutputCleanupCandidate) {
	for i := range candidates {
		candidates[i].releaseResources()
	}
}

type pendingOutputScope struct {
	dir                string
	noAbandonedCleanup bool

	mu        sync.Mutex
	pinCounts map[string]int
	pinIdents map[string]map[immutableFileIdentity]int
	created   map[string]createdOutputRecord
	released  bool
}

func newPendingOutputScope(dir string) *pendingOutputScope {
	return &pendingOutputScope{dir: canonicalSnapshotPath(dir)}
}

// newFetchOutputProtectionScope creates a long-lived destination-protection
// scope for resumable snapshot fetches. Verified downloads remain on disk for
// reuse rather than entering the failed-build abandoned-output reclamation
// queue, so they pin destination paths without consuming failed-build cleanup
// capacity slots (avoiding false saturation on >4,096-file fetches).
func newFetchOutputProtectionScope(dir string) *pendingOutputScope {
	return &pendingOutputScope{
		dir:                canonicalSnapshotPath(dir),
		noAbandonedCleanup: true,
	}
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
	mu         sync.Mutex
	dir        string
	manifest   *Manifest
	candidates []builtOutputCleanupCandidate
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
	cands := make([]builtOutputCleanupCandidate, 0, len(refs))
	for _, ref := range refs {
		if ref.Path != "" {
			cands = append(cands, builtOutputCleanupCandidate{ref: ref})
		}
	}
	c.AddCandidates(manifest, cands...)
}

func (c *deferredFailedOutputCleanup) AddCandidates(manifest *Manifest, candidates ...builtOutputCleanupCandidate) {
	if c == nil || len(candidates) == 0 {
		return
	}
	c.mu.Lock()
	if c.manifest == nil && manifest != nil {
		c.manifest = manifest
	}
	for _, cand := range candidates {
		if cand.ref.Path != "" {
			c.candidates = append(c.candidates, cand)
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
	candidates := c.candidates
	c.candidates = nil
	c.mu.Unlock()
	if dir == "" {
		return
	}
	if len(candidates) == 0 {
		maybeDrainSaturatedAbandonedOutputs(dir)
		return
	}
	byPath := make(map[string]builtOutputCleanupCandidate, len(candidates))
	order := make([]string, 0, len(candidates))
	for _, cand := range candidates {
		if cand.ref.Path == "" {
			cand.releaseResources()
			continue
		}
		if existing, dup := byPath[cand.ref.Path]; dup {
			keepNew := (existing.ref.Checksum == "" && cand.ref.Checksum != "") || (existing.ownerEpoch == 0 && cand.ownerEpoch > 0) || cand.ownerEpoch > existing.ownerEpoch
			if keepNew {
				// Preserve any held reservation slot or ownership pin from existing
				// if the newer record does not carry one, releasing duplicates.
				if cand.slot == nil && existing.slot != nil {
					cand.slot = existing.slot
					existing.slot = nil
				}
				if cand.ownPinDir == "" && existing.ownPinDir != "" && existing.physKey == cand.physKey {
					cand.ownPinDir = existing.ownPinDir
					existing.ownPinDir = ""
				}
				existing.releaseResources()
				byPath[cand.ref.Path] = cand
			} else {
				if existing.slot == nil && cand.slot != nil {
					existing.slot = cand.slot
					cand.slot = nil
					byPath[cand.ref.Path] = existing
				}
				if existing.ownPinDir == "" && cand.ownPinDir != "" && existing.physKey == cand.physKey {
					existing.ownPinDir = cand.ownPinDir
					cand.ownPinDir = ""
					byPath[cand.ref.Path] = existing
				}
				cand.releaseResources()
			}
			continue
		}
		byPath[cand.ref.Path] = cand
		order = append(order, cand.ref.Path)
	}
	batch := make([]builtOutputCleanupCandidate, 0, len(order))
	for _, p := range order {
		batch = append(batch, byPath[p])
	}
	reclaimUnreferencedBuiltOutputs(dir, manifest, batch...)
}

// queueOrRemoveUnreferencedBuiltOutput defers reclamation to an enclosing
// read-lease-holding caller when ctx carries a deferredFailedOutputCleanup for
// dir, or executes coordinated removal immediately otherwise.
func queueOrRemoveUnreferencedBuiltOutput(ctx context.Context, dir string, manifest *Manifest, ref SegmentRef) {
	if ref.Path == "" {
		return
	}
	queueOrReclaimUnreferencedBuiltOutputs(ctx, dir, manifest, builtOutputCleanupCandidate{ref: ref})
}

func queueOrReclaimUnreferencedBuiltOutcome(ctx context.Context, dir string, manifest *Manifest, ref SegmentRef, outcome immutableInstallOutcome) {
	if ref.Path == "" || outcome.reclaimed {
		return
	}
	queueOrReclaimUnreferencedBuiltOutputs(ctx, dir, manifest, outcome.cleanupCandidate(ref))
}

func reclaimUnreferencedBuiltOutcome(dir string, manifest *Manifest, ref SegmentRef, outcome immutableInstallOutcome) {
	if ref.Path == "" || outcome.reclaimed {
		return
	}
	reclaimUnreferencedBuiltOutputs(dir, manifest, outcome.cleanupCandidate(ref))
}

func queueOrReclaimUnreferencedBuiltOutputs(ctx context.Context, dir string, manifest *Manifest, candidates ...builtOutputCleanupCandidate) {
	if len(candidates) == 0 {
		return
	}
	if cleanup := deferredFailedOutputCleanupFromContext(ctx); cleanup != nil {
		if cleanup.dir == "" || normalizeImmutableReadCacheDir(cleanup.dir) == normalizeImmutableReadCacheDir(dir) {
			cleanup.AddCandidates(manifest, candidates...)
			return
		}
	}
	reclaimUnreferencedBuiltOutputs(dir, manifest, candidates...)
}

var (
	maxAbandonedOutputsPerDir   = 4096
	maxAbandonedOutputsTotal    = 16384
	errAbandonedOutputQueueFull = errors.New("snapshots: abandoned built-output reclamation queue is saturated; deferring new file installation until reader leases release")
)

// abandonedBuiltOutputs retains authenticated cleanup candidates that could not
// be unlinked immediately (for example because a PinHistoryReadView reader held
// historyReadLeaseGate, another build was active, or a transient I/O error
// occurred). Subsequent cleanups and PruneRetiredSegmentFiles passes drain this
// queue once retirement admission is available. New installations apply
// explicit backpressure (eager drain + errAbandonedOutputQueueFull) once
// maxAbandonedOutputsPerDir or maxAbandonedOutputsTotal is reached, so
// already-created candidates are never silently dropped.
var abandonedBuiltOutputs struct {
	mu            sync.Mutex
	byDir         map[string]map[string]builtOutputCleanupCandidate
	total         int
	reservedByDir map[string]int
	reservedTotal int
}

func abandonedCandidateQueueKey(canonRoot string, cand builtOutputCleanupCandidate) string {
	if cand.physKey != "" {
		return cand.physKey
	}
	return pendingOutputPathKey(canonRoot, cand.ref.Path)
}

func abandonedOutputQueueSaturatedLocked(canonRoot string) bool {
	if abandonedBuiltOutputs.total+abandonedBuiltOutputs.reservedTotal >= maxAbandonedOutputsTotal {
		return true
	}
	if canonRoot != "" && len(abandonedBuiltOutputs.byDir[canonRoot])+abandonedBuiltOutputs.reservedByDir[canonRoot] >= maxAbandonedOutputsPerDir {
		return true
	}
	return false
}

func abandonedOutputQueueSaturated(canonRoot string) bool {
	abandonedBuiltOutputs.mu.Lock()
	defer abandonedBuiltOutputs.mu.Unlock()
	return abandonedOutputQueueSaturatedLocked(canonRoot)
}

func maybeDrainSaturatedAbandonedOutputs(dir string) {
	canonRoot := normalizeImmutableReadCacheDir(dir)
	if !abandonedOutputQueueSaturated(canonRoot) {
		return
	}
	if canonRoot != "" {
		drainAbandonedBuiltOutputs(canonRoot)
	}
	if !abandonedOutputQueueSaturated(canonRoot) {
		return
	}
	abandonedBuiltOutputs.mu.Lock()
	globalFull := abandonedBuiltOutputs.total+abandonedBuiltOutputs.reservedTotal >= maxAbandonedOutputsTotal
	var dirs []string
	if globalFull {
		dirs = make([]string, 0, len(abandonedBuiltOutputs.byDir))
		for d := range abandonedBuiltOutputs.byDir {
			if d != canonRoot {
				dirs = append(dirs, d)
			}
		}
	}
	abandonedBuiltOutputs.mu.Unlock()
	for _, d := range dirs {
		drainAbandonedBuiltOutputs(d)
	}
}

// abandonedSlotReservation tracks one reserved abandoned-output capacity slot
// in abandonedBuiltOutputs so a failed scope or standalone writer can transfer
// reserved capacity atomically into queued capacity under abandonedBuiltOutputs.mu
// without ever opening an accounting gap that could overflow per-dir or global caps.
type abandonedSlotReservation struct {
	canonRoot string
	released  bool
}

func (r *abandonedSlotReservation) consumeLocked() bool {
	if r == nil || r.released {
		return false
	}
	r.released = true
	if r.canonRoot != "" {
		if n := abandonedBuiltOutputs.reservedByDir[r.canonRoot]; n <= 1 {
			delete(abandonedBuiltOutputs.reservedByDir, r.canonRoot)
		} else {
			abandonedBuiltOutputs.reservedByDir[r.canonRoot] = n - 1
		}
	}
	if abandonedBuiltOutputs.reservedTotal > 0 {
		abandonedBuiltOutputs.reservedTotal--
	}
	return true
}

func (r *abandonedSlotReservation) release() {
	if r == nil {
		return
	}
	abandonedBuiltOutputs.mu.Lock()
	r.consumeLocked()
	abandonedBuiltOutputs.mu.Unlock()
}

func reserveAbandonedOutputSlot(canonRoot string) (*abandonedSlotReservation, error) {
	tryAcquire := func() (*abandonedSlotReservation, bool) {
		abandonedBuiltOutputs.mu.Lock()
		defer abandonedBuiltOutputs.mu.Unlock()
		if abandonedOutputQueueSaturatedLocked(canonRoot) {
			return nil, false
		}
		if abandonedBuiltOutputs.reservedByDir == nil {
			abandonedBuiltOutputs.reservedByDir = make(map[string]int)
		}
		if canonRoot != "" {
			abandonedBuiltOutputs.reservedByDir[canonRoot]++
		}
		abandonedBuiltOutputs.reservedTotal++
		return &abandonedSlotReservation{canonRoot: canonRoot}, true
	}
	if slot, ok := tryAcquire(); ok {
		return slot, nil
	}
	maybeDrainSaturatedAbandonedOutputs(canonRoot)
	if slot, ok := tryAcquire(); ok {
		return slot, nil
	}
	return nil, errAbandonedOutputQueueFull
}

func ensureAbandonedOutputCapacity(canonRoot string) error {
	slot, err := reserveAbandonedOutputSlot(canonRoot)
	if err != nil {
		return err
	}
	slot.release()
	return nil
}

func enqueueAbandonedBuiltOutput(canonRoot string, cand builtOutputCleanupCandidate) {
	if canonRoot == "" || cand.ref.Path == "" {
		cand.releaseResources()
		return
	}
	qKey := abandonedCandidateQueueKey(canonRoot, cand)
	if qKey == "" {
		cand.releaseResources()
		return
	}
	slot := cand.slot
	ownPinDir := cand.ownPinDir
	stored := cand
	stored.slot = nil
	stored.ownPinDir = ""

	// Strict lock order: abandonedBuiltOutputs.mu -> pendingSnapshotOutputs.mu.
	// Transfer reserved capacity into queued capacity AND adopt/install ownership
	// pin atomically under abandonedBuiltOutputs.mu so neither a concurrent
	// builder nor a concurrent dequeue can observe an accounting or pin gap.
	abandonedBuiltOutputs.mu.Lock()
	if slot != nil {
		slot.consumeLocked()
	}
	if abandonedBuiltOutputs.byDir == nil {
		abandonedBuiltOutputs.byDir = make(map[string]map[string]builtOutputCleanupCandidate)
	}
	dirMap := abandonedBuiltOutputs.byDir[canonRoot]
	if dirMap == nil {
		dirMap = make(map[string]builtOutputCleanupCandidate)
		abandonedBuiltOutputs.byDir[canonRoot] = dirMap
	}
	pendingSnapshotOutputs.mu.Lock()
	if existing, exists := dirMap[qKey]; exists {
		if stored.ownerEpoch >= existing.ownerEpoch {
			oldHasPin := existing.physKey != "" && existing.ownerEpoch > 0
			newNeedsPin := stored.physKey != "" && stored.ownerEpoch > 0
			if newNeedsPin {
				if ownPinDir == canonRoot && stored.physKey != "" {
					// Adopt caller's already-held pin directly (zero gap).
					ownPinDir = ""
				} else {
					pinOutputOwnershipLocked(canonRoot, stored.physKey, stored.ownerEpoch)
				}
			}
			if oldHasPin {
				unpinOutputOwnershipLocked(canonRoot, existing.physKey)
			}
			dirMap[qKey] = stored
		}
		if ownPinDir != "" && stored.physKey != "" {
			unpinOutputOwnershipLocked(ownPinDir, stored.physKey)
		}
		pendingSnapshotOutputs.mu.Unlock()
		abandonedBuiltOutputs.mu.Unlock()
		return
	}
	// Never silently drop an already-created output candidate: backpressure and
	// atomic reserved->queued slot conversion guarantee queued + reserved stays
	// strictly bounded by maxAbandonedOutputsPerDir and maxAbandonedOutputsTotal.
	if stored.physKey != "" && stored.ownerEpoch > 0 {
		if ownPinDir == canonRoot {
			// Adopt caller's existing ownership pin directly into the queue.
			ownPinDir = ""
		} else {
			pinOutputOwnershipLocked(canonRoot, stored.physKey, stored.ownerEpoch)
		}
	}
	if ownPinDir != "" && stored.physKey != "" {
		unpinOutputOwnershipLocked(ownPinDir, stored.physKey)
	}
	dirMap[qKey] = stored
	abandonedBuiltOutputs.total++
	pendingSnapshotOutputs.mu.Unlock()
	abandonedBuiltOutputs.mu.Unlock()
}

func dequeueAbandonedBuiltOutput(canonRoot, qKey string, ownerEpoch uint64) {
	if canonRoot == "" || qKey == "" {
		return
	}
	// Strict lock order: abandonedBuiltOutputs.mu -> pendingSnapshotOutputs.mu.
	abandonedBuiltOutputs.mu.Lock()
	if dirMap := abandonedBuiltOutputs.byDir[canonRoot]; dirMap != nil {
		if cur, ok := dirMap[qKey]; ok && (ownerEpoch == 0 || cur.ownerEpoch == ownerEpoch) {
			delete(dirMap, qKey)
			abandonedBuiltOutputs.total--
			if len(dirMap) == 0 {
				delete(abandonedBuiltOutputs.byDir, canonRoot)
			}
			if cur.physKey != "" && cur.ownerEpoch > 0 {
				pendingSnapshotOutputs.mu.Lock()
				unpinOutputOwnershipLocked(canonRoot, cur.physKey)
				pendingSnapshotOutputs.mu.Unlock()
			}
		}
	}
	abandonedBuiltOutputs.mu.Unlock()
}

func pendingAbandonedBuiltOutputCount(dir string) int {
	canonRoot := normalizeImmutableReadCacheDir(dir)
	if canonRoot == "" {
		return 0
	}
	abandonedBuiltOutputs.mu.Lock()
	n := len(abandonedBuiltOutputs.byDir[canonRoot])
	abandonedBuiltOutputs.mu.Unlock()
	return n
}

func drainAbandonedBuiltOutputs(dir string) {
	canonRoot := normalizeImmutableReadCacheDir(dir)
	if canonRoot == "" {
		return
	}
	// Fast non-blocking probes: avoid snapshotting and stat'ing all Q queued
	// candidates when a reader holds historyReadLeaseGate or a directory-wide
	// build is active.
	if hasPendingSnapshotBuild(canonRoot) {
		return
	}
	probeRelease, ok := tryHistoryRetirement()
	if !ok {
		return
	}
	probeRelease()
	abandonedBuiltOutputs.mu.Lock()
	dirMap := abandonedBuiltOutputs.byDir[canonRoot]
	if len(dirMap) == 0 {
		abandonedBuiltOutputs.mu.Unlock()
		return
	}
	snapshot := make([]builtOutputCleanupCandidate, 0, len(dirMap))
	for _, cand := range dirMap {
		snapshot = append(snapshot, cand)
	}
	abandonedBuiltOutputs.mu.Unlock()

	outcomes, _ := attemptRemoveUnreferencedBuiltOutputsBatchWithStatus(canonRoot, nil, snapshot)
	for i, cand := range snapshot {
		if outcomes[i] == builtOutputReclaimDone {
			dequeueAbandonedBuiltOutput(canonRoot, abandonedCandidateQueueKey(canonRoot, cand), cand.ownerEpoch)
		}
	}
}

func reclaimUnreferencedBuiltOutput(dir string, manifest *Manifest, cand builtOutputCleanupCandidate) {
	reclaimUnreferencedBuiltOutputs(dir, manifest, cand)
}

func reclaimUnreferencedBuiltOutputs(dir string, manifest *Manifest, candidates ...builtOutputCleanupCandidate) {
	if dir == "" {
		releaseCleanupCandidates(candidates)
		return
	}
	canonRoot := normalizeImmutableReadCacheDir(dir)
	batch := make([]builtOutputCleanupCandidate, 0, len(candidates))
	for _, cand := range candidates {
		if cand.ref.Path != "" {
			batch = append(batch, cand)
		} else {
			cand.releaseResources()
		}
	}
	batchBlocked := false
	if len(batch) > 0 {
		var outcomes []builtOutputReclaimOutcome
		outcomes, batchBlocked = attemptRemoveUnreferencedBuiltOutputsBatchWithStatus(dir, manifest, batch)
		for i := range batch {
			cand := batch[i]
			if outcomes[i] == builtOutputReclaimRetry {
				if canonRoot != "" {
					enqueueAbandonedBuiltOutput(canonRoot, cand)
				} else {
					cand.releaseResources()
				}
			} else {
				if canonRoot != "" {
					dequeueAbandonedBuiltOutput(canonRoot, abandonedCandidateQueueKey(canonRoot, cand), cand.ownerEpoch)
				}
				cand.releaseResources()
			}
		}
	}
	if canonRoot != "" && !batchBlocked {
		drainAbandonedBuiltOutputs(canonRoot)
	}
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
	s.RecordCreatedWithOwnership(relPath, 0, "", 0, "")
}

func (s *pendingOutputScope) RecordCreatedWithIdentity(relPath string, size uint64, checksum string) {
	s.RecordCreatedWithOwnership(relPath, size, checksum, 0, "")
}

func (s *pendingOutputScope) RecordCreatedWithOwnership(relPath string, size uint64, checksum string, ownerEpoch uint64, physKey string) {
	s.RecordCreatedWithOwnershipAndSlot(relPath, size, checksum, ownerEpoch, physKey, nil)
}

// RecordCreatedWithOwnershipAndSlot records relPath as newly created by s,
// atomically adopting slot and pinning ownership under s.mu ->
// pendingSnapshotOutputs.mu so a concurrent Release() can never interleave and
// leak a pinnedOwnership entry. Returns true if s adopted slot.
func (s *pendingOutputScope) RecordCreatedWithOwnershipAndSlot(relPath string, size uint64, checksum string, ownerEpoch uint64, physKey string, slot *abandonedSlotReservation) bool {
	if s == nil || relPath == "" {
		return false
	}
	relPath = filepath.ToSlash(filepath.Clean(relPath))
	id := normalizeImmutableIdentity(size, checksum)
	var extraSlot *abandonedSlotReservation
	adoptedSlot := false

	s.mu.Lock()
	if s.released {
		s.mu.Unlock()
		return false
	}
	if s.created == nil {
		s.created = make(map[string]createdOutputRecord)
	}
	existing, exists := s.created[relPath]
	next := existing
	if !exists || (existing.id.checksum == "" && id.checksum != "") || id.checksum != "" {
		next.id = id
	}
	if ownerEpoch > 0 && (next.ownerEpoch == 0 || ownerEpoch > next.ownerEpoch) {
		next.ownerEpoch = ownerEpoch
	}
	if physKey != "" {
		next.physKey = physKey
	}
	if slot != nil && !s.noAbandonedCleanup {
		if next.slot == nil {
			next.slot = slot
			adoptedSlot = true
		} else {
			extraSlot = slot
			adoptedSlot = true
		}
	}
	if s.dir != "" && next.ownerEpoch > 0 && next.physKey != "" && !s.noAbandonedCleanup {
		pendingSnapshotOutputs.mu.Lock()
		if !next.pinnedOwn {
			pinOutputOwnershipLocked(s.dir, next.physKey, next.ownerEpoch)
			next.pinnedOwn = true
		} else if existing.physKey != "" && existing.physKey != next.physKey {
			pinOutputOwnershipLocked(s.dir, next.physKey, next.ownerEpoch)
			unpinOutputOwnershipLocked(s.dir, existing.physKey)
		}
		pendingSnapshotOutputs.mu.Unlock()
	}
	s.created[relPath] = next
	s.mu.Unlock()

	if extraSlot != nil {
		extraSlot.release()
	}
	return adoptedSlot
}

func (s *pendingOutputScope) adoptTransferredCreated(relPath string, rec createdOutputRecord, srcDir string) {
	if s == nil || relPath == "" {
		if rec.pinnedOwn && srcDir != "" && rec.physKey != "" {
			unpinOutputOwnership(srcDir, rec.physKey)
		}
		if rec.slot != nil {
			rec.slot.release()
		}
		return
	}
	relPath = filepath.ToSlash(filepath.Clean(relPath))
	var releaseSlot *abandonedSlotReservation

	s.mu.Lock()
	if s.released || s.noAbandonedCleanup {
		s.mu.Unlock()
		if rec.pinnedOwn && srcDir != "" && rec.physKey != "" {
			unpinOutputOwnership(srcDir, rec.physKey)
		}
		if rec.slot != nil {
			rec.slot.release()
		}
		return
	}
	if s.created == nil {
		s.created = make(map[string]createdOutputRecord)
	}
	existing, exists := s.created[relPath]
	next := existing
	if !exists || (existing.id.checksum == "" && rec.id.checksum != "") || rec.id.checksum != "" {
		next.id = rec.id
	}
	if rec.ownerEpoch > 0 && (next.ownerEpoch == 0 || rec.ownerEpoch > next.ownerEpoch) {
		next.ownerEpoch = rec.ownerEpoch
	}
	if rec.physKey != "" {
		next.physKey = rec.physKey
	}
	if rec.slot != nil {
		if next.slot == nil {
			next.slot = rec.slot
		} else {
			releaseSlot = rec.slot
		}
	}
	// Transfer ownership pin atomically under s.mu -> pendingSnapshotOutputs.mu.
	if s.dir != "" && next.ownerEpoch > 0 && next.physKey != "" {
		pendingSnapshotOutputs.mu.Lock()
		transferredMatches := rec.pinnedOwn && srcDir == s.dir && rec.physKey == next.physKey
		if !next.pinnedOwn {
			if transferredMatches {
				next.pinnedOwn = true
				rec.pinnedOwn = false
			} else {
				pinOutputOwnershipLocked(s.dir, next.physKey, next.ownerEpoch)
				next.pinnedOwn = true
			}
		} else if existing.physKey != "" && existing.physKey != next.physKey {
			if transferredMatches {
				rec.pinnedOwn = false
			} else {
				pinOutputOwnershipLocked(s.dir, next.physKey, next.ownerEpoch)
			}
			unpinOutputOwnershipLocked(s.dir, existing.physKey)
		}
		if rec.pinnedOwn && srcDir != "" && rec.physKey != "" {
			unpinOutputOwnershipLocked(srcDir, rec.physKey)
			rec.pinnedOwn = false
		}
		pendingSnapshotOutputs.mu.Unlock()
	} else if rec.pinnedOwn && srcDir != "" && rec.physKey != "" {
		pendingSnapshotOutputs.mu.Lock()
		unpinOutputOwnershipLocked(srcDir, rec.physKey)
		pendingSnapshotOutputs.mu.Unlock()
		rec.pinnedOwn = false
	}
	s.created[relPath] = next
	s.mu.Unlock()

	if releaseSlot != nil {
		releaseSlot.release()
	}
}

func (s *pendingOutputScope) takeCreatedForHandoff() (string, map[string]createdOutputRecord) {
	if s == nil {
		return "", nil
	}
	s.mu.Lock()
	dir := s.dir
	created := s.created
	s.created = nil
	s.mu.Unlock()
	return dir, created
}

// CreatedRefs returns SegmentRefs (including authenticated size/checksum
// identity when recorded) for every path newly created within s.
func (s *pendingOutputScope) CreatedRefs() []SegmentRef {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	out := make([]SegmentRef, 0, len(s.created))
	for p, rec := range s.created {
		out = append(out, SegmentRef{
			Path:     p,
			Size:     rec.id.size,
			Checksum: rec.id.checksum,
		})
	}
	s.mu.Unlock()
	return out
}

// CreatedCandidates returns full ownership-authenticated cleanup candidates for
// every path newly created within s.
func (s *pendingOutputScope) CreatedCandidates() []builtOutputCleanupCandidate {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	out := make([]builtOutputCleanupCandidate, 0, len(s.created))
	for p, rec := range s.created {
		out = append(out, builtOutputCleanupCandidate{
			ref: SegmentRef{
				Path:     p,
				Size:     rec.id.size,
				Checksum: rec.id.checksum,
			},
			ownerEpoch: rec.ownerEpoch,
			physKey:    rec.physKey,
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

func (s *pendingOutputScope) createdRecord(relPath string) (createdOutputRecord, bool) {
	if s == nil || relPath == "" {
		return createdOutputRecord{}, false
	}
	relPath = filepath.ToSlash(filepath.Clean(relPath))
	s.mu.Lock()
	rec, ok := s.created[relPath]
	s.mu.Unlock()
	return rec, ok
}

// handoffPendingOutputsToContext transfers both pending pins and newly-created
// provenance (including authenticated file identities, ownership pins, and
// abandoned-output slot reservations) from localScope into any enclosing parent
// scope in ctx before localScope releases, maintaining zero-gap ownership,
// reservation accounting, and creation provenance.
func handoffPendingOutputsToContext(ctx context.Context, dir string, localScope *pendingOutputScope, refs ...SegmentRef) {
	parent := pendingOutputScopeFromContext(ctx)
	if parent == nil {
		return
	}
	norm := canonicalSnapshotPath(dir)
	if parent.dir != "" && parent.dir != norm {
		return
	}
	var srcDir string
	var created map[string]createdOutputRecord
	if localScope != nil {
		srcDir, created = localScope.takeCreatedForHandoff()
	}
	for _, ref := range refs {
		if ref.Path == "" {
			continue
		}
		parent.EnsurePinnedWithIdentity(ref.Path, ref.Size, ref.Checksum)
		normPath := filepath.ToSlash(filepath.Clean(ref.Path))
		if rec, ok := created[normPath]; ok {
			if rec.id.checksum == "" && ref.Checksum != "" {
				rec.id = normalizeImmutableIdentity(ref.Size, ref.Checksum)
			}
			parent.adoptTransferredCreated(normPath, rec, srcDir)
			delete(created, normPath)
		}
	}
	for p, rec := range created {
		parent.EnsurePinnedWithIdentity(p, rec.id.size, rec.id.checksum)
		parent.adoptTransferredCreated(p, rec, srcDir)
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

// ReleaseForCleanup releases s's pending-output deletion pins so the failed
// outputs can be unlinked, while atomically transferring every created file's
// reserved abandoned-output slot and ownership pin into the returned cleanup
// candidates (zero capacity gap and zero ownership-eviction gap). Subsequent
// calls to Release() on s become no-ops.
func (s *pendingOutputScope) ReleaseForCleanup() []builtOutputCleanupCandidate {
	if s == nil || s.dir == "" {
		return nil
	}
	s.mu.Lock()
	if s.released {
		s.mu.Unlock()
		return nil
	}
	s.released = true
	counts := s.pinCounts
	idents := s.pinIdents
	created := s.created
	s.pinCounts = nil
	s.pinIdents = nil
	s.created = nil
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
	dir := s.dir
	s.mu.Unlock()

	if len(created) == 0 {
		return nil
	}
	out := make([]builtOutputCleanupCandidate, 0, len(created))
	for p, rec := range created {
		cand := builtOutputCleanupCandidate{
			ref: SegmentRef{
				Path:     p,
				Size:     rec.id.size,
				Checksum: rec.id.checksum,
			},
			ownerEpoch: rec.ownerEpoch,
			physKey:    rec.physKey,
			slot:       rec.slot,
		}
		if rec.pinnedOwn && dir != "" && rec.physKey != "" {
			cand.ownPinDir = dir
		}
		out = append(out, cand)
	}
	return out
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
	created := s.created
	s.pinCounts = nil
	s.pinIdents = nil
	s.created = nil
	var slots []*abandonedSlotReservation
	needOutputsLock := len(counts) > 0 || len(idents) > 0
	for _, rec := range created {
		if rec.pinnedOwn && rec.physKey != "" {
			needOutputsLock = true
		}
		if rec.slot != nil {
			slots = append(slots, rec.slot)
		}
	}
	if needOutputsLock {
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
		for _, rec := range created {
			if rec.pinnedOwn && rec.physKey != "" {
				unpinOutputOwnershipLocked(s.dir, rec.physKey)
			}
		}
		pendingSnapshotOutputs.mu.Unlock()
	}
	s.mu.Unlock()
	for _, slot := range slots {
		slot.release()
	}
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
	fin, ok, _ := beginPendingOutputDeleteWithReason(dir, relPath)
	return fin, ok
}

func beginPendingOutputDeleteWithReason(dir, relPath string) (finish func(), ok bool, buildBlocked bool) {
	norm := normalizeImmutableReadCacheDir(dir)
	if norm == "" || relPath == "" {
		return func() {}, true, false
	}
	pathKey := pendingOutputPathKey(norm, relPath)
	pendingSnapshotOutputs.mu.Lock()
	if pendingSnapshotOutputs.activeBuild[norm] > 0 {
		pendingSnapshotOutputs.mu.Unlock()
		return nil, false, true
	}
	if pendingSnapshotOutputs.byDir[norm][pathKey] > 0 {
		pendingSnapshotOutputs.mu.Unlock()
		return nil, false, false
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
	if lru := pendingSnapshotOutputs.verifiedStat[norm]; lru != nil {
		lru.remove(pathKey)
		if lru.len() == 0 {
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
	}, true, false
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
	fp      verifiedSnapshotFileFingerprint
	digest  [32]byte
	hasHash bool
}

type protectedManifestDirBinding struct {
	relDir            string
	resolved          string
	isExternalSymlink bool
}

type protectedManifestBasePath struct {
	relPath  string
	physPath string
}

type protectedManifestDirIndex struct {
	prodValid           bool
	prodExists          bool
	prodWriteEpoch      uint64
	prodFileFP          verifiedSnapshotFileFingerprint
	prodRawDigest       [32]byte
	prodHasDigest       bool
	prodManifest        *Manifest
	prodByPath          map[string][]SegmentRef
	prodByPhys          map[string][]SegmentRef
	prodDirBindings     []protectedManifestDirBinding
	prodSymlinkBindings []protectedManifestDirBinding
	prodPathsByBase     map[string][]protectedManifestBasePath

	pubValid           bool
	pubStampsValid     bool
	pubDirExists       bool
	pubEpoch           uint64
	pubDirFP           verifiedSnapshotFileFingerprint
	pubStamps          []cachedPublishedManifestStamp
	pubByPath          map[string][]SegmentRef
	pubByPhys          map[string][]SegmentRef
	pubDirBindings     []protectedManifestDirBinding
	pubSymlinkBindings []protectedManifestDirBinding
	pubPathsByBase     map[string][]protectedManifestBasePath
}

type protectedManifestBatchSnapshot struct {
	index          *protectedManifestDirIndex
	prodExists     bool
	prodWriteEpoch uint64
	prodFileFP     verifiedSnapshotFileFingerprint
	prodRawDigest  [32]byte
	prodHasDigest  bool
	pubDirExists   bool
	pubEpoch       uint64
	pubDirFP       verifiedSnapshotFileFingerprint
	pubStamps      []cachedPublishedManifestStamp
}

var testAfterProdManifestLoadInBatchRefreshHook func(canonRoot string)

const maxProtectedManifestIndexDirs = 64

var (
	publishedManifestCacheEpoch          atomic.Uint64
	protectedManifestCachePublishedOps   atomic.Uint64
	protectedManifestCacheDirResolutions atomic.Uint64
	protectedManifestPathCache           = struct {
		byDir map[string]*protectedManifestDirIndex
	}{}
)

func invalidatePublishedManifestPathCache() {
	publishedManifestCacheEpoch.Add(1)
}

func resolveValidatedSnapshotDir(canonRoot, relDir string) (string, bool, error) {
	if relDir == "" || relDir == "." {
		return canonRoot, false, nil
	}
	parts := strings.Split(filepath.ToSlash(filepath.Clean(relDir)), "/")
	cur := canonRoot
	hasExternalSymlink := false
	for i, part := range parts {
		if part == "" || part == "." || part == ".." {
			return "", false, fmt.Errorf("snapshots: invalid snapshot directory %q", relDir)
		}
		cur = filepath.Join(cur, part)
		info, err := os.Lstat(cur)
		if os.IsNotExist(err) {
			if i+1 < len(parts) {
				cur = filepath.Join(append([]string{cur}, parts[i+1:]...)...)
			}
			break
		}
		if err != nil {
			return "", false, fmt.Errorf("snapshots: inspect snapshot directory component %q: %w", filepath.ToSlash(strings.Join(parts[:i+1], "/")), err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			resolvedDir, evalErr := filepath.EvalSymlinks(cur)
			if evalErr != nil {
				return "", false, fmt.Errorf("snapshots: refusing dangling or unresolvable symlink directory %q: %w", filepath.ToSlash(strings.Join(parts[:i+1], "/")), evalErr)
			}
			resolvedDir = filepath.Clean(resolvedDir)
			targetInfo, statErr := os.Stat(resolvedDir)
			if statErr != nil || !targetInfo.IsDir() {
				return "", false, fmt.Errorf("snapshots: symlink directory %q does not target a directory", filepath.ToSlash(strings.Join(parts[:i+1], "/")))
			}
			relToRoot, relErr := filepath.Rel(canonRoot, resolvedDir)
			if relErr == nil && relToRoot != ".." && !strings.HasPrefix(relToRoot, ".."+string(filepath.Separator)) {
				return "", false, fmt.Errorf("snapshots: refusing intra-root symlink alias directory %q", filepath.ToSlash(strings.Join(parts[:i+1], "/")))
			}
			hasExternalSymlink = true
			cur = resolvedDir
			continue
		}
		if !info.IsDir() {
			return "", false, fmt.Errorf("snapshots: non-directory component %q in snapshot directory %q", filepath.ToSlash(strings.Join(parts[:i+1], "/")), relDir)
		}
	}
	resolved := filepath.Clean(cur)
	if !hasExternalSymlink && resolved != filepath.Clean(filepath.Join(canonRoot, filepath.FromSlash(relDir))) {
		hasExternalSymlink = true
	}
	return resolved, hasExternalSymlink, nil
}

func resolveRefPhysicalPathStrictCached(canonRoot, relPath string, dirCache map[string]string, bindings *[]protectedManifestDirBinding) (string, error) {
	phys, _, err := resolveRefPhysicalPathStrictCachedWithInfo(canonRoot, relPath, dirCache, bindings)
	return phys, err
}

func resolveRefPhysicalPathStrictCachedWithInfo(canonRoot, relPath string, dirCache map[string]string, bindings *[]protectedManifestDirBinding) (string, os.FileInfo, error) {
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
	protectedManifestCacheLeafStats.Add(1)
	leafInfo, lErr := os.Lstat(leafPath)
	if lErr == nil {
		if leafInfo.Mode()&os.ModeSymlink != 0 {
			return "", nil, fmt.Errorf("snapshots: refusing symlink leaf component %q in snapshot path %q", normRel, relPath)
		}
	} else if !os.IsNotExist(lErr) {
		return "", nil, fmt.Errorf("snapshots: inspect manifest reference leaf %q: %w", normRel, lErr)
	} else {
		leafInfo = nil
	}
	return leafPath, leafInfo, nil
}

func protectedManifestBaseKey(relPath string) string {
	return strings.ToLower(filepath.Base(filepath.ToSlash(filepath.Clean(relPath))))
}

func flipFirstASCIILetterCase(s string) (string, bool) {
	b := []byte(s)
	for i, c := range b {
		if c >= 'a' && c <= 'z' {
			b[i] = c - ('a' - 'A')
			return string(b), true
		}
		if c >= 'A' && c <= 'Z' {
			b[i] = c + ('a' - 'A')
			return string(b), true
		}
	}
	return s, false
}

// isDirectoryCaseInsensitive performs a read-only probe (no disk writes) to
// determine whether dir resides on a case-insensitive filesystem. Used only on
// the rare missing-leaf case-folding path when two paths differ solely in case.
func isDirectoryCaseInsensitive(dir string) bool {
	cur := filepath.Clean(dir)
	for {
		info, err := os.Lstat(cur)
		if err != nil {
			parent := filepath.Dir(cur)
			if parent == cur {
				return false
			}
			cur = parent
			continue
		}
		base := filepath.Base(cur)
		if flipped, ok := flipFirstASCIILetterCase(base); ok {
			alt := filepath.Join(filepath.Dir(cur), flipped)
			if altInfo, altErr := os.Lstat(alt); altErr == nil && os.SameFile(info, altInfo) {
				return true
			}
			return false
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return false
		}
		cur = parent
	}
}

func filterExternalSymlinkBindings(bindings []protectedManifestDirBinding) []protectedManifestDirBinding {
	var out []protectedManifestDirBinding
	for _, b := range bindings {
		if b.isExternalSymlink {
			out = append(out, b)
		}
	}
	return out
}

func verifyProtectedDirBindings(canonRoot string, bindings []protectedManifestDirBinding) (bool, error) {
	return verifyDirBindingsWithCounter(canonRoot, bindings, true)
}

func verifySnapshotDirBindings(canonRoot string, bindings []protectedManifestDirBinding) (bool, error) {
	return verifyDirBindingsWithCounter(canonRoot, bindings, true)
}

func verifyDirBindingsWithCounter(canonRoot string, bindings []protectedManifestDirBinding, countCacheResolutions bool) (bool, error) {
	for _, b := range bindings {
		if b.relDir == "." || b.relDir == "" {
			if canonRoot != b.resolved {
				return false, nil
			}
			continue
		}
		if countCacheResolutions {
			protectedManifestCacheDirResolutions.Add(1)
		}
		resolved, _, err := resolveValidatedSnapshotDir(canonRoot, b.relDir)
		if err != nil {
			return false, fmt.Errorf("snapshots: re-authenticate snapshot directory %q: %w", b.relDir, err)
		}
		if resolved != b.resolved {
			return false, nil
		}
	}
	return true, nil
}

func verifyProtectedBasePaths(canonRoot string, basePaths []protectedManifestBasePath) (bool, error) {
	if len(basePaths) == 0 {
		return true, nil
	}
	dirCache := make(map[string]string, len(basePaths))
	_, ok, err := verifyProtectedBasePathsWithCache(canonRoot, basePaths, dirCache)
	return ok, err
}

func verifyProtectedBasePathsWithCache(canonRoot string, basePaths []protectedManifestBasePath, dirCache map[string]string) ([]os.FileInfo, bool, error) {
	if len(basePaths) == 0 {
		return nil, true, nil
	}
	if dirCache == nil {
		dirCache = make(map[string]string, len(basePaths))
	}
	var infos []os.FileInfo
	for _, bp := range basePaths {
		phys, info, err := resolveRefPhysicalPathStrictCachedWithInfo(canonRoot, bp.relPath, dirCache, nil)
		if err != nil {
			return nil, false, err
		}
		if phys != bp.physPath {
			return nil, false, nil
		}
		if info != nil {
			infos = append(infos, info)
		}
	}
	return infos, true, nil
}

var (
	protectedManifestAliasComparisons atomic.Int64
	protectedManifestPubStampProbes   atomic.Int64
)

type snapshotFileIDKey struct {
	dev uint64
	ino uint64
}

func snapshotFileID(info os.FileInfo) (snapshotFileIDKey, bool) {
	if info == nil {
		return snapshotFileIDKey{}, false
	}
	v := reflect.ValueOf(info.Sys())
	if v.Kind() == reflect.Pointer && !v.IsNil() {
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return snapshotFileIDKey{}, false
	}
	devF := v.FieldByName("Dev")
	inoF := v.FieldByName("Ino")
	if !devF.IsValid() || !inoF.IsValid() {
		return snapshotFileIDKey{}, false
	}
	var dev, ino uint64
	switch {
	case devF.CanUint():
		dev = devF.Uint()
	case devF.CanInt():
		dev = uint64(devF.Int())
	default:
		return snapshotFileIDKey{}, false
	}
	switch {
	case inoF.CanUint():
		ino = inoF.Uint()
	case inoF.CanInt():
		ino = uint64(inoF.Int())
	default:
		return snapshotFileIDKey{}, false
	}
	if ino == 0 {
		return snapshotFileIDKey{}, false
	}
	return snapshotFileIDKey{dev: dev, ino: ino}, true
}

// snapshotFileIdentitySet indexes os.FileInfo entries by OS (dev, ino) file
// identity for O(1) alias / hardlink / case-insensitive checks with an
// os.SameFile confirmation, falling back to linear os.SameFile only on
// platforms or mock FileInfos that omit Dev/Ino fields.
type snapshotFileIdentitySet struct {
	byID     map[snapshotFileIDKey]os.FileInfo
	fallback []os.FileInfo
}

func (s *snapshotFileIdentitySet) add(info os.FileInfo) {
	if s == nil || info == nil {
		return
	}
	if id, ok := snapshotFileID(info); ok {
		if s.byID == nil {
			s.byID = make(map[snapshotFileIDKey]os.FileInfo, 8)
		}
		s.byID[id] = info
		return
	}
	s.fallback = append(s.fallback, info)
}

func (s *snapshotFileIdentitySet) contains(target os.FileInfo) bool {
	if s == nil || target == nil {
		return false
	}
	if id, ok := snapshotFileID(target); ok && len(s.byID) > 0 {
		if existing, found := s.byID[id]; found {
			protectedManifestAliasComparisons.Add(1)
			if os.SameFile(target, existing) {
				return true
			}
		}
	}
	for _, f := range s.fallback {
		protectedManifestAliasComparisons.Add(1)
		if os.SameFile(target, f) {
			return true
		}
	}
	return false
}

func fileInfoMatchesAny(target os.FileInfo, others []os.FileInfo) bool {
	if target == nil || len(others) == 0 {
		return false
	}
	for _, o := range others {
		if o != nil {
			protectedManifestAliasComparisons.Add(1)
			if os.SameFile(target, o) {
				return true
			}
		}
	}
	return false
}

func indexManifestRefsByPathStrict(canonRoot string, m *Manifest) (map[string][]SegmentRef, map[string][]SegmentRef, []protectedManifestDirBinding, []protectedManifestDirBinding, map[string][]protectedManifestBasePath, error) {
	if m == nil || (len(m.Segments) == 0 && len(m.Retired) == 0) {
		return nil, nil, nil, nil, nil, nil
	}
	byPath := make(map[string][]SegmentRef, len(m.Segments)+len(m.Retired))
	byPhys := make(map[string][]SegmentRef, len(m.Segments)+len(m.Retired))
	byBase := make(map[string][]protectedManifestBasePath, len(m.Segments)+len(m.Retired))
	seenBaseRel := make(map[string]struct{}, len(m.Segments)+len(m.Retired))
	dirCache := make(map[string]string, 8)
	var bindings []protectedManifestDirBinding
	addRef := func(ref SegmentRef) error {
		if ref.Path == "" {
			return nil
		}
		phys, err := resolveRefPhysicalPathStrictCached(canonRoot, ref.Path, dirCache, &bindings)
		if err != nil {
			return err
		}
		byPath[ref.Path] = append(byPath[ref.Path], ref)
		byPhys[phys] = append(byPhys[phys], ref)
		if _, seen := seenBaseRel[ref.Path]; !seen {
			seenBaseRel[ref.Path] = struct{}{}
			base := protectedManifestBaseKey(ref.Path)
			byBase[base] = append(byBase[base], protectedManifestBasePath{relPath: ref.Path, physPath: phys})
		}
		return nil
	}
	for _, ref := range m.Segments {
		if err := addRef(ref); err != nil {
			return nil, nil, nil, nil, nil, err
		}
	}
	for _, ref := range m.Retired {
		if err := addRef(ref); err != nil {
			return nil, nil, nil, nil, nil, err
		}
	}
	return byPath, byPhys, bindings, filterExternalSymlinkBindings(bindings), byBase, nil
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
			fp:      snapshotFileFingerprint(info),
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
		if a[i].name != b[i].name {
			return false
		}
		if a[i].fp.hasChangeTime && b[i].fp.hasChangeTime {
			if !a[i].fp.same(b[i].fp) {
				return false
			}
			continue
		}
		if a[i].size != b[i].size || a[i].modUnix != b[i].modUnix ||
			!a[i].info.Mode().IsRegular() || !b[i].info.Mode().IsRegular() || !os.SameFile(a[i].info, b[i].info) {
			return false
		}
	}
	return true
}

func appendUniqueProtectedRefs(dst []SegmentRef, lists ...[]SegmentRef) []SegmentRef {
	for _, refs := range lists {
		for _, ref := range refs {
			dup := false
			for _, existing := range dst {
				if existing == ref {
					dup = true
					break
				}
			}
			if !dup {
				dst = append(dst, ref)
			}
		}
	}
	return dst
}

func readRegularFileDigestStrict(path string) ([32]byte, verifiedSnapshotFileFingerprint, error) {
	var zero [32]byte
	preInfo, err := os.Lstat(path)
	if err != nil {
		return zero, verifiedSnapshotFileFingerprint{}, err
	}
	if !preInfo.Mode().IsRegular() {
		return zero, verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: %q is not a regular file", path)
	}
	f, err := os.Open(path)
	if err != nil {
		return zero, verifiedSnapshotFileFingerprint{}, err
	}
	defer f.Close()
	statPre, err := f.Stat()
	if err != nil {
		return zero, verifiedSnapshotFileFingerprint{}, err
	}
	if !statPre.Mode().IsRegular() || !os.SameFile(preInfo, statPre) {
		return zero, verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: %q changed identity while opening", path)
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return zero, verifiedSnapshotFileFingerprint{}, err
	}
	statPost, err := f.Stat()
	if err != nil {
		return zero, verifiedSnapshotFileFingerprint{}, err
	}
	postInfo, err := os.Lstat(path)
	if err != nil {
		return zero, verifiedSnapshotFileFingerprint{}, err
	}
	preFP := snapshotFileFingerprint(statPre)
	postFP := snapshotFileFingerprint(statPost)
	lFP := snapshotFileFingerprint(postInfo)
	if !snapshotFileIdentityMatches(preFP, postFP) || !snapshotFileIdentityMatches(postFP, lFP) {
		return zero, verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: %q changed identity while reading", path)
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum, lFP, nil
}

func invalidateProtectedManifestPathCacheLocked(canonRoot string) {
	if protectedManifestPathCache.byDir == nil || canonRoot == "" {
		return
	}
	if entry := protectedManifestPathCache.byDir[canonRoot]; entry != nil {
		entry.prodValid = false
		entry.pubValid = false
		entry.pubStampsValid = false
	}
}

// verifyProtectedManifestBatchStillValidLocked verifies under
// manifestPublicationMu that neither manifest.json nor published/manifests (nor
// any retained published generation file) has changed since snap was captured.
// When OS change timestamps are unavailable, it falls back to strict file
// identity + content-digest verification so external in-place or atomic
// replacements are always caught.
func verifyProtectedManifestBatchStillValidLocked(canonRoot string, snap *protectedManifestBatchSnapshot) bool {
	if snap == nil {
		return false
	}
	if productionManifestWriteEpoch.Load() != snap.prodWriteEpoch || publishedManifestCacheEpoch.Load() != snap.pubEpoch {
		invalidateProtectedManifestPathCacheLocked(canonRoot)
		return false
	}
	manifestPath := filepath.Join(canonRoot, ManifestFile)
	prodInfo, prodErr := os.Lstat(manifestPath)
	if !snap.prodExists {
		if !os.IsNotExist(prodErr) {
			invalidateProtectedManifestPathCacheLocked(canonRoot)
			return false
		}
	} else {
		if prodErr != nil || !prodInfo.Mode().IsRegular() {
			invalidateProtectedManifestPathCacheLocked(canonRoot)
			return false
		}
		curProdFP := snapshotFileFingerprint(prodInfo)
		if snap.prodFileFP.hasChangeTime && curProdFP.hasChangeTime {
			if !snap.prodFileFP.same(curProdFP) {
				invalidateProtectedManifestPathCacheLocked(canonRoot)
				return false
			}
		} else {
			if !snap.prodHasDigest || !snapshotFileIdentityMatches(snap.prodFileFP, curProdFP) {
				invalidateProtectedManifestPathCacheLocked(canonRoot)
				return false
			}
			curDigest, curDigestFP, dErr := readRegularFileDigestStrict(manifestPath)
			if dErr != nil || curDigest != snap.prodRawDigest || !snapshotFileIdentityMatches(snap.prodFileFP, curDigestFP) {
				invalidateProtectedManifestPathCacheLocked(canonRoot)
				return false
			}
		}
	}

	pubRoot := filepath.Join(canonRoot, SnapshotPublishedDir)
	pubDirInfo, pubDirErr := os.Lstat(pubRoot)
	if !snap.pubDirExists {
		if !os.IsNotExist(pubDirErr) {
			invalidateProtectedManifestPathCacheLocked(canonRoot)
			return false
		}
		return true
	}
	if pubDirErr != nil || !pubDirInfo.IsDir() || pubDirInfo.Mode()&os.ModeSymlink != 0 {
		invalidateProtectedManifestPathCacheLocked(canonRoot)
		return false
	}
	curPubDirFP := snapshotFileFingerprint(pubDirInfo)
	if snap.pubDirFP.hasChangeTime && curPubDirFP.hasChangeTime {
		if !snap.pubDirFP.sameDir(curPubDirFP) {
			invalidateProtectedManifestPathCacheLocked(canonRoot)
			return false
		}
		for _, st := range snap.pubStamps {
			protectedManifestPubStampProbes.Add(1)
			info, err := os.Lstat(filepath.Join(pubRoot, st.name))
			if err != nil || !info.Mode().IsRegular() {
				invalidateProtectedManifestPathCacheLocked(canonRoot)
				return false
			}
			curStFP := snapshotFileFingerprint(info)
			if st.fp.hasChangeTime && curStFP.hasChangeTime {
				if !st.fp.same(curStFP) {
					invalidateProtectedManifestPathCacheLocked(canonRoot)
					return false
				}
			} else {
				if !st.hasHash || !snapshotFileIdentityMatches(st.fp, curStFP) {
					invalidateProtectedManifestPathCacheLocked(canonRoot)
					return false
				}
				curSum, curSumFP, dErr := readRegularFileDigestStrict(filepath.Join(pubRoot, st.name))
				if dErr != nil || curSum != st.digest || !snapshotFileIdentityMatches(st.fp, curSumFP) {
					invalidateProtectedManifestPathCacheLocked(canonRoot)
					return false
				}
			}
		}
		return true
	}
	// Fallback when change timestamps are unavailable on the directory:
	// verify directory identity, full published-generation listing, and
	// per-generation content digests.
	if snap.pubDirFP.info == nil || !os.SameFile(snap.pubDirFP.info, pubDirInfo) {
		invalidateProtectedManifestPathCacheLocked(canonRoot)
		return false
	}
	curStamps, curExists, stampErr := snapshotPublishedManifestStamps(canonRoot)
	if stampErr != nil || !curExists || !publishedManifestStampsMatch(snap.pubStamps, curStamps) {
		invalidateProtectedManifestPathCacheLocked(canonRoot)
		return false
	}
	for _, st := range snap.pubStamps {
		protectedManifestPubStampProbes.Add(1)
		if !st.hasHash {
			invalidateProtectedManifestPathCacheLocked(canonRoot)
			return false
		}
		curSum, curSumFP, dErr := readRegularFileDigestStrict(filepath.Join(pubRoot, st.name))
		if dErr != nil || curSum != st.digest || !snapshotFileIdentityMatches(st.fp, curSumFP) {
			invalidateProtectedManifestPathCacheLocked(canonRoot)
			return false
		}
	}
	return true
}

// verifyProtectedManifestBatchFastLocked performs a bounded O(1) check under
// manifestPublicationMu for subsequent candidates (i > 0) after Phase 2 has
// already run full verifyProtectedManifestBatchStillValidLocked. It validates
// in-process write/publish epochs plus O(1) manifest.json and published-dir
// metadata without re-stat'ing or re-hashing all P retained generations per
// candidate (eliminating O(Q * P) work while failing closed on any change).
func verifyProtectedManifestBatchFastLocked(canonRoot string, snap *protectedManifestBatchSnapshot) bool {
	if snap == nil {
		return false
	}
	if productionManifestWriteEpoch.Load() != snap.prodWriteEpoch || publishedManifestCacheEpoch.Load() != snap.pubEpoch {
		invalidateProtectedManifestPathCacheLocked(canonRoot)
		return false
	}
	manifestPath := filepath.Join(canonRoot, ManifestFile)
	prodInfo, prodErr := os.Lstat(manifestPath)
	if !snap.prodExists {
		if !os.IsNotExist(prodErr) {
			invalidateProtectedManifestPathCacheLocked(canonRoot)
			return false
		}
	} else {
		if prodErr != nil || !prodInfo.Mode().IsRegular() {
			invalidateProtectedManifestPathCacheLocked(canonRoot)
			return false
		}
		curProdFP := snapshotFileFingerprint(prodInfo)
		if snap.prodFileFP.hasChangeTime && curProdFP.hasChangeTime {
			if !snap.prodFileFP.same(curProdFP) {
				invalidateProtectedManifestPathCacheLocked(canonRoot)
				return false
			}
		} else if !snapshotFileIdentityMatches(snap.prodFileFP, curProdFP) {
			invalidateProtectedManifestPathCacheLocked(canonRoot)
			return false
		}
	}
	pubRoot := filepath.Join(canonRoot, SnapshotPublishedDir)
	pubDirInfo, pubDirErr := os.Lstat(pubRoot)
	if !snap.pubDirExists {
		if !os.IsNotExist(pubDirErr) {
			invalidateProtectedManifestPathCacheLocked(canonRoot)
			return false
		}
		return true
	}
	if pubDirErr != nil || !pubDirInfo.IsDir() || pubDirInfo.Mode()&os.ModeSymlink != 0 {
		invalidateProtectedManifestPathCacheLocked(canonRoot)
		return false
	}
	curPubDirFP := snapshotFileFingerprint(pubDirInfo)
	if snap.pubDirFP.hasChangeTime && curPubDirFP.hasChangeTime {
		if !snap.pubDirFP.sameDir(curPubDirFP) {
			invalidateProtectedManifestPathCacheLocked(canonRoot)
			return false
		}
		return true
	}
	if snap.pubDirFP.info == nil || !os.SameFile(snap.pubDirFP.info, pubDirInfo) || !curPubDirFP.modTime.Equal(snap.pubDirFP.modTime) {
		invalidateProtectedManifestPathCacheLocked(canonRoot)
		return false
	}
	return true
}

// refreshProtectedManifestBatchLocked refreshes BOTH the production manifest
// and all retained published manifests ONCE under manifestPublicationMu so
// batched abandoned-output reclamation shares a single authenticated index and
// batch-wide error result across all Q candidates (O(R + Q) even on external
// tiers and error paths). Any observed metadata instability during refresh
// fails closed (returns an error) and never exposes a potentially obsolete
// protection snapshot.
func refreshProtectedManifestBatchLocked(canonRoot string) (*protectedManifestBatchSnapshot, error) {
	if protectedManifestPathCache.byDir == nil {
		protectedManifestPathCache.byDir = make(map[string]*protectedManifestDirIndex)
	}
	entry := protectedManifestPathCache.byDir[canonRoot]
	if entry == nil {
		if len(protectedManifestPathCache.byDir) >= maxProtectedManifestIndexDirs {
			for k := range protectedManifestPathCache.byDir {
				delete(protectedManifestPathCache.byDir, k)
				break
			}
		}
		entry = &protectedManifestDirIndex{}
		protectedManifestPathCache.byDir[canonRoot] = entry
	}
	curProdEpoch := productionManifestWriteEpoch.Load()
	manifestPath := filepath.Join(canonRoot, ManifestFile)
	protectedManifestCacheProdReads.Add(1)
	preInfo, preErr := os.Lstat(manifestPath)
	if os.IsNotExist(preErr) {
		if hook := testAfterProdManifestLoadInBatchRefreshHook; hook != nil {
			hook(canonRoot)
		}
		if _, postErr := os.Lstat(manifestPath); !os.IsNotExist(postErr) {
			entry.prodValid = false
			return nil, fmt.Errorf("snapshots: production manifest appeared during batch protection refresh")
		}
		entry.prodValid = true
		entry.prodExists = false
		entry.prodWriteEpoch = curProdEpoch
		entry.prodFileFP = verifiedSnapshotFileFingerprint{}
		entry.prodRawDigest = [32]byte{}
		entry.prodHasDigest = false
		entry.prodManifest = nil
		entry.prodByPath = nil
		entry.prodByPhys = nil
		entry.prodDirBindings = nil
		entry.prodSymlinkBindings = nil
		entry.prodPathsByBase = nil
	} else if preErr != nil {
		entry.prodValid = false
		return nil, fmt.Errorf("snapshots: stat production manifest for batch protection: %w", preErr)
	} else {
		if !preInfo.Mode().IsRegular() {
			entry.prodValid = false
			return nil, fmt.Errorf("snapshots: production manifest %q is not a regular file", manifestPath)
		}
		preFP := snapshotFileFingerprint(preInfo)
		var current *Manifest
		var prodDigest [32]byte
		var prodHasDigest bool
		if preFP.hasChangeTime {
			var err error
			current, err = loadProductionManifestReadOnly(canonRoot)
			if err != nil {
				entry.prodValid = false
				return nil, fmt.Errorf("snapshots: load production manifest for batch protection: %w", err)
			}
		} else {
			// Safe fallback when OS lacks change-time metadata: read and digest
			// bytes from one authenticated descriptor before decoding.
			raw, readErr := os.ReadFile(manifestPath)
			if readErr != nil {
				entry.prodValid = false
				return nil, fmt.Errorf("snapshots: read production manifest for batch protection: %w", readErr)
			}
			prodDigest = sha256.Sum256(raw)
			prodHasDigest = true
			var err error
			current, err = decodeProductionManifest(raw)
			if err != nil {
				entry.prodValid = false
				return nil, fmt.Errorf("snapshots: decode production manifest for batch protection: %w", err)
			}
		}
		if hook := testAfterProdManifestLoadInBatchRefreshHook; hook != nil {
			hook(canonRoot)
		}
		byPath, byPhys, dirBindings, symBindings, byBase, idxErr := indexManifestRefsByPathStrict(canonRoot, current)
		if idxErr != nil {
			entry.prodValid = false
			return nil, idxErr
		}
		postInfo, postErr := os.Lstat(manifestPath)
		if postErr != nil || !postInfo.Mode().IsRegular() {
			entry.prodValid = false
			return nil, fmt.Errorf("snapshots: production manifest became unavailable during batch protection refresh: %w", postErr)
		}
		postFP := snapshotFileFingerprint(postInfo)
		prodStable := false
		if preFP.hasChangeTime && postFP.hasChangeTime {
			prodStable = preFP.same(postFP)
		} else if prodHasDigest && snapshotFileIdentityMatches(preFP, postFP) {
			postDigest, postDigestFP, dErr := readRegularFileDigestStrict(manifestPath)
			prodStable = dErr == nil && postDigest == prodDigest && snapshotFileIdentityMatches(preFP, postDigestFP)
			if prodStable {
				postFP = postDigestFP
			}
		}
		if !prodStable || productionManifestWriteEpoch.Load() != curProdEpoch {
			entry.prodValid = false
			return nil, fmt.Errorf("snapshots: production manifest changed during batch protection refresh")
		}
		entry.prodManifest = current
		entry.prodByPath = byPath
		entry.prodByPhys = byPhys
		entry.prodDirBindings = dirBindings
		entry.prodSymlinkBindings = symBindings
		entry.prodPathsByBase = byBase
		entry.prodExists = true
		entry.prodWriteEpoch = curProdEpoch
		entry.prodFileFP = postFP
		entry.prodRawDigest = prodDigest
		entry.prodHasDigest = prodHasDigest
		entry.prodValid = postFP.hasChangeTime
	}

	curPubEpoch := publishedManifestCacheEpoch.Load()
	pubRoot := filepath.Join(canonRoot, SnapshotPublishedDir)
	protectedManifestCachePubDirScans.Add(1)
	preDirInfo, preDirErr := os.Lstat(pubRoot)
	stamps, dirExists, stampErr := snapshotPublishedManifestStamps(canonRoot)
	if stampErr != nil {
		entry.pubValid = false
		entry.pubStampsValid = false
		return nil, fmt.Errorf("snapshots: inspect published manifests for batch protection: %w", stampErr)
	}
	protectedManifestCachePublishedOps.Add(1)
	published, pubErr := LoadPublishedSnapshotManifests(canonRoot)
	if pubErr != nil {
		entry.pubValid = false
		entry.pubStampsValid = false
		return nil, fmt.Errorf("snapshots: load published manifests for batch protection: %w", pubErr)
	}
	if dirExists {
		for i := range stamps {
			if !stamps[i].fp.hasChangeTime || preDirErr != nil || !snapshotFileFingerprint(preDirInfo).hasChangeTime {
				sum, sumFP, dErr := readRegularFileDigestStrict(filepath.Join(pubRoot, stamps[i].name))
				if dErr != nil || !snapshotFileIdentityMatches(stamps[i].fp, sumFP) {
					entry.pubValid = false
					entry.pubStampsValid = false
					return nil, fmt.Errorf("snapshots: published manifest %q changed during batch protection refresh", stamps[i].name)
				}
				stamps[i].digest = sum
				stamps[i].hasHash = true
				stamps[i].fp = sumFP
			}
		}
	}
	var pubByPath map[string][]SegmentRef
	var pubByPhys map[string][]SegmentRef
	var pubPathsByBase map[string][]protectedManifestBasePath
	var pubDirBindings []protectedManifestDirBinding
	if len(published) > 0 {
		pubByPath = make(map[string][]SegmentRef)
		pubByPhys = make(map[string][]SegmentRef)
		pubPathsByBase = make(map[string][]protectedManifestBasePath)
		seenPubBaseRel := make(map[string]struct{})
		dirCache := make(map[string]string, 8)
		addPubRef := func(ref SegmentRef) error {
			if ref.Path == "" {
				return nil
			}
			phys, err := resolveRefPhysicalPathStrictCached(canonRoot, ref.Path, dirCache, &pubDirBindings)
			if err != nil {
				return err
			}
			pubByPath[ref.Path] = append(pubByPath[ref.Path], ref)
			pubByPhys[phys] = append(pubByPhys[phys], ref)
			if _, seen := seenPubBaseRel[ref.Path]; !seen {
				seenPubBaseRel[ref.Path] = struct{}{}
				base := protectedManifestBaseKey(ref.Path)
				pubPathsByBase[base] = append(pubPathsByBase[base], protectedManifestBasePath{relPath: ref.Path, physPath: phys})
			}
			return nil
		}
		for _, generation := range published {
			if generation.Manifest == nil {
				continue
			}
			for _, ref := range generation.Manifest.Segments {
				if err := addPubRef(ref); err != nil {
					entry.pubValid = false
					entry.pubStampsValid = false
					return nil, err
				}
			}
			for _, ref := range generation.Manifest.Retired {
				if err := addPubRef(ref); err != nil {
					entry.pubValid = false
					entry.pubStampsValid = false
					return nil, err
				}
			}
		}
	}
	postDirInfo, postDirErr := os.Lstat(pubRoot)
	var pubDirFP verifiedSnapshotFileFingerprint
	pubStable := false
	if !dirExists {
		pubStable = os.IsNotExist(preDirErr) && os.IsNotExist(postDirErr) && len(published) == 0
	} else if preDirErr == nil && postDirErr == nil && preDirInfo.IsDir() && postDirInfo.IsDir() &&
		preDirInfo.Mode()&os.ModeSymlink == 0 && postDirInfo.Mode()&os.ModeSymlink == 0 {
		preFP := snapshotFileFingerprint(preDirInfo)
		postFP := snapshotFileFingerprint(postDirInfo)
		pubDirFP = postFP
		postStamps, postExists, postStampErr := snapshotPublishedManifestStamps(canonRoot)
		if postStampErr == nil && postExists && publishedManifestStampsMatch(stamps, postStamps) && len(published) == len(stamps) {
			if preFP.hasChangeTime && postFP.hasChangeTime {
				pubStable = preFP.sameDir(postFP)
			} else if os.SameFile(preDirInfo, postDirInfo) {
				pubStable = true
				for _, st := range stamps {
					curSum, curSumFP, dErr := readRegularFileDigestStrict(filepath.Join(pubRoot, st.name))
					if dErr != nil || !st.hasHash || curSum != st.digest || !snapshotFileIdentityMatches(st.fp, curSumFP) {
						pubStable = false
						break
					}
				}
			}
		}
	}
	if !pubStable || publishedManifestCacheEpoch.Load() != curPubEpoch {
		entry.pubValid = false
		entry.pubStampsValid = false
		return nil, fmt.Errorf("snapshots: published manifests changed during batch protection refresh")
	}
	entry.pubStamps = stamps
	entry.pubByPath = pubByPath
	entry.pubByPhys = pubByPhys
	entry.pubDirBindings = pubDirBindings
	entry.pubSymlinkBindings = filterExternalSymlinkBindings(pubDirBindings)
	entry.pubPathsByBase = pubPathsByBase
	entry.pubStampsValid = true
	entry.pubEpoch = curPubEpoch
	entry.pubDirExists = dirExists
	entry.pubDirFP = pubDirFP
	entry.pubValid = !dirExists || pubDirFP.hasChangeTime

	stampsCopy := append([]cachedPublishedManifestStamp(nil), stamps...)
	return &protectedManifestBatchSnapshot{
		index:          entry,
		prodExists:     entry.prodExists,
		prodWriteEpoch: entry.prodWriteEpoch,
		prodFileFP:     entry.prodFileFP,
		prodRawDigest:  entry.prodRawDigest,
		prodHasDigest:  entry.prodHasDigest,
		pubDirExists:   entry.pubDirExists,
		pubEpoch:       entry.pubEpoch,
		pubDirFP:       entry.pubDirFP,
		pubStamps:      stampsCopy,
	}, nil
}

// lookupProtectedPathRefsLocked returns (under manifestPublicationMu) every
// SegmentRef matching relPath (lexically OR via resolved physical path) across
// the live production manifest (Segments + Retired) and all retained published
// generations. On non-destructive fast lookups (forceRefresh=false), unchanged
// manifest.json and published/manifests directory fingerprints (including OS
// change time, write/publish epochs, and same-basename path bindings) skip full
// file reads, ReadDir scans, per-file stats, and JSON decodes without O(D)
// unrelated directory traversal.
// Destructive / differing-replacement callers pass forceRefresh=true to
// re-authenticate both production and published manifests directly from disk.
func lookupProtectedPathRefsLocked(canonRoot, relPath string, forceRefresh bool) ([]SegmentRef, error) {
	normRel, _, physKey, physErr := resolveValidatedSnapshotPath(canonRoot, relPath)
	if physErr != nil {
		return nil, physErr
	}
	targetBase := protectedManifestBaseKey(normRel)
	if protectedManifestPathCache.byDir == nil {
		protectedManifestPathCache.byDir = make(map[string]*protectedManifestDirIndex)
	}
	entry := protectedManifestPathCache.byDir[canonRoot]
	if entry == nil {
		if len(protectedManifestPathCache.byDir) >= maxProtectedManifestIndexDirs {
			for k := range protectedManifestPathCache.byDir {
				delete(protectedManifestPathCache.byDir, k)
				break
			}
		}
		entry = &protectedManifestDirIndex{}
		protectedManifestPathCache.byDir[canonRoot] = entry
	}

	// Production manifest index: authenticate stat+ctime+epoch plus any indexed
	// manifest refs sharing the target basename (true O(1) with 0 dir
	// resolutions for unique basenames even on external tiers, while catching
	// any ordinary or symlink directory retargeted to alias the target).
	curProdEpoch := productionManifestWriteEpoch.Load()
	manifestPath := filepath.Join(canonRoot, ManifestFile)
	prodHit := false
	if !forceRefresh && entry.prodValid && entry.prodWriteEpoch == curProdEpoch {
		info, lErr := os.Lstat(manifestPath)
		if os.IsNotExist(lErr) {
			if !entry.prodExists {
				prodHit = true
			}
		} else if lErr == nil && entry.prodExists {
			if entry.prodFileFP.same(snapshotFileFingerprint(info)) {
				baseOK, baseErr := verifyProtectedBasePaths(canonRoot, entry.prodPathsByBase[targetBase])
				if baseErr != nil {
					entry.prodValid = false
					return nil, baseErr
				}
				if baseOK {
					prodHit = true
				}
			}
		}
	}
	if !prodHit {
		protectedManifestCacheProdReads.Add(1)
		preInfo, preErr := os.Lstat(manifestPath)
		if os.IsNotExist(preErr) {
			entry.prodValid = true
			entry.prodExists = false
			entry.prodWriteEpoch = curProdEpoch
			entry.prodFileFP = verifiedSnapshotFileFingerprint{}
			entry.prodManifest = nil
			entry.prodByPath = nil
			entry.prodByPhys = nil
			entry.prodDirBindings = nil
			entry.prodSymlinkBindings = nil
			entry.prodPathsByBase = nil
		} else if preErr != nil {
			entry.prodValid = false
			return nil, fmt.Errorf("snapshots: stat production manifest before inspecting %q: %w", relPath, preErr)
		} else {
			current, err := loadProductionManifestReadOnly(canonRoot)
			if err != nil {
				if os.IsNotExist(err) {
					entry.prodValid = true
					entry.prodExists = false
					entry.prodWriteEpoch = curProdEpoch
					entry.prodFileFP = verifiedSnapshotFileFingerprint{}
					entry.prodManifest = nil
					entry.prodByPath = nil
					entry.prodByPhys = nil
					entry.prodDirBindings = nil
					entry.prodSymlinkBindings = nil
					entry.prodPathsByBase = nil
				} else {
					entry.prodValid = false
					return nil, fmt.Errorf("snapshots: load production manifest before inspecting %q: %w", relPath, err)
				}
			} else {
				byPath, byPhys, dirBindings, symBindings, byBase, idxErr := indexManifestRefsByPathStrict(canonRoot, current)
				if idxErr != nil {
					entry.prodValid = false
					return nil, idxErr
				}
				postInfo, postErr := os.Lstat(manifestPath)
				preFP := snapshotFileFingerprint(preInfo)
				postFP := snapshotFileFingerprint(postInfo)
				if postErr != nil || !postInfo.Mode().IsRegular() || !snapshotFileIdentityMatches(preFP, postFP) {
					entry.prodValid = false
					return nil, fmt.Errorf("snapshots: production manifest changed while inspecting %q", relPath)
				}
				entry.prodManifest = current
				entry.prodByPath = byPath
				entry.prodByPhys = byPhys
				entry.prodDirBindings = dirBindings
				entry.prodSymlinkBindings = symBindings
				entry.prodPathsByBase = byBase
				entry.prodExists = true
				entry.prodWriteEpoch = curProdEpoch
				entry.prodFileFP = postFP
				entry.prodValid = preFP.same(postFP)
			}
		}
	}

	// Published manifests index: on non-destructive lookups, authenticate
	// published/manifests directory stat+ctime + epoch + per-generation file
	// stamps + same-basename paths with zero ReadDir/sort/JSON decode;
	// on miss or forceRefresh, re-scan and re-authenticate from disk.
	curPubEpoch := publishedManifestCacheEpoch.Load()
	pubRoot := filepath.Join(canonRoot, SnapshotPublishedDir)
	pubHit := false
	if !forceRefresh && entry.pubValid && entry.pubEpoch == curPubEpoch {
		dirInfo, dirErr := os.Lstat(pubRoot)
		if os.IsNotExist(dirErr) {
			if !entry.pubDirExists {
				pubHit = true
			}
		} else if dirErr == nil && entry.pubDirExists {
			if entry.pubDirFP.sameDir(snapshotFileFingerprint(dirInfo)) {
				stampsOK := true
				for _, st := range entry.pubStamps {
					stInfo, stErr := os.Lstat(filepath.Join(pubRoot, st.name))
					if stErr != nil || !st.fp.same(snapshotFileFingerprint(stInfo)) {
						stampsOK = false
						break
					}
				}
				if stampsOK {
					baseOK, baseErr := verifyProtectedBasePaths(canonRoot, entry.pubPathsByBase[targetBase])
					if baseErr != nil {
						entry.pubValid = false
						return nil, baseErr
					}
					if baseOK {
						pubHit = true
					}
				}
			}
		}
	}
	if !pubHit {
		protectedManifestCachePubDirScans.Add(1)
		preDirInfo, preDirErr := os.Lstat(pubRoot)
		stamps, dirExists, stampErr := snapshotPublishedManifestStamps(canonRoot)
		if stampErr != nil {
			entry.pubValid = false
			entry.pubStampsValid = false
			return nil, fmt.Errorf("snapshots: inspect published manifests before inspecting %q: %w", relPath, stampErr)
		}
		needDecode := forceRefresh || !entry.pubStampsValid || entry.pubEpoch != curPubEpoch || !publishedManifestStampsMatch(entry.pubStamps, stamps)
		if !needDecode {
			baseOK, baseErr := verifyProtectedBasePaths(canonRoot, entry.pubPathsByBase[targetBase])
			if baseErr != nil {
				entry.pubValid = false
				return nil, baseErr
			}
			if !baseOK {
				needDecode = true
			}
		}
		if needDecode {
			protectedManifestCachePublishedOps.Add(1)
			published, pubErr := LoadPublishedSnapshotManifests(canonRoot)
			if pubErr != nil {
				entry.pubValid = false
				entry.pubStampsValid = false
				return nil, fmt.Errorf("snapshots: load published manifests before inspecting %q: %w", relPath, pubErr)
			}
			var pubByPath map[string][]SegmentRef
			var pubByPhys map[string][]SegmentRef
			var pubPathsByBase map[string][]protectedManifestBasePath
			var pubDirBindings []protectedManifestDirBinding
			if len(published) > 0 {
				pubByPath = make(map[string][]SegmentRef)
				pubByPhys = make(map[string][]SegmentRef)
				pubPathsByBase = make(map[string][]protectedManifestBasePath)
				seenPubBaseRel := make(map[string]struct{})
				dirCache := make(map[string]string, 8)
				addPubRef := func(ref SegmentRef) error {
					if ref.Path == "" {
						return nil
					}
					phys, err := resolveRefPhysicalPathStrictCached(canonRoot, ref.Path, dirCache, &pubDirBindings)
					if err != nil {
						return err
					}
					pubByPath[ref.Path] = append(pubByPath[ref.Path], ref)
					pubByPhys[phys] = append(pubByPhys[phys], ref)
					if _, seen := seenPubBaseRel[ref.Path]; !seen {
						seenPubBaseRel[ref.Path] = struct{}{}
						base := protectedManifestBaseKey(ref.Path)
						pubPathsByBase[base] = append(pubPathsByBase[base], protectedManifestBasePath{relPath: ref.Path, physPath: phys})
					}
					return nil
				}
				for _, generation := range published {
					if generation.Manifest == nil {
						continue
					}
					for _, ref := range generation.Manifest.Segments {
						if err := addPubRef(ref); err != nil {
							entry.pubValid = false
							entry.pubStampsValid = false
							return nil, err
						}
					}
					for _, ref := range generation.Manifest.Retired {
						if err := addPubRef(ref); err != nil {
							entry.pubValid = false
							entry.pubStampsValid = false
							return nil, err
						}
					}
				}
			}
			entry.pubStamps = stamps
			entry.pubByPath = pubByPath
			entry.pubByPhys = pubByPhys
			entry.pubDirBindings = pubDirBindings
			entry.pubSymlinkBindings = filterExternalSymlinkBindings(pubDirBindings)
			entry.pubPathsByBase = pubPathsByBase
			entry.pubStampsValid = true
		}
		entry.pubEpoch = curPubEpoch
		entry.pubDirExists = dirExists
		postDirInfo, postDirErr := os.Lstat(pubRoot)
		if !dirExists {
			entry.pubDirFP = verifiedSnapshotFileFingerprint{}
			if !os.IsNotExist(preDirErr) || !os.IsNotExist(postDirErr) {
				entry.pubValid = false
				entry.pubStampsValid = false
				return nil, fmt.Errorf("snapshots: published manifests directory changed while inspecting %q", relPath)
			}
			entry.pubValid = true
		} else {
			preFP := snapshotFileFingerprint(preDirInfo)
			postFP := snapshotFileFingerprint(postDirInfo)
			if preDirErr != nil || postDirErr != nil || !preDirInfo.IsDir() || !postDirInfo.IsDir() ||
				preDirInfo.Mode()&os.ModeSymlink != 0 || postDirInfo.Mode()&os.ModeSymlink != 0 || !os.SameFile(preDirInfo, postDirInfo) {
				entry.pubValid = false
				entry.pubStampsValid = false
				return nil, fmt.Errorf("snapshots: published manifests directory changed while inspecting %q", relPath)
			}
			if preFP.hasChangeTime && postFP.hasChangeTime && !preFP.sameDir(postFP) {
				entry.pubValid = false
				entry.pubStampsValid = false
				return nil, fmt.Errorf("snapshots: published manifests directory modified while inspecting %q", relPath)
			}
			entry.pubDirFP = postFP
			entry.pubValid = preFP.sameDir(postFP)
		}
	}

	// Always combine BOTH lexical, physical-path, and OS filesystem-identity
	// alias matches (catching case-insensitive FS aliases like history/A.seg vs
	// history/a.seg and hardlinks) so no protected reference can be bypassed.
	prodLex := entry.prodByPath[relPath]
	prodPhys := entry.prodByPhys[physKey]
	pubLex := entry.pubByPath[relPath]
	pubPhys := entry.pubByPhys[physKey]
	var out []SegmentRef
	if len(prodLex) > 0 || len(prodPhys) > 0 || len(pubLex) > 0 || len(pubPhys) > 0 {
		out = make([]SegmentRef, 0, len(prodLex)+len(prodPhys)+len(pubLex)+len(pubPhys))
		out = appendUniqueProtectedRefs(out, prodLex, prodPhys, pubLex, pubPhys)
	}
	prodBaseBucket := entry.prodPathsByBase[targetBase]
	pubBaseBucket := entry.pubPathsByBase[targetBase]
	if len(prodBaseBucket) > 0 || len(pubBaseBucket) > 0 {
		candInfo, candStatErr := os.Lstat(physKey)
		var caseInsensitiveChecked bool
		var caseInsensitiveDir bool
		checkAliasBucket := func(bucket []protectedManifestBasePath, byPath map[string][]SegmentRef) {
			for _, bp := range bucket {
				if bp.physPath == physKey || bp.relPath == relPath {
					continue
				}
				if candStatErr == nil {
					if protInfo, err := os.Lstat(bp.physPath); err == nil && os.SameFile(candInfo, protInfo) {
						out = appendUniqueProtectedRefs(out, byPath[bp.relPath])
						continue
					}
				} else if os.IsNotExist(candStatErr) && strings.EqualFold(bp.physPath, physKey) {
					if !caseInsensitiveChecked {
						caseInsensitiveChecked = true
						caseInsensitiveDir = isDirectoryCaseInsensitive(filepath.Dir(physKey))
					}
					if caseInsensitiveDir {
						out = appendUniqueProtectedRefs(out, byPath[bp.relPath])
					}
				}
			}
		}
		checkAliasBucket(prodBaseBucket, entry.prodByPath)
		checkAliasBucket(pubBaseBucket, entry.pubByPath)
	}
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
	OwnerEpoch  uint64
	PhysPath    string
	reclaimed   bool
}

func (o immutableInstallOutcome) Installed() bool {
	return o.Created || o.Reused
}

func (o immutableInstallOutcome) cleanupCandidate(ref SegmentRef) builtOutputCleanupCandidate {
	return builtOutputCleanupCandidate{
		ref:        ref,
		physKey:    o.PhysPath,
		ownerEpoch: o.OwnerEpoch,
	}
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

func verifyStagedTempBeforeRename(srcTmp string, expectedFP verifiedSnapshotFileFingerprint) (os.FileInfo, error) {
	preInfo, err := os.Lstat(srcTmp)
	if err != nil {
		return nil, fmt.Errorf("snapshots: inspect staged temp file %q before rename: %w", srcTmp, err)
	}
	if !preInfo.Mode().IsRegular() {
		return nil, fmt.Errorf("snapshots: refusing to rename non-regular staged temp file %q", srcTmp)
	}
	preFP := snapshotFileFingerprint(preInfo)
	if expectedFP.hasChangeTime {
		if !expectedFP.same(preFP) {
			return nil, fmt.Errorf("snapshots: staged temp file %q changed identity before install", srcTmp)
		}
	} else {
		if expectedFP.info == nil || !os.SameFile(expectedFP.info, preInfo) ||
			expectedFP.size != preInfo.Size() || !expectedFP.modTime.Equal(preInfo.ModTime()) || expectedFP.mode != preInfo.Mode() {
			return nil, fmt.Errorf("snapshots: staged temp file %q changed identity before install", srcTmp)
		}
	}
	return preInfo, nil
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
	return installImmutableSnapshotFileWithAuth(dir, relPath, srcTmp, size, checksum, ownerScope, "", nil)
}

// installImmutableSnapshotFileWithAuth installs srcTmp at dir/relPath with
// optional pinned physical destination verification (expectedPhys) and optional
// pre-authenticated source fingerprint (srcAuth, captured from an immutable
// read-back hash of srcTmp). Without srcAuth, the installer still verifies
// srcTmp continuity across the pre-rename window, but does NOT populate
// verifiedStat so pre-publication verification hashes the installed bytes.
func installImmutableSnapshotFileWithAuth(dir, relPath, srcTmp string, size uint64, checksum string, ownerScope *pendingOutputScope, expectedPhys string, srcAuth *verifiedSnapshotFileFingerprint) (immutableInstallOutcome, error) {
	if dir == "" || relPath == "" {
		return immutableInstallOutcome{}, errors.New("snapshots: empty snapshot output directory or relative path")
	}
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return immutableInstallOutcome{}, err
	}
	var slot *abandonedSlotReservation
	if ownerScope == nil || !ownerScope.noAbandonedCleanup {
		var slotErr error
		slot, slotErr = reserveAbandonedOutputSlot(canonRoot)
		if slotErr != nil {
			return immutableInstallOutcome{}, slotErr
		}
	}
	slotAdopted := false
	standalonePinnedPhys := ""
	defer func() {
		if standalonePinnedPhys != "" {
			unpinOutputOwnership(canonRoot, standalonePinnedPhys)
		}
		if !slotAdopted && slot != nil {
			slot.release()
		}
	}()
	normRel, finalAbs, physPath, err := resolveValidatedSnapshotPath(canonRoot, relPath)
	if err != nil {
		return immutableInstallOutcome{}, err
	}
	if expectedPhys != "" && physPath != expectedPhys {
		return immutableInstallOutcome{}, fmt.Errorf("snapshots: destination %q physical target changed from %q to %q before install", normRel, expectedPhys, physPath)
	}
	srcInfo, srcErr := os.Lstat(srcTmp)
	if srcErr != nil {
		return immutableInstallOutcome{}, fmt.Errorf("snapshots: inspect staged temp file %q before install: %w", srcTmp, srcErr)
	}
	if !srcInfo.Mode().IsRegular() {
		return immutableInstallOutcome{}, fmt.Errorf("snapshots: refusing to install non-regular staged temp file %q", srcTmp)
	}
	expectedSrcFP := snapshotFileFingerprint(srcInfo)
	if srcAuth != nil {
		if !srcAuth.hasChangeTime || !srcAuth.same(expectedSrcFP) {
			return immutableInstallOutcome{}, fmt.Errorf("snapshots: staged temp file %q no longer matches hashed source fingerprint before install", srcTmp)
		}
		expectedSrcFP = *srcAuth
	}
	if err := os.MkdirAll(filepath.Dir(physPath), 0o755); err != nil {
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
		normRel, finalAbs, physPath, pathErr = resolveValidatedSnapshotPath(canonRoot, normRel)
		if pathErr != nil {
			return immutableInstallOutcome{}, pathErr
		}
		if expectedPhys != "" && physPath != expectedPhys {
			return immutableInstallOutcome{}, fmt.Errorf("snapshots: destination %q physical target changed from %q to %q before install", normRel, expectedPhys, physPath)
		}

		endInstall := beginPendingOutputInstall(canonRoot, normRel)
		defer endInstall()

		if info, err := os.Lstat(physPath); err == nil {
			if !info.Mode().IsRegular() {
				return immutableInstallOutcome{}, fmt.Errorf("snapshots: refusing to overwrite non-regular snapshot destination %q", normRel)
			}
			existingSize, existingChecksum, existingFP, fpStable, metaErr := hashImmutableSnapshotFileWithFingerprint(physPath)
			if metaErr != nil {
				return immutableInstallOutcome{}, fmt.Errorf("snapshots: inspect existing snapshot file %q before install: %w", normRel, metaErr)
			}
			if checksum != "" && existingSize == size && strings.EqualFold(existingChecksum, checksum) {
				// Report SrcConsumed ONLY after srcTmp is removed or confirmed absent.
				if rmErr := os.Remove(srcTmp); rmErr != nil && !os.IsNotExist(rmErr) {
					return immutableInstallOutcome{Reused: true, SrcConsumed: false}, fmt.Errorf("snapshots: remove duplicate staged temp file %q after identical-byte reuse of %q: %w", srcTmp, normRel, rmErr)
				}
				if fpStable {
					recordVerifiedSnapshotFileFingerprint(canonRoot, normRel, existingSize, existingChecksum, existingFP, true)
				}
				if err := syncExistingSnapshotFile(physPath, normRel); err != nil {
					return immutableInstallOutcome{}, err
				}
				recordReusedOutputOwnership(canonRoot, physPath, ownerScope, normRel)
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
		preRenameInfo, srcCheckErr := verifyStagedTempBeforeRename(srcTmp, expectedSrcFP)
		if srcCheckErr != nil {
			return immutableInstallOutcome{}, srcCheckErr
		}
		// Final pre-rename destination revalidation: confirm path binding,
		// continued destination absence, pending ownership, and active/published
		// manifest protection immediately before os.Rename.
		if _, _, finalPhys, finalPathErr := resolveValidatedSnapshotPath(canonRoot, normRel); finalPathErr != nil {
			return immutableInstallOutcome{}, finalPathErr
		} else if finalPhys != physPath || (expectedPhys != "" && finalPhys != expectedPhys) {
			return immutableInstallOutcome{}, fmt.Errorf("snapshots: destination %q physical target changed before rename (%q -> %q)", normRel, physPath, finalPhys)
		}
		if _, destErr := os.Lstat(physPath); !os.IsNotExist(destErr) {
			if destErr == nil {
				return immutableInstallOutcome{}, fmt.Errorf("snapshots: destination %q appeared before immutable install rename", normRel)
			}
			return immutableInstallOutcome{}, fmt.Errorf("snapshots: inspect destination %q before rename: %w", normRel, destErr)
		}
		if err := checkMissingReferencedPathLocked(canonRoot, normRel, size, checksum, ownerScope, 1, false); err != nil {
			return immutableInstallOutcome{}, err
		}
		invalidateVerifiedSnapshotFileStat(canonRoot, normRel)
		if err := os.Rename(srcTmp, physPath); err != nil {
			return immutableInstallOutcome{}, err
		}
		if srcAuth != nil {
			if postInfo, statErr := os.Lstat(physPath); statErr == nil && postInfo.Mode().IsRegular() &&
				os.SameFile(preRenameInfo, postInfo) && postInfo.Size() == preRenameInfo.Size() &&
				postInfo.ModTime().Equal(preRenameInfo.ModTime()) && postInfo.Mode() == preRenameInfo.Mode() {
				postFP := snapshotFileFingerprint(postInfo)
				if postFP.hasChangeTime {
					recordVerifiedSnapshotFileFingerprint(canonRoot, normRel, size, checksum, postFP, true)
				}
			}
		}
		var ownerEpoch uint64
		if ownerScope == nil {
			ownerEpoch = recordCreatedOutputOwnershipAndPin(canonRoot, physPath)
			standalonePinnedPhys = physPath
		} else {
			ownerEpoch = recordCreatedOutputOwnership(canonRoot, physPath)
			ownerScope.EnsurePinnedWithIdentity(normRel, size, checksum)
			if !ownerScope.noAbandonedCleanup {
				if ownerScope.RecordCreatedWithOwnershipAndSlot(normRel, size, checksum, ownerEpoch, physPath, slot) {
					slotAdopted = true
				}
			}
		}
		if err := syncSnapshotOutputDirWithSync(canonRoot, finalAbs, nil); err != nil {
			return immutableInstallOutcome{Created: true, SrcConsumed: true, OwnerEpoch: ownerEpoch, PhysPath: physPath}, err
		}
		return immutableInstallOutcome{Created: true, SrcConsumed: true, OwnerEpoch: ownerEpoch, PhysPath: physPath}, nil
	}()
	if !needsDifferingReplace {
		if fastErr != nil && fastOutcome.Created && ownerScope == nil {
			cand := builtOutputCleanupCandidate{
				ref:        SegmentRef{Path: normRel, Size: size, Checksum: checksum},
				ownerEpoch: fastOutcome.OwnerEpoch,
				physKey:    fastOutcome.PhysPath,
				slot:       slot,
				ownPinDir:  canonRoot,
			}
			slotAdopted = true
			standalonePinnedPhys = ""
			reclaimUnreferencedBuiltOutputs(canonRoot, nil, cand)
			fastOutcome.reclaimed = true
		}
		return fastOutcome, fastErr
	}

	// Differing-byte replacement path: acquire exclusive retirement admission
	// BEFORE manifestPublicationMu (strictly preserving historyRetirement ->
	// manifestPublicationMu) so active PinHistoryReadView readers are protected,
	// and confirm root + published-manifest durability before trusting omission.
	diffOutcome, diffErr := func() (immutableInstallOutcome, error) {
		releaseRetirement, acquired := tryHistoryRetirement()
		if !acquired {
			return immutableInstallOutcome{}, fmt.Errorf("snapshots: refusing to replace differing snapshot file %q while history read lease is active", normRel)
		}
		defer releaseRetirement()

		manifestPublicationMu.Lock()
		defer manifestPublicationMu.Unlock()

		var pathErr error
		normRel, finalAbs, physPath, pathErr = resolveValidatedSnapshotPath(canonRoot, normRel)
		if pathErr != nil {
			return immutableInstallOutcome{}, pathErr
		}
		if expectedPhys != "" && physPath != expectedPhys {
			return immutableInstallOutcome{}, fmt.Errorf("snapshots: destination %q physical target changed from %q to %q before replace", normRel, expectedPhys, physPath)
		}

		endInstall := beginPendingOutputInstall(canonRoot, normRel)
		defer endInstall()

		if err := syncSnapshotOutputDirWithSync(canonRoot, filepath.Join(canonRoot, ManifestFile), nil); err != nil {
			return immutableInstallOutcome{}, fmt.Errorf("snapshots: sync root directory before replacing differing file %q: %w", normRel, err)
		}
		if err := syncPublishedSnapshotManifestsDir(canonRoot); err != nil {
			return immutableInstallOutcome{}, fmt.Errorf("snapshots: sync published manifests before replacing differing file %q: %w", normRel, err)
		}

		var destExisted bool
		var destBeforeFP verifiedSnapshotFileFingerprint
		if info, err := os.Lstat(physPath); err == nil {
			if !info.Mode().IsRegular() {
				return immutableInstallOutcome{}, fmt.Errorf("snapshots: refusing to overwrite non-regular snapshot destination %q", normRel)
			}
			existingSize, existingChecksum, existingFP, fpStable, metaErr := hashImmutableSnapshotFileWithFingerprint(physPath)
			if metaErr != nil {
				return immutableInstallOutcome{}, fmt.Errorf("snapshots: inspect existing snapshot file %q before replace: %w", normRel, metaErr)
			}
			if checksum != "" && existingSize == size && strings.EqualFold(existingChecksum, checksum) {
				if rmErr := os.Remove(srcTmp); rmErr != nil && !os.IsNotExist(rmErr) {
					return immutableInstallOutcome{Reused: true, SrcConsumed: false}, fmt.Errorf("snapshots: remove duplicate staged temp file %q after identical-byte reuse of %q: %w", srcTmp, normRel, rmErr)
				}
				if fpStable {
					recordVerifiedSnapshotFileFingerprint(canonRoot, normRel, existingSize, existingChecksum, existingFP, true)
				}
				if err := syncExistingSnapshotFile(physPath, normRel); err != nil {
					return immutableInstallOutcome{}, err
				}
				recordReusedOutputOwnership(canonRoot, physPath, ownerScope, normRel)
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
			destExisted = true
			destBeforeFP = existingFP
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
		preRenameInfo, srcCheckErr := verifyStagedTempBeforeRename(srcTmp, expectedSrcFP)
		if srcCheckErr != nil {
			return immutableInstallOutcome{}, srcCheckErr
		}
		// Final pre-rename destination revalidation: confirm path binding,
		// unchanged destination identity/absence, pending ownership, and
		// active/published manifest protection immediately before os.Rename.
		if _, _, finalPhys, finalPathErr := resolveValidatedSnapshotPath(canonRoot, normRel); finalPathErr != nil {
			return immutableInstallOutcome{}, finalPathErr
		} else if finalPhys != physPath || (expectedPhys != "" && finalPhys != expectedPhys) {
			return immutableInstallOutcome{}, fmt.Errorf("snapshots: destination %q physical target changed before replace rename (%q -> %q)", normRel, physPath, finalPhys)
		}
		if destExisted {
			postDestInfo, destErr := os.Lstat(physPath)
			if destErr != nil || !postDestInfo.Mode().IsRegular() || !snapshotFileIdentityMatches(destBeforeFP, snapshotFileFingerprint(postDestInfo)) {
				return immutableInstallOutcome{}, fmt.Errorf("snapshots: destination %q changed identity before replace rename", normRel)
			}
			if isProtectedImmutablePathLocked(canonRoot, normRel, ownerScope, 1, true) {
				return immutableInstallOutcome{}, fmt.Errorf("snapshots: refusing to overwrite newly protected immutable snapshot file %q before replace rename", normRel)
			}
		} else {
			if _, destErr := os.Lstat(physPath); !os.IsNotExist(destErr) {
				if destErr == nil {
					return immutableInstallOutcome{}, fmt.Errorf("snapshots: destination %q appeared before replace rename", normRel)
				}
				return immutableInstallOutcome{}, fmt.Errorf("snapshots: inspect destination %q before replace rename: %w", normRel, destErr)
			}
			if err := checkMissingReferencedPathLocked(canonRoot, normRel, size, checksum, ownerScope, 1, true); err != nil {
				return immutableInstallOutcome{}, err
			}
		}
		invalidateVerifiedSnapshotFileStat(canonRoot, normRel)
		if err := os.Rename(srcTmp, physPath); err != nil {
			return immutableInstallOutcome{}, err
		}
		if srcAuth != nil {
			if postInfo, statErr := os.Lstat(physPath); statErr == nil && postInfo.Mode().IsRegular() &&
				os.SameFile(preRenameInfo, postInfo) && postInfo.Size() == preRenameInfo.Size() &&
				postInfo.ModTime().Equal(preRenameInfo.ModTime()) && postInfo.Mode() == preRenameInfo.Mode() {
				postFP := snapshotFileFingerprint(postInfo)
				if postFP.hasChangeTime {
					recordVerifiedSnapshotFileFingerprint(canonRoot, normRel, size, checksum, postFP, true)
				}
			}
		}
		var ownerEpoch uint64
		if ownerScope == nil {
			ownerEpoch = recordCreatedOutputOwnershipAndPin(canonRoot, physPath)
			standalonePinnedPhys = physPath
		} else {
			ownerEpoch = recordCreatedOutputOwnership(canonRoot, physPath)
			ownerScope.EnsurePinnedWithIdentity(normRel, size, checksum)
			if !ownerScope.noAbandonedCleanup {
				if ownerScope.RecordCreatedWithOwnershipAndSlot(normRel, size, checksum, ownerEpoch, physPath, slot) {
					slotAdopted = true
				}
			}
		}
		if err := syncSnapshotOutputDirWithSync(canonRoot, finalAbs, nil); err != nil {
			return immutableInstallOutcome{Created: true, SrcConsumed: true, OwnerEpoch: ownerEpoch, PhysPath: physPath}, err
		}
		return immutableInstallOutcome{Created: true, SrcConsumed: true, OwnerEpoch: ownerEpoch, PhysPath: physPath}, nil
	}()
	if diffErr != nil && diffOutcome.Created && ownerScope == nil {
		cand := builtOutputCleanupCandidate{
			ref:        SegmentRef{Path: normRel, Size: size, Checksum: checksum},
			ownerEpoch: diffOutcome.OwnerEpoch,
			physKey:    diffOutcome.PhysPath,
			slot:       slot,
			ownPinDir:  canonRoot,
		}
		slotAdopted = true
		standalonePinnedPhys = ""
		reclaimUnreferencedBuiltOutputs(canonRoot, nil, cand)
		diffOutcome.reclaimed = true
	}
	return diffOutcome, diffErr
}

// checkImmutableDestinationAvailable verifies under manifestPublicationMu that
// an existing or missing destination at dir/relPath does not conflict with a
// protected live, retired, published, peer-pending, or pinned-reader immutable
// file before starting expensive remote download work. Returns
// alreadyPresent=true when an identical-byte file is already on disk and its
// directory ancestry is durably synced.
func checkImmutableDestinationAvailable(dir, relPath string, size uint64, checksum string, ownerScope *pendingOutputScope) (alreadyPresent bool, err error) {
	return checkImmutableDestinationAvailableWithExpectedPhys(dir, relPath, size, checksum, ownerScope, "")
}

func syncExistingSnapshotFile(physPath, normRel string) error {
	f, err := os.OpenFile(physPath, os.O_RDWR, 0)
	if err != nil {
		var roErr error
		f, roErr = os.Open(physPath)
		if roErr != nil {
			return fmt.Errorf("snapshots: open reused snapshot file %q for sync: %w", normRel, err)
		}
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil && !errors.Is(syncErr, os.ErrInvalid) {
		return fmt.Errorf("snapshots: sync reused snapshot file %q: %w", normRel, syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("snapshots: close reused snapshot file %q: %w", normRel, closeErr)
	}
	return nil
}

func checkImmutableDestinationAvailableWithExpectedPhys(dir, relPath string, size uint64, checksum string, ownerScope *pendingOutputScope, expectedPhys string) (alreadyPresent bool, err error) {
	if dir == "" || relPath == "" {
		return false, errors.New("snapshots: empty snapshot destination")
	}
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return false, err
	}
	normRel, finalAbs, physPath, err := resolveValidatedSnapshotPath(canonRoot, relPath)
	if err != nil {
		return false, err
	}
	if expectedPhys != "" && physPath != expectedPhys {
		return false, fmt.Errorf("snapshots: destination %q physical target changed from %q to %q", normRel, expectedPhys, physPath)
	}
	needsDifferingCheck := false
	present, fastErr := func() (bool, error) {
		manifestPublicationMu.Lock()
		defer manifestPublicationMu.Unlock()

		var pathErr error
		normRel, finalAbs, physPath, pathErr = resolveValidatedSnapshotPath(canonRoot, normRel)
		if pathErr != nil {
			return false, pathErr
		}
		if expectedPhys != "" && physPath != expectedPhys {
			return false, fmt.Errorf("snapshots: destination %q physical target changed from %q to %q", normRel, expectedPhys, physPath)
		}

		endInstall := beginPendingOutputInstall(canonRoot, normRel)
		defer endInstall()

		info, statErr := os.Lstat(physPath)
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
		existingSize, existingChecksum, existingFP, fpStable, metaErr := hashImmutableSnapshotFileWithFingerprint(physPath)
		if metaErr != nil {
			return false, fmt.Errorf("snapshots: inspect existing snapshot file %q: %w", normRel, metaErr)
		}
		sizeMatches := size == 0 || existingSize == size
		if checksum != "" && sizeMatches && strings.EqualFold(existingChecksum, checksum) {
			if fpStable {
				recordVerifiedSnapshotFileFingerprint(canonRoot, normRel, existingSize, existingChecksum, existingFP, true)
			}
			if err := syncExistingSnapshotFile(physPath, normRel); err != nil {
				return false, err
			}
			recordReusedOutputOwnership(canonRoot, physPath, ownerScope, normRel)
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
	normRel, finalAbs, physPath, err = resolveValidatedSnapshotPath(canonRoot, normRel)
	if err != nil {
		return false, err
	}
	if expectedPhys != "" && physPath != expectedPhys {
		return false, fmt.Errorf("snapshots: destination %q physical target changed from %q to %q", normRel, expectedPhys, physPath)
	}
	endInstall := beginPendingOutputInstall(canonRoot, normRel)
	defer endInstall()
	if err := syncSnapshotOutputDirWithSync(canonRoot, filepath.Join(canonRoot, ManifestFile), nil); err != nil {
		return false, fmt.Errorf("snapshots: sync root directory before checking differing destination %q: %w", normRel, err)
	}
	if err := syncPublishedSnapshotManifestsDir(canonRoot); err != nil {
		return false, fmt.Errorf("snapshots: sync published manifests before checking differing destination %q: %w", normRel, err)
	}
	info, statErr := os.Lstat(physPath)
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
	existingSize, existingChecksum, existingFP, fpStable, metaErr := hashImmutableSnapshotFileWithFingerprint(physPath)
	if metaErr != nil {
		return false, fmt.Errorf("snapshots: inspect existing snapshot file %q: %w", normRel, metaErr)
	}
	sizeMatches := size == 0 || existingSize == size
	if checksum != "" && sizeMatches && strings.EqualFold(existingChecksum, checksum) {
		if fpStable {
			recordVerifiedSnapshotFileFingerprint(canonRoot, normRel, existingSize, existingChecksum, existingFP, true)
		}
		recordReusedOutputOwnership(canonRoot, physPath, ownerScope, normRel)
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
// manifest publication makes it active. Uninterrupted inode + change-time
// identity confirmed by an authenticated read-back hash takes an O(1) Lstat
// fast path; any unverified, overwritten, or swapped inode falls back to full
// SHA-256 verification against ref.Checksum.
type verifiedPhysicalRefBinding struct {
	relPath  string
	normRel  string
	physPath string
	fp       verifiedSnapshotFileFingerprint
}

// verifiedManifestPublicationGuard preserves the originally supplied root ->
// canonical root binding, the canonical root directory identity, and every
// verified output ref's physical path & file identity across directory syncs,
// validation callbacks, manifest serialization, and right up to manifest.json
// rename commitment.
type verifiedManifestPublicationGuard struct {
	suppliedDir string
	canonRoot   string
	rootInfo    os.FileInfo
	bindings    []verifiedPhysicalRefBinding
}

func captureManifestRootBindingGuard(dir string) (*verifiedManifestPublicationGuard, error) {
	if dir == "" {
		return nil, nil
	}
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errPendingOutputPhysicalCheck, err)
	}
	rootInfo, statErr := os.Lstat(canonRoot)
	if statErr != nil && !os.IsNotExist(statErr) {
		return nil, fmt.Errorf("%w: inspect snapshot root %q: %w", errPendingOutputPhysicalCheck, canonRoot, statErr)
	}
	if statErr == nil && (!rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0) {
		return nil, fmt.Errorf("%w: snapshot root %q is not a physical directory", errPendingOutputPhysicalCheck, canonRoot)
	}
	if os.IsNotExist(statErr) {
		rootInfo = nil
	}
	return &verifiedManifestPublicationGuard{
		suppliedDir: dir,
		canonRoot:   canonRoot,
		rootInfo:    rootInfo,
	}, nil
}

func (g *verifiedManifestPublicationGuard) revalidate() error {
	if g == nil {
		return nil
	}
	if g.suppliedDir != "" {
		curCanon, err := resolveSnapshotRootStrict(g.suppliedDir)
		if err != nil {
			return fmt.Errorf("%w: snapshot root %q failed revalidation before commit: %w", errPendingOutputPhysicalCheck, g.suppliedDir, err)
		}
		if curCanon != g.canonRoot {
			return fmt.Errorf("%w: snapshot root %q retargeted before commit (%q -> %q)", errPendingOutputPhysicalCheck, g.suppliedDir, g.canonRoot, curCanon)
		}
	}
	if g.rootInfo != nil {
		curRootInfo, err := os.Lstat(g.canonRoot)
		if err != nil {
			return fmt.Errorf("%w: snapshot root %q unavailable before commit: %w", errPendingOutputPhysicalCheck, g.canonRoot, err)
		}
		if !curRootInfo.IsDir() || curRootInfo.Mode()&os.ModeSymlink != 0 || !os.SameFile(g.rootInfo, curRootInfo) {
			return fmt.Errorf("%w: snapshot root %q changed identity before commit", errPendingOutputPhysicalCheck, g.canonRoot)
		}
	}
	return revalidatePhysicalRefBindings(g.canonRoot, g.bindings)
}

func verifyPhysicalSegmentRefsExist(dir string, refs []SegmentRef) error {
	_, err := verifyPhysicalSegmentRefsWithGuard(dir, refs)
	return err
}

func verifyPhysicalSegmentRefsWithBindings(dir string, refs []SegmentRef) (string, []verifiedPhysicalRefBinding, error) {
	guard, err := verifyPhysicalSegmentRefsWithGuard(dir, refs)
	if err != nil {
		return "", nil, err
	}
	return guard.canonRoot, guard.bindings, nil
}

func verifyPhysicalSegmentRefsWithGuard(dir string, refs []SegmentRef) (*verifiedManifestPublicationGuard, error) {
	guard, err := captureManifestRootBindingGuard(dir)
	if err != nil {
		return nil, err
	}
	canonRoot := guard.canonRoot
	bindings := make([]verifiedPhysicalRefBinding, 0, len(refs))
	for _, ref := range refs {
		if ref.Path == "" {
			continue
		}
		normRel, _, physPath, pathErr := resolveValidatedSnapshotPath(canonRoot, ref.Path)
		if pathErr != nil {
			return nil, fmt.Errorf("%w: %v", errPendingOutputPhysicalCheck, pathErr)
		}
		info, err := os.Lstat(physPath)
		if err != nil {
			return nil, fmt.Errorf("%w: %q unavailable at publication: %w", errPendingOutputPhysicalCheck, normRel, err)
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: %q is not a regular file", errPendingOutputPhysicalCheck, normRel)
		}
		if ref.Size > 0 && uint64(info.Size()) != ref.Size {
			return nil, fmt.Errorf("%w: %q size %d does not match expected %d", errPendingOutputPhysicalCheck, normRel, info.Size(), ref.Size)
		}
		verifiedFP := snapshotFileFingerprint(info)
		if strings.TrimSpace(ref.Checksum) != "" {
			if cachedFP, ok := lookupVerifiedSnapshotFileFingerprint(canonRoot, normRel, uint64(info.Size()), ref.Checksum); ok && cachedFP.same(verifiedFP) {
				bindings = append(bindings, verifiedPhysicalRefBinding{
					relPath:  ref.Path,
					normRel:  normRel,
					physPath: physPath,
					fp:       verifiedFP,
				})
				continue
			}
			verifiedStatFallbackHashes.Add(1)
			actualSize, actualChecksum, hashedFP, fpStable, metaErr := hashImmutableSnapshotFileWithFingerprint(physPath)
			if metaErr != nil {
				return nil, fmt.Errorf("%w: inspect %q at publication: %w", errPendingOutputPhysicalCheck, normRel, metaErr)
			}
			if (ref.Size > 0 && actualSize != ref.Size) || !strings.EqualFold(actualChecksum, ref.Checksum) {
				return nil, fmt.Errorf("%w: %q content mismatch at publication (got size=%d checksum=%s, want size=%d checksum=%s)",
					errPendingOutputPhysicalCheck, normRel, actualSize, actualChecksum, ref.Size, ref.Checksum)
			}
			// Re-authenticate supplied root -> canonical root AND logical-to-physical
			// binding immediately after hashing so a mid-hash root or tier symlink
			// retarget cannot commit a manifest pointing at a different root/tier.
			if curCanon, rootErr := resolveSnapshotRootStrict(dir); rootErr != nil || curCanon != canonRoot {
				return nil, fmt.Errorf("%w: snapshot root %q changed during verification (%q -> %q, err=%v)",
					errPendingOutputPhysicalCheck, dir, canonRoot, curCanon, rootErr)
			}
			_, _, postPhys, postPathErr := resolveValidatedSnapshotPath(canonRoot, ref.Path)
			if postPathErr != nil || postPhys != physPath {
				return nil, fmt.Errorf("%w: %q changed physical binding during verification (%q -> %q, err=%v)",
					errPendingOutputPhysicalCheck, normRel, physPath, postPhys, postPathErr)
			}
			verifiedFP = hashedFP
			if fpStable {
				// Use evictIfFull=false so a sequential scan over >cap entries
				// does not evict still-warm entries later in the same manifest.
				recordVerifiedSnapshotFileFingerprint(canonRoot, normRel, actualSize, actualChecksum, hashedFP, false)
			}
		}
		bindings = append(bindings, verifiedPhysicalRefBinding{
			relPath:  ref.Path,
			normRel:  normRel,
			physPath: physPath,
			fp:       verifiedFP,
		})
	}
	guard.bindings = bindings
	return guard, nil
}

func revalidatePhysicalRefBindings(canonRoot string, bindings []verifiedPhysicalRefBinding) error {
	for _, b := range bindings {
		_, _, postPhys, pathErr := resolveValidatedSnapshotPath(canonRoot, b.relPath)
		if pathErr != nil {
			return fmt.Errorf("%w: %q failed post-sync path revalidation: %w", errPendingOutputPhysicalCheck, b.normRel, pathErr)
		}
		if postPhys != b.physPath {
			return fmt.Errorf("%w: %q changed physical binding before commit (%q -> %q)", errPendingOutputPhysicalCheck, b.normRel, b.physPath, postPhys)
		}
		info, lErr := os.Lstat(postPhys)
		if lErr != nil {
			return fmt.Errorf("%w: %q disappeared before commit: %w", errPendingOutputPhysicalCheck, b.normRel, lErr)
		}
		if !info.Mode().IsRegular() || !snapshotFileIdentityMatches(b.fp, snapshotFileFingerprint(info)) {
			return fmt.Errorf("%w: %q changed identity before commit", errPendingOutputPhysicalCheck, b.normRel)
		}
	}
	return nil
}

// verifyAndSyncBuiltSegmentRefs verifies physical presence and syncs output
// directory ancestry for every caller-supplied ref carrying an authenticated
// built-file checksum, while allowing synthetic metadata-only benchmark refs
// (empty Checksum) on public Aggregator.Integrate.
func verifyAndSyncBuiltSegmentRefs(dir string, refs []SegmentRef) error {
	_, err := verifyAndSyncBuiltSegmentRefsWithGuard(dir, refs)
	return err
}

func verifyAndSyncBuiltSegmentRefsWithGuard(dir string, refs []SegmentRef) (*verifiedManifestPublicationGuard, error) {
	var built []SegmentRef
	for _, ref := range refs {
		if ref.Path != "" && strings.TrimSpace(ref.Checksum) != "" {
			built = append(built, ref)
		}
	}
	if len(built) == 0 {
		return captureManifestRootBindingGuard(dir)
	}
	return verifyAndSyncPhysicalSegmentRefsWithGuard(dir, built, nil)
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
	_, err := verifyAndSyncPhysicalSegmentRefsWithGuard(dir, refs, nil)
	return err
}

func verifyAndSyncPhysicalSegmentRefsWithSync(dir string, refs []SegmentRef, syncDir func(string) error) error {
	_, err := verifyAndSyncPhysicalSegmentRefsWithGuard(dir, refs, syncDir)
	return err
}

func verifyAndSyncPhysicalSegmentRefsWithGuard(dir string, refs []SegmentRef, syncDir func(string) error) (*verifiedManifestPublicationGuard, error) {
	guard, err := verifyPhysicalSegmentRefsWithGuard(dir, refs)
	if err != nil {
		return nil, err
	}
	canonRoot := guard.canonRoot
	if err := syncSegmentOutputDirsWithSync(canonRoot, refs, syncDir); err != nil {
		return nil, err
	}
	// Also sync resolved external physical parent dirs when an output sits
	// behind an external tier symlink, then revalidate root + every
	// logical-to-physical binding before manifest publication commits.
	if syncDir == nil {
		syncDir = syncSnapshotOutputDirHook
	}
	syncedPhysDirs := make(map[string]struct{}, 4)
	for _, b := range guard.bindings {
		logParent := filepath.Clean(filepath.Dir(filepath.Join(canonRoot, filepath.FromSlash(b.normRel))))
		physParent := filepath.Clean(filepath.Dir(b.physPath))
		if physParent == logParent || physParent == canonRoot {
			continue
		}
		if _, done := syncedPhysDirs[physParent]; done {
			continue
		}
		if err := syncDir(physParent); err != nil {
			return nil, err
		}
		syncedPhysDirs[physParent] = struct{}{}
	}
	if err := guard.revalidate(); err != nil {
		return nil, err
	}
	return guard, nil
}
