// Package vfsfault implements a deterministic 4-tier power-loss and I/O fault
// simulating virtual filesystem (vfs.FS) inspired by ALICE, PoWER, and
// ethrex-vopr.
//
// It separates durable synced storage state from volatile OS page-cache data
// and unsynced directory metadata across go-tron's four storage tiers
// (chaindata/, history/, state-snapshots/, ancient/), supporting non-mutating
// point-in-time power-cut snapshots via CloneCrashImage.
package vfsfault

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/cockroachdb/errors/oserror"
	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/bloom"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/ethereum/go-ethereum/ethdb"
)

// StorageTier classifies a VFS path into go-tron's 4-tier storage architecture.
type StorageTier uint8

const (
	TierOther StorageTier = iota
	TierChainData
	TierHistory
	TierStateSnapshots
	TierAncient
)

func (t StorageTier) String() string {
	switch t {
	case TierChainData:
		return "chaindata"
	case TierHistory:
		return "history"
	case TierStateSnapshots:
		return "state-snapshots"
	case TierAncient:
		return "ancient"
	default:
		return "other"
	}
}

// ClassifyTier determines which of the 4 go-tron storage tiers owns p.
func ClassifyTier(p string) StorageTier {
	clean := normalizePath(p)
	if clean == "" {
		return TierOther
	}
	for _, seg := range strings.Split(clean, "/") {
		switch seg {
		case "chaindata":
			return TierChainData
		case "history":
			return TierHistory
		case "state-snapshots":
			return TierStateSnapshots
		case "ancient":
			return TierAncient
		}
	}
	return TierOther
}

// OpKind identifies a filesystem mutation or durability barrier.
type OpKind uint8

const (
	OpFileWrite OpKind = iota + 1
	OpFileSync
	OpFileSyncData
	OpFileSyncTo
	OpDirCreateDir
	OpDirSetEntry
	OpDirLink
	OpDirRemove
	OpDirRename
	OpDirSync
)

func (k OpKind) String() string {
	switch k {
	case OpFileWrite:
		return "file_write"
	case OpFileSync:
		return "file_sync"
	case OpFileSyncData:
		return "file_sync_data"
	case OpFileSyncTo:
		return "file_sync_to"
	case OpDirCreateDir:
		return "dir_mkdir"
	case OpDirSetEntry:
		return "dir_set_entry"
	case OpDirLink:
		return "dir_link"
	case OpDirRemove:
		return "dir_remove"
	case OpDirRename:
		return "dir_rename"
	case OpDirSync:
		return "dir_sync"
	default:
		return "unknown"
	}
}

// VolatileOp records one unsynced page-cache write or directory metadata op
// sitting between live visibility and durable storage.
type VolatileOp struct {
	Seq       uint64
	Tier      StorageTier
	Kind      OpKind
	Path      string
	OldPath   string
	DirIno    uint64
	SrcDirIno uint64
	Name      string
	SrcName   string
	TargetIno uint64
	Offset    int64
	Data      []byte
}

// OpEvent is emitted to an optional observer or fault-injection rule.
type OpEvent struct {
	Seq   uint64
	Tier  StorageTier
	Kind  OpKind
	Path  string
	Bytes int
	IsDir bool
}

// TierMetrics summarizes cumulative operations and currently unsynced ops for a tier.
type TierMetrics struct {
	Writes             uint64
	BytesWritten       uint64
	FileSyncs          uint64
	DirSyncs           uint64
	SyncTos            uint64
	Creates            uint64
	Renames            uint64
	Removes            uint64
	Links              uint64
	PendingVolatileOps int
}

type crashModeKind uint8

const (
	crashModeDropAll crashModeKind = iota
	crashModeKeepPrefix
	crashModeRandomSubset
)

// CrashMode selects how unsynced volatile writes and directory metadata ops
// are resolved when taking a simulated power-cut image via CloneCrashImage.
type CrashMode struct {
	kind   crashModeKind
	prefix int
	rng    *rand.Rand
}

// DropAllUnsynced discards every unsynced file write and every unsynced
// directory entry mutation (pure last-fsync durable cut).
var DropAllUnsynced = CrashMode{kind: crashModeDropAll}

// KeepVolatilePrefix retains the first k ordered unsynced volatile operations
// in program order and drops the remaining suffix.
func KeepVolatilePrefix(k int) CrashMode {
	return CrashMode{kind: crashModeKeepPrefix, prefix: k}
}

// RandomUnsyncedSubset retains an out-of-order subset of unsynced operations
// across independent inode data streams and directory metadata journals using
// rng (or a deterministic PRNG seeded from CloneCrashImage's seed when rng is nil).
func RandomUnsyncedSubset(rng *rand.Rand) CrashMode {
	return CrashMode{kind: crashModeRandomSubset, rng: rng}
}

const rootInodeID uint64 = 1

type faultInode struct {
	id      uint64
	isDir   bool
	name    string
	modTime time.Time

	// Regular file data: liveData is immediately visible to Read/ReadAt/Stat;
	// durableData reflects the last File.Sync / File.SyncData barrier.
	liveData    []byte
	durableData []byte

	// Directory linkage & entries: liveEntries is immediately visible to
	// Open/List/Stat; durableEntries reflects the last directory Sync() barrier.
	parent         uint64
	parentName     string
	liveEntries    map[string]uint64
	durableEntries map[string]uint64
}

type faultFileInfo struct {
	name    string
	size    int64
	isDir   bool
	modTime time.Time
}

func (fi faultFileInfo) Name() string { return fi.name }
func (fi faultFileInfo) Size() int64  { return fi.size }
func (fi faultFileInfo) Mode() os.FileMode {
	if fi.isDir {
		return os.ModeDir | 0o755
	}
	return 0o644
}
func (fi faultFileInfo) ModTime() time.Time { return fi.modTime }
func (fi faultFileInfo) IsDir() bool        { return fi.isDir }
func (fi faultFileInfo) Sys() any           { return nil }

// FaultInjectingFS is a thread-safe in-memory vfs.FS that models POSIX
// page-cache volatility, directory-sync requirements, and non-destructive
// power-loss crash cloning across go-tron's 4 storage tiers.
type FaultInjectingFS struct {
	mu               sync.Mutex
	nextIno          uint64
	nextSeq          uint64
	inodes           map[uint64]*faultInode
	volatileOps      []VolatileOp
	lockedFiles      map[string]struct{}
	pageCoalesceSize int
	ignoreSyncs      bool
	volatileWALDirs  map[string]int
	stats            map[StorageTier]*TierMetrics
	faultRule        func(OpEvent) error
	observer         func(OpEvent)
}

var _ vfs.FS = (*FaultInjectingFS)(nil)

// NewFaultInjectingFS constructs an empty 4-tier power-loss simulating VFS.
func NewFaultInjectingFS() *FaultInjectingFS {
	root := &faultInode{
		id:             rootInodeID,
		isDir:          true,
		name:           "/",
		modTime:        time.Unix(1_700_000_000, 0),
		liveEntries:    make(map[string]uint64),
		durableEntries: make(map[string]uint64),
	}
	fs := &FaultInjectingFS{
		nextIno:         rootInodeID + 1,
		inodes:          map[uint64]*faultInode{rootInodeID: root},
		lockedFiles:     make(map[string]struct{}),
		volatileWALDirs: make(map[string]int),
		stats:           make(map[StorageTier]*TierMetrics),
	}
	for _, tier := range []StorageTier{TierOther, TierChainData, TierHistory, TierStateSnapshots, TierAncient} {
		fs.stats[tier] = &TierMetrics{}
	}
	return fs
}

// NewOverlayFromFS initializes a FaultInjectingFS seeded with the durable
// contents of baseDir from srcFS (all copied files and directories start synced).
func NewOverlayFromFS(srcFS vfs.FS, baseDir string) (*FaultInjectingFS, error) {
	dst := NewFaultInjectingFS()
	if _, err := vfs.Clone(srcFS, dst, baseDir, normalizePath(baseDir), vfs.CloneSync); err != nil {
		return nil, err
	}
	dst.SyncAll()
	return dst, nil
}

// SetPageCoalesceSize configures optional coalescing of adjacent contiguous
// unsynced file writes falling within the same page boundary (e.g. 4096 bytes).
// Zero (the default) keeps each Write/WriteAt call as a distinct ordered op.
func (fs *FaultInjectingFS) SetPageCoalesceSize(bytes int) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if bytes < 0 {
		bytes = 0
	}
	fs.pageCoalesceSize = bytes
}

// SetIgnoreSyncs makes subsequent file and directory Sync calls no-ops while
// keeping live reads consistent, useful when closing an engine before resetting.
func (fs *FaultInjectingFS) SetIgnoreSyncs(ignore bool) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.ignoreSyncs = ignore
}

// SetFaultRule installs an optional deterministic I/O error injector evaluated
// prior to applying operations. Pass nil to clear.
func (fs *FaultInjectingFS) SetFaultRule(rule func(OpEvent) error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.faultRule = rule
}

// SetObserver installs a post-operation hook invoked AFTER releasing fs.mu, so
// the callback may safely call CloneCrashImage, VolatileOps, or TierStats at
// exact inter-tier boundaries (e.g. right after history/ WAL Sync and before
// chaindata/ hot write).
func (fs *FaultInjectingFS) SetObserver(fn func(OpEvent)) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.observer = fn
}

// SyncAll durably persists every live directory entry and file buffer in fs.
func (fs *FaultInjectingFS) SyncAll() {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	for _, ino := range fs.inodes {
		if ino.isDir {
			ino.durableEntries = cloneDirEntries(ino.liveEntries)
		} else {
			ino.durableData = bytes.Clone(ino.liveData)
		}
	}
	fs.volatileOps = nil
	fs.gcUnreachableLocked(true)
}

// VolatileOpCount returns the number of currently unsynced volatile operations.
func (fs *FaultInjectingFS) VolatileOpCount() int {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return len(fs.volatileOps)
}

// VolatileOps returns a deep copy of the ordered unsynced volatile operations.
func (fs *FaultInjectingFS) VolatileOps() []VolatileOp {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	out := make([]VolatileOp, len(fs.volatileOps))
	for i, op := range fs.volatileOps {
		op.Data = bytes.Clone(op.Data)
		out[i] = op
	}
	return out
}

// TierStats returns cumulative and pending metrics for tier.
func (fs *FaultInjectingFS) TierStats(tier StorageTier) TierMetrics {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	m := fs.tierMetricsLocked(tier)
	cp := *m
	pending := 0
	for _, op := range fs.volatileOps {
		if op.Tier == tier {
			pending++
		}
	}
	cp.PendingVolatileOps = pending
	return cp
}

// AllTierStats snapshots metrics across all storage tiers.
func (fs *FaultInjectingFS) AllTierStats() map[StorageTier]TierMetrics {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	pending := make(map[StorageTier]int, 5)
	for _, op := range fs.volatileOps {
		pending[op.Tier]++
	}
	out := make(map[StorageTier]TierMetrics, len(fs.stats))
	for tier, m := range fs.stats {
		cp := *m
		cp.PendingVolatileOps = pending[tier]
		out[tier] = cp
	}
	return out
}

func (fs *FaultInjectingFS) tierMetricsLocked(tier StorageTier) *TierMetrics {
	m, ok := fs.stats[tier]
	if !ok {
		m = &TierMetrics{}
		fs.stats[tier] = m
	}
	return m
}

func (fs *FaultInjectingFS) checkFaultLocked(kind OpKind, p string, size int, isDir bool) error {
	if fs.faultRule == nil {
		return nil
	}
	return fs.faultRule(OpEvent{
		Seq:   fs.nextSeq + 1,
		Tier:  ClassifyTier(p),
		Kind:  kind,
		Path:  normalizePath(p),
		Bytes: size,
		IsDir: isDir,
	})
}

func (fs *FaultInjectingFS) emitObserver(observer func(OpEvent), ev OpEvent) {
	if observer != nil {
		observer(ev)
	}
}

func normalizePath(p string) string {
	p = strings.ReplaceAll(p, "\\", "/")
	if p == "" || p == "." || p == "/" {
		return ""
	}
	clean := path.Clean("/" + p)
	clean = strings.TrimPrefix(clean, "/")
	if clean == "." {
		return ""
	}
	return clean
}

func splitParentBase(p string) (parent string, base string, err error) {
	clean := normalizePath(p)
	if clean == "" {
		return "", "", errors.New("vfsfault: root path has no parent entry")
	}
	idx := strings.LastIndexByte(clean, '/')
	if idx < 0 {
		return "", clean, nil
	}
	return clean[:idx], clean[idx+1:], nil
}

func cloneDirEntries(src map[string]uint64) map[string]uint64 {
	dst := make(map[string]uint64, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func (fs *FaultInjectingFS) resolveLiveLocked(clean string, opName string) (*faultInode, error) {
	cur := fs.inodes[rootInodeID]
	if clean == "" {
		return cur, nil
	}
	for _, seg := range strings.Split(clean, "/") {
		if !cur.isDir {
			return nil, &os.PathError{Op: opName, Path: clean, Err: errors.New("not a directory")}
		}
		childID, ok := cur.liveEntries[seg]
		if !ok {
			return nil, &os.PathError{Op: opName, Path: clean, Err: oserror.ErrNotExist}
		}
		child := fs.inodes[childID]
		if child == nil {
			return nil, &os.PathError{Op: opName, Path: clean, Err: oserror.ErrNotExist}
		}
		cur = child
	}
	return cur, nil
}

func (fs *FaultInjectingFS) resolveParentLiveLocked(fullname, opName string) (*faultInode, string, error) {
	parentPath, base, err := splitParentBase(fullname)
	if err != nil {
		return nil, "", &os.PathError{Op: opName, Path: fullname, Err: oserror.ErrInvalid}
	}
	parent, err := fs.resolveLiveLocked(parentPath, opName)
	if err != nil {
		return nil, "", err
	}
	if !parent.isDir {
		return nil, "", &os.PathError{Op: opName, Path: fullname, Err: errors.New("not a directory")}
	}
	return parent, base, nil
}

func (fs *FaultInjectingFS) appendVolatileOpLocked(op VolatileOp) uint64 {
	fs.nextSeq++
	op.Seq = fs.nextSeq
	if op.Kind == OpFileWrite && fs.pageCoalesceSize > 0 && len(fs.volatileOps) > 0 {
		last := &fs.volatileOps[len(fs.volatileOps)-1]
		if last.Kind == OpFileWrite && last.TargetIno == op.TargetIno {
			lastEnd := last.Offset + int64(len(last.Data))
			pageSize := int64(fs.pageCoalesceSize)
			if op.Offset == lastEnd && (last.Offset/pageSize) == ((op.Offset+int64(len(op.Data))-1)/pageSize) {
				last.Data = append(last.Data, op.Data...)
				return op.Seq
			}
		}
	}
	fs.volatileOps = append(fs.volatileOps, op)
	return op.Seq
}

// Create implements vfs.FS.
func (fs *FaultInjectingFS) Create(fullname string) (vfs.File, error) {
	fs.mu.Lock()
	return fs.createAndUnlock(fullname)
}

// createAndUnlock consumes the caller's lock and dispatches observers outside it.
func (fs *FaultInjectingFS) createAndUnlock(fullname string) (vfs.File, error) {
	if err := fs.checkFaultLocked(OpDirSetEntry, fullname, 0, false); err != nil {
		fs.mu.Unlock()
		return nil, err
	}
	parent, base, err := fs.resolveParentLiveLocked(fullname, "create")
	if err != nil {
		fs.mu.Unlock()
		return nil, err
	}
	if existingID, ok := parent.liveEntries[base]; ok {
		if existing := fs.inodes[existingID]; existing != nil && existing.isDir {
			fs.mu.Unlock()
			return nil, &os.PathError{Op: "create", Path: fullname, Err: errors.New("is a directory")}
		}
	}
	inoID := fs.nextIno
	fs.nextIno++
	ino := &faultInode{
		id:      inoID,
		isDir:   false,
		name:    base,
		modTime: time.Now(),
	}
	fs.inodes[inoID] = ino
	parent.liveEntries[base] = inoID

	clean := normalizePath(fullname)
	tier := ClassifyTier(clean)
	fs.tierMetricsLocked(tier).Creates++
	seq := fs.appendVolatileOpLocked(VolatileOp{
		Tier:      tier,
		Kind:      OpDirSetEntry,
		Path:      clean,
		DirIno:    parent.id,
		Name:      base,
		TargetIno: inoID,
	})
	f := &faultFile{
		fs:    fs,
		ino:   ino,
		path:  clean,
		read:  true,
		write: true,
	}
	obs := fs.observer
	fs.mu.Unlock()

	fs.emitObserver(obs, OpEvent{Seq: seq, Tier: tier, Kind: OpDirSetEntry, Path: clean})
	return f, nil
}

// Link implements vfs.FS.
func (fs *FaultInjectingFS) Link(oldname, newname string) error {
	fs.mu.Lock()
	if err := fs.checkFaultLocked(OpDirLink, newname, 0, false); err != nil {
		fs.mu.Unlock()
		return err
	}
	target, err := fs.resolveLiveLocked(normalizePath(oldname), "link")
	if err != nil {
		fs.mu.Unlock()
		return &os.LinkError{Op: "link", Old: oldname, New: newname, Err: oserror.ErrNotExist}
	}
	if target.isDir {
		fs.mu.Unlock()
		return &os.LinkError{Op: "link", Old: oldname, New: newname, Err: oserror.ErrPermission}
	}
	dstParent, dstBase, err := fs.resolveParentLiveLocked(newname, "link")
	if err != nil {
		fs.mu.Unlock()
		return &os.LinkError{Op: "link", Old: oldname, New: newname, Err: oserror.ErrNotExist}
	}
	if _, exists := dstParent.liveEntries[dstBase]; exists {
		fs.mu.Unlock()
		return &os.LinkError{Op: "link", Old: oldname, New: newname, Err: oserror.ErrExist}
	}
	dstParent.liveEntries[dstBase] = target.id
	cleanNew := normalizePath(newname)
	tier := ClassifyTier(cleanNew)
	fs.tierMetricsLocked(tier).Links++
	seq := fs.appendVolatileOpLocked(VolatileOp{
		Tier:      tier,
		Kind:      OpDirLink,
		Path:      cleanNew,
		OldPath:   normalizePath(oldname),
		DirIno:    dstParent.id,
		Name:      dstBase,
		TargetIno: target.id,
	})
	obs := fs.observer
	fs.mu.Unlock()

	fs.emitObserver(obs, OpEvent{Seq: seq, Tier: tier, Kind: OpDirLink, Path: cleanNew})
	return nil
}

// Open implements vfs.FS.
func (fs *FaultInjectingFS) Open(fullname string, opts ...vfs.OpenOption) (vfs.File, error) {
	fs.mu.Lock()
	clean := normalizePath(fullname)
	ino, err := fs.resolveLiveLocked(clean, "open")
	if err != nil {
		fs.mu.Unlock()
		return nil, err
	}
	f := &faultFile{
		fs:   fs,
		ino:  ino,
		path: clean,
		read: !ino.isDir,
	}
	fs.mu.Unlock()

	for _, opt := range opts {
		opt.Apply(f)
	}
	return f, nil
}

// OpenReadWrite implements vfs.FS.
func (fs *FaultInjectingFS) OpenReadWrite(fullname string, opts ...vfs.OpenOption) (vfs.File, error) {
	fs.mu.Lock()
	clean := normalizePath(fullname)
	ino, err := fs.resolveLiveLocked(clean, "open")
	if err == nil {
		if ino.isDir {
			fs.mu.Unlock()
			return nil, &os.PathError{Op: "open", Path: fullname, Err: errors.New("is a directory")}
		}
		f := &faultFile{
			fs:    fs,
			ino:   ino,
			path:  clean,
			read:  true,
			write: true,
		}
		fs.mu.Unlock()
		for _, opt := range opts {
			opt.Apply(f)
		}
		return f, nil
	}
	var pathErr *os.PathError
	if errors.As(err, &pathErr) && errors.Is(pathErr.Err, oserror.ErrNotExist) {
		f, createErr := fs.createAndUnlock(fullname)
		if createErr != nil {
			return nil, createErr
		}
		for _, opt := range opts {
			opt.Apply(f)
		}
		return f, nil
	}
	fs.mu.Unlock()
	return nil, err
}

// OpenDir implements vfs.FS.
func (fs *FaultInjectingFS) OpenDir(fullname string) (vfs.File, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	clean := normalizePath(fullname)
	ino, err := fs.resolveLiveLocked(clean, "opendir")
	if err != nil {
		return nil, err
	}
	if !ino.isDir {
		return nil, &os.PathError{Op: "opendir", Path: fullname, Err: errors.New("not a directory")}
	}
	return &faultFile{
		fs:   fs,
		ino:  ino,
		path: clean,
	}, nil
}

// Remove implements vfs.FS.
func (fs *FaultInjectingFS) Remove(fullname string) error {
	fs.mu.Lock()
	if err := fs.checkFaultLocked(OpDirRemove, fullname, 0, false); err != nil {
		fs.mu.Unlock()
		return err
	}
	parent, base, err := fs.resolveParentLiveLocked(fullname, "remove")
	if err != nil {
		fs.mu.Unlock()
		return err
	}
	childID, ok := parent.liveEntries[base]
	if !ok {
		fs.mu.Unlock()
		return &os.PathError{Op: "remove", Path: fullname, Err: oserror.ErrNotExist}
	}
	child := fs.inodes[childID]
	if child != nil && child.isDir && len(child.liveEntries) > 0 {
		fs.mu.Unlock()
		return &os.PathError{Op: "remove", Path: fullname, Err: syscall.ENOTEMPTY}
	}
	delete(parent.liveEntries, base)
	clean := normalizePath(fullname)
	tier := ClassifyTier(clean)
	fs.tierMetricsLocked(tier).Removes++
	seq := fs.appendVolatileOpLocked(VolatileOp{
		Tier:   tier,
		Kind:   OpDirRemove,
		Path:   clean,
		DirIno: parent.id,
		Name:   base,
	})
	obs := fs.observer
	fs.mu.Unlock()

	fs.emitObserver(obs, OpEvent{Seq: seq, Tier: tier, Kind: OpDirRemove, Path: clean})
	return nil
}

// RemoveAll implements vfs.FS.
func (fs *FaultInjectingFS) RemoveAll(fullname string) error {
	fs.mu.Lock()
	if err := fs.checkFaultLocked(OpDirRemove, fullname, 0, false); err != nil {
		fs.mu.Unlock()
		return err
	}
	clean := normalizePath(fullname)
	if clean == "" {
		fs.mu.Unlock()
		return errors.New("vfsfault: cannot RemoveAll root directory")
	}
	parent, base, err := fs.resolveParentLiveLocked(fullname, "removeall")
	if err != nil {
		fs.mu.Unlock()
		if oserror.IsNotExist(err) {
			return nil
		}
		return err
	}
	childID, ok := parent.liveEntries[base]
	if !ok {
		fs.mu.Unlock()
		return nil
	}
	var seq uint64
	tier := ClassifyTier(clean)
	var removeSubtree func(dir *faultInode, prefix string)
	removeSubtree = func(dir *faultInode, prefix string) {
		names := make([]string, 0, len(dir.liveEntries))
		for name := range dir.liveEntries {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			subID := dir.liveEntries[name]
			sub := fs.inodes[subID]
			subPath := prefix + "/" + name
			if sub != nil && sub.isDir {
				removeSubtree(sub, subPath)
			}
			delete(dir.liveEntries, name)
			fs.tierMetricsLocked(ClassifyTier(subPath)).Removes++
			seq = fs.appendVolatileOpLocked(VolatileOp{
				Tier:   ClassifyTier(subPath),
				Kind:   OpDirRemove,
				Path:   subPath,
				DirIno: dir.id,
				Name:   name,
			})
		}
	}
	if child := fs.inodes[childID]; child != nil && child.isDir {
		removeSubtree(child, clean)
	}
	delete(parent.liveEntries, base)
	fs.tierMetricsLocked(tier).Removes++
	seq = fs.appendVolatileOpLocked(VolatileOp{
		Tier:   tier,
		Kind:   OpDirRemove,
		Path:   clean,
		DirIno: parent.id,
		Name:   base,
	})
	obs := fs.observer
	fs.mu.Unlock()

	fs.emitObserver(obs, OpEvent{Seq: seq, Tier: tier, Kind: OpDirRemove, Path: clean})
	return nil
}

// Rename implements vfs.FS.
func (fs *FaultInjectingFS) Rename(oldname, newname string) error {
	fs.mu.Lock()
	if err := fs.checkFaultLocked(OpDirRename, newname, 0, false); err != nil {
		fs.mu.Unlock()
		return err
	}
	srcParent, srcBase, err := fs.resolveParentLiveLocked(oldname, "rename")
	if err != nil {
		fs.mu.Unlock()
		return err
	}
	targetID, ok := srcParent.liveEntries[srcBase]
	if !ok {
		fs.mu.Unlock()
		return &os.PathError{Op: "rename", Path: oldname, Err: oserror.ErrNotExist}
	}
	dstParent, dstBase, err := fs.resolveParentLiveLocked(newname, "rename")
	if err != nil {
		fs.mu.Unlock()
		return err
	}
	if srcParent.id == dstParent.id && srcBase == dstBase {
		fs.mu.Unlock()
		return nil
	}
	delete(srcParent.liveEntries, srcBase)
	dstParent.liveEntries[dstBase] = targetID
	if target := fs.inodes[targetID]; target != nil {
		target.name = dstBase
		if target.isDir {
			target.parent = dstParent.id
			target.parentName = dstBase
		}
	}

	cleanNew := normalizePath(newname)
	tier := ClassifyTier(cleanNew)
	fs.tierMetricsLocked(tier).Renames++
	seq := fs.appendVolatileOpLocked(VolatileOp{
		Tier:      tier,
		Kind:      OpDirRename,
		Path:      cleanNew,
		OldPath:   normalizePath(oldname),
		DirIno:    dstParent.id,
		SrcDirIno: srcParent.id,
		Name:      dstBase,
		SrcName:   srcBase,
		TargetIno: targetID,
	})
	obs := fs.observer
	fs.mu.Unlock()

	fs.emitObserver(obs, OpEvent{Seq: seq, Tier: tier, Kind: OpDirRename, Path: cleanNew})
	return nil
}

// ReuseForWrite implements vfs.FS.
func (fs *FaultInjectingFS) ReuseForWrite(oldname, newname string) (vfs.File, error) {
	if err := fs.Rename(oldname, newname); err != nil {
		return nil, err
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	clean := normalizePath(newname)
	ino, err := fs.resolveLiveLocked(clean, "reuse")
	if err != nil {
		return nil, err
	}
	if ino.isDir {
		return nil, &os.PathError{Op: "reuse", Path: newname, Err: errors.New("is a directory")}
	}
	return &faultFile{
		fs:    fs,
		ino:   ino,
		path:  clean,
		read:  false,
		write: true,
		wpos:  0,
	}, nil
}

// MkdirAll implements vfs.FS.
func (fs *FaultInjectingFS) MkdirAll(dirname string, perm os.FileMode) error {
	fs.mu.Lock()
	if err := fs.checkFaultLocked(OpDirCreateDir, dirname, 0, true); err != nil {
		fs.mu.Unlock()
		return err
	}
	clean := normalizePath(dirname)
	if clean == "" {
		fs.mu.Unlock()
		return nil
	}
	cur := fs.inodes[rootInodeID]
	var curPath string
	var lastSeq uint64
	createdAny := false
	for _, seg := range strings.Split(clean, "/") {
		if curPath == "" {
			curPath = seg
		} else {
			curPath = curPath + "/" + seg
		}
		childID, ok := cur.liveEntries[seg]
		if ok {
			child := fs.inodes[childID]
			if child == nil || !child.isDir {
				fs.mu.Unlock()
				return &os.PathError{Op: "mkdir", Path: dirname, Err: errors.New("not a directory")}
			}
			cur = child
			continue
		}
		newID := fs.nextIno
		fs.nextIno++
		child := &faultInode{
			id:             newID,
			isDir:          true,
			name:           seg,
			modTime:        time.Now(),
			parent:         cur.id,
			parentName:     seg,
			liveEntries:    make(map[string]uint64),
			durableEntries: make(map[string]uint64),
		}
		fs.inodes[newID] = child
		cur.liveEntries[seg] = newID
		tier := ClassifyTier(curPath)
		fs.tierMetricsLocked(tier).Creates++
		lastSeq = fs.appendVolatileOpLocked(VolatileOp{
			Tier:      tier,
			Kind:      OpDirCreateDir,
			Path:      curPath,
			DirIno:    cur.id,
			Name:      seg,
			TargetIno: newID,
		})
		createdAny = true
		cur = child
	}
	obs := fs.observer
	fs.mu.Unlock()

	if createdAny {
		fs.emitObserver(obs, OpEvent{Seq: lastSeq, Tier: ClassifyTier(clean), Kind: OpDirCreateDir, Path: clean, IsDir: true})
	}
	return nil
}

// Lock implements vfs.FS.
func (fs *FaultInjectingFS) Lock(fullname string) (io.Closer, error) {
	clean := normalizePath(fullname)
	fs.mu.Lock()
	if _, locked := fs.lockedFiles[clean]; locked {
		fs.mu.Unlock()
		return nil, syscall.EAGAIN
	}
	fs.lockedFiles[clean] = struct{}{}
	fs.mu.Unlock()

	f, err := fs.Create(fullname)
	if err != nil {
		fs.mu.Lock()
		delete(fs.lockedFiles, clean)
		fs.mu.Unlock()
		return nil, err
	}
	return &faultFileLock{
		fs:   fs,
		file: f,
		path: clean,
	}, nil
}

// List implements vfs.FS.
func (fs *FaultInjectingFS) List(dirname string) ([]string, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	clean := normalizePath(dirname)
	dir, err := fs.resolveLiveLocked(clean, "list")
	if err != nil {
		return nil, err
	}
	if !dir.isDir {
		return nil, &os.PathError{Op: "list", Path: dirname, Err: errors.New("not a directory")}
	}
	names := make([]string, 0, len(dir.liveEntries))
	for name := range dir.liveEntries {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

// Stat implements vfs.FS.
func (fs *FaultInjectingFS) Stat(name string) (os.FileInfo, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	clean := normalizePath(name)
	ino, err := fs.resolveLiveLocked(clean, "stat")
	if err != nil {
		return nil, err
	}
	return faultFileInfo{
		name:    ino.name,
		size:    int64(len(ino.liveData)),
		isDir:   ino.isDir,
		modTime: ino.modTime,
	}, nil
}

// PathBase implements vfs.FS.
func (*FaultInjectingFS) PathBase(p string) string {
	return path.Base(strings.ReplaceAll(p, "\\", "/"))
}

// PathJoin implements vfs.FS.
func (*FaultInjectingFS) PathJoin(elem ...string) string {
	cleaned := make([]string, len(elem))
	for i, e := range elem {
		cleaned[i] = strings.ReplaceAll(e, "\\", "/")
	}
	return path.Join(cleaned...)
}

// PathDir implements vfs.FS.
func (*FaultInjectingFS) PathDir(p string) string {
	return path.Dir(strings.ReplaceAll(p, "\\", "/"))
}

// GetDiskUsage implements vfs.FS.
func (fs *FaultInjectingFS) GetDiskUsage(string) (vfs.DiskUsage, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	var used uint64
	for _, ino := range fs.inodes {
		if !ino.isDir {
			used += uint64(len(ino.liveData))
		}
	}
	const total = uint64(1) << 40 // 1 TiB virtual volume
	avail := uint64(0)
	if total > used {
		avail = total - used
	}
	return vfs.DiskUsage{
		AvailBytes: avail,
		TotalBytes: total,
		UsedBytes:  used,
	}, nil
}

func (fs *FaultInjectingFS) syncFileDurableLocked(ino *faultInode) {
	ino.durableData = bytes.Clone(ino.liveData)
	dst := fs.volatileOps[:0]
	for _, op := range fs.volatileOps {
		if op.Kind == OpFileWrite && op.TargetIno == ino.id {
			continue
		}
		dst = append(dst, op)
	}
	clear(fs.volatileOps[len(dst):])
	fs.volatileOps = dst
}

func (fs *FaultInjectingFS) syncDirDurableLocked(dir *faultInode) {
	dir.durableEntries = cloneDirEntries(dir.liveEntries)

	// Anchor ancestor directory existence links so a synced subdirectory (e.g.
	// Pebble's OpenDir("gtron/chaindata").Sync()) is reachable from root across
	// power loss without syncing unrelated sibling files in ancestor directories.
	anchoredPairs := make(map[[2]uint64]struct{})
	cur := dir
	for cur.parent != 0 {
		parent := fs.inodes[cur.parent]
		if parent == nil {
			break
		}
		if id, ok := parent.liveEntries[cur.parentName]; ok && id == cur.id {
			parent.durableEntries[cur.parentName] = cur.id
			anchoredPairs[[2]uint64{parent.id, cur.id}] = struct{}{}
		}
		cur = parent
	}

	dst := fs.volatileOps[:0]
	for _, op := range fs.volatileOps {
		switch op.Kind {
		case OpDirCreateDir:
			if op.DirIno == dir.id {
				continue
			}
			if _, anchored := anchoredPairs[[2]uint64{op.DirIno, op.TargetIno}]; anchored {
				continue
			}
		case OpDirSetEntry, OpDirLink, OpDirRemove:
			if op.DirIno == dir.id {
				continue
			}
		case OpDirRename:
			if op.DirIno == dir.id && op.SrcDirIno == dir.id {
				continue
			}
			if op.DirIno == dir.id && op.SrcDirIno != dir.id {
				// Destination directory is now durable; source directory still
				// requires its own Sync() to durably unlink SrcName.
				op.Kind = OpDirRemove
				op.DirIno = op.SrcDirIno
				op.Name = op.SrcName
				op.SrcDirIno = 0
				op.SrcName = ""
			} else if op.SrcDirIno == dir.id && op.DirIno != dir.id {
				// Source directory is now durable; destination directory still
				// requires its own Sync() to durably link Name.
				op.Kind = OpDirSetEntry
				op.SrcDirIno = 0
				op.SrcName = ""
			}
		}
		dst = append(dst, op)
	}
	clear(fs.volatileOps[len(dst):])
	fs.volatileOps = dst
}

// CloneCrashImage produces a detached post-power-cut filesystem image according
// to mode without mutating fs or disturbing open file handles/locks on fs.
func (fs *FaultInjectingFS) CloneCrashImage(mode CrashMode, seed int64) vfs.FS {
	return fs.CloneCrashFaultFS(mode, seed)
}

// CloneCrashFaultFS is the concrete *FaultInjectingFS variant of CloneCrashImage.
func (fs *FaultInjectingFS) CloneCrashFaultFS(mode CrashMode, seed int64) *FaultInjectingFS {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	clone := NewFaultInjectingFS()
	clone.nextIno = fs.nextIno
	clone.nextSeq = fs.nextSeq
	clone.inodes = make(map[uint64]*faultInode, len(fs.inodes))

	for id, orig := range fs.inodes {
		cp := &faultInode{
			id:         orig.id,
			isDir:      orig.isDir,
			name:       orig.name,
			modTime:    orig.modTime,
			parent:     orig.parent,
			parentName: orig.parentName,
		}
		if orig.isDir {
			cp.durableEntries = cloneDirEntries(orig.durableEntries)
			cp.liveEntries = cloneDirEntries(orig.durableEntries)
		} else {
			cp.durableData = bytes.Clone(orig.durableData)
			cp.liveData = bytes.Clone(orig.durableData)
		}
		clone.inodes[id] = cp
	}

	selected := selectCrashOpsLocked(fs.volatileOps, mode, seed)
	for _, op := range selected {
		clone.applyCrashOpLocked(op)
	}
	clone.gcUnreachableLocked(false)
	return clone
}

type streamKey struct {
	isDir bool
	ino   uint64
}

func selectCrashOpsLocked(ops []VolatileOp, mode CrashMode, seed int64) []VolatileOp {
	if len(ops) == 0 {
		return nil
	}
	switch mode.kind {
	case crashModeDropAll:
		return nil
	case crashModeKeepPrefix:
		k := mode.prefix
		if k <= 0 {
			return nil
		}
		if k > len(ops) {
			k = len(ops)
		}
		return ops[:k]
	case crashModeRandomSubset:
		rng := mode.rng
		if rng == nil {
			rng = rand.New(rand.NewSource(seed))
		}
		// Group operations into independent persistence streams: each file
		// inode's dirty page writeback stream and each directory inode's
		// metadata journal stream flush independently out-of-order across the
		// 4 tiers while preserving journal/append prefix ordering within a
		// single directory or file inode. Cross-directory renames join a common
		// metadata journal stream so rename atomicity is preserved.
		var streamOrder []streamKey
		streams := make(map[streamKey][]int)
		for idx, op := range ops {
			var key streamKey
			if op.Kind == OpFileWrite {
				key = streamKey{isDir: false, ino: op.TargetIno}
			} else if op.Kind == OpDirRename && op.SrcDirIno != 0 && op.SrcDirIno != op.DirIno {
				key = streamKey{isDir: true, ino: 0}
			} else {
				key = streamKey{isDir: true, ino: op.DirIno}
			}
			if _, exists := streams[key]; !exists {
				streamOrder = append(streamOrder, key)
			}
			streams[key] = append(streams[key], idx)
		}
		keepIdx := make([]int, 0, len(ops))
		for _, key := range streamOrder {
			indices := streams[key]
			prefixLen := rng.Intn(len(indices) + 1)
			keepIdx = append(keepIdx, indices[:prefixLen]...)
		}
		slices.Sort(keepIdx)
		selected := make([]VolatileOp, len(keepIdx))
		for i, idx := range keepIdx {
			selected[i] = ops[idx]
		}
		return selected
	default:
		return nil
	}
}

func (fs *FaultInjectingFS) applyCrashOpLocked(op VolatileOp) {
	switch op.Kind {
	case OpFileWrite:
		ino := fs.inodes[op.TargetIno]
		if ino == nil || ino.isDir {
			return
		}
		end := int(op.Offset) + len(op.Data)
		if len(ino.durableData) < end {
			grown := make([]byte, end)
			copy(grown, ino.durableData)
			ino.durableData = grown
		}
		copy(ino.durableData[int(op.Offset):end], op.Data)
		ino.liveData = bytes.Clone(ino.durableData)
	case OpDirCreateDir, OpDirSetEntry, OpDirLink:
		dir := fs.inodes[op.DirIno]
		target := fs.inodes[op.TargetIno]
		if dir == nil || !dir.isDir || target == nil {
			return
		}
		dir.durableEntries[op.Name] = target.id
		dir.liveEntries[op.Name] = target.id
	case OpDirRemove:
		dir := fs.inodes[op.DirIno]
		if dir == nil || !dir.isDir {
			return
		}
		delete(dir.durableEntries, op.Name)
		delete(dir.liveEntries, op.Name)
	case OpDirRename:
		dstDir := fs.inodes[op.DirIno]
		srcDir := fs.inodes[op.SrcDirIno]
		target := fs.inodes[op.TargetIno]
		if dstDir == nil || !dstDir.isDir || target == nil {
			return
		}
		if srcDir != nil && srcDir.isDir {
			delete(srcDir.durableEntries, op.SrcName)
			delete(srcDir.liveEntries, op.SrcName)
		}
		dstDir.durableEntries[op.Name] = target.id
		dstDir.liveEntries[op.Name] = target.id
		target.name = op.Name
		if target.isDir {
			target.parent = dstDir.id
			target.parentName = op.Name
		}
	}
}

func (fs *FaultInjectingFS) gcUnreachableLocked(includeLive bool) {
	reachable := make(map[uint64]struct{}, len(fs.inodes))
	var visit func(id uint64)
	visit = func(id uint64) {
		if _, seen := reachable[id]; seen {
			return
		}
		ino := fs.inodes[id]
		if ino == nil {
			return
		}
		reachable[id] = struct{}{}
		if ino.isDir {
			for _, childID := range ino.durableEntries {
				visit(childID)
			}
			if includeLive {
				for _, childID := range ino.liveEntries {
					visit(childID)
				}
			}
		}
	}
	visit(rootInodeID)
	for id := range fs.inodes {
		if _, ok := reachable[id]; !ok {
			delete(fs.inodes, id)
		}
	}
}

type faultFile struct {
	fs          *FaultInjectingFS
	ino         *faultInode
	path        string
	rpos        int
	wpos        int
	read, write bool
	closed      bool
}

var _ vfs.File = (*faultFile)(nil)

func (f *faultFile) Close() error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return nil
	}
	f.closed = true
	f.ino = nil
	return nil
}

func (f *faultFile) Read(p []byte) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed || f.ino == nil {
		return 0, os.ErrClosed
	}
	if !f.read {
		return 0, errors.New("vfsfault: file not opened for reading")
	}
	if f.ino.isDir {
		return 0, errors.New("vfsfault: cannot read directory")
	}
	if f.rpos >= len(f.ino.liveData) {
		return 0, io.EOF
	}
	n := copy(p, f.ino.liveData[f.rpos:])
	f.rpos += n
	return n, nil
}

func (f *faultFile) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, &os.PathError{Op: "readat", Path: f.path, Err: oserror.ErrInvalid}
	}
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed || f.ino == nil {
		return 0, os.ErrClosed
	}
	if !f.read {
		return 0, errors.New("vfsfault: file not opened for reading")
	}
	if f.ino.isDir {
		return 0, errors.New("vfsfault: cannot read directory")
	}
	if off >= int64(len(f.ino.liveData)) {
		return 0, io.EOF
	}
	n := copy(p, f.ino.liveData[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *faultFile) Write(p []byte) (int, error) {
	f.fs.mu.Lock()
	if f.closed || f.ino == nil {
		f.fs.mu.Unlock()
		return 0, os.ErrClosed
	}
	if !f.write {
		f.fs.mu.Unlock()
		return 0, errors.New("vfsfault: file not opened for writing")
	}
	if f.ino.isDir {
		f.fs.mu.Unlock()
		return 0, errors.New("vfsfault: cannot write directory")
	}
	if err := f.fs.checkFaultLocked(OpFileWrite, f.path, len(p), false); err != nil {
		f.fs.mu.Unlock()
		return 0, err
	}
	off := f.wpos
	end := off + len(p)
	if len(f.ino.liveData) < end {
		grown := make([]byte, end)
		copy(grown, f.ino.liveData)
		f.ino.liveData = grown
	}
	copy(f.ino.liveData[off:end], p)
	f.wpos = end
	f.ino.modTime = time.Now()

	tier := ClassifyTier(f.path)
	tm := f.fs.tierMetricsLocked(tier)
	tm.Writes++
	tm.BytesWritten += uint64(len(p))
	seq := f.fs.appendVolatileOpLocked(VolatileOp{
		Tier:      tier,
		Kind:      OpFileWrite,
		Path:      f.path,
		TargetIno: f.ino.id,
		Offset:    int64(off),
		Data:      bytes.Clone(p),
	})
	obs := f.fs.observer
	f.fs.mu.Unlock()

	f.fs.emitObserver(obs, OpEvent{Seq: seq, Tier: tier, Kind: OpFileWrite, Path: f.path, Bytes: len(p)})
	return len(p), nil
}

func (f *faultFile) WriteAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, &os.PathError{Op: "writeat", Path: f.path, Err: oserror.ErrInvalid}
	}
	f.fs.mu.Lock()
	if f.closed || f.ino == nil {
		f.fs.mu.Unlock()
		return 0, os.ErrClosed
	}
	if !f.write {
		f.fs.mu.Unlock()
		return 0, errors.New("vfsfault: file not opened for writing")
	}
	if f.ino.isDir {
		f.fs.mu.Unlock()
		return 0, errors.New("vfsfault: cannot write directory")
	}
	if err := f.fs.checkFaultLocked(OpFileWrite, f.path, len(p), false); err != nil {
		f.fs.mu.Unlock()
		return 0, err
	}
	end := int(off) + len(p)
	if len(f.ino.liveData) < end {
		grown := make([]byte, end)
		copy(grown, f.ino.liveData)
		f.ino.liveData = grown
	}
	copy(f.ino.liveData[int(off):end], p)
	f.ino.modTime = time.Now()

	tier := ClassifyTier(f.path)
	tm := f.fs.tierMetricsLocked(tier)
	tm.Writes++
	tm.BytesWritten += uint64(len(p))
	seq := f.fs.appendVolatileOpLocked(VolatileOp{
		Tier:      tier,
		Kind:      OpFileWrite,
		Path:      f.path,
		TargetIno: f.ino.id,
		Offset:    off,
		Data:      bytes.Clone(p),
	})
	obs := f.fs.observer
	f.fs.mu.Unlock()

	f.fs.emitObserver(obs, OpEvent{Seq: seq, Tier: tier, Kind: OpFileWrite, Path: f.path, Bytes: len(p)})
	return len(p), nil
}

func (f *faultFile) Preallocate(offset, length int64) error { return nil }
func (f *faultFile) Prefetch(offset, length int64) error    { return nil }
func (f *faultFile) Fd() uintptr                            { return vfs.InvalidFd }
func (f *faultFile) Flush() error                           { return nil }

func (f *faultFile) Stat() (os.FileInfo, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed || f.ino == nil {
		return nil, os.ErrClosed
	}
	return faultFileInfo{
		name:    f.ino.name,
		size:    int64(len(f.ino.liveData)),
		isDir:   f.ino.isDir,
		modTime: f.ino.modTime,
	}, nil
}

func (f *faultFile) Sync() error {
	return f.syncImpl(false)
}

func (f *faultFile) SyncData() error {
	return f.syncImpl(true)
}

func (f *faultFile) syncImpl(dataOnly bool) error {
	f.fs.mu.Lock()
	if f.closed || f.ino == nil {
		f.fs.mu.Unlock()
		return os.ErrClosed
	}
	isDir := f.ino.isDir
	kind := OpFileSync
	if isDir {
		kind = OpDirSync
	} else if dataOnly {
		kind = OpFileSyncData
	}
	if !isDir && strings.HasSuffix(f.path, ".log") && f.fs.isVolatileWALFlushLocked(f.path) {
		f.fs.mu.Unlock()
		return nil
	}
	if err := f.fs.checkFaultLocked(kind, f.path, 0, isDir); err != nil {
		f.fs.mu.Unlock()
		return err
	}
	tier := ClassifyTier(f.path)
	if !f.fs.ignoreSyncs {
		if isDir {
			f.fs.syncDirDurableLocked(f.ino)
			f.fs.tierMetricsLocked(tier).DirSyncs++
		} else {
			f.fs.syncFileDurableLocked(f.ino)
			f.fs.tierMetricsLocked(tier).FileSyncs++
		}
	}
	f.fs.nextSeq++
	seq := f.fs.nextSeq
	obs := f.fs.observer
	f.fs.mu.Unlock()

	f.fs.emitObserver(obs, OpEvent{Seq: seq, Tier: tier, Kind: kind, Path: f.path, IsDir: isDir})
	return nil
}

// SyncTo models asynchronous OS range writeback (sync_file_range): returning
// fullSync=false provides no crash-persistence guarantee, keeping written bytes
// in volatileOps until Sync/SyncData is invoked.
func (f *faultFile) SyncTo(length int64) (fullSync bool, err error) {
	f.fs.mu.Lock()
	if f.closed || f.ino == nil {
		f.fs.mu.Unlock()
		return false, os.ErrClosed
	}
	if err := f.fs.checkFaultLocked(OpFileSyncTo, f.path, int(length), f.ino.isDir); err != nil {
		f.fs.mu.Unlock()
		return false, err
	}
	tier := ClassifyTier(f.path)
	f.fs.tierMetricsLocked(tier).SyncTos++
	f.fs.nextSeq++
	seq := f.fs.nextSeq
	isDir := f.ino.isDir
	obs := f.fs.observer
	f.fs.mu.Unlock()

	f.fs.emitObserver(obs, OpEvent{Seq: seq, Tier: tier, Kind: OpFileSyncTo, Path: f.path, Bytes: int(length), IsDir: isDir})
	return false, nil
}

type faultFileLock struct {
	fs   *FaultInjectingFS
	file vfs.File
	path string
}

func (l *faultFileLock) Close() error {
	if l.fs == nil {
		return nil
	}
	l.fs.mu.Lock()
	delete(l.fs.lockedFiles, l.path)
	l.fs.mu.Unlock()
	l.fs = nil
	return l.file.Close()
}

func (fs *FaultInjectingFS) beginVolatileWALFlush(dir string) {
	clean := normalizePath(dir)
	fs.mu.Lock()
	fs.volatileWALDirs[clean]++
	fs.mu.Unlock()
}

func (fs *FaultInjectingFS) endVolatileWALFlush(dir string) {
	clean := normalizePath(dir)
	fs.mu.Lock()
	if n := fs.volatileWALDirs[clean]; n <= 1 {
		delete(fs.volatileWALDirs, clean)
	} else {
		fs.volatileWALDirs[clean] = n - 1
	}
	fs.mu.Unlock()
}

func (fs *FaultInjectingFS) isVolatileWALFlushLocked(filePath string) bool {
	if len(fs.volatileWALDirs) == 0 {
		return false
	}
	dir, _, err := splitParentBase(filePath)
	if err != nil {
		return false
	}
	return fs.volatileWALDirs[dir] > 0
}

// exactPointComparer matches go-tron's production pebbledb comparer so bloom
// filters and prefix seeks behave identically over FaultInjectingFS.
var exactPointComparer = func() *pebble.Comparer {
	cmp := *pebble.DefaultComparer
	cmp.Split = func(key []byte) int { return len(key) }
	return &cmp
}()

// PebbleStoreConfig customizes a Pebble ethdb.KeyValueStore opened on a vfs.FS.
type PebbleStoreConfig struct {
	CacheBytes                  int64
	MemTableSize                uint64
	DisableAutomaticCompactions bool
	ReadOnly                    bool
}

// OpenPebbleStore opens a real Pebble database on fs at dir with go-tron's
// asynchronous default write mode (pebble.NoSync) and explicit WAL barrier
// SyncKeyValue() (pebble.Sync), matching production core/rawdb/pebbledb.
func OpenPebbleStore(fs vfs.FS, dir string, cfg ...PebbleStoreConfig) (ethdb.KeyValueStore, error) {
	var c PebbleStoreConfig
	if len(cfg) > 0 {
		c = cfg[0]
	}
	if c.CacheBytes <= 0 {
		c.CacheBytes = 8 << 20
	}
	if c.MemTableSize == 0 {
		c.MemTableSize = 4 << 20
	}
	cache := pebble.NewCache(c.CacheBytes)
	defer cache.Unref()

	levels := make([]pebble.LevelOptions, 7)
	for i := range levels {
		levels[i].BlockSize = 16 << 10
		levels[i].FilterPolicy = bloom.FilterPolicy(10)
		levels[i].Compression = pebble.NoCompression
	}

	opts := &pebble.Options{
		FS:                          fs,
		Cache:                       cache,
		Comparer:                    exactPointComparer,
		MemTableSize:                c.MemTableSize,
		MemTableStopWritesThreshold: 8,
		L0CompactionThreshold:       4,
		L0StopWritesThreshold:       64,
		Levels:                      levels,
		DisableAutomaticCompactions: c.DisableAutomaticCompactions,
		ReadOnly:                    c.ReadOnly,
		WALBytesPerSync:             0, // Keep NoSync WAL writes strictly volatile until explicit SyncKeyValue / flush.
		Logger:                      silentPebbleLogger{},
	}
	pdb, err := pebble.Open(dir, opts)
	if err != nil {
		return nil, err
	}
	faultFS, _ := fs.(*FaultInjectingFS)
	return &vfsPebbleStore{db: pdb, dir: normalizePath(dir), faultFS: faultFS}, nil
}

type silentPebbleLogger struct{}

func (silentPebbleLogger) Infof(string, ...any)  {}
func (silentPebbleLogger) Errorf(string, ...any) {}
func (silentPebbleLogger) Fatalf(format string, args ...any) {
	panic(fmt.Errorf("pebble fatal: "+format, args...))
}

type vfsPebbleStore struct {
	db       *pebble.DB
	dir      string
	faultFS  *FaultInjectingFS
	walMu    sync.Mutex
	quitLock sync.RWMutex
	closed   bool
}

func (s *vfsPebbleStore) applyNoSyncBatch(fn func(*pebble.WriteOptions) error) error {
	if s.faultFS == nil {
		return fn(pebble.NoSync)
	}
	// Flush Pebble's 32 KiB user-space record.LogWriter buffer immediately into
	// FaultInjectingFS's volatile OS page-cache queue (OpFileWrite) while
	// suppressing the WAL fsync barrier so writes remain unsynced until an
	// explicit SyncKeyValue() call.
	s.walMu.Lock()
	s.faultFS.beginVolatileWALFlush(s.dir)
	err := fn(pebble.Sync)
	s.faultFS.endVolatileWALFlush(s.dir)
	s.walMu.Unlock()
	return err
}

func (s *vfsPebbleStore) Close() error {
	s.quitLock.Lock()
	defer s.quitLock.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.db.Close()
}

func (s *vfsPebbleStore) Has(key []byte) (bool, error) {
	s.quitLock.RLock()
	defer s.quitLock.RUnlock()
	if s.closed {
		return false, pebble.ErrClosed
	}
	_, closer, err := s.db.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, closer.Close()
}

func (s *vfsPebbleStore) Get(key []byte) ([]byte, error) {
	s.quitLock.RLock()
	defer s.quitLock.RUnlock()
	if s.closed {
		return nil, pebble.ErrClosed
	}
	val, closer, err := s.db.Get(key)
	if err != nil {
		return nil, err
	}
	cp := bytes.Clone(val)
	if cp == nil {
		cp = []byte{}
	}
	if err := closer.Close(); err != nil {
		return nil, err
	}
	return cp, nil
}

func (s *vfsPebbleStore) GetWithPresence(key []byte) ([]byte, bool, error) {
	s.quitLock.RLock()
	defer s.quitLock.RUnlock()
	if s.closed {
		return nil, false, pebble.ErrClosed
	}
	val, closer, err := s.db.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	cp := bytes.Clone(val)
	if cp == nil {
		cp = []byte{}
	}
	if err := closer.Close(); err != nil {
		return nil, false, err
	}
	return cp, true, nil
}

func (s *vfsPebbleStore) View(key []byte, fn func([]byte) error) (err error) {
	s.quitLock.RLock()
	defer s.quitLock.RUnlock()
	if s.closed {
		return pebble.ErrClosed
	}
	val, closer, err := s.db.Get(key)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := closer.Close(); err == nil && closeErr != nil {
			err = closeErr
		}
	}()
	return fn(val)
}

func (s *vfsPebbleStore) IsKeyNotFound(err error) bool {
	return errors.Is(err, pebble.ErrNotFound)
}

func (s *vfsPebbleStore) GetReturnsOwnedBytes() bool { return true }

func (s *vfsPebbleStore) Put(key, value []byte) error {
	s.quitLock.RLock()
	defer s.quitLock.RUnlock()
	if s.closed {
		return pebble.ErrClosed
	}
	return s.applyNoSyncBatch(func(wo *pebble.WriteOptions) error {
		return s.db.Set(key, value, wo)
	})
}

func (s *vfsPebbleStore) Delete(key []byte) error {
	s.quitLock.RLock()
	defer s.quitLock.RUnlock()
	if s.closed {
		return pebble.ErrClosed
	}
	return s.applyNoSyncBatch(func(wo *pebble.WriteOptions) error {
		return s.db.Delete(key, wo)
	})
}

func (s *vfsPebbleStore) DeleteRange(start, end []byte) error {
	s.quitLock.RLock()
	defer s.quitLock.RUnlock()
	if s.closed {
		return pebble.ErrClosed
	}
	if end == nil {
		end = ethdb.MaximumKey
	}
	return s.applyNoSyncBatch(func(wo *pebble.WriteOptions) error {
		return s.db.DeleteRange(start, end, wo)
	})
}

func (s *vfsPebbleStore) SyncKeyValue() error {
	s.quitLock.RLock()
	defer s.quitLock.RUnlock()
	if s.closed {
		return pebble.ErrClosed
	}
	if s.faultFS != nil {
		s.walMu.Lock()
		defer s.walMu.Unlock()
	}
	b := s.db.NewBatch()
	defer b.Close()
	if err := b.LogData(nil, nil); err != nil {
		return err
	}
	return s.db.Apply(b, pebble.Sync)
}

func (s *vfsPebbleStore) Stat() (string, error) {
	s.quitLock.RLock()
	defer s.quitLock.RUnlock()
	if s.closed {
		return "", pebble.ErrClosed
	}
	return s.db.Metrics().String(), nil
}

func (s *vfsPebbleStore) Compact(start, limit []byte) error {
	s.quitLock.RLock()
	defer s.quitLock.RUnlock()
	if s.closed {
		return pebble.ErrClosed
	}
	if limit == nil {
		limit = ethdb.MaximumKey
	}
	return s.db.Compact(start, limit, false)
}

func (s *vfsPebbleStore) NewBatch() ethdb.Batch {
	return &vfsPebbleBatch{b: s.db.NewBatch(), store: s}
}

func (s *vfsPebbleStore) NewBatchWithSize(size int) ethdb.Batch {
	if size <= 0 {
		return s.NewBatch()
	}
	return &vfsPebbleBatch{b: s.db.NewBatchWithSize(size), store: s}
}

func pebbleUpperBound(prefix []byte) []byte {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] == 0xff {
			continue
		}
		ub := make([]byte, i+1)
		copy(ub, prefix[:i+1])
		ub[i]++
		return ub
	}
	return nil
}

func (s *vfsPebbleStore) NewIterator(prefix, start []byte) ethdb.Iterator {
	s.quitLock.RLock()
	if s.closed {
		s.quitLock.RUnlock()
		return &vfsPebbleIter{err: pebble.ErrClosed, released: true}
	}
	var lower []byte
	if len(prefix)+len(start) > 0 {
		lower = make([]byte, len(prefix)+len(start))
		copy(lower, prefix)
		copy(lower[len(prefix):], start)
	}
	it, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: pebbleUpperBound(prefix),
	})
	s.quitLock.RUnlock()
	if err != nil {
		return &vfsPebbleIter{err: err, released: true}
	}
	it.First()
	return &vfsPebbleIter{iter: it, moved: true}
}

type vfsPebbleBatch struct {
	b     *pebble.Batch
	store *vfsPebbleStore
	size  int
}

func (b *vfsPebbleBatch) Put(key, value []byte) error {
	if err := b.b.Set(key, value, nil); err != nil {
		return err
	}
	b.size += len(key) + len(value)
	return nil
}

func (b *vfsPebbleBatch) PutString(key string, value []byte) error {
	op := b.b.SetDeferred(len(key), len(value))
	copy(op.Key, key)
	copy(op.Value, value)
	if err := op.Finish(); err != nil {
		return err
	}
	b.size += len(key) + len(value)
	return nil
}

func (b *vfsPebbleBatch) PutValueFunc(key []byte, valueLen int, fill func([]byte) error) error {
	val := make([]byte, valueLen)
	if err := fill(val); err != nil {
		return err
	}
	return b.Put(key, val)
}

func (b *vfsPebbleBatch) Delete(key []byte) error {
	if err := b.b.Delete(key, nil); err != nil {
		return err
	}
	b.size += len(key)
	return nil
}

func (b *vfsPebbleBatch) DeleteString(key string) error {
	op := b.b.DeleteDeferred(len(key))
	copy(op.Key, key)
	if err := op.Finish(); err != nil {
		return err
	}
	b.size += len(key)
	return nil
}

func (b *vfsPebbleBatch) DeleteRange(start, end []byte) error {
	if end == nil {
		end = ethdb.MaximumKey
	}
	if err := b.b.DeleteRange(start, end, nil); err != nil {
		return err
	}
	b.size += len(start) + len(end)
	return nil
}

func (b *vfsPebbleBatch) ValueSize() int { return b.size }

func (b *vfsPebbleBatch) Write() error {
	b.store.quitLock.RLock()
	defer b.store.quitLock.RUnlock()
	if b.store.closed {
		return pebble.ErrClosed
	}
	return b.store.applyNoSyncBatch(func(wo *pebble.WriteOptions) error {
		return b.b.Commit(wo)
	})
}

func (b *vfsPebbleBatch) Reset() {
	b.b.Reset()
	b.size = 0
}

func (b *vfsPebbleBatch) Close() {
	b.b.Close()
}

func (b *vfsPebbleBatch) Replay(w ethdb.KeyValueWriter) error {
	r := b.b.Reader()
	for {
		kind, k, v, ok, err := r.Next()
		if !ok || err != nil {
			return err
		}
		switch kind {
		case pebble.InternalKeyKindSet:
			if err := w.Put(k, v); err != nil {
				return err
			}
		case pebble.InternalKeyKindDelete:
			if err := w.Delete(k); err != nil {
				return err
			}
		case pebble.InternalKeyKindRangeDelete:
			rd, ok := w.(ethdb.KeyValueRangeDeleter)
			if !ok {
				return errors.New("vfsfault: replay target lacks DeleteRange")
			}
			if err := rd.DeleteRange(k, v); err != nil {
				return err
			}
		default:
			return fmt.Errorf("vfsfault: unsupported batch op %v", kind)
		}
	}
}

type vfsPebbleIter struct {
	iter     *pebble.Iterator
	moved    bool
	released bool
	err      error
}

func (it *vfsPebbleIter) Next() bool {
	if it == nil || it.err != nil || it.iter == nil {
		return false
	}
	if it.moved {
		it.moved = false
		return it.iter.Valid()
	}
	return it.iter.Next()
}

func (it *vfsPebbleIter) Error() error {
	if it == nil {
		return nil
	}
	if it.err != nil {
		return it.err
	}
	if it.iter == nil {
		return nil
	}
	return it.iter.Error()
}

func (it *vfsPebbleIter) Key() []byte {
	if it == nil || it.iter == nil {
		return nil
	}
	return it.iter.Key()
}

func (it *vfsPebbleIter) Value() []byte {
	if it == nil || it.iter == nil {
		return nil
	}
	return it.iter.Value()
}

func (it *vfsPebbleIter) Release() {
	if it != nil && !it.released {
		it.released = true
		if it.iter != nil {
			if it.err == nil {
				it.err = it.iter.Error()
			}
			_ = it.iter.Close()
			it.iter = nil
		}
	}
}
