package archivejournal

import (
	"container/list"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

const (
	// DefaultMaxOpenSealedFDs bounds concurrently open read-only FDs across
	// sealed .sjrn/.cjrn/.ctip files so offline full replay over 100k+ extents
	// never approaches LimitNOFILE.
	DefaultMaxOpenSealedFDs = 64
)

// extentFile abstracts an extent's underlying byte storage so both on-disk OS
// files and the hermetic OpenMemory backend share 100% of framing, recovery,
// indexing, and refcount-reclamation code.
type extentFile interface {
	io.ReaderAt
	WriteAt(p []byte, off int64) (int, error)
	Truncate(size int64) error
	Sync() error
	CloseWrite() error
	Close() error
	StatSize() (int64, error)
	OSFile() *os.File // non-nil for disk extents; nil for memory extents
	MarkSealed() error
	MarkUnsealed() error
	PinReadFD() (*os.File, error)
	UnpinReadFD()
}

// journalFS abstracts extent creation, discovery, opening, and unlinking across
// disk and in-memory backends.
type journalFS interface {
	isMemory() bool
	ensureDir(dir string) error
	listFiles(dir string) ([]string, error)
	createFile(path string) (extentFile, error)
	openFile(path string, writable bool) (extentFile, error)
	renameFile(oldPath, newPath string) error
	removeFile(path string) error
	syncDir(dir string) error
	openSealedFDCount() int
}

// sealedFDCache maintains a bounded LRU of open read-only *os.File descriptors
// across immutable sealed extents. Active (unsealed) extents and explicitly
// pinned handles (ExtentHandle.File()) are never evicted while in use; idle
// sealed extents are evicted cleanly when openCount > maxOpen and lazily
// reopened on ReadAt / StatSize / PinReadFD.
type sealedFDCache struct {
	mu        sync.Mutex
	available *sync.Cond
	protected map[string]bool
	pinned    int
	maxOpen   int
	openCount int
	lru       *list.List // front = MRU, back = LRU (contains only idle sealed *diskExtentFile with rf != nil)
}

func newSealedFDCache(maxOpen int) *sealedFDCache {
	if maxOpen <= 0 {
		maxOpen = DefaultMaxOpenSealedFDs
	}
	c := &sealedFDCache{
		maxOpen: maxOpen,
		lru:     list.New(),
	}
	c.available = sync.NewCond(&c.mu)
	return c
}

func (c *sealedFDCache) count() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	n := c.openCount
	c.mu.Unlock()
	return n
}

// evictLocked pops idle LRU entries while openCount > target and returns their
// *os.File handles to be closed outside c.mu.
func (c *sealedFDCache) evictLocked(target int) []*os.File {
	var toClose []*os.File
	for c.openCount > target && c.lru.Len() > 0 {
		elem := c.lru.Back()
		if elem == nil {
			break
		}
		f := elem.Value.(*diskExtentFile)
		c.lru.Remove(elem)
		f.lruElem = nil
		if f.rf != nil {
			toClose = append(toClose, f.rf)
			f.rf = nil
			c.openCount--
		}
	}
	return toClose
}

// diskFS implements journalFS over the local OS filesystem.
// Active writable extents keep a dedicated read-only FD alongside their write
// FD; sealed extents participate in fdCache so open read FDs stay strictly
// bounded regardless of total extent count.
type diskFS struct {
	fdCache *sealedFDCache
}

func newDiskFS(maxOpenSealedFDs int) *diskFS {
	return &diskFS{fdCache: newSealedFDCache(maxOpenSealedFDs)}
}

func (d *diskFS) isMemory() bool { return false }

func (d *diskFS) openSealedFDCount() int {
	if d == nil {
		return 0
	}
	return d.fdCache.count()
}

func (d *diskFS) ensureDir(dir string) error {
	return os.MkdirAll(dir, 0o755)
}

func (d *diskFS) listFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			out = append(out, e.Name())
		}
	}
	sort.Strings(out)
	return out, nil
}

func (d *diskFS) createFile(path string) (extentFile, error) {
	wf, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	rf, err := os.Open(path)
	if err != nil {
		_ = wf.Close()
		_ = os.Remove(path)
		return nil, err
	}
	return &diskExtentFile{path: path, cache: d.fdCache, rf: rf, wf: wf}, nil
}

func (d *diskFS) openFile(path string, writable bool) (extentFile, error) {
	rf, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	var wf *os.File
	if writable {
		wf, err = os.OpenFile(path, os.O_RDWR, 0o644)
		if err != nil {
			_ = rf.Close()
			return nil, err
		}
	}
	return &diskExtentFile{path: path, cache: d.fdCache, rf: rf, wf: wf}, nil
}

func (d *diskFS) renameFile(oldPath, newPath string) error {
	return os.Rename(oldPath, newPath)
}

func (d *diskFS) removeFile(path string) error {
	err := os.Remove(path)
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

func (d *diskFS) syncDir(dir string) error {
	return syncDirPath(dir)
}

type diskExtentFile struct {
	path  string
	cache *sealedFDCache

	// Read-FD lifecycle fields guarded strictly by cache.mu:
	rf          *os.File
	sealed      bool
	closed      bool
	activeReads int
	pinnedFD    int
	lruElem     *list.Element

	// Write-FD lifecycle guarded strictly by wmu (never acquired while holding cache.mu):
	wmu sync.Mutex
	wf  *os.File // writer FD, closed once extent is sealed
}

func (f *diskExtentFile) acquireReadFD(pin bool) (*os.File, error) {
	if f == nil || f.cache == nil {
		return nil, os.ErrClosed
	}
	c := f.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	// Serialize lazy opens with eviction and retirement renames. Wait for
	// short reads, but never wait on an explicit pin owned by the caller.
	for !f.closed && f.rf == nil && f.sealed && c.openCount >= c.maxOpen {
		if c.lru.Len() > 0 {
			for _, fd := range c.evictLocked(c.maxOpen - 1) {
				_ = fd.Close()
			}
			break
		}
		if c.pinned >= c.maxOpen {
			return nil, errors.New("archivejournal: sealed descriptor budget fully pinned")
		}
		c.available.Wait()
	}
	if f.closed {
		return nil, os.ErrClosed
	}
	if f.rf == nil {
		opened, err := os.Open(f.path)
		if err != nil {
			return nil, err
		}
		f.rf = opened
		if f.sealed {
			c.openCount++
		}
	}
	if pin {
		if f.pinnedFD == 0 && f.sealed {
			c.pinned++
			c.available.Broadcast()
		}
		f.pinnedFD++
	} else {
		f.activeReads++
	}
	if f.lruElem != nil {
		c.lru.Remove(f.lruElem)
		f.lruElem = nil
	}
	return f.rf, nil
}

func (f *diskExtentFile) releaseReadFD(pin bool) {
	if f == nil || f.cache == nil {
		return
	}
	c := f.cache
	c.mu.Lock()
	if pin {
		if f.pinnedFD > 0 {
			f.pinnedFD--
			if f.sealed && f.pinnedFD == 0 {
				c.pinned--
			}
		}
	} else {
		if f.activeReads > 0 {
			f.activeReads--
		}
	}
	var toClose []*os.File
	if f.closed {
		if f.activeReads == 0 && f.pinnedFD == 0 && f.rf != nil {
			if f.lruElem != nil {
				c.lru.Remove(f.lruElem)
				f.lruElem = nil
			}
			toClose = append(toClose, f.rf)
			f.rf = nil
			if f.sealed {
				c.openCount--
			}
		}
	} else if f.sealed && f.activeReads == 0 && f.pinnedFD == 0 && f.rf != nil {
		if f.lruElem == nil {
			f.lruElem = c.lru.PushFront(f)
		} else {
			c.lru.MoveToFront(f.lruElem)
		}
		toClose = c.evictLocked(c.maxOpen)
	}
	c.available.Broadcast()
	c.mu.Unlock()
	for _, old := range toClose {
		_ = old.Close()
	}
}

func (f *diskExtentFile) ReadAt(p []byte, off int64) (int, error) {
	rf, err := f.acquireReadFD(false)
	if err != nil {
		return 0, err
	}
	defer f.releaseReadFD(false)
	return rf.ReadAt(p, off)
}

func (f *diskExtentFile) WriteAt(p []byte, off int64) (int, error) {
	f.wmu.Lock()
	defer f.wmu.Unlock()
	if f.wf == nil {
		return 0, errors.New("archivejournal: extent is read-only")
	}
	return f.wf.WriteAt(p, off)
}

func (f *diskExtentFile) Truncate(size int64) error {
	f.wmu.Lock()
	defer f.wmu.Unlock()
	if f.wf == nil {
		wf, err := os.OpenFile(f.path, os.O_RDWR, 0o644)
		if err != nil {
			return err
		}
		f.wf = wf
	}
	return f.wf.Truncate(size)
}

func (f *diskExtentFile) Sync() error {
	f.wmu.Lock()
	defer f.wmu.Unlock()
	if f.wf == nil {
		return nil
	}
	return syncExtentData(f.wf)
}

func (f *diskExtentFile) CloseWrite() error {
	f.wmu.Lock()
	defer f.wmu.Unlock()
	if f.wf == nil {
		return nil
	}
	err := f.wf.Close()
	f.wf = nil
	return err
}

func (f *diskExtentFile) MarkSealed() error {
	if f == nil || f.cache == nil {
		return nil
	}
	c := f.cache
	c.mu.Lock()
	var toClose []*os.File
	if !f.sealed && !f.closed {
		if f.rf != nil && c.openCount >= c.maxOpen {
			toClose = c.evictLocked(c.maxOpen - 1)
			if c.openCount >= c.maxOpen {
				if f.pinnedFD > 0 {
					c.mu.Unlock()
					return errors.New("archivejournal: sealed descriptor budget fully pinned")
				}
				for f.activeReads > 0 {
					c.available.Wait()
				}
				toClose = append(toClose, f.rf)
				f.rf = nil
			}
		}
		f.sealed = true
		if f.pinnedFD > 0 {
			c.pinned++
		}
		if f.rf != nil {
			c.openCount++
			if f.activeReads == 0 && f.pinnedFD == 0 {
				f.lruElem = c.lru.PushFront(f)
			}
		}
	}
	c.available.Broadcast()
	c.mu.Unlock()
	var err error
	for _, old := range toClose {
		err = errors.Join(err, old.Close())
	}
	return err
}

func (f *diskExtentFile) MarkUnsealed() error {
	if f == nil || f.cache == nil {
		return nil
	}
	c := f.cache
	c.mu.Lock()
	if f.sealed {
		if f.pinnedFD > 0 {
			c.pinned--
		}
		f.sealed = false
		c.available.Broadcast()
		if f.lruElem != nil {
			c.lru.Remove(f.lruElem)
			f.lruElem = nil
		}
		if f.rf != nil {
			c.openCount--
		}
	}
	c.mu.Unlock()
	return nil
}

func (f *diskExtentFile) PinReadFD() (*os.File, error) {
	return f.acquireReadFD(true)
}

func (f *diskExtentFile) UnpinReadFD() {
	f.releaseReadFD(true)
}

func (f *diskExtentFile) Close() error {
	wErr := f.CloseWrite()
	var rErr error
	if f != nil && f.cache != nil {
		c := f.cache
		c.mu.Lock()
		f.closed = true
		delete(c.protected, f.path)
		c.available.Broadcast()
		var toClose *os.File
		if f.activeReads == 0 && f.pinnedFD == 0 && f.rf != nil {
			if f.lruElem != nil {
				c.lru.Remove(f.lruElem)
				f.lruElem = nil
			}
			toClose = f.rf
			f.rf = nil
			if f.sealed {
				c.openCount--
			}
		}
		c.mu.Unlock()
		if toClose != nil {
			rErr = toClose.Close()
		}
	}
	return errors.Join(wErr, rErr)
}

func (f *diskExtentFile) StatSize() (int64, error) {
	rf, err := f.acquireReadFD(false)
	if err != nil {
		return 0, err
	}
	defer f.releaseReadFD(false)
	info, err := rf.Stat()
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func (f *diskExtentFile) OSFile() *os.File {
	if f == nil || f.cache == nil {
		return nil
	}
	f.cache.mu.Lock()
	rf := f.rf
	f.cache.mu.Unlock()
	return rf
}

// memFS is a thread-safe in-memory journalFS for hermetic unit tests.
type memFS struct {
	mu    sync.RWMutex
	files map[string]*memFileData
}

type memFileData struct {
	mu     sync.RWMutex
	buf    []byte
	synced bool
}

func newMemFS() *memFS {
	return &memFS{files: make(map[string]*memFileData)}
}

func (m *memFS) isMemory() bool         { return true }
func (m *memFS) ensureDir(string) error { return nil }
func (m *memFS) syncDir(string) error   { return nil }
func (m *memFS) openSealedFDCount() int { return 0 }

func (m *memFS) listFiles(dir string) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cleanDir := filepath.Clean(dir)
	var out []string
	for p := range m.files {
		if filepath.Clean(filepath.Dir(p)) == cleanDir {
			out = append(out, filepath.Base(p))
		}
	}
	sort.Strings(out)
	return out, nil
}

func (m *memFS) createFile(path string) (extentFile, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	clean := filepath.Clean(path)
	if _, exists := m.files[clean]; exists {
		return nil, os.ErrExist
	}
	data := &memFileData{}
	m.files[clean] = data
	return &memExtentFile{data: data, writable: true}, nil
}

func (m *memFS) openFile(path string, writable bool) (extentFile, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	data, ok := m.files[filepath.Clean(path)]
	if !ok {
		return nil, os.ErrNotExist
	}
	return &memExtentFile{data: data, writable: writable}, nil
}

func (m *memFS) renameFile(oldPath, newPath string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	oldClean := filepath.Clean(oldPath)
	newClean := filepath.Clean(newPath)
	data, ok := m.files[oldClean]
	if !ok {
		return os.ErrNotExist
	}
	m.files[newClean] = data
	delete(m.files, oldClean)
	return nil
}

func (m *memFS) removeFile(path string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.files, filepath.Clean(path))
	return nil
}

type memExtentFile struct {
	data     *memFileData
	mu       sync.Mutex
	writable bool
	closed   bool
}

func (f *memExtentFile) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("archivejournal: negative read offset")
	}
	f.data.mu.RLock()
	defer f.data.mu.RUnlock()
	if off >= int64(len(f.data.buf)) {
		if len(p) == 0 {
			return 0, nil
		}
		return 0, io.EOF
	}
	n := copy(p, f.data.buf[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *memExtentFile) WriteAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("archivejournal: negative write offset")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed || !f.writable {
		return 0, errors.New("archivejournal: memory extent is read-only")
	}
	f.data.mu.Lock()
	defer f.data.mu.Unlock()
	end := int(off) + len(p)
	if end > len(f.data.buf) {
		if end <= cap(f.data.buf) {
			f.data.buf = f.data.buf[:end]
		} else {
			newCap := max(end, cap(f.data.buf)*2)
			grown := make([]byte, end, newCap)
			copy(grown, f.data.buf)
			f.data.buf = grown
		}
	}
	copy(f.data.buf[off:end], p)
	f.data.synced = false
	return len(p), nil
}

func (f *memExtentFile) Truncate(size int64) error {
	if size < 0 {
		return fmt.Errorf("archivejournal: negative truncate size %d", size)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.writable = true
	f.data.mu.Lock()
	defer f.data.mu.Unlock()
	if int(size) < len(f.data.buf) {
		f.data.buf = f.data.buf[:size]
	} else if int(size) > len(f.data.buf) {
		grown := make([]byte, size)
		copy(grown, f.data.buf)
		f.data.buf = grown
	}
	return nil
}

func (f *memExtentFile) Sync() error {
	f.data.mu.Lock()
	f.data.synced = true
	f.data.mu.Unlock()
	return nil
}

func (f *memExtentFile) CloseWrite() error {
	f.mu.Lock()
	f.writable = false
	f.mu.Unlock()
	return nil
}

func (f *memExtentFile) Close() error {
	f.mu.Lock()
	f.writable = false
	f.closed = true
	f.mu.Unlock()
	return nil
}

func (f *memExtentFile) StatSize() (int64, error) {
	f.data.mu.RLock()
	defer f.data.mu.RUnlock()
	return int64(len(f.data.buf)), nil
}

func (f *memExtentFile) OSFile() *os.File             { return nil }
func (f *memExtentFile) MarkSealed() error            { return nil }
func (f *memExtentFile) MarkUnsealed() error          { return nil }
func (f *memExtentFile) PinReadFD() (*os.File, error) { return nil, nil }
func (f *memExtentFile) UnpinReadFD()                 {}

// renameExtent moves a file out of recovery's namespace while keeping
// lazy opens for pinned readers bound to the same inode.
func renameExtent(fs journalFS, file extentFile, oldPath, newPath string) error {
	d, _ := file.(*diskExtentFile)
	if d != nil {
		d.wmu.Lock()
		defer d.wmu.Unlock()
		d.cache.mu.Lock()
		defer d.cache.mu.Unlock()
	}
	if err := fs.renameFile(oldPath, newPath); err != nil {
		return err
	}
	if d != nil {
		d.path = newPath
	}
	return nil
}

// Already detached files are absent from the streams' extent lists. Keep
// directory sweeps from unlinking them while a view can still reopen them.
func protectDetached(file extentFile) {
	if d, ok := file.(*diskExtentFile); ok {
		c := d.cache
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.protected == nil {
			c.protected = make(map[string]bool)
		}
		c.protected[d.path] = true
	}
}
func protectedPath(fs journalFS, path string) bool {
	if d, ok := fs.(*diskFS); ok {
		c := d.fdCache
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.protected[path]
	}
	return false
}
