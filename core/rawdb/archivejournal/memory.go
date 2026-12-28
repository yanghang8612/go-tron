package archivejournal

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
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
}

// journalFS abstracts extent creation, discovery, opening, and unlinking across
// disk and in-memory backends.
type journalFS interface {
	isMemory() bool
	ensureDir(dir string) error
	listFiles(dir string) ([]string, error)
	createFile(path string) (extentFile, error)
	openFile(path string, writable bool) (extentFile, error)
	removeFile(path string) error
	syncDir(dir string) error
}

// diskFS implements journalFS over the local OS filesystem.
// Each writable extent keeps a dedicated read-only FD alongside its write FD so
// concurrent pread readers never share mutable file-offset state or block
// against writer FD closure on seal.
type diskFS struct{}

func (diskFS) isMemory() bool { return false }

func (diskFS) ensureDir(dir string) error {
	return os.MkdirAll(dir, 0o755)
}

func (diskFS) listFiles(dir string) ([]string, error) {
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

func (diskFS) createFile(path string) (extentFile, error) {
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
	return &diskExtentFile{path: path, rf: rf, wf: wf}, nil
}

func (diskFS) openFile(path string, writable bool) (extentFile, error) {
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
	return &diskExtentFile{path: path, rf: rf, wf: wf}, nil
}

func (diskFS) removeFile(path string) error {
	err := os.Remove(path)
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

func (diskFS) syncDir(dir string) error {
	return syncDirPath(dir)
}

type diskExtentFile struct {
	path string
	rf   *os.File // immutable read-only FD for concurrent pread
	mu   sync.Mutex
	wf   *os.File // writer FD, closed once extent is sealed
}

func (f *diskExtentFile) ReadAt(p []byte, off int64) (int, error) {
	if f == nil || f.rf == nil {
		return 0, os.ErrClosed
	}
	return f.rf.ReadAt(p, off)
}

func (f *diskExtentFile) WriteAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.wf == nil {
		return 0, errors.New("archivejournal: extent is read-only")
	}
	return f.wf.WriteAt(p, off)
}

func (f *diskExtentFile) Truncate(size int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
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
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.wf == nil {
		return nil
	}
	return syncExtentData(f.wf)
}

func (f *diskExtentFile) CloseWrite() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.wf == nil {
		return nil
	}
	err := f.wf.Close()
	f.wf = nil
	return err
}

func (f *diskExtentFile) Close() error {
	wErr := f.CloseWrite()
	var rErr error
	if f.rf != nil {
		rErr = f.rf.Close()
		f.rf = nil
	}
	return errors.Join(wErr, rErr)
}

func (f *diskExtentFile) StatSize() (int64, error) {
	if f == nil || f.rf == nil {
		return 0, os.ErrClosed
	}
	info, err := f.rf.Stat()
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func (f *diskExtentFile) OSFile() *os.File {
	if f == nil {
		return nil
	}
	return f.rf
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

func (f *memExtentFile) OSFile() *os.File { return nil }
