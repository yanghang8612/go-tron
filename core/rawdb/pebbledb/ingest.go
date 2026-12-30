package pebbledb

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/bloom"
	"github.com/cockroachdb/pebble/objstorage"
	"github.com/cockroachdb/pebble/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/ethereum/go-ethereum/ethdb"
)

const (
	// DefaultIngestTargetFileSize rotates external shard SSTables at 64 MiB so
	// parallel shard builders bound per-writer index/filter memory while keeping
	// ingested L6 file counts low.
	DefaultIngestTargetFileSize = uint64(64 << 20)

	defaultFallbackBatchChunkBytes = 4 << 20
	maxSSTWrapperUnwrapDepth       = 16
)

var (
	errSSTWriterEmptyKey      = errors.New("pebbledb: SST writer rejects empty key")
	errSSTWriterUnsortedKey   = errors.New("pebbledb: SST writer keys must be strictly ascending")
	errSSTWriterClosed        = errors.New("pebbledb: SST writer already closed")
	errSSTSessionClosed       = errors.New("pebbledb: SST ingest session already closed")
	errSSTSessionShardPending = errors.New("pebbledb: SST ingest session has unfinished shard writer")
)

// SSTIngestTargetProvider may be implemented by thin database wrappers (such as
// unpublished restore overlays or hot/history split routers) to expose the
// underlying hot store that owns latest-state physical prefixes.
type SSTIngestTargetProvider interface {
	SSTIngestTarget() any
}

// SSTWriterOptions configures external L6 sstable.Writer generation compatible
// with chaindata's comparer, 16 KiB block size, ZstdBetter compression, and L6
// 10-bpk Bloom filter policy.
type SSTWriterOptions struct {
	// TargetFileSize rotates to a new SSTable when EstimatedSize() reaches this
	// threshold during shard builds. Zero defaults to DefaultIngestTargetFileSize.
	TargetFileSize uint64
	// EnableL6Filter overrides L6 10-bpk Bloom filter emission when non-nil.
	// Nil auto-detects the open DB's [Level "6"] filter_policy (defaulting to true).
	EnableL6Filter *bool
}

// SSTFileMeta records the verified key bounds and size of one finished SSTable.
type SSTFileMeta struct {
	Path        string
	SmallestKey []byte
	LargestKey  []byte
	Entries     uint64
	RawBytes    uint64
	FileSize    uint64
}

// SSTIngestStats summarizes an external SST build + ingest operation (or its
// in-memory NewBatch fallback).
type SSTIngestStats struct {
	UsedSSTIngest             bool
	FilesIngested             int
	EntriesWritten            uint64
	RawBytesWritten           uint64
	SSTBytesIngested          uint64
	ApproxIngestedIntoL0Bytes uint64
	MemtableOverlappingFiles  int
}

// SSTShardWriter accepts strictly ascending physical keys for one disjoint key
// range shard. Individual shard writers are single-goroutine owned; distinct
// shard writers from the same SSTIngestSession execute concurrently.
type SSTShardWriter interface {
	Put(key, value []byte) error
	Finish() error
	Abort()
}

// SSTIngestSession coordinates parallel non-overlapping SSTable construction on
// the target database's filesystem (or a NewBatch fallback for in-memory test
// stores) and atomic ingestion after pre-commit verification succeeds.
type SSTIngestSession interface {
	UsesSSTIngest() bool
	NewShardWriter(name string) (SSTShardWriter, error)
	Commit() (SSTIngestStats, error)
	Abort() error
}

// SSTIngestStore is implemented by *Database for zero-WA external SSTable
// construction and atomic pebble.DB.Ingest().
type SSTIngestStore interface {
	NewSSTWriter(path string, opts SSTWriterOptions) (*SSTFileWriter, error)
	Ingest(paths []string) error
	IngestWithStats(paths []string) (SSTIngestStats, error)
	CreateSSTStagingDir() (string, error)
	L6FilterEnabled() bool
}

var _ SSTIngestStore = (*Database)(nil)

func sameIngestTargetIdentity(a, b any) (eq bool) {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	if ta != tb || !ta.Comparable() {
		return false
	}
	defer func() {
		if recover() != nil {
			eq = false
		}
	}()
	return a == b
}

// ResolveSSTIngestStore unwraps optional thin DB wrappers to locate an
// underlying SSTIngestStore. In-memory databases cleanly return (nil, false).
func ResolveSSTIngestStore(db ethdb.KeyValueWriter) (SSTIngestStore, bool) {
	var cur any = db
	for depth := 0; depth < maxSSTWrapperUnwrapDepth && cur != nil; depth++ {
		if store, ok := cur.(SSTIngestStore); ok && store != nil {
			return store, true
		}
		if provider, ok := cur.(SSTIngestTargetProvider); ok {
			next := provider.SSTIngestTarget()
			if next == nil || sameIngestTargetIdentity(next, cur) {
				return nil, false
			}
			cur = next
			continue
		}
		if unwrapper, ok := cur.(interface{ Unwrap() ethdb.KeyValueStore }); ok {
			next := unwrapper.Unwrap()
			if next == nil || sameIngestTargetIdentity(next, cur) {
				return nil, false
			}
			cur = next
			continue
		}
		break
	}
	return nil, false
}

// L6FilterEnabled inspects the database's active Pebble OPTIONS file to detect
// whether [Level "6"] was opened with a Bloom filter policy. Defaults to true
// (chaindata production policy) if no OPTIONS file is readable.
func (d *Database) L6FilterEnabled() bool {
	if d == nil || d.fn == "" {
		return true
	}
	entries, err := os.ReadDir(d.fn)
	if err != nil {
		return true
	}
	var (
		latestName string
		latestNum  uint64
		haveNum    bool
	)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		suffix, ok := strings.CutPrefix(name, "OPTIONS-")
		if !ok {
			continue
		}
		if num, parseErr := strconv.ParseUint(suffix, 10, 64); parseErr == nil {
			if !haveNum || num > latestNum {
				latestNum = num
				latestName = name
				haveNum = true
			}
			continue
		}
		if !haveNum && name > latestName {
			latestName = name
		}
	}
	if latestName == "" {
		return true
	}
	raw, err := os.ReadFile(filepath.Join(d.fn, latestName))
	if err != nil {
		return true
	}
	inL6 := false
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || line[0] == '#' || line[0] == ';' {
			continue
		}
		if line[0] == '[' && line[len(line)-1] == ']' {
			inL6 = line == `[Level "6"]`
			continue
		}
		if !inL6 {
			continue
		}
		if after, ok := strings.CutPrefix(line, "filter_policy="); ok {
			policy := strings.TrimSpace(after)
			return policy != "" && policy != "none" && policy != "nullptr"
		}
	}
	return true
}

// L6WriterOptions constructs sstable.WriterOptions matching chaindata's L6
// table format, comparer, 16 KiB ZstdBetter compression, block-size property,
// and L6 10-bpk Bloom filter policy.
func (d *Database) L6WriterOptions(opts SSTWriterOptions) (sstable.WriterOptions, error) {
	if d == nil {
		return sstable.WriterOptions{}, pebble.ErrClosed
	}
	d.quitLock.RLock()
	defer d.quitLock.RUnlock()
	if d.closed || d.db == nil {
		return sstable.WriterOptions{}, pebble.ErrClosed
	}
	format := d.db.FormatMajorVersion().MaxTableFormat()
	enableFilter := d.L6FilterEnabled()
	if opts.EnableL6Filter != nil {
		enableFilter = *opts.EnableL6Filter
	}
	writerOpts := sstable.WriterOptions{
		TableFormat:             format,
		Comparer:                exactPointComparer,
		BlockSize:               defaultZstdLevelBlockBytes,
		IndexBlockSize:          defaultZstdLevelBlockBytes,
		Compression:             sstable.ZstdCompression,
		ZstdBetterCompression:   true,
		RecordBlockSizeProperty: true,
		WritingToLowestLevel:    format >= sstable.TableFormatPebblev4,
	}
	if enableFilter {
		writerOpts.FilterPolicy = bloom.FilterPolicy(10)
		writerOpts.FilterType = sstable.TableFilter
	}
	return writerOpts, nil
}

// CreateSSTStagingDir creates an exclusive temporary directory guaranteed to
// reside on the same filesystem as d.fn so pebble.DB.Ingest hard-links SSTs in
// O(1) without cross-filesystem data copies. It prefers the parent directory of
// d.fn when hard-linkable, falling back to a dot-prefixed temp directory inside
// d.fn when d.fn is a mountpoint root.
func (d *Database) CreateSSTStagingDir() (string, error) {
	if d == nil {
		return "", pebble.ErrClosed
	}
	d.quitLock.RLock()
	closed := d.closed || d.db == nil
	dbDir := d.fn
	d.quitLock.RUnlock()
	if closed || dbDir == "" {
		return "", pebble.ErrClosed
	}
	resolvedDBDir := dbDir
	if eval, err := filepath.EvalSymlinks(dbDir); err == nil && eval != "" {
		resolvedDBDir = eval
	}
	parentDir := filepath.Dir(resolvedDBDir)
	if parentDir != "" && parentDir != resolvedDBDir {
		if stageDir, err := os.MkdirTemp(parentDir, ".gtron-sst-ingest-*"); err == nil {
			if err := verifySameFilesystemHardLink(stageDir, resolvedDBDir); err == nil {
				return stageDir, nil
			}
			_ = os.RemoveAll(stageDir)
		}
	}
	stageDir, err := os.MkdirTemp(resolvedDBDir, ".gtron-sst-ingest-*")
	if err != nil {
		return "", fmt.Errorf("pebbledb: create SST staging dir: %w", err)
	}
	return stageDir, nil
}

func verifySameFilesystemHardLink(stageDir, targetDBDir string) error {
	probeFile, err := os.CreateTemp(stageDir, ".link-probe-*")
	if err != nil {
		return err
	}
	probeSrc := probeFile.Name()
	_ = probeFile.Close()
	defer os.Remove(probeSrc)

	probeDst := filepath.Join(targetDBDir, filepath.Base(probeSrc)+".lnk")
	if err := os.Link(probeSrc, probeDst); err != nil {
		return err
	}
	return os.Remove(probeDst)
}

// SSTFileWriter builds a single sorted L6 SSTable file ready for DB.Ingest.
type SSTFileWriter struct {
	path        string
	writer      *sstable.Writer
	writable    objstorage.Writable
	smallestKey []byte
	largestKey  []byte
	entries     uint64
	rawBytes    uint64
	poisonErr   error
	closed      bool
}

// NewSSTWriter opens a new external L6 sstable.Writer at path.
func (d *Database) NewSSTWriter(path string, opts SSTWriterOptions) (*SSTFileWriter, error) {
	writerOpts, err := d.L6WriterOptions(opts)
	if err != nil {
		return nil, err
	}
	if _, err := os.Lstat(path); err == nil {
		return nil, fmt.Errorf("pebbledb: SST target path %q already exists", path)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("pebbledb: inspect SST target path %q: %w", path, err)
	}
	rawFile, err := vfs.Default.Create(path)
	if err != nil {
		return nil, fmt.Errorf("pebbledb: create SST file %q: %w", path, err)
	}
	vfsFile := vfs.NewSyncingFile(rawFile, vfs.SyncingFileOptions{BytesPerSync: 512 << 10})
	writable := objstorageprovider.NewFileWritable(vfsFile)
	writer := sstable.NewWriter(writable, writerOpts)
	return &SSTFileWriter{
		path:     path,
		writer:   writer,
		writable: writable,
	}, nil
}

// Put appends one key/value pair. Keys must be non-empty and strictly ascending.
func (w *SSTFileWriter) Put(key, value []byte) error {
	if w == nil || w.closed {
		return errSSTWriterClosed
	}
	if w.poisonErr != nil {
		return w.poisonErr
	}
	if len(key) == 0 {
		w.poisonErr = errSSTWriterEmptyKey
		return w.poisonErr
	}
	if w.entries > 0 && bytes.Compare(w.largestKey, key) >= 0 {
		w.poisonErr = fmt.Errorf("%w: prev=%x next=%x", errSSTWriterUnsortedKey, w.largestKey, key)
		return w.poisonErr
	}
	if err := w.writer.Set(key, value); err != nil {
		w.poisonErr = err
		return err
	}
	if w.entries == 0 {
		w.smallestKey = append(w.smallestKey[:0], key...)
	}
	w.largestKey = append(w.largestKey[:0], key...)
	w.entries++
	w.rawBytes += uint64(len(key) + len(value))
	return nil
}

// EstimatedSize returns the current estimated compressed SSTable byte size.
func (w *SSTFileWriter) EstimatedSize() uint64 {
	if w == nil || w.closed || w.writer == nil {
		return 0
	}
	return w.writer.EstimatedSize()
}

// Entries returns the number of keys written to this SSTable so far.
func (w *SSTFileWriter) Entries() uint64 {
	if w == nil {
		return 0
	}
	return w.entries
}

// Close flushes, fsyncs, and closes the SSTable, returning its verified bounds.
func (w *SSTFileWriter) Close() (SSTFileMeta, error) {
	if w == nil || w.closed {
		return SSTFileMeta{}, errSSTWriterClosed
	}
	w.closed = true
	if w.poisonErr != nil {
		_ = w.writer.Close()
		_ = os.Remove(w.path)
		return SSTFileMeta{}, w.poisonErr
	}
	if w.entries == 0 {
		_ = w.writer.Close()
		_ = os.Remove(w.path)
		return SSTFileMeta{}, nil
	}
	if err := w.writer.Close(); err != nil {
		_ = os.Remove(w.path)
		return SSTFileMeta{}, err
	}
	meta, err := w.writer.Metadata()
	var fileSize uint64
	if err == nil && meta != nil {
		fileSize = meta.Size
	} else if info, statErr := os.Stat(w.path); statErr == nil {
		fileSize = uint64(info.Size())
	}
	return SSTFileMeta{
		Path:        w.path,
		SmallestKey: bytes.Clone(w.smallestKey),
		LargestKey:  bytes.Clone(w.largestKey),
		Entries:     w.entries,
		RawBytes:    w.rawBytes,
		FileSize:    fileSize,
	}, nil
}

// Abort closes and deletes an unfinished SSTable without publishing it.
func (w *SSTFileWriter) Abort() {
	if w == nil || w.closed {
		return
	}
	w.closed = true
	if w.writer != nil {
		_ = w.writer.Close()
	}
	if w.path != "" {
		_ = os.Remove(w.path)
	}
}

// Ingest atomically links/moves external SSTables into Pebble.
func (d *Database) Ingest(paths []string) error {
	_, err := d.IngestWithStats(paths)
	return err
}

// IngestWithStats atomically links/moves external SSTables into Pebble and
// returns Pebble's ingestion placement metrics.
func (d *Database) IngestWithStats(paths []string) (SSTIngestStats, error) {
	if d == nil {
		return SSTIngestStats{}, pebble.ErrClosed
	}
	d.quitLock.RLock()
	defer d.quitLock.RUnlock()
	if d.closed || d.db == nil {
		return SSTIngestStats{}, pebble.ErrClosed
	}
	if len(paths) == 0 {
		return SSTIngestStats{UsedSSTIngest: true}, nil
	}
	opStats, err := d.db.IngestWithStats(paths)
	if err != nil {
		return SSTIngestStats{}, err
	}
	return SSTIngestStats{
		UsedSSTIngest:             true,
		FilesIngested:             len(paths),
		SSTBytesIngested:          opStats.Bytes,
		ApproxIngestedIntoL0Bytes: opStats.ApproxIngestedIntoL0Bytes,
		MemtableOverlappingFiles:  opStats.MemtableOverlappingFiles,
	}, nil
}

// OpenSSTIngestSession creates an SSTIngestSession targeting db. If db (or an
// unwrapped inner store) implements SSTIngestStore, shards write L6 SSTs into a
// same-FS temporary directory and Commit() executes a single atomic DB.Ingest.
// Otherwise (e.g. in-memory test databases), shards buffer sorted batches and
// Commit() applies them via NewBatch() (or direct Put on non-batch writers).
func OpenSSTIngestSession(db ethdb.KeyValueWriter, opts SSTWriterOptions) (SSTIngestSession, error) {
	if db == nil {
		return nil, errors.New("pebbledb: nil target database for ingest session")
	}
	if opts.TargetFileSize == 0 {
		opts.TargetFileSize = DefaultIngestTargetFileSize
	}
	if store, ok := ResolveSSTIngestStore(db); ok {
		stageDir, err := store.CreateSSTStagingDir()
		if err != nil {
			return nil, err
		}
		return &pebbleSSTIngestSession{
			store:    store,
			stageDir: stageDir,
			opts:     opts,
		}, nil
	}
	return &batchFallbackIngestSession{target: db}, nil
}

type pebbleSSTIngestSession struct {
	store    SSTIngestStore
	stageDir string
	opts     SSTWriterOptions

	mu       sync.Mutex
	nextID   atomic.Uint64
	shards   []*pebbleSSTShardWriter
	files    []SSTFileMeta
	closed   bool
	aborted  bool
	shardErr error
}

func (s *pebbleSSTIngestSession) UsesSSTIngest() bool { return true }

func (s *pebbleSSTIngestSession) NewShardWriter(name string) (SSTShardWriter, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.aborted {
		return nil, errSSTSessionClosed
	}
	id := s.nextID.Add(1)
	safeName := sanitizeShardName(name)
	w := &pebbleSSTShardWriter{
		session: s,
		id:      id,
		name:    safeName,
	}
	s.shards = append(s.shards, w)
	return w, nil
}

func (s *pebbleSSTIngestSession) Commit() (SSTIngestStats, error) {
	s.mu.Lock()
	if s.closed || s.aborted {
		s.mu.Unlock()
		return SSTIngestStats{}, errSSTSessionClosed
	}
	s.closed = true
	if s.shardErr != nil {
		err := s.shardErr
		stageDir := s.stageDir
		s.mu.Unlock()
		for _, sh := range s.shards {
			sh.abort(true)
		}
		_ = os.RemoveAll(stageDir)
		return SSTIngestStats{}, err
	}
	for _, shard := range s.shards {
		if !shard.finished.Load() || shard.aborted.Load() {
			stageDir := s.stageDir
			s.mu.Unlock()
			for _, sh := range s.shards {
				sh.abort(true)
			}
			_ = os.RemoveAll(stageDir)
			return SSTIngestStats{}, errSSTSessionShardPending
		}
	}
	files := append([]SSTFileMeta(nil), s.files...)
	stageDir := s.stageDir
	s.mu.Unlock()
	defer func() { _ = os.RemoveAll(stageDir) }()

	if len(files) == 0 {
		return SSTIngestStats{UsedSSTIngest: true}, nil
	}
	sort.Slice(files, func(i, j int) bool {
		return bytes.Compare(files[i].SmallestKey, files[j].SmallestKey) < 0
	})
	var totalEntries, totalRawBytes uint64
	paths := make([]string, len(files))
	for i, f := range files {
		if i > 0 && bytes.Compare(files[i-1].LargestKey, f.SmallestKey) >= 0 {
			return SSTIngestStats{}, fmt.Errorf("pebbledb: overlapping ingested SST key ranges [%x..%x] and [%x..%x]",
				files[i-1].SmallestKey, files[i-1].LargestKey, f.SmallestKey, f.LargestKey)
		}
		paths[i] = f.Path
		totalEntries += f.Entries
		totalRawBytes += f.RawBytes
	}
	stats, err := s.store.IngestWithStats(paths)
	if err != nil {
		return SSTIngestStats{}, err
	}
	stats.EntriesWritten = totalEntries
	stats.RawBytesWritten = totalRawBytes
	return stats, nil
}

func (s *pebbleSSTIngestSession) Abort() error {
	s.mu.Lock()
	if s.aborted {
		s.mu.Unlock()
		return nil
	}
	s.aborted = true
	wasClosed := s.closed
	s.closed = true
	shards := append([]*pebbleSSTShardWriter(nil), s.shards...)
	stageDir := s.stageDir
	s.mu.Unlock()

	if wasClosed {
		return nil // Commit owns staged files and cleanup.
	}
	for _, shard := range shards {
		shard.abort(true)
	}
	if stageDir != "" {
		if err := os.RemoveAll(stageDir); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

type pebbleSSTShardWriter struct {
	mu       sync.Mutex // serialize cleanup with writes and finalization of this shard
	session  *pebbleSSTIngestSession
	id       uint64
	name     string
	seq      uint64
	current  *SSTFileWriter
	files    []SSTFileMeta
	lastKey  []byte
	hasKey   bool
	err      error
	finished atomic.Bool
	aborted  atomic.Bool
}

func (w *pebbleSSTShardWriter) Put(key, value []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.finished.Load() || w.aborted.Load() {
		return errSSTWriterClosed
	}
	if w.err != nil {
		return w.err
	}
	if len(key) == 0 {
		w.err = errSSTWriterEmptyKey
		return w.err
	}
	if w.hasKey && bytes.Compare(w.lastKey, key) >= 0 {
		w.err = fmt.Errorf("%w: shard=%s prev=%x next=%x", errSSTWriterUnsortedKey, w.name, w.lastKey, key)
		return w.err
	}
	if w.current != nil && w.session.opts.TargetFileSize > 0 &&
		w.current.Entries() > 0 && w.current.EstimatedSize() >= w.session.opts.TargetFileSize {
		meta, err := w.current.Close()
		w.current = nil
		if err != nil {
			w.err = err
			return err
		}
		if meta.Entries > 0 {
			w.files = append(w.files, meta)
		}
	}
	if w.current == nil {
		w.seq++
		filename := fmt.Sprintf("shard-%04d-%s-%06d.sst", w.id, w.name, w.seq)
		writer, err := w.session.store.NewSSTWriter(filepath.Join(w.session.stageDir, filename), w.session.opts)
		if err != nil {
			w.err = err
			return err
		}
		w.current = writer
	}
	if err := w.current.Put(key, value); err != nil {
		w.err = err
		return err
	}
	w.lastKey = append(w.lastKey[:0], key...)
	w.hasKey = true
	return nil
}

func (w *pebbleSSTShardWriter) Finish() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.aborted.Load() {
		return errSSTWriterClosed
	}
	if w.finished.Load() {
		return w.err
	}
	if w.current != nil {
		if w.err != nil {
			w.current.Abort()
			w.current = nil
		} else {
			meta, err := w.current.Close()
			w.current = nil
			if err != nil {
				w.err = err
			} else if meta.Entries > 0 {
				w.files = append(w.files, meta)
			}
		}
	}
	if w.err != nil {
		for _, f := range w.files {
			_ = os.Remove(f.Path)
		}
		w.files = nil
	}
	s := w.session
	s.mu.Lock()
	defer s.mu.Unlock()
	if w.err != nil && s.shardErr == nil {
		s.shardErr = w.err
	}
	if w.err == nil {
		s.files = append(s.files, w.files...)
	}
	w.finished.Store(true)
	return w.err
}

func (w *pebbleSSTShardWriter) Abort() { w.abort(false) }

func (w *pebbleSSTShardWriter) abort(sessionCleanup bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	// Once Commit takes ownership, only session cleanup may discard data.
	w.session.mu.Lock()
	defer w.session.mu.Unlock()
	if w.session.closed && !sessionCleanup {
		return
	}
	if !w.aborted.CompareAndSwap(false, true) {
		return
	}
	if w.current != nil {
		w.current.Abort()
		w.current = nil
	}
	for _, f := range w.files {
		_ = os.Remove(f.Path)
	}
	w.files = nil
}

type fallbackKVEntry struct {
	key, value []byte
}

type batchFallbackIngestSession struct {
	target   ethdb.KeyValueWriter
	mu       sync.Mutex
	shards   []*batchFallbackShardWriter
	closed   bool
	aborted  bool
	shardErr error
}

func (s *batchFallbackIngestSession) UsesSSTIngest() bool { return false }

func (s *batchFallbackIngestSession) NewShardWriter(name string) (SSTShardWriter, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.aborted {
		return nil, errSSTSessionClosed
	}
	var batcher ethdb.Batcher
	if b, ok := s.target.(ethdb.Batcher); ok {
		batcher = b
	}
	w := &batchFallbackShardWriter{
		session: s,
		name:    name,
		batcher: batcher,
	}
	s.shards = append(s.shards, w)
	return w, nil
}

func (s *batchFallbackIngestSession) Commit() (SSTIngestStats, error) {
	s.mu.Lock()
	if s.closed || s.aborted {
		s.mu.Unlock()
		return SSTIngestStats{}, errSSTSessionClosed
	}
	s.closed = true
	if s.shardErr != nil {
		err := s.shardErr
		shards := append([]*batchFallbackShardWriter(nil), s.shards...)
		s.mu.Unlock()
		for _, sh := range shards {
			sh.abort(true)
		}
		return SSTIngestStats{}, err
	}
	var nonEmpty []*batchFallbackShardWriter
	for _, shard := range s.shards {
		if !shard.finished.Load() || shard.aborted.Load() {
			shards := append([]*batchFallbackShardWriter(nil), s.shards...)
			s.mu.Unlock()
			for _, sh := range shards {
				sh.abort(true)
			}
			return SSTIngestStats{}, errSSTSessionShardPending
		}
		if shard.entries > 0 {
			nonEmpty = append(nonEmpty, shard)
		}
	}
	s.mu.Unlock()

	sort.Slice(nonEmpty, func(i, j int) bool {
		return bytes.Compare(nonEmpty[i].smallestKey, nonEmpty[j].smallestKey) < 0
	})
	var stats SSTIngestStats
	for i, shard := range nonEmpty {
		if i > 0 && bytes.Compare(nonEmpty[i-1].largestKey, shard.smallestKey) >= 0 {
			for _, sh := range nonEmpty {
				sh.closeBatches()
			}
			return SSTIngestStats{}, fmt.Errorf("pebbledb: overlapping fallback shard key ranges [%x..%x] and [%x..%x]",
				nonEmpty[i-1].smallestKey, nonEmpty[i-1].largestKey, shard.smallestKey, shard.largestKey)
		}
	}
	for _, shard := range nonEmpty {
		if shard.batcher != nil {
			for j, b := range shard.batches {
				if err := b.Write(); err != nil {
					for _, sh := range nonEmpty {
						sh.closeBatches()
					}
					return SSTIngestStats{}, err
				}
				b.Close()
				shard.batches[j] = nil
			}
			shard.batches = nil
		} else {
			for _, kv := range shard.direct {
				if err := s.target.Put(kv.key, kv.value); err != nil {
					return SSTIngestStats{}, err
				}
			}
			shard.direct = nil
		}
		stats.EntriesWritten += shard.entries
		stats.RawBytesWritten += shard.rawBytes
	}
	return stats, nil
}

func (s *batchFallbackIngestSession) Abort() error {
	s.mu.Lock()
	if s.aborted {
		s.mu.Unlock()
		return nil
	}
	s.aborted = true
	wasClosed := s.closed
	s.closed = true
	shards := append([]*batchFallbackShardWriter(nil), s.shards...)
	s.mu.Unlock()
	if !wasClosed {
		for _, shard := range shards {
			shard.abort(true)
		}
	}
	return nil
}

type batchFallbackShardWriter struct {
	mu          sync.Mutex // serialize cleanup with writes and finalization of this shard
	session     *batchFallbackIngestSession
	name        string
	batcher     ethdb.Batcher
	curBatch    ethdb.Batch
	batches     []ethdb.Batch
	direct      []fallbackKVEntry
	smallestKey []byte
	largestKey  []byte
	entries     uint64
	rawBytes    uint64
	err         error
	finished    atomic.Bool
	aborted     atomic.Bool
}

func (w *batchFallbackShardWriter) Put(key, value []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.finished.Load() || w.aborted.Load() {
		return errSSTWriterClosed
	}
	if w.err != nil {
		return w.err
	}
	if len(key) == 0 {
		w.err = errSSTWriterEmptyKey
		return w.err
	}
	if w.entries > 0 && bytes.Compare(w.largestKey, key) >= 0 {
		w.err = fmt.Errorf("%w: shard=%s prev=%x next=%x", errSSTWriterUnsortedKey, w.name, w.largestKey, key)
		return w.err
	}
	if w.batcher != nil {
		if w.curBatch == nil {
			w.curBatch = w.batcher.NewBatch()
		}
		if err := w.curBatch.Put(key, value); err != nil {
			w.err = err
			return err
		}
		if w.curBatch.ValueSize() >= defaultFallbackBatchChunkBytes {
			w.batches = append(w.batches, w.curBatch)
			w.curBatch = nil
		}
	} else {
		w.direct = append(w.direct, fallbackKVEntry{
			key:   bytes.Clone(key),
			value: bytes.Clone(value),
		})
	}
	if w.entries == 0 {
		w.smallestKey = append(w.smallestKey[:0], key...)
	}
	w.largestKey = append(w.largestKey[:0], key...)
	w.entries++
	w.rawBytes += uint64(len(key) + len(value))
	return nil
}

func (w *batchFallbackShardWriter) Finish() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.aborted.Load() {
		return errSSTWriterClosed
	}
	if w.finished.Load() {
		return w.err
	}
	if w.curBatch != nil {
		if w.err != nil {
			w.curBatch.Close()
		} else {
			w.batches = append(w.batches, w.curBatch)
		}
		w.curBatch = nil
	}
	if w.err != nil {
		w.closeBatches()
	}
	w.session.mu.Lock()
	defer w.session.mu.Unlock()
	if w.err != nil && w.session.shardErr == nil {
		w.session.shardErr = w.err
	}
	w.finished.Store(true)
	return w.err
}

func (w *batchFallbackShardWriter) Abort() { w.abort(false) }

func (w *batchFallbackShardWriter) abort(sessionCleanup bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	// Once Commit takes ownership, only session cleanup may discard data.
	w.session.mu.Lock()
	defer w.session.mu.Unlock()
	if w.session.closed && !sessionCleanup {
		return
	}
	if !w.aborted.CompareAndSwap(false, true) {
		return
	}
	w.closeBatches()
}

func (w *batchFallbackShardWriter) closeBatches() {
	if w.curBatch != nil {
		w.curBatch.Close()
		w.curBatch = nil
	}
	for _, b := range w.batches {
		if b != nil {
			b.Close()
		}
	}
	w.batches = nil
	w.direct = nil
}

func sanitizeShardName(name string) string {
	if name == "" {
		return "data"
	}
	var b strings.Builder
	b.Grow(len(name))
	for i := 0; i < len(name); i++ {
		ch := name[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' {
			b.WriteByte(ch)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}
