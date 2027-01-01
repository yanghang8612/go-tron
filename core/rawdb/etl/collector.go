package etl

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"unsafe"

	"github.com/ethereum/go-ethereum/ethdb"
)

const (
	defaultBufferLimit            = 64 * 1024 * 1024
	defaultBatchSize              = ethdb.IdealBatchSize
	defaultMaxMergeFanIn          = 64
	runFileMagic                  = "gtronetl2" // followed by the expected uint64 record count
	runEntryHeaderSize            = 17
	collectorRowSlabShift         = 12
	collectorRowSlabSize          = 1 << collectorRowSlabShift
	collectorRowSlabMask          = collectorRowSlabSize - 1
	collectorSmallRowMax          = 1024
	collectorRowSlabPoolReturnMax = 16 // cap parked row slabs per release at 4 MiB
	// Go's runtime allocates large objects in 8 KiB pages. Reserve one full page
	// below 1 MiB so every pooled backing buffer plus its wrapper/bufio struct
	// stays strictly <= 1 MiB on the Go heap.
	collectorPoolItemMaxBytes     = 1 << 20
	collectorPoolBackingMaxBytes  = collectorPoolItemMaxBytes - (8 << 10)
	runIOBufferSize               = collectorPoolBackingMaxBytes
	collectorOrderPoolMaxCapacity = collectorPoolBackingMaxBytes / int(unsafe.Sizeof(uint32(0)))
)

var (
	emptyRunReader            = bytes.NewReader(nil)
	ErrCollectorClosed        = errors.New("etl: collector closed")
	ErrCollectorLoaded        = errors.New("etl: collector already loaded")
	ErrLoadInterrupted        = errors.New("etl: load interrupted")
	collectorSmallRowsPool    = sync.Pool{New: func() any { return new([]entry) }}
	collectorRowSlabPool      = sync.Pool{}
	collectorOrderPool        = sync.Pool{New: func() any { return new([]uint32) }}
	collectorOrderScratchPool = sync.Pool{New: func() any { return new([]uint32) }}
	collectorRadixRangePool   = sync.Pool{New: func() any { return new([]entryOrderRange) }}
	collectorRunReaderPool    = sync.Pool{New: func() any { return bufio.NewReaderSize(emptyRunReader, runIOBufferSize) }}
	collectorRunWriterPool    = sync.Pool{New: func() any { return bufio.NewWriterSize(io.Discard, runIOBufferSize) }}
)

type entrySlab [collectorRowSlabSize]entry

type entryTable struct {
	small    []entry
	smallBuf *[]entry
	slabs    []*entrySlab
	count    int
}

func (t entryTable) at(row uint32) *entry {
	if len(t.slabs) == 0 {
		return &t.small[row]
	}
	return &t.slabs[row>>collectorRowSlabShift][row&collectorRowSlabMask]
}

func (t *entryTable) appendEntry(e entry, disablePool bool) {
	if len(t.slabs) == 0 {
		if t.small == nil {
			if !disablePool {
				buf := collectorSmallRowsPool.Get().(*[]entry)
				if cap(*buf) > collectorSmallRowMax {
					clear((*buf)[:cap(*buf)])
					*buf = nil
				}
				if cap(*buf) == 0 {
					*buf = make([]entry, 0, 16)
				}
				t.smallBuf = buf
				t.small = (*buf)[:0]
			} else {
				t.small = make([]entry, 0, 16)
			}
		}
		if t.count == cap(t.small) {
			if cap(t.small) < collectorSmallRowMax {
				nextCap := min(max(cap(t.small)*4, 16), collectorSmallRowMax)
				rows := make([]entry, t.count, nextCap)
				copy(rows, t.small)
				clear(t.small[:cap(t.small)])
				t.small = rows
				if t.smallBuf != nil {
					*t.smallBuf = rows
				}
			} else {
				var slab *entrySlab
				if !disablePool {
					if raw := collectorRowSlabPool.Get(); raw != nil {
						slab = raw.(*entrySlab)
					}
				}
				if slab == nil {
					slab = new(entrySlab)
				}
				copy(slab[:t.count], t.small)
				t.releaseSmall(disablePool, collectorSmallRowsPool.Put)
				slab[t.count] = e
				t.slabs = []*entrySlab{slab}
				t.count++
				return
			}
		}
		t.small = append(t.small, e)
		t.count++
		return
	}
	slabIdx := t.count >> collectorRowSlabShift
	slotIdx := t.count & collectorRowSlabMask
	if slabIdx >= len(t.slabs) {
		var slab *entrySlab
		if !disablePool {
			if raw := collectorRowSlabPool.Get(); raw != nil {
				slab = raw.(*entrySlab)
			}
		}
		if slab == nil {
			slab = new(entrySlab)
		}
		t.slabs = append(t.slabs, slab)
	}
	t.slabs[slabIdx][slotIdx] = e
	t.count++
}

func (t *entryTable) rollbackLast() {
	if t.count <= 0 {
		return
	}
	last := t.count - 1
	t.count = last
	if len(t.slabs) == 0 {
		t.small[last] = entry{}
		t.small = t.small[:last]
		return
	}
	t.slabs[last>>collectorRowSlabShift][last&collectorRowSlabMask] = entry{}
}

func (t *entryTable) resetForNextSpill() {
	if len(t.slabs) == 0 {
		clear(t.small)
		t.small = t.small[:0]
		t.count = 0
		return
	}
	rem := t.count
	for _, slab := range t.slabs {
		if rem <= 0 {
			break
		}
		n := min(rem, collectorRowSlabSize)
		clear(slab[:n])
		rem -= n
	}
	t.count = 0
}

func (t *entryTable) releaseSmall(disablePool bool, putSmall func(any)) {
	if t.small == nil && t.smallBuf == nil {
		return
	}
	if t.small != nil {
		clear(t.small[:cap(t.small)])
	}
	if !disablePool && putSmall != nil && t.smallBuf != nil {
		if t.small != nil && cap(t.small) <= collectorSmallRowMax {
			*t.smallBuf = t.small[:0]
			putSmall(t.smallBuf)
		} else if cap(*t.smallBuf) <= collectorSmallRowMax {
			clear((*t.smallBuf)[:cap(*t.smallBuf)])
			*t.smallBuf = (*t.smallBuf)[:0]
			putSmall(t.smallBuf)
		}
	}
	t.small = nil
	t.smallBuf = nil
}

func (t *entryTable) release(disablePool bool, putSlab, putSmall func(any)) {
	t.releaseSmall(disablePool, putSmall)
	if len(t.slabs) > 0 {
		rem := t.count
		returned := 0
		for i, slab := range t.slabs {
			if slab == nil {
				continue
			}
			if rem > 0 {
				n := min(rem, collectorRowSlabSize)
				clear(slab[:n])
				rem -= n
			}
			if !disablePool && putSlab != nil && returned < collectorRowSlabPoolReturnMax {
				putSlab(slab)
				returned++
			}
			t.slabs[i] = nil
		}
		t.slabs = nil
	}
	t.count = 0
}

func (t *entryTable) hasRetained() bool {
	return t.small != nil || t.smallBuf != nil || len(t.slabs) > 0 || t.count != 0
}

func (t *entryTable) retainedCapacity() int {
	if len(t.slabs) > 0 {
		return len(t.slabs) * collectorRowSlabSize
	}
	return cap(t.small)
}

func (t *entryTable) retainedFirstPtr() *entry {
	if len(t.slabs) > 0 && t.slabs[0] != nil {
		return &t.slabs[0][0]
	}
	if cap(t.small) > 0 {
		s := t.small[:cap(t.small)]
		return &s[0]
	}
	return nil
}

// entryTableFromSlice returns a read-only sorting view over entries.
func entryTableFromSlice(entries []entry) entryTable {
	if len(entries) <= collectorSmallRowMax {
		return entryTable{small: entries[:len(entries):len(entries)], count: len(entries)}
	}
	numSlabs := (len(entries) + collectorRowSlabMask) >> collectorRowSlabShift
	slabs := make([]*entrySlab, numSlabs)
	for i := 0; i < numSlabs; i++ {
		start := i << collectorRowSlabShift
		end := min(start+collectorRowSlabSize, len(entries))
		slab := new(entrySlab)
		copy(slab[:end-start], entries[start:end])
		slabs[i] = slab
	}
	return entryTable{slabs: slabs, count: len(entries)}
}

const (
	radixEntryOrderMin                 = 128
	collectorRadixRangePoolMaxCapacity = collectorPoolBackingMaxBytes / int(unsafe.Sizeof(entryOrderRange{}))
)

// Options configures a Collector. TempDir is a parent directory; Collector
// creates and owns a private child directory below it.
type Options struct {
	TempDir     string
	BufferLimit int
	BatchSize   int
	// MaxMergeFanIn caps how many spill run files are opened simultaneously
	// during external merge. Values <= 0 default to defaultMaxMergeFanIn (64);
	// values == 1 are clamped to 2 so multi-pass reduction always converges.
	MaxMergeFanIn int
	// Checkpoint runs only on the collector owner goroutine, outside locks and
	// parallel radix workers. Charges estimate logical work, not device bytes.
	// Sorting one BufferLimit-sized run remains an indivisible CPU operation.
	Checkpoint func(uint64) error
}

// Stats describes the work performed by a collector load.
type Stats struct {
	Collected      uint64
	InputPuts      uint64
	InputDeletes   uint64
	InputBytes     uint64
	SpilledRuns    int
	Applied        uint64
	AppliedPuts    uint64
	AppliedDeletes uint64
	BatchWrites    uint64
}

// Collector gathers unordered key/value operations, sorts them by key, collapses
// duplicate keys by latest input order, and loads the final stream into a DB.
// It is intended for large snapshot restore/backfill/index builds where
// key-ordered writes reduce Pebble write amplification.
//
// Collector is single-owner and not goroutine-safe; callers must not invoke its
// methods concurrently or reentrantly from callbacks.
type Collector struct {
	opts             Options
	dir              string
	rows             entryTable
	sortOrderBuf     *[]uint32
	sortScratchBuf   *[]uint32
	arena            *collectorByteArena
	bufferBytes      int
	runFiles         []string
	nextSpillRun     int
	nextMergeRun     int
	seq              uint64
	stats            Stats
	inEncodeCallback bool
	inSpill          bool
	inLoad           bool
	disableRowPool   bool
	loaded           bool
	closed           bool
	dirCleaned       bool
}

// Stats returns a snapshot of collector accounting. In particular,
// SpilledRuns lets bounded-memory callers verify that large inputs used the
// external-sort path before consuming the ordered stream.
func (c *Collector) Stats() Stats {
	if c == nil {
		return Stats{}
	}
	return c.stats
}

type opKind uint8

const (
	opPut opKind = iota + 1
	opDelete
)

type entry struct {
	key   []byte
	value []byte
	op    opKind
	seq   uint64
}

// NewCollector creates a collector with a private temporary work directory.
func NewCollector(opts Options) (*Collector, error) {
	if opts.BufferLimit <= 0 {
		opts.BufferLimit = defaultBufferLimit
	}
	if opts.BatchSize <= 0 {
		opts.BatchSize = defaultBatchSize
	}
	if opts.MaxMergeFanIn <= 0 {
		opts.MaxMergeFanIn = defaultMaxMergeFanIn
	} else if opts.MaxMergeFanIn < 2 {
		opts.MaxMergeFanIn = 2
	}
	parent := opts.TempDir
	if parent == "" {
		parent = os.TempDir()
	}
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp(parent, collectorTempPrefix+"*")
	if err != nil {
		return nil, err
	}
	return &Collector{opts: opts, dir: dir}, nil
}

// TempDir returns the private work directory. It is removed by Close.
func (c *Collector) TempDir() string {
	if c == nil {
		return ""
	}
	return c.dir
}

// Put records a key/value write. The key and value are copied.
func (c *Collector) Put(key, value []byte) error {
	return c.appendCopy(key, value, opPut)
}

// PutOwned records a key/value write by taking ownership of both slices. The
// caller must not modify either slice after a successful call. It is intended
// for collation code that has just allocated its final derived key/value and
// would otherwise pay an immediate redundant copy into the bounded collector.
func (c *Collector) PutOwned(key, value []byte) error {
	return c.append(entry{
		key:   key,
		value: value,
		op:    opPut,
	})
}

// PutEncoded reserves stable collector-owned storage and invokes encode to
// populate the key and value directly. The callback-scoped slices must not be
// retained or resized. This avoids one heap object per derived field while
// preserving PutOwned for callers which already own their final byte slices.
func (c *Collector) PutEncoded(keyLen, valueLen int, encode func(key, value []byte)) error {
	if encode == nil {
		return errors.New("etl: nil PutEncoded callback")
	}
	if err := c.validateAppend(); err != nil {
		return err
	}
	if keyLen < 0 || valueLen < 0 || keyLen > int(^uint(0)>>1)-valueLen {
		return fmt.Errorf("etl: invalid encoded key/value sizes %d/%d", keyLen, valueLen)
	}
	storage, cp := c.allocEncoded(keyLen + valueLen)
	key := storage[:keyLen:keyLen]
	value := storage[keyLen : keyLen+valueLen : keyLen+valueLen]
	encodedOK := false
	c.inEncodeCallback = true
	func() {
		defer func() {
			c.inEncodeCallback = false
			if !encodedOK {
				c.arena.rollback(cp)
			}
		}()
		encode(key, value)
		encodedOK = true
	}()
	if err := c.append(entry{key: key, value: value, op: opPut}); err != nil {
		c.arena.rollback(cp)
		return err
	}
	return nil
}

// PutEncodedKeyAsValue is PutEncoded for fixed records whose sort key and
// output value are byte-identical. A single arena view is stored in both entry
// fields, retaining the existing PutOwned(key, key) memory behavior.
func (c *Collector) PutEncodedKeyAsValue(size int, encode func(key []byte)) error {
	if encode == nil {
		return errors.New("etl: nil PutEncodedKeyAsValue callback")
	}
	if err := c.validateAppend(); err != nil {
		return err
	}
	if size < 0 {
		return fmt.Errorf("etl: invalid encoded key/value size %d", size)
	}
	key, cp := c.allocEncoded(size)
	encodedOK := false
	c.inEncodeCallback = true
	func() {
		defer func() {
			c.inEncodeCallback = false
			if !encodedOK {
				c.arena.rollback(cp)
			}
		}()
		encode(key)
		encodedOK = true
	}()
	if err := c.append(entry{key: key, value: key, op: opPut}); err != nil {
		c.arena.rollback(cp)
		return err
	}
	return nil
}

// Delete records a key deletion. The key is copied.
func (c *Collector) Delete(key []byte) error {
	return c.appendCopy(key, nil, opDelete)
}

func (c *Collector) appendCopy(key, value []byte, op opKind) error {
	if err := c.validateAppend(); err != nil {
		return err
	}
	if len(key) > int(^uint(0)>>1)-len(value) {
		return fmt.Errorf("etl: invalid key/value sizes %d/%d", len(key), len(value))
	}
	size := len(key) + len(value)
	var storage []byte
	var cp arenaCheckpoint
	usedArena := false
	if size > 0 {
		if size > collectorCopyArenaMaxSize {
			storage = make([]byte, size)
		} else {
			storage, cp = c.allocBytesUncleared(size)
			usedArena = true
		}
	}
	err := c.append(entry{
		key:   copyEntryBytes(storage[:len(key):len(key)], key),
		value: copyEntryBytes(storage[len(key):size:size], value),
		op:    op,
	})
	if err != nil && usedArena {
		c.arena.rollback(cp)
	}
	return err
}

func copyEntryBytes(dst, src []byte) []byte {
	// Preserve nil versus empty without retaining a caller's backing array
	// or tying a zero-length field to the neighboring field's storage.
	if src == nil {
		return nil
	}
	if len(src) == 0 {
		return []byte{}
	}
	copy(dst, src)
	return dst
}

// Load writes the collected final state to writer in key order. Load can be
// called once; call Close afterwards to remove temporary run files.
func (c *Collector) Load(writer ethdb.KeyValueWriter) (Stats, error) {
	return c.LoadInterruptible(writer, nil)
}

// Iterate emits the collector's final key-ordered stream without materializing
// it in a database. Key/value slices are callback-scoped and may be reused on
// the next call. Duplicate keys retain Collector's normal latest-write-wins
// semantics. Iterate consumes the collector exactly like Load.
func (c *Collector) Iterate(visit func(key, value []byte) error) (Stats, error) {
	if visit == nil {
		return c.Stats(), errors.New("etl: nil iterate callback")
	}
	return c.Load(streamWriter{visit: visit})
}

type streamWriter struct {
	visit func(key, value []byte) error
}

func (w streamWriter) Put(key, value []byte) error { return w.visit(key, value) }
func (w streamWriter) Delete([]byte) error         { return errors.New("etl: delete in ordered stream") }

// LoadInterruptible is Load with a cooperative stop check. A stopped load
// keeps the collector retryable and never marks it loaded. The target may have
// received earlier completed batches, matching the collector's existing
// crash-recovery contract; callers publish their stage watermark only after a
// successful return and rerun idempotently otherwise.
func (c *Collector) LoadInterruptible(writer ethdb.KeyValueWriter, interrupted func() bool) (Stats, error) {
	if c.inEncodeCallback || c.inSpill || c.inLoad {
		return c.stats, errors.New("etl: reentrant load during active collector operation")
	}
	if writer == nil {
		c.releaseSortBuffers()
		return c.stats, errors.New("etl: nil writer")
	}
	if c.closed {
		return c.stats, ErrCollectorClosed
	}
	if c.loaded {
		return c.stats, ErrCollectorLoaded
	}
	c.inLoad = true
	defer func() {
		c.inLoad = false
		c.releaseSortBuffers()
	}()
	if interrupted != nil && interrupted() {
		return c.stats, ErrLoadInterrupted
	}
	inMemory := len(c.runFiles) == 0
	if !inMemory {
		if err := c.spillBufferInterruptible(interrupted); err != nil {
			return c.stats, err
		}
		// All collected entries now reside durably in c.runFiles. Release the
		// collection row slice and byte arena before mergeRuns opens readers so
		// collection and merge peak heaps do not overlap. If mergeRuns is later
		// interrupted, LoadInterruptible remains retryable from c.runFiles.
		c.releaseRows()
	}
	if interrupted != nil && interrupted() {
		return c.stats, ErrLoadInterrupted
	}
	loadStartStats := c.stats
	applier := newApplier(writer, c.opts.BatchSize)
	defer applier.close()

	var loadErr error
	if inMemory {
		loadErr = c.loadRows(applier, interrupted)
	} else {
		loadErr = c.mergeRuns(applier, interrupted)
	}
	if loadErr != nil {
		if errors.Is(loadErr, ErrLoadInterrupted) {
			c.stats = loadStartStats
		}
		return c.stats, loadErr
	}
	if interrupted != nil && interrupted() {
		c.stats = loadStartStats
		return c.stats, ErrLoadInterrupted
	}
	if err := applier.flush(); err != nil {
		return c.stats, err
	}
	c.stats.BatchWrites += applier.batchWrites
	c.releaseRows()
	c.loaded = true
	return c.stats, nil
}

// Close removes any temporary run files and rejects future collector use.
func (c *Collector) Close() error {
	if c == nil {
		return nil
	}
	if c.inEncodeCallback || c.inSpill || c.inLoad {
		return errors.New("etl: reentrant close during active collector operation")
	}
	if !c.closed {
		c.closed = true
		c.releaseRows()
		c.runFiles = nil
	}
	if c.dir == "" || c.dirCleaned {
		return nil
	}
	if err := os.RemoveAll(c.dir); err != nil {
		return err
	}
	c.dirCleaned = true
	return nil
}

func (c *Collector) append(e entry) error {
	if err := c.validateAppend(); err != nil {
		return err
	}
	if e.op != opPut && e.op != opDelete {
		return fmt.Errorf("etl: unknown operation %d", e.op)
	}
	c.seq++
	e.seq = c.seq
	c.rows.appendEntry(e, c.disableRowPool)
	size := len(e.key) + len(e.value) + runEntryHeaderSize
	c.bufferBytes += size
	c.stats.Collected++
	c.stats.InputBytes += uint64(size)
	switch e.op {
	case opPut:
		c.stats.InputPuts++
	case opDelete:
		c.stats.InputDeletes++
	}
	if c.bufferBytes >= c.opts.BufferLimit {
		if err := c.spillBuffer(); err != nil {
			c.rows.rollbackLast()
			c.seq--
			c.bufferBytes -= size
			c.stats.Collected--
			c.stats.InputBytes -= uint64(size)
			if e.op == opPut {
				c.stats.InputPuts--
			} else {
				c.stats.InputDeletes--
			}
			return err
		}
	}
	return nil
}

func (c *Collector) spillBuffer() error {
	return c.spillBufferInterruptible(nil)
}

func (c *Collector) spillBufferInterruptible(interrupted func() bool) error {
	if c.rows.count == 0 {
		return nil
	}
	c.inSpill = true
	releaseOnErr := true
	defer func() {
		c.inSpill = false
		if releaseOnErr {
			c.releaseSortBuffers()
		}
	}()
	if err := c.checkpoint(uint64(c.bufferBytes)); err != nil {
		return err
	}
	order, err := c.sortedCurrentRowOrder(interrupted)
	if err != nil {
		return err
	}
	if err := c.checkpoint(0); err != nil {
		return err
	}
	runID := c.nextSpillRun
	c.nextSpillRun++
	final := filepath.Join(c.dir, fmt.Sprintf("run-%06d.dat", runID))
	tmp, err := os.CreateTemp(c.dir, ".run-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	ok := false
	defer func() {
		_ = tmp.Close()
		if !ok {
			_ = os.Remove(tmpName)
		}
	}()

	w := collectorRunWriterPool.Get().(*bufio.Writer)
	if c.opts.Checkpoint == nil {
		w.Reset(tmp)
	} else {
		w.Reset(checkpointWriter{w: tmp, checkpoint: c.opts.Checkpoint})
	}
	defer func() {
		w.Reset(io.Discard)
		collectorRunWriterPool.Put(w)
	}()
	if _, err := w.WriteString(runFileMagic); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := binary.Write(w, binary.BigEndian, uint64(len(order))); err != nil {
		_ = tmp.Close()
		return err
	}
	for i, row := range order {
		if i&1023 == 0 {
			if err := c.checkpoint(0); err != nil {
				return err
			}
		}
		if i&4095 == 0 && interrupted != nil && interrupted() {
			_ = tmp.Close()
			return ErrLoadInterrupted
		}
		e := *c.rows.at(row)
		if err := writeRunEntry(w, e); err != nil {
			_ = tmp.Close()
			return err
		}
	}
	if err := w.Flush(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, final); err != nil {
		return err
	}
	ok = true
	c.runFiles = append(c.runFiles, final)
	c.rows.resetForNextSpill()
	if c.arena != nil {
		c.arena.resetForNextSpill()
	}
	c.bufferBytes = 0
	c.stats.SpilledRuns++
	releaseOnErr = false
	return nil
}

func (c *Collector) validateAppend() error {
	if c.closed {
		return ErrCollectorClosed
	}
	if c.loaded {
		return ErrCollectorLoaded
	}
	if c.inEncodeCallback || c.inSpill || c.inLoad {
		return errors.New("etl: reentrant write during active collector operation")
	}
	if c.seq == ^uint64(0) {
		return errors.New("etl: sequence overflow")
	}
	return nil
}

func (c *Collector) ensureArena() {
	if c.arena == nil {
		c.arena = collectorArenaPool.Get().(*collectorByteArena)
		c.arena.reset()
	}
}

// allocBytesUncleared records the rollback point before reserving storage.
// The caller must overwrite every byte before exposing it.
func (c *Collector) allocBytesUncleared(size int) ([]byte, arenaCheckpoint) {
	c.ensureArena()
	cp := c.arena.checkpoint()
	return c.arena.alloc(size), cp
}

func (c *Collector) allocEncoded(size int) ([]byte, arenaCheckpoint) {
	storage, cp := c.allocBytesUncleared(size)
	clear(storage)
	return storage, cp
}

// releaseRows drops key/value references before returning bounded slabs and
// order/arena buffers to their process-wide pools. Buffers exceeding the 1 MiB
// item ceiling (such as oversized collector-local sort order arrays) are dropped
// for GC rather than cached in global pools.
func (c *Collector) releaseRows() {
	c.releaseRowsInto(collectorRowSlabPool.Put, collectorSmallRowsPool.Put, collectorOrderPool.Put, collectorOrderScratchPool.Put, collectorArenaPool.Put)
}

func (c *Collector) releaseSortScratch() {
	c.releaseSortScratchInto(collectorOrderScratchPool.Put)
}

func (c *Collector) releaseSortScratchInto(putScratch func(any)) {
	if c.sortScratchBuf != nil {
		buf := c.sortScratchBuf
		c.sortScratchBuf = nil
		releaseEntryOrderBuffer(buf, putScratch)
	}
}

func (c *Collector) releaseSortBuffers() {
	c.releaseSortBuffersInto(collectorOrderPool.Put, collectorOrderScratchPool.Put)
}

func (c *Collector) releaseSortBuffersInto(putOrder, putScratch func(any)) {
	if c.sortOrderBuf != nil {
		buf := c.sortOrderBuf
		c.sortOrderBuf = nil
		releaseEntryOrderBuffer(buf, putOrder)
	}
	c.releaseSortScratchInto(putScratch)
}

func (c *Collector) releaseRowsInto(putSlab, putSmall, putOrder, putScratch, putArena func(any)) {
	c.rows.release(c.disableRowPool, putSlab, putSmall)
	c.bufferBytes = 0
	c.releaseSortBuffersInto(putOrder, putScratch)
	c.releaseArenaInto(putArena)
}

func (c *Collector) releaseArenaInto(putArena func(any)) {
	if c.arena == nil {
		return
	}
	arena := c.arena
	c.arena = nil
	arena.reset()
	if arena.pooledBytes() <= collectorPoolBackingMaxBytes {
		arena.clearPayloads()
		putArena(arena)
	}
}

func (c *Collector) mergeRuns(applier *applier, interrupted func() bool) error {
	maxFanIn := c.opts.MaxMergeFanIn
	if maxFanIn <= 0 {
		maxFanIn = defaultMaxMergeFanIn
	} else if maxFanIn < 2 {
		maxFanIn = 2
	}
	for len(c.runFiles) > maxFanIn {
		// Choose the first intermediate chunk size so subsequent full-fan-in
		// passes terminate with exactly maxFanIn runs, minimizing extra I/O.
		chunkLen := maxFanIn
		if rem := (len(c.runFiles) - 1) % (maxFanIn - 1); rem != 0 {
			chunkLen = rem + 1
		}
		if err := c.mergeRunChunkToFile(chunkLen, interrupted); err != nil {
			return err
		}
	}
	readers := make([]*runReader, 0, len(c.runFiles))
	for i, path := range c.runFiles {
		rr, err := openRunReaderCheckpoint(path, i, c.opts.Checkpoint)
		if err != nil {
			closeRunReaders(readers)
			return err
		}
		readers = append(readers, rr)
	}
	defer closeRunReaders(readers)

	for _, rr := range readers {
		if err := c.checkpoint(0); err != nil {
			return err
		}
		if err := rr.next(); err != nil {
			return err
		}
	}
	// Advancing one run changes one tournament leaf and costs one comparison
	// per level. The former heap pop plus push traversed the same levels twice.
	tournament, err := newRunTournamentCheckpoint(readers, c.opts.Checkpoint)
	if err != nil {
		return err
	}

	var (
		haveGroup   bool
		groupKey    []byte
		winnerValue []byte
		winnerOp    opKind
		winnerSeq   uint64
	)
	applyGroup := func() error {
		if !haveGroup {
			return nil
		}
		if winnerOp == opDelete {
			if err := applier.delete(groupKey); err != nil {
				return err
			}
			c.stats.AppliedDeletes++
		} else {
			if err := applier.put(groupKey, winnerValue); err != nil {
				return err
			}
			c.stats.AppliedPuts++
		}
		c.stats.Applied++
		return nil
	}
	setWinner := func(e entry) {
		// Readers reuse their key/value buffers on next(), so retain only the
		// current duplicate group's eventual output in two stable buffers.
		groupKey = append(groupKey[:0], e.key...)
		winnerValue = append(winnerValue[:0], e.value...)
		winnerOp = e.op
		winnerSeq = e.seq
	}
	updateWinner := func(e entry) {
		winnerValue = append(winnerValue[:0], e.value...)
		winnerOp = e.op
		winnerSeq = e.seq
	}

	var merged uint64
	for tournament.winner() != nil {
		if merged&1023 == 0 {
			if err := c.checkpoint(0); err != nil {
				return err
			}
		}
		if merged&1023 == 0 && interrupted != nil && interrupted() {
			return ErrLoadInterrupted
		}
		merged++
		rr := tournament.winner()
		e := rr.current
		if !haveGroup {
			haveGroup = true
			setWinner(e)
		} else if bytes.Equal(groupKey, e.key) {
			if e.seq > winnerSeq {
				updateWinner(e)
			}
		} else {
			if err := applyGroup(); err != nil {
				return err
			}
			setWinner(e)
		}
		if err := rr.next(); err != nil {
			return err
		}
		tournament.update(rr.index)
	}
	return applyGroup()
}

func (c *Collector) mergeRunChunkToFile(chunkLen int, interrupted func() bool) error {
	chunk := c.runFiles[:chunkLen]
	readers := make([]*runReader, 0, len(chunk))
	for i, path := range chunk {
		rr, err := openRunReaderCheckpoint(path, i, c.opts.Checkpoint)
		if err != nil {
			closeRunReaders(readers)
			return err
		}
		readers = append(readers, rr)
	}
	closedReaders := false
	defer func() {
		if !closedReaders {
			closeRunReaders(readers)
		}
	}()

	for _, rr := range readers {
		if err := c.checkpoint(0); err != nil {
			return err
		}
		if interrupted != nil && interrupted() {
			return ErrLoadInterrupted
		}
		if err := rr.next(); err != nil {
			return err
		}
	}
	tournament, err := newRunTournamentCheckpoint(readers, c.opts.Checkpoint)
	if err != nil {
		return err
	}

	c.nextMergeRun++
	final := filepath.Join(c.dir, fmt.Sprintf("merge-%06d.dat", c.nextMergeRun))
	tmp, err := os.CreateTemp(c.dir, ".merge-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	tmpClosed := false
	ok := false
	defer func() {
		if !tmpClosed {
			_ = tmp.Close()
		}
		if !ok {
			_ = os.Remove(tmpName)
		}
	}()

	w := collectorRunWriterPool.Get().(*bufio.Writer)
	if c.opts.Checkpoint == nil {
		w.Reset(tmp)
	} else {
		w.Reset(checkpointWriter{w: tmp, checkpoint: c.opts.Checkpoint})
	}
	defer func() {
		w.Reset(io.Discard)
		collectorRunWriterPool.Put(w)
	}()
	if _, err := w.WriteString(runFileMagic); err != nil {
		return err
	}
	// Duplicate groups collapse during a merge. Backfill the output count
	// after flushing, before publishing the temporary file.
	var entries uint64
	if err := binary.Write(w, binary.BigEndian, entries); err != nil {
		return err
	}

	var (
		haveGroup   bool
		groupKey    []byte
		winnerValue []byte
		winnerOp    opKind
		winnerSeq   uint64
	)
	emitGroup := func() error {
		if !haveGroup {
			return nil
		}
		entries++
		return writeRunEntry(w, entry{
			key:   groupKey,
			value: winnerValue,
			op:    winnerOp,
			seq:   winnerSeq,
		})
	}
	setWinner := func(e entry) {
		groupKey = append(groupKey[:0], e.key...)
		winnerValue = append(winnerValue[:0], e.value...)
		winnerOp = e.op
		winnerSeq = e.seq
	}
	updateWinner := func(e entry) {
		winnerValue = append(winnerValue[:0], e.value...)
		winnerOp = e.op
		winnerSeq = e.seq
	}

	var merged uint64
	for tournament.winner() != nil {
		if merged&1023 == 0 {
			if err := c.checkpoint(0); err != nil {
				return err
			}
		}
		if merged&1023 == 0 && interrupted != nil && interrupted() {
			return ErrLoadInterrupted
		}
		merged++
		rr := tournament.winner()
		e := rr.current
		if !haveGroup {
			haveGroup = true
			setWinner(e)
		} else if bytes.Equal(groupKey, e.key) {
			if e.seq > winnerSeq {
				updateWinner(e)
			}
		} else {
			if err := emitGroup(); err != nil {
				return err
			}
			setWinner(e)
		}
		if err := rr.next(); err != nil {
			return err
		}
		tournament.update(rr.index)
	}
	if err := emitGroup(); err != nil {
		return err
	}
	if err := w.Flush(); err != nil {
		return err
	}
	var count [8]byte
	binary.BigEndian.PutUint64(count[:], entries)
	if _, err := tmp.WriteAt(count[:], int64(len(runFileMagic))); err != nil {
		return err
	}
	tmpClosed = true
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, final); err != nil {
		return err
	}
	ok = true

	closeRunReaders(readers)
	closedReaders = true

	consumed := append([]string(nil), chunk...)
	remaining := make([]string, 0, len(c.runFiles)-chunkLen+1)
	remaining = append(remaining, c.runFiles[chunkLen:]...)
	remaining = append(remaining, final)
	c.runFiles = remaining
	for _, path := range consumed {
		_ = os.Remove(path)
	}
	return nil
}

// loadRows is the Erigon-style final-buffer fast path: when collection never
// exceeded its memory bound, sort and apply that buffer directly instead of
// writing a one-run temporary file and immediately reading it back. Entries
// remain owned by the collector until Load succeeds so an interrupted attempt
// can be retried with the same idempotent contract as the disk merge path.
func (c *Collector) loadRows(applier *applier, interrupted func() bool) error {
	if c.rows.count == 0 {
		return nil
	}
	if err := c.checkpoint(uint64(c.bufferBytes)); err != nil {
		return err
	}
	order, err := c.sortedCurrentRowOrder(interrupted)
	if err != nil {
		return err
	}
	c.releaseSortScratch()
	if err := c.checkpoint(0); err != nil {
		return err
	}
	var groups uint64
	for start := 0; start < len(order); {
		if groups&1023 == 0 {
			if err := c.checkpoint(0); err != nil {
				return err
			}
		}
		if groups&1023 == 0 && interrupted != nil && interrupted() {
			return ErrLoadInterrupted
		}
		end := start + 1
		startKey := c.rows.at(order[start]).key
		for end < len(order) && bytes.Equal(startKey, c.rows.at(order[end]).key) {
			if end&1023 == 0 {
				if err := c.checkpoint(0); err != nil {
					return err
				}
			}
			end++
		}
		winner := *c.rows.at(order[end-1])
		if winner.op == opDelete {
			if err := applier.delete(winner.key); err != nil {
				return err
			}
			c.stats.AppliedDeletes++
		} else {
			if err := applier.put(winner.key, winner.value); err != nil {
				return err
			}
			c.stats.AppliedPuts++
		}
		c.stats.Applied++
		groups++
		start = end
	}
	return nil
}

func (c *Collector) sortedCurrentRowOrder(interrupted func() bool) ([]uint32, error) {
	n := c.rows.count
	if uint64(n) > uint64(^uint32(0)) {
		return nil, fmt.Errorf("etl: entry count %d exceeds compact sort order", n)
	}
	if c.sortOrderBuf == nil {
		c.sortOrderBuf = collectorOrderPool.Get().(*[]uint32)
	}
	order := *c.sortOrderBuf
	if cap(order) < n {
		order = make([]uint32, n)
	} else {
		order = order[:n]
	}
	*c.sortOrderBuf = order
	for i := 0; i < n; i++ {
		if i&4095 == 0 && interrupted != nil && interrupted() {
			return nil, ErrLoadInterrupted
		}
		order[i] = uint32(i)
	}
	if n < radixEntryOrderMin {
		sortEntryOrderComparison(order, c.rows)
		if interrupted != nil && interrupted() {
			return nil, ErrLoadInterrupted
		}
		return order, nil
	}
	if c.sortScratchBuf == nil {
		c.sortScratchBuf = collectorOrderScratchPool.Get().(*[]uint32)
	}
	scratch := *c.sortScratchBuf
	if cap(scratch) < n {
		scratch = make([]uint32, n)
	} else {
		scratch = scratch[:n]
	}
	*c.sortScratchBuf = scratch
	if _, err := radixSortEntryOrderWorkers(order, scratch, c.rows, entryOrderRange{hi: n}, radixEntryOrderWorkers(n), interrupted); err != nil {
		return nil, err
	}
	return order, nil
}

// sortedEntryOrder keeps the 64-byte entry metadata stationary and moves
// compact row numbers. Large buffers use a stable MSD radix pass over the key
// bytes, avoiding repeated bytes.Compare calls on the long shared prefixes
// used by snapshot accessors. Equal-key rows retain sequence ordering so the
// collector's latest-operation collapse contract is unchanged.
func sortedEntryOrder(entries []entry) (*[]uint32, error) {
	return sortedEntryOrderInterruptible(entryTableFromSlice(entries), nil)
}

func sortedEntryOrderInterruptible(entries entryTable, interrupted func() bool) (*[]uint32, error) {
	if uint64(entries.count) > uint64(^uint32(0)) {
		return nil, fmt.Errorf("etl: entry count %d exceeds compact sort order", entries.count)
	}
	order := collectorOrderPool.Get().(*[]uint32)
	if cap(*order) < entries.count {
		*order = make([]uint32, entries.count)
	} else {
		*order = (*order)[:entries.count]
	}
	for i := 0; i < entries.count; i++ {
		if i&4095 == 0 && interrupted != nil && interrupted() {
			releaseEntryOrder(&order)
			return nil, ErrLoadInterrupted
		}
		(*order)[i] = uint32(i)
	}
	if entries.count < radixEntryOrderMin {
		sortEntryOrderComparison(*order, entries)
		if interrupted != nil && interrupted() {
			releaseEntryOrder(&order)
			return nil, ErrLoadInterrupted
		}
		return order, nil
	}
	scratch := collectorOrderScratchPool.Get().(*[]uint32)
	if cap(*scratch) < entries.count {
		*scratch = make([]uint32, entries.count)
	} else {
		*scratch = (*scratch)[:entries.count]
	}
	_, err := radixSortEntryOrderWorkers(*order, *scratch, entries, entryOrderRange{hi: entries.count}, radixEntryOrderWorkers(entries.count), interrupted)
	releaseEntryOrderBuffer(scratch, collectorOrderScratchPool.Put)
	if err != nil {
		releaseEntryOrder(&order)
		return nil, err
	}
	return order, nil
}

func sortEntryOrderComparison(order []uint32, entries entryTable) {
	slices.SortFunc(order, func(left, right uint32) int {
		a, b := entries.at(left), entries.at(right)
		if cmp := bytes.Compare(a.key, b.key); cmp != 0 {
			return cmp
		}
		if a.seq < b.seq {
			return -1
		}
		if a.seq > b.seq {
			return 1
		}
		return 0
	})
}

type entryOrderRange struct {
	lo    int
	hi    int
	depth int
}

// radixSortEntryOrder performs a stable lexicographic MSD radix sort. Bucket
// zero represents end-of-key and therefore sorts before every byte value,
// preserving bytes.Compare's prefix ordering. Small partitions fall back to
// pdqsort; all-equal terminal partitions need only order their sequence.
func radixSortEntryOrderWorkers(order, scratch []uint32, entries entryTable, initial entryOrderRange, workers int, interrupted func() bool) (int, error) {
	stackBuffer := collectorRadixRangePool.Get().(*[]entryOrderRange)
	stack := append((*stackBuffer)[:0], initial)
	defer func() {
		clear(stack[:cap(stack)])
		*stackBuffer = stack[:0]
		if cap(*stackBuffer) <= collectorRadixRangePoolMaxCapacity {
			collectorRadixRangePool.Put(stackBuffer)
		}
	}()
	for len(stack) > 0 {
		if interrupted != nil && interrupted() {
			return 0, ErrLoadInterrupted
		}
		last := len(stack) - 1
		current := stack[last]
		stack = stack[:last]
		for {
			if interrupted != nil && interrupted() {
				return 0, ErrLoadInterrupted
			}
			length := current.hi - current.lo
			if length < 2 {
				break
			}
			if length < radixEntryOrderMin {
				sortEntryOrderComparison(order[current.lo:current.hi], entries)
				break
			}
			var counts [257]int
			nonEmpty := 0
			onlyBucket := 0
			for i, row := range order[current.lo:current.hi] {
				if i&4095 == 0 && interrupted != nil && interrupted() {
					return 0, ErrLoadInterrupted
				}
				key := entries.at(row).key
				bucket := 0
				if current.depth < len(key) {
					bucket = int(key[current.depth]) + 1
				}
				if counts[bucket] == 0 {
					nonEmpty++
					onlyBucket = bucket
				}
				counts[bucket]++
			}
			if nonEmpty == 1 {
				if onlyBucket == 0 {
					slices.SortFunc(order[current.lo:current.hi], func(left, right uint32) int {
						a, b := entries.at(left).seq, entries.at(right).seq
						if a < b {
							return -1
						}
						if a > b {
							return 1
						}
						return 0
					})
					break
				}
				current.depth = sharedEntryKeyPrefixDepthInterruptible(order[current.lo:current.hi], entries, current.depth+1, interrupted)
				if current.depth < 0 {
					return 0, ErrLoadInterrupted
				}
				continue
			}

			var starts [257]int
			next := current.lo
			for bucket, count := range counts {
				starts[bucket] = next
				next += count
			}
			positions := starts
			for i, row := range order[current.lo:current.hi] {
				if i&4095 == 0 && interrupted != nil && interrupted() {
					return 0, ErrLoadInterrupted
				}
				key := entries.at(row).key
				bucket := 0
				if current.depth < len(key) {
					bucket = int(key[current.depth]) + 1
				}
				scratch[positions[bucket]] = row
				positions[bucket]++
			}
			copy(order[current.lo:current.hi], scratch[current.lo:current.hi])

			if counts[0] > 1 {
				lo, hi := starts[0], starts[0]+counts[0]
				slices.SortFunc(order[lo:hi], func(left, right uint32) int {
					a, b := entries.at(left).seq, entries.at(right).seq
					if a < b {
						return -1
					}
					if a > b {
						return 1
					}
					return 0
				})
			}
			for bucket := 256; bucket >= 1; bucket-- {
				if counts[bucket] > 1 {
					stack = append(stack, entryOrderRange{
						lo:    starts[bucket],
						hi:    starts[bucket] + counts[bucket],
						depth: current.depth + 1,
					})
				}
			}
			if workers > 1 {
				if groups := groupRadixEntryRanges(stack, workers); len(groups) > 1 {
					return len(groups), runParallelRadixEntryRanges(order, scratch, entries, groups, interrupted)
				}
			}
			break
		}
	}
	if interrupted != nil && interrupted() {
		return 0, ErrLoadInterrupted
	}
	return 0, nil
}

// sharedEntryKeyPrefixDepth skips a range's common continuation after the
// radix pass has proved that every key contains the same byte at start-1. A
// last/middle-row probe keeps the common one-byte case O(1); only a candidate
// longer prefix triggers the full range scan. Eight-byte comparisons avoid
// revisiting long encoded accessor prefixes one byte and one full pass at a
// time.
func sharedEntryKeyPrefixDepthInterruptible(order []uint32, entries entryTable, start int, interrupted func() bool) int {
	if len(order) < 2 {
		return start
	}
	reference := entries.at(order[0]).key
	depth := commonKeyPrefixDepthInterruptible(reference, entries.at(order[len(order)-1]).key, start, len(reference), interrupted)
	if depth <= start {
		return depth
	}
	depth = commonKeyPrefixDepthInterruptible(reference, entries.at(order[len(order)/2]).key, start, depth, interrupted)
	if depth <= start {
		return depth
	}
	for i, row := range order[1:] {
		if i&255 == 0 && interrupted != nil && interrupted() {
			return -1
		}
		depth = commonKeyPrefixDepthInterruptible(reference, entries.at(row).key, start, depth, interrupted)
		if depth <= start {
			return depth
		}
	}
	return depth
}

func commonKeyPrefixDepthInterruptible(left, right []byte, start, limit int, interrupted func() bool) int {
	limit = min(limit, len(right))
	index := start
	for index+8 <= limit {
		if (index-start)&4095 == 0 && interrupted != nil && interrupted() {
			return -1
		}
		difference := binary.LittleEndian.Uint64(left[index:index+8]) ^ binary.LittleEndian.Uint64(right[index:index+8])
		if difference != 0 {
			return index + bits.TrailingZeros64(difference)/8
		}
		index += 8
	}
	for index < limit && left[index] == right[index] {
		index++
	}
	return index
}

func releaseEntryOrder(order **[]uint32) {
	if order == nil || *order == nil {
		return
	}
	buffer := *order
	*order = nil
	releaseEntryOrderBuffer(buffer, collectorOrderPool.Put)
}

func releaseEntryOrderBuffer(buffer *[]uint32, put func(any)) {
	if cap(*buffer) <= collectorOrderPoolMaxCapacity {
		clear((*buffer)[:cap(*buffer)])
		*buffer = (*buffer)[:0]
		put(buffer)
		return
	}
	*buffer = nil
}

// writeRunEntry deliberately accepts the concrete buffered writer. Passing a
// local header through io.Writer makes it escape on current Go compilers,
// turning every spill row into a heap object. All production run files use a
// large buffer, so reserving the header in that buffer removes the temporary.
func writeRunEntry(w *bufio.Writer, e entry) error {
	if uint64(len(e.key)) > uint64(^uint32(0)) || uint64(len(e.value)) > uint64(^uint32(0)) {
		return errors.New("etl: key or value too large")
	}
	if w.Available() < runEntryHeaderSize && w.Size() >= runEntryHeaderSize {
		if err := w.Flush(); err != nil {
			return err
		}
	}
	var header []byte
	if w.Available() >= runEntryHeaderSize {
		// AvailableBuffer aliases the writer's existing buffer. Reserving the
		// fixed header there avoids a stack array escaping through Write.
		header = w.AvailableBuffer()[:runEntryHeaderSize]
	} else {
		// Preserve the old behavior for unusually small test/custom buffers.
		header = make([]byte, runEntryHeaderSize)
	}
	header[0] = byte(e.op)
	binary.BigEndian.PutUint64(header[1:9], e.seq)
	binary.BigEndian.PutUint32(header[9:13], uint32(len(e.key)))
	binary.BigEndian.PutUint32(header[13:17], uint32(len(e.value)))
	if _, err := w.Write(header); err != nil {
		return err
	}
	if _, err := w.Write(e.key); err != nil {
		return err
	}
	_, err := w.Write(e.value)
	return err
}

func readRunEntryReuse(r *bufio.Reader, keyBuffer, valueBuffer *[]byte) (entry, error) {
	header, err := r.Peek(runEntryHeaderSize)
	if err != nil {
		if errors.Is(err, io.EOF) && len(header) == 0 {
			return entry{}, io.EOF
		}
		if errors.Is(err, io.EOF) {
			return entry{}, io.ErrUnexpectedEOF
		}
		return entry{}, err
	}
	e := entry{
		op:  opKind(header[0]),
		seq: binary.BigEndian.Uint64(header[1:9]),
	}
	if e.op != opPut && e.op != opDelete {
		return entry{}, fmt.Errorf("etl: invalid operation %d", e.op)
	}
	keyLen := binary.BigEndian.Uint32(header[9:13])
	valueLen := binary.BigEndian.Uint32(header[13:17])
	if _, err := r.Discard(runEntryHeaderSize); err != nil {
		return entry{}, err
	}
	*keyBuffer = resizeRunEntryBuffer(*keyBuffer, int(keyLen))
	e.key = *keyBuffer
	if _, err := io.ReadFull(r, e.key); err != nil {
		if errors.Is(err, io.EOF) {
			return entry{}, io.ErrUnexpectedEOF
		}
		return entry{}, err
	}
	*valueBuffer = resizeRunEntryBuffer(*valueBuffer, int(valueLen))
	e.value = *valueBuffer
	if _, err := io.ReadFull(r, e.value); err != nil {
		if errors.Is(err, io.EOF) {
			return entry{}, io.ErrUnexpectedEOF
		}
		return entry{}, err
	}
	return e, nil
}

func resizeRunEntryBuffer(buffer []byte, size int) []byte {
	if cap(buffer) < size {
		return make([]byte, size)
	}
	return buffer[:size]
}

type runReader struct {
	expectedEntries, entriesRead uint64
	index                        int
	file                         *os.File
	reader                       *bufio.Reader
	current                      entry
	prefix                       [2]uint64
	keyBuf                       []byte
	valueBuf                     []byte
	has                          bool
}

func openRunReader(path string, index int) (*runReader, error) {
	return openRunReaderCheckpoint(path, index, nil)
}

func openRunReaderCheckpoint(path string, index int, checkpoint func(uint64) error) (*runReader, error) {
	if checkpoint != nil {
		if err := checkpoint(0); err != nil {
			return nil, err
		}
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	rr := &runReader{
		index: index,
		file:  file,
	}
	rr.reader = collectorRunReaderPool.Get().(*bufio.Reader)
	if checkpoint == nil {
		rr.reader.Reset(file)
	} else {
		rr.reader.Reset(checkpointReader{r: file, checkpoint: checkpoint})
	}
	magic := make([]byte, len(runFileMagic))
	if _, err := io.ReadFull(rr.reader, magic); err != nil {
		releaseRunReader(rr.reader)
		_ = file.Close()
		return nil, err
	}
	if string(magic) != runFileMagic {
		releaseRunReader(rr.reader)
		_ = file.Close()
		return nil, fmt.Errorf("etl: invalid run file %q", path)
	}
	if err := binary.Read(rr.reader, binary.BigEndian, &rr.expectedEntries); err != nil {
		releaseRunReader(rr.reader)
		_ = file.Close()
		return nil, err
	}
	return rr, nil
}

func (r *runReader) next() error {
	e, err := readRunEntryReuse(r.reader, &r.keyBuf, &r.valueBuf)
	if err == io.EOF {
		if r.entriesRead != r.expectedEntries {
			return fmt.Errorf("etl: run %q read %d of %d entries: %w", r.file.Name(), r.entriesRead, r.expectedEntries, io.ErrUnexpectedEOF)
		}
		r.has = false
		return nil
	}
	if err != nil {
		return err
	}
	if r.entriesRead >= r.expectedEntries {
		return fmt.Errorf("etl: extra record in run %q", r.file.Name())
	}
	r.entriesRead++
	r.current = e
	r.prefix = entryKeyPrefix(e.key)
	r.has = true
	return nil
}

func closeRunReaders(readers []*runReader) {
	for _, rr := range readers {
		if rr == nil {
			continue
		}
		if rr.reader != nil {
			releaseRunReader(rr.reader)
			rr.reader = nil
		}
		if rr.file != nil {
			_ = rr.file.Close()
			rr.file = nil
		}
	}
}

func releaseRunReader(reader *bufio.Reader) {
	reader.Reset(emptyRunReader)
	collectorRunReaderPool.Put(reader)
}

// runTournament is a compact winner tree over sorted spill runs. Cached
// big-endian key prefixes resolve the common case without calling bytes.Compare;
// the full comparator remains authoritative for shared or short prefixes.
type runTournament struct {
	readers  []*runReader
	leafBase int
	tree     []int
}

func newRunTournament(readers []*runReader) *runTournament {
	t, _ := newRunTournamentCheckpoint(readers, nil)
	return t
}

func newRunTournamentCheckpoint(readers []*runReader, checkpoint func(uint64) error) (*runTournament, error) {
	leafBase := 1
	for leafBase < len(readers) {
		leafBase <<= 1
	}
	t := &runTournament{
		readers:  readers,
		leafBase: leafBase,
		tree:     make([]int, leafBase*2),
	}
	for i := range t.tree {
		if i&1023 == 0 && checkpoint != nil {
			if err := checkpoint(0); err != nil {
				return nil, err
			}
		}
		t.tree[i] = -1
	}
	for i, rr := range readers {
		if i&1023 == 0 && checkpoint != nil {
			if err := checkpoint(0); err != nil {
				return nil, err
			}
		}
		if rr.has {
			t.tree[leafBase+i] = i
		}
	}
	for node := leafBase - 1; node > 0; node-- {
		if node&1023 == 0 && checkpoint != nil {
			if err := checkpoint(0); err != nil {
				return nil, err
			}
		}
		t.tree[node] = t.pick(t.tree[node*2], t.tree[node*2+1])
	}
	return t, nil
}

func (t *runTournament) winner() *runReader {
	if t == nil || len(t.tree) < 2 || t.tree[1] < 0 {
		return nil
	}
	return t.readers[t.tree[1]]
}

func (t *runTournament) update(readerIndex int) {
	leaf := t.leafBase + readerIndex
	if t.readers[readerIndex].has {
		t.tree[leaf] = readerIndex
	} else {
		t.tree[leaf] = -1
	}
	for node := leaf >> 1; node > 0; node >>= 1 {
		t.tree[node] = t.pick(t.tree[node*2], t.tree[node*2+1])
	}
}

func (t *runTournament) pick(leftIndex, rightIndex int) int {
	if leftIndex < 0 {
		return rightIndex
	}
	if rightIndex < 0 {
		return leftIndex
	}
	left, right := t.readers[leftIndex], t.readers[rightIndex]
	if left.prefix[0] != right.prefix[0] {
		if left.prefix[0] < right.prefix[0] {
			return leftIndex
		}
		return rightIndex
	}
	if left.prefix[1] != right.prefix[1] {
		if left.prefix[1] < right.prefix[1] {
			return leftIndex
		}
		return rightIndex
	}
	if cmp := bytes.Compare(left.current.key, right.current.key); cmp != 0 {
		if cmp < 0 {
			return leftIndex
		}
		return rightIndex
	}
	if left.current.seq != right.current.seq {
		if left.current.seq < right.current.seq {
			return leftIndex
		}
		return rightIndex
	}
	if left.index < right.index {
		return leftIndex
	}
	return rightIndex
}

func entryKeyPrefix(key []byte) (prefix [2]uint64) {
	limit := min(len(key), 16)
	for i := 0; i < limit; i++ {
		prefix[i>>3] |= uint64(key[i]) << (56 - uint(i&7)*8)
	}
	return prefix
}

type applier struct {
	writer      ethdb.KeyValueWriter
	batch       ethdb.Batch
	batchSize   int
	pendingSize int
	pendingOps  int
	batchWrites uint64
}

func newApplier(writer ethdb.KeyValueWriter, batchSize int) *applier {
	a := &applier{writer: writer, batchSize: batchSize}
	if a.batchSize <= 0 {
		a.batchSize = defaultBatchSize
	}
	if batcher, ok := writer.(ethdb.Batcher); ok {
		a.batch = batcher.NewBatchWithSize(a.batchSize)
	}
	return a
}

func (a *applier) put(key, value []byte) error {
	if a.batch == nil {
		return a.writer.Put(key, value)
	}
	if err := a.batch.Put(key, value); err != nil {
		return err
	}
	return a.account(len(key) + len(value))
}

func (a *applier) delete(key []byte) error {
	if a.batch == nil {
		return a.writer.Delete(key)
	}
	if err := a.batch.Delete(key); err != nil {
		return err
	}
	return a.account(len(key))
}

func (a *applier) account(size int) error {
	a.pendingOps++
	a.pendingSize += size
	if a.pendingSize >= a.batchSize {
		return a.flush()
	}
	return nil
}

func (a *applier) flush() error {
	if a.batch == nil || a.pendingOps == 0 {
		return nil
	}
	if err := a.batch.Write(); err != nil {
		return err
	}
	a.batchWrites++
	a.batch.Reset()
	a.pendingOps = 0
	a.pendingSize = 0
	return nil
}

func (a *applier) close() {
	if a.batch != nil {
		a.batch.Close()
	}
}
