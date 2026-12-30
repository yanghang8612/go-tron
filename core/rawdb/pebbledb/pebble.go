// Copyright 2023 The go-ethereum Authors
// This file is part of the go-ethereum library.
//
// The go-ethereum library is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// The go-ethereum library is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with the go-ethereum library. If not, see <http://www.gnu.org/licenses/>.

// Package pebbledb is a minimal fork of go-ethereum's ethdb/pebble package
// (v1.17.2) with one targeted deviation in New():
//
//   - MemTableSize is bumped from cache/(2*memTableNumber) (~32 MiB at cache=256 MiB)
//     to a configurable value (default 256 MiB) so the WAL/memtable absorbs more
//     write traffic before flushing to L0.
//   - TargetFileSize starts at 8 MiB instead of 2 MiB. Full-sync measurements
//     showed roughly 450 tiny SST outputs per 30 seconds with the inherited
//     target ramp, creating avoidable file-rotation and metadata work.
//   - LBaseMaxBytes is raised from Pebble's 64 MiB default to 1 GiB. On the
//     production LSM shape the smaller base kept every intermediate level at
//     its compaction limit and amplified sustained sync writes.
//   - L0 through L4 use no block compression by default; L5 and L6 stay
//     Zstd-compressed for chaindata so Pebble's dynamic base level (L4, ~80%
//     of chaindata compaction writes) avoids repeated Zstd encode/decode churn
//     while L5 preserves the 10x logical fanout into L6 on large 100+ GiB
//     databases. Append-only partitions such as history/ can raise
//     MinZstdLevel to 6 (L0-L5 uncompressed, L6 Zstd). Existing compressed
//     SSTables remain readable regardless of level policy.
//   - L0CompactionThreshold is relaxed above Pebble's upstream default of 4 (go-eth
//     hard-codes 2 to keep compaction debt low at the cost of more frequent L0
//     compactions). Under sync write load that choice pegs background compaction
//     CPU; relaxing it trades a little read amp for fewer compactions.
//   - L0StopWritesThreshold is explicitly set to 64 (Pebble default 12) so transient
//     L0 bursts don't stall the producer / sync writers.
//   - MaxConcurrentCompactions uses half of the quota-aware GOMAXPROCS budget
//     instead of the host-wide NumCPU count so sync retains foreground CPU.
//   - Additional compaction slots use Pebble's conservative L0-depth and debt
//     thresholds instead of activating the entire budget during routine debt.
//
// Everything else — async writes (pebble.NoSync),
// MemTableStopWritesThreshold=memTableNumber*2, the bloom filters, the metrics
// gatherer, and the public *Database surface — is
// copied verbatim from the upstream file. Diffing this file against
// $(go env GOPATH)/pkg/mod/github.com/ethereum/go-ethereum@<ver>/ethdb/pebble/pebble.go
// should produce a small, localized delta in New().
//
// Background: CPU profiles from Nile initial sync show Pebble compaction and
// SyncFileRange dominating wall time after account-KV read caching. The numbers
// above intentionally favor bulk-sync throughput on full-node class machines;
// small hosts can still override them through the CLI flags.
package pebbledb

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/bloom"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/metrics"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/pointread"
)

var pebbleLog = gtronlog.NewModule("db/pebble")

const (
	// minCache is the minimum amount of memory in megabytes to allocate to pebble
	// read and write caching, split half and half.
	minCache = 16

	// minHandles is the minimum number of files handles to allocate to the open
	// database files.
	minHandles = 16

	// metricsGatheringInterval specifies the interval to retrieve pebble database
	// compaction, io and pause stats to report to the user.
	metricsGatheringInterval = 3 * time.Second

	// degradationWarnInterval specifies how often warning should be printed if the
	// leveldb database cannot keep up with requested writes.
	degradationWarnInterval = time.Minute

	// Pebble retains batch buffers only up to 1 MiB, and its one generic pool can
	// still alternate between insufficient capacities below that threshold.
	// Blockbuffer flushes span both sides of 1 MiB, so keep a small, strictly
	// bounded set of power-of-two buffers for the meaningful size range here.
	pebbleBatchHeaderSize = 12
	minPooledBatchSize    = 64 << 10
	maxPooledBatchSize    = 32 << 20
	batchBuffersPerClass  = 2
	maxTargetFileSizeBase = int64(^uint64(0)>>1) >> 6

	// Keep the first compaction worker active as needed, but reserve the second
	// slot for substantial pressure. Values of 1 sublevel / 256 MiB made the
	// second worker effectively permanent on the sync node: profiles attributed
	// 13-25 CPU-seconds per 30-second window to compaction even though there were
	// no write stalls. A 1 GiB debt trigger still consumed 18% of CPU in observed
	// windows while debt oscillated around only 1-1.5 GiB. Keep L0's conservative
	// depth trigger, but let routine leveled debt reach 2 GiB before borrowing the
	// second worker from foreground sync. A 3 GiB live A/B reduced block
	// throughput by 12% while increasing compaction CPU/input by 23% and
	// disk/input by 14%, so deferring that worker further is counterproductive.
	l0CompactionConcurrency   = 10
	compactionDebtConcurrency = 2 << 30 // 2 GiB
)

var batchBufferPools = [...]chan []byte{
	make(chan []byte, batchBuffersPerClass), // 64 KiB
	make(chan []byte, batchBuffersPerClass), // 128 KiB
	make(chan []byte, batchBuffersPerClass), // 256 KiB
	make(chan []byte, batchBuffersPerClass), // 512 KiB
	make(chan []byte, batchBuffersPerClass), // 1 MiB
	make(chan []byte, batchBuffersPerClass), // 2 MiB
	make(chan []byte, batchBuffersPerClass), // 4 MiB
	make(chan []byte, batchBuffersPerClass), // 8 MiB
	make(chan []byte, batchBuffersPerClass), // 16 MiB
	make(chan []byte, batchBuffersPerClass), // 32 MiB
}

// exactPointComparer keeps Pebble's bytewise ordering and on-disk comparer
// identity while declaring the entire physical key as its prefix. Existing
// tables were already filtered by full keys when DefaultComparer.Split was
// nil; returning len(key) preserves that filter encoding and additionally
// enables reusable iterators to call SeekPrefixGE for exact lookups.
var exactPointComparer = func() *pebble.Comparer {
	comparer := *pebble.DefaultComparer
	comparer.Split = func(key []byte) int { return len(key) }
	return &comparer
}()

func batchBufferClass(size int) (int, int, bool) {
	if size < minPooledBatchSize || size > maxPooledBatchSize {
		return 0, 0, false
	}
	capacity := minPooledBatchSize
	class := 0
	for capacity < size {
		capacity <<= 1
		class++
	}
	return class, capacity, true
}

func borrowBatchBuffer(size int) ([]byte, int, bool) {
	class, capacity, ok := batchBufferClass(size)
	if !ok {
		return nil, 0, false
	}
	select {
	case data := <-batchBufferPools[class]:
		data = data[:pebbleBatchHeaderSize]
		clear(data)
		return data, class, true
	default:
		return make([]byte, pebbleBatchHeaderSize, capacity), class, true
	}
}

func returnBatchBuffer(data []byte, class int) {
	if data == nil || class < 0 || class >= len(batchBufferPools) {
		return
	}
	select {
	case batchBufferPools[class] <- data[:pebbleBatchHeaderSize]:
	default:
	}
}

func sameBatchBacking(data, pooled []byte) bool {
	return len(data) != 0 && len(pooled) != 0 && &data[0] == &pooled[0]
}

// Options bundles the tunables that this fork exposes beyond go-ethereum's
// (cache, handles) surface. Callers can leave fields at their zero value to
// pick the package defaults documented on each field.
type Options struct {
	// EnableL6Filter writes Bloom filters into new L6 tables. Reading them is
	// separately enabled for unbounded cursors (currently used by state prefetch).
	EnableL6Filter bool

	// MemTableSizeBytes controls the size of an individual memtable / write
	// buffer. Larger memtables produce fewer (but bigger) L0 SSTables, which
	// trades write-burst smoothing for higher per-flush cost. Default: 256 MiB.
	MemTableSizeBytes uint64

	// MemTableStopWritesThreshold caps the number of active/queued memtables
	// before Pebble stalls writes. Zero preserves the default (8 = 4 × 2).
	// Partitions with a small cache budget and larger memtables can lower this
	// so memtable arena reservations cannot starve the block cache under backlog.
	MemTableStopWritesThreshold int

	// MinZstdLevel is the lowest LSM level (0..6) that uses Zstd block
	// compression; levels below it use NoCompression. Zero preserves the
	// default (5: L0..L4 uncompressed, L5..L6 Zstd), avoiding dynamic base
	// level (L4) Zstd churn while preserving L5->L6 logical fanout on large
	// random-key state DBs. Append-only partitions (e.g. history/) may set 6.
	MinZstdLevel int

	// TargetFileSizeBytes is the target size of L0 SSTables. Each subsequent
	// level doubles the target. Default: 8 MiB.
	TargetFileSizeBytes int64

	// LBaseMaxBytes is the maximum size of Pebble's dynamically selected base
	// level. A larger base spreads the same bottom-level dataset across fuller
	// intermediate levels with a smaller effective level multiplier, reducing
	// leveled-compaction write amplification during sustained sync. Default:
	// 1 GiB. A live 2 GiB A/B expanded L5 from 7.4 to 9.0 GiB but grew estimated
	// debt from 3.5 to 10.4 GiB and saturated all four compaction slots, so the
	// apparently smaller level multiplier was counterproductive for this write
	// shape.
	LBaseMaxBytes int64

	// L0CompactionThreshold is the number of L0 sub-levels that triggers an L0
	// compaction. Default: 8. go-ethereum overrides this to 2 in order to cap
	// compaction debt; we trade that for fewer background compactions.
	L0CompactionThreshold int

	// L0CompactionFileThreshold is the compaction scheduling threshold for
	// non-compacting L0 files (it increases compaction priority rather than
	// enforcing a hard cap on L0 file count). Default: 128 (Pebble upstream
	// is 500). Non-overlapping sequential flushes otherwise accumulate hundreds
	// of L0 SSTs while keeping L0 read amplification low, overflowing
	// GetCursor's 64-table retention budget and thrashing table iterator
	// opens/evictions.
	L0CompactionFileThreshold int

	// L0StopWritesThreshold is the maximum L0 read amplification at which
	// Pebble starts stalling foreground writes. Read amplification is the
	// maximum number of overlapping L0 files at any point key. Default: 64
	// (Pebble upstream is 12).
	L0StopWritesThreshold int

	// DisableAutomaticCompactions is for offline maintenance only. Flushes and
	// explicit Compact calls remain enabled; this is not a disk-space limit.
	DisableAutomaticCompactions bool

	// MaxConcurrentCompactions overrides the quota-aware default when positive.
	// Offline maintenance should use 1. Zero preserves the normal default.
	MaxConcurrentCompactions int

	// ErrorIfNotExists refuses to create a new empty database when opening a
	// writable store (e.g. offline maintenance targeting an existing DB).
	ErrorIfNotExists bool

	// DiskSpaceRanges enables optional serial SST range estimates. Empty
	// disables the worker. Estimates use metadata/index blocks, not value
	// scans; there is no hard per-call IO/time bound. Read-only opens ignore
	// this option. Rawdb supplies a fixed schema-owned selection when enabled.
	DiskSpaceRanges []DiskSpaceRange
}

// DefaultOptions returns the tuning go-tron applies to its main chaindata DB
// (see go-tron's CPU-profile-driven retune of go-ethereum's Pebble defaults).
func DefaultOptions() Options {
	return Options{
		MemTableSizeBytes:         256 * 1024 * 1024,
		TargetFileSizeBytes:       8 * 1024 * 1024,
		LBaseMaxBytes:             1024 * 1024 * 1024,
		L0CompactionThreshold:     8,
		L0CompactionFileThreshold: 128,
		L0StopWritesThreshold:     64,
	}
}

const (
	defaultMinZstdLevel        = 5
	defaultZstdLevelBlockBytes = 16 << 10 // 16 KiB Zstd window for L5/L6 cold SSTables
)

func levelOptions(baseTarget int64) []pebble.LevelOptions {
	return levelOptionsWithMinZstdLevel(baseTarget, defaultMinZstdLevel)
}

func levelOptionsWithMinZstdLevel(baseTarget int64, minZstdLevel int) []pebble.LevelOptions {
	if minZstdLevel <= 0 {
		minZstdLevel = defaultMinZstdLevel
	}
	levels := make([]pebble.LevelOptions, 7)
	for i := range levels {
		levels[i].TargetFileSize = baseTarget << i
		levels[i].RecordBlockSizeProperty = true
		if i < minZstdLevel {
			levels[i].Compression = pebble.NoCompression
		} else {
			levels[i].Compression = pebble.ZstdCompression
			levels[i].BlockSize = defaultZstdLevelBlockBytes
			levels[i].IndexBlockSize = defaultZstdLevelBlockBytes
			if i == len(levels)-1 {
				levels[i].ZstdBetterCompression = true
			}
		}
		if i < len(levels)-1 {
			levels[i].FilterPolicy = bloom.FilterPolicy(10)
		}
	}
	return levels
}

// compactionConcurrency reserves roughly half of the Go execution budget for
// foreground block execution. runtime.NumCPU reports the host's visible CPU
// count and may substantially exceed a service/container quota; GOMAXPROCS is
// the quota-aware budget the scheduler can actually use. Letting Pebble start a
// compaction per host CPU oversubscribed the sync node (five concurrent jobs
// were observed on the deployment target) while commitment folding and
// signature recovery were already using the available cores.
func compactionConcurrency(procs int) int {
	if procs <= 1 {
		return 1
	}
	return (procs + 1) / 2
}

func maxConcurrentCompactions() int {
	return compactionConcurrency(runtime.GOMAXPROCS(0))
}

// Database is a persistent key-value store based on the pebble storage engine.
// Apart from basic data storage functionality it also supports batch writes and
// iterating over the keyspace in binary-alphabetical order.
type Database struct {
	fn        string     // filename for reporting
	db        *pebble.DB // Underlying pebble storage engine
	namespace string     // Namespace for metrics

	compTimeMeter          *metrics.Meter   // Meter for measuring the total time spent in database compaction
	compReadMeter          *metrics.Meter   // Meter for measuring the data read during compaction
	compWriteMeter         *metrics.Meter   // Meter for measuring the data written during compaction
	writeDelayNMeter       *metrics.Meter   // Meter for measuring the write delay number due to database compaction
	writeDelayMeter        *metrics.Meter   // Meter for measuring the write delay duration due to database compaction
	diskSizeGauge          *metrics.Gauge   // Gauge for tracking the size of all the levels in the database
	diskReadMeter          *metrics.Meter   // Meter for measuring the effective amount of data read
	diskWriteMeter         *metrics.Meter   // Meter for measuring the effective amount of data written
	memCompGauge           *metrics.Gauge   // Gauge for tracking the number of memory compaction
	level0CompGauge        *metrics.Gauge   // Gauge for tracking the number of table compaction in level0
	nonlevel0CompGauge     *metrics.Gauge   // Gauge for tracking the number of table compaction in non0 level
	seekCompGauge          *metrics.Gauge   // Gauge for tracking the number of table compaction caused by read opt
	manualMemAllocGauge    *metrics.Gauge   // Gauge for tracking amount of non-managed memory currently allocated
	liveMemTablesGauge     *metrics.Gauge   // Gauge for tracking the number of live memory tables
	zombieMemTablesGauge   *metrics.Gauge   // Gauge for tracking the number of zombie memory tables
	blockCacheHitGauge     *metrics.Gauge   // Gauge for tracking the number of total hit in the block cache
	blockCacheMissGauge    *metrics.Gauge   // Gauge for tracking the number of total miss in the block cache
	tableCacheHitGauge     *metrics.Gauge   // Gauge for tracking the number of total hit in the table cache
	tableCacheMissGauge    *metrics.Gauge   // Gauge for tracking the number of total miss in the table cache
	filterHitGauge         *metrics.Gauge   // Gauge for tracking the number of total hit in bloom filter
	filterMissGauge        *metrics.Gauge   // Gauge for tracking the number of total miss in bloom filter
	estimatedCompDebtGauge *metrics.Gauge   // Gauge for tracking the number of bytes that need to be compacted
	liveCompGauge          *metrics.Gauge   // Gauge for tracking the number of in-progress compactions
	liveCompSizeGauge      *metrics.Gauge   // Gauge for tracking the size of in-progress compactions
	liveIterGauge          *metrics.Gauge   // Gauge for tracking the number of live database iterators
	levelsGauge            []*metrics.Gauge // Gauge for tracking the number of tables in levels
	levelSizeGauge         []*metrics.Gauge // Gauges for tracking physical bytes in each level
	levelSublevelsGauge    []*metrics.Gauge // Gauges for tracking read amplification in each level
	levelCompReadGauge     []*metrics.Gauge // Gauges for cumulative compaction bytes read per level
	levelCompWriteGauge    []*metrics.Gauge // Gauges for cumulative compaction bytes written per level
	levelCompTablesGauge   []*metrics.Gauge // Gauges for cumulative compaction tables written per level
	levelFlushBytesGauge   []*metrics.Gauge // Gauges for cumulative flush bytes written per level
	levelFlushTablesGauge  []*metrics.Gauge // Gauges for cumulative flush tables written per level

	closeMu       sync.Mutex      // Serializes concurrent Close() calls across handle drain and quitLock shutdown
	quitLock      sync.RWMutex    // Mutex protecting the quit channel and the closed flag
	quitChan      chan chan error // Quit channel to stop the metrics collection before closing the database
	closed        bool            // keep track of whether we're Closed
	handleMu      sync.Mutex      // Protects handleClosed, activeHandles, and handleDone; never held across I/O
	handleClosed  bool            // Set by Close before draining active iterators, views, and snapshots
	activeHandles int             // Active long-lived handles (iterators, views, snapshots) awaiting Close/Release
	handleDone    chan struct{}   // Closed when handleClosed && activeHandles == 0

	log gtronlog.Module // Contextual module logger tracking the database name

	activeComp    int           // Current number of active compactions
	compStartTime time.Time     // The start time of the earliest currently-active compaction
	compTime      atomic.Int64  // Total time spent in compaction in ns
	level0Comp    atomic.Uint32 // Total number of level-zero compactions
	nonLevel0Comp atomic.Uint32 // Total number of non level-zero compactions

	writeStalled               atomic.Bool // Flag whether the write is stalled
	writeDelayMu               sync.Mutex  // Protects writeDelay*, writeStallWarned, and pending recovery log fields
	writeDelayStartTime        time.Time   // The start time of the latest write stall
	writeDelayReason           string      // The reason of the latest write stall
	writeStallWarned           bool        // Whether a stall warning was emitted for the current stall
	writeStallRecoveredPending bool        // Deferred recovery log emitted by meter() outside Pebble DB.mu
	writeStallRecoveredReason  string      // Reason captured at WriteStallEnd for deferred recovery log
	writeStallRecoveredElapsed time.Duration
	writeDelayCount            atomic.Int64 // Total number of write stall counts
	writeDelayTime             atomic.Int64 // Total time spent in write stalls

	writeOptions       *pebble.WriteOptions
	pressureThresholds storagePressureThresholds
	engineSpace        *engineSpaceMetrics
	diskSpace          *diskSpaceObserver
	compactionBounds   *compactionBoundsObserver
	maintenanceWork    *maintenanceWorkObserver
}

// pointReadView holds Database's lifecycle read lock across a short burst of
// point reads. Pebble DB.Get remains the lookup primitive, preserving its Bloom
// filter and point-lookup behaviour while avoiding one RWMutex reader-count
// increment/decrement per key.
type pointReadView struct {
	db     *Database
	closed atomic.Bool
}

// pointReadSnapshot pins one Pebble sequence number for a short sorted-read
// session. Holding a Phase-1 handle reference for its lifetime prevents
// Database.Close from invalidating the snapshot while a commitment fold runs.
type pointReadSnapshot struct {
	db       *Database
	snapshot *pebble.Snapshot
	closed   atomic.Bool

	// Commitment folds know their parallel reader count before opening the
	// durable snapshot. Reserve their cursor wrappers in one allocation and,
	// once the common prefix is known, pack all lower/upper bounds into one
	// immutable arena. NewCursor is called concurrently by fold workers, so the
	// small reservation index and first-prefix initialization are protected.
	cursorMu          sync.Mutex
	cursorCapacity    int
	reservedCursors   []pointReadCursor
	reservedBounds    []byte
	reservedPrefixLen int
	reservedReady     bool
	nextReserved      int
}

// keyValueSnapshot exposes one Pebble sequence through the generic ethdb read
// surface needed by archive state reconstruction. The snapshot owns the same
// database lifecycle read lease as pointReadSnapshot, so Database.Close cannot
// invalidate it while an RPC is still reading.
type keyValueSnapshot struct {
	mu       sync.RWMutex // excludes Close while acquiring a value or iterator
	db       *Database
	snapshot *pebble.Snapshot
	closed   atomic.Bool
}

func (s *keyValueSnapshot) IsPinnedKeyValueView() bool {
	return s != nil && !s.closed.Load() && s.snapshot != nil
}

type pointReadCursor struct {
	getCursor                              *pebble.GetCursor
	unbounded                              bool
	purpose                                pointread.CursorPurpose
	getSnapshot                            *pebble.Snapshot
	prefix                                 []byte
	keyScratch                             [64]byte
	getCalls, getHits, getErrors, getNanos uint64
	lastUnboundedError                     error
}

var _ pointread.Viewer = (*Database)(nil)
var _ pointread.View = (*pointReadView)(nil)
var _ pointread.Snapshotter = (*Database)(nil)
var _ pointread.CapacitySnapshotter = (*Database)(nil)
var _ pointread.Snapshot = (*pointReadSnapshot)(nil)
var _ pointread.Cursor = (*pointReadCursor)(nil)
var _ pointread.PrefixedHashCursor = (*pointReadCursor)(nil)
var _ pointread.KeyValueSnapshotter = (*Database)(nil)
var _ pointread.KeyValueSnapshot = (*keyValueSnapshot)(nil)
var _ pointread.PrefixSeeker = (*keyValueSnapshot)(nil)

// NewPointReadView acquires one handle lifecycle lease. Close must be called
// before Database.Close can complete; normal reads, writes, flushes and
// compactions remain concurrent and cannot deadlock with Close while active.
func (d *Database) NewPointReadView() (pointread.View, error) {
	if !d.acquireHandleRef() {
		return nil, pebble.ErrClosed
	}
	return &pointReadView{db: d}, nil
}

func (v *pointReadView) Get(key []byte, fn func(value []byte) error) (err error) {
	if v == nil || v.closed.Load() || v.db == nil {
		return pebble.ErrClosed
	}
	dat, closer, err := v.db.db.Get(key)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := closer.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	return fn(dat)
}

func (v *pointReadView) Close() error {
	if v == nil || !v.closed.CompareAndSwap(false, true) {
		return nil
	}
	db := v.db
	v.db = nil
	if db != nil {
		db.releaseHandleRef()
	}
	return nil
}

// NewPointReadSnapshot exposes Pebble's MVCC snapshot through the narrow
// optional pointread interface. Each independently owned commitment stream can
// reuse an iterator, or use lazy level-by-level Get when explicitly configured
// for an LSM with overlapping versions. Both read the same pinned sequence.
func (d *Database) NewPointReadSnapshot() (pointread.Snapshot, error) {
	return d.newPointReadSnapshot(0)
}

// NewPointReadSnapshotWithCapacity is NewPointReadSnapshot with a cursor-count
// hint. The returned snapshot has identical MVCC and lifecycle semantics.
func (d *Database) NewPointReadSnapshotWithCapacity(cursors int) (pointread.Snapshot, error) {
	return d.newPointReadSnapshot(cursors)
}

func (d *Database) newPointReadSnapshot(cursors int) (pointread.Snapshot, error) {
	if !d.acquireHandleRef() {
		return nil, pebble.ErrClosed
	}
	handedOff := false
	defer func() {
		if !handedOff {
			d.releaseHandleRef()
		}
	}()
	s := &pointReadSnapshot{db: d, snapshot: d.db.NewSnapshot()}
	if cursors > 0 {
		s.cursorCapacity = cursors
	}
	handedOff = true
	return s, nil
}

// NewKeyValueSnapshot pins one Pebble MVCC sequence for generic point and
// prefix reads. Archive queries combine this with a pinned blockbuffer layer
// topology so canonical imports can proceed without changing the query's head
// baseline.
func (d *Database) NewKeyValueSnapshot() (pointread.KeyValueSnapshot, error) {
	if !d.acquireHandleRef() {
		return nil, pebble.ErrClosed
	}
	handedOff := false
	defer func() {
		if !handedOff {
			d.releaseHandleRef()
		}
	}()
	s := &keyValueSnapshot{db: d, snapshot: d.db.NewSnapshot()}
	handedOff = true
	return s, nil
}

func (s *keyValueSnapshot) Has(key []byte) (bool, error) {
	if s == nil {
		return false, pebble.ErrClosed
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed.Load() || s.snapshot == nil {
		return false, pebble.ErrClosed
	}
	_, closer, err := s.snapshot.Get(key)
	if err == pebble.ErrNotFound {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if closer != nil {
		if err := closer.Close(); err != nil {
			return false, err
		}
	}
	return true, nil
}

// GetReturnsOwnedBytes reports that Get copies the engine value before releasing
// its closer, so consumers need not copy the caller-owned bytes a second time.
func (s *keyValueSnapshot) GetReturnsOwnedBytes() bool { return true }

// ConcurrentOwnedHistoryReads applies only to this immutable Pebble snapshot.
// Each Get copies its value and each NewIterator owns a separate engine iterator;
// users must join all reads before closing the snapshot.
func (s *keyValueSnapshot) ConcurrentOwnedHistoryReads() bool { return s.IsPinnedKeyValueView() }

func (s *keyValueSnapshot) IsKeyNotFound(err error) bool { return err == pebble.ErrNotFound }

func (s *keyValueSnapshot) GetWithPresence(key []byte) ([]byte, bool, error) {
	value, err := s.Get(key)
	if err == pebble.ErrNotFound {
		return nil, false, nil
	}
	return value, err == nil, err
}

func (s *keyValueSnapshot) Get(key []byte) ([]byte, error) {
	if s == nil {
		return nil, pebble.ErrClosed
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed.Load() || s.snapshot == nil {
		return nil, pebble.ErrClosed
	}
	value, closer, err := s.snapshot.Get(key)
	if err != nil {
		return nil, err
	}
	copied := append([]byte(nil), value...)
	if err := closer.Close(); err != nil {
		return nil, err
	}
	return copied, nil
}

func (s *keyValueSnapshot) NewIterator(prefix, start []byte) ethdb.Iterator {
	if s == nil {
		return &pebbleIterator{err: pebble.ErrClosed, released: true}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed.Load() || s.snapshot == nil || s.db == nil {
		return &pebbleIterator{err: pebble.ErrClosed, released: true}
	}
	return s.db.newIterator(s.snapshot, prefix, start)
}

func (s *keyValueSnapshot) SeekPrefix(prefix, start []byte) (key, value []byte, ok bool, err error) {
	it := s.NewIterator(prefix, start)
	if ok = it.Next(); ok {
		key = bytes.Clone(it.Key())
		value = bytes.Clone(it.Value())
	}
	it.Release()
	if err := it.Error(); err != nil {
		return nil, nil, false, err
	}
	return key, value, ok, nil
}

func (s *keyValueSnapshot) Close() error {
	if s == nil || !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := s.snapshot
	db := s.db
	if db != nil {
		defer db.releaseHandleRef()
	}
	if snap == nil {
		return nil
	}
	return snap.Close()
}

func (s *pointReadSnapshot) NewCursor(prefix []byte) (pointread.Cursor, error) {
	return s.NewCursorWithPurpose(prefix, pointread.CursorPurposeDefault)
}

func (s *pointReadSnapshot) NewCursorWithPurpose(prefix []byte, purpose pointread.CursorPurpose) (pointread.Cursor, error) {
	if s == nil || s.snapshot == nil {
		return nil, pebble.ErrClosed
	}
	cursor, lower, _ := s.reserveCursor(prefix)
	if cursor == nil {
		cursor = new(pointReadCursor)
		lower = append([]byte(nil), prefix...)
	}
	cursor.getSnapshot = s.snapshot
	cursor.prefix = lower
	cursor.unbounded = len(prefix) == 0
	cursor.purpose = purpose
	return cursor, nil
}

func (s *pointReadSnapshot) reserveCursor(prefix []byte) (cursor *pointReadCursor, lower, upper []byte) {
	s.cursorMu.Lock()
	defer s.cursorMu.Unlock()
	if s.nextReserved >= s.cursorCapacity {
		return nil, nil, nil
	}
	// A schema-partitioned wrapper pins both stores but may only open cursors
	// on one side. Keep the snapshot cut/lifecycle lease eager while allocating
	// cursor storage only when this particular snapshot actually needs it.
	if s.reservedCursors == nil {
		s.reservedCursors = make([]pointReadCursor, s.cursorCapacity)
	}
	if !s.reservedReady {
		s.reservedPrefixLen = len(prefix)
		s.reservedBounds = make([]byte, len(s.reservedCursors)*2*len(prefix))
		s.reservedReady = true
	} else if len(prefix) != s.reservedPrefixLen {
		// A capacity hint normally serves one commitment prefix. Preserve the
		// generic Snapshot contract for callers that mix prefix lengths.
		return nil, nil, nil
	}

	i := s.nextReserved
	s.nextReserved++
	stride := s.reservedPrefixLen
	lowerStart := i * 2 * stride
	upperStart := lowerStart + stride
	lower = s.reservedBounds[lowerStart : lowerStart+stride]
	copy(lower, prefix)
	upperStorage := s.reservedBounds[upperStart : upperStart : upperStart+stride]
	upper = upperBoundInto(upperStorage, lower)
	return &s.reservedCursors[i], lower, upper
}

func (s *pointReadSnapshot) Close() error {
	if s == nil || !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	snap := s.snapshot
	db := s.db
	s.snapshot = nil
	s.reservedCursors = nil
	s.reservedBounds = nil
	s.db = nil
	if db != nil {
		defer db.releaseHandleRef()
	}
	if snap == nil {
		return nil
	}
	return snap.Close()
}

func (c *pointReadCursor) View(key []byte, fn func(value []byte) error) (bool, error) {
	if c == nil || c.getSnapshot == nil {
		return false, pebble.ErrClosed
	}
	if c.unbounded {
		// Preserve retry contract through a fresh Get cursor at the same
		// snapshot sequence after an engine failure.
		c.lastUnboundedError = nil
	}
	return c.viewGet(key, fn)
}

func (c *pointReadCursor) GetPrefixedHash8(prefix []byte, hash [32]byte) (val [8]byte, valLen int, found bool, err error) {
	if c == nil || c.getSnapshot == nil {
		return val, 0, false, pebble.ErrClosed
	}
	var key []byte
	need := len(prefix) + len(hash)
	if need <= len(c.keyScratch) {
		n := copy(c.keyScratch[:], prefix)
		copy(c.keyScratch[n:], hash[:])
		key = c.keyScratch[:need]
	} else {
		key = make([]byte, need)
		n := copy(key, prefix)
		copy(key[n:], hash[:])
	}
	if c.unbounded {
		c.lastUnboundedError = nil
	}
	return c.getInto8(key)
}

func (c *pointReadCursor) Close() error {
	if c == nil || c.getSnapshot == nil {
		return nil
	}
	err := c.closeGetCursor()
	if err != nil {
		c.getErrors++
	}
	if c.unbounded {
		err = errors.Join(c.lastUnboundedError, err)
		statePrefetchPointGetMetrics.observe(c)
	} else if c.purpose == pointread.CursorPurposeTxIndex {
		txIndexPointGetMetrics.observe(c)
	} else {
		commitmentPointGetMetrics.observe(c)
	}
	c.getCursor = nil
	c.getSnapshot = nil
	c.prefix = nil
	c.purpose = pointread.CursorPurposeDefault
	c.lastUnboundedError = nil
	return err
}

func (d *Database) onCompactionBegin(info pebble.CompactionInfo) {
	if d.activeComp == 0 {
		d.compStartTime = time.Now()
	}
	l0 := info.Input[0]
	if l0.Level == 0 {
		d.level0Comp.Add(1)
	} else {
		d.nonLevel0Comp.Add(1)
	}
	d.activeComp++
	d.maintenanceWork.compactionBegin(info)
}

func (d *Database) onCompactionEnd(info pebble.CompactionInfo) {
	if d.activeComp == 1 {
		d.compTime.Add(int64(time.Since(d.compStartTime)))
	} else if d.activeComp == 0 {
		panic("should not happen")
	}
	d.activeComp--
	d.maintenanceWork.end(info.JobID, false, info.Err)
	d.compactionBounds.observe(info)
}

func (d *Database) onWriteStallBegin(b pebble.WriteStallBeginInfo) {
	now := time.Now()
	// Take just the first word of the reason. These are two potential
	// reasons for the write stall:
	// - memtable count limit reached
	// - L0 file count limit exceeded
	reason := b.Reason
	if i := strings.IndexByte(reason, ' '); i != -1 {
		reason = reason[:i]
	}

	d.writeDelayMu.Lock()
	d.writeDelayStartTime = now
	if reason == "L0" || reason == "memtable" {
		d.writeDelayReason = reason
	} else if reason != "" {
		d.writeDelayReason = reason
	} else {
		d.writeDelayReason = "unknown"
	}
	d.writeDelayMu.Unlock()

	d.writeDelayCount.Add(1)
	d.writeStalled.Store(true)
	if reason == "L0" || reason == "memtable" {
		metrics.GetOrRegisterGauge(d.namespace+"stall/count/"+reason, nil).Inc(1)
	}
}

func (d *Database) onWriteStallEnd() {
	d.writeDelayMu.Lock()
	start := d.writeDelayStartTime
	reason := d.writeDelayReason
	d.writeDelayStartTime = time.Time{}
	d.writeDelayReason = ""
	var elapsed time.Duration
	if !start.IsZero() {
		elapsed = time.Since(start)
	}
	// Never log synchronously inside WriteStallEnd: Pebble invokes this callback
	// while holding DB.mu and commitPipeline.mu, so sink I/O under disk saturation
	// would extend the write stall for every writer. Queue the recovery record
	// for the 3s meter goroutine instead.
	if d.writeStallWarned {
		d.writeStallWarned = false
		if reason == "" {
			reason = "unknown"
		}
		d.writeStallRecoveredPending = true
		d.writeStallRecoveredReason = reason
		d.writeStallRecoveredElapsed = elapsed
	}
	d.writeDelayMu.Unlock()

	if !start.IsZero() {
		d.writeDelayTime.Add(int64(elapsed))
		if reason == "L0" || reason == "memtable" {
			metrics.GetOrRegisterResettingTimer(d.namespace+"stall/time/"+reason, nil).Update(elapsed)
		}
	}
	d.writeStalled.Store(false)
}

func (d *Database) emitWriteStallLogs(now time.Time, l0Sublevels int32, estimatedDebt uint64, lastReport *time.Time, sameDelayCount bool) {
	// 1. Drain any pending recovery log captured when WriteStallEnd ran under DB.mu.
	d.writeDelayMu.Lock()
	recovered := d.writeStallRecoveredPending
	recoveredReason := d.writeStallRecoveredReason
	recoveredElapsed := d.writeStallRecoveredElapsed
	d.writeStallRecoveredPending = false
	d.writeStallRecoveredReason = ""
	d.writeStallRecoveredElapsed = 0
	d.writeDelayMu.Unlock()

	if recovered {
		d.log.Info("Write stall recovered",
			"reason", recoveredReason,
			"stalledFor", gtronlog.Duration(recoveredElapsed))
	}

	// 2. Emit active stall warning if writing is still stalled and start time is
	// still live under writeDelayMu (preventing false "unknown" warnings when
	// WriteStallEnd raced between writeStalled.Load and acquiring writeDelayMu).
	if !d.writeStalled.Load() || !sameDelayCount || !now.After(lastReport.Add(degradationWarnInterval)) {
		return
	}
	d.writeDelayMu.Lock()
	stallStart := d.writeDelayStartTime
	stallReason := d.writeDelayReason
	if stallStart.IsZero() {
		d.writeDelayMu.Unlock()
		return
	}
	d.writeStallWarned = true
	d.writeDelayMu.Unlock()

	if stallReason == "" {
		stallReason = "unknown"
	}
	d.log.Warn("Write stall active",
		"reason", stallReason,
		"l0", l0Sublevels,
		"debt", gtronlog.Bytes(estimatedDebt),
		"stalledFor", gtronlog.Duration(now.Sub(stallStart)))
	*lastReport = now
}

// panicLogger is just a noop logger to disable Pebble's internal logger.
//
// TODO(karalabe): Remove when Pebble sets this as the default.
type panicLogger struct{}

func (l panicLogger) Infof(format string, args ...interface{}) {
}

func (l panicLogger) Errorf(format string, args ...interface{}) {
}

func (l panicLogger) Fatalf(format string, args ...interface{}) {
	panic(fmt.Errorf("fatal: "+format, args...))
}

// New returns a wrapped pebble DB object. The namespace is the prefix that the
// metrics reporting should use for surfacing internal stats. tune carries the
// go-tron-specific deviations from go-ethereum's upstream defaults; pass
// DefaultOptions() unless you know why you're picking different values.
func New(file string, cache int, handles int, namespace string, readonly bool, tune Options) (*Database, error) {
	if readonly {
		tune.DiskSpaceRanges = nil
	}
	spaceRanges, err := copyDiskSpaceRanges(tune.DiskSpaceRanges)
	if err != nil {
		return nil, err
	}
	if tune.MaxConcurrentCompactions < 0 {
		return nil, fmt.Errorf("invalid max concurrent compactions %d", tune.MaxConcurrentCompactions)
	}
	// Ensure we have some minimal caching and file guarantees
	if cache < minCache {
		cache = minCache
	}
	if handles < minHandles {
		handles = minHandles
	}
	// Backfill tunables with package defaults so callers that left a field
	// at zero get the documented behavior instead of a hard error from Pebble.
	defaults := DefaultOptions()
	if tune.MemTableSizeBytes == 0 {
		tune.MemTableSizeBytes = defaults.MemTableSizeBytes
	}
	if tune.TargetFileSizeBytes == 0 {
		tune.TargetFileSizeBytes = defaults.TargetFileSizeBytes
	}
	if tune.TargetFileSizeBytes < 0 || tune.TargetFileSizeBytes > maxTargetFileSizeBase {
		return nil, fmt.Errorf("invalid target file size %d", tune.TargetFileSizeBytes)
	}
	if tune.LBaseMaxBytes == 0 {
		tune.LBaseMaxBytes = defaults.LBaseMaxBytes
	}
	if tune.LBaseMaxBytes < 0 {
		return nil, fmt.Errorf("invalid lbase max size %d", tune.LBaseMaxBytes)
	}
	if tune.L0CompactionThreshold == 0 {
		tune.L0CompactionThreshold = defaults.L0CompactionThreshold
	}
	if tune.L0CompactionFileThreshold == 0 {
		tune.L0CompactionFileThreshold = defaults.L0CompactionFileThreshold
	}
	if tune.L0CompactionFileThreshold < 0 {
		return nil, fmt.Errorf("invalid l0 compaction file threshold %d", tune.L0CompactionFileThreshold)
	}
	if tune.L0StopWritesThreshold == 0 {
		tune.L0StopWritesThreshold = defaults.L0StopWritesThreshold
	}
	dbName := filepath.Base(file)
	if dbName == "" || dbName == "." || dbName == string(filepath.Separator) {
		dbName = file
	}
	logger := pebbleLog.With("db", dbName)
	openFields := []any{
		"cache", gtronlog.Bytes(uint64(cache) * 1024 * 1024),
		"handles", handles,
		"memtable", gtronlog.Bytes(uint64(tune.MemTableSizeBytes)),
		"targetFile", gtronlog.Bytes(uint64(tune.TargetFileSizeBytes)),
		"lbaseMax", gtronlog.Bytes(uint64(tune.LBaseMaxBytes)),
		"l0Compact", tune.L0CompactionThreshold,
		"l0CompactFiles", tune.L0CompactionFileThreshold,
		"l0Stop", tune.L0StopWritesThreshold,
		"pointRead", "snapshot-get",
	}
	logger.Info("Database opened", openFields...)

	// The max memtable size is limited by the uint32 offsets stored in
	// internal/arenaskl.node, DeferredBatchOp, and flushableBatchEntry.
	//
	// - MaxUint32 on 64-bit platforms;
	// - MaxInt on 32-bit platforms.
	//
	// It is used when slices are limited to Uint32 on 64-bit platforms (the
	// length limit for slices is naturally MaxInt on 32-bit platforms).
	//
	// Taken from https://github.com/cockroachdb/pebble/blob/master/internal/constants/constants.go
	maxMemTableSize := uint64((1<<31)<<(^uint(0)>>63) - 1)

	// Four memory tables are configured. The size of an individual memtable is
	// taken from the caller (go-tron deviation) rather than derived from the
	// cache. Arena reservations still reduce the read-cache target. Having
	// multiple smaller memtables with bounded per-table sizes lets writes flush
	// more smoothly and limits write stalls under heavy compaction.
	memTableNumber := 4
	memTableSize := tune.MemTableSizeBytes

	// The memory table size is currently capped at maxMemTableSize-1 due to a
	// known bug in the pebble where maxMemTableSize is not recognized as a
	// valid size.
	//
	// TODO use the maxMemTableSize as the maximum table size once the issue
	// in pebble is fixed.
	if memTableSize >= maxMemTableSize {
		memTableSize = maxMemTableSize - 1
	}
	db := &Database{
		fn:               file,
		log:              logger,
		quitChan:         make(chan chan error),
		namespace:        namespace,
		compactionBounds: newCompactionBoundsObserver(namespace, spaceRanges),
		maintenanceWork:  newMaintenanceWorkObserver(namespace),

		// Use asynchronous write mode by default. Otherwise, the overhead of frequent fsync
		// operations can be significant, especially on platforms with slow fsync performance
		// (e.g., macOS) or less capable SSDs.
		//
		// Note that enabling async writes means recent data may be lost in the event of an
		// application-level panic (writes will also be lost on a machine-level failure,
		// of course). Geth is expected to handle recovery from an unclean shutdown.
		writeOptions: pebble.NoSync,
	}
	memTableStopWritesThreshold := memTableNumber * 2
	if tune.MemTableStopWritesThreshold > 0 {
		memTableStopWritesThreshold = tune.MemTableStopWritesThreshold
	}
	// pebble.Open takes its own reference on Cache and releases it in DB.Close.
	// Release the creator reference once Open returns (on both success and error)
	// so closing the DB frees all shard allocations.
	blockCache := pebble.NewCache(int64(cache) << 20)
	defer blockCache.Unref()

	opt := &pebble.Options{
		Comparer: exactPointComparer,
		FS:       newPhysicalReadFS(vfs.Default, namespace),
		// The caller sets the total Pebble cache budget. Memtable arena sizes
		// are configured separately, but Pebble reserves their bytes (and
		// flushable batches) against this budget; recycled memtables retain
		// reservations. These reduce the actual block cache target. Configured
		// capacity is not a dedicated read-only budget.
		Cache:        blockCache,
		MaxOpenFiles: handles,

		// The size of memory table(as well as the write buffer).
		// Note, there may have more than two memory tables in the system.
		MemTableSize: memTableSize,

		// MemTableStopWritesThreshold places a hard limit on the number
		// of the existent MemTables(including the frozen one).
		//
		// Note, this must be the number of tables not the size of all memtables
		// according to https://github.com/cockroachdb/pebble/blob/master/options.go#L738-L742
		// and to https://github.com/cockroachdb/pebble/blob/master/db.go#L1892-L1903.
		//
		// MemTableStopWritesThreshold defaults to twice the maximum number of
		// allowed memtables to accommodate temporary spikes, unless overridden.
		MemTableStopWritesThreshold: memTableStopWritesThreshold,
		LBaseMaxBytes:               tune.LBaseMaxBytes,

		// Scale against the scheduler's quota-aware CPU budget while reserving
		// capacity for foreground sync. Flush jobs may temporarily add one more
		// background task; automatic compactions remain bounded here.
		MaxConcurrentCompactions: maxConcurrentCompactions,

		// Per-level options. Options for at least one level must be specified. The
		// options for the last level are used for all subsequent levels.
		// Full-sync state writes benefit from fewer, larger SSTables. Bloom
		// filters remain enabled through L5. L6 filters are a separate writer
		// option for the state-prefetch reader; ordinary Get ignores them.
		Levels:           levelOptionsWithMinZstdLevel(tune.TargetFileSizeBytes, tune.MinZstdLevel),
		ReadOnly:         readonly,
		ErrorIfNotExists: readonly || tune.ErrorIfNotExists,
		EventListener: &pebble.EventListener{
			CompactionBegin: db.onCompactionBegin,
			CompactionEnd:   db.onCompactionEnd,
			FlushBegin:      func(info pebble.FlushInfo) { db.maintenanceWork.begin(info.JobID, true, info.InputBytes) },
			FlushEnd:        func(info pebble.FlushInfo) { db.maintenanceWork.end(info.JobID, true, info.Err) },
			TableCreated:    db.maintenanceWork.tableCreated,
			WriteStallBegin: db.onWriteStallBegin,
			WriteStallEnd:   db.onWriteStallEnd,
		},
		Logger: panicLogger{}, // TODO(karalabe): Delete when this is upstreamed in Pebble

		// Pebble is configured to use asynchronous write mode, meaning write operations
		// return as soon as the data is cached in memory, without waiting for the WAL
		// to be written. This mode offers better write performance but risks losing
		// recent writes if the application crashes or a power failure/system crash occurs.
		//
		// By setting the WALBytesPerSync, the cached WAL writes will be periodically
		// flushed at the background if the accumulated size exceeds this threshold.
		WALBytesPerSync: 5 * ethdb.IdealBatchSize,

		// L0CompactionThreshold specifies the number of L0 read-amplification
		// necessary to trigger an L0 compaction. It essentially refers to the
		// number of sub-levels at the L0. For each sub-level, it contains several
		// L0 files which are non-overlapping with each other, typically produced
		// by a single memory-table flush.
		//
		// go-tron deviation: go-ethereum hard-codes this to 2 (aggressive
		// compaction debt budget at the cost of more frequent L0 compactions).
		// Under sustained sync write load that pegs background compaction CPU;
		// we let the caller pick, defaulting to Pebble upstream's 4.
		L0CompactionThreshold: tune.L0CompactionThreshold,

		// go-tron deviation: lower the L0 file-count compaction trigger from
		// Pebble's default of 500 to keep non-overlapping L0 flushes bounded near
		// GetCursor's table retention cap.
		L0CompactionFileThreshold: tune.L0CompactionFileThreshold,

		// go-tron deviation: explicitly raise the write-stall trigger above
		// Pebble's default of 12 so that transient L0 bursts don't throttle
		// foreground writers when MaxConcurrentCompactions can drain them.
		L0StopWritesThreshold: tune.L0StopWritesThreshold,
	}
	// Disable seek compaction explicitly. Check https://github.com/ethereum/go-ethereum/pull/20130
	// for more details.
	opt.Experimental.ReadSamplingMultiplier = -1

	// The maximum concurrency is still capped by MaxConcurrentCompactions. Keep
	// routine debt on one worker so foreground commitment reads and block
	// execution retain CPU and disk bandwidth; scale to the second worker when
	// either L0 read amplification or total debt becomes substantial.
	opt.Experimental.L0CompactionConcurrency = l0CompactionConcurrency
	opt.Experimental.CompactionDebtConcurrency = compactionDebtConcurrency
	if tune.EnableL6Filter {
		opt.Levels[6].FilterPolicy = bloom.FilterPolicy(10)
	}
	opt.DisableAutomaticCompactions = tune.DisableAutomaticCompactions
	if tune.MaxConcurrentCompactions > 0 {
		opt.MaxConcurrentCompactions = func() int { return tune.MaxConcurrentCompactions }
	}

	if opt.ErrorIfNotExists {
		if info, statErr := os.Stat(file); statErr != nil {
			return nil, statErr
		} else if !info.IsDir() {
			return nil, fmt.Errorf("pebbledb: %q is not a directory", file)
		}
	}

	// Open the db and recover any potential corruptions
	innerDB, err := db.maintenanceWork.observeOpen(func() (*pebble.DB, error) {
		return pebble.Open(file, opt)
	})
	if err != nil {
		return nil, err
	}
	db.db = innerDB
	db.pressureThresholds = storagePressureThresholds{
		l0Compaction: opt.L0CompactionThreshold,
		l0StopWrites: opt.L0StopWritesThreshold,
		memTableSize: opt.MemTableSize,
		memTableStop: opt.MemTableStopWritesThreshold,
	}

	db.compTimeMeter = metrics.GetOrRegisterMeter(namespace+"compact/time", nil)
	db.compReadMeter = metrics.GetOrRegisterMeter(namespace+"compact/input", nil)
	db.compWriteMeter = metrics.GetOrRegisterMeter(namespace+"compact/output", nil)
	db.diskSizeGauge = metrics.GetOrRegisterGauge(namespace+"disk/size", nil)
	db.diskReadMeter = metrics.GetOrRegisterMeter(namespace+"disk/read", nil)
	db.diskWriteMeter = metrics.GetOrRegisterMeter(namespace+"disk/write", nil)
	db.writeDelayMeter = metrics.GetOrRegisterMeter(namespace+"compact/writedelay/duration", nil)
	db.writeDelayNMeter = metrics.GetOrRegisterMeter(namespace+"compact/writedelay/counter", nil)
	db.memCompGauge = metrics.GetOrRegisterGauge(namespace+"compact/memory", nil)
	db.level0CompGauge = metrics.GetOrRegisterGauge(namespace+"compact/level0", nil)
	db.nonlevel0CompGauge = metrics.GetOrRegisterGauge(namespace+"compact/nonlevel0", nil)
	db.seekCompGauge = metrics.GetOrRegisterGauge(namespace+"compact/seek", nil)
	db.manualMemAllocGauge = metrics.GetOrRegisterGauge(namespace+"memory/manualalloc", nil)
	db.liveMemTablesGauge = metrics.GetOrRegisterGauge(namespace+"table/live", nil)
	db.zombieMemTablesGauge = metrics.GetOrRegisterGauge(namespace+"table/zombie", nil)
	db.blockCacheHitGauge = metrics.GetOrRegisterGauge(namespace+"cache/block/hit", nil)
	db.blockCacheMissGauge = metrics.GetOrRegisterGauge(namespace+"cache/block/miss", nil)
	db.tableCacheHitGauge = metrics.GetOrRegisterGauge(namespace+"cache/table/hit", nil)
	db.tableCacheMissGauge = metrics.GetOrRegisterGauge(namespace+"cache/table/miss", nil)
	db.filterHitGauge = metrics.GetOrRegisterGauge(namespace+"filter/hit", nil)
	db.filterMissGauge = metrics.GetOrRegisterGauge(namespace+"filter/miss", nil)
	db.estimatedCompDebtGauge = metrics.GetOrRegisterGauge(namespace+"compact/estimateDebt", nil)
	db.liveCompGauge = metrics.GetOrRegisterGauge(namespace+"compact/live/count", nil)
	db.liveCompSizeGauge = metrics.GetOrRegisterGauge(namespace+"compact/live/size", nil)
	db.liveIterGauge = metrics.GetOrRegisterGauge(namespace+"iter/count", nil)
	if acquireSpaceMetrics(db) {
		db.engineSpace = newEngineSpaceMetrics(namespace)
		// New creates a distinct cache for this DB. The namespace lease ensures
		// auxiliary opens cannot publish another cache's capacity here.
		db.engineSpace.blockCacheCapacityBytes.Update(opt.Cache.MaxSize())
		db.diskSpace = newDiskSpaceObserver(namespace, spaceRanges, db.db.EstimateDiskUsage)
		db.diskSpace.start()
	}

	// Start up the metrics gathering and return
	go db.meter(metricsGatheringInterval, namespace)
	return db, nil
}

// Close stops the metrics collection, flushes any pending data to disk and closes
// all io accesses to the underlying key-value store.
func (d *Database) Close() error {
	d.closeMu.Lock()
	defer d.closeMu.Unlock()

	// Phase 1: block new long-lived handles (iterators, views, snapshots) and
	// wait for active handles to Close()/Release() BEFORE taking quitLock.Lock().
	// Draining handles outside quitLock prevents writer-preferring RWMutex
	// self-deadlocks when an active iterator or snapshot owner performs Get,
	// Put, Stat, SyncKeyValue, or batch.Write while Close() is waiting.
	d.handleMu.Lock()
	if d.handleClosed {
		d.handleMu.Unlock()
		return nil
	}
	d.handleClosed = true
	var handleWait chan struct{}
	if d.activeHandles > 0 {
		handleWait = make(chan struct{})
		d.handleDone = handleWait
	}
	d.handleMu.Unlock()
	if handleWait != nil {
		<-handleWait
	}

	// Phase 2: drain all remaining short-lived DB operations before closing the
	// underlying Pebble DB.
	d.quitLock.Lock()
	defer d.quitLock.Unlock()
	// Allow double closing, simplifies things
	if d.closed {
		return nil
	}
	d.closed = true
	if d.diskSpace != nil {
		d.diskSpace.stop()
	}
	if d.quitChan != nil {
		errc := make(chan error)
		d.quitChan <- errc
		if err := <-errc; err != nil {
			d.log.Error("Metrics collection failed", "err", err)
		}
		d.quitChan = nil
	}
	err := d.db.Close()
	d.maintenanceWork.publish(nil, true)
	releaseSpaceMetrics(d)
	return err
}

func (d *Database) acquireHandleRef() bool {
	d.handleMu.Lock()
	if d.handleClosed {
		d.handleMu.Unlock()
		return false
	}
	d.activeHandles++
	d.handleMu.Unlock()
	return true
}

func (d *Database) releaseHandleRef() {
	d.handleMu.Lock()
	d.activeHandles--
	if d.handleClosed && d.activeHandles == 0 && d.handleDone != nil {
		close(d.handleDone)
		d.handleDone = nil
	}
	d.handleMu.Unlock()
}

// Has retrieves if a key is present in the key-value store.
func (d *Database) Has(key []byte) (bool, error) {
	d.quitLock.RLock()
	defer d.quitLock.RUnlock()
	if d.closed {
		return false, pebble.ErrClosed
	}
	_, closer, err := d.db.Get(key)
	if err == pebble.ErrNotFound {
		return false, nil
	} else if err != nil {
		return false, err
	}
	if err = closer.Close(); err != nil {
		return false, err
	}
	return true, nil
}

// Get retrieves the given key if it's present in the key-value store.
func (d *Database) Get(key []byte) ([]byte, error) {
	d.quitLock.RLock()
	defer d.quitLock.RUnlock()
	if d.closed {
		return nil, pebble.ErrClosed
	}
	dat, closer, err := d.db.Get(key)
	if err != nil {
		return nil, err
	}
	ret := make([]byte, len(dat))
	copy(ret, dat)
	if err = closer.Close(); err != nil {
		return nil, err
	}
	return ret, nil
}

// GetWithPresence retrieves a key and its presence in one Pebble point read.
// Keeping the two results coupled avoids a Has/Get time-of-check/time-of-use
// race when another goroutine deletes or inserts the key between calls.
func (d *Database) GetWithPresence(key []byte) ([]byte, bool, error) {
	d.quitLock.RLock()
	defer d.quitLock.RUnlock()
	if d.closed {
		return nil, false, pebble.ErrClosed
	}
	dat, closer, err := d.db.Get(key)
	if err == pebble.ErrNotFound {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	ret := make([]byte, len(dat))
	copy(ret, dat)
	if err = closer.Close(); err != nil {
		return nil, false, err
	}
	return ret, true, nil
}

var prefixedHashKeyBufPool = sync.Pool{
	New: func() any {
		return new([64]byte)
	},
}

// GetPrefixedHash8 retrieves a (prefix || hash) row into a fixed 8-byte value
// without allocating a heap key buffer or copying the value into a new slice.
func (d *Database) GetPrefixedHash8(prefix []byte, hash [32]byte) (val [8]byte, valLen int, found bool, err error) {
	d.quitLock.RLock()
	defer d.quitLock.RUnlock()
	if d.closed {
		return val, 0, false, pebble.ErrClosed
	}
	var key []byte
	need := len(prefix) + len(hash)
	if need <= 64 {
		pooled := prefixedHashKeyBufPool.Get().(*[64]byte)
		defer prefixedHashKeyBufPool.Put(pooled)
		n := copy(pooled[:], prefix)
		copy(pooled[n:], hash[:])
		key = pooled[:need]
	} else {
		key = make([]byte, need)
		n := copy(key, prefix)
		copy(key[n:], hash[:])
	}
	dat, closer, getErr := d.db.Get(key)
	if getErr == pebble.ErrNotFound {
		return val, 0, false, nil
	}
	if getErr != nil {
		return val, 0, false, getErr
	}
	valLen = len(dat)
	if valLen == len(val) {
		copy(val[:], dat)
	}
	if closeErr := closer.Close(); closeErr != nil {
		return val, 0, false, closeErr
	}
	return val, valLen, true, nil
}

// View invokes fn with the Pebble-owned value for key while its closer remains
// open. fn must consume or copy value synchronously and must not retain or
// mutate it. Blockbuffer uses this optional capability to copy a durable-base
// miss directly into its immutable read cache instead of paying for the
// intermediate defensive copy required by Get.
//
// Holding a Phase-1 handle reference instead of quitLock.RLock prevents
// writer-preferring RWMutex deadlocks if fn invokes Stat/SyncKeyValue/Get while
// Database.Close is waiting.
func (d *Database) View(key []byte, fn func([]byte) error) (err error) {
	if !d.acquireHandleRef() {
		return pebble.ErrClosed
	}
	defer d.releaseHandleRef()
	dat, closer, err := d.db.Get(key)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := closer.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	return fn(dat)
}

// IsKeyNotFound exposes Pebble's native absence sentinel to generic caching
// wrappers without making those packages import Pebble directly.
func (d *Database) IsKeyNotFound(err error) bool {
	return err == pebble.ErrNotFound
}

// Put inserts the given value into the key-value store.
func (d *Database) Put(key []byte, value []byte) error {
	d.quitLock.RLock()
	defer d.quitLock.RUnlock()
	if d.closed {
		return pebble.ErrClosed
	}
	return d.db.Set(key, value, d.writeOptions)
}

// Delete removes the key from the key-value store.
func (d *Database) Delete(key []byte) error {
	d.quitLock.RLock()
	defer d.quitLock.RUnlock()
	if d.closed {
		return pebble.ErrClosed
	}
	return d.db.Delete(key, d.writeOptions)
}

// openEndedUpperBoundLocked returns an exclusive upper bound larger than all
// existing keys in d.db and >= ethdb.MaximumKey. Callers must hold quitLock.
func (d *Database) openEndedUpperBoundLocked(start []byte) ([]byte, error) {
	bound := ethdb.MaximumKey
	if len(start) >= len(bound) && bytes.Compare(start, bound) >= 0 {
		ext := make([]byte, len(start)+1)
		for i := range ext {
			ext[i] = 0xff
		}
		bound = ext
	}
	iter, err := d.db.NewIter(nil)
	if err != nil {
		return nil, err
	}
	if iter.Last() && bytes.Compare(iter.Key(), bound) >= 0 {
		bound = append(append([]byte(nil), iter.Key()...), 0x00)
	}
	if err := errors.Join(iter.Error(), iter.Close()); err != nil {
		return nil, err
	}
	return bound, nil
}

// DeleteRange deletes all of the keys (and values) in the range [start,end)
// (inclusive on start, exclusive on end).
func (d *Database) DeleteRange(start, end []byte) error {
	d.quitLock.RLock()
	defer d.quitLock.RUnlock()

	if d.closed {
		return pebble.ErrClosed
	}
	if end == nil {
		var err error
		end, err = d.openEndedUpperBoundLocked(start)
		if err != nil {
			return err
		}
		if bytes.Compare(start, end) >= 0 {
			return nil
		}
	}
	return d.db.DeleteRange(start, end, d.writeOptions)
}

// NewBatch creates a write-only key-value store that buffers changes to its host
// database until a final write is called.
func (d *Database) NewBatch() ethdb.Batch {
	return &batch{
		b:  d.db.NewBatch(),
		db: d,
	}
}

// NewBatchWithSize creates a write-only database batch with pre-allocated buffer.
func (d *Database) NewBatchWithSize(size int) ethdb.Batch {
	if data, class, ok := borrowBatchBuffer(size); ok {
		pb := d.db.NewBatch()
		// Save Pebble's own <=1 MiB retained buffer before SetRepr replaces it.
		// Restoring it before Close keeps Pebble's batch pool warm for the much
		// more frequent small metadata batches.
		pebbleData := pb.Repr()
		if err := pb.SetRepr(data); err != nil {
			pb.Reset()
			clear(pebbleData[:pebbleBatchHeaderSize])
			if restoreErr := pb.SetRepr(pebbleData[:pebbleBatchHeaderSize]); restoreErr != nil {
				panic(fmt.Sprintf("pebbledb: restore native batch after initialization error: %v", restoreErr))
			}
			pb.Close()
			returnBatchBuffer(data, class)
			panic(fmt.Sprintf("pebbledb: initialize pooled batch: %v", err))
		}
		return &batch{
			b:               pb,
			db:              d,
			pooledData:      data,
			pooledDataClass: class,
			pebbleData:      pebbleData,
		}
	}
	if size <= 0 {
		return d.NewBatch()
	}
	if size < pebbleBatchHeaderSize {
		size = pebbleBatchHeaderSize
	}
	return &batch{
		b:  d.db.NewBatchWithSize(size),
		db: d,
	}
}

// upperBound returns the upper bound for the given prefix
func upperBound(prefix []byte) (limit []byte) {
	return upperBoundInto(nil, prefix)
}

func upperBoundInto(dst, prefix []byte) (limit []byte) {
	for i := len(prefix) - 1; i >= 0; i-- {
		c := prefix[i]
		if c == 0xff {
			continue
		}
		limit = append(dst, prefix[:i+1]...)
		limit[i] = c + 1
		break
	}
	return limit
}

// Stat returns the internal metrics of Pebble in a text format. It's a developer
// method to read everything there is to read, independent of Pebble version.
func (d *Database) Stat() (string, error) {
	d.quitLock.RLock()
	defer d.quitLock.RUnlock()
	if d.closed {
		return "", pebble.ErrClosed
	}
	return d.db.Metrics().String(), nil
}

// Compact flattens the underlying data store for the given key range. In essence,
// deleted and overwritten versions are discarded, and the data is rearranged to
// reduce the cost of operations needed to access them.
//
// A nil start is treated as a key before all keys in the data store; a nil limit
// is treated as a key after all keys in the data store. If both is nil then it
// will compact entire data store.
func (d *Database) Compact(start []byte, limit []byte) error {
	d.quitLock.RLock()
	defer d.quitLock.RUnlock()
	if d.closed {
		return pebble.ErrClosed
	}
	// There is no special flag to represent the end of key range
	// in pebble(nil in leveldb). Use an ugly hack to construct a
	// large key to represent it.
	// Note any prefixed database entry will be smaller than this
	// flag, as for trie nodes we need the 32 byte 0xff because
	// there might be a shared prefix starting with a number of
	// 0xff-s, so 32 ensures than only a hash collision could touch it.
	// https://github.com/cockroachdb/pebble/issues/2359#issuecomment-1443995833
	if limit == nil {
		var err error
		limit, err = d.openEndedUpperBoundLocked(start)
		if err != nil {
			return err
		}
		if bytes.Compare(start, limit) >= 0 {
			return nil
		}
	}
	return d.db.Compact(start, limit, true) // Parallelization is preferred
}

// Path returns the path to the database directory.
func (d *Database) Path() string {
	return d.fn
}

// SyncKeyValue flushes all pending writes in the write-ahead-log to disk,
// ensuring data durability up to that point.
func (d *Database) SyncKeyValue() error {
	d.quitLock.RLock()
	defer d.quitLock.RUnlock()
	if d.closed {
		return pebble.ErrClosed
	}
	// The entry (value=nil) is not written to the database; it is only
	// added to the WAL. Writing this special log entry in sync mode
	// automatically flushes all previous writes, ensuring database
	// durability up to this point.
	b := d.db.NewBatch()
	defer b.Close()
	if err := b.LogData(nil, nil); err != nil {
		return err
	}
	return d.db.Apply(b, pebble.Sync)
}

// meter periodically retrieves internal pebble counters and reports them to
// the metrics subsystem.
func (d *Database) meter(refresh time.Duration, namespace string) {
	var errc chan error
	timer := time.NewTimer(refresh)
	defer timer.Stop()

	// Create storage and warning log tracer for write delay.
	var (
		compTimes  [2]int64
		compWrites [2]int64
		compReads  [2]int64

		nWrites [2]int64

		writeDelayTimes      [2]int64
		writeDelayCounts     [2]int64
		lastWriteStallReport time.Time
	)

	// Iterate ad infinitum and collect the stats
	for i := 1; errc == nil; i++ {
		var (
			compWrite int64
			compRead  int64
			nWrite    int64

			stats              = d.db.Metrics()
			compTime           = d.compTime.Load()
			writeDelayCount    = d.writeDelayCount.Load()
			writeDelayTime     = d.writeDelayTime.Load()
			nonLevel0CompCount = int64(d.nonLevel0Comp.Load())
			level0CompCount    = int64(d.level0Comp.Load())
		)
		writeDelayTimes[i%2] = writeDelayTime
		writeDelayCounts[i%2] = writeDelayCount
		compTimes[i%2] = compTime

		for _, levelMetrics := range stats.Levels {
			nWrite += int64(levelMetrics.BytesCompacted)
			nWrite += int64(levelMetrics.BytesFlushed)
			compWrite += int64(levelMetrics.BytesCompacted)
			compRead += int64(levelMetrics.BytesRead)
		}

		nWrite += int64(stats.WAL.BytesWritten)

		compWrites[i%2] = compWrite
		compReads[i%2] = compRead
		nWrites[i%2] = nWrite

		d.writeDelayNMeter.Mark(writeDelayCounts[i%2] - writeDelayCounts[(i-1)%2])
		d.writeDelayMeter.Mark(writeDelayTimes[i%2] - writeDelayTimes[(i-1)%2])
		// Print structured stall warning / deferred recovery logs outside Pebble DB.mu.
		d.emitWriteStallLogs(
			time.Now(),
			stats.Levels[0].Sublevels,
			stats.Compact.EstimatedDebt,
			&lastWriteStallReport,
			writeDelayCounts[i%2] == writeDelayCounts[(i-1)%2],
		)
		d.compTimeMeter.Mark(compTimes[i%2] - compTimes[(i-1)%2])
		d.compReadMeter.Mark(compReads[i%2] - compReads[(i-1)%2])
		d.compWriteMeter.Mark(compWrites[i%2] - compWrites[(i-1)%2])
		d.maintenanceWork.publish(stats, false)
		d.diskSizeGauge.Update(int64(stats.DiskSpaceUsage()))
		d.engineSpace.update(stats)
		d.diskReadMeter.Mark(0) // pebble doesn't track non-compaction reads
		d.diskWriteMeter.Mark(nWrites[i%2] - nWrites[(i-1)%2])

		// See https://github.com/cockroachdb/pebble/pull/1628#pullrequestreview-1026664054
		manuallyAllocated := stats.BlockCache.Size + int64(stats.MemTable.Size) + int64(stats.MemTable.ZombieSize)
		d.manualMemAllocGauge.Update(manuallyAllocated)
		d.memCompGauge.Update(stats.Flush.Count)
		d.nonlevel0CompGauge.Update(nonLevel0CompCount)
		d.level0CompGauge.Update(level0CompCount)
		d.seekCompGauge.Update(stats.Compact.ReadCount)
		d.liveCompGauge.Update(stats.Compact.NumInProgress)
		d.liveCompSizeGauge.Update(stats.Compact.InProgressBytes)
		d.liveIterGauge.Update(stats.TableIters)

		d.liveMemTablesGauge.Update(stats.MemTable.Count)
		d.zombieMemTablesGauge.Update(stats.MemTable.ZombieCount)
		d.estimatedCompDebtGauge.Update(int64(stats.Compact.EstimatedDebt))
		d.tableCacheHitGauge.Update(stats.TableCache.Hits)
		d.tableCacheMissGauge.Update(stats.TableCache.Misses)
		d.blockCacheHitGauge.Update(stats.BlockCache.Hits)
		d.blockCacheMissGauge.Update(stats.BlockCache.Misses)
		d.filterHitGauge.Update(stats.Filter.Hits)
		d.filterMissGauge.Update(stats.Filter.Misses)

		for i, level := range stats.Levels {
			// Append metrics lazily because Pebble may expose additional levels
			// after open. Per-level compaction counters make target-file-size and
			// write-amplification tuning observable without parsing server logs.
			if i >= len(d.levelsGauge) {
				d.levelsGauge = append(d.levelsGauge, metrics.GetOrRegisterGauge(namespace+fmt.Sprintf("tables/level%v", i), nil))
				d.levelSizeGauge = append(d.levelSizeGauge, metrics.GetOrRegisterGauge(namespace+fmt.Sprintf("level/%v/size", i), nil))
				d.levelSublevelsGauge = append(d.levelSublevelsGauge, metrics.GetOrRegisterGauge(namespace+fmt.Sprintf("level/%v/sublevels", i), nil))
				d.levelCompReadGauge = append(d.levelCompReadGauge, metrics.GetOrRegisterGauge(namespace+fmt.Sprintf("level/%v/compact/read", i), nil))
				d.levelCompWriteGauge = append(d.levelCompWriteGauge, metrics.GetOrRegisterGauge(namespace+fmt.Sprintf("level/%v/compact/write", i), nil))
				d.levelCompTablesGauge = append(d.levelCompTablesGauge, metrics.GetOrRegisterGauge(namespace+fmt.Sprintf("level/%v/compact/tables", i), nil))
				d.levelFlushBytesGauge = append(d.levelFlushBytesGauge, metrics.GetOrRegisterGauge(namespace+fmt.Sprintf("level/%v/flush/write", i), nil))
				d.levelFlushTablesGauge = append(d.levelFlushTablesGauge, metrics.GetOrRegisterGauge(namespace+fmt.Sprintf("level/%v/flush/tables", i), nil))
			}
			d.levelsGauge[i].Update(level.NumFiles)
			d.levelSizeGauge[i].Update(level.Size)
			d.levelSublevelsGauge[i].Update(int64(level.Sublevels))
			d.levelCompReadGauge[i].Update(int64(level.BytesRead))
			d.levelCompWriteGauge[i].Update(int64(level.BytesCompacted))
			d.levelCompTablesGauge[i].Update(int64(level.TablesCompacted))
			d.levelFlushBytesGauge[i].Update(int64(level.BytesFlushed))
			d.levelFlushTablesGauge[i].Update(int64(level.TablesFlushed))
		}

		// Sleep a bit, then repeat the stats collection
		select {
		case errc = <-d.quitChan:
			// Quit requesting, stop hammering the database
		case <-timer.C:
			timer.Reset(refresh)
			// Timeout, gather a new set of stats
		}
	}
	errc <- nil
}

var (
	errBatchPutValueFuncPanicked = errors.New("pebbledb: batch poisoned by PutValueFunc panic")
	errBatchDeferredOpPanicked   = errors.New("pebbledb: batch poisoned by deferred write panic")
)

// batch is a write-only batch that commits changes to its host database
// when Write is called. A batch cannot be used concurrently.
type batch struct {
	b                  *pebble.Batch
	db                 *Database
	size               int
	poisonErr          error
	pooledData         []byte
	pooledDataClass    int
	pebbleData         []byte
	flushedWithoutRepr bool
	openRanges         map[uint32]struct{} // operation ordinals with a logical nil end
	afterCommit        []func()
}

// Put inserts the given value into the batch for later committing.
func (b *batch) Put(key, value []byte) error {
	if b.poisonErr != nil {
		return b.poisonErr
	}
	if err := b.b.Set(key, value, nil); err != nil {
		return err
	}
	b.size += len(key) + len(value)
	return nil
}

// PutValueFunc reserves the final key/value record in Pebble's batch arena and
// lets fill encode directly into the value storage. It is discovered
// structurally by rawdb's large composite-row writers, avoiding a full-sized
// temporary payload followed by Batch.Set's copy. fill must initialize every
// byte of value and must not retain the slice after returning.
//
// Because SetDeferred increments Pebble's record count before reserving space
// in the batch arena, any invalid length, reservation panic, fill error,
// finish error, or callback panic poisons this batch fail-closed until Reset().
func (b *batch) PutValueFunc(key []byte, valueLen int, fill func([]byte) error) error {
	if b.poisonErr != nil {
		return b.poisonErr
	}
	if valueLen < 0 {
		b.poisonErr = fmt.Errorf("pebbledb: batch poisoned by negative PutValueFunc valueLen %d", valueLen)
		return b.poisonErr
	}
	completed := false
	defer func() {
		if !completed && b.poisonErr == nil {
			b.poisonErr = errBatchPutValueFuncPanicked
		}
	}()
	op := b.b.SetDeferred(len(key), valueLen)
	copy(op.Key, key)
	if err := fill(op.Value); err != nil {
		b.poisonErr = fmt.Errorf("pebbledb: batch poisoned by PutValueFunc: %w", err)
		return b.poisonErr
	}
	if err := op.Finish(); err != nil {
		b.poisonErr = fmt.Errorf("pebbledb: batch poisoned by PutValueFunc finish: %w", err)
		return b.poisonErr
	}
	completed = true
	b.size += len(key) + valueLen
	return nil
}

// PutString copies an immutable string key directly into Pebble's batch arena.
// It is discovered structurally by blockbuffer's layer flush path and avoids
// allocating []byte(key) only to have Batch.Set copy it again.
func (b *batch) PutString(key string, value []byte) error {
	if b.poisonErr != nil {
		return b.poisonErr
	}
	completed := false
	defer func() {
		if !completed && b.poisonErr == nil {
			b.poisonErr = errBatchDeferredOpPanicked
		}
	}()
	op := b.b.SetDeferred(len(key), len(value))
	copy(op.Key, key)
	copy(op.Value, value)
	if err := op.Finish(); err != nil {
		b.poisonErr = fmt.Errorf("pebbledb: batch poisoned by PutString finish: %w", err)
		return b.poisonErr
	}
	completed = true
	b.size += len(key) + len(value)
	return nil
}

// Delete inserts the key removal into the batch for later committing.
func (b *batch) Delete(key []byte) error {
	if b.poisonErr != nil {
		return b.poisonErr
	}
	if err := b.b.Delete(key, nil); err != nil {
		return err
	}
	b.size += len(key)
	return nil
}

// DeleteString is the delete counterpart of PutString.
func (b *batch) DeleteString(key string) error {
	if b.poisonErr != nil {
		return b.poisonErr
	}
	completed := false
	defer func() {
		if !completed && b.poisonErr == nil {
			b.poisonErr = errBatchDeferredOpPanicked
		}
	}()
	op := b.b.DeleteDeferred(len(key))
	copy(op.Key, key)
	if err := op.Finish(); err != nil {
		b.poisonErr = fmt.Errorf("pebbledb: batch poisoned by DeleteString finish: %w", err)
		return b.poisonErr
	}
	completed = true
	b.size += len(key)
	return nil
}

// DeleteRange removes all keys in the range [start, end) from the batch for
// later committing, inclusive on start, exclusive on end.
func (b *batch) DeleteRange(start, end []byte) error {
	if b.poisonErr != nil {
		return b.poisonErr
	}
	if b.b == nil {
		return pebble.ErrClosed
	}
	open := end == nil
	if open {
		if b.db == nil {
			return pebble.ErrClosed
		}
		b.db.quitLock.RLock()
		defer b.db.quitLock.RUnlock()
		if b.db.closed {
			return pebble.ErrClosed
		}
		bound, err := b.db.openEndedUpperBoundLocked(start)
		if err != nil {
			return err
		}
		// Scan only for open-ended tombstones. This covers every buffered Set
		// variant without adding key copies or comparisons to ordinary puts.
		reader := b.b.Reader()
		for {
			kind, k, _, ok, err := reader.Next()
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			if kind == pebble.InternalKeyKindSet && bytes.Compare(k, bound) >= 0 {
				bound = append(bytes.Clone(k), 0)
			}
		}
		end = bound
	}
	if err := b.b.DeleteRange(start, end, nil); err != nil {
		return err
	}
	if open {
		if b.openRanges == nil {
			b.openRanges = make(map[uint32]struct{})
		}
		b.openRanges[b.b.Count()-1] = struct{}{}
	}
	// Approximate size impact - just the keys
	b.size += len(start) + len(end)
	return nil
}

// ValueSize retrieves the amount of data queued up for writing.
func (b *batch) ValueSize() int {
	return b.size
}

// OnCommit schedules a cache invalidation for the next successful Write.
// Reset and Close discard callbacks for abandoned mutations.
func (b *batch) OnCommit(fn func()) { b.afterCommit = append(b.afterCommit, fn) }

// Write flushes any accumulated data to disk.
func (b *batch) Write() error {
	if b.poisonErr != nil {
		return b.poisonErr
	}
	b.db.quitLock.RLock()
	defer b.db.quitLock.RUnlock()
	if b.db.closed {
		return pebble.ErrClosed
	}
	// If the batch grew beyond the borrowed array before Commit, that array is
	// already detached and remains safe to recycle. Otherwise verify after a
	// successful commit that Pebble did not clear the representation because it
	// retained the data as a large flushable batch.
	pooledAttached := b.pooledData != nil && sameBatchBacking(b.b.Repr(), b.pooledData)
	if err := b.b.Commit(b.db.writeOptions); err != nil {
		// A detached array was never submitted. Pebble may still own an
		// attached array, so do not put that one in our pool or reattach it.
		if !pooledAttached && b.pooledData != nil {
			returnBatchBuffer(b.pooledData, b.pooledDataClass)
		}
		b.pooledData = nil
		b.pebbleData = nil
		return err
	}
	if pooledAttached && !sameBatchBacking(b.b.Repr(), b.pooledData) {
		b.pooledData = nil
	}
	if b.size > 0 && len(b.b.Repr()) <= pebbleBatchHeaderSize {
		b.flushedWithoutRepr = true
	}
	for _, fn := range b.afterCommit {
		fn()
	}
	b.afterCommit = nil
	return nil
}

// Reset resets the batch for reuse.
func (b *batch) Reset() {
	b.openRanges = nil
	b.afterCommit = nil
	b.b.Reset()
	if b.pooledData != nil {
		data := b.pooledData[:pebbleBatchHeaderSize]
		clear(data)
		if err := b.b.SetRepr(data); err != nil {
			panic(fmt.Sprintf("pebbledb: reset pooled batch: %v", err))
		}
	}
	b.size = 0
	b.poisonErr = nil
	b.flushedWithoutRepr = false
}

// Replay replays the batch contents.
func (b *batch) Replay(w ethdb.KeyValueWriter) error {
	if b.poisonErr != nil {
		return b.poisonErr
	}
	if b.flushedWithoutRepr {
		return errors.New("pebbledb: cannot replay flushed large batch whose buffer was transferred to Pebble")
	}
	reader := b.b.Reader()
	for ordinal := uint32(0); ; ordinal++ {
		kind, k, v, ok, err := reader.Next()
		if !ok || err != nil {
			return err
		}
		// The (k,v) slices might be overwritten if the batch is reset/reused,
		// and the receiver should copy them if they are to be retained long-term.
		if kind == pebble.InternalKeyKindSet {
			if err = w.Put(k, v); err != nil {
				return err
			}
		} else if kind == pebble.InternalKeyKindDelete {
			if err = w.Delete(k); err != nil {
				return err
			}
		} else if kind == pebble.InternalKeyKindRangeDelete {
			if _, open := b.openRanges[ordinal]; open {
				v = nil
			}
			if rangeDeleter, ok := w.(ethdb.KeyValueRangeDeleter); ok {
				if err = rangeDeleter.DeleteRange(k, v); err != nil {
					return err
				}
			} else {
				return errors.New("ethdb.KeyValueWriter does not implement DeleteRange")
			}
		} else {
			return fmt.Errorf("unhandled operation, keytype: %v", kind)
		}
	}
}

// Close closes the batch and releases all associated resources. After it is
// closed, any subsequent operations on this batch are undefined.
func (b *batch) Close() {
	if b.b == nil {
		return
	}
	pb := b.b
	b.b = nil
	b.openRanges = nil
	b.afterCommit = nil
	b.poisonErr = nil
	data, class := b.pooledData, b.pooledDataClass
	b.pooledData = nil
	if b.pebbleData != nil {
		pb.Reset()
		pebbleData := b.pebbleData[:pebbleBatchHeaderSize]
		clear(pebbleData)
		if err := pb.SetRepr(pebbleData); err != nil {
			panic(fmt.Sprintf("pebbledb: restore native batch before close: %v", err))
		}
		b.pebbleData = nil
	}
	pb.Close()
	returnBatchBuffer(data, class)
}

// pebbleIterator is a wrapper of underlying iterator in storage engine.
// The purpose of this structure is to implement the missing APIs.
//
// Both live and snapshot iterators hold a database handle until Release.
//
// The pebble iterator is not thread-safe.
type pebbleIterator struct {
	db       *Database
	iter     *pebble.Iterator
	moved    bool
	released bool
	err      error
}

// NewIterator creates a binary-alphabetical iterator over a subset
// of database content with a particular key prefix, starting at a particular
// initial key (or after, if it does not exist).
func (d *Database) NewIterator(prefix []byte, start []byte) ethdb.Iterator {
	return d.newIterator(d.db, prefix, start)
}

func (d *Database) newIterator(source reverseIterSource, prefix, start []byte) ethdb.Iterator {
	if !d.acquireHandleRef() {
		return &pebbleIterator{err: pebble.ErrClosed, released: true}
	}

	var lower []byte
	if n := len(prefix) + len(start); n > 0 {
		lower = make([]byte, n)
		copy(lower, prefix)
		copy(lower[len(prefix):], start)
	}
	var iter *pebble.Iterator
	handedOff := false
	defer func() {
		if !handedOff {
			if iter != nil {
				_ = iter.Close()
			}
			d.releaseHandleRef()
		}
	}()
	var err error
	iter, err = source.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upperBound(prefix),
	})
	if err != nil {
		return &pebbleIterator{err: err, released: true}
	}
	iter.First()
	handedOff = true
	return &pebbleIterator{db: d, iter: iter, moved: true, released: false}
}

// Next moves the iterator to the next key/value pair. It returns whether the
// iterator is exhausted.
func (iter *pebbleIterator) Next() bool {
	if iter == nil || iter.err != nil || iter.iter == nil {
		return false
	}
	if iter.moved {
		iter.moved = false
		return iter.iter.Valid()
	}
	return iter.iter.Next()
}

// Error returns any accumulated error. Exhausting all the key/value pairs
// is not considered to be an error.
func (iter *pebbleIterator) Error() error {
	if iter == nil {
		return nil
	}
	if iter.err != nil {
		return iter.err
	}
	if iter.iter == nil {
		return nil
	}
	return iter.iter.Error()
}

// Key returns the key of the current key/value pair, or nil if done. The caller
// should not modify the contents of the returned slice, and its contents may
// change on the next call to Next.
func (iter *pebbleIterator) Key() []byte {
	if iter == nil || iter.iter == nil {
		return nil
	}
	return iter.iter.Key()
}

// Value returns the value of the current key/value pair, or nil if done. The
// caller should not modify the contents of the returned slice, and its contents
// may change on the next call to Next.
func (iter *pebbleIterator) Value() []byte {
	if iter == nil || iter.iter == nil {
		return nil
	}
	return iter.iter.Value()
}

// Release releases associated resources. Release should always succeed and can
// be called multiple times without causing error.
func (iter *pebbleIterator) Release() {
	if iter != nil && !iter.released {
		iter.released = true
		if iter.db != nil {
			db := iter.db
			iter.db = nil
			defer db.releaseHandleRef()
		}
		if iter.iter != nil {
			if iter.err == nil {
				iter.err = iter.iter.Error()
			}
			if closeErr := iter.iter.Close(); closeErr != nil {
				iter.err = errors.Join(iter.err, closeErr)
			}
			iter.iter = nil
		}
	}
}
