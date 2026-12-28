// Copyright 2019 The go-ethereum Authors
// Copyright 2026 The go-tron Authors
//
// SPDX-License-Identifier: LGPL-3.0-or-later

package freezer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/ethereum/go-ethereum/metrics"
	"github.com/gofrs/flock"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
)

var freezerLog = gtronlog.NewModule("db/freezer")

// FreezerTableSize is retained as a public constant for caller compatibility.
const FreezerTableSize uint32 = 2 * 1024 * 1024 * 1024

const (
	batchPendingFilename = "batch-pending.json"
	legacyV1IndexHeader  = 6
)

var (
	// errReadOnly is returned if the freezer is opened in read only mode. All the
	// mutations are disallowed.
	errReadOnly = errors.New("read only")

	// errSymlinkDatadir is returned if the ancient directory specified by user
	// is a symbolic link.
	errSymlinkDatadir = errors.New("symbolic link datadir is not supported")

	// errClosed is returned if an operation attempts to read from or write to
	// the freezer after it has already been closed.
	errClosed = errors.New("closed")

	// ErrOutOfBounds is returned if the item requested is not contained within
	// the freezer (number is below the tail or at/above the head).
	ErrOutOfBounds = errors.New("out of bounds")
	errOutOfBounds = ErrOutOfBounds

	// ErrUnknownTable is returned if the user attempts to read from or write to
	// a table that is not tracked by the freezer.
	ErrUnknownTable = errors.New("unknown table")
	errUnknownTable = ErrUnknownTable

	// errOutOrderInsertion is returned if the user attempts to inject
	// out-of-order binary blobs into the freezer.
	errOutOrderInsertion = errors.New("the append operation is out-order")

	// ErrUnresolvedV2Publication reports that an on-disk V2 manifest or tail
	// publication exists ahead of live installed coverage and must be reconciled
	// before conflicting expiry or append operations may proceed.
	ErrUnresolvedV2Publication = errors.New("unresolved V2 publication")
)

// AncientWriteOp is implemented by the batch handed to `ModifyAncients`.
type AncientWriteOp interface {
	AppendRaw(kind string, number uint64, item []byte) error
}

// TableConfig configures a table tracked by the freezer.
type TableConfig struct {
	NoSnappy bool // retained for caller compatibility
	Prunable bool // true for tables that can be expired from the tail
}

// Freezer is a pure-V2 append-only immutable ancient database storing Zstd
// segment families under <datadir>/v2 and Elias-Fano transaction indexes under
// <datadir>/tx-index.
type Freezer struct {
	datadir string
	head    atomic.Uint64 // Number of items stored (always equals durable V2 coverage)

	// Lock hierarchy: v2BuildMu -> txCompactMu -> tailMutation -> v2Migrate -> writeLock -> v2Mu -> txIndexMu.
	// v2BuildMu serializes long-running V2 segment builds and Close()
	// (including across cooperative Yield handoffs so orphan temp cleanup stays
	// exclusive). txCompactMu serializes off-lock tx-index geometric merges so
	// multi-second merges never block V2 builds, tail expiry, or readers.
	// tailMutation serializes V2 tail expiry and builds. v2Migrate
	// serializes brief V2/tx-index manifest commits and TruncateHead. writeLock
	// serializes logical head/layout mutations and readers inspecting layout.
	v2BuildMu          sync.Mutex
	txCompactMu        sync.Mutex
	tailMutation       sync.Mutex
	v2Migrate          sync.Mutex
	writeLock          sync.RWMutex
	mutationGeneration atomic.Uint64
	v2Mu               sync.RWMutex

	readonly                 bool
	tables                   map[string]TableConfig
	v2                       *v2Store
	txIndexMu                sync.RWMutex
	txIndex                  *TransactionIndexStore
	v2Tail                   atomic.Uint64 // Monotonic logical V2 tail preserved across Close()
	v2DurableCoverage        atomic.Uint64 // Monotonic high-water durable V2 coverage published on disk
	v2DurableTxIndexCoverage atomic.Uint64 // Monotonic high-water durable tx-index coverage published on disk
	v2PublishPending         atomic.Bool   // Set before V2 manifest/tail publish; cleared only after durable install
	v2OrphanTempsDirty       atomic.Bool   // True on open and after V2 build/publish errors; cleared after clean temp sweep
	v2PendingTailAdvance     bool          // True while AdvanceExpiredV2Range tail.json publish is unresolved (guarded by v2Mu)
	v2PendingTailAdvanceFrom uint64        // Expected installed coverage for retrying pending AdvanceExpiredV2Range (guarded by v2Mu)
	v2PendingTailAdvanceTo   uint64        // Target tail/head for retrying pending AdvanceExpiredV2Range (guarded by v2Mu)
	txIndexCleanupPending    atomic.Bool   // Retry pending orphan .gtxi cleanup on next tail expire
	v2ExpiredSyncPending     atomic.Bool   // Lock-free mirror of unresolved V2 expiry cleanup or dir syncs
	v2ExpiredSyncDirs        map[string]struct{}
	registryKey              string
	v2PubGateMu              sync.Mutex // Leaf publication fence coordinating expiry leases vs migrations
	v2ExpiryLeases           int
	v2MigratePubActive       int
	readMeter                *metrics.Meter
	writeMeter               *metrics.Meter
	sizeGauge                *metrics.Gauge
	instanceLock             *flock.Flock
	closeOnce                sync.Once
	closed                   atomic.Bool
	recoveryErr              atomic.Pointer[error]

	// Test-only hook invoked immediately before Close acquires v2BuildMu.
	testBeforeCloseLock func()
}

func (f *Freezer) recordRecoveryErr(err error) {
	if err == nil {
		return
	}
	wrapped := fmt.Errorf("freezer requires reopen after rollback/truncation failure: %w", err)
	f.recoveryErr.CompareAndSwap(nil, &wrapped)
}

func (f *Freezer) checkRecoveryErr() error {
	if errPtr := f.recoveryErr.Load(); errPtr != nil {
		return *errPtr
	}
	return nil
}

func (f *Freezer) withRecoveryCheckReadLock(writeLocked bool, fn func() error) error {
	if !writeLocked {
		f.writeLock.RLock()
		defer f.writeLock.RUnlock()
	}
	if f.closed.Load() {
		return errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return err
	}
	if fn == nil {
		return nil
	}
	return fn()
}

func (f *Freezer) recordDurableV2Coverage(end uint64) {
	for {
		cur := f.v2DurableCoverage.Load()
		if end <= cur {
			return
		}
		if f.v2DurableCoverage.CompareAndSwap(cur, end) {
			return
		}
	}
}

// HasPendingV2ExpiryCleanup reports whether post-unlink V2 or tx-index expiry
// directory synchronization / orphan cleanup is still pending retry.
func (f *Freezer) HasPendingV2ExpiryCleanup() bool {
	if f == nil {
		return false
	}
	return f.v2ExpiredSyncPending.Load() || f.txIndexCleanupPending.Load()
}

func (f *Freezer) configuredTableSet() map[string]struct{} {
	set := make(map[string]struct{}, len(f.tables))
	for kind := range f.tables {
		set[kind] = struct{}{}
	}
	return set
}

func (f *Freezer) sortedTableNames() []string {
	names := make([]string, 0, len(f.tables))
	for name := range f.tables {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// validateV2StoreTableSet enforces exact table-family equality whenever store
// holds retained non-expired V2 segments (coverage > tail). Empty and fully
// expired stores (coverage == tail) remain valid with any configured table set.
func validateV2StoreTableSet(store *v2Store, expected map[string]struct{}) error {
	if store == nil || store.coverage <= store.tail {
		return nil
	}
	for kind := range expected {
		if len(store.segments[kind]) == 0 {
			return fmt.Errorf("ancient V2 coverage [%d,%d) is missing configured table %s", store.tail, store.coverage, kind)
		}
	}
	for kind, segs := range store.segments {
		if len(segs) == 0 {
			continue
		}
		if _, ok := expected[kind]; !ok {
			return fmt.Errorf("ancient V2 coverage [%d,%d) has unconfigured table %s", store.tail, store.coverage, kind)
		}
	}
	return nil
}

// validateNoNonEmptyLegacyV1Tables fails closed if cleanDir still contains any
// non-empty legacy V1 freezer table files or an uncommitted V1 batch marker,
// while silently ignoring leftover 0-item V1 stub files (<= 6-byte .cidx/.ridx,
// 0-byte .cdat/.rdat, .meta, v1-tables.json, repair.json) left over on live
// mainnet datadirs that migrated cleanly to V2.
func validateNoNonEmptyLegacyV1Tables(cleanDir string) error {
	entries, err := os.ReadDir(cleanDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if name == batchPendingFilename {
			return fmt.Errorf("legacy ancient V1 pending batch marker %s is no longer supported; recover with archive/pre-v1-legacy-cleanup first", name)
		}
		isIdx := strings.HasSuffix(name, ".cidx") || strings.HasSuffix(name, ".ridx")
		isDat := strings.HasSuffix(name, ".cdat") || strings.HasSuffix(name, ".rdat")
		if !isIdx && !isDat {
			continue
		}
		fi, infoErr := os.Lstat(filepath.Join(cleanDir, name))
		if infoErr != nil {
			if errors.Is(infoErr, os.ErrNotExist) {
				continue
			}
			return infoErr
		}
		if fi.Mode()&os.ModeSymlink != 0 || !fi.Mode().IsRegular() {
			return fmt.Errorf("freezer file %s must be a regular file (mode %v)", name, fi.Mode())
		}
		if isIdx && fi.Size() != 0 && fi.Size() != legacyV1IndexHeader {
			return fmt.Errorf("legacy ancient V1 index %s (%d bytes) is no longer supported; migrate to V2 with archive/pre-v1-legacy-cleanup first", name, fi.Size())
		}
		if isDat && fi.Size() > 0 {
			return fmt.Errorf("legacy ancient V1 data shard %s (%d bytes) is no longer supported; migrate to V2 with archive/pre-v1-legacy-cleanup first", name, fi.Size())
		}
	}
	return nil
}

func (f *Freezer) hasUnresolvedV2Publication() bool {
	return f.v2PublishPending.Load() || f.v2DurableCoverage.Load() > f.V2Coverage()
}

func (f *Freezer) setPendingTailAdvance(from, to uint64) {
	f.v2Mu.Lock()
	f.v2PendingTailAdvance = true
	f.v2PendingTailAdvanceFrom = from
	f.v2PendingTailAdvanceTo = to
	f.v2Mu.Unlock()
}

func (f *Freezer) getPendingTailAdvance() (active bool, from, to uint64) {
	f.v2Mu.RLock()
	active, from, to = f.v2PendingTailAdvance, f.v2PendingTailAdvanceFrom, f.v2PendingTailAdvanceTo
	f.v2Mu.RUnlock()
	return active, from, to
}

var (
	openWritableFreezersMu sync.RWMutex
	openWritableFreezers   = make(map[string]*Freezer)
)

func canonicalFreezerDirKey(dir string) string {
	clean := filepath.Clean(dir)
	if abs, err := filepath.Abs(clean); err == nil && abs != "" {
		clean = filepath.Clean(abs)
	}
	if resolved, err := filepath.EvalSymlinks(clean); err == nil && resolved != "" {
		return filepath.Clean(resolved)
	}
	return clean
}

func registerOpenWritableFreezer(f *Freezer) {
	if f == nil || f.readonly {
		return
	}
	key := canonicalFreezerDirKey(f.datadir)
	openWritableFreezersMu.Lock()
	f.registryKey = key
	openWritableFreezers[key] = f
	openWritableFreezersMu.Unlock()
}

func unregisterOpenWritableFreezer(f *Freezer) {
	if f == nil || f.readonly {
		return
	}
	openWritableFreezersMu.Lock()
	key := f.registryKey
	if key == "" {
		key = canonicalFreezerDirKey(f.datadir)
	}
	if openWritableFreezers[key] == f {
		delete(openWritableFreezers, key)
	}
	f.registryKey = ""
	openWritableFreezersMu.Unlock()
}

func lookupOpenWritableFreezer(dir string) *Freezer {
	key := canonicalFreezerDirKey(dir)
	openWritableFreezersMu.RLock()
	f := openWritableFreezers[key]
	openWritableFreezersMu.RUnlock()
	if f != nil {
		return f
	}
	abs := filepath.Clean(dir)
	if a, err := filepath.Abs(abs); err == nil && a != "" {
		abs = filepath.Clean(a)
	}
	if abs != key {
		openWritableFreezersMu.RLock()
		f = openWritableFreezers[abs]
		openWritableFreezersMu.RUnlock()
	}
	return f
}

// AcquireV2ExpiryLease acquires a reference-counted publication fence on this
// writable *Freezer covering a runner block-expiry transaction (eligibility
// check -> StageChainBlockExpiry -> derived hot-row deletion -> raw expiry).
// Concurrent V2 migration publications are excluded while any expiry lease is
// active, and acquiring a lease fails closed if a migration publication is
// currently in progress (R23-P2-3).
func (f *Freezer) AcquireV2ExpiryLease() (func(), error) {
	if f == nil {
		return nil, errClosed
	}
	if f.readonly {
		return nil, errReadOnly
	}
	if f.closed.Load() {
		return nil, errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return nil, err
	}
	f.v2PubGateMu.Lock()
	if f.closed.Load() {
		f.v2PubGateMu.Unlock()
		return nil, errClosed
	}
	if f.v2MigratePubActive > 0 {
		f.v2PubGateMu.Unlock()
		return nil, fmt.Errorf("ancient V2: %w: concurrent V2 publication in progress", ErrUnresolvedV2Publication)
	}
	f.v2ExpiryLeases++
	f.v2PubGateMu.Unlock()
	var released atomic.Bool
	return func() {
		if !released.CompareAndSwap(false, true) {
			return
		}
		f.v2PubGateMu.Lock()
		if f.v2ExpiryLeases > 0 {
			f.v2ExpiryLeases--
		}
		f.v2PubGateMu.Unlock()
	}, nil
}

func (f *Freezer) beginV2MigratePublication() (func(), error) {
	f.v2PubGateMu.Lock()
	if f.closed.Load() {
		f.v2PubGateMu.Unlock()
		return nil, errClosed
	}
	if f.v2ExpiryLeases > 0 {
		f.v2PubGateMu.Unlock()
		return nil, fmt.Errorf("ancient V2 migration: %w: block expiry transaction in progress", ErrUnresolvedV2Publication)
	}
	f.v2MigratePubActive++
	f.v2PubGateMu.Unlock()
	var released atomic.Bool
	return func() {
		if !released.CompareAndSwap(false, true) {
			return
		}
		f.v2PubGateMu.Lock()
		if f.v2MigratePubActive > 0 {
			f.v2MigratePubActive--
		}
		f.v2PubGateMu.Unlock()
	}, nil
}

type v2DirectRetryContext struct {
	allowExactDirectRetry bool
	retryFrom             uint64
	retryTo               uint64
	hasDiskTail           bool
	diskTail              uint64
	diskHead              uint64
}

func (f *Freezer) verifyLiveManifestStateAgainstDisk(activeManifests []v2Manifest, installedTail, installedCov uint64, retryCtx v2DirectRetryContext) error {
	f.v2Mu.RLock()
	defer f.v2Mu.RUnlock()
	if f.closed.Load() || f.v2 == nil {
		return errClosed
	}
	if f.v2.tail != installedTail || f.v2.coverage != installedCov {
		return fmt.Errorf("ancient V2: live bounds [%d,%d) differ from adapter bounds [%d,%d): %w",
			f.v2.tail, f.v2.coverage, installedTail, installedCov, ErrUnresolvedV2Publication)
	}
	exactDirectRetryAuthorized := retryCtx.allowExactDirectRetry &&
		f.v2PendingTailAdvance &&
		f.v2PendingTailAdvanceFrom == retryCtx.retryFrom &&
		f.v2PendingTailAdvanceTo == retryCtx.retryTo &&
		retryCtx.hasDiskTail &&
		retryCtx.diskTail == retryCtx.retryTo &&
		retryCtx.diskHead == retryCtx.retryTo &&
		installedTail == retryCtx.retryFrom &&
		installedCov == retryCtx.retryFrom
	if durableCov := f.v2DurableCoverage.Load(); durableCov > installedCov {
		if !(exactDirectRetryAuthorized && durableCov <= retryCtx.retryTo) {
			return fmt.Errorf("ancient V2: %w exists through %d (installed %d)", ErrUnresolvedV2Publication, durableCov, installedCov)
		}
	}
	if retryCtx.allowExactDirectRetry && retryCtx.hasDiskTail && (retryCtx.diskTail > installedTail || retryCtx.diskHead > installedCov) {
		matchingRetainedPrefix := !f.v2PendingTailAdvance &&
			retryCtx.retryFrom == installedCov &&
			retryCtx.diskHead <= installedCov &&
			retryCtx.diskTail <= retryCtx.retryFrom
		if !exactDirectRetryAuthorized && !matchingRetainedPrefix {
			return fmt.Errorf("ancient V2: %w tail state [%d,%d) conflicts with live pending direct expiry [%d,%d) for requested [%d,%d)",
				ErrUnresolvedV2Publication, retryCtx.diskTail, retryCtx.diskHead,
				f.v2PendingTailAdvanceFrom, f.v2PendingTailAdvanceTo, retryCtx.retryFrom, retryCtx.retryTo)
		}
	}
	byStart := make(map[uint64]v2Manifest, len(activeManifests))
	for _, m := range activeManifests {
		if _, dup := byStart[m.Start]; dup {
			return fmt.Errorf("ancient V2: duplicate active manifest at %d: %w", m.Start, ErrUnresolvedV2Publication)
		}
		byStart[m.Start] = m
	}
	expectedStarts := make(map[uint64]struct{}, len(activeManifests))
	for kind, segs := range f.v2.segments {
		for _, seg := range segs {
			if seg.count > math.MaxUint64-seg.start {
				return fmt.Errorf("ancient V2: live segment range overflow at %d", seg.start)
			}
			if seg.start+seg.count <= installedTail {
				continue
			}
			m, ok := byStart[seg.start]
			if !ok || m.Count != seg.count || m.FrameBlocks != seg.frameBlocks {
				return fmt.Errorf("ancient V2: %w manifest at %d conflicts with live store", ErrUnresolvedV2Publication, seg.start)
			}
			if fileName, ok := m.Tables[kind]; !ok || fileName != filepath.Base(seg.path) {
				return fmt.Errorf("ancient V2: %w manifest [%d,%d) table %s file %q conflicts with live %q",
					ErrUnresolvedV2Publication, m.Start, m.Start+m.Count, kind, fileName, filepath.Base(seg.path))
			}
			expectedStarts[seg.start] = struct{}{}
		}
	}
	if len(expectedStarts) != len(byStart) {
		return fmt.Errorf("ancient V2: %w persisted active manifest count %d != installed %d",
			ErrUnresolvedV2Publication, len(byStart), len(expectedStarts))
	}
	for _, m := range activeManifests {
		if len(m.Tables) != len(f.tables) {
			return fmt.Errorf("ancient V2: %w manifest [%d,%d) table count %d != configured %d",
				ErrUnresolvedV2Publication, m.Start, m.Start+m.Count, len(m.Tables), len(f.tables))
		}
	}
	if installedCov > installedTail {
		sorted := append([]v2Manifest(nil), activeManifests...)
		sort.Slice(sorted, func(i, j int) bool { return sorted[i].Start < sorted[j].Start })
		expected := installedTail
		for _, m := range sorted {
			if m.Start != expected {
				return fmt.Errorf("ancient V2: persisted V2 manifests have gap at %d (want %d): %w", m.Start, expected, ErrUnresolvedV2Publication)
			}
			expected = m.Start + m.Count
		}
		if expected != installedCov {
			return fmt.Errorf("ancient V2: persisted V2 manifests cover %d (want installed %d): %w", expected, installedCov, ErrUnresolvedV2Publication)
		}
	}
	return nil
}

// VerifyPersistentRange verifies uncached on-disk readability for every
// retained block in [from, to) across the requested tables.
func (f *Freezer) VerifyPersistentRange(from, to uint64, tables ...string) error {
	return f.VerifyPersistentRangeContext(context.Background(), from, to, tables...)
}

// VerifyPersistentRangeContext verifies durable manifest selection, persisted
// tail agreement, complete active-family restart selectability, installed
// descriptor identity (os.SameFile), and uncached intersecting-frame
// decompression + CRC32C for V2 segments covering [from, to).
func (f *Freezer) VerifyPersistentRangeContext(ctx context.Context, from, to uint64, tables ...string) error {
	return f.verifyPersistentRangeContext(ctx, from, to, tables, nil)
}

// VerifyPersistentStateRootsContext verifies uncached persistent readability
// for state_roots in [from, to) and invokes inspect with the uncached on-disk
// payload bytes for each block in [from, to).
func (f *Freezer) VerifyPersistentStateRootsContext(ctx context.Context, from, to uint64, inspect func(blockNum uint64, ancientRoot []byte) error) error {
	return f.verifyPersistentRangeContext(ctx, from, to, []string{"state_roots"}, inspect)
}

func (f *Freezer) verifyPersistentRangeContext(ctx context.Context, from, to uint64, tables []string, inspectStateRoot func(blockNum uint64, ancientRoot []byte) error) error {
	if f == nil {
		return errClosed
	}
	if to <= from || len(tables) == 0 {
		return nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	type liveSegTableExpectation struct {
		fileName string
		size     uint64
		fileInfo os.FileInfo
		reader   *v2SegmentReader
	}
	type liveSegSnapshot struct {
		start       uint64
		count       uint64
		frameBlocks uint32
		tables      map[string]liveSegTableExpectation
	}

	var (
		v2Tail               uint64
		v2Cov                uint64
		effFrom              uint64
		effTo                uint64
		v2TailCheckNeeded    bool
		expectedTables       map[string]struct{}
		sortedExpectedTables []string
		requestedSet         = make(map[string]struct{}, len(tables))
		datadir              string
		segMap               = make(map[uint64]*liveSegSnapshot)
		pinnedStore          *v2Store
		pinnedReaders        []*v2SegmentReader
	)
	defer func() {
		for _, r := range pinnedReaders {
			r.unpin()
		}
		if pinnedStore != nil {
			pinnedStore.unpin()
		}
	}()

	f.writeLock.RLock()
	if f.closed.Load() {
		f.writeLock.RUnlock()
		return errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		f.writeLock.RUnlock()
		return err
	}
	head := f.head.Load()
	if to > head {
		f.writeLock.RUnlock()
		return fmt.Errorf("verify persistent ancient range [%d,%d) exceeds head %d", from, to, head)
	}
	expectedTables = f.configuredTableSet()
	sortedExpectedTables = f.sortedTableNames()
	datadir = f.datadir
	for _, kind := range tables {
		if _, ok := f.tables[kind]; !ok {
			f.writeLock.RUnlock()
			return fmt.Errorf("verify persistent ancient table %s: %w", kind, errUnknownTable)
		}
		requestedSet[kind] = struct{}{}
	}

	f.v2Mu.RLock()
	store := f.v2
	if store != nil {
		v2Tail = store.tail
		v2Cov = store.coverage
		effFrom = from
		if effFrom < v2Tail {
			effFrom = v2Tail
		}
		effTo = to
		if effTo > v2Cov {
			effTo = v2Cov
		}
		v2HasActive := v2Cov > v2Tail
		v2TailCheckNeeded = v2HasActive || v2Tail > 0
		if v2HasActive {
			if effTo > effFrom {
				store.pin()
				pinnedStore = store
			}
			for _, cfgKind := range sortedExpectedTables {
				segs := store.segments[cfgKind]
				_, isRequested := requestedSet[cfgKind]
				covered := v2Tail
				for _, seg := range segs {
					if seg.count > math.MaxUint64-seg.start {
						f.v2Mu.RUnlock()
						f.writeLock.RUnlock()
						return fmt.Errorf("verify persistent ancient V2 table %s: invalid segment overflow at %d", cfgKind, seg.start)
					}
					segEnd := seg.start + seg.count
					if segEnd <= v2Tail {
						continue
					}
					if seg.start != covered {
						f.v2Mu.RUnlock()
						f.writeLock.RUnlock()
						return fmt.Errorf("verify persistent ancient V2 table %s: missing segment covering [%d,%d)", cfgKind, covered, seg.start)
					}
					snap := segMap[seg.start]
					if snap == nil {
						snap = &liveSegSnapshot{
							start:       seg.start,
							count:       seg.count,
							frameBlocks: seg.frameBlocks,
							tables:      make(map[string]liveSegTableExpectation, len(sortedExpectedTables)),
						}
						segMap[seg.start] = snap
					} else if snap.count != seg.count || snap.frameBlocks != seg.frameBlocks {
						f.v2Mu.RUnlock()
						f.writeLock.RUnlock()
						return fmt.Errorf("verify persistent ancient V2 segment %d: mismatched live geometry across tables", seg.start)
					}
					fi := seg.openInfo
					if fi == nil && seg.file != nil {
						var statErr error
						fi, statErr = seg.file.Stat()
						if statErr != nil {
							f.v2Mu.RUnlock()
							f.writeLock.RUnlock()
							return fmt.Errorf("verify persistent ancient V2 %s[%d,%d) stat open descriptor: %w", cfgKind, seg.start, segEnd, statErr)
						}
					}
					var pinned *v2SegmentReader
					if effTo > effFrom && isRequested && seg.start < effTo && segEnd > effFrom {
						seg.pin()
						pinned = seg
						pinnedReaders = append(pinnedReaders, seg)
					}
					snap.tables[cfgKind] = liveSegTableExpectation{
						fileName: filepath.Base(seg.path),
						size:     seg.size,
						fileInfo: fi,
						reader:   pinned,
					}
					covered = segEnd
				}
				if covered != v2Cov {
					f.v2Mu.RUnlock()
					f.writeLock.RUnlock()
					return fmt.Errorf("verify persistent ancient V2 table %s: active coverage %d != store coverage %d", cfgKind, covered, v2Cov)
				}
			}
		}
	}
	f.v2Mu.RUnlock()
	f.writeLock.RUnlock()

	if v2TailCheckNeeded {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		base := filepath.Join(datadir, "v2")
		tailState, hasTail, err := readV2TailState(base)
		if err != nil {
			return fmt.Errorf("verify persistent ancient V2 tail: %w", err)
		}
		if v2Tail > 0 && !hasTail {
			return fmt.Errorf("verify persistent ancient V2: missing persisted tail record for installed tail %d", v2Tail)
		}
		if hasTail && (tailState.Tail != v2Tail || tailState.Head > v2Cov) {
			return fmt.Errorf("verify persistent ancient V2: %w tail state [%d,%d) conflicts with live [%d,%d)", ErrUnresolvedV2Publication, tailState.Tail, tailState.Head, v2Tail, v2Cov)
		}
		if v2Cov > v2Tail {
			snaps := make([]*liveSegSnapshot, 0, len(segMap))
			for _, snap := range segMap {
				snaps = append(snaps, snap)
			}
			sort.Slice(snaps, func(i, j int) bool { return snaps[i].start < snaps[j].start })

			expectedStart := v2Tail
			for _, snap := range snaps {
				if ctx != nil {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				if snap.start != expectedStart {
					return fmt.Errorf("verify persistent ancient V2: active manifest gap at %d (want %d)", snap.start, expectedStart)
				}
				manifestName := v2ManifestName(snap.start, snap.count)
				manifestPath := filepath.Join(base, "manifests", manifestName)
				if err := rejectNonRegularPath(manifestPath); err != nil {
					return fmt.Errorf("verify persistent ancient V2 manifest %s: %w", manifestPath, err)
				}
				data, err := os.ReadFile(manifestPath)
				if err != nil {
					return fmt.Errorf("verify persistent ancient V2 manifest %s: %w", manifestPath, err)
				}
				var m v2Manifest
				if err := json.Unmarshal(data, &m); err != nil {
					return fmt.Errorf("verify persistent ancient V2 manifest %s: %w", manifestPath, err)
				}
				end, err := validateV2ManifestIdentity(manifestName, m)
				if err != nil {
					return fmt.Errorf("verify persistent ancient V2 manifest %s: %w", manifestPath, err)
				}
				if m.Start != snap.start || m.Count != snap.count || m.FrameBlocks != snap.frameBlocks {
					return fmt.Errorf("verify persistent ancient V2 manifest %s: geometry (start=%d count=%d frameBlocks=%d) != live (start=%d count=%d frameBlocks=%d)",
						manifestPath, m.Start, m.Count, m.FrameBlocks, snap.start, snap.count, snap.frameBlocks)
				}
				if len(m.Tables) != len(expectedTables) {
					return fmt.Errorf("verify persistent ancient V2 manifest [%d,%d): table count %d != configured %d", m.Start, end, len(m.Tables), len(expectedTables))
				}
				intersectsRange := effTo > effFrom && snap.start < effTo && end > effFrom
				lstatByKind := make(map[string]os.FileInfo, len(sortedExpectedTables))
				for _, cfgKind := range sortedExpectedTables {
					fileName, ok := m.Tables[cfgKind]
					if !ok || fileName == "" {
						return fmt.Errorf("verify persistent ancient V2 manifest [%d,%d): missing table %s", m.Start, end, cfgKind)
					}
					expSeg, hasLive := snap.tables[cfgKind]
					if !hasLive {
						return fmt.Errorf("verify persistent ancient V2 manifest [%d,%d): missing live table %s", m.Start, end, cfgKind)
					}
					if expSeg.fileName != fileName {
						return fmt.Errorf("verify persistent ancient V2: %w manifest [%d,%d) table %s file %q conflicts with live %q", ErrUnresolvedV2Publication, m.Start, end, cfgKind, fileName, expSeg.fileName)
					}
					segPath := filepath.Join(base, cfgKind, fileName)
					st, exists, statErr := lstatRegularFile(segPath)
					if statErr != nil {
						return fmt.Errorf("verify persistent ancient V2 segment %s: %w", segPath, statErr)
					}
					if !exists {
						return fmt.Errorf("verify persistent ancient V2 segment %s: %w", segPath, os.ErrNotExist)
					}
					if st.Size() < v2HeaderSize || uint64(st.Size()) != expSeg.size {
						return fmt.Errorf("verify persistent ancient V2 segment %s: invalid file size %d (want %d)", segPath, st.Size(), expSeg.size)
					}
					if expSeg.fileInfo != nil && !os.SameFile(st, expSeg.fileInfo) {
						return fmt.Errorf("verify persistent ancient V2 segment %s: on-disk file identity changed", segPath)
					}
					mtimeChanged := expSeg.fileInfo == nil || !st.ModTime().Equal(expSeg.fileInfo.ModTime())
					_, isReq := requestedSet[cfgKind]
					if mtimeChanged && !(intersectsRange && isReq) {
						if err := verifyV2SegmentStructure(ctx, segPath, cfgKind, m.Start, m.Count, m.FrameBlocks); err != nil {
							return fmt.Errorf("verify persistent ancient V2 %s[%d,%d): %w", cfgKind, m.Start, end, err)
						}
					}
					lstatByKind[cfgKind] = st
				}
				if intersectsRange {
					for _, kind := range tables {
						expSeg, hasLive := snap.tables[kind]
						if !hasLive {
							continue
						}
						reqNonEmptyZero := kind == "bodies" && from == 0 && m.Start == 0
						reqStateRoot := kind == "state_roots"
						var rowInspector func(blockNum uint64, data []byte) error
						if reqStateRoot {
							rowInspector = inspectStateRoot
						}
						st := lstatByKind[kind]
						if expSeg.reader != nil && expSeg.fileInfo != nil && st != nil && st.ModTime().Equal(expSeg.fileInfo.ModTime()) {
							if err := verifyV2ReaderRangeIntegrity(ctx, expSeg.reader, pinnedStore, effFrom, effTo, reqNonEmptyZero, reqStateRoot, rowInspector); err != nil {
								return fmt.Errorf("verify persistent ancient V2 %s[%d,%d): %w", kind, m.Start, end, err)
							}
						} else {
							segPath := filepath.Join(base, kind, m.Tables[kind])
							if err := verifyV2SegmentFileRangeIntegrity(ctx, segPath, kind, m.Start, m.Count, m.FrameBlocks, effFrom, effTo, reqNonEmptyZero, reqStateRoot, rowInspector); err != nil {
								return fmt.Errorf("verify persistent ancient V2 %s[%d,%d): %w", kind, m.Start, end, err)
							}
						}
					}
				}
				expectedStart = end
			}
			if expectedStart != v2Cov {
				return fmt.Errorf("verify persistent ancient V2: verified manifest coverage %d != live coverage %d", expectedStart, v2Cov)
			}
		}
	}
	if to > v2Cov {
		return fmt.Errorf("verify persistent ancient range [%d,%d) exceeds V2 coverage %d", from, to, v2Cov)
	}
	return nil
}

// validateReplacementTxIndex enforces consistent tail and coverage invariants
// across every TransactionIndexStore replacement.
func validateReplacementTxIndex(op string, replacement *TransactionIndexStore, expectedTail, minCov, maxCov uint64) error {
	if replacement == nil {
		return fmt.Errorf("%s: replacement transaction index store is nil", op)
	}
	if gotTail := replacement.Tail(); gotTail != expectedTail {
		return fmt.Errorf("%s: transaction index tail %d != expected tail %d", op, gotTail, expectedTail)
	}
	gotCov := replacement.Coverage()
	if gotCov < minCov {
		return fmt.Errorf("%s: transaction index coverage %d regressed below required coverage %d", op, gotCov, minCov)
	}
	if gotCov > maxCov {
		return fmt.Errorf("%s: transaction index coverage %d exceeds ancient V2 coverage %d", op, gotCov, maxCov)
	}
	return nil
}

func (f *Freezer) clearPendingV2Publication() {
	f.v2Mu.Lock()
	f.v2PendingTailAdvance = false
	f.v2PendingTailAdvanceFrom = 0
	f.v2PendingTailAdvanceTo = 0
	f.v2PublishPending.Store(false)
	f.v2Mu.Unlock()
}

// HasUnresolvedV2Publication reports whether an on-disk V2 manifest or tail
// publication has not yet been durably installed into live freezer state.
func (f *Freezer) HasUnresolvedV2Publication() bool {
	if f == nil {
		return false
	}
	return f.hasUnresolvedV2Publication()
}

// CanExpireV2Tail performs a strictly non-mutating eligibility check for
// ExpireV2Tail(targetTail). Acquires only leaf v2Mu.RLock.
func (f *Freezer) CanExpireV2Tail(targetTail uint64) error {
	if f == nil {
		return nil
	}
	if f.closed.Load() {
		return errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return err
	}
	if f.readonly {
		return errReadOnly
	}
	if f.hasUnresolvedV2Publication() {
		f.v2Mu.RLock()
		store := f.v2
		var (
			installedCov  uint64
			installedTail uint64
			candidateTail uint64
		)
		if store != nil {
			installedCov = store.coverage
			installedTail = store.tail
			candidateTail, _ = store.expiredV2BoundaryLocked(targetTail)
		}
		f.v2Mu.RUnlock()

		durableCov := f.v2DurableCoverage.Load()
		diskTail, diskCov, err := durableV2StateOnDisk(f.datadir)
		if err != nil {
			return fmt.Errorf("inspect unresolved ancient V2 publication before tail expiry: %w", err)
		}
		if diskCov > durableCov {
			durableCov = diskCov
		}
		if durableCov > installedCov {
			return fmt.Errorf("cannot expire V2 tail while %w exists through %d (installed %d)", ErrUnresolvedV2Publication, durableCov, installedCov)
		}
		if diskTail > installedTail && candidateTail < diskTail {
			return fmt.Errorf("cannot expire V2 tail to %d below %w tail %d", candidateTail, ErrUnresolvedV2Publication, diskTail)
		}
	}
	return nil
}

// CanAdvanceExpiredV2Range performs a strictly non-mutating eligibility check
// for AdvanceExpiredV2Range(from, to).
func (f *Freezer) CanAdvanceExpiredV2Range(from, to uint64) error {
	if f == nil {
		return errors.New("ancient freezer is nil")
	}
	f.writeLock.RLock()
	defer f.writeLock.RUnlock()
	if f.closed.Load() {
		return errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return err
	}
	if f.readonly {
		return errReadOnly
	}
	if to <= from {
		return fmt.Errorf("ancient V2: expired range [%d,%d) must be non-empty", from, to)
	}
	installedCov := f.V2Coverage()
	installedTail := f.V2Tail()
	if f.hasUnresolvedV2Publication() {
		pendActive, pendFrom, pendTo := f.getPendingTailAdvance()
		if pendActive && pendFrom == from && pendTo == to {
			if !f.canAppendV2DirectLocked(from) {
				return fmt.Errorf("ancient V2: direct expiry at %d requires coverage %d", from, installedCov)
			}
			base := filepath.Join(f.datadir, "v2")
			maxManifestCov, err := maxV2ManifestCoverageOnDisk(f.datadir)
			if err != nil {
				return fmt.Errorf("inspect ancient V2 manifests before direct expiry retry: %w", err)
			}
			if maxManifestCov > from {
				return fmt.Errorf("ancient V2: cannot advance expired range [%d,%d) while %w exists through %d", from, to, ErrUnresolvedV2Publication, maxManifestCov)
			}
			tailState, hasTail, err := readV2TailState(base)
			if err != nil {
				return fmt.Errorf("inspect ancient V2 tail state before direct expiry retry: %w", err)
			}
			if hasTail && !(tailState.Tail == to && tailState.Head == to) && (tailState.Head > from || tailState.Tail > from) {
				return fmt.Errorf("ancient V2: %w tail state [%d,%d) conflicts with direct expiry [%d,%d)", ErrUnresolvedV2Publication, tailState.Tail, tailState.Head, from, to)
			}
			return nil
		}
		durableCov := f.v2DurableCoverage.Load()
		diskTail, diskCov, err := durableV2StateOnDisk(f.datadir)
		if err != nil {
			return fmt.Errorf("inspect unresolved ancient V2 publication before direct expiry: %w", err)
		}
		if diskCov > durableCov {
			durableCov = diskCov
		}
		if durableCov > installedCov {
			return fmt.Errorf("ancient V2: cannot advance expired range [%d,%d) while %w exists through %d (installed %d)", from, to, ErrUnresolvedV2Publication, durableCov, installedCov)
		}
		if diskTail > installedTail {
			if !(from == installedCov && diskTail <= from) {
				return fmt.Errorf("ancient V2: cannot advance expired range [%d,%d) while %w tail %d exceeds installed tail %d", from, to, ErrUnresolvedV2Publication, diskTail, installedTail)
			}
		}
	}
	if !f.canAppendV2DirectLocked(from) {
		return fmt.Errorf("ancient V2: direct expiry at %d requires coverage %d", from, installedCov)
	}
	f.v2Mu.RLock()
	store := f.v2
	var (
		currentTail uint64
		alignedTail uint64
	)
	if store != nil {
		currentTail = store.tail
		if currentTail < from {
			alignedTail, _ = store.expiredV2BoundaryLocked(from)
		}
	}
	f.v2Mu.RUnlock()
	if store == nil {
		return errors.New("ancient V2 store is closed")
	}
	if currentTail < from && alignedTail != from {
		return fmt.Errorf("ancient V2: could not expire retained segments to %d (reached %d)", from, alignedTail)
	}
	return nil
}

func syncExistingAncestors(fromDir string) error {
	var chain []string
	cur := filepath.Clean(fromDir)
	for {
		chain = append(chain, cur)
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	for i := len(chain) - 1; i >= 0; i-- {
		dir := chain[i]
		if err := atomicRenameSyncDir(dir); err != nil {
			if i >= 1 && isReadOnlyFSErr(err) {
				continue
			}
			return err
		}
	}
	return nil
}

func ensureFreezerDir(cleanDir string, readonly bool) error {
	if readonly {
		info, err := os.Stat(cleanDir)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("ancient datadir %q is not a directory", cleanDir)
		}
		return nil
	}
	absDir, err := filepath.Abs(cleanDir)
	if err != nil {
		return err
	}
	absDir = filepath.Clean(absDir)
	var (
		createdAncestors []string
		existingAncestor string
	)
	probe := absDir
	for {
		if _, err := os.Stat(probe); err == nil {
			existingAncestor = probe
			break
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		parent := filepath.Dir(probe)
		if parent == probe {
			existingAncestor = probe
			break
		}
		createdAncestors = append(createdAncestors, probe)
		probe = parent
	}
	if len(createdAncestors) > 0 {
		if existingAncestor != "" {
			if err := syncExistingAncestors(existingAncestor); err != nil {
				return err
			}
		}
		created := make([]string, 0, len(createdAncestors))
		cleanupCreated := func() {
			for i := len(created) - 1; i >= 0; i-- {
				_ = os.Remove(created[i])
			}
		}
		for i := len(createdAncestors) - 1; i >= 0; i-- {
			dir := createdAncestors[i]
			if err := os.Mkdir(dir, 0755); err != nil {
				if errors.Is(err, os.ErrExist) {
					if info, statErr := os.Stat(dir); statErr == nil && info.IsDir() {
						if parent := filepath.Dir(dir); parent != dir {
							if syncErr := atomicRenameSyncDir(parent); syncErr != nil {
								cleanupCreated()
								return syncErr
							}
						}
						continue
					}
				}
				cleanupCreated()
				return err
			}
			created = append(created, dir)
			if parent := filepath.Dir(dir); parent != dir {
				if err := atomicRenameSyncDir(parent); err != nil {
					cleanupCreated()
					return err
				}
			}
		}
		if err := atomicRenameSyncDir(absDir); err != nil {
			cleanupCreated()
			return err
		}
		return nil
	}
	info, err := os.Stat(absDir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("ancient datadir %q is not a directory", cleanDir)
	}
	return syncExistingAncestors(absDir)
}

// Stats is a stable, read-only snapshot of freezer-wide and per-table bounds.
type Stats struct {
	Datadir                 string
	ReadOnly                bool
	Head                    uint64
	Tail                    uint64
	V2Tail                  uint64
	V2Coverage              uint64
	PendingManifestRewrite  bool
	PendingDirectExpiry     bool
	PendingDirectExpiryFrom uint64
	PendingDirectExpiryTo   uint64
	Tables                  []TableStats
	Repair                  RepairStats
}

// RepairStats is retained for diagnostic struct compatibility (always empty in pure-V2).
type RepairStats struct {
	Applied    bool               `json:"applied"`
	TargetHead uint64             `json:"targetHead"`
	TargetTail uint64             `json:"targetTail"`
	RecordedAt string             `json:"recordedAt,omitempty"`
	Tables     []TableRepairStats `json:"tables,omitempty"`
}

// TableRepairStats is retained for diagnostic struct compatibility.
type TableRepairStats struct {
	Name             string `json:"name"`
	HeadBefore       uint64 `json:"headBefore"`
	HeadAfter        uint64 `json:"headAfter"`
	HiddenTailBefore uint64 `json:"hiddenTailBefore"`
	HiddenTailAfter  uint64 `json:"hiddenTailAfter"`
}

// TableStats describes one freezer table's storage bounds.
type TableStats struct {
	Name         string
	Head         uint64
	PhysicalTail uint64
	HiddenTail   uint64
	Prunable     bool
	NoSnappy     bool
	TailFile     uint32
	HeadFile     uint32
	HeadBytes    int64
	VisibleSize  uint64
	HiddenSize   uint64
	V2Size       uint64
}

// NewFreezer opens a pure-V2 ancient freezer rooted at datadir.
func NewFreezer(datadir string, namespace string, readonly bool, _ uint32, tables map[string]TableConfig) (*Freezer, error) {
	readMeter := metrics.NewRegisteredMeter(namespace+"ancient/read", nil)
	writeMeter := metrics.NewRegisteredMeter(namespace+"ancient/write", nil)
	sizeGauge := metrics.NewRegisteredGauge(namespace+"ancient/size", nil)
	cleanDir := filepath.Clean(datadir)
	if info, err := os.Lstat(cleanDir); !os.IsNotExist(err) {
		if info == nil {
			freezerLog.Warn("Could not Lstat ancient database", "path", datadir)
			return nil, errors.New("lstat failed")
		}
		if info.Mode()&os.ModeSymlink != 0 {
			freezerLog.Warn("Symlink ancient database unsupported", "path", datadir)
			return nil, errSymlinkDatadir
		}
	}
	if absDir, absErr := filepath.Abs(cleanDir); absErr != nil {
		return nil, fmt.Errorf("resolve absolute ancient datadir %q: %w", datadir, absErr)
	} else {
		cleanDir = absDir
	}
	if err := ensureFreezerDir(cleanDir, readonly); err != nil {
		return nil, err
	}
	flockFile := filepath.Join(cleanDir, "FLOCK")
	lock := flock.New(flockFile)
	tryLock := lock.TryLock
	if readonly {
		tryLock = lock.TryRLock
	}
	if locked, err := tryLock(); err != nil {
		return nil, err
	} else if !locked {
		return nil, errors.New("locking failed")
	}

	if err := validateNoNonEmptyLegacyV1Tables(cleanDir); err != nil {
		_ = lock.Unlock()
		return nil, err
	}

	tableConfigs := make(map[string]TableConfig, len(tables))
	configuredTables := make(map[string]struct{}, len(tables))
	for name, cfg := range tables {
		tableConfigs[name] = cfg
		configuredTables[name] = struct{}{}
	}
	v2Store, err := openV2Store(cleanDir)
	if err != nil {
		_ = lock.Unlock()
		return nil, fmt.Errorf("open ancient V2: %w", err)
	}
	if err := validateV2StoreTableSet(v2Store, configuredTables); err != nil {
		_ = v2Store.Close()
		_ = lock.Unlock()
		return nil, err
	}
	txIndex, err := OpenTransactionIndexStore(cleanDir)
	if err != nil {
		_ = v2Store.Close()
		_ = lock.Unlock()
		return nil, fmt.Errorf("open ancient transaction index: %w", err)
	}
	if coverage := txIndex.Coverage(); coverage > v2Store.coverage {
		_ = txIndex.Close()
		_ = v2Store.Close()
		_ = lock.Unlock()
		return nil, fmt.Errorf("transaction index coverage %d exceeds ancient V2 coverage %d", coverage, v2Store.coverage)
	}
	var (
		hasPendingTxExpiry     bool
		authorizedStartupFloor uint64
	)
	if v2Store != nil {
		authorizedStartupFloor = v2Store.tail
	}
	if !readonly {
		pendingExp, hasPending, pErr := readTransactionIndexPendingExpiry(cleanDir)
		if pErr != nil {
			_ = txIndex.Close()
			_ = v2Store.Close()
			_ = lock.Unlock()
			return nil, pErr
		}
		if hasPending {
			if pendingExp.AuthorizedTail > v2Store.coverage {
				_ = txIndex.Close()
				_ = v2Store.Close()
				_ = lock.Unlock()
				return nil, fmt.Errorf("transaction index pending expiry tail %d exceeds ancient V2 coverage %d", pendingExp.AuthorizedTail, v2Store.coverage)
			}
			hasPendingTxExpiry = true
			if pendingExp.AuthorizedTail > authorizedStartupFloor {
				authorizedStartupFloor = pendingExp.AuthorizedTail
			}
			if txIndex != nil && txIndex.Tail() > authorizedStartupFloor {
				_ = txIndex.Close()
				_ = v2Store.Close()
				_ = lock.Unlock()
				return nil, fmt.Errorf("transaction index tail %d exceeds authorized tail %d", txIndex.Tail(), authorizedStartupFloor)
			}
		}
		if err := checkUnexplainedAdvancedTransactionIndexTail(cleanDir, txIndex, authorizedStartupFloor); err != nil {
			_ = txIndex.Close()
			_ = v2Store.Close()
			_ = lock.Unlock()
			return nil, err
		}
	}

	freezer := &Freezer{
		datadir:           cleanDir,
		readonly:          readonly,
		tables:            tableConfigs,
		v2:                v2Store,
		txIndex:           txIndex,
		v2ExpiredSyncDirs: make(map[string]struct{}),
		readMeter:         readMeter,
		writeMeter:        writeMeter,
		sizeGauge:         sizeGauge,
		instanceLock:      lock,
	}
	freezer.v2OrphanTempsDirty.Store(true)
	if freezer.v2 != nil {
		freezer.head.Store(freezer.v2.coverage)
		freezer.v2Tail.Store(freezer.v2.tail)
		freezer.v2DurableCoverage.Store(freezer.v2.coverage)
	}
	if freezer.txIndex != nil {
		freezer.v2DurableTxIndexCoverage.Store(freezer.txIndex.Coverage())
	}
	closeOnErr := func() {
		if freezer.txIndex != nil {
			_ = freezer.txIndex.Close()
		}
		if freezer.v2 != nil {
			_ = freezer.v2.Close()
		}
		_ = lock.Unlock()
	}

	if !readonly {
		if freezer.v2 != nil && (freezer.v2.coverage > 0 || freezer.v2.tail > 0) {
			tableNames := freezer.sortedTableNames()
			if err := syncPublishedV2Dirs(cleanDir, tableNames, freezer.v2, nil); err != nil {
				closeOnErr()
				return nil, err
			}
			if removed, cleanupErr := cleanupSupersededTxInfoFiles(freezer.v2.base, freezer.v2); cleanupErr != nil {
				closeOnErr()
				return nil, cleanupErr
			} else if removed > 0 {
				freezerLog.Info("Cleaned superseded ancient V2 tx_infos segments", "db", cleanDir, "segments", removed)
			}
		}
		if freezer.txIndex != nil && (freezer.txIndex.Coverage() > 0 || freezer.txIndex.Tail() > 0) {
			if err := syncPublishedTransactionIndexDirs(cleanDir, freezer.txIndex); err != nil {
				closeOnErr()
				return nil, err
			}
		}
		if freezer.v2 != nil && freezer.v2.tail > 0 {
			if removed, cleanupErr := cleanupExpiredV2FilesWithPendingForTables(freezer.v2.base, freezer.v2.tail, freezer.v2ExpiredSyncDirs, configuredTables); cleanupErr != nil {
				freezer.v2ExpiredSyncPending.Store(true)
				freezerLog.Warn("Expired ancient V2 cleanup failed", "db", cleanDir, "err", cleanupErr)
			} else {
				freezer.v2ExpiredSyncPending.Store(len(freezer.v2ExpiredSyncDirs) > 0)
				if removed > 0 {
					freezerLog.Info("Cleaned expired ancient V2 segments", "db", cleanDir, "segments", removed, "tail", freezer.v2.tail)
				}
			}
			if freezer.txIndex != nil && freezer.txIndex.Tail() < freezer.v2.tail {
				liveTxTail := freezer.txIndex.Tail()
				liveTxCov := freezer.txIndex.Coverage()
				authorizedTail, effectiveTarget, needsWrite, authErr := planTransactionIndexTailExpiry(cleanDir, liveTxTail, liveTxCov, freezer.v2.tail, freezer.v2.coverage)
				if authErr != nil {
					freezerLog.Warn("Reconcile expired tx-index tail rejected", "db", cleanDir, "tail", freezer.v2.tail, "err", authErr)
				} else {
					var (
						newTxTail = authorizedTail
						changed   bool
						expErr    error
					)
					if needsWrite {
						newTxTail, _, changed, expErr = expireTransactionIndexTail(cleanDir, effectiveTarget)
					}
					if expErr != nil {
						freezerLog.Warn("Reconcile expired tx-index tail failed", "db", cleanDir, "tail", freezer.v2.tail, "err", expErr)
					} else if newTxTail != authorizedTail {
						freezerLog.Warn("Reconciled tx-index tail diverged from authorized tail", "db", cleanDir, "got", newTxTail, "want", authorizedTail)
					} else if changed || authorizedTail != liveTxTail {
						if refreshed, openErr := OpenTransactionIndexStore(cleanDir); openErr == nil {
							minCov := liveTxCov
							if authorizedTail > minCov {
								minCov = authorizedTail
							}
							if valErr := validateReplacementTxIndex("reconcile startup expired transaction index", refreshed, authorizedTail, minCov, freezer.v2.coverage); valErr != nil {
								_ = refreshed.Close()
								freezerLog.Warn("Reconciled tx-index rejected", "db", cleanDir, "tail", freezer.v2.tail, "err", valErr)
							} else if syncErr := syncPublishedTransactionIndexDirs(cleanDir, refreshed); syncErr != nil {
								_ = refreshed.Close()
								freezerLog.Warn("Sync reconciled tx-index dirs failed", "db", cleanDir, "tail", freezer.v2.tail, "err", syncErr)
							} else {
								_ = freezer.txIndex.Close()
								freezer.txIndex = refreshed
								freezer.recordDurableTxIndexCoverage(refreshed.Coverage())
							}
						}
					}
				}
			}
		}
		startupExpiredFloor := authorizedStartupFloor
		var startupV2Tail uint64
		if freezer.v2 != nil {
			startupV2Tail = freezer.v2.tail
			if startupV2Tail > startupExpiredFloor {
				startupExpiredFloor = startupV2Tail
			}
		}
		cleanup, cleanupErr := cleanupUnreferencedTransactionIndexRunsWithFloor(context.Background(), cleanDir, freezer.txIndex, startupExpiredFloor, hasPendingTxExpiry)
		if cleanupErr != nil {
			freezer.txIndexCleanupPending.Store(true)
			freezerLog.Warn("Orphan tx-index cleanup failed", "db", datadir, "err", cleanupErr)
		} else {
			if hasPendingTxExpiry {
				_, _, _, hasRetainedOverlap, checkErr := findUnexplainedAdvancedTransactionIndexRun(cleanDir, freezer.txIndex, startupV2Tail)
				if checkErr != nil {
					freezer.txIndexCleanupPending.Store(true)
					freezerLog.Warn("Inspect pending tx-index expiry runs failed", "db", datadir, "err", checkErr)
				} else if !hasRetainedOverlap {
					if clearErr := clearTransactionIndexPendingExpiry(cleanDir, true); clearErr != nil {
						freezer.txIndexCleanupPending.Store(true)
						freezerLog.Warn("Clear pending tx-index expiry marker failed", "db", datadir, "err", clearErr)
					}
				}
			}
			if cleanup.Files > 0 {
				freezerLog.Info("Cleaned orphan tx-index runs", "db", datadir, "files", cleanup.Files, "size", gtronlog.Bytes(cleanup.Bytes))
			}
		}
	}

	freezer.updateSizeGaugeLocked()
	registerOpenWritableFreezer(freezer)
	freezerLog.Info("Ancient database opened", "db", datadir, "readonly", readonly)
	return freezer, nil
}

// Close terminates the chain freezer, closing all V2 segment and index files.
func (f *Freezer) Close() error {
	if hook := f.testBeforeCloseLock; hook != nil {
		hook()
	}
	f.v2BuildMu.Lock()
	defer f.v2BuildMu.Unlock()
	f.txCompactMu.Lock()
	defer f.txCompactMu.Unlock()
	f.v2Migrate.Lock()
	defer f.v2Migrate.Unlock()
	f.writeLock.Lock()
	defer f.writeLock.Unlock()

	var errs []error
	f.closeOnce.Do(func() {
		if recoveryErr := f.checkRecoveryErr(); recoveryErr != nil {
			errs = append(errs, recoveryErr)
		}
		f.v2Mu.Lock()
		f.closed.Store(true)
		unregisterOpenWritableFreezer(f)
		oldV2 := f.v2
		f.v2 = nil
		f.txIndexMu.Lock()
		oldTxIndex := f.txIndex
		f.txIndex = nil
		f.txIndexMu.Unlock()
		f.v2Mu.Unlock()
		if oldV2 != nil {
			if err := oldV2.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if oldTxIndex != nil {
			if err := oldTxIndex.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if err := f.instanceLock.Unlock(); err != nil {
			errs = append(errs, err)
		}
	})
	return errors.Join(errs...)
}

// TransactionIndexCandidates returns truncated-fingerprint matches. Callers
// must verify the full hash against the canonical block body.
func (f *Freezer) TransactionIndexCandidates(hash [32]byte) ([]uint64, error) {
	if f == nil {
		return nil, nil
	}
	if err := f.checkRecoveryErr(); err != nil {
		return nil, err
	}
	f.txIndexMu.RLock()
	defer f.txIndexMu.RUnlock()
	if f.txIndex == nil {
		return nil, nil
	}
	return f.txIndex.Candidates(hash)
}

// TransactionIndexCandidatesSince returns truncated-fingerprint matches from
// runs covering blocks >= minBlock.
func (f *Freezer) TransactionIndexCandidatesSince(hash [32]byte, minBlock uint64) ([]uint64, error) {
	if f == nil {
		return nil, nil
	}
	if err := f.checkRecoveryErr(); err != nil {
		return nil, err
	}
	f.txIndexMu.RLock()
	defer f.txIndexMu.RUnlock()
	if f.txIndex == nil {
		return nil, nil
	}
	return f.txIndex.CandidatesSince(hash, minBlock)
}

func (f *Freezer) TransactionIndexCoverage() uint64 {
	if f == nil {
		return 0
	}
	f.txIndexMu.RLock()
	defer f.txIndexMu.RUnlock()
	if f.txIndex == nil {
		return 0
	}
	return f.txIndex.Coverage()
}

func (f *Freezer) TransactionIndexTail() uint64 {
	if f == nil {
		return 0
	}
	f.txIndexMu.RLock()
	defer f.txIndexMu.RUnlock()
	if f.txIndex == nil {
		return 0
	}
	return f.txIndex.Tail()
}

// PublishTransactionIndexRun publishes a verified contiguous run and refreshes
// the live reader before covered hot rows may be removed.
func (f *Freezer) PublishTransactionIndexRun(result TransactionIndexBuildResult) error {
	f.v2Migrate.Lock()
	defer f.v2Migrate.Unlock()
	f.writeLock.RLock()
	defer f.writeLock.RUnlock()
	if f.closed.Load() {
		return errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return err
	}
	if f.readonly {
		return errReadOnly
	}
	if result.EndBlock > f.V2Coverage() {
		return fmt.Errorf("transaction index end %d exceeds V2 coverage %d", result.EndBlock, f.V2Coverage())
	}
	current := f.txIndex
	if err := validateSelectedTransactionIndexStore(f.datadir, current); err != nil {
		var prevTail, prevCov uint64
		if current != nil {
			prevTail, prevCov = current.Tail(), current.Coverage()
		}
		var openErr error
		current, openErr = OpenTransactionIndexStore(f.datadir)
		if openErr != nil {
			return openErr
		}
		if err := validateReplacementTxIndex("transaction index publish reload", current, prevTail, prevCov, f.V2Coverage()); err != nil {
			_ = current.Close()
			return err
		}
		if syncErr := syncPublishedTransactionIndexDirs(f.datadir, current); syncErr != nil {
			_ = current.Close()
			return syncErr
		}
		f.replaceTransactionIndexStore(current)
	}
	if current.Coverage() == result.EndBlock {
		if err := verifyTransactionIndexBuildResult(f.datadir, result); err != nil {
			return err
		}
		if err := f.syncLiveTransactionIndexDirs(); err != nil {
			return err
		}
		return nil
	}
	if current.Coverage() != result.StartBlock {
		return fmt.Errorf("transaction index publish: live coverage %d does not match run start %d", current.Coverage(), result.StartBlock)
	}
	if err := PublishTransactionIndexRun(f.datadir, result); err != nil {
		return err
	}
	f.recordDurableTxIndexCoverage(result.EndBlock)
	run, err := OpenTransactionIndexRun(result.Path)
	if err != nil {
		return err
	}
	f.v2Mu.Lock()
	f.txIndexMu.Lock()
	if f.txIndex != current {
		f.txIndexMu.Unlock()
		f.v2Mu.Unlock()
		_ = run.Close()
		return errors.New("transaction index publish: live store changed during installation")
	}
	current.runs = append(current.runs, run)
	current.manifestRuns = append(current.manifestRuns, transactionIndexManifestRunForResult(result))
	current.coverage = result.EndBlock
	f.txIndexMu.Unlock()
	f.v2Mu.Unlock()
	return nil
}

func (f *Freezer) HasBoundedTransactionIndexCompaction(maxRows uint64) bool {
	if f == nil || f.checkRecoveryErr() != nil {
		return false
	}
	f.v2Mu.RLock()
	defer f.v2Mu.RUnlock()
	if f.readonly || f.txIndex == nil {
		return false
	}
	if f.txIndexCleanupPending.Load() {
		return true
	}
	if len(f.txIndex.manifestRuns) < 2 {
		return false
	}
	_, ok := selectTransactionIndexMergePair(transactionIndexManifest{Runs: f.txIndex.manifestRuns}, maxRows)
	return ok
}

// TransactionIndexCompactStats summarizes one transaction-index compaction or
// orphan-run cleanup pass.
type TransactionIndexCompactStats struct {
	Merged        bool
	StartBlock    uint64
	EndBlock      uint64
	Rows          uint64
	FileBytes     uint64
	RemainingRuns int
	CleanedFiles  int
}

func (f *Freezer) CompactTransactionIndexTail() (bool, error) {
	return f.CompactTransactionIndexTailContext(context.Background())
}

func (f *Freezer) CompactTransactionIndexTailContext(ctx context.Context) (bool, error) {
	stats, err := f.CompactTransactionIndexTailWithStatsContext(ctx)
	return stats.Merged || stats.CleanedFiles > 0, err
}

func (f *Freezer) CompactTransactionIndexTailWithStatsContext(ctx context.Context) (TransactionIndexCompactStats, error) {
	return f.compactTransactionIndexWithStatsContext(ctx, 0)
}

func (f *Freezer) CompactTransactionIndexBoundedContext(ctx context.Context, maxRows uint64) (bool, error) {
	stats, err := f.CompactTransactionIndexBoundedWithStatsContext(ctx, maxRows)
	return stats.Merged || stats.CleanedFiles > 0, err
}

func (f *Freezer) CompactTransactionIndexBoundedWithStatsContext(ctx context.Context, maxRows uint64) (TransactionIndexCompactStats, error) {
	return f.compactTransactionIndexWithStatsContext(ctx, maxRows)
}

// TransactionIndexRunCount returns the number of active immutable .gtxi runs
// installed in the live TransactionIndexStore.
func (f *Freezer) TransactionIndexRunCount() int {
	if f == nil {
		return 0
	}
	f.v2Mu.RLock()
	defer f.v2Mu.RUnlock()
	f.txIndexMu.RLock()
	defer f.txIndexMu.RUnlock()
	if f.txIndex == nil {
		return 0
	}
	return len(f.txIndex.runs)
}

func (f *Freezer) compactTransactionIndexWithStatsContext(ctx context.Context, maxRows uint64) (TransactionIndexCompactStats, error) {
	var stats TransactionIndexCompactStats
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return stats, err
	}
	// Serialize concurrent tx-index compactions on txCompactMu rather than
	// holding v2Migrate across the entire multi-second read/merge/verify phase.
	// v2Migrate is acquired only briefly for initial reconciliation and final
	// manifest CAS + live run swap.
	f.txCompactMu.Lock()
	defer f.txCompactMu.Unlock()
	if f.readonly {
		return stats, errReadOnly
	}

	// Phase 1: brief v2Migrate lock to reconcile any pending reload or orphan cleanup.
	if err := func() error {
		f.v2Migrate.Lock()
		defer f.v2Migrate.Unlock()
		return f.withRecoveryCheckReadLock(false, func() error {
			current := f.txIndex
			var reloadedFloor uint64
			reloadedAuthorized := false
			if err := validateSelectedTransactionIndexStoreContext(ctx, f.datadir, current); err != nil {
				var prevTail, prevCov uint64
				if current != nil {
					prevTail, prevCov = current.Tail(), current.Coverage()
				}
				if durCov := f.v2DurableTxIndexCoverage.Load(); durCov > prevCov {
					prevCov = durCov
				}
				v2Cov := f.V2Coverage()
				maxAuthorizedTail := f.V2Tail()
				if prevTail > maxAuthorizedTail {
					maxAuthorizedTail = prevTail
				}
				pendingExp, hasPending, pErr := readTransactionIndexPendingExpiry(f.datadir)
				if pErr != nil {
					return pErr
				}
				if hasPending {
					if pendingExp.AuthorizedTail > v2Cov {
						return fmt.Errorf("transaction index pending expiry tail %d exceeds ancient V2 coverage %d", pendingExp.AuthorizedTail, v2Cov)
					}
					if pendingExp.AuthorizedTail > maxAuthorizedTail {
						maxAuthorizedTail = pendingExp.AuthorizedTail
					}
				}
				var openErr error
				current, openErr = OpenTransactionIndexStore(f.datadir)
				if openErr != nil {
					return openErr
				}
				expectedTail := prevTail
				minCov := prevCov
				if gotTail := current.Tail(); gotTail > prevTail && gotTail <= maxAuthorizedTail {
					expectedTail = gotTail
					if expectedTail > minCov {
						minCov = expectedTail
					}
					reloadedFloor = expectedTail
					reloadedAuthorized = true
				}
				if err := validateReplacementTxIndex("transaction index compact reload", current, expectedTail, minCov, v2Cov); err != nil {
					_ = current.Close()
					return err
				}
				if syncErr := syncPublishedTransactionIndexDirs(f.datadir, current); syncErr != nil {
					_ = current.Close()
					return syncErr
				}
				f.replaceTransactionIndexStore(current)
				f.recordDurableTxIndexCoverage(current.Coverage())
			}
			prePending := f.txIndexCleanupPending.Load() || reloadedAuthorized
			cleanup, cleanupErr := f.cleanupTxIndexOrphansWithPending(ctx, current, reloadedFloor, prePending)
			stats.CleanedFiles = cleanup.Files
			if cleanupErr != nil {
				f.txIndexCleanupPending.Store(true)
				return cleanupErr
			}
			if prePending {
				f.txIndexCleanupPending.Store(false)
			}
			return nil
		})
	}(); err != nil {
		return stats, err
	}
	if err := ctx.Err(); err != nil {
		return stats, err
	}

	// Phase 2: build + verify merged .gtxi COMPLETELY OFF v2Migrate & writeLock.
	prepared, ok, err := prepareTransactionIndexMergeContext(ctx, f.datadir, maxRows)
	if err != nil {
		f.txIndexCleanupPending.Store(true)
		return stats, err
	}
	if !ok {
		return stats, nil
	}

	// Phase 3: brief v2Migrate lock for block-range CAS manifest publish + live swap + cleanup.
	f.v2Migrate.Lock()
	defer f.v2Migrate.Unlock()
	published := false
	defer func() {
		if !published {
			if cleanErr := cleanupUnreferencedTransactionIndexRun(f.datadir, prepared.result.Path); cleanErr != nil {
				f.txIndexCleanupPending.Store(true)
			}
		}
	}()
	if err := ctx.Err(); err != nil {
		return stats, err
	}
	var outcome transactionIndexMergeOutcome
	if err := f.withRecoveryCheckReadLock(false, func() error {
		mergedDecl, mergeIdx, pubErr := publishPreparedTransactionIndexMergeContext(ctx, f.datadir, prepared)
		if pubErr != nil {
			return pubErr
		}
		published = true
		outcome = transactionIndexMergeOutcome{
			result:     prepared.result,
			mergeAt:    mergeIdx,
			left:       prepared.left,
			right:      prepared.right,
			mergedDecl: mergedDecl,
			obsolete:   prepared.obsolete,
		}
		return nil
	}); err != nil {
		return stats, err
	}
	if err := ctx.Err(); err != nil {
		stats.Merged = true
		return stats, err
	}
	if err := f.withRecoveryCheckReadLock(false, func() error {
		current := f.txIndex
		swapped := false
		if mergedRun, openErr := OpenTransactionIndexRun(outcome.result.Path); openErr == nil {
			var oldLeft, oldRight *TransactionIndexRun
			f.v2Mu.Lock()
			f.txIndexMu.Lock()
			if f.txIndex == current && current != nil && len(current.runs) == len(current.manifestRuns) {
				if liveIdx, found := findAdjacentTransactionIndexRuns(current.manifestRuns, outcome.left, outcome.right); found {
					oldLeft, oldRight = current.runs[liveIdx], current.runs[liveIdx+1]
					newRuns := make([]*TransactionIndexRun, 0, len(current.runs)-1)
					newRuns = append(newRuns, current.runs[:liveIdx]...)
					newRuns = append(newRuns, mergedRun)
					newRuns = append(newRuns, current.runs[liveIdx+2:]...)
					newManifest := make([]transactionIndexManifestRun, 0, len(current.manifestRuns)-1)
					newManifest = append(newManifest, current.manifestRuns[:liveIdx]...)
					newManifest = append(newManifest, outcome.mergedDecl)
					newManifest = append(newManifest, current.manifestRuns[liveIdx+2:]...)
					current.runs = newRuns
					current.manifestRuns = newManifest
					swapped = true
				}
			}
			f.txIndexMu.Unlock()
			f.v2Mu.Unlock()
			if swapped {
				_ = oldLeft.Close()
				_ = oldRight.Close()
			} else {
				_ = mergedRun.Close()
			}
		}
		if !swapped {
			var prevTail, prevCov uint64
			f.v2Mu.RLock()
			if f.txIndex != nil {
				prevTail, prevCov = f.txIndex.Tail(), f.txIndex.Coverage()
			}
			f.v2Mu.RUnlock()
			store, openErr := OpenTransactionIndexStore(f.datadir)
			if openErr != nil {
				return openErr
			}
			if err := validateReplacementTxIndex("transaction index compact fallback reload", store, prevTail, prevCov, f.V2Coverage()); err != nil {
				_ = store.Close()
				return err
			}
			f.replaceTransactionIndexStore(store)
			current = store
		}
		f.v2Mu.RLock()
		if current != nil {
			stats.RemainingRuns = len(current.runs)
		}
		f.v2Mu.RUnlock()
		stats.Merged = true
		stats.StartBlock = outcome.result.StartBlock
		stats.EndBlock = outcome.result.EndBlock
		stats.Rows = outcome.result.Rows
		stats.FileBytes = outcome.result.FileBytes
		postCleanup, cleanupErr := f.cleanupTxIndexOrphansWithPending(ctx, current, 0, f.txIndexCleanupPending.Load())
		stats.CleanedFiles += postCleanup.Files
		if cleanupErr != nil {
			f.txIndexCleanupPending.Store(true)
			return cleanupErr
		}
		f.txIndexCleanupPending.Store(false)
		return nil
	}); err != nil {
		return stats, err
	}
	return stats, nil
}

func (f *Freezer) replaceTransactionIndexStore(store *TransactionIndexStore) {
	f.v2Mu.Lock()
	f.txIndexMu.Lock()
	old := f.txIndex
	f.txIndex = store
	f.txIndexMu.Unlock()
	f.v2Mu.Unlock()
	if old != nil {
		_ = old.Close()
	}
}

// AncientDatadir returns the path of the ancient store.
func (f *Freezer) AncientDatadir() (string, error) {
	return f.datadir, nil
}

// Ancient retrieves an ancient binary blob from the immutable V2 segments.
func (f *Freezer) Ancient(kind string, number uint64) ([]byte, error) {
	return f.ancientRead(kind, number, false)
}

// AncientNoCopy returns an immutable view into a decoded V2 frame. Callers must
// not mutate the returned bytes.
func (f *Freezer) AncientNoCopy(kind string, number uint64) ([]byte, error) {
	return f.ancientRead(kind, number, true)
}

func (f *Freezer) ancientRead(kind string, number uint64, noCopy bool) ([]byte, error) {
	if f.closed.Load() {
		return nil, errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return nil, err
	}
	if _, ok := f.tables[kind]; !ok {
		return nil, errUnknownTable
	}
	if number < f.V2Tail() {
		return nil, errOutOfBounds
	}
	f.v2Mu.RLock()
	if f.closed.Load() {
		f.v2Mu.RUnlock()
		return nil, errClosed
	}
	store := f.v2
	if store == nil {
		f.v2Mu.RUnlock()
		return nil, errOutOfBounds
	}
	segment, ok := store.find(kind, number)
	if !ok {
		f.v2Mu.RUnlock()
		return nil, errOutOfBounds
	}
	store.pin()
	segment.pin()
	f.v2Mu.RUnlock()

	defer store.unpin()
	defer segment.unpin()
	data, err := store.readSegmentRecord(segment, number, noCopy)
	if err == nil && len(data) > 0 {
		f.markReadBytes(int64(len(data)))
	}
	return data, err
}

// AncientRange retrieves multiple items in sequence, starting from 'start'.
func (f *Freezer) AncientRange(kind string, start, count, maxBytes uint64) ([][]byte, error) {
	if f.closed.Load() {
		return nil, errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return nil, err
	}
	if _, ok := f.tables[kind]; !ok {
		return nil, errUnknownTable
	}
	if count == 0 {
		return nil, nil
	}
	if start < f.V2Tail() {
		return nil, errOutOfBounds
	}
	var (
		leasedStore *v2Store
		v2Coverage  uint64
		segBuf      [4]*v2SegmentReader
		pinnedSegs  []*v2SegmentReader
	)
	f.v2Mu.RLock()
	if f.closed.Load() {
		f.v2Mu.RUnlock()
		return nil, errClosed
	}
	store := f.v2
	if store != nil && len(store.segments[kind]) > 0 && start < store.coverage {
		v2Coverage = store.coverage
		pinnedSegs = store.pinRangeSegmentsLocked(kind, start, count, segBuf[:0])
		if len(pinnedSegs) > 0 {
			store.pin()
			leasedStore = store
		}
	}
	f.v2Mu.RUnlock()

	if leasedStore == nil {
		return nil, errOutOfBounds
	}
	defer leasedStore.unpin()
	defer func() {
		for _, seg := range pinnedSegs {
			seg.unpin()
		}
	}()
	rows, err := leasedStore.readPinnedRange(pinnedSegs, start, count, maxBytes, v2Coverage)
	if err == nil && len(rows) > 0 && f.readMeter != nil {
		var total int64
		for _, row := range rows {
			if len(row) > 0 {
				if int64(len(row)) > math.MaxInt64-total {
					total = math.MaxInt64
					break
				}
				total += int64(len(row))
			}
		}
		f.markReadBytes(total)
	}
	return rows, err
}

// Ancients returns the length of the frozen items.
func (f *Freezer) Ancients() (uint64, error) {
	if f.closed.Load() {
		return 0, errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return 0, err
	}
	return f.head.Load(), nil
}

// AncientCount returns the number of items stored in the named table.
func (f *Freezer) AncientCount(kind string) (uint64, error) {
	if f.closed.Load() {
		return 0, errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return 0, err
	}
	if _, ok := f.tables[kind]; !ok {
		return 0, errUnknownTable
	}
	f.v2Mu.RLock()
	if f.closed.Load() {
		f.v2Mu.RUnlock()
		return 0, errClosed
	}
	var coverage uint64
	if f.v2 != nil && (f.v2.coverage == f.v2.tail || len(f.v2.segments[kind]) > 0) {
		coverage = f.v2.coverage
	}
	f.v2Mu.RUnlock()
	return coverage, nil
}

// HasAncient returns true if the named table has an entry at the given number.
func (f *Freezer) HasAncient(kind string, number uint64) (bool, error) {
	if f.closed.Load() {
		return false, errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return false, err
	}
	if _, ok := f.tables[kind]; !ok {
		return false, errUnknownTable
	}
	if number < f.V2Tail() {
		return false, nil
	}
	f.v2Mu.RLock()
	if f.closed.Load() {
		f.v2Mu.RUnlock()
		return false, errClosed
	}
	hasV2 := f.v2 != nil && f.v2.has(kind, number)
	f.v2Mu.RUnlock()
	return hasV2, nil
}

// Tail returns the number of the first stored item in the freezer.
func (f *Freezer) Tail() (uint64, error) {
	if f == nil {
		return 0, nil
	}
	if err := f.checkRecoveryErr(); err != nil {
		return 0, err
	}
	f.v2Mu.RLock()
	defer f.v2Mu.RUnlock()
	if f.closed.Load() {
		return 0, errClosed
	}
	if f.v2 != nil {
		return f.v2.tail, nil
	}
	return f.v2Tail.Load(), nil
}

// V2Tail is the first non-expired block in the immutable V2 store.
func (f *Freezer) V2Tail() uint64 {
	if f == nil {
		return 0
	}
	return f.v2Tail.Load()
}

// V2Coverage is the first block not covered by the contiguous immutable V2
// segment prefix.
func (f *Freezer) V2Coverage() uint64 {
	if f == nil {
		return 0
	}
	f.v2Mu.RLock()
	defer f.v2Mu.RUnlock()
	if f.v2 == nil {
		return 0
	}
	return f.v2.coverage
}

// CanAppendV2Direct reports whether start matches the current immutable V2
// coverage and logical head.
func (f *Freezer) CanAppendV2Direct(start uint64) bool {
	if f == nil || f.readonly || f.closed.Load() {
		return false
	}
	f.writeLock.RLock()
	defer f.writeLock.RUnlock()
	return f.canAppendV2DirectLocked(start)
}

// TryDirectV2AppendStatus observes the direct-append layout without waiting for
// a running migration.
func (f *Freezer) TryDirectV2AppendStatus() (coverage uint64, canAppend, observed bool) {
	if f == nil || f.readonly || f.closed.Load() {
		return 0, false, true
	}
	if !f.writeLock.TryRLock() {
		return 0, false, false
	}
	defer f.writeLock.RUnlock()
	if !f.v2Mu.TryRLock() {
		return 0, false, false
	}
	defer f.v2Mu.RUnlock()
	if f.closed.Load() {
		return 0, false, true
	}
	if f.v2 != nil {
		coverage = f.v2.coverage
	}
	return coverage, f.canAppendV2DirectWithCoverageLocked(coverage, coverage), true
}

func (f *Freezer) canAppendV2DirectLocked(start uint64) bool {
	return f.canAppendV2DirectWithCoverageLocked(start, f.V2Coverage())
}

func (f *Freezer) canAppendV2DirectWithCoverageLocked(start, coverage uint64) bool {
	if f.closed.Load() || f.checkRecoveryErr() != nil {
		return false
	}
	return f.head.Load() == start && coverage == start
}

// AncientSize returns the ancient size of the specified category.
func (f *Freezer) AncientSize(kind string) (uint64, error) {
	f.writeLock.RLock()
	defer f.writeLock.RUnlock()
	if err := f.checkRecoveryErr(); err != nil {
		return 0, err
	}
	if _, ok := f.tables[kind]; !ok {
		return 0, errUnknownTable
	}
	f.v2Mu.RLock()
	var size uint64
	if f.v2 != nil {
		size = f.v2.size(kind)
	}
	f.v2Mu.RUnlock()
	return size, nil
}

// Stats returns a point-in-time freezer status snapshot.
func (f *Freezer) Stats() (Stats, error) {
	if f.closed.Load() {
		return Stats{}, errClosed
	}
	f.writeLock.RLock()
	defer f.writeLock.RUnlock()
	if f.closed.Load() {
		return Stats{}, errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return Stats{}, err
	}
	head := f.head.Load()
	v2Tail := f.V2Tail()
	v2Cov := f.V2Coverage()
	pendDirect, pendFrom, pendTo := f.getPendingTailAdvance()
	stats := Stats{
		Datadir:                 f.datadir,
		ReadOnly:                f.readonly,
		Head:                    head,
		Tail:                    v2Tail,
		V2Tail:                  v2Tail,
		V2Coverage:              v2Cov,
		PendingDirectExpiry:     pendDirect,
		PendingDirectExpiryFrom: pendFrom,
		PendingDirectExpiryTo:   pendTo,
		Tables:                  make([]TableStats, 0, len(f.tables)),
	}
	for _, name := range f.sortedTableNames() {
		cfg := f.tables[name]
		var v2Size uint64
		f.v2Mu.RLock()
		if f.v2 != nil {
			v2Size = f.v2.size(name)
		}
		f.v2Mu.RUnlock()
		stats.Tables = append(stats.Tables, TableStats{
			Name:         name,
			Head:         head,
			PhysicalTail: v2Tail,
			HiddenTail:   v2Tail,
			Prunable:     cfg.Prunable,
			NoSnappy:     cfg.NoSnappy,
			VisibleSize:  v2Size,
			V2Size:       v2Size,
		})
	}
	return stats, nil
}

// updateSizeGaugeLocked publishes the total physical V2 bytes across all
// configured tables to the ancient/size gauge. Must be called with f.v2Mu held
// (or during single-threaded NewFreezer initialization). Read-only openers skip
// gauge mutation so diagnostic/CLI readers never clobber a writable node's gauge.
func (f *Freezer) updateSizeGaugeLocked() {
	if f == nil || f.readonly || f.sizeGauge == nil {
		return
	}
	var total uint64
	if f.v2 != nil {
		for name := range f.tables {
			sz := f.v2.size(name)
			if sz > math.MaxUint64-total {
				total = math.MaxUint64
				break
			}
			total += sz
		}
	}
	if total > math.MaxInt64 {
		total = math.MaxInt64
	}
	f.sizeGauge.Update(int64(total))
}

func (f *Freezer) markReadBytes(n int64) {
	if f == nil || f.readMeter == nil || n <= 0 {
		return
	}
	f.readMeter.Mark(n)
}

func (f *Freezer) markWriteBytes(n uint64) {
	if f == nil || f.writeMeter == nil || n == 0 {
		return
	}
	if n > math.MaxInt64 {
		n = math.MaxInt64
	}
	f.writeMeter.Mark(int64(n))
}

type v2WriteBatch struct {
	start     uint64
	next      map[string]uint64
	rows      map[string][][]byte
	writeSize int64
}

func newV2WriteBatch(tables map[string]TableConfig, start uint64) *v2WriteBatch {
	b := &v2WriteBatch{
		start: start,
		next:  make(map[string]uint64, len(tables)),
		rows:  make(map[string][][]byte, len(tables)),
	}
	for name := range tables {
		b.next[name] = start
	}
	return b
}

func (b *v2WriteBatch) AppendRaw(kind string, number uint64, item []byte) error {
	expected, ok := b.next[kind]
	if !ok {
		return errUnknownTable
	}
	if number != expected {
		return fmt.Errorf("%w: have %d, want %d", errOutOrderInsertion, number, expected)
	}
	b.rows[kind] = append(b.rows[kind], bytes.Clone(item))
	b.next[kind] = expected + 1
	b.writeSize += int64(len(item))
	return nil
}

func (b *v2WriteBatch) read(kind string, number uint64) ([]byte, error) {
	rows, ok := b.rows[kind]
	if !ok {
		return nil, errUnknownTable
	}
	if number < b.start || number >= b.start+uint64(len(rows)) {
		return nil, errOutOfBounds
	}
	return rows[number-b.start], nil
}

// ModifyAncients runs the given write operation atomically across all tables
// and publishes the appended rows directly as an immutable V2 segment family.
func (f *Freezer) ModifyAncients(fn func(AncientWriteOp) error) (writeSize int64, err error) {
	if f.readonly {
		return 0, errReadOnly
	}
	f.tailMutation.Lock()
	defer f.tailMutation.Unlock()
	f.v2Migrate.Lock()
	defer f.v2Migrate.Unlock()
	f.writeLock.Lock()
	defer f.writeLock.Unlock()

	if f.closed.Load() {
		return 0, errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return 0, err
	}
	if len(f.tables) == 0 {
		return 0, errors.New("ancient freezer has no configured tables")
	}
	curHead := f.head.Load()
	if f.hasUnresolvedV2Publication() {
		durableCov := f.v2DurableCoverage.Load()
		diskTail, diskCov, err := durableV2StateOnDisk(f.datadir)
		if err != nil {
			return 0, fmt.Errorf("inspect unresolved ancient V2 publication before append: %w", err)
		}
		if diskCov > durableCov {
			durableCov = diskCov
			f.recordDurableV2Coverage(diskCov)
		}
		if durableCov > curHead {
			return 0, fmt.Errorf("unresolved ancient V2 publication (%w) through %d blocks append at head %d", ErrUnresolvedV2Publication, durableCov, curHead)
		}
		if installedTail := f.V2Tail(); diskTail > installedTail {
			return 0, fmt.Errorf("unresolved ancient V2 publication (%w): tail %d exceeds installed tail %d", ErrUnresolvedV2Publication, diskTail, installedTail)
		}
		if durableCov <= f.V2Coverage() && diskTail <= f.V2Tail() {
			f.clearPendingV2Publication()
		}
	}

	batch := newV2WriteBatch(f.tables, curHead)
	f.mutationGeneration.Add(1)
	if err := fn(batch); err != nil {
		return 0, err
	}
	names := f.sortedTableNames()
	targetHead := batch.next[names[0]]
	for _, name := range names[1:] {
		if batch.next[name] != targetHead {
			return 0, fmt.Errorf("ancient freezer batch table %s at %d, want %d", name, batch.next[name], targetHead)
		}
	}
	count := targetHead - curHead
	if count == 0 {
		return 0, nil
	}
	frameBlocks := v2DefaultFrames
	if count < uint64(frameBlocks) {
		frameBlocks = uint32(count)
	}
	if err := f.publishDirectV2BatchLocked(curHead, count, frameBlocks, names, batch.read); err != nil {
		return 0, err
	}
	return batch.writeSize, nil
}

// TruncateHead rejects truncation below immutable V2 coverage and is a no-op
// when items is at or above the current head.
func (f *Freezer) TruncateHead(items uint64) (uint64, error) {
	if f.readonly {
		return 0, errReadOnly
	}
	f.v2Migrate.Lock()
	defer f.v2Migrate.Unlock()
	f.writeLock.Lock()
	defer f.writeLock.Unlock()
	if f.closed.Load() {
		return 0, errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return 0, err
	}

	coverage := f.V2Coverage()
	if recorded := f.v2DurableCoverage.Load(); recorded > coverage {
		coverage = recorded
	}
	if f.hasUnresolvedV2Publication() {
		diskTail, durableCoverage, err := durableV2StateOnDisk(f.datadir)
		if err != nil {
			return 0, fmt.Errorf("inspect durable ancient V2 coverage before head truncation: %w", err)
		}
		if durableCoverage > coverage {
			coverage = durableCoverage
			f.recordDurableV2Coverage(durableCoverage)
		} else if durableCoverage <= f.V2Coverage() && diskTail <= f.V2Tail() {
			f.clearPendingV2Publication()
		}
	}
	if items < coverage {
		return 0, fmt.Errorf("head truncation %d is below immutable V2 coverage %d", items, coverage)
	}
	return f.head.Load(), nil
}

// ExpirableV2Tail returns the exact segment-aligned V2 tail boundary that
// ExpireV2Tail(targetTail) would advance to without mutating the store.
func (f *Freezer) ExpirableV2Tail(targetTail uint64) uint64 {
	if f == nil || f.checkRecoveryErr() != nil {
		return 0
	}
	f.v2Mu.RLock()
	defer f.v2Mu.RUnlock()
	if f.v2 == nil {
		return 0
	}
	candidateTail, count := f.v2.expiredV2BoundaryLocked(targetTail)
	if count == 0 || candidateTail <= f.v2.tail {
		return f.v2.tail
	}
	return candidateTail
}

// ExpireV2Tail permanently drops complete leading immutable V2 segments whose
// block range ends at or below targetTail, updates durable v2/tail.json,
// unlinks the expired segment and manifest files, and expires matching
// transaction-index runs. Returns (oldTail, newTail, removedSegments, err).
func (f *Freezer) ExpireV2Tail(targetTail uint64) (uint64, uint64, int, error) {
	f.tailMutation.Lock()
	defer f.tailMutation.Unlock()
	f.v2Migrate.Lock()
	defer f.v2Migrate.Unlock()
	f.writeLock.Lock()
	defer f.writeLock.Unlock()
	if f.closed.Load() {
		return 0, 0, 0, errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return 0, 0, 0, err
	}
	return f.expireV2TailLocked(targetTail)
}

func (f *Freezer) expireV2TailLocked(targetTail uint64) (uint64, uint64, int, error) {
	if f.readonly {
		return 0, 0, 0, errReadOnly
	}
	if f.v2ExpiredSyncDirs == nil {
		f.v2ExpiredSyncDirs = make(map[string]struct{})
	}
	var unresolvedDiskTail uint64
	if f.hasUnresolvedV2Publication() {
		installedCov := f.V2Coverage()
		durableCov := f.v2DurableCoverage.Load()
		diskTail, diskCov, err := durableV2StateOnDisk(f.datadir)
		if err != nil {
			return 0, 0, 0, fmt.Errorf("inspect unresolved ancient V2 publication before tail expiry: %w", err)
		}
		if diskCov > durableCov {
			durableCov = diskCov
			f.recordDurableV2Coverage(diskCov)
		}
		if durableCov > installedCov {
			return 0, 0, 0, fmt.Errorf("cannot expire V2 tail while %w exists through %d (installed %d)", ErrUnresolvedV2Publication, durableCov, installedCov)
		}
		unresolvedDiskTail = diskTail
		if diskTail <= f.V2Tail() {
			f.clearPendingV2Publication()
		}
	}
	f.v2Mu.RLock()
	store := f.v2
	if store == nil {
		f.v2Mu.RUnlock()
		return 0, 0, 0, nil
	}
	oldTail := store.tail
	coverage := store.coverage
	candidateTail, count := store.expiredV2BoundaryLocked(targetTail)
	f.v2Mu.RUnlock()

	if unresolvedDiskTail > oldTail && candidateTail < unresolvedDiskTail {
		return oldTail, oldTail, 0, fmt.Errorf("cannot expire V2 tail to %d below %w tail %d", candidateTail, ErrUnresolvedV2Publication, unresolvedDiskTail)
	}
	if count == 0 || candidateTail <= oldTail {
		if oldTail > 0 || len(f.v2ExpiredSyncDirs) > 0 || f.v2ExpiredSyncPending.Load() {
			if _, err := cleanupExpiredV2FilesWithPendingForTables(store.base, oldTail, f.v2ExpiredSyncDirs, f.configuredTableSet()); err != nil {
				f.v2ExpiredSyncPending.Store(true)
				return oldTail, oldTail, 0, err
			}
			f.v2ExpiredSyncPending.Store(len(f.v2ExpiredSyncDirs) > 0)
			if oldTail > 0 && (f.TransactionIndexTail() < oldTail || f.txIndexCleanupPending.Load()) {
				if _, err := f.expireTransactionIndexTailLocked(oldTail); err != nil {
					return oldTail, oldTail, 0, err
				}
			}
		}
		return oldTail, oldTail, 0, nil
	}
	f.v2PublishPending.Store(true)
	f.mutationGeneration.Add(1)
	renamed, err := writeV2TailStateWithRenamed(store.base, v2TailState{
		Version: v2TailVersion,
		Tail:    candidateTail,
		Head:    coverage,
	})
	if err != nil {
		f.v2OrphanTempsDirty.Store(true)
		if !renamed && unresolvedDiskTail <= oldTail && f.v2DurableCoverage.Load() <= coverage {
			f.clearPendingV2Publication()
		}
		return oldTail, oldTail, 0, err
	}
	f.v2Mu.Lock()
	removedReaders, _, err := store.dropExpiredSegmentsLocked(candidateTail)
	if err == nil {
		f.v2Tail.Store(store.tail)
		f.v2PendingTailAdvance = false
		f.v2PendingTailAdvanceFrom = 0
		f.v2PendingTailAdvanceTo = 0
		f.v2PublishPending.Store(false)
		f.updateSizeGaugeLocked()
	}
	f.v2Mu.Unlock()
	if err != nil {
		return oldTail, oldTail, 0, err
	}
	f.mutationGeneration.Add(1)
	for _, reader := range removedReaders {
		_ = reader.Close()
	}
	if _, err := cleanupExpiredV2FilesWithPendingForTables(store.base, candidateTail, f.v2ExpiredSyncDirs, f.configuredTableSet()); err != nil {
		f.v2ExpiredSyncPending.Store(true)
		return oldTail, candidateTail, count, err
	}
	f.v2ExpiredSyncPending.Store(len(f.v2ExpiredSyncDirs) > 0)
	if _, err := f.expireTransactionIndexTailLocked(candidateTail); err != nil {
		return oldTail, candidateTail, count, err
	}
	return oldTail, candidateTail, count, nil
}

// AdvanceExpiredV2Range advances a direct-V2 freezer's durable logical tail and
// coverage across [from, to) without materializing Zstd segments or tx-index
// runs for blocks that are already outside the retention window.
func (f *Freezer) AdvanceExpiredV2Range(from, to uint64) error {
	f.tailMutation.Lock()
	defer f.tailMutation.Unlock()
	f.v2Migrate.Lock()
	defer f.v2Migrate.Unlock()
	f.writeLock.Lock()
	defer f.writeLock.Unlock()
	if f.closed.Load() {
		return errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return err
	}
	if f.readonly {
		return errReadOnly
	}
	if to <= from {
		return fmt.Errorf("ancient V2: expired range [%d,%d) must be non-empty", from, to)
	}
	if f.hasUnresolvedV2Publication() {
		installedCov := f.V2Coverage()
		installedTail := f.V2Tail()
		base := filepath.Join(f.datadir, "v2")
		pendActive, pendFrom, pendTo := f.getPendingTailAdvance()
		if pendActive && pendFrom == from && pendTo == to {
			if !f.canAppendV2DirectLocked(from) {
				return fmt.Errorf("ancient V2: direct expiry at %d requires coverage %d", from, installedCov)
			}
			maxManifestCov, err := maxV2ManifestCoverageOnDisk(f.datadir)
			if err != nil {
				return fmt.Errorf("inspect ancient V2 manifests before direct expiry retry: %w", err)
			}
			if maxManifestCov > from {
				return fmt.Errorf("ancient V2: cannot advance expired range [%d,%d) while %w exists through %d (installed %d)", from, to, ErrUnresolvedV2Publication, maxManifestCov, installedCov)
			}
			tailState, hasTail, err := readV2TailState(base)
			if err != nil {
				return fmt.Errorf("inspect ancient V2 tail state before direct expiry retry: %w", err)
			}
			if hasTail && tailState.Tail == to && tailState.Head == to {
				f.v2Mu.RLock()
				store := f.v2
				var curTail, curCov uint64
				if store != nil {
					curTail, curCov = store.tail, store.coverage
				}
				f.v2Mu.RUnlock()
				if store == nil {
					return errors.New("ancient V2 store is closed")
				}
				if curTail != from || curCov != from {
					return fmt.Errorf("ancient V2: pending direct expiry [%d,%d) conflicts with live store [%d,%d)", from, to, curTail, curCov)
				}
				if err := v2ReconcileSyncDir(base); err != nil {
					return fmt.Errorf("sync ancient V2 directory for pending tail state: %w", err)
				}
				if err := v2ReconcileSyncDir(f.datadir); err != nil {
					return fmt.Errorf("sync ancient root directory for pending V2 tail state: %w", err)
				}
				f.recordDurableV2Coverage(to)
				f.v2Mu.Lock()
				store.tail = to
				store.coverage = to
				f.head.Store(to)
				f.v2Tail.Store(to)
				f.v2PendingTailAdvance = false
				f.v2PendingTailAdvanceFrom = 0
				f.v2PendingTailAdvanceTo = 0
				f.v2PublishPending.Store(false)
				f.v2Mu.Unlock()
				f.mutationGeneration.Add(1)
				if _, err := f.expireTransactionIndexTailLocked(to); err != nil {
					return err
				}
				return nil
			}
			if hasTail && (tailState.Head > from || tailState.Tail > from) {
				f.recordDurableV2Coverage(tailState.Head)
				return fmt.Errorf("ancient V2: cannot advance expired range [%d,%d) while %w exists through %d (installed %d)", from, to, ErrUnresolvedV2Publication, tailState.Head, installedCov)
			}
			if !hasTail || tailState.Tail <= installedTail {
				f.clearPendingV2Publication()
			}
		} else {
			durableCov := f.v2DurableCoverage.Load()
			diskTail, diskCov, err := durableV2StateOnDisk(f.datadir)
			if err != nil {
				return fmt.Errorf("inspect unresolved ancient V2 publication before direct expiry: %w", err)
			}
			if diskCov > durableCov {
				durableCov = diskCov
				f.recordDurableV2Coverage(diskCov)
			}
			if durableCov > installedCov {
				return fmt.Errorf("ancient V2: cannot advance expired range [%d,%d) while %w exists through %d (installed %d)", from, to, ErrUnresolvedV2Publication, durableCov, installedCov)
			}
			if diskTail > installedTail {
				if !(from == installedCov && diskTail <= from) {
					return fmt.Errorf("ancient V2: cannot advance expired range [%d,%d) while %w tail %d exceeds installed tail %d", from, to, ErrUnresolvedV2Publication, diskTail, installedTail)
				}
			} else {
				if !f.canAppendV2DirectLocked(from) {
					return fmt.Errorf("ancient V2: direct expiry at %d requires coverage %d", from, installedCov)
				}
				f.clearPendingV2Publication()
			}
		}
	}
	if !f.canAppendV2DirectLocked(from) {
		return fmt.Errorf("ancient V2: direct expiry at %d requires coverage %d", from, f.V2Coverage())
	}
	f.v2Mu.RLock()
	store := f.v2
	var currentTail uint64
	if store != nil {
		currentTail = store.tail
	}
	f.v2Mu.RUnlock()
	if store == nil {
		return errors.New("ancient V2 store is closed")
	}
	if currentTail < from {
		if _, newTail, _, err := f.expireV2TailLocked(from); err != nil {
			return err
		} else if newTail != from {
			return fmt.Errorf("ancient V2: could not expire retained segments to %d (reached %d)", from, newTail)
		}
	}
	f.setPendingTailAdvance(from, to)
	f.v2PublishPending.Store(true)
	f.mutationGeneration.Add(1)
	renamed, err := writeV2TailStateWithRenamed(store.base, v2TailState{
		Version: v2TailVersion,
		Tail:    to,
		Head:    to,
	})
	if err != nil {
		f.v2OrphanTempsDirty.Store(true)
		if !renamed && f.v2DurableCoverage.Load() <= f.V2Coverage() {
			f.clearPendingV2Publication()
		}
		return err
	}
	f.recordDurableV2Coverage(to)
	f.v2Mu.Lock()
	store.tail = to
	store.coverage = to
	f.head.Store(to)
	f.v2Tail.Store(to)
	f.v2PendingTailAdvance = false
	f.v2PendingTailAdvanceFrom = 0
	f.v2PendingTailAdvanceTo = 0
	f.v2PublishPending.Store(false)
	f.v2Mu.Unlock()
	f.mutationGeneration.Add(1)
	if _, err := f.expireTransactionIndexTailLocked(to); err != nil {
		return err
	}
	return nil
}

// ExpireTransactionIndexTail drops leading immutable transaction-index runs
// ending at or below targetTail and unlinks their obsolete run files.
func (f *Freezer) ExpireTransactionIndexTail(targetTail uint64) (uint64, error) {
	f.v2Migrate.Lock()
	defer f.v2Migrate.Unlock()
	f.writeLock.RLock()
	defer f.writeLock.RUnlock()
	if f.closed.Load() {
		return 0, errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return 0, err
	}
	if f.readonly {
		return 0, errReadOnly
	}
	return f.expireTransactionIndexTailLocked(targetTail)
}

func planTransactionIndexTailExpiry(ancientDir string, liveTxTail, liveTxCov, targetTail, v2Coverage uint64) (authorizedTail uint64, effectiveTarget uint64, needsWrite bool, err error) {
	base := filepath.Join(ancientDir, transactionIndexDirectoryName)
	manifest, err := readTransactionIndexManifest(base)
	if errors.Is(err, os.ErrNotExist) {
		if liveTxCov > liveTxTail || liveTxTail > 0 {
			return liveTxTail, liveTxTail, false, fmt.Errorf("expire transaction index tail to %d: persisted manifest missing for installed state [%d,%d): %w", targetTail, liveTxTail, liveTxCov, err)
		}
		if targetTail > 0 {
			return targetTail, targetTail, true, nil
		}
		return 0, 0, false, nil
	}
	if err != nil {
		return liveTxTail, liveTxTail, false, err
	}
	if err := validateTransactionIndexManifest(manifest); err != nil {
		return liveTxTail, liveTxTail, false, err
	}
	diskTail := manifest.TailBlock
	diskCov := diskTail
	if len(manifest.Runs) > 0 {
		diskCov = manifest.Runs[len(manifest.Runs)-1].EndBlock
	}
	if diskTail < liveTxTail {
		return liveTxTail, liveTxTail, false, fmt.Errorf("expire transaction index tail to %d: persisted tail %d regressed below installed tail %d", targetTail, diskTail, liveTxTail)
	}
	maxPermittedTail := targetTail
	if liveTxTail > maxPermittedTail {
		maxPermittedTail = liveTxTail
	}
	if diskTail > maxPermittedTail {
		return liveTxTail, liveTxTail, false, fmt.Errorf("expire transaction index tail to %d: persisted tail %d exceeds authorized bound %d (installed [%d,%d))", targetTail, diskTail, maxPermittedTail, liveTxTail, liveTxCov)
	}
	if diskCov < liveTxCov {
		return liveTxTail, liveTxTail, false, fmt.Errorf("expire transaction index tail to %d: persisted coverage %d regressed below installed coverage %d", targetTail, diskCov, liveTxCov)
	}
	if diskCov > v2Coverage {
		return liveTxTail, liveTxTail, false, fmt.Errorf("expire transaction index tail to %d: persisted coverage %d exceeds ancient V2 coverage %d", targetTail, diskCov, v2Coverage)
	}
	if targetTail <= diskTail {
		return diskTail, diskTail, false, nil
	}
	drop := 0
	for drop < len(manifest.Runs) && manifest.Runs[drop].EndBlock <= targetTail {
		drop++
	}
	remaining := manifest.Runs[drop:]
	if len(remaining) > 0 {
		authorized := remaining[0].StartBlock
		if authorized < liveTxTail || authorized > targetTail {
			return liveTxTail, liveTxTail, false, fmt.Errorf("expire transaction index tail to %d: derived tail %d outside [%d,%d]", targetTail, authorized, liveTxTail, targetTail)
		}
		return authorized, targetTail, drop > 0, nil
	}
	if liveTxCov > targetTail {
		return liveTxTail, liveTxTail, false, fmt.Errorf("expire transaction index tail to %d: no retained runs cover installed coverage %d", targetTail, liveTxCov)
	}
	return targetTail, targetTail, true, nil
}

func (f *Freezer) recordDurableTxIndexCoverage(cov uint64) {
	for {
		prev := f.v2DurableTxIndexCoverage.Load()
		if cov <= prev {
			return
		}
		if f.v2DurableTxIndexCoverage.CompareAndSwap(prev, cov) {
			return
		}
	}
}

func (f *Freezer) cleanupTxIndexOrphansWithPending(ctx context.Context, selected *TransactionIndexStore, minFloor uint64, forceSync bool) (transactionIndexOrphanCleanupResult, error) {
	v2Tail := f.V2Tail()
	floor := v2Tail
	if minFloor > floor {
		floor = minFloor
	}
	hasPendingMarker := false
	if forceSync || f.txIndexCleanupPending.Load() || (selected != nil && selected.Tail() > floor) {
		pendingExp, hasPending, err := readTransactionIndexPendingExpiry(f.datadir)
		if err != nil {
			return transactionIndexOrphanCleanupResult{}, err
		}
		if hasPending {
			if pendingExp.AuthorizedTail > f.V2Coverage() {
				return transactionIndexOrphanCleanupResult{}, fmt.Errorf("transaction index pending expiry tail %d exceeds ancient V2 coverage %d", pendingExp.AuthorizedTail, f.V2Coverage())
			}
			hasPendingMarker = true
			if pendingExp.AuthorizedTail > floor {
				floor = pendingExp.AuthorizedTail
			}
		}
	}
	cleanup, err := cleanupUnreferencedTransactionIndexRunsWithFloor(ctx, f.datadir, selected, floor, forceSync || hasPendingMarker)
	if err != nil {
		return cleanup, err
	}
	if hasPendingMarker {
		_, _, _, hasRetainedOverlap, checkErr := findUnexplainedAdvancedTransactionIndexRun(f.datadir, selected, v2Tail)
		if checkErr != nil {
			return cleanup, checkErr
		}
		if !hasRetainedOverlap {
			if err := clearTransactionIndexPendingExpiry(f.datadir, true); err != nil {
				return cleanup, err
			}
		}
	}
	return cleanup, nil
}

func (f *Freezer) expireTransactionIndexTailLocked(targetTail uint64) (uint64, error) {
	if targetTail == 0 {
		return f.TransactionIndexTail(), nil
	}
	v2Coverage := f.V2Coverage()
	if targetTail > v2Coverage {
		return 0, fmt.Errorf("transaction index tail %d exceeds ancient V2 coverage %d", targetTail, v2Coverage)
	}
	f.v2Mu.RLock()
	liveStore := f.txIndex
	hasLiveTxIndex := liveStore != nil
	var liveTxTail, liveTxCov uint64
	if hasLiveTxIndex {
		liveTxTail = liveStore.Tail()
		liveTxCov = liveStore.Coverage()
	}
	f.v2Mu.RUnlock()
	if durTx := f.v2DurableTxIndexCoverage.Load(); durTx > liveTxCov {
		liveTxCov = durTx
	}
	authorizedTail, effectiveTarget, needsWrite, authErr := planTransactionIndexTailExpiry(f.datadir, liveTxTail, liveTxCov, targetTail, v2Coverage)
	if authErr != nil {
		return liveTxTail, authErr
	}
	var (
		newTail = authorizedTail
		changed bool
		err     error
	)
	if needsWrite {
		if authorizedTail > f.V2Tail() {
			if err := writeTransactionIndexPendingExpiry(f.datadir, authorizedTail); err != nil {
				return liveTxTail, err
			}
			f.txIndexCleanupPending.Store(true)
		}
		newTail, _, changed, err = expireTransactionIndexTail(f.datadir, effectiveTarget)
		if err != nil {
			return 0, err
		}
	}
	if newTail != authorizedTail {
		return liveTxTail, fmt.Errorf("expire transaction index tail to %d: resulting tail %d != authorized tail %d", targetTail, newTail, authorizedTail)
	}
	if !changed && hasLiveTxIndex && liveTxTail == authorizedTail {
		if f.txIndexCleanupPending.Load() {
			if _, err := f.cleanupTxIndexOrphansWithPending(context.Background(), liveStore, authorizedTail, true); err != nil {
				return authorizedTail, err
			}
			f.txIndexCleanupPending.Store(false)
		}
		return authorizedTail, nil
	}
	store, err := OpenTransactionIndexStore(f.datadir)
	if err != nil {
		return authorizedTail, err
	}
	minCov := liveTxCov
	if authorizedTail > minCov {
		minCov = authorizedTail
	}
	if err := validateReplacementTxIndex("expire transaction index", store, authorizedTail, minCov, v2Coverage); err != nil {
		_ = store.Close()
		return authorizedTail, err
	}
	if err := syncPublishedTransactionIndexDirs(f.datadir, store); err != nil {
		_ = store.Close()
		return authorizedTail, err
	}
	f.replaceTransactionIndexStore(store)
	f.recordDurableTxIndexCoverage(store.Coverage())
	hadPending := f.txIndexCleanupPending.Swap(true)
	if _, err := f.cleanupTxIndexOrphansWithPending(context.Background(), store, authorizedTail, hadPending); err != nil {
		return authorizedTail, err
	}
	f.txIndexCleanupPending.Store(false)
	return authorizedTail, nil
}

// Sync verifies the freezer is open and healthy. In pure-V2 mode every
// published segment and manifest is durably fsynced at publication time.
func (f *Freezer) Sync() error {
	f.writeLock.RLock()
	defer f.writeLock.RUnlock()
	if f.closed.Load() {
		return errClosed
	}
	return f.checkRecoveryErr()
}
