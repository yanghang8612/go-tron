// Copyright 2019 The go-ethereum Authors
// Copyright 2026 The go-tron Authors
//
// Vendored from go-ethereum/core/rawdb/freezer.go and adapted for gtron's
// package layout. Material changes from upstream:
//   - package rename (rawdb -> freezer)
//   - logger swap (geth log -> gtron's common/log facade)
//   - simplified write-op signature: `AncientWriteOp` is gtron-local and
//     only exposes `AppendRaw` since slice 1 of the chain-freezer stores
//     pre-encoded protobuf / raw-byte blobs
//   - public `HasAncient`, `AncientCount(kind)` helpers added so the gtron-side
//     `AncientReader` interface can be implemented without callers reaching
//     into private fields. `AncientCount` reads the per-table `items` atomic
//     (the same field `Retrieve` consults) instead of `f.head`, so the count
//     stays consistent with what `Retrieve` will serve if a `TruncateHead`
//     loop is interrupted partway through.
//
// SPDX-License-Identifier: LGPL-3.0-or-later

package freezer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
	"github.com/gofrs/flock"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
)

var freezerLog = gtronlog.NewModule("db/freezer")

// FreezerTableSize defines the maximum size of a freezer data file (one
// shard). Above this threshold a new file is opened.
//
// 2 * 1024 * 1024 * 1024 = 2 GiB per the chain-freezer design doc. Upstream
// go-ethereum uses 2 * 1000 * 1000 * 1000 (2 GB); we intentionally pick the
// binary-power value because the spec spells it out as 2 GiB.
const FreezerTableSize uint32 = 2 * 1024 * 1024 * 1024

const (
	repairStatsFilename   = "repair.json"
	batchPendingFilename  = "batch-pending.json"
	batchPendingVersion   = 1
	v1TableFamilyFilename = "v1-tables.json"
	v1TableFamilyVersion  = 1
)

type freezerPendingBatch struct {
	Version  uint16   `json:"version"`
	PrevItem *uint64  `json:"prevItem"`
	Tables   []string `json:"tables"`
}

type freezerV1TableFamily struct {
	Version uint16   `json:"version"`
	Tables  []string `json:"tables"`
}

var (
	// errReadOnly is returned if the freezer is opened in read only mode. All the
	// mutations are disallowed.
	errReadOnly = errors.New("read only")

	// errSymlinkDatadir is returned if the ancient directory specified by user
	// is a symbolic link.
	errSymlinkDatadir = errors.New("symbolic link datadir is not supported")

	// ErrV2SourcePruned reports that immutable V2 coverage can no longer be
	// extended from the local V1 tables because their virtual tail has already
	// advanced past the published V2 prefix. Cold snapshots may still serve the
	// missing history, but an online V1-to-V2 migration cannot reconstruct it.
	ErrV2SourcePruned = errors.New("ancient V2 source has been pruned")

	// ErrUnresolvedV2Publication reports that an on-disk V2 manifest or tail
	// publication exists ahead of live installed coverage and must be reconciled
	// before conflicting expiry or append operations may proceed.
	ErrUnresolvedV2Publication = errors.New("unresolved V2 publication")
)

// AncientWriteOp is implemented by the batch handed to `ModifyAncients`.
//
// Slice 1 only needs raw-byte appends — RLP encoding is geth-specific and
// gtron tables hold pre-marshalled proto bytes anyway. The interface lives
// here next to its only producer; the parent rawdb package re-exports it.
type AncientWriteOp interface {
	AppendRaw(kind string, number uint64, item []byte) error
}

// TableConfig is the public alias of freezerTableConfig — callers configure
// tables when opening a freezer.
type TableConfig struct {
	NoSnappy bool // disables item compression
	Prunable bool // true for tables that can be pruned by TruncateTail
}

func (c TableConfig) toInternal() freezerTableConfig {
	return freezerTableConfig{noSnappy: c.NoSnappy, prunable: c.Prunable}
}

// Freezer is an append-only database to store immutable ordered data into
// flat files:
//
//   - The append-only nature ensures that disk writes are minimized.
//   - The in-order data ensures that disk reads are always optimized.
type Freezer struct {
	datadir string
	head    atomic.Uint64 // Number of items stored (including items removed from tail)
	tail    atomic.Uint64 // Number of the first stored item in the freezer

	// This lock synchronizes writers and the truncate operation, as well as
	// the "atomic" (batched) read operations.
	writeLock  sync.RWMutex
	writeBatch *freezerBatch
	// mutationGeneration detects layout ABA while a direct build yields.
	mutationGeneration atomic.Uint64
	v2Mu               sync.RWMutex
	// Lock hierarchy: v2BuildMu -> tailMutation -> v2Migrate -> writeLock -> v2Mu.
	// v2BuildMu serializes long-running V2 segment builds/rewrites and Close()
	// (including across cooperative Yield handoffs so orphan temp cleanup stays
	// exclusive). tailMutation prevents external V1 tail pruning or V2 tail
	// expiry from racing an active non-direct migration (including across its
	// Progress("complete") callback). v2Migrate serializes V2/tx-index metadata
	// mutations and TruncateHead, and is released alongside writeLock during
	// Progress("complete") and CooperativeYield so TruncateHead cannot deadlock.
	v2BuildMu sync.Mutex
	v2Migrate sync.Mutex
	// tailMutation prevents an external snapshot tail-prune from advancing the
	// V1 source while MigrateV2 is writing and verifying a segment. MigrateV2
	// uses truncateTailLocked for its own post-publication reclamation.
	tailMutation sync.Mutex

	readonly                      bool
	tables                        map[string]*freezerTable // Data tables for storing everything
	v2                            *v2Store                 // Immutable Zstd segment prefix, if present
	txIndexMu                     sync.RWMutex             // Guards txIndex independently from v2Mu block appends (lock order: v2Mu -> txIndexMu)
	txIndex                       *TransactionIndexStore   // Immutable transaction hash -> location runs
	v2Tail                        atomic.Uint64            // Monotonic logical V2 tail preserved across Close()
	v2DurableCoverage             atomic.Uint64            // Monotonic high-water durable V2 coverage published on disk
	v2DurableTxIndexCoverage      atomic.Uint64            // Monotonic high-water durable tx-index coverage published on disk
	v2PublishPending              atomic.Bool              // Set before V2 manifest/tail publish; cleared only after durable install
	v2OrphanTempsDirty            atomic.Bool              // True on open and after V2 build/publish errors; cleared after clean temp sweep
	v2PendingTailAdvance          bool                     // True while AdvanceExpiredV2Range tail.json publish is unresolved (guarded by v2Mu)
	v2PendingTailAdvanceFrom      uint64                   // Expected installed coverage for retrying pending AdvanceExpiredV2Range (guarded by v2Mu)
	v2PendingTailAdvanceTo        uint64                   // Target tail/head for retrying pending AdvanceExpiredV2Range (guarded by v2Mu)
	v2PendingManifestRewrite      bool                     // True while a same-bounds tx_infos manifest replacement is unresolved (guarded by v2Mu)
	v1TruncateGen                 atomic.Uint64            // Seqlock counter (odd during TruncateHead/rollback) isolating V1 readers from reuse
	txIndexCleanupPending         atomic.Bool              // Retry pending orphan .gtxi cleanup on next tail expire
	v2ExpiredSyncPending          atomic.Bool              // Lock-free mirror of unresolved V2 expiry cleanup or dir syncs
	v2ExpiredSyncDirs             map[string]struct{}      // Post-unlink V2 dirs still awaiting syncDir (guarded by v2Migrate)
	v2RewriteTxInfoSyncPending    bool                     // Post-unlink v2/tx_infos dir still awaiting syncDir (guarded by v2Migrate)
	v2RewriteManifestsSyncPending atomic.Bool              // Post-publish v2/manifests dir still awaiting syncDir
	pendingBatchDirSync           bool                     // Post-unlink batch-pending.json dir sync still pending (guarded by writeLock)
	v1FamilyPersisted             bool                     // Durable v1-tables.json family marker written (guarded by writeLock)
	registryKey                   string                   // Canonical absolute registry key recorded at writable open
	v2PubGateMu                   sync.Mutex               // Leaf publication fence coordinating expiry leases vs rewrites/migrations
	v2ExpiryLeases                int                      // Active runner block-expiry transactions (guarded by v2PubGateMu)
	v2RewriteActive               int                      // Active RewriteV2TransactionInfos runs (guarded by v2PubGateMu)
	v2MigratePubActive            int                      // Active MigrateV2 publish/reconcile sections (guarded by v2PubGateMu)
	repairStats                   RepairStats
	repairMetrics                 freezerRepairMetrics
	instanceLock                  *flock.Flock // File-system lock to prevent double opens
	closeOnce                     sync.Once
	closed                        atomic.Bool
	recoveryErr                   atomic.Pointer[error]

	// Test-only hooks invoked immediately before Close acquires v2BuildMu,
	// immediately after Close detaches f.v2 (before closing V1 tables),
	// before TruncateTail acquires tailMutation, Sync iterates tables under
	// writeLock, pending marker writes, and V1 table reads.
	testBeforeCloseLock              func()
	testAfterCloseDetachV2           func()
	testBeforeTruncateTailLock       func()
	testBeforeSyncTables             func()
	testBeforePendingBatchMarkerSave func() error
	testBeforeV1Retrieve             func()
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

// withRecoveryCheckReadLock serializes a publication/reclamation critical
// section against concurrent ModifyAncients rollbacks via writeLock.RLock
// (when the caller does not already hold writeLock) and fails closed if the
// freezer is closed or has latched recoveryErr.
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

func (f *Freezer) setPendingManifestRewrite() {
	f.v2Mu.Lock()
	f.v2PendingManifestRewrite = true
	f.v2PublishPending.Store(true)
	f.v2Mu.Unlock()
}

func (f *Freezer) hasPendingManifestRewrite() bool {
	f.v2Mu.RLock()
	active := f.v2PendingManifestRewrite
	f.v2Mu.RUnlock()
	return active
}

// hasPendingManifestRewriteConflict reports whether an unresolved same-bounds
// tx_infos manifest replacement on disk diverges from the live installed V2
// store (including missing manifests for any live installed segment).
// Acquires only leaf v2Mu.RLock (callback-safe).
func (f *Freezer) hasPendingManifestRewriteConflict() (bool, error) {
	if !f.hasPendingManifestRewrite() {
		return false, nil
	}
	f.v2Mu.RLock()
	var (
		installedTail uint64
		installedCov  uint64
		expectedFiles = make(map[uint64]map[string]string)
		expectedEnd   = make(map[uint64]uint64)
	)
	if f.v2 != nil {
		installedTail = f.v2.tail
		installedCov = f.v2.coverage
		for kind, segs := range f.v2.segments {
			for _, seg := range segs {
				if seg.start+seg.count <= installedTail {
					continue
				}
				tbls := expectedFiles[seg.start]
				if tbls == nil {
					tbls = make(map[string]string)
					expectedFiles[seg.start] = tbls
				}
				tbls[kind] = filepath.Base(seg.path)
				expectedEnd[seg.start] = seg.start + seg.count
			}
		}
	}
	f.v2Mu.RUnlock()

	manifests, err := readV2Manifests(filepath.Join(f.datadir, "v2"))
	if err != nil {
		return false, fmt.Errorf("inspect ancient V2 manifests for pending rewrite: %w", err)
	}
	seenStarts := make(map[uint64]struct{}, len(expectedFiles))
	for _, m := range manifests {
		end, err := v2ManifestEnd(m)
		if err != nil {
			return true, fmt.Errorf("inspect ancient V2 manifests for pending rewrite: %w", err)
		}
		if end <= installedTail {
			continue
		}
		if end > installedCov {
			return true, nil
		}
		expTables, ok := expectedFiles[m.Start]
		if !ok || expectedEnd[m.Start] != end || len(m.Tables) != len(expTables) {
			return true, nil
		}
		for kind, fileName := range m.Tables {
			if expTables[kind] != fileName {
				return true, nil
			}
		}
		seenStarts[m.Start] = struct{}{}
	}
	if len(seenStarts) != len(expectedFiles) {
		return true, nil
	}
	return false, nil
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
// Concurrent rewrites and V2 migration publications are excluded while any
// expiry lease is active, and acquiring a lease fails closed if a rewrite or
// migration publication is currently in progress (R23-P2-3).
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
	if f.v2RewriteActive > 0 || f.v2MigratePubActive > 0 {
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

func (f *Freezer) beginV2RewritePublication() (func(), error) {
	f.v2PubGateMu.Lock()
	if f.closed.Load() {
		f.v2PubGateMu.Unlock()
		return nil, errClosed
	}
	if f.v2ExpiryLeases > 0 {
		f.v2PubGateMu.Unlock()
		return nil, fmt.Errorf("ancient V2 tx_infos rewrite: %w: block expiry transaction in progress", ErrUnresolvedV2Publication)
	}
	f.v2RewriteActive++
	f.v2PubGateMu.Unlock()
	var released atomic.Bool
	return func() {
		if !released.CompareAndSwap(false, true) {
			return
		}
		f.v2PubGateMu.Lock()
		if f.v2RewriteActive > 0 {
			f.v2RewriteActive--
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

// verifyLiveManifestStateAgainstDisk compares already-decoded on-disk active
// manifests against this live freezer's installed V2 segments under leaf
// v2Mu.RLock (zero extra filesystem scans), establishing authoritative
// publication identity without relying on legacy-filename heuristics.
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
	if f.v2PendingManifestRewrite || f.v2RewriteManifestsSyncPending.Load() {
		return fmt.Errorf("ancient V2: %w manifest replacement conflicts with live V2 store", ErrUnresolvedV2Publication)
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
// decompression + CRC32C for V2 segments (reusing authenticated structural
// metadata when inode/size/mtime are unchanged), plus recoverable common V1
// head across ALL configured V1 tables and bounded streaming payload
// verification for requested V1 rows covering [from, to) (R23-P1-3, R24-P1-1,
// R24-P1-3, R24-P2-6, R24-P2-9, R25-P1-1, R25-P1-2, R25-P2-2, R25-P2-6).
func (f *Freezer) VerifyPersistentRangeContext(ctx context.Context, from, to uint64, tables ...string) error {
	return f.verifyPersistentRangeContext(ctx, from, to, tables, nil)
}

// VerifyPersistentStateRootsContext verifies uncached persistent readability
// for state_roots in [from, to) and invokes inspect with the uncached on-disk
// payload bytes for each block in [from, to) (R25-P1-8).
func (f *Freezer) VerifyPersistentStateRootsContext(ctx context.Context, from, to uint64, inspect func(blockNum uint64, ancientRoot []byte) error) error {
	return f.verifyPersistentRangeContext(ctx, from, to, []string{"state_roots"}, inspect)
}

// settlePendingV1MetaForVerify reconciles known internally generated dirty V1
// metadata or pending directory syncs under writeLock.Lock() before read-locked
// verification runs so transient post-rename metadata sync failures recover
// cleanly once the I/O fault clears while unexplained external metadata
// tampering remains strictly rejected (R26-P2-2).
func (f *Freezer) settlePendingV1MetaForVerify() error {
	f.writeLock.RLock()
	if f.closed.Load() || f.readonly || f.checkRecoveryErr() != nil {
		f.writeLock.RUnlock()
		return nil
	}
	needsSettle := f.pendingBatchDirSync
	if !needsSettle {
		for _, tbl := range f.tables {
			if tbl.hasPendingMetaSettle() {
				needsSettle = true
				break
			}
		}
	}
	f.writeLock.RUnlock()
	if !needsSettle {
		return nil
	}
	f.writeLock.Lock()
	defer f.writeLock.Unlock()
	if f.closed.Load() {
		return errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return err
	}
	if f.readonly {
		return nil
	}
	if f.pendingBatchDirSync {
		if _, err := f.clearPendingBatchMarker(); err != nil {
			return err
		}
	}
	for _, name := range f.sortedTableNames() {
		if err := f.tables[name].settlePendingMetaForVerify(); err != nil {
			return err
		}
	}
	return nil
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
	if err := f.settlePendingV1MetaForVerify(); err != nil {
		return err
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
		v1Tail               uint64
		effFrom              uint64
		effTo                uint64
		v2TailCheckNeeded    bool
		expectedTables       map[string]struct{}
		sortedExpectedTables []string
		requestedSet         = make(map[string]struct{}, len(tables))
		datadir              string
		segMap               = make(map[uint64]*liveSegSnapshot)
		v1Tables             = make(map[string]*freezerTable, len(tables))
		allV1Tables          map[string]*freezerTable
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
	allV1Tables = make(map[string]*freezerTable, len(f.tables))
	for name, tbl := range f.tables {
		allV1Tables[name] = tbl
	}
	v1Tail = f.tail.Load()
	datadir = f.datadir
	for _, kind := range tables {
		table := f.tables[kind]
		if table == nil {
			f.writeLock.RUnlock()
			return fmt.Errorf("verify persistent ancient table %s: %w", kind, errUnknownTable)
		}
		v1Tables[kind] = table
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
			// Snapshot EVERY active segment in [v2Tail, v2Cov) across ALL
			// configured tables even when [from, to) lies wholly in a mutable
			// V1 suffix so restart-selectability (preceding manifests, tail
			// state, and unselected sibling or V1-suffix active V2 descriptors)
			// is verified completely while keeping reader pinning and frame
			// decompression strictly bounded to intersecting frames of
			// requested tables (R25-P1-2, R25-P2-6, R26-P2-4, R27-P2-3).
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

	v1From := from
	if v1From < v2Cov {
		v1From = v2Cov
	}
	if v1From < v1Tail {
		v1From = v1Tail
	}
	if to > v1From {
		for _, kind := range tables {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			table := v1Tables[kind]
			var rowInspector func(blockNum uint64, payload []byte) error
			if kind == "state_roots" {
				rowInspector = inspectStateRoot
			}
			if err := table.verifyPersistentRows(ctx, v1From, to, kind == "bodies" && from == 0, kind == "state_roots", rowInspector); err != nil {
				return err
			}
		}
		// Establish the recoverable common V1 head across ALL remaining
		// configured V1 tables (including unselected siblings like state_roots
		// during bodies/tx_infos sweeps) so writable restart cannot truncate
		// healthy sibling tables below to (R25-P1-1).
		for _, cfgKind := range sortedExpectedTables {
			if _, isReq := requestedSet[cfgKind]; isReq {
				continue
			}
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if err := allV1Tables[cfgKind].verifyRecoverableHead(ctx, to); err != nil {
				return err
			}
		}
	}
	return nil
}

// validateReplacementTxIndex enforces consistent tail and coverage invariants
// across every TransactionIndexStore replacement so a missing or truncated
// tx-index manifest can never silently wipe installed or freshly published
// transaction-index coverage (R23-P2-1).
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

var (
	v2ReclaimVerifyManifestCount     atomic.Uint64
	v2ReclaimVerifySegmentVisitCount atomic.Uint64
)

type v2ReclaimRange struct {
	from uint64
	to   uint64
}

func mergeReclaimRanges(ranges []v2ReclaimRange, minFrom uint64) []v2ReclaimRange {
	eff := make([]v2ReclaimRange, 0, len(ranges))
	for _, r := range ranges {
		from := r.from
		if from < minFrom {
			from = minFrom
		}
		if r.to <= from {
			continue
		}
		eff = append(eff, v2ReclaimRange{from: from, to: r.to})
	}
	if len(eff) <= 1 {
		return eff
	}
	sort.Slice(eff, func(i, j int) bool {
		if eff[i].from != eff[j].from {
			return eff[i].from < eff[j].from
		}
		return eff[i].to < eff[j].to
	})
	merged := eff[:1]
	for _, r := range eff[1:] {
		last := &merged[len(merged)-1]
		if r.from <= last.to {
			if r.to > last.to {
				last.to = r.to
			}
			continue
		}
		merged = append(merged, r)
	}
	return merged
}

// verifyPersistedV2RangeReclaimable confirms that the persisted on-disk V2
// manifests and segment files covering [max(reclaimFrom, installedTail), reclaimTo)
// match live geometry (start, count, frameBlocks, table filenames, regular
// file sizes/identities) and pass full structural + frame-decode integrity
// verification BEFORE reclaiming retained V1 history.
// Seeks directly into sorted live segments via binary search (O(log N + K)
// under leaf v2Mu.RLock; zero full manifest directory scans).
func (f *Freezer) verifyPersistedV2RangeReclaimable(reclaimFrom, reclaimTo uint64) error {
	return f.verifyPersistedV2RangesReclaimable([]v2ReclaimRange{{from: reclaimFrom, to: reclaimTo}})
}

func (f *Freezer) verifyPersistedV2RangesReclaimable(ranges []v2ReclaimRange) error {
	return verifyV2StoreRangesReclaimable(f.datadir, f.configuredTableSet(), func() *v2Store { return f.v2 }, &f.v2Mu, ranges)
}

func verifyV2StoreRangesReclaimable(
	ancientDir string,
	expectedTables map[string]struct{},
	getStore func() *v2Store,
	v2Mu *sync.RWMutex,
	ranges []v2ReclaimRange,
) error {
	type liveSegTableExpectation struct {
		fileName string
		size     uint64
		fileInfo os.FileInfo
	}
	type liveSegSnapshot struct {
		start       uint64
		count       uint64
		frameBlocks uint32
		tables      map[string]liveSegTableExpectation
	}

	var (
		installedTail uint64
		installedCov  uint64
		effRanges     []v2ReclaimRange
		segMap        = make(map[uint64]*liveSegSnapshot)
	)
	if v2Mu != nil {
		v2Mu.RLock()
	}
	store := getStore()
	if store != nil {
		installedTail = store.tail
		installedCov = store.coverage
		effRanges = mergeReclaimRanges(ranges, installedTail)
		for kind, segs := range store.segments {
			for _, r := range effRanges {
				// Binary-search the first segment whose exclusive end exceeds r.from
				// so sequential online reclamation visits only overlapping segments
				// (O(log N + K)) instead of scanning all historical segments.
				idx := sort.Search(len(segs), func(i int) bool {
					s := segs[i]
					if s.count > math.MaxUint64-s.start {
						return true
					}
					return s.start+s.count > r.from
				})
				for i := idx; i < len(segs); i++ {
					seg := segs[i]
					if seg.start >= r.to {
						break
					}
					v2ReclaimVerifySegmentVisitCount.Add(1)
					if seg.count > math.MaxUint64-seg.start {
						if v2Mu != nil {
							v2Mu.RUnlock()
						}
						return fmt.Errorf("verify persisted ancient V2 before V1 reclamation: live segment overflow start=%d count=%d", seg.start, seg.count)
					}
					snap := segMap[seg.start]
					if snap == nil {
						snap = &liveSegSnapshot{
							start:       seg.start,
							count:       seg.count,
							frameBlocks: seg.frameBlocks,
							tables:      make(map[string]liveSegTableExpectation, len(expectedTables)),
						}
						segMap[seg.start] = snap
					} else if snap.count != seg.count || snap.frameBlocks != seg.frameBlocks {
						if v2Mu != nil {
							v2Mu.RUnlock()
						}
						return fmt.Errorf("verify persisted ancient V2 before V1 reclamation: live segment geometry mismatch at %d", seg.start)
					}
					if _, exists := snap.tables[kind]; exists {
						continue
					}
					var openInfo os.FileInfo
					if seg.file != nil {
						if st, err := seg.file.Stat(); err == nil {
							openInfo = st
						}
					}
					snap.tables[kind] = liveSegTableExpectation{
						fileName: filepath.Base(seg.path),
						size:     seg.size,
						fileInfo: openInfo,
					}
				}
			}
		}
	}
	if v2Mu != nil {
		v2Mu.RUnlock()
	}

	var maxTarget uint64
	for _, r := range ranges {
		if r.to > maxTarget {
			maxTarget = r.to
		}
	}
	if maxTarget > installedCov {
		return fmt.Errorf("ancient V2 coverage %d does not cover V1 reclamation target %d", installedCov, maxTarget)
	}
	if installedCov == 0 {
		return nil
	}
	base := filepath.Join(ancientDir, "v2")
	tailState, hasTail, err := readV2TailState(base)
	if err != nil {
		return fmt.Errorf("verify persisted ancient V2 tail before V1 reclamation: %w", err)
	}
	if installedTail > 0 && !hasTail {
		return fmt.Errorf("verify persisted ancient V2 before V1 reclamation: missing persisted tail record for installed tail %d", installedTail)
	}
	if hasTail && (tailState.Tail != installedTail || tailState.Head > installedCov) {
		return fmt.Errorf("verify persisted ancient V2 before V1 reclamation: %w tail state [%d,%d) conflicts with live [%d,%d)", ErrUnresolvedV2Publication, tailState.Tail, tailState.Head, installedTail, installedCov)
	}

	snaps := make([]*liveSegSnapshot, 0, len(segMap))
	for _, snap := range segMap {
		snaps = append(snaps, snap)
	}
	sort.Slice(snaps, func(i, j int) bool { return snaps[i].start < snaps[j].start })

	for _, r := range effRanges {
		covered := r.from
		for _, snap := range snaps {
			segEnd := snap.start + snap.count
			if segEnd <= covered {
				continue
			}
			if snap.start > covered {
				return fmt.Errorf("verify persisted ancient V2 before V1 reclamation: live segment gap at %d (want <= %d)", snap.start, covered)
			}
			covered = segEnd
			if covered >= r.to {
				break
			}
		}
		if covered < r.to {
			return fmt.Errorf("verify persisted ancient V2 before V1 reclamation: live segments cover %d < target %d", covered, r.to)
		}
	}

	for _, snap := range snaps {
		manifestName := v2ManifestName(snap.start, snap.count)
		manifestPath := filepath.Join(base, "manifests", manifestName)
		v2ReclaimVerifyManifestCount.Add(1)
		if err := rejectNonRegularPath(manifestPath); err != nil {
			return fmt.Errorf("verify persisted ancient V2 manifest %s before V1 reclamation: %w", manifestPath, err)
		}
		data, err := os.ReadFile(manifestPath)
		if err != nil {
			return fmt.Errorf("verify persisted ancient V2 manifest %s before V1 reclamation: %w", manifestPath, err)
		}
		var m v2Manifest
		if err := json.Unmarshal(data, &m); err != nil {
			return fmt.Errorf("verify persisted ancient V2 manifest %s before V1 reclamation: %w", manifestPath, err)
		}
		end, err := validateV2ManifestIdentity(manifestName, m)
		if err != nil {
			return fmt.Errorf("verify persisted ancient V2 manifest %s before V1 reclamation: %w", manifestPath, err)
		}
		if m.Start != snap.start || m.Count != snap.count || m.FrameBlocks != snap.frameBlocks {
			return fmt.Errorf("verify persisted ancient V2 manifest %s before V1 reclamation: geometry (start=%d count=%d frameBlocks=%d) != live (start=%d count=%d frameBlocks=%d)",
				manifestPath, m.Start, m.Count, m.FrameBlocks, snap.start, snap.count, snap.frameBlocks)
		}
		if len(m.Tables) != len(expectedTables) {
			return fmt.Errorf("verify persisted ancient V2 before V1 reclamation: manifest [%d,%d) table count %d != configured %d", m.Start, end, len(m.Tables), len(expectedTables))
		}
		for kind := range expectedTables {
			fileName, ok := m.Tables[kind]
			if !ok || fileName == "" {
				return fmt.Errorf("verify persisted ancient V2 before V1 reclamation: manifest [%d,%d) missing table %s", m.Start, end, kind)
			}
			expSeg, hasLive := snap.tables[kind]
			if !hasLive || expSeg.fileName != fileName {
				return fmt.Errorf("verify persisted ancient V2 before V1 reclamation: %w manifest [%d,%d) table %s file %q conflicts with live store", ErrUnresolvedV2Publication, m.Start, end, kind, fileName)
			}
			segPath := filepath.Join(base, kind, fileName)
			st, exists, statErr := lstatRegularFile(segPath)
			if statErr != nil {
				return fmt.Errorf("verify persisted ancient V2 segment %s before V1 reclamation: %w", segPath, statErr)
			}
			if !exists {
				return fmt.Errorf("verify persisted ancient V2 segment %s before V1 reclamation: %w", segPath, os.ErrNotExist)
			}
			if st.Size() < v2HeaderSize || uint64(st.Size()) != expSeg.size {
				return fmt.Errorf("verify persisted ancient V2 segment %s before V1 reclamation: invalid file size %d (want %d)", segPath, st.Size(), expSeg.size)
			}
			if expSeg.fileInfo != nil && !os.SameFile(st, expSeg.fileInfo) {
				return fmt.Errorf("verify persisted ancient V2 segment %s before V1 reclamation: on-disk file identity changed", segPath)
			}
			if err := verifyV2SegmentFileIntegrity(segPath, kind, m.Start, m.Count, m.FrameBlocks); err != nil {
				return fmt.Errorf("verify persisted ancient V2 segment %s before V1 reclamation: %w", segPath, err)
			}
		}
	}
	return nil
}

func (f *Freezer) clearPendingV2Publication() {
	f.v2Mu.Lock()
	f.v2PendingTailAdvance = false
	f.v2PendingTailAdvanceFrom = 0
	f.v2PendingTailAdvanceTo = 0
	f.v2PendingManifestRewrite = false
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
// ExpireV2Tail(targetTail) so callers can fail closed before modifying hot
// state when an unresolved V2 manifest or higher on-disk tail blocks expiry.
// Acquires only the leaf v2Mu read lock (never v2Migrate or writeLock), so it
// is safe to call from migration/rewrite prerequisite callbacks.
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

		if conflict, err := f.hasPendingManifestRewriteConflict(); err != nil {
			return err
		} else if conflict {
			return fmt.Errorf("cannot expire V2 tail while %w manifest replacement conflicts with live V2 store", ErrUnresolvedV2Publication)
		}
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
// for AdvanceExpiredV2Range(from, to) so callers can fail closed or recover a
// pending direct V2 manifest BEFORE advancing StageChainBlockExpiry or deleting
// hot rows. Retrying an exact pending AdvanceExpiredV2Range(from, to) that
// failed during post-rename directory sync returns nil. Acquires writeLock.RLock
// and v2Mu.RLock (never v2Migrate), so callers holding writeLock (such as
// ModifyAncients or direct-mode BeforeTransactionIndexPublish callbacks) must
// not invoke it.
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
		if conflict, err := f.hasPendingManifestRewriteConflict(); err != nil {
			return err
		} else if conflict {
			return fmt.Errorf("ancient V2: cannot advance expired range [%d,%d) while %w manifest replacement conflicts with live V2 store", from, to, ErrUnresolvedV2Publication)
		}
		pendActive, pendFrom, pendTo := f.getPendingTailAdvance()
		if pendActive && pendFrom == from && pendTo == to {
			if !f.canAppendV2DirectLocked(from) {
				return fmt.Errorf("ancient V2: direct expiry at %d requires a fully reclaimed V1 suffix at coverage %d", from, installedCov)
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
			// Permit completing a matching retained-prefix tail advance
			// (e.g. AdvanceExpiredV2Range or ExpireV2Tail failed post-rename
			// while expiring retained segments ending at from == installedCov).
			if !(from == installedCov && diskTail <= from) {
				return fmt.Errorf("ancient V2: cannot advance expired range [%d,%d) while %w tail %d exceeds installed tail %d", from, to, ErrUnresolvedV2Publication, diskTail, installedTail)
			}
		}
	}
	if !f.canAppendV2DirectLocked(from) {
		return fmt.Errorf("ancient V2: direct expiry at %d requires a fully reclaimed V1 suffix at coverage %d", from, installedCov)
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

// CanTruncateTail performs a strictly non-mutating eligibility check for
// TruncateTail(items) so callers can fail closed before mutating hot KV or
// StageChainBlockExpiry when an unresolved V2 publication or non-prunable V1
// table blocks tail truncation. Acquires writeLock.RLock and v2Mu.RLock
// (never v2Migrate), so callers holding writeLock must not invoke it.
func (f *Freezer) CanTruncateTail(items uint64) error {
	if f == nil {
		return nil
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
	head := f.head.Load()
	if items > head {
		return errors.New("tail truncation above head")
	}
	otail := f.tail.Load()
	if items <= otail {
		return nil
	}
	installedV2Cov := f.V2Coverage()
	installedV2Tail := f.V2Tail()
	if f.hasUnresolvedV2Publication() {
		if conflict, err := f.hasPendingManifestRewriteConflict(); err != nil {
			return err
		} else if conflict {
			return fmt.Errorf("cannot truncate V1 tail while %w manifest replacement conflicts with live V2 store", ErrUnresolvedV2Publication)
		}
		durableV2Cov := f.v2DurableCoverage.Load()
		diskTail, diskV2Cov, err := durableV2StateOnDisk(f.datadir)
		if err != nil {
			return fmt.Errorf("inspect durable ancient V2 coverage before tail truncation: %w", err)
		}
		if diskV2Cov > durableV2Cov {
			durableV2Cov = diskV2Cov
		}
		if durableV2Cov > installedV2Cov && items > installedV2Cov {
			return fmt.Errorf("tail truncation %d exceeds installed V2 coverage %d while %w exists through %d", items, installedV2Cov, ErrUnresolvedV2Publication, durableV2Cov)
		}
		if diskTail > installedV2Tail {
			return fmt.Errorf("cannot truncate V1 tail while %w tail %d exceeds installed tail %d", ErrUnresolvedV2Publication, diskTail, installedV2Tail)
		}
	}
	if installedV2Cov > 0 && items > installedV2Cov {
		return fmt.Errorf("tail truncation %d exceeds immutable V2 coverage %d", items, installedV2Cov)
	}
	if installedV2Cov > 0 {
		if err := f.verifyPersistedV2RangeReclaimable(otail, items); err != nil {
			return err
		}
	}
	names := f.sortedTableNames()
	for _, kind := range names {
		table := f.tables[kind]
		if !table.config.prunable {
			return fmt.Errorf("freezer table %s is not prunable", kind)
		}
		if items > table.items.Load() {
			return errors.New("tail truncation above head")
		}
	}
	return nil
}

func decodeStrictUint64Token(dec *json.Decoder, field string) (uint64, error) {
	tok, err := dec.Token()
	if err != nil {
		return 0, fmt.Errorf("decode %s: %w", field, err)
	}
	num, ok := tok.(json.Number)
	if !ok {
		return 0, fmt.Errorf("field %q must be an unsigned integer", field)
	}
	raw := num.String()
	if raw == "" || strings.ContainsAny(raw, ".eE+-") {
		return 0, fmt.Errorf("field %q must be an unsigned integer, got %q", field, raw)
	}
	val, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("field %q out of uint64 range: %w", field, err)
	}
	return val, nil
}

func decodeStrictUniqueStringArray(dec *json.Decoder, field string) ([]string, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("decode %s: %w", field, err)
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '[' {
		return nil, fmt.Errorf("field %q must be a JSON string array", field)
	}
	var out []string
	seen := make(map[string]struct{})
	for dec.More() {
		elem, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("decode %s element: %w", field, err)
		}
		s, ok := elem.(string)
		if !ok {
			return nil, fmt.Errorf("field %q elements must be strings", field)
		}
		if s == "" {
			return nil, fmt.Errorf("field %q contains empty table name", field)
		}
		if _, dup := seen[s]; dup {
			return nil, fmt.Errorf("field %q contains duplicate table %q", field, s)
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("decode %s closing bracket: %w", field, err)
	}
	if endDelim, ok := endTok.(json.Delim); !ok || endDelim != ']' {
		return nil, fmt.Errorf("field %q missing closing bracket", field)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("field %q must not be empty", field)
	}
	return out, nil
}

func decodeStrictPendingBatchJSON(data []byte) (freezerPendingBatch, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return freezerPendingBatch{}, fmt.Errorf("decode pending batch marker: %w", err)
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return freezerPendingBatch{}, errors.New("decode pending batch marker: expected JSON object")
	}
	var (
		marker  freezerPendingBatch
		seenKey = make(map[string]struct{}, 3)
	)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return freezerPendingBatch{}, fmt.Errorf("decode pending batch marker key: %w", err)
		}
		key, ok := keyTok.(string)
		if !ok {
			return freezerPendingBatch{}, errors.New("decode pending batch marker: expected string key")
		}
		if _, dup := seenKey[key]; dup {
			return freezerPendingBatch{}, fmt.Errorf("decode pending batch marker: duplicate field %q", key)
		}
		seenKey[key] = struct{}{}
		switch key {
		case "version":
			v, err := decodeStrictUint64Token(dec, "version")
			if err != nil {
				return freezerPendingBatch{}, fmt.Errorf("decode pending batch marker: %w", err)
			}
			if v > math.MaxUint16 {
				return freezerPendingBatch{}, fmt.Errorf("unsupported pending batch marker version %d", v)
			}
			marker.Version = uint16(v)
		case "prevItem":
			v, err := decodeStrictUint64Token(dec, "prevItem")
			if err != nil {
				return freezerPendingBatch{}, fmt.Errorf("decode pending batch marker: %w", err)
			}
			marker.PrevItem = &v
		case "tables":
			tables, err := decodeStrictUniqueStringArray(dec, "tables")
			if err != nil {
				return freezerPendingBatch{}, fmt.Errorf("decode pending batch marker: %w", err)
			}
			marker.Tables = tables
		default:
			return freezerPendingBatch{}, fmt.Errorf("decode pending batch marker: unknown field %q", key)
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return freezerPendingBatch{}, fmt.Errorf("decode pending batch marker: %w", err)
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
		return freezerPendingBatch{}, errors.New("decode pending batch marker: expected closing brace")
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return freezerPendingBatch{}, errors.New("decode pending batch marker: trailing data")
	}
	if _, ok := seenKey["version"]; !ok {
		return freezerPendingBatch{}, errors.New("pending batch marker missing version")
	}
	if marker.Version != batchPendingVersion {
		return freezerPendingBatch{}, fmt.Errorf("unsupported pending batch marker version %d", marker.Version)
	}
	if marker.PrevItem == nil {
		return freezerPendingBatch{}, errors.New("pending batch marker missing prevItem")
	}
	if len(marker.Tables) == 0 {
		return freezerPendingBatch{}, errors.New("pending batch marker missing tables")
	}
	return marker, nil
}

func decodeStrictV1TableFamilyJSON(data []byte) (freezerV1TableFamily, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return freezerV1TableFamily{}, fmt.Errorf("decode V1 table family: %w", err)
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return freezerV1TableFamily{}, errors.New("decode V1 table family: expected JSON object")
	}
	var (
		fam     freezerV1TableFamily
		seenKey = make(map[string]struct{}, 2)
	)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return freezerV1TableFamily{}, fmt.Errorf("decode V1 table family key: %w", err)
		}
		key, ok := keyTok.(string)
		if !ok {
			return freezerV1TableFamily{}, errors.New("decode V1 table family: expected string key")
		}
		if _, dup := seenKey[key]; dup {
			return freezerV1TableFamily{}, fmt.Errorf("decode V1 table family: duplicate field %q", key)
		}
		seenKey[key] = struct{}{}
		switch key {
		case "version":
			v, err := decodeStrictUint64Token(dec, "version")
			if err != nil {
				return freezerV1TableFamily{}, fmt.Errorf("decode V1 table family: %w", err)
			}
			if v > math.MaxUint16 {
				return freezerV1TableFamily{}, fmt.Errorf("unsupported V1 table family version %d", v)
			}
			fam.Version = uint16(v)
		case "tables":
			tables, err := decodeStrictUniqueStringArray(dec, "tables")
			if err != nil {
				return freezerV1TableFamily{}, fmt.Errorf("decode V1 table family: %w", err)
			}
			fam.Tables = tables
		default:
			return freezerV1TableFamily{}, fmt.Errorf("decode V1 table family: unknown field %q", key)
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return freezerV1TableFamily{}, fmt.Errorf("decode V1 table family: %w", err)
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
		return freezerV1TableFamily{}, errors.New("decode V1 table family: expected closing brace")
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return freezerV1TableFamily{}, errors.New("decode V1 table family: trailing data")
	}
	if _, ok := seenKey["version"]; !ok {
		return freezerV1TableFamily{}, errors.New("V1 table family missing version")
	}
	if fam.Version != v1TableFamilyVersion {
		return freezerV1TableFamily{}, fmt.Errorf("unsupported V1 table family version %d", fam.Version)
	}
	if len(fam.Tables) == 0 {
		return freezerV1TableFamily{}, errors.New("V1 table family missing tables")
	}
	return fam, nil
}

func readV1TableFamily(cleanDir string) (freezerV1TableFamily, bool, error) {
	path := filepath.Join(cleanDir, v1TableFamilyFilename)
	if err := rejectNonRegularPath(path); err != nil {
		return freezerV1TableFamily{}, false, fmt.Errorf("read V1 table family: %w", err)
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return freezerV1TableFamily{}, false, nil
	}
	if err != nil {
		return freezerV1TableFamily{}, false, fmt.Errorf("read V1 table family: %w", err)
	}
	fam, err := decodeStrictV1TableFamilyJSON(data)
	if err != nil {
		return freezerV1TableFamily{}, false, err
	}
	return fam, true, nil
}

func (f *Freezer) persistV1TableFamily() error {
	if len(f.tables) == 0 {
		return nil
	}
	data, err := json.Marshal(freezerV1TableFamily{
		Version: v1TableFamilyVersion,
		Tables:  f.sortedTableNames(),
	})
	if err != nil {
		return err
	}
	if err := reset(filepath.Join(f.datadir, v1TableFamilyFilename), data); err != nil {
		return fmt.Errorf("persist V1 table family: %w", err)
	}
	f.v1FamilyPersisted = true
	return nil
}

func parseV1TableShardNameWithNum(fileName string) (tableName string, filenum uint32, compressed bool, ok bool) {
	var stem string
	switch {
	case strings.HasSuffix(fileName, ".cdat"):
		stem = strings.TrimSuffix(fileName, ".cdat")
		compressed = true
	case strings.HasSuffix(fileName, ".rdat"):
		stem = strings.TrimSuffix(fileName, ".rdat")
		compressed = false
	default:
		return "", 0, false, false
	}
	dot := strings.LastIndexByte(stem, '.')
	if dot <= 0 {
		return "", 0, false, false
	}
	numStr := stem[dot+1:]
	if len(numStr) < 4 {
		return "", 0, false, false
	}
	for i := 0; i < len(numStr); i++ {
		if numStr[i] < '0' || numStr[i] > '9' {
			return "", 0, false, false
		}
	}
	num, err := strconv.ParseUint(numStr, 10, 32)
	if err != nil {
		return "", 0, false, false
	}
	// Verify canonical `%04d` formatting emitted by dataFilePath(): numbers
	// < 10000 use 4 zero-padded digits; numbers >= 10000 carry no extra zeros.
	if fmt.Sprintf("%04d", num) != numStr {
		return "", 0, false, false
	}
	return stem[:dot], uint32(num), compressed, true
}

func parseV1TableShardName(fileName string) (tableName string, compressed bool, ok bool) {
	name, _, comp, ok := parseV1TableShardNameWithNum(fileName)
	return name, comp, ok
}

// validatePersistedV1Tables performs a strictly read-only recovery planning
// and validation pass over persisted V1 family metadata, index files, metadata
// files, every referenced data shard, pending batch rollback markers, cross-
// table head/tail bounds, pruning compatibility, and V2 coverage boundaries
// under FLOCK BEFORE newTable() creates any files or repair() mutates any table.
func validatePersistedV1Tables(cleanDir string, tables map[string]TableConfig, readonly bool, persistedV2 *v2Store) (hasFamilyMarker bool, err error) {
	fam, hasFam, err := readV1TableFamily(cleanDir)
	if err != nil {
		return false, err
	}
	if hasFam {
		if len(fam.Tables) != len(tables) {
			return false, fmt.Errorf("persisted V1 table family %v does not match configured tables (%d)", fam.Tables, len(tables))
		}
		for _, name := range fam.Tables {
			if _, ok := tables[name]; !ok {
				return false, fmt.Errorf("persisted V1 table family references unconfigured table %s", name)
			}
		}
	}

	entries, err := os.ReadDir(cleanDir)
	if errors.Is(err, os.ErrNotExist) {
		if readonly && len(tables) > 0 {
			return false, err
		}
		return hasFam, nil
	}
	if err != nil {
		return false, err
	}
	type persistedV1Table struct {
		hasCompressedIdx   bool
		hasRawIdx          bool
		idxFile            string
		idxSize            int64
		hasMeta            bool
		metaSize           int64
		metaVersion        uint16
		metaFlushOffset    int64
		metaVirtualTail    uint64
		metaCorrupt        bool
		hasCompressedShard bool
		hasRawShard        bool
		rawShardSizes      map[uint32]int64
		compShardSizes     map[uint32]int64
		maxShardSize       int64
		simItems           uint64
		simHidden          uint64
		durableItems       uint64
		restartPruneTo     uint64
		live               bool // Any physical history evidence (used to reject unconfigured tables)
		recoverable        bool // Positive recoverable logical head or tail (used for markerless family check)
	}
	persisted := make(map[string]*persistedV1Table)
	getInfo := func(name string) *persistedV1Table {
		info := persisted[name]
		if info == nil {
			info = &persistedV1Table{}
			persisted[name] = info
		}
		return info
	}

	for _, entry := range entries {
		fileName := entry.Name()
		var (
			tableName  string
			filenum    uint32
			compressed bool
			kindType   int // 1=.cidx, 2=.ridx, 3=.meta, 4=shard
		)
		switch {
		case strings.HasSuffix(fileName, ".cidx"):
			tableName = strings.TrimSuffix(fileName, ".cidx")
			if tableName != "" {
				kindType = 1
			}
		case strings.HasSuffix(fileName, ".ridx"):
			tableName = strings.TrimSuffix(fileName, ".ridx")
			if tableName != "" {
				kindType = 2
			}
		case strings.HasSuffix(fileName, ".meta"):
			tableName = strings.TrimSuffix(fileName, ".meta")
			if tableName != "" {
				kindType = 3
			}
		default:
			if name, num, comp, ok := parseV1TableShardNameWithNum(fileName); ok {
				tableName = name
				filenum = num
				compressed = comp
				kindType = 4
			}
		}
		if kindType == 0 {
			continue
		}
		fi, infoErr := entry.Info()
		if infoErr != nil {
			if errors.Is(infoErr, os.ErrNotExist) {
				continue
			}
			return false, infoErr
		}
		if fi.Mode()&os.ModeSymlink != 0 || !fi.Mode().IsRegular() {
			return false, fmt.Errorf("freezer table %s file %s must be a regular file (mode %v)", tableName, fileName, fi.Mode())
		}
		switch kindType {
		case 1:
			t := getInfo(tableName)
			t.hasCompressedIdx = true
			t.idxFile = fileName
			t.idxSize = fi.Size()
		case 2:
			t := getInfo(tableName)
			t.hasRawIdx = true
			t.idxFile = fileName
			t.idxSize = fi.Size()
		case 3:
			t := getInfo(tableName)
			t.hasMeta = true
			t.metaSize = fi.Size()
			if fi.Size() > 0 {
				mf, mErr := os.Open(filepath.Join(cleanDir, fileName))
				if mErr != nil {
					return false, mErr
				}
				meta := decodeV2(mf)
				if meta == nil {
					meta = decodeV1(mf)
				}
				_ = mf.Close()
				if meta == nil {
					t.metaCorrupt = true
				} else {
					t.metaVersion = meta.version
					t.metaFlushOffset = meta.flushOffset
					t.metaVirtualTail = meta.virtualTail
				}
			}
		case 4:
			t := getInfo(tableName)
			if compressed {
				t.hasCompressedShard = true
				if t.compShardSizes == nil {
					t.compShardSizes = make(map[uint32]int64)
				}
				t.compShardSizes[filenum] = fi.Size()
			} else {
				t.hasRawShard = true
				if t.rawShardSizes == nil {
					t.rawShardSizes = make(map[uint32]int64)
				}
				t.rawShardSizes[filenum] = fi.Size()
			}
			if fi.Size() > t.maxShardSize {
				t.maxShardSize = fi.Size()
			}
		}
	}

	// Reject compression mismatches before inspecting individual indexes so
	// extension mismatches always surface deterministically.
	for name, cfg := range tables {
		info := persisted[name]
		if info != nil && (info.hasCompressedIdx || info.hasRawIdx || info.hasCompressedShard || info.hasRawShard) {
			if cfg.NoSnappy && (info.hasCompressedIdx || info.hasCompressedShard) {
				return false, fmt.Errorf("freezer table %s compression mismatch: persisted snappy (.cidx/.cdat), requested NoSnappy=true", name)
			}
			if !cfg.NoSnappy && (info.hasRawIdx || info.hasRawShard) {
				return false, fmt.Errorf("freezer table %s compression mismatch: persisted raw (.ridx/.rdat), requested NoSnappy=false", name)
			}
		}
	}

	anyLive := false
	anyRecoverable := false
	for name, info := range persisted {
		_, isConfigured := tables[name]
		hasIdx := info.hasCompressedIdx || info.hasRawIdx
		if info.hasCompressedIdx && info.hasRawIdx {
			return false, fmt.Errorf("freezer table %s has conflicting .cidx and .ridx index files on disk", name)
		}
		if hasIdx && info.idxSize > 0 && info.idxSize < indexEntrySize {
			return false, fmt.Errorf("freezer table %s has truncated index (%d bytes < %d-byte header)", name, info.idxSize, indexEntrySize)
		}
		metaHasHistory := info.hasMeta && (info.metaFlushOffset > indexEntrySize || info.metaVirtualTail > 0 || info.metaCorrupt)
		if (!hasIdx || info.idxSize == 0) && (metaHasHistory || info.maxShardSize > 0) {
			return false, fmt.Errorf("freezer table %s has missing or empty index while metadata/data shards retain history", name)
		}
		if info.hasMeta && info.metaSize == 0 && ((hasIdx && info.idxSize > indexEntrySize) || info.maxShardSize > 0) {
			return false, fmt.Errorf("freezer table %s has empty metadata file for non-empty index/data", name)
		}
		if !info.hasMeta && ((hasIdx && info.idxSize > indexEntrySize) || info.maxShardSize > 0) {
			return false, fmt.Errorf("freezer table %s has empty metadata for non-empty index (%d bytes)", name, info.idxSize)
		}
		if info.hasMeta && info.metaCorrupt {
			return false, fmt.Errorf("freezer table %s has corrupt metadata file", name)
		}
		if info.hasMeta && info.metaVersion == freezerTableV2 {
			if info.metaFlushOffset < 0 || (info.metaFlushOffset > 0 && (info.metaFlushOffset < indexEntrySize || info.metaFlushOffset%indexEntrySize != 0)) {
				return false, fmt.Errorf("freezer table %s has invalid flushOffset %d", name, info.metaFlushOffset)
			}
			if hasIdx && info.idxSize > indexEntrySize && info.metaFlushOffset < indexEntrySize {
				return false, fmt.Errorf("freezer table %s has invalid flushOffset %d for index size %d", name, info.metaFlushOffset, info.idxSize)
			}
		}
		if !hasIdx || info.idxSize < indexEntrySize {
			continue
		}
		idxFile, openErr := os.Open(filepath.Join(cleanDir, info.idxFile))
		if openErr != nil {
			return false, openErr
		}
		noSnappy := info.hasRawIdx
		shards := info.compShardSizes
		if noSnappy {
			shards = info.rawShardSizes
		}
		shardLookup := func(filenum uint32) (int64, bool, error) {
			sz, ok := shards[filenum]
			return sz, ok, nil
		}
		metaSnap := tableMetaSnapshot{
			present:     info.hasMeta,
			size:        info.metaSize,
			version:     info.metaVersion,
			virtualTail: info.metaVirtualTail,
			flushOffset: info.metaFlushOffset,
		}
		// Only enforce readonly strictness on tables actually being opened;
		// unconfigured tables only need liveness classification.
		planReadOnly := readonly && isConfigured
		plan, planErr := inspectTableRecoveryPlan(cleanDir, name, idxFile, info.idxSize, noSnappy, metaSnap, planReadOnly, shardLookup)
		_ = idxFile.Close()
		if planErr != nil {
			if isConfigured {
				return false, planErr
			}
			// An unconfigured table with non-trivial on-disk state will be
			// rejected below as an unconfigured live table.
			if info.idxSize > indexEntrySize || metaHasHistory || info.maxShardSize > 0 {
				info.live = true
				anyLive = true
			}
			continue
		}
		info.simItems = plan.simItems
		info.simHidden = plan.simHidden
		alignedIdxSize := info.idxSize - (info.idxSize % indexEntrySize)
		rawItems := plan.itemOffset + uint64(alignedIdxSize/indexEntrySize) - 1
		durableItems := plan.itemOffset + uint64(plan.effectiveSize/indexEntrySize) - 1
		info.durableItems = durableItems
		if !readonly && isConfigured && plan.itemOffset > 0 {
			// Detect whether writable freezerTable.repair() will physically
			// unlink superseded shards (< tailId) or truncate a surviving
			// pre-prune head shard for an empty sentinel index (R22-P1-2).
			hasSupersededShard := false
			for fnum := range shards {
				if fnum < plan.tailId {
					hasSupersededShard = true
					break
				}
			}
			hasPrePruneHead := plan.simOffsetsSize == indexEntrySize && shards[plan.simLastIndex.filenum] > 0
			if hasSupersededShard || hasPrePruneHead {
				info.restartPruneTo = plan.itemOffset
			}
		}
		if plan.simItems > 0 || plan.simHidden > 0 {
			info.recoverable = true
			anyRecoverable = true
		}
		if durableItems > 0 || rawItems > 0 || plan.simHidden > 0 || info.maxShardSize > 0 {
			info.live = true
			anyLive = true
		}
	}

	for name := range tables {
		info := persisted[name]
		if readonly {
			if info == nil || (!info.hasCompressedIdx && !info.hasRawIdx) {
				return false, fmt.Errorf("freezer table %s index file missing: %w", name, os.ErrNotExist)
			}
			if !info.hasMeta {
				return false, fmt.Errorf("freezer table %s metadata file missing: %w", name, os.ErrNotExist)
			}
			if info.metaSize == 0 {
				return false, fmt.Errorf("freezer table %s has uninitialized metadata: %w", name, errReadOnly)
			}
			if info.idxSize == 0 {
				return false, fmt.Errorf("index file(path: %s, name: %s) is empty: %w", cleanDir, name, errReadOnly)
			}
		}
		if (info == nil || (!info.hasCompressedIdx && !info.hasRawIdx)) && anyLive {
			return false, fmt.Errorf("freezer table %s does not exist on disk while persisted V1 tables have non-empty history", name)
		}
		if !hasFam && anyRecoverable && (info == nil || !info.recoverable) {
			return false, fmt.Errorf("markerless legacy freezer table %s has zero recoverable head while sibling V1 tables have non-empty history", name)
		}
	}
	if anyLive {
		for name, info := range persisted {
			if !info.live {
				continue
			}
			if _, ok := tables[name]; !ok {
				return false, fmt.Errorf("persisted non-empty V1 freezer table %s is missing from configured tables", name)
			}
		}
	}

	// Simulate cross-table validate()/repair(), pending-batch rollback,
	// pruning compatibility, and V2 boundary constraints strictly read-only
	// BEFORE any V1 table is opened or mutated.
	pendingBatch, hasPendingBatch, err := readPendingBatchMarkerFromDir(cleanDir)
	if err != nil {
		return false, err
	}
	names := make([]string, 0, len(tables))
	for name := range tables {
		names = append(names, name)
	}
	sort.Strings(names)
	tableItems := make(map[string]uint64, len(tables))
	tableHidden := make(map[string]uint64, len(tables))
	tableDurableItems := make(map[string]uint64, len(tables))
	for _, name := range names {
		if info := persisted[name]; info != nil {
			tableItems[name] = info.simItems
			tableHidden[name] = info.simHidden
			tableDurableItems[name] = info.durableItems
		}
	}

	var (
		finalHead       uint64
		finalTail       uint64
		finalTableHides = make(map[string]uint64, len(tables))
	)
	if readonly {
		if len(names) == 0 {
			if hasPendingBatch {
				if err := validatePendingBatchMarkerAgainstConfig(pendingBatch, tables, persistedV2, 0); err != nil {
					return false, err
				}
			}
		} else {
			head := tableItems[names[0]]
			var prunedTail *uint64
			for _, kind := range names {
				cfg := tables[kind]
				if head != tableItems[kind] {
					return false, fmt.Errorf("freezer table %s has a differing head: %d != %d", kind, tableItems[kind], head)
				}
				if !cfg.Prunable {
					if tableHidden[kind] != 0 {
						return false, fmt.Errorf("non-prunable freezer table '%s' has a non-zero tail: %d", kind, tableHidden[kind])
					}
					finalTableHides[kind] = 0
				} else {
					if prunedTail == nil {
						tmp := tableHidden[kind]
						prunedTail = &tmp
					}
					if *prunedTail != tableHidden[kind] {
						return false, fmt.Errorf("freezer table %s has differing tail: %d != %d", kind, tableHidden[kind], *prunedTail)
					}
					finalTableHides[kind] = *prunedTail
				}
			}
			if prunedTail == nil {
				tmp := uint64(0)
				prunedTail = &tmp
			}
			if hasPendingBatch {
				if err := validatePendingBatchMarkerAgainstConfig(pendingBatch, tables, persistedV2, *prunedTail); err != nil {
					return false, err
				}
				if head > *pendingBatch.PrevItem {
					return false, fmt.Errorf("freezer has uncommitted eager batch pending rollback to %d (head %d)", *pendingBatch.PrevItem, head)
				}
			}
			finalHead = head
			finalTail = *prunedTail
		}
	} else {
		head := uint64(math.MaxUint64)
		prunedTail := uint64(0)
		for _, kind := range names {
			if tableItems[kind] < head {
				head = tableItems[kind]
			}
			if tableHidden[kind] > prunedTail {
				prunedTail = tableHidden[kind]
			}
		}
		if len(names) == 0 {
			head = 0
		}
		if hasPendingBatch {
			if err := validatePendingBatchMarkerAgainstConfig(pendingBatch, tables, persistedV2, prunedTail); err != nil {
				return false, err
			}
			if *pendingBatch.PrevItem < head {
				head = *pendingBatch.PrevItem
			}
		}
		if head < prunedTail {
			return false, fmt.Errorf("freezer repair impossible: minimum table head %d is below maximum hidden tail %d", head, prunedTail)
		}
		if !hasFam && !hasPendingBatch && head == 0 {
			for _, kind := range names {
				if n := tableItems[kind]; n > 0 {
					return false, fmt.Errorf("markerless legacy freezer repair refuses to truncate non-empty table %s (%d items) to 0", kind, n)
				}
			}
		}
		for _, kind := range names {
			cfg := tables[kind]
			if !cfg.Prunable && tableHidden[kind] != 0 {
				return false, fmt.Errorf("non-prunable freezer table %s has non-zero tail %d", kind, tableHidden[kind])
			}
			if !cfg.Prunable && prunedTail != 0 {
				return false, fmt.Errorf("non-prunable freezer table %s cannot match pruned tail %d", kind, prunedTail)
			}
			if cfg.Prunable {
				finalTableHides[kind] = prunedTail
			} else {
				finalTableHides[kind] = 0
			}
		}
		finalHead = head
		finalTail = prunedTail
	}

	if persistedV2 != nil {
		if coverage := persistedV2.coverage; coverage > finalHead {
			// Direct-V2 eligibility requires EVERY original V1 table to have
			// already been empty or fully reclaimed (tableHidden == tableItems)
			// BEFORE any projected common-head truncation, as well as after
			// cross-table tail projection. Otherwise a zero-head or shortened
			// sibling could trigger direct-V2 promotion while truncating away
			// uncovered healthy V1 history in sibling tables.
			for _, kind := range names {
				if tableHidden[kind] != tableItems[kind] || tableHidden[kind] != tableDurableItems[kind] {
					return false, fmt.Errorf("ancient V2 coverage %d exceeds live V1 table %s head %d (durable %d) tail %d (projected common head %d)", coverage, kind, tableItems[kind], tableDurableItems[kind], tableHidden[kind], finalHead)
				}
				if finalTableHides[kind] != finalHead {
					return false, fmt.Errorf("ancient V2 coverage %d exceeds live V1 table %s head %d tail %d", coverage, kind, finalHead, finalTableHides[kind])
				}
			}
		} else if coverage > 0 && finalTail > coverage {
			return false, fmt.Errorf("ancient V2 coverage %d leaves a gap before V1 tail %d", coverage, finalTail)
		}
		// If writable startup repair() will unlink superseded V1 shards or
		// truncate a surviving pre-prune head shard covering [0, itemOffset),
		// verify full replacement V2 integrity BEFORE any table is opened or
		// mutated (R22-P1-2).
		if !readonly && persistedV2.coverage > 0 {
			var restartPruneRanges []v2ReclaimRange
			for _, kind := range names {
				if info := persisted[kind]; info != nil && info.restartPruneTo > 0 {
					restartPruneRanges = append(restartPruneRanges, v2ReclaimRange{from: 0, to: info.restartPruneTo})
				}
			}
			if len(restartPruneRanges) > 0 {
				expectedTables := make(map[string]struct{}, len(tables))
				for name := range tables {
					expectedTables[name] = struct{}{}
				}
				if err := verifyV2StoreRangesReclaimable(cleanDir, expectedTables, func() *v2Store { return persistedV2 }, nil, restartPruneRanges); err != nil {
					return false, fmt.Errorf("verify persisted ancient V2 before restart V1 cleanup: %w", err)
				}
			}
		}
	}
	return hasFam, nil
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
			// A read-only filesystem ancestor above fromDir (i >= 1, e.g. a
			// writable bind-mount under read-only "/") cannot contain an
			// unsynced newly created child. All other errors — including
			// permission failures at any ancestor depth — fail closed so an
			// unverified directory chain is never accepted as durable.
			if i >= 1 && isReadOnlyFSErr(err) {
				continue
			}
			return err
		}
	}
	return nil
}

// ensureFreezerDir verifies cleanDir exists for readonly opens (without ever
// creating directories) and, for writable opens, creates any missing ancestors
// while durably synchronizing the full existing ancestor chain and every newly
// created directory through its parent before FLOCK or table files are created.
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
	// Always synchronize existing directory ancestry on writable startup, even
	// if FLOCK already exists on disk (a pre-existing lock pathname alone does
	// not prove prior parent-directory durability).
	return syncExistingAncestors(absDir)
}

func (f *Freezer) batchPendingPath() string {
	return filepath.Join(f.datadir, batchPendingFilename)
}

func (f *Freezer) sortedTableNames() []string {
	names := make([]string, 0, len(f.tables))
	for name := range f.tables {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func readPendingBatchMarkerFromDir(cleanDir string) (freezerPendingBatch, bool, error) {
	path := filepath.Join(cleanDir, batchPendingFilename)
	if err := rejectNonRegularPath(path); err != nil {
		return freezerPendingBatch{}, false, fmt.Errorf("read pending batch marker: %w", err)
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return freezerPendingBatch{}, false, nil
	}
	if err != nil {
		return freezerPendingBatch{}, false, fmt.Errorf("read pending batch marker: %w", err)
	}
	marker, err := decodeStrictPendingBatchJSON(data)
	if err != nil {
		return freezerPendingBatch{}, false, err
	}
	return marker, true, nil
}

func validatePendingBatchMarkerAgainstConfig(marker freezerPendingBatch, tables map[string]TableConfig, v2Store *v2Store, prunedTail uint64) error {
	if len(marker.Tables) != len(tables) {
		return fmt.Errorf("pending batch marker table set %v does not match configured tables (%d)", marker.Tables, len(tables))
	}
	for _, name := range marker.Tables {
		if _, ok := tables[name]; !ok {
			return fmt.Errorf("pending batch marker references unconfigured table %s", name)
		}
	}
	prevItem := *marker.PrevItem
	if prevItem < prunedTail {
		return fmt.Errorf("pending batch rollback target %d is below tail %d", prevItem, prunedTail)
	}
	if v2Store != nil && prevItem < v2Store.coverage {
		return fmt.Errorf("pending batch rollback target %d is below immutable V2 coverage %d", prevItem, v2Store.coverage)
	}
	return nil
}

func (f *Freezer) readPendingBatchMarker() (freezerPendingBatch, bool, error) {
	return readPendingBatchMarkerFromDir(f.datadir)
}

func (f *Freezer) validatePendingBatchMarker(marker freezerPendingBatch, prunedTail uint64) error {
	if len(marker.Tables) != len(f.tables) {
		return fmt.Errorf("pending batch marker table set %v does not match configured tables (%d)", marker.Tables, len(f.tables))
	}
	for _, name := range marker.Tables {
		if _, ok := f.tables[name]; !ok {
			return fmt.Errorf("pending batch marker references unconfigured table %s", name)
		}
	}
	prevItem := *marker.PrevItem
	if prevItem < prunedTail {
		return fmt.Errorf("pending batch rollback target %d is below tail %d", prevItem, prunedTail)
	}
	if f.v2 != nil && prevItem < f.v2.coverage {
		return fmt.Errorf("pending batch rollback target %d is below immutable V2 coverage %d", prevItem, f.v2.coverage)
	}
	return nil
}

func (f *Freezer) writePendingBatchMarker(prevItem uint64) error {
	if hook := f.testBeforePendingBatchMarkerSave; hook != nil {
		if err := hook(); err != nil {
			return err
		}
	}
	target := prevItem
	data, err := json.Marshal(freezerPendingBatch{
		Version:  batchPendingVersion,
		PrevItem: &target,
		Tables:   f.sortedTableNames(),
	})
	if err != nil {
		return err
	}
	if err := reset(f.batchPendingPath(), data); err != nil {
		return err
	}
	f.pendingBatchDirSync = false
	return nil
}

func (f *Freezer) clearPendingBatchMarker() (removed bool, err error) {
	path := f.batchPendingPath()
	if err := os.Remove(path); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
		if !f.pendingBatchDirSync {
			return false, nil
		}
	} else {
		removed = true
		f.pendingBatchDirSync = true
	}
	if err := atomicRenameSyncDir(f.datadir); err != nil {
		return removed, err
	}
	f.pendingBatchDirSync = false
	return removed, nil
}

// Stats is a stable, read-only snapshot of freezer-wide and per-table bounds.
// Head is the append head (exclusive), Tail is the freezer-wide virtual tail
// enforced by TruncateTail, and Tables records each table's physical and
// virtual tail state.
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

// RepairStats describes the most recent writable-open repair pass. Applied is
// true when at least one table was truncated to the common freezer bounds.
type RepairStats struct {
	Applied    bool               `json:"applied"`
	TargetHead uint64             `json:"targetHead"`
	TargetTail uint64             `json:"targetTail"`
	RecordedAt string             `json:"recordedAt,omitempty"`
	Tables     []TableRepairStats `json:"tables,omitempty"`
}

// TableRepairStats records one table bound change made by freezer repair.
type TableRepairStats struct {
	Name             string `json:"name"`
	HeadBefore       uint64 `json:"headBefore"`
	HeadAfter        uint64 `json:"headAfter"`
	HiddenTailBefore uint64 `json:"hiddenTailBefore"`
	HiddenTailAfter  uint64 `json:"hiddenTailAfter"`
}

func (s RepairStats) clone() RepairStats {
	out := s
	out.Tables = append([]TableRepairStats(nil), s.Tables...)
	return out
}

type freezerRepairMetrics struct {
	applied    *metrics.Gauge
	tables     *metrics.Gauge
	targetHead *metrics.Gauge
	targetTail *metrics.Gauge
	recordedAt *metrics.Gauge
	events     *metrics.Counter
}

func newFreezerRepairMetrics(namespace string) freezerRepairMetrics {
	prefix := namespace + "ancient/repair/"
	return freezerRepairMetrics{
		applied:    metrics.GetOrRegisterGauge(prefix+"applied", nil),
		tables:     metrics.GetOrRegisterGauge(prefix+"tables", nil),
		targetHead: metrics.GetOrRegisterGauge(prefix+"target/head", nil),
		targetTail: metrics.GetOrRegisterGauge(prefix+"target/tail", nil),
		recordedAt: metrics.GetOrRegisterGauge(prefix+"recorded", nil),
		events:     metrics.GetOrRegisterCounter(prefix+"events", nil),
	}
}

func (m freezerRepairMetrics) update(repair RepairStats, countEvent bool) {
	applied := int64(0)
	if repair.Applied {
		applied = 1
	}
	m.applied.Update(applied)
	m.tables.Update(int64(len(repair.Tables)))
	m.targetHead.Update(uint64MetricValue(repair.TargetHead))
	m.targetTail.Update(uint64MetricValue(repair.TargetTail))
	m.recordedAt.Update(repairRecordedUnix(repair.RecordedAt))
	if countEvent && repair.Applied {
		m.events.Inc(1)
	}
}

func repairRecordedUnix(recordedAt string) int64 {
	if recordedAt == "" {
		return 0
	}
	ts, err := time.Parse(time.RFC3339Nano, recordedAt)
	if err != nil {
		return 0
	}
	return ts.Unix()
}

func uint64MetricValue(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v)
}

// TableStats describes one freezer table's storage bounds. PhysicalTail is the
// first row still backed by local data files, while HiddenTail is the virtual
// tail used to hide rows after TruncateTail and before/after physical shard
// reclamation. VisibleSize excludes HiddenSize.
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

// NewFreezer creates a freezer instance for maintaining immutable ordered
// data according to the given parameters.
//
// The 'tables' argument defines the freezer tables and their configuration.
// Each value is a TableConfig specifying whether snappy compression is
// disabled (NoSnappy) and whether the table is prunable from the virtual tail.
func NewFreezer(datadir string, namespace string, readonly bool, maxTableSize uint32, tables map[string]TableConfig) (*Freezer, error) {
	// Create the initial freezer object
	var (
		readMeter  = metrics.NewRegisteredMeter(namespace+"ancient/read", nil)
		writeMeter = metrics.NewRegisteredMeter(namespace+"ancient/write", nil)
		sizeGauge  = metrics.NewRegisteredGauge(namespace+"ancient/size", nil)
	)
	// Normalize datadir before Lstat so trailing slashes or "/." cannot
	// bypass symlink rejection, then anchor to an absolute path so later
	// os.Chdir calls cannot redirect operational paths (§6).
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
	// Leveldb/Pebble uses LOCK as the filelock filename. To prevent the
	// name collision, we use FLOCK as the lock name.
	flockFile := filepath.Join(cleanDir, "FLOCK")
	if err := ensureFreezerDir(cleanDir, readonly); err != nil {
		return nil, err
	}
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

	// Open and validate any retained immutable V2 store, transaction index,
	// and complete read-only V1 recovery plan BEFORE creating or repairing V1
	// tables so incompatible table families, compression settings, corrupt
	// shards/indexes, or V2 boundary violations are rejected non-destructively.
	configuredTables := make(map[string]struct{}, len(tables))
	for name := range tables {
		configuredTables[name] = struct{}{}
	}
	v2Store, err := openV2Store(cleanDir)
	if err != nil {
		lock.Unlock()
		return nil, fmt.Errorf("open ancient V2: %w", err)
	}
	if err := validateV2StoreTableSet(v2Store, configuredTables); err != nil {
		_ = v2Store.Close()
		lock.Unlock()
		return nil, err
	}
	txIndex, err := OpenTransactionIndexStore(cleanDir)
	if err != nil {
		_ = v2Store.Close()
		lock.Unlock()
		return nil, fmt.Errorf("open ancient transaction index: %w", err)
	}
	if coverage := txIndex.Coverage(); coverage > v2Store.coverage {
		_ = txIndex.Close()
		_ = v2Store.Close()
		lock.Unlock()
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
			lock.Unlock()
			return nil, pErr
		}
		if hasPending {
			if pendingExp.AuthorizedTail > v2Store.coverage {
				_ = txIndex.Close()
				_ = v2Store.Close()
				lock.Unlock()
				return nil, fmt.Errorf("transaction index pending expiry tail %d exceeds ancient V2 coverage %d", pendingExp.AuthorizedTail, v2Store.coverage)
			}
			hasPendingTxExpiry = true
			if pendingExp.AuthorizedTail > authorizedStartupFloor {
				authorizedStartupFloor = pendingExp.AuthorizedTail
			}
			// Reject any persisted manifest tail exceeding max(v2Tail, pending.AuthorizedTail)
			// independently of orphan-run overlap so a lagging tx-index cannot accept
			// an unauthorized empty manifest and authorize hot tx-* pruning (R27-P1-1).
			if txIndex != nil && txIndex.Tail() > authorizedStartupFloor {
				_ = txIndex.Close()
				_ = v2Store.Close()
				lock.Unlock()
				return nil, fmt.Errorf("transaction index tail %d exceeds authorized tail %d", txIndex.Tail(), authorizedStartupFloor)
			}
		}
		if err := checkUnexplainedAdvancedTransactionIndexTail(cleanDir, txIndex, authorizedStartupFloor); err != nil {
			_ = txIndex.Close()
			_ = v2Store.Close()
			lock.Unlock()
			return nil, err
		}
	}
	hasV1FamilyMarker, err := validatePersistedV1Tables(cleanDir, tables, readonly, v2Store)
	if err != nil {
		_ = txIndex.Close()
		_ = v2Store.Close()
		lock.Unlock()
		return nil, err
	}

	// Open all the supported data tables
	freezer := &Freezer{
		datadir:           cleanDir,
		readonly:          readonly,
		tables:            make(map[string]*freezerTable),
		v2:                v2Store,
		txIndex:           txIndex,
		v2ExpiredSyncDirs: make(map[string]struct{}),
		v1FamilyPersisted: hasV1FamilyMarker,
		repairMetrics:     newFreezerRepairMetrics(namespace),
		instanceLock:      lock,
	}
	freezer.v2OrphanTempsDirty.Store(true)
	if freezer.v2 != nil {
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
		for _, table := range freezer.tables {
			_ = table.closeWithoutSync()
		}
		_ = lock.Unlock()
	}

	// Create the tables.
	for name, config := range tables {
		table, err := newTable(cleanDir, name, readMeter, writeMeter, sizeGauge, maxTableSize, config.toInternal(), readonly)
		if err != nil {
			closeOnErr()
			return nil, err
		}
		freezer.tables[name] = table
	}
	if freezer.readonly {
		// In readonly mode only validate, don't truncate.
		// validate also sets `freezer.frozen`.
		err = freezer.validate()
	} else {
		// Truncate all tables to common length.
		err = freezer.repair()
	}
	if err != nil {
		closeOnErr()
		return nil, err
	}
	if !readonly && !freezer.v1FamilyPersisted && len(freezer.tables) > 0 && (freezer.head.Load() > 0 || freezer.tail.Load() > 0) {
		// Persist durable V1 table-family identity when upgrading a legacy
		// store that already holds non-empty V1 history.
		if err := freezer.persistV1TableFamily(); err != nil {
			closeOnErr()
			return nil, err
		}
	}
	if !freezer.repairStats.Applied {
		freezer.loadPersistedRepairStats()
	}
	freezer.repairMetrics.update(freezer.repairStats, false)
	if coverage := freezer.v2.coverage; coverage > freezer.head.Load() {
		// Fresh-sync direct V2 leaves the legacy V1 tables fully reclaimed at
		// their last head. The immutable manifest prefix is then the durable
		// logical head and survives a crash without separate metadata.
		for kind, table := range freezer.tables {
			if table.itemHidden.Load() != table.items.Load() {
				closeOnErr()
				return nil, fmt.Errorf("ancient V2 coverage %d exceeds live V1 table %s head %d tail %d", coverage, kind, table.items.Load(), table.itemHidden.Load())
			}
		}
		freezer.head.Store(coverage)
	} else if coverage > 0 && freezer.tail.Load() > coverage {
		closeOnErr()
		return nil, fmt.Errorf("ancient V2 coverage %d leaves a gap before V1 tail %d", coverage, freezer.tail.Load())
	}
	if !readonly {
		if freezer.v2 != nil && (freezer.v2.coverage > 0 || freezer.v2.tail > 0) {
			tableNames := make([]string, 0, len(freezer.tables))
			for name := range freezer.tables {
				tableNames = append(tableNames, name)
			}
			sort.Strings(tableNames)
			if err := syncPublishedV2Dirs(cleanDir, tableNames, freezer.v2, nil); err != nil {
				closeOnErr()
				return nil, err
			}
			// Reconcile any unreferenced legacy tx_infos segment files left on
			// disk by a crash between manifest replacement and legacy unlink
			// (R22-P1-4, R23-P1-1). Fail closed if replacement identity,
			// integrity, or durability verification fails so writable startup
			// never opens over a corrupted/aliased replacement or drops the
			// legacy copy.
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
				// Record pending retry even when cleanup fails before the first
				// directory is touched (e.g. v2 base sync or first unlink error).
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
			// Orphan cleanup is a space-reclamation repair. A transient unlink or
			// directory-sync error must not make an otherwise valid index unusable;
			// regular index maintenance retries the same cleanup.
			freezer.txIndexCleanupPending.Store(true)
			freezerLog.Warn("Orphan tx-index cleanup failed", "db", datadir, "err", cleanupErr)
		} else {
			if hasPendingTxExpiry {
				// Clear the durable expiry authorization marker ONLY once no
				// intentionally retained unpublished run still overlaps
				// (v2Tail, txIndex.Tail()) (R28-P2-1).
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
		if freezer.txIndex != nil {
			if selErr := validateSelectedTransactionIndexStore(cleanDir, freezer.txIndex); selErr != nil {
				freezerLog.Warn("Skip orphan tx-index v4 upgrade temp cleanup: manifest validation failed", "db", datadir, "err", selErr)
			} else if tmpCleanupErr := cleanupTransactionIndexV4UpgradeTemps(
				filepath.Join(cleanDir, transactionIndexDirectoryName, transactionIndexRunsDirectory),
				protectedTransactionIndexStoreRunNames(freezer.txIndex),
			); tmpCleanupErr != nil {
				freezerLog.Warn("Orphan tx-index v4 upgrade temp cleanup failed", "db", datadir, "err", tmpCleanupErr)
			}
		}
	}

	// Create the write batch.
	freezer.writeBatch = newFreezerBatch(freezer)
	registerOpenWritableFreezer(freezer)

	freezerLog.Info("Ancient database opened", "db", datadir, "readonly", readonly)
	return freezer, nil
}

// Close terminates the chain freezer, closing all the data files.
func (f *Freezer) Close() error {
	if hook := f.testBeforeCloseLock; hook != nil {
		hook()
	}
	f.v2BuildMu.Lock()
	defer f.v2BuildMu.Unlock()
	f.v2Migrate.Lock()
	defer f.v2Migrate.Unlock()
	f.writeLock.Lock()
	defer f.writeLock.Unlock()

	var errs []error
	f.closeOnce.Do(func() {
		recoveryErr := f.checkRecoveryErr()
		skipTableSync := recoveryErr != nil || f.pendingBatchDirSync
		if recoveryErr != nil {
			errs = append(errs, recoveryErr)
		} else if f.pendingBatchDirSync {
			errs = append(errs, errors.New("freezer closing with unresolved pending batch marker directory sync"))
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
		if hook := f.testAfterCloseDetachV2; hook != nil {
			hook()
		}
		for _, table := range f.tables {
			var err error
			if skipTableSync {
				err = table.closeWithoutSync()
			} else {
				err = table.Close()
			}
			if err != nil {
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
// runs covering blocks >= minBlock, skipping older historical runs on disk.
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
	// The selected runs are immutable and were validated when installed. Check
	// the durable manifest on every publish, but only reopen all directories if
	// a previous publish left the live view stale (for example, after a failed
	// post-commit install). Reopening them twice per healthy publish allocates
	// proportional to the entire historical index.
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
	// Readers hold v2Mu.RLock through lookup. Installing the newly verified run
	// under its write lock makes the coverage and run list visible together;
	// existing run handles and directories retain their original ownership.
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
	var versionAt func(int) (uint32, error)
	if len(f.txIndex.runs) == len(f.txIndex.manifestRuns) {
		runs := f.txIndex.runs
		versionAt = func(i int) (uint32, error) {
			if runs[i] == nil {
				return 0, nil
			}
			return runs[i].Version(), nil
		}
	}
	_, ok, err := selectTransactionIndexMergePairWithVersions(transactionIndexManifest{Runs: f.txIndex.manifestRuns}, versionAt, maxRows)
	return err == nil && ok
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

func (f *Freezer) compactTransactionIndexWithStatsContext(ctx context.Context, maxRows uint64) (TransactionIndexCompactStats, error) {
	var stats TransactionIndexCompactStats
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return stats, err
	}
	f.v2Migrate.Lock()
	defer f.v2Migrate.Unlock()
	if f.readonly {
		return stats, errReadOnly
	}
	// Reconcile the in-memory view only when necessary. A previous pass may
	// have published a new manifest and then failed before reloading it; using
	// that stale view as a deletion authority could remove the newly selected
	// merged run. Avoid reopening the multi-megabyte run directories on every
	// healthy maintenance pass.
	var current *TransactionIndexStore
	if err := f.withRecoveryCheckReadLock(false, func() error {
		current = f.txIndex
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
	}); err != nil {
		return stats, err
	}
	if err := ctx.Err(); err != nil {
		return stats, err
	}
	var knownVersions []uint32
	f.v2Mu.RLock()
	if current != nil && len(current.runs) == len(current.manifestRuns) && len(current.runs) >= 2 {
		knownVersions = make([]uint32, len(current.runs))
		for i, run := range current.runs {
			if run != nil {
				knownVersions[i] = run.Version()
			}
		}
	}
	f.v2Mu.RUnlock()
	outcome, merged, err := compactTransactionIndexWithVersionsContext(ctx, f.datadir, maxRows, knownVersions, func(pub func() error) error {
		return f.withRecoveryCheckReadLock(false, pub)
	})
	if err != nil || !merged {
		return stats, err
	}
	if err := ctx.Err(); err != nil {
		stats.Merged = true
		return stats, err
	}
	if err := f.withRecoveryCheckReadLock(false, func() error {
		swapped := false
		if mergedRun, openErr := OpenTransactionIndexRun(outcome.result.Path); openErr == nil {
			var oldLeft, oldRight *TransactionIndexRun
			f.v2Mu.Lock()
			f.txIndexMu.Lock()
			if f.txIndex == current && outcome.mergeAt >= 0 && outcome.mergeAt+1 < len(current.runs) &&
				len(current.runs) == len(current.manifestRuns) &&
				current.manifestRuns[outcome.mergeAt] == outcome.left &&
				current.manifestRuns[outcome.mergeAt+1] == outcome.right {
				oldLeft, oldRight = current.runs[outcome.mergeAt], current.runs[outcome.mergeAt+1]
				newRuns := make([]*TransactionIndexRun, 0, len(current.runs)-1)
				newRuns = append(newRuns, current.runs[:outcome.mergeAt]...)
				newRuns = append(newRuns, mergedRun)
				newRuns = append(newRuns, current.runs[outcome.mergeAt+2:]...)
				newManifest := make([]transactionIndexManifestRun, 0, len(current.manifestRuns)-1)
				newManifest = append(newManifest, current.manifestRuns[:outcome.mergeAt]...)
				newManifest = append(newManifest, outcome.mergedDecl)
				newManifest = append(newManifest, current.manifestRuns[outcome.mergeAt+2:]...)
				current.runs = newRuns
				current.manifestRuns = newManifest
				swapped = true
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

// Ancient retrieves an ancient binary blob from the append-only immutable files.
func (f *Freezer) Ancient(kind string, number uint64) ([]byte, error) {
	return f.ancientRead(kind, number, false)
}

// AncientNoCopy returns an immutable view into a decoded V2 frame. Callers must
// not mutate the returned bytes. V1 data follows the same immutable contract.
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
	table := f.tables[kind]
	if table == nil {
		return nil, errUnknownTable
	}
	tryReadV2 := func() ([]byte, bool, error) {
		f.v2Mu.RLock()
		if f.closed.Load() {
			f.v2Mu.RUnlock()
			return nil, true, errClosed
		}
		store := f.v2
		if store == nil {
			f.v2Mu.RUnlock()
			return nil, false, nil
		}
		segment, ok := store.find(kind, number)
		if !ok {
			f.v2Mu.RUnlock()
			return nil, false, nil
		}
		store.pin()
		segment.pin()
		f.v2Mu.RUnlock()

		defer store.unpin()
		defer segment.unpin()
		data, err := store.readSegmentRecord(segment, number, noCopy)
		return data, true, err
	}
	if number < f.V2Tail() {
		return nil, errOutOfBounds
	}
	if data, ok, err := tryReadV2(); ok {
		if err == nil {
			return data, nil
		}
		if errors.Is(err, errClosed) {
			return nil, errClosed
		}
		// A published segment can overlap V1 until reclamation. Keep the
		// verified source as a fallback during that rollback window, bounded
		// by committed head and logical V2 tail.
		if f.closed.Load() {
			return nil, errClosed
		}
		if number < f.V2Tail() || number >= f.head.Load() || !table.has(number) {
			return nil, err
		}
	}
	// Never expose uncommitted eager V1 appends or truncated-and-reused slots:
	// bracket V1 table reads with the v1TruncateGen seqlock, committed f.head,
	// and logical V2 tail without acquiring blocking writeLock on reads.
	for {
		if f.closed.Load() {
			return nil, errClosed
		}
		if err := f.checkRecoveryErr(); err != nil {
			return nil, err
		}
		tGen := f.v1TruncateGen.Load()
		if tGen&1 != 0 {
			runtime.Gosched()
			continue
		}
		if number < f.V2Tail() {
			return nil, errOutOfBounds
		}
		if number >= f.head.Load() {
			if data, ok, v2Err := tryReadV2(); ok {
				return data, v2Err
			}
			if f.closed.Load() {
				return nil, errClosed
			}
			return nil, errOutOfBounds
		}
		if hook := f.testBeforeV1Retrieve; hook != nil {
			hook()
		}
		if f.closed.Load() {
			return nil, errClosed
		}
		data, err := table.Retrieve(number)
		if f.closed.Load() {
			return nil, errClosed
		}
		if f.v1TruncateGen.Load() != tGen {
			if recErr := f.checkRecoveryErr(); recErr != nil {
				return nil, recErr
			}
			continue
		}
		if number < f.V2Tail() {
			return nil, errOutOfBounds
		}
		if number >= f.head.Load() {
			if data, ok, v2Err := tryReadV2(); ok {
				return data, v2Err
			}
			return nil, errOutOfBounds
		}
		if err == nil || !errors.Is(err, errOutOfBounds) {
			return data, err
		}
		// Online V2 migration installs a new V2 segment under v2Mu before
		// reclaiming the migrated V1 tail. If that transition completed between
		// our V2 miss and table.Retrieve, the row is now authoritative in V2.
		if data, ok, v2Err := tryReadV2(); ok {
			return data, v2Err
		}
		return nil, err
	}
}

// AncientRange retrieves multiple items in sequence, starting from the index 'start'.
// It will return
//   - at most 'count' items,
//   - if maxBytes is specified: at least 1 item (even if exceeding the maxByteSize),
//     but will otherwise return as many items as fit into maxByteSize.
//   - if maxBytes is not specified, 'count' items will be returned if they are present.
func (f *Freezer) AncientRange(kind string, start, count, maxBytes uint64) ([][]byte, error) {
	if f.closed.Load() {
		return nil, errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return nil, err
	}
	table := f.tables[kind]
	if table == nil {
		return nil, errUnknownTable
	}
	if count == 0 {
		return nil, nil
	}
	if start < f.V2Tail() {
		return nil, errOutOfBounds
	}
	var (
		output    [][]byte
		total     uint64
		next      = start
		remaining = count
	)
	for remaining > 0 {
		if f.closed.Load() {
			return nil, errClosed
		}
		if err := f.checkRecoveryErr(); err != nil {
			return nil, err
		}
		if next < f.V2Tail() {
			if len(output) > 0 {
				return output, nil
			}
			return nil, errOutOfBounds
		}
		var remBytes uint64
		if maxBytes != 0 {
			if len(output) > 0 && total >= maxBytes {
				return output, nil
			}
			remBytes = maxBytes - total
		}
		var (
			v2Covered   bool
			v2Coverage  uint64
			v2Items     [][]byte
			v2Err       error
			leasedStore *v2Store
			segBuf      [4]*v2SegmentReader
			pinnedSegs  []*v2SegmentReader
		)
		f.v2Mu.RLock()
		if f.closed.Load() {
			f.v2Mu.RUnlock()
			return nil, errClosed
		}
		store := f.v2
		if store != nil && len(store.segments[kind]) > 0 && next < store.coverage {
			v2Covered = true
			v2Coverage = store.coverage
			pinnedSegs = store.pinRangeSegmentsLocked(kind, next, remaining, segBuf[:0])
			if len(pinnedSegs) > 0 {
				store.pin()
				leasedStore = store
			} else {
				v2Err = errOutOfBounds
			}
		}
		f.v2Mu.RUnlock()

		if leasedStore != nil {
			v2Items, v2Err = func() ([][]byte, error) {
				defer leasedStore.unpin()
				defer func() {
					for _, seg := range pinnedSegs {
						seg.unpin()
					}
				}()
				return leasedStore.readPinnedRange(pinnedSegs, next, remaining, remBytes, v2Coverage)
			}()
		}

		if v2Covered {
			if v2Err != nil {
				if len(output) == 0 {
					for {
						if f.closed.Load() {
							return nil, errClosed
						}
						if recErr := f.checkRecoveryErr(); recErr != nil {
							return nil, recErr
						}
						tGen := f.v1TruncateGen.Load()
						if tGen&1 != 0 {
							runtime.Gosched()
							continue
						}
						if next < f.V2Tail() {
							break
						}
						committedHead := f.head.Load()
						if next >= committedHead || !table.has(next) {
							break
						}
						if hook := f.testBeforeV1Retrieve; hook != nil {
							hook()
						}
						if f.closed.Load() {
							return nil, errClosed
						}
						items, fbErr := table.RetrieveItems(start, min(count, committedHead-start), maxBytes)
						if f.closed.Load() {
							return nil, errClosed
						}
						if f.v1TruncateGen.Load() != tGen {
							continue
						}
						if start < f.V2Tail() || start+uint64(len(items)) > f.head.Load() {
							continue
						}
						return items, fbErr
					}
				}
				if len(output) > 0 && errors.Is(v2Err, errOutOfBounds) {
					return output, nil
				}
				return nil, v2Err
			}
			for _, data := range v2Items {
				if len(output) > 0 && maxBytes != 0 && total+uint64(len(data)) > maxBytes {
					return output, nil
				}
				output = append(output, data)
				total += uint64(len(data))
				next++
				remaining--
			}
			if remaining == 0 || (maxBytes != 0 && len(output) > 0 && total >= maxBytes) || next < v2Coverage {
				return output, nil
			}
			if maxBytes != 0 {
				remBytes = maxBytes - total
			}
		}

		// Bound V1 range reads by committed f.head, logical V2 tail, and
		// v1TruncateGen seqlock so concurrent readers cannot observe
		// uncommitted eager appends or truncated-and-reused slots.
		tGen := f.v1TruncateGen.Load()
		if tGen&1 != 0 {
			runtime.Gosched()
			continue
		}
		if f.closed.Load() {
			return nil, errClosed
		}
		if next < f.V2Tail() {
			if len(output) > 0 {
				return output, nil
			}
			return nil, errOutOfBounds
		}
		committedHead := f.head.Load()
		if next >= committedHead {
			f.v2Mu.RLock()
			if f.closed.Load() {
				f.v2Mu.RUnlock()
				return nil, errClosed
			}
			migrated := f.v2 != nil && f.v2.has(kind, next)
			f.v2Mu.RUnlock()
			if migrated {
				continue
			}
			if len(output) > 0 {
				return output, nil
			}
			return nil, errOutOfBounds
		}
		if hook := f.testBeforeV1Retrieve; hook != nil {
			hook()
		}
		if f.closed.Load() {
			return nil, errClosed
		}
		v1Limit := min(remaining, committedHead-next)
		suffix, err := table.RetrieveItems(next, v1Limit, remBytes)
		if f.closed.Load() {
			return nil, errClosed
		}
		if f.v1TruncateGen.Load() != tGen {
			continue
		}
		if next < f.V2Tail() {
			if len(output) > 0 {
				return output, nil
			}
			return nil, errOutOfBounds
		}
		if err == nil && next+uint64(len(suffix)) > f.head.Load() {
			continue
		}
		if err != nil {
			if errors.Is(err, errOutOfBounds) {
				// Online V2 migration may have installed the segment covering
				// `next` and reclaimed V1 before RetrieveItems ran. Re-check
				// V2 so concurrent range readers neither error nor silently
				// truncate across the moving V2/V1 boundary.
				f.v2Mu.RLock()
				if f.closed.Load() {
					f.v2Mu.RUnlock()
					return nil, errClosed
				}
				migrated := f.v2 != nil && f.v2.has(kind, next)
				f.v2Mu.RUnlock()
				if migrated {
					continue
				}
				if len(output) > 0 {
					return output, nil
				}
			}
			return nil, err
		}
		for _, data := range suffix {
			if len(output) > 0 && maxBytes != 0 && total+uint64(len(data)) > maxBytes {
				return output, nil
			}
			output = append(output, data)
			total += uint64(len(data))
			next++
			remaining--
		}
		return output, nil
	}
	return output, nil
}

// Ancients returns the length of the frozen items.
func (f *Freezer) Ancients() (uint64, error) {
	if err := f.checkRecoveryErr(); err != nil {
		return 0, err
	}
	return f.head.Load(), nil
}

// AncientCount returns the number of items stored in the named table.
//
// Slice-1 callers want a kind-keyed count. We read the per-table `items`
// atomic directly (the same field `Retrieve` uses as its authority) rather
// than the global `f.head` because `TruncateHead` updates each table in a
// loop before re-storing `f.head`: a partial failure mid-loop would leave
// `f.head` ahead of one of the tables, and a kind-keyed query that returned
// the global value would then disagree with what `Retrieve(kind, ...)`
// actually serves. Reading the per-table atomic closes that window.
func (f *Freezer) AncientCount(kind string) (uint64, error) {
	if err := f.checkRecoveryErr(); err != nil {
		return 0, err
	}
	table, ok := f.tables[kind]
	if !ok {
		return 0, errUnknownTable
	}
	// Clamp V1 count by committed f.head so concurrent readers never observe
	// uncommitted eager appends, while keeping min(table.items, f.head) below
	// f.head during partial TruncateHead.
	count := min(table.items.Load(), f.head.Load())
	f.v2Mu.RLock()
	var coverage uint64
	if f.v2 != nil && (f.v2.coverage == f.v2.tail || len(f.v2.segments[kind]) > 0) {
		coverage = f.v2.coverage
	}
	f.v2Mu.RUnlock()
	if coverage > count {
		count = coverage
	}
	return count, nil
}

// HasAncient returns true if the named table has an entry at the given number.
//
// Mirrors `freezerTable.has`; consolidates the "tail <= number < head" check
// behind the public surface so callers don't have to compose
// `Ancients()` + `Tail()` themselves.
func (f *Freezer) HasAncient(kind string, number uint64) (bool, error) {
	if f.closed.Load() {
		return false, errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return false, err
	}
	table := f.tables[kind]
	if table == nil {
		return false, errUnknownTable
	}
	// Check V1 (bounded by committed f.head, logical V2 tail, and v1TruncateGen)
	// before V2: online V2 migration installs the V2 segment under v2Mu strictly
	// before advancing the V1 virtual tail, so checking V1 then V2 eliminates
	// false negatives across the transition while hiding expired V2 rows and
	// uncommitted eager V1 appends.
	for {
		if f.closed.Load() {
			return false, errClosed
		}
		if err := f.checkRecoveryErr(); err != nil {
			return false, err
		}
		tGen := f.v1TruncateGen.Load()
		if tGen&1 != 0 {
			runtime.Gosched()
			continue
		}
		if number < f.V2Tail() {
			return false, nil
		}
		if number < f.head.Load() && table.has(number) {
			if f.closed.Load() {
				return false, errClosed
			}
			if f.v1TruncateGen.Load() != tGen {
				continue
			}
			if number < f.V2Tail() {
				return false, nil
			}
			if number < f.head.Load() {
				return true, nil
			}
		}
		break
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

// Tail returns the number of first stored item in the freezer.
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
	if f.v2 != nil && f.v2.coverage > 0 {
		return f.v2.tail, nil
	}
	return f.tail.Load(), nil
}

// V2Tail is the first non-expired block in the immutable V2 store.
// Monotonic and preserved across Close() so concurrent readers never observe
// expired retained V1 copies if f.v2 is detached during shutdown.
func (f *Freezer) V2Tail() uint64 {
	if f == nil {
		return 0
	}
	return f.v2Tail.Load()
}

// V1Tail returns the virtual tail of the mutable V1 tables even when an
// immutable V2 prefix makes Tail report the composite store's logical tail.
// Callers deciding whether V1 can still source an online V2 migration must use
// this value instead of Tail.
func (f *Freezer) V1Tail() uint64 {
	if f == nil {
		return 0
	}
	f.writeLock.RLock()
	defer f.writeLock.RUnlock()
	logicalHead := f.head.Load()
	direct := false
	for _, table := range f.tables {
		if logicalHead > table.items.Load() && table.itemHidden.Load() == table.items.Load() {
			direct = true
			continue
		}
		direct = false
		break
	}
	if direct {
		// There is no mutable V1 suffix to prune. Reporting the logical head
		// prevents the cold-snapshot tail pruner from repeatedly targeting
		// nonexistent legacy rows.
		return logicalHead
	}
	return f.tail.Load()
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

// CanAppendV2Direct reports whether start is the complete logical ancient
// head and every legacy V1 table has no visible suffix. In that state a fresh
// sync may publish the next immutable segment directly from canonical hot
// rows without first materializing another V1 copy.
func (f *Freezer) CanAppendV2Direct(start uint64) bool {
	if f == nil || f.readonly {
		return false
	}
	f.writeLock.RLock()
	defer f.writeLock.RUnlock()
	return f.canAppendV2DirectLocked(start)
}

// TryDirectV2AppendStatus observes the direct-append layout without waiting for
// a running migration. observed=false means that a writer owns the layout;
// optional maintenance must defer, not interpret this as a non-direct layout.
// Required queries and append validation retain their blocking semantics.
func (f *Freezer) TryDirectV2AppendStatus() (coverage uint64, canAppend, observed bool) {
	if f == nil || f.readonly {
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
	if f.v2 != nil {
		coverage = f.v2.coverage
	}
	return coverage, f.canAppendV2DirectWithCoverageLocked(coverage, coverage), true
}

func (f *Freezer) canAppendV2DirectLocked(start uint64) bool {
	return f.canAppendV2DirectWithCoverageLocked(start, f.V2Coverage())
}

func (f *Freezer) canAppendV2DirectWithCoverageLocked(start, coverage uint64) bool {
	if f.checkRecoveryErr() != nil {
		return false
	}
	if f.head.Load() != start || coverage != start {
		return false
	}
	for _, table := range f.tables {
		if table.items.Load() > start || table.itemHidden.Load() != table.items.Load() {
			return false
		}
	}
	return true
}

// AncientSize returns the ancient size of the specified category.
func (f *Freezer) AncientSize(kind string) (uint64, error) {
	// This needs the write lock to avoid data races on table fields.
	// Speed doesn't matter here, AncientSize is for debugging.
	f.writeLock.RLock()
	defer f.writeLock.RUnlock()
	if err := f.checkRecoveryErr(); err != nil {
		return 0, err
	}

	if table := f.tables[kind]; table != nil {
		size, err := table.size()
		if err != nil {
			return 0, err
		}
		f.v2Mu.RLock()
		if f.v2 != nil {
			size += f.v2.size(kind)
		}
		f.v2Mu.RUnlock()
		return size, nil
	}
	return 0, errUnknownTable
}

// Stats returns a point-in-time freezer status snapshot for operators and
// tests. It is intentionally diagnostic and takes the freezer read lock.
func (f *Freezer) Stats() (Stats, error) {
	f.writeLock.RLock()
	defer f.writeLock.RUnlock()
	if err := f.checkRecoveryErr(); err != nil {
		return Stats{}, err
	}

	pendDirect, pendFrom, pendTo := f.getPendingTailAdvance()
	stats := Stats{
		Datadir:                 f.datadir,
		ReadOnly:                f.readonly,
		Head:                    f.head.Load(),
		Tail:                    f.tail.Load(),
		V2Tail:                  f.V2Tail(),
		V2Coverage:              f.V2Coverage(),
		PendingManifestRewrite:  f.hasPendingManifestRewrite(),
		PendingDirectExpiry:     pendDirect,
		PendingDirectExpiryFrom: pendFrom,
		PendingDirectExpiryTo:   pendTo,
		Tables:                  make([]TableStats, 0, len(f.tables)),
		Repair:                  f.repairStats.clone(),
	}
	names := make([]string, 0, len(f.tables))
	for name := range f.tables {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		table := f.tables[name]
		tableStats, err := table.stats()
		if err != nil {
			return Stats{}, err
		}
		tableStats.Name = name
		f.v2Mu.RLock()
		if f.v2 != nil {
			tableStats.V2Size = f.v2.size(name)
		}
		f.v2Mu.RUnlock()
		stats.Tables = append(stats.Tables, tableStats)
	}
	return stats, nil
}

func (f *Freezer) repairStatsPath() string {
	return filepath.Join(f.datadir, repairStatsFilename)
}

func (f *Freezer) loadPersistedRepairStats() {
	data, err := os.ReadFile(f.repairStatsPath())
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		freezerLog.Warn("Failed to read repair diagnostics", "db", f.datadir, "err", err)
		return
	}
	var repair RepairStats
	if err := json.Unmarshal(data, &repair); err != nil {
		freezerLog.Warn("Failed to decode repair diagnostics", "db", f.datadir, "err", err)
		return
	}
	if repair.Applied {
		f.repairStats = repair.clone()
	}
}

func (f *Freezer) persistRepairStats(repair RepairStats) error {
	if !repair.Applied {
		return nil
	}
	data, err := json.MarshalIndent(repair, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')

	tmp, err := os.CreateTemp(f.datadir, "."+repairStatsFilename+".tmp-")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, f.repairStatsPath())
}

// ModifyAncients runs the given write operation atomically across all tables.
//
// Callbacks execute while holding the freezer's exclusive writeLock, so fn must
// not re-enter blocking or mutating Freezer methods (including Sync, Stats,
// AncientSize, CanAppendV2Direct, CanAdvanceExpiredV2Range, CanTruncateTail,
// TruncateHead, TruncateTail, PruneTailFiles, Expire*, AdvanceExpiredV2Range,
// PublishTransactionIndexRun, CompactTransactionIndex*, MigrateV2,
// RewriteV2TransactionInfos, or Close).
func (f *Freezer) ModifyAncients(fn func(AncientWriteOp) error) (writeSize int64, err error) {
	if f.readonly {
		return 0, errReadOnly
	}
	f.writeLock.Lock()
	defer f.writeLock.Unlock()
	if f.closed.Load() {
		return 0, errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return 0, err
	}
	if f.pendingBatchDirSync {
		if _, err := f.clearPendingBatchMarker(); err != nil {
			return 0, err
		}
	}
	if len(f.tables) == 0 {
		return 0, errors.New("ancient freezer has no configured tables")
	}
	curHead := f.head.Load()
	for name, table := range f.tables {
		tblItems := table.items.Load()
		if curHead > tblItems {
			return 0, errors.New("ancient freezer is in direct V2 mode; V1 append is disabled")
		}
		if curHead != tblItems {
			return 0, fmt.Errorf("ancient freezer head %d does not match table %s items %d", curHead, name, tblItems)
		}
	}
	if f.hasUnresolvedV2Publication() {
		if conflict, err := f.hasPendingManifestRewriteConflict(); err != nil {
			return 0, err
		} else if conflict {
			return 0, fmt.Errorf("%w manifest replacement blocks V1 append at head %d", ErrUnresolvedV2Publication, curHead)
		}
		durableCov := f.v2DurableCoverage.Load()
		diskTail, diskCov, err := durableV2StateOnDisk(f.datadir)
		if err != nil {
			return 0, fmt.Errorf("inspect unresolved ancient V2 publication before V1 append: %w", err)
		}
		if diskCov > durableCov {
			durableCov = diskCov
			f.recordDurableV2Coverage(diskCov)
		}
		if durableCov > curHead {
			return 0, fmt.Errorf("unresolved ancient V2 publication through %d blocks V1 append at head %d", durableCov, curHead)
		}
		if durableCov <= f.V2Coverage() && diskTail <= f.V2Tail() {
			f.clearPendingV2Publication()
		}
	}
	// Preflight all tables before mutating any table so a pending post-compaction
	// directory sync or stale flushOffset is settled first and cannot fail
	// mid-batch or diverge sibling tables. If any table still has an un-reset
	// pre-prune head shard (itemOffset == items && headBytes > 0), verify
	// persisted V2 integrity before resetEmptyHeadForAppend can truncate it.
	if installedV2Cov := f.V2Coverage(); installedV2Cov > 0 {
		var pendingResetTo uint64
		for _, table := range f.tables {
			table.lock.RLock()
			if table.itemOffset.Load() == table.items.Load() && table.headBytes > 0 {
				if cur := table.items.Load(); cur > pendingResetTo {
					pendingResetTo = cur
				}
			}
			table.lock.RUnlock()
		}
		if pendingResetTo > 0 {
			if err := f.verifyPersistedV2RangeReclaimable(0, pendingResetTo); err != nil {
				return 0, err
			}
		}
	}
	for _, table := range f.tables {
		if err := table.prepareForAppend(); err != nil {
			return 0, err
		}
	}
	if !f.v1FamilyPersisted {
		if err := f.persistV1TableFamily(); err != nil {
			return 0, err
		}
	}

	// Roll back all tables to the starting position in case of error or panic.
	prevItem := curHead
	committed := false
	commitPointPassed := false
	eagerMarkerAttempted := false
	eagerMarkerWritten := false
	defer func() {
		f.writeBatch.setBeforeEagerCommit(nil)
		if !committed && !commitPointPassed {
			// Bracket rollback truncation with v1TruncateGen so concurrent V1
			// readers never observe partial rollback or reused slots.
			f.v1TruncateGen.Add(1)
			defer f.v1TruncateGen.Add(1)
			// The write operation failed or panicked. Go back to the previous item position.
			var rollbackFailed bool
			for name, table := range f.tables {
				var rbErr error
				if table.items.Load() > prevItem {
					rbErr = table.truncateHead(prevItem)
				} else {
					rbErr = table.restoreWritePositions()
				}
				if rbErr != nil {
					rollbackFailed = true
					f.recordRecoveryErr(rbErr)
					freezerLog.Error("Freezer table rollback failed", "table", name, "index", prevItem, "err", rbErr)
				}
			}
			if eagerMarkerAttempted {
				if rollbackFailed {
					// When eagerMarkerWritten is true and commitPointPassed is
					// false, the durable batch-pending.json marker was NEVER
					// unlinked and remains on disk to drive complete rollback on
					// reopen. Only write a replacement if the initial save
					// itself did not complete.
					if !eagerMarkerWritten {
						if rewriteErr := f.writePendingBatchMarker(prevItem); rewriteErr != nil {
							f.recordRecoveryErr(rewriteErr)
							freezerLog.Error("Freezer pending batch marker restore failed after rollback failure", "index", prevItem, "err", rewriteErr)
						}
					}
				} else {
					if _, clearErr := f.clearPendingBatchMarker(); clearErr != nil {
						f.recordRecoveryErr(clearErr)
						freezerLog.Error("Freezer pending batch marker cleanup failed after rollback", "index", prevItem, "err", clearErr)
					}
				}
			}
		}
	}()

	f.mutationGeneration.Add(1)
	f.writeBatch.reset()
	f.writeBatch.setBeforeEagerCommit(func() error {
		if eagerMarkerWritten {
			return nil
		}
		eagerMarkerAttempted = true
		if err := f.writePendingBatchMarker(prevItem); err != nil {
			return err
		}
		eagerMarkerWritten = true
		return nil
	})
	if err := fn(f.writeBatch); err != nil {
		return 0, err
	}
	item, writeSize, err := f.writeBatch.commit()
	if err != nil {
		return 0, err
	}
	if eagerMarkerAttempted {
		// Two-phase commit barrier for eager batches: durably synchronize EVERY
		// table through complete `item` BEFORE unlinking batch-pending.json.
		// - If any table.Sync() or os.Remove(marker) fails, the original durable
		//   marker stays intact on disk so rollback (or reopen repair) cleanly
		//   restores complete `prevItem` even if shard rollover or periodic sync
		//   advanced a table's flushOffset mid-batch.
		// - Once os.Remove succeeds (removed == true), all tables are already
		//   durably complete at `item`: if only post-unlink dir sync fails, do
		//   NOT roll back — latch recoveryErr so live calls fail closed and
		//   reopen observes either complete `item` or complete `prevItem`, never
		//   a partially committed batch.
		for _, table := range f.tables {
			if syncErr := table.Sync(); syncErr != nil {
				return 0, syncErr
			}
		}
		removed, clearErr := f.clearPendingBatchMarker()
		if clearErr != nil {
			if removed {
				commitPointPassed = true
				f.recordRecoveryErr(clearErr)
				return 0, clearErr
			}
			return 0, clearErr
		}
	}
	f.head.Store(item)
	committed = true
	return writeSize, nil
}

// TruncateHead discards any recent data above the provided threshold number.
// It returns the previous head number.
func (f *Freezer) TruncateHead(items uint64) (uint64, error) {
	if f.readonly {
		return 0, errReadOnly
	}
	// Preserve the lock hierarchy (v2BuildMu -> tailMutation -> v2Migrate -> writeLock -> v2Mu)
	// so concurrent non-direct MigrateV2 cannot advance V2 coverage above items
	// between the coverage check and V1 table truncation.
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
		if conflict, err := f.hasPendingManifestRewriteConflict(); err != nil {
			return 0, err
		} else if conflict {
			return 0, fmt.Errorf("%w manifest replacement blocks head truncation at %d", ErrUnresolvedV2Publication, items)
		}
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
	oitems := f.head.Load()
	if oitems <= items {
		return oitems, nil
	}
	// Pre-validate every table's hidden tail, pending tail dir sync, and target
	// data shard BEFORE mutating any table so a damaged sibling can never leave
	// healthy tables partially truncated depending on Go map iteration order
	// (R22-P2-4).
	tableNames := f.sortedTableNames()
	for _, kind := range tableNames {
		if err := f.tables[kind].prepareTruncateHead(items); err != nil {
			return 0, err
		}
	}
	f.mutationGeneration.Add(1)
	f.v1TruncateGen.Add(1)
	defer f.v1TruncateGen.Add(1)
	for _, kind := range tableNames {
		if err := f.tables[kind].truncateHead(items); err != nil {
			f.recordRecoveryErr(err)
			return 0, err
		}
	}
	f.head.Store(items)
	return oitems, nil
}

// TruncateTail marks all ancient items below items as pruned from the virtual
// tail. It only works when every freezer table was opened as prunable. The
// operation hides old rows from Ancient/HasAncient immediately and persists the
// new tail in table metadata. Call PruneTailFiles to reclaim fully-hidden data
// shards from disk.
func (f *Freezer) TruncateTail(items uint64) (uint64, error) {
	if hook := f.testBeforeTruncateTailLock; hook != nil {
		hook()
	}
	f.tailMutation.Lock()
	defer f.tailMutation.Unlock()
	return f.truncateTailLocked(items)
}

// truncateTailLocked advances the V1 virtual tail while the caller owns
// tailMutation. Keeping this separate lets MigrateV2 serialize the complete
// write/verify/publish/reclaim transaction against external tail pruning.
func (f *Freezer) truncateTailLocked(items uint64) (uint64, error) {
	if f.readonly {
		return 0, errReadOnly
	}
	f.writeLock.Lock()
	defer f.writeLock.Unlock()
	if f.closed.Load() {
		return 0, errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return 0, err
	}

	head := f.head.Load()
	if items > head {
		return 0, errors.New("tail truncation above head")
	}
	otail := f.tail.Load()
	if items <= otail {
		return otail, nil
	}
	// Authorize V1 tail reclamation ONLY up to installed, durably synchronized
	// V2 coverage. When an unresolved V2 publication exists ahead of live state,
	// never let un-installed or unsynced disk coverage authorize V1 reclamation,
	// and never let V1 virtual tail exceed nonzero installed V2 coverage.
	installedV2Cov := f.V2Coverage()
	if f.hasUnresolvedV2Publication() {
		if conflict, err := f.hasPendingManifestRewriteConflict(); err != nil {
			return 0, err
		} else if conflict {
			return 0, fmt.Errorf("cannot truncate V1 tail while %w manifest replacement conflicts with live V2 store", ErrUnresolvedV2Publication)
		}
		durableV2Cov := f.v2DurableCoverage.Load()
		diskTail, diskV2Cov, err := durableV2StateOnDisk(f.datadir)
		if err != nil {
			return 0, fmt.Errorf("inspect durable ancient V2 coverage before tail truncation: %w", err)
		}
		if diskV2Cov > durableV2Cov {
			durableV2Cov = diskV2Cov
			f.recordDurableV2Coverage(diskV2Cov)
		}
		if durableV2Cov > installedV2Cov {
			if items > installedV2Cov {
				return 0, fmt.Errorf("tail truncation %d exceeds installed V2 coverage %d while %w exists through %d", items, installedV2Cov, ErrUnresolvedV2Publication, durableV2Cov)
			}
		} else if diskTail <= f.V2Tail() {
			f.clearPendingV2Publication()
		}
	}
	if installedV2Cov > 0 && items > installedV2Cov {
		return 0, fmt.Errorf("tail truncation %d exceeds immutable V2 coverage %d", items, installedV2Cov)
	}
	if installedV2Cov > 0 {
		if err := f.verifyPersistedV2RangeReclaimable(otail, items); err != nil {
			return 0, err
		}
	}
	for kind, table := range f.tables {
		if !table.config.prunable {
			return 0, fmt.Errorf("freezer table %s is not prunable", kind)
		}
		if items > table.items.Load() {
			return 0, errors.New("tail truncation above head")
		}
	}
	// Preflight every table's durable flush boundary before advancing any
	// table's virtualTail so a sync failure or out-of-range V1 head rejects
	// cleanly without diverging sibling tables or latching recoveryErr.
	for _, table := range f.tables {
		if err := table.prepareForTailTruncation(items); err != nil {
			return 0, err
		}
	}
	f.mutationGeneration.Add(1)
	for _, table := range f.tables {
		if err := table.truncateTail(items); err != nil {
			f.recordRecoveryErr(err)
			return 0, err
		}
	}
	f.tail.Store(items)
	return otail, nil
}

// PruneTailFiles physically deletes data shards that are completely below the
// virtual tail. Tables with different compression ratios may advance their
// physical offsets to different item numbers; the freezer-wide Tail remains the
// virtual tail enforced by TruncateTail.
func (f *Freezer) PruneTailFiles() (uint64, error) {
	if f.readonly {
		return 0, errReadOnly
	}
	f.writeLock.Lock()
	defer f.writeLock.Unlock()
	if f.closed.Load() {
		return 0, errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return 0, err
	}

	for kind, table := range f.tables {
		if !table.config.prunable {
			return 0, fmt.Errorf("freezer table %s is not prunable", kind)
		}
	}
	if installedV2Cov := f.V2Coverage(); installedV2Cov > 0 {
		var pruneRanges []v2ReclaimRange
		anyNeedsPrune := false
		for _, table := range f.tables {
			from, to, needsPrune, err := table.plannedPhysicalPruneRange()
			if err != nil {
				return 0, err
			}
			if !needsPrune {
				continue
			}
			anyNeedsPrune = true
			if to > from {
				pruneRanges = append(pruneRanges, v2ReclaimRange{from: from, to: to})
			}
		}
		if !anyNeedsPrune {
			return 0, nil
		}
		if f.hasPendingManifestRewrite() {
			if conflict, err := f.hasPendingManifestRewriteConflict(); err != nil {
				return 0, err
			} else if conflict {
				return 0, fmt.Errorf("cannot prune V1 tail files while %w manifest replacement conflicts with live V2 store", ErrUnresolvedV2Publication)
			}
		}
		if len(pruneRanges) > 0 {
			if err := f.verifyPersistedV2RangesReclaimable(pruneRanges); err != nil {
				return 0, err
			}
		}
	}
	var removed uint64
	for _, table := range f.tables {
		n, err := table.pruneTailFiles()
		removed += n
		if err != nil {
			return removed, err
		}
	}
	return removed, nil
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
		if conflict, err := f.hasPendingManifestRewriteConflict(); err != nil {
			return 0, 0, 0, err
		} else if conflict {
			return 0, 0, 0, fmt.Errorf("cannot expire V2 tail while %w manifest replacement conflicts with live V2 store", ErrUnresolvedV2Publication)
		}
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
		if !renamed && unresolvedDiskTail <= oldTail && !f.hasPendingManifestRewrite() && f.v2DurableCoverage.Load() <= coverage {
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
		f.v2PendingManifestRewrite = false
		f.v2PublishPending.Store(false)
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
// runs for blocks that are already outside the retention window. Any retained
// V2 segments ending at or before from are expired first so there is no gap.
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
		if conflict, err := f.hasPendingManifestRewriteConflict(); err != nil {
			return err
		} else if conflict {
			return fmt.Errorf("ancient V2: cannot advance expired range [%d,%d) while %w manifest replacement conflicts with live V2 store", from, to, ErrUnresolvedV2Publication)
		}
		installedCov := f.V2Coverage()
		installedTail := f.V2Tail()
		base := filepath.Join(f.datadir, "v2")
		pendActive, pendFrom, pendTo := f.getPendingTailAdvance()
		if pendActive && pendFrom == from && pendTo == to {
			if !f.canAppendV2DirectLocked(from) {
				return fmt.Errorf("ancient V2: direct expiry at %d requires a fully reclaimed V1 suffix at coverage %d", from, installedCov)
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
				// Retry completing directory durability barriers for the exact
				// tail.json rename that previously failed before installation.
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
				// Publish head strictly before v2Tail so lock-free readers
				// never observe V2Tail() > Ancients().
				f.head.Store(to)
				f.v2Tail.Store(to)
				f.v2PendingTailAdvance = false
				f.v2PendingTailAdvanceFrom = 0
				f.v2PendingTailAdvanceTo = 0
				f.v2PendingManifestRewrite = false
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
			// Prior writeV2TailState failed before renaming tail.json; fall
			// through to execute the clean AdvanceExpiredV2Range path only if
			// disk tail also agrees with installedTail.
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
				// If a prior retained-prefix expiry ending at from == installedCov
				// failed post-rename (diskTail <= from), keep v2PublishPending
				// armed so expireV2TailLocked(from) below finishes installing it
				// before advancing [from, to).
				if !(from == installedCov && diskTail <= from) {
					return fmt.Errorf("ancient V2: cannot advance expired range [%d,%d) while %w tail %d exceeds installed tail %d", from, to, ErrUnresolvedV2Publication, diskTail, installedTail)
				}
			} else {
				if !f.canAppendV2DirectLocked(from) {
					return fmt.Errorf("ancient V2: direct expiry at %d requires a fully reclaimed V1 suffix at coverage %d", from, installedCov)
				}
				f.clearPendingV2Publication()
			}
		}
	}
	if !f.canAppendV2DirectLocked(from) {
		return fmt.Errorf("ancient V2: direct expiry at %d requires a fully reclaimed V1 suffix at coverage %d", from, f.V2Coverage())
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
		if !renamed && !f.hasPendingManifestRewrite() && f.v2DurableCoverage.Load() <= f.V2Coverage() {
			f.clearPendingV2Publication()
		}
		return err
	}
	f.recordDurableV2Coverage(to)
	f.v2Mu.Lock()
	store.tail = to
	store.coverage = to
	// Publish head strictly before v2Tail so lock-free readers never observe
	// V2Tail() > Ancients().
	f.head.Store(to)
	f.v2Tail.Store(to)
	f.v2PendingTailAdvance = false
	f.v2PendingTailAdvanceFrom = 0
	f.v2PendingTailAdvanceTo = 0
	f.v2PendingManifestRewrite = false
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

// planTransactionIndexTailExpiry independently validates the persisted
// transaction-index manifest against installed live bounds and returns a single
// validated mutation plan (authorizedTail, effectiveTarget, needsWrite) BEFORE
// any manifest mutation or run unlink occurs (R24-P1-4, R25-P2-5). Rejects a
// missing authoritative manifest whenever installed tail or coverage is
// non-zero, preserves straddling compacted runs, and never permits a lower
// persisted tail than the authorized boundary.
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
		// Retain the durable authorization marker whenever an intentionally
		// preserved unpublished future-build run still overlaps (v2Tail, selected.Tail())
		// so subsequent writable reopens remain authorized until the run is
		// superseded or expired (R28-P2-1).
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
		// Manifest did not change (e.g. a compacted .gtxi run straddles
		// targetTail) and the live store already reflects authorizedTail; avoid
		// reopening and CRC-validating every run on disk, while still retrying
		// any pending orphan-run unlink, directory sync, or pending expiry
		// authorization clear from an earlier failure.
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

// Sync flushes all data tables to disk.
func (f *Freezer) Sync() error {
	f.writeLock.Lock()
	defer f.writeLock.Unlock()
	if f.closed.Load() {
		return errClosed
	}
	if err := f.checkRecoveryErr(); err != nil {
		return err
	}
	if f.pendingBatchDirSync {
		if _, err := f.clearPendingBatchMarker(); err != nil {
			return err
		}
	}
	if hook := f.testBeforeSyncTables; hook != nil {
		hook()
	}

	var errs []error
	for _, table := range f.tables {
		if err := table.Sync(); err != nil {
			errs = append(errs, err)
		}
	}
	if errs != nil {
		return errors.Join(errs...)
	}
	return nil
}

// validate checks that every table has the same boundary.
// Used instead of `repair` in readonly mode.
func (f *Freezer) validate() error {
	pending, hasPending, err := f.readPendingBatchMarker()
	if err != nil {
		return err
	}
	if len(f.tables) == 0 {
		if hasPending {
			return f.validatePendingBatchMarker(pending, 0)
		}
		return nil
	}
	var (
		head       uint64
		prunedTail *uint64
	)
	// get any head value
	for _, table := range f.tables {
		head = table.items.Load()
		break
	}
	for kind, table := range f.tables {
		// all tables have to have the same head
		if head != table.items.Load() {
			return fmt.Errorf("freezer table %s has a differing head: %d != %d", kind, table.items.Load(), head)
		}
		if !table.config.prunable {
			// non-prunable tables have to start at 0
			if table.itemHidden.Load() != 0 {
				return fmt.Errorf("non-prunable freezer table '%s' has a non-zero tail: %d", kind, table.itemHidden.Load())
			}
		} else {
			// prunable tables have to have the same length
			if prunedTail == nil {
				tmp := table.itemHidden.Load()
				prunedTail = &tmp
			}
			if *prunedTail != table.itemHidden.Load() {
				return fmt.Errorf("freezer table %s has differing tail: %d != %d", kind, table.itemHidden.Load(), *prunedTail)
			}
		}
	}

	if prunedTail == nil {
		tmp := uint64(0)
		prunedTail = &tmp
	}
	if hasPending {
		if err := f.validatePendingBatchMarker(pending, *prunedTail); err != nil {
			return err
		}
		if head > *pending.PrevItem {
			return fmt.Errorf("freezer has uncommitted eager batch pending rollback to %d (head %d)", *pending.PrevItem, head)
		}
	}

	f.head.Store(head)
	f.tail.Store(*prunedTail)
	return nil
}

// repair truncates all data tables to the same length.
func (f *Freezer) repair() error {
	pendingBatch, hasPendingBatch, err := f.readPendingBatchMarker()
	if err != nil {
		return err
	}
	var (
		head       = uint64(math.MaxUint64)
		prunedTail = uint64(0)
	)
	// get the minimal head and the maximum tail
	for _, table := range f.tables {
		head = min(head, table.items.Load())
		prunedTail = max(prunedTail, table.itemHidden.Load())
	}
	if len(f.tables) == 0 {
		head = 0
	}
	if hasPendingBatch {
		if err := f.validatePendingBatchMarker(pendingBatch, prunedTail); err != nil {
			return err
		}
		if *pendingBatch.PrevItem < head {
			head = *pendingBatch.PrevItem
		}
	}
	repair := RepairStats{
		TargetHead: head,
		TargetTail: prunedTail,
	}
	names := make([]string, 0, len(f.tables))
	for name := range f.tables {
		names = append(names, name)
	}
	sort.Strings(names)
	// Reject impossible cross-table head/tail bounds and destructive markerless
	// truncation to 0 BEFORE mutating any table.
	if head < prunedTail {
		return fmt.Errorf("freezer repair impossible: minimum table head %d is below maximum hidden tail %d", head, prunedTail)
	}
	if !f.v1FamilyPersisted && !hasPendingBatch && head == 0 {
		for _, kind := range names {
			if n := f.tables[kind].items.Load(); n > 0 {
				return fmt.Errorf("markerless legacy freezer repair refuses to truncate non-empty table %s (%d items) to 0", kind, n)
			}
		}
	}
	// Reject incompatible pruning configuration BEFORE mutating any table so
	// writable reopen returns an ordinary error instead of panicking mid-repair.
	for _, kind := range names {
		table := f.tables[kind]
		if !table.config.prunable && table.itemHidden.Load() != 0 {
			return fmt.Errorf("non-prunable freezer table %s has non-zero tail %d", kind, table.itemHidden.Load())
		}
		if !table.config.prunable && prunedTail != 0 {
			return fmt.Errorf("non-prunable freezer table %s cannot match pruned tail %d", kind, prunedTail)
		}
	}
	// apply the pruning
	for _, kind := range names {
		table := f.tables[kind]
		headBefore := table.items.Load()
		hiddenTailBefore := table.itemHidden.Load()
		// all tables need to have the same head
		if err := table.truncateHead(head); err != nil {
			return err
		}
		if table.config.prunable && table.itemHidden.Load() < prunedTail {
			if err := table.truncateTail(prunedTail); err != nil {
				return err
			}
		}
		headAfter := table.items.Load()
		hiddenTailAfter := table.itemHidden.Load()
		if headBefore != headAfter || hiddenTailBefore != hiddenTailAfter {
			repair.Applied = true
			repair.Tables = append(repair.Tables, TableRepairStats{
				Name:             kind,
				HeadBefore:       headBefore,
				HeadAfter:        headAfter,
				HiddenTailBefore: hiddenTailBefore,
				HiddenTailAfter:  hiddenTailAfter,
			})
		}
	}
	if hasPendingBatch {
		if _, err := f.clearPendingBatchMarker(); err != nil {
			return fmt.Errorf("clear pending batch marker after repair: %w", err)
		}
	}

	f.head.Store(head)
	f.tail.Store(prunedTail)
	if repair.Applied {
		repair.RecordedAt = time.Now().UTC().Format(time.RFC3339Nano)
		f.repairStats = repair
		f.repairMetrics.update(repair, true)
		if err := f.persistRepairStats(repair); err != nil {
			freezerLog.Warn("Failed to persist repair diagnostics", "db", f.datadir, "err", err)
		}
		freezerLog.Warn("Repaired ancient table bounds",
			"db", f.datadir,
			"targetHead", repair.TargetHead,
			"targetTail", repair.TargetTail,
			"tables", len(repair.Tables),
		)
	}
	return nil
}
