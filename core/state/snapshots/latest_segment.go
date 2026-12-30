package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const LatestSegmentVersion = 1

type LatestEntry struct {
	Key   []byte `json:"key"`
	Value []byte `json:"value"`
}

type LatestSegment struct {
	Version   uint32             `json:"version"`
	Dataset   SegmentDataset     `json:"dataset,omitempty"`
	Domain    kvdomains.KVDomain `json:"domain,omitempty"`
	FromTxNum uint64             `json:"fromTxNum"`
	ToTxNum   uint64             `json:"toTxNum"`
	Entries   []LatestEntry      `json:"entries"`
}

const manifestAbsentStatTTL = 250 * time.Millisecond

var manifestMonotonicOrigin = time.Now()

func manifestMonotonicNanos() int64 {
	// Shift by +1 so zero remains the unset sentinel.
	return int64(time.Since(manifestMonotonicOrigin)) + 1
}

type Manager struct {
	dir                     string
	manifestPath            string
	mu                      sync.RWMutex
	manifest                *Manifest
	manifestInfo            os.FileInfo
	historyResetEpoch       atomic.Uint64
	hasManifest             atomic.Bool
	absentCheckNanos        atomic.Int64
	absentCheckEpoch        atomic.Uint64
	pinned                  bool
	cache                   map[string]*LatestSegment
	chainVerificationCache  *ChainFreezerVerificationCache
	coldRangeCache          *HistoryColdRangeCache
	immutableReadCache      *ImmutableReadCache
	ownsImmutableReadCache  bool
	txRangeBoundsCache      *stateTxRangeBoundsCache
	onTxRangeSegmentProbe   func(SegmentRef)
	eventCanonicalVerifier  func(uint64, common.Hash) (bool, error)
	eventCanonicalScope     func() (eventCanonicalScopePolicy, error)
	eventLogTxHashResolver  EventLogTxHashResolver
	eventLogVerifiedSources map[string]verifiedActiveV8Binding
	prewarmMu               sync.Mutex
	prewarmClosed           bool
	prewarmCancel           context.CancelFunc
	prewarmDone             chan struct{}
	priorityFence           atomic.Pointer[maintenance.BlockInsertPriorityFence]
}

// SetPriorityFence attaches an optional foreground priority fence consulted by
// low-priority read-only background tasks owned by m (such as startup
// EventLogVerificationPrewarm). Passing nil disables yielding.
func (m *Manager) SetPriorityFence(fence *maintenance.BlockInsertPriorityFence) {
	if m == nil {
		return
	}
	m.priorityFence.Store(fence)
}

func (m *Manager) yieldForForeground(ctx context.Context) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if m == nil {
		return nil
	}
	fence := m.priorityFence.Load()
	if fence == nil || !fence.ShouldYield() {
		return nil
	}
	return fence.YieldForForeground(ctx)
}

// EnableImmutableReadCache attaches an opt-in, bounded, manifest-identity-bound
// read-only cache for immutable cold-history routing objects and hot .kv
// accessor descriptors. It is inherited by PinHistoryReadView leases derived
// from m, pruned automatically when m observes a newer manifest generation, and
// closed by m.Close().
func (m *Manager) EnableImmutableReadCache(cfg ImmutableReadCacheConfig) *ImmutableReadCache {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	if m.pinned && m.immutableReadCache != nil && !m.ownsImmutableReadCache {
		// Borrowed lease view from PinHistoryReadView: keep parent's shared cache intact.
		shared := m.immutableReadCache
		m.mu.Unlock()
		return shared
	}
	next := newImmutableReadCache(m.dir, cfg)
	var prev *ImmutableReadCache
	if m.ownsImmutableReadCache {
		prev = m.immutableReadCache
	}
	m.immutableReadCache = next
	m.ownsImmutableReadCache = true
	m.mu.Unlock()
	if prev != nil {
		_ = prev.Close()
	}
	return next
}

// ImmutableReadCache returns the attached immutable read cache, or nil if disabled.
func (m *Manager) ImmutableReadCache() *ImmutableReadCache {
	return m.getImmutableReadCache()
}

func (m *Manager) getImmutableReadCache() *ImmutableReadCache {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	c := m.immutableReadCache
	m.mu.RUnlock()
	return c
}

// Close releases manager-owned cached file descriptors. Pinned views derived
// via PinHistoryReadView borrow the parent manager's immutable read cache
// (ownsImmutableReadCache == false) and leave it open for sibling leases,
// whereas standalone OpenPinnedManager instances own and close their cache.
func (m *Manager) Close() error {
	if m == nil {
		return nil
	}
	if !m.pinned {
		m.stopEventLogVerificationPrewarm(true)
	}
	m.mu.Lock()
	var c *ImmutableReadCache
	if m.ownsImmutableReadCache {
		c = m.immutableReadCache
		m.ownsImmutableReadCache = false
	}
	if !m.pinned || c != nil {
		m.immutableReadCache = nil
	}
	m.mu.Unlock()
	if c != nil {
		return c.Close()
	}
	return nil
}

// SetColdRangeCache attaches a bounded cross-request cold-history range cache
// to m and subsequent PinHistoryReadView leases derived from it.
func (m *Manager) SetColdRangeCache(c *HistoryColdRangeCache) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.coldRangeCache = c
	m.mu.Unlock()
}

func (m *Manager) getColdRangeCache() *HistoryColdRangeCache {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	c := m.coldRangeCache
	m.mu.RUnlock()
	return c
}

func AccountSnapshotKey(owner common.Address) []byte {
	id := owner.AccountID()
	return append([]byte(nil), id[:]...)
}

func AccountKVSnapshotKey(owner common.Address, generation uint64, logicalKey []byte) []byte {
	out := make([]byte, 0, common.AccountIDLength+8+len(logicalKey))
	out = append(out, AccountSnapshotKey(owner)...)
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], generation)
	out = append(out, buf[:]...)
	return append(out, logicalKey...)
}

func KVGenerationSnapshotKey(owner common.Address) []byte {
	return AccountSnapshotKey(owner)
}

func CommitmentSnapshotKey(logicalKey []byte) []byte {
	return append([]byte(nil), logicalKey...)
}

func CodeSnapshotKey(hash common.Hash) []byte {
	return append([]byte(nil), hash.Bytes()...)
}

func BuildAccountLatestSegmentFromDB(db ethdb.Iteratee, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, error) {
	if db == nil {
		return SegmentRef{}, errors.New("snapshots: nil database")
	}
	return buildAccountLatestSegmentFromStore(newRawDBLatestHotBuildStore(db), dir, fromTxNum, toTxNum, relPath)
}

func buildAccountLatestSegmentFromStore(store latestHotStore, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, error) {
	if store == nil {
		return SegmentRef{}, errors.New("snapshots: nil latest hot store")
	}
	return writeLatestSegmentFromIterator(dir, SegmentRef{
		Dataset:   SegmentDatasetAccountLatest,
		Kind:      SegmentLatest,
		FromTxNum: fromTxNum,
		ToTxNum:   toTxNum,
		Path:      relPath,
	}, func(yield func(LatestEntry) error) error {
		return store.IterateAccountLatest(func(owner common.Address, value []byte) (bool, error) {
			if err := yield(LatestEntry{Key: AccountSnapshotKey(owner), Value: value}); err != nil {
				return false, err
			}
			return true, nil
		})
	})
}

func BuildAccountLatestSegmentFilesFromDB(db ethdb.Iteratee, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, SegmentRef, SegmentRef, error) {
	return BuildAccountLatestSegmentFilesFromDBContext(context.Background(), db, dir, fromTxNum, toTxNum, relPath)
}

func BuildAccountLatestSegmentFilesFromDBContext(ctx context.Context, db ethdb.Iteratee, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, SegmentRef, SegmentRef, error) {
	if db == nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, errors.New("snapshots: nil database")
	}
	return buildAccountLatestSegmentFilesFromStoreContext(ctx, newRawDBLatestHotBuildStore(db), dir, fromTxNum, toTxNum, relPath, true)
}

func buildAccountLatestSegmentFilesFromStore(store latestHotStore, dir string, fromTxNum, toTxNum uint64, relPath string, writeAccessor bool) (SegmentRef, SegmentRef, SegmentRef, error) {
	return buildAccountLatestSegmentFilesFromStoreContext(context.Background(), store, dir, fromTxNum, toTxNum, relPath, writeAccessor)
}

func buildAccountLatestSegmentFilesFromStoreContext(ctx context.Context, store latestHotStore, dir string, fromTxNum, toTxNum uint64, relPath string, writeAccessor bool) (SegmentRef, SegmentRef, SegmentRef, error) {
	if store == nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, errors.New("snapshots: nil latest hot store")
	}
	return writeLatestBinarySegmentWithCompanionsContext(ctx, dir, SegmentRef{
		Dataset:   SegmentDatasetAccountLatest,
		Kind:      SegmentLatest,
		FromTxNum: fromTxNum,
		ToTxNum:   toTxNum,
		Path:      relPath,
	}, func(yield func(LatestEntry) error) error {
		return iterateAccountLatestContext(ctx, store, func(owner common.Address, value []byte) (bool, error) {
			if err := yield(LatestEntry{Key: AccountSnapshotKey(owner), Value: value}); err != nil {
				return false, err
			}
			return true, nil
		})
	}, writeAccessor)
}

func BuildLatestDomainSegmentFromDB(db ethdb.Iteratee, dir string, domain kvdomains.KVDomain, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, error) {
	if db == nil {
		return SegmentRef{}, errors.New("snapshots: nil database")
	}
	return buildLatestDomainSegmentFromStore(newRawDBLatestHotBuildStore(db), dir, domain, fromTxNum, toTxNum, relPath)
}

func buildLatestDomainSegmentFromStore(store latestHotStore, dir string, domain kvdomains.KVDomain, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, error) {
	if store == nil {
		return SegmentRef{}, errors.New("snapshots: nil latest hot store")
	}
	return writeLatestSegmentFromIterator(dir, SegmentRef{
		Dataset:   SegmentDatasetKVLatest,
		Domain:    domain,
		Kind:      SegmentLatest,
		FromTxNum: fromTxNum,
		ToTxNum:   toTxNum,
		Path:      relPath,
	}, func(yield func(LatestEntry) error) error {
		return store.IterateKVLatestDomain(domain, func(owner common.Address, generation uint64, key, value []byte) (bool, error) {
			if err := yield(LatestEntry{Key: AccountKVSnapshotKey(owner, generation, key), Value: value}); err != nil {
				return false, err
			}
			return true, nil
		})
	})
}

func BuildLatestDomainSegmentFilesFromDB(db ethdb.Iteratee, dir string, domain kvdomains.KVDomain, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, SegmentRef, SegmentRef, error) {
	return BuildLatestDomainSegmentFilesFromDBContext(context.Background(), db, dir, domain, fromTxNum, toTxNum, relPath)
}

func BuildLatestDomainSegmentFilesFromDBContext(ctx context.Context, db ethdb.Iteratee, dir string, domain kvdomains.KVDomain, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, SegmentRef, SegmentRef, error) {
	if db == nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, errors.New("snapshots: nil database")
	}
	return buildLatestDomainSegmentFilesFromStoreContext(ctx, newRawDBLatestHotBuildStore(db), dir, domain, fromTxNum, toTxNum, relPath, true)
}

func buildLatestDomainSegmentFilesFromStore(store latestHotStore, dir string, domain kvdomains.KVDomain, fromTxNum, toTxNum uint64, relPath string, writeAccessor bool) (SegmentRef, SegmentRef, SegmentRef, error) {
	return buildLatestDomainSegmentFilesFromStoreContext(context.Background(), store, dir, domain, fromTxNum, toTxNum, relPath, writeAccessor)
}

func buildLatestDomainSegmentFilesFromStoreContext(ctx context.Context, store latestHotStore, dir string, domain kvdomains.KVDomain, fromTxNum, toTxNum uint64, relPath string, writeAccessor bool) (SegmentRef, SegmentRef, SegmentRef, error) {
	if store == nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, errors.New("snapshots: nil latest hot store")
	}
	return writeLatestBinarySegmentWithCompanionsContext(ctx, dir, SegmentRef{
		Dataset:   SegmentDatasetKVLatest,
		Domain:    domain,
		Kind:      SegmentLatest,
		FromTxNum: fromTxNum,
		ToTxNum:   toTxNum,
		Path:      relPath,
	}, func(yield func(LatestEntry) error) error {
		return iterateKVLatestDomainContext(ctx, store, domain, func(owner common.Address, generation uint64, key, value []byte) (bool, error) {
			if err := yield(LatestEntry{Key: AccountKVSnapshotKey(owner, generation, key), Value: value}); err != nil {
				return false, err
			}
			return true, nil
		})
	}, writeAccessor)
}

type latestDomainBuildResult struct {
	latest SegmentRef
	btree  SegmentRef
	err    error
}

type latestDomainBuildJob struct {
	domain  kvdomains.KVDomain
	entries chan LatestEntry
	done    chan latestDomainBuildResult
}

// buildLatestDomainSegmentFilesFromStoreMultiContext fans one ordered scan of
// the shared state-KV latest table into one streaming writer per domain. The
// physical key order (owner, generation, domain, logical key) remains strictly
// ordered after selecting any one domain, which is the order required by the
// binary latest writer.
func buildLatestDomainSegmentFilesFromStoreMultiContext(ctx context.Context, store latestHotStore, dir string, domains []kvdomains.KVDomain, fromTxNum, toTxNum uint64, relPath func(kvdomains.KVDomain) string, writeAccessor bool) ([]SegmentRef, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if store == nil {
		return nil, errors.New("snapshots: nil latest hot store")
	}
	if relPath == nil {
		return nil, errors.New("snapshots: nil latest domain path builder")
	}
	normalized, err := normalizeAggregationKVDomains(domains)
	if err != nil {
		return nil, err
	}

	buildCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(map[kvdomains.KVDomain]*latestDomainBuildJob, len(normalized))
	startJob := func(domain kvdomains.KVDomain) *latestDomainBuildJob {
		if job := jobs[domain]; job != nil {
			return job
		}
		job := &latestDomainBuildJob{
			domain:  domain,
			entries: make(chan LatestEntry, 64),
			done:    make(chan latestDomainBuildResult, 1),
		}
		jobs[domain] = job
		go func() {
			latest, _, btree, buildErr := writeLatestBinarySegmentWithCompanionsContext(buildCtx, dir, SegmentRef{
				Dataset:   SegmentDatasetKVLatest,
				Domain:    domain,
				Kind:      SegmentLatest,
				FromTxNum: fromTxNum,
				ToTxNum:   toTxNum,
				Path:      relPath(domain),
			}, func(yield func(LatestEntry) error) error {
				for {
					select {
					case <-buildCtx.Done():
						return buildCtx.Err()
					case entry, ok := <-job.entries:
						if !ok {
							return nil
						}
						if err := yield(entry); err != nil {
							return err
						}
					}
				}
			}, writeAccessor)
			if buildErr != nil {
				cancel()
			}
			job.done <- latestDomainBuildResult{latest: latest, btree: btree, err: buildErr}
		}()
		return job
	}

	selected := make(map[kvdomains.KVDomain]struct{}, len(normalized))
	for _, domain := range normalized {
		selected[domain] = struct{}{}
		startJob(domain) // Configured domains must emit an empty segment if absent.
	}
	discover := len(normalized) == 0 // Rebuild an empty segment for vanished previously published domains;
	// otherwise integration would retain stale source rows from the old cut.
	if discover {
		old, err := LoadProductionManifest(dir)
		if err != nil && !os.IsNotExist(err) {
			cancel()
			return nil, err
		}
		if old != nil {
			for _, ref := range old.Segments {
				if ref.Dataset == SegmentDatasetKVLatest && ref.Kind == SegmentLatest {
					startJob(ref.Domain)
				}
			}
		}
	}

	scanErr := iterateKVLatestRowsContext(buildCtx, store, func(row rawdb.StateKVLatestRow) (bool, error) {
		if !discover {
			if _, ok := selected[row.Domain]; !ok {
				return true, nil
			}
		}
		job := startJob(row.Domain)
		entry := LatestEntry{
			Key:   AccountKVSnapshotKey(row.Owner, row.Generation, row.Key),
			Value: row.Value,
		}
		select {
		case <-buildCtx.Done():
			return false, buildCtx.Err()
		case job.entries <- entry:
			return true, nil
		}
	})
	if scanErr != nil {
		cancel()
	}
	for _, job := range jobs {
		close(job.entries)
	}

	ordered := make([]kvdomains.KVDomain, 0, len(jobs))
	for domain := range jobs {
		ordered = append(ordered, domain)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	refs := make([]SegmentRef, 0, 2*len(ordered))
	var buildErr, contextBuildErr error
	for _, domain := range ordered {
		result := <-jobs[domain].done
		if result.err != nil {
			if errors.Is(result.err, context.Canceled) || errors.Is(result.err, context.DeadlineExceeded) {
				if contextBuildErr == nil {
					contextBuildErr = result.err
				}
			} else if buildErr == nil {
				buildErr = fmt.Errorf("snapshots: build latest domain %s: %w", kvdomains.Name(domain), result.err)
			}
			continue
		}
		refs = append(refs, result.latest, result.btree)
	}
	if buildErr != nil {
		return nil, buildErr
	}
	if scanErr != nil && !errors.Is(scanErr, context.Canceled) && !errors.Is(scanErr, context.DeadlineExceeded) {
		return nil, scanErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if scanErr != nil {
		return nil, scanErr
	}
	if contextBuildErr != nil {
		return nil, contextBuildErr
	}
	return refs, nil
}

func BuildKVGenerationSegmentFromDB(db ethdb.Iteratee, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, error) {
	if db == nil {
		return SegmentRef{}, errors.New("snapshots: nil database")
	}
	return buildKVGenerationSegmentFromStore(newRawDBLatestHotBuildStore(db), dir, fromTxNum, toTxNum, relPath)
}

func buildKVGenerationSegmentFromStore(store latestHotStore, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, error) {
	if store == nil {
		return SegmentRef{}, errors.New("snapshots: nil latest hot store")
	}
	return writeLatestSegmentFromIterator(dir, SegmentRef{
		Dataset:   SegmentDatasetKVGeneration,
		Kind:      SegmentLatest,
		FromTxNum: fromTxNum,
		ToTxNum:   toTxNum,
		Path:      relPath,
	}, func(yield func(LatestEntry) error) error {
		return store.IterateKVGeneration(func(owner common.Address, generation uint64) (bool, error) {
			if err := yield(LatestEntry{Key: KVGenerationSnapshotKey(owner), Value: rawdb.EncodeStateKVGenerationValue(generation)}); err != nil {
				return false, err
			}
			return true, nil
		})
	})
}

func BuildKVGenerationSegmentFilesFromDB(db ethdb.Iteratee, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, SegmentRef, SegmentRef, error) {
	return BuildKVGenerationSegmentFilesFromDBContext(context.Background(), db, dir, fromTxNum, toTxNum, relPath)
}

func BuildKVGenerationSegmentFilesFromDBContext(ctx context.Context, db ethdb.Iteratee, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, SegmentRef, SegmentRef, error) {
	if db == nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, errors.New("snapshots: nil database")
	}
	return buildKVGenerationSegmentFilesFromStoreContext(ctx, newRawDBLatestHotBuildStore(db), dir, fromTxNum, toTxNum, relPath, true)
}

func buildKVGenerationSegmentFilesFromStore(store latestHotStore, dir string, fromTxNum, toTxNum uint64, relPath string, writeAccessor bool) (SegmentRef, SegmentRef, SegmentRef, error) {
	return buildKVGenerationSegmentFilesFromStoreContext(context.Background(), store, dir, fromTxNum, toTxNum, relPath, writeAccessor)
}

func buildKVGenerationSegmentFilesFromStoreContext(ctx context.Context, store latestHotStore, dir string, fromTxNum, toTxNum uint64, relPath string, writeAccessor bool) (SegmentRef, SegmentRef, SegmentRef, error) {
	if store == nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, errors.New("snapshots: nil latest hot store")
	}
	return writeLatestBinarySegmentWithCompanionsContext(ctx, dir, SegmentRef{
		Dataset:   SegmentDatasetKVGeneration,
		Kind:      SegmentLatest,
		FromTxNum: fromTxNum,
		ToTxNum:   toTxNum,
		Path:      relPath,
	}, func(yield func(LatestEntry) error) error {
		return iterateKVGenerationContext(ctx, store, func(owner common.Address, generation uint64) (bool, error) {
			if err := yield(LatestEntry{Key: KVGenerationSnapshotKey(owner), Value: rawdb.EncodeStateKVGenerationValue(generation)}); err != nil {
				return false, err
			}
			return true, nil
		})
	}, writeAccessor)
}

func BuildCodeSegmentFromDB(db ethdb.Iteratee, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, error) {
	if db == nil {
		return SegmentRef{}, errors.New("snapshots: nil database")
	}
	return buildCodeSegmentFromStore(newRawDBLatestHotBuildStore(db), dir, fromTxNum, toTxNum, relPath)
}

func buildCodeSegmentFromStore(store latestHotStore, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, error) {
	if store == nil {
		return SegmentRef{}, errors.New("snapshots: nil latest hot store")
	}
	return writeLatestSegmentFromIterator(dir, SegmentRef{
		Dataset:   SegmentDatasetCode,
		Kind:      SegmentLatest,
		FromTxNum: fromTxNum,
		ToTxNum:   toTxNum,
		Path:      relPath,
	}, func(yield func(LatestEntry) error) error {
		return store.IterateCode(func(hash common.Hash, code []byte) (bool, error) {
			if err := yield(LatestEntry{Key: CodeSnapshotKey(hash), Value: code}); err != nil {
				return false, err
			}
			return true, nil
		})
	})
}

func BuildCodeSegmentFilesFromDB(db ethdb.Iteratee, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, SegmentRef, SegmentRef, error) {
	return BuildCodeSegmentFilesFromDBContext(context.Background(), db, dir, fromTxNum, toTxNum, relPath)
}

func BuildCodeSegmentFilesFromDBContext(ctx context.Context, db ethdb.Iteratee, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, SegmentRef, SegmentRef, error) {
	if db == nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, errors.New("snapshots: nil database")
	}
	return buildCodeSegmentFilesFromStoreContext(ctx, newRawDBLatestHotBuildStore(db), dir, fromTxNum, toTxNum, relPath, true)
}

func buildCodeSegmentFilesFromStore(store latestHotStore, dir string, fromTxNum, toTxNum uint64, relPath string, writeAccessor bool) (SegmentRef, SegmentRef, SegmentRef, error) {
	return buildCodeSegmentFilesFromStoreContext(context.Background(), store, dir, fromTxNum, toTxNum, relPath, writeAccessor)
}

func buildCodeSegmentFilesFromStoreContext(ctx context.Context, store latestHotStore, dir string, fromTxNum, toTxNum uint64, relPath string, writeAccessor bool) (SegmentRef, SegmentRef, SegmentRef, error) {
	if store == nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, errors.New("snapshots: nil latest hot store")
	}
	return writeLatestBinarySegmentWithCompanionsContext(ctx, dir, SegmentRef{
		Dataset:   SegmentDatasetCode,
		Kind:      SegmentLatest,
		FromTxNum: fromTxNum,
		ToTxNum:   toTxNum,
		Path:      relPath,
	}, func(yield func(LatestEntry) error) error {
		return iterateCodeContext(ctx, store, func(hash common.Hash, code []byte) (bool, error) {
			if err := yield(LatestEntry{Key: CodeSnapshotKey(hash), Value: code}); err != nil {
				return false, err
			}
			return true, nil
		})
	}, writeAccessor)
}

// buildCodeSegmentFilesPreservingSnapshotContext builds the next immutable
// CodeDomain baseline from both the current cold baseline and the hot delta.
//
// Code rows are content-addressed and the snap pruner is allowed to remove a
// hot row after it is present in the active CodeDomain snapshot. Rebuilding a
// later baseline from the hot table alone would therefore replace the complete
// cold baseline with only code created since the preceding build (often an
// empty segment), making older contracts execute as code-less accounts after
// restart. Merge the two sorted sources so every previously published hash
// remains reachable while newly created code is added.
func buildCodeSegmentFilesPreservingSnapshotContext(ctx context.Context, store latestHotStore, dir string, fromTxNum, toTxNum uint64, relPath string, writeAccessor bool) (SegmentRef, SegmentRef, SegmentRef, error) {
	if store == nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, errors.New("snapshots: nil latest hot store")
	}
	manager, err := OpenManager(dir)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	manifest := manager.Manifest()
	var coldTxNum uint64
	for _, ref := range manifestSegments(manifest) {
		if ref.Kind == SegmentLatest && ref.normalizedDataset() == SegmentDatasetCode && ref.Domain == 0 && ref.ToTxNum > coldTxNum {
			coldTxNum = ref.ToTxNum
		}
	}
	if coldTxNum == 0 {
		return buildCodeSegmentFilesFromStoreContext(ctx, store, dir, fromTxNum, toTxNum, relPath, writeAccessor)
	}

	return writeLatestBinarySegmentWithCompanionsContext(ctx, dir, SegmentRef{
		Dataset:   SegmentDatasetCode,
		Kind:      SegmentLatest,
		FromTxNum: fromTxNum,
		ToTxNum:   toTxNum,
		Path:      relPath,
	}, func(yield func(LatestEntry) error) error {
		cold := func(fn func(common.Hash, []byte) (bool, error)) error {
			return manager.IterateCodePrefix(nil, coldTxNum, fn)
		}
		hot := func(fn func(common.Hash, []byte) (bool, error)) error {
			return iterateCodeContext(ctx, store, fn)
		}
		return mergeCodeRowsContext(ctx, cold, hot, func(hash common.Hash, code []byte) error {
			return yield(LatestEntry{Key: CodeSnapshotKey(hash), Value: code})
		})
	}, writeAccessor)
}

func manifestSegments(manifest *Manifest) []SegmentRef {
	if manifest == nil {
		return nil
	}
	return manifest.Segments
}

type codeRowIterator func(func(common.Hash, []byte) (bool, error)) error

type codeRow struct {
	hash common.Hash
	code []byte
	err  error
}

func mergeCodeRowsContext(ctx context.Context, cold, hot codeRowIterator, yield func(common.Hash, []byte) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	mergeCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var workers sync.WaitGroup
	pump := func(iter codeRowIterator) <-chan codeRow {
		rows := make(chan codeRow, 1)
		workers.Add(1)
		go func() {
			defer workers.Done()
			defer close(rows)
			err := iter(func(hash common.Hash, code []byte) (bool, error) {
				row := codeRow{hash: hash, code: append([]byte(nil), code...)}
				select {
				case rows <- row:
					return true, nil
				case <-mergeCtx.Done():
					return false, nil
				}
			})
			if err != nil {
				select {
				case rows <- codeRow{err: err}:
				case <-mergeCtx.Done():
				}
			}
		}()
		return rows
	}
	coldRows := pump(cold)
	hotRows := pump(hot)
	defer func() {
		cancel()
		workers.Wait()
	}()

	next := func(rows <-chan codeRow) (codeRow, bool, error) {
		select {
		case <-mergeCtx.Done():
			return codeRow{}, false, mergeCtx.Err()
		case row, ok := <-rows:
			if !ok {
				return codeRow{}, false, nil
			}
			if row.err != nil {
				return codeRow{}, false, row.err
			}
			return row, true, nil
		}
	}

	coldRow, hasCold, err := next(coldRows)
	if err != nil {
		return err
	}
	hotRow, hasHot, err := next(hotRows)
	if err != nil {
		return err
	}
	for hasCold || hasHot {
		if err := contextError(mergeCtx); err != nil {
			return err
		}
		switch {
		case !hasHot || (hasCold && bytes.Compare(coldRow.hash[:], hotRow.hash[:]) < 0):
			if err := yield(coldRow.hash, coldRow.code); err != nil {
				return err
			}
			coldRow, hasCold, err = next(coldRows)
		case !hasCold || bytes.Compare(hotRow.hash[:], coldRow.hash[:]) < 0:
			if err := yield(hotRow.hash, hotRow.code); err != nil {
				return err
			}
			hotRow, hasHot, err = next(hotRows)
		default:
			if !bytes.Equal(coldRow.code, hotRow.code) {
				return fmt.Errorf("snapshots: CodeDomain hash %x has conflicting cold and hot bytes", coldRow.hash)
			}
			if err := yield(hotRow.hash, hotRow.code); err != nil {
				return err
			}
			coldRow, hasCold, err = next(coldRows)
			if err == nil {
				hotRow, hasHot, err = next(hotRows)
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func BuildCommitmentRootSegmentFromDB(db ethdb.KeyValueReader, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, error) {
	if db == nil {
		return SegmentRef{}, errors.New("snapshots: nil database")
	}
	return buildCommitmentRootSegmentFromStore(newRawDBLatestHotReadStore(db), dir, fromTxNum, toTxNum, relPath)
}

func buildCommitmentRootSegmentFromStore(store latestHotStore, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, error) {
	if store == nil {
		return SegmentRef{}, errors.New("snapshots: nil latest hot store")
	}
	root, ok, err := store.ReadCommitmentRoot()
	if err != nil {
		return SegmentRef{}, err
	}
	if !ok {
		return SegmentRef{}, errors.New("snapshots: missing latest commitment root")
	}
	return writeLatestSegmentFromIterator(dir, SegmentRef{
		Dataset:   SegmentDatasetCommitmentRoot,
		Kind:      SegmentLatest,
		FromTxNum: fromTxNum,
		ToTxNum:   toTxNum,
		Path:      relPath,
	}, func(yield func(LatestEntry) error) error {
		return yield(LatestEntry{Key: rawdb.LatestDomainCommitmentRootLogicalKey(), Value: root.Bytes()})
	})
}

func BuildCommitmentRootSegmentFilesFromDB(db ethdb.KeyValueReader, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, SegmentRef, SegmentRef, error) {
	return BuildCommitmentRootSegmentFilesFromDBContext(context.Background(), db, dir, fromTxNum, toTxNum, relPath)
}

func BuildCommitmentRootSegmentFilesFromDBContext(ctx context.Context, db ethdb.KeyValueReader, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, SegmentRef, SegmentRef, error) {
	if db == nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, errors.New("snapshots: nil database")
	}
	return buildCommitmentRootSegmentFilesFromStoreContext(ctx, newRawDBLatestHotReadStore(db), dir, fromTxNum, toTxNum, relPath, true)
}

func buildCommitmentRootSegmentFilesFromStore(store latestHotStore, dir string, fromTxNum, toTxNum uint64, relPath string, writeAccessor bool) (SegmentRef, SegmentRef, SegmentRef, error) {
	return buildCommitmentRootSegmentFilesFromStoreContext(context.Background(), store, dir, fromTxNum, toTxNum, relPath, writeAccessor)
}

func buildCommitmentRootSegmentFilesFromStoreContext(ctx context.Context, store latestHotStore, dir string, fromTxNum, toTxNum uint64, relPath string, writeAccessor bool) (SegmentRef, SegmentRef, SegmentRef, error) {
	if store == nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, errors.New("snapshots: nil latest hot store")
	}
	if err := contextError(ctx); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	root, ok, err := store.ReadCommitmentRoot()
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	if !ok {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, errors.New("snapshots: missing latest commitment root")
	}
	return writeLatestBinarySegmentWithCompanionsContext(ctx, dir, SegmentRef{
		Dataset:   SegmentDatasetCommitmentRoot,
		Kind:      SegmentLatest,
		FromTxNum: fromTxNum,
		ToTxNum:   toTxNum,
		Path:      relPath,
	}, func(yield func(LatestEntry) error) error {
		return yield(LatestEntry{Key: rawdb.LatestDomainCommitmentRootLogicalKey(), Value: root.Bytes()})
	}, writeAccessor)
}

func BuildCommitmentCheckpointSegmentFilesFromDB(db ethdb.Iteratee, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, SegmentRef, SegmentRef, error) {
	return BuildCommitmentCheckpointSegmentFilesFromDBContext(context.Background(), db, dir, fromTxNum, toTxNum, relPath)
}

func BuildCommitmentCheckpointSegmentFilesFromDBContext(ctx context.Context, db ethdb.Iteratee, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, SegmentRef, SegmentRef, error) {
	if db == nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, errors.New("snapshots: nil database")
	}
	return buildCommitmentCheckpointSegmentFilesFromStoreContext(ctx, newRawDBLatestHotBuildStore(db), dir, fromTxNum, toTxNum, relPath, true)
}

func buildCommitmentCheckpointSegmentFilesFromStore(store latestHotStore, dir string, fromTxNum, toTxNum uint64, relPath string, writeAccessor bool) (SegmentRef, SegmentRef, SegmentRef, error) {
	return buildCommitmentCheckpointSegmentFilesFromStoreContext(context.Background(), store, dir, fromTxNum, toTxNum, relPath, writeAccessor)
}

func buildCommitmentCheckpointSegmentFilesFromStoreContext(ctx context.Context, store latestHotStore, dir string, fromTxNum, toTxNum uint64, relPath string, writeAccessor bool) (SegmentRef, SegmentRef, SegmentRef, error) {
	if store == nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, errors.New("snapshots: nil latest hot store")
	}
	return writeLatestBinarySegmentWithCompanionsContext(ctx, dir, SegmentRef{
		Dataset:   SegmentDatasetCommitmentCheckpoint,
		Kind:      SegmentLatest,
		FromTxNum: fromTxNum,
		ToTxNum:   toTxNum,
		Path:      relPath,
	}, func(yield func(LatestEntry) error) error {
		var latestBlock uint64
		var latestValue []byte
		err := iterateCommitmentDomainContext(ctx, store, rawdb.StateCommitmentCheckpointLogicalPrefix(), func(logicalKey, value []byte) (bool, error) {
			checkpoint, err := rawdb.DecodeStateCommitmentCheckpointValue(value)
			if err != nil {
				return false, fmt.Errorf("snapshots: decode commitment checkpoint %x: %w", logicalKey, err)
			}
			if latestValue == nil || checkpoint.BlockNum > latestBlock {
				latestBlock = checkpoint.BlockNum
				latestValue = append([]byte(nil), value...)
			}
			if err := yield(LatestEntry{Key: CommitmentSnapshotKey(logicalKey), Value: value}); err != nil {
				return false, err
			}
			return true, nil
		})
		if err != nil {
			return err
		}
		if latestValue == nil {
			return nil
		}
		return yield(LatestEntry{Key: rawdb.LatestStateCommitmentCheckpointLogicalKey(), Value: latestValue})
	}, writeAccessor)
}

func WriteLatestSegment(dir string, ref SegmentRef, entries []LatestEntry) (SegmentRef, error) {
	if ref.Kind == "" {
		ref.Kind = SegmentLatest
	}
	if ref.Dataset == "" && ref.Kind == SegmentLatest {
		ref.Dataset = SegmentDatasetKVLatest
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return SegmentRef{}, err
	}
	seg := &LatestSegment{
		Version:   LatestSegmentVersion,
		Dataset:   ref.normalizedDataset(),
		Domain:    ref.Domain,
		FromTxNum: ref.FromTxNum,
		ToTxNum:   ref.ToTxNum,
		Entries:   normalizeLatestEntries(entries),
	}
	if err := seg.Validate(); err != nil {
		return SegmentRef{}, err
	}
	if isLatestBinarySegmentPath(ref.Path) {
		rel, size, checksum, err := writeLatestBinarySegmentInDir(dir, ref.Path, seg)
		if err != nil {
			return SegmentRef{}, err
		}
		ref.Path = filepath.ToSlash(rel)
		ref.Size = size
		ref.Checksum = checksum
		return ref, nil
	}
	data, err := json.Marshal(seg)
	if err != nil {
		return SegmentRef{}, err
	}
	sum := sha256.Sum256(data)
	ref.Size = uint64(len(data))
	ref.Checksum = "sha256:" + hex.EncodeToString(sum[:])

	abs := filepath.Join(dir, ref.Path)
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return SegmentRef{}, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(abs), "."+filepath.Base(abs)+".*.tmp")
	if err != nil {
		return SegmentRef{}, err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return SegmentRef{}, err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return SegmentRef{}, err
	}
	if err := tmp.Close(); err != nil {
		return SegmentRef{}, err
	}
	if outcome, err := installImmutableSnapshotFile(dir, ref.Path, tmpName, ref.Size, ref.Checksum, nil); err != nil {
		if outcome.Created {
			reclaimUnreferencedBuiltOutcome(dir, nil, ref, outcome)
		}
		return SegmentRef{}, err
	}
	return ref, nil
}

func writeLatestSegmentFromIterator(dir string, ref SegmentRef, iter latestEntryIterator) (SegmentRef, error) {
	return writeLatestSegmentFromIteratorContext(context.Background(), dir, ref, iter)
}

func writeLatestSegmentFromIteratorContext(ctx context.Context, dir string, ref SegmentRef, iter latestEntryIterator) (SegmentRef, error) {
	if iter == nil {
		return SegmentRef{}, errors.New("snapshots: nil latest entry iterator")
	}
	if ref.Kind == "" {
		ref.Kind = SegmentLatest
	}
	if ref.Dataset == "" && ref.Kind == SegmentLatest {
		ref.Dataset = SegmentDatasetKVLatest
	}
	if isLatestBinarySegmentPath(ref.Path) {
		segRef, _, _, err := writeLatestBinarySegmentWithCompanionsContext(ctx, dir, ref, iter, true)
		return segRef, err
	}
	if err := validateLatestStreamRef(ref); err != nil {
		return SegmentRef{}, err
	}
	return writeLatestJSONSegmentFromIteratorContext(ctx, dir, ref, iter)
}

func validateLatestStreamRef(ref SegmentRef) error {
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return err
	}
	dataset := ref.normalizedDataset()
	switch dataset {
	case SegmentDatasetKVLatest:
		if !kvdomains.IsRegistered(ref.Domain) {
			return fmt.Errorf("snapshots: unregistered latest segment domain %#04x", uint16(ref.Domain))
		}
	case SegmentDatasetAccountLatest, SegmentDatasetKVGeneration, SegmentDatasetCode, SegmentDatasetCommitmentRoot, SegmentDatasetCommitmentCheckpoint, SegmentDatasetCommitmentHead, SegmentDatasetExecutionCheckpoint:
		if ref.Domain != 0 {
			return fmt.Errorf("snapshots: %s latest segment must not set kv domain %#04x", dataset, uint16(ref.Domain))
		}
	default:
		return fmt.Errorf("snapshots: unknown latest dataset %q", ref.Dataset)
	}
	if ref.ToTxNum < ref.FromTxNum {
		return fmt.Errorf("snapshots: latest segment range [%d,%d] is inverted", ref.FromTxNum, ref.ToTxNum)
	}
	return nil
}

func writeLatestJSONSegmentFromIterator(dir string, ref SegmentRef, iter latestEntryIterator) (SegmentRef, error) {
	return writeLatestJSONSegmentFromIteratorContext(context.Background(), dir, ref, iter)
}

func writeLatestJSONSegmentFromIteratorContext(ctx context.Context, dir string, ref SegmentRef, iter latestEntryIterator) (SegmentRef, error) {
	abs := filepath.Join(dir, ref.Path)
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return SegmentRef{}, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(abs), "."+filepath.Base(abs)+".*.tmp")
	if err != nil {
		return SegmentRef{}, err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)

	if err := writeLatestJSONHeader(tmp, ref); err != nil {
		_ = tmp.Close()
		return SegmentRef{}, err
	}
	var count uint64
	var prev []byte
	err = iter(func(entry LatestEntry) error {
		entry = LatestEntry{
			Key:   append([]byte(nil), entry.Key...),
			Value: append([]byte(nil), entry.Value...),
		}
		if len(entry.Key) == 0 {
			return errors.New("snapshots: latest segment contains empty key")
		}
		if len(prev) > 0 && bytes.Compare(prev, entry.Key) >= 0 {
			return errors.New("snapshots: latest stream entries are not strictly sorted")
		}
		if err := validateLatestEntry(ref.normalizedDataset(), entry); err != nil {
			return err
		}
		if count > 0 {
			if _, err := io.WriteString(tmp, ","); err != nil {
				return err
			}
		}
		data, err := json.Marshal(entry)
		if err != nil {
			return err
		}
		if _, err := tmp.Write(data); err != nil {
			return err
		}
		prev = entry.Key
		count++
		return nil
	})
	if err != nil {
		_ = tmp.Close()
		return SegmentRef{}, err
	}
	if (ref.normalizedDataset() == SegmentDatasetCommitmentRoot || ref.normalizedDataset() == SegmentDatasetCommitmentHead || ref.normalizedDataset() == SegmentDatasetExecutionCheckpoint) && count != 1 {
		_ = tmp.Close()
		return SegmentRef{}, fmt.Errorf("snapshots: commitment root segment entries = %d, want 1", count)
	}
	if _, err := io.WriteString(tmp, "]}"); err != nil {
		_ = tmp.Close()
		return SegmentRef{}, err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return SegmentRef{}, err
	}
	if err := tmp.Close(); err != nil {
		return SegmentRef{}, err
	}
	size, checksum, _, err := latestBinaryFileMetadata(tmpName)
	if err != nil {
		return SegmentRef{}, err
	}
	ref.Size = size
	ref.Rows = uint64(count)
	ref.Checksum = checksum
	ownerScope := pendingOutputScopeFromContext(ctx)
	if outcome, err := installImmutableSnapshotFile(dir, ref.Path, tmpName, ref.Size, ref.Checksum, ownerScope); err != nil {
		if outcome.Created {
			if ownerScope == nil {
				queueOrReclaimUnreferencedBuiltOutcome(ctx, dir, nil, ref, outcome)
			}
			return ref, err
		}
		return SegmentRef{}, err
	}
	return ref, nil
}

func writeLatestJSONHeader(w io.Writer, ref SegmentRef) error {
	if _, err := fmt.Fprintf(w, `{"version":%d`, LatestSegmentVersion); err != nil {
		return err
	}
	if dataset := ref.normalizedDataset(); dataset != "" {
		data, err := json.Marshal(dataset)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, `,"dataset":%s`, data); err != nil {
			return err
		}
	}
	if ref.Domain != 0 {
		if _, err := fmt.Fprintf(w, `,"domain":%d`, uint16(ref.Domain)); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintf(w, `,"fromTxNum":%d,"toTxNum":%d,"entries":[`, ref.FromTxNum, ref.ToTxNum)
	return err
}

func OpenLatestSegment(dir string, ref SegmentRef) (*LatestSegment, error) {
	if ref.Kind != SegmentLatest {
		return nil, fmt.Errorf("snapshots: segment %q is %q, want latest", ref.Path, ref.Kind)
	}
	if ref.Dataset == "" {
		ref.Dataset = ref.normalizedDataset()
	}
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return nil, err
	}
	_, _, physPath, err := resolveValidatedSnapshotPath(canonRoot, ref.Path)
	if err != nil {
		return nil, err
	}
	if isLatestBinarySegmentPath(ref.Path) {
		return readLatestBinarySegment(physPath, ref)
	}
	f, _, _, _, _, err := openSnapshotRegularFileStrict(dir, ref.Path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	if ref.Size != 0 && uint64(len(data)) != ref.Size {
		return nil, fmt.Errorf("snapshots: segment %q size %d, want %d", ref.Path, len(data), ref.Size)
	}
	if ref.Checksum != "" {
		sum := sha256.Sum256(data)
		want := "sha256:" + hex.EncodeToString(sum[:])
		if !strings.EqualFold(ref.Checksum, want) {
			return nil, fmt.Errorf("snapshots: segment %q checksum %s, want %s", ref.Path, want, ref.Checksum)
		}
	}
	var seg LatestSegment
	if err := json.Unmarshal(data, &seg); err != nil {
		return nil, err
	}
	if seg.Dataset == "" {
		seg.Dataset = SegmentDatasetKVLatest
	}
	if err := seg.Validate(); err != nil {
		return nil, err
	}
	if seg.normalizedDataset() != ref.normalizedDataset() || seg.Domain != ref.Domain || seg.FromTxNum != ref.FromTxNum || seg.ToTxNum != ref.ToTxNum {
		return nil, fmt.Errorf("snapshots: segment %q metadata does not match manifest", ref.Path)
	}
	return &seg, nil
}

func CheckLatestSegment(dir string, ref SegmentRef) error {
	if ref.Kind != SegmentLatest {
		return fmt.Errorf("snapshots: segment %q is %q, want latest", ref.Path, ref.Kind)
	}
	if ref.Dataset == "" {
		ref.Dataset = ref.normalizedDataset()
	}
	if isLatestBinarySegmentPath(ref.Path) {
		return checkLatestBinarySegment(dir, ref)
	}
	_, err := OpenLatestSegment(dir, ref)
	return err
}

func CheckLatestAccessorSegment(dir string, ref SegmentRef) error {
	return checkLatestBinaryAccessor(dir, ref)
}

func CheckLatestBTreeSegment(dir string, ref SegmentRef) error {
	return checkLatestBTreeSegmentContext(context.Background(), dir, ref)
}

func checkLatestBTreeSegmentContext(ctx context.Context, dir string, ref SegmentRef) error {
	file, _, _, _, _, _, _, err := checkAndOpenAuthenticatedLatestBinaryBTreeContext(ctx, dir, ref)
	if err != nil {
		return err
	}
	_ = file.Close()
	return nil
}

func checkAndOpenAuthenticatedLatestBinaryBTreeContext(ctx context.Context, dir string, ref SegmentRef) (*os.File, latestBinaryBTreeHeader, os.FileInfo, string, string, string, verifiedSnapshotFileFingerprint, error) {
	binding, err := captureAuthenticatedSnapshotRootBinding(dir)
	if err != nil {
		return nil, latestBinaryBTreeHeader{}, nil, "", "", "", verifiedSnapshotFileFingerprint{}, err
	}
	file, header, stat, normRel, path, fp, err := checkAndOpenAuthenticatedLatestBinaryBTreeBoundContext(ctx, binding, ref)
	if err != nil {
		return nil, latestBinaryBTreeHeader{}, nil, "", "", "", verifiedSnapshotFileFingerprint{}, err
	}
	return file, header, stat, binding.canonRoot, normRel, path, fp, nil
}

func checkAndOpenAuthenticatedLatestBinaryBTreeBoundContext(ctx context.Context, binding authenticatedSnapshotRootBinding, ref SegmentRef) (*os.File, latestBinaryBTreeHeader, os.FileInfo, string, string, verifiedSnapshotFileFingerprint, error) {
	file, stat, normRel, path, fp, err := openAuthenticatedLatestBinaryFileBoundContext(ctx, binding, ref)
	if err != nil {
		return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, err
	}
	closeOnErr := true
	defer func() {
		if closeOnErr {
			_ = file.Close()
		}
	}()
	header, err := openLatestBinaryBTreeReaderFromFile(file, stat, ref)
	if err != nil {
		return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, err
	}
	size := uint64(stat.Size())
	payloadStart := latestBinaryBTreeHeaderSize + header.count*8
	if payloadStart > size {
		return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: latest btree %q payload starts at %d beyond size %d", ref.Path, payloadStart, size)
	}
	var prev []byte
	var prevOrdinal uint64
	var prevEntryOffset uint64
	var payloadEnd = payloadStart
	for i := uint64(0); i < header.count; i++ {
		if err := contextError(ctx); err != nil {
			return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, err
		}
		entryOffset, err := readLatestBinaryBTreeEntryOffsetAt(file, i)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: latest btree %q missing entry %d", ref.Path, i)
			}
			return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, err
		}
		if entryOffset < payloadStart || entryOffset >= size {
			return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: latest btree %q entry %d offset %d outside payload [%d,%d)", ref.Path, i, entryOffset, payloadStart, size)
		}
		if entryOffset != payloadEnd {
			return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: latest btree %q entry %d offset=%d, want contiguous payload offset %d", ref.Path, i, entryOffset, payloadEnd)
		}
		if i > 0 && entryOffset <= prevEntryOffset {
			return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: latest btree %q entry offsets are not increasing", ref.Path)
		}
		entry, err := readLatestBinaryBTreeEntryAtOffset(file, entryOffset, size)
		if err != nil {
			return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, err
		}
		if len(entry.key) == 0 {
			return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: latest btree %q entry %d has empty key", ref.Path, i)
		}
		entryEnd := entryOffset + uint64(20+len(entry.key))
		if entryEnd < entryOffset || entryEnd > size {
			return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: latest btree %q entry %d payload ends at %d beyond size %d", ref.Path, i, entryEnd, size)
		}
		if entry.segmentOffset < latestBinaryHeaderSize {
			return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: latest btree %q entry %d has invalid segment offset %d", ref.Path, i, entry.segmentOffset)
		}
		wantOrdinal := i * header.blockSize
		if entry.ordinal != wantOrdinal {
			return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: latest btree %q entry %d ordinal=%d, want %d", ref.Path, i, entry.ordinal, wantOrdinal)
		}
		if i > 0 {
			if bytes.Compare(prev, entry.key) >= 0 {
				return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: latest btree %q entries are not sorted", ref.Path)
			}
			if entry.ordinal <= prevOrdinal {
				return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: latest btree %q ordinals are not increasing", ref.Path)
			}
		}
		prev = entry.key
		prevOrdinal = entry.ordinal
		prevEntryOffset = entryOffset
		payloadEnd = entryEnd
	}
	if payloadEnd != size {
		return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: latest btree %q has %d trailing payload bytes", ref.Path, size-payloadEnd)
	}
	if err := verifyAuthenticatedOpenFileUnchanged(file, stat, fp, ref.Path); err != nil {
		return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, err
	}
	if err := verifyAuthenticatedSnapshotPathStillBound(binding.canonRoot, normRel, path, stat, ref.Path); err != nil {
		return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, err
	}
	if err := binding.verify(ref.Path); err != nil {
		return nil, latestBinaryBTreeHeader{}, nil, "", "", verifiedSnapshotFileFingerprint{}, err
	}
	closeOnErr = false
	return file, header, stat, normRel, path, fp, nil
}

func OpenManager(dir string) (*Manager, error) {
	return OpenManagerWithChainVerificationCache(dir, nil)
}

// OpenManagerWithChainVerificationCache opens the live snapshot manager with
// the process-wide chain/event-log verification cache. Sharing this cache with
// the cold-history and chain-freezer builders lets their identity-bound trusted
// handoff suppress a redundant semantic replay when the manager immediately
// consumes the segments they published.
func OpenManagerWithChainVerificationCache(dir string, verificationCache *ChainFreezerVerificationCache) (*Manager, error) {
	manifest, info, err := loadCurrentProductionManifest(dir)
	if err != nil {
		return nil, err
	}
	if verificationCache == nil {
		verificationCache = NewChainFreezerVerificationCache(dir)
	}
	mgr := &Manager{
		dir:                    dir,
		manifestPath:           filepath.Join(dir, ManifestFile),
		manifest:               manifestLookupView(manifest),
		manifestInfo:           info,
		cache:                  make(map[string]*LatestSegment),
		chainVerificationCache: verificationCache,
		txRangeBoundsCache:     newStateTxRangeBoundsCache(stateTxRangeBoundsCacheMaxEntries),
	}
	mgr.hasManifest.Store(mgr.manifest != nil || mgr.manifestInfo != nil)
	return mgr, nil
}

func OpenPinnedManager(dir string, manifest *Manifest) (*Manager, error) {
	return openPinnedManager(dir, manifest, nil)
}

func openPinnedManager(dir string, manifest *Manifest, parentCache *ChainFreezerVerificationCache) (*Manager, error) {
	if manifest == nil {
		return nil, errors.New("snapshots: nil pinned manifest")
	}
	if err := manifest.ValidateProduction(); err != nil {
		return nil, err
	}
	return newPinnedManager(dir, manifestLookupView(cloneManifest(manifest)), parentCache), nil
}

// newPinnedManager accepts only manager-owned immutable metadata. Public
// OpenPinnedManager validates/detaches first; PinHistoryReadView already has
// a validated current generation and holds the file-retention lease.
//
// When parentCache is healthy for dir, the pinned view shares it directly
// (just like coldRangeCache and immutableReadCache) so pinned event-log reads
// reuse strong-fingerprint (dev+ino+size+mode+mtime+ctime) in-memory proofs
// instead of cloning persistent maps and re-hashing companions from disk on
// every RPC.
func newPinnedManager(dir string, manifest *Manifest, parentCache *ChainFreezerVerificationCache) *Manager {
	return &Manager{
		dir:                    dir,
		manifest:               manifest,
		pinned:                 true,
		cache:                  make(map[string]*LatestSegment),
		chainVerificationCache: parentCache.forPinnedView(dir),
		txRangeBoundsCache:     newStateTxRangeBoundsCache(stateTxRangeBoundsCacheMaxEntries),
	}
}

// PinnedManifestView is an opaque immutable generation, not a public mutable
// Manifest. Keeping its internals private lets the cold builder reuse the
// source view's already pinned metadata without another complete catalog copy.
type PinnedManifestView struct{ manifest *Manifest }

// PinnedManifestView is available only for an explicitly pinned manager. The
// caller must retain the associated history read lease while using its files.
func (m *Manager) PinnedManifestView() PinnedManifestView {
	if m == nil || !m.pinned {
		return PinnedManifestView{}
	}
	return PinnedManifestView{manifest: m.manifest}
}

func (m *Manager) Manifest() *Manifest {
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return nil
	}
	return cloneManifest(manifest)
}

// HotPrunedThroughBlock reports the inclusive authoritative hot-history prune
// boundary. Packed posting-index frames are derived and may outlive this
// watermark until a later sequential sweep, so archive readers use the
// boundary to avoid probing stale candidates whose changesets were removed.
func (m *Manager) HotPrunedThroughBlock() (uint64, bool, error) {
	if m == nil {
		return 0, false, nil
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return 0, false, err
	}
	if manifest.Progress == nil || manifest.Progress.HotPruneBlockNum == 0 {
		return 0, false, nil
	}
	return manifest.Progress.HotPruneBlockNum, true, nil
}

// LatestStateTxNum reports the manifest txNum boundary for cold latest reads.
func (m *Manager) LatestStateTxNum() (uint64, bool, error) {
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return 0, false, err
	}
	if manifest.LatestStateTxNum > 0 {
		return manifest.LatestStateTxNum, true, nil
	}
	hasLatest := false
	visitLatestRefs(manifest, func(ref SegmentRef) bool {
		switch ref.NormalizedDataset() {
		case SegmentDatasetAccountLatest, SegmentDatasetKVLatest, SegmentDatasetKVGeneration, SegmentDatasetCode:
			hasLatest = true
			return false
		}
		return true
	})
	if !hasLatest {
		return 0, false, nil
	}
	if manifest.Progress != nil && manifest.Progress.LatestBuildTxNum != 0 {
		return manifest.Progress.LatestBuildTxNum, true, nil
	}
	return manifest.VisibleTxEnd, true, nil
}

func (m *Manager) GetLatest(domain kvdomains.KVDomain, key []byte, txNum uint64) ([]byte, bool, error) {
	return m.getLatestValue(SegmentDatasetKVLatest, domain, key, txNum)
}

func (m *Manager) IterateLatestPrefix(domain kvdomains.KVDomain, prefix []byte, txNum uint64, fn func(key, value []byte) (bool, error)) error {
	return m.iterateLatestPrefix(SegmentDatasetKVLatest, domain, prefix, txNum, fn)
}

func (m *Manager) GetAccountLatest(owner common.Address, txNum uint64) ([]byte, bool, error) {
	return m.getLatestValue(SegmentDatasetAccountLatest, 0, AccountSnapshotKey(owner), txNum)
}

func (m *Manager) IterateAccountLatestPrefix(ownerPrefix []byte, txNum uint64, fn func(owner common.Address, value []byte) (bool, error)) error {
	return m.iterateLatestPrefix(SegmentDatasetAccountLatest, 0, ownerPrefix, txNum, func(key, value []byte) (bool, error) {
		owner, err := decodeAccountSnapshotKey(key)
		if err != nil {
			return false, err
		}
		return fn(owner, value)
	})
}

func (m *Manager) GetKVLatest(domain kvdomains.KVDomain, owner common.Address, generation uint64, logicalKey []byte, txNum uint64) ([]byte, bool, error) {
	return m.getLatestValue(SegmentDatasetKVLatest, domain, AccountKVSnapshotKey(owner, generation, logicalKey), txNum)
}

func (m *Manager) IterateKVLatestPrefix(domain kvdomains.KVDomain, owner common.Address, generation uint64, logicalPrefix []byte, txNum uint64, fn func(logicalKey, value []byte) (bool, error)) error {
	prefix := AccountKVSnapshotKey(owner, generation, logicalPrefix)
	return m.iterateLatestPrefix(SegmentDatasetKVLatest, domain, prefix, txNum, func(key, value []byte) (bool, error) {
		_, _, logicalKey, err := decodeKVLatestSnapshotKey(key)
		if err != nil {
			return false, err
		}
		return fn(logicalKey, value)
	})
}

func (m *Manager) GetKVGeneration(owner common.Address, txNum uint64) (uint64, bool, error) {
	value, ok, err := m.getLatestValue(SegmentDatasetKVGeneration, 0, KVGenerationSnapshotKey(owner), txNum)
	if err != nil || !ok {
		return 0, ok, err
	}
	generation, err := rawdb.DecodeStateKVGenerationValue(value)
	if err != nil {
		return 0, false, err
	}
	return generation, true, nil
}

func (m *Manager) GetCommitmentRoot(txNum uint64) (common.Hash, bool, error) {
	value, ok, err := m.getLatestValue(SegmentDatasetCommitmentRoot, 0, rawdb.LatestDomainCommitmentRootLogicalKey(), txNum)
	if err != nil || !ok {
		return common.Hash{}, ok, err
	}
	if len(value) != common.HashLength {
		return common.Hash{}, false, fmt.Errorf("snapshots: commitment root length %d", len(value))
	}
	return common.BytesToHash(value), true, nil
}

func (m *Manager) GetCode(hash common.Hash, txNum uint64) ([]byte, bool, error) {
	if hash == (common.Hash{}) {
		return nil, false, nil
	}
	return m.getLatestValue(SegmentDatasetCode, 0, CodeSnapshotKey(hash), txNum)
}

// HasCodeSnapshotAtOrBefore reports whether m publishes any CodeDomain latest
// segment visible at or before txNum without opening a Manager or loading
// verification caches.
func (m *Manifest) HasCodeSnapshotAtOrBefore(txNum uint64) bool {
	if m == nil {
		return false
	}
	found := false
	visitLatestRefs(m, func(ref SegmentRef) bool {
		if ref.normalizedDataset() != SegmentDatasetCode || ref.Domain != 0 {
			return true
		}
		if (txNum >= ref.FromTxNum && txNum <= ref.ToTxNum) || ref.ToTxNum <= txNum {
			found = true
			return false
		}
		return true
	})
	return found
}

// HasCodeSnapshotAtOrBefore reports whether the current manifest publishes any
// CodeDomain latest segment visible at or before txNum. Callers such as hot
// CodeDomain pruning can use this O(latest-segments) precheck to skip scanning
// hot bytecode hashes when no code snapshot covers the target range.
func (m *Manager) HasCodeSnapshotAtOrBefore(txNum uint64) (bool, error) {
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return false, err
	}
	return manifest.HasCodeSnapshotAtOrBefore(txNum), nil
}

func (m *Manager) GetCodeAtOrBefore(hash common.Hash, txNum uint64) ([]byte, bool, error) {
	if hash == (common.Hash{}) {
		return nil, false, nil
	}
	code, ok, err := m.GetCode(hash, txNum)
	if err != nil || ok {
		return code, ok, err
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return nil, false, err
	}
	var refs []SegmentRef
	visitLatestRefs(manifest, func(ref SegmentRef) bool {
		if ref.normalizedDataset() != SegmentDatasetCode || ref.Domain != 0 || ref.ToTxNum > txNum {
			return true
		}
		refs = append(refs, ref)
		return true
	})
	sort.Slice(refs, func(i, j int) bool {
		if refs[i].ToTxNum != refs[j].ToTxNum {
			return refs[i].ToTxNum > refs[j].ToTxNum
		}
		return refs[i].FromTxNum > refs[j].FromTxNum
	})
	key := CodeSnapshotKey(hash)
	for _, ref := range refs {
		code, ok, err := m.getLatestValueFromRef(ref, key)
		if err != nil || ok {
			return code, ok, err
		}
	}
	return nil, false, nil
}

func (m *Manager) IterateCodePrefix(hashPrefix []byte, txNum uint64, fn func(hash common.Hash, code []byte) (bool, error)) error {
	return m.iterateLatestPrefix(SegmentDatasetCode, 0, hashPrefix, txNum, func(key, value []byte) (bool, error) {
		hash, err := decodeCodeSnapshotKey(key)
		if err != nil {
			return false, err
		}
		return fn(hash, value)
	})
}

func (m *Manager) RestoreLatest(db ethdb.KeyValueWriter, txNum uint64) error {
	return m.RestoreLatestWithOptions(db, txNum, RestoreETLOptions{})
}

func (m *Manager) RestoreLatestWithOptions(db ethdb.KeyValueWriter, txNum uint64, opts RestoreETLOptions) error {
	return m.restoreLatestBoundWithOptions(db, txNum, opts, nil)
}

func (m *Manager) restoreLatestBoundWithOptions(db ethdb.KeyValueWriter, txNum uint64, opts RestoreETLOptions, rootBinding *authenticatedSnapshotRootBinding) error {
	manifest, err := m.currentManifest()
	if err != nil {
		return err
	}
	if manifest == nil {
		return nil
	}
	var binding authenticatedSnapshotRootBinding
	if rootBinding != nil {
		binding = *rootBinding
	} else {
		binding, err = captureAuthenticatedSnapshotRootBinding(m.dir)
		if err != nil {
			return err
		}
	}
	if _, hasSSTStore := pebbledb.ResolveSSTIngestStore(db); hasSSTStore {
		empty, emptyErr := isLatestBulkRestoreTargetEmpty(db)
		if emptyErr != nil {
			return emptyErr
		}
		if empty {
			_, err := restoreLatestParallelSSTAndMuHashBoundContext(
				context.Background(),
				m,
				manifest,
				db,
				txNum,
				binding,
				pebbledb.SSTWriterOptions{},
				0,
				false,
			)
			return err
		}
	}

	collector, err := etl.NewCollector(opts.collectorOptions())
	if err != nil {
		return fmt.Errorf("snapshots: create latest restore ETL collector: %w", err)
	}
	defer collector.Close()

	var refs []SegmentRef
	visitLatestRefs(manifest, func(ref SegmentRef) bool {
		if txNum >= ref.FromTxNum && txNum <= ref.ToTxNum {
			refs = append(refs, ref)
		}
		return true
	})
	if len(refs) == 0 {
		return nil
	}
	// Hold the HEAD out of ETL until the target's actual source rows
	// (including any pre-existing rows) match the embedded commitment.
	var head *rawdb.StateCommitmentHead
	restoreWriter := ethdb.KeyValueWriter(collector)
	for _, ref := range refs {
		if ref.normalizedDataset() == SegmentDatasetCommitmentHead {
			expected, ok, err := newPinnedManager(m.dir, manifest, m.chainVerificationCache).GetCommitmentHead(ref.ToTxNum)
			if err != nil {
				return err
			}
			if !ok || expected.TxNum != ref.ToTxNum {
				return errors.New("snapshots: missing complete HEAD at latest restore cut")
			}
			head = &expected
			continue
		}
		if isLatestBinarySegmentPath(ref.Path) {
			if err := restoreLatestBinarySegmentToStoreBound(binding, ref, newRawDBLatestHotRestoreStore(restoreWriter)); err != nil {
				return fmt.Errorf("restore %s segment %q: %w", ref.normalizedDataset(), ref.Path, err)
			}
			continue
		}
		if err := binding.verify(ref.Path); err != nil {
			return err
		}
		seg, err := m.load(ref)
		if err != nil {
			return err
		}
		if err := seg.Restore(restoreWriter); err != nil {
			return fmt.Errorf("restore %s segment %q: %w", ref.normalizedDataset(), ref.Path, err)
		}
	}
	if err := binding.verify("latest restore"); err != nil {
		return err
	}
	if _, err := collector.Load(db); err != nil {
		return fmt.Errorf("snapshots: load latest restore ETL collector: %w", err)
	}
	if head != nil {
		source, ok := db.(AggregatorDB)
		if !ok {
			return errors.New("snapshots: readable target required for latest HEAD verification")
		}
		rebuilt, err := RebuildLatestMuHash(source)
		if err != nil {
			return err
		}
		if common.Hash(rebuilt.Digest) != head.Root || rebuilt.State != head.State {
			return errors.New("snapshots: restored source collection differs from complete MuHash HEAD")
		}
		if root, present, err := rawdb.ReadLatestDomainCommitmentRoot(source); err != nil {
			return err
		} else if present && root != head.Root {
			return errors.New("snapshots: restored latest commitment root / HEAD mismatch")
		}
		return rawdb.WriteStateCommitmentHead(db, *head)
	}
	return nil
}

func (m *Manager) getLatestValue(dataset SegmentDataset, domain kvdomains.KVDomain, key []byte, txNum uint64) ([]byte, bool, error) {
	ref, ok, err := m.latestSegmentRef(dataset, domain, txNum)
	if err != nil || !ok {
		return nil, false, err
	}
	return m.getLatestValueFromRef(ref, key)
}

func (m *Manager) getLatestValueFromRef(ref SegmentRef, key []byte) ([]byte, bool, error) {
	if isLatestBinarySegmentPath(ref.Path) {
		manifest, err := m.currentManifest()
		if err != nil {
			return nil, false, err
		}
		if btreeRef, ok := latestBinaryBTreeRef(manifest, ref); ok {
			return readLatestBinaryValueByBTreeFile(m.dir, filepath.Join(m.dir, ref.Path), ref, btreeRef, key)
		}
		if accessorRef, ok := latestBinaryAccessorRef(manifest, ref); ok {
			return readLatestBinaryValueByAccessorFile(m.dir, filepath.Join(m.dir, ref.Path), ref, accessorRef, key)
		}
		return readLatestBinaryValue(filepath.Join(m.dir, ref.Path), ref, key)
	}
	seg, err := m.load(ref)
	if err != nil {
		return nil, false, err
	}
	return seg.Get(key)
}

func (m *Manager) iterateLatestPrefix(dataset SegmentDataset, domain kvdomains.KVDomain, prefix []byte, txNum uint64, fn func(key, value []byte) (bool, error)) error {
	ref, ok, err := m.latestSegmentRef(dataset, domain, txNum)
	if err != nil || !ok {
		return err
	}
	if isLatestBinarySegmentPath(ref.Path) {
		manifest, err := m.currentManifest()
		if err != nil {
			return err
		}
		if btreeRef, ok := latestBinaryBTreeRef(manifest, ref); ok {
			return iterateLatestBinaryPrefixByBTreeFile(m.dir, filepath.Join(m.dir, ref.Path), ref, btreeRef, prefix, fn)
		}
		if accessorRef, ok := latestBinaryAccessorRef(manifest, ref); ok {
			return iterateLatestBinaryPrefixByAccessorFile(m.dir, filepath.Join(m.dir, ref.Path), ref, accessorRef, prefix, fn)
		}
		return iterateLatestBinaryPrefix(filepath.Join(m.dir, ref.Path), ref, prefix, fn)
	}
	seg, err := m.load(ref)
	if err != nil {
		return err
	}
	return seg.IteratePrefix(prefix, fn)
}

func (m *Manager) latestSegment(dataset SegmentDataset, domain kvdomains.KVDomain, txNum uint64) (*LatestSegment, bool, error) {
	ref, ok, err := m.latestSegmentRef(dataset, domain, txNum)
	if err != nil || !ok {
		return nil, ok, err
	}
	seg, err := m.load(ref)
	if err != nil {
		return nil, false, err
	}
	return seg, true, nil
}

func (m *Manager) latestSegmentRef(dataset SegmentDataset, domain kvdomains.KVDomain, txNum uint64) (SegmentRef, bool, error) {
	manifest, err := m.currentManifest()
	if err != nil {
		return SegmentRef{}, false, err
	}
	if manifest == nil {
		return SegmentRef{}, false, nil
	}
	var found SegmentRef
	var ok bool
	visitLatestRefs(manifest, func(ref SegmentRef) bool {
		if ref.normalizedDataset() != dataset || ref.Domain != domain || txNum < ref.FromTxNum || txNum > ref.ToTxNum {
			return true
		}
		found = ref
		ok = true
		return false
	})
	return found, ok, nil
}

func latestBinaryAccessorRef(manifest *Manifest, latestRef SegmentRef) (SegmentRef, bool) {
	if manifest == nil {
		return SegmentRef{}, false
	}
	wantPath := latestBinaryAccessorPath(latestRef.Path)
	return findManifestRef(manifest, wantPath, func(ref SegmentRef) bool {
		return ref.Kind == SegmentAccessor &&
			ref.normalizedDataset() == latestRef.normalizedDataset() &&
			ref.Domain == latestRef.Domain &&
			ref.FromTxNum == latestRef.FromTxNum &&
			ref.ToTxNum == latestRef.ToTxNum
	})
}

func latestBinaryBTreeRef(manifest *Manifest, latestRef SegmentRef) (SegmentRef, bool) {
	if manifest == nil {
		return SegmentRef{}, false
	}
	wantPath := latestBinaryBTreePath(latestRef.Path)
	return findManifestRef(manifest, wantPath, func(ref SegmentRef) bool {
		return ref.Kind == SegmentBTree &&
			ref.normalizedDataset() == latestRef.normalizedDataset() &&
			ref.Domain == latestRef.Domain &&
			ref.FromTxNum == latestRef.FromTxNum &&
			ref.ToTxNum == latestRef.ToTxNum
	})
}

func (m *Manager) currentManifest() (*Manifest, error) {
	if m == nil {
		return nil, nil
	}
	if m.pinned {
		m.mu.RLock()
		manifest := m.manifest
		m.mu.RUnlock()
		return manifest, nil
	}
	epochBefore := manifestVisibilityEpoch.Load()
	if !m.hasManifest.Load() {
		if lastNanos := m.absentCheckNanos.Load(); lastNanos != 0 &&
			m.absentCheckEpoch.Load() == epochBefore {
			elapsed := manifestMonotonicNanos() - lastNanos
			if elapsed >= 0 && elapsed < int64(manifestAbsentStatTTL) {
				return nil, nil
			}
		}
	}
	path := m.manifestPath
	if path == "" {
		path = filepath.Join(m.dir, ManifestFile)
	}
	info, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			if !m.hasManifest.Load() {
				if manifestVisibilityEpoch.Load() == epochBefore {
					m.absentCheckEpoch.Store(epochBefore)
					m.absentCheckNanos.Store(manifestMonotonicNanos())
					if manifestVisibilityEpoch.Load() != epochBefore {
						m.absentCheckNanos.Store(0)
					}
				}
				return nil, nil
			}
			m.mu.Lock()
			hadManifest := m.manifest != nil || m.manifestInfo != nil
			m.setManifestLocked(nil, nil)
			immCache := m.immutableReadCache
			txBoundsCache := m.txRangeBoundsCache
			m.mu.Unlock()
			if hadManifest {
				immCache.PruneToManifest(nil)
				txBoundsCache.pruneToManifest(nil)
			}
			return nil, nil
		}
		return nil, err
	}
	m.mu.RLock()
	if sameManifestFile(m.manifestInfo, info) {
		manifest := m.manifest
		m.mu.RUnlock()
		return manifest, nil
	}
	m.mu.RUnlock()

	manifest, manifestInfo, err := loadCurrentProductionManifest(m.dir)
	if err != nil {
		return nil, err
	}
	var immCache *ImmutableReadCache
	var txBoundsCache *stateTxRangeBoundsCache
	var prunedManifest *Manifest
	m.mu.Lock()
	if sameManifestFile(m.manifestInfo, manifestInfo) {
		manifest = m.manifest
	} else {
		m.setManifestLocked(manifest, manifestInfo)
		manifest = m.manifest
		immCache = m.immutableReadCache
		txBoundsCache = m.txRangeBoundsCache
		prunedManifest = manifest
	}
	m.mu.Unlock()
	if immCache != nil {
		immCache.PruneToManifest(prunedManifest)
	}
	if txBoundsCache != nil {
		txBoundsCache.pruneToManifest(prunedManifest)
	}
	return manifest, nil
}

// loadCurrentProductionManifest returns a manifest only when the file identity
// remains stable across parsing. PublishManifest uses atomic rename, so the
// identity check detects a newly published generation without reparsing an
// unchanged manifest on every archive cold-state lookup.
func loadCurrentProductionManifest(dir string) (*Manifest, os.FileInfo, error) {
	path := filepath.Join(dir, ManifestFile)
	for attempt := 0; attempt < 3; attempt++ {
		before, err := os.Stat(path)
		if err != nil {
			if os.IsNotExist(err) {
				return nil, nil, nil
			}
			return nil, nil, err
		}
		manifest, err := loadProductionManifestReadOnly(dir)
		if err != nil {
			return nil, nil, err
		}
		after, err := os.Stat(path)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, nil, err
		}
		if sameManifestFile(before, after) {
			return manifest, after, nil
		}
	}
	return nil, nil, fmt.Errorf("snapshots: manifest changed while loading %q", path)
}

func sameManifestFile(a, b os.FileInfo) bool {
	return a != nil && b != nil &&
		os.SameFile(a, b) &&
		a.Size() == b.Size() &&
		a.ModTime().Equal(b.ModTime())
}

func (m *Manager) setManifestLocked(manifest *Manifest, info os.FileInfo) {
	m.manifest = manifestLookupView(manifest)
	m.manifestInfo = info
	has := m.manifest != nil || m.manifestInfo != nil
	m.hasManifest.Store(has)
	if has {
		m.absentCheckNanos.Store(0)
	}
	m.pruneInactiveLatestCacheLocked()
}

// pruneInactiveLatestCacheLocked prevents legacy JSON latest segments from
// surviving every manifest compaction in the process heap. New binary readers
// stay file-backed and do not enter this cache.
func (m *Manager) pruneInactiveLatestCacheLocked() {
	if len(m.cache) == 0 {
		return
	}
	active := make(map[string]struct{})
	if m.manifest != nil {
		for _, ref := range m.manifest.Segments {
			if cacheKey, ok := latestSegmentCacheKey(ref); ok {
				active[cacheKey] = struct{}{}
			}
		}
	}
	for cacheKey := range m.cache {
		if _, ok := active[cacheKey]; !ok {
			delete(m.cache, cacheKey)
		}
	}
}

func (m *Manager) load(ref SegmentRef) (*LatestSegment, error) {
	cacheKey, cacheable := latestSegmentCacheKey(ref)
	if cacheable {
		m.mu.RLock()
		if seg := m.cache[cacheKey]; seg != nil {
			m.mu.RUnlock()
			return seg, nil
		}
		m.mu.RUnlock()
	}
	seg, err := OpenLatestSegment(m.dir, ref)
	if err != nil {
		return nil, err
	}
	if cacheable {
		m.mu.Lock()
		if m.cache == nil {
			m.cache = make(map[string]*LatestSegment)
		}
		if cached := m.cache[cacheKey]; cached != nil {
			m.mu.Unlock()
			return cached, nil
		}
		if m.latestRefActiveLocked(cacheKey) {
			m.cache[cacheKey] = seg
		}
		m.mu.Unlock()
	}
	return seg, nil
}

func (m *Manager) latestRefActiveLocked(cacheKey string) bool {
	if m == nil || m.manifest == nil {
		return false
	}
	for _, ref := range m.manifest.Segments {
		if key, ok := latestSegmentCacheKey(ref); ok && key == cacheKey {
			return true
		}
	}
	return false
}

func latestSegmentCacheKey(ref SegmentRef) (string, bool) {
	if ref.Checksum == "" && ref.Size == 0 {
		return "", false
	}
	return fmt.Sprintf("%s\x00%d\x00%s", ref.Path, ref.Size, ref.Checksum), true
}

func (s *LatestSegment) Validate() error {
	if s == nil {
		return errors.New("snapshots: nil latest segment")
	}
	if s.Version != LatestSegmentVersion {
		return fmt.Errorf("snapshots: unsupported latest segment version %d", s.Version)
	}
	dataset := s.normalizedDataset()
	switch dataset {
	case SegmentDatasetKVLatest:
		if !kvdomains.IsRegistered(s.Domain) {
			return fmt.Errorf("snapshots: unregistered latest segment domain %#04x", uint16(s.Domain))
		}
	case SegmentDatasetAccountLatest, SegmentDatasetKVGeneration, SegmentDatasetCode, SegmentDatasetCommitmentRoot, SegmentDatasetCommitmentCheckpoint, SegmentDatasetCommitmentHead, SegmentDatasetExecutionCheckpoint:
		if s.Domain != 0 {
			return fmt.Errorf("snapshots: %s latest segment must not set kv domain %#04x", dataset, uint16(s.Domain))
		}
	default:
		return fmt.Errorf("snapshots: unknown latest dataset %q", s.Dataset)
	}
	if s.ToTxNum < s.FromTxNum {
		return fmt.Errorf("snapshots: latest segment range [%d,%d] is inverted", s.FromTxNum, s.ToTxNum)
	}
	if (dataset == SegmentDatasetCommitmentRoot || dataset == SegmentDatasetCommitmentHead || dataset == SegmentDatasetExecutionCheckpoint) && len(s.Entries) != 1 {
		return fmt.Errorf("snapshots: commitment root segment entries = %d, want 1", len(s.Entries))
	}
	for i := range s.Entries {
		if len(s.Entries[i].Key) == 0 {
			return errors.New("snapshots: latest segment contains empty key")
		}
		if i > 0 && bytes.Compare(s.Entries[i-1].Key, s.Entries[i].Key) >= 0 {
			return errors.New("snapshots: latest segment entries are not strictly sorted")
		}
		if err := validateLatestEntry(dataset, s.Entries[i]); err != nil {
			return err
		}
	}
	return nil
}

func (s *LatestSegment) Get(key []byte) ([]byte, bool, error) {
	if err := s.Validate(); err != nil {
		return nil, false, err
	}
	i := sort.Search(len(s.Entries), func(i int) bool {
		return bytes.Compare(s.Entries[i].Key, key) >= 0
	})
	if i == len(s.Entries) || !bytes.Equal(s.Entries[i].Key, key) {
		return nil, false, nil
	}
	return append([]byte(nil), s.Entries[i].Value...), true, nil
}

func (s *LatestSegment) IteratePrefix(prefix []byte, fn func(key, value []byte) (bool, error)) error {
	if err := s.Validate(); err != nil {
		return err
	}
	i := sort.Search(len(s.Entries), func(i int) bool {
		return bytes.Compare(s.Entries[i].Key, prefix) >= 0
	})
	for ; i < len(s.Entries); i++ {
		entry := s.Entries[i]
		if !bytes.HasPrefix(entry.Key, prefix) {
			break
		}
		cont, err := fn(append([]byte(nil), entry.Key...), append([]byte(nil), entry.Value...))
		if err != nil {
			return err
		}
		if !cont {
			return nil
		}
	}
	return nil
}

func (s *LatestSegment) Restore(db ethdb.KeyValueWriter) error {
	if db == nil {
		return errors.New("snapshots: nil database")
	}
	return s.restoreToStore(newRawDBLatestHotRestoreStore(db))
}

func (s *LatestSegment) restoreToStore(store latestHotStore) error {
	if store == nil {
		return errors.New("snapshots: nil latest hot store")
	}
	if err := s.Validate(); err != nil {
		return err
	}
	switch s.normalizedDataset() {
	case SegmentDatasetAccountLatest:
		for _, entry := range s.Entries {
			if err := restoreLatestEntryToStore(s.normalizedDataset(), s.Domain, store, entry); err != nil {
				return err
			}
		}
	case SegmentDatasetKVLatest:
		for _, entry := range s.Entries {
			if err := restoreLatestEntryToStore(s.normalizedDataset(), s.Domain, store, entry); err != nil {
				return err
			}
		}
	case SegmentDatasetKVGeneration:
		for _, entry := range s.Entries {
			if err := restoreLatestEntryToStore(s.normalizedDataset(), s.Domain, store, entry); err != nil {
				return err
			}
		}
	case SegmentDatasetCode:
		for _, entry := range s.Entries {
			if err := restoreLatestEntryToStore(s.normalizedDataset(), s.Domain, store, entry); err != nil {
				return err
			}
		}
	case SegmentDatasetCommitmentRoot, SegmentDatasetCommitmentCheckpoint, SegmentDatasetCommitmentHead, SegmentDatasetExecutionCheckpoint:
		for _, entry := range s.Entries {
			if err := restoreLatestEntryToStore(s.normalizedDataset(), s.Domain, store, entry); err != nil {
				return err
			}
		}
	default:
		return fmt.Errorf("snapshots: unknown latest dataset %q", s.Dataset)
	}
	return nil
}

func restoreLatestEntryToStore(dataset SegmentDataset, domain kvdomains.KVDomain, store latestHotStore, entry LatestEntry) error {
	if store == nil {
		return errors.New("snapshots: nil latest hot store")
	}
	if err := validateLatestEntry(dataset, entry); err != nil {
		return err
	}
	switch dataset {
	case SegmentDatasetAccountLatest:
		owner, err := decodeAccountSnapshotKey(entry.Key)
		if err != nil {
			return err
		}
		return store.WriteAccountLatest(owner, entry.Value)
	case SegmentDatasetKVLatest:
		owner, generation, logicalKey, err := decodeKVLatestSnapshotKey(entry.Key)
		if err != nil {
			return err
		}
		return store.WriteKVLatest(owner, generation, domain, logicalKey, entry.Value)
	case SegmentDatasetKVGeneration:
		owner, err := decodeAccountSnapshotKey(entry.Key)
		if err != nil {
			return err
		}
		generation, err := rawdb.DecodeStateKVGenerationValue(entry.Value)
		if err != nil {
			return err
		}
		return store.WriteKVGeneration(owner, generation)
	case SegmentDatasetCode:
		hash, err := decodeCodeSnapshotKey(entry.Key)
		if err != nil {
			return err
		}
		return store.WriteCode(hash, entry.Value)
	case SegmentDatasetExecutionCheckpoint:
		writer, ok := store.(interface{ WriteExecutionCheckpoint([]byte) error })
		if !ok {
			return errors.New("snapshots: missing execution checkpoint restore capability")
		}
		return writer.WriteExecutionCheckpoint(entry.Value)
	case SegmentDatasetCommitmentHead:
		writer, ok := store.(interface{ WriteCommitmentHead([]byte) error })
		if !ok {
			return errors.New("snapshots: missing HEAD restore capability")
		}
		return writer.WriteCommitmentHead(entry.Value)
	case SegmentDatasetCommitmentRoot, SegmentDatasetCommitmentCheckpoint:
		return store.WriteCommitmentDomain(entry.Key, entry.Value)
	default:
		return fmt.Errorf("snapshots: unknown latest dataset %q", dataset)
	}
}

func (s *LatestSegment) normalizedDataset() SegmentDataset {
	if s.Dataset == "" {
		return SegmentDatasetKVLatest
	}
	return s.Dataset
}

func normalizeLatestEntries(entries []LatestEntry) []LatestEntry {
	out := make([]LatestEntry, len(entries))
	for i, entry := range entries {
		out[i] = LatestEntry{
			Key:   append([]byte(nil), entry.Key...),
			Value: append([]byte(nil), entry.Value...),
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i].Key, out[j].Key) < 0
	})
	return out
}

func validateLatestEntry(dataset SegmentDataset, entry LatestEntry) error {
	switch dataset {
	case SegmentDatasetAccountLatest:
		if _, err := decodeAccountSnapshotKey(entry.Key); err != nil {
			return err
		}
	case SegmentDatasetKVLatest:
		if _, _, _, err := decodeKVLatestSnapshotKey(entry.Key); err != nil {
			return err
		}
	case SegmentDatasetKVGeneration:
		if _, err := decodeAccountSnapshotKey(entry.Key); err != nil {
			return err
		}
		if _, err := rawdb.DecodeStateKVGenerationValue(entry.Value); err != nil {
			return err
		}
	case SegmentDatasetCode:
		hash, err := decodeCodeSnapshotKey(entry.Key)
		if err != nil {
			return err
		}
		if len(entry.Value) == 0 {
			return fmt.Errorf("snapshots: code segment has empty bytecode for %x", hash)
		}
		if common.Keccak256(entry.Value) != hash {
			return fmt.Errorf("snapshots: code segment hash mismatch for %x", hash)
		}
	case SegmentDatasetExecutionCheckpoint:
		if !bytes.Equal(entry.Key, rawdb.CycleRewardPendingKey()) {
			return errors.New("snapshots: invalid execution checkpoint key")
		}
		if _, err := decodeExecutionCheckpoint(entry.Value); err != nil {
			return err
		}
	case SegmentDatasetCommitmentHead:
		if !rawdb.IsStateCommitmentHeadKey(entry.Key) {
			return errors.New("snapshots: invalid HEAD snapshot key")
		}
		if _, err := rawdb.DecodeStateCommitmentHead(entry.Value); err != nil {
			return err
		}
	case SegmentDatasetCommitmentRoot:
		if !rawdb.IsLatestDomainCommitmentRootLogicalKey(entry.Key) {
			return fmt.Errorf("snapshots: commitment root segment has key %q", entry.Key)
		}
		if len(entry.Value) != common.HashLength {
			return fmt.Errorf("snapshots: commitment root length %d", len(entry.Value))
		}
	case SegmentDatasetCommitmentCheckpoint:
		if !rawdb.IsStateCommitmentCheckpointLogicalKey(entry.Key) && !rawdb.IsLatestStateCommitmentCheckpointLogicalKey(entry.Key) {
			return fmt.Errorf("snapshots: commitment checkpoint segment has key %q", entry.Key)
		}
		if len(entry.Value) == 0 {
			return errors.New("snapshots: commitment checkpoint has empty value")
		}
		if _, err := rawdb.DecodeStateCommitmentCheckpointValue(entry.Value); err != nil {
			return fmt.Errorf("snapshots: decode commitment checkpoint %q: %w", entry.Key, err)
		}
	default:
		return fmt.Errorf("snapshots: unknown latest dataset %q", dataset)
	}
	return nil
}

func decodeAccountSnapshotKey(key []byte) (common.Address, error) {
	if len(key) != common.AccountIDLength {
		return common.Address{}, fmt.Errorf("snapshots: account key length %d", len(key))
	}
	var id common.AccountID
	copy(id[:], key)
	return id.Address(common.AddressPrefixMainnet), nil
}

func decodeCodeSnapshotKey(key []byte) (common.Hash, error) {
	if len(key) != common.HashLength {
		return common.Hash{}, fmt.Errorf("snapshots: code key length %d", len(key))
	}
	return common.BytesToHash(key), nil
}

func decodeKVLatestSnapshotKey(key []byte) (common.Address, uint64, []byte, error) {
	if len(key) < common.AccountIDLength+8 {
		return common.Address{}, 0, nil, fmt.Errorf("snapshots: kv latest key length %d", len(key))
	}
	owner, err := decodeAccountSnapshotKey(key[:common.AccountIDLength])
	if err != nil {
		return common.Address{}, 0, nil, err
	}
	generation := binary.BigEndian.Uint64(key[common.AccountIDLength : common.AccountIDLength+8])
	return owner, generation, append([]byte(nil), key[common.AccountIDLength+8:]...), nil
}
