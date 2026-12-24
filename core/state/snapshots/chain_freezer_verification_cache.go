package snapshots

import (
	"bytes"
	"context"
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

	"github.com/ethereum/go-ethereum/metrics"
)

const (
	chainFreezerVerificationCacheVersion    = 2
	chainFreezerVerificationCacheFile       = ".chain-freezer-verification-v2.json"
	maxChainFreezerVerificationCacheBytes   = 512 << 20
	maxChainFreezerVerificationCacheEntries = 1_000_000
	chainFreezerVerificationMetricsPrefix   = "state/snapshot/chain_freezer/verification/"
	maxEventLogCompanionHashWorkers         = 4
	maxPrunedEventVerificationRecords       = 65_536
)

var (
	chainFreezerVerificationCacheByteLimit int64 = maxChainFreezerVerificationCacheBytes
	chainFreezerEventPersistDeferThreshold       = 1024
	chainFreezerEventPersistInterval             = 5 * time.Minute
	errEventLogPrewarmSkipped                    = errors.New("snapshots: event-log prewarm skipped")
)

type chainFreezerFileIdentity struct {
	size        int64
	modUnixNano int64
}

type chainFreezerVerificationKey struct {
	freezer      SegmentRef
	index        SegmentRef
	accessor     SegmentRef
	hasAccessor  bool
	freezerFile  chainFreezerFileIdentity
	indexFile    chainFreezerFileIdentity
	accessorFile chainFreezerFileIdentity
}

// chainFreezerVerificationRecord deliberately omits timestamps. A durable
// proof may replace semantic replay only after every exact content-addressed
// object has been re-hashed following restart.
type chainFreezerVerificationRecord struct {
	Freezer     SegmentRef `json:"freezer"`
	Index       SegmentRef `json:"index"`
	Accessor    SegmentRef `json:"accessor,omitempty"`
	HasAccessor bool       `json:"hasAccessor,omitempty"`
}

// eventLogVerificationRecord binds one event-log lookup sidecar to the exact
// ordered source segments from which its address/topic postings were proven.
type eventLogVerificationRecord struct {
	Index       SegmentRef   `json:"index"`
	Events      []SegmentRef `json:"events"`
	IdentityKey string       `json:"identity,omitempty"`
}

type eventLogVerificationKey struct {
	recordKey   string
	identityKey string
}

type eventLogVerificationFlight struct {
	done chan struct{}
	key  eventLogVerificationKey
	err  error
}

type chainFreezerVerificationDisk struct {
	Version      uint32                           `json:"version"`
	Entries      []chainFreezerVerificationRecord `json:"entries"`
	EventEntries []eventLogVerificationRecord     `json:"eventEntries,omitempty"`
}

type ChainFreezerVerificationCacheStats struct {
	MemoryHits           uint64
	PersistentHits       uint64
	FullVerified         uint64
	Entries              uint64
	LoadErrors           uint64
	EventMemoryHits      uint64
	EventPersistentHits  uint64
	EventFullVerified    uint64
	EventEntries         uint64
	EventPersistErrors   uint64
	TrustedRecorded      uint64
	EventTrustedRecorded uint64
}

type chainFreezerVerificationRoute uint8

const (
	chainFreezerVerificationFull chainFreezerVerificationRoute = iota + 1
	chainFreezerVerificationMemory
	chainFreezerVerificationPersistent
)

type chainFreezerVerificationMetrics struct {
	memoryHits           *metrics.Gauge
	persistentHits       *metrics.Gauge
	fullVerified         *metrics.Gauge
	entries              *metrics.Gauge
	loadErrors           *metrics.Gauge
	eventMemoryHits      *metrics.Gauge
	eventPersistentHits  *metrics.Gauge
	eventFullVerified    *metrics.Gauge
	eventEntries         *metrics.Gauge
	eventPersistErrors   *metrics.Gauge
	trustedRecorded      *metrics.Gauge
	eventTrustedRecorded *metrics.Gauge
}

// ChainFreezerVerificationCache reuses semantic proofs for exact immutable
// freezer/index/accessor triples and event-log/index companion sets. A
// same-process memory hit requires unchanged strong OS file fingerprints
// (device, inode, size, mode, mtime, and ctime), failing closed when ctime is
// unavailable. A restart hit re-hashes every object before it may replace the
// complete protobuf/lookup replay.
type ChainFreezerVerificationCache struct {
	mu                 sync.Mutex
	dir                string
	verified           map[chainFreezerVerificationKey][]verifiedSnapshotFileFingerprint
	persistent         map[chainFreezerVerificationRecord]struct{}
	eventVerified      map[eventLogVerificationKey][]verifiedSnapshotFileFingerprint
	eventPersistent    map[string]eventLogVerificationRecord
	eventFlights       map[eventLogVerificationKey]*eventLogVerificationFlight
	prunedEventRecords map[string]uint64
	prunedEventOrder   []prunedEventRecordEntry
	prunedEventSeq     uint64
	dirty              bool
	dirtyFlag          atomic.Bool
	lastPersist        time.Time
	eventPersistWarned bool
	loadErr            error
	reportMetrics      bool
	stats              ChainFreezerVerificationCacheStats
	metrics            chainFreezerVerificationMetrics
}

type prunedEventRecordEntry struct {
	recordKey string
	seq       uint64
}

func (c *ChainFreezerVerificationCache) setDirtyLocked(dirty bool) {
	c.dirty = dirty
	c.dirtyFlag.Store(dirty)
}

func (c *ChainFreezerVerificationCache) markEventRecordPrunedLocked(recordKey string) {
	if recordKey == "" {
		return
	}
	if c.prunedEventRecords == nil {
		c.prunedEventRecords = make(map[string]uint64)
	}
	if _, exists := c.prunedEventRecords[recordKey]; exists {
		return
	}
	c.prunedEventSeq++
	seq := c.prunedEventSeq
	for len(c.prunedEventOrder) >= maxPrunedEventVerificationRecords {
		evict := c.prunedEventOrder[0]
		c.prunedEventOrder = c.prunedEventOrder[1:]
		if cur, ok := c.prunedEventRecords[evict.recordKey]; ok && cur == evict.seq {
			delete(c.prunedEventRecords, evict.recordKey)
		}
	}
	c.prunedEventOrder = append(c.prunedEventOrder, prunedEventRecordEntry{recordKey: recordKey, seq: seq})
	c.prunedEventRecords[recordKey] = seq
}

func newEmptyChainFreezerVerificationCache(dir string, reportMetrics bool) *ChainFreezerVerificationCache {
	c := &ChainFreezerVerificationCache{
		dir:             strings.TrimSpace(dir),
		verified:        make(map[chainFreezerVerificationKey][]verifiedSnapshotFileFingerprint),
		persistent:      make(map[chainFreezerVerificationRecord]struct{}),
		eventVerified:   make(map[eventLogVerificationKey][]verifiedSnapshotFileFingerprint),
		eventPersistent: make(map[string]eventLogVerificationRecord),
		eventFlights:    make(map[eventLogVerificationKey]*eventLogVerificationFlight),
		reportMetrics:   reportMetrics,
	}
	if reportMetrics {
		c.metrics = chainFreezerVerificationMetrics{
			memoryHits:           metrics.GetOrRegisterGauge(chainFreezerVerificationMetricsPrefix+"memory_hits", nil),
			persistentHits:       metrics.GetOrRegisterGauge(chainFreezerVerificationMetricsPrefix+"persistent_hits", nil),
			fullVerified:         metrics.GetOrRegisterGauge(chainFreezerVerificationMetricsPrefix+"full", nil),
			entries:              metrics.GetOrRegisterGauge(chainFreezerVerificationMetricsPrefix+"cache_entries", nil),
			loadErrors:           metrics.GetOrRegisterGauge(chainFreezerVerificationMetricsPrefix+"load_errors", nil),
			eventMemoryHits:      metrics.GetOrRegisterGauge(chainFreezerVerificationMetricsPrefix+"event_log/memory_hits", nil),
			eventPersistentHits:  metrics.GetOrRegisterGauge(chainFreezerVerificationMetricsPrefix+"event_log/persistent_hits", nil),
			eventFullVerified:    metrics.GetOrRegisterGauge(chainFreezerVerificationMetricsPrefix+"event_log/full", nil),
			eventEntries:         metrics.GetOrRegisterGauge(chainFreezerVerificationMetricsPrefix+"event_log/cache_entries", nil),
			eventPersistErrors:   metrics.GetOrRegisterGauge(chainFreezerVerificationMetricsPrefix+"event_log/persist_errors", nil),
			trustedRecorded:      metrics.GetOrRegisterGauge(chainFreezerVerificationMetricsPrefix+"trusted_recorded", nil),
			eventTrustedRecorded: metrics.GetOrRegisterGauge(chainFreezerVerificationMetricsPrefix+"event_log/trusted_recorded", nil),
		}
	}
	return c
}

func newChainFreezerVerificationCache(dir string, reportMetrics bool) *ChainFreezerVerificationCache {
	c := newEmptyChainFreezerVerificationCache(dir, reportMetrics)
	if c.dir != "" {
		if c.loadErr = c.load(); c.loadErr != nil {
			// The cache is advisory. A malformed or partial file falls back to
			// exhaustive verification and is replaced only after a complete pass.
			c.persistent = make(map[chainFreezerVerificationRecord]struct{})
			c.eventPersistent = make(map[string]eventLogVerificationRecord)
			c.setDirtyLocked(true)
			c.stats.LoadErrors++
		} else if len(c.eventPersistent) > chainFreezerEventPersistDeferThreshold {
			c.lastPersist = time.Now()
		}
	}
	c.updateMetricsLocked()
	return c
}

func NewChainFreezerVerificationCache(dir string) *ChainFreezerVerificationCache {
	return newChainFreezerVerificationCache(dir, true)
}

func newDetachedChainFreezerVerificationCache(dir string) *ChainFreezerVerificationCache {
	return newChainFreezerVerificationCache(dir, false)
}

// forPinnedView returns c directly when it is a healthy cache for the same
// absolute snapshot directory. Pinned read views share the parent manager's
// thread-safe verification cache (including singleflight flights and
// strong-fingerprint memory proofs) instead of cloning persistent proof maps
// on every RPC or re-hashing cold event-log companions from disk on every
// pinned Ancient V2 receipt hydration. Standalone callers (nil parent,
// different dir, or failed parent) retain independent disk-load fallback
// without clobbering process-global metrics.
func (c *ChainFreezerVerificationCache) forPinnedView(dir string) *ChainFreezerVerificationCache {
	if c == nil {
		return newDetachedChainFreezerVerificationCache(dir)
	}
	c.mu.Lock()
	canShare := c.loadErr == nil && c.dir == strings.TrimSpace(dir) && filepath.IsAbs(c.dir)
	c.mu.Unlock()
	if canShare {
		return c
	}
	return newDetachedChainFreezerVerificationCache(dir)
}

// snapshotPersistent avoids parsing the same advisory sidecar for detached
// snapshots that intentionally omit memory hits and verification flights.
// Detached snapshots never publish to process-global metrics gauges.
func (c *ChainFreezerVerificationCache) snapshotPersistent(dir string) *ChainFreezerVerificationCache {
	if c == nil {
		return newDetachedChainFreezerVerificationCache(dir)
	}
	c.mu.Lock()
	if c.loadErr != nil || c.dir != strings.TrimSpace(dir) || !filepath.IsAbs(c.dir) {
		c.mu.Unlock()
		return newDetachedChainFreezerVerificationCache(dir)
	}
	snapshot := newEmptyChainFreezerVerificationCache(dir, false)
	snapshot.persistent = make(map[chainFreezerVerificationRecord]struct{}, len(c.persistent))
	snapshot.eventPersistent = make(map[string]eventLogVerificationRecord, len(c.eventPersistent))
	for record := range c.persistent {
		snapshot.persistent[record] = struct{}{}
	}
	for key, record := range c.eventPersistent {
		record.Events = append([]SegmentRef(nil), record.Events...)
		snapshot.eventPersistent[key] = record
	}
	c.mu.Unlock()
	return snapshot
}

func (c *ChainFreezerVerificationCache) LoadError() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.loadErr
}

func (c *ChainFreezerVerificationCache) Stats() ChainFreezerVerificationCacheStats {
	if c == nil {
		return ChainFreezerVerificationCacheStats{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	stats := c.stats
	stats.Entries = uint64(len(c.persistent))
	stats.EventEntries = uint64(len(c.eventPersistent))
	return stats
}

func (c *ChainFreezerVerificationCache) verify(dir string, freezerRef, indexRef, accessorRef SegmentRef, hasAccessor bool) (chainFreezerVerificationKey, chainFreezerVerificationRoute, error) {
	if c == nil {
		if err := verifyChainFreezerSnapshotCompanionsSinglePass(dir, freezerRef, indexRef, accessorRef, hasAccessor); err != nil {
			return chainFreezerVerificationKey{}, 0, err
		}
		return chainFreezerVerificationKey{}, chainFreezerVerificationFull, nil
	}
	record := normalizeChainFreezerVerificationRecord(chainFreezerVerificationRecord{
		Freezer:     freezerRef,
		Index:       indexRef,
		Accessor:    accessorRef,
		HasAccessor: hasAccessor,
	})
	if err := validateChainFreezerVerificationRecord(record); err != nil {
		// Legacy local manifests may omit strong file metadata. Preserve their
		// exhaustive verification behavior, but never persist an identity that
		// cannot be re-authenticated after restart.
		if err := verifyChainFreezerSnapshotCompanionsSinglePass(dir, freezerRef, indexRef, accessorRef, hasAccessor); err != nil {
			return chainFreezerVerificationKey{}, 0, err
		}
		c.mu.Lock()
		c.stats.FullVerified++
		c.mu.Unlock()
		return chainFreezerVerificationKey{}, chainFreezerVerificationFull, nil
	}
	key, curFPs, allStrong, err := chainFreezerVerificationKeyAndFingerprintsFor(dir, freezerRef, indexRef, accessorRef, hasAccessor)
	if err != nil {
		return chainFreezerVerificationKey{}, 0, err
	}

	c.mu.Lock()
	if storedFPs, memoryHit := c.verified[key]; memoryHit {
		if allStrong && eventLogFingerprintsMatch(storedFPs, curFPs) {
			c.stats.MemoryHits++
			if c.reportMetrics {
				c.metrics.memoryHits.Update(coldSnapshotUintGauge(c.stats.MemoryHits))
			}
			c.mu.Unlock()
			return key, chainFreezerVerificationMemory, nil
		}
		delete(c.verified, key)
	}
	c.mu.Unlock()

	record = chainFreezerVerificationRecordFor(key)
	c.mu.Lock()
	_, persistentHit := c.persistent[record]
	c.mu.Unlock()
	if persistentHit {
		if err := verifyChainFreezerCompanionChecksums(dir, freezerRef, indexRef, accessorRef, hasAccessor); err != nil {
			return chainFreezerVerificationKey{}, 0, err
		}
	} else if err := verifyChainFreezerSnapshotCompanionsSinglePass(dir, freezerRef, indexRef, accessorRef, hasAccessor); err != nil {
		return chainFreezerVerificationKey{}, 0, err
	}
	got, gotFPs, gotStrong, err := chainFreezerVerificationKeyAndFingerprintsFor(dir, freezerRef, indexRef, accessorRef, hasAccessor)
	if err != nil {
		return chainFreezerVerificationKey{}, 0, err
	}
	if got != key || (allStrong && (!gotStrong || !eventLogFingerprintsMatch(curFPs, gotFPs))) {
		return chainFreezerVerificationKey{}, 0, fmt.Errorf("snapshots: chain-freezer companion triple %q changed while being verified", freezerRef.Path)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if gotStrong {
		c.verified[key] = gotFPs
	}
	if persistentHit {
		c.stats.PersistentHits++
		c.updateMetricsLocked()
		return key, chainFreezerVerificationPersistent, nil
	}
	if len(c.persistent) >= maxChainFreezerVerificationCacheEntries {
		return chainFreezerVerificationKey{}, 0, fmt.Errorf("snapshots: chain-freezer verification cache entries exceed limit %d", maxChainFreezerVerificationCacheEntries)
	}
	c.persistent[record] = struct{}{}
	c.setDirtyLocked(true)
	c.stats.FullVerified++
	c.updateMetricsLocked()
	return key, chainFreezerVerificationFull, nil
}

// commit persists all newly proven records once after a complete contiguous
// prefix. Batching avoids one JSON rewrite and directory fsync per segment on
// the first run over a large mainnet manifest.
func (c *ChainFreezerVerificationCache) commit(active map[chainFreezerVerificationKey]struct{}) error {
	if c == nil {
		return nil
	}
	activeRecords := make(map[chainFreezerVerificationRecord]struct{}, len(active))
	for key := range active {
		activeRecords[chainFreezerVerificationRecordFor(key)] = struct{}{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for key := range c.verified {
		if _, ok := active[key]; !ok {
			delete(c.verified, key)
		}
	}
	for record := range c.persistent {
		if _, ok := activeRecords[record]; !ok {
			delete(c.persistent, record)
			c.setDirtyLocked(true)
		}
	}
	if !c.dirty {
		c.updateMetricsLocked()
		return nil
	}
	if err := c.persistLocked(); err != nil {
		return err
	}
	c.setDirtyLocked(false)
	c.updateMetricsLocked()
	return nil
}

func (c *ChainFreezerVerificationCache) verifyEventLogIndex(dir string, indexRef SegmentRef, eventRefs []SegmentRef) (resultKey eventLogVerificationKey, resultRoute chainFreezerVerificationRoute, resultErr error) {
	return c.verifyEventLogIndexContext(context.Background(), dir, indexRef, eventRefs)
}

func (c *ChainFreezerVerificationCache) verifyEventLogIndexForView(dir string, indexRef SegmentRef, eventRefs []SegmentRef, pinned bool) (resultKey eventLogVerificationKey, resultRoute chainFreezerVerificationRoute, resultErr error) {
	return c.verifyEventLogIndexContextWithOpts(context.Background(), dir, indexRef, eventRefs, pinned)
}

func (c *ChainFreezerVerificationCache) verifyEventLogIndexContext(ctx context.Context, dir string, indexRef SegmentRef, eventRefs []SegmentRef) (resultKey eventLogVerificationKey, resultRoute chainFreezerVerificationRoute, resultErr error) {
	return c.verifyEventLogIndexContextWithOpts(ctx, dir, indexRef, eventRefs, false)
}

func (c *ChainFreezerVerificationCache) verifyEventLogIndexContextWithOpts(ctx context.Context, dir string, indexRef SegmentRef, eventRefs []SegmentRef, skipPrunedAdmit bool) (resultKey eventLogVerificationKey, resultRoute chainFreezerVerificationRoute, resultErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return eventLogVerificationKey{}, 0, err
	}
	if c == nil {
		if err := verifyEventLogIndexSegmentAgainstEventLogs(dir, indexRef, eventRefs); err != nil {
			return eventLogVerificationKey{}, 0, err
		}
		return eventLogVerificationKey{}, chainFreezerVerificationFull, nil
	}
	record, err := eventLogVerificationRecordFor(indexRef, eventRefs)
	if err != nil {
		return eventLogVerificationKey{}, 0, err
	}
	if err := validateEventLogVerificationRecord(record); err != nil {
		// As with chain-freezer triples, legacy refs without strong metadata
		// remain fully verified but are intentionally not persisted.
		if err := verifyEventLogIndexSegmentAgainstEventLogs(dir, indexRef, eventRefs); err != nil {
			return eventLogVerificationKey{}, 0, err
		}
		c.mu.Lock()
		c.stats.EventFullVerified++
		c.updateMetricsLocked()
		c.mu.Unlock()
		return eventLogVerificationKey{}, chainFreezerVerificationFull, nil
	}
	key, curFPs, allStrong, err := eventLogVerificationKeyAndFingerprintsFor(dir, record)
	if err != nil {
		return eventLogVerificationKey{}, 0, err
	}

	var flight *eventLogVerificationFlight
	for {
		if err := ctx.Err(); err != nil {
			return eventLogVerificationKey{}, 0, err
		}
		c.mu.Lock()
		if skipPrunedAdmit {
			if _, pruned := c.prunedEventRecords[key.recordKey]; pruned {
				c.mu.Unlock()
				if err := verifyEventLogIndexSegmentAgainstEventLogs(dir, indexRef, eventRefs); err != nil {
					return eventLogVerificationKey{}, 0, err
				}
				return key, chainFreezerVerificationFull, nil
			}
		}
		if storedFPs, memoryHit := c.eventVerified[key]; memoryHit {
			if allStrong && eventLogFingerprintsMatch(storedFPs, curFPs) {
				c.stats.EventMemoryHits++
				if c.reportMetrics {
					c.metrics.eventMemoryHits.Update(coldSnapshotUintGauge(c.stats.EventMemoryHits))
				}
				c.mu.Unlock()
				return key, chainFreezerVerificationMemory, nil
			}
			delete(c.eventVerified, key)
		}
		if c.eventFlights == nil {
			c.eventFlights = make(map[eventLogVerificationKey]*eventLogVerificationFlight)
		}
		if existing := c.eventFlights[key]; existing != nil {
			c.mu.Unlock()
			select {
			case <-ctx.Done():
				return eventLogVerificationKey{}, 0, ctx.Err()
			case <-existing.done:
			}
			if existing.err == nil {
				latestKey, latestFPs, latestStrong, fpErr := eventLogVerificationKeyAndFingerprintsFor(dir, record)
				if fpErr == nil && latestKey == existing.key && latestStrong {
					c.mu.Lock()
					storedFPs, ok := c.eventVerified[existing.key]
					if ok && eventLogFingerprintsMatch(storedFPs, latestFPs) {
						c.stats.EventMemoryHits++
						if c.reportMetrics {
							c.metrics.eventMemoryHits.Update(coldSnapshotUintGauge(c.stats.EventMemoryHits))
						}
						c.mu.Unlock()
						return existing.key, chainFreezerVerificationMemory, nil
					}
					c.mu.Unlock()
				}
				// Re-verify if strong identity is unavailable or changed since flight completed.
				key, curFPs, allStrong, err = eventLogVerificationKeyAndFingerprintsFor(dir, record)
				if err != nil {
					return eventLogVerificationKey{}, 0, err
				}
				continue
			}
			// If a peer flight (for example background prewarm on shutdown or
			// retirement) was cancelled/skipped while our caller's context is
			// still live, retry cleanly so a background task never poisons a live RPC.
			if ctx.Err() == nil && (errors.Is(existing.err, context.Canceled) || errors.Is(existing.err, context.DeadlineExceeded) || errors.Is(existing.err, errEventLogPrewarmSkipped)) {
				key, curFPs, allStrong, err = eventLogVerificationKeyAndFingerprintsFor(dir, record)
				if err != nil {
					return eventLogVerificationKey{}, 0, err
				}
				continue
			}
			return eventLogVerificationKey{}, 0, existing.err
		}
		flight = &eventLogVerificationFlight{done: make(chan struct{})}
		c.eventFlights[key] = flight
		c.mu.Unlock()
		break
	}
	defer func() {
		c.mu.Lock()
		flight.key, flight.err = resultKey, resultErr
		delete(c.eventFlights, key)
		close(flight.done)
		c.mu.Unlock()
	}()

	c.mu.Lock()
	_, persistentHit := c.eventPersistent[key.recordKey]
	c.mu.Unlock()
	if persistentHit {
		// A persistent proof avoids rebuilding and semantically comparing the
		// routing index, but it cannot replace content authentication after a
		// restart. Size+mtime is only an optimization identity: disk corruption
		// can preserve both, and V3 block/transaction dictionaries are read
		// directly rather than protected by frame CRCs. Re-hash every companion
		// before admitting the proof into this process's memory cache.
		if err := verifyEventLogCompanionChecksumsContext(ctx, dir, record); err != nil {
			return eventLogVerificationKey{}, 0, err
		}
	} else if err := verifyEventLogIndexSegmentAgainstEventLogs(dir, indexRef, eventRefs); err != nil {
		return eventLogVerificationKey{}, 0, err
	}
	if err := ctx.Err(); err != nil {
		return eventLogVerificationKey{}, 0, err
	}
	got, gotFPs, gotStrong, err := eventLogVerificationKeyAndFingerprintsFor(dir, record)
	if err != nil {
		return eventLogVerificationKey{}, 0, err
	}
	if got != key || (allStrong && (!gotStrong || !eventLogFingerprintsMatch(curFPs, gotFPs))) {
		return eventLogVerificationKey{}, 0, fmt.Errorf("snapshots: event-log companion set %q changed while being verified", indexRef.Path)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return eventLogVerificationKey{}, 0, err
	}
	if skipPrunedAdmit {
		if _, pruned := c.prunedEventRecords[key.recordKey]; pruned {
			// Companion set was retired by compaction/reconciliation while this
			// pinned read was in flight: allow the pinned read to succeed
			// without repopulating retired entries into the live cache.
			return key, chainFreezerVerificationFull, nil
		}
	} else {
		delete(c.prunedEventRecords, key.recordKey)
	}
	if gotStrong {
		c.eventVerified[key] = gotFPs
	}
	record.IdentityKey = key.identityKey
	if persistentHit {
		if curPersistent, stillPersistent := c.eventPersistent[key.recordKey]; stillPersistent && curPersistent.IdentityKey != record.IdentityKey {
			c.eventPersistent[key.recordKey] = record
			c.setDirtyLocked(true)
		}
		c.stats.EventPersistentHits++
		c.updateMetricsLocked()
		return key, chainFreezerVerificationPersistent, nil
	}
	if len(c.eventPersistent) >= maxChainFreezerVerificationCacheEntries {
		return eventLogVerificationKey{}, 0, fmt.Errorf("snapshots: event-log verification cache entries exceed limit %d", maxChainFreezerVerificationCacheEntries)
	}
	c.eventPersistent[key.recordKey] = record
	c.setDirtyLocked(true)
	c.stats.EventFullVerified++
	c.updateMetricsLocked()
	return key, chainFreezerVerificationFull, nil
}

// prewarmEventLogIndexContext performs gentle, page-cache-friendly SHA-256
// content authentication for a companion set that already has a persistent
// semantic proof, admitting it into the in-memory verified set so subsequent
// eth_getLogs RPCs avoid first-touch hashing latency. It skips already-verified
// entries, entries without a persistent proof, and entries currently in flight.
func (c *ChainFreezerVerificationCache) prewarmEventLogIndexContext(ctx context.Context, dir string, indexRef SegmentRef, eventRefs []SegmentRef) (bytesHashed uint64, verified bool, resultErr error) {
	if c == nil {
		return 0, false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	record, err := eventLogVerificationRecordFor(indexRef, eventRefs)
	if err != nil {
		return 0, false, err
	}
	if err := validateEventLogVerificationRecord(record); err != nil {
		return 0, false, nil
	}
	key, curFPs, allStrong, err := eventLogVerificationKeyAndFingerprintsFor(dir, record)
	if err != nil {
		return 0, false, err
	}
	if !allStrong {
		// Without OS change-time/inode fingerprints we never cache in-memory
		// proofs, so prewarming would do redundant I/O with no cache benefit.
		return 0, false, nil
	}

	c.mu.Lock()
	if storedFPs, memoryHit := c.eventVerified[key]; memoryHit && eventLogFingerprintsMatch(storedFPs, curFPs) {
		c.mu.Unlock()
		return 0, false, nil
	}
	if _, persistentHit := c.eventPersistent[key.recordKey]; !persistentHit {
		c.mu.Unlock()
		return 0, false, nil
	}
	if c.eventFlights == nil {
		c.eventFlights = make(map[eventLogVerificationKey]*eventLogVerificationFlight)
	}
	if c.eventFlights[key] != nil {
		c.mu.Unlock()
		return 0, false, nil
	}
	flight := &eventLogVerificationFlight{done: make(chan struct{})}
	c.eventFlights[key] = flight
	c.mu.Unlock()

	var (
		resultKey eventLogVerificationKey
		flightErr error
	)
	defer func() {
		if flightErr == nil && resultErr != nil {
			flightErr = resultErr
		}
		if flightErr == nil && resultKey == (eventLogVerificationKey{}) {
			flightErr = errEventLogPrewarmSkipped
		}
		c.mu.Lock()
		flight.key, flight.err = resultKey, flightErr
		delete(c.eventFlights, key)
		close(flight.done)
		c.mu.Unlock()
	}()

	totalBytes := record.Index.Size
	for _, ref := range record.Events {
		totalBytes += ref.Size
	}

	if err := verifyEventLogCompanionChecksumsContextWithOpts(ctx, dir, record, true, 1); err != nil {
		return totalBytes, false, err
	}
	if err := ctx.Err(); err != nil {
		return totalBytes, false, err
	}
	got, gotFPs, gotStrong, err := eventLogVerificationKeyAndFingerprintsFor(dir, record)
	if err != nil {
		return totalBytes, false, err
	}
	if got != key || !gotStrong || !eventLogFingerprintsMatch(curFPs, gotFPs) {
		return totalBytes, false, fmt.Errorf("snapshots: event-log companion set %q changed while being verified", indexRef.Path)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return totalBytes, false, err
	}
	curPersistent, stillPersistent := c.eventPersistent[key.recordKey]
	if !stillPersistent {
		flightErr = errEventLogPrewarmSkipped
		return totalBytes, false, nil
	}
	c.eventVerified[key] = gotFPs
	record.IdentityKey = key.identityKey
	if curPersistent.IdentityKey != record.IdentityKey {
		c.eventPersistent[key.recordKey] = record
		c.setDirtyLocked(true)
	}
	c.stats.EventPersistentHits++
	c.updateMetricsLocked()
	resultKey = key
	return totalBytes, true, nil
}

func (c *ChainFreezerVerificationCache) commitEventLogs(active map[eventLogVerificationKey]struct{}) error {
	if c == nil {
		return nil
	}
	activeRecords := make(map[string]struct{}, len(active))
	for key := range active {
		activeRecords[key.recordKey] = struct{}{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for key := range c.eventVerified {
		if _, ok := active[key]; !ok {
			delete(c.eventVerified, key)
		}
	}
	for recordKey := range c.eventPersistent {
		if _, ok := activeRecords[recordKey]; !ok {
			delete(c.eventPersistent, recordKey)
			c.markEventRecordPrunedLocked(recordKey)
			c.setDirtyLocked(true)
		}
	}
	if !c.dirty {
		c.updateMetricsLocked()
		return nil
	}
	if err := c.persistLocked(); err != nil {
		return err
	}
	c.setDirtyLocked(false)
	c.updateMetricsLocked()
	return nil
}

func (c *ChainFreezerVerificationCache) recordTrustedChain(dir string, freezerRef, indexRef, accessorRef SegmentRef, hasAccessor bool) error {
	if c == nil {
		return nil
	}
	key, fps, allStrong, err := chainFreezerVerificationKeyAndFingerprintsFor(dir, freezerRef, indexRef, accessorRef, hasAccessor)
	if err != nil {
		return err
	}
	record := chainFreezerVerificationRecordFor(key)
	c.mu.Lock()
	defer c.mu.Unlock()
	if allStrong {
		c.verified[key] = fps
	}
	wasDirty := c.dirty
	inserted := false
	if _, ok := c.persistent[record]; !ok {
		if len(c.persistent) >= maxChainFreezerVerificationCacheEntries {
			return fmt.Errorf("snapshots: chain-freezer verification cache entries exceed limit %d", maxChainFreezerVerificationCacheEntries)
		}
		c.persistent[record] = struct{}{}
		c.setDirtyLocked(true)
		inserted = true
	}
	if err := c.persistPendingLocked(); err != nil {
		if inserted {
			delete(c.persistent, record)
			c.setDirtyLocked(wasDirty)
		}
		return err
	}
	c.stats.TrustedRecorded++
	c.updateMetricsLocked()
	return nil
}

func (c *ChainFreezerVerificationCache) recordTrustedEventLogs(dir string, indexRef SegmentRef, eventRefs []SegmentRef) error {
	if c == nil {
		return nil
	}
	record, err := eventLogVerificationRecordFor(indexRef, eventRefs)
	if err != nil {
		return err
	}
	key, fps, allStrong, err := eventLogVerificationKeyAndFingerprintsFor(dir, record)
	if err != nil {
		return err
	}
	now := time.Now()
	var warnErr error
	c.mu.Lock()
	delete(c.prunedEventRecords, key.recordKey)
	record.IdentityKey = key.identityKey
	if allStrong {
		c.eventVerified[key] = fps
	}
	c.stats.EventTrustedRecorded++
	previous, hadPrevious := c.eventPersistent[key.recordKey]
	wasDirty := c.dirty
	if !hadPrevious && len(c.eventPersistent) >= maxChainFreezerVerificationCacheEntries {
		warnErr = fmt.Errorf("snapshots: event-log verification cache entries exceed limit %d", maxChainFreezerVerificationCacheEntries)
	} else {
		if !hadPrevious || previous.IdentityKey != record.IdentityKey {
			c.eventPersistent[key.recordKey] = record
			c.setDirtyLocked(true)
		}
		if !c.shouldDeferEventPersistLocked(now) {
			if persistErr := c.persistPendingLocked(); persistErr != nil {
				if hadPrevious {
					c.eventPersistent[key.recordKey] = previous
				} else {
					delete(c.eventPersistent, key.recordKey)
				}
				c.setDirtyLocked(wasDirty)
				warnErr = persistErr
			}
		}
	}
	shouldWarn := false
	if warnErr != nil {
		c.stats.EventPersistErrors++
		shouldWarn = !c.eventPersistWarned
		c.eventPersistWarned = true
	} else if !c.dirty {
		c.eventPersistWarned = false
	}
	c.updateMetricsLocked()
	c.mu.Unlock()
	if shouldWarn {
		coldSnapshotLog.Warn("Could not persist advisory event-log verification cache", "err", warnErr)
	}
	return nil
}

// pruneEventLogIndexRecords drops retired event-log-index entries replaced by
// compaction so in-memory and persistent verification caches shrink smoothly.
func (c *ChainFreezerVerificationCache) pruneEventLogIndexRecords(replaced []SegmentRef) {
	if c == nil || len(replaced) == 0 {
		return
	}
	paths := make(map[string]struct{}, len(replaced))
	for _, ref := range replaced {
		if ref.Path != "" {
			paths[ref.Path] = struct{}{}
		}
	}
	if len(paths) == 0 {
		return
	}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	prunedKeys := make(map[string]struct{})
	for recordKey, record := range c.eventPersistent {
		if _, ok := paths[record.Index.Path]; ok {
			prunedKeys[recordKey] = struct{}{}
			delete(c.eventPersistent, recordKey)
			c.markEventRecordPrunedLocked(recordKey)
			c.setDirtyLocked(true)
		}
	}
	if len(prunedKeys) > 0 {
		for key := range c.eventVerified {
			if _, ok := prunedKeys[key.recordKey]; ok {
				delete(c.eventVerified, key)
			}
		}
	}
	if c.dirty && !c.shouldDeferEventPersistLocked(now) {
		_ = c.persistPendingLocked()
	}
	c.updateMetricsLocked()
}

func (c *ChainFreezerVerificationCache) shouldDeferEventPersistLocked(now time.Time) bool {
	if c.dir == "" || len(c.eventPersistent) <= chainFreezerEventPersistDeferThreshold {
		return false
	}
	if c.lastPersist.IsZero() {
		return false
	}
	return now.Sub(c.lastPersist) < chainFreezerEventPersistInterval
}

func (c *ChainFreezerVerificationCache) Flush() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.persistPendingLocked()
}

func (c *ChainFreezerVerificationCache) persistPendingLocked() error {
	if c.dirty {
		if err := c.persistLocked(); err != nil {
			return err
		}
		c.setDirtyLocked(false)
	}
	c.updateMetricsLocked()
	return nil
}

// persistPending records newly completed semantic proofs without pruning
// unrelated cache entries. Query planning verifies only the companion sets
// touched by one request, so commitEventLogs (which replaces the complete
// active set) would be too destructive here.
func (c *ChainFreezerVerificationCache) persistPending() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.persistPendingLocked()
}

// persistPendingAdvisory keeps a completed in-memory proof usable even when
// the optional cache file cannot be refreshed. Snapshot correctness never
// depends on this file, so disk-full, read-only, or transient fsync failures
// must not turn an otherwise valid JSON-RPC query into an error.
func (c *ChainFreezerVerificationCache) persistPendingAdvisory() {
	if c == nil || !c.dirtyFlag.Load() {
		return
	}
	c.mu.Lock()
	if !c.dirty {
		c.mu.Unlock()
		return
	}
	now := time.Now()
	if c.shouldDeferEventPersistLocked(now) {
		c.updateMetricsLocked()
		c.mu.Unlock()
		return
	}
	err := c.persistPendingLocked()
	shouldWarn := false
	if err != nil {
		c.stats.EventPersistErrors++
		shouldWarn = !c.eventPersistWarned
		c.eventPersistWarned = true
		c.updateMetricsLocked()
	} else {
		c.eventPersistWarned = false
	}
	c.mu.Unlock()
	if shouldWarn {
		coldSnapshotLog.Warn("Could not persist advisory event-log verification cache", "err", err)
	}
}

func (c *ChainFreezerVerificationCache) load() error {
	path := filepath.Join(c.dir, chainFreezerVerificationCacheFile)
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Size() < 0 || info.Size() > chainFreezerVerificationCacheByteLimit {
		return fmt.Errorf("snapshots: chain-freezer verification cache size %d exceeds limit %d", info.Size(), chainFreezerVerificationCacheByteLimit)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var disk chainFreezerVerificationDisk
	if err := decoder.Decode(&disk); err != nil {
		return fmt.Errorf("snapshots: decode chain-freezer verification cache: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("snapshots: chain-freezer verification cache has trailing JSON")
	}
	if disk.Version != chainFreezerVerificationCacheVersion {
		return fmt.Errorf("snapshots: unsupported chain-freezer verification cache version %d", disk.Version)
	}
	if len(disk.Entries) > maxChainFreezerVerificationCacheEntries {
		return fmt.Errorf("snapshots: chain-freezer verification cache entries %d exceeds limit %d", len(disk.Entries), maxChainFreezerVerificationCacheEntries)
	}
	for _, record := range disk.Entries {
		record = normalizeChainFreezerVerificationRecord(record)
		if err := validateChainFreezerVerificationRecord(record); err != nil {
			return fmt.Errorf("snapshots: invalid chain-freezer verification cache entry: %w", err)
		}
		c.persistent[record] = struct{}{}
	}
	if len(disk.EventEntries) > maxChainFreezerVerificationCacheEntries {
		return fmt.Errorf("snapshots: event-log verification cache entries %d exceeds limit %d", len(disk.EventEntries), maxChainFreezerVerificationCacheEntries)
	}
	for _, record := range disk.EventEntries {
		record = normalizeEventLogVerificationRecord(record)
		if err := validateEventLogVerificationRecord(record); err != nil {
			return fmt.Errorf("snapshots: invalid event-log verification cache entry: %w", err)
		}
		key, err := eventLogVerificationRecordKey(record)
		if err != nil {
			return err
		}
		c.eventPersistent[key] = record
	}
	return nil
}

func (c *ChainFreezerVerificationCache) persistLocked() error {
	if c.dir == "" {
		return nil
	}
	entries := make([]chainFreezerVerificationRecord, 0, len(c.persistent))
	for record := range c.persistent {
		entries = append(entries, record)
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Freezer.Path != entries[j].Freezer.Path {
			return entries[i].Freezer.Path < entries[j].Freezer.Path
		}
		if entries[i].Index.Path != entries[j].Index.Path {
			return entries[i].Index.Path < entries[j].Index.Path
		}
		return entries[i].Accessor.Path < entries[j].Accessor.Path
	})
	eventEntries := make([]eventLogVerificationRecord, 0, len(c.eventPersistent))
	for _, record := range c.eventPersistent {
		eventEntries = append(eventEntries, record)
	}
	sort.Slice(eventEntries, func(i, j int) bool {
		return eventEntries[i].Index.Path < eventEntries[j].Index.Path
	})
	data, err := json.Marshal(chainFreezerVerificationDisk{
		Version:      chainFreezerVerificationCacheVersion,
		Entries:      entries,
		EventEntries: eventEntries,
	})
	if err != nil {
		return err
	}
	if int64(len(data)) > chainFreezerVerificationCacheByteLimit {
		return fmt.Errorf("snapshots: encoded chain-freezer verification cache size %d exceeds limit %d", len(data), chainFreezerVerificationCacheByteLimit)
	}
	if err := os.MkdirAll(c.dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(c.dir, ".chain-freezer-verification-*.tmp")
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
	if err := os.Rename(tmpName, filepath.Join(c.dir, chainFreezerVerificationCacheFile)); err != nil {
		return err
	}
	if err := syncSnapshotDir(c.dir); err != nil {
		return err
	}
	c.lastPersist = time.Now()
	return nil
}

func (c *ChainFreezerVerificationCache) updateMetricsLocked() {
	if c == nil || !c.reportMetrics {
		return
	}
	c.metrics.memoryHits.Update(coldSnapshotUintGauge(c.stats.MemoryHits))
	c.metrics.persistentHits.Update(coldSnapshotUintGauge(c.stats.PersistentHits))
	c.metrics.fullVerified.Update(coldSnapshotUintGauge(c.stats.FullVerified))
	c.metrics.entries.Update(coldSnapshotUintGauge(uint64(len(c.persistent))))
	c.metrics.loadErrors.Update(coldSnapshotUintGauge(c.stats.LoadErrors))
	c.metrics.eventMemoryHits.Update(coldSnapshotUintGauge(c.stats.EventMemoryHits))
	c.metrics.eventPersistentHits.Update(coldSnapshotUintGauge(c.stats.EventPersistentHits))
	c.metrics.eventFullVerified.Update(coldSnapshotUintGauge(c.stats.EventFullVerified))
	c.metrics.eventEntries.Update(coldSnapshotUintGauge(uint64(len(c.eventPersistent))))
	c.metrics.eventPersistErrors.Update(coldSnapshotUintGauge(c.stats.EventPersistErrors))
	c.metrics.trustedRecorded.Update(coldSnapshotUintGauge(c.stats.TrustedRecorded))
	c.metrics.eventTrustedRecorded.Update(coldSnapshotUintGauge(c.stats.EventTrustedRecorded))
}

func chainFreezerVerificationRecordFor(key chainFreezerVerificationKey) chainFreezerVerificationRecord {
	return normalizeChainFreezerVerificationRecord(chainFreezerVerificationRecord{
		Freezer:     key.freezer,
		Index:       key.index,
		Accessor:    key.accessor,
		HasAccessor: key.hasAccessor,
	})
}

func normalizeChainFreezerVerificationRecord(record chainFreezerVerificationRecord) chainFreezerVerificationRecord {
	record.Freezer.Checksum = strings.ToLower(strings.TrimSpace(record.Freezer.Checksum))
	record.Index.Checksum = strings.ToLower(strings.TrimSpace(record.Index.Checksum))
	record.Accessor.Checksum = strings.ToLower(strings.TrimSpace(record.Accessor.Checksum))
	return record
}

func validateChainFreezerVerificationRecord(record chainFreezerVerificationRecord) error {
	refs := []struct {
		name string
		ref  SegmentRef
		kind SegmentKind
	}{
		{name: "freezer", ref: record.Freezer, kind: SegmentChainFreezer},
		{name: "index", ref: record.Index, kind: SegmentChainIndex},
	}
	if record.HasAccessor {
		refs = append(refs, struct {
			name string
			ref  SegmentRef
			kind SegmentKind
		}{name: "accessor", ref: record.Accessor, kind: SegmentChainFreezerAccessor})
	} else if record.Accessor != (SegmentRef{}) {
		return errors.New("accessor ref is set while hasAccessor is false")
	}
	for _, item := range refs {
		if err := validateSegmentRef(item.ref); err != nil {
			return fmt.Errorf("%s: %w", item.name, err)
		}
		if item.ref.Kind != item.kind || item.ref.NormalizedDataset() != SegmentDatasetChainFreezer {
			return fmt.Errorf("%s %q is %s/%s", item.name, item.ref.Path, item.ref.NormalizedDataset(), item.ref.Kind)
		}
		if item.ref.FromTxNum != record.Freezer.FromTxNum || item.ref.ToTxNum != record.Freezer.ToTxNum || item.ref.Domain != record.Freezer.Domain {
			return fmt.Errorf("%s %q does not match freezer range/domain", item.name, item.ref.Path)
		}
		if item.ref.Size == 0 {
			return fmt.Errorf("%s %q has no size", item.name, item.ref.Path)
		}
		if _, err := latestBinaryChecksumBytes(item.ref.Checksum); err != nil {
			return fmt.Errorf("%s %q has invalid checksum: %w", item.name, item.ref.Path, err)
		}
	}
	return nil
}

func chainFreezerVerificationKeyFor(dir string, freezerRef, indexRef, accessorRef SegmentRef, hasAccessor bool) (chainFreezerVerificationKey, error) {
	key, _, _, err := chainFreezerVerificationKeyAndFingerprintsFor(dir, freezerRef, indexRef, accessorRef, hasAccessor)
	return key, err
}

func chainFreezerVerificationKeyAndFingerprintsFor(dir string, freezerRef, indexRef, accessorRef SegmentRef, hasAccessor bool) (chainFreezerVerificationKey, []verifiedSnapshotFileFingerprint, bool, error) {
	record := normalizeChainFreezerVerificationRecord(chainFreezerVerificationRecord{
		Freezer:     freezerRef,
		Index:       indexRef,
		Accessor:    accessorRef,
		HasAccessor: hasAccessor,
	})
	if err := validateChainFreezerVerificationRecord(record); err != nil {
		return chainFreezerVerificationKey{}, nil, false, err
	}
	key := chainFreezerVerificationKey{
		freezer:     record.Freezer,
		index:       record.Index,
		accessor:    record.Accessor,
		hasAccessor: record.HasAccessor,
	}
	fps := make([]verifiedSnapshotFileFingerprint, 0, 3)
	allStrong := true
	var (
		fp  verifiedSnapshotFileFingerprint
		err error
	)
	if key.freezerFile, fp, err = chainFreezerVerificationFileIdentity(dir, key.freezer); err != nil {
		return chainFreezerVerificationKey{}, nil, false, err
	}
	if !fp.hasChangeTime {
		allStrong = false
	}
	fps = append(fps, fp)
	if key.indexFile, fp, err = chainFreezerVerificationFileIdentity(dir, key.index); err != nil {
		return chainFreezerVerificationKey{}, nil, false, err
	}
	if !fp.hasChangeTime {
		allStrong = false
	}
	fps = append(fps, fp)
	if hasAccessor {
		if key.accessorFile, fp, err = chainFreezerVerificationFileIdentity(dir, key.accessor); err != nil {
			return chainFreezerVerificationKey{}, nil, false, err
		}
		if !fp.hasChangeTime {
			allStrong = false
		}
		fps = append(fps, fp)
	}
	return key, fps, allStrong, nil
}

func chainFreezerVerificationFileIdentity(dir string, ref SegmentRef) (chainFreezerFileIdentity, verifiedSnapshotFileFingerprint, error) {
	info, err := os.Lstat(filepath.Join(dir, ref.Path))
	if err != nil {
		return chainFreezerFileIdentity{}, verifiedSnapshotFileFingerprint{}, err
	}
	if !info.Mode().IsRegular() {
		return chainFreezerFileIdentity{}, verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: segment %q is not a regular file", ref.Path)
	}
	if uint64(info.Size()) != ref.Size {
		return chainFreezerFileIdentity{}, verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: segment %q size %d, want %d", ref.Path, info.Size(), ref.Size)
	}
	return chainFreezerFileIdentity{size: info.Size(), modUnixNano: info.ModTime().UnixNano()}, snapshotFileFingerprint(info), nil
}

func verifyChainFreezerCompanionChecksums(dir string, freezerRef, indexRef, accessorRef SegmentRef, hasAccessor bool) error {
	for _, ref := range []SegmentRef{freezerRef, indexRef} {
		if err := checkSegmentFileMetadata(dir, ref, true); err != nil {
			return err
		}
	}
	if hasAccessor {
		return checkSegmentFileMetadata(dir, accessorRef, true)
	}
	return nil
}

func eventLogVerificationRecordFor(indexRef SegmentRef, eventRefs []SegmentRef) (eventLogVerificationRecord, error) {
	sortedRefs := append([]SegmentRef(nil), eventRefs...)
	sortSegments(sortedRefs)
	if !eventLogRangeCoveredByRefs(sortedRefs, indexRef.FromTxNum, indexRef.ToTxNum) {
		return eventLogVerificationRecord{}, fmt.Errorf("snapshots: event-log-index segment %q has no continuous event-log coverage for block range [%d,%d]",
			indexRef.Path, indexRef.FromTxNum, indexRef.ToTxNum)
	}
	record := eventLogVerificationRecord{Index: indexRef}
	for _, ref := range sortedRefs {
		if ref.ToTxNum < indexRef.FromTxNum || ref.FromTxNum > indexRef.ToTxNum {
			continue
		}
		if ref.FromTxNum < indexRef.FromTxNum || ref.ToTxNum > indexRef.ToTxNum {
			return eventLogVerificationRecord{}, fmt.Errorf("snapshots: event-log segment %q range [%d,%d] crosses event-log-index %q range [%d,%d]",
				ref.Path, ref.FromTxNum, ref.ToTxNum, indexRef.Path, indexRef.FromTxNum, indexRef.ToTxNum)
		}
		record.Events = append(record.Events, ref)
	}
	return normalizeEventLogVerificationRecord(record), nil
}

func normalizeEventLogVerificationRecord(record eventLogVerificationRecord) eventLogVerificationRecord {
	record.Index.Checksum = strings.ToLower(strings.TrimSpace(record.Index.Checksum))
	record.IdentityKey = strings.TrimSpace(record.IdentityKey)
	record.Events = append([]SegmentRef(nil), record.Events...)
	for i := range record.Events {
		record.Events[i].Checksum = strings.ToLower(strings.TrimSpace(record.Events[i].Checksum))
	}
	sortSegments(record.Events)
	return record
}

func validateEventLogVerificationRecord(record eventLogVerificationRecord) error {
	if err := validateEventLogIndexRef(record.Index); err != nil {
		return err
	}
	if record.Index.Size == 0 {
		return fmt.Errorf("event-log index %q has no size", record.Index.Path)
	}
	if _, err := latestBinaryChecksumBytes(record.Index.Checksum); err != nil {
		return fmt.Errorf("event-log index %q has invalid checksum: %w", record.Index.Path, err)
	}
	if len(record.Events) == 0 {
		return fmt.Errorf("event-log index %q has no source segments", record.Index.Path)
	}
	for _, ref := range record.Events {
		if err := validateEventLogRef(ref); err != nil {
			return err
		}
		if ref.FromTxNum < record.Index.FromTxNum || ref.ToTxNum > record.Index.ToTxNum {
			return fmt.Errorf("event-log segment %q lies outside index %q", ref.Path, record.Index.Path)
		}
		if ref.Size == 0 {
			return fmt.Errorf("event-log segment %q has no size", ref.Path)
		}
		if _, err := latestBinaryChecksumBytes(ref.Checksum); err != nil {
			return fmt.Errorf("event-log segment %q has invalid checksum: %w", ref.Path, err)
		}
	}
	if !eventLogRangeCoveredByRefs(record.Events, record.Index.FromTxNum, record.Index.ToTxNum) {
		return fmt.Errorf("event-log index %q source coverage is incomplete", record.Index.Path)
	}
	if len(record.IdentityKey) > 1<<20 {
		return fmt.Errorf("event-log index %q identity is too large", record.Index.Path)
	}
	return nil
}

func eventLogVerificationRecordKey(record eventLogVerificationRecord) (string, error) {
	record = normalizeEventLogVerificationRecord(record)
	// File identity selects the fast restart path but is not part of the
	// semantic companion-set key.
	record.IdentityKey = ""
	data, err := json.Marshal(record)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func eventLogVerificationKeyFor(dir string, record eventLogVerificationRecord) (eventLogVerificationKey, error) {
	key, _, _, err := eventLogVerificationKeyAndFingerprintsFor(dir, record)
	return key, err
}

func eventLogVerificationKeyAndFingerprintsFor(dir string, record eventLogVerificationRecord) (eventLogVerificationKey, []verifiedSnapshotFileFingerprint, bool, error) {
	record = normalizeEventLogVerificationRecord(record)
	if err := validateEventLogVerificationRecord(record); err != nil {
		return eventLogVerificationKey{}, nil, false, err
	}
	recordKey, err := eventLogVerificationRecordKey(record)
	if err != nil {
		return eventLogVerificationKey{}, nil, false, err
	}
	var identity strings.Builder
	refs := make([]SegmentRef, 0, len(record.Events)+1)
	refs = append(refs, record.Index)
	refs = append(refs, record.Events...)
	fps := make([]verifiedSnapshotFileFingerprint, 0, len(refs))
	allStrong := true
	for _, ref := range refs {
		info, err := os.Lstat(filepath.Join(dir, ref.Path))
		if err != nil {
			return eventLogVerificationKey{}, nil, false, err
		}
		if !info.Mode().IsRegular() {
			return eventLogVerificationKey{}, nil, false, fmt.Errorf("snapshots: segment %q is not a regular file", ref.Path)
		}
		if uint64(info.Size()) != ref.Size {
			return eventLogVerificationKey{}, nil, false, fmt.Errorf("snapshots: segment %q size %d, want %d", ref.Path, info.Size(), ref.Size)
		}
		fp := snapshotFileFingerprint(info)
		if !fp.hasChangeTime {
			allStrong = false
		}
		fps = append(fps, fp)
		_, _ = fmt.Fprintf(&identity, "%d:%d;", info.Size(), info.ModTime().UnixNano())
	}
	return eventLogVerificationKey{recordKey: recordKey, identityKey: identity.String()}, fps, allStrong, nil
}

func eventLogFingerprintsMatch(a, b []verifiedSnapshotFileFingerprint) bool {
	if len(a) == 0 || len(a) != len(b) {
		return false
	}
	for i := range a {
		if !a[i].same(b[i]) {
			return false
		}
	}
	return true
}

func verifyEventLogCompanionChecksums(dir string, record eventLogVerificationRecord) error {
	return verifyEventLogCompanionChecksumsContext(context.Background(), dir, record)
}

func verifyEventLogCompanionChecksumsContext(ctx context.Context, dir string, record eventLogVerificationRecord) error {
	return verifyEventLogCompanionChecksumsContextWithOpts(ctx, dir, record, false, maxEventLogCompanionHashWorkers)
}

func verifyEventLogCompanionChecksumsContextWithOpts(ctx context.Context, dir string, record eventLogVerificationRecord, dropPageCache bool, maxWorkers int) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	refs := make([]SegmentRef, 0, 1+len(record.Events))
	refs = append(refs, record.Index)
	refs = append(refs, record.Events...)
	if maxWorkers <= 1 || len(refs) <= 1 {
		for _, ref := range refs {
			if err := checkSegmentFileMetadataContextWithOpts(ctx, dir, ref, true, dropPageCache); err != nil {
				return err
			}
		}
		return nil
	}
	workers := min(maxWorkers, len(refs))
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan SegmentRef, len(refs))
	for _, ref := range refs {
		jobs <- ref
	}
	close(jobs)

	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ref := range jobs {
				if workCtx.Err() != nil {
					return
				}
				if err := checkSegmentFileMetadataContextWithOpts(workCtx, dir, ref, true, dropPageCache); err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

// verifyEventLogIndexReauthenticatedContext verifies one event-log-index and
// its covering event-log source segments for a destructive retired-file gate.
// Cached memory or persistent proofs avoid redundant zstd/protobuf decoding,
// while still re-hashing every companion file from disk immediately before
// allowing retired fallback files to be removed.
func (c *ChainFreezerVerificationCache) verifyEventLogIndexReauthenticatedContext(ctx context.Context, dir string, indexRef SegmentRef, eventRefs []SegmentRef) (chainFreezerVerificationRoute, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if c == nil {
		if err := verifyEventLogIndexSegmentAgainstEventLogs(dir, indexRef, eventRefs); err != nil {
			return 0, err
		}
		return chainFreezerVerificationFull, nil
	}
	record, err := eventLogVerificationRecordFor(indexRef, eventRefs)
	if err != nil {
		return 0, err
	}
	if err := validateEventLogVerificationRecord(record); err != nil {
		if err := verifyEventLogIndexSegmentAgainstEventLogs(dir, indexRef, eventRefs); err != nil {
			return 0, err
		}
		c.mu.Lock()
		c.stats.EventFullVerified++
		c.updateMetricsLocked()
		c.mu.Unlock()
		return chainFreezerVerificationFull, nil
	}
	key, curFPs, allStrong, err := eventLogVerificationKeyAndFingerprintsFor(dir, record)
	if err != nil {
		return 0, err
	}

	c.mu.Lock()
	storedFPs, ok := c.eventVerified[key]
	memoryHit := ok && allStrong && eventLogFingerprintsMatch(storedFPs, curFPs)
	_, persistentHit := c.eventPersistent[key.recordKey]
	c.mu.Unlock()

	if memoryHit || persistentHit {
		if err := verifyEventLogCompanionChecksumsContext(ctx, dir, record); err != nil {
			return 0, err
		}
	} else {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if err := verifyEventLogIndexSegmentAgainstEventLogs(dir, indexRef, eventRefs); err != nil {
			return 0, err
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	got, gotFPs, gotStrong, err := eventLogVerificationKeyAndFingerprintsFor(dir, record)
	if err != nil {
		return 0, err
	}
	if got != key || (allStrong && (!gotStrong || !eventLogFingerprintsMatch(curFPs, gotFPs))) {
		return 0, fmt.Errorf("snapshots: event-log companion set %q changed while being verified", indexRef.Path)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if gotStrong {
		c.eventVerified[key] = gotFPs
	}
	record.IdentityKey = key.identityKey
	if memoryHit {
		c.stats.EventMemoryHits++
		c.updateMetricsLocked()
		return chainFreezerVerificationMemory, nil
	}
	if persistentHit {
		if curPersistent, stillPersistent := c.eventPersistent[key.recordKey]; stillPersistent && curPersistent.IdentityKey != record.IdentityKey {
			c.eventPersistent[key.recordKey] = record
			c.setDirtyLocked(true)
		}
		c.stats.EventPersistentHits++
		c.updateMetricsLocked()
		return chainFreezerVerificationPersistent, nil
	}
	if len(c.eventPersistent) >= maxChainFreezerVerificationCacheEntries {
		return 0, fmt.Errorf("snapshots: event-log verification cache entries exceed limit %d", maxChainFreezerVerificationCacheEntries)
	}
	c.eventPersistent[key.recordKey] = record
	c.setDirtyLocked(true)
	c.stats.EventFullVerified++
	c.updateMetricsLocked()
	return chainFreezerVerificationFull, nil
}
