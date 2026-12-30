package state

import (
	"crypto/sha256"
	"encoding/binary"
	"reflect"
	"sync"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/metrics"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
)

const (
	// DefaultStoragePreimageCacheSizeBytes is the default memory budget for the
	// fixed-size 2-way set-associative dedup cache used when opt-in contract
	// storage preimage recording is enabled.
	DefaultStoragePreimageCacheSizeBytes = 32 << 20

	// DisableStoragePreimageCache may be passed in DatabaseConfig.StoragePreimageCacheSizeBytes
	// when RecordStoragePreimages is true to explicitly disable cross-block
	// deduplication while keeping preimage recording active.
	DisableStoragePreimageCache = -1

	storagePreimageCacheEntryBytes  = 32 // 4 * uint64, pointer-free
	storagePreimageCacheWays        = 2
	storagePreimageMaxRetainedCap   = 4096
	storagePreimageMaxBypassedKeys  = 65536
	storagePreimageMaxRetiredCoords = 256
)

var (
	storagePreimageWritesCounter    = metrics.NewRegisteredCounter("state/storage_preimage/writes", nil)
	storagePreimageDedupHitsCounter = metrics.NewRegisteredCounter("state/storage_preimage/dedup_hits", nil)
	storagePreimageBatchesCounter   = metrics.NewRegisteredCounter("state/storage_preimage/batches", nil)
)

// StoragePreimageRecord captures one committed reverse mapping from a physical
// ContractStorage row key (32-byte legacy or 48-byte Proposal 99/102 optimized)
// back to its original 32-byte TVM storage slot key.
type StoragePreimageRecord struct {
	Owner                      tcommon.Address
	Generation                 uint64
	PhysicalKeyLen             uint8
	PhysicalKey                [rawdb.StateStoragePreimageOptimizedKeyLen]byte
	RawSlot                    tcommon.Hash
	terminalDeleteRollbackOnly bool
}

type storagePreimageCacheEntry struct {
	kLo uint64
	kHi uint64
	vLo uint64
	vHi uint64
}

// storagePreimageCache is a pointer-free, fixed-size 2-way set-associative
// deduplication table keyed by a 128-bit SHA-256 digest of (owner, generation,
// physicalKey) and storing a 128-bit SHA-256 digest of rawSlot.
//
// Indexing solely by physical key ensures that if two distinct legacy V0 slots
// collide on the same physical row key and overwrite each other across blocks
// (slotA -> slotB -> slotA), updating the matching key slot in place prevents
// stale fingerprints from falsely deduplicating a revert back to slotA.
type storagePreimageDiskKey struct {
	typ reflect.Type
	ptr uintptr
}

// storagePreimageDiskCoordinator synchronizes preimage cache invalidation,
// delayed-buffer bypass state, and concurrent write ordering across all
// Database wrappers sharing the same underlying ethdb.Database pointer.
//
// Strict lock hierarchy: storagePreimageCoordMu -> coord.mu -> cache.mu.
// No lock is ever held across database I/O.
type storagePreimageDiskCoordinator struct {
	mu             sync.Mutex
	writeSeq       uint64
	inFlightWrites int
	bypassedKeys   map[[2]uint64]struct{}
	bypassAll      bool
	peers          map[*storagePreimageCache]struct{}
}

var (
	storagePreimageCoordMu           sync.Mutex
	storagePreimageCoords            = make(map[storagePreimageDiskKey]*storagePreimageDiskCoordinator)
	storagePreimageRetiredBypassed   []storagePreimageDiskKey
	storagePreimageRetiredOverflowed bool
	storagePreimageAfterWriteHook    func() // test-only hook invoked after writeStoragePreimageRecords, before recordFlushed
)

func storagePreimageDiskKeyOf(diskdb ethdb.Database) (storagePreimageDiskKey, bool) {
	var store ethdb.KeyValueStore = diskdb
	// Sidecars and instrumentation can wrap one physical store repeatedly.
	// Bound the walk so a broken self-referential wrapper cannot hang startup.
	for depth := 0; store != nil && depth < 64; depth++ {
		v := reflect.ValueOf(store)
		if v.Kind() == reflect.Ptr && v.IsNil() {
			break
		}
		switch wrapped := store.(type) {
		case *rawdb.ChainDB:
			store = wrapped.KeyValueStore
		case interface{ Unwrap() ethdb.KeyValueStore }:
			store = wrapped.Unwrap()
		default:
			if v.Kind() != reflect.Ptr {
				return storagePreimageDiskKey{}, false
			}
			return storagePreimageDiskKey{typ: v.Type(), ptr: v.Pointer()}, true
		}
	}
	return storagePreimageDiskKey{}, false
}

func removeRetiredPreimageDiskKeyLocked(key storagePreimageDiskKey) {
	for i, k := range storagePreimageRetiredBypassed {
		if k == key {
			storagePreimageRetiredBypassed = append(storagePreimageRetiredBypassed[:i], storagePreimageRetiredBypassed[i+1:]...)
			return
		}
	}
}

func (coord *storagePreimageDiskCoordinator) markBypassedLocked(toWrite []pendingStoragePreimageWrite) {
	if len(toWrite) == 0 {
		return
	}
	if coord.bypassAll {
		for peer := range coord.peers {
			peer.evictKeys(toWrite)
		}
		return
	}
	if len(toWrite) > storagePreimageMaxBypassedKeys {
		coord.bypassAll = true
		coord.bypassedKeys = nil
		for peer := range coord.peers {
			peer.clearTable()
		}
		return
	}
	if coord.bypassedKeys == nil {
		coord.bypassedKeys = make(map[[2]uint64]struct{}, len(toWrite))
	}
	overflow := false
	for _, item := range toWrite {
		k := [2]uint64{item.entry.kLo, item.entry.kHi}
		if _, exists := coord.bypassedKeys[k]; exists {
			continue
		}
		if len(coord.bypassedKeys) >= storagePreimageMaxBypassedKeys {
			coord.bypassAll = true
			coord.bypassedKeys = nil
			overflow = true
			break
		}
		coord.bypassedKeys[k] = struct{}{}
	}
	if overflow {
		for peer := range coord.peers {
			peer.clearTable()
		}
		return
	}
	for peer := range coord.peers {
		peer.evictKeys(toWrite)
	}
}

type storagePreimageCache struct {
	mu           sync.Mutex
	table        []storagePreimageCacheEntry
	setMask      uint64
	bypassedKeys map[[2]uint64]struct{} // local fallback only when coord == nil
	bypassAll    bool                   // local fallback only when coord == nil
	closed       bool
	diskKey      storagePreimageDiskKey
	hasDiskKey   bool
	coord        *storagePreimageDiskCoordinator
}

func newStoragePreimageCache(sizeBytes int) *storagePreimageCache {
	return newStoragePreimageCacheForDisk(nil, sizeBytes)
}

func newStoragePreimageCacheForDisk(diskdb ethdb.Database, sizeBytes int) *storagePreimageCache {
	c := &storagePreimageCache{}
	if sizeBytes > 0 {
		const setBytes = storagePreimageCacheWays * storagePreimageCacheEntryBytes
		maxSets := uint64(sizeBytes / setBytes)
		if maxSets == 0 {
			maxSets = 1
		}
		numSets := uint64(1)
		for (numSets << 1) <= maxSets {
			numSets <<= 1
		}
		c.table = make([]storagePreimageCacheEntry, numSets*storagePreimageCacheWays)
		c.setMask = numSets - 1
	}
	if key, ok := storagePreimageDiskKeyOf(diskdb); ok {
		c.diskKey = key
		c.hasDiskKey = true
		storagePreimageCoordMu.Lock()
		coord := storagePreimageCoords[key]
		if coord == nil {
			coord = &storagePreimageDiskCoordinator{
				bypassAll: storagePreimageRetiredOverflowed,
				peers:     make(map[*storagePreimageCache]struct{}),
			}
			storagePreimageCoords[key] = coord
		} else {
			removeRetiredPreimageDiskKeyLocked(key)
		}
		coord.mu.Lock()
		coord.peers[c] = struct{}{}
		coord.mu.Unlock()
		storagePreimageCoordMu.Unlock()
		c.coord = coord
	}
	return c
}

// Invalidate every wrapper of the same physical store. Advancing writeSeq
// also prevents pre-reset writes from repopulating the cleared tables.
func (c *storagePreimageCache) reset() {
	if c == nil {
		return
	}
	if coord := c.coord; coord != nil {
		coord.mu.Lock()
		defer coord.mu.Unlock()
		coord.writeSeq++
		coord.bypassedKeys = nil
		coord.bypassAll = false
		for peer := range coord.peers {
			peer.clearTable()
		}
		return
	}
	c.mu.Lock()
	clear(c.table)
	c.bypassedKeys = nil
	c.bypassAll = false
	c.mu.Unlock()
}

func (c *storagePreimageCache) close() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.closed = true
	c.table = nil
	c.setMask = 0
	c.bypassedKeys = nil
	c.bypassAll = false
	c.mu.Unlock()
	if c.hasDiskKey && c.coord != nil {
		storagePreimageCoordMu.Lock()
		c.coord.mu.Lock()
		delete(c.coord.peers, c)
		empty := len(c.coord.peers) == 0 && c.coord.inFlightWrites == 0
		hasBypass := c.coord.bypassAll || len(c.coord.bypassedKeys) > 0
		c.coord.mu.Unlock()
		if empty {
			if !hasBypass {
				if storagePreimageCoords[c.diskKey] == c.coord {
					delete(storagePreimageCoords, c.diskKey)
				}
				removeRetiredPreimageDiskKeyLocked(c.diskKey)
			} else {
				removeRetiredPreimageDiskKeyLocked(c.diskKey)
				storagePreimageRetiredBypassed = append(storagePreimageRetiredBypassed, c.diskKey)
				for len(storagePreimageRetiredBypassed) > storagePreimageMaxRetiredCoords {
					oldKey := storagePreimageRetiredBypassed[0]
					storagePreimageRetiredBypassed = storagePreimageRetiredBypassed[1:]
					if oldCoord := storagePreimageCoords[oldKey]; oldCoord != nil {
						oldCoord.mu.Lock()
						oldEmpty := len(oldCoord.peers) == 0 && oldCoord.inFlightWrites == 0
						oldHasBypass := oldCoord.bypassAll || len(oldCoord.bypassedKeys) > 0
						oldCoord.mu.Unlock()
						if oldEmpty {
							delete(storagePreimageCoords, oldKey)
							if oldHasBypass {
								storagePreimageRetiredOverflowed = true
							}
						}
					}
				}
			}
		}
		storagePreimageCoordMu.Unlock()
	}
}

func (c *storagePreimageCache) clearTable() {
	if c == nil {
		return
	}
	c.mu.Lock()
	if !c.closed && len(c.table) > 0 {
		clear(c.table)
	}
	c.mu.Unlock()
}

func (c *storagePreimageCache) markBypassed(toWrite []pendingStoragePreimageWrite) {
	if c == nil || len(toWrite) == 0 {
		return
	}
	if c.coord != nil {
		c.coord.mu.Lock()
		c.evictKeys(toWrite)
		c.coord.markBypassedLocked(toWrite)
		c.coord.mu.Unlock()
		return
	}
	c.markBypassedLocal(toWrite)
}

func (c *storagePreimageCache) markBypassedLocal(toWrite []pendingStoragePreimageWrite) {
	if c == nil || len(toWrite) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || len(c.table) == 0 || c.bypassAll {
		return
	}
	// Strictly cap allocation and bypass-set size before allocating the map.
	if len(toWrite) > storagePreimageMaxBypassedKeys {
		c.bypassAll = true
		c.bypassedKeys = nil
		clear(c.table)
		return
	}
	if c.bypassedKeys == nil {
		c.bypassedKeys = make(map[[2]uint64]struct{}, len(toWrite))
	}
	for _, item := range toWrite {
		c.evictKeyLocked(item.entry.kLo, item.entry.kHi)
		k := [2]uint64{item.entry.kLo, item.entry.kHi}
		if _, exists := c.bypassedKeys[k]; exists {
			continue
		}
		if len(c.bypassedKeys) >= storagePreimageMaxBypassedKeys {
			c.bypassAll = true
			c.bypassedKeys = nil
			clear(c.table)
			return
		}
		c.bypassedKeys[k] = struct{}{}
	}
}

// storagePreimageDigestHook is an optional test-only instrumentation callback
// (nil in production) used to independently count physical-key vs raw-slot
// SHA-256 digest evaluations.
var storagePreimageDigestHook func(isVal bool)

func computeStoragePreimageKeyDigest(rec *StoragePreimageRecord) (uint64, uint64) {
	if storagePreimageDigestHook != nil {
		storagePreimageDigestHook(false)
	}
	var keyBuf [tcommon.AccountIDLength + 8 + 1 + rawdb.StateStoragePreimageOptimizedKeyLen]byte
	id := rec.Owner.AccountID()
	copy(keyBuf[:tcommon.AccountIDLength], id[:])
	off := tcommon.AccountIDLength
	binary.BigEndian.PutUint64(keyBuf[off:off+8], rec.Generation)
	off += 8
	keyBuf[off] = rec.PhysicalKeyLen
	off++
	copy(keyBuf[off:off+int(rec.PhysicalKeyLen)], rec.PhysicalKey[:rec.PhysicalKeyLen])
	off += int(rec.PhysicalKeyLen)

	keyDigest := sha256.Sum256(keyBuf[:off])
	kLo := binary.LittleEndian.Uint64(keyDigest[0:8])
	kHi := binary.LittleEndian.Uint64(keyDigest[8:16])
	if kLo == 0 && kHi == 0 {
		// Reserve (0, 0) as the empty-slot sentinel.
		kLo = 1
	}
	return kLo, kHi
}

func computeStoragePreimageValDigest(rec *StoragePreimageRecord) (uint64, uint64) {
	if storagePreimageDigestHook != nil {
		storagePreimageDigestHook(true)
	}
	valDigest := sha256.Sum256(rec.RawSlot[:])
	return binary.LittleEndian.Uint64(valDigest[0:8]), binary.LittleEndian.Uint64(valDigest[8:16])
}

func computeStoragePreimageEntry(rec *StoragePreimageRecord) storagePreimageCacheEntry {
	kLo, kHi := computeStoragePreimageKeyDigest(rec)
	vLo, vHi := computeStoragePreimageValDigest(rec)
	return storagePreimageCacheEntry{
		kLo: kLo,
		kHi: kHi,
		vLo: vLo,
		vHi: vHi,
	}
}

func (c *storagePreimageCache) containsLocked(e storagePreimageCacheEntry) bool {
	if len(c.table) == 0 {
		return false
	}
	base := (e.kLo & c.setMask) * storagePreimageCacheWays
	w0 := c.table[base]
	if w0.kLo == e.kLo && w0.kHi == e.kHi {
		return w0.vLo == e.vLo && w0.vHi == e.vHi
	}
	w1 := c.table[base+1]
	if w1.kLo == e.kLo && w1.kHi == e.kHi {
		// Promote on match (2-way LRU).
		c.table[base] = w1
		c.table[base+1] = w0
		return w1.vLo == e.vLo && w1.vHi == e.vHi
	}
	return false
}

func (c *storagePreimageCache) insertLocked(e storagePreimageCacheEntry) {
	if len(c.table) == 0 {
		return
	}
	base := (e.kLo & c.setMask) * storagePreimageCacheWays
	w0 := c.table[base]
	if w0.kLo == e.kLo && w0.kHi == e.kHi {
		c.table[base] = e
		return
	}
	// Either way 1 matched the key (update in place + promote to way 0) or
	// both ways missed (evict way 1, demote way 0, place new entry in way 0).
	c.table[base] = e
	c.table[base+1] = w0
}

func (c *storagePreimageCache) evictKeyLocked(kLo, kHi uint64) {
	if len(c.table) == 0 || (kLo == 0 && kHi == 0) {
		return
	}
	base := (kLo & c.setMask) * storagePreimageCacheWays
	if c.table[base].kLo == kLo && c.table[base].kHi == kHi {
		c.table[base] = c.table[base+1]
		c.table[base+1] = storagePreimageCacheEntry{}
		return
	}
	if c.table[base+1].kLo == kLo && c.table[base+1].kHi == kHi {
		c.table[base+1] = storagePreimageCacheEntry{}
	}
}

type pendingStoragePreimageWrite struct {
	idx   int
	entry storagePreimageCacheEntry
}

func (c *storagePreimageCache) prepareFlush(records []StoragePreimageRecord, checkCache bool) (toWrite []pendingStoragePreimageWrite, dedupHits int, coord *storagePreimageDiskCoordinator, seq uint64) {
	if c == nil || len(records) == 0 {
		return nil, 0, nil, 0
	}

	var candidates []pendingStoragePreimageWrite
	if len(records) == 1 {
		rec := &records[0]
		if !validStoragePreimageRecord(rec) {
			return nil, 0, nil, 0
		}
		var entry storagePreimageCacheEntry
		if checkCache {
			entry = computeStoragePreimageEntry(rec)
		} else {
			entry.kLo, entry.kHi = computeStoragePreimageKeyDigest(rec)
		}
		candidates = []pendingStoragePreimageWrite{{
			idx:   0,
			entry: entry,
		}}
	} else {
		// Coalesce within the block keeping the last writer per physical key.
		// Deduplicate on the physical-key digest first so duplicate staged
		// records skip computing raw-slot SHA-256 digests.
		seen := make(map[[2]uint64]struct{}, len(records))
		candidates = make([]pendingStoragePreimageWrite, 0, len(records))
		for i := len(records) - 1; i >= 0; i-- {
			rec := &records[i]
			if !validStoragePreimageRecord(rec) {
				continue
			}
			kLo, kHi := computeStoragePreimageKeyDigest(rec)
			k := [2]uint64{kLo, kHi}
			if _, dup := seen[k]; dup {
				continue
			}
			seen[k] = struct{}{}
			entry := storagePreimageCacheEntry{kLo: kLo, kHi: kHi}
			if checkCache {
				entry.vLo, entry.vHi = computeStoragePreimageValDigest(rec)
			}
			candidates = append(candidates, pendingStoragePreimageWrite{
				idx:   i,
				entry: entry,
			})
		}
	}
	if len(candidates) == 0 {
		return nil, 0, nil, 0
	}

	// Filtering and reserving the write are one operation. A competing
	// flush must see either our reservation or our completed publication.
	coord = c.lockWriteCoordinator()
	if coord != nil {
		defer coord.mu.Unlock()
		checkCache = checkCache && coord.inFlightWrites == 0 && !coord.bypassAll
		coord.writeSeq++
		coord.inFlightWrites++
		seq = coord.writeSeq
	}
	toWrite = candidates
	if checkCache {
		c.mu.Lock()
		defer c.mu.Unlock()
		bypassed := c.bypassedKeys
		if coord != nil {
			bypassed = coord.bypassedKeys
		}
		if !c.closed && len(c.table) > 0 && !c.bypassAll {
			toWrite = candidates[:0]
			for _, item := range candidates {
				_, skip := bypassed[[2]uint64{item.entry.kLo, item.entry.kHi}]
				if skip || !c.containsLocked(item.entry) {
					toWrite = append(toWrite, item)
				}
			}
		}
	}
	return toWrite, len(records) - len(toWrite), coord, seq
}

type storagePreimageMutationBatchWriter interface {
	ApplyMutationBatch(count, totalKeyBytes, totalValBytes int, next func(i int) (key, value []byte, isDelete bool)) error
}

func writeStoragePreimageRecords(target ethdb.KeyValueWriter, records []StoragePreimageRecord, toWrite []pendingStoragePreimageWrite) error {
	if target == nil || len(toWrite) == 0 {
		return nil
	}
	if bw, ok := target.(storagePreimageMutationBatchWriter); ok {
		var keyBuf [4 + tcommon.AccountIDLength + 8 + rawdb.StateStoragePreimageOptimizedKeyLen]byte
		const fixedPrefixLen = 4 + tcommon.AccountIDLength + 8
		totalKeyBytes := 0
		for _, item := range toWrite {
			totalKeyBytes += fixedPrefixLen + int(records[item.idx].PhysicalKeyLen)
		}
		totalValBytes := len(toWrite) * tcommon.HashLength
		return bw.ApplyMutationBatch(len(toWrite), totalKeyBytes, totalValBytes, func(i int) ([]byte, []byte, bool) {
			rec := &records[toWrite[i].idx]
			k := rawdb.AppendStateStoragePreimageKey(keyBuf[:0], rec.Owner, rec.Generation, rec.PhysicalKey[:rec.PhysicalKeyLen])
			return k, rec.RawSlot[:], false
		})
	}
	if batcher, ok := target.(ethdb.Batcher); ok {
		var keyBuf [4 + tcommon.AccountIDLength + 8 + rawdb.StateStoragePreimageOptimizedKeyLen]byte
		batch := batcher.NewBatch()
		defer batch.Close()
		for _, item := range toWrite {
			rec := &records[item.idx]
			k := rawdb.AppendStateStoragePreimageKey(keyBuf[:0], rec.Owner, rec.Generation, rec.PhysicalKey[:rec.PhysicalKeyLen])
			if err := batch.Put(k, rec.RawSlot[:]); err != nil {
				return err
			}
		}
		return batch.Write()
	}
	var keyBuf [4 + tcommon.AccountIDLength + 8 + rawdb.StateStoragePreimageOptimizedKeyLen]byte
	for _, item := range toWrite {
		rec := &records[item.idx]
		k := rawdb.AppendStateStoragePreimageKey(keyBuf[:0], rec.Owner, rec.Generation, rec.PhysicalKey[:rec.PhysicalKeyLen])
		if err := target.Put(k, rec.RawSlot[:]); err != nil {
			return err
		}
	}
	return nil
}

func (c *storagePreimageCache) evictKeys(toWrite []pendingStoragePreimageWrite) {
	if c == nil || len(toWrite) == 0 {
		return
	}
	c.mu.Lock()
	if !c.closed && len(c.table) > 0 {
		for _, item := range toWrite {
			c.evictKeyLocked(item.entry.kLo, item.entry.kHi)
		}
	}
	c.mu.Unlock()
}

func (c *storagePreimageCache) lockWriteCoordinator() *storagePreimageDiskCoordinator {
	if c == nil || !c.hasDiskKey {
		return nil
	}
	// Resolve the live coordinator dynamically from storagePreimageCoords so a
	// post-close CapturedCommit flush still coordinates with any reopened
	// wrapper sharing the same underlying DiskDB pointer.
	storagePreimageCoordMu.Lock()
	coord := storagePreimageCoords[c.diskKey]
	if coord == nil {
		coord = &storagePreimageDiskCoordinator{
			bypassAll: storagePreimageRetiredOverflowed,
			peers:     make(map[*storagePreimageCache]struct{}),
		}
		storagePreimageCoords[c.diskKey] = coord
	} else {
		removeRetiredPreimageDiskKeyLocked(c.diskKey)
	}
	coord.mu.Lock()
	storagePreimageCoordMu.Unlock()
	return coord
}

func (c *storagePreimageCache) abortWrite(coord *storagePreimageDiskCoordinator, toWrite []pendingStoragePreimageWrite) {
	if c == nil || coord == nil {
		return
	}
	coord.mu.Lock()
	if coord.inFlightWrites > 0 {
		coord.inFlightWrites--
	}
	coord.writeSeq++
	c.evictKeys(toWrite)
	for peer := range coord.peers {
		if peer != c {
			peer.evictKeys(toWrite)
		}
	}
	empty := len(coord.peers) == 0 && coord.inFlightWrites == 0
	coord.mu.Unlock()
	if empty {
		c.cleanupEmptyCoordinator(coord)
	}
}

func (c *storagePreimageCache) cleanupEmptyCoordinator(coord *storagePreimageDiskCoordinator) {
	if c == nil || !c.hasDiskKey || coord == nil {
		return
	}
	storagePreimageCoordMu.Lock()
	coord.mu.Lock()
	empty := len(coord.peers) == 0 && coord.inFlightWrites == 0
	hasBypass := coord.bypassAll || len(coord.bypassedKeys) > 0
	coord.mu.Unlock()
	if empty {
		if !hasBypass {
			if storagePreimageCoords[c.diskKey] == coord {
				delete(storagePreimageCoords, c.diskKey)
			}
			removeRetiredPreimageDiskKeyLocked(c.diskKey)
		} else {
			removeRetiredPreimageDiskKeyLocked(c.diskKey)
			storagePreimageRetiredBypassed = append(storagePreimageRetiredBypassed, c.diskKey)
			for len(storagePreimageRetiredBypassed) > storagePreimageMaxRetiredCoords {
				oldKey := storagePreimageRetiredBypassed[0]
				storagePreimageRetiredBypassed = storagePreimageRetiredBypassed[1:]
				if oldCoord := storagePreimageCoords[oldKey]; oldCoord != nil {
					oldCoord.mu.Lock()
					oldEmpty := len(oldCoord.peers) == 0 && oldCoord.inFlightWrites == 0
					oldHasBypass := oldCoord.bypassAll || len(oldCoord.bypassedKeys) > 0
					oldCoord.mu.Unlock()
					if oldEmpty {
						delete(storagePreimageCoords, oldKey)
						if oldHasBypass {
							storagePreimageRetiredOverflowed = true
						}
					}
				}
			}
		}
	}
	storagePreimageCoordMu.Unlock()
}

func (c *storagePreimageCache) recordFlushed(toWrite []pendingStoragePreimageWrite, dedupHits int, admitCache bool, coord *storagePreimageDiskCoordinator, writeSeq uint64) {
	if c != nil && len(toWrite) > 0 {
		if coord != nil {
			coord.mu.Lock()
			if coord.inFlightWrites > 0 {
				coord.inFlightWrites--
			}
			// If another writer is still in flight, advance writeSeq so that
			// overlapping writer cannot positively admit a potentially stale
			// entry when it finishes after us.
			if coord.inFlightWrites > 0 {
				coord.writeSeq++
			}
			if admitCache {
				// Admit only when no concurrent write overlapped our DB write
				// window; otherwise evict the affected keys across this cache
				// and every active peer so stale values can never poison dedup.
				if coord.writeSeq == writeSeq && coord.inFlightWrites == 0 && !coord.bypassAll {
					c.mu.Lock()
					if !c.closed && len(c.table) > 0 {
						for _, item := range toWrite {
							if coord.bypassedKeys != nil {
								if _, bypassed := coord.bypassedKeys[[2]uint64{item.entry.kLo, item.entry.kHi}]; bypassed {
									continue
								}
							}
							c.insertLocked(item.entry)
						}
					}
					c.mu.Unlock()
					for peer := range coord.peers {
						if peer != c {
							peer.evictKeys(toWrite)
						}
					}
				} else {
					c.evictKeys(toWrite)
					for peer := range coord.peers {
						if peer != c {
							peer.evictKeys(toWrite)
						}
					}
				}
			} else {
				// A buffered/deferred flush may publish a colliding V0 raw slot
				// to canonical DiskDB() at a later time (including across sibling
				// or late-created Database wrappers sharing the same disk pointer).
				c.evictKeys(toWrite)
				coord.markBypassedLocked(toWrite)
			}
			empty := len(coord.peers) == 0 && coord.inFlightWrites == 0
			coord.mu.Unlock()
			if empty {
				c.cleanupEmptyCoordinator(coord)
			}
		} else {
			if admitCache {
				c.mu.Lock()
				if !c.closed && len(c.table) > 0 && !c.bypassAll {
					for _, item := range toWrite {
						if c.bypassedKeys != nil {
							if _, bypassed := c.bypassedKeys[[2]uint64{item.entry.kLo, item.entry.kHi}]; bypassed {
								continue
							}
						}
						c.insertLocked(item.entry)
					}
				}
				c.mu.Unlock()
			} else {
				c.markBypassedLocal(toWrite)
			}
		}
	}
	if len(toWrite) > 0 {
		storagePreimageWritesCounter.Inc(int64(len(toWrite)))
		storagePreimageBatchesCounter.Inc(1)
	}
	if dedupHits > 0 {
		storagePreimageDedupHitsCounter.Inc(int64(dedupHits))
	}
}

func (c *storagePreimageCache) flushRecords(db ethdb.KeyValueWriter, records []StoragePreimageRecord, useCache bool) error {
	if c == nil || db == nil || len(records) == 0 {
		return nil
	}
	toWrite, dedupHits, coord, seq := c.prepareFlush(records, useCache)
	if len(toWrite) == 0 {
		c.abortWrite(coord, nil)
		if dedupHits > 0 {
			storagePreimageDedupHitsCounter.Inc(int64(dedupHits))
		}
		return nil
	}
	writeBegun := true
	defer func() {
		if writeBegun {
			c.abortWrite(coord, toWrite)
		}
	}()
	if err := writeStoragePreimageRecords(db, records, toWrite); err != nil {
		return err
	}
	if storagePreimageAfterWriteHook != nil {
		storagePreimageAfterWriteHook()
	}
	writeBegun = false
	c.recordFlushed(toWrite, dedupHits, useCache, coord, seq)
	return nil
}

func validStoragePreimageRecord(rec *StoragePreimageRecord) bool {
	return rec != nil && (rec.PhysicalKeyLen == rawdb.StateStoragePreimageLegacyKeyLen ||
		rec.PhysicalKeyLen == rawdb.StateStoragePreimageOptimizedKeyLen)
}

type storagePreimageChange struct {
	state   *StateDB
	prevLen int
	count   int
}

func (c *storagePreimageChange) revert(_ map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
	if c.state == nil || c.prevLen < 0 || c.prevLen >= len(c.state.storagePreimages) {
		return
	}
	clear(c.state.storagePreimages[c.prevLen:])
	c.state.storagePreimages = c.state.storagePreimages[:c.prevLen]
}

// RecordStoragePreimagesEnabled reports whether the backing Database was
// configured to persist physical-to-raw contract storage slot preimages.
func (s *StateDB) RecordStoragePreimagesEnabled() bool {
	return s != nil && s.db != nil && s.db.storagePreimages != nil
}

func (s *StateDB) shouldCaptureStoragePreimages() bool {
	if s == nil || s.db == nil || s.db.storagePreimages == nil {
		return false
	}
	if _, isHist := s.accountKVLatestReader.(historicalLatestView); isHist {
		return false
	}
	return true
}

func makeStoragePreimageRecord(addr tcommon.Address, generation uint64, physicalKey []byte, rawSlot tcommon.Hash) (StoragePreimageRecord, bool) {
	if len(physicalKey) != rawdb.StateStoragePreimageLegacyKeyLen && len(physicalKey) != rawdb.StateStoragePreimageOptimizedKeyLen {
		return StoragePreimageRecord{}, false
	}
	rec := StoragePreimageRecord{
		Owner:          addr,
		Generation:     generation,
		PhysicalKeyLen: uint8(len(physicalKey)),
		RawSlot:        rawSlot,
	}
	copy(rec.PhysicalKey[:], physicalKey)
	return rec, true
}

// storagePreimageSlicePool recycles []StoragePreimageRecord buffers handed off
// from StateDB to CapturedCommit on the async deferFold path. A handoff
// primes the next block with preimages to borrow a buffer. If that block
// commits synchronously, resetStoragePreimages returns the loan instead.
// Retained capacity is strictly capped at
// storagePreimageMaxRetainedCap (4096 records * ~120 B ≈ 480 KiB <= 1 MiB).
var storagePreimageSlicePool = sync.Pool{
	New: func() any {
		buf := make([]StoragePreimageRecord, 0, 128)
		return &buf
	},
}

func releaseStoragePreimageSlice(ptr *[]StoragePreimageRecord) {
	if ptr == nil {
		return
	}
	buf := *ptr
	if len(buf) > 0 {
		clear(buf)
	}
	if cap(buf) > storagePreimageMaxRetainedCap {
		*ptr = nil
		return
	}
	*ptr = buf[:0]
	storagePreimageSlicePool.Put(ptr)
}

func (s *StateDB) ensureStoragePreimagePoolBuf() {
	if s.storagePreimages != nil || !s.storagePreimagesPreferPool {
		return
	}
	ptr := storagePreimageSlicePool.Get().(*[]StoragePreimageRecord)
	s.storagePreimagesPreferPool = false
	s.storagePreimages = (*ptr)[:0]
	s.storagePreimagesPoolPtr = ptr
}

// takeDeferredCommitStoragePreimages transfers ownership of the block's
// effective storage preimage records from StateDB to CapturedCommit on the
// async deferFold path without cloning.
//
// Mandatory P0 invariants:
//  1. Must be called strictly AFTER all error returns in commitWithStatsOptions
//     so in-place terminalDeleteRollbackOnly (R15/R16) compaction can never
//     desynchronize preCommitPreimageLen error rollback.
//  2. Detaches s.storagePreimages = nil and s.storagePreimagesPoolPtr = nil
//     strictly BEFORE s.resetJournal() so resetStoragePreimages() never clears
//     the live captured slice.
func (s *StateDB) takeDeferredCommitStoragePreimages() ([]StoragePreimageRecord, *[]StoragePreimageRecord) {
	if s == nil || len(s.storagePreimages) == 0 {
		return nil, nil
	}
	n := 0
	for i := range s.storagePreimages {
		rec := s.storagePreimages[i]
		if rec.terminalDeleteRollbackOnly {
			continue
		}
		if n != i {
			s.storagePreimages[n] = rec
		}
		n++
	}
	if n == 0 {
		return nil, nil
	}
	if n < len(s.storagePreimages) {
		clear(s.storagePreimages[n:])
	}
	full := s.storagePreimages[:n]
	captured := full[:n:n]
	poolPtr := s.storagePreimagesPoolPtr
	if poolPtr != nil {
		*poolPtr = full
	} else if cap(full) <= storagePreimageMaxRetainedCap {
		p := new([]StoragePreimageRecord)
		*p = full
		poolPtr = p
	}
	s.storagePreimages = nil
	s.storagePreimagesPoolPtr = nil
	s.storagePreimagesPreferPool = true
	return captured, poolPtr
}

func (s *StateDB) recordStoragePreimage(addr tcommon.Address, generation uint64, physicalKey []byte, rawSlot tcommon.Hash) {
	rec, ok := makeStoragePreimageRecord(addr, generation, physicalKey, rawSlot)
	if !ok {
		return
	}
	s.ensureStoragePreimagePoolBuf()
	prevLen := len(s.storagePreimages)
	s.storagePreimages = append(s.storagePreimages, rec)
	s.journal.append(s.journal.allocStoragePreimageChange(s, prevLen, 1))
}

func (s *StateDB) recordStoragePreimageForCommit(addr tcommon.Address, generation uint64, physicalKey []byte, rawSlot tcommon.Hash) {
	rec, ok := makeStoragePreimageRecord(addr, generation, physicalKey, rawSlot)
	if !ok {
		return
	}
	s.ensureStoragePreimagePoolBuf()
	s.storagePreimages = append(s.storagePreimages, rec)
}

// RecordContractStoragePreimage appends a journaled physical-to-raw slot
// preimage mapping for addr's current account-KV generation when recording is
// enabled. It is a no-op when disabled or if addr does not exist in state.
func (s *StateDB) RecordContractStoragePreimage(addr tcommon.Address, physicalKey []byte, rawSlot tcommon.Hash) {
	if !s.shouldCaptureStoragePreimages() {
		return
	}
	obj := s.stateObjects[addr]
	if obj == nil {
		obj = s.getStateObject(addr)
	}
	if obj == nil {
		return
	}
	s.recordStoragePreimage(addr, obj.accountKVGeneration, physicalKey, rawSlot)
}

// StoragePreimageCount returns the number of uncommitted storage preimage
// records currently buffered on this StateDB.
func (s *StateDB) StoragePreimageCount() int {
	if s == nil {
		return 0
	}
	return len(s.storagePreimages)
}

// SnapshotStoragePreimagesSince returns an owned copy of uncommitted storage
// preimage records appended at or after mark.
func (s *StateDB) SnapshotStoragePreimagesSince(mark int) []StoragePreimageRecord {
	if s == nil {
		return nil
	}
	if mark < 0 {
		mark = 0
	}
	if mark >= len(s.storagePreimages) {
		return nil
	}
	out := make([]StoragePreimageRecord, len(s.storagePreimages)-mark)
	copy(out, s.storagePreimages[mark:])
	return out
}

// RecordStoragePreimages appends pre-captured storage preimage records (for
// example from a speculative parallel VM worker) onto this StateDB with full
// journal rollback support.
func (s *StateDB) RecordStoragePreimages(records []StoragePreimageRecord) {
	if !s.shouldCaptureStoragePreimages() || len(records) == 0 {
		return
	}
	s.ensureStoragePreimagePoolBuf()
	prevLen := len(s.storagePreimages)
	s.storagePreimages = append(s.storagePreimages, records...)
	s.journal.append(s.journal.allocStoragePreimageChange(s, prevLen, len(records)))
}

func (s *StateDB) resetStoragePreimages() {
	if ptr := s.storagePreimagesPoolPtr; ptr != nil {
		// A borrowed slice that wasn't handed off may have grown on append.
		*ptr = s.storagePreimages
		s.storagePreimages = nil
		s.storagePreimagesPoolPtr = nil
		releaseStoragePreimageSlice(ptr)
		return
	}
	if len(s.storagePreimages) > 0 {
		clear(s.storagePreimages)
	}
	if cap(s.storagePreimages) > storagePreimageMaxRetainedCap {
		s.storagePreimages = nil
	} else {
		s.storagePreimages = s.storagePreimages[:0]
	}
}
