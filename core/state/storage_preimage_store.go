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

	storagePreimageCacheEntryBytes = 32 // 4 * uint64, pointer-free
	storagePreimageCacheWays       = 2
	storagePreimageMaxRetainedCap  = 4096
	storagePreimageMaxBypassedKeys = 65536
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
	Owner          tcommon.Address
	Generation     uint64
	PhysicalKeyLen uint8
	PhysicalKey    [rawdb.StateStoragePreimageOptimizedKeyLen]byte
	RawSlot        tcommon.Hash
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

var (
	storagePreimagePeerMu sync.Mutex
	storagePreimagePeers  = make(map[storagePreimageDiskKey]map[*storagePreimageCache]struct{})
)

func storagePreimageDiskKeyOf(diskdb ethdb.Database) (storagePreimageDiskKey, bool) {
	if diskdb == nil {
		return storagePreimageDiskKey{}, false
	}
	v := reflect.ValueOf(diskdb)
	if v.Kind() != reflect.Ptr || v.IsNil() {
		return storagePreimageDiskKey{}, false
	}
	return storagePreimageDiskKey{typ: v.Type(), ptr: v.Pointer()}, true
}

type storagePreimageCache struct {
	mu           sync.Mutex
	table        []storagePreimageCacheEntry
	setMask      uint64
	bypassedKeys map[[2]uint64]struct{}
	bypassAll    bool
	closed       bool
	diskKey      storagePreimageDiskKey
	hasDiskKey   bool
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
		storagePreimagePeerMu.Lock()
		peers := storagePreimagePeers[key]
		if peers == nil {
			peers = make(map[*storagePreimageCache]struct{})
			storagePreimagePeers[key] = peers
		}
		peers[c] = struct{}{}
		storagePreimagePeerMu.Unlock()
	}
	return c
}

func (c *storagePreimageCache) close() {
	if c == nil {
		return
	}
	if c.hasDiskKey {
		storagePreimagePeerMu.Lock()
		if peers := storagePreimagePeers[c.diskKey]; peers != nil {
			delete(peers, c)
			if len(peers) == 0 {
				delete(storagePreimagePeers, c.diskKey)
			}
		}
		storagePreimagePeerMu.Unlock()
	}
	c.mu.Lock()
	c.closed = true
	c.table = nil
	c.setMask = 0
	c.bypassedKeys = nil
	c.bypassAll = false
	c.mu.Unlock()
}

func (c *storagePreimageCache) markBypassed(toWrite []pendingStoragePreimageWrite) {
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
		hint := len(toWrite)
		if hint > storagePreimageMaxBypassedKeys {
			hint = storagePreimageMaxBypassedKeys
		}
		c.bypassedKeys = make(map[[2]uint64]struct{}, hint)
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

func (c *storagePreimageCache) prepareFlush(records []StoragePreimageRecord, checkCache bool) (toWrite []pendingStoragePreimageWrite, dedupHits int) {
	if c == nil || len(records) == 0 {
		return nil, 0
	}

	var candidates []pendingStoragePreimageWrite
	if len(records) == 1 {
		rec := &records[0]
		if !validStoragePreimageRecord(rec) {
			return nil, 0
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
		return nil, 0
	}

	if checkCache {
		// Filter against the cross-block cache under a single lock acquisition.
		toWrite = candidates[:0]
		c.mu.Lock()
		if !c.closed && len(c.table) > 0 && !c.bypassAll {
			for _, item := range candidates {
				if c.bypassedKeys != nil {
					if _, bypassed := c.bypassedKeys[[2]uint64{item.entry.kLo, item.entry.kHi}]; bypassed {
						toWrite = append(toWrite, item)
						continue
					}
				}
				if !c.containsLocked(item.entry) {
					toWrite = append(toWrite, item)
				}
			}
		} else {
			toWrite = candidates
		}
		c.mu.Unlock()
	} else {
		toWrite = candidates
	}
	dedupHits = len(records) - len(toWrite)
	return toWrite, dedupHits
}

func writeStoragePreimageRecords(target ethdb.KeyValueWriter, records []StoragePreimageRecord, toWrite []pendingStoragePreimageWrite) error {
	if target == nil || len(toWrite) == 0 {
		return nil
	}
	var keyBuf [4 + tcommon.AccountIDLength + 8 + rawdb.StateStoragePreimageOptimizedKeyLen]byte
	if batcher, ok := target.(ethdb.Batcher); ok {
		batch := batcher.NewBatch()
		for _, item := range toWrite {
			rec := &records[item.idx]
			k := rawdb.AppendStateStoragePreimageKey(keyBuf[:0], rec.Owner, rec.Generation, rec.PhysicalKey[:rec.PhysicalKeyLen])
			if err := batch.Put(k, rec.RawSlot[:]); err != nil {
				return err
			}
		}
		return batch.Write()
	}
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

func (c *storagePreimageCache) siblingCaches() []*storagePreimageCache {
	if c == nil || !c.hasDiskKey {
		return nil
	}
	var siblings []*storagePreimageCache
	storagePreimagePeerMu.Lock()
	if peers := storagePreimagePeers[c.diskKey]; len(peers) > 1 {
		siblings = make([]*storagePreimageCache, 0, len(peers)-1)
		for peer := range peers {
			if peer != c {
				siblings = append(siblings, peer)
			}
		}
	}
	storagePreimagePeerMu.Unlock()
	return siblings
}

func (c *storagePreimageCache) recordFlushed(toWrite []pendingStoragePreimageWrite, dedupHits int, admitCache bool) {
	if c != nil && len(toWrite) > 0 {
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
			for _, peer := range c.siblingCaches() {
				peer.evictKeys(toWrite)
			}
		} else {
			// A buffered/deferred flush may publish a colliding V0 raw slot to
			// canonical DiskDB() at a later time (including across sibling
			// Database wrappers sharing the same disk pointer). Evict and mark
			// keys unadmittable on this cache and every active sibling wrapper.
			c.markBypassed(toWrite)
			for _, peer := range c.siblingCaches() {
				peer.markBypassed(toWrite)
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
	toWrite, dedupHits := c.prepareFlush(records, useCache)
	if len(toWrite) == 0 {
		if dedupHits > 0 {
			storagePreimageDedupHitsCounter.Inc(int64(dedupHits))
		}
		return nil
	}
	if err := writeStoragePreimageRecords(db, records, toWrite); err != nil {
		return err
	}
	c.recordFlushed(toWrite, dedupHits, useCache)
	return nil
}

func validStoragePreimageRecord(rec *StoragePreimageRecord) bool {
	return rec != nil && (rec.PhysicalKeyLen == rawdb.StateStoragePreimageLegacyKeyLen ||
		rec.PhysicalKeyLen == rawdb.StateStoragePreimageOptimizedKeyLen)
}

type storagePreimageChange struct {
	state   *StateDB
	prevLen int
}

func (c storagePreimageChange) revert(_ map[tcommon.Address]*stateObject, _ map[tcommon.Address]*types.Witness) {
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

func (s *StateDB) recordStoragePreimage(addr tcommon.Address, generation uint64, physicalKey []byte, rawSlot tcommon.Hash) {
	rec, ok := makeStoragePreimageRecord(addr, generation, physicalKey, rawSlot)
	if !ok {
		return
	}
	prevLen := len(s.storagePreimages)
	s.storagePreimages = append(s.storagePreimages, rec)
	s.journal.append(storagePreimageChange{state: s, prevLen: prevLen})
}

func (s *StateDB) recordStoragePreimageForCommit(addr tcommon.Address, generation uint64, physicalKey []byte, rawSlot tcommon.Hash) {
	rec, ok := makeStoragePreimageRecord(addr, generation, physicalKey, rawSlot)
	if !ok {
		return
	}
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
		obj = s.getStateObjectForField(addr, TransactionAccountFieldExistence)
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
	prevLen := len(s.storagePreimages)
	s.storagePreimages = append(s.storagePreimages, records...)
	s.journal.append(storagePreimageChange{state: s, prevLen: prevLen})
}

func (s *StateDB) resetStoragePreimages() {
	if len(s.storagePreimages) > 0 {
		clear(s.storagePreimages)
	}
	if cap(s.storagePreimages) > storagePreimageMaxRetainedCap {
		s.storagePreimages = nil
	} else {
		s.storagePreimages = s.storagePreimages[:0]
	}
}
