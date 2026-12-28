package blockbuffer

import (
	"encoding/binary"
	"sync/atomic"
	"unsafe"
)

const (
	// baseReadCacheNegKeyWords stores up to 88 bytes (11 x 8B) of exact physical
	// DB key inline with zero Go pointers. This covers every hot flat-state key:
	//   - 66B Legacy ContractStorage ("kv3-" + 20B AccountID + 8B gen + 0x0100 + 32B rowKey)
	//   - 82B Proposal 99/102 ContractStorage ("kv3-" + 20B AccountID + 8B gen + 0x0100 + 48B optKey)
	//   - 44B AccountLatest, 43B KVGeneration, 46B StateCode
	//   - 35-53B AccountAssetV2, 35-39B AccountPermissionAux, 35-43B AccountFreezeV2, 76-77B SystemDelegation
	// Storing 100% of the exact physical key bytes eliminates all hash-collision
	// false-negative consensus risk while keeping the entire backing slice noscan.
	baseReadCacheNegKeyWords    = 11
	baseReadCacheNegMaxKeyBytes = baseReadCacheNegKeyWords * 8 // 88 bytes
	baseReadCacheNegWays        = 4

	// Carve 1/8 of configured baseReadCache capacity (up to 64 MiB total across
	// 16 shards) for dedicated negative sets when sizeBytes >= 4 MiB, leaving
	// smaller unit-test budgets untouched.
	baseReadCacheNegMinTotalBytes = 4 << 20
	baseReadCacheNegBudgetDivisor = 8
	baseReadCacheNegMaxTotalBytes = 64 << 20
	baseReadCacheNegMinSetsShard  = 16

	// clockBits layout on baseReadCacheNegSet (atomic.Uint32):
	//   bits [0..7]   : 2-bit CLOCK credit (0..3) for ways 0..3 at shift (way * 2)
	//   bits [8..9]   : 2-bit CLOCK victim sweep hand (0..3), mutated under s.mu.Lock()
	//   bits [16..19] : 1-bit prefetched marker for ways 0..3 at bit (1 << (16 + way))
	baseReadCacheNegMaxCredit   = 3
	baseReadCacheNegHandShift   = 8
	baseReadCacheNegHandMask    = 0x3 << baseReadCacheNegHandShift
	baseReadCacheNegPrefetchBit = 16
)

// baseReadCacheNegSlot holds one confirmed durable-base miss (104 bytes = 13 x uint64,
// zero pointers / GC noscan).
type baseReadCacheNegSlot struct {
	// meta packs keyLen in bits [0..7] (0 = empty; 1..88 = exact key length)
	// and a 16-bit upper hash tag in bits [8..23] for fast way pre-filtering.
	meta     uint64
	version  uint64
	keyWords [baseReadCacheNegKeyWords]uint64
}

// baseReadCacheNegSet is a 4-way set-associative CLOCK bucket (424 bytes,
// zero pointers / GC noscan).
type baseReadCacheNegSet struct {
	clockBits atomic.Uint32
	_pad      uint32
	slots     [baseReadCacheNegWays]baseReadCacheNegSlot
}

func baseReadCacheNegSetsPerShard(totalSizeBytes int) int {
	if totalSizeBytes < baseReadCacheNegMinTotalBytes {
		return 0
	}
	budget := totalSizeBytes / baseReadCacheNegBudgetDivisor
	if budget > baseReadCacheNegMaxTotalBytes {
		budget = baseReadCacheNegMaxTotalBytes
	}
	perShardBudget := budget / baseReadCacheShardCount
	setSize := int(unsafe.Sizeof(baseReadCacheNegSet{}))
	targetSets := perShardBudget / setSize
	if targetSets < baseReadCacheNegMinSetsShard {
		return 0
	}
	sets := baseReadCacheNegMinSetsShard
	for sets<<1 <= targetSets {
		sets <<= 1
	}
	return sets
}

func makeBaseReadCacheNegMeta(keyLen int, tag16 uint16) uint64 {
	return uint64(uint8(keyLen)) | (uint64(tag16) << 8)
}

func packBaseReadCacheNegKeyBytes(key []byte) (words [baseReadCacheNegKeyWords]uint64) {
	var buf [baseReadCacheNegMaxKeyBytes]byte
	copy(buf[:], key)
	for i := range words {
		words[i] = binary.LittleEndian.Uint64(buf[i*8:])
	}
	return words
}

func packBaseReadCacheNegKeyString(key string) (words [baseReadCacheNegKeyWords]uint64) {
	var buf [baseReadCacheNegMaxKeyBytes]byte
	copy(buf[:], key)
	for i := range words {
		words[i] = binary.LittleEndian.Uint64(buf[i*8:])
	}
	return words
}

func baseReadCacheNegIndexAndMetaBytes(key []byte, numSets int) (setIdx uint32, meta uint64) {
	h := baseReadCacheAdmissionFingerprint(key)
	// Mix upper bits into set index so set selection is decorrelated from
	// low-bit shard routing.
	mixed := h ^ (h >> 29)
	return uint32(mixed) & uint32(numSets-1), makeBaseReadCacheNegMeta(len(key), uint16(h>>32))
}

func baseReadCacheNegIndexAndMetaString(key string, numSets int) (setIdx uint32, meta uint64) {
	h := baseReadCacheAdmissionFingerprintString(key)
	mixed := h ^ (h >> 29)
	return uint32(mixed) & uint32(numSets-1), makeBaseReadCacheNegMeta(len(key), uint16(h>>32))
}

func (s *baseReadCacheShard) canStoreNegKey(key []byte) bool {
	return len(s.negSets) > 0 && len(key) > 0 && len(key) <= baseReadCacheNegMaxKeyBytes
}

func (set *baseReadCacheNegSet) referenceWay(way int, addCredit, recordUseful bool) (usefulPrefetch bool) {
	creditShift := uint(way * 2)
	prefetchMask := uint32(1) << uint(baseReadCacheNegPrefetchBit+way)
	for {
		old := set.clockBits.Load()
		next := old
		if addCredit {
			credit := (old >> creditShift) & 0x3
			if credit < baseReadCacheNegMaxCredit {
				next = (next &^ (0x3 << creditShift)) | ((credit + 1) << creditShift)
			}
		}
		useful := false
		if recordUseful && (old&prefetchMask) != 0 {
			next &^= prefetchMask
			useful = true
		}
		if next == old {
			return false
		}
		if set.clockBits.CompareAndSwap(old, next) {
			if useful {
				baseReadCachePrefetchUsefulCounter.Inc(1)
			}
			return useful
		}
	}
}

// lookupNegUnversionedRLocked probes the exact-key negative table under s.mu.RLock().
//
// Invariant: every durable-base mutation or deletion for key K routes through
// setFlushedLocked, delStringLocked, or clear(), which purge negSets under
// s.mu.Lock() before publishing durable updates.
func (s *baseReadCacheShard) lookupNegUnversionedRLocked(key []byte, recordUseful bool) bool {
	if !s.canStoreNegKey(key) {
		return false
	}
	setIdx, wantMeta := baseReadCacheNegIndexAndMetaBytes(key, len(s.negSets))
	set := &s.negSets[setIdx]
	var words [baseReadCacheNegKeyWords]uint64
	wordsPacked := false
	for way := 0; way < baseReadCacheNegWays; way++ {
		if set.slots[way].meta != wantMeta {
			continue
		}
		if !wordsPacked {
			words = packBaseReadCacheNegKeyBytes(key)
			wordsPacked = true
		}
		if set.slots[way].keyWords == words {
			set.referenceWay(way, true, recordUseful)
			return true
		}
	}
	return false
}

// lookupNegAtVersionDetailedRLocked probes the exact-key negative table for a
// snapshot-pinned reader at maxVersion under s.mu.RLock().
// When matched && !validForVersion, a newer flush/live probe recorded absence
// after maxVersion; the caller must bypass the cache and avoid overwriting it.
func (s *baseReadCacheShard) lookupNegAtVersionDetailedRLocked(key []byte, maxVersion uint64, addCredit, recordUseful bool) (matched, validForVersion, usefulPrefetch bool) {
	if !s.canStoreNegKey(key) {
		return false, false, false
	}
	setIdx, wantMeta := baseReadCacheNegIndexAndMetaBytes(key, len(s.negSets))
	set := &s.negSets[setIdx]
	var words [baseReadCacheNegKeyWords]uint64
	wordsPacked := false
	for way := 0; way < baseReadCacheNegWays; way++ {
		if set.slots[way].meta != wantMeta {
			continue
		}
		if !wordsPacked {
			words = packBaseReadCacheNegKeyBytes(key)
			wordsPacked = true
		}
		if set.slots[way].keyWords == words {
			if set.slots[way].version <= maxVersion {
				useful := set.referenceWay(way, addCredit, recordUseful)
				return true, true, useful
			}
			return true, false, false
		}
	}
	return false, false, false
}

// lookupNegExactVersionForRecheckRLocked checks under s.mu.RLock() whether an
// exact-key negative slot exists at exactVersion for batch prefetch rechecks,
// adding CLOCK credit without consuming any foreground useful-prefetch bit.
func (s *baseReadCacheShard) lookupNegExactVersionForRecheckRLocked(key []byte, exactVersion uint64) bool {
	if !s.canStoreNegKey(key) {
		return false
	}
	setIdx, wantMeta := baseReadCacheNegIndexAndMetaBytes(key, len(s.negSets))
	set := &s.negSets[setIdx]
	var words [baseReadCacheNegKeyWords]uint64
	wordsPacked := false
	for way := 0; way < baseReadCacheNegWays; way++ {
		if set.slots[way].meta != wantMeta {
			continue
		}
		if !wordsPacked {
			words = packBaseReadCacheNegKeyBytes(key)
			wordsPacked = true
		}
		if set.slots[way].keyWords == words {
			if set.slots[way].version == exactVersion {
				set.referenceWay(way, true, false)
				return true
			}
			return false
		}
	}
	return false
}

// insertNegLocked installs or refreshes an exact-key negative slot under s.mu.Lock().
// Foreground misses (!fromPrefetch) always place into the 4-way CLOCK set.
// Forced prefetches (fromPrefetch == true) place into an empty way or an
// uncredited non-prefetched way, and otherwise return false so insertEntryLocked
// spills into s.entries with full map associativity (preventing 4-way conflict
// evictions on skewed structured-key prefetch batches).
func (s *baseReadCacheShard) insertNegLocked(key []byte, version uint64, fromPrefetch bool) bool {
	setIdx, wantMeta := baseReadCacheNegIndexAndMetaBytes(key, len(s.negSets))
	words := packBaseReadCacheNegKeyBytes(key)
	set := &s.negSets[setIdx]
	bits := set.clockBits.Load()

	emptyWay := -1
	for way := 0; way < baseReadCacheNegWays; way++ {
		meta := set.slots[way].meta
		if meta == 0 {
			if emptyWay < 0 {
				emptyWay = way
			}
			continue
		}
		if meta == wantMeta && set.slots[way].keyWords == words {
			if version > set.slots[way].version {
				set.slots[way].version = version
			}
			// A duplicate miss confirms repeated probing: bump credit up to max,
			// preserving any unconsumed prefetched bit if this duplicate also came
			// from prefetch.
			creditShift := uint(way * 2)
			credit := (bits >> creditShift) & 0x3
			if credit < baseReadCacheNegMaxCredit {
				bits = (bits &^ (0x3 << creditShift)) | ((credit + 1) << creditShift)
			}
			if !fromPrefetch {
				prefetchMask := uint32(1) << uint(baseReadCacheNegPrefetchBit+way)
				if (bits & prefetchMask) != 0 {
					bits &^= prefetchMask
					baseReadCachePrefetchUsefulCounter.Inc(1)
				}
			}
			set.clockBits.Store(bits)
			return true
		}
	}

	victim := emptyWay
	hand := int((bits >> baseReadCacheNegHandShift) & 0x3)
	if victim >= 0 {
		s.negEntries++
	} else if fromPrefetch {
		// Do not evict active prefetched or credited negative entries during a
		// forced prefetch batch: spill excess colliding prefetches into s.entries.
		for step := 0; step < baseReadCacheNegWays; step++ {
			way := (hand + step) & 0x3
			credit := (bits >> uint(way*2)) & 0x3
			prefetchMask := uint32(1) << uint(baseReadCacheNegPrefetchBit+way)
			if credit == 0 && (bits&prefetchMask) == 0 {
				victim = way
				hand = (way + 1) & 0x3
				break
			}
		}
		if victim < 0 {
			return false
		}
		baseReadCacheNegEvictionsCounter.Inc(1)
	} else {
		// 4-way second-chance CLOCK sweep: at most 3*4 + 1 steps to drain credits.
		for {
			creditShift := uint(hand * 2)
			credit := (bits >> creditShift) & 0x3
			if credit == 0 {
				victim = hand
				hand = (hand + 1) & 0x3
				break
			}
			bits = (bits &^ (0x3 << creditShift)) | ((credit - 1) << creditShift)
			hand = (hand + 1) & 0x3
		}
		baseReadCacheNegEvictionsCounter.Inc(1)
	}

	set.slots[victim] = baseReadCacheNegSlot{
		meta:     wantMeta,
		version:  version,
		keyWords: words,
	}
	creditShift := uint(victim * 2)
	prefetchMask := uint32(1) << uint(baseReadCacheNegPrefetchBit+victim)
	// Newly admitted entries start at 0 CLOCK credit so single-hit scans are
	// the first eviction candidates while any reused negative slot immediately
	// earns protection on hit.
	bits &^= (0x3 << creditShift) | prefetchMask | baseReadCacheNegHandMask
	if fromPrefetch {
		bits |= prefetchMask
	}
	bits |= uint32(hand) << baseReadCacheNegHandShift
	set.clockBits.Store(bits)
	baseReadCacheNegInsertsCounter.Inc(1)
	return true
}

func (s *baseReadCacheShard) deleteNegBytesLocked(key []byte) bool {
	if !s.canStoreNegKey(key) {
		return false
	}
	setIdx, wantMeta := baseReadCacheNegIndexAndMetaBytes(key, len(s.negSets))
	set := &s.negSets[setIdx]
	var words [baseReadCacheNegKeyWords]uint64
	wordsPacked := false
	for way := 0; way < baseReadCacheNegWays; way++ {
		if set.slots[way].meta != wantMeta {
			continue
		}
		if !wordsPacked {
			words = packBaseReadCacheNegKeyBytes(key)
			wordsPacked = true
		}
		if set.slots[way].keyWords == words {
			set.slots[way] = baseReadCacheNegSlot{}
			if s.negEntries > 0 {
				s.negEntries--
			}
			creditMask := uint32(0x3) << uint(way*2)
			prefetchMask := uint32(1) << uint(baseReadCacheNegPrefetchBit+way)
			bits := set.clockBits.Load()
			set.clockBits.Store(bits &^ (creditMask | prefetchMask))
			baseReadCacheNegInvalidationsCounter.Inc(1)
			return true
		}
	}
	return false
}

func (s *baseReadCacheShard) deleteNegStringLocked(key string) bool {
	if len(s.negSets) == 0 || len(key) == 0 || len(key) > baseReadCacheNegMaxKeyBytes {
		return false
	}
	setIdx, wantMeta := baseReadCacheNegIndexAndMetaString(key, len(s.negSets))
	set := &s.negSets[setIdx]
	var words [baseReadCacheNegKeyWords]uint64
	wordsPacked := false
	for way := 0; way < baseReadCacheNegWays; way++ {
		if set.slots[way].meta != wantMeta {
			continue
		}
		if !wordsPacked {
			words = packBaseReadCacheNegKeyString(key)
			wordsPacked = true
		}
		if set.slots[way].keyWords == words {
			set.slots[way] = baseReadCacheNegSlot{}
			if s.negEntries > 0 {
				s.negEntries--
			}
			creditMask := uint32(0x3) << uint(way*2)
			prefetchMask := uint32(1) << uint(baseReadCacheNegPrefetchBit+way)
			bits := set.clockBits.Load()
			set.clockBits.Store(bits &^ (creditMask | prefetchMask))
			baseReadCacheNegInvalidationsCounter.Inc(1)
			return true
		}
	}
	return false
}

func (s *baseReadCacheShard) clearNegLocked() {
	if len(s.negSets) > 0 {
		clear(s.negSets)
	}
	s.negEntries = 0
}

func (s *baseReadCacheShard) negOccupiedEntriesLocked() int64 {
	return s.negEntries
}
