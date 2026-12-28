package rawdb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/bits"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const (
	storageFilterWordsPerBlock  = 8  // 8 * 64 = 512 bits = 64 bytes = 1 CPU cache line
	storageFilterBytesPerBlock  = 64 // hardware cache-line alignment unit
	DefaultStorageFilterBitsKey = 16
	DefaultStorageFilterMinKeys = 4096
	storageFilterSidecarMagic   = "GTSFLT01"
	storageFilterSidecarVersion = uint32(1)
	storageFilterDefaultSeed    = uint64(0x9e3779b97f4a7c15)
	storageEnrollShardCount     = 32
	storageEnrollShardMask      = storageEnrollShardCount - 1
	minStorageEnrollShardSlots  = 16
	storageEnrollStateEmpty     = uint32(0)
	storageEnrollStateProbing   = uint32(1)
	storageEnrollStateScanning  = uint32(2)
	storageEnrollStateReady     = uint32(3)
	storageEnrollStateOversized = uint32(4)

	// MaxAutoEnrollContractSlots caps synchronous on-probe prefix scans so large
	// contracts (e.g. USDT with 10^7+ slots) abort after 4,096 keys in <1 ms,
	// mark themselves oversized, and never stall TVM execution or saturate the filter.
	MaxAutoEnrollContractSlots = 4096

	// storageFilterMaxBitDensityPercent disables DefinitelyAbsent negative hits
	// once true set-bit density exceeds 45% (preventing Bloom saturation).
	storageFilterMaxBitDensityPercent = 45
)

var (
	ErrCorruptStorageFilterSidecar          = errors.New("rawdb: corrupt or unsupported .sflt storage-filter sidecar")
	ErrContractStorageTooLargeForAutoEnroll = errors.New("rawdb: contract storage exceeds synchronous auto-enroll slot cap")
	ErrStorageFilterSaturated               = errors.New("rawdb: solidified storage filter bit-density saturated")
)

// StorageFilterMeta binds a persisted .sflt sidecar to a specific canonical
// solidified block frontier so an offline rewind (--sync.restart-from) or
// database mismatch fails closed instead of loading stale membership state.
type StorageFilterMeta struct {
	SolidifiedBlock uint64
	SolidifiedHash  common.Hash
}

// SolidifiedStorageFilter is a zero-Go-pointer ([]uint64, noscan GC-invisible),
// 64-byte cache-line blocked split-block Bloom filter over solidified
// ContractStorage keys (kv3- || AccountID20 || generation u64 || 0x0100 || logicalKey).
//
// Invariant: bits transition monotonically 0 -> 1 via atomic.OrUint64 and are
// never cleared on a live filter. Any inserted (accountID, generation, logicalKey)
// therefore has a 0.000000% false-negative rate.
type SolidifiedStorageFilter struct {
	rawWords   []uint64
	words      []uint64 // 64-byte aligned subslice of rawWords, len == numBlocks * 8
	numBlocks  uint64
	seed       uint64
	maxSetBits uint64
	added      atomic.Uint64
	setBits    atomic.Uint64
}

// NewSolidifiedStorageFilter constructs a 64-byte cache-line aligned split-block
// Bloom filter sized for expectedKeys at bitsPerKey bits per key.
func NewSolidifiedStorageFilter(expectedKeys, bitsPerKey int) *SolidifiedStorageFilter {
	return newSolidifiedStorageFilterWithSeed(expectedKeys, bitsPerKey, storageFilterDefaultSeed)
}

func newSolidifiedStorageFilterWithSeed(expectedKeys, bitsPerKey int, seed uint64) *SolidifiedStorageFilter {
	if expectedKeys < DefaultStorageFilterMinKeys {
		expectedKeys = DefaultStorageFilterMinKeys
	}
	if bitsPerKey < 8 {
		bitsPerKey = DefaultStorageFilterBitsKey
	}
	totalBits := uint64(expectedKeys) * uint64(bitsPerKey)
	numBlocks := (totalBits + 511) / 512
	if numBlocks == 0 {
		numBlocks = 1
	}
	return newSolidifiedStorageFilterBlocks(numBlocks, seed)
}

func newSolidifiedStorageFilterBlocks(numBlocks uint64, seed uint64) *SolidifiedStorageFilter {
	if numBlocks == 0 {
		numBlocks = 1
	}
	// Over-allocate by 8 uint64 words (64 bytes) so words[0] can be aligned to
	// an exact 64-byte cache-line boundary while retaining zero Go pointers.
	totalWords := numBlocks*storageFilterWordsPerBlock + storageFilterWordsPerBlock
	raw := make([]uint64, totalWords)
	addr := uintptr(unsafe.Pointer(&raw[0]))
	rem := addr & (storageFilterBytesPerBlock - 1)
	var alignWords uintptr
	if rem != 0 {
		alignWords = (storageFilterBytesPerBlock - rem) / 8
	}
	aligned := raw[alignWords : alignWords+uintptr(numBlocks*storageFilterWordsPerBlock)]
	maxBits := (numBlocks * 512 * storageFilterMaxBitDensityPercent) / 100
	if maxBits == 0 {
		maxBits = 1
	}
	return &SolidifiedStorageFilter{
		rawWords:   raw,
		words:      aligned,
		numBlocks:  numBlocks,
		seed:       seed,
		maxSetBits: maxBits,
	}
}

// mix128Fold performs a fast 128-bit multiply-xor-fold avalanche step with zero allocations.
func mix128Fold(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	return hi ^ lo
}

// hashStorageFilterKey hashes (accountID, generation, len(logicalKey), logicalKey)
// into 128 independent bits without escaping logicalKey or allocating. Both 32B
// V0 legacy keys and 48B Proposal-102 optimized keys mix every byte + exact length.
func hashStorageFilterKey(seed uint64, accountID common.AccountID, generation uint64, logicalKey []byte) (h1, h2 uint64) {
	const (
		p0 = uint64(0xa0761d6478bd642f)
		p1 = uint64(0xe7037ed1a0b428db)
		p2 = uint64(0x8ebc6af09c88c6e3)
		p3 = uint64(0x589965cc75374cc3)
		p4 = uint64(0x1d8e4e27c47d124f)
	)
	id0 := binary.LittleEndian.Uint64(accountID[0:8])
	id1 := binary.LittleEndian.Uint64(accountID[8:16])
	id2 := uint64(binary.LittleEndian.Uint32(accountID[16:20]))
	keyLen := uint64(len(logicalKey))

	a := seed ^ mix128Fold(id0^p0, id1^p1)
	b := mix128Fold(id2^generation^p2, (generation<<17|generation>>47)^keyLen^p3)

	off := 0
	for off+16 <= len(logicalKey) {
		w0 := binary.LittleEndian.Uint64(logicalKey[off : off+8])
		w1 := binary.LittleEndian.Uint64(logicalKey[off+8 : off+16])
		a = mix128Fold(a^w0^p1, w1^p2)
		b = mix128Fold(b^w1^p3, w0^p4)
		off += 16
	}
	if off+8 <= len(logicalKey) {
		w0 := binary.LittleEndian.Uint64(logicalKey[off : off+8])
		a = mix128Fold(a^w0, p1)
		b = mix128Fold(b^p2, w0^p3)
		off += 8
	}
	if off < len(logicalKey) {
		var tail uint64
		for i := off; i < len(logicalKey); i++ {
			tail |= uint64(logicalKey[i]) << ((i - off) * 8)
		}
		a = mix128Fold(a^tail^p4, p0)
		b = mix128Fold(b^p1, tail^p2)
	}
	h1 = mix128Fold(a^keyLen, b^p0)
	h2 = mix128Fold(b^keyLen^p3, a^p4)
	return h1, h2
}

func storageFilterBlockAndMasks(numBlocks, h1, h2 uint64) (base uint64, m0, m1, m2, m3, m4, m5, m6, m7 uint64) {
	blockIdx, _ := bits.Mul64(h1, numBlocks)
	base = blockIdx * storageFilterWordsPerBlock
	h3 := mix128Fold(h1^0xd6e8feb86659fd93, h2^0xa5a35625aa34fb2d)
	m0 = uint64(1) << (h2 & 63)
	m1 = uint64(1) << ((h2 >> 6) & 63)
	m2 = uint64(1) << ((h2 >> 12) & 63)
	m3 = uint64(1) << ((h2 >> 18) & 63)
	m4 = uint64(1) << (h3 & 63)
	m5 = uint64(1) << ((h3 >> 6) & 63)
	m6 = uint64(1) << ((h3 >> 12) & 63)
	m7 = uint64(1) << ((h3 >> 18) & 63)
	return
}

// Add inserts (accountID, generation, logicalKey) lock-free into one 64-byte cache line.
func (f *SolidifiedStorageFilter) Add(accountID common.AccountID, generation uint64, logicalKey []byte) {
	if f == nil || len(f.words) == 0 {
		return
	}
	h1, h2 := hashStorageFilterKey(f.seed, accountID, generation, logicalKey)
	base, m0, m1, m2, m3, m4, m5, m6, m7 := storageFilterBlockAndMasks(f.numBlocks, h1, h2)
	words := f.words
	old0 := atomic.OrUint64(&words[base+0], m0)
	old1 := atomic.OrUint64(&words[base+1], m1)
	old2 := atomic.OrUint64(&words[base+2], m2)
	old3 := atomic.OrUint64(&words[base+3], m3)
	old4 := atomic.OrUint64(&words[base+4], m4)
	old5 := atomic.OrUint64(&words[base+5], m5)
	old6 := atomic.OrUint64(&words[base+6], m6)
	old7 := atomic.OrUint64(&words[base+7], m7)
	newlySet := bits.OnesCount64((^old0)&m0) +
		bits.OnesCount64((^old1)&m1) +
		bits.OnesCount64((^old2)&m2) +
		bits.OnesCount64((^old3)&m3) +
		bits.OnesCount64((^old4)&m4) +
		bits.OnesCount64((^old5)&m5) +
		bits.OnesCount64((^old6)&m6) +
		bits.OnesCount64((^old7)&m7)
	if newlySet > 0 {
		f.setBits.Add(uint64(newlySet))
	}
	f.added.Add(1)
}

// IsSaturated reports whether the filter's true set-bit density has exceeded
// storageFilterMaxBitDensityPercent (45%).
func (f *SolidifiedStorageFilter) IsSaturated() bool {
	if f == nil || len(f.words) == 0 {
		return true
	}
	return f.maxSetBits > 0 && f.setBits.Load() > f.maxSetBits
}

// DefinitelyAbsent returns true ONLY when the filter is below its saturation
// threshold and at least one of the 8 split-block bits in the single 64-byte
// cache line is 0, proving the key has never been inserted into f. Any
// uncertainty returns false so callers fall through to Pebble.
func (f *SolidifiedStorageFilter) DefinitelyAbsent(accountID common.AccountID, generation uint64, logicalKey []byte) bool {
	if f == nil || len(f.words) == 0 || f.IsSaturated() {
		return false
	}
	h1, h2 := hashStorageFilterKey(f.seed, accountID, generation, logicalKey)
	base, m0, m1, m2, m3, m4, m5, m6, m7 := storageFilterBlockAndMasks(f.numBlocks, h1, h2)
	words := f.words
	return atomic.LoadUint64(&words[base+0])&m0 == 0 ||
		atomic.LoadUint64(&words[base+1])&m1 == 0 ||
		atomic.LoadUint64(&words[base+2])&m2 == 0 ||
		atomic.LoadUint64(&words[base+3])&m3 == 0 ||
		atomic.LoadUint64(&words[base+4])&m4 == 0 ||
		atomic.LoadUint64(&words[base+5])&m5 == 0 ||
		atomic.LoadUint64(&words[base+6])&m6 == 0 ||
		atomic.LoadUint64(&words[base+7])&m7 == 0
}

// MayContain is the logical negation of DefinitelyAbsent.
func (f *SolidifiedStorageFilter) MayContain(accountID common.AccountID, generation uint64, logicalKey []byte) bool {
	return !f.DefinitelyAbsent(accountID, generation, logicalKey)
}

// NumBlocks returns the number of 512-bit cache-line blocks in the filter.
func (f *SolidifiedStorageFilter) NumBlocks() uint64 {
	if f == nil {
		return 0
	}
	return f.numBlocks
}

// ByteSize returns the active filter bitset footprint in bytes.
func (f *SolidifiedStorageFilter) ByteSize() int {
	if f == nil {
		return 0
	}
	return len(f.words) * 8
}

// AddedCount returns the total number of Add calls executed on f.
func (f *SolidifiedStorageFilter) AddedCount() uint64 {
	if f == nil {
		return 0
	}
	return f.added.Load()
}

// IsCacheLineAligned reports whether words[0] sits on an exact 64-byte hardware cache-line boundary.
func (f *SolidifiedStorageFilter) IsCacheLineAligned() bool {
	if f == nil || len(f.words) == 0 {
		return false
	}
	return uintptr(unsafe.Pointer(&f.words[0]))&(storageFilterBytesPerBlock-1) == 0
}

// storageEnrollSlot is 40 bytes of pure integer values (PtrBytes == 0, noscan
// GC-invisible) tracking per-(AccountID, generation) cold-probe counts and
// solidified prefix-scan enrollment status.
type storageEnrollSlot struct {
	id0, id1   uint64
	id2        uint32
	state      uint32
	generation uint64
	probes     uint64
}

type storageEnrollShard struct {
	mu    sync.RWMutex
	slots []storageEnrollSlot
	count uint32
	mask  uint32
	_     [24]byte
}

// EnrolledContractKey identifies one enrolled (AccountID, generation) incarnation.
type EnrolledContractKey struct {
	AccountID  common.AccountID
	Generation uint64
}

// EmptySloadTracker pairs a GC-invisible SolidifiedStorageFilter with per-contract
// solidified prefix enrollment and write-hook tracking so negative SLOADs skip
// Pebble with 0.000% false negatives.
type EmptySloadTracker struct {
	filter            *SolidifiedStorageFilter
	shards            [storageEnrollShardCount]storageEnrollShard
	enrollSerializeMu sync.Mutex
	// resetMu synchronizes Reset (and enrollment state transitions into Scanning)
	// exclusively against concurrent batch/put writes and negative reads.
	resetMu             sync.RWMutex
	autoEnrollThreshold atomic.Uint64

	// Negative reads are only enabled when either:
	//  - writeHooked is true (every durable Put/Batch.Write to chaindata passes
	//    through ObserveSolidifiedKVWrite BEFORE blockbuffer retires layers), OR
	//  - immutableSafe is true (the caller explicitly bound the tracker to an
	//    immutable read-only snapshot).
	writeHooked   atomic.Bool
	immutableSafe atomic.Bool

	boundStoreMu sync.RWMutex
	boundStore   ethdb.Iteratee
	rebindGen    atomic.Uint64

	negativeHits    atomic.Uint64
	fallthroughs    atomic.Uint64
	enrolledTotal   atomic.Uint64
	observedFlushes atomic.Uint64
}

// EmptySloadTrackerStats summarizes negative-SLOAD filter efficacy.
type EmptySloadTrackerStats struct {
	EnrolledContracts uint64
	FilterAddedKeys   uint64
	ObservedFlushes   uint64
	NegativeHits      uint64
	Fallthroughs      uint64
	FilterBytes       int
}

// StorageFilterProvider is implemented by stores carrying an attached EmptySloadTracker.
type StorageFilterProvider interface {
	StorageFilterTracker() *EmptySloadTracker
}

// NewEmptySloadTracker creates a per-contract enrollment tracker backed by filter.
// If filter is nil, a default 16-bits/key SolidifiedStorageFilter is allocated.
func NewEmptySloadTracker(filter *SolidifiedStorageFilter, autoEnrollThreshold uint64) *EmptySloadTracker {
	if filter == nil {
		filter = NewSolidifiedStorageFilter(65536, DefaultStorageFilterBitsKey)
	}
	t := &EmptySloadTracker{filter: filter}
	t.autoEnrollThreshold.Store(autoEnrollThreshold)
	for i := range t.shards {
		t.shards[i].slots = make([]storageEnrollSlot, minStorageEnrollShardSlots)
		t.shards[i].mask = minStorageEnrollShardSlots - 1
	}
	return t
}

// Filter returns the underlying GC-invisible SolidifiedStorageFilter.
func (t *EmptySloadTracker) Filter() *SolidifiedStorageFilter {
	if t == nil {
		return nil
	}
	return t.filter
}

// SetAutoEnrollThreshold configures automatic prefix-scan enrollment once an
// unenrolled (AccountID, generation) accumulates >= threshold cold durable probes
// (0 disables automatic background/on-probe enrollment, leaving enrollment explicit).
func (t *EmptySloadTracker) SetAutoEnrollThreshold(threshold uint64) {
	if t == nil {
		return
	}
	t.autoEnrollThreshold.Store(threshold)
}

// SetImmutableSnapshotSafe marks the tracker safe for negative reads against a
// static/read-only store that receives no live writes.
func (t *EmptySloadTracker) SetImmutableSnapshotSafe(safe bool) {
	if t == nil {
		return
	}
	t.immutableSafe.Store(safe)
}

// IsWriteHooked reports whether durable writes are synchronously intercepted.
func (t *EmptySloadTracker) IsWriteHooked() bool {
	return t != nil && t.writeHooked.Load()
}

// IsSafeForNegativeReads reports whether negative filter hits are permitted.
func (t *EmptySloadTracker) IsSafeForNegativeReads() bool {
	return t != nil && (t.writeHooked.Load() || t.immutableSafe.Load())
}

// Stats returns current diagnostic counters.
func (t *EmptySloadTracker) Stats() EmptySloadTrackerStats {
	if t == nil {
		return EmptySloadTrackerStats{}
	}
	return EmptySloadTrackerStats{
		EnrolledContracts: t.enrolledTotal.Load(),
		FilterAddedKeys:   t.filter.AddedCount(),
		ObservedFlushes:   t.observedFlushes.Load(),
		NegativeHits:      t.negativeHits.Load(),
		Fallthroughs:      t.fallthroughs.Load(),
		FilterBytes:       t.filter.ByteSize(),
	}
}

// Reset clears all contract enrollments and filter bits (used across offline
// rewinds or direct SST ingest replacements so no stale enrollment survives).
func (t *EmptySloadTracker) Reset() {
	if t == nil {
		return
	}
	t.enrollSerializeMu.Lock()
	defer t.enrollSerializeMu.Unlock()
	t.resetLocked()
}

func (t *EmptySloadTracker) clearShardsAndFilterLocked() {
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.Lock()
		clear(s.slots)
		s.count = 0
		s.mu.Unlock()
	}
	if t.filter != nil {
		for i := range t.filter.words {
			atomic.StoreUint64(&t.filter.words[i], 0)
		}
		t.filter.added.Store(0)
		t.filter.setBits.Store(0)
	}
	t.enrolledTotal.Store(0)
	t.negativeHits.Store(0)
	t.fallthroughs.Store(0)
	t.observedFlushes.Store(0)
}

func (t *EmptySloadTracker) resetLocked() {
	t.resetMu.Lock()
	defer t.resetMu.Unlock()
	t.rebindGen.Add(1)
	t.clearShardsAndFilterLocked()
}

// HasOptimizedContractStorageKeyBounded scans up to maxKeys entries under kv3-
// and reports whether any 48-byte Proposal 99/102 ContractStorage key exists.
func HasOptimizedContractStorageKeyBounded(db ethdb.Iteratee, maxKeys int) (has48B bool, capped bool, err error) {
	if db == nil {
		return false, false, nil
	}
	const optLogicalLen = 16 + common.HashLength
	headerLen := len(stateKVLatestPrefix) + common.AccountIDLength + 8 + 2
	domainOff := len(stateKVLatestPrefix) + common.AccountIDLength + 8
	it := db.NewIterator(stateKVLatestPrefix, nil)
	defer it.Release()
	seen := 0
	for it.Next() {
		if maxKeys > 0 && seen >= maxKeys {
			return false, true, it.Error()
		}
		seen++
		k := it.Key()
		if len(k) == headerLen+optLogicalLen && bytes.HasPrefix(k, stateKVLatestPrefix) {
			if kvdomains.KVDomain(binary.BigEndian.Uint16(k[domainOff:headerLen])) == kvdomains.ContractStorage {
				return true, false, nil
			}
		}
	}
	return false, false, it.Error()
}

func unpackEnrollAccountID(id common.AccountID) (id0, id1 uint64, id2 uint32) {
	id0 = binary.LittleEndian.Uint64(id[0:8])
	id1 = binary.LittleEndian.Uint64(id[8:16])
	id2 = binary.LittleEndian.Uint32(id[16:20])
	return
}

func packEnrollAccountID(id0, id1 uint64, id2 uint32) (id common.AccountID) {
	binary.LittleEndian.PutUint64(id[0:8], id0)
	binary.LittleEndian.PutUint64(id[8:16], id1)
	binary.LittleEndian.PutUint32(id[16:20], id2)
	return
}

func enrollShardHash(id0, id1 uint64, id2 uint32, gen uint64) uint64 {
	return mix128Fold(id0^gen^0x9e3779b97f4a7c15, id1^uint64(id2)^0xbf58476d1ce4e5b9)
}

// IsEnrolled reports whether (accountID, generation)'s entire solidified
// ContractStorage prefix has been scanned into the filter.
func (t *EmptySloadTracker) IsEnrolled(accountID common.AccountID, generation uint64) bool {
	if t == nil {
		return false
	}
	id0, id1, id2 := unpackEnrollAccountID(accountID)
	h := enrollShardHash(id0, id1, id2, generation)
	s := &t.shards[h&storageEnrollShardMask]
	s.mu.RLock()
	slots := s.slots
	mask := s.mask
	if len(slots) == 0 {
		s.mu.RUnlock()
		return false
	}
	pos := uint32(h>>8) & mask
	for {
		slot := slots[pos]
		if slot.state == storageEnrollStateEmpty {
			s.mu.RUnlock()
			return false
		}
		if slot.id0 == id0 && slot.id1 == id1 && slot.id2 == id2 && slot.generation == generation {
			ready := slot.state == storageEnrollStateReady
			s.mu.RUnlock()
			return ready
		}
		pos = (pos + 1) & mask
	}
}

func (t *EmptySloadTracker) isEnrolledOrScanning(accountID common.AccountID, generation uint64) bool {
	if t == nil {
		return false
	}
	id0, id1, id2 := unpackEnrollAccountID(accountID)
	h := enrollShardHash(id0, id1, id2, generation)
	s := &t.shards[h&storageEnrollShardMask]
	s.mu.RLock()
	slots := s.slots
	mask := s.mask
	if len(slots) == 0 {
		s.mu.RUnlock()
		return false
	}
	pos := uint32(h>>8) & mask
	for {
		slot := slots[pos]
		if slot.state == storageEnrollStateEmpty {
			s.mu.RUnlock()
			return false
		}
		if slot.id0 == id0 && slot.id1 == id1 && slot.id2 == id2 && slot.generation == generation {
			active := slot.state == storageEnrollStateReady || slot.state == storageEnrollStateScanning
			s.mu.RUnlock()
			return active
		}
		pos = (pos + 1) & mask
	}
}

// ObserveContractProbe increments the cold durable probe count for (accountID,
// generation) and triggers bounded prefix-scan enrollment (capped strictly at
// MaxAutoEnrollContractSlots = 4096 keys) when AutoEnrollThreshold is reached
// on a write-hooked store.
func (t *EmptySloadTracker) ObserveContractProbe(accountID common.AccountID, generation uint64) bool {
	if t == nil || (t.filter != nil && t.filter.IsSaturated()) {
		return false
	}
	threshold := t.autoEnrollThreshold.Load()
	id0, id1, id2 := unpackEnrollAccountID(accountID)
	h := enrollShardHash(id0, id1, id2, generation)
	s := &t.shards[h&storageEnrollShardMask]

	shouldEnroll := false
	s.mu.Lock()
	slot := s.findOrInsertLocked(h, id0, id1, id2, generation)
	if slot.state == storageEnrollStateReady {
		s.mu.Unlock()
		return true
	}
	if slot.state == storageEnrollStateOversized {
		s.mu.Unlock()
		return false
	}
	slot.probes++
	if threshold > 0 && slot.probes >= threshold && slot.state == storageEnrollStateProbing && t.IsSafeForNegativeReads() {
		t.boundStoreMu.RLock()
		store := t.boundStore
		t.boundStoreMu.RUnlock()
		if store != nil {
			shouldEnroll = true
		}
	}
	s.mu.Unlock()

	if !shouldEnroll {
		return false
	}
	t.boundStoreMu.RLock()
	store := t.boundStore
	t.boundStoreMu.RUnlock()
	if store == nil {
		return false
	}
	if _, err := t.EnrollAccountIDBounded(store, accountID, generation, MaxAutoEnrollContractSlots); err != nil {
		return false
	}
	return true
}

func (s *storageEnrollShard) findOrInsertLocked(h, id0, id1 uint64, id2 uint32, generation uint64) *storageEnrollSlot {
	if len(s.slots) == 0 {
		s.slots = make([]storageEnrollSlot, minStorageEnrollShardSlots)
		s.mask = minStorageEnrollShardSlots - 1
	}
	if int(s.count+1)*8 > len(s.slots)*5 {
		s.growLocked()
	}
	mask := s.mask
	pos := uint32(h>>8) & mask
	for {
		slot := &s.slots[pos]
		if slot.state == storageEnrollStateEmpty {
			*slot = storageEnrollSlot{
				id0:        id0,
				id1:        id1,
				id2:        id2,
				state:      storageEnrollStateProbing,
				generation: generation,
			}
			s.count++
			return slot
		}
		if slot.id0 == id0 && slot.id1 == id1 && slot.id2 == id2 && slot.generation == generation {
			return slot
		}
		pos = (pos + 1) & mask
	}
}

func (s *storageEnrollShard) growLocked() {
	newCap := len(s.slots) * 2
	if newCap < minStorageEnrollShardSlots {
		newCap = minStorageEnrollShardSlots
	}
	next := make([]storageEnrollSlot, newCap)
	mask := uint32(newCap - 1)
	for i := range s.slots {
		slot := s.slots[i]
		if slot.state == storageEnrollStateEmpty {
			continue
		}
		h := enrollShardHash(slot.id0, slot.id1, slot.id2, slot.generation)
		pos := uint32(h>>8) & mask
		for next[pos].state != storageEnrollStateEmpty {
			pos = (pos + 1) & mask
		}
		next[pos] = slot
	}
	s.slots = next
	s.mask = mask
}

func (t *EmptySloadTracker) setEnrollState(id0, id1 uint64, id2 uint32, generation uint64, newState uint32) {
	h := enrollShardHash(id0, id1, id2, generation)
	s := &t.shards[h&storageEnrollShardMask]
	s.mu.Lock()
	slot := s.findOrInsertLocked(h, id0, id1, id2, generation)
	prev := slot.state
	slot.state = newState
	s.mu.Unlock()
	if prev != storageEnrollStateReady && newState == storageEnrollStateReady {
		t.enrolledTotal.Add(1)
	}
}

// EnrollContract scans owner's entire solidified ContractStorage prefix
// (kv3- || AccountID20 || generation u64 || 0x0100 || *, covering both 32B V0
// keys and 48B Proposal-102 keys) into the filter and marks (owner, generation)
// enrolled only after a clean, error-free scan.
func (t *EmptySloadTracker) EnrollContract(db ethdb.Iteratee, owner common.Address, generation uint64) (int, error) {
	return t.EnrollAccountID(db, owner.AccountID(), generation)
}

// EnrollAccountID is the AccountID-keyed counterpart of EnrollContract.
func (t *EmptySloadTracker) EnrollAccountID(db ethdb.Iteratee, accountID common.AccountID, generation uint64) (int, error) {
	return t.EnrollAccountIDBounded(db, accountID, generation, 0)
}

func enrollTargetMatchesBoundStore(db any, boundStore any) bool {
	cur := db
	for depth := 0; depth < 16 && !isTypedNil(cur); depth++ {
		if sameInterfaceIdentity(cur, boundStore) {
			return true
		}
		switch v := cur.(type) {
		case *storageFilterStore:
			cur = v.KeyValueStore
			continue
		case *storageFilterSnapshotStore:
			cur = v.KeyValueStore
			continue
		case *codeSizeIndexStore:
			cur = v.KeyValueStore
			continue
		case *codeSizeIndexSnapshotStore:
			cur = v.KeyValueStore
			continue
		case *ChainDB:
			cur = v.KeyValueStore
			continue
		case *DirectHistoryStore:
			v.mu.RLock()
			hot := v.hot
			v.mu.RUnlock()
			cur = hot
			continue
		}
		if u, ok := cur.(interface{ Unwrap() ethdb.KeyValueStore }); ok {
			next := u.Unwrap()
			if !isTypedNil(next) && !sameInterfaceIdentity(next, cur) {
				cur = next
				continue
			}
		}
		break
	}
	return false
}

// EnrollAccountIDBounded scans (accountID, generation)'s solidified
// ContractStorage prefix into the filter. When maxSlots > 0, if the contract has
// more than maxSlots storage rows (e.g. USDT), the scan aborts immediately at
// maxSlots+1 without inserting partial bits into the filter and marks the
// contract oversized so synchronous auto-enrollment never retries it.
func (t *EmptySloadTracker) EnrollAccountIDBounded(db ethdb.Iteratee, accountID common.AccountID, generation uint64, maxSlots int) (int, error) {
	if t == nil || t.filter == nil {
		return 0, errors.New("rawdb: nil EmptySloadTracker")
	}
	if db == nil {
		return 0, errors.New("rawdb: nil iteratee during contract storage enrollment")
	}
	if t.filter.IsSaturated() {
		return 0, ErrStorageFilterSaturated
	}
	// Resolve and verify boundStore BEFORE acquiring enrollSerializeMu / resetMu
	// so scanning an external DirectHistoryStore never takes dhs.mu under tracker
	// locks (preserving strict lock ordering with EnablePersistentSidecars). If a
	// concurrent rebind changes boundStore while acquiring enrollSerializeMu,
	// release enrollSerializeMu and re-resolve outside tracker locks.
	unwrapDirectHistoryHot := func(src ethdb.Iteratee) ethdb.Iteratee {
		if dhs, ok := src.(*DirectHistoryStore); ok && dhs != nil {
			dhs.mu.RLock()
			hot := dhs.hot
			dhs.mu.RUnlock()
			if hot != nil {
				return hot
			}
		}
		return src
	}
	var scanDB ethdb.Iteratee
	locked := false
	for attempt := 0; attempt < 4; attempt++ {
		scanDB = unwrapDirectHistoryHot(db)
		var resolvedBound any
		if t.writeHooked.Load() {
			t.boundStoreMu.RLock()
			bound := t.boundStore
			t.boundStoreMu.RUnlock()
			if !isTypedNil(bound) {
				if !enrollTargetMatchesBoundStore(db, bound) {
					return 0, errors.New("rawdb: contract storage enrollment store does not match tracker boundStore")
				}
				resolvedBound = bound
				if boundIter, ok := bound.(ethdb.Iteratee); ok {
					scanDB = unwrapDirectHistoryHot(boundIter)
				}
			}
		}

		t.enrollSerializeMu.Lock()
		if !t.writeHooked.Load() {
			locked = true
			break
		}
		t.boundStoreMu.RLock()
		bound := t.boundStore
		t.boundStoreMu.RUnlock()
		if isTypedNil(bound) || sameInterfaceIdentity(scanDB, bound) ||
			(!isTypedNil(resolvedBound) && sameInterfaceIdentity(resolvedBound, bound)) {
			locked = true
			break
		}
		// boundStore changed concurrently; release enrollSerializeMu and re-verify outside locks.
		t.enrollSerializeMu.Unlock()
	}
	if !locked {
		return 0, errors.New("rawdb: contract storage enrollment store changed concurrently")
	}
	defer t.enrollSerializeMu.Unlock()

	id0, id1, id2 := unpackEnrollAccountID(accountID)
	// Transition to Scanning under resetMu.Lock() BEFORE opening the Pebble
	// snapshot so any writer that already skipped an unenrolled contract has
	// finished committing to Pebble, while any new writer observes Scanning.
	t.resetMu.Lock()
	if t.IsEnrolled(accountID, generation) {
		t.resetMu.Unlock()
		return 0, nil
	}
	t.setEnrollState(id0, id1, id2, generation, storageEnrollStateScanning)
	t.resetMu.Unlock()

	t.resetMu.RLock()
	defer t.resetMu.RUnlock()

	// Build exact 34-byte physical prefix: kv3- (4B) || AccountID (20B) || gen (8B BE) || ContractStorage 0x0100 (2B BE).
	headerLen := len(stateKVLatestPrefix) + common.AccountIDLength + 8 + 2
	prefix := make([]byte, 0, headerLen)
	prefix = append(prefix, stateKVLatestPrefix...)
	prefix = append(prefix, accountID[:]...)
	prefix = binary.BigEndian.AppendUint64(prefix, generation)
	prefix = binary.BigEndian.AppendUint16(prefix, uint16(kvdomains.ContractStorage))

	var iterSource ethdb.Iteratee = scanDB
	if snapFactory, ok := scanDB.(pointread.KeyValueSnapshotter); ok {
		if snap, err := snapFactory.NewKeyValueSnapshot(); err == nil && snap != nil {
			defer func() { _ = snap.Close() }()
			iterSource = snap
		}
	}
	it := iterSource.NewIterator(prefix, nil)
	defer it.Release()

	scanned := 0
	if maxSlots > 0 {
		keySlab := make([]byte, 0, min(maxSlots, 256)*48)
		offsets := make([]int, 0, min(maxSlots, 256)+1)
		offsets = append(offsets, 0)
		for it.Next() {
			key := it.Key()
			if len(key) <= headerLen || !bytes.HasPrefix(key, prefix) {
				continue
			}
			scanned++
			if scanned > maxSlots {
				t.setEnrollState(id0, id1, id2, generation, storageEnrollStateOversized)
				return scanned - 1, ErrContractStorageTooLargeForAutoEnroll
			}
			keySlab = append(keySlab, key[headerLen:]...)
			offsets = append(offsets, len(keySlab))
		}
		if err := it.Error(); err != nil {
			t.setEnrollState(id0, id1, id2, generation, storageEnrollStateProbing)
			return scanned, err
		}
		for i := 0; i+1 < len(offsets); i++ {
			t.filter.Add(accountID, generation, keySlab[offsets[i]:offsets[i+1]])
		}
		t.setEnrollState(id0, id1, id2, generation, storageEnrollStateReady)
		return scanned, nil
	}

	for it.Next() {
		key := it.Key()
		if len(key) <= headerLen || !bytes.HasPrefix(key, prefix) {
			continue
		}
		t.filter.Add(accountID, generation, key[headerLen:])
		scanned++
	}
	if err := it.Error(); err != nil {
		t.setEnrollState(id0, id1, id2, generation, storageEnrollStateProbing)
		return scanned, err
	}
	t.setEnrollState(id0, id1, id2, generation, storageEnrollStateReady)
	return scanned, nil
}

// ObserveSolidifiedStoragePut synchronously records a newly solidified
// ContractStorage row in the filter BEFORE its blockbuffer layer is retired
// when (accountID, generation) is enrolled or actively scanning.
func (t *EmptySloadTracker) ObserveSolidifiedStoragePut(accountID common.AccountID, generation uint64, logicalKey []byte) {
	if t == nil || t.filter == nil || len(logicalKey) == 0 {
		return
	}
	if !t.isEnrolledOrScanning(accountID, generation) {
		return
	}
	t.filter.Add(accountID, generation, logicalKey)
	t.observedFlushes.Add(1)
}

// ObserveSolidifiedKVWrite inspects a physical key being written to chaindata
// and synchronously inserts ContractStorage keys for enrolled/scanning contracts
// into the filter without allocating.
func (t *EmptySloadTracker) ObserveSolidifiedKVWrite(physicalKey []byte) {
	if t == nil || t.filter == nil {
		return
	}
	headerLen := len(stateKVLatestPrefix) + common.AccountIDLength + 8 + 2
	if len(physicalKey) <= headerLen || !bytes.HasPrefix(physicalKey, stateKVLatestPrefix) {
		return
	}
	domainOff := len(stateKVLatestPrefix) + common.AccountIDLength + 8
	if kvdomains.KVDomain(binary.BigEndian.Uint16(physicalKey[domainOff:headerLen])) != kvdomains.ContractStorage {
		return
	}
	var accountID common.AccountID
	copy(accountID[:], physicalKey[len(stateKVLatestPrefix):len(stateKVLatestPrefix)+common.AccountIDLength])
	generation := binary.BigEndian.Uint64(physicalKey[len(stateKVLatestPrefix)+common.AccountIDLength : domainOff])
	if !t.isEnrolledOrScanning(accountID, generation) {
		return
	}
	t.filter.Add(accountID, generation, physicalKey[headerLen:])
	t.observedFlushes.Add(1)
}

// DefinitelyAbsentInSolidified queries the filter for an enrolled contract's
// logical storage key (32B V0 or 48B Proposal-102). Returns false whenever the
// tracker is unsafe, saturated, the contract is unenrolled, or the Bloom filter
// reports a possible match.
func (t *EmptySloadTracker) DefinitelyAbsentInSolidified(accountID common.AccountID, generation uint64, logicalKey []byte) bool {
	if t == nil {
		return false
	}
	return t.definitelyAbsentInSolidifiedAtGen(accountID, generation, logicalKey, t.rebindGen.Load())
}

func (t *EmptySloadTracker) definitelyAbsentInSolidifiedAtGen(accountID common.AccountID, generation uint64, logicalKey []byte, expectedRebindGen uint64) bool {
	if t == nil || t.filter == nil || len(logicalKey) == 0 || !t.IsSafeForNegativeReads() {
		return false
	}
	t.resetMu.RLock()
	defer t.resetMu.RUnlock()
	if t.rebindGen.Load() != expectedRebindGen {
		return false
	}
	if !t.IsEnrolled(accountID, generation) {
		return false
	}
	if t.filter.DefinitelyAbsent(accountID, generation, logicalKey) {
		t.negativeHits.Add(1)
		return true
	}
	t.fallthroughs.Add(1)
	return false
}

// SaveFile atomically writes the .sflt filter bitset, enrolled contract
// directory, and solidified frontier binding protected by Castagnoli CRC32C.
func (t *EmptySloadTracker) SaveFile(path string, meta StorageFilterMeta) error {
	if t == nil || t.filter == nil {
		return errors.New("rawdb: nil EmptySloadTracker")
	}
	if path == "" {
		return errors.New("rawdb: empty .sflt sidecar path")
	}
	var enrolled []EnrolledContractKey
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.RLock()
		for j := range s.slots {
			slot := s.slots[j]
			if slot.state == storageEnrollStateReady {
				enrolled = append(enrolled, EnrolledContractKey{
					AccountID:  packEnrollAccountID(slot.id0, slot.id1, slot.id2),
					Generation: slot.generation,
				})
			}
		}
		s.mu.RUnlock()
	}

	numWords := len(t.filter.words)
	// Header: magic(8) + version(4) + solidBlock(8) + solidHash(32) + seed(8) + numBlocks(8) + enrolledCount(8) = 76B
	const headerSize = 8 + 4 + 8 + 32 + 8 + 8 + 8
	const enrolledEntrySize = 20 + 8
	totalSize := headerSize + numWords*8 + len(enrolled)*enrolledEntrySize + 4
	buf := make([]byte, totalSize)
	copy(buf[0:8], storageFilterSidecarMagic)
	binary.LittleEndian.PutUint32(buf[8:12], storageFilterSidecarVersion)
	binary.LittleEndian.PutUint64(buf[12:20], meta.SolidifiedBlock)
	copy(buf[20:52], meta.SolidifiedHash[:])
	binary.LittleEndian.PutUint64(buf[52:60], t.filter.seed)
	binary.LittleEndian.PutUint64(buf[60:68], t.filter.numBlocks)
	binary.LittleEndian.PutUint64(buf[68:76], uint64(len(enrolled)))

	off := headerSize
	for i := 0; i < numWords; i++ {
		w := atomic.LoadUint64(&t.filter.words[i])
		binary.LittleEndian.PutUint64(buf[off:off+8], w)
		off += 8
	}
	for _, rec := range enrolled {
		copy(buf[off:off+20], rec.AccountID[:])
		binary.LittleEndian.PutUint64(buf[off+20:off+28], rec.Generation)
		off += enrolledEntrySize
	}
	checksum := crc32.Checksum(buf[:off], codeSizeCRC32CTable)
	binary.LittleEndian.PutUint32(buf[off:off+4], checksum)
	return writeAtomicSidecarFile(path, ".sflt-*.tmp", buf)
}

// LoadEmptySloadTrackerFile loads and CRC32C-verifies a .sflt sidecar file.
func LoadEmptySloadTrackerFile(path string, autoEnrollThreshold uint64) (*EmptySloadTracker, StorageFilterMeta, error) {
	var meta StorageFilterMeta
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, meta, err
	}
	const headerSize = 8 + 4 + 8 + 32 + 8 + 8 + 8
	const enrolledEntrySize = 20 + 8
	if len(data) < headerSize+4 {
		return nil, meta, fmt.Errorf("%w: file too short (%d bytes)", ErrCorruptStorageFilterSidecar, len(data))
	}
	if string(data[0:8]) != storageFilterSidecarMagic {
		return nil, meta, fmt.Errorf("%w: bad magic %q", ErrCorruptStorageFilterSidecar, data[0:8])
	}
	if v := binary.LittleEndian.Uint32(data[8:12]); v != storageFilterSidecarVersion {
		return nil, meta, fmt.Errorf("%w: unsupported version %d", ErrCorruptStorageFilterSidecar, v)
	}
	payloadEnd := len(data) - 4
	wantCRC := binary.LittleEndian.Uint32(data[payloadEnd:])
	if gotCRC := crc32.Checksum(data[:payloadEnd], codeSizeCRC32CTable); gotCRC != wantCRC {
		return nil, meta, fmt.Errorf("%w: crc32c mismatch (got %#08x, want %#08x)", ErrCorruptStorageFilterSidecar, gotCRC, wantCRC)
	}
	meta.SolidifiedBlock = binary.LittleEndian.Uint64(data[12:20])
	copy(meta.SolidifiedHash[:], data[20:52])
	seed := binary.LittleEndian.Uint64(data[52:60])
	numBlocks := binary.LittleEndian.Uint64(data[60:68])
	enrolledCount := binary.LittleEndian.Uint64(data[68:76])
	if numBlocks == 0 || numBlocks > (1<<28) || enrolledCount > (1<<26) {
		return nil, meta, fmt.Errorf("%w: invalid dimensions blocks=%d enrolled=%d", ErrCorruptStorageFilterSidecar, numBlocks, enrolledCount)
	}
	numWords := numBlocks * storageFilterWordsPerBlock
	expectedLen := uint64(headerSize) + numWords*8 + enrolledCount*enrolledEntrySize + 4
	if uint64(len(data)) != expectedLen {
		return nil, meta, fmt.Errorf("%w: payload length %d != expected %d", ErrCorruptStorageFilterSidecar, len(data), expectedLen)
	}
	filter := newSolidifiedStorageFilterBlocks(numBlocks, seed)
	off := headerSize
	var setBitCount uint64
	for i := uint64(0); i < numWords; i++ {
		w := binary.LittleEndian.Uint64(data[off : off+8])
		filter.words[i] = w
		setBitCount += uint64(bits.OnesCount64(w))
		off += 8
	}
	filter.setBits.Store(setBitCount)
	tracker := NewEmptySloadTracker(filter, autoEnrollThreshold)
	for i := uint64(0); i < enrolledCount; i++ {
		var id common.AccountID
		copy(id[:], data[off:off+20])
		gen := binary.LittleEndian.Uint64(data[off+20 : off+28])
		id0, id1, id2 := unpackEnrollAccountID(id)
		tracker.setEnrollState(id0, id1, id2, gen, storageEnrollStateReady)
		off += enrolledEntrySize
	}
	return tracker, meta, nil
}

// Per-store EmptySloadTracker registry (cleanup-managed, isolated per store).
type storageFilterRegistryEntry struct {
	token   uint64
	tracker *EmptySloadTracker
}

var (
	storageFilterRegistryMu sync.RWMutex
	storageFilterRegistry   = make(map[uintptr]storageFilterRegistryEntry)
)

func unwrapUnderlyingStorageFilterTarget(store any) (target any, explicit *EmptySloadTracker) {
	cur := store
	for cur != nil {
		if p, ok := cur.(StorageFilterProvider); ok {
			if tr := p.StorageFilterTracker(); tr != nil && explicit == nil {
				explicit = tr
			}
		}
		switch v := cur.(type) {
		case *ChainDB:
			if v == nil {
				return nil, explicit
			}
			if v.KeyValueStore == nil {
				return v, explicit
			}
			cur = v.KeyValueStore
		case *DirectHistoryStore:
			if v == nil {
				return nil, explicit
			}
			v.mu.RLock()
			hot := v.hot
			v.mu.RUnlock()
			cur = hot
		case *stateHistorySnapshotDatabase:
			if v == nil {
				return nil, explicit
			}
			cur = v.source
		case *storageFilterStore:
			if v == nil {
				return nil, explicit
			}
			if v.tracker != nil && explicit == nil {
				explicit = v.tracker
			}
			cur = v.KeyValueStore
		case *storageFilterSnapshotStore:
			if v == nil {
				return nil, explicit
			}
			if v.tracker != nil && explicit == nil {
				explicit = v.tracker
			}
			cur = v.KeyValueStore
		case *codeSizeIndexStore:
			if v == nil {
				return nil, explicit
			}
			cur = v.KeyValueStore
		case *codeSizeIndexSnapshotStore:
			if v == nil {
				return nil, explicit
			}
			cur = v.KeyValueStore
		default:
			if u, ok := cur.(durableBaseUnwrapper); ok {
				next := u.DurableBaseReader()
				if !isTypedNil(next) && !sameInterfaceIdentity(next, cur) {
					cur = next
					continue
				}
			}
			return cur, explicit
		}
	}
	return nil, explicit
}

// AttachStorageFilterTracker associates tracker with store's underlying identity.
func AttachStorageFilterTracker(store any, tracker *EmptySloadTracker) {
	if store == nil {
		return
	}
	if cdb, ok := store.(*ChainDB); ok && cdb != nil {
		cdb.SetStorageFilterTracker(tracker)
		return
	}
	target, _ := unwrapUnderlyingStorageFilterTarget(store)
	ptr, ok := pointerIdentityForRegistry(target)
	if !ok {
		return
	}
	storageFilterRegistryMu.Lock()
	if tracker == nil {
		delete(storageFilterRegistry, ptr)
		storageFilterRegistryMu.Unlock()
		return
	}
	if len(storageFilterRegistry) > 4096 {
		clear(storageFilterRegistry)
	}
	token := codeSizeRegistryNextID.Add(1)
	storageFilterRegistry[ptr] = storageFilterRegistryEntry{token: token, tracker: tracker}
	storageFilterRegistryMu.Unlock()
	registerStoreCleanup(target, cleanupStorageFilterRegistryEntry, codeSizeCleanupKey{ptr: ptr, token: token})
}

func cleanupStorageFilterRegistryEntry(key codeSizeCleanupKey) {
	storageFilterRegistryMu.Lock()
	if cur, exists := storageFilterRegistry[key.ptr]; exists && cur.token == key.token {
		delete(storageFilterRegistry, key.ptr)
	}
	storageFilterRegistryMu.Unlock()
}

// DetachStorageFilterTracker removes any EmptySloadTracker binding for store.
func DetachStorageFilterTracker(store any) {
	AttachStorageFilterTracker(store, nil)
}

// StorageFilterTrackerFor resolves the EmptySloadTracker attached to store, or nil.
func StorageFilterTrackerFor(store any) *EmptySloadTracker {
	target, explicit := unwrapUnderlyingStorageFilterTarget(store)
	if explicit != nil {
		return explicit
	}
	ptr, ok := pointerIdentityForRegistry(target)
	if !ok {
		return nil
	}
	storageFilterRegistryMu.RLock()
	entry, found := storageFilterRegistry[ptr]
	storageFilterRegistryMu.RUnlock()
	if !found {
		return nil
	}
	return entry.tracker
}

// SetStorageFilterTracker attaches tracker to ChainDB and hooks durable writes.
func (db *ChainDB) SetStorageFilterTracker(tracker *EmptySloadTracker) {
	if db == nil {
		return
	}
	base := unwrapStorageFilterStore(db.KeyValueStore)
	if tracker == nil {
		db.KeyValueStore = base
		DetachStorageFilterTracker(base)
		return
	}
	db.KeyValueStore = WrapStoreWithStorageFilter(base, tracker)
	AttachStorageFilterTracker(base, tracker)
}

// StorageFilterTracker returns ChainDB's attached EmptySloadTracker, if any.
func (db *ChainDB) StorageFilterTracker() *EmptySloadTracker {
	if db == nil {
		return nil
	}
	return StorageFilterTrackerFor(db.KeyValueStore)
}

func unwrapStorageFilterStore(kv ethdb.KeyValueStore) ethdb.KeyValueStore {
	switch s := kv.(type) {
	case *storageFilterStore:
		return s.KeyValueStore
	case *storageFilterSnapshotStore:
		return s.KeyValueStore
	default:
		return kv
	}
}

// WrapStoreWithStorageFilter intercepts every durable Put and Batch.Write on
// store so newly solidified kv3- ContractStorage keys enter tracker.Filter()
// synchronously BEFORE blockbuffer retires the flushed layers, eliminating any
// race window between blockbuffer retirement and filter visibility.
func WrapStoreWithStorageFilter(store ethdb.KeyValueStore, tracker *EmptySloadTracker) ethdb.KeyValueStore {
	if store == nil || tracker == nil {
		return store
	}
	raw := unwrapStorageFilterStore(store)
	// Serialize rebind + Reset against concurrent EnrollAccountIDBounded /
	// ObserveContractProbe so an in-flight auto-enroll sampled on the old store
	// cannot populate bits or Ready state after Reset() completes on the new store.
	tracker.enrollSerializeMu.Lock()
	tracker.resetMu.Lock()
	tracker.boundStoreMu.Lock()
	prev := tracker.boundStore
	tracker.boundStore = raw
	tracker.boundStoreMu.Unlock()
	if !isTypedNil(prev) && !sameInterfaceIdentity(prev, raw) {
		tracker.rebindGen.Add(1)
		tracker.clearShardsAndFilterLocked()
	}
	tracker.writeHooked.Store(true)
	tracker.resetMu.Unlock()
	tracker.enrollSerializeMu.Unlock()
	AttachStorageFilterTracker(raw, tracker)

	base := storageFilterStore{KeyValueStore: raw, tracker: tracker}
	if _, ok := raw.(pointread.Snapshotter); ok {
		return &storageFilterSnapshotStore{storageFilterStore: base}
	}
	return &base
}

type storageFilterStore struct {
	ethdb.KeyValueStore
	tracker *EmptySloadTracker
}

func (s *storageFilterStore) StorageFilterTracker() *EmptySloadTracker { return s.tracker }

func (s *storageFilterStore) CodeSizeIndex() *CodeSizeIndex {
	if p, ok := s.KeyValueStore.(CodeSizeIndexProvider); ok {
		return p.CodeSizeIndex()
	}
	return nil
}

func (s *storageFilterStore) IsKeyNotFound(err error) bool {
	if c, ok := s.KeyValueStore.(keyNotFoundClassifier); ok {
		return c.IsKeyNotFound(err)
	}
	return false
}

func (s *storageFilterStore) GetWithPresence(key []byte) ([]byte, bool, error) {
	if r, ok := s.KeyValueStore.(interface {
		GetWithPresence([]byte) ([]byte, bool, error)
	}); ok {
		return r.GetWithPresence(key)
	}
	return readPresentValue(s.KeyValueStore, key, "storage filter store")
}

func (s *storageFilterStore) GetPrefixedHash8(prefix []byte, hash [32]byte) (val [8]byte, valLen int, found bool, err error) {
	if fast, ok := s.KeyValueStore.(pointread.PrefixedHash8Reader); ok {
		return fast.GetPrefixedHash8(prefix, hash)
	}
	var keyBuf [64]byte
	var key []byte
	need := len(prefix) + len(hash)
	if need <= len(keyBuf) {
		n := copy(keyBuf[:], prefix)
		copy(keyBuf[n:], hash[:])
		key = keyBuf[:need]
	} else {
		key = make([]byte, need)
		n := copy(key, prefix)
		copy(key[n:], hash[:])
	}
	data, ok, err := s.GetWithPresence(key)
	if err != nil || !ok {
		return val, 0, false, err
	}
	valLen = len(data)
	if valLen == len(val) {
		copy(val[:], data)
	}
	return val, valLen, true, nil
}

func (s *storageFilterStore) View(key []byte, fn func([]byte) error) error {
	if v, ok := s.KeyValueStore.(interface {
		View([]byte, func([]byte) error) error
	}); ok {
		return v.View(key, fn)
	}
	val, err := s.KeyValueStore.Get(key)
	if err != nil {
		return err
	}
	return fn(val)
}

func (s *storageFilterStore) Put(key, value []byte) error {
	// Hold resetMu.RLock across filter insert + durable Put so Reset and
	// enrollment snapshots never observe a partial state.
	s.tracker.resetMu.RLock()
	defer s.tracker.resetMu.RUnlock()
	s.tracker.ObserveSolidifiedKVWrite(key)
	return s.KeyValueStore.Put(key, value)
}

func (s *storageFilterStore) PutOwnedValue(key, value []byte) error {
	s.tracker.resetMu.RLock()
	defer s.tracker.resetMu.RUnlock()
	s.tracker.ObserveSolidifiedKVWrite(key)
	if w, ok := s.KeyValueStore.(ownedValueWriter); ok {
		return w.PutOwnedValue(key, value)
	}
	return s.KeyValueStore.Put(key, value)
}

func (s *storageFilterStore) PutOwnedKeyValue(key, value []byte) error {
	s.tracker.resetMu.RLock()
	defer s.tracker.resetMu.RUnlock()
	s.tracker.ObserveSolidifiedKVWrite(key)
	if w, ok := s.KeyValueStore.(ownedKeyValueWriter); ok {
		return w.PutOwnedKeyValue(key, value)
	}
	if w, ok := s.KeyValueStore.(ownedValueWriter); ok {
		return w.PutOwnedValue(key, value)
	}
	return s.KeyValueStore.Put(key, value)
}

func (s *storageFilterStore) PutStateKVLatest(prefix []byte, accountID common.AccountID, generation uint64, domain uint16, logicalKey, value []byte) error {
	s.tracker.resetMu.RLock()
	defer s.tracker.resetMu.RUnlock()
	if kvdomains.KVDomain(domain) == kvdomains.ContractStorage && bytes.Equal(prefix, stateKVLatestPrefix) {
		s.tracker.ObserveSolidifiedStoragePut(accountID, generation, logicalKey)
	}
	if w, ok := s.KeyValueStore.(stateKVLatestStructuredWriter); ok {
		return w.PutStateKVLatest(prefix, accountID, generation, domain, logicalKey, value)
	}
	var k []byte
	k = append(k, prefix...)
	k = append(k, accountID[:]...)
	k = binary.BigEndian.AppendUint64(k, generation)
	k = binary.BigEndian.AppendUint16(k, domain)
	k = append(k, logicalKey...)
	return s.KeyValueStore.Put(k, value)
}

func (s *storageFilterStore) PutStateKVLatestOwnedValue(prefix []byte, accountID common.AccountID, generation uint64, domain uint16, logicalKey, value []byte) error {
	s.tracker.resetMu.RLock()
	defer s.tracker.resetMu.RUnlock()
	if kvdomains.KVDomain(domain) == kvdomains.ContractStorage && bytes.Equal(prefix, stateKVLatestPrefix) {
		s.tracker.ObserveSolidifiedStoragePut(accountID, generation, logicalKey)
	}
	if w, ok := s.KeyValueStore.(stateKVLatestStructuredOwnedWriter); ok {
		return w.PutStateKVLatestOwnedValue(prefix, accountID, generation, domain, logicalKey, value)
	}
	if w, ok := s.KeyValueStore.(stateKVLatestStructuredWriter); ok {
		return w.PutStateKVLatest(prefix, accountID, generation, domain, logicalKey, value)
	}
	var k []byte
	k = append(k, prefix...)
	k = append(k, accountID[:]...)
	k = binary.BigEndian.AppendUint64(k, generation)
	k = binary.BigEndian.AppendUint16(k, domain)
	k = append(k, logicalKey...)
	return s.KeyValueStore.Put(k, value)
}

func (s *storageFilterStore) DeleteStateKVLatest(prefix []byte, accountID common.AccountID, generation uint64, domain uint16, logicalKey []byte) error {
	if w, ok := s.KeyValueStore.(stateKVLatestStructuredWriter); ok {
		return w.DeleteStateKVLatest(prefix, accountID, generation, domain, logicalKey)
	}
	var k []byte
	k = append(k, prefix...)
	k = append(k, accountID[:]...)
	k = binary.BigEndian.AppendUint64(k, generation)
	k = binary.BigEndian.AppendUint16(k, domain)
	k = append(k, logicalKey...)
	return s.KeyValueStore.Delete(k)
}

func (s *storageFilterStore) Unwrap() ethdb.KeyValueStore { return s.KeyValueStore }

func (s *storageFilterStore) GetReturnsOwnedBytes() bool {
	if owned, ok := s.KeyValueStore.(pointread.OwnedKeyValueReader); ok {
		return owned.GetReturnsOwnedBytes()
	}
	return false
}

func (s *storageFilterStore) Path() string {
	if p, ok := s.KeyValueStore.(interface{ Path() string }); ok {
		return p.Path()
	}
	return ""
}

func (s *storageFilterStore) SeekPrefix(prefix, start []byte) ([]byte, []byte, bool, error) {
	if seeker, ok := s.KeyValueStore.(pointread.PrefixSeeker); ok {
		return seeker.SeekPrefix(prefix, start)
	}
	it := s.NewIterator(prefix, start)
	defer it.Release()
	if !it.Next() {
		return nil, nil, false, it.Error()
	}
	return bytes.Clone(it.Key()), bytes.Clone(it.Value()), true, it.Error()
}

func (s *storageFilterStore) DeleteRange(start, end []byte) error {
	rd, ok := s.KeyValueStore.(ethdb.KeyValueRangeDeleter)
	if !ok {
		return errors.New("rawdb: underlying store does not support DeleteRange")
	}
	return rd.DeleteRange(start, end)
}

func (s *storageFilterStore) EstimateDiskUsage(start, end []byte) (uint64, error) {
	estimator, ok := s.KeyValueStore.(interface {
		EstimateDiskUsage([]byte, []byte) (uint64, error)
	})
	if !ok {
		return 0, errors.New("rawdb: disk usage estimates unsupported")
	}
	return estimator.EstimateDiskUsage(start, end)
}

func (s *storageFilterStore) MaintenancePressure() maintenance.StoragePressure {
	if sampler, ok := s.KeyValueStore.(interface {
		MaintenancePressure() maintenance.StoragePressure
	}); ok {
		return sampler.MaintenancePressure()
	}
	return maintenance.StoragePressure{}
}

func (s *storageFilterStore) NewBatch() ethdb.Batch {
	return &storageFilterBatch{Batch: s.KeyValueStore.NewBatch(), tracker: s.tracker}
}

func (s *storageFilterStore) NewBatchWithSize(size int) ethdb.Batch {
	return &storageFilterBatch{Batch: s.KeyValueStore.NewBatchWithSize(size), tracker: s.tracker}
}

func (s *storageFilterStore) NewSplitBatchWithSize(hotSize, historySize int) ethdb.Batch {
	if splitter, ok := s.KeyValueStore.(interface {
		NewSplitBatchWithSize(hotSize, historySize int) ethdb.Batch
	}); ok {
		return &storageFilterBatch{Batch: splitter.NewSplitBatchWithSize(hotSize, historySize), tracker: s.tracker}
	}
	return s.NewBatchWithSize(hotSize + historySize)
}

func (s *storageFilterStore) SupportsKeyValueSnapshots() bool {
	return pointread.SupportsKeyValueSnapshots(s.KeyValueStore)
}

type storageFilterSnapshotStore struct {
	storageFilterStore
}

var (
	_ pointread.PrefixedHash8Reader = (*storageFilterStore)(nil)
	_ pointread.PrefixedHash8Reader = (*storageFilterSnapshotStore)(nil)
)

func (s *storageFilterSnapshotStore) NewPointReadSnapshot() (pointread.Snapshot, error) {
	return s.KeyValueStore.(pointread.Snapshotter).NewPointReadSnapshot()
}

func (s *storageFilterSnapshotStore) NewPointReadSnapshotWithCapacity(cursors int) (pointread.Snapshot, error) {
	if capSnap, ok := s.KeyValueStore.(pointread.CapacitySnapshotter); ok {
		return capSnap.NewPointReadSnapshotWithCapacity(cursors)
	}
	return s.KeyValueStore.(pointread.Snapshotter).NewPointReadSnapshot()
}

func (s *storageFilterSnapshotStore) NewPointReadView() (pointread.View, error) {
	if v, ok := s.KeyValueStore.(pointread.Viewer); ok {
		return v.NewPointReadView()
	}
	return nil, pointread.ErrKeyValueSnapshotUnsupported
}

func (s *storageFilterSnapshotStore) NewKeyValueSnapshot() (pointread.KeyValueSnapshot, error) {
	if kvSnap, ok := s.KeyValueStore.(pointread.KeyValueSnapshotter); ok {
		return kvSnap.NewKeyValueSnapshot()
	}
	return nil, pointread.ErrKeyValueSnapshotUnsupported
}

func (s *storageFilterSnapshotStore) SeekPrefixBefore(prefix, upper []byte) ([]byte, []byte, bool, error) {
	return pointread.SeekBefore(s.KeyValueStore, prefix, upper)
}

type storageFilterBatch struct {
	ethdb.Batch
	tracker *EmptySloadTracker
	keySlab []byte
	offsets []uint32
}

func (b *storageFilterBatch) recordPut(key []byte) {
	headerLen := len(stateKVLatestPrefix) + common.AccountIDLength + 8 + 2
	if len(key) <= headerLen || !bytes.HasPrefix(key, stateKVLatestPrefix) {
		return
	}
	domainOff := len(stateKVLatestPrefix) + common.AccountIDLength + 8
	if kvdomains.KVDomain(binary.BigEndian.Uint16(key[domainOff:headerLen])) != kvdomains.ContractStorage {
		return
	}
	if len(b.offsets) == 0 {
		b.offsets = append(b.offsets, 0)
	}
	b.keySlab = append(b.keySlab, key...)
	b.offsets = append(b.offsets, uint32(len(b.keySlab)))
}

func (b *storageFilterBatch) recordPutString(key string) {
	prefixStr := string(stateKVLatestPrefix)
	headerLen := len(prefixStr) + common.AccountIDLength + 8 + 2
	if len(key) <= headerLen || !strings.HasPrefix(key, prefixStr) {
		return
	}
	domainOff := len(prefixStr) + common.AccountIDLength + 8
	hi := uint16(key[domainOff])<<8 | uint16(key[domainOff+1])
	if kvdomains.KVDomain(hi) != kvdomains.ContractStorage {
		return
	}
	if len(b.offsets) == 0 {
		b.offsets = append(b.offsets, 0)
	}
	b.keySlab = append(b.keySlab, key...)
	b.offsets = append(b.offsets, uint32(len(b.keySlab)))
}

func (b *storageFilterBatch) Put(key, value []byte) error {
	if err := b.Batch.Put(key, value); err != nil {
		return err
	}
	b.recordPut(key)
	return nil
}

func (b *storageFilterBatch) PutString(key string, value []byte) error {
	var err error
	if sw, ok := b.Batch.(interface{ PutString(string, []byte) error }); ok {
		err = sw.PutString(key, value)
	} else {
		err = b.Batch.Put([]byte(key), value)
	}
	if err != nil {
		return err
	}
	b.recordPutString(key)
	return nil
}

func (b *storageFilterBatch) PutOwnedValue(key, value []byte) error {
	return b.Put(key, value)
}

func (b *storageFilterBatch) PutStringOwnedValue(key string, value []byte) error {
	return b.PutString(key, value)
}

func (b *storageFilterBatch) PutOwnedKeyValue(key, value []byte) error {
	return b.Put(key, value)
}

func (b *storageFilterBatch) PutValueFunc(key []byte, valueLen int, fill func([]byte) error) error {
	if pvf, ok := b.Batch.(interface {
		PutValueFunc([]byte, int, func([]byte) error) error
	}); ok {
		if err := pvf.PutValueFunc(key, valueLen, fill); err != nil {
			return err
		}
		b.recordPut(key)
		return nil
	}
	val := make([]byte, valueLen)
	if err := fill(val); err != nil {
		return err
	}
	return b.Put(key, val)
}

func (b *storageFilterBatch) DeleteString(key string) error {
	if sw, ok := b.Batch.(interface{ DeleteString(string) error }); ok {
		return sw.DeleteString(key)
	}
	return b.Batch.Delete([]byte(key))
}

func (b *storageFilterBatch) DeleteRange(start, end []byte) error {
	rd, ok := b.Batch.(ethdb.KeyValueRangeDeleter)
	if !ok {
		return errors.New("rawdb: underlying batch does not support DeleteRange")
	}
	return rd.DeleteRange(start, end)
}

func (b *storageFilterBatch) Write() error {
	// Hold resetMu.RLock across filter publication AND durable batch commit so
	// neither Reset nor a new contract enrollment snapshot can observe a key in
	// neither Pebble nor the monotonic filter.
	b.tracker.resetMu.RLock()
	defer b.tracker.resetMu.RUnlock()
	for i := 0; i+1 < len(b.offsets); i++ {
		start, end := b.offsets[i], b.offsets[i+1]
		b.tracker.ObserveSolidifiedKVWrite(b.keySlab[start:end])
	}
	return b.Batch.Write()
}

func (b *storageFilterBatch) Reset() {
	b.Batch.Reset()
	b.keySlab = b.keySlab[:0]
	b.offsets = b.offsets[:0]
}

func (b *storageFilterBatch) Close() {
	if closer, ok := b.Batch.(interface{ Close() }); ok {
		closer.Close()
	}
	b.keySlab = b.keySlab[:0]
	b.offsets = b.offsets[:0]
}

// memoryStateKVLatestProber checks in-memory unsolidified layers + baseReadCache
// without touching Pebble. Implemented by *blockbuffer.Buffer and
// *blockbuffer.StorageReadScope without exposing physical schema prefixes outside rawdb.
type memoryStateKVLatestProber interface {
	ProbeStateKVLatestMemory(prefix []byte, accountID common.AccountID, generation uint64, domain uint16, logicalKey []byte) (resolved bool, valid bool)
}

func isTypedNil(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	return !rv.IsValid() || (rv.Kind() == reflect.Pointer && rv.IsNil())
}

func sameInterfaceIdentity(a, b any) (eq bool) {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	if ta != tb || !ta.Comparable() {
		return false
	}
	// Structs containing interface fields report ta.Comparable() == true at
	// static type level, yet Go panics on a == b if any embedded interface
	// field holds a dynamic non-comparable value (slice/map/func).
	defer func() {
		if recover() != nil {
			eq = false
		}
	}()
	return a == b
}

// verifyAndProbeReaderChainToTracker walks every wrapper hop from start down to
// tracker's exact hooked durable store, probing every in-memory overlay
// (*blockbuffer.Buffer / *blockbuffer.StorageReadScope, including nested
// parent buffers used by BuildBlock and rewind walks). Fails closed (false) on
// any unknown wrapper, broken link, or unverified terminal store.
func verifyAndProbeReaderChainToTracker(start any, tracker *EmptySloadTracker, accountID common.AccountID, generation uint64, logicalKey []byte) bool {
	if isTypedNil(start) || tracker == nil {
		return false
	}
	tracker.boundStoreMu.RLock()
	boundStore := tracker.boundStore
	tracker.boundStoreMu.RUnlock()
	immutableSafe := tracker.immutableSafe.Load()

	cur := start
	for depth := 0; depth < 32 && !isTypedNil(cur); depth++ {
		if boundStore != nil && sameInterfaceIdentity(cur, boundStore) {
			return true
		}
		switch v := cur.(type) {
		case *storageFilterStore:
			if v.tracker != tracker {
				return false
			}
			cur = v.KeyValueStore
			continue
		case *storageFilterSnapshotStore:
			if v.tracker != tracker {
				return false
			}
			cur = v.KeyValueStore
			continue
		case *codeSizeIndexStore:
			cur = v.KeyValueStore
			continue
		case *codeSizeIndexSnapshotStore:
			cur = v.KeyValueStore
			continue
		case *ChainDB:
			if v.KeyValueStore == nil {
				return false
			}
			cur = v.KeyValueStore
			continue
		case *DirectHistoryStore:
			v.mu.RLock()
			hot := v.hot
			v.mu.RUnlock()
			if hot == nil {
				return false
			}
			cur = hot
			continue
		case *stateHistorySnapshotDatabase:
			if v.source == nil {
				return false
			}
			cur = v.source
			continue
		}
		if prober, ok := cur.(memoryStateKVLatestProber); ok {
			resolved, valid := prober.ProbeStateKVLatestMemory(stateKVLatestPrefix, accountID, generation, uint16(kvdomains.ContractStorage), logicalKey)
			if !valid || resolved {
				return false
			}
			unwrapper, hasBase := cur.(durableBaseUnwrapper)
			if !hasBase {
				return false
			}
			next := unwrapper.DurableBaseReader()
			if isTypedNil(next) || sameInterfaceIdentity(next, cur) {
				return false
			}
			cur = next
			continue
		}
		// Unknown wrapper hop: only allow terminal immutable-snapshot stores
		// explicitly registered with SetImmutableSnapshotSafe(true).
		if immutableSafe && StorageFilterTrackerFor(cur) == tracker {
			if _, hasUnwrap := cur.(durableBaseUnwrapper); !hasUnwrap {
				return true
			}
		}
		return false
	}
	return false
}

// DefinitelyAbsentSolidifiedContractStorage returns true ONLY when:
//  1. A write-hooked (or immutable-snapshot-safe) EmptySloadTracker is attached
//     to indexReader's underlying durable store,
//  2. (owner.AccountID(), generation) has completed full solidified prefix enrollment,
//  3. Every hop in the reader chain (including nested *blockbuffer.Buffer parents)
//     is a recognized wrapper confirming the key is neither staged nor tombstoned
//     and terminating at the exact hooked durable store, AND
//  4. SolidifiedStorageFilter is non-saturated and proves 0% chance of existence.
//
// Any uncertainty returns false so callers fall through to normal lookup.
func DefinitelyAbsentSolidifiedContractStorage(indexReader ethdb.KeyValueReader, scopeProber any, owner common.Address, generation uint64, logicalKey []byte) bool {
	if indexReader == nil || len(logicalKey) == 0 {
		return false
	}
	tracker := StorageFilterTrackerFor(indexReader)
	if tracker == nil || !tracker.IsSafeForNegativeReads() {
		return false
	}
	accountID := owner.AccountID()
	if !tracker.IsEnrolled(accountID, generation) {
		if !tracker.ObserveContractProbe(accountID, generation) {
			return false
		}
	}
	rebindGen := tracker.rebindGen.Load()
	if !isTypedNil(scopeProber) {
		if !verifyAndProbeReaderChainToTracker(scopeProber, tracker, accountID, generation, logicalKey) {
			return false
		}
	}
	if !verifyAndProbeReaderChainToTracker(indexReader, tracker, accountID, generation, logicalKey) {
		return false
	}
	return tracker.definitelyAbsentInSolidifiedAtGen(accountID, generation, logicalKey, rebindGen)
}

// StorageFilterHasGoPointers reports whether either SolidifiedStorageFilter's
// word slice elements or EmptySloadTracker's enrollment slot structs contain Go
// pointers (must always be false so both structures stay 100% GC-invisible).
func StorageFilterHasGoPointers() bool {
	return typeContainsGoPointers(reflect.TypeFor[uint64]()) ||
		typeContainsGoPointers(reflect.TypeFor[storageEnrollSlot]())
}
