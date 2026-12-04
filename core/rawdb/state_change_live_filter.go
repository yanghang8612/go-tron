package rawdb

import (
	"crypto/sha256"
	"encoding/binary"
	"sync"
	"sync/atomic"
)

// DefaultStateChangeLivePostingFilterBytes is the default 32 MiB Bloom filter
// size (268,435,456 bits, k=4) used to record surviving posting hashes during a
// full sequential posting sweep so the subsequent directory sweep runs without
// per-row Pebble SeekPrefix point reads.
const DefaultStateChangeLivePostingFilterBytes = 32 << 20

// StateChangeLivePostingFilter is a bounded, lock-free Bloom filter over 32-byte
// SHA-256 posting key hashes. Because a Bloom filter has zero false negatives,
// directory GC may safely delete a directory row whose hash is absent while
// conservatively retaining any row whose hash is present (including false
// positives).
//
// All methods are safe for concurrent use without locks.
type StateChangeLivePostingFilter struct {
	words   []atomic.Uint64
	numBits uint64
	mask    uint64 // non-zero iff numBits is a power of two
	entries atomic.Uint64
}

// NewStateChangeLivePostingFilter allocates a lock-free live-posting Bloom
// filter sized to sizeBytes (rounded up to an 8-byte word boundary; defaults to
// DefaultStateChangeLivePostingFilterBytes when sizeBytes <= 0).
func NewStateChangeLivePostingFilter(sizeBytes int) *StateChangeLivePostingFilter {
	if sizeBytes <= 0 {
		sizeBytes = DefaultStateChangeLivePostingFilterBytes
	}
	wordCount := (sizeBytes + 7) / 8
	if wordCount < 1 {
		wordCount = 1
	}
	numBits := uint64(wordCount) * 64
	var mask uint64
	if numBits&(numBits-1) == 0 {
		mask = numBits - 1
	}
	return &StateChangeLivePostingFilter{
		words:   make([]atomic.Uint64, wordCount),
		numBits: numBits,
		mask:    mask,
	}
}

func (f *StateChangeLivePostingFilter) bitIndex(h uint64) uint64 {
	if f.mask != 0 {
		return h & f.mask
	}
	return h % f.numBits
}

func (f *StateChangeLivePostingFilter) setBit(bit uint64) bool {
	wordIdx := bit >> 6
	bitMask := uint64(1) << (bit & 63)
	if f.words[wordIdx].Load()&bitMask != 0 {
		return false
	}
	return f.words[wordIdx].Or(bitMask)&bitMask == 0
}

func (f *StateChangeLivePostingFilter) hasBit(bit uint64) bool {
	wordIdx := bit >> 6
	bitMask := uint64(1) << (bit & 63)
	return f.words[wordIdx].Load()&bitMask != 0
}

// AddHash records a 32-byte SHA-256 posting hash using k=4 independent 64-bit
// slices directly from the digest with zero additional hashing.
func (f *StateChangeLivePostingFilter) AddHash(hash [sha256.Size]byte) {
	if f == nil || f.numBits == 0 {
		return
	}
	h0 := binary.LittleEndian.Uint64(hash[0:8])
	h1 := binary.LittleEndian.Uint64(hash[8:16])
	h2 := binary.LittleEndian.Uint64(hash[16:24])
	h3 := binary.LittleEndian.Uint64(hash[24:32])

	changed := f.setBit(f.bitIndex(h0))
	if f.setBit(f.bitIndex(h1)) {
		changed = true
	}
	if f.setBit(f.bitIndex(h2)) {
		changed = true
	}
	if f.setBit(f.bitIndex(h3)) {
		changed = true
	}
	if changed {
		f.entries.Add(1)
	}
}

// MayContainHash reports whether hash may have been added to the filter.
// A nil receiver fails closed by returning true.
func (f *StateChangeLivePostingFilter) MayContainHash(hash [sha256.Size]byte) bool {
	if f == nil || f.numBits == 0 {
		return true
	}
	h0 := binary.LittleEndian.Uint64(hash[0:8])
	if !f.hasBit(f.bitIndex(h0)) {
		return false
	}
	h1 := binary.LittleEndian.Uint64(hash[8:16])
	if !f.hasBit(f.bitIndex(h1)) {
		return false
	}
	h2 := binary.LittleEndian.Uint64(hash[16:24])
	if !f.hasBit(f.bitIndex(h2)) {
		return false
	}
	h3 := binary.LittleEndian.Uint64(hash[24:32])
	return f.hasBit(f.bitIndex(h3))
}

// AddPostingKey extracts the 32-byte SHA-256 hash from a valid physical
// state-change posting key and adds it to the filter. Non-posting or malformed
// keys are ignored.
func (f *StateChangeLivePostingFilter) AddPostingKey(key []byte) {
	if f == nil || !IsValidStateChangePostingCursor(key) {
		return
	}
	var hash [sha256.Size]byte
	copy(hash[:], key[len(stateChangePostingPrefix):len(stateChangePostingPrefix)+sha256.Size])
	f.AddHash(hash)
}

// Entries returns the count of AddHash insertions that set at least one new
// bit (an approximate distinct-hash count that never exceeds true unique keys).
func (f *StateChangeLivePostingFilter) Entries() uint64 {
	if f == nil {
		return 0
	}
	return f.entries.Load()
}

// Bytes returns the backing bitset size in bytes.
func (f *StateChangeLivePostingFilter) Bytes() int {
	if f == nil {
		return 0
	}
	return len(f.words) * 8
}

var (
	livePostingFiltersMu sync.Mutex
	livePostingFilters   atomic.Pointer[[]*StateChangeLivePostingFilter]
)

// RegisterLivePostingFilter installs f into the process-wide posting write
// observer list so every live-block and bulk-ETL posting write atomically marks
// its 32-byte hash in f. Concurrent tests may register independent filters
// without interference. The returned unregister closure is idempotent.
func RegisterLivePostingFilter(f *StateChangeLivePostingFilter) func() {
	if f == nil {
		return func() {}
	}
	livePostingFiltersMu.Lock()
	var next []*StateChangeLivePostingFilter
	if cur := livePostingFilters.Load(); cur != nil {
		next = make([]*StateChangeLivePostingFilter, 0, len(*cur)+1)
		next = append(next, *cur...)
	} else {
		next = make([]*StateChangeLivePostingFilter, 0, 1)
	}
	next = append(next, f)
	livePostingFilters.Store(&next)
	livePostingFiltersMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			livePostingFiltersMu.Lock()
			defer livePostingFiltersMu.Unlock()
			cur := livePostingFilters.Load()
			if cur == nil || len(*cur) == 0 {
				return
			}
			filtered := make([]*StateChangeLivePostingFilter, 0, len(*cur))
			removed := false
			for _, candidate := range *cur {
				if !removed && candidate == f {
					removed = true
					continue
				}
				filtered = append(filtered, candidate)
			}
			if len(filtered) == 0 {
				livePostingFilters.Store(nil)
			} else {
				livePostingFilters.Store(&filtered)
			}
		})
	}
}

// ObserveStateChangePostingWrite notifies every active live-posting filter that
// a posting frame for hash is being written. When no sweep is active this is a
// single atomic pointer load.
func ObserveStateChangePostingWrite(hash [sha256.Size]byte) {
	active := livePostingFilters.Load()
	if active == nil {
		return
	}
	for _, f := range *active {
		f.AddHash(hash)
	}
}

// IsLivePostingFilterRegistered reports whether f is currently installed in the
// active write observer list.
func IsLivePostingFilterRegistered(f *StateChangeLivePostingFilter) bool {
	if f == nil {
		return false
	}
	active := livePostingFilters.Load()
	if active == nil {
		return false
	}
	for _, candidate := range *active {
		if candidate == f {
			return true
		}
	}
	return false
}
