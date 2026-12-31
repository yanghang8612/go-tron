package blockbuffer

import (
	"hash/maphash"
	"sync/atomic"
	"unsafe"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

const (
	layerBloomBitsPerKey = 12
	layerBloomMinBits    = 64
	// Segments turn a committed-stack miss from one atomic Bloom probe per layer
	// into one probe per complete group. Mainnet's solidification line normally
	// trails the head by about 19 blocks, so eight yields two useful groups plus
	// a short tail; a 32-layer group never formed in production.
	layerBloomSegmentSize = 8

	// Compile-time check that every rawdb.PhysicalKeyFamily fits in bits 0..28,
	// leaving bits 29..31 for segment/layer control flags.
	_ = uint32(29 - rawdb.PhysicalKeyFamilyCount)

	layerSegmentReady           uint32 = 1 << 29
	layerSegmentHasRangeDeletes uint32 = 1 << 30
	// layerKeyClassTracked marks layers created through BeginBlock whose
	// mutators maintain keyClassMask unconditionally. Hand-built test layers
	// leave bit 31 zero and are never skipped by keyClassMask.
	layerKeyClassTracked uint32 = 1 << 31
	layerKeyClassAll     uint32 = (1 << 29) - 1
)

var (
	// Hot physical prefixes sourced exclusively from rawdb.StateCommitmentSourcePrefixes()
	// and classified via rawdb.ClassifyPhysicalKeyString at init time so blockbuffer
	// never duplicates schema prefix literals while keeping KVLatest/AccountLatest/
	// KVGeneration classification inline (~1 ns).
	fastAccountLatestPrefix string
	fastAccountLatestBit    uint32
	fastKVGenerationPrefix  string
	fastKVGenerationBit     uint32
	fastKVLatestPrefix      string
	fastKVLatestBit         uint32
)

func init() {
	prefixes := rawdb.StateCommitmentSourcePrefixes()
	if len(prefixes) >= 3 {
		fastAccountLatestPrefix = string(prefixes[0])
		fastAccountLatestBit = uint32(1) << uint32(rawdb.ClassifyPhysicalKeyString(fastAccountLatestPrefix+"0"))
		fastKVGenerationPrefix = string(prefixes[1])
		fastKVGenerationBit = uint32(1) << uint32(rawdb.ClassifyPhysicalKeyString(fastKVGenerationPrefix+"0"))
		fastKVLatestPrefix = string(prefixes[2])
		fastKVLatestBit = uint32(1) << uint32(rawdb.ClassifyPhysicalKeyString(fastKVLatestPrefix+"0"))
	}
}

func layerKeyClassBitString(key string) uint32 {
	if len(fastKVLatestPrefix) > 0 && len(key) >= len(fastKVLatestPrefix) && len(key) != common.HashLength && key[:len(fastKVLatestPrefix)] == fastKVLatestPrefix {
		return fastKVLatestBit
	}
	if len(fastAccountLatestPrefix) > 0 && len(key) >= len(fastAccountLatestPrefix) && key[:len(fastAccountLatestPrefix)] == fastAccountLatestPrefix {
		return fastAccountLatestBit
	}
	if len(fastKVGenerationPrefix) > 0 && len(key) >= len(fastKVGenerationPrefix) && key[:len(fastKVGenerationPrefix)] == fastKVGenerationPrefix {
		return fastKVGenerationBit
	}
	return uint32(1) << uint32(rawdb.ClassifyPhysicalKeyString(key))
}

func layerKeyClassBitBytes(key []byte) uint32 {
	if len(key) == 0 {
		return uint32(1) << uint32(rawdb.ClassifyPhysicalKeyString(""))
	}
	return layerKeyClassBitString(unsafe.String(unsafe.SliceData(key), len(key)))
}

// layerBloom is an immutable-size, atomically additive filter for one
// committed layer. False positives fall through to the authoritative sharded
// maps; false negatives are forbidden.
type layerBloom struct {
	words    []atomic.Uint64
	wordMask uint64
}

// layerBloomSegment is shared by one consecutive, complete group of committed
// layers. first/last validate that every member is still present in a read
// view before lookupLayersNewest skips the group. A reorg or prefix flush that
// removes any member therefore degrades to ordinary per-layer probes instead
// of risking a false negative.
type layerBloomSegment struct {
	first *layer
	last  *layer
	size  int
	bloom *layerBloom
	// keyClassMask packs physical key family bits (0..28), layerSegmentReady
	// (bit 29), layerSegmentHasRangeDeletes (bit 30), and layerKeyClassTracked
	// (bit 31) into one atomic word so lookup checks ready, range-delete, and
	// key-family eligibility with a single atomic load.
	keyClassMask atomic.Uint32
}

func (s *layerBloomSegment) isReady() bool {
	return s != nil && s.keyClassMask.Load()&layerSegmentReady != 0
}

func (s *layerBloomSegment) hasRangeDelete() bool {
	return s != nil && s.keyClassMask.Load()&layerSegmentHasRangeDeletes != 0
}

func newLayerBloom(keys int) *layerBloom {
	if keys < 0 {
		return nil
	}
	target := keys * layerBloomBitsPerKey
	bits := layerBloomMinBits
	for bits < target {
		bits <<= 1
	}
	return &layerBloom{
		words:    make([]atomic.Uint64, bits/64),
		wordMask: uint64(bits/64 - 1),
	}
}

// The Bloom is process-local and rebuilt from authoritative layer maps, so its
// hash does not need a stable cross-process encoding. maphash uses the runtime's
// hardware-accelerated string/byte hash while one shared seed preserves exact
// byte/string parity for build, late-write and lookup paths.
var layerBloomHashSeed = maphash.MakeSeed()

func layerBloomHashBytes(key []byte) uint64 { return maphash.Bytes(layerBloomHashSeed, key) }

func layerBloomHashString(key string) uint64 { return maphash.String(layerBloomHashSeed, key) }

// A probe's two bits are common to every layer and segment. Only the word
// index depends on the size of the individual filter.
type layerBloomProbe struct {
	hash    uint64
	bitMask uint64
}

// makeLayerBloomProbe sets two distinct bits even for hash zero.
func (p layerBloomProbe) isValid() bool { return p.bitMask != 0 }

func makeLayerBloomProbe(hash uint64) layerBloomProbe {
	// A blocked Bloom keeps both probes in one 64-bit word. One atomic load can
	// therefore test both bits, while 12 bits/key retains the same approximate
	// false-positive rate as two independent probes across the full bitset.
	// maphash already returns uniformly mixed 64-bit output: use disjoint high
	// bit fields for the two probes and low bits for the word, avoiding a second
	// Murmur finalizer on every lookup and insertion.
	firstBit := (hash >> 32) & 63
	secondBit := (hash >> 38) & 63
	if secondBit == firstBit {
		secondBit = (secondBit + 1) & 63
	}
	return layerBloomProbe{hash: hash, bitMask: uint64(1)<<firstBit | uint64(1)<<secondBit}
}

func (b *layerBloom) addHash(hash uint64) {
	b.addProbe(makeLayerBloomProbe(hash))
}

func (b *layerBloom) addProbe(probe layerBloomProbe) {
	if b == nil {
		return
	}
	word := probe.hash & b.wordMask
	b.words[word].Or(probe.bitMask)
}

func (b *layerBloom) mayContainHash(hash uint64) bool {
	return b.mayContainProbe(makeLayerBloomProbe(hash))
}

func (b *layerBloom) mayContainProbe(probe layerBloomProbe) bool {
	if b == nil {
		return true
	}
	word := probe.hash & b.wordMask
	return b.words[word].Load()&probe.bitMask == probe.bitMask
}

// buildBloom freezes the filter size at promotion time. It holds every shard
// lock while publishing the pointer so a late batch write either contributes
// to this initial scan or observes the published filter and atomically adds its
// key before making the map mutation visible.
func (l *layer) buildBloom() {
	if l == nil || l.bloom.Load() != nil {
		return
	}
	for i := range l.shards {
		l.shards[i].mu.Lock()
	}
	defer func() {
		for i := len(l.shards) - 1; i >= 0; i-- {
			l.shards[i].mu.Unlock()
		}
	}()

	keys := 0
	for i := range l.shards {
		keys += len(l.shards[i].writes) + len(l.shards[i].deletes)
	}
	bloom := newLayerBloom(keys)
	var approxBytes int64
	for i := range l.shards {
		for key, val := range l.shards[i].writes {
			bloom.addHash(layerBloomHashString(key))
			approxBytes += int64(len(key) + len(val) + 64)
		}
		for key := range l.shards[i].deletes {
			bloom.addHash(layerBloomHashString(key))
			approxBytes += int64(len(key) + 48)
		}
	}
	l.approxBytes.Store(approxBytes)
	l.bloom.Store(bloom)
}

// markKeyClass records one or more physical key family bits on l and on any
// published bloom segment containing l. It must run unconditionally under the
// mutator lock before addBloomString and any map or range-delete
// mutation. Bits are monotonically additive and never cleared.
func (l *layer) markKeyClass(bit uint32) {
	if l == nil || bit == 0 {
		return
	}
	if l.keyClassMask.Load()&bit != bit {
		l.keyClassMask.Or(bit)
	}
	if seg := l.segment.Load(); seg != nil {
		if seg.keyClassMask.Load()&bit != bit {
			seg.keyClassMask.Or(bit)
		}
	}
}

// addBloomString must run while the key's layer shard is write-locked and
// before its map mutation. In-flight layers have no filter yet; committed
// layers can receive delayed batch writes after promotion.
func (l *layer) addBloomString(key string) {
	if l == nil {
		return
	}
	bloom := l.bloom.Load()
	segment := l.segment.Load()
	if bloom == nil && segment == nil {
		return
	}
	probe := makeLayerBloomProbe(layerBloomHashString(key))
	if bloom != nil {
		bloom.addProbe(probe)
	}
	if segment != nil {
		segment.bloom.addProbe(probe)
	}
}

// buildNewestLayerBloomSegmentLocked seals the newest full run of unsegmented
// committed layers. Caller holds Buffer.mu, so the topology cannot change while
// the group is selected; buildLayerBloomSegment separately locks every member's
// maps against delayed batch writes.
func (b *Buffer) buildNewestLayerBloomSegmentLocked() {
	end := len(b.layers)
	start := end
	for start > 0 && end-start < layerBloomSegmentSize && b.layers[start-1].segment.Load() == nil {
		start--
	}
	if end-start == layerBloomSegmentSize {
		buildLayerBloomSegment(b.layers[start:end])
	}
}

func buildLayerBloomSegment(layers []*layer) {
	if len(layers) != layerBloomSegmentSize {
		return
	}
	// Count under one shard read lock at a time. The estimate may be slightly
	// stale by allocation time, but late additions only increase saturation;
	// they cannot create a false negative.
	keys := 0
	for _, l := range layers {
		for shard := range l.shards {
			s := &l.shards[shard]
			s.mu.RLock()
			keys += len(s.writes) + len(s.deletes)
			s.mu.RUnlock()
		}
	}
	bloom := newLayerBloom(keys)
	segment := &layerBloomSegment{
		first: layers[0],
		last:  layers[len(layers)-1],
		size:  len(layers),
		bloom: bloom,
	}
	// Publish membership before scanning, but leave ready=false. A delayed
	// writer mutates its layer under the same shard lock used below: if it wins
	// before publication/scan, the scan sees the key and classifies it directly
	// into segMask; if it wins afterwards, markKeyClass and addBloomString
	// update this segment before mutating maps. Readers cannot skip until
	// ready=true.
	for _, l := range layers {
		l.segment.Store(segment)
	}
	var segMask uint32
	allTracked := true
	hasRangeDel := false
	for _, l := range layers {
		if l.keyClassMask.Load()&layerKeyClassTracked == 0 {
			allTracked = false
		}
		if l.hasRangeDeletes() {
			hasRangeDel = true
		}
		for shard := range l.shards {
			s := &l.shards[shard]
			s.mu.RLock()
			for key := range s.writes {
				bloom.addHash(layerBloomHashString(key))
				segMask |= layerKeyClassBitString(key)
			}
			for key := range s.deletes {
				bloom.addHash(layerBloomHashString(key))
				segMask |= layerKeyClassBitString(key)
			}
			s.mu.RUnlock()
		}
		if l.hasRangeDeletes() {
			hasRangeDel = true
		}
	}
	if hasRangeDel {
		segMask |= layerSegmentHasRangeDeletes | layerKeyClassAll
	}
	if allTracked {
		segMask |= layerKeyClassTracked
	}
	// Atomically publish segMask together with layerSegmentReady so readers
	// never observe ready=true with an incomplete keyClassMask.
	segment.keyClassMask.Or(segMask | layerSegmentReady)
}
